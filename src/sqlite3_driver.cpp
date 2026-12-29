#include <qbuem/db/sqlite3_driver.hpp>

#include "detail/dsn.hpp"
#include "detail/statement_cache.hpp"

#include <qbuem/core/awaiters.hpp>
#include <qbuem/core/reactor.hpp>
#include <qbuem/core/recycler.hpp>
#include <qbuem/db/connection_pool.hpp>
#include <qbuem/db/identifier.hpp>

#include <sqlite3.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <coroutine>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace qbuem::db {
namespace {

using Clock = std::chrono::steady_clock;
using std::chrono::microseconds;
constexpr Clock::time_point kNever = Clock::time_point::max();

// ─── Threads ─────────────────────────────────────────────────────────────────

thread_local bool t_is_worker = false;

/// For all drivers that were not given one. What is queued at the end of the program is still done.
OffloadPool &common_threads() {
  static OffloadPool *const pool = [] {
    auto *p = new OffloadPool(64); // most of them may be waiting for a disk or a lock
    (void)std::atexit([] { common_threads().shutdown(); });
    return p;
  }();
  return *pool;
}

/// Run `fn` in a thread that may block. If there is none any more, or no memory to tell one, in this one.
template <typename F>
void in_other(OffloadPool &pool, F fn) noexcept {
  std::shared_ptr<F> shared;
  bool taken = false;
  try {
    shared = std::make_shared<F>(std::move(fn));
    taken = pool.submit([shared] {
      t_is_worker = true;
      (*shared)();
    });
  } catch (...) { // no thread can be created, or no memory: then `fn` is still here
  }
  if (taken) return;
  if (shared != nullptr) (*shared)();
  else fn(); // NOLINT(clang-analyzer-cplusplus.Move): it is moved after the allocation, which is the only thing that fails
}
/// The same, but this one will do if it may block.
template <typename F>
void in_worker(OffloadPool &pool, F fn) noexcept {
  if (t_is_worker) fn();
  else in_other(pool, std::move(fn));
}

// ─── The database ────────────────────────────────────────────────────────────

enum class Threads : uint8_t { Auto, Always, Avoid };

struct Settings {
  std::string path;
  int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
  std::string journal = "wal";
  std::string synchronous = "normal";
  bool foreign_keys = true;
  uint32_t cache_kb = 8192;
  uint32_t mmap_mb = 0;
  Threads threads = Threads::Auto;
  microseconds inline_time{100};
  size_t statement_cache = 128;
  uint32_t query_timeout = 0;
  uint32_t connect_timeout = 0;
  bool is_memory = false; ///< Only one connection sees it.

  static Result<Settings> parse(std::string_view dsn, const PoolConfig &config);
};

struct Job;
using JobPtr = std::shared_ptr<Job>;

/// Whose turn it is to write.
class Turn {
public:
  /// False: `job` is in line now, and whoever leaves gets it from leave().
  bool enter(const JobPtr &job) noexcept;
  bool try_enter() {
    const std::scoped_lock lock(mutex_);
    return !std::exchange(taken_, true);
  }
  /// The one whose turn it is now, if anybody waits.
  [[nodiscard]] JobPtr leave() noexcept;
  /// False if it is not in line any more.
  bool remove(const Job &job) noexcept;

private:
  std::mutex mutex_;
  JobPtr first_; ///< Linked by `Job::next`: to stand in line needs no memory.
  Job *last_ = nullptr;
  bool taken_ = false;
};

struct Database {
  Database(Settings s, OffloadPool &p) : settings(std::move(s)), pool(p) {}
  Database(const Database &) = delete;
  Database &operator=(const Database &) = delete;
  ~Database() {
    if (checkpointer != nullptr) in_worker(pool, [db = checkpointer] { sqlite3_close_v2(db); });
  }
  const Settings settings;
  OffloadPool &pool;
  Turn turn;
  std::atomic<size_t> sessions{0}; ///< That have the file open, or will. The one of `checkpointer` is not among them.
  std::atomic<bool> is_checkpointing{false};
  int pages_copied = 0; ///< Of the log. Only for whoever has the turn, as the next one.
  int empty_at = 0;     ///< When the log has so many pages it has to begin again.
  int empty_step = 0;   ///< If that fails, it is tried again after so many more.
  sqlite3 *checkpointer = nullptr; ///< Of whoever has set is_checkpointing.
};
using DatabasePtr = std::shared_ptr<Database>;

/// A log of so many pages is copied into the database by a connection of its own, so that no commit has to wait for it.
constexpr int kCheckpointPages = 1000;
/// The log begins again by itself only when nobody reads from it at that moment. If there is always somebody, or if copying cannot
/// keep up, it would grow until the disk is full. So when it is as long as this nobody writes until those who read have ended.
constexpr int kMostPages = 8 * kCheckpointPages;
/// But not longer than that. Several who read in turns can hold it up by chance, so it is tried again after kCheckpointPages, then
/// after twice as many, and so on: somebody who reads for an hour must not stop the writers again and again.
constexpr int kWaitForReadersMs = 100;

/// macOS: while one thread calls fsync() for a file and another writes to it, both can stand still for seconds. So nobody writes
/// meanwhile, which takes a millisecond. On Linux it is better to go on: there fsync() takes longer, and stops nobody.
#ifdef __APPLE__
constexpr bool kWritersWait = true;
#else
constexpr bool kWritersWait = false;
#endif

void work(JobPtr job) noexcept;

enum class Copy : uint8_t { Beside, WithTurn, AndEmpty };
/// Unless it is `Beside` whoever calls it gives it the turn to write, if it returns true.
bool checkpoint(const DatabasePtr &d, Copy how) noexcept {
  if (d->is_checkpointing.exchange(true, std::memory_order_acquire)) return false;
  in_other(d->pool, [d, how] {
    if (d->checkpointer == nullptr) {
      const int flags = (d->settings.flags & ~SQLITE_OPEN_CREATE) | SQLITE_OPEN_NOMUTEX | SQLITE_OPEN_URI;
      if (sqlite3_open_v2(d->settings.path.c_str(), &d->checkpointer, flags, nullptr) == SQLITE_OK)
        (void)sqlite3_exec(d->checkpointer, d->settings.synchronous == "off" ? "PRAGMA synchronous=OFF" : "PRAGMA synchronous=NORMAL", nullptr, nullptr, nullptr);
      (void)sqlite3_busy_timeout(d->checkpointer, kWaitForReadersMs);
    }
    (void)sqlite3_wal_checkpoint_v2(d->checkpointer, nullptr, how == Copy::AndEmpty ? SQLITE_CHECKPOINT_TRUNCATE : SQLITE_CHECKPOINT_PASSIVE, nullptr, nullptr);
    d->is_checkpointing.store(false, std::memory_order_release);
    if (how != Copy::Beside)
      if (JobPtr next = d->turn.leave(); next != nullptr) work(std::move(next));
  });
  return true;
}

// ─── A connection ────────────────────────────────────────────────────────────

struct Session;
using SessionPtr = std::shared_ptr<Session>;
using Names = std::vector<std::string>;

/// Of a statement that nobody needs any more. Made together with it, so that its end needs no memory.
struct Grave {
  sqlite3_stmt *stmt = nullptr;
  std::unique_ptr<Grave> next;
};

struct Prepared {
  Prepared() = default;
  Prepared(const Prepared &) = delete;
  Prepared &operator=(const Prepared &) = delete;
  ~Prepared();

  std::string sql;
  Session *session = nullptr; ///< Outlives it.
  sqlite3_stmt *stmt = nullptr;
  std::unique_ptr<Grave> grave = std::make_unique<Grave>();
  std::shared_ptr<Prepared> next; ///< In Session::to_reset.
  std::vector<uint16_t> order; ///< Which value belongs to each placeholder, from 0.
  size_t params = 0;
  std::shared_ptr<const Names> names;
  bool is_read = false;          ///< SELECT and the like.
  bool is_insert = false;        ///< Anything that begins like one: it may give an id.
  /// Whether it does a small amount of work, whatever the values and the tables: see does_little().
  enum class Little : uint8_t { Unknown, No, Yes } little = Little::Unknown;
  int little_since = 0;          ///< So often SQLite had prepared it again when that was found out.
  bool is_in_use = false;        ///< Not all of its rows have been read.
  uint8_t slow = 0;              ///< So many times it goes to another thread directly.
};
using PreparedPtr = std::shared_ptr<Prepared>;
constexpr uint8_t kSlowTimes = 32;

/**
 * One thing at a time happens with `db`: either here while no job is pending, or in a job, with `mutex`.
 * A job goes on if the coroutine that waits for it is destroyed. What happens to a session then
 * from here, such as the end of its transaction, is a chore for the end of the job.
 */
struct Session : std::enable_shared_from_this<Session> {
  explicit Session(DatabasePtr d) : database(std::move(d)), statements(database->settings.statement_cache) {
    database->sessions.fetch_add(1, std::memory_order_relaxed); // last: nothing throws after it
  }
  Session(const Session &) = delete;
  Session &operator=(const Session &) = delete;
  ~Session();

  [[nodiscard]] bool has_jobs() const noexcept { return pending.load(std::memory_order_acquire) != 0; }
  [[nodiscard]] bool in_transaction() const noexcept { return sqlite3_get_autocommit(db) == 0; }
  [[nodiscard]] bool is_writing() const noexcept { return sqlite3_txn_state(db, nullptr) == SQLITE_TXN_WRITE; }

  void begin_job() {
    const std::scoped_lock lock(gate);
    pending.fetch_add(1, std::memory_order_relaxed);
  }
  void end_job() noexcept {
    const std::scoped_lock lock(gate);
    if (pending.load(std::memory_order_relaxed) == 1) do_chores(); // what has come since
    pending.fetch_sub(1, std::memory_order_release);
  }

  /// In a job, before and after its work: a transaction that was given up must not get more. False: it is still there.
  bool chores_of_job() noexcept {
    const std::scoped_lock lock(gate);
    do_chores();
    return !owes_rollback;
  }
  /// The same while there are no jobs.
  bool is_rid_of_transaction() noexcept { return !owes_rollback || chores_of_job(); }

  /// A statement is not needed any more, or only the next time.
  void finalize(std::unique_ptr<Grave> g) noexcept {
    const std::scoped_lock lock(gate);
    g->next = std::move(to_finalize);
    to_finalize = std::move(g);
    if (pending.load(std::memory_order_acquire) == 0) do_chores();
  }
  void put_back(PreparedPtr p) noexcept {
    const std::scoped_lock lock(gate);
    p->next = std::move(to_reset);
    to_reset = std::move(p);
    if (pending.load(std::memory_order_acquire) == 0) do_chores();
  }
  /// Undo the transaction, now or after the jobs.
  void abandon_transaction() noexcept {
    const std::scoped_lock lock(gate);
    owes_rollback = true;
    in_ours = false;
    if (pending.load(std::memory_order_acquire) == 0) do_chores();
  }

  /// The code of SQLite.
  [[nodiscard]] int roll_back() const noexcept {
    (void)sqlite3_step(undo);
    return sqlite3_reset(undo);
  }

  /// After whatever may have ended a transaction. In a worker the next writer is returned, to be run.
  [[nodiscard]] JobPtr pass_turn() noexcept;

  /// For an error that is not from SQLite. A job may be writing its own.
  std::error_code say(std::string_view text, DbError e) noexcept {
    if (!has_jobs()) set_error(text);
    return e;
  }
  void set_error(std::string_view text) noexcept {
    try {
      error = text;
    } catch (const std::bad_alloc &) { // then without a reason
      error.clear();
    }
  }
  /// Take over what SQLite says about its error.
  std::error_code failed(int code, DbError otherwise) noexcept {
    set_error(code == SQLITE_MISUSE ? sqlite3_errstr(code) : sqlite3_errmsg(db));
    if ((code & 0xFF) == SQLITE_NOMEM) return std::make_error_code(std::errc::not_enough_memory);
    switch (code) {
    case SQLITE_BUSY_SNAPSHOT: return DbError::SerializationFailure;
    case SQLITE_CONSTRAINT_UNIQUE:
    case SQLITE_CONSTRAINT_PRIMARYKEY:
    case SQLITE_CONSTRAINT_ROWID: return DbError::UniqueViolation;
    case SQLITE_CONSTRAINT_FOREIGNKEY: return DbError::ForeignKeyViolation;
    case SQLITE_CONSTRAINT_NOTNULL: return DbError::NotNullViolation;
    case SQLITE_CONSTRAINT_CHECK: return DbError::CheckViolation;
    default: break;
    }
    switch (code & 0xFF) {
    case SQLITE_BUSY:
    case SQLITE_LOCKED: return DbError::LockTimeout;
    case SQLITE_INTERRUPT: return DbError::StatementTimeout;
    default: return otherwise;
    }
  }

  DatabasePtr database;
  sqlite3 *db = nullptr;
  sqlite3_stmt *undo = nullptr; ///< ROLLBACK. Made when the database is opened: later there may be no memory for it.
  detail::StatementCache<Prepared> statements;
  std::string error;

  // What the callbacks of SQLite look at.
  Clock::time_point stop_at = kNever;
  const std::atomic<bool> *is_cancelled = nullptr;
  bool may_sleep = false;
  int log_pages = 0; ///< Since the last commit.

  bool has_turn = false;
  bool in_ours = false; ///< There is an ITransaction. An error may have ended it in the database.
  bool in_op = false;   ///< Somebody waits for a job.
  std::atomic<uint32_t> open_cursors{0};

  std::mutex mutex;          ///< Of jobs.
  std::recursive_mutex gate; ///< For what follows. Never held for long.
  std::atomic<uint32_t> pending{0};
  std::unique_ptr<Grave> to_finalize;
  PreparedPtr to_reset;
  bool owes_rollback = false;

private:
  void do_chores() noexcept {
    while (to_reset != nullptr) {
      const PreparedPtr p = std::move(to_reset); // maybe the last hold: that is one to finalize
      to_reset = std::move(p->next);
      (void)sqlite3_reset(p->stmt);
      p->is_in_use = false;
    }
    while (to_finalize != nullptr) {
      const std::unique_ptr<Grave> g = std::move(to_finalize);
      to_finalize = std::move(g->next);
      (void)sqlite3_finalize(g->stmt);
    }
    if (!owes_rollback) return;
    stop_at = kNever;
    is_cancelled = nullptr;
    if (in_transaction()) (void)roll_back();
    if (in_transaction()) return; // no memory even for that: again before the next command, which must not become a part of it
    owes_rollback = false;
    JobPtr next = pass_turn();
    if (next != nullptr) start(std::move(next));
  }
  void start(JobPtr job) const noexcept; ///< In another thread.
};

Prepared::~Prepared() {
  if (stmt == nullptr) return;
  grave->stmt = stmt;
  session->finalize(std::move(grave));
}

constexpr const char *kUndone = "the transaction was undone by an error before";

/// Work for another thread, on behalf of a coroutine.
struct Job : qbuem::detail::ComesBack<Job> {
  void come_back() const {
    if (waiter) waiter.resume();
  }
  SessionPtr session;
  UniqueFunction<void()> fn;
  std::exception_ptr thrown; ///< By `fn`.
  JobPtr next;               ///< In the line of Turn.
  bool writes = false;
  bool in_ours = false; ///< It belongs to a transaction,
  bool is_undone = false; ///< which was over already.
  bool is_blocked = false; ///< By a transaction of somebody else that cannot be undone.
  Clock::time_point deadline = kNever;
  std::atomic<bool> is_cancelled{false};
  bool is_in_line = false; ///< Under the lock of Turn.
  bool got_turn = false;   ///< Given to it, and the session does not know yet.
  std::shared_ptr<Reactor::Link> link;
  std::coroutine_handle<> waiter; ///< Only for the thread of the reactor.
};

bool Turn::enter(const JobPtr &job) noexcept {
  const std::scoped_lock lock(mutex_);
  if (!taken_) {
    taken_ = job->got_turn = true;
    return true;
  }
  if (first_ == nullptr) first_ = job;
  else last_->next = job;
  last_ = job.get();
  job->is_in_line = true;
  return false;
}
JobPtr Turn::leave() noexcept {
  const std::scoped_lock lock(mutex_);
  if (first_ == nullptr) {
    taken_ = false;
    return nullptr;
  }
  JobPtr job = std::move(first_);
  first_ = std::move(job->next);
  if (first_ == nullptr) last_ = nullptr;
  job->is_in_line = false;
  job->got_turn = true;
  return job;
}
bool Turn::remove(const Job &job) noexcept {
  const std::scoped_lock lock(mutex_);
  if (!job.is_in_line) return false;
  JobPtr *at = &first_;
  Job *before = nullptr;
  while (at->get() != &job) {
    before = at->get();
    at = &before->next;
  }
  const JobPtr found = std::move(*at); // the caller has another hold on it
  found->is_in_line = false;
  *at = std::move(found->next);
  if (last_ == found.get()) last_ = before;
  return true;
}

JobPtr Session::pass_turn() noexcept {
  if (!has_turn || is_writing()) return nullptr;
  has_turn = false;
  const int pages = std::exchange(log_pages, 0);
  Database &d = *database;
  if (pages != 0 && pages < kMostPages) { // it has begun again
    d.empty_at = kMostPages;
    d.empty_step = kCheckpointPages;
  }
  if (pages >= kMostPages && pages >= d.empty_at) {
    if (checkpoint(database, Copy::AndEmpty)) {
      d.empty_step = std::clamp(d.empty_step, kCheckpointPages, 1 << 28);
      d.empty_at = pages + d.empty_step;
      d.empty_step *= 2;
      d.pages_copied = pages;
      return nullptr;
    }
  } else if constexpr (kWritersWait) {
    // As long as somebody reads, the log goes on where it is. Then not after each commit.
    if (pages != 0 && pages < d.pages_copied) d.pages_copied = 0;
    if (pages - d.pages_copied >= kCheckpointPages) {
      d.pages_copied = pages;
      if (checkpoint(database, Copy::WithTurn)) return nullptr;
    }
  } else if (pages >= kCheckpointPages) {
    (void)checkpoint(database, Copy::Beside);
  }
  return database->turn.leave();
}

/// In a worker: a job, and then those who have waited for it to write.
void work(JobPtr job) noexcept {
  while (job != nullptr) {
    Session &s = *job->session;
    JobPtr next;
    {
      const std::scoped_lock lock(s.mutex);
      if (job->writes && !s.has_turn) {
        if (!job->got_turn && !s.database->turn.enter(job)) return; // whoever leaves runs it
        s.has_turn = true;
      }
      s.stop_at = job->deadline;
      s.is_cancelled = &job->is_cancelled;
      s.may_sleep = true;
      job->is_blocked = !s.chores_of_job();
      job->is_undone = job->in_ours && !s.in_transaction();
      if (!job->is_blocked && !job->is_undone && !job->is_cancelled.load(std::memory_order_relaxed)) {
        try {
          job->fn();
        } catch (...) {
          job->thrown = std::current_exception();
        }
      }
      s.is_cancelled = nullptr;
      s.may_sleep = false;
      job->fn = {}; // with the last hold on a statement, maybe
      (void)s.chores_of_job();
      next = s.pass_turn();
    }
    s.end_job();
    if (const auto link = std::move(job->link)) (void)Job::to(*link, std::move(job));
    job = std::move(next);
  }
}

void Session::start(JobPtr job) const noexcept {
  in_other(database->pool, [job = std::move(job)]() mutable { work(std::move(job)); });
}

/// `co_await InWorker(session, writes, deadline, fn)`: run fn() in another thread, when it is the turn of the session if it writes.
class [[nodiscard]] InWorker {
public:
  InWorker(SessionPtr s, bool writes, Clock::time_point deadline, UniqueFunction<void()> fn)
      : job_(std::allocate_shared<Job>(qbuem::detail::RecyclingAllocator<std::byte>{})) {
    job_->session = std::move(s);
    job_->writes = writes;
    job_->deadline = deadline;
    job_->fn = std::move(fn);
    job_->in_ours = job_->session->in_ours;
  }
  InWorker(const InWorker &) = delete;
  InWorker &operator=(const InWorker &) = delete;
  ~InWorker() {
    if (reactor_ == nullptr) return;
    stop_timer(); // the coroutine is destroyed
    job_->waiter = nullptr;
    job_->is_cancelled.store(true, std::memory_order_relaxed);
    job_->session->in_op = false;
    if (job_->session->database->turn.remove(*job_)) job_->session->end_job();
  }
  [[nodiscard]] bool await_ready() const noexcept { return false; }
  bool await_suspend(std::coroutine_handle<> h) {
    Reactor *r = Reactor::current();
    if (r == nullptr) {
      error_ = std::make_error_code(std::errc::resource_unavailable_try_again);
      return false;
    }
    Session &s = *job_->session;
    reactor_ = r;
    job_->waiter = h;
    job_->link = r->link();
    s.in_op = true;
    const bool was_idle = !s.has_jobs();
    s.begin_job();
    // Often there is no need to wake up a thread only for it to stand in line.
    const bool may_wait = job_->writes && !(was_idle && s.has_turn);
    const bool in_line = may_wait && was_idle && !s.database->turn.enter(job_);
    std::error_code why = std::make_error_code(std::errc::operation_canceled);
    if (may_wait && (!was_idle || in_line) && !limit(*r)) { // without a timer it could be in line for ever
      if (in_line && !s.database->turn.remove(*job_)) return true; // it runs already, and looks at the clock itself
      why = std::make_error_code(std::errc::not_enough_memory);
    } else {
      if (in_line) return true;
      try {
        if (s.database->pool.submit([job = job_] {
              t_is_worker = true;
              work(job);
            }))
          return true;
      } catch (const std::bad_alloc &) {
        why = std::make_error_code(std::errc::not_enough_memory);
      } catch (const std::system_error &) { // there is no thread
      }
    }
    if (job_->got_turn)
      if (JobPtr next = s.database->turn.leave(); next != nullptr) in_other(s.database->pool, [next]() mutable { work(std::move(next)); });
    s.end_job();
    done();
    error_ = why;
    return false;
  }
  std::error_code await_resume() {
    done();
    if (job_->thrown) std::rethrow_exception(job_->thrown);
    if (!error_ && job_->is_blocked) error_ = std::make_error_code(std::errc::not_enough_memory);
    if (!error_ && job_->is_undone) error_ = job_->session->say(kUndone, DbError::TransactionFailed);
    return error_;
  }

private:
  /// False if there is no timer.
  bool limit(Reactor &r) noexcept {
    if (job_->deadline == kNever) return true;
    try {
      auto t = r.register_timer(std::max(job_->deadline - Clock::now(), Clock::duration(0)), [this](int) {
        timer_ = -1;
        give_up();
      });
      if (t) timer_ = *t;
      return t.has_value();
    } catch (const std::bad_alloc &) {
      return false;
    }
  }
  void stop_timer() {
    if (timer_ >= 0) (void)reactor_->unregister_timer(std::exchange(timer_, -1));
  }
  void done() {
    if (reactor_ == nullptr) return;
    stop_timer();
    reactor_ = nullptr;
    job_->session->in_op = false;
  }
  void give_up() {
    if (!job_->session->database->turn.remove(*job_)) return; // it is running, and looks at the clock itself
    job_->session->end_job();
    error_ = job_->session->say("it was not its turn to write in time", DbError::LockTimeout);
    job_->waiter.resume(); // last: it may destroy this
  }

  JobPtr job_;
  Reactor *reactor_ = nullptr;
  std::error_code error_;
  int timer_ = -1;
};

Session::~Session() {
  statements.clear();
  (void)sqlite3_finalize(undo);
  if (db == nullptr) {
    database->sessions.fetch_sub(1, std::memory_order_release);
    return;
  }
  // The last connection copies the log into the database when it is closed.
  in_worker(database->pool, [d = database, handle = db, turn = has_turn] {
    (void)sqlite3_close_v2(handle);
    d->sessions.fetch_sub(1, std::memory_order_release);
    if (!turn) return;
    if (JobPtr next = d->turn.leave(); next != nullptr) in_other(d->pool, [next] { work(next); });
  });
}

// ─── Callbacks ───────────────────────────────────────────────────────────────

constexpr int kStepsBetweenLooks = 250; ///< A few microseconds.

/// Not 0: stop.
int look_around(void *p) {
  const auto &s = *static_cast<const Session *>(p);
  if (s.is_cancelled != nullptr && s.is_cancelled->load(std::memory_order_relaxed)) return 1;
  return s.stop_at != kNever && Clock::now() >= s.stop_at ? 1 : 0;
}

/// Somebody else has the lock: another process, or another pool. 0: give up.
int wait_for_lock(void *p, int tries) {
  const auto &s = *static_cast<const Session *>(p);
  if (!s.may_sleep || look_around(p) != 0) return 0;
  std::this_thread::sleep_for(microseconds(std::min(50 << std::min(tries, 6), 2000)));
  return 1;
}

int committed(void *p, sqlite3 * /*db*/, const char * /*name*/, int pages) {
  static_cast<Session *>(p)->log_pages = pages;
  return SQLITE_OK;
}

// ─── Statements ──────────────────────────────────────────────────────────────

/// "" if there is none. In capitals.
std::string first_word(std::string_view s) {
  while (!s.empty()) {
    if (s.starts_with("--")) s.remove_prefix(std::min(s.find('\n'), s.size()));
    else if (s.starts_with("/*")) s.remove_prefix(s.find("*/", 2) == std::string_view::npos ? s.size() : s.find("*/", 2) + 2);
    else if (std::string_view(" \t\r\n\f;").contains(s.front())) s.remove_prefix(1);
    else break;
  }
  std::string word;
  for (const char c : s) {
    const char upper = c >= 'a' && c <= 'z' ? static_cast<char>(c - 32) : c;
    if (upper < 'A' || upper > 'Z') break;
    word += upper;
  }
  return word;
}

/**
 * Whether a statement that writes has no loop, going by the program that SQLite has made of it.
 * What it knows is a list of instructions, so that anything new is taken for a lot of work.
 * There is no Program among them, which are triggers, and no Function: randomblob() can take long.
 */
bool does_little(const Session &s, const Prepared &p) {
  static constexpr auto kKnown = [] {
    auto a = std::to_array<std::string_view>(
        {"Add", "AddImm", "Affinity", "And", "BeginSubrtn", "BitAnd", "BitNot", "BitOr", "Blob", "Cast", "Close", "Column", "Concat", "Copy", "DeferredSeek", "Delete", "Divide",
         "EndCoroutine", "Eq", "Explain", "FinishSeek", "FkCheck", "FkCounter", "FkIfZero", "Found", "Ge", "Goto", "Gt", "Halt", "HaltIfNull", "IdxDelete", "IdxGE", "IdxGT",
         "IdxInsert", "IdxLE", "IdxLT", "IdxRowid", "If", "IfNot", "IfNullRow", "Init", "InitCoroutine", "Insert", "Int64", "IntCopy", "Integer", "IsNull", "IsTrue",
         "IsType", "Le", "Lt", "MakeRecord", "MemMax", "MustBeInt", "Multiply", "Ne", "NewRowid", "Next", "NoConflict", "Noop", "Not", "NotExists", "NotFound",
         "NotNull", "Null", "NullRow", "Once", "OpenEphemeral", "OpenRead", "OpenWrite", "Or", "Real", "RealAffinity", "Remainder", "ReopenIdx", "ReleaseReg",
         "ResultRow", "Return", "Rewind", "Rowid", "SCopy", "SeekGE", "SeekGT", "SeekLE", "SeekLT", "SeekRowid", "ShiftLeft", "ShiftRight", "SoftNull", "String", "String8",
         "Subtract", "Transaction", "TypeCheck", "Variable", "Yield", "ZeroOrNull"});
    std::ranges::sort(a);
    return a;
  }();
  struct Statement {
    ~Statement() { (void)sqlite3_finalize(it); }
    sqlite3_stmt *it = nullptr;
  } explain;
  const std::string sql = "EXPLAIN " + p.sql;
  if (sqlite3_prepare_v3(s.db, sql.c_str(), static_cast<int>(sql.size() + 1), 0, &explain.it, nullptr) != SQLITE_OK) return false;
  sqlite3_stmt *const program = explain.it;
  std::map<int, int> tables; // of the cursors: the first page, 0 for what is made for this statement
  struct Loop {
    int from;
    int to;
    int cursor;
  };
  std::vector<Loop> loops;
  std::vector<int> yields; // where they are
  bool is_known = true;
  int code = SQLITE_ROW;
  while (is_known && (code = sqlite3_step(program)) == SQLITE_ROW) {
    const auto *name = reinterpret_cast<const char *>(sqlite3_column_text(program, 1)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    const std::string_view op(name != nullptr ? name : "");
    const int p1 = sqlite3_column_int(program, 2);
    const int p2 = sqlite3_column_int(program, 3);
    is_known = std::ranges::binary_search(kKnown, op);
    if (op == "OpenEphemeral") tables[p1] = 0;
    if (op == "OpenRead" || op == "OpenWrite") tables[p1] = p2;
    const int at = sqlite3_column_int(program, 0);
    if (op == "Yield") yields.push_back(at);
    // All programs end with one back to 1, from where they prepare to where they begin.
    // Back to a Yield is the next row of VALUES, which are in the text.
    if (op == "Goto" && p2 != 1 && p2 <= at && std::ranges::find(yields, p2) == yields.end()) is_known = false;
    if (op == "Next") loops.push_back({p2, at, p1});
  }
  if (!is_known || code != SQLITE_DONE) return false;
  // Over the list of an IN, or over what RETURNING has collected.
  for (const Loop &a : loops)
    for (const Loop &b : loops)
      if (a.from < b.from && b.to < a.to) return false; // each with each can be many
  std::erase_if(loops, [&](const Loop &l) { return tables.contains(l.cursor) && tables[l.cursor] == 0; });
  if (loops.empty()) return true;
  // AUTOINCREMENT looks for its table in a small one that has a row for each such table.
  sqlite3_stmt *find = nullptr;
  int first = 0;
  if (sqlite3_prepare_v2(s.db, "SELECT rootpage FROM main.sqlite_schema WHERE name = 'sqlite_sequence'", -1, &find, nullptr) == SQLITE_OK && sqlite3_step(find) == SQLITE_ROW)
    first = sqlite3_column_int(find, 0);
  (void)sqlite3_finalize(find);
  return loops.size() == 1 && first != 0 && tables[loops.front().cursor] == first;
}

/// `p.sql`. Not in time or not without waiting: INTERRUPT, BUSY or LOCKED.
int prepare(Session &s, Prepared &p) {
  p.session = &s;
  const char *rest = nullptr;
  if (const int code = sqlite3_prepare_v3(s.db, p.sql.c_str(), static_cast<int>(p.sql.size() + 1), SQLITE_PREPARE_PERSISTENT, &p.stmt, &rest); code != SQLITE_OK)
    return sqlite3_extended_errcode(s.db);
  const auto refuse = [&](const char *why) {
    s.error = why;
    return SQLITE_NOTICE; // not an error of SQLite
  };
  if (p.stmt == nullptr) return refuse("there is no statement in the text");
  if (p.sql.contains('\0')) return refuse("there is a zero byte in the statement");
  const std::string_view more(rest, static_cast<size_t>(p.sql.data() + p.sql.size() - rest));
  if (more.find_first_not_of(" \t\r\n\f;") != std::string_view::npos) {
    // Only a comment may follow. SQLite knows best what one is.
    sqlite3_stmt *second = nullptr;
    const int code = sqlite3_prepare_v3(s.db, rest, -1, 0, &second, nullptr);
    (void)sqlite3_finalize(second);
    if (code != SQLITE_OK || second != nullptr) return refuse("more than one statement in one text");
  }
  const int n = sqlite3_bind_parameter_count(p.stmt);
  for (int i = 1; i <= n; ++i) {
    const char *name = sqlite3_bind_parameter_name(p.stmt, i); // none for ?
    int number = i;
    if (name != nullptr) {
      const std::string_view digits(name + 1);
      if ((name[0] != '$' && name[0] != '?') || !detail::Dsn::number(digits, number) || number < 1 || number > UINT16_MAX)
        return refuse("placeholders are ? or $1, $2...");
    }
    p.order.push_back(static_cast<uint16_t>(number - 1));
    p.params = std::max(p.params, static_cast<size_t>(number));
  }
  const std::string word = first_word(p.sql);
  p.is_read = sqlite3_stmt_readonly(p.stmt) != 0 && sqlite3_column_count(p.stmt) > 0 && word != "PRAGMA";
  p.is_insert = !p.is_read && (word == "INSERT" || word == "REPLACE" || word == "WITH");
  if (p.is_read || !(p.is_insert || word == "UPDATE" || word == "DELETE")) p.little = Prepared::Little::No;
  return SQLITE_OK;
}

/// @param copies Whether the values may be gone when the statement runs.
int give(const Prepared &p, std::span<const Value> values, bool copies) {
  const auto keep = copies ? SQLITE_TRANSIENT : SQLITE_STATIC; // NOLINT: a cast in a macro of SQLite
  for (size_t i = 0; i < p.order.size(); ++i) {
    const Value &v = values[p.order[i]];
    const int at = static_cast<int>(i) + 1;
    int code = SQLITE_OK;
    switch (v.type()) {
    case Value::Type::Null: code = sqlite3_bind_null(p.stmt, at); break;
    case Value::Type::Int64: code = sqlite3_bind_int64(p.stmt, at, v.get<int64_t>()); break;
    case Value::Type::Bool: code = sqlite3_bind_int64(p.stmt, at, v.get<bool>() ? 1 : 0); break;
    case Value::Type::Float64: code = sqlite3_bind_double(p.stmt, at, v.get<double>()); break;
    case Value::Type::Text: {
      const auto t = v.get<std::string_view>();
      code = sqlite3_bind_text64(p.stmt, at, t.data() != nullptr ? t.data() : "", t.size(), keep, SQLITE_UTF8);
      break;
    }
    case Value::Type::Blob: {
      const auto b = v.get<BufferView>();
      code = b.empty() ? sqlite3_bind_zeroblob(p.stmt, at, 0) : sqlite3_bind_blob64(p.stmt, at, b.data(), b.size(), keep);
      break;
    }
    }
    if (code != SQLITE_OK) return code;
  }
  return SQLITE_OK;
}

// ─── Rows ────────────────────────────────────────────────────────────────────

/// Some rows, copied out of SQLite.
struct Page {
  struct Cell {
    Value::Type type = Value::Type::Null;
    uint32_t size = 0;
    union {
      int64_t integer = 0;
      double real;
      size_t offset;
    };
  };
  std::vector<Cell> cells;
  std::string bytes;
  size_t rows = 0;

  void clear() noexcept {
    cells.clear();
    bytes.clear();
    rows = 0;
  }
  void add(sqlite3_stmt *stmt, int columns) {
    ++rows;
    for (int i = 0; i < columns; ++i) {
      Cell &c = cells.emplace_back();
      const char *data = nullptr;
      switch (sqlite3_column_type(stmt, i)) {
      case SQLITE_INTEGER:
        c.type = Value::Type::Int64;
        c.integer = sqlite3_column_int64(stmt, i);
        continue;
      case SQLITE_FLOAT:
        c.type = Value::Type::Float64;
        c.real = sqlite3_column_double(stmt, i);
        continue;
      case SQLITE_TEXT:
        c.type = Value::Type::Text;
        data = reinterpret_cast<const char *>(sqlite3_column_text(stmt, i));
        break;
      case SQLITE_BLOB:
        c.type = Value::Type::Blob;
        data = static_cast<const char *>(sqlite3_column_blob(stmt, i));
        break;
      default: continue;
      }
      if (data == nullptr && (c.type == Value::Type::Text || sqlite3_errcode(sqlite3_db_handle(stmt)) == SQLITE_NOMEM)) throw std::bad_alloc();
      c.size = static_cast<uint32_t>(sqlite3_column_bytes(stmt, i));
      c.offset = bytes.size();
      if (data != nullptr) bytes.append(data, c.size);
    }
  }

  /// Memory of pages that are not needed any more, for the next ones of this thread.
  static Page take();
  static void give(Page p) noexcept;
};
constexpr size_t kPageBytes = 256 * 1024;
constexpr size_t kPageRows = 1024;

thread_local Page t_spare;
Page Page::take() { return std::exchange(t_spare, {}); }
void Page::give(Page p) noexcept {
  if (p.bytes.capacity() > kPageBytes || p.cells.capacity() > 16 * kPageRows || p.cells.capacity() < t_spare.cells.capacity()) return;
  p.clear();
  t_spare = std::move(p);
}

/// A statement while it runs.
struct Cursor {
  Cursor(SessionPtr s, PreparedPtr p) : session(std::move(s)), prepared(std::move(p)) {
    prepared->is_in_use = true;
    session->open_cursors.fetch_add(1, std::memory_order_relaxed);
  }
  Cursor(const Cursor &) = delete;
  Cursor &operator=(const Cursor &) = delete;
  ~Cursor() {
    if (is_over) return;
    session->open_cursors.fetch_sub(1, std::memory_order_relaxed);
    session->put_back(std::move(prepared));
  }
  void end() {
    if (std::exchange(is_over, true)) return;
    session->open_cursors.fetch_sub(1, std::memory_order_relaxed);
    (void)sqlite3_reset(prepared->stmt);
    prepared->is_in_use = false;
  }

  SessionPtr session;
  PreparedPtr prepared;
  Page page;
  std::shared_ptr<const Names> names;
  uint64_t affected = 0;
  uint64_t last_id = 0;
  std::error_code error;
  bool is_over = false;
};
using CursorPtr = std::shared_ptr<Cursor>;

enum class Got : uint8_t {
  All,
  Some,    ///< There may be more.
  NotHere, ///< It takes too long, or somebody has a lock. Begin again in another thread.
  Error,
};

Got read_rows(Cursor &c, bool here, Clock::time_point until);
/// Add rows to the page. After an exception there are no more: one would be missing.
/// @param here Not in a worker: then SELECTs only until `until`.
Got read(Cursor &c, bool here, Clock::time_point until = kNever) {
  try {
    return read_rows(c, here, until);
  } catch (...) {
    c.error = std::make_error_code(std::errc::not_enough_memory);
    c.page.clear();
    c.end();
    throw;
  }
}
Got read_rows(Cursor &c, bool here, Clock::time_point until) {
  Session &s = *c.session;
  Prepared &p = *c.prepared;
  const auto deadline = s.stop_at;
  if (here && p.is_read) s.stop_at = std::min(until, deadline); // a write cannot be stopped and begun again
  const int before = p.is_read ? 0 : sqlite3_total_changes(s.db);
  int columns = -1;
  while (true) {
    const int code = sqlite3_step(p.stmt);
    if (code == SQLITE_ROW) {
      if (columns < 0) {
        columns = sqlite3_column_count(p.stmt);
        if (p.names == nullptr || sqlite3_stmt_status(p.stmt, SQLITE_STMTSTATUS_REPREPARE, 1) != 0) {
          auto names = std::make_shared<Names>();
          for (int i = 0; i < columns; ++i) {
            const char *name = sqlite3_column_name(p.stmt, i);
            names->emplace_back(name != nullptr ? name : "");
          }
          p.names = std::move(names);
        }
        c.names = p.names;
      }
      c.page.add(p.stmt, columns);
      if (!p.is_read) continue; // a write is over before anybody sees a row
      if (here) {
        if (c.page.rows % 16 == 0 && Clock::now() >= until) return Got::Some;
      } else if ((c.page.rows >= kPageRows || c.page.bytes.size() >= kPageBytes) && !s.database->settings.is_memory) {
        return Got::Some;
      }
      continue;
    }
    if (code == SQLITE_DONE) {
      c.end();
      if (!p.is_read && sqlite3_total_changes(s.db) != before) {
        c.affected = static_cast<uint64_t>(sqlite3_changes64(s.db));
        if (p.is_insert) c.last_id = static_cast<uint64_t>(sqlite3_last_insert_rowid(s.db));
      }
      return Got::All;
    }
    const int full = sqlite3_extended_errcode(s.db);
    const bool is_locked = (full & 0xFF) == SQLITE_LOCKED || (full & 0xFF) == SQLITE_BUSY;
    if (here && (is_locked || ((full & 0xFF) == SQLITE_INTERRUPT && until < deadline)) && full != SQLITE_BUSY_SNAPSHOT) {
      (void)sqlite3_reset(p.stmt);
      c.page.clear();
      return Got::NotHere;
    }
    if (full == SQLITE_LOCKED_SHAREDCACHE && wait_for_lock(&s, 6) != 0) { // it does not ask us
      (void)sqlite3_reset(p.stmt);
      c.page.clear();
      continue;
    }
    c.error = s.failed(full, DbError::QueryFailed);
    c.end();
    return Got::Error;
  }
}

Clock::time_point deadline_of(const Session &s) {
  const uint32_t ms = s.database->settings.query_timeout;
  return ms == 0 ? kNever : Clock::now() + std::chrono::milliseconds(ms);
}

class Rows final : public IResultSet, public IRow {
public:
  explicit Rows(CursorPtr c) : c_(std::move(c)) {}
  Rows(const Rows &) = delete;
  Rows &operator=(const Rows &) = delete;
  ~Rows() override {
    if (!c_->session->has_jobs()) Page::give(std::move(c_->page));
  }
  static void *operator new(size_t n) { return qbuem::detail::recycled_new(n); }
  static void operator delete(void *p, size_t n) noexcept { qbuem::detail::recycled_delete(p, n); }

  Step<const IRow *> next() override {
    if (at_ < c_->page.rows) {
      if (qbuem::detail::io_turn_is_over()) return after_the_others(); // a page can be long
      ++qbuem::detail::t_immediate_io;
      columns_ = c_->names->size();
      cells_ = c_->page.cells.data() + at_++ * columns_;
      return static_cast<const IRow *>(this);
    }
    cells_ = nullptr;
    columns_ = 0;
    if (c_->is_over) return static_cast<const IRow *>(nullptr);
    if (c_->session->in_op) {
      error_ = DbError::Busy;
      return static_cast<const IRow *>(nullptr);
    }
    return more();
  }
  [[nodiscard]] std::error_code error() const noexcept override { return error_ ? error_ : c_->error; }
  [[nodiscard]] uint64_t affected_rows() const noexcept override { return c_->affected; }
  [[nodiscard]] uint64_t last_insert_id() const noexcept override { return c_->last_id; }

  [[nodiscard]] uint16_t column_count() const noexcept override { return static_cast<uint16_t>(columns_); }
  [[nodiscard]] std::string_view column_name(uint16_t i) const noexcept override {
    return i < columns_ ? std::string_view((*c_->names)[i]) : std::string_view{};
  }
  [[nodiscard]] Value get(uint16_t i) const noexcept override {
    if (i >= columns_) return null;
    const Page::Cell &c = cells_[i];
    switch (c.type) {
    case Value::Type::Int64: return c.integer;
    case Value::Type::Float64: return c.real;
    case Value::Type::Text: return std::string_view(c_->page.bytes).substr(c.offset, c.size);
    case Value::Type::Blob: return BufferView(reinterpret_cast<const uint8_t *>(c_->page.bytes.data()) + c.offset, c.size);
    default: return null;
    }
  }
  [[nodiscard]] Value get(std::string_view name) const noexcept override {
    for (size_t i = 0; i < columns_; ++i)
      if ((*c_->names)[i] == name) return get(static_cast<uint16_t>(i));
    return null;
  }

private:
  Task<const IRow *> after_the_others() {
    co_await qbuem::detail::NextTurn{};
    co_return co_await next();
  }
  Task<const IRow *> more() {
    // The page is the job's while it runs, also if this is destroyed.
    const CursorPtr c = c_;
    at_ = 0;
    c->page.clear();
    const auto e = co_await InWorker(c->session, false, deadline_of(*c->session), [c] { (void)read(*c, false); });
    if (e) {
      error_ = e;
      c->page.clear();
    }
    co_return co_await next();
  }

  CursorPtr c_;
  const Page::Cell *cells_ = nullptr;
  size_t columns_ = 0;
  size_t at_ = 0;
  std::error_code error_;
};

// ─── Running a statement ─────────────────────────────────────────────────────

std::error_code usable(Session &s) {
  if (s.in_op) return DbError::Busy;
  if (!s.has_jobs() && !s.is_rid_of_transaction()) return std::make_error_code(std::errc::not_enough_memory);
  return {};
}
/// While there are no jobs.
std::error_code undone(Session &s) {
  if (!s.in_ours || s.in_transaction()) return {};
  return s.say(kUndone, DbError::TransactionFailed);
}

std::error_code check(Session &s, std::span<const Value> values) {
  for (const Value &v : values) {
    if (!v.is<double>() || !std::isnan(v.get<double>())) continue;
    return s.say("SQLite would store NULL for a NaN", DbError::InvalidArgument);
  }
  return {};
}

/// A statement that is not in use, prepared or not. While there are no jobs, or in one.
PreparedPtr find(Session &s, std::string_view sql) {
  if (s.statements.is_on()) {
    auto p = s.statements.get(sql, [](Prepared &) {});
    if (!p->is_in_use) return p;
  }
  auto p = std::make_shared<Prepared>();
  p->sql = sql;
  return p;
}

/// Prepare it if need be, and bind. `later`: not here.
std::error_code ready(Session &s, Prepared &p, std::span<const Value> values, bool copies, DbError otherwise, bool &later) {
  if (p.stmt == nullptr) {
    const bool here = !s.may_sleep;
    const auto undo = [&p] {
      if (p.stmt != nullptr) (void)sqlite3_finalize(std::exchange(p.stmt, nullptr));
      p.order.clear();
      p.params = 0;
    };
    int code = SQLITE_OK;
    try {
      code = prepare(s, p);
    } catch (...) { // it would look complete
      undo();
      throw;
    }
    if (code != SQLITE_OK) {
      undo();
      const int kind = code & 0xFF;
      if (here && (kind == SQLITE_BUSY || kind == SQLITE_LOCKED || kind == SQLITE_INTERRUPT)) {
        later = true;
        return {};
      }
      return code == SQLITE_NOTICE ? make_error_code(DbError::InvalidArgument) : s.failed(code, otherwise);
    }
  }
  if (values.size() != p.params) {
    s.error = "the statement has " + std::to_string(p.params) + " parameters, and " + std::to_string(values.size()) + " were given";
    return DbError::InvalidArgument;
  }
  if (const int code = give(p, values, copies); code != SQLITE_OK) return s.failed(code, DbError::InvalidArgument);
  return {};
}

/// Values, with their text.
struct Copies {
  explicit Copies(std::span<const Value> from) : values(from.begin(), from.end()) {
    size_t n = 0;
    for (const Value &v : from) n += v.get<std::string_view>().size() + v.get<BufferView>().size();
    bytes.reserve(n);
    for (Value &v : values) {
      const char *at = bytes.data() + bytes.size();
      if (const auto t = v.get<std::string_view>(); v.is<std::string_view>()) {
        bytes.append(t);
        v = std::string_view(at, t.size());
      } else if (const auto b = v.get<BufferView>(); v.is<BufferView>()) {
        bytes.append(reinterpret_cast<const char *>(b.data()), b.size());
        v = BufferView(reinterpret_cast<const uint8_t *>(at), b.size());
      }
    }
  }
  std::vector<Value> values;
  std::string bytes;
};

using Outcome = Result<CursorPtr>;

/// Bound already.
Task<Outcome> run_bound(CursorPtr c, Clock::time_point deadline) {
  const SessionPtr s = c->session;
  const auto e = co_await InWorker(s, !c->prepared->is_read, deadline, [c] { (void)read(*c, false); });
  if (e) co_return std::unexpected(e);
  if (c->error) co_return std::unexpected(c->error);
  co_return c;
}
/// All of it there: this session is busy with something that nobody waits for, or the statement cannot be prepared here.
Task<Outcome> run_there(SessionPtr s, std::string sql, Copies values, Clock::time_point deadline) {
  struct State {
    std::string sql;
    Copies values;
    CursorPtr cursor;
    std::error_code error;
    PreparedPtr prepared;
  };
  const auto state = std::make_shared<State>(State{std::move(sql), std::move(values), {}, {}, {}});
  auto e = co_await InWorker(s, false, deadline, [s, state] {
    bool later = false;
    state->prepared = find(*s, state->sql);
    state->error = ready(*s, *state->prepared, state->values.values, true, DbError::QueryFailed, later);
    if (!state->error) state->cursor = std::make_shared<Cursor>(s, state->prepared);
  });
  if (e || state->error) co_return std::unexpected(e ? e : state->error);
  co_return co_await run_bound(std::move(state->cursor), deadline);
}

/// Whether it is to be done here. Then a write has its turn.
bool is_for_here(Session &s, Prepared &p) {
  const Settings &settings = s.database->settings;
  if (settings.threads == Threads::Always) return false;
  if (p.slow != 0) {
    --p.slow;
    return false;
  }
  if (p.is_read) return true;
  if (settings.threads != Threads::Avoid) {
    if (p.stmt == nullptr || p.little == Prepared::Little::No || !(settings.is_memory || s.has_turn)) return false;
    // It is prepared again if a table changes, or an index is gone.
    const int since = sqlite3_stmt_status(p.stmt, SQLITE_STMTSTATUS_REPREPARE, 0);
    if (p.little == Prepared::Little::Unknown || p.little_since != since) {
      p.little_since = since;
      p.little = does_little(s, p) ? Prepared::Little::Yes : Prepared::Little::No;
      if (p.little == Prepared::Little::No) return false;
    }
  }
  if (!s.has_turn) s.has_turn = s.database->turn.try_enter();
  return s.has_turn;
}

void leave_turn(Session &s) {
  JobPtr next = s.pass_turn();
  if (next == nullptr) return;
  in_worker(s.database->pool, [next = std::move(next)]() mutable { work(std::move(next)); });
}

/// @param p Of an IStatement. For others it is looked up.
/// Either `now` is set, or the task gives it.
Task<Outcome> begin_run(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> values, Outcome &now) {
  const auto wrong = [&](std::error_code e) {
    now = std::unexpected(e);
    return Task<Outcome>(nullptr);
  };
  if (const auto e = usable(*s)) return wrong(e);
  if (const auto e = check(*s, values)) return wrong(e);
  const auto start = Clock::now();
  const Settings &settings = s->database->settings;
  const auto deadline = settings.query_timeout == 0 ? kNever : start + std::chrono::milliseconds(settings.query_timeout);
  if (s->has_jobs()) return run_there(s, std::string(p != nullptr ? std::string_view(p->sql) : sql), Copies(values), deadline);
  if (const auto e = undone(*s)) return wrong(e);
  if (p == nullptr || p->is_in_use) p = find(*s, p != nullptr ? std::string_view(p->sql) : sql);
  const auto until = settings.threads == Threads::Avoid ? deadline : start + settings.inline_time;
  s->stop_at = until;
  bool later = false;
  bool here = p->stmt != nullptr && is_for_here(*s, *p);
  const auto e = ready(*s, *p, values, !here, DbError::QueryFailed, later);
  if (e) {
    leave_turn(*s);
    return wrong(e);
  }
  if (later) return run_there(s, p->sql, Copies(values), deadline);
  if (!here) here = p->slow == 0 && is_for_here(*s, *p); // new, and bound with copies
  auto c = std::allocate_shared<Cursor>(qbuem::detail::RecyclingAllocator<std::byte>{}, s, p);
  c->page = Page::take();
  if (!here) return run_bound(std::move(c), deadline);

  s->stop_at = deadline;
  const Got got = read(*c, true, until);
  if (got == Got::NotHere || got == Got::Some || (!p->is_read && Clock::now() > until)) p->slow = kSlowTimes;
  if (got == Got::NotHere) {
    if (const int code = give(*p, values, true); code != SQLITE_OK) return wrong(s->failed(code, DbError::InvalidArgument));
    return run_bound(std::move(c), deadline);
  }
  if (got == Got::Some && settings.is_memory) return run_bound(std::move(c), deadline); // see connect()
  leave_turn(*s);
  if (got == Got::Error) return wrong(c->error);
  now = std::move(c);
  return Task<Outcome>(nullptr);
}

Task<Outcome> run(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> values, Outcome &now) {
  try {
    return begin_run(s, std::move(p), sql, values, now);
  } catch (...) { // or nobody could write any more
    if (!s->has_jobs()) leave_turn(*s);
    throw;
  }
}

Step<Result<std::unique_ptr<IResultSet>>> rows_of(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> values) {
  using R = Result<std::unique_ptr<IResultSet>>;
  Outcome now;
  auto task = run(s, std::move(p), sql, values, now);
  if (!now) return R(std::unexpected(now.error()));
  if (*now != nullptr) return R(std::make_unique<Rows>(std::move(*now)));
  return [](Task<Outcome> t) -> Task<R> {
    auto c = co_await t;
    if (!c) co_return std::unexpected(c.error());
    co_return std::make_unique<Rows>(std::move(*c));
  }(std::move(task));
}
Step<Result<uint64_t>> count_of(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> values) {
  using R = Result<uint64_t>;
  Outcome now;
  auto task = run(s, std::move(p), sql, values, now);
  if (!now) return R(std::unexpected(now.error()));
  if (*now != nullptr) return R((*now)->affected);
  return [](Task<Outcome> t) -> Task<R> {
    auto c = co_await t;
    if (!c) co_return std::unexpected(c.error());
    co_return (*c)->affected;
  }(std::move(task));
}

// ─── Transactions ────────────────────────────────────────────────────────────

/// BEGIN and the like. BUSY and LOCKED are left to the caller.
int control(const Session &s, const std::string &sql) {
  if (sql == "ROLLBACK") return s.in_transaction() ? s.roll_back() : SQLITE_OK; // it was undone already
  return sqlite3_exec(s.db, sql.c_str(), nullptr, nullptr, nullptr) == SQLITE_OK ? SQLITE_OK : sqlite3_extended_errcode(s.db);
}

/// @param here Whether it is so little work that it can be tried here.
Task<std::error_code> control(SessionPtr s, std::string sql, bool writes, bool here, DbError otherwise) {
  const auto deadline = deadline_of(*s);
  if (here && !s->has_jobs() && s->database->settings.threads != Threads::Always) {
    if (writes && !s->has_turn) s->has_turn = s->database->turn.try_enter();
    if (!writes || s->has_turn) {
      s->stop_at = deadline;
      const int code = control(*s, sql);
      const int kind = code & 0xFF;
      if (kind != SQLITE_BUSY && kind != SQLITE_LOCKED) {
        const std::error_code e = code == SQLITE_OK ? std::error_code{} : s->failed(code, otherwise);
        leave_turn(*s);
        co_return e;
      }
    }
  }
  auto result = std::make_shared<std::error_code>();
  const auto e = co_await InWorker(s, writes, deadline, [s, sql = std::move(sql), otherwise, result] {
    if (const int code = control(*s, sql); code != SQLITE_OK) *result = s->failed(code, otherwise);
  });
  co_return e ? e : *result;
}

class SqTransaction final : public ITransaction {
public:
  explicit SqTransaction(SessionPtr s) : s_(std::move(s)) {}
  SqTransaction(const SqTransaction &) = delete;
  SqTransaction &operator=(const SqTransaction &) = delete;
  ~SqTransaction() override {
    if (!is_over_) s_->abandon_transaction();
  }

  Step<Result<void>> commit() override { return end(this, true); }
  Step<Result<void>> rollback() override { return end(this, false); }
  Step<Result<void>> savepoint(std::string_view name) override { return named("SAVEPOINT \"", name, true); }
  Step<Result<void>> rollback_to(std::string_view name) override { return named("ROLLBACK TO \"", name, false); }
  Step<Result<uint64_t>> execute(std::string_view sql, std::span<const Value> values) override {
    if (is_over_) return Result<uint64_t>(std::unexpected(make_error_code(DbError::TransactionFailed)));
    return count_of(s_, nullptr, sql, values);
  }

private:
  static Task<Result<void>> end(SqTransaction *self, bool commits) {
    if (self->is_over_) co_return std::unexpected(make_error_code(DbError::TransactionFailed));
    const SessionPtr s = self->s_;
    if (s->in_op) co_return std::unexpected(make_error_code(DbError::Busy));
    // Whatever happens now, the transaction is over then.
    struct Ending {
      ~Ending() {
        if (!is_done) s->abandon_transaction();
      }
      SessionPtr s;
      bool is_done = false;
    } ending{s};
    self->is_over_ = true;
    if (commits) {
      if (!s->has_jobs())
        if (const auto e = undone(*s)) co_return std::unexpected(e);
      const bool here = !s->has_jobs() && !s->is_writing();
      if (const auto e = co_await control(s, "COMMIT", !here, here, DbError::TransactionFailed)) co_return std::unexpected(e);
    } else {
      s->in_ours = false;
      const bool here = s->database->settings.is_memory || s->database->settings.journal == "wal" || (!s->has_jobs() && !s->is_writing());
      if (const auto e = co_await control(s, "ROLLBACK", false, here, DbError::TransactionFailed)) co_return std::unexpected(e);
    }
    s->in_ours = false;
    ending.is_done = true;
    co_return Result<void>{};
  }
  Step<Result<void>> named(std::string_view what, std::string_view name, bool here) {
    if (!is_safe_ident(name)) return Result<void>(std::unexpected(make_error_code(DbError::InvalidArgument)));
    if (is_over_) return Result<void>(std::unexpected(make_error_code(DbError::TransactionFailed)));
    if (const auto e = usable(*s_)) return Result<void>(std::unexpected(e));
    return [](SessionPtr s, std::string sql, bool h) -> Task<Result<void>> {
      if (!s->has_jobs())
        if (const auto e = undone(*s)) co_return std::unexpected(e);
      if (const auto e = co_await control(s, std::move(sql), false, h, DbError::TransactionFailed)) co_return std::unexpected(e);
      co_return Result<void>{};
    }(s_, std::string(what).append(name) + '"', here);
  }

  SessionPtr s_;
  bool is_over_ = false;
};

// ─── Connection ──────────────────────────────────────────────────────────────

class SqStatement final : public IStatement {
public:
  SqStatement(SessionPtr s, PreparedPtr p) : s_(std::move(s)), p_(std::move(p)) {}
  Step<Result<std::unique_ptr<IResultSet>>> execute(std::span<const Value> values) override { return rows_of(s_, p_, {}, values); }
  Step<Result<uint64_t>> execute_dml(std::span<const Value> values) override { return count_of(s_, p_, {}, values); }

private:
  SessionPtr s_;
  PreparedPtr p_;
};

class SqConnection final : public IConnection {
public:
  explicit SqConnection(SessionPtr s) : s_(std::move(s)) {}

  [[nodiscard]] ConnectionState state() const noexcept override {
    if (!s_) return ConnectionState::Closed;
    if (s_->in_op || s_->has_jobs()) return ConnectionState::Active;
    if (s_->in_ours || s_->in_transaction()) return ConnectionState::Transaction;
    // Somebody may still read rows, in another thread than the next user.
    return s_->open_cursors.load(std::memory_order_relaxed) == 0 ? ConnectionState::Idle : ConnectionState::Active;
  }

  Step<Result<std::unique_ptr<IStatement>>> prepare(std::string_view sql) override {
    using R = Result<std::unique_ptr<IStatement>>;
    if (!s_) return R(std::unexpected(make_error_code(DbError::ConnectionLost)));
    if (const auto e = usable(*s_)) return R(std::unexpected(e));
    if (!s_->has_jobs()) {
      auto p = find(*s_, sql);
      if (p->stmt != nullptr) return R(std::make_unique<SqStatement>(s_, std::move(p)));
      s_->stop_at = Clock::now() + s_->database->settings.inline_time;
      bool later = false;
      const auto e = prepare_only(*s_, *p, later);
      if (e) return R(std::unexpected(e));
      if (!later) return R(std::make_unique<SqStatement>(s_, std::move(p)));
    }
    return [](SessionPtr s, std::string text) -> Task<R> {
      auto p = std::make_shared<PreparedPtr>();
      auto error = std::make_shared<std::error_code>();
      const auto e = co_await InWorker(s, false, deadline_of(*s), [s, p, error, text = std::move(text)] {
        bool later = false;
        *p = find(*s, text);
        if ((*p)->stmt == nullptr) *error = prepare_only(*s, **p, later);
      });
      if (e || *error) co_return std::unexpected(e ? e : *error);
      co_return std::make_unique<SqStatement>(s, *p);
    }(s_, std::string(sql));
  }

  Step<Result<std::unique_ptr<IResultSet>>> query(std::string_view sql, std::span<const Value> values) override {
    if (!s_) return Result<std::unique_ptr<IResultSet>>(std::unexpected(make_error_code(DbError::ConnectionLost)));
    return rows_of(s_, nullptr, sql, values);
  }

  Step<Result<std::unique_ptr<ITransaction>>> begin(IsolationLevel level) override {
    using R = Result<std::unique_ptr<ITransaction>>;
    if (!s_) return R(std::unexpected(make_error_code(DbError::ConnectionLost)));
    if (const auto e = usable(*s_)) return R(std::unexpected(e));
    if (level > IsolationLevel::Serializable) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    return [](SessionPtr s, IsolationLevel l) -> Task<R> {
      if (s->in_ours || (!s->has_jobs() && s->in_transaction())) co_return std::unexpected(s->say("there is a transaction already", DbError::Busy));
      const Settings &settings = s->database->settings;
      const bool reads = l == IsolationLevel::RepeatableRead || (settings.flags & SQLITE_OPEN_READONLY) != 0;
      auto t = std::make_unique<SqTransaction>(s); // which undoes it if nobody waits any more
      // To begin takes a lock, but no more.
      const auto e = co_await control(s, reads ? "BEGIN" : "BEGIN IMMEDIATE", !reads, true, DbError::TransactionFailed);
      if (e) co_return std::unexpected(e);
      s->in_ours = true;
      co_return std::move(t);
    }(s_, level);
  }

  Step<Result<void>> close() override {
    s_.reset();
    return Result<void>{};
  }
  [[nodiscard]] Step<bool> ping() override { return s_ != nullptr; }
  [[nodiscard]] std::string_view error_message() const noexcept override {
    return s_ && !s_->has_jobs() ? std::string_view(s_->error) : std::string_view{};
  }

private:
  static std::error_code prepare_only(Session &s, Prepared &p, bool &later) {
    p.params = 0;
    const auto e = ready(s, p, {}, false, DbError::PrepareStatementFailed, later);
    return p.stmt != nullptr ? std::error_code{} : e; // it needs its values later
  }
  SessionPtr s_;
};

// ─── Opening ─────────────────────────────────────────────────────────────────

/// In a worker. Not empty: why not.
std::string open(Session &s) {
  const Settings &settings = s.database->settings;
  const auto why = [&s](const std::string &what) { return what + ": " + (s.db != nullptr ? sqlite3_errmsg(s.db) : "no memory"); };
  if (sqlite3_open_v2(settings.path.c_str(), &s.db, settings.flags | SQLITE_OPEN_NOMUTEX | SQLITE_OPEN_URI | SQLITE_OPEN_EXRESCODE, nullptr) != SQLITE_OK)
    return why("cannot open " + settings.path);
  sqlite3_busy_handler(s.db, wait_for_lock, &s);
  sqlite3_progress_handler(s.db, kStepsBetweenLooks, look_around, &s);
  std::string setup = "PRAGMA synchronous=" + settings.synchronous + ";PRAGMA cache_size=-" + std::to_string(settings.cache_kb) +
                      ";PRAGMA temp_store=MEMORY;PRAGMA mmap_size=" + std::to_string(uint64_t{settings.mmap_mb} << 20U) +
                      ";PRAGMA foreign_keys=" + (settings.foreign_keys ? "ON" : "OFF");
  if ((settings.flags & SQLITE_OPEN_READONLY) == 0 && !settings.is_memory) setup += ";PRAGMA journal_mode=" + settings.journal;
  if (control(s, setup) != SQLITE_OK) return why("cannot set up " + settings.path);
  if (control(s, "SELECT count(*) FROM sqlite_schema") != SQLITE_OK) return why("cannot read " + settings.path);
  if (sqlite3_prepare_v3(s.db, "ROLLBACK", -1, SQLITE_PREPARE_PERSISTENT, &s.undo, nullptr) != SQLITE_OK) return why("cannot set up " + settings.path);
  sqlite3_wal_hook(s.db, committed, &s);
  return {};
}

/// Makes connections. Those of a database in memory are all the same one.
struct Factory {
  explicit Factory(DatabasePtr d) : database(std::move(d)) {}
  DatabasePtr database;
  std::mutex mutex;
  SessionPtr memory;
};

Task<Result<std::unique_ptr<IConnection>>> connect(std::shared_ptr<Factory> f) {
  const Settings &settings = f->database->settings;
  SessionPtr s;
  {
    const std::scoped_lock lock(f->mutex);
    s = f->memory;
  }
  const auto deadline = settings.connect_timeout == 0 ? kNever : Clock::now() + std::chrono::milliseconds(settings.connect_timeout);
  if (s != nullptr) { // whoever had it before may have left something
    s->in_ours = s->in_op = false;
    const auto e = co_await InWorker(s, false, deadline, [s] {
      if (s->in_transaction()) s->abandon_transaction(); // done at the end of this
    });
    if (e) co_return std::unexpected(e);
    while (s->has_jobs()) co_await sleep(1); // one that was given up before a thread took it
    co_return std::make_unique<SqConnection>(std::move(s));
  }
  s = std::make_shared<Session>(f->database);
  const auto why = std::make_shared<std::string>();
  const auto e = co_await InWorker(s, false, deadline, [s, why] { *why = open(*s); });
  if (e) co_return std::unexpected(e);
  if (!why->empty()) {
    detail::connect_error() = *why;
    co_return std::unexpected(make_error_code(DbError::ConnectionFailed));
  }
  if (settings.is_memory) {
    const std::scoped_lock lock(f->mutex);
    f->memory = s;
  }
  co_return std::make_unique<SqConnection>(std::move(s));
}

Result<Settings> Settings::parse(std::string_view dsn, const PoolConfig &config) {
  const auto wrong = [](std::string why) {
    detail::connect_error() = std::move(why);
    return std::unexpected(make_error_code(DbError::InvalidArgument));
  };
  Settings s;
  s.query_timeout = config.query_timeout_ms;
  s.connect_timeout = config.connect_timeout_ms;
  dsn.remove_prefix(std::string_view("sqlite://").size());
  const size_t q = std::min(dsn.find('?'), dsn.size());
  const bool is_uri = dsn.starts_with("file:");
  std::string text;
  std::string url = "sqlite://x/";
  for (const char c : is_uri ? std::string_view{} : dsn.substr(0, q)) url += c == '@' ? "%40" : std::string(1, c); // there is no user
  const auto parts = detail::Dsn::of(url.append(dsn.substr(q)), text);
  if (!parts) return wrong(text);
  s.path = is_uri ? std::string(dsn) : parts->path;
  if (s.path.empty()) s.path = ":memory:";
  // A name of ours is never a URI for SQLite.
  if (!is_uri && s.path != ":memory:" && s.path.starts_with("file:")) return wrong("a file cannot be called file:");
  s.is_memory = s.path == ":memory:" ||
                ((s.path.contains("mode=memory") || s.path.contains(":memory:")) && !s.path.contains("cache=shared") && !s.path.contains("vfs=memdb"));
  for (const auto &[name, value] : parts->parameters) {
    const auto one_of = [&](std::initializer_list<std::string_view> all) { return std::ranges::find(all, value) != all.end(); };
    bool ok = true;
    if (name == "mode" && !is_uri) {
      ok = one_of({"ro", "rw", "rwc"});
      s.flags = value == "ro" ? SQLITE_OPEN_READONLY : value == "rw" ? SQLITE_OPEN_READWRITE : SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
    } else if (name == "mode") {
      if (value == "ro") s.flags = SQLITE_OPEN_READONLY;
    } else if (name == "journal") {
      ok = one_of({"wal", "delete", "truncate", "persist"});
      s.journal = value;
    } else if (name == "synchronous") {
      ok = one_of({"off", "normal", "full"});
      s.synchronous = value;
    } else if (name == "foreign_keys") {
      ok = one_of({"true", "false"});
      s.foreign_keys = value == "true";
    } else if (name == "cache_kb") {
      ok = detail::Dsn::number(value, s.cache_kb) && s.cache_kb <= 1U << 30U;
    } else if (name == "mmap_mb") {
      ok = detail::Dsn::number(value, s.mmap_mb);
    } else if (name == "threads") {
      ok = one_of({"auto", "always", "avoid"});
      s.threads = value == "always" ? Threads::Always : value == "avoid" ? Threads::Avoid : Threads::Auto;
    } else if (name == "inline_us") {
      uint32_t n = 0;
      ok = detail::Dsn::number(value, n) && n <= 1'000'000;
      s.inline_time = microseconds(n);
    } else if (name == "statement_cache") {
      ok = detail::Dsn::number(value, s.statement_cache);
    } else if (!is_uri) { // SQLite has parameters of its own
      return wrong("unknown parameter in the DSN: " + name);
    }
    if (!ok) return wrong("wrong value in the DSN for " + name);
  }
  return s;
}

/// Other threads close the file. This one knows when they have done it.
class SqPool final : public IConnectionPool {
public:
  SqPool(DatabasePtr d, PoolConfig config) : database_(std::move(d)), pool_([f = std::make_shared<Factory>(database_)] { return connect(f); }, config) {}
  Step<Result<std::unique_ptr<IConnection>>> acquire() override { return pool_.acquire(); }
  [[nodiscard]] size_t active_count() const noexcept override { return pool_.active_count(); }
  [[nodiscard]] size_t idle_count() const noexcept override { return pool_.idle_count(); }
  [[nodiscard]] size_t max_size() const noexcept override { return pool_.max_size(); }
  void return_connection(std::unique_ptr<IConnection> c) noexcept override { pool_.return_connection(std::move(c)); }
  Task<Result<void>> warmup() { return pool_.warmup(); }

  Task<void> drain() override {
    co_await pool_.drain();
    const DatabasePtr d = database_;
    if (d->settings.is_memory) co_return;
    while (d->sessions.load(std::memory_order_acquire) > pool_.active_count()) co_await sleep(1);
    if (pool_.active_count() != 0) co_return; // somebody still uses it
    while (d->is_checkpointing.exchange(true, std::memory_order_acquire)) co_await sleep(1);
    in_other(d->pool, [d] {
      (void)sqlite3_close_v2(std::exchange(d->checkpointer, nullptr)); // nothing if there is none
      d->is_checkpointing.store(false, std::memory_order_release);
    });
    while (d->is_checkpointing.load(std::memory_order_acquire)) co_await sleep(1);
  }

private:
  DatabasePtr database_;
  ConnectionPool pool_;
};

class SqDriver final : public IDBDriver {
public:
  explicit SqDriver(OffloadPool &p) : pool_(p) {}
  [[nodiscard]] std::string_view driver_name() const noexcept override { return "sqlite"; }
  [[nodiscard]] bool accepts(std::string_view dsn) const noexcept override { return dsn.starts_with("sqlite://"); }
  Step<Result<std::unique_ptr<IConnectionPool>>> pool(std::string_view dsn, PoolConfig config) override {
    using R = Result<std::unique_ptr<IConnectionPool>>;
    if (!accepts(dsn) || dsn.contains('\0')) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    auto settings = Settings::parse(dsn, config);
    if (!settings) return R(std::unexpected(settings.error()));
    if (settings->is_memory) config.min_size = config.max_size = 1;
    auto pool = std::make_unique<SqPool>(std::make_shared<Database>(std::move(*settings), pool_), config);
    return [](std::unique_ptr<SqPool> p) -> Task<R> {
      if (auto r = co_await p->warmup(); !r) co_return std::unexpected(r.error());
      co_return std::move(p);
    }(std::move(pool));
  }

private:
  OffloadPool &pool_;
};

} // namespace

std::unique_ptr<IDBDriver> make_sqlite_driver(OffloadPool *threads) {
  return std::make_unique<SqDriver>(threads != nullptr ? *threads : common_threads());
}

} // namespace qbuem::db
