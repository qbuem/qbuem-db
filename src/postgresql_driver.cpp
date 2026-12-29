#include <qbuem/db/postgresql_driver.hpp>

#include "detail/dsn.hpp"
#include "detail/link.hpp"
#include "detail/md5.hpp"
#include "detail/pg_wire.hpp"
#include "detail/statement_cache.hpp"

#include <qbuem/core/offload_pool.hpp>
#include <qbuem/crypto/base64.hpp>
#include <qbuem/crypto/hmac.hpp>
#include <qbuem/crypto/pbkdf2.hpp>
#include <qbuem/crypto/random.hpp>
#include <qbuem/crypto/sha256.hpp>
#include <qbuem/db/connection_pool.hpp>
#include <qbuem/db/identifier.hpp>
#include <qbuem/net/dns.hpp>
#include <qbuem/net/tcp_stream.hpp>
#include <qbuem/net/unix_socket.hpp>
#ifdef QBUEM_DB_HAS_TLS
#include <qbuem/db/tls.hpp>
#endif

#include <array>
#include <mutex>
#include <netinet/in.h>
#include <optional>
#include <pwd.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace qbuem::db {
namespace {

using detail::kMostKept;
using detail::more;
using detail::must_send;
using detail::Running;
using detail::send_secure;
using detail::Until;
using pg::Columns;
using pg::Got;
using pg::Message;

constexpr size_t kStatements = 128;
constexpr size_t kLongestCached = size_t{16} * 1024;
constexpr size_t kMostUnread = size_t{1024} * 1024; ///< Of rows, for whom the next query waits.
constexpr uint32_t kGraceMs = 1000;                 ///< For the server, to report the time-out itself.

DbError error_of(std::string_view state, DbError otherwise) noexcept {
  if (state == "40001") return DbError::SerializationFailure;
  if (state == "40P01") return DbError::Deadlock;
  if (state == "55P03") return DbError::LockTimeout;
  if (state == "57014") return DbError::StatementTimeout;
  if (state == "23505" || state == "23P01") return DbError::UniqueViolation;
  if (state == "23503") return DbError::ForeignKeyViolation;
  if (state == "23502") return DbError::NotNullViolation;
  if (state == "23514") return DbError::CheckViolation;
  if (state == "25P02") return DbError::TransactionFailed;
  if (state.starts_with("28")) return DbError::AuthenticationFailed;
  if (state.starts_with("08") || state == "57P01" || state == "57P02" || state == "57P05") return DbError::ConnectionLost;
  return otherwise;
}

struct Prepared {
  std::string sql;
  std::string name;
  std::shared_ptr<const Columns> columns; ///< As they come with `formats`. Null: there are no rows.
  std::string formats;                    ///< For the Bind.
  bool is_ready = false;                  ///< The server knows it.
  bool was_sent = false;                  ///< So it may know it.
  bool was_used = false;
};
using PreparedPtr = std::shared_ptr<Prepared>;

class Rows;

/// One connection with the server, and what is under way on it.
struct Session : detail::Link {
  Session(TcpStream t, uint32_t timeout_ms, size_t statement_cache)
      : Link(std::move(t), timeout_ms == 0 ? 0 : timeout_ms + kGraceMs), statements(statement_cache) {}
  Session(const Session &) = delete;
  Session &operator=(const Session &) = delete;
  ~Session() {
    if (is_lost || is_running || !answer.is_over()) return;
    try {
      out.clear();
      { const Message terminate(out, 'X'); } // or the server logs an accident
      sent = 0;
      (void)flush();
    } catch (const std::bad_alloc &) { // so it does
    }
  }

  pg::Answer answer;
  const char *owes_begin = nullptr; ///< The server does not know of the transaction yet. The next command goes with this.
  bool owes_rollback = false;
  bool is_rolling_back = false; ///< The answer that nobody has read is the one to that.
  Rows *open = nullptr;         ///< Whoever is still to get the rest of the answer.
  detail::StatementCache<Prepared> statements;
  uint64_t named = 0;
  size_t bound_at = 0; ///< Where the parameters of the last statement are in `out`.
  size_t bound_size = 0;
  std::shared_ptr<const Columns> columns; ///< Of the last query that was not prepared.
  std::vector<std::string> closing;       ///< Names of statements that the server can forget.

  [[nodiscard]] bool in_transaction() const noexcept { return owes_begin != nullptr || answer.status != 'I'; }
  /// There is an answer nobody waits for. It has to be read before anything else.
  [[nodiscard]] bool is_unanswered() const noexcept { return !is_running && !answer.is_over(); }
  [[nodiscard]] ConnectionState state() const noexcept {
    if (is_lost) return ConnectionState::Closed;
    if (is_unanswered() && is_rolling_back) return ConnectionState::Idle; // the next one reads a few bytes first
    if (is_running || (is_unanswered() && !answer.has_all())) return ConnectionState::Active;
    return owes_rollback || in_transaction() ? ConnectionState::Transaction : ConnectionState::Idle;
  }

  /// The statement out of the cache, or a new one.
  PreparedPtr prepared(std::string_view sql) {
    PreparedPtr p;
    if (statements.is_on()) {
      p = statements.get(sql, [this](const Prepared &old) {
        if (old.is_ready) closing.push_back(old.name);
      });
    } else {
      p = std::make_shared<Prepared>();
      p->sql = sql;
    }
    if (p->name.empty()) p->name = "qdb_" + std::to_string(++named);
    return p;
  }

  /// After Got::Error or Got::Garbage.
  std::error_code fail(DbError otherwise) {
    if (answer.code.empty()) {
      lose("protocol error: " + answer.text);
      return DbError::ConnectionLost;
    }
    error = answer.text;
    const DbError e = answer.is_fatal ? DbError::ConnectionLost : error_of(answer.code, otherwise);
    // Without its BEGIN, what follows would not be in a transaction.
    if (e == DbError::ConnectionLost || answer.begin_failed) lose({});
    return is_lost ? DbError::ConnectionLost : e;
  }

  // ── Commands ───────────────────────────────────────────────────────────────

  /// What is sent begins with whatever has to be told before.
  void begin() {
    out.clear();
    if (out.capacity() > kMostKept) out.shrink_to_fit();
    for (const std::string &name : closing) Message(out, 'C').raw("S").text(name);
    if (owes_begin != nullptr) run_unnamed(owes_begin);
    has_begun_ = true;
  }
  /// Everything there is to a statement without parameters and rows.
  void run_unnamed(std::string_view sql) {
    using namespace std::string_view_literals;
    Message(out, 'P').text({}).text(sql).raw("\0\0"sv);
    Message(out, 'B').text({}).text({}).raw("\0\0\0\0\0\0"sv);
    Message(out, 'E').text({}).raw("\0\0\0\0"sv);
  }
  void end() {
    { const Message sync(out, 'S'); }
    send();
  }
  /// Until here nothing has changed: if there was no memory for the command, the next one tells the server what it has to know.
  void send() {
    bool begins = false;
    if (std::exchange(has_begun_, false)) {
      closing.clear();
      begins = std::exchange(owes_begin, nullptr) != nullptr;
    }
    is_rolling_back = false;
    answer.expect(begins);
    begin_to_send();
  }
  /// @param sql Empty for a ping.
  void command(std::string_view sql) {
    if (owes_begin == nullptr && !sql.empty()) { // in one message
      has_begun_ = false;
      out.clear();
      Message(out, 'Q').text(sql);
      return send();
    }
    begin();
    if (!sql.empty()) run_unnamed(sql);
    end();
  }

private:
  bool has_begun_ = false; ///< `out` has what begin() puts there.
};
using SessionPtr = std::shared_ptr<Session>;

/// `Answer::next()`, and `Garbage` also if the connection has ended.
Got take(Session &s) {
  const Got g = s.answer.next();
  if (g == Got::Nothing && s.broken) {
    (void)s.lost();
    return Got::Garbage;
  }
  return g;
}
std::error_code failure(Session &s, DbError otherwise) { return s.is_lost ? std::error_code(DbError::ConnectionLost) : s.fail(otherwise); }

/// Take what has come of an answer that nobody wants. True if that was all.
bool skip_answer(Session &s) noexcept {
  try {
    while (!s.answer.is_over() && !s.is_lost) {
      switch (take(s)) {
      case Got::Nothing: return false;
      case Got::Copy: s.lose("COPY is not supported"); break;
      case Got::Error:
      case Got::Garbage: (void)failure(s, DbError::QueryFailed); break;
      default: break;
      }
    }
  } catch (const std::bad_alloc &) {
    s.lose("no memory");
  }
  return true;
}
Task<std::error_code> skip(Session &s) {
  Running running(s);
  if (must_send(s))
    if (const auto e = co_await send_secure(s)) co_return s.lost(e);
  while (!skip_answer(s))
    if (const auto e = co_await more(s)) co_return s.lost(e);
  s.is_rolling_back = false;
  if (s.is_lost) co_return DbError::ConnectionLost;
  co_return std::error_code{};
}

/// Wait for the answer to a command that has no rows, and has been sent.
Task<std::error_code> finish(Session &s, DbError otherwise) {
  Running running(s);
  if (must_send(s))
    if (const auto e = co_await send_secure(s)) co_return s.lost(e);
  std::error_code failed;
  while (true) {
    switch (take(s)) {
    case Got::Nothing:
      if (const auto e = co_await more(s)) co_return s.lost(e);
      break;
    case Got::Copy: s.lose("COPY is not supported"); co_return DbError::ConnectionLost;
    case Got::Error:
    case Got::Garbage:
      failed = failure(s, otherwise);
      if (s.is_lost) co_return failed;
      break;
    case Got::Ready: co_return failed;
    default: break;
    }
  }
}

[[nodiscard]] bool needs_tidying(const Session &s) noexcept { return s.is_unanswered() || s.open != nullptr || s.owes_rollback; }
Task<std::error_code> read_on(Session &s);

/// Whatever has to be done before the session can take a command.
Task<std::error_code> tidy(Session &s) {
  if (s.open != nullptr)
    if (const auto e = co_await read_on(s)) co_return e;
  if (s.is_unanswered())
    if (const auto e = co_await skip(s)) co_return e;
  if (s.owes_rollback) {
    s.owes_begin = nullptr;
    const bool is_there = s.in_transaction();
    if (is_there) s.command("ROLLBACK"); // if that throws, it is still owed
    s.owes_rollback = false;
    if (is_there) {
      if (const auto e = co_await finish(s, DbError::TransactionFailed)) co_return e;
    }
  }
  co_return std::error_code{};
}
std::error_code usable(const Session &s) noexcept {
  if (s.is_lost) return DbError::ConnectionLost;
  if (s.is_running) return DbError::Busy;
  return {};
}

class Rows final : public IResultSet {
  class Row final : public IRow {
  public:
    [[nodiscard]] uint16_t column_count() const noexcept override { return static_cast<uint16_t>(row.values.size()); }
    [[nodiscard]] std::string_view column_name(uint16_t i) const noexcept override { return row.columns->name(i); }
    [[nodiscard]] Value get(uint16_t i) const noexcept override { return i < row.values.size() ? row.values[i] : Value(); }
    [[nodiscard]] Value get(std::string_view name) const noexcept override {
      for (uint16_t i = 0; i < column_count(); ++i)
        if (column_name(i) == name) return row.values[i];
      return null;
    }
    pg::RowValues row;
  };

public:
  Rows(SessionPtr s, std::shared_ptr<const Columns> columns) : s_(std::move(s)) {
    row_.row.set(std::move(columns));
    s_->open = this;
  }
  Rows(const Rows &) = delete;
  Rows &operator=(const Rows &) = delete;
  ~Rows() override {
    if (!is_attached()) return;
    s_->open = nullptr;
    s_->answer.in.unpin();
    // Often all of it is here already. If not, the next command on this connection has to read it.
    if (!s_->is_running) (void)skip_answer(*s_);
  }

  Step<const IRow *> next() override {
    if (is_over_) return static_cast<const IRow *>(nullptr);
    if (is_attached() && s_->is_running) {
      error_ = DbError::Busy;
      return static_cast<const IRow *>(nullptr);
    }
    if (qbuem::detail::io_turn_is_over()) return after_the_others(this); // many rows may have come at once
    ++qbuem::detail::t_immediate_io;
    if (const auto r = pull()) return *r;
    return wait(this);
  }
  [[nodiscard]] std::error_code error() const noexcept override { return error_; }
  [[nodiscard]] uint64_t affected_rows() const noexcept override { return affected_; }
  [[nodiscard]] uint64_t last_insert_id() const noexcept override { return 0; }

  /// Another thread may use the session next.
  void let_go() noexcept {
    try {
      if (detach()) return;
    } catch (const std::bad_alloc &) {
      s_->lose("no memory"); // some of the answer may be gone
    }
    lose(DbError::ConnectionLost);
  }
  /// The session is needed for something else. True if these rows can do without it.
  bool detach() {
    auto rest = s_->answer.split();
    if (!rest) return false;
    own_ = std::make_unique<pg::Answer>(std::move(*rest));
    s_->open = nullptr;
    return true;
  }
  void lose(std::error_code e) noexcept {
    error_ = e;
    if (is_attached()) s_->open = nullptr;
    is_over_ = true;
  }

private:
  [[nodiscard]] bool is_attached() const noexcept { return own_ == nullptr && !is_over_; }

  /// The next row, null at the end, or nothing if more has to come. After an exception there are no more: one would be missing.
  std::optional<const IRow *> pull() {
    try {
      return pull_one();
    } catch (...) {
      if (is_attached()) s_->lose("no memory");
      lose(std::make_error_code(std::errc::not_enough_memory));
      throw;
    }
  }
  std::optional<const IRow *> pull_one() {
    pg::Answer &a = own_ != nullptr ? *own_ : s_->answer;
    while (true) {
      switch (own_ != nullptr ? a.next() : take(*s_)) {
      case Got::Nothing:
        if (own_ == nullptr) return std::nullopt;
        return end();
      case Got::Row:
        if (row_.row.read(a.payload)) return &row_;
        if (own_ == nullptr) s_->lose("protocol error: a row that is none");
        error_ = DbError::ConnectionLost;
        return end();
      case Got::Done: affected_ = pg::count_in(a.tag); break;
      case Got::Ready: return end();
      case Got::Error:
      case Got::Garbage:
        error_ = own_ == nullptr ? failure(*s_, DbError::QueryFailed) : std::error_code(error_of(a.code, DbError::QueryFailed));
        if (own_ == nullptr && s_->is_lost) return end();
        break;
      default: break;
      }
    }
  }
  const IRow *end() noexcept {
    if (is_attached()) {
      s_->open = nullptr;
      s_->answer.in.unpin();
    }
    is_over_ = true;
    return nullptr;
  }
  static Task<const IRow *> after_the_others(Rows *self) {
    {
      const SessionPtr s = self->s_;
      std::optional<Running> running;
      if (self->own_ == nullptr) running.emplace(*s);
      co_await qbuem::detail::NextTurn{};
    }
    if (self->is_over_) co_return nullptr;
    if (const auto r = self->pull()) co_return *r;
    co_return co_await wait(self);
  }
  static Task<const IRow *> wait(Rows *self) {
    const SessionPtr s = self->s_;
    Running running(*s);
    while (true) {
      if (const auto e = co_await more(*s)) {
        self->lose(s->lost(e));
        co_return nullptr;
      }
      if (const auto r = self->pull()) co_return *r;
    }
  }

  SessionPtr s_;
  std::unique_ptr<pg::Answer> own_; ///< The rest of the answer, if the session went on without us.
  Row row_;
  std::error_code error_;
  uint64_t affected_ = 0;
  bool is_over_ = false;
};

/// Another query is to begin while somebody still holds the rows of the last. They must not
/// disappear: they are kept for them, but not without end. Beyond that it is the new query that fails.
Task<std::error_code> read_on(Session &s) {
  Running running(s);
  s.answer.in.pin(); // the row that they have been given last is in it
  while (s.open != nullptr && !s.open->detach()) {
    const size_t unread = s.answer.in.unread().size();
    if (unread > kMostUnread) {
      s.say("the rows of the last query have not all been read");
      co_return DbError::Busy;
    }
    if (s.broken || s.answer.has_all()) { // all, and no answer
      const auto e = s.lost();
      s.open->lose(e);
      co_return e;
    }
    if (const auto e = co_await more(s, unread)) {
      if (s.open != nullptr) s.open->lose(e);
      co_return s.lost(e);
    }
  }
  s.answer.in.unpin();
  co_return std::error_code{};
}

/// The result of a statement that gives no rows.
class NoRows final : public IResultSet {
public:
  explicit NoRows(uint64_t affected) noexcept : affected_(affected) {}
  Step<const IRow *> next() override { return static_cast<const IRow *>(nullptr); }
  [[nodiscard]] uint64_t affected_rows() const noexcept override { return affected_; }
  [[nodiscard]] uint64_t last_insert_id() const noexcept override { return 0; }

private:
  uint64_t affected_;
};

enum class Want : uint8_t { Rows, Count };
struct Outcome {
  std::unique_ptr<IResultSet> rows;
  uint64_t count = 0;
};

/// Send a statement, everything in one go: what is not prepared yet is prepared, bound and executed.
/// @param put Appends what `put_parameters()` makes.
template <typename F>
void send(Session &s, Prepared *p, std::string_view sql, F put) {
  using namespace std::string_view_literals;
  const std::string_view name = p != nullptr ? std::string_view(p->name) : std::string_view{};
  const bool is_ready = p != nullptr && p->is_ready;
  s.begin();
  // Whoever sent it before may have gone without the answer. The server does not mind if there is none.
  if (p != nullptr && !is_ready && p->was_sent) Message(s.out, 'C').raw("S").text(name);
  if (!is_ready) Message(s.out, 'P').text(name).text(sql).raw("\0\0"sv);
  if (p != nullptr && !is_ready) Message(s.out, 'D').raw("S").text(name); // for the next time
  {
    Message bind(s.out, 'B');
    bind.text({}).text(name);
    s.bound_at = s.out.size();
    put(s.out);
    s.bound_size = s.out.size() - s.bound_at;
    bind.raw(is_ready && p->columns != nullptr ? std::string_view(p->formats) : "\0\0"sv);
  }
  if (p == nullptr) Message(s.out, 'D').raw("P").text({});
  Message(s.out, 'E').text({}).raw("\0\0\0\0"sv);
  if (p != nullptr) p->was_sent = true;
  s.end();
}

/// The answer to a statement that has been sent.
/// @param begin The BEGIN in front of it, if there is one.
Task<Result<Outcome>> receive(SessionPtr s, PreparedPtr p, Want want, const char *begin) {
  Running running(*s);
  if (must_send(*s))
    if (const auto e = co_await send_secure(*s)) co_return std::unexpected(s->lost(e));
  bool may_be_outdated = p != nullptr && p->is_ready;
  std::shared_ptr<const Columns> columns = may_be_outdated ? p->columns : nullptr;
  Outcome all;
  std::error_code failed;
  while (true) {
    switch (take(*s)) {
    case Got::Nothing:
      if (const auto e = co_await more(*s)) co_return std::unexpected(s->lost(e));
      break;
    case Got::Parsed:
      if (p != nullptr) p->is_ready = true;
      break;
    case Got::Columns: {
      if (p != nullptr) p->columns = nullptr;
      if (!s->answer.has_columns) break;
      if (s->columns == nullptr || s->columns->definitions != s->answer.definitions) s->columns = pg::columns_of(s->answer.definitions);
      columns = s->columns;
      if (columns == nullptr) {
        s->lose("protocol error: a column that is none");
        co_return std::unexpected(make_error_code(DbError::ConnectionLost));
      }
      if (p != nullptr) p->columns = pg::binary(*columns, p->formats);
      break;
    }
    case Got::Row:
      if (want == Want::Count) break;
      if (columns == nullptr) {
        s->lose("protocol error: a row without columns");
        co_return std::unexpected(make_error_code(DbError::ConnectionLost));
      }
      s->answer.back();
      all.rows = std::make_unique<Rows>(s, std::move(columns));
      co_return all;
    case Got::Done: all.count = pg::count_in(s->answer.tag); break;
    case Got::Copy:
      s->lose("COPY is not supported");
      co_return std::unexpected(make_error_code(DbError::QueryFailed));
    case Got::Error:
    case Got::Garbage: {
      failed = failure(*s, DbError::QueryFailed);
      if (s->is_lost) co_return std::unexpected(failed);
      // A table was changed, or somebody has thrown the statement away: the server says so before it does anything.
      may_be_outdated = may_be_outdated && (s->answer.code == "0A000" || s->answer.code == "26000");
      if (may_be_outdated) {
        p->is_ready = false;
        s->closing.push_back(p->name);
      }
      break;
    }
    case Got::Ready: {
      if (!failed) {
        if (want == Want::Rows) all.rows = std::make_unique<NoRows>(all.count);
        co_return all;
      }
      if (!may_be_outdated || (s->in_transaction() && begin == nullptr)) co_return std::unexpected(failed);
      may_be_outdated = false;
      failed.clear();
      columns = nullptr;
      const std::string bound = s->out.substr(s->bound_at, s->bound_size);
      if (s->in_transaction()) {
        s->command("ROLLBACK");
        if (const auto e = co_await finish(*s, DbError::TransactionFailed)) co_return std::unexpected(e);
      }
      s->owes_begin = begin;
      send(*s, p.get(), p->sql, [&](std::string &out) { out += bound; });
      if (must_send(*s))
        if (const auto e = co_await send_secure(*s)) co_return std::unexpected(s->lost(e));
      break;
    }
    }
  }
}

/// A statement that something has to be done for first.
/// @param bound What `put_parameters()` has made.
Task<Result<Outcome>> run_later(SessionPtr s, PreparedPtr p, std::string sql, std::string bound, Want want) {
  if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
  const char *begin = s->owes_begin;
  send(*s, p.get(), p != nullptr ? p->sql : sql, [&](std::string &out) { out += bound; });
  co_return co_await receive(s, p, want, begin);
}

/// @param p Of an IStatement. For others it is looked up.
Task<Result<Outcome>> run(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> params, Want want, std::error_code &error) {
  error = usable(*s);
  if (!error && (!pg::can_send(params) || sql.contains('\0'))) error = DbError::InvalidArgument;
  if (error) return Task<Result<Outcome>>(nullptr);
  if (p == nullptr && s->statements.is_on() && sql.size() <= kLongestCached) {
    p = s->prepared(sql);
    if (!std::exchange(p->was_used, true)) p = nullptr; // what comes twice will come again
  }
  if (needs_tidying(*s)) {
    std::string bound;
    pg::put_parameters(bound, params);
    return run_later(s, std::move(p), std::string(sql), std::move(bound), want);
  }
  const char *begin = s->owes_begin;
  send(*s, p.get(), p != nullptr ? std::string_view(p->sql) : sql, [&](std::string &out) { pg::put_parameters(out, params); });
  return receive(s, std::move(p), want, begin);
}

Step<Result<std::unique_ptr<IResultSet>>> rows_of(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> params) {
  std::error_code error;
  auto task = run(s, std::move(p), sql, params, Want::Rows, error);
  if (error) return Result<std::unique_ptr<IResultSet>>(std::unexpected(error));
  return [](Task<Result<Outcome>> t) -> Task<Result<std::unique_ptr<IResultSet>>> {
    auto r = co_await t;
    if (!r) co_return std::unexpected(r.error());
    co_return std::move(r->rows);
  }(std::move(task));
}
Step<Result<uint64_t>> count_of(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> params) {
  std::error_code error;
  auto task = run(s, std::move(p), sql, params, Want::Count, error);
  if (error) return Result<uint64_t>(std::unexpected(error));
  return [](Task<Result<Outcome>> t) -> Task<Result<uint64_t>> {
    auto r = co_await t;
    if (!r) co_return std::unexpected(r.error());
    co_return r->count;
  }(std::move(task));
}

class PgStatement final : public IStatement {
public:
  PgStatement(SessionPtr s, PreparedPtr p) : s_(std::move(s)), p_(std::move(p)) {}
  PgStatement(const PgStatement &) = delete;
  PgStatement &operator=(const PgStatement &) = delete;
  ~PgStatement() override {
    if (p_.use_count() != 1 || !p_->is_ready) return;
    try {
      s_->closing.push_back(std::move(p_->name)); // it is not in the cache
    } catch (const std::bad_alloc &) { // the server keeps it until the connection ends
    }
  }
  Step<Result<std::unique_ptr<IResultSet>>> execute(std::span<const Value> params) override { return rows_of(s_, p_, {}, params); }
  Step<Result<uint64_t>> execute_dml(std::span<const Value> params) override { return count_of(s_, p_, {}, params); }

private:
  SessionPtr s_;
  PreparedPtr p_;
};

class PgTransaction final : public ITransaction {
public:
  explicit PgTransaction(SessionPtr s) : s_(std::move(s)) {}
  PgTransaction(const PgTransaction &) = delete;
  PgTransaction &operator=(const PgTransaction &) = delete;
  ~PgTransaction() override {
    if (is_over_ || s_->is_lost) return;
    if (s_->is_running || s_->is_unanswered() || s_->open != nullptr) {
      s_->owes_rollback = true;
      return;
    }
    if (std::exchange(s_->owes_begin, nullptr) != nullptr || !s_->in_transaction()) return;
    // Send it, and leave the few bytes of the answer to whoever is next.
    try {
      s_->command("ROLLBACK");
      s_->is_rolling_back = s_->sent == s_->out.size();
    } catch (const std::bad_alloc &) {
      s_->owes_rollback = true;
    }
  }

  Step<Result<void>> commit() override { return end(this, true); }
  Step<Result<void>> rollback() override { return end(this, false); }
  Step<Result<void>> savepoint(std::string_view name) override { return named("SAVEPOINT \"", name); }
  Step<Result<void>> rollback_to(std::string_view name) override { return named("ROLLBACK TO SAVEPOINT \"", name); }
  Step<Result<uint64_t>> execute(std::string_view sql, std::span<const Value> params) override {
    if (is_over_) return Result<uint64_t>(std::unexpected(make_error_code(DbError::TransactionFailed)));
    return count_of(s_, nullptr, sql, params);
  }

private:
  static Task<Result<void>> end(PgTransaction *self, bool commits) {
    if (self->is_over_) co_return std::unexpected(make_error_code(DbError::TransactionFailed));
    const SessionPtr s = self->s_;
    if (const auto e = usable(*s)) co_return std::unexpected(e);
    if (needs_tidying(*s))
      if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
    self->is_over_ = true; // whatever the answer: PostgreSQL ends the transaction
    if (std::exchange(s->owes_begin, nullptr) != nullptr) co_return Result<void>{}; // it never heard of it
    s->owes_rollback = true; // if there is no memory for the command
    s->command(commits ? "COMMIT" : "ROLLBACK");
    s->owes_rollback = false;
    if (const auto e = co_await finish(*s, DbError::TransactionFailed)) co_return std::unexpected(e);
    if (commits && s->answer.tag != "COMMIT") { // "ROLLBACK": a statement had failed before
      s->say("the transaction had failed, and was rolled back");
      co_return std::unexpected(make_error_code(DbError::TransactionFailed));
    }
    co_return Result<void>{};
  }
  Step<Result<void>> named(std::string_view what, std::string_view name) {
    if (!is_safe_ident(name)) return Result<void>(std::unexpected(make_error_code(DbError::InvalidArgument)));
    if (is_over_) return Result<void>(std::unexpected(make_error_code(DbError::TransactionFailed)));
    if (const auto e = usable(*s_)) return Result<void>(std::unexpected(e));
    return [](SessionPtr s, std::string sql) -> Task<Result<void>> {
      if (needs_tidying(*s))
        if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      s->command(sql);
      if (const auto e = co_await finish(*s, DbError::TransactionFailed)) co_return std::unexpected(e);
      co_return Result<void>{};
    }(s_, std::string(what).append(name) + '"');
  }

  SessionPtr s_;
  bool is_over_ = false;
};

class PgConnection final : public IConnection {
public:
  explicit PgConnection(SessionPtr s) : s_(std::move(s)) {}

  [[nodiscard]] ConnectionState state() const noexcept override { return s_ ? s_->state() : ConnectionState::Closed; }

  Step<Result<std::unique_ptr<IStatement>>> prepare(std::string_view sql) override {
    using R = Result<std::unique_ptr<IStatement>>;
    if (!s_) return R(std::unexpected(make_error_code(DbError::ConnectionLost)));
    if (const auto e = usable(*s_)) return R(std::unexpected(e));
    if (sql.contains('\0')) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    PreparedPtr p = s_->prepared(sql);
    if (p->is_ready) return R(std::make_unique<PgStatement>(s_, std::move(p)));
    return [](SessionPtr s, PreparedPtr q) -> Task<R> {
      using namespace std::string_view_literals;
      if (needs_tidying(*s))
        if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      s->begin();
      if (std::exchange(q->was_sent, true)) Message(s->out, 'C').raw("S").text(q->name); // see send()
      Message(s->out, 'P').text(q->name).text(q->sql).raw("\0\0"sv);
      Message(s->out, 'D').raw("S").text(q->name);
      s->end();
      const auto r = co_await receive(s, q, Want::Count, nullptr);
      if (!r) co_return std::unexpected(r.error() == DbError::QueryFailed ? make_error_code(DbError::PrepareStatementFailed) : r.error());
      co_return std::make_unique<PgStatement>(s, q);
    }(s_, std::move(p));
  }

  Step<Result<std::unique_ptr<IResultSet>>> query(std::string_view sql, std::span<const Value> params) override {
    if (!s_) return Result<std::unique_ptr<IResultSet>>(std::unexpected(make_error_code(DbError::ConnectionLost)));
    return rows_of(s_, nullptr, sql, params);
  }

  Step<Result<std::unique_ptr<ITransaction>>> begin(IsolationLevel level) override {
    using R = Result<std::unique_ptr<ITransaction>>;
    if (!s_) return R(std::unexpected(make_error_code(DbError::ConnectionLost)));
    if (const auto e = usable(*s_)) return R(std::unexpected(e));
    static constexpr std::array kBegin = {"BEGIN ISOLATION LEVEL READ UNCOMMITTED", "BEGIN ISOLATION LEVEL READ COMMITTED",
                                          "BEGIN ISOLATION LEVEL REPEATABLE READ", "BEGIN ISOLATION LEVEL SERIALIZABLE"};
    const auto i = static_cast<size_t>(level);
    if (i >= kBegin.size()) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    // The server hears of it together with the first statement.
    static const auto start = [](const SessionPtr &s, const char *sql) -> R {
      if (s->in_transaction()) { // PostgreSQL would only warn, and the inner end would be that of the outer
        s->say("there is a transaction already");
        return std::unexpected(make_error_code(DbError::Busy));
      }
      auto t = std::make_unique<PgTransaction>(s); // first: whoever does not get it cannot end it
      s->owes_begin = sql;
      return t;
    };
    if (!needs_tidying(*s_)) return start(s_, kBegin[i]);
    return [](SessionPtr s, const char *sql) -> Task<R> {
      if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      co_return start(s, sql);
    }(s_, kBegin[i]);
  }

  Step<Result<void>> close() override {
    s_.reset();
    return Result<void>{};
  }

  [[nodiscard]] Step<bool> ping() override {
    if (!s_ || usable(*s_)) return false;
    return [](SessionPtr s) -> Task<bool> {
      if (needs_tidying(*s) && co_await tidy(*s)) co_return false;
      s->command({});
      co_return !co_await finish(*s, DbError::ConnectionLost);
    }(s_);
  }
  void rest() noexcept override {
    if (!s_) return;
    if (s_->open != nullptr) s_->open->let_go();
    s_->leave_thread();
  }
  [[nodiscard]] std::string_view error_message() const noexcept override { return s_ ? std::string_view(s_->error) : std::string_view{}; }

private:
  SessionPtr s_;
};

// ─── Connecting ──────────────────────────────────────────────────────────────

enum class Tls : uint8_t { Unsaid, Disable, Allow, Prefer, Require, Verify };
enum class Role : uint8_t { Any, ReadWrite, ReadOnly, Primary, Standby };

using Digest = std::array<uint8_t, 32>;
/// What SCRAM makes of a password. It is meant to take long, so it is kept for the next connection.
struct Salted {
  std::string salt;
  uint32_t iterations = 0;
  Digest client{};
  Digest server{};
};

struct Settings {
  std::vector<std::pair<std::string, uint16_t>> hosts; ///< Or directories with a Unix socket.
  std::string user;
  std::string password;
  std::string database;
  std::string application = "qbuem-db";
  std::string options;
  Tls tls = Tls::Unsaid;
  Role role = Role::Any;
  size_t statement_cache = kStatements;
  uint32_t connect_timeout = 0;
  uint32_t query_timeout = 0;
#ifdef QBUEM_DB_HAS_TLS
  std::optional<TlsContext> context;
#endif
  mutable std::mutex mutex;
  mutable Salted salted;

  static Result<std::shared_ptr<const Settings>> parse(std::string_view dsn, const PoolConfig &config) {
    std::string &why = detail::connect_error();
    const auto fail = [&why](std::string text) {
      why = std::move(text);
      return std::unexpected(make_error_code(DbError::InvalidArgument));
    };
    auto d = detail::Dsn::of(dsn, why);
    if (!d) return std::unexpected(make_error_code(DbError::InvalidArgument));
    auto made = std::make_shared<Settings>();
    Settings &s = *made;
    s.hosts = std::move(d->others);
    s.hosts.emplace(s.hosts.begin(), std::move(d->host), d->port);
    s.user = d->user;
    s.password = d->password;
    s.database = d->path;
    s.connect_timeout = config.connect_timeout_ms;
    s.query_timeout = config.query_timeout_ms;
    std::string ca;
    std::string certificate;
    std::string key;
    // The names are those of libpq.
    for (const auto &[name, value] : d->parameters) {
      bool ok = true;
      if (name == "host") {
        s.hosts.resize(1);
        s.hosts[0].first = value;
      } else if (name == "port") ok = detail::Dsn::number(value, s.hosts[0].second) && s.hosts[0].second != 0;
      else if (name == "user") s.user = value;
      else if (name == "password") s.password = value;
      else if (name == "dbname") s.database = value;
      else if (name == "application_name") s.application = value;
      else if (name == "options") s.options = value;
      else if (name == "connect_timeout") {
        uint16_t seconds = 0;
        ok = detail::Dsn::number(value, seconds);
        if (seconds != 0) s.connect_timeout = uint32_t{seconds} * 1000;
      } else if (name == "statement_cache") ok = detail::Dsn::number(value, s.statement_cache) && s.statement_cache <= 100'000;
      else if (name == "sslrootcert") ca = value;
      else if (name == "sslcert") certificate = value;
      else if (name == "sslkey") key = value;
      else if (name == "sslmode") {
        if (value == "disable") s.tls = Tls::Disable;
        else if (value == "allow") s.tls = Tls::Allow;
        else if (value == "prefer") s.tls = Tls::Prefer;
        else if (value == "require") s.tls = Tls::Require;
        else if (value == "verify-full") s.tls = Tls::Verify;
        else if (value == "verify-ca") return fail("sslmode=verify-ca lets any server in that has a certificate: use verify-full");
        else ok = false;
      } else if (name == "target_session_attrs") {
        if (value == "any") s.role = Role::Any;
        else if (value == "read-write") s.role = Role::ReadWrite;
        else if (value == "read-only") s.role = Role::ReadOnly;
        else if (value == "primary") s.role = Role::Primary;
        else if (value == "standby") s.role = Role::Standby;
        else ok = false;
      } else {
        return fail("unknown parameter " + name);
      }
      if (!ok) return fail("wrong value of " + name);
    }
    for (auto &[host, port] : s.hosts) {
      if (host.empty()) host = "127.0.0.1";
      if (port == 0) port = 5432;
    }
    if (s.user.empty()) {
      const passwd *me = ::getpwuid(::geteuid()); // NOLINT(concurrency-mt-unsafe)
      if (me == nullptr) return fail("the DSN names no user");
      s.user = me->pw_name;
    }
    if (config.tls && s.tls < Tls::Require) s.tls = Tls::Require;
    if (!ca.empty() && s.tls != Tls::Verify) return fail("sslrootcert is for sslmode=verify-full");
    if (certificate.empty() != key.empty()) return fail("sslcert and sslkey belong together");
    if (s.tls == Tls::Disable) return made;
#ifdef QBUEM_DB_HAS_TLS
    TlsContext::Options options;
    options.verify = s.tls == Tls::Verify;
    if (ca != "system") options.ca_file = ca;
    options.cert_file = certificate;
    options.key_file = key;
    auto context = TlsContext::client(options);
    if (!context) return fail("TLS: " + context.error().message());
    s.context = std::move(*context);
#else
    if (s.tls >= Tls::Require) return fail("built without TLS");
#endif
    return made;
  }
};

std::unexpected<std::error_code> refused(DbError e, std::string why) {
  detail::connect_error() = std::move(why);
  return std::unexpected(make_error_code(e));
}
std::unexpected<std::error_code> refused(std::string why) { return refused(DbError::ConnectionFailed, std::move(why)); }
std::unexpected<std::error_code> no_server() { return refused("this is not a PostgreSQL server"); }

std::span<const uint8_t> bytes(std::string_view s) noexcept { return {reinterpret_cast<const uint8_t *>(s.data()), s.size()}; }

struct Heard {
  char type;
  std::string_view payload;
};
/// What the server says while there is no session yet. An error of its is one here, too.
Task<Result<Heard>> hear(Session &s) {
  Heard h{};
  while (true) {
    switch (s.answer.in.next(h.type, h.payload)) {
    case pg::Inbox::Got::Garbage: co_return no_server();
    case pg::Inbox::Got::Message:
      if (h.type == 'N') continue;
      if (h.type != 'E') co_return h;
      if (!s.answer.read_error(h.payload)) co_return no_server();
      co_return refused(s.answer.code.starts_with("28") ? DbError::AuthenticationFailed : DbError::ConnectionFailed, s.answer.text);
    case pg::Inbox::Got::Nothing: break;
    }
    if (s.broken) co_return refused("the server has closed the connection: " + s.broken.message());
    if (const auto e = co_await Until(detail::Exchange(s), detail::kNever)) co_return refused(e.message());
  }
}
/// Say something in return.
Task<std::error_code> tell(Session &s, char type, std::string_view payload) {
  s.out.clear();
  if (type != '\0') s.out += type;
  pg::store(s.out, static_cast<uint32_t>(payload.size() + 4));
  s.out += payload;
  s.sent = 0;
  (void)s.flush();
  if (must_send(s)) co_return co_await send_secure(s);
  co_return std::error_code{};
}

/// One byte, and not more: what follows belongs to TLS.
class OneByte {
public:
  static constexpr bool kKnowsNothing = true;
  OneByte(int fd, char &to) noexcept : fd_(fd), to_(&to) {}
  [[nodiscard]] int fd() const noexcept { return fd_; }
  uint64_t &ticket(EventType /*unused*/) noexcept { return none_ = 0; }
  detail::Need operator()(bool /*unused*/) const noexcept {
    while (true) {
      const ssize_t n = ::recv(fd_, to_, 1, MSG_DONTWAIT);
      if (n < 0 && errno == EINTR) continue;
      return n < 0 && qbuem::detail::would_block(errno) ? detail::Need::Read : detail::Need::Nothing;
    }
  }

private:
  int fd_;
  char *to_;
  uint64_t none_ = 0;
};

/// SCRAM-SHA-256 (RFC 5802, RFC 7677): both sides prove that they know the password, and nobody learns it.
class Scram {
public:
  explicit Scram(const Settings &settings) : settings_(&settings) {}
  /// Empty if there are no random numbers.
  std::string first() {
    const auto random = crypto::random_bytes<18>();
    if (!random) return {};
    nonce_ = crypto::base64_encode(*random);
    return "n,," + bare();
  }
  /// The proof, or empty if the server is not one.
  Task<std::string> proof(std::string challenge) {
    std::string_view nonce;
    std::string_view salt;
    uint32_t iterations = 0;
    for (std::string_view rest = challenge; !rest.empty();) {
      const size_t end = std::min(rest.find(','), rest.size());
      const std::string_view one = rest.substr(0, end);
      rest.remove_prefix(std::min(end + 1, rest.size()));
      if (one.starts_with("r=")) nonce = one.substr(2);
      else if (one.starts_with("s=")) salt = one.substr(2);
      else if (one.starts_with("i=") && !detail::Dsn::number(one.substr(2), iterations)) co_return std::string{};
    }
    const auto raw = crypto::base64_decode(salt);
    if (!nonce.starts_with(nonce_) || nonce.size() == nonce_.size() || !raw || raw->empty() || iterations == 0 || iterations > kMostIterations)
      co_return std::string{};
    const std::string said = "c=biws,r=" + std::string(nonce);
    const std::string all = bare() + ',' + std::string(challenge) + ',' + said;
    Salted keys;
    {
      const std::scoped_lock lock(settings_->mutex);
      if (settings_->salted.salt == *raw && settings_->salted.iterations == iterations) keys = settings_->salted;
    }
    if (keys.iterations == 0) {
      const auto make = [password = settings_->password, salt = *raw, iterations] {
        Salted k{.salt = salt, .iterations = iterations};
        Digest salted{};
        crypto::pbkdf2_hmac_sha256(bytes(password), bytes(salt), iterations, salted);
        k.client = crypto::hmac_sha256(salted, bytes("Client Key"));
        k.server = crypto::hmac_sha256(salted, bytes("Server Key"));
        return k;
      };
      if (iterations <= kFew) {
        keys = make();
      } else { // the other connections of this thread would have to wait
        static OffloadPool &pool = *new OffloadPool(1); // NOLINT(cppcoreguidelines-owning-memory)
        keys = co_await pool.run(make);
      }
      const std::scoped_lock lock(settings_->mutex);
      settings_->salted = keys;
    }
    Digest p = crypto::hmac_sha256(crypto::sha256(std::span<const uint8_t>(keys.client)), bytes(all));
    for (size_t i = 0; i < p.size(); ++i) p[i] ^= keys.client[i];
    expected_ = "v=" + crypto::base64_encode(crypto::hmac_sha256(keys.server, bytes(all)));
    co_return said + ",p=" + crypto::base64_encode(p);
  }
  /// Whether the server knows the password as well.
  bool is_proven(std::string_view last) noexcept {
    is_done_ = !expected_.empty() && last.size() == expected_.size() && crypto::detail::same_bytes(last.data(), expected_.data(), last.size());
    return is_done_;
  }
  [[nodiscard]] bool is_open() const noexcept { return !nonce_.empty() && !is_done_; }

private:
  static constexpr uint32_t kFew = 5000; ///< About 1 ms.
  static constexpr uint32_t kMostIterations = 10'000'000;
  [[nodiscard]] std::string bare() const { return "n=,r=" + nonce_; } // the name is in the message before
  const Settings *settings_;
  std::string nonce_;
  std::string expected_;
  bool is_done_ = false;
};

/// Up to the first ReadyForQuery.
Task<Result<void>> log_in(Session &s, const Settings &settings, bool is_private) {
  Scram scram(settings);
  bool is_in = false;
  bool is_standby = false;
  bool is_read_only = false;
  while (true) {
    const auto h = co_await hear(s);
    if (!h) co_return std::unexpected(h.error());
    pg::Reader r(h->payload);
    std::error_code e;
    if (h->type == 'S') {
      const auto name = r.text();
      const auto value = r.text();
      if (name == "in_hot_standby") is_standby = value == "on";
      if (name == "default_transaction_read_only") is_read_only = value == "on";
    } else if (h->type == 'Z' && is_in) {
      const Role role = settings.role;
      const bool is_wrong = (role == Role::ReadWrite && (is_standby || is_read_only)) || (role == Role::ReadOnly && !is_standby && !is_read_only) ||
                            (role == Role::Primary && is_standby) || (role == Role::Standby && !is_standby);
      if (is_wrong) co_return refused("the server is not what target_session_attrs asks for");
      co_return Result<void>{};
    } else if (h->type == 'R') {
      const auto kind = r.number<uint32_t>();
      if (!r.ok) co_return no_server();
      const std::string_view rest = r.take(r.left());
      switch (kind) {
      case 0:
        if (scram.is_open()) co_return refused(DbError::AuthenticationFailed, "the server has not proven that it knows the password");
        is_in = true;
        break;
      case 3:
        if (!is_private) co_return refused(DbError::AuthenticationFailed, "the server wants the password itself, for which TLS is required");
        e = co_await tell(s, 'p', settings.password + '\0');
        break;
      case 5: {
        if (rest.size() != 4) co_return no_server();
        const std::string once = detail::md5(settings.password + settings.user);
        e = co_await tell(s, 'p', "md5" + detail::md5(once + std::string(rest)) + '\0');
        break;
      }
      case 10: {
        if (!rest.contains(std::string_view("SCRAM-SHA-256\0", 14))) co_return refused(DbError::AuthenticationFailed, "the server offers no way to log in that is supported");
        const std::string first = scram.first();
        if (first.empty()) co_return refused("no random numbers");
        std::string text("SCRAM-SHA-256\0", 14);
        pg::store(text, static_cast<uint32_t>(first.size()));
        e = co_await tell(s, 'p', text + first);
        break;
      }
      case 11: {
        std::string proof;
        if (scram.is_open()) proof = co_await scram.proof(std::string(rest));
        if (proof.empty()) co_return refused(DbError::AuthenticationFailed, "a wrong challenge");
        e = co_await tell(s, 'p', proof);
        break;
      }
      case 12:
        if (!scram.is_proven(rest)) co_return refused(DbError::AuthenticationFailed, "the server does not know the password");
        break;
      default: co_return refused(DbError::AuthenticationFailed, "the server wants a way to log in that is not supported (" + std::to_string(kind) + ")");
      }
    } else if (h->type != 'K' && h->type != 'v') { // the key to cancel queries; a version
      co_return no_server();
    }
    if (e) co_return refused(e.message());
  }
}

Task<Result<SessionPtr>> open(const Settings &settings, const std::string &host, uint16_t port, Tls tls) {
  const bool is_socket = host.starts_with('/');
  TcpStream tcp;
  if (is_socket) {
    const std::string path = host + "/.s.PGSQL." + std::to_string(port);
    auto c = co_await UnixSocket::connect(path);
    if (!c) co_return refused(path + ": " + c.error().message());
    tcp = TcpStream(c->release());
  } else {
    auto c = co_await connect_tcp(host, port);
    if (!c) co_return refused(host + ": " + c.error().message());
    tcp = std::move(*c);
    tcp.set_nodelay(true);
    tcp.set_keepalive(true);
  }
  sockaddr_storage peer{};
  socklen_t size = sizeof(peer);
  (void)::getpeername(tcp.fd(), reinterpret_cast<sockaddr *>(&peer), &size);
  bool is_private = is_socket;
  if (peer.ss_family == AF_INET) is_private = (ntohl(reinterpret_cast<const sockaddr_in &>(peer).sin_addr.s_addr) >> 24U) == 127;
  if (peer.ss_family == AF_INET6) is_private = IN6_IS_ADDR_LOOPBACK(&reinterpret_cast<const sockaddr_in6 &>(peer).sin6_addr);
  // Within a machine nobody listens.
  if (tls == Tls::Unsaid) tls = is_private ? Tls::Disable : Tls::Prefer;

  const auto s = std::make_shared<Session>(std::move(tcp), settings.query_timeout, settings.statement_cache);
#ifdef QBUEM_DB_HAS_TLS
  if (!is_socket && tls >= Tls::Prefer) {
    std::string request;
    pg::store(request, uint32_t{80877103});
    if (const auto e = co_await tell(*s, '\0', request)) co_return refused(e.message());
    char answer = 0;
    if (const auto e = co_await Until(OneByte(s->fd, answer), detail::kNever)) co_return refused(e.message());
    if (answer == 'S') {
      s->leave_thread(); // TLS waits in its own way
      auto t = TlsTransport::over(*settings.context, std::move(s->tcp), host);
      if (!t) co_return refused("TLS: " + t.error().message());
      if (const auto r = co_await (*t)->handshake(); !r) co_return refused("TLS: " + r.error().message());
      s->secure = std::move(*t);
      is_private = true;
    } else if (answer != 'N') {
      co_return no_server();
    } else if (tls >= Tls::Require) {
      co_return refused("the server has no TLS");
    }
  }
#endif
  std::string hello;
  pg::store(hello, uint32_t{3} << 16U);
  const auto put = [&hello](std::string_view name, std::string_view value) {
    if (value.empty()) return;
    hello.append(name).append(1, '\0').append(value).append(1, '\0');
  };
  put("user", settings.user);
  put("database", settings.database);
  put("application_name", settings.application);
  put("options", settings.options);
  put("client_encoding", "UTF8");
  put("DateStyle", "ISO");
  hello += '\0';
  if (const auto e = co_await tell(*s, '\0', hello)) co_return refused(e.message());
  if (auto r = co_await log_in(*s, settings, is_private); !r) {
    // Which connections must have TLS, or must not, is up to the server.
    const bool other = s->answer.code == "28000";
    if (other && s->secure == nullptr && (tls == Tls::Disable || tls == Tls::Allow) && !is_socket && settings.tls != Tls::Disable)
      co_return co_await open(settings, host, port, Tls::Require);
    if (other && s->secure != nullptr && tls == Tls::Prefer) co_return co_await open(settings, host, port, Tls::Disable);
    co_return std::unexpected(r.error());
  }
  s->most_unread = SIZE_MAX;
  if (settings.query_timeout != 0) {
    s->command("SET statement_timeout = " + std::to_string(settings.query_timeout));
    if (co_await finish(*s, DbError::ConnectionFailed)) co_return refused(s->error);
  }
  co_return s;
}

#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized" // of the variant inside of a Step, which knows better
#endif
Task<Result<std::unique_ptr<IConnection>>> connect(std::shared_ptr<const Settings> settings) {
  Result<SessionPtr> s = std::unexpected(make_error_code(DbError::ConnectionFailed));
  std::string all;
  for (const auto &[host, port] : settings->hosts) {
    if (settings->connect_timeout == 0) {
      s = co_await open(*settings, host, port, settings->tls);
    } else {
      auto opening = with_timeout(open(*settings, host, port, settings->tls), std::chrono::milliseconds(settings->connect_timeout));
      s = co_await opening;
      if (!s && s.error() == std::errc::timed_out) s = refused(host + ": no connection in time");
    }
    if (s) co_return std::make_unique<PgConnection>(std::move(*s));
    all += (all.empty() ? "" : "\n") + detail::connect_error();
  }
  detail::connect_error() = all;
  co_return std::unexpected(s.error());
}
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif

class PgDriver final : public IDBDriver {
public:
  [[nodiscard]] std::string_view driver_name() const noexcept override { return "postgresql"; }
  [[nodiscard]] bool accepts(std::string_view dsn) const noexcept override {
    return dsn.starts_with("postgresql://") || dsn.starts_with("postgres://");
  }
  Step<Result<std::unique_ptr<IConnectionPool>>> pool(std::string_view dsn, PoolConfig config) override {
    using R = Result<std::unique_ptr<IConnectionPool>>;
    if (!accepts(dsn) || dsn.contains('\0')) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    auto settings = Settings::parse(dsn, config);
    if (!settings) return R(std::unexpected(settings.error()));
    auto pool = std::make_unique<ConnectionPool>(
        [s = std::move(*settings)] { return connect(s); }, config);
    return [](std::unique_ptr<ConnectionPool> p) -> Task<R> {
      if (auto r = co_await p->warmup(); !r) co_return std::unexpected(r.error());
      co_return std::move(p);
    }(std::move(pool));
  }
};

} // namespace

std::unique_ptr<IDBDriver> make_postgresql_driver() { return std::make_unique<PgDriver>(); }

} // namespace qbuem::db
