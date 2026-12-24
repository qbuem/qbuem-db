#include <qbuem/db/postgresql_driver.hpp>

#include "detail/numbers.hpp"
#include "detail/statement_cache.hpp"
#include "detail/until.hpp"

#include <qbuem/core/awaiters.hpp>
#include <qbuem/db/connection_pool.hpp>
#include <qbuem/db/identifier.hpp>
#include <qbuem/net/dns.hpp>

#include <libpq-fe.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <deque>
#include <netdb.h>
#include <optional>
#include <string>
#include <sys/socket.h>
#include <utility>
#include <vector>

namespace qbuem::db {
namespace {

using detail::Clock;
using detail::Need;
using detail::Until;

// The server's own types that are more than a text here (pg_type.dat; they never change).
constexpr Oid kBool = 16;
constexpr Oid kBytea = 17;
constexpr Oid kInt8 = 20;
constexpr Oid kInt2 = 21;
constexpr Oid kInt4 = 23;
constexpr Oid kOid = 26;
constexpr Oid kFloat4 = 700;
constexpr Oid kFloat8 = 701;

constexpr int kRowsAtOnce = 256;
constexpr size_t kStatements = 128;
constexpr size_t kLongestCached = 16 * 1024;
constexpr size_t kCloseAtOnce = 16; ///< Statements that are not needed any more are closed together.
constexpr size_t kMostUnread = size_t{1024} * 1024; ///< Of rows, for whom the next query waits.
constexpr uint32_t kGraceMs = 1000; ///< For the server, to report the time-out itself.

struct Clear {
  void operator()(PGresult *r) const noexcept { PQclear(r); }
};
using Res = std::unique_ptr<PGresult, Clear>;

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
  bool is_ready = false; ///< The server knows it.
  bool was_used = false;
};

class Statements : detail::StatementCache<Prepared> {
public:
  using StatementCache::is_on;
  using StatementCache::StatementCache;
  std::shared_ptr<Prepared> get(std::string_view sql) {
    return StatementCache::get(sql, [this](Prepared &p) {
      if (p.is_ready) unused.push_back(p.name);
    });
  }
  void name(Prepared &p) { p.name = "qdb_" + std::to_string(++named_); }
  std::vector<std::string> unused; ///< Names that the server still has to be told to forget.

private:
  uint64_t named_ = 0;
};

/// The parameters of a query as libpq wants them. The memory is kept for the next one.
class Params {
public:
  /// False if one of them cannot be sent.
  bool set(std::span<const Value> params) {
    values.clear();
    lengths.clear();
    formats.clear();
    text_.clear();
    if (params.size() > 65535) return false;
    size_t room = 0;
    for (const Value &v : params)
      room += v.is<std::string_view>() ? v.get<std::string_view>().size() + 1 : detail::kNumberSize;
    text_.resize(room); // now: pointers into it are kept
    char *at = text_.data();
    const auto put = [&](size_t n) {
      at[n] = '\0';
      values.push_back(at);
      lengths.push_back(static_cast<int>(n));
      formats.push_back(0);
      at += n + 1;
    };
    for (const Value &v : params) {
      switch (v.type()) {
      case Value::Type::Null:
        values.push_back(nullptr);
        lengths.push_back(0);
        formats.push_back(0);
        break;
      case Value::Type::Bool:
        *at = v.get<bool>() ? 't' : 'f';
        put(1);
        break;
      case Value::Type::Int64: put(detail::put_number(at, v.get<int64_t>())); break;
      case Value::Type::Float64: put(detail::put_number(at, v.get<double>())); break;
      case Value::Type::Text: {
        const auto s = v.get<std::string_view>();
        if (s.size() > INT32_MAX || s.contains('\0')) return false; // it would be cut off there
        if (!s.empty()) std::memcpy(at, s.data(), s.size());
        put(s.size());
        break;
      }
      case Value::Type::Blob: {
        const auto b = v.get<BufferView>();
        if (b.size() > INT32_MAX) return false;
        values.push_back(b.empty() ? "" : reinterpret_cast<const char *>(b.data()));
        lengths.push_back(static_cast<int>(b.size()));
        formats.push_back(1);
        break;
      }
      }
    }
    return true;
  }
  [[nodiscard]] int size() const noexcept { return static_cast<int>(values.size()); }
  std::vector<const char *> values;
  std::vector<int> lengths;
  std::vector<int> formats;

private:
  std::string text_;
};

class Rows;

/// One connection with the server, and what is under way on it.
struct Session {
  Session(PGconn *c, uint32_t timeout_ms, size_t statement_cache)
      : conn(c), timeout(timeout_ms == 0 ? 0 : timeout_ms + kGraceMs), statements(statement_cache) {}
  Session(const Session &) = delete;
  Session &operator=(const Session &) = delete;
  ~Session() {
    leave_thread();
    PQfinish(conn);
  }

  PGconn *conn;
  uint32_t timeout;
  uint64_t read_ticket = 0;
  uint64_t write_ticket = 0;
  bool is_running = false;    ///< A coroutine waits for an answer.
  bool is_unanswered = false; ///< Nobody waits for the rest of an answer. It has to be read before anything else.
  bool is_rolling_back = false; ///< That answer is the one to the ROLLBACK of a transaction nobody ended.
  bool owes_rollback = false;
  const char *owes_begin = nullptr; ///< The server does not know of the transaction yet. The next statement goes with this.
  /// Where the answer to those two is: libpq has them as a pipeline.
  enum class Pipe : uint8_t { None, Begin, Statement, Sync } pipe = Pipe::None;
  bool wants_rows = false; ///< Of the statement in the pipeline: in parts.
  bool is_flushing = false;
  bool is_lost = false;
  Rows *open = nullptr; ///< Whoever is still to get the rest of the answer.
  Statements statements;
  Params params;
  std::string error;

  /// Another one may be the next to use it, or to close it.
  void leave_thread() noexcept {
    if (Reactor *r = Reactor::current(); r != nullptr && (read_ticket != 0 || write_ticket != 0)) r->forget(PQsocket(conn));
    read_ticket = write_ticket = 0;
  }
  [[nodiscard]] bool in_transaction() const noexcept {
    if (owes_begin != nullptr) return true;
    const auto s = PQtransactionStatus(conn);
    return s == PQTRANS_INTRANS || s == PQTRANS_INERROR;
  }
  [[nodiscard]] bool in_transaction_or_busy() const noexcept { return owes_begin != nullptr || PQtransactionStatus(conn) != PQTRANS_IDLE; }
  [[nodiscard]] ConnectionState state() const noexcept {
    if (is_lost || PQstatus(conn) != CONNECTION_OK) return ConnectionState::Closed;
    if (is_unanswered && is_rolling_back) return ConnectionState::Idle; // the next one reads a few bytes first
    if (is_running || is_unanswered) return ConnectionState::Active;
    return owes_rollback || in_transaction() ? ConnectionState::Transaction : ConnectionState::Idle;
  }

  /// Give up. Whoever holds the other end notices, and nothing that arrives late is mixed up.
  void lose(std::string_view why) {
    if (!why.empty()) error = why;
    is_lost = true;
    is_unanswered = false;
    if (const int fd = PQsocket(conn); fd >= 0) ::shutdown(fd, SHUT_RDWR);
  }
  std::error_code lost(std::error_code e = {}) {
    if (e == std::errc::timed_out) {
      lose("no answer in time");
      return DbError::StatementTimeout;
    }
    if (!is_lost) lose(e ? std::string_view(e.message()) : std::string_view(PQerrorMessage(conn)));
    return DbError::ConnectionLost;
  }
  /// After a PQsend...(): true if it took it.
  bool sent(int ok) {
    if (ok == 0) return false;
    const int r = PQflush(conn);
    is_flushing = r == 1;
    return r >= 0;
  }
  std::error_code fail(const PGresult *r, DbError otherwise) {
    error = PQresultErrorMessage(r);
    const char *state = PQresultErrorField(r, PG_DIAG_SQLSTATE);
    const DbError e = error_of(state != nullptr ? state : "08006", otherwise); // without one it is from libpq itself
    if (e == DbError::ConnectionLost || PQstatus(conn) != CONNECTION_OK) {
      lose({});
      return DbError::ConnectionLost;
    }
    return e;
  }
  /// Read what has arrived of an answer nobody wants. True if that was all of it.
  bool skip_answer() {
    while (const auto r = take()) {
      if (*r == nullptr) return true;
      if (is_copy(r->get())) return false;
    }
    return false;
  }
  void in_parts() noexcept {
#ifdef LIBPQ_HAS_CHUNK_MODE
    (void)PQsetChunkedRowsMode(conn, kRowsAtOnce);
#else
    (void)PQsetSingleRowMode(conn);
#endif
  }
  /// The next result, null at the end of the answer, or nothing if it has not come yet.
  std::optional<Res> take() {
    while (PQisBusy(conn) == 0) {
      Res r(PQgetResult(conn));
      if (pipe == Pipe::None || PQstatus(conn) != CONNECTION_OK) return r;
      switch (pipe) {
      case Pipe::None: break;
      case Pipe::Begin:
        if (r == nullptr) {
          pipe = Pipe::Statement;
          if (wants_rows) in_parts();
        } else if (PQresultStatus(r.get()) != PGRES_COMMAND_OK) { // what follows would not be in a transaction
          lose(PQresultErrorMessage(r.get()));
          return r;
        }
        break;
      case Pipe::Statement:
        if (r != nullptr) return r;
        pipe = Pipe::Sync;
        break;
      case Pipe::Sync:
        if (PQresultStatus(r.get()) != PGRES_PIPELINE_SYNC) break;
        pipe = Pipe::None;
        if (PQexitPipelineMode(conn) == 0) lose(PQerrorMessage(conn));
        return Res();
      }
    }
    return std::nullopt;
  }
  static bool is_copy(const PGresult *r) noexcept {
    const auto s = PQresultStatus(r);
    return s == PGRES_COPY_IN || s == PGRES_COPY_OUT || s == PGRES_COPY_BOTH;
  }
};
using SessionPtr = std::shared_ptr<Session>;

/// Send the rest of the query, and read until a result is complete.
class Exchange {
public:
  static constexpr bool kKnowsNothing = false;
  /// @param is_first Of a query. Everything was read when the last one ended, so it is enough to
  ///                 wait for what comes, if the reactor has watched the socket since.
  Exchange(Session &s, bool is_first) noexcept : s_(&s), is_first_(is_first) {}
  [[nodiscard]] int fd() const noexcept { return PQsocket(s_->conn); }
  uint64_t &ticket(EventType t) noexcept { return t == EventType::Read ? s_->read_ticket : s_->write_ticket; }
  Need operator()(bool event) {
    PGconn *c = s_->conn;
    if (event && PQconsumeInput(c) == 0) return Need::Nothing; // PQgetResult() tells
    while (PQisBusy(c) != 0) {
      if (s_->is_flushing) {
        const int r = PQflush(c);
        if (r < 0) return Need::Nothing;
        s_->is_flushing = r == 1;
      }
      // libpq does not tell whether it has emptied the socket, and only then may one wait.
      if (event || !is_first_ || !is_watched()) {
        char byte = 0;
        const ssize_t n = ::recv(fd(), &byte, 1, MSG_PEEK | MSG_DONTWAIT);
        if (n >= 0 || !qbuem::detail::would_block(errno)) {
          if (n < 0 && errno == EINTR) continue;
          if (PQconsumeInput(c) == 0) return Need::Nothing;
          continue;
        }
      }
      return s_->is_flushing ? Need::Both : Need::Read;
    }
    return Need::Nothing;
  }

private:
  [[nodiscard]] bool is_watched() const noexcept {
    Reactor *r = Reactor::current();
    return r != nullptr && s_->read_ticket != 0 && r->is_watching(fd(), EventType::Read, s_->read_ticket);
  }
  Session *s_;
  bool is_first_;
};

/// Held while a coroutine uses the session. If it is destroyed half-way, the answer is still to come.
class Running {
public:
  explicit Running(Session &s) noexcept : s_(s) { s_.is_running = true; }
  Running(const Running &) = delete;
  Running &operator=(const Running &) = delete;
  ~Running() {
    s_.is_running = false;
    if (!is_over) s_.is_unanswered = !s_.is_lost;
  }
  bool is_over = false; ///< The server waits for the next query.

private:
  Session &s_;
};

auto answer(Session &s, bool is_first = false) { return Until(Exchange(s, is_first), detail::in_ms(s.timeout)); }

/// Read the rest of an answer.
Task<std::error_code> skip(Session &s) {
  while (!s.skip_answer()) {
    if (PQisBusy(s.conn) == 0) co_return s.lost(); // COPY: there is no way on from there
    if (const auto e = co_await answer(s)) co_return s.lost(e);
  }
  while (PGnotify *n = PQnotifies(s.conn)) PQfreemem(n); // or they would pile up
  if (PQstatus(s.conn) != CONNECTION_OK) co_return s.lost();
  s.is_unanswered = false;
  s.is_rolling_back = false;
  co_return std::error_code{};
}

/// Commands without parameters and rows, on a session that has nothing else to do. Gives the tag of the last.
Task<Result<std::string>> command(Session &s, std::string sql, DbError otherwise) {
  Running running(s);
  if (!s.sent(PQsendQuery(s.conn, sql.c_str()))) co_return std::unexpected(s.lost());
  std::error_code failed;
  std::string tag;
  for (bool is_first = true;; is_first = false) {
    if (const auto e = co_await answer(s, is_first)) co_return std::unexpected(s.lost(e));
    const Res r(PQgetResult(s.conn));
    if (r == nullptr) break;
    switch (PQresultStatus(r.get())) {
    case PGRES_COMMAND_OK: tag = PQcmdStatus(r.get()); break;
    case PGRES_TUPLES_OK:
    case PGRES_EMPTY_QUERY: break;
    default:
      failed = s.fail(r.get(), otherwise);
      if (s.is_lost) co_return std::unexpected(failed);
    }
  }
  running.is_over = true;
  if (failed) co_return std::unexpected(failed);
  co_return tag;
}

/// Whatever has to be done before the session can take a query.
[[nodiscard]] bool needs_tidying(const Session &s) noexcept {
  return s.is_unanswered || s.owes_rollback || s.statements.unused.size() >= kCloseAtOnce;
}
Task<std::error_code> read_on(Session &s);
Task<std::error_code> tidy(Session &s) {
  if (s.open != nullptr)
    if (const auto e = co_await read_on(s)) co_return e;
  if (s.is_unanswered) {
    Running running(s);
    if (const auto e = co_await skip(s)) co_return e;
    running.is_over = true;
  }
  if (std::exchange(s.owes_rollback, false) && std::exchange(s.owes_begin, nullptr) == nullptr && s.in_transaction())
    if (auto r = co_await command(s, "ROLLBACK", DbError::TransactionFailed); !r) co_return r.error();
  if (s.statements.unused.size() >= kCloseAtOnce && !s.in_transaction()) {
    std::string sql;
    for (const std::string &name : std::exchange(s.statements.unused, {})) sql += "DEALLOCATE " + name + ";";
    if (auto r = co_await command(s, std::move(sql), DbError::QueryFailed); !r && s.is_lost) co_return r.error();
  }
  co_return std::error_code{};
}
std::error_code usable(const Session &s) noexcept {
  if (s.state() == ConnectionState::Closed) return DbError::ConnectionLost;
  if (s.is_running) return DbError::Busy;
  return {};
}

uint8_t hex(char c) noexcept { return static_cast<uint8_t>(c <= '9' ? c - '0' : (c | 0x20) - 'a' + 10); }

class Rows final : public IResultSet {
  class Row final : public IRow {
  public:
    [[nodiscard]] uint16_t column_count() const noexcept override { return static_cast<uint16_t>(PQnfields(rows.get())); }
    [[nodiscard]] std::string_view column_name(uint16_t i) const noexcept override {
      const char *n = i < column_count() ? PQfname(rows.get(), i) : nullptr;
      return n != nullptr ? n : std::string_view{};
    }
    [[nodiscard]] Value get(uint16_t i) const noexcept override {
      const PGresult *r = rows.get();
      if (i >= column_count() || PQgetisnull(r, at, i) != 0) return null;
      const std::string_view text(PQgetvalue(r, at, i), static_cast<size_t>(PQgetlength(r, at, i)));
      switch (PQftype(r, i)) {
      case kBool: return text == "t";
      case kInt2:
      case kInt4:
      case kInt8:
      case kOid:
        if (int64_t v = 0; detail::to_int(text, v)) return v;
        break;
      case kFloat4:
      case kFloat8:
        if (double v = 0; detail::to_double(text, v)) return v;
        break;
      case kBytea: // see decode()
        return BufferView(reinterpret_cast<const uint8_t *>(text.data()), text.size() < 2 ? 0 : (text.size() - 2) / 2);
      default: break;
      }
      return text;
    }
    [[nodiscard]] Value get(std::string_view name) const noexcept override {
      for (uint16_t i = 0; i < column_count(); ++i)
        if (column_name(i) == name) return get(i);
      return null;
    }
    /// bytea comes as "\x0aff...". Its bytes are put in place of the text, once for each row.
    void decode() noexcept {
      for (int i = 0; i < PQnfields(rows.get()); ++i) {
        if (PQftype(rows.get(), i) != kBytea) continue;
        char *text = PQgetvalue(rows.get(), at, i);
        const int n = PQgetlength(rows.get(), at, i);
        for (int k = 0; 2 * k + 3 < n; ++k) text[k] = static_cast<char>(hex(text[2 * k + 2]) << 4U | hex(text[2 * k + 3]));
      }
    }
    bool next() noexcept {
      const int n = PQntuples(rows.get());
      at = std::min(at + 1, n);
      if (at == n) return false;
      if (has_bytes) decode();
      return true;
    }
    void set(Res r) noexcept {
      rows = std::move(r);
      at = -1;
      has_bytes = false;
      for (int i = 0; i < PQnfields(rows.get()); ++i) has_bytes = has_bytes || PQftype(rows.get(), i) == kBytea;
    }
    Res rows;
    int at = -1;
    bool has_bytes = false;
  };

public:
  /// @param more There may be more rows than these.
  Rows(SessionPtr s, Res r, bool more) : s_(std::move(s)), has_more_(more) {
    if (more) s_->open = this;
    else count(r.get());
    row_.set(std::move(r));
  }
  Rows(const Rows &) = delete;
  Rows &operator=(const Rows &) = delete;
  ~Rows() override {
    if (!has_more_) return;
    s_->open = nullptr;
    // Often all of it is here already. If not, the next query on this connection has to read it.
    if (!s_->is_running && s_->skip_answer()) s_->is_unanswered = false;
  }

  Step<const IRow *> next() override {
    if (row_.next()) return &row_;
    if (stash_.empty() && has_more_) {
      if (s_->is_running) {
        error_ = DbError::Busy;
        return static_cast<const IRow *>(nullptr);
      }
      if (!pull()) return wait(this);
    }
    return first_of_stash();
  }
  [[nodiscard]] std::error_code error() const noexcept override { return error_; }
  [[nodiscard]] uint64_t affected_rows() const noexcept override { return affected_; }
  [[nodiscard]] uint64_t last_insert_id() const noexcept override { return 0; }

  /// Take what has arrived. True if there are rows in the stash now, or no more to come.
  bool pull() {
    while (auto next = s_->take()) {
      Res r = std::move(*next);
      if (r == nullptr) {
        s_->is_unanswered = false;
        end();
        return true;
      }
      switch (PQresultStatus(r.get())) {
      case PGRES_SINGLE_TUPLE:
#ifdef LIBPQ_HAS_CHUNK_MODE
      case PGRES_TUPLES_CHUNK:
#endif
        count(r.get()); // the last one may have it
        keep(std::move(r));
        return true;
      case PGRES_TUPLES_OK: count(r.get()); break; // the last one, always without rows
      default:
        error_ = s_->fail(r.get(), DbError::QueryFailed);
        if (s_->is_lost) {
          end();
          return true;
        }
      }
    }
    return false;
  }
  /// Another thread may use the session next. The rows that have come are ours.
  void let_go() noexcept {
    if (s_->skip_answer()) s_->is_unanswered = false;
    else s_->is_unanswered = true;
    error_ = DbError::ConnectionLost;
    end();
  }
  /// How much memory the rows take that nobody has asked for.
  [[nodiscard]] size_t unread() const noexcept { return unread_; }
  void lose(std::error_code e) {
    error_ = s_->lost(e);
    end();
  }

private:
  static Task<const IRow *> wait(Rows *self) {
    const SessionPtr s = self->s_;
    Running running(*s);
    do
      if (const auto e = co_await answer(*s)) {
        self->lose(e);
        co_return nullptr;
      }
    while (!self->pull());
    running.is_over = !self->has_more_;
    co_return self->first_of_stash();
  }
  /// Before version 17 libpq has a result of 2 KB and more for each row: those that have to wait are put together.
  void keep(Res r) {
    constexpr int kTogether = 256;
    if (!stash_.empty() && PQntuples(r.get()) == 1 && PQntuples(stash_.back().get()) < kTogether) {
      PGresult *last = stash_.back().get();
      const size_t before = PQresultMemorySize(last);
      const int at = PQntuples(last);
      bool ok = true;
      for (int i = 0; ok && i < PQnfields(r.get()); ++i) {
        const bool is_null = PQgetisnull(r.get(), 0, i) != 0;
        ok = PQsetvalue(last, at, i, is_null ? nullptr : PQgetvalue(r.get(), 0, i), is_null ? -1 : PQgetlength(r.get(), 0, i)) != 0;
      }
      unread_ += PQresultMemorySize(last) - before;
      if (ok) return;
      if (PQntuples(last) > at) throw std::bad_alloc(); // half a row
    }
    unread_ += PQresultMemorySize(r.get());
    stash_.push_back(std::move(r));
  }
  const IRow *first_of_stash() noexcept {
    if (stash_.empty()) return nullptr;
    unread_ -= PQresultMemorySize(stash_.front().get());
    row_.set(std::move(stash_.front()));
    stash_.pop_front();
    return row_.next() ? &row_ : nullptr;
  }
  void end() noexcept {
    has_more_ = false;
    s_->open = nullptr;
  }
  void count(PGresult *r) noexcept {
    int64_t n = 0;
    if (detail::to_int(PQcmdTuples(r), n)) affected_ = static_cast<uint64_t>(n);
  }

  SessionPtr s_;
  Row row_;
  std::deque<Res> stash_; ///< The rows after those in `row_`.
  size_t unread_ = 0;
  std::error_code error_;
  uint64_t affected_ = 0;
  bool has_more_;
};

/// Another query is to begin while somebody still holds the rows of the last. They must not
/// disappear: they are kept for them, but not without end. Beyond that it is the new query that fails.
Task<std::error_code> read_on(Session &s) {
  Running running(s);
  while (s.open != nullptr && s.open->unread() <= kMostUnread) {
    if (s.open->pull()) continue;
    if (const auto e = co_await answer(s)) {
      if (s.open != nullptr) s.open->lose(e);
      co_return s.lost(e);
    }
  }
  running.is_over = s.open == nullptr && !s.is_unanswered;
  if (s.open == nullptr) co_return std::error_code{};
  s.error = "the rows of the last query have not all been read";
  co_return DbError::Busy;
}

enum class Want : uint8_t { Rows, Count };
using RowsOrCount = std::pair<std::unique_ptr<IResultSet>, uint64_t>;

/// Send a statement with the parameters that the session holds.
bool send(Session &s, const Prepared *p, const char *sql, Want want) {
  const Params &a = s.params;
  const char *begin = std::exchange(s.owes_begin, nullptr);
  if (begin != nullptr) {
    if (PQenterPipelineMode(s.conn) == 0 || PQsendQueryParams(s.conn, begin, 0, nullptr, nullptr, nullptr, nullptr, 0) == 0) return false;
    s.pipe = Session::Pipe::Begin;
    s.wants_rows = want == Want::Rows;
  }
  int ok = p != nullptr && p->is_ready
                     ? PQsendQueryPrepared(s.conn, p->name.c_str(), a.size(), a.values.data(), a.lengths.data(), a.formats.data(), 0)
                     : PQsendQueryParams(s.conn, sql, a.size(), nullptr, a.values.data(), a.lengths.data(), a.formats.data(), 0);
  if (ok != 0 && begin != nullptr) ok = PQpipelineSync(s.conn);
  else if (ok != 0 && want == Want::Rows) s.in_parts();
  return s.sent(ok);
}

/// Have the server prepare it.
Task<std::error_code> prepare_now(Session &s, Prepared &p, DbError otherwise) {
  if (p.name.empty()) s.statements.name(p);
  Running running(s);
  if (!s.sent(PQsendPrepare(s.conn, p.name.c_str(), p.sql.c_str(), 0, nullptr))) co_return s.lost();
  if (const auto e = co_await answer(s, true)) co_return s.lost(e);
  const Res r(PQgetResult(s.conn));
  std::error_code failed;
  if (PQresultStatus(r.get()) == PGRES_COMMAND_OK) p.is_ready = true;
  else failed = s.fail(r.get(), otherwise);
  if (!s.is_lost)
    if (const auto e = co_await skip(s); e && !failed) failed = e;
  running.is_over = true;
  co_return failed;
}

/// The answer to a statement that has been sent.
Task<Result<RowsOrCount>> receive(SessionPtr s, std::shared_ptr<Prepared> p, Want want) {
  for (bool again = false;; again = true) {
    Running running(*s);
    std::optional<Res> first;
    for (bool is_first = true; !(first = s->take()); is_first = false)
      if (const auto e = co_await answer(*s, is_first)) co_return std::unexpected(s->lost(e));
    if (s->is_lost) co_return std::unexpected(make_error_code(DbError::ConnectionLost));
    Res r = std::move(*first);
    const auto status = PQresultStatus(r.get());
    if (status == PGRES_SINGLE_TUPLE
#ifdef LIBPQ_HAS_CHUNK_MODE
        || status == PGRES_TUPLES_CHUNK
#endif
    )
      co_return RowsOrCount(std::make_unique<Rows>(s, std::move(r), true), 0);
    if (Session::is_copy(r.get())) {
      s->lose("COPY is not supported");
      co_return std::unexpected(make_error_code(DbError::QueryFailed));
    }
    std::error_code failed;
    if (status != PGRES_TUPLES_OK && status != PGRES_COMMAND_OK && status != PGRES_EMPTY_QUERY) {
      const char *code = PQresultErrorField(r.get(), PG_DIAG_SQLSTATE);
      const std::string_view state = code != nullptr ? code : "";
      failed = s->fail(r.get(), DbError::QueryFailed);
      if (s->is_lost) co_return std::unexpected(failed);
      // A table was changed, or somebody has thrown the statement away: the server says so before it does anything.
      const bool is_outdated = p != nullptr && p->is_ready && (state == "0A000" || state == "26000");
      if (is_outdated) {
        if (state == "0A000") s->statements.unused.push_back(p->name);
        p->is_ready = false;
        p->name.clear();
      }
      if (const auto e = co_await skip(*s)) co_return std::unexpected(e);
      if (is_outdated && !again && !s->in_transaction()) {
        running.is_over = true;
        if (!send(*s, nullptr, p->sql.c_str(), want)) co_return std::unexpected(s->lost());
        continue;
      }
      running.is_over = true;
      co_return std::unexpected(failed);
    }
    if (const auto e = co_await skip(*s)) co_return std::unexpected(e);
    running.is_over = true;
    if (want == Want::Rows) co_return RowsOrCount(std::make_unique<Rows>(s, std::move(r), false), 0);
    int64_t n = 0;
    (void)detail::to_int(PQcmdTuples(r.get()), n);
    co_return RowsOrCount(nullptr, static_cast<uint64_t>(n));
  }
}

/// Before what must fail together with the transaction.
Task<std::error_code> begin_now(Session &s) {
  if (s.owes_begin == nullptr) co_return std::error_code{};
  const auto r = co_await command(s, std::exchange(s.owes_begin, nullptr), DbError::TransactionFailed);
  if (r) co_return std::error_code{};
  if (!s.is_lost) s.lose({}); // what follows would not be in a transaction
  co_return r.error();
}

/// A statement that something has to be done for first. Its parameters are in the session.
Task<Result<RowsOrCount>> run_later(SessionPtr s, std::shared_ptr<Prepared> p, std::string sql, bool prepare, Want want) {
  if (needs_tidying(*s))
    if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
  if (prepare && !p->is_ready) {
    if (const auto e = co_await begin_now(*s)) co_return std::unexpected(e);
    if (const auto e = co_await prepare_now(*s, *p, DbError::QueryFailed)) co_return std::unexpected(e);
  }
  if (!send(*s, p.get(), p != nullptr ? p->sql.c_str() : sql.c_str(), want)) co_return std::unexpected(s->lost());
  co_return co_await receive(s, p, want);
}

/// @param p Of an IStatement. For others it is looked up.
Task<Result<RowsOrCount>> run(const SessionPtr &s, std::shared_ptr<Prepared> p, std::string_view sql, std::span<const Value> params,
                              Want want, std::error_code &error) {
  error = usable(*s);
  if (!error && (!s->params.set(params) || sql.contains('\0'))) error = DbError::InvalidArgument;
  if (error) return Task<Result<RowsOrCount>>(nullptr);
  bool prepare = p != nullptr;
  if (p == nullptr && s->statements.is_on() && sql.size() <= kLongestCached) {
    p = s->statements.get(sql);
    prepare = std::exchange(p->was_used, true); // what comes twice will come again
  }
  if (needs_tidying(*s) || (prepare && !p->is_ready)) return run_later(s, std::move(p), p == nullptr ? std::string(sql) : std::string(), prepare, want);
  const std::string text(p == nullptr ? sql : std::string_view{});
  if (!send(*s, p.get(), p != nullptr ? p->sql.c_str() : text.c_str(), want)) {
    error = s->lost();
    return Task<Result<RowsOrCount>>(nullptr);
  }
  return receive(s, std::move(p), want);
}

Step<Result<std::unique_ptr<IResultSet>>> rows_of(const SessionPtr &s, std::shared_ptr<Prepared> p, std::string_view sql,
                                                  std::span<const Value> params) {
  std::error_code error;
  auto task = run(s, std::move(p), sql, params, Want::Rows, error);
  if (error) return Result<std::unique_ptr<IResultSet>>(std::unexpected(error));
  return [](Task<Result<RowsOrCount>> t) -> Task<Result<std::unique_ptr<IResultSet>>> {
    auto r = co_await t;
    if (!r) co_return std::unexpected(r.error());
    co_return std::move(r->first);
  }(std::move(task));
}
Step<Result<uint64_t>> count_of(const SessionPtr &s, std::shared_ptr<Prepared> p, std::string_view sql, std::span<const Value> params) {
  std::error_code error;
  auto task = run(s, std::move(p), sql, params, Want::Count, error);
  if (error) return Result<uint64_t>(std::unexpected(error));
  return [](Task<Result<RowsOrCount>> t) -> Task<Result<uint64_t>> {
    auto r = co_await t;
    if (!r) co_return std::unexpected(r.error());
    co_return r->second;
  }(std::move(task));
}

class PgStatement final : public IStatement {
public:
  PgStatement(SessionPtr s, std::shared_ptr<Prepared> p) : s_(std::move(s)), p_(std::move(p)) {}
  Step<Result<std::unique_ptr<IResultSet>>> execute(std::span<const Value> params) override { return rows_of(s_, p_, {}, params); }
  Step<Result<uint64_t>> execute_dml(std::span<const Value> params) override { return count_of(s_, p_, {}, params); }

private:
  SessionPtr s_;
  std::shared_ptr<Prepared> p_;
};

class PgTransaction final : public ITransaction {
public:
  explicit PgTransaction(SessionPtr s) : s_(std::move(s)) {}
  PgTransaction(const PgTransaction &) = delete;
  PgTransaction &operator=(const PgTransaction &) = delete;
  ~PgTransaction() override {
    if (is_over_ || s_->state() == ConnectionState::Closed || !s_->in_transaction_or_busy()) return;
    if (s_->is_running || s_->is_unanswered) {
      s_->owes_rollback = true;
      return;
    }
    if (std::exchange(s_->owes_begin, nullptr) != nullptr) return;
    // Send it, and leave the few bytes of the answer to whoever is next.
    if (!s_->sent(PQsendQuery(s_->conn, "ROLLBACK"))) {
      s_->lose({});
      return;
    }
    s_->is_unanswered = true;
    s_->is_rolling_back = !s_->is_flushing;
  }

  Step<Result<void>> commit() override { return end(this, "COMMIT"); }
  Step<Result<void>> rollback() override { return end(this, "ROLLBACK"); }
  Step<Result<void>> savepoint(std::string_view name) override { return named("SAVEPOINT ", name); }
  Step<Result<void>> rollback_to(std::string_view name) override { return named("ROLLBACK TO SAVEPOINT ", name); }
  Step<Result<uint64_t>> execute(std::string_view sql, std::span<const Value> params) override {
    if (is_over_) return Result<uint64_t>(std::unexpected(make_error_code(DbError::TransactionFailed)));
    return count_of(s_, nullptr, sql, params);
  }

private:
  static Task<Result<void>> end(PgTransaction *self, const char *how) {
    if (self->is_over_) co_return std::unexpected(make_error_code(DbError::TransactionFailed));
    const SessionPtr s = self->s_;
    if (const auto e = usable(*s)) co_return std::unexpected(e);
    if (needs_tidying(*s))
      if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
    const bool commits = std::string_view(how) == "COMMIT";
    self->is_over_ = true; // whatever the answer: PostgreSQL ends the transaction
    if (std::exchange(s->owes_begin, nullptr) != nullptr) co_return Result<void>{}; // it never heard of it
    auto r = co_await command(*s, how, DbError::TransactionFailed);
    if (!r) co_return std::unexpected(r.error());
    if (commits && *r != "COMMIT") { // "ROLLBACK": a statement had failed before
      s->error = "the transaction had failed, and was rolled back";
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
      if (s->owes_begin != nullptr) sql = std::string(std::exchange(s->owes_begin, nullptr)) + ';' + sql;
      auto r = co_await command(*s, std::move(sql), DbError::TransactionFailed);
      if (!r) co_return std::unexpected(r.error());
      co_return Result<void>{};
    }(s_, std::string(what) + '"' + std::string(name) + '"');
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
    std::shared_ptr<Prepared> p;
    if (s_->statements.is_on()) {
      p = s_->statements.get(sql);
    } else {
      p = std::make_shared<Prepared>();
      p->sql = sql;
    }
    if (p->is_ready) return R(std::make_unique<PgStatement>(s_, std::move(p)));
    return [](SessionPtr s, std::shared_ptr<Prepared> q) -> Task<R> {
      if (needs_tidying(*s))
        if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      if (const auto e = co_await begin_now(*s)) co_return std::unexpected(e);
      if (const auto e = co_await prepare_now(*s, *q, DbError::PrepareStatementFailed)) co_return std::unexpected(e);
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
    if (!needs_tidying(*s_) && !s_->in_transaction()) {
      s_->owes_begin = kBegin[i];
      return R(std::make_unique<PgTransaction>(s_));
    }
    return [](SessionPtr s, const char *sql) -> Task<R> {
      if (needs_tidying(*s))
        if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      if (s->in_transaction()) { // PostgreSQL would only warn, and the inner end would be that of the outer
        s->error = "there is a transaction already";
        co_return std::unexpected(make_error_code(DbError::Busy));
      }
      s->owes_begin = sql;
      co_return std::make_unique<PgTransaction>(s);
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
      co_return (co_await command(*s, "", DbError::ConnectionLost)).has_value();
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

/// The settings out of a DSN.
class Settings {
public:
  static Result<Settings> parse(std::string dsn, const PoolConfig &config) {
    Settings s;
    // Ours, which libpq does not know.
    if (const auto q = dsn.find('?'); q != std::string::npos) {
      constexpr std::string_view kName = "statement_cache=";
      for (size_t at = q + 1; at < dsn.size();) {
        const size_t end = std::min(dsn.find('&', at), dsn.size());
        if (std::string_view(dsn).substr(at, end - at).starts_with(kName)) {
          int64_t n = -1;
          if (!detail::to_int(std::string_view(dsn).substr(at + kName.size(), end - at - kName.size()), n) || n < 0 || n > 100'000) {
            detail::connect_error() = "statement_cache is not a number";
            return std::unexpected(make_error_code(DbError::InvalidArgument));
          }
          s.statement_cache = static_cast<size_t>(n);
          dsn.erase(at, end - at + (end < dsn.size() ? 1 : 0));
        } else {
          at = end + 1;
        }
      }
      if (dsn.ends_with('&') || dsn.ends_with('?')) dsn.pop_back();
    }
    char *why = nullptr;
    const std::unique_ptr<PQconninfoOption, decltype(&PQconninfoFree)> all(PQconninfoParse(dsn.c_str(), &why), PQconninfoFree);
    if (all == nullptr) {
      detail::connect_error() = why != nullptr ? why : "out of memory";
      PQfreemem(why);
      return std::unexpected(make_error_code(DbError::InvalidArgument));
    }
    for (const PQconninfoOption *o = all.get(); o->keyword != nullptr; ++o)
      if (o->val != nullptr) s.values.emplace_back(o->keyword, o->val);
    s.add("client_encoding", "UTF8");
    s.add("fallback_application_name", "qbuem-db");
    s.add("gssencmode", "disable"); // looking for a ticket blocks
    if (config.tls) s.add("sslmode", "require");
    s.connect_timeout = config.connect_timeout_ms;
    s.query_timeout = config.query_timeout_ms;
    return s;
  }
  [[nodiscard]] const std::string *find(std::string_view name) const {
    for (const auto &[n, v] : values)
      if (n == name) return &v;
    return nullptr;
  }
  /// Unless there is one.
  void add(std::string_view name, std::string_view value) {
    if (find(name) == nullptr) values.emplace_back(name, value);
  }
  void set(std::string_view name, std::string value) {
    for (auto &[n, v] : values)
      if (n == name) {
        v = std::move(value);
        return;
      }
    values.emplace_back(name, std::move(value));
  }

  std::vector<std::pair<std::string, std::string>> values;
  size_t statement_cache = kStatements;
  uint32_t connect_timeout = 0;
  uint32_t query_timeout = 0;
};

std::vector<std::string> split(std::string_view s) {
  std::vector<std::string> all;
  for (size_t at = 0;;) {
    const size_t end = std::min(s.find(',', at), s.size());
    all.emplace_back(s.substr(at, end - at));
    if (end == s.size()) return all;
    at = end + 1;
  }
}

std::string numeric(const SocketAddr &a) {
  sockaddr_storage to{};
  socklen_t size = sizeof(to);
  a.to_sockaddr(to, size);
  std::array<char, NI_MAXHOST> text{};
  (void)::getnameinfo(reinterpret_cast<const sockaddr *>(&to), size, text.data(), text.size(), nullptr, 0, NI_NUMERICHOST);
  return text.data();
}

/// libpq would look up names itself, and block. Give it an address for each host.
Task<std::error_code> resolve(Settings &s) {
  const std::string *host = s.find("host");
  if (host == nullptr || host->empty() || s.find("hostaddr") != nullptr) co_return std::error_code{};
  const std::vector<std::string> hosts = split(*host);
  const std::string *port = s.find("port");
  const std::vector<std::string> ports = port != nullptr ? split(*port) : std::vector<std::string>{""};
  if (ports.size() != 1 && ports.size() != hosts.size()) co_return std::error_code{}; // libpq says it better
  std::string all_hosts;
  std::string all_addresses;
  std::string all_ports;
  std::error_code last;
  const auto add = [&](const std::string &h, const std::string &address, const std::string &p) {
    const std::string_view comma = all_hosts.empty() ? "" : ",";
    all_hosts.append(comma).append(h);
    all_addresses.append(comma).append(address);
    all_ports.append(comma).append(p);
  };
  for (size_t i = 0; i < hosts.size(); ++i) {
    const std::string &p = ports.size() == 1 ? ports[0] : ports[i];
    if (hosts[i].empty() || hosts[i][0] == '/' || hosts[i][0] == '@') { // a Unix socket
      add(hosts[i], "", p);
      continue;
    }
    const auto addresses = co_await DnsResolver::resolve_all(hosts[i], 0);
    if (!addresses) {
      last = addresses.error();
      detail::connect_error() = hosts[i] + ": " + last.message();
      continue;
    }
    for (const SocketAddr &a : *addresses) add(hosts[i], numeric(a), p);
  }
  if (all_hosts.empty()) co_return last;
  s.set("host", all_hosts);
  s.set("hostaddr", all_addresses);
  s.set("port", all_ports);
  co_return std::error_code{};
}

/// PQconnectPoll() until it has connected or failed.
class Connecting {
public:
  static constexpr bool kKnowsNothing = true;
  explicit Connecting(PGconn *c) noexcept : c_(c) {}
  [[nodiscard]] int fd() const noexcept { return PQsocket(c_); }
  uint64_t &ticket(EventType /*unused*/) noexcept { return none_ = 0; } // the socket may be another one each time
  Need operator()(bool event) {
    if (!event) return Need::Write; // as libpq wants it
    switch (PQconnectPoll(c_)) {
    case PGRES_POLLING_READING: return Need::Read;
    case PGRES_POLLING_WRITING: return Need::Write;
    default: return Need::Nothing;
    }
  }

private:
  PGconn *c_;
  uint64_t none_ = 0;
};

Task<Result<std::unique_ptr<IConnection>>> connect(std::shared_ptr<const Settings> settings) {
  Settings s = *settings;
  const auto deadline = detail::in_ms(s.connect_timeout);
  if (const auto e = co_await resolve(s)) co_return std::unexpected(make_error_code(DbError::ConnectionFailed));
  std::vector<const char *> names;
  std::vector<const char *> values;
  for (const auto &[n, v] : s.values) {
    names.push_back(n.c_str());
    values.push_back(v.c_str());
  }
  names.push_back(nullptr);
  values.push_back(nullptr);
  PGconn *c = PQconnectStartParams(names.data(), values.data(), 0);
  if (c == nullptr) co_return std::unexpected(std::make_error_code(std::errc::not_enough_memory));
  const auto session = std::make_shared<Session>(c, s.query_timeout, s.statement_cache);
  PQsetNoticeProcessor(c, [](void *, const char *) {}, nullptr); // it would print them
  (void)PQsetErrorVerbosity(c, PQERRORS_VERBOSE);                // with the code
  if (PQstatus(c) != CONNECTION_BAD)
    if (const auto e = co_await Until(Connecting(c), deadline)) {
      detail::connect_error() = e == std::errc::timed_out ? "no connection in time" : e.message();
      co_return std::unexpected(make_error_code(DbError::ConnectionFailed));
    }
  if (PQstatus(c) != CONNECTION_OK) {
    const std::string_view why = detail::connect_error() = PQerrorMessage(c);
    const bool is_auth = why.contains(" 28P01: ") || why.contains(" 28000: ") || PQconnectionNeedsPassword(c) != 0;
    co_return std::unexpected(make_error_code(is_auth ? DbError::AuthenticationFailed : DbError::ConnectionFailed));
  }
  (void)PQsetErrorVerbosity(c, PQERRORS_DEFAULT);
  if (PQsetnonblocking(c, 1) != 0) co_return std::unexpected(make_error_code(DbError::ConnectionFailed));
  std::string setup = "SET bytea_output = hex; SET datestyle = ISO";
  if (s.query_timeout != 0) setup += "; SET statement_timeout = " + std::to_string(s.query_timeout);
  if (auto r = co_await command(*session, std::move(setup), DbError::ConnectionFailed); !r) {
    detail::connect_error() = session->error;
    co_return std::unexpected(make_error_code(DbError::ConnectionFailed));
  }
  co_return std::make_unique<PgConnection>(session);
}

class PgDriver final : public IDBDriver {
public:
  [[nodiscard]] std::string_view driver_name() const noexcept override { return "postgresql"; }
  [[nodiscard]] bool accepts(std::string_view dsn) const noexcept override {
    return dsn.starts_with("postgresql://") || dsn.starts_with("postgres://");
  }
  Step<Result<std::unique_ptr<IConnectionPool>>> pool(std::string_view dsn, PoolConfig config) override {
    using R = Result<std::unique_ptr<IConnectionPool>>;
    if (!accepts(dsn) || dsn.contains('\0')) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    auto settings = Settings::parse(std::string(dsn), config);
    if (!settings) return R(std::unexpected(settings.error()));
    auto pool = std::make_unique<ConnectionPool>(
        [s = std::make_shared<const Settings>(std::move(*settings))] { return connect(s); }, config);
    return [](std::unique_ptr<ConnectionPool> p) -> Task<R> {
      if (auto r = co_await p->warmup(); !r) co_return std::unexpected(r.error());
      co_return std::move(p);
    }(std::move(pool));
  }
};

} // namespace

std::unique_ptr<IDBDriver> make_postgresql_driver() { return std::make_unique<PgDriver>(); }

} // namespace qbuem::db
