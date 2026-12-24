#include <qbuem/db/mysql_driver.hpp>

#include "detail/dsn.hpp"
#include "detail/mysql_wire.hpp"
#include "detail/placeholders.hpp"
#include "detail/sha1.hpp"
#include "detail/statement_cache.hpp"
#include "detail/until.hpp"

#include <qbuem/core/cancel.hpp>
#include <qbuem/core/transport.hpp>
#include <qbuem/crypto/sha256.hpp>
#include <qbuem/db/connection_pool.hpp>
#include <qbuem/db/identifier.hpp>
#include <qbuem/net/dns.hpp>
#include <qbuem/net/tcp_stream.hpp>
#include <qbuem/net/unix_socket.hpp>
#ifdef QBUEM_DB_HAS_TLS
#include <qbuem/transport/tls_transport.hpp>

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#endif

#include <cerrno>
#include <cmath>
#include <optional>
#include <string>
#include <sys/socket.h>
#include <utility>
#include <vector>

namespace qbuem::db {
namespace {

using detail::Need;
using detail::Until;
using mysql::Columns;
using mysql::Got;

constexpr size_t kStatements = 128;
constexpr size_t kMostKept = size_t{256} * 1024; ///< Of the memory for a command.
constexpr size_t kMostUnread = size_t{1024} * 1024; ///< Of rows, for whom the next command waits.
constexpr size_t kMostInATurn = size_t{1024} * 1024; ///< To read, before the others of the thread are asked.
constexpr uint32_t kGraceMs = 1000;              ///< For the server, to report the time-out itself.
constexpr int kSendFlags = MSG_DONTWAIT
#ifdef MSG_NOSIGNAL
                           | MSG_NOSIGNAL
#endif
    ;

DbError error_of(uint16_t code, DbError otherwise) noexcept {
  switch (code) {
  case 1213: return DbError::Deadlock;
  case 1020: return DbError::SerializationFailure; // MariaDB: the row has changed since the snapshot
  case 1205:
  case 3572: return DbError::LockTimeout; // NOWAIT
  case 1317:
  case 1969:
  case 3024: return DbError::StatementTimeout;
  case 1062:
  case 1169:
  case 1586: return DbError::UniqueViolation;
  case 1216:
  case 1217:
  case 1451:
  case 1452: return DbError::ForeignKeyViolation;
  case 1048:
  case 1364: return DbError::NotNullViolation;
  case 3819:
  case 4025: return DbError::CheckViolation;
  case 1044:
  case 1045:
  case 1698:
  case 3118: return DbError::AuthenticationFailed;
  case 1053:
  case 1153: // the server does not read on after a packet that is too large
  case 1927:
  case 3169:
  case 4031: return DbError::ConnectionLost;
  default: return otherwise;
  }
}

struct Prepared {
  std::string sql;
  detail::Placeholders text; ///< What the server gets, if there was a $1 to replace.
  std::shared_ptr<const Columns> columns;
  uint32_t id = 0;
  uint16_t parameters = 0;
  bool is_ready = false; ///< The server knows it.
  bool is_read = false;  ///< `text` is what it should be.
  std::vector<bool> were_numbers; ///< The parameters of the last time.
};
using PreparedPtr = std::shared_ptr<Prepared>;

class Rows;

/// One connection with the server, and what is under way on it.
struct Session {
  Session(TcpStream t, uint32_t timeout_ms, size_t statement_cache)
      : tcp(std::move(t)), fd(tcp.fd()), timeout(timeout_ms == 0 ? 0 : timeout_ms + kGraceMs), statements(statement_cache) {}
  Session(const Session &) = delete;
  Session &operator=(const Session &) = delete;
  ~Session() {
    owes_begin = false;
    if (!is_lost && !is_running && answer.is_over()) command('\x01'); // or the server counts it as an accident
    writing.reset();
    leave_thread();
  }

  TcpStream tcp; ///< Or a Unix socket: the same calls do for it.
  int fd;        ///< Of `tcp`, or of `secure` that has taken it over.
  std::unique_ptr<ITransport> secure; ///< TLS
  std::optional<Step<Result<size_t>>> writing; ///< A write with TLS that has to wait.
  uint32_t timeout;
  uint64_t read_ticket = 0;
  uint64_t write_ticket = 0;
  std::string out;
  size_t sent = 0;
  size_t at = 0; ///< Where the command begins in `out`, after others that have no answer.
  bool is_beginning = false; ///< The answer that comes first is the one to START TRANSACTION.
  bool is_prepare = false;   ///< And then the one to a prepare.
  uint8_t parts = 1; ///< Packets that the command consists of. The answer goes on counting.
  mysql::Answer answer;
  std::error_code broken;  ///< Of the socket.
  bool is_empty = false;   ///< The socket was, after the last read, and the reactor has watched it since.
  bool is_running = false; ///< A coroutine waits for an answer.
  bool is_lost = false;
  bool is_maria = false;
  // A transaction that `begin()` has made and nobody has ended.
  bool in_ours = false;
  bool owes_begin = false; ///< The server does not know of it yet. The next command tells it.
  bool is_doubtful = false;   ///< A statement has failed: is the transaction still there?
  bool is_undone = false;     ///< It is not.
  bool was_committed = false; ///< By a statement like CREATE. Another one has to begin.
  bool owes_rollback = false;
  bool is_rolling_back = false; ///< The answer that nobody has read is the one to that.
  std::optional<IsolationLevel> level;
  Rows *open = nullptr; ///< Whoever is still to get the rest of the answer.
  detail::StatementCache<Prepared> statements;
  std::shared_ptr<const Columns> columns; ///< Of the last query that was sent as text.
  std::vector<uint32_t> closing; ///< Statements that the server can forget.
  std::string error;

  void leave_thread() noexcept {
    if (Reactor *r = Reactor::current(); r != nullptr && (read_ticket != 0 || write_ticket != 0)) r->forget(fd);
    read_ticket = write_ticket = 0;
    is_empty = false;
    if (secure != nullptr) secure->leave_reactor();
  }
  [[nodiscard]] bool in_transaction() const noexcept { return in_ours || (answer.status & mysql::kInTransaction) != 0; }
  /// There is an answer nobody waits for. It has to be read before anything else.
  [[nodiscard]] bool is_unanswered() const noexcept { return !is_running && !answer.is_over(); }
  [[nodiscard]] ConnectionState state() const noexcept {
    if (is_lost) return ConnectionState::Closed;
    if (is_unanswered() && is_rolling_back) return ConnectionState::Idle; // the next one reads a few bytes first
    if (is_running || (is_unanswered() && !answer.has_all())) return ConnectionState::Active;
    return owes_rollback || in_transaction() ? ConnectionState::Transaction : ConnectionState::Idle;
  }

  /// Give up. Whoever holds the other end notices, and nothing that arrives late is mixed up.
  void lose(std::string_view why) {
    if (!why.empty()) error = why;
    is_lost = true;
    if (fd >= 0) ::shutdown(fd, SHUT_RDWR);
  }
  std::error_code lost(std::error_code e = {}) {
    if (e == std::errc::timed_out) {
      lose("no answer in time");
      return DbError::StatementTimeout;
    }
    if (!is_lost) lose(e ? e.message() : broken ? broken.message() : std::string("the connection is closed"));
    return DbError::ConnectionLost;
  }
  /// After Got::Error or Got::Garbage.
  std::error_code fail(DbError otherwise) {
    if (answer.code == 0) {
      lose("protocol error: " + answer.text);
      return DbError::ConnectionLost;
    }
    error = answer.text;
    const DbError e = answer.is_out_of_turn ? DbError::ConnectionLost : error_of(answer.code, otherwise);
    if (e == DbError::ConnectionLost) lose({});
    is_doubtful = is_doubtful || in_ours;
    if (e == DbError::Deadlock) is_undone = in_ours;
    return e;
  }
  /// After Got::Ok.
  void succeed() noexcept {
    if (in_ours && answer.is_over()) was_committed = (answer.status & mysql::kInTransaction) == 0;
  }

  // ── Commands ───────────────────────────────────────────────────────────────

  void begin() {
    out.clear();
    if (out.capacity() > kMostKept) out.shrink_to_fit();
    for (const uint32_t id : closing) { // there is no answer to these
      const size_t head = mysql::begin_packet(out);
      out += '\x19';
      mysql::store(out, id);
      (void)mysql::end_packet(out, head);
    }
    closing.clear();
    is_beginning = std::exchange(owes_begin, false);
    if (is_beginning) {
      const size_t head = mysql::begin_packet(out);
      out += "\x03START TRANSACTION";
      (void)mysql::end_packet(out, head);
    }
    at = mysql::begin_packet(out);
  }
  void end(bool prepare = false) {
    parts = mysql::end_packet(out, at);
    send(prepare);
  }
  void send(bool prepare = false) {
    sent = 0;
    is_rolling_back = false;
    answer.code = 0;
    if (is_beginning) {
      is_prepare = prepare;
      answer.expect(1, false);
    } else {
      answer.expect(parts, prepare);
    }
    (void)flush();
  }
  void command(char what, std::string_view text = {}) {
    begin();
    out += what;
    out += text;
    end(what == '\x16');
  }

  /// Send what the socket takes. False if it is full. With TLS see `send_secure()`.
  bool flush() {
    while (sent < out.size() && !writing) {
      if (secure != nullptr) {
        auto w = secure->write(std::as_bytes(std::span(out).subspan(sent)));
        if (!w.await_ready()) {
          writing.emplace(std::move(w));
          return true;
        }
        took(w.await_resume());
        continue;
      }
      const ssize_t n = ::send(fd, out.data() + sent, out.size() - sent, kSendFlags);
      if (n >= 0) took(static_cast<size_t>(n));
      else if (qbuem::detail::would_block(errno)) return false;
      else if (errno != EINTR) took(std::unexpected(std::error_code(errno, std::system_category())));
    }
    return true;
  }
  void took(const Result<size_t> &n) noexcept {
    if (n) {
      sent += *n;
      return;
    }
    broken = n.error(); // the server may have said why before
    is_empty = false;
    sent = out.size();
  }
};
using SessionPtr = std::shared_ptr<Session>;

/// Send the rest of the command, and read until there is a packet.
class Exchange {
public:
  static constexpr bool kKnowsNothing = false;
  /// @param beyond So many bytes are here already, and are not enough.
  explicit Exchange(Session &s, size_t beyond = 0) noexcept : s_(&s), beyond_(beyond) {}
  [[nodiscard]] int fd() const noexcept { return s_->fd; }
  uint64_t &ticket(EventType t) noexcept { return t == EventType::Read ? s_->read_ticket : s_->write_ticket; }

  Need operator()(bool event) {
    const Need more = s_->flush() ? Need::Read : Need::Both;
    size_t taken = 0;
    while (!s_->answer.in.has_next() || s_->answer.in.unread().size() <= beyond_) {
      if (taken >= kMostInATurn) return Need::Turn;
      if (!event && s_->is_empty && is_watched()) return more;
      event = false;
      const auto room = s_->answer.in.room();
      const bool watched = is_watched();
      const ssize_t n = s_->secure != nullptr ? read_secure(room) : ::recv(s_->fd, room.data(), room.size(), MSG_DONTWAIT);
      if (n > 0) {
        taken += static_cast<size_t>(n);
        s_->answer.in.received(static_cast<size_t>(n), static_cast<size_t>(n) == room.size());
        s_->is_empty = watched && s_->secure == nullptr && static_cast<size_t>(n) < room.size();
      } else if (n < 0 && errno == EINTR) {
        continue;
      } else if (n < 0 && qbuem::detail::would_block(errno) && !s_->broken) {
        return more;
      } else {
        if (!s_->broken) s_->broken = n == 0 ? std::make_error_code(std::errc::connection_reset) : std::error_code(errno, std::system_category());
        return Need::Nothing;
      }
    }
    return Need::Nothing;
  }

private:
  [[nodiscard]] bool is_watched() const noexcept {
    Reactor *r = Reactor::current();
    return r != nullptr && s_->read_ticket != 0 && r->is_watching(s_->fd, EventType::Read, s_->read_ticket);
  }
  /// In the way of recv().
  ssize_t read_secure(std::span<char> room) {
    qbuem::detail::t_immediate_io = 0; // it would say "not now" after many: we count ourselves
    auto now = s_->secure->read(std::as_writable_bytes(room));
    if (!now.await_ready()) { // OpenSSL has seen EAGAIN. The task has not begun.
      errno = EAGAIN;
      return -1;
    }
    const auto n = now.await_resume();
    if (n) return static_cast<ssize_t>(*n);
    s_->broken = n.error();
    errno = EPROTO;
    return -1;
  }
  Session *s_;
  size_t beyond_;
};

/// Held while a coroutine uses the session.
class Running {
public:
  explicit Running(Session &s) noexcept : s_(s), was_(std::exchange(s.is_running, true)) {}
  Running(const Running &) = delete;
  Running &operator=(const Running &) = delete;
  ~Running() { s_.is_running = was_; }

private:
  Session &s_;
  bool was_;
};

/// Wait until TLS has sent the command. Nothing can be read before that.
Task<std::error_code> send_secure(Session &s) {
  struct Guard { // destroyed half-way: a part of a record may be missing
    ~Guard() {
      if (session != nullptr) session->lose("given up while sending");
    }
    Session *session;
  } guard{&s};
  while (s.writing) {
    Result<size_t> n;
    if (s.timeout == 0) n = co_await *s.writing;
    else n = co_await with_timeout(std::move(*s.writing), std::chrono::milliseconds(s.timeout));
    s.writing.reset();
    if (!n) co_return n.error();
    s.took(n);
    (void)s.flush();
  }
  guard.session = nullptr;
  co_return std::error_code{};
}
[[nodiscard]] bool must_send(const Session &s) noexcept { return s.writing.has_value(); }

/// Until something has come. An error means that the time is up; `take()` tells about others.
auto more(Session &s, size_t beyond = 0) { return Until(Exchange(s, beyond), detail::in_ms(s.timeout)); }

/// `Answer::next()`, and `Garbage` also if the connection has ended.
Got take(Session &s) {
  Got g = s.answer.next();
  if (s.is_beginning && g != Got::Nothing) {
    s.is_beginning = false;
    if (g != Got::Ok || !s.answer.is_over()) { // what follows would not be in a transaction
      if (g == Got::Error) s.lose(s.answer.text);
      else (void)s.lost();
      return Got::Garbage;
    }
    s.answer.expect(s.parts, s.is_prepare);
    g = s.answer.next();
  }
  if (g == Got::Nothing && s.broken) {
    (void)s.lost();
    return Got::Garbage;
  }
  return g;
}
std::error_code failure(Session &s, DbError otherwise) { return s.is_lost ? std::error_code(DbError::ConnectionLost) : s.fail(otherwise); }

/// Take what has come of an answer that nobody wants. True if that was all.
bool skip_answer(Session &s) {
  while (!s.answer.is_over()) {
    switch (take(s)) {
    case Got::Nothing: return false;
    case Got::Prepared: s.closing.push_back(s.answer.statement); break;
    case Got::Ok: s.succeed(); break;
    case Got::Error:
    case Got::Garbage: (void)failure(s, DbError::QueryFailed); break;
    default: break;
    }
    if (s.is_lost) return true;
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
  while (true) {
    switch (take(s)) {
    case Got::Nothing:
      if (const auto e = co_await more(s)) co_return s.lost(e);
      continue;
    case Got::Error:
    case Got::Garbage: co_return failure(s, otherwise);
    default: break;
    }
    if (s.answer.is_over()) co_return std::error_code{};
  }
}

[[nodiscard]] bool needs_tidying(const Session &s) noexcept {
  return s.is_unanswered() || s.open != nullptr || s.owes_rollback || s.is_undone || s.is_doubtful || s.was_committed;
}
Task<std::error_code> read_on(Session &s);

/// Whatever has to be done before the session can take a command.
/// @param ends_ours The command ends the transaction: another one is not begun for it.
Task<std::error_code> tidy(Session &s, bool ends_ours = false) {
  if (s.open != nullptr)
    if (const auto e = co_await read_on(s)) co_return e;
  if (s.is_unanswered())
    if (const auto e = co_await skip(s)) co_return e;
  if (std::exchange(s.owes_rollback, false)) {
    s.in_ours = s.is_doubtful = s.is_undone = s.was_committed = s.owes_begin = false;
    s.command('\x03', "ROLLBACK");
    if (const auto e = co_await finish(s, DbError::TransactionFailed)) co_return e;
  }
  if (s.is_doubtful && !s.is_undone) {
    const uint16_t why = s.answer.code;
    std::string text = s.error;
    s.command('\x0e'); // a ping: the answer tells whether there is a transaction
    if (const auto e = co_await finish(s, DbError::ConnectionLost)) co_return e;
    s.error = std::move(text);
    s.is_doubtful = false;
    const bool is_there = (s.answer.status & mysql::kInTransaction) != 0;
    // Those undo it, if they do that much. Others have committed before they failed, such as a CREATE.
    if (!is_there && (why == 1205 || why == 1020)) s.is_undone = true;
    s.was_committed = !is_there && !s.is_undone;
  }
  if (s.is_undone) {
    if (ends_ours) co_return std::error_code{};
    s.error = "the transaction was undone by an error before";
    co_return DbError::TransactionFailed;
  }
  if (s.was_committed && !ends_ours) {
    s.owes_begin = true;
    s.was_committed = false;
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
    mysql::RowValues row;
  };

public:
  Rows(SessionPtr s, std::shared_ptr<const Columns> columns, bool is_binary) : s_(std::move(s)), is_binary_(is_binary) {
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
    if (const auto r = pull()) return *r;
    return wait(this);
  }
  [[nodiscard]] std::error_code error() const noexcept override { return error_; }
  [[nodiscard]] uint64_t affected_rows() const noexcept override { return count_; }
  [[nodiscard]] uint64_t last_insert_id() const noexcept override { return 0; }

  /// Another thread may use the session next.
  void let_go() {
    if (!detach()) lose(DbError::ConnectionLost);
  }
  /// The session is needed for something else. True if these rows can do without it.
  bool detach() {
    if (!s_->answer.has_all()) return false;
    own_ = std::make_unique<mysql::Answer>(std::move(s_->answer));
    s_->answer = mysql::Answer{};
    s_->answer.has_eof = own_->has_eof;
    s_->answer.status = own_->status; // of the last command: nothing has changed since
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

  /// The next row, null at the end, or nothing if more has to come.
  std::optional<const IRow *> pull() {
    mysql::Answer &a = own_ != nullptr ? *own_ : s_->answer;
    while (true) {
      const Got g = own_ != nullptr ? a.next() : take(*s_);
      switch (g) {
      case Got::Nothing:
        if (own_ == nullptr) return std::nullopt;
        return end();
      case Got::Row:
        if (is_first_) {
          ++count_;
          if (is_binary_ ? row_.row.read_binary(a.payload) : row_.row.read_text(a.payload)) return &row_;
          if (own_ == nullptr) s_->lose("protocol error: a row that is none");
          error_ = DbError::ConnectionLost;
          return end();
        }
        break; // of another result
      case Got::Ok:
        is_first_ = false;
        if (own_ == nullptr) s_->succeed();
        if (a.is_over()) return end();
        break;
      case Got::Error:
      case Got::Garbage:
        error_ = own_ == nullptr ? failure(*s_, DbError::QueryFailed) : std::error_code(error_of(a.code, DbError::QueryFailed));
        return end();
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
  std::unique_ptr<mysql::Answer> own_; ///< The rest of the answer, if the session went on without us.
  Row row_;
  std::error_code error_;
  uint64_t count_ = 0;
  bool is_binary_;
  bool is_first_ = true;
  bool is_over_ = false;
};

/// Another command is to begin while somebody still holds the rows of the last. They must not
/// disappear: they are kept for them, but not without end. Beyond that it is the new command that fails.
Task<std::error_code> read_on(Session &s) {
  Running running(s);
  s.answer.in.pin(); // the row that was returned last
  while (s.open != nullptr && !s.open->detach()) {
    if (s.answer.in.unread().size() > kMostUnread) {
      s.error = "the rows of the last query have not all been read";
      co_return DbError::Busy;
    }
    std::error_code e = co_await more(s, s.answer.in.unread().size());
    if (!e) e = s.broken;
    if (e) {
      const auto lost = s.lost(e);
      if (s.open != nullptr) s.open->lose(lost);
      co_return lost;
    }
  }
  s.answer.in.unpin();
  co_return std::error_code{};
}

enum class Want : uint8_t { Rows, Count };
struct Outcome {
  std::unique_ptr<IResultSet> rows;
  uint64_t count = 0;
  uint64_t last_id = 0;
};

/// The result of a statement that gives no rows.
class NoRows final : public IResultSet {
public:
  NoRows(uint64_t affected, uint64_t last_id) noexcept : affected_(affected), last_id_(last_id) {}
  Step<const IRow *> next() override { return static_cast<const IRow *>(nullptr); }
  [[nodiscard]] uint64_t affected_rows() const noexcept override { return affected_; }
  [[nodiscard]] uint64_t last_insert_id() const noexcept override { return last_id_; }

private:
  uint64_t affected_;
  uint64_t last_id_;
};

/// COM_STMT_EXECUTE without its head.
void put_execute(std::string &out, const Prepared &p, std::span<const Value> params) {
  out += '\x17';
  mysql::store(out, p.id);
  out.append("\0\1\0\0\0", 5); // no cursor, once
  mysql::put_parameters(out, params, p.text.order);
}

/// Have the server prepare it.
Task<std::error_code> prepare_now(Session &s, Prepared &p, DbError otherwise) {
  Running running(s);
  s.command('\x16', p.text.order.empty() ? p.sql : p.text.sql);
  if (must_send(s))
    if (const auto e = co_await send_secure(s)) co_return s.lost(e);
  while (true) {
    switch (take(s)) {
    case Got::Nothing:
      if (const auto e = co_await more(s)) co_return s.lost(e);
      break;
    case Got::Prepared:
      p.id = s.answer.statement;
      p.parameters = s.answer.parameters;
      p.is_ready = true;
      co_return std::error_code{};
    default: co_return failure(s, otherwise);
    }
  }
}

/// Whether there is a value for each placeholder.
bool fits(Session &s, const Prepared &p, size_t given) {
  size_t needed = p.parameters;
  if (!p.text.order.empty()) needed = size_t{*std::ranges::max_element(p.text.order)} + 1;
  else if (!p.is_ready) return true; // it is not known yet
  if (needed == given) return true;
  s.error = "the statement has " + std::to_string(needed) + " parameters, and " + std::to_string(given) + " were given";
  return false;
}

/// MySQL gives a parameter the type of its first value if nothing else tells, as in SELECT ?. From
/// then on a text would be made a number, and most are 0. The statement has to be prepared again.
void mind_types(Session &s, Prepared &p, std::span<const Value> params) {
  if (s.is_maria) return; // it looks at the types each time
  bool has_changed = false;
  p.were_numbers.resize(params.size());
  for (size_t i = 0; i < params.size(); ++i) {
    if (params[i].is_null()) continue;
    const bool is_text = params[i].is<std::string_view>() || params[i].is<BufferView>();
    has_changed = has_changed || (is_text && p.were_numbers[i]);
    p.were_numbers[i] = !is_text;
  }
  if (!has_changed || !p.is_ready) return;
  s.closing.push_back(p.id);
  p.is_ready = false;
}

/// The statement out of the cache, or a new one. Null if its placeholders cannot be.
PreparedPtr prepared(Session &s, std::string_view sql) {
  PreparedPtr p;
  if (s.statements.is_on()) {
    p = s.statements.get(sql, [&s](const Prepared &old) {
      if (old.is_ready) s.closing.push_back(old.id);
    });
  } else {
    p = std::make_shared<Prepared>();
    p->sql = sql;
  }
  if (p->is_read) return p;
  if (!detail::Placeholders::rewrite(sql, (s.answer.status & mysql::kNoBackslashEscapes) == 0, p->text)) return nullptr;
  if (p->text.order.empty()) p->text.sql = {}; // it is the same
  p->is_read = true;
  return p;
}

/// The answer to a statement that has been sent.
Task<Result<Outcome>> receive(SessionPtr s, PreparedPtr p, Want want) {
  Running running(*s);
  if (must_send(*s))
    if (const auto e = co_await send_secure(*s)) co_return std::unexpected(s->lost(e));
  std::shared_ptr<const Columns> columns;
  Outcome all;
  bool has_result = false;
  bool is_again = false;
  while (true) {
    switch (take(*s)) {
    case Got::Nothing:
      if (const auto e = co_await more(*s)) co_return std::unexpected(s->lost(e));
      break;
    case Got::Columns: {
      auto &known = p != nullptr ? p->columns : s->columns;
      if (known == nullptr || known->definitions != s->answer.definitions) known = mysql::columns_of(s->answer.definitions);
      columns = known;
      if (columns == nullptr) {
        s->lose("protocol error: a column that is none");
        co_return std::unexpected(make_error_code(DbError::ConnectionLost));
      }
      if (want == Want::Rows && !has_result) {
        all.rows = std::make_unique<Rows>(s, std::move(columns), p != nullptr);
        co_return all;
      }
      break;
    }
    case Got::Row:
      if (!has_result) ++all.count;
      break;
    case Got::Ok:
      s->succeed();
      if (!has_result && columns == nullptr) all.count = s->answer.affected;
      if (!has_result) all.last_id = s->answer.last_id;
      has_result = true;
      if (!s->answer.is_over()) break;
      if (want == Want::Rows) all.rows = std::make_unique<NoRows>(all.count, all.last_id);
      co_return all;
    case Got::Error:
      // Somebody has thrown the statement away, or its table has changed: the server says so before it does anything.
      if (p != nullptr && !is_again && (s->answer.code == 1243 || s->answer.code == 1615)) {
        is_again = true;
        if (s->answer.code == 1615) s->closing.push_back(p->id);
        std::string command = s->out.substr(s->at);
        const uint8_t parts = s->parts;
        if (const auto e = co_await prepare_now(*s, *p, DbError::QueryFailed)) co_return std::unexpected(e);
        std::string id;
        mysql::store(id, p->id);
        s->out = std::move(command.replace(5, 4, id)); // after the head and the kind of the command
        s->at = 0;
        s->parts = parts;
        s->send();
        if (must_send(*s))
          if (const auto e = co_await send_secure(*s)) co_return std::unexpected(s->lost(e));
        break;
      }
      [[fallthrough]];
    default: co_return std::unexpected(failure(*s, DbError::QueryFailed));
    }
  }
}

/// A statement that something has to be done for first.
/// @param text The SQL, or if there is a `p` what `put_execute()` has made, with an id that may be wrong.
Task<Result<Outcome>> run_later(SessionPtr s, PreparedPtr p, std::string text, size_t given, Want want) {
  if (needs_tidying(*s))
    if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
  if (p == nullptr) {
    s->command('\x03', text);
    co_return co_await receive(s, p, want);
  }
  if (!p->is_ready)
    if (const auto e = co_await prepare_now(*s, *p, DbError::QueryFailed)) co_return std::unexpected(e);
  std::error_code wrong;
  if (fits(*s, *p, given)) {
    std::string id;
    mysql::store(id, p->id);
    s->begin();
    s->out += text.replace(1, 4, id);
    s->end();
  } else {
    wrong = DbError::InvalidArgument;
  }
  if (!s->statements.is_on() && p.use_count() == 1) s->closing.push_back(p->id); // when this is over
  if (wrong) co_return std::unexpected(wrong);
  co_return co_await receive(s, p, want);
}

/// @param p Of an IStatement. For others it is looked up.
Task<Result<Outcome>> run(const SessionPtr &s, PreparedPtr p, std::string_view sql, std::span<const Value> params, Want want, std::error_code &error) {
  const auto wrong = [&](std::string why) {
    s->error = std::move(why);
    error = DbError::InvalidArgument;
    return Task<Result<Outcome>>(nullptr);
  };
  error = usable(*s);
  if (error) return Task<Result<Outcome>>(nullptr);
  if (params.size() > UINT16_MAX) return wrong("more than 65535 parameters");
  for (const Value &v : params)
    if (v.is<double>() && !std::isfinite(v.get<double>())) return wrong("there is no NaN and no infinity in MySQL");
  if (p == nullptr && !params.empty()) {
    p = prepared(*s, sql);
    if (p == nullptr) return wrong("wrong placeholders");
  }
  if (p != nullptr && !fits(*s, *p, params.size())) return wrong(std::move(s->error));
  if (p != nullptr) mind_types(*s, *p, params);
  const bool later = needs_tidying(*s) || (p != nullptr && !p->is_ready);
  if (p == nullptr) {
    if (later) return run_later(s, nullptr, std::string(sql), 0, want);
    s->command('\x03', sql);
  } else {
    if (later) {
      std::string text;
      put_execute(text, *p, params);
      return run_later(s, std::move(p), std::move(text), params.size(), want);
    }
    s->begin();
    put_execute(s->out, *p, params);
    s->end();
  }
  return receive(s, std::move(p), want);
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

class MyStatement final : public IStatement {
public:
  MyStatement(SessionPtr s, PreparedPtr p) : s_(std::move(s)), p_(std::move(p)) {}
  MyStatement(const MyStatement &) = delete;
  MyStatement &operator=(const MyStatement &) = delete;
  ~MyStatement() override {
    if (p_.use_count() == 1 && p_->is_ready) s_->closing.push_back(p_->id); // it is not in the cache
  }
  Step<Result<std::unique_ptr<IResultSet>>> execute(std::span<const Value> params) override { return rows_of(s_, p_, {}, params); }
  Step<Result<uint64_t>> execute_dml(std::span<const Value> params) override { return count_of(s_, p_, {}, params); }

private:
  SessionPtr s_;
  PreparedPtr p_;
};

class MyTransaction final : public ITransaction {
public:
  explicit MyTransaction(SessionPtr s) : s_(std::move(s)) {}
  MyTransaction(const MyTransaction &) = delete;
  MyTransaction &operator=(const MyTransaction &) = delete;
  ~MyTransaction() override {
    if (is_over_ || s_->is_lost) return;
    if (s_->is_running || s_->is_unanswered() || s_->open != nullptr) {
      s_->owes_rollback = true;
      return;
    }
    const bool has_begun = !s_->owes_begin;
    forget();
    if (!has_begun) return;
    // Send it, and leave the few bytes of the answer to whoever is next.
    s_->command('\x03', "ROLLBACK");
    s_->is_rolling_back = s_->sent == s_->out.size();
  }

  Step<Result<void>> commit() override { return end(this, true); }
  Step<Result<void>> rollback() override { return end(this, false); }
  Step<Result<void>> savepoint(std::string_view name) override { return named("SAVEPOINT `", name); }
  Step<Result<void>> rollback_to(std::string_view name) override { return named("ROLLBACK TO SAVEPOINT `", name); }
  Step<Result<uint64_t>> execute(std::string_view sql, std::span<const Value> params) override {
    if (is_over_) return Result<uint64_t>(std::unexpected(make_error_code(DbError::TransactionFailed)));
    return count_of(s_, nullptr, sql, params);
  }

private:
  void forget() const noexcept {
    s_->in_ours = s_->is_doubtful = s_->is_undone = s_->was_committed = s_->owes_begin = false;
    s_->answer.status &= static_cast<uint16_t>(~mysql::kInTransaction); // if no command follows
  }

  static Task<Result<void>> end(MyTransaction *self, bool commits) {
    if (self->is_over_) co_return std::unexpected(make_error_code(DbError::TransactionFailed));
    const SessionPtr s = self->s_;
    if (const auto e = usable(*s)) co_return std::unexpected(e);
    if (needs_tidying(*s))
      if (const auto e = co_await tidy(*s, true)) co_return std::unexpected(e);
    const bool undone = s->is_undone;
    const bool has_none = s->was_committed || s->owes_begin;
    self->is_over_ = true;
    self->forget();
    if (undone && commits) {
      s->error = "the transaction was undone by an error before";
      co_return std::unexpected(make_error_code(DbError::TransactionFailed));
    }
    if (undone || has_none) co_return Result<void>{}; // the server knows of none
    s->command('\x03', commits ? "COMMIT" : "ROLLBACK");
    if (const auto e = co_await finish(*s, DbError::TransactionFailed)) co_return std::unexpected(e);
    co_return Result<void>{};
  }
  Step<Result<void>> named(std::string_view what, std::string_view name) {
    if (!is_safe_ident(name)) return Result<void>(std::unexpected(make_error_code(DbError::InvalidArgument)));
    if (is_over_) return Result<void>(std::unexpected(make_error_code(DbError::TransactionFailed)));
    if (const auto e = usable(*s_)) return Result<void>(std::unexpected(e));
    return [](SessionPtr s, std::string sql) -> Task<Result<void>> {
      if (needs_tidying(*s))
        if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      s->command('\x03', sql);
      if (const auto e = co_await finish(*s, DbError::TransactionFailed)) co_return std::unexpected(e);
      s->succeed();
      co_return Result<void>{};
    }(s_, std::string(what).append(name) + '`');
  }

  SessionPtr s_;
  bool is_over_ = false;
};

class MyConnection final : public IConnection {
public:
  explicit MyConnection(SessionPtr s) : s_(std::move(s)) {}

  [[nodiscard]] ConnectionState state() const noexcept override { return s_ ? s_->state() : ConnectionState::Closed; }

  Step<Result<std::unique_ptr<IStatement>>> prepare(std::string_view sql) override {
    using R = Result<std::unique_ptr<IStatement>>;
    if (!s_) return R(std::unexpected(make_error_code(DbError::ConnectionLost)));
    if (const auto e = usable(*s_)) return R(std::unexpected(e));
    PreparedPtr p = prepared(*s_, sql);
    if (p == nullptr) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    if (p->is_ready) return R(std::make_unique<MyStatement>(s_, std::move(p)));
    return [](SessionPtr s, PreparedPtr q) -> Task<R> {
      if (needs_tidying(*s))
        if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      if (const auto e = co_await prepare_now(*s, *q, DbError::PrepareStatementFailed)) co_return std::unexpected(e);
      co_return std::make_unique<MyStatement>(s, q);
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
    if (level > IsolationLevel::Serializable) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    // The server hears of it together with the first statement.
    if (!needs_tidying(*s_) && !s_->in_transaction() && s_->level == level) {
      s_->in_ours = s_->owes_begin = true;
      return R(std::make_unique<MyTransaction>(s_));
    }
    return [](SessionPtr s, IsolationLevel l) -> Task<R> {
      if (needs_tidying(*s))
        if (const auto e = co_await tidy(*s)) co_return std::unexpected(e);
      if (s->in_transaction()) { // MySQL would commit it
        s->error = "there is a transaction already";
        co_return std::unexpected(make_error_code(DbError::Busy));
      }
      if (s->level != l) {
        static constexpr std::array<std::string_view, 4> kLevels = {"READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"};
        s->level.reset();
        s->command('\x03', std::string("SET SESSION TRANSACTION ISOLATION LEVEL ").append(kLevels[static_cast<size_t>(l)]));
        if (const auto e = co_await finish(*s, DbError::TransactionFailed)) co_return std::unexpected(e);
        s->level = l;
      }
      s->in_ours = s->owes_begin = true;
      co_return std::make_unique<MyTransaction>(s);
    }(s_, level);
  }

  Step<Result<void>> close() override {
    s_.reset();
    return Result<void>{};
  }

  [[nodiscard]] Step<bool> ping() override {
    if (!s_ || usable(*s_)) return false;
    return [](SessionPtr s) -> Task<bool> {
      if (needs_tidying(*s) && co_await tidy(*s)) co_return false;
      s->command('\x0e');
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

enum class Tls : uint8_t { Disabled, Preferred, Required, Verify };

struct Settings {
  std::string host = "127.0.0.1";
  uint16_t port = 3306;
  std::string socket;
  std::string user;
  std::string password;
  std::string database;
  std::optional<Tls> tls;
  bool public_key_retrieval = false;
  size_t statement_cache = kStatements;
  uint32_t connect_timeout = 0;
  uint32_t query_timeout = 0;
#ifdef QBUEM_DB_HAS_TLS
  std::optional<TlsContext> context;
#endif

  static Result<Settings> parse(std::string_view dsn, const PoolConfig &config) {
    std::string &why = detail::connect_error();
    const auto fail = [&why](std::string text) {
      why = std::move(text);
      return std::unexpected(make_error_code(DbError::InvalidArgument));
    };
    const auto d = detail::Dsn::of(dsn, why);
    if (!d) return std::unexpected(make_error_code(DbError::InvalidArgument));
    Settings s;
    if (!d->host.empty()) s.host = d->host;
    if (d->port != 0) s.port = d->port;
    s.user = d->user;
    s.password = d->password;
    s.database = d->path;
    std::string ca;
    for (const auto &[name, value] : d->parameters) {
      bool ok = true;
      if (name == "socket") s.socket = value;
      else if (name == "ca") ca = value;
      else if (name == "public_key_retrieval") ok = is_bool(value, s.public_key_retrieval);
      else if (name == "statement_cache") ok = detail::Dsn::number(value, s.statement_cache) && s.statement_cache <= 16'382; // what a server allows
      else if (name == "ssl") { // of versions before 3
        bool on = false;
        ok = is_bool(value, on);
        s.tls = on ? Tls::Required : Tls::Disabled;
      } else if (name == "tls") {
        if (value == "disabled") s.tls = Tls::Disabled;
        else if (value == "preferred") s.tls = Tls::Preferred;
        else if (value == "required") s.tls = Tls::Required;
        else if (value == "verify") s.tls = Tls::Verify;
        else ok = false;
      } else {
        return fail("unknown parameter " + name);
      }
      if (!ok) return fail("wrong value of " + name);
    }
    if (config.tls && s.tls.value_or(Tls::Disabled) < Tls::Required) s.tls = Tls::Required;
    if (!ca.empty() && s.tls != Tls::Verify) return fail("ca is for tls=verify");
    s.connect_timeout = config.connect_timeout_ms;
    s.query_timeout = config.query_timeout_ms;
    if (!s.socket.empty() || s.tls == Tls::Disabled) return s;
#ifdef QBUEM_DB_HAS_TLS
    TlsContext::Options options;
    options.verify = s.tls == Tls::Verify;
    options.ca_file = ca;
    auto context = TlsContext::client(options);
    if (!context) return fail("TLS: " + context.error().message());
    s.context = std::move(*context);
#else
    if (s.tls.value_or(Tls::Preferred) >= Tls::Required) return fail("built without TLS");
#endif
    return s;
  }

private:
  static bool is_bool(std::string_view s, bool &to) noexcept {
    to = s == "true" || s == "1";
    return to || s == "false" || s == "0";
  }
};

std::unexpected<std::error_code> refused(DbError e, std::string why) {
  detail::connect_error() = std::move(why);
  return std::unexpected(make_error_code(e));
}
std::unexpected<std::error_code> refused(std::string why) { return refused(DbError::ConnectionFailed, std::move(why)); }

/// What the server says while there is no session yet. An error of its is one here, too.
Task<Result<std::string_view>> hear(Session &s) {
  std::string_view p;
  while (true) {
    switch (s.answer.in.next(p)) {
    case mysql::Inbox::Got::Garbage: co_return refused("this is not a MySQL server");
    case mysql::Inbox::Got::Packet: {
      if (p.empty()) co_return refused("this is not a MySQL server");
      if (p[0] != '\xFF') co_return p;
      mysql::Reader r(p.substr(1));
      const auto code = r.number<uint16_t>();
      if (r.left() >= 6 && *r.at == '#') (void)r.take(6);
      const bool is_auth = error_of(code, DbError::ConnectionFailed) == DbError::AuthenticationFailed;
      co_return refused(is_auth ? DbError::AuthenticationFailed : DbError::ConnectionFailed, std::string(r.take(r.left())));
    }
    case mysql::Inbox::Got::Nothing: break;
    }
    if (s.broken) co_return refused("the server has closed the connection: " + s.broken.message());
    if (const auto e = co_await Until(Exchange(s), detail::kNever)) co_return refused(e.message());
  }
}
/// Say something in return.
Task<std::error_code> tell(Session &s, std::string_view payload) {
  s.out.clear();
  const size_t at = mysql::begin_packet(s.out);
  s.out += payload;
  s.answer.in.set_sequence(mysql::end_packet(s.out, at, s.answer.in.sequence()));
  s.sent = 0;
  (void)s.flush();
  if (must_send(s)) co_return co_await send_secure(s);
  co_return std::error_code{};
}

std::string_view chars(std::span<const uint8_t> s) noexcept { return {reinterpret_cast<const char *>(s.data()), s.size()}; }

constexpr std::string_view kNative = "mysql_native_password";
constexpr std::string_view kSha2 = "caching_sha2_password";
constexpr std::string_view kClear = "mysql_clear_password";

/// A proof that we know the password, for this `nonce` only.
std::string proof(std::string_view plugin, std::string_view password, std::string_view nonce) {
  if (password.empty()) return {};
  const auto with = [](auto a, const auto &b) {
    for (size_t i = 0; i < a.size(); ++i) a[i] ^= b[i];
    return std::string(chars(a));
  };
  if (plugin == kNative) {
    const auto once = detail::sha1(password);
    const auto twice = detail::sha1(once);
    return with(once, detail::sha1(std::string(nonce).append(chars(twice))));
  }
  const auto once = crypto::sha256(password);
  const auto twice = crypto::sha256(once);
  return with(once, crypto::sha256(std::string(chars(twice)).append(nonce)));
}

/// For a server that does not remember us, over a connection that anybody may read.
std::string encrypt_password(std::string_view password, std::string_view nonce, std::string_view key) {
#ifdef QBUEM_DB_HAS_TLS
  std::string text(password);
  text += '\0';
  for (size_t i = 0; i < text.size() && !nonce.empty(); ++i) text[i] = static_cast<char>(text[i] ^ nonce[i % nonce.size()]);
  const std::unique_ptr<BIO, decltype(&BIO_free)> bio(BIO_new_mem_buf(key.data(), static_cast<int>(key.size())), BIO_free);
  const std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> pkey(PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr), EVP_PKEY_free);
  const std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx(pkey ? EVP_PKEY_CTX_new(pkey.get(), nullptr) : nullptr, EVP_PKEY_CTX_free);
  std::string result(1024, '\0');
  size_t n = result.size();
  const bool ok = ctx != nullptr && EVP_PKEY_encrypt_init(ctx.get()) == 1 && EVP_PKEY_CTX_set_rsa_padding(ctx.get(), RSA_PKCS1_OAEP_PADDING) == 1 &&
                  EVP_PKEY_encrypt(ctx.get(), reinterpret_cast<unsigned char *>(result.data()), &n,
                                   reinterpret_cast<const unsigned char *>(text.data()), text.size()) == 1;
  ERR_clear_error();
  result.resize(ok ? n : 0);
  return result;
#else
  (void)password, (void)nonce, (void)key;
  return {};
#endif
}

struct Greeting {
  std::string version;
  std::string plugin;
  std::string nonce;
  uint32_t capabilities = 0;

  bool read(std::string_view p) {
    mysql::Reader r(p);
    if (r.number<uint8_t>() != 10) return false;
    version = r.until_zero();
    (void)r.number<uint32_t>(); // the number of the connection
    nonce = r.take(8);
    (void)r.number<uint8_t>();
    capabilities = r.number<uint16_t>();
    (void)r.number<uint8_t>(); // character set
    (void)r.number<uint16_t>();
    capabilities |= uint32_t{r.number<uint16_t>()} << 16U;
    const size_t length = r.number<uint8_t>();
    (void)r.take(10);
    if (!r.ok) return false;
    nonce += r.take(std::min(r.left(), std::max<size_t>(13, length > 8 ? length - 8 : 0)));
    if (nonce.ends_with('\0')) nonce.pop_back();
    plugin = r.until_zero();
    return true;
  }
};

/// Up to the OK of the server.
Task<Result<void>> log_in(Session &s, const Settings &settings, std::string plugin, std::string nonce, bool is_private, bool is_local) {
  while (true) {
    const auto p = co_await hear(s);
    if (!p) co_return std::unexpected(p.error());
    mysql::Reader r(*p);
    const auto kind = r.number<uint8_t>();
    if (kind == 0) {
      (void)r.length();
      (void)r.length();
      s.answer.status = r.number<uint16_t>();
      co_return Result<void>{};
    }
    std::error_code e;
    if (kind == 0xFE) {
      plugin = r.until_zero();
      nonce = r.take(r.left());
      if (nonce.ends_with('\0')) nonce.pop_back();
      if (plugin == kNative || plugin == kSha2) e = co_await tell(s, proof(plugin, settings.password, nonce));
      else if (plugin == kClear && is_private) e = co_await tell(s, settings.password + '\0');
      else co_return refused(DbError::AuthenticationFailed, "the server wants to authenticate with " + (plugin.empty() ? "an old password" : plugin) +
                                                                (plugin == kClear ? ", for which TLS is required" : ", which is not supported"));
    } else if (kind == 1 && plugin == kSha2) {
      const std::string_view what = r.take(r.left());
      if (what == "\x03") continue; // it remembers us
      if (what == "\x04") {
        if (is_private) {
          e = co_await tell(s, settings.password + '\0');
        } else if (is_local || settings.public_key_retrieval) {
          e = co_await tell(s, "\x02");
        } else {
          co_return refused(DbError::AuthenticationFailed, "this server wants the password itself, which takes tls=required or public_key_retrieval=true");
        }
      } else {
        const std::string secret = encrypt_password(settings.password, nonce, what);
        if (secret.empty()) co_return refused(DbError::AuthenticationFailed, "the password cannot be encrypted with the key of the server");
        e = co_await tell(s, secret);
      }
    } else {
      co_return refused("this is not a MySQL server");
    }
    if (e) co_return refused(e.message());
  }
}

Task<Result<SessionPtr>> open(const Settings &settings) {
  TcpStream tcp;
  if (!settings.socket.empty()) {
    auto c = co_await UnixSocket::connect(settings.socket);
    if (!c) co_return refused(settings.socket + ": " + c.error().message());
    tcp = TcpStream(c->release());
  } else {
    auto c = co_await connect_tcp(settings.host, settings.port);
    if (!c) co_return refused(settings.host + ": " + c.error().message());
    tcp = std::move(*c);
    tcp.set_nodelay(true);
    tcp.set_keepalive(true);
  }
  sockaddr_storage peer{};
  socklen_t size = sizeof(peer);
  (void)::getpeername(tcp.fd(), reinterpret_cast<sockaddr *>(&peer), &size);
  bool is_local = peer.ss_family == AF_UNIX;
  if (peer.ss_family == AF_INET) is_local = (ntohl(reinterpret_cast<const sockaddr_in &>(peer).sin_addr.s_addr) >> 24U) == 127;
  if (peer.ss_family == AF_INET6) is_local = IN6_IS_ADDR_LOOPBACK(&reinterpret_cast<const sockaddr_in6 &>(peer).sin6_addr);
  bool is_private = !settings.socket.empty();
  const Tls tls = is_private ? Tls::Disabled : settings.tls.value_or(is_local ? Tls::Disabled : Tls::Preferred);

  const auto s = std::make_shared<Session>(std::move(tcp), settings.query_timeout, settings.statement_cache);
  Greeting hello;
  {
    const auto p = co_await hear(*s);
    if (!p) co_return std::unexpected(p.error());
    if (!hello.read(*p)) co_return refused("this is not a MySQL server");
  }
  constexpr uint32_t kNeeded = mysql::kProtocol41 | mysql::kSecureConnection | mysql::kPluginAuth;
  if ((hello.capabilities & kNeeded) != kNeeded) co_return refused("the server is too old: " + hello.version);
  uint32_t capabilities = kNeeded | mysql::kLongPassword | mysql::kLongFlag | mysql::kFoundRows | mysql::kTransactions |
                          mysql::kMultiResults | mysql::kPsMultiResults | mysql::kDeprecateEof;
  capabilities &= hello.capabilities | mysql::kLongPassword; // MariaDB uses that bit for something else
  if (!settings.database.empty()) capabilities |= mysql::kConnectWithDb;
  s->answer.has_eof = (capabilities & mysql::kDeprecateEof) == 0;
  std::string first;
  const auto begin = [&] {
    first.clear();
    mysql::store(first, capabilities);
    mysql::store(first, uint32_t{1} << 30U); // the largest packet
    first += '\x2D';                         // utf8mb4
    first.append(23, '\0');
  };
  if (tls != Tls::Disabled) {
#ifdef QBUEM_DB_HAS_TLS
    if ((hello.capabilities & mysql::kSsl) != 0) {
      capabilities |= mysql::kSsl;
      begin();
      if (const auto e = co_await tell(*s, first)) co_return refused(e.message());
      while (!s->flush()) co_return refused("the server does not read");
      s->leave_thread(); // TLS waits in its own way
      auto t = TlsTransport::over(*settings.context, std::move(s->tcp), settings.host);
      if (!t) co_return refused("TLS: " + t.error().message());
      if (const auto r = co_await (*t)->handshake(); !r) co_return refused("TLS: " + r.error().message());
      s->secure = std::move(*t);
      is_private = true;
    } else
#endif
      if (tls >= Tls::Required) co_return refused("the server has no TLS");
  }
  const std::string plugin = hello.plugin == kNative ? std::string(kNative) : std::string(kSha2);
  const std::string answer = proof(plugin, settings.password, hello.nonce);
  begin();
  first.append(settings.user.c_str(), settings.user.size() + 1);
  first += static_cast<char>(answer.size());
  first += answer;
  if (!settings.database.empty()) first.append(settings.database.c_str(), settings.database.size() + 1);
  first.append(plugin.c_str(), plugin.size() + 1);
  if (const auto e = co_await tell(*s, first)) co_return refused(e.message());
  if (auto r = co_await log_in(*s, settings, plugin, hello.nonce, is_private, is_local); !r) co_return std::unexpected(r.error());

  s->is_maria = hello.version.contains("MariaDB");
  std::string setup = "SET NAMES utf8mb4";
  std::string limit;
  if (settings.query_timeout != 0)
    limit = s->is_maria ? ", SESSION max_statement_time = " + std::to_string(settings.query_timeout / 1000) + '.' +
                                                    std::to_string(1000 + settings.query_timeout % 1000).substr(1)
                                              : ", SESSION max_execution_time = " + std::to_string(settings.query_timeout);
  s->command('\x03', setup + limit);
  auto e = co_await finish(*s, DbError::ConnectionFailed);
  if (e && !s->is_lost && s->answer.code == 1193) { // a server that does not know the variable
    s->command('\x03', setup);
    e = co_await finish(*s, DbError::ConnectionFailed);
  }
  if (e) co_return refused(s->error);
  co_return s;
}

#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized" // of the variant inside of a Step, which knows better
#endif
Task<Result<std::unique_ptr<IConnection>>> connect(std::shared_ptr<const Settings> settings) {
  Result<SessionPtr> s;
  if (settings->connect_timeout == 0) {
    s = co_await open(*settings);
  } else {
    auto opening = with_timeout(open(*settings), std::chrono::milliseconds(settings->connect_timeout));
    s = co_await opening;
    if (!s && s.error() == std::errc::timed_out) s = refused("no connection in time");
  }
  if (!s) co_return std::unexpected(s.error());
  co_return std::make_unique<MyConnection>(std::move(*s));
}
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif

class MyDriver final : public IDBDriver {
public:
  [[nodiscard]] std::string_view driver_name() const noexcept override { return "mysql"; }
  [[nodiscard]] bool accepts(std::string_view dsn) const noexcept override {
    return dsn.starts_with("mysql://") || dsn.starts_with("mariadb://");
  }
  Step<Result<std::unique_ptr<IConnectionPool>>> pool(std::string_view dsn, PoolConfig config) override {
    using R = Result<std::unique_ptr<IConnectionPool>>;
    if (!accepts(dsn) || dsn.contains('\0')) return R(std::unexpected(make_error_code(DbError::InvalidArgument)));
    auto settings = Settings::parse(dsn, config);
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

std::unique_ptr<IDBDriver> make_mysql_driver() { return std::make_unique<MyDriver>(); }

} // namespace qbuem::db
