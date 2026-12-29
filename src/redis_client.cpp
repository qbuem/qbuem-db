#include <qbuem/db/redis_client.hpp>

#include "detail/dsn.hpp"
#include <qbuem/db/detail/numbers.hpp>

#include <qbuem/core/cancel.hpp>
#include <qbuem/core/ring_queue.hpp>
#include <qbuem/net/dns.hpp>
#include <qbuem/net/tcp_stream.hpp>
#include <qbuem/net/unix_socket.hpp>
#include <qbuem/pipeline/async_channel.hpp>
#ifdef QBUEM_DB_HAS_TLS
#include <qbuem/db/tls.hpp>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <span>
#include <sys/socket.h>

namespace qbuem::redis {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

// ── Where to connect to ──────────────────────────────────────────────────────────────────────────

Result<RedisConfig> RedisConfig::from(std::string_view dsn) {
  std::string &why = db::detail::connect_error();
  why.clear();
  const auto d = db::detail::Dsn::of(dsn, why);
  if (!d) return std::unexpected(db_error(DbError::InvalidArgument));
  const auto fail = [&why](std::string text) {
    why = std::move(text);
    return std::unexpected(db_error(DbError::InvalidArgument));
  };
  if (!d->others.empty()) return fail("only one host is possible");
  RedisConfig c;
  std::string database;
  if (d->scheme == "unix" || d->scheme == "redis+unix") {
    if (!d->host.empty() || d->path.empty()) return fail("it is unix:///path/to/socket");
    c.path = '/' + d->path;
  } else if (d->scheme == "redis" || d->scheme == "rediss") {
    c.tls = d->scheme == "rediss";
    if (!d->host.empty()) c.host = d->host;
    if (d->port != 0) c.port = d->port;
    database = d->path;
  } else {
    return fail("the scheme is redis, rediss or unix");
  }
  c.user = d->user;
  c.password = d->password;
  const auto number = [](std::string_view s, auto &to) { return db::detail::Dsn::number(s, to); };
  for (const auto &[name, value] : d->parameters) {
    bool ok = true;
    if (name == "db") database = value;
    else if (name == "name") c.name = value;
    else if (name == "timeout_ms") ok = number(value, c.timeout_ms);
    else if (name == "connect_timeout_ms") ok = number(value, c.connect_timeout_ms);
    else return fail("unknown parameter " + name);
    if (!ok) return fail("wrong value of " + name);
  }
  if (!database.empty() && (!number(database, c.database) || c.database < 0)) return fail("the database is a number");
  return c;
}

namespace detail {

// ── Values ───────────────────────────────────────────────────────────────────────────────────────

void put_double(std::string &out, double v) {
  std::array<char, db::detail::kNumberSize> text{};
  put_text(out, {text.data(), db::detail::put_number(text.data(), v)}); // the shortest that is the same number
}

bool read(RedisValue &v, int64_t &to) {
  if (v.type() == RedisValue::Type::String) return db::detail::to_int(v.as_string(), to);
  to = v.as_int();
  return v.type() == RedisValue::Type::Integer;
}
bool read(RedisValue &v, double &to) {
  if (v.type() == RedisValue::Type::String) return db::detail::to_double(v.as_string(), to);
  to = static_cast<double>(v.as_int());
  return v.type() == RedisValue::Type::Integer;
}
bool read(RedisValue &v, bool &to) {
  to = v.as_int() != 0 || v.is_ok();
  return v.type() == RedisValue::Type::Integer || v.is_ok() || v.is_null(); // SET with NX says OK or nothing
}
bool read(RedisValue &v, std::string &to) {
  if (v.type() == RedisValue::Type::Integer) to = std::to_string(v.as_int());
  else to = v.take_string();
  return v.type() == RedisValue::Type::Integer || v.type() == RedisValue::Type::String;
}

namespace {

std::error_code error_of(std::string_view text) {
  const std::string_view kind = text.substr(0, text.find(' '));
  if (kind == "NOAUTH" || kind == "WRONGPASS" || kind == "NOPERM" || text == "ERR invalid password") return db_error(DbError::AuthenticationFailed);
  if (kind == "EXECABORT") return db_error(DbError::TransactionFailed);
  return db_error(DbError::QueryFailed);
}

// ── One connection to the server, for as long as it lasts ────────────────────────────────────────

struct Wire {
  TcpStream tcp;                     ///< Or a Unix socket: the same calls do for it.
  std::unique_ptr<ITransport> other; ///< In place of it.
  std::vector<char> buffer = std::vector<char>(size_t{16} * 1024);
  RespParser parser;
  Task<void> reader = Task<void>(nullptr);
  Task<void> writer = Task<void>(nullptr);
  std::unique_ptr<Wire> next; ///< Of those that are to be buried.

  [[nodiscard]] int fd() const noexcept { return tcp.fd(); }
  void leave_reactor() noexcept { other != nullptr ? other->leave_reactor() : tcp.leave_reactor(); }

  /// Where to read to: straight into a long string if there is one. What has come is `took()` then.
  [[nodiscard]] std::span<char> room() {
    const auto direct = parser.room();
    return direct.empty() ? std::span<char>(buffer) : direct;
  }
  [[nodiscard]] std::string_view took(std::span<char> room, size_t n) noexcept {
    if (room.data() == buffer.data()) return {room.data(), n};
    parser.received(n);
    return {};
  }

  Task<Result<void>> send_all(std::string_view s) {
    if (other == nullptr) co_return co_await tcp.write_all(std::as_bytes(std::span(s)));
    while (!s.empty()) {
      const auto n = co_await other->write(std::as_bytes(std::span(s)));
      if (!n) co_return std::unexpected(n.error());
      s.remove_prefix(*n);
    }
    co_return Result<void>{};
  }
};
using WirePtr = std::unique_ptr<Wire>;

std::unexpected<std::error_code> refused(DbError e, std::string text) {
  db::detail::connect_error() = std::move(text);
  return std::unexpected(db_error(e));
}

Task<Result<WirePtr>> open(const RedisConfig &config) {
  auto w = std::make_unique<Wire>();
  if (config.connector || config.tls) {
    RedisConfig::Connector connector = config.connector;
#ifdef QBUEM_DB_HAS_TLS
    if (!connector) {
      static const auto context = db::TlsContext::client();
      if (!context) co_return refused(DbError::ConnectionFailed, context.error().message());
      connector = db::tls_connector(*context);
    }
#endif
    if (!connector) co_return refused(DbError::ConnectionFailed, "built without TLS: give a connector");
    auto t = co_await connector(config.host, config.port);
    if (!t) co_return refused(DbError::ConnectionFailed, t.error().message());
    w->other = std::move(*t);
  } else if (!config.path.empty()) {
    auto s = co_await UnixSocket::connect(config.path);
    if (!s) co_return refused(DbError::ConnectionFailed, s.error().message());
    w->tcp = TcpStream(s->release());
  } else {
    auto s = co_await connect_tcp(config.host, config.port);
    if (!s) co_return refused(DbError::ConnectionFailed, s.error().message());
    w->tcp = std::move(*s);
    w->tcp.set_nodelay(true);
    w->tcp.set_keepalive(true);
  }

  std::string hello;
  int missing = 1;
  if (!config.password.empty()) {
    if (config.user.empty()) put_command(hello, "AUTH", config.password);
    else put_command(hello, "AUTH", config.user, config.password);
    ++missing;
  }
  if (config.database != 0) {
    put_command(hello, "SELECT", config.database);
    ++missing;
  }
  if (!config.name.empty()) {
    put_command(hello, "CLIENT", "SETNAME", config.name);
    ++missing;
  }
  put_command(hello, "PING"); // is it Redis, and does it want a password?
  if (const auto r = co_await w->send_all(hello); !r) co_return refused(DbError::ConnectionFailed, r.error().message());
  size_t left = size_t{64} * 1024; // whoever it is that answers: until it has, it gets no more of our memory than that
  while (missing != 0) {
    const auto room = w->room();
    Result<size_t> n;
    if (w->other != nullptr) n = co_await w->other->read(std::as_writable_bytes(room));
    else n = co_await w->tcp.read(std::as_writable_bytes(room));
    if (!n || *n == 0) co_return refused(DbError::ConnectionFailed, n ? "the server has closed the connection" : n.error().message());
    if (*n > left) co_return refused(DbError::ConnectionFailed, "this is not a Redis server");
    left -= *n;
    std::string_view data = w->took(room, *n);
    while (true) {
      const auto got = w->parser.parse(data);
      if (got == RespParser::Got::Nothing) break;
      if (got == RespParser::Got::Garbage || missing == 0) co_return refused(DbError::ConnectionFailed, "this is not a Redis server");
      const auto v = w->parser.take();
      --missing;
      if (!v.is_error() || (missing == 0 && v.as_string().starts_with("NOPERM"))) continue;
      const bool who = error_of(v.as_string()) == DbError::AuthenticationFailed || v.as_string().starts_with("ERR AUTH");
      co_return refused(who ? DbError::AuthenticationFailed : DbError::ConnectionFailed, std::string(v.as_string()));
    }
  }
  co_return w;
}

#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized" // of the variant inside of a Step, which knows better
#endif
Task<Result<WirePtr>> open_in_time(const RedisConfig &config) {
  if (config.connect_timeout_ms == 0) co_return co_await open(config);
  auto opening = with_timeout(open(config), std::chrono::milliseconds(config.connect_timeout_ms));
  auto w = co_await opening;
  if (!w && w.error() == std::errc::timed_out) co_return refused(DbError::ConnectionFailed, "no answer in time");
  co_return w;
}
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif

} // namespace

// ── What the calls of all coroutines go through ──────────────────────────────────────────────────

class RedisConnection {
public:
  explicit RedisConnection(RedisConfig c) : config_(std::move(c)) {}
  RedisConnection(const RedisConnection &) = delete;
  RedisConnection &operator=(const RedisConnection &) = delete;
  ~RedisConnection() {
    if (watch_) watch_->connection = nullptr;
    // Nobody can tell them later.
    fail_all(DbError::ConnectionLost, "the client is gone");
    if (is_queued_) reactor_->cancel_soon(&flush_);
    if (buries_) reactor_->cancel_soon(&bury_);
  }

  std::string *begin(CallBase &c, std::string_view name) {
    if (is_forbidden(name)) return refuse(c, db_error(DbError::InvalidArgument), "not with this client");
    Reactor *r = Reactor::current();
    if (r == nullptr) return refuse(c, std::make_error_code(std::errc::resource_unavailable_try_again), "no reactor in this thread");
    if (reactor_ == nullptr) reactor_ = r;
    else if (reactor_ != r) return refuse(c, std::make_error_code(std::errc::operation_not_permitted), "the client belongs to another thread");
    if (session_ == Session::Lost) return refuse(c, db_error(DbError::ConnectionLost), "nobody has watched since the connection broke");
    return &out_;
  }
  /// The command is in `out_`, and gets `count` answers.
  void sent(CallBase &c, uint32_t count, std::chrono::milliseconds longer, bool is_exec = false) {
    if (!is_queued_) now_ = Clock::now();
    const auto since = longer == std::chrono::milliseconds::max() ? Clock::time_point::max() : now_ + longer;
    const size_t before = slots_.size();
    try {
      for (uint32_t i = 1; i <= count; ++i) slots_.push_back({.call = &c, .since = since, .is_last = i == count, .is_exec = is_exec});
    } catch (...) {
      while (slots_.size() > before) slots_.pop_back();
      throw;
    }
    c.connection_ = this;
    c.first_ = answered_ + before;
    c.count_ = count;
    schedule();
  }

  // For a call that moves, or goes away.
  void replace(const CallBase &c, CallBase *by) noexcept {
    for (uint32_t i = 0; i < c.count_; ++i) {
      const uint64_t at = c.first_ + i;
      if (at >= answered_) slots_[at - answered_].call = by;
    }
  }

  // Sessions: WATCH and MULTI are worth nothing on another connection.
  enum class Session : uint8_t { None, Open, Ending, Lost };
  void open_session() noexcept { session_ = Session::Open; }
  /// False if it was lost.
  bool end_session(CallBase &c) {
    if (session_ == Session::Lost) {
      session_ = Session::None;
      refuse(c, db_error(DbError::ConnectionLost), "the connection broke since watch() or multi()");
      return false;
    }
    if (session_ == Session::Open) session_ = Session::Ending;
    return true;
  }

  Task<Result<void>> connect() {
    reactor_ = Reactor::current();
    if (reactor_ == nullptr) co_return std::unexpected(std::make_error_code(std::errc::resource_unavailable_try_again));
    auto w = co_await open_in_time(config_);
    if (!w) co_return std::unexpected(w.error());
    use(std::move(*w));
    co_return Result<void>{};
  }

  void rest() noexcept {
    if (reactor_ == nullptr) return;
    if (is_queued_) reactor_->cancel_soon(&flush_);
    is_queued_ = false;
    if (!slots_.empty() || session_ != Session::None || state_ == State::Connecting) { // whatever it was: not for the next one
      connecting_ = Task<void>(nullptr);
      fail_all(DbError::ConnectionLost, "the connection was given back");
      const WirePtr dead = std::move(wire_);
      out_.clear();
      state_ = State::Down;
      session_ = Session::None;
      is_session_sent_ = false;
    }
    if (buries_) reactor_->cancel_soon(&bury_);
    buries_ = false;
    graves_.reset();
    if (wire_) wire_->leave_reactor();
    if (watch_) watch_->connection = nullptr;
    watch_.reset();
    reactor_ = nullptr;
  }

  [[nodiscard]] bool is_up() const noexcept { return state_ == State::Up; }
  [[nodiscard]] std::string_view message() const noexcept { return *message_; }

private:
  friend class CallBase;
  static constexpr int kMaxRetries = 2;
  enum class State : uint8_t { Down, Connecting, Up };
  struct Slot {
    CallBase *call; ///< Or nobody waits any more.
    Clock::time_point since;
    bool is_last; ///< Of the answers for this call.
    bool is_exec;
  };
  /// Outlives the connection in the timer.
  struct Watch {
    RedisConnection *connection;
  };
  template <void (RedisConnection::*F)()>
  struct Later final : Reactor::Soon {
    explicit Later(RedisConnection *c) : connection(c) {
      run_ = [](Reactor::Soon *s) { (static_cast<Later *>(s)->connection->*F)(); };
    }
    RedisConnection *connection;
  };

  static bool is_forbidden(std::string_view name) noexcept {
    const auto is = [name](std::string_view other) {
      return std::ranges::equal(name, other, [](char a, char b) { return (a & ~0x20) == b; });
    };
    switch (name.size()) {
    case 4: return is("QUIT") || is("SYNC");
    case 5: return is("HELLO") || is("RESET") || is("PSYNC");
    case 7: return is("MONITOR");
    case 9: return is("SUBSCRIBE");
    case 10: return is("PSUBSCRIBE") || is("SSUBSCRIBE");
    default: return false;
    }
  }

  std::string *refuse(CallBase &c, std::error_code e, const char *text) {
    fail(c, e, text);
    return nullptr;
  }
  void fail(CallBase &c, std::error_code e, std::string_view text) noexcept {
    c.error_ = e;
    std::string why;
    try {
      why = text;
    } catch (const std::bad_alloc &) { // then without it
    }
    c.value_ = RedisValue::error(std::move(why));
    c.message_ = message_;
    arrive(c);
  }
  void arrive(CallBase &c) noexcept {
    c.connection_ = nullptr;
    c.is_here_ = true;
    if (!c.handle_) return;
    c.reactor_ = reactor_;
    reactor_->run_soon(&c);
  }
  /// @param is_late The first call has waited too long; those in line behind it are only unlucky.
  void fail_all(std::error_code e, std::string_view text, bool is_late = false) noexcept {
    const CallBase *late = is_late && !slots_.empty() ? slots_.front().call : nullptr;
    while (!slots_.empty()) {
      const Slot s = slots_.front();
      slots_.pop_front();
      ++answered_;
      if (s.call != nullptr && s.is_last) fail(*s.call, s.call == late ? std::make_error_code(std::errc::timed_out) : e, text);
    }
    has_sent_ = false;
  }

  /// False if nobody has asked for it.
  bool deliver(RedisValue v) {
    if (slots_.empty()) return false;
    const Slot s = slots_.front();
    slots_.pop_front();
    ++answered_;
    retries_ = 0;
    if (slots_.empty()) has_sent_ = false;
    if (s.call == nullptr) return true;
    CallBase &c = *s.call;
    if (v.is_error() && !c.error_) { // of a transaction the first one says what was wrong
      c.error_ = s.is_exec ? db_error(DbError::TransactionFailed) : error_of(v.as_string());
      c.value_ = std::move(v);
      c.message_ = message_;
    } else if (s.is_last && !c.error_) {
      c.value_ = std::move(v);
      if (s.is_exec && c.value_.is_null()) {
        fail(c, db_error(DbError::SerializationFailure), "what was watched has changed");
        return true;
      }
    }
    if (s.is_last) arrive(c);
    return true;
  }

  // ── The connection ─────────────────────────────────────────────────────────

  void use(WirePtr w) {
    wire_ = std::move(w);
    wire_->reader = read(*wire_); // first: this may throw
    state_ = State::Up;
    const auto now = Clock::now();
    for (size_t i = 0; i < slots_.size(); ++i) // their time begins now
      if (slots_[i].since < now) slots_[i].since = now;
    wire_->reader.start(); // up to the point where it waits for something to do
  }
  Task<void> reconnect() {
    try {
      auto w = co_await open_in_time(config_);
      if (!w) {
        state_ = State::Down;
        out_.clear();
        if (session_ != Session::None) session_ = session_ == Session::Open ? Session::Lost : Session::None;
        fail_all(w.error(), std::string(db::last_connect_error()));
        co_return;
      }
      use(std::move(*w));
      flush();
    } catch (...) {
      give_in();
    }
  }

  /// Calls of which nothing has been sent go to the next connection, the others get an error.
  void lose(std::string_view why, bool is_late = false) noexcept {
    state_ = State::Down;
    idle_ = nullptr;
    is_writing_ = false;
    wire_->next = std::move(graves_); // its coroutines may be what is running
    graves_ = std::move(wire_);
    if (!buries_) {
      buries_ = true;
      reactor_->run_soon(&bury_);
    }
    if (has_sent_ || is_session_sent_ || ++retries_ > kMaxRetries) {
      out_.clear();
      is_session_sent_ = false;
      session_ = session_ == Session::Open ? Session::Lost : Session::None;
      fail_all(db_error(DbError::ConnectionLost), why, is_late);
      retries_ = 0;
    }
    if (!slots_.empty()) schedule();
  }

  /// There was no memory for something that only the calls can be told of: they would wait for ever.
  void give_in() noexcept {
    if (state_ == State::Up) {
      has_sent_ = true; // or a part of it
      return lose("no memory");
    }
    state_ = State::Down;
    out_.clear();
    if (session_ != Session::None) session_ = session_ == Session::Open ? Session::Lost : Session::None;
    fail_all(std::make_error_code(std::errc::not_enough_memory), "no memory");
  }

  void schedule() {
    if (is_queued_) return;
    is_queued_ = true;
    reactor_->run_soon(&flush_); // after the others that are about to run: their commands go along
  }
  void flush_now() {
    is_queued_ = false;
    try {
      flush();
    } catch (...) {
      give_in();
    }
  }
  void flush() {
    if (state_ == State::Down && !slots_.empty()) {
      state_ = State::Connecting;
      connecting_ = reconnect();
      connecting_.start();
      return;
    }
    if (state_ != State::Up) return;
    if (idle_) { // has the server closed it meanwhile? Costs a system call only if something has happened.
      std::exchange(idle_, nullptr).resume();
      if (state_ != State::Up) return;
    }
    if (is_writing_ || out_.empty()) return;
    start_timer();
    size_t done = 0;
    if (wire_->other == nullptr) {
      ssize_t n = 0;
      do n = ::send(wire_->fd(), out_.data(), out_.size(), MSG_DONTWAIT | qbuem::detail::kNoSignal);
      while (n < 0 && errno == EINTR);
      if (n < 0 && !qbuem::detail::would_block(errno)) return lose(std::error_code(errno, std::system_category()).message());
      done = static_cast<size_t>(std::max<ssize_t>(n, 0));
    }
    has_sent_ = true;
    if (session_ == Session::Open) {
      is_session_sent_ = true;
    } else if (session_ == Session::Ending) {
      session_ = Session::None;
      is_session_sent_ = false;
    }
    if (done == out_.size()) return clear(out_);
    is_writing_ = true;
    wire_->writer = write(*wire_, done);
    wire_->writer.start();
  }
  static void clear(std::string &s) {
    s.clear();
    if (s.capacity() > size_t{1024} * 1024) s = {};
  }

  Task<void> write(Wire &w, size_t done) {
    try {
      std::string now;
      while (!out_.empty()) {
        now.swap(out_);
        const auto r = co_await w.send_all(std::string_view(now).substr(done));
        done = 0;
        if (wire_.get() != &w) co_return; // broken meanwhile
        if (!r) {
          lose(r.error().message());
          co_return;
        }
        clear(now);
      }
      is_writing_ = false;
    } catch (...) {
      if (wire_.get() == &w) give_in();
    }
  }

  struct Idle {
    RedisConnection *connection;
    [[nodiscard]] bool await_ready() const noexcept { return false; }
    void await_suspend(std::coroutine_handle<> h) const noexcept { connection->idle_ = h; }
    void await_resume() const noexcept {}
  };
  Task<void> read(Wire &w) {
    try {
      bool has_begun = false;
      while (true) {
        // Without anybody who waits it has nothing to do with the reactor, which may end before the client does.
        if (slots_.empty() || !has_begun) co_await Idle{this};
        has_begun = true;
        const auto room = w.room();
        Result<size_t> n;
        if (w.other != nullptr) n = co_await w.other->read(std::as_writable_bytes(room));
        else n = co_await w.tcp.read(std::as_writable_bytes(room));
        if (wire_.get() != &w) co_return; // broken meanwhile
        if (!n || *n == 0) {
          lose(n ? "the server has closed the connection" : n.error().message());
          co_return;
        }
        if (!has_sent_) { // the server says good-bye, for which nobody has asked
          lose("the server has closed the connection");
          co_return;
        }
        std::string_view data = w.took(room, *n);
        while (true) {
          const auto got = w.parser.parse(data);
          if (got == RespParser::Got::Nothing) break;
          if (got == RespParser::Got::Answer && deliver(w.parser.take())) continue;
          has_sent_ = true;
          lose("the server does not keep to the protocol");
          co_return;
        }
      }
    } catch (...) {
      if (wire_.get() == &w) give_in();
    }
  }

  void bury() {
    buries_ = false;
    const WirePtr dead = std::move(graves_);
  }

  // ── Time ───────────────────────────────────────────────────────────────────
  // One timer for all calls. It goes on for one round after the last, so that a call after the other needs no other.

  void start_timer() {
    if (config_.timeout_ms == 0 || watch_) return;
    watch_ = std::make_shared<Watch>(this);
    try {
      set_timer(std::chrono::milliseconds(config_.timeout_ms));
    } catch (...) {
      watch_.reset();
      throw;
    }
  }
  void set_timer(std::chrono::nanoseconds t) {
    auto r = reactor_->register_timer(t, [w = watch_](int) {
      if (w->connection != nullptr) w->connection->look_at_the_clock();
    });
    if (!r) throw std::system_error(r.error()); // without one they could wait for ever
  }
  void look_at_the_clock() {
    try {
      look();
    } catch (...) {
      watch_.reset();
      give_in();
    }
  }
  void look() {
    const auto limit = std::chrono::milliseconds(config_.timeout_ms);
    if (slots_.empty() || state_ != State::Up) {
      watch_.reset();
      return;
    }
    const auto since = slots_.front().since;
    if (since == Clock::time_point::max()) return set_timer(limit);
    const auto left = since + limit - Clock::now();
    if (left.count() > 0) return set_timer(left);
    watch_.reset();
    has_sent_ = true;
    lose("no answer in time", true);
  }

  RedisConfig config_;
  Reactor *reactor_ = nullptr;
  State state_ = State::Down;
  Session session_ = Session::None;
  bool is_session_sent_ = false;
  bool is_queued_ = false;  ///< `flush_` is.
  bool is_writing_ = false; ///< The socket is full: `write()` goes on.
  bool has_sent_ = false;   ///< Something of what is in `slots_`.
  bool buries_ = false;
  int retries_ = 0; ///< New connections that broke before anything was sent.
  std::string out_; ///< Commands not handed to the system.
  qbuem::detail::RingQueue<Slot> slots_;
  uint64_t answered_ = 0; ///< The number of the first slot.
  Clock::time_point now_;
  WirePtr wire_;
  std::coroutine_handle<> idle_; ///< The reader, when there is nothing to read.
  Task<void> connecting_ = Task<void>(nullptr);
  WirePtr graves_;
  std::shared_ptr<Watch> watch_;
  std::shared_ptr<std::string> message_ = std::make_shared<std::string>();
  Later<&RedisConnection::flush_now> flush_{this};
  Later<&RedisConnection::bury> bury_{this};
};

CallBase::CallBase(CallBase &&o) noexcept
    : value_(std::move(o.value_)), connection_(std::exchange(o.connection_, nullptr)), message_(std::move(o.message_)), error_(o.error_),
      first_(o.first_), count_(o.count_), is_here_(o.is_here_) {
  run_ = [](Reactor::Soon *s) { static_cast<CallBase *>(s)->go_on(); };
  if (connection_ != nullptr) connection_->replace(*this, this);
}

void CallBase::give_up() noexcept {
  if (connection_ != nullptr) connection_->replace(*this, nullptr);
  if (reactor_ != nullptr) reactor_->cancel_soon(this);
}

Result<void> CallBase::result() {
  if (!error_) return {};
  if (message_) *message_ = value_.take_string();
  return std::unexpected(error_);
}

} // namespace detail

// ── RedisClient ──────────────────────────────────────────────────────────────────────────────────

RedisClient::RedisClient(RedisConfig config) : connection_(std::make_unique<detail::RedisConnection>(std::move(config))) {}
RedisClient::~RedisClient() = default;

Task<Result<std::unique_ptr<RedisClient>>> RedisClient::connect(std::string_view dsn) {
  auto c = RedisConfig::from(dsn); // now, while there is a dsn
  if (!c) return [](std::error_code e) -> Task<Result<std::unique_ptr<RedisClient>>> { co_return std::unexpected(e); }(c.error());
  return connect(std::move(*c));
}
Task<Result<std::unique_ptr<RedisClient>>> RedisClient::connect(RedisConfig config) {
  auto client = std::make_unique<RedisClient>(std::move(config));
  if (const auto r = co_await client->connection_->connect(); !r) co_return std::unexpected(r.error());
  co_return client;
}

std::string *RedisClient::begin(detail::CallBase &c, std::string_view name) { return connection_->begin(c, name); }
void RedisClient::sent(detail::CallBase &c, std::chrono::milliseconds longer) { connection_->sent(c, 1, longer); }
void RedisClient::rest() noexcept { connection_->rest(); }
std::string_view RedisClient::error_message() const noexcept { return connection_->message(); }
bool RedisClient::is_connected() const noexcept { return connection_->is_up(); }

Call<RedisValue> RedisClient::command(const std::vector<std::string> &args) {
  if (!args.empty()) return call<RedisValue>(args.front(), std::span(args).subspan(1));
  return call<RedisValue>("QUIT"); // which is refused, like this
}
Call<RedisValue> RedisClient::command(std::initializer_list<std::string_view> args) {
  if (args.size() != 0) return call<RedisValue>(*args.begin(), std::span(args.begin(), args.size()).subspan(1));
  return call<RedisValue>("QUIT");
}

Call<bool> RedisClient::set(std::string_view key, std::string_view value, const SetOptions &options) {
  std::array<std::string_view, 5> more;
  size_t n = 0;
  std::array<char, 24> ttl{};
  if (options.ttl.count() > 0) {
    more[n++] = "PX";
    more[n++] = {ttl.data(), std::to_chars(ttl.data(), ttl.data() + ttl.size(), options.ttl.count()).ptr};
  }
  if (options.keep_ttl) more[n++] = "KEEPTTL";
  if (options.only_if_new) more[n++] = "NX";
  if (options.only_if_there) more[n++] = "XX";
  return call<bool>("SET", key, value, std::span(more).first(n));
}

void RedisClient::watch_or_multi() { connection_->open_session(); }

Call<void> RedisClient::unwatch() {
  Call<void> c;
  if (!connection_->end_session(c)) return c;
  return call<void>("UNWATCH");
}
Call<void> RedisClient::multi() {
  watch_or_multi();
  return call<void>("MULTI");
}
Call<void> RedisClient::discard() {
  Call<void> c;
  if (!connection_->end_session(c)) return c;
  return call<void>("DISCARD");
}
Call<std::vector<RedisValue>> RedisClient::exec() { return run({}, 0); }

Call<std::vector<RedisValue>> RedisClient::transaction(const RedisCommands &commands) { return run(commands.text_, commands.size_ + 1); }
Call<std::vector<RedisValue>> RedisClient::transaction(const std::vector<std::vector<std::string>> &commands) {
  RedisCommands all;
  for (const auto &c : commands)
    if (!c.empty()) all.add(c.front(), std::span(c).subspan(1));
  return transaction(all);
}

/// @param n Answers before that of EXEC. 0: MULTI and the commands have been sent already.
Call<std::vector<RedisValue>> RedisClient::run(std::string_view commands, uint32_t n) {
  Call<std::vector<RedisValue>> c;
  if (!connection_->end_session(c)) return c;
  std::string *out = connection_->begin(c, "EXEC");
  if (out == nullptr) return c;
  const size_t size = out->size();
  try {
    if (n != 0) detail::put_command(*out, "MULTI");
    out->append(commands);
    detail::put_command(*out, "EXEC");
    connection_->sent(c, n + 1, std::chrono::milliseconds(0), true);
  } catch (...) {
    out->resize(size);
    throw;
  }
  return c;
}

// ── RedisPool ────────────────────────────────────────────────────────────────────────────────────

struct PooledRedisConnection::Shared {
  explicit Shared(size_t n) : size(n), idle(n) {}
  size_t size;
  std::atomic<size_t> given_out{0};
  AsyncChannel<std::unique_ptr<RedisClient>> idle;
};

PooledRedisConnection::PooledRedisConnection(std::unique_ptr<RedisClient> c, std::shared_ptr<Shared> s) noexcept
    : client_(std::move(c)), shared_(std::move(s)) {}
PooledRedisConnection::~PooledRedisConnection() {
  if (!client_) return;
  client_->rest();
  shared_->given_out.fetch_sub(1, std::memory_order_relaxed);
  shared_->idle.try_send(std::move(client_)); // there is room for all of them
}
PooledRedisConnection &PooledRedisConnection::operator=(PooledRedisConnection &&o) noexcept {
  if (this != &o) {
    const PooledRedisConnection old(std::move(client_), std::move(shared_));
    client_ = std::move(o.client_);
    shared_ = std::move(o.shared_);
  }
  return *this;
}

Task<Result<std::unique_ptr<RedisPool>>> RedisPool::create(std::string_view dsn, size_t size) {
  auto c = RedisConfig::from(dsn);
  if (!c) return [](std::error_code e) -> Task<Result<std::unique_ptr<RedisPool>>> { co_return std::unexpected(e); }(c.error());
  return create(std::move(*c), size);
}
Task<Result<std::unique_ptr<RedisPool>>> RedisPool::create(RedisConfig config, size_t size) {
  size = std::max<size_t>(size, 1);
  auto first = co_await RedisClient::connect(config);
  if (!first) co_return std::unexpected(first.error());
  (*first)->rest();
  auto shared = std::make_shared<Shared>(size);
  shared->idle.try_send(std::move(*first));
  for (size_t i = 1; i < size; ++i) shared->idle.try_send(std::make_unique<RedisClient>(config));
  co_return std::unique_ptr<RedisPool>(new RedisPool(std::move(shared))); // NOLINT(cppcoreguidelines-owning-memory)
}

Task<Result<PooledRedisConnection>> RedisPool::acquire(std::chrono::milliseconds patience) {
  const auto shared = shared_; // the pool may go away meanwhile
  auto c = shared->idle.try_recv();
  if (!c) c = co_await shared->idle.recv_until(Clock::now() + patience);
  if (!c) co_return std::unexpected(std::make_error_code(std::errc::timed_out));
  shared->given_out.fetch_add(1, std::memory_order_relaxed);
  co_return PooledRedisConnection(std::move(*c), shared);
}
size_t RedisPool::max_size() const noexcept { return shared_->size; }
size_t RedisPool::idle_count() const noexcept { return shared_->size - shared_->given_out.load(std::memory_order_relaxed); }

// ── RedisSubscriber ──────────────────────────────────────────────────────────────────────────────

struct RedisSubscriber::Impl {
  explicit Impl(RedisConfig c) : config(std::move(c)) {}
  RedisConfig config;
  std::vector<std::string> channels;
  std::vector<std::string> patterns;
  detail::WirePtr wire;
  std::string_view data; ///< Read and not parsed, in the buffer of the wire.
  std::string out;
  bool is_writing = false;
  bool is_broken = false;
  std::string message;
  std::vector<RedisValue> early; ///< Messages that came while `connect()` waited for something else.

  void give_up() noexcept {
    data = {};
    // A write of another coroutine may be under way on it.
    if (is_writing) ::shutdown(wire->fd(), SHUT_RDWR);
    else wire.reset();
    is_broken = true;
  }
  Result<void> broken(std::string why) {
    message = std::move(why);
    give_up();
    return std::unexpected(db_error(DbError::ConnectionLost));
  }
  /// It is in the list already. All of it or nothing.
  template <typename... A>
  void put(std::string_view name, const A &...args) {
    const size_t size = out.size();
    try {
      detail::put_command(out, name, args...);
    } catch (...) {
      out.resize(size);
      give_up(); // the next connection subscribes to what is in the lists
      throw;
    }
  }

  Task<Result<void>> open() {
    auto w = co_await detail::open_in_time(config);
    if (!w) {
      message = db::last_connect_error();
      co_return std::unexpected(w.error());
    }
    wire = std::move(*w);
    is_broken = false;
    out.clear();
    if (!channels.empty()) detail::put_command(out, "SUBSCRIBE", channels);
    if (!patterns.empty()) detail::put_command(out, "PSUBSCRIBE", patterns);
    co_return co_await flush();
  }
  Task<Result<void>> flush() {
    if (!wire || is_broken || is_writing) co_return Result<void>{}; // next() will, or whoever writes
    is_writing = true;
    std::string now;
    Result<void> r;
    try {
      while (r && !out.empty()) {
        now.clear();
        now.swap(out);
        r = co_await wire->send_all(now);
      }
    } catch (...) { // a part of it may have gone
      is_writing = false;
      give_up();
      throw;
    }
    is_writing = false;
    if (!r) {
      give_up();
      message = r.error().message();
      co_return std::unexpected(db_error(DbError::ConnectionLost));
    }
    co_return r;
  }
  template <typename... A>
  Task<Result<void>> send(std::string_view name, const A &...args) {
    put(name, args...);
    return flush();
  }

  /// The next thing that the server says. After an exception nobody knows what has been read of it: then the connection is given up.
  Task<Result<RedisValue>> hear() {
    try {
      co_return co_await hear_one();
    } catch (...) {
      if (wire && !is_broken) give_up();
      throw;
    }
  }
  Task<Result<RedisValue>> hear_one() {
    bool has_asked = false;
    while (true) {
      const auto got = wire->parser.parse(data);
      if (got == RespParser::Got::Answer) co_return wire->parser.take();
      if (got == RespParser::Got::Garbage) co_return std::unexpected(broken("the server does not keep to the protocol").error());
      const auto room = wire->room();
      const auto bytes = std::as_writable_bytes(room);
      const auto limit = std::chrono::milliseconds(config.timeout_ms == 0 ? 1U << 30U : config.timeout_ms);
      Result<size_t> n;
      if (wire->other != nullptr) n = co_await with_timeout(wire->other->read(bytes), limit);
      else n = co_await with_timeout(wire->tcp.read(bytes), limit);
      if (!n && n.error() == std::errc::timed_out && config.timeout_ms != 0 && !has_asked) {
        has_asked = true;
        if (const auto r = co_await send("PING"); !r) co_return std::unexpected(r.error());
        continue;
      }
      if (!n || *n == 0) co_return std::unexpected(broken(n ? "the server has closed the connection" : n.error().message()).error());
      has_asked = false;
      data = wire->took(room, *n);
    }
  }
};

RedisSubscriber::RedisSubscriber(std::unique_ptr<Impl> impl) noexcept : impl_(std::move(impl)) {}
RedisSubscriber::~RedisSubscriber() = default;
std::string_view RedisSubscriber::error_message() const noexcept { return impl_->message; }

Task<Result<std::unique_ptr<RedisSubscriber>>> RedisSubscriber::connect(std::string_view dsn, std::vector<std::string> channels,
                                                                         std::vector<std::string> patterns) {
  auto c = RedisConfig::from(dsn);
  if (!c) return [](std::error_code e) -> Task<Result<std::unique_ptr<RedisSubscriber>>> { co_return std::unexpected(e); }(c.error());
  return connect(std::move(*c), std::move(channels), std::move(patterns));
}
Task<Result<std::unique_ptr<RedisSubscriber>>> RedisSubscriber::connect(RedisConfig config, std::vector<std::string> channels,
                                                                         std::vector<std::string> patterns) {
  auto impl = std::make_unique<Impl>(std::move(config));
  impl->channels = std::move(channels);
  impl->patterns = std::move(patterns);
  if (const auto r = co_await impl->open(); !r) co_return std::unexpected(r.error());
  // Each channel is confirmed. What is published on the first ones meanwhile comes in between.
  for (size_t missing = impl->channels.size() + impl->patterns.size(); missing != 0;) {
    auto v = co_await impl->hear();
    if (!v) co_return std::unexpected(v.error());
    if (v->is_error()) {
      db::detail::connect_error() = v->as_string();
      co_return std::unexpected(detail::error_of(v->as_string()));
    }
    const auto a = v->as_array();
    if (!a.empty() && a[0].as_string().ends_with("subscribe")) --missing;
    else impl->early.push_back(std::move(*v));
  }
  co_return std::unique_ptr<RedisSubscriber>(new RedisSubscriber(std::move(impl))); // NOLINT(cppcoreguidelines-owning-memory)
}

Task<Result<void>> RedisSubscriber::subscribe(std::string channel) {
  if (std::ranges::find(impl_->channels, channel) == impl_->channels.end()) impl_->channels.push_back(channel);
  co_return co_await impl_->send("SUBSCRIBE", channel);
}
Task<Result<void>> RedisSubscriber::unsubscribe(std::string channel) {
  std::erase(impl_->channels, channel);
  co_return co_await impl_->send("UNSUBSCRIBE", channel);
}
Task<Result<void>> RedisSubscriber::psubscribe(std::string pattern) {
  if (std::ranges::find(impl_->patterns, pattern) == impl_->patterns.end()) impl_->patterns.push_back(pattern);
  co_return co_await impl_->send("PSUBSCRIBE", pattern);
}
Task<Result<void>> RedisSubscriber::punsubscribe(std::string pattern) {
  std::erase(impl_->patterns, pattern);
  co_return co_await impl_->send("PUNSUBSCRIBE", pattern);
}

Task<Result<RedisMessage>> RedisSubscriber::next() {
  Impl &i = *impl_;
  while (true) {
    RedisValue v;
    if (!i.early.empty()) {
      v = std::move(i.early.front());
      i.early.erase(i.early.begin());
    } else {
      if (!i.wire || i.is_broken) {
        while (i.is_writing) co_await sleep(1); // on the old one
        if (const auto r = co_await i.open(); !r) co_return std::unexpected(r.error());
      }
      auto heard = co_await i.hear();
      if (!heard) co_return std::unexpected(heard.error());
      v = std::move(*heard);
    }
    if (v.is_error()) {
      i.message = v.as_string();
      co_return std::unexpected(detail::error_of(i.message));
    }
    auto a = v.take_array();
    if (a.size() == 3 && a[0].as_string() == "message")
      co_return RedisMessage{.channel = a[1].take_string(), .payload = a[2].take_string(), .pattern = {}};
    if (a.size() == 4 && a[0].as_string() == "pmessage")
      co_return RedisMessage{.channel = a[2].take_string(), .payload = a[3].take_string(), .pattern = a[1].take_string()};
  }
}

} // namespace qbuem::redis
