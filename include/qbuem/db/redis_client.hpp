#pragma once

/**
 * @file qbuem/db/redis_client.hpp
 * @brief Redis (and Valkey, KeyDB, ...) for any number of coroutines over one connection.
 *
 * @code
 * auto redis = co_await redis::RedisClient::connect("redis://:password@localhost:6379/0");
 * if (!redis) co_return redis.error();
 *
 * co_await (*redis)->set("user:7", "Ada", 1h);
 * auto name = co_await (*redis)->get("user:7");           // Result<std::optional<std::string>>
 *
 * auto a = (*redis)->get("a");                            // sent together, without waiting in between
 * auto b = (*redis)->incr("hits");
 * use(co_await a, co_await b);
 *
 * co_await (*redis)->mset({{"a", "1"}, {"b", "2"}});           // or a map, or any range
 * auto n = co_await (*redis)->call<int64_t>("BITCOUNT", key, 0, -1);    // any other command
 * @endcode
 *
 * **One client for each thread** with a reactor, which all of its coroutines share. What they send
 * in the same turn of the loop goes out in one packet, and nobody waits for the answers of the
 * others. The exceptions need a connection of their own, from a `RedisPool`: commands that block
 * (`blpop()`), and `watch()` or `multi()`.
 *
 * **A call** is sent when it is made; `co_await` only waits for the answer. The arguments need not
 * live longer than the call. If nobody waits any more the answer is thrown away.
 *
 * **When the connection breaks**, calls under way get `DbError::ConnectionLost`: whether they took
 * effect is not known, so they are never sent again. The next call connects anew. A connection
 * that the server closed while it was idle is replaced without an error.
 *
 * **Errors of the server** are a `DbError`; `error_message()` has the text.
 *
 * DSN: `redis://[[user]:password@]host[:port][/database]`, `rediss://` for TLS and
 * `unix:///path/to/socket`. What is special in a password has to be written as `%40`. Parameters
 * after `?`: `db`, `name`, `timeout_ms`, `connect_timeout_ms`.
 */

#include <qbuem/db/db_error.hpp>
#include <qbuem/db/resp_parser.hpp>

#include <qbuem/common.hpp>
#include <qbuem/core/reactor.hpp>
#include <qbuem/core/task.hpp>
#include <qbuem/core/transport.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace qbuem::redis {

using db::DbError;

/** @brief Where the server is and how to talk to it. */
struct RedisConfig {
  using Connector = std::function<Task<Result<std::unique_ptr<ITransport>>>(std::string host, uint16_t port)>;

  std::string host = "127.0.0.1";
  uint16_t port = 6379;
  std::string path; ///< Of a Unix socket, in place of host and port.
  std::string user;
  std::string password;
  int database = 0;
  std::string name; ///< Shown by `CLIENT LIST`.
  bool tls = false;
  uint32_t connect_timeout_ms = 5000;
  /**
   * @brief The connection is given up if an answer takes longer. 0: never.
   *
   * It cannot be only that call: the answers of all others come after it.
   */
  uint32_t timeout_ms = 5000;
  /**
   * @brief Makes the connection, for a TLS context of your own: `db::tls_connector(context)` of tls.hpp.
   *
   * Without it `rediss://` checks the server against the certificates of the system.
   */
  Connector connector;

  /** @returns `DbError::InvalidArgument` if it cannot be understood; `db::last_connect_error()` says what. */
  static Result<RedisConfig> from(std::string_view dsn);
};

/** @brief When and how `RedisClient::set()` sets. */
struct SetOptions {
  std::chrono::milliseconds ttl{0}; ///< 0: for ever.
  bool only_if_new = false;         ///< NX
  bool only_if_there = false;       ///< XX
  bool keep_ttl = false;            ///< KEEPTTL
};

class RedisClient;

namespace detail {

class RedisConnection;

// ── What is sent ────────────────────────────────────────────────────────────────────────────────

template <typename T>
concept Text = std::convertible_to<const T &, std::string_view>;
template <typename T>
concept Number = std::is_arithmetic_v<T> && !std::same_as<T, bool> && !std::same_as<T, char>;
template <typename T>
concept Pair = requires(const T &p) { p.first; p.second; };
/// One argument, or a range of which each element is one or two.
template <typename T>
concept Argument = Text<T> || Number<T> || Pair<T> || std::ranges::sized_range<T>;

/// What a list in braces is, `{"a", "b"}` or `{{"a", "1"}, {"b", "2"}}`: nothing is copied.
using Texts = std::initializer_list<std::string_view>;
using Pairs = std::initializer_list<std::pair<std::string_view, std::string_view>>;

void put_double(std::string &out, double v);
inline void put_text(std::string &out, std::string_view s) {
  char head[24]; // NOLINT(modernize-avoid-c-arrays)
  head[0] = '$';
  char *end = std::to_chars(head + 1, head + sizeof(head), s.size()).ptr;
  *end++ = '\r';
  *end++ = '\n';
  out.append(head, static_cast<size_t>(end - head));
  out.append(s);
  out.append("\r\n", 2);
}

template <Argument T>
constexpr size_t count(const T &v) {
  if constexpr (Text<T> || Number<T>) return 1;
  else if constexpr (Pair<T>) return count(v.first) + count(v.second);
  else if constexpr (Pair<std::ranges::range_value_t<T>>) return 2 * std::ranges::size(v);
  else return std::ranges::size(v);
}
template <Argument T>
void put(std::string &out, const T &v) {
  if constexpr (Text<T>) {
    put_text(out, v);
  } else if constexpr (std::is_floating_point_v<T>) {
    put_double(out, static_cast<double>(v));
  } else if constexpr (Number<T>) {
    char text[24]; // NOLINT(modernize-avoid-c-arrays)
    put_text(out, {text, static_cast<size_t>(std::to_chars(text, text + sizeof(text), v).ptr - text)});
  } else if constexpr (Pair<T>) {
    put(out, v.first);
    put(out, v.second);
  } else {
    for (const auto &one : v) put(out, one);
  }
}
template <Argument... A>
void put_command(std::string &out, std::string_view name, const A &...args) {
  char head[24]; // NOLINT(modernize-avoid-c-arrays)
  head[0] = '*';
  char *end = std::to_chars(head + 1, head + sizeof(head), (size_t{1} + ... + count(args))).ptr;
  *end++ = '\r';
  *end++ = '\n';
  out.append(head, static_cast<size_t>(end - head));
  put_text(out, name);
  (put(out, args), ...);
}

// ── What comes back ─────────────────────────────────────────────────────────────────────────────

bool read(RedisValue &v, int64_t &to);
bool read(RedisValue &v, double &to);
bool read(RedisValue &v, bool &to);
bool read(RedisValue &v, std::string &to);
inline bool read(RedisValue &v, RedisValue &to) {
  to = std::move(v);
  return true;
}
template <typename T>
bool read(RedisValue &v, std::optional<T> &to);
template <typename A, typename B>
bool read(RedisValue &v, std::pair<A, B> &to);
template <typename T>
bool read(RedisValue &v, std::vector<T> &to);
template <typename K, typename V, typename... R>
bool read(RedisValue &v, std::map<K, V, R...> &to);
template <typename K, typename V, typename... R>
bool read(RedisValue &v, std::unordered_map<K, V, R...> &to);

template <typename T>
bool read(RedisValue &v, std::optional<T> &to) {
  if (v.is_null()) return true;
  return read(v, to.emplace());
}
template <typename A, typename B>
bool read(RedisValue &v, std::pair<A, B> &to) {
  auto a = v.take_array();
  return a.size() == 2 && read(a[0], to.first) && read(a[1], to.second);
}
/// Pairs come one element after the other, or each as an array of two.
template <typename T, typename Put>
bool read_each(RedisValue &v, Put put) {
  if (v.type() != RedisValue::Type::Array) return false;
  auto a = v.take_array();
  bool flat = false;
  if constexpr (Pair<T>) flat = !a.empty() && a.front().type() != RedisValue::Type::Array;
  if (flat && a.size() % 2 != 0) return false;
  for (size_t i = 0; i < a.size(); ++i) {
    T one{};
    if constexpr (Pair<T>) {
      if (flat) {
        if (!read(a[i], one.first) || !read(a[i + 1], one.second)) return false;
        ++i;
        put(std::move(one), a.size() / 2);
        continue;
      }
    }
    if (!read(a[i], one)) return false;
    put(std::move(one), a.size());
  }
  return true;
}
template <typename T>
bool read(RedisValue &v, std::vector<T> &to) {
  return read_each<T>(v, [&](T one, size_t n) {
    if (to.empty()) to.reserve(n);
    to.push_back(std::move(one));
  });
}
template <typename K, typename V, typename... R>
bool read(RedisValue &v, std::map<K, V, R...> &to) {
  return read_each<std::pair<K, V>>(v, [&](std::pair<K, V> one, size_t) { to.insert(std::move(one)); });
}
template <typename K, typename V, typename... R>
bool read(RedisValue &v, std::unordered_map<K, V, R...> &to) {
  return read_each<std::pair<K, V>>(v, [&](std::pair<K, V> one, size_t) { to.insert(std::move(one)); });
}

/// Waits for the answer to a command that has been sent. Lives where the caller keeps it.
class CallBase : public Reactor::Soon {
public:
  CallBase() noexcept { run_ = [](Reactor::Soon *s) { static_cast<CallBase *>(s)->go_on(); }; }
  CallBase(CallBase &&o) noexcept;
  CallBase &operator=(CallBase &&) = delete;
  CallBase(const CallBase &) = delete;
  CallBase &operator=(const CallBase &) = delete;
  ~CallBase() {
    if (connection_ != nullptr || reactor_ != nullptr) [[unlikely]] give_up();
  }

  [[nodiscard]] bool await_ready() const noexcept { return is_here_; }
  void await_suspend(std::coroutine_handle<> h) noexcept { handle_ = h; }

protected:
  /// The answer, or the error if it was one. For `await_resume()`.
  Result<void> result();
  RedisValue value_;

private:
  friend class RedisConnection;
  void go_on() {
    reactor_ = nullptr;
    handle_.resume(); // last: it may destroy this
  }
  void give_up() noexcept;

  RedisConnection *connection_ = nullptr; ///< While the answer is to come.
  std::shared_ptr<std::string> message_;  ///< Where the client keeps the text of the last error.
  Reactor *reactor_ = nullptr;            ///< While it is about to be resumed.
  std::coroutine_handle<> handle_;
  std::error_code error_;
  uint64_t first_ = 0; ///< The number of its first answer,
  uint32_t count_ = 1; ///< and how many it gets.
  bool is_here_ = false;
};

} // namespace detail

/** @brief The answer to come: `co_await` gives `Result<T>`. It may be awaited once, or not at all. */
template <typename T>
class [[nodiscard]] Call : public detail::CallBase {
public:
  Result<T> await_resume() {
    if (auto r = this->result(); !r) return std::unexpected(r.error());
    if constexpr (std::is_void_v<T>) {
      return {};
    } else {
      T to{};
      if (!detail::read(this->value_, to)) return std::unexpected(make_error_code(DbError::QueryFailed)); // another type
      return to;
    }
  }
  operator Task<Result<T>>() && { // NOLINT(google-explicit-constructor)
    return [](Call c) -> Task<Result<T>> { co_return co_await c; }(std::move(*this));
  }
};

/** @brief Commands to be run as one: see `RedisClient::transaction()`. */
class RedisCommands {
public:
  template <detail::Argument... A>
  RedisCommands &add(std::string_view name, const A &...args) {
    detail::put_command(text_, name, args...);
    ++size_;
    return *this;
  }
  [[nodiscard]] size_t size() const noexcept { return size_; }

private:
  friend class RedisClient;
  std::string text_;
  uint32_t size_ = 0;
};

/** @brief See the top of this file. Belongs to the thread of the reactor where it is used. */
class RedisClient {
public:
  /** @brief Does nothing yet: the first call connects. */
  explicit RedisClient(RedisConfig config);
  ~RedisClient();
  RedisClient(const RedisClient &) = delete;
  RedisClient &operator=(const RedisClient &) = delete;

  /** @brief Connect now, to know whether it works. */
  static Task<Result<std::unique_ptr<RedisClient>>> connect(std::string_view dsn);
  static Task<Result<std::unique_ptr<RedisClient>>> connect(RedisConfig config);

  /**
   * @brief Any command.
   *
   * Arguments are strings, numbers, and ranges or pairs of them, which count as so many arguments.
   * `T` is what comes back: `int64_t`, `double`, `bool`, `std::string`, `std::vector`, `std::pair`
   * or a map of these, `std::optional` if it may be nil, `void` if only success matters, and
   * `RedisValue` for anything. An answer of another type is an error.
   *
   * Not for commands that change how a connection works: `SUBSCRIBE` (see `RedisSubscriber`),
   * `MONITOR`, `HELLO`, `RESET`, `QUIT` and `CLIENT REPLY`.
   */
  template <typename T = RedisValue, detail::Argument... A>
  Call<T> call(std::string_view name, const A &...args) {
    return issue<T>(std::chrono::milliseconds(0), name, args...);
  }
  /** @brief The same with a command whose length is known only at run time. */
  Call<RedisValue> command(const std::vector<std::string> &args);
  Call<RedisValue> command(std::initializer_list<std::string_view> args);

  /** @brief The text of the error that `co_await` has just returned, until the next one. */
  [[nodiscard]] std::string_view error_message() const noexcept;
  /** @brief Whether there is a connection at the moment. */
  [[nodiscard]] bool is_connected() const noexcept;

  // ── Strings ────────────────────────────────────────────────────────────────

  Call<void> ping() { return call<void>("PING"); }
  Call<std::optional<std::string>> get(std::string_view key) { return call<std::optional<std::string>>("GET", key); }
  Call<void> set(std::string_view key, std::string_view value) { return call<void>("SET", key, value); }
  /** @param ttl How long it stays, to the millisecond. A number means seconds. */
  Call<void> set(std::string_view key, std::string_view value, std::chrono::milliseconds ttl) {
    return call<void>("SET", key, value, "PX", ttl.count());
  }
  Call<void> set(std::string_view key, std::string_view value, int64_t ttl_seconds) {
    return call<void>("SET", key, value, "EX", ttl_seconds);
  }
  /** @returns Whether it was set: false if `only_if_new` or `only_if_there` was against it. */
  Call<bool> set(std::string_view key, std::string_view value, const SetOptions &options);
  Call<bool> setnx(std::string_view key, std::string_view value) { return call<bool>("SETNX", key, value); }
  Call<std::optional<std::string>> getdel(std::string_view key) { return call<std::optional<std::string>>("GETDEL", key); }
  template <detail::Argument R = detail::Texts>
  Call<std::vector<std::optional<std::string>>> mget(const R &keys) {
    return call<std::vector<std::optional<std::string>>>("MGET", keys);
  }
  /** @param pairs A map, or a vector of pairs. */
  template <detail::Argument R = detail::Pairs>
  Call<void> mset(const R &pairs) {
    return call<void>("MSET", pairs);
  }
  Call<int64_t> append(std::string_view key, std::string_view value) { return call<int64_t>("APPEND", key, value); }
  Call<int64_t> incr(std::string_view key) { return call<int64_t>("INCR", key); }
  Call<int64_t> incrby(std::string_view key, int64_t delta) { return call<int64_t>("INCRBY", key, delta); }
  Call<double> incrbyfloat(std::string_view key, double delta) { return call<double>("INCRBYFLOAT", key, delta); }
  Call<int64_t> decr(std::string_view key) { return call<int64_t>("DECR", key); }
  Call<int64_t> decrby(std::string_view key, int64_t delta) { return call<int64_t>("DECRBY", key, delta); }

  // ── Keys ───────────────────────────────────────────────────────────────────

  /** @param keys One, or a range of them. */
  template <detail::Argument K = detail::Texts>
  Call<int64_t> del(const K &keys) {
    return call<int64_t>("DEL", keys);
  }
  template <detail::Argument K = detail::Texts>
  Call<int64_t> unlink(const K &keys) {
    return call<int64_t>("UNLINK", keys);
  }
  Call<bool> exists(std::string_view key) { return call<bool>("EXISTS", key); }
  Call<bool> expire(std::string_view key, int64_t seconds) { return call<bool>("EXPIRE", key, seconds); }
  Call<bool> expire(std::string_view key, std::chrono::milliseconds ttl) { return call<bool>("PEXPIRE", key, ttl.count()); }
  Call<bool> persist(std::string_view key) { return call<bool>("PERSIST", key); }
  /** @brief In seconds. -1: stays for ever, -2: there is no such key. */
  Call<int64_t> ttl(std::string_view key) { return call<int64_t>("TTL", key); }
  Call<int64_t> pttl(std::string_view key) { return call<int64_t>("PTTL", key); }
  Call<void> rename(std::string_view from, std::string_view to) { return call<void>("RENAME", from, to); }
  Call<std::string> type(std::string_view key) { return call<std::string>("TYPE", key); }
  /** @brief The server does nothing else meanwhile: `scan()` for more than a few thousand keys. */
  Call<std::vector<std::string>> keys(std::string_view pattern) { return call<std::vector<std::string>>("KEYS", pattern); }
  /** @returns The next cursor, "0" at the end, and some keys. Begin with "0". */
  Call<std::pair<std::string, std::vector<std::string>>> scan(std::string_view cursor, std::string_view pattern = "*", int64_t count = 100) {
    return call<std::pair<std::string, std::vector<std::string>>>("SCAN", cursor, "MATCH", pattern, "COUNT", count);
  }

  // ── Hashes ─────────────────────────────────────────────────────────────────

  Call<std::optional<std::string>> hget(std::string_view key, std::string_view field) {
    return call<std::optional<std::string>>("HGET", key, field);
  }
  /** @returns Whether the field is new. */
  Call<bool> hset(std::string_view key, std::string_view field, std::string_view value) { return call<bool>("HSET", key, field, value); }
  /** @returns How many of the fields are new. */
  template <std::ranges::sized_range R = detail::Pairs>
  Call<int64_t> hset(std::string_view key, const R &pairs) {
    return call<int64_t>("HSET", key, pairs);
  }
  Call<bool> hsetnx(std::string_view key, std::string_view field, std::string_view value) { return call<bool>("HSETNX", key, field, value); }
  template <detail::Argument R = detail::Texts>
  Call<std::vector<std::optional<std::string>>> hmget(std::string_view key, const R &fields) {
    return call<std::vector<std::optional<std::string>>>("HMGET", key, fields);
  }
  Call<std::vector<std::pair<std::string, std::string>>> hgetall(std::string_view key) {
    return call<std::vector<std::pair<std::string, std::string>>>("HGETALL", key);
  }
  template <detail::Argument R = detail::Texts>
  Call<int64_t> hdel(std::string_view key, const R &fields) {
    return call<int64_t>("HDEL", key, fields);
  }
  Call<bool> hexists(std::string_view key, std::string_view field) { return call<bool>("HEXISTS", key, field); }
  Call<int64_t> hincrby(std::string_view key, std::string_view field, int64_t delta) { return call<int64_t>("HINCRBY", key, field, delta); }
  Call<std::vector<std::string>> hkeys(std::string_view key) { return call<std::vector<std::string>>("HKEYS", key); }
  Call<std::vector<std::string>> hvals(std::string_view key) { return call<std::vector<std::string>>("HVALS", key); }
  Call<int64_t> hlen(std::string_view key) { return call<int64_t>("HLEN", key); }

  // ── Lists ──────────────────────────────────────────────────────────────────

  template <detail::Argument R = detail::Texts>
  Call<int64_t> lpush(std::string_view key, const R &values) {
    return call<int64_t>("LPUSH", key, values);
  }
  template <detail::Argument R = detail::Texts>
  Call<int64_t> rpush(std::string_view key, const R &values) {
    return call<int64_t>("RPUSH", key, values);
  }
  Call<std::optional<std::string>> lpop(std::string_view key) { return call<std::optional<std::string>>("LPOP", key); }
  Call<std::optional<std::string>> rpop(std::string_view key) { return call<std::optional<std::string>>("RPOP", key); }
  Call<std::vector<std::string>> lrange(std::string_view key, int64_t first, int64_t last) {
    return call<std::vector<std::string>>("LRANGE", key, first, last);
  }
  Call<void> ltrim(std::string_view key, int64_t first, int64_t last) { return call<void>("LTRIM", key, first, last); }
  Call<std::optional<std::string>> lindex(std::string_view key, int64_t at) { return call<std::optional<std::string>>("LINDEX", key, at); }
  Call<int64_t> llen(std::string_view key) { return call<int64_t>("LLEN", key); }
  /**
   * @brief Wait until one of the lists has something. Needs a connection of its own.
   * @param wait 0: for ever.
   * @returns The key and the value, or nothing if the time is up.
   */
  template <detail::Argument R = detail::Texts>
  Call<std::optional<std::pair<std::string, std::string>>> blpop(const R &keys, std::chrono::milliseconds wait) {
    return issue<std::optional<std::pair<std::string, std::string>>>(blocking(wait), "BLPOP", keys, seconds(wait));
  }
  template <detail::Argument R = detail::Texts>
  Call<std::optional<std::pair<std::string, std::string>>> brpop(const R &keys, std::chrono::milliseconds wait) {
    return issue<std::optional<std::pair<std::string, std::string>>>(blocking(wait), "BRPOP", keys, seconds(wait));
  }
  /** @brief Any other command that blocks: it may take `wait` longer than others. 0: for ever. */
  template <typename T = RedisValue, detail::Argument... A>
  Call<T> blocking_call(std::chrono::milliseconds wait, std::string_view name, const A &...args) {
    return issue<T>(blocking(wait), name, args...);
  }

  // ── Sets ───────────────────────────────────────────────────────────────────

  template <detail::Argument R = detail::Texts>
  Call<int64_t> sadd(std::string_view key, const R &members) {
    return call<int64_t>("SADD", key, members);
  }
  template <detail::Argument R = detail::Texts>
  Call<int64_t> srem(std::string_view key, const R &members) {
    return call<int64_t>("SREM", key, members);
  }
  Call<std::vector<std::string>> smembers(std::string_view key) { return call<std::vector<std::string>>("SMEMBERS", key); }
  Call<int64_t> scard(std::string_view key) { return call<int64_t>("SCARD", key); }
  Call<bool> sismember(std::string_view key, std::string_view member) { return call<bool>("SISMEMBER", key, member); }

  // ── Sorted sets ────────────────────────────────────────────────────────────

  Call<int64_t> zadd(std::string_view key, double score, std::string_view member) { return call<int64_t>("ZADD", key, score, member); }
  Call<double> zincrby(std::string_view key, double delta, std::string_view member) { return call<double>("ZINCRBY", key, delta, member); }
  template <detail::Argument R = detail::Texts>
  Call<int64_t> zrem(std::string_view key, const R &members) {
    return call<int64_t>("ZREM", key, members);
  }
  Call<std::vector<std::string>> zrange(std::string_view key, int64_t first, int64_t last) {
    return call<std::vector<std::string>>("ZRANGE", key, first, last);
  }
  Call<std::vector<std::pair<std::string, double>>> zrange_with_scores(std::string_view key, int64_t first, int64_t last) {
    return call<std::vector<std::pair<std::string, double>>>("ZRANGE", key, first, last, "WITHSCORES");
  }
  /** @param min,max As Redis wants them: "1.5", "(1.5", "-inf". */
  Call<std::vector<std::string>> zrangebyscore(std::string_view key, std::string_view min, std::string_view max) {
    return call<std::vector<std::string>>("ZRANGEBYSCORE", key, min, max);
  }
  Call<std::optional<double>> zscore(std::string_view key, std::string_view member) { return call<std::optional<double>>("ZSCORE", key, member); }
  Call<int64_t> zcard(std::string_view key) { return call<int64_t>("ZCARD", key); }
  Call<std::optional<int64_t>> zrank(std::string_view key, std::string_view member) { return call<std::optional<int64_t>>("ZRANK", key, member); }

  // ── Scripts, messages, the server ──────────────────────────────────────────

  template <typename T = RedisValue, detail::Argument K = detail::Texts, detail::Argument A = detail::Texts>
  Call<T> eval(std::string_view script, const K &keys, const A &args) {
    return call<T>("EVAL", script, detail::count(keys), keys, args);
  }
  /** @returns How many have received it. */
  Call<int64_t> publish(std::string_view channel, std::string_view message) { return call<int64_t>("PUBLISH", channel, message); }
  Call<std::string> info() { return call<std::string>("INFO"); }
  Call<void> flushdb() { return call<void>("FLUSHDB"); }

  // ── Transactions ───────────────────────────────────────────────────────────

  /**
   * @brief Run commands as one: nobody else's come in between, also not those of other coroutines.
   *
   * @code
   * auto r = co_await redis.transaction(RedisCommands().add("INCRBY", "a", -5).add("INCRBY", "b", 5));
   * @endcode
   * @returns An answer for each. One that failed while they ran is an error among them; the others
   *          have taken effect all the same. If the server refused a command nothing was done:
   *          `TransactionFailed`. If something that was watched has changed: `SerializationFailure`,
   *          for which `is_transient()` is true.
   */
  Call<std::vector<RedisValue>> transaction(const RedisCommands &commands);
  Call<std::vector<RedisValue>> transaction(const std::vector<std::vector<std::string>> &commands);

  /**
   * @brief The next transaction does nothing if one of the keys changes until then.
   *
   * For this and `multi()` the connection must belong to one coroutine alone. If it breaks, the
   * next transaction fails with `ConnectionLost`, because nobody has watched meanwhile.
   */
  template <detail::Argument R = detail::Texts>
  Call<void> watch(const R &keys) {
    watch_or_multi();
    return call<void>("WATCH", keys);
  }
  Call<void> unwatch();
  /** @brief Until `exec()` or `discard()` the answer to each command is "QUEUED": use `call()`. */
  Call<void> multi();
  /** @brief See `transaction()`. */
  Call<std::vector<RedisValue>> exec();
  Call<void> discard();

private:
  friend class RedisPool;
  friend class PooledRedisConnection;
  static std::chrono::milliseconds blocking(std::chrono::milliseconds wait) noexcept {
    return wait.count() == 0 ? std::chrono::milliseconds::max() : wait;
  }
  static double seconds(std::chrono::milliseconds wait) noexcept { return static_cast<double>(wait.count()) / 1000; }

  template <typename T, detail::Argument... A>
  Call<T> issue(std::chrono::milliseconds longer, std::string_view name, const A &...args) {
    Call<T> c;
    if (std::string *out = begin(c, name)) {
      const size_t size = out->size();
      try {
        detail::put_command(*out, name, args...);
        sent(c, longer);
      } catch (...) { // no memory
        out->resize(size);
        throw;
      }
    }
    return c;
  }
  /// Where to write the command, or nothing: then the call has its error already.
  std::string *begin(detail::CallBase &c, std::string_view name);
  void sent(detail::CallBase &c, std::chrono::milliseconds longer);
  void watch_or_multi();
  Call<std::vector<RedisValue>> run(std::string_view commands, uint32_t n);
  /// Before another thread gets it.
  void rest() noexcept;

  std::unique_ptr<detail::RedisConnection> connection_;
};

// ── A connection for one coroutine at a time ─────────────────────────────────────────────────────

/** @brief Goes back to its pool when it is destroyed. */
class PooledRedisConnection {
public:
  PooledRedisConnection() = default; ///< None.
  PooledRedisConnection(PooledRedisConnection &&) noexcept = default;
  PooledRedisConnection &operator=(PooledRedisConnection &&o) noexcept;
  PooledRedisConnection(const PooledRedisConnection &) = delete;
  PooledRedisConnection &operator=(const PooledRedisConnection &) = delete;
  ~PooledRedisConnection();

  [[nodiscard]] RedisClient *operator->() const noexcept { return client_.get(); }
  [[nodiscard]] RedisClient &operator*() const noexcept { return *client_; }
  [[nodiscard]] RedisClient *get() const noexcept { return client_.get(); }

private:
  friend class RedisPool;
  struct Shared;
  PooledRedisConnection(std::unique_ptr<RedisClient> c, std::shared_ptr<Shared> s) noexcept;
  std::unique_ptr<RedisClient> client_;
  std::shared_ptr<Shared> shared_;
};

/**
 * @brief Connections for commands that block, and for `watch()` and `multi()`. For any thread.
 *
 * For everything else one `RedisClient` in each thread is faster.
 */
class RedisPool {
public:
  /** @brief Make a connection, to know whether it works; the others are made when they are needed. */
  static Task<Result<std::unique_ptr<RedisPool>>> create(std::string_view dsn, size_t size = 4);
  static Task<Result<std::unique_ptr<RedisPool>>> create(RedisConfig config, size_t size = 4);

  /** @brief Get one, or wait until somebody gives one back. `errc::timed_out` after `patience`. */
  Task<Result<PooledRedisConnection>> acquire(std::chrono::milliseconds patience = std::chrono::seconds(5));

  [[nodiscard]] size_t max_size() const noexcept;
  /** @brief Those not given out, connected or not. */
  [[nodiscard]] size_t idle_count() const noexcept;

private:
  using Shared = PooledRedisConnection::Shared;
  explicit RedisPool(std::shared_ptr<Shared> s) noexcept : shared_(std::move(s)) {}
  std::shared_ptr<Shared> shared_;
};

// ── Messages ─────────────────────────────────────────────────────────────────────────────────────

struct RedisMessage {
  std::string channel;
  std::string payload;
  std::string pattern; ///< Through which it came, or empty.
};

/**
 * @brief Receives what is published. Has a connection of its own; for one thread.
 *
 * @code
 * auto news = co_await redis::RedisSubscriber::connect(dsn, {"news"});
 * while (true) {
 *   auto m = co_await (*news)->next();
 *   if (!m) { log(m.error()); co_await sleep(1000); continue; }     // some may have been missed
 *   use(m->payload);
 * }
 * @endcode
 */
class RedisSubscriber {
public:
  /** @brief When it returns the server knows of the channels: no message after that is missed. */
  static Task<Result<std::unique_ptr<RedisSubscriber>>> connect(std::string_view dsn, std::vector<std::string> channels = {},
                                                                std::vector<std::string> patterns = {});
  static Task<Result<std::unique_ptr<RedisSubscriber>>> connect(RedisConfig config, std::vector<std::string> channels = {},
                                                                std::vector<std::string> patterns = {});
  ~RedisSubscriber();
  RedisSubscriber(const RedisSubscriber &) = delete;
  RedisSubscriber &operator=(const RedisSubscriber &) = delete;

  /** @brief More, or fewer, channels. Also while somebody waits in `next()`. Returns when it is sent. */
  Task<Result<void>> subscribe(std::string channel);
  Task<Result<void>> unsubscribe(std::string channel);
  Task<Result<void>> psubscribe(std::string pattern);
  Task<Result<void>> punsubscribe(std::string pattern);

  /**
   * @brief The next message. For one coroutine at a time.
   *
   * After `ConnectionLost` the next call connects and subscribes again; what was published in
   * between is lost. A server that says nothing for `timeout_ms` is asked whether it is still there.
   */
  Task<Result<RedisMessage>> next();

  [[nodiscard]] std::string_view error_message() const noexcept;

private:
  struct Impl;
  explicit RedisSubscriber(std::unique_ptr<Impl> impl) noexcept;
  std::unique_ptr<Impl> impl_;
};

} // namespace qbuem::redis
