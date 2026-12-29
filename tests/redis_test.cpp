#include <qbuem/db/redis_client.hpp>

#include "../src/detail/dsn.hpp"
#include "on_reactor.hpp"

#include <qbuem/core/cancel.hpp>
#include <qbuem/db/tls.hpp>

#include <qbuem/core/awaiters.hpp>

#include <arpa/inet.h>
#include <atomic>
#include <functional>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <random>
#include <set>
#include <sys/socket.h>
#include <unistd.h>

using namespace dbtest;
using namespace qbuem::redis;

namespace {

// ── What the server says, without a server ───────────────────────────────────────────────────────

using Got = RespParser::Got;

std::string show(const RedisValue &v) {
  switch (v.type()) {
  case RedisValue::Type::Null: return "nil";
  case RedisValue::Type::Integer: return std::to_string(v.as_int());
  case RedisValue::Type::String: return "'" + std::string(v.as_string()) + "'";
  case RedisValue::Type::Error: return "!" + std::string(v.as_string());
  case RedisValue::Type::Array: {
    std::string s = "[";
    for (const auto &e : v.as_array()) (s += s.size() > 1 ? "," : "") += show(e);
    return s + "]";
  }
  }
  return "?";
}
/// All answers in `wire`, which comes in pieces of `piece` bytes.
std::string parse_all(std::string_view wire, size_t piece) {
  RespParser p;
  std::string all;
  for (size_t at = 0; at < wire.size(); at += piece) {
    std::string_view data = wire.substr(at, piece);
    if (auto room = p.room(); !room.empty()) {
      const size_t n = std::min(room.size(), data.size());
      std::memcpy(room.data(), data.data(), n);
      p.received(n);
      data.remove_prefix(n);
    }
    for (Got g = p.parse(data); g != Got::Nothing; g = p.parse(data)) {
      if (g == Got::Garbage) return all + "garbage";
      all += show(p.take()) + ";";
    }
    EXPECT_TRUE(data.empty());
  }
  return all;
}

TEST(Resp, EveryAnswerInPiecesOfAnySize) {
  const std::string big(100'000, 'x');
  const std::pair<std::string, std::string> cases[] = {
      {"+OK\r\n:12\r\n:-9223372036854775808\r\n-ERR no\r\n", "'OK';12;-9223372036854775808;!ERR no;"},
      {"$5\r\nhello\r\n$0\r\n\r\n$-1\r\n*-1\r\n*0\r\n", "'hello';'';nil;nil;[];"},
      {"$4\r\na\r\nb\r\n+\r\n", "'a\r\nb';'';"},
      {"*3\r\n$1\r\na\r\n*2\r\n:1\r\n*0\r\n$-1\r\n:7\r\n", "['a',[1,[]],nil];7;"},
      {"*1\r\n*1\r\n*1\r\n-x\r\n+y\r\n", "[[[!x]]];'y';"},
      {"$100000\r\n" + big + "\r\n:1\r\n", "'" + big + "';1;"},
      {"*2\r\n$100000\r\n" + big + "\r\n$1\r\nz\r\n", "['" + big + "','z'];"},
  };
  for (const auto &[wire, expected] : cases)
    for (const size_t piece : {1UL, 2UL, 3UL, 7UL, 16UL, 4096UL, 20'000UL, wire.size()}) EXPECT_EQ(parse_all(wire, piece), expected) << piece;
}

TEST(Resp, WhatIsWrongIsGarbage) {
  std::string deep;
  for (int i = 0; i < 100'000; ++i) deep += "*1\r\n";
  for (const std::string &wire : {std::string("@x\r\n"), std::string("$x\r\n"), std::string("$3x\r\n"), std::string("$\r\n"), std::string("$-2\r\n"),
                                  std::string("$9223372036854775807\r\n"), std::string("$99999999999999999999\r\n"), std::string("*99999999\r\n"),
                                  std::string("*-7\r\n"), std::string(":1.5\r\n"), std::string(":\r\n"), std::string("\r\n"), std::string("+a\n"),
                                  std::string("$3\r\nabcd\r\n"), std::string("$3\r\nabc\n\r"), std::string("+") + std::string(70'000, 'a'), deep})
    for (const size_t piece : {1UL, 5UL, wire.size()}) EXPECT_EQ(parse_all(wire, piece), "garbage") << wire.substr(0, 30) << " in " << piece;
}

TEST(Resp, WhatIsOnlyAnnouncedTakesNoMemory) {
  RespParser p;
  std::string_view data = "$500000000\r\nabc";
  EXPECT_EQ(p.parse(data), Got::Nothing);
  EXPECT_LE(p.room().size(), 64U * 1024);
}

TEST(Dsn, EveryForm) {
  const auto of = [](std::string_view s) {
    const auto c = RedisConfig::from(s);
    if (!c) return std::string("-");
    return (c->tls ? "tls " : "") + c->user + "|" + c->password + "|" + (c->path.empty() ? c->host + "|" + std::to_string(c->port) : c->path) + "|" +
           std::to_string(c->database) + "|" + c->name + "|" + std::to_string(c->timeout_ms);
  };
  EXPECT_EQ(of("redis://localhost"), "||localhost|6379|0||5000");
  EXPECT_EQ(of("redis://"), "||127.0.0.1|6379|0||5000");
  EXPECT_EQ(of("rediss://:pw@h:1/2"), "tls |pw|h|1|2||5000");
  EXPECT_EQ(of("redis://ann:s%40%2F%3a%25x@h/3?name=web&timeout_ms=0"), "ann|s@/:%x|h|6379|3|web|0");
  EXPECT_EQ(of("redis://ann:a@b/c@h:7"), "ann|a@b/c|h|7|0||5000");
  EXPECT_EQ(of("redis://[::1]:7/1"), "||::1|7|1||5000");
  EXPECT_EQ(of("unix:///tmp/r.sock?db=4"), std::string("||/tmp/r.sock|4||5000"));
  for (const char *bad : {"", "localhost", "://x", "http://x", "redis://h:0", "redis://h:99999", "redis://h:x", "redis://h/x", "redis://h/-1", "redis://%zz", "redis://u:%4@h",
                          "redis://h?x=1", "redis://h?timeout_ms=x", "redis://h?=", "redis://[::1", "redis://[::1]x", "redis://%00", "unix://", "unix://h/x"})
    EXPECT_EQ(of(bad), "-") << bad;
}

// ── With a server ────────────────────────────────────────────────────────────────────────────────

class Redis : public testing::Test {
protected:
  Loop loop;
  std::string dsn = server("QBUEM_TEST_REDIS");

  template <typename F>
  void with(F f) {
    loop.run([&]() -> Task<void> {
      auto r = co_await RedisClient::connect(dsn);
      EXPECT_TRUE(r) << qbuem::db::last_connect_error();
      if (!r) co_return;
      EXPECT_TRUE(co_await (*r)->flushdb());
      co_await f(**r);
    });
  }
};

/// The value, or what went wrong.
template <typename T>
T must(Result<T> r) {
  EXPECT_TRUE(r) << (r ? "" : r.error().message());
  return r ? std::move(*r) : T{};
}

/// Or nothing, if it went well.
template <typename T>
std::error_code error_of(const Result<T> &r) {
  return r ? std::error_code{} : r.error();
}

using Strings = std::vector<std::string>;
// Functions, because GCC 13 has an internal error if a list of strings is in the same expression as a co_await.
Strings strings(std::initializer_list<std::string_view> all) { return {all.begin(), all.end()}; }
std::vector<std::optional<std::string>> maybe(std::initializer_list<const char *> all) {
  std::vector<std::optional<std::string>> to;
  for (const char *one : all) to.push_back(one != nullptr ? std::optional<std::string>(one) : std::nullopt);
  return to;
}

TEST_F(Redis, Strings_) {
  with([](RedisClient &r) -> Task<void> {
    EXPECT_TRUE(co_await r.set("k", "v"));
    EXPECT_EQ(must(co_await r.get("k")), "v");
    EXPECT_EQ(must(co_await r.get("none")), std::nullopt);
    EXPECT_TRUE(co_await r.set("t", "v", 100));
    EXPECT_EQ(must(co_await r.ttl("t")), 100);
    EXPECT_TRUE(co_await r.set("t", "v", 1500ms));
    const auto left = must(co_await r.pttl("t"));
    EXPECT_TRUE(left > 1000 && left <= 1500) << left;
    EXPECT_FALSE(must(co_await r.set("k", "w", SetOptions{.only_if_new = true})));
    EXPECT_TRUE(must(co_await r.set("k", "w", SetOptions{.ttl = 5s, .only_if_there = true})));
    EXPECT_TRUE(must(co_await r.set("k", "x", SetOptions{.keep_ttl = true})));
    EXPECT_GT(must(co_await r.pttl("k")), 0);
    EXPECT_FALSE(must(co_await r.setnx("k", "y")));
    EXPECT_EQ(must(co_await r.getdel("k")), "x");
    EXPECT_FALSE(must(co_await r.exists("k")));
    EXPECT_EQ(must(co_await r.incr("n")), 1);
    EXPECT_EQ(must(co_await r.incrby("n", 41)), 42);
    EXPECT_EQ(must(co_await r.decr("n")), 41);
    EXPECT_EQ(must(co_await r.decrby("n", 1)), 40);
    EXPECT_EQ(must(co_await r.incrbyfloat("n", 0.5)), 40.5);
    EXPECT_EQ(must(co_await r.append("a", "bc")), 2);
    EXPECT_TRUE(co_await r.mset({{"x", "1"}, {"y", "2"}}));
    const std::map<std::string, std::string> two = {{"x", "1"}, {"y", "2"}};
    EXPECT_TRUE(co_await r.mset(two));
    EXPECT_EQ(must(co_await r.mget({"x", "none", "y"})), maybe({"1", nullptr, "2"}));
    EXPECT_EQ(must(co_await r.del({"x", "y", "none"})), 2);
    EXPECT_EQ(must(co_await r.unlink("a")), 1);
    EXPECT_TRUE(must(co_await r.expire("n", 100)));
    EXPECT_TRUE(must(co_await r.persist("n")));
    EXPECT_EQ(must(co_await r.ttl("n")), -1);
    EXPECT_TRUE(co_await r.rename("n", "m"));
    EXPECT_EQ(must(co_await r.type("m")), "string");
    EXPECT_EQ(must(co_await r.keys("m*")), strings({"m"}));
    EXPECT_NE(must(co_await r.info()).find("redis_version"), std::string::npos);
  });
}

TEST_F(Redis, Collections) {
  with([](RedisClient &r) -> Task<void> {
    EXPECT_TRUE(must(co_await r.hset("h", "a", "1")));
    EXPECT_FALSE(must(co_await r.hset("h", "a", "2")));
    const std::vector<std::pair<std::string, int>> two = {{"b", 3}, {"c", 4}};
    const std::vector<std::pair<std::string, std::string>> three = {{"a", "2"}, {"b", "3"}, {"c", "4"}};
    const std::map<std::string, int64_t> numbers = {{"a", 2}, {"b", 3}, {"c", 4}};
    const std::vector<std::pair<std::string, double>> lowest = {{"b", -INFINITY}};
    EXPECT_EQ(must(co_await r.hset("h", two)), 2);
    EXPECT_EQ(must(co_await r.hset("h", {{"b", "3"}, {"c", "4"}})), 0);
    EXPECT_FALSE(must(co_await r.hsetnx("h", "a", "9")));
    EXPECT_EQ(must(co_await r.hget("h", "a")), "2");
    EXPECT_EQ(must(co_await r.hget("h", "z")), std::nullopt);
    EXPECT_EQ(must(co_await r.hgetall("h")), three);
    EXPECT_EQ((must(co_await r.call<std::map<std::string, int64_t>>("HGETALL", "h"))), numbers);
    EXPECT_EQ(must(co_await r.hmget("h", {"c", "z"})), maybe({"4", nullptr}));
    EXPECT_EQ(must(co_await r.hincrby("h", "a", 5)), 7);
    EXPECT_TRUE(must(co_await r.hexists("h", "a")));
    EXPECT_EQ(must(co_await r.hdel("h", "a")), 1);
    EXPECT_EQ(must(co_await r.hlen("h")), 2);
    EXPECT_EQ(must(co_await r.hkeys("h")), strings({"b", "c"}));
    EXPECT_EQ(must(co_await r.hvals("h")), strings({"3", "4"}));

    EXPECT_EQ(must(co_await r.rpush("l", {"1", "2", "3"})), 3);
    EXPECT_EQ(must(co_await r.lpush("l", "0")), 4);
    EXPECT_EQ(must(co_await r.lrange("l", 0, -1)), strings({"0", "1", "2", "3"}));
    EXPECT_EQ(must(co_await r.call<std::vector<int64_t>>("LRANGE", "l", 0, -1)), (std::vector<int64_t>{0, 1, 2, 3}));
    EXPECT_EQ(must(co_await r.lindex("l", 1)), "1");
    EXPECT_EQ(must(co_await r.lpop("l")), "0");
    EXPECT_EQ(must(co_await r.rpop("l")), "3");
    EXPECT_TRUE(co_await r.ltrim("l", 0, 0));
    EXPECT_EQ(must(co_await r.llen("l")), 1);
    EXPECT_EQ(must(co_await r.lpop("none")), std::nullopt);
    EXPECT_EQ(must(co_await r.lrange("none", 0, -1)), Strings{});

    EXPECT_EQ(must(co_await r.sadd("s", {"a", "b", "a"})), 2);
    EXPECT_TRUE(must(co_await r.sismember("s", "a")));
    EXPECT_EQ(must(co_await r.srem("s", "a")), 1);
    EXPECT_EQ(must(co_await r.smembers("s")), strings({"b"}));
    EXPECT_EQ(must(co_await r.scard("s")), 1);

    // The number that comes back is the one that was sent, to the last bit.
    for (const double d : {0.1, 1e300, 5e-324, -1.7976931348623157e308, 1.0 / 3, 0.0000001}) {
      EXPECT_TRUE(co_await r.zadd("z", d, "m"));
      EXPECT_EQ(must(co_await r.zscore("z", "m")), d);
    }
    EXPECT_EQ(must(co_await r.zadd("z", 1, "a")), 1);
    EXPECT_EQ(must(co_await r.zadd("z", -INFINITY, "b")), 1);
    EXPECT_EQ(must(co_await r.zrange("z", 0, -1)), strings({"b", "m", "a"}));
    EXPECT_EQ(must(co_await r.zrange_with_scores("z", 0, 0)), lowest);
    EXPECT_EQ(must(co_await r.zrangebyscore("z", "(0", "+inf")), strings({"m", "a"}));
    EXPECT_EQ(must(co_await r.zincrby("z", 1.5, "a")), 2.5);
    EXPECT_EQ(must(co_await r.zrank("z", "a")), 2);
    EXPECT_EQ(must(co_await r.zrank("z", "none")), std::nullopt);
    EXPECT_EQ(must(co_await r.zrem("z", "a")), 1);
    EXPECT_EQ(must(co_await r.zcard("z")), 2);

    EXPECT_EQ(must(co_await r.eval<std::string>("return KEYS[1]..ARGV[1]..#ARGV", {"k"}, {"x", "y"})), "kx2");
    EXPECT_EQ(must(co_await r.command({"ECHO", "hi"})).as_string(), "hi");
    std::set<std::string> found;
    std::string cursor = "0";
    do {
      auto page = must(co_await r.scan(cursor, "*", 1));
      cursor = page.first;
      found.insert(page.second.begin(), page.second.end());
    } while (cursor != "0" && !cursor.empty());
    EXPECT_EQ(found, (std::set<std::string>{"h", "l", "s", "z"}));
  });
}

TEST_F(Redis, AnyBytesOfAnyLength) {
  with([](RedisClient &r) -> Task<void> {
    std::string all;
    for (int i = 0; i < 256; ++i) all += static_cast<char>(i);
    for (const size_t n : {0UL, 1UL, 255UL, 16'383UL, 16'384UL, 16'385UL, 100'000UL, 20'000'000UL}) {
      std::string v;
      while (v.size() < n) v += all;
      v.resize(n);
      EXPECT_TRUE(co_await r.set(all, v));
      const auto got = must(co_await r.get(all));
      EXPECT_TRUE(got == v) << n;
    }
  });
}

TEST_F(Redis, ErrorsHaveTheirText) {
  with([](RedisClient &r) -> Task<void> {
    EXPECT_TRUE(co_await r.set("k", "v"));
    auto bad = co_await r.incr("k");
    EXPECT_EQ(error_of(bad), DbError::QueryFailed);
    EXPECT_EQ(r.error_message(), "ERR value is not an integer or out of range");
    EXPECT_EQ(error_of(co_await r.lpop("k")), DbError::QueryFailed);
    EXPECT_TRUE(r.error_message().starts_with("WRONGTYPE")) << r.error_message();
    EXPECT_EQ(error_of(co_await r.call<int64_t>("GET", "k")), DbError::QueryFailed) << "a string, not a number";
    EXPECT_EQ(error_of(co_await r.call("SUBSCRIBE", "x")), DbError::InvalidArgument);
    EXPECT_EQ(error_of(co_await r.call("monitor")), DbError::InvalidArgument);
    EXPECT_EQ(error_of(co_await r.command({})), DbError::InvalidArgument);
    EXPECT_EQ(must(co_await r.get("k")), "v") << "and it goes on";
  });
}

TEST_F(Redis, WhoIsWho) {
  const std::string at = dsn.substr(dsn.rfind('@') + 1);
  loop.run([&]() -> Task<void> {
    auto ann = co_await RedisClient::connect("redis://ann:s%40%2F%3A%25x@" + at + "/2?name=tester");
    EXPECT_TRUE(ann) << qbuem::db::last_connect_error();
    if (ann) {
      EXPECT_EQ(must(co_await (*ann)->call<std::string>("ACL", "WHOAMI")), "ann");
      const auto list = must(co_await (*ann)->call<std::string>("CLIENT", "INFO"));
      EXPECT_TRUE(list.find("name=tester") != std::string::npos && list.find("db=2") != std::string::npos) << list;
    }
    auto bob = co_await RedisClient::connect("redis://bob:b@" + at);
    EXPECT_TRUE(bob) << qbuem::db::last_connect_error();
    if (bob) {
      EXPECT_TRUE(co_await (*bob)->get("b"));
      EXPECT_EQ(error_of(co_await (*bob)->set("b", "x")), DbError::AuthenticationFailed);
    }
    for (const char *who : {"redis://ann:wrong@", "redis://:wrong@", "redis://"})
      EXPECT_EQ(error_of(co_await RedisClient::connect(who + at)), DbError::AuthenticationFailed) << who << qbuem::db::last_connect_error();
    EXPECT_EQ(error_of(co_await RedisClient::connect("redis://:test@" + at + "/9999")), DbError::ConnectionFailed);
    EXPECT_EQ(error_of(co_await RedisClient::connect("redis://127.0.0.1:1")), DbError::ConnectionFailed);
    EXPECT_EQ(error_of(co_await RedisClient::connect("nonsense")), DbError::InvalidArgument);
  });
}

TEST_F(Redis, ManyCoroutinesShareOneConnection) {
  with([](RedisClient &r) -> Task<void> {
    static const auto work = [](RedisClient &c, int id, int &left) -> Task<void> {
      for (int i = 0; i < 100; ++i) {
        const std::string key = "k" + std::to_string(id);
        const std::string value = std::to_string(id * 1000 + i) + std::string(static_cast<size_t>(id % 7 * 100), 'x');
        EXPECT_TRUE(co_await c.set(key, value));
        auto a = c.get(key);
        auto b = c.incr("all");
        EXPECT_GT(must(co_await b), 0); // in any order
        EXPECT_EQ(must(co_await a), value);
      }
      --left;
    };
    int left = 200;
    std::vector<Task<void>> all;
    for (int i = 0; i < 200; ++i) {
      all.push_back(work(r, i, left));
      all.back().start();
    }
    for (auto &t : all) co_await t;
    EXPECT_EQ(left, 0);
    EXPECT_EQ(must(co_await r.get("all")), "20000");
  });
}

TEST_F(Redis, NobodyHasToWaitForAnAnswer) {
  with([](RedisClient &r) -> Task<void> {
    for (int i = 0; i < 1000; ++i) {
      { auto dropped = r.incr("n"); }
      auto one = r.call<std::string>("ECHO", i);
      auto moved = std::move(one);
      if (i % 3 == 0) continue;
      EXPECT_EQ(must(co_await moved), std::to_string(i));
    }
    EXPECT_EQ(must(co_await r.get("n")), "1000");
    // Given up while it waits: the answer that comes later is not taken for that of somebody else.
    auto late = r.call<std::string>("ECHO", "late");
    EXPECT_EQ(error_of(co_await with_timeout(Task<Result<std::string>>(std::move(late)), 0ms)), std::errc::timed_out);
    EXPECT_EQ(must(co_await r.call<std::string>("ECHO", "next")), "next");
    // A Task, and an answer that is there before anybody asks.
    Task<Result<int64_t>> task = r.incr("n");
    co_await sleep(20);
    EXPECT_EQ(must(co_await task), 1001);
  });
}

TEST_F(Redis, Transactions) {
  with([](RedisClient &r) -> Task<void> {
    auto a = must(co_await r.transaction(RedisCommands().add("SET", "a", 1).add("INCRBY", "a", 5).add("GET", "a")));
    EXPECT_TRUE(a.size() == 3 && a[0].is_ok() && a[1].as_int() == 6 && a[2].as_string() == "6");
    const std::vector<Strings> commands = {{"SET", "a", "x"}, {"INCR", "a"}, {"SET", "b", "y"}}; // in the call GCC 14 fails
    a = must(co_await r.transaction(commands));
    EXPECT_TRUE(a.size() == 3 && a[1].is_error()) << "one of them fails";
    EXPECT_EQ(must(co_await r.get("b")), "y") << "the others do not";
    EXPECT_TRUE(must(co_await r.transaction(RedisCommands())).empty());
    // Refused as a whole, and why.
    auto bad = co_await r.transaction(RedisCommands().add("SET", "a", "z").add("SET", "a").add("NOSUCH"));
    EXPECT_EQ(error_of(bad), DbError::TransactionFailed);
    EXPECT_NE(r.error_message().find("wrong number of arguments"), std::string_view::npos) << r.error_message();
    EXPECT_EQ(must(co_await r.get("a")), "x");

    // Of many coroutines at once, none gets in between.
    static const auto work = [](RedisClient &c, int id) -> Task<void> {
      for (int i = 0; i < 50; ++i) {
        const auto t = must(co_await c.transaction(RedisCommands().add("INCR", "t").add("INCR", "t").add("ECHO", id)));
        EXPECT_TRUE(t.size() == 3 && t[1].as_int() == t[0].as_int() + 1 && t[2].as_string() == std::to_string(id));
        EXPECT_TRUE(co_await c.incrby("t", 10));
      }
    };
    std::vector<Task<void>> all;
    for (int i = 0; i < 40; ++i) {
      all.push_back(work(r, i));
      all.back().start();
    }
    for (auto &t : all) co_await t;
    EXPECT_EQ(must(co_await r.get("t")), std::to_string(40 * 50 * 12));
  });
}

TEST_F(Redis, WhatIsWatched) {
  with([this](RedisClient &r) -> Task<void> {
    auto mine = must(co_await RedisClient::connect(dsn));
    EXPECT_TRUE(co_await r.set("w", "1"));
    EXPECT_TRUE(co_await mine->watch("w"));
    EXPECT_EQ(must(co_await mine->transaction(RedisCommands().add("INCR", "w"))).size(), 1U);
    EXPECT_TRUE(co_await mine->watch({"w", "v"}));
    EXPECT_TRUE(co_await r.set("w", "9"));
    const auto lost = co_await mine->transaction(RedisCommands().add("INCR", "w"));
    EXPECT_EQ(error_of(lost), DbError::SerializationFailure);
    EXPECT_TRUE(qbuem::db::is_transient(error_of(lost)));
    EXPECT_EQ(must(co_await r.get("w")), "9");

    EXPECT_TRUE(co_await mine->multi());
    EXPECT_EQ(must(co_await mine->call("INCR", "w")).as_string(), "QUEUED");
    const auto done = must(co_await mine->exec());
    EXPECT_TRUE(done.size() == 1 && done[0].as_int() == 10);
    EXPECT_TRUE(co_await mine->multi());
    EXPECT_TRUE(co_await mine->discard());
    EXPECT_TRUE(co_await mine->watch("w"));
    EXPECT_TRUE(co_await mine->unwatch());

    // The connection breaks between watch() and the transaction: nobody has watched.
    const auto id = must(co_await mine->call<int64_t>("CLIENT", "ID"));
    EXPECT_TRUE(co_await mine->watch("w"));
    EXPECT_EQ(must(co_await r.call<int64_t>("CLIENT", "KILL", "ID", id)), 1);
    co_await sleep(20);
    EXPECT_EQ(error_of(co_await mine->transaction(RedisCommands().add("INCR", "w"))), DbError::ConnectionLost);
    EXPECT_EQ(must(co_await r.get("w")), "10");
    EXPECT_EQ(must(co_await mine->get("w")), "10") << "and then it goes on";
    // The same if another command notices it first.
    const auto id2 = must(co_await mine->call<int64_t>("CLIENT", "ID"));
    EXPECT_TRUE(co_await mine->watch("w"));
    EXPECT_EQ(must(co_await r.call<int64_t>("CLIENT", "KILL", "ID", id2)), 1);
    co_await sleep(20);
    EXPECT_EQ(error_of(co_await mine->get("w")), DbError::ConnectionLost);
    EXPECT_EQ(error_of(co_await mine->get("w")), DbError::ConnectionLost);
    EXPECT_EQ(error_of(co_await mine->transaction(RedisCommands().add("INCR", "w"))), DbError::ConnectionLost);
    EXPECT_EQ(must(co_await mine->get("w")), "10");
  });
}

TEST_F(Redis, ClosedWhileIdleIsNoError) {
  with([this](RedisClient &r) -> Task<void> {
    auto other = must(co_await RedisClient::connect(dsn));
    for (int i = 0; i < 20; ++i) {
      const auto id = must(co_await other->call<int64_t>("CLIENT", "ID"));
      EXPECT_EQ(must(co_await r.call<int64_t>("CLIENT", "KILL", "ID", id)), 1);
      co_await sleep(5);
      EXPECT_EQ(must(co_await other->incr("i")), i + 1);
    }
  });
}

TEST_F(Redis, AClientThatGoesAwayTellsThoseWhoWait) {
  loop.run([&]() -> Task<void> {
    static const auto wait = [](RedisClient &c, int &errors) -> Task<void> {
      const auto r = co_await c.blocking_call(0ms, "BLPOP", "never", 0);
      if (!r && r.error() == DbError::ConnectionLost) ++errors;
    };
    int errors = 0;
    std::vector<Task<void>> all;
    for (const int pause : {0, 1, 30}) { // while it connects, and later
      auto c = std::make_unique<RedisClient>(must(RedisConfig::from(dsn)));
      for (int i = 0; i < 3; ++i) {
        all.push_back(wait(*c, errors));
        all.back().start();
      }
      if (pause != 0) co_await sleep(pause);
      auto left_alone = c->ping();
      c.reset();
      EXPECT_EQ(error_of(co_await left_alone), DbError::ConnectionLost);
    }
    for (auto &t : all) co_await t;
    EXPECT_EQ(errors, 9);
  });
}

TEST_F(Redis, AClientMayOutliveItsReactor) {
  std::unique_ptr<RedisClient> r;
  {
    Loop other;
    other.run([&]() -> Task<void> {
      r = must(co_await RedisClient::connect(dsn));
      EXPECT_TRUE(co_await r->ping());
    });
  }
  EXPECT_EQ(r->ping().await_ready(), true) << "no reactor here";
  r.reset();
}

TEST_F(Redis, PoolForCommandsThatBlock) {
  Loop many(4);
  std::unique_ptr<RedisPool> pool;
  many.run([&]() -> Task<void> {
    pool = must(co_await RedisPool::create(dsn, 3));
    auto c = must(co_await pool->acquire());
    EXPECT_TRUE(co_await c->flushdb());
  });
  EXPECT_EQ(pool->max_size(), 3U);
  EXPECT_EQ(pool->idle_count(), 3U);
  static const auto work = [](RedisPool &p, std::atomic<int> &left, int id) -> Task<void> {
    for (int i = 0; i < 100; ++i) {
      auto c = co_await p.acquire(30s);
      EXPECT_TRUE(c);
      if (!c) break;
      const std::string key = "q" + std::to_string(id);
      EXPECT_EQ(must(co_await (*c)->rpush(key, i)), 1);
      const auto item = must(co_await (*c)->blpop(key, 1s));
      EXPECT_TRUE(item && item->first == key && item->second == std::to_string(i));
      if (i % 10 == 0) (void)co_await (*c)->watch("x"); // and nobody ends it
      if (i % 10 == 1) (void)(*c)->incr("abandoned");
    }
    --left;
  };
  std::atomic<int> left{20};
  for (int i = 0; i < 20; ++i) many.dispatcher.spawn(work(*pool, left, i));
  for (int i = 0; i < 6000 && left > 0; ++i) std::this_thread::sleep_for(10ms);
  EXPECT_EQ(left, 0);
  many.run([&]() -> Task<void> {
    auto a = must(co_await pool->acquire());
    auto b = must(co_await pool->acquire());
    auto c = must(co_await pool->acquire());
    EXPECT_EQ(pool->idle_count(), 0U);
    EXPECT_EQ(error_of(co_await pool->acquire(20ms)), std::errc::timed_out);
    EXPECT_EQ(must(co_await a->blpop("nothing", 50ms)), std::nullopt);
    a = std::move(b);
    EXPECT_EQ(pool->idle_count(), 1U);
    pool.reset(); // before what it gave out
    EXPECT_TRUE(co_await c->ping());
  });
}

TEST_F(Redis, Messages) {
  with([this](RedisClient &r) -> Task<void> {
    auto s = must(co_await RedisSubscriber::connect(dsn, {"news", "other"}, {"n?ws"}));
    if (!s) co_return;
    EXPECT_EQ(must(co_await r.publish("news", "hello")), 2);
    auto m = must(co_await s->next());
    EXPECT_TRUE(m.channel == "news" && m.payload == "hello" && m.pattern.empty());
    m = must(co_await s->next());
    EXPECT_TRUE(m.channel == "news" && m.payload == "hello" && m.pattern == "n?ws");
    // Subscribed while somebody waits.
    static const auto listen = [](RedisSubscriber &x, std::vector<std::string> &got) -> Task<void> {
      while (got.size() < 2) {
        auto one = co_await x.next();
        got.push_back(one ? one->payload : one.error().message());
      }
    };
    std::vector<std::string> got;
    auto listening = listen(*s, got);
    listening.start();
    EXPECT_TRUE(co_await s->subscribe("late"));
    while (must(co_await r.publish("late", "x")) == 0) co_await sleep(1);
    // The connection breaks: it says so once, and then has all channels again.
    EXPECT_GE(must(co_await r.call<int64_t>("CLIENT", "KILL", "TYPE", "pubsub")), 1);
    co_await listening;
    EXPECT_EQ(got, (std::vector<std::string>{"x", "db: connection lost"}));
    got.clear();
    auto again = listen(*s, got);
    again.start();
    while (must(co_await r.publish("late", "y")) == 0) co_await sleep(1);
    EXPECT_EQ(must(co_await r.publish("other", "z")), 1);
    co_await again;
    EXPECT_EQ(got, (std::vector<std::string>{"y", "z"}));
    EXPECT_TRUE(co_await s->unsubscribe("other"));
    while (must(co_await r.publish("other", "z")) != 0) co_await sleep(1);
  });
}

TEST_F(Redis, Tls) {
  const std::string tls = server("QBUEM_TEST_REDIS_TLS");
  const std::string ca = server("QBUEM_TEST_CA");
  loop.run([&]() -> Task<void> {
    // The certificate is from nobody the system knows.
    EXPECT_EQ(error_of(co_await RedisClient::connect(tls)), DbError::ConnectionFailed);
    EXPECT_NE(qbuem::db::last_connect_error(), "");
    auto config = must(RedisConfig::from(tls));
    qbuem::db::TlsContext::Options options;
    options.ca_file = ca;
    config.connector = qbuem::db::tls_connector(*qbuem::db::TlsContext::client(options));
    auto r = must(co_await RedisClient::connect(config));
    if (!r) co_return;
    const std::string big(3'000'000, 'x');
    for (int i = 0; i < 5; ++i) {
      auto a = r->set("tls", big);
      auto b = r->get("tls");
      auto c = r->incr("tls-n");
      EXPECT_TRUE(co_await a);
      EXPECT_TRUE(must(co_await b) == big);
      EXPECT_GT(must(co_await c), 0);
      co_await sleep(i);
    }
    auto pool = must(co_await RedisPool::create(config, 2));
    auto c = must(co_await pool->acquire());
    EXPECT_EQ(must(co_await c->blpop("nothing", 20ms)), std::nullopt);
    auto s = must(co_await RedisSubscriber::connect(config, {"tls"}));
    EXPECT_EQ(must(co_await r->publish("tls", "x")), 1);
    EXPECT_EQ(must(co_await s->next()).payload, "x");
  });
}

// ── Servers that do what they should not ─────────────────────────────────────────────────────────

/// Calls `f(fd, number)` for each connection in a thread of its own, and closes it then.
class Fake {
public:
  explicit Fake(std::function<void(int, int)> f) : f_(std::move(f)) {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(::bind(fd_, reinterpret_cast<sockaddr *>(&a), sizeof(a)), 0);
    socklen_t n = sizeof(a);
    ::getsockname(fd_, reinterpret_cast<sockaddr *>(&a), &n);
    port_ = ntohs(a.sin_port);
    ::listen(fd_, 64);
    thread_ = std::thread([this] {
      for (int i = 0;; ++i) {
        const int c = ::accept(fd_, nullptr, nullptr);
        if (is_over_ || c < 0) {
          if (c >= 0) ::close(c);
          return;
        }
#ifdef SO_NOSIGPIPE
        const int on = 1;
        ::setsockopt(c, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
#endif
        ++connections;
        all_.emplace_back([this, c, i] {
          f_(c, i);
          ::close(c);
        });
      }
    });
  }
  ~Fake() {
    is_over_ = true;
    const int c = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = htons(port_);
    (void)::connect(c, reinterpret_cast<sockaddr *>(&a), sizeof(a));
    thread_.join();
    ::close(c);
    ::close(fd_);
    for (auto &t : all_) t.join();
  }
  [[nodiscard]] std::string dsn(const std::string &more = "") const { return "redis://127.0.0.1:" + std::to_string(port_) + more; }
  std::atomic<int> connections{0};

  /// The next command, or nothing at the end.
  static std::vector<std::string> command(int fd) {
    const auto line = [fd] {
      std::string s;
      for (char c = 0; get(fd, c);) {
        s += c;
        if (s.ends_with("\r\n")) return s.substr(0, s.size() - 2);
      }
      return std::string();
    };
    std::vector<std::string> args;
    const std::string head = line();
    if (head.empty()) return args;
    for (int n = std::stoi(head.substr(1)); n > 0; --n) {
      const std::string size = line();
      if (size.empty()) return {};
      std::string s;
      for (size_t k = std::stoul(size.substr(1)) + 2; k > 0; --k) {
        char c = 0;
        if (!get(fd, c)) return {};
        s += c;
      }
      s.resize(s.size() - 2);
      args.push_back(s);
    }
    return args;
  }
  static bool get(int fd, char &c) {
    ssize_t n = 0;
    do n = ::recv(fd, &c, 1, 0);
    while (n < 0 && errno == EINTR);
    return n == 1;
  }
  static bool say(int fd, std::string_view s) {
    while (!s.empty()) {
#ifdef MSG_NOSIGNAL
      const ssize_t n = ::send(fd, s.data(), s.size(), MSG_NOSIGNAL);
#else
      const ssize_t n = ::send(fd, s.data(), s.size(), 0);
#endif
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) return false;
      s.remove_prefix(static_cast<size_t>(n));
    }
    return true;
  }

private:
  std::function<void(int, int)> f_;
  int fd_;
  uint16_t port_ = 0;
  std::atomic<bool> is_over_{false};
  std::thread thread_;
  std::vector<std::thread> all_;
};

TEST(RedisFake, WhatWasSentIsNeverSentAgain) {
  std::atomic<int> increments{0};
  Fake f([&](int fd, int) {
    while (true) {
      const auto c = Fake::command(fd);
      if (c.empty()) return;
      if (c[0] == "INCR") {
        ++increments;
        return; // done, but the answer is lost
      }
      Fake::say(fd, "+PONG\r\n");
    }
  });
  Loop loop;
  loop.run([&]() -> Task<void> {
    RedisClient r(must(RedisConfig::from(f.dsn())));
    for (int i = 1; i <= 5; ++i) {
      EXPECT_EQ(error_of(co_await r.incr("n")), DbError::ConnectionLost);
      EXPECT_EQ(increments, i);
      EXPECT_TRUE(co_await r.ping());
    }
  });
}

TEST(RedisFake, NoAnswerInTime) {
  Fake f([](int fd, int n) {
    EXPECT_EQ(Fake::command(fd), strings({"PING"}));
    if (n == 0) { // not even hello
      (void)Fake::command(fd);
      return;
    }
    Fake::say(fd, "+PONG\r\n");
    while (true) {
      const auto c = Fake::command(fd);
      if (c.empty()) return;
      if (c[0] == "SILENCE") break;
      Fake::say(fd, "+PONG\r\n");
    }
    while (!Fake::command(fd).empty()) {}
  });
  Loop loop;
  loop.run([&]() -> Task<void> {
    RedisClient r(must(RedisConfig::from(f.dsn("?timeout_ms=100&connect_timeout_ms=100"))));
    const auto begin = std::chrono::steady_clock::now();
    EXPECT_EQ(error_of(co_await r.ping()), DbError::ConnectionFailed);
    EXPECT_TRUE(co_await r.ping());
    auto a = r.call("SILENCE");
    auto b = r.ping();
    EXPECT_EQ(error_of(co_await a), std::errc::timed_out);
    EXPECT_EQ(error_of(co_await b), DbError::ConnectionLost);
    EXPECT_TRUE(co_await r.ping());
    // One that may take longer.
    EXPECT_EQ(error_of(co_await r.blocking_call(150ms, "SILENCE")), std::errc::timed_out);
    const auto took = std::chrono::steady_clock::now() - begin;
    EXPECT_TRUE(took >= 440ms && took < 10s) << took / 1ms;
    co_await sleep(250); // the clock runs without anybody who waits
    EXPECT_TRUE(co_await r.ping());
  });
}

TEST(RedisFake, GarbageAndGoodbyes) {
  static const char *const kBad[] = {"HTTP/1.1 400 Bad Request\r\n\r\n", "$-7\r\n", "+OK\r\n+one too many\r\n", ":x\r\n", "*1\r\n@\r\n"};
  Fake f([](int fd, int n) {
    (void)Fake::command(fd);
    if (n % 6 == 5) return void(Fake::say(fd, kBad[0])); // from the beginning
    Fake::say(fd, "+PONG\r\n");
    if (n % 6 == 4) return void(Fake::say(fd, "-ERR max number of clients reached\r\n")); // unasked
    if (Fake::command(fd).empty()) return;
    Fake::say(fd, kBad[n % 5]);
    char c = 0;
    while (Fake::get(fd, c)) {}
  });
  Loop loop;
  loop.run([&]() -> Task<void> {
    RedisClient r(must(RedisConfig::from(f.dsn("?timeout_ms=2000"))));
    int errors = 0;
    for (int i = 0; i < 60; ++i) {
      const auto v = co_await r.call("GET", "x");
      errors += v ? 0 : 1;
      EXPECT_TRUE(!v || v->is_ok()) << show(*v);
      if (i % 2 == 0) co_await sleep(1);
    }
    EXPECT_GT(errors, 20);
    EXPECT_LT(errors, 60);
  });
}

/// Before we have logged in nobody may have us keep much, whatever is announced.
TEST(RedisFake, NotMuchBeforeTheLogin) {
  std::atomic<int> parts = 0;
  Fake f([&](int fd, int) {
    (void)Fake::command(fd);
    const std::string part(50'000, 'x');
    if (Fake::say(fd, "$500000000\r\n"))
      while (parts < 10'000 && Fake::say(fd, part)) ++parts;
  });
  Loop loop;
  loop.run([&]() -> Task<void> {
    RedisClient r(must(RedisConfig::from(f.dsn("?connect_timeout_ms=5000"))));
    EXPECT_FALSE(co_await r.get("x"));
  });
  EXPECT_LT(parts, 2000); // what the kernel holds, and the client tries again
}

/// A server that always closes right after hello: it must come to an end.
TEST(RedisFake, NobodyTriesForEver) {
  Fake f([](int fd, int) {
    (void)Fake::command(fd);
    Fake::say(fd, "+PONG\r\n-ERR go away\r\n");
  });
  Loop loop;
  loop.run([&]() -> Task<void> {
    RedisClient r(must(RedisConfig::from(f.dsn())));
    EXPECT_FALSE(co_await r.get("x"));
    EXPECT_LE(f.connections, 4);
  });
}

TEST(RedisFake, SentInOnePacket) {
  std::atomic<int> packets{0};
  Fake f([&](int fd, int) {
    (void)Fake::command(fd);
    Fake::say(fd, "+PONG\r\n");
    char buf[4096];
    ssize_t n = 0;
    while ((n = ::recv(fd, buf, sizeof(buf), 0)) > 0) {
      ++packets;
      std::string answer;
      for (ssize_t i = 0; i < n; ++i)
        if (buf[i] == '*') answer += "+PONG\r\n";
      if (!Fake::say(fd, answer)) return;
    }
  });
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto r = must(co_await RedisClient::connect(f.dsn()));
    static const auto one = [](RedisClient &c) -> Task<void> {
      for (int i = 0; i < 10; ++i) EXPECT_TRUE(co_await c.ping());
    };
    std::vector<Task<void>> all;
    for (int i = 0; i < 50; ++i) {
      all.push_back(one(*r));
      all.back().start();
    }
    for (auto &t : all) co_await t;
  });
  EXPECT_GE(packets, 10);
  EXPECT_LE(packets, 40) << "of 500 commands";
}

// The server answers byte by byte, stops, and breaks off anywhere. An answer that comes is the right one.
TEST(RedisFake, Chaos) {
  std::atomic<unsigned> seed{1};
  Fake f([&](int fd, int) {
    std::mt19937 rng(seed++);
    std::string out;
    size_t budget = rng() % 60'000;
    while (true) {
      const auto c = Fake::command(fd);
      if (c.empty()) return;
      if (c[0] == "PING") out += "+PONG\r\n";
      else if (c.size() == 2 && c[0] == "ECHO") out += "$" + std::to_string(c[1].size()) + "\r\n" + c[1] + "\r\n";
      if (rng() % 3 == 0 || c[0] == "PING") {
        while (!out.empty()) {
          const size_t n = std::min<size_t>(out.size(), 1 + rng() % (rng() % 2 == 0 ? 3 : 5000));
          if (n > budget) return;
          budget -= n;
          if (!Fake::say(fd, std::string_view(out).substr(0, n))) return;
          out.erase(0, n);
        }
      } else {
        int waiting = 0;
        pollfd p{fd, POLLIN, 0};
        waiting = ::poll(&p, 1, 0);
        if (waiting == 0 && !Fake::say(fd, std::exchange(out, {}))) return;
      }
    }
  });
  Loop loop;
  int good = 0;
  int bad = 0;
  loop.run([&]() -> Task<void> {
    RedisClient r(must(RedisConfig::from(f.dsn("?timeout_ms=3000"))));
    static const auto work = [](RedisClient &c, int id, int &ok, int &no) -> Task<void> {
      std::mt19937 rng(static_cast<unsigned>(id));
      for (int i = 0; i < 200; ++i) {
        const std::string text = std::to_string(id) + ":" + std::to_string(i) + std::string(rng() % 20 == 0 ? rng() % 40'000 : rng() % 100, 'x');
        auto call = c.call<std::string>("ECHO", text);
        if (rng() % 10 == 0) continue; // never mind
        const auto got = co_await call;
        EXPECT_EQ(got.value_or(text), text);
        ++(got ? ok : no);
      }
    };
    std::vector<Task<void>> all;
    for (int i = 0; i < 30; ++i) {
      all.push_back(work(r, i, good, bad));
      all.back().start();
    }
    for (auto &t : all) co_await t;
  }, 120s);
  EXPECT_GT(good, 500);
  EXPECT_GT(bad, 0);
  RecordProperty("good", good);
  RecordProperty("bad", bad);
}

} // namespace
