// Memory runs out once, at each place in turn: the first allocation of a scenario fails, then the second and so on, in whatever
// thread it is made. Whatever happens then, three things have to be true:
//   it ends (nobody waits for something that will never come),
//   nothing false is said (rows that are missing, or a transaction that is there only in part),
//   and it does not last (the same thing works right afterwards).
#include "on_reactor.hpp"

#include <qbuem/db/mysql_driver.hpp>
#include <qbuem/db/postgresql_driver.hpp>
#include <qbuem/db/redis_client.hpp>
#include <qbuem/db/sqlite3_driver.hpp>
#include <qbuem/db/transaction.hpp>

#include <sqlite3.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <new>
#include <unistd.h>

using namespace dbtest;

#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic ignored "-Wmismatched-new-delete" // where it sees only one of the two
#endif

// ─── The allocation that fails ───────────────────────────────────────────────

namespace {
constinit std::atomic<long> g_made{0};       // since arm()
constinit std::atomic<long> g_fails{-1};     // which of them; -1: none
constinit std::atomic<bool> g_is_armed{false};

void *take(std::size_t n, std::size_t alignment) noexcept {
  if (g_is_armed.load(std::memory_order_relaxed) && g_made.fetch_add(1, std::memory_order_relaxed) == g_fails.load(std::memory_order_relaxed)) return nullptr;
  if (n == 0) n = 1;
  return alignment <= alignof(std::max_align_t) ? std::malloc(n) : std::aligned_alloc(alignment, (n + alignment - 1) / alignment * alignment);
}
void *take_or_throw(std::size_t n, std::size_t alignment) {
  if (void *p = take(n, alignment)) return p;
  throw std::bad_alloc();
}
void arm(long which) {
  g_made = 0;
  g_fails = which;
  g_is_armed = true;
}
} // namespace

// NOLINTBEGIN(misc-new-delete-overloads)
void *operator new(std::size_t n) { return take_or_throw(n, 0); }
void *operator new[](std::size_t n) { return take_or_throw(n, 0); }
void *operator new(std::size_t n, std::align_val_t a) { return take_or_throw(n, static_cast<std::size_t>(a)); }
void *operator new[](std::size_t n, std::align_val_t a) { return take_or_throw(n, static_cast<std::size_t>(a)); }
void *operator new(std::size_t n, const std::nothrow_t & /*t*/) noexcept { return take(n, 0); }
void *operator new[](std::size_t n, const std::nothrow_t & /*t*/) noexcept { return take(n, 0); }
void *operator new(std::size_t n, std::align_val_t a, const std::nothrow_t & /*t*/) noexcept { return take(n, static_cast<std::size_t>(a)); }
void *operator new[](std::size_t n, std::align_val_t a, const std::nothrow_t & /*t*/) noexcept { return take(n, static_cast<std::size_t>(a)); }
void operator delete(void *p) noexcept { std::free(p); }
void operator delete[](void *p) noexcept { std::free(p); }
void operator delete(void *p, std::size_t /*n*/) noexcept { std::free(p); }
void operator delete[](void *p, std::size_t /*n*/) noexcept { std::free(p); }
void operator delete(void *p, std::align_val_t /*a*/) noexcept { std::free(p); }
void operator delete[](void *p, std::align_val_t /*a*/) noexcept { std::free(p); }
void operator delete(void *p, std::size_t /*n*/, std::align_val_t /*a*/) noexcept { std::free(p); }
void operator delete[](void *p, std::size_t /*n*/, std::align_val_t /*a*/) noexcept { std::free(p); }
// NOLINTEND(misc-new-delete-overloads)

namespace {

/// SQLite takes its memory from malloc(). Here from the same place as everybody, so that it runs out there too.
const bool g_sqlite = [] {
  static constexpr size_t kHead = 16; // for the size
  sqlite3_mem_methods m{};
  m.xMalloc = [](int n) -> void * {
    auto *p = static_cast<char *>(take(static_cast<size_t>(n) + kHead, 0));
    if (p == nullptr) return nullptr;
    std::memcpy(p, &n, sizeof n);
    return p + kHead;
  };
  m.xFree = [](void *p) {
    if (p != nullptr) std::free(static_cast<char *>(p) - kHead);
  };
  m.xSize = [](void *p) {
    int n = 0;
    if (p != nullptr) std::memcpy(&n, static_cast<char *>(p) - kHead, sizeof n);
    return n;
  };
  m.xRealloc = [](void *p, int n) -> void * {
    int had = 0;
    std::memcpy(&had, static_cast<char *>(p) - kHead, sizeof had);
    auto *q = static_cast<char *>(take(static_cast<size_t>(n) + kHead, 0));
    if (q == nullptr) return nullptr;
    std::memcpy(q, &n, sizeof n);
    std::memcpy(q + kHead, p, static_cast<size_t>(std::min(n, had)));
    std::free(static_cast<char *>(p) - kHead);
    return q + kHead;
  };
  m.xRoundup = [](int n) { return (n + 7) & ~7; };
  m.xInit = [](void *) { return SQLITE_OK; };
  m.xShutdown = [](void *) {};
  return sqlite3_config(SQLITE_CONFIG_MALLOC, &m) == SQLITE_OK;
}();

constexpr auto kLimit = 30s; // for one round. None takes more than some milliseconds, but with a sanitizer on a busy machine
constexpr long kMostRounds = 3000;

/// What nobody can catch is expected here, and would fill the screen.
struct Quiet {
  Quiet() { set_unhandled_exception_handler([](const std::exception_ptr & /*e*/) {}); }
  Quiet(const Quiet &) = delete;
  Quiet &operator=(const Quiet &) = delete;
  ~Quiet() { set_unhandled_exception_handler(nullptr); }
};

/// Whether all went well, as the caller was told. That is compared with what is there.
enum class Said : uint8_t { Yes, No };

/// `once` is a coroutine that may say no, or throw. `after` runs with all the memory there is, and has to succeed.
template <typename Once, typename After>
void at_every_place(Loop &loop, Once once, After after) {
  const Quiet quiet;
  long rounds = 0;
  long refused = 0;
  for (long which = 0; which < kMostRounds; ++which) {
    bool was_hit = false;
    const bool ended = loop.run([&]() -> Task<void> {
      Said said = Said::No;
      arm(which);
      try {
        said = co_await once();
      } catch (const std::bad_alloc &) { // that is what it is for
      } catch (const std::system_error &) {
      }
      g_is_armed = false;
      was_hit = g_made.load() > which;
      if (said == Said::No) ++refused;
      if (!was_hit) {
        EXPECT_EQ(said, Said::Yes) << "with all the memory there is, round " << which;
      }
      EXPECT_TRUE(co_await after(said)) << "after allocation " << which << " has failed";
    }, kLimit);
    ASSERT_TRUE(ended);
    ++rounds;
    if (!was_hit || testing::Test::HasFailure()) break;
  }
  EXPECT_GT(rounds, 5);
  EXPECT_LT(rounds, kMostRounds);
  std::printf("  %ld places, %ld refused\n", rounds - 1, refused);
}

struct Kind {
  const char *name;
  const char *variable; ///< Of the DSN. Null: a file.
  std::unique_ptr<IDBDriver> (*driver)();
};
void PrintTo(const Kind &k, std::ostream *to) { *to << k.name; }

class Sql : public testing::TestWithParam<Kind> {
protected:
  void SetUp() override {
    ASSERT_TRUE(g_sqlite);
    if (GetParam().variable != nullptr) dsn = server(GetParam().variable);
    else dsn = "sqlite://" + file;
    ASSERT_TRUE(loop.run([&]() -> Task<void> {
      pool = co_await opened();
      auto c = co_await pool->acquire();
      EXPECT_TRUE(c);
      EXPECT_TRUE(co_await (*c)->query("DROP TABLE IF EXISTS no_memory"));
      const bool is_my = GetParam().driver()->driver_name() == "mysql"; // whose TEXT ends at 64 KiB
      EXPECT_TRUE(co_await (*c)->query(std::string("CREATE TABLE no_memory (n INTEGER, t ") + (is_my ? "LONGTEXT)" : "TEXT)")));
    }));
  }
  void TearDown() override {
    (void)loop.run([&]() -> Task<void> {
      pool.reset();
      co_return;
    });
    for (const char *end : {"", "-wal", "-shm"}) std::filesystem::remove(file + end);
  }
  Task<std::unique_ptr<IConnectionPool>> opened() {
    const auto driver = GetParam().driver();
    auto r = co_await driver->pool(dsn, {.min_size = 1, .max_size = 1, .acquire_timeout_ms = 10'000, .query_timeout_ms = 10'000});
    if (!r) co_return nullptr;
    co_return std::move(*r);
  }
  /// How many rows there are, -1 for an error. Through the same pool, whose only connection is the one that was in trouble.
  Task<int64_t> rows() {
    auto c = co_await pool->acquire();
    if (!c) {
      ADD_FAILURE() << "no connection: " << c.error().message();
      co_return -1;
    }
    auto r = co_await (*c)->query("SELECT COUNT(*) FROM no_memory");
    if (!r) {
      ADD_FAILURE() << r.error().message();
      co_return -1;
    }
    const IRow *row = co_await (*r)->next();
    co_return row != nullptr ? row->get(0).get<int64_t>() : -1;
  }
  [[nodiscard]] std::string with(std::string_view before, int n = 1) const {
    std::string s(before);
    for (int i = 1; i <= n; ++i) s.append(i > 1 ? ", $" : "$").append(std::to_string(i));
    return s;
  }

  static inline int files = 0; // each test has one of its own: the one before may not be closed yet
  std::string file = (std::filesystem::temp_directory_path() / ("qbuem-no-memory-" + std::to_string(getpid()) + "-" + std::to_string(++files) + ".db")).string();
  std::string dsn;
  Loop loop;
  std::unique_ptr<IConnectionPool> pool;
};

/// All rows, or an error: never some of them and no error.
TEST_P(Sql, Rows) {
  constexpr int kRows = 300;
  const std::string long_text(3000, 'x');
  ASSERT_TRUE(loop.run([&]() -> Task<void> {
    auto c = co_await pool->acquire();
    EXPECT_TRUE(co_await with_transaction(**c, [&](ITransaction &tx) -> Task<Result<void>> {
      for (int i = 0; i < kRows; ++i) {
        const Value v[] = {i, std::string_view(long_text)};
        if (auto r = co_await tx.execute(with("INSERT INTO no_memory VALUES (", 2) + ")", v); !r) co_return std::unexpected(r.error());
      }
      co_return Result<void>{};
    }));
  }));
  int round = 0;
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        auto c = co_await pool->acquire();
        if (!c) co_return Said::No;
        const Value from[] = {0};
        // Another text each time, so that it is prepared again.
        auto r = co_await (*c)->query(with("SELECT n, t, " + std::to_string(++round) + " FROM no_memory WHERE n >= ") + " ORDER BY n", from);
        if (!r) co_return Said::No;
        int n = 0;
        while (const IRow *row = co_await (*r)->next()) {
          EXPECT_EQ(row->get(0).get<int64_t>(), n);
          EXPECT_EQ(row->get(1).get<std::string_view>(), long_text);
          ++n;
        }
        if ((*r)->error()) co_return Said::No;
        EXPECT_EQ(n, kRows) << "rows are missing, and nobody said so";
        co_return Said::Yes;
      },
      [&](Said) -> Task<bool> { co_return co_await rows() == kRows; });
}

/// Both rows or none. Who hears that it was done finds both. Who hears of an error may have asked for the end already, and the
/// server may do it a little later than the next one looks.
TEST_P(Sql, Transactions) {
  int64_t least = 0; // that must be there
  int64_t most = 0;  // that can be
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        auto c = co_await pool->acquire();
        if (!c) co_return Said::No;
        const auto r = co_await with_transaction(**c, [&](ITransaction &tx) -> Task<Result<void>> {
          for (int i = 0; i < 2; ++i) {
            const Value v[] = {i, std::string_view("a text")};
            if (auto w = co_await tx.execute(with("INSERT INTO no_memory VALUES (", 2) + ")", v); !w) co_return std::unexpected(w.error());
          }
          co_return Result<void>{};
        });
        co_return r ? Said::Yes : Said::No;
      },
      [&](Said said) -> Task<bool> {
        const int64_t now = co_await rows();
        most += 2;
        least = said == Said::Yes ? least + 2 : least;
        EXPECT_TRUE(now % 2 == 0 && now >= least && now <= most) << now << " rows, not " << least << " to " << most;
        least = std::max(least, now);
        co_return !HasFailure();
      });
}

/// Values too long for the memory that a connection keeps, so that the command itself needs some, in the middle of it.
TEST_P(Sql, LongCommands) {
  const std::string text(600'000, 'z');
  int64_t least = 0;
  int64_t most = 0;
  int round = 0;
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        ++most;
        auto c = co_await pool->acquire();
        if (!c) co_return Said::No;
        const Value v[] = {++round, std::string_view(text)};
        auto r = co_await (*c)->query(with("INSERT INTO no_memory VALUES (", 2) + ") /* " + std::to_string(round) + " */", v);
        if (!r || co_await (*r)->next() != nullptr) co_return Said::No;
        co_return (*r)->error() ? Said::No : Said::Yes;
      },
      [&](Said said) -> Task<bool> {
        const int64_t now = co_await rows();
        least = said == Said::Yes ? least + 1 : least;
        EXPECT_TRUE(now >= least && now <= most) << now << " rows, not " << least << " to " << most;
        least = std::max(least, now);
        auto c = co_await pool->acquire();
        const Value whole[] = {static_cast<int64_t>(text.size())};
        auto r = co_await (*c)->query(with("SELECT COUNT(*) FROM no_memory WHERE LENGTH(t) <> "), whole);
        const IRow *row = nullptr;
        if (r) row = co_await (*r)->next();
        co_return row != nullptr && row->get(0).get<int64_t>() == 0 && !HasFailure();
      });
}

/// The transaction is ended by hand, or by nobody, on a connection that is used again at once.
TEST_P(Sql, UndoneOnTheSameConnection) {
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        auto c = co_await pool->acquire();
        if (!c) co_return Said::No;
        Said said = Said::Yes;
        for (const bool by_hand : {true, false}) {
          try {
            auto tx = co_await (*c)->begin(IsolationLevel::ReadCommitted);
            if (!tx) said = Said::No;
            if (!tx) continue;
            const Value v[] = {1, std::string_view("undone")};
            if (!co_await (*tx)->execute(with("INSERT INTO no_memory VALUES (", 2) + ")", v)) said = Said::No;
            if (by_hand && !co_await (*tx)->rollback()) said = Said::No;
          } catch (const std::bad_alloc &) {
            said = Said::No;
          }
          // Not in the transaction any more, or not at all.
          if ((*c)->state() == ConnectionState::Closed) co_return Said::No;
          auto r = co_await (*c)->query("SELECT COUNT(*) FROM no_memory");
          const IRow *row = nullptr;
          if (r) row = co_await (*r)->next();
          if (row == nullptr) co_return Said::No;
          EXPECT_EQ(row->get(0).get<int64_t>(), 0) << "it goes on in a transaction that nobody has";
        }
        co_return said;
      },
      [&](Said) -> Task<bool> { co_return co_await rows() == 0; });
}

/// Nobody ends the transaction, or reads all the rows, or uses the statement again.
TEST_P(Sql, WhatIsLeftBehind) {
  int round = 0;
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        auto c = co_await pool->acquire();
        if (!c) co_return Said::No;
        const std::string more = " + " + std::to_string(++round);
        auto s = co_await (*c)->prepare(with("SELECT 1" + more + " WHERE 1 = "));
        if (!s) co_return Said::No;
        const Value one[] = {1};
        {
          auto r = co_await (*s)->execute(one);
          if (!r) co_return Said::No;
        }
        auto tx = co_await (*c)->begin(IsolationLevel::Serializable);
        if (!tx) co_return Said::No;
        const Value v[] = {7, std::string_view("left")};
        if (auto w = co_await (*tx)->execute(with("INSERT INTO no_memory VALUES (", 2) + ")", v); !w) co_return Said::No;
        co_return Said::Yes;
      },
      [&](Said) -> Task<bool> { co_return co_await rows() == 0; });
}

TEST_P(Sql, ANewPool) {
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        const auto other = co_await opened();
        if (other == nullptr) co_return Said::No;
        auto c = co_await other->acquire();
        if (!c) co_return Said::No;
        co_return co_await (*c)->query("SELECT 1") ? Said::Yes : Said::No;
      },
      [&](Said) -> Task<bool> {
        const auto other = co_await opened();
        if (other == nullptr) co_return false;
        auto c = co_await other->acquire();
        if (!c) co_return false;
        co_return (co_await (*c)->query("SELECT 1")).has_value();
      });
}

INSTANTIATE_TEST_SUITE_P(Drivers, Sql,
                         testing::Values(Kind{"sqlite", nullptr, [] { return make_sqlite_driver(); }}, Kind{"postgresql", "QBUEM_TEST_PG", [] { return make_postgresql_driver(); }},
                                         Kind{"mysql", "QBUEM_TEST_MYSQL", [] { return make_mysql_driver(); }}, Kind{"mariadb", "QBUEM_TEST_MARIADB", [] { return make_mysql_driver(); }}),
                         [](const auto &p) { return p.param.name; });

// ── Redis: one connection for all coroutines, so that the trouble of one could be that of all ────

class Redis : public testing::Test {
protected:
  void TearDown() override {
    (void)loop.run([&]() -> Task<void> {
      client.reset();
      co_return;
    });
  }
  Loop loop;
  std::unique_ptr<redis::RedisClient> client;
};

TEST_F(Redis, CommandsOfSeveral) {
  int64_t least = 0;
  const std::string long_text(200'000, 'y');
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        if (client == nullptr) {
          auto r = co_await redis::RedisClient::connect(server("QBUEM_TEST_REDIS"));
          if (!r) co_return Said::No;
          client = std::move(*r);
        }
        auto a = client->set("no_memory:a", long_text);
        auto b = client->incr("no_memory:n");
        auto c = client->get("no_memory:a");
        const auto ra = co_await a;
        const auto rb = co_await b;
        const auto rc = co_await c;
        if (rb) {
          EXPECT_GT(*rb, least) << "it was counted before";
          least = *rb;
        }
        if (!ra || !rb || !rc) co_return Said::No;
        EXPECT_TRUE(*rc && **rc == long_text);
        co_return Said::Yes;
      },
      [&](Said) -> Task<bool> {
        if (client == nullptr) co_return true;
        const auto n = co_await client->incr("no_memory:n");
        if (!n) ADD_FAILURE() << n.error().message() << ": " << client->error_message();
        else least = *n;
        co_return n.has_value();
      });
}

TEST_F(Redis, ANewClientAndATransaction) {
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        redis::RedisClient one(redis::RedisConfig::from(server("QBUEM_TEST_REDIS")).value());
        const auto r = co_await one.transaction(redis::RedisCommands().add("INCR", "no_memory:x").add("INCR", "no_memory:y"));
        if (r) {
          EXPECT_EQ(r->size(), 2U);
        }
        co_return r ? Said::Yes : Said::No;
      },
      [&](Said) -> Task<bool> {
        redis::RedisClient one(redis::RedisConfig::from(server("QBUEM_TEST_REDIS")).value());
        const auto x = co_await one.get("no_memory:x");
        const auto y = co_await one.get("no_memory:y");
        co_return x && y && *x == *y; // both or none
      });
}

/// What is subscribed to stays so, whatever happens. No message is torn, or belongs to another channel.
TEST_F(Redis, Subscribers) {
  const std::string text(20'000, 'm'); // longer than what is read at once
  std::unique_ptr<redis::RedisSubscriber> sub;
  int round = 0;
  /// The one that says `what`: there may be older ones.
  const auto wait_for = [&](const std::string &what) -> Task<bool> {
    while (true) {
      auto m = co_await sub->next();
      if (!m) co_return false;
      EXPECT_TRUE(m->channel == "no_memory:c" || m->channel == "no_memory:d") << m->channel;
      EXPECT_EQ(m->payload.size(), text.size() + 8);
      if (m->payload.starts_with(what)) co_return true;
    }
  };
  const auto say = [&](std::string_view channel) -> Task<std::string> {
    std::string number = std::to_string(10'000'000 + ++round);
    auto n = co_await client->publish(channel, number + text);
    co_return n && *n > 0 ? number : "";
  };
  at_every_place(
      loop,
      [&]() -> Task<Said> {
        if (client == nullptr) {
          auto r = co_await redis::RedisClient::connect(server("QBUEM_TEST_REDIS"));
          if (!r) co_return Said::No;
          client = std::move(*r);
        }
        if (sub == nullptr) {
          auto r = co_await redis::RedisSubscriber::connect(server("QBUEM_TEST_REDIS"), {"no_memory:c"});
          if (!r) co_return Said::No;
          sub = std::move(*r);
        }
        if (!co_await sub->subscribe("no_memory:d")) co_return Said::No;
        const std::string number = co_await say("no_memory:c");
        if (number.empty()) co_return Said::No;
        co_return co_await wait_for(number) ? Said::Yes : Said::No;
      },
      [&](Said) -> Task<bool> {
        if (client == nullptr || sub == nullptr) co_return true;
        // It connects again at the first call after it was lost, for which somebody has to wait.
        for (int i = 0; i < 3; ++i) {
          if (auto again = co_await sub->subscribe("no_memory:d"); !again) continue;
          const int before = round;
          auto asking = [](auto &f) -> Task<void> {
            std::string number;
            for (int k = 0; k < 200 && number.empty(); ++k) {
              co_await sleep(5);
              number = co_await f("no_memory:d");
            }
          }(say);
          (void)asking.resume();
          while (true) {
            auto m = co_await sub->next();
            if (!m) break;
            // It may be here before its sender knows that it has gone.
            if (m->channel == "no_memory:d" && std::stoi(m->payload.substr(0, 8)) > 10'000'000 + before) co_return true;
          }
        }
        co_return false;
      });
  (void)loop.run([&]() -> Task<void> {
    sub.reset();
    co_return;
  });
}

} // namespace
