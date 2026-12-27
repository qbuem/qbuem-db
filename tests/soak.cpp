// Hours of work with every server at the same time, whose connections are cut all the while. Not a test of ctest:
//
//     eval "$(tool/servers.sh start)"; build/tests/qbuem_db_soak SECONDS [FAILURES]
//
// With FAILURES some allocation fails about so many times a second, in any thread, of the drivers as well as of this program.
// Money goes from account to account: the sum has to stay the same, and what was said to be done has to be there. Once a
// minute it prints how much memory, how many files and how many operations there are. It ends with 1 if something was wrong,
// or if there is more memory or there are more files in the last quarter than there were in the second one.
#include <qbuem/core/awaiters.hpp>
#include <qbuem/core/cancel.hpp>
#include <qbuem/core/dispatcher.hpp>
#include <qbuem/db/mysql_driver.hpp>
#include <qbuem/db/postgresql_driver.hpp>
#include <qbuem/db/redis_client.hpp>
#include <qbuem/db/sqlite3_driver.hpp>
#include <qbuem/db/transaction.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <new>
#include <random>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#ifdef __APPLE__
#include <malloc/malloc.h>
#else
#include <malloc.h>
#endif

namespace {
std::atomic<long> g_until_one_fails{-1}; // allocations. Negative: none
std::atomic<long> g_have_failed{0};

void *take(std::size_t n, std::size_t alignment) {
  if (g_until_one_fails.load(std::memory_order_relaxed) >= 0 && g_until_one_fails.fetch_sub(1, std::memory_order_relaxed) == 0) {
    ++g_have_failed;
    throw std::bad_alloc();
  }
  if (n == 0) n = 1;
  void *p = alignment <= alignof(std::max_align_t) ? std::malloc(n) : std::aligned_alloc(alignment, (n + alignment - 1) / alignment * alignment);
  if (p == nullptr) throw std::bad_alloc();
  return p;
}
} // namespace

#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic ignored "-Wmismatched-new-delete" // where it sees only one of the two
#endif
void *operator new(std::size_t n) { return take(n, 1); }
void *operator new[](std::size_t n) { return take(n, 1); }
void *operator new(std::size_t n, std::align_val_t a) { return take(n, static_cast<std::size_t>(a)); }
void *operator new[](std::size_t n, std::align_val_t a) { return take(n, static_cast<std::size_t>(a)); }
void operator delete(void *p) noexcept { std::free(p); }
void operator delete[](void *p) noexcept { std::free(p); }
void operator delete(void *p, std::size_t /*n*/) noexcept { std::free(p); }
void operator delete[](void *p, std::size_t /*n*/) noexcept { std::free(p); }
void operator delete(void *p, std::align_val_t /*a*/) noexcept { std::free(p); }
void operator delete[](void *p, std::align_val_t /*a*/) noexcept { std::free(p); }
void operator delete(void *p, std::size_t /*n*/, std::align_val_t /*a*/) noexcept { std::free(p); }
void operator delete[](void *p, std::size_t /*n*/, std::align_val_t /*a*/) noexcept { std::free(p); }

using namespace qbuem;
using namespace qbuem::db;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

namespace {

constexpr int kAccounts = 200;
constexpr int kEach = 1000;

struct Count {
  std::atomic<long> done{0}, failed{0}, killed{0}, wrong{0}, late{0};
};

struct Bank {
  const char *name;
  std::string dsn;
  std::unique_ptr<IDBDriver> driver;
  const char *kill; ///< Gives the connections that are not the one that asks. Null: there are none to cut.
  std::unique_ptr<IConnectionPool> pool = nullptr;
  Count count = {};
};

std::atomic<bool> g_over{false};
std::atomic<int> g_running{0};

void wrong(Bank &b, const std::string &what) {
  ++b.count.wrong;
  std::printf("WRONG %s: %s\n", b.name, what.c_str());
  std::fflush(stdout);
}
Task<bool> run(IConnection &c, std::string sql) {
  auto r = co_await c.query(sql);
  if (!r) co_return false;
  while (co_await (*r)->next() != nullptr) {}
  co_return !(*r)->error();
}
/// The first column of the first row, -1 for an error.
Task<int64_t> number(IConnection &c, std::string sql) {
  auto r = co_await c.query(sql);
  if (!r) co_return -1;
  const IRow *row = co_await (*r)->next();
  if (row == nullptr) co_return -1;
  const Value v = row->get(0);
  co_return v.is<int64_t>() ? v.get<int64_t>() : v.is<std::string_view>() ? std::strtoll(std::string(v.get<std::string_view>()).c_str(), nullptr, 10) : static_cast<int64_t>(v.get<double>());
}

Task<bool> set_up(Bank &b) {
  PoolConfig config{.min_size = 2, .max_size = 6, .connect_timeout_ms = 10'000, .acquire_timeout_ms = 20'000, .query_timeout_ms = 20'000};
  auto p = co_await b.driver->pool(b.dsn, config);
  if (!p) {
    std::printf("%s: %s: %.*s\n", b.name, p.error().message().c_str(), static_cast<int>(last_connect_error().size()), last_connect_error().data());
    co_return false;
  }
  b.pool = std::move(*p);
  auto c = co_await b.pool->acquire();
  if (!c) co_return false;
  for (const char *sql : {"DROP TABLE IF EXISTS soak_account", "DROP TABLE IF EXISTS soak_done", "CREATE TABLE soak_account (id INTEGER PRIMARY KEY, n BIGINT NOT NULL)",
                          "CREATE TABLE soak_done (who INTEGER NOT NULL, n BIGINT NOT NULL, PRIMARY KEY (who, n))"})
    if (!co_await run(**c, sql)) co_return false;
  for (int i = 0; i < kAccounts; ++i)
    if (!co_await run(**c, "INSERT INTO soak_account VALUES (" + std::to_string(i) + ", " + std::to_string(kEach) + ")")) co_return false;
  co_return true;
}

/// Again and again until the end. What throws is a request that has failed.
template <typename F>
Task<void> again(F f, Count &count) {
  while (!g_over) {
    try {
      co_await f();
    } catch (const std::bad_alloc &) {
      ++count.failed;
    } catch (const std::system_error &) {
      ++count.failed;
    }
  }
  --g_running;
}

/// One customer: transfers, looks, half-read results, statements that are given up.
Task<void> customer(Bank &b, int who, std::minstd_rand &random, int64_t &n) {
  while (!g_over) {
    ++n;
    auto c = co_await b.pool->acquire();
    if (!c) {
      ++b.count.failed;
      co_await sleep(20);
      continue;
    }
    const auto what = random() % 8;
    if (what < 5) {
      const Value from[] = {1 + static_cast<int>(random() % 5), static_cast<int>(random() % kAccounts)};
      const Value to[] = {from[0], static_cast<int>(random() % kAccounts)};
      const Value done[] = {who, n};
      const auto r = co_await with_transaction(**c, [&](ITransaction &tx) -> Task<Result<void>> {
        if (auto x = co_await tx.execute("UPDATE soak_account SET n = n - $1 WHERE id = $2", from); !x) co_return std::unexpected(x.error());
        if (auto x = co_await tx.execute("UPDATE soak_account SET n = n + $1 WHERE id = $2", to); !x) co_return std::unexpected(x.error());
        if (auto x = co_await tx.execute("INSERT INTO soak_done VALUES ($1, $2)", done); !x) co_return std::unexpected(x.error());
        co_return Result<void>{};
      });
      c->reset();
      if (!r) {
        ++b.count.failed;
      } else {
        ++b.count.done;
        if (n % 50 == 0) { // whoever hears that it was done finds it, on whatever connection
          auto again = co_await b.pool->acquire();
          int64_t is = -1;
          if (again) is = co_await number(**again, "SELECT COUNT(*) FROM soak_done WHERE who = " + std::to_string(who) + " AND n = " + std::to_string(n));
          if (is == 0) wrong(b, "a transaction that was done is not there");
        }
      }
    } else if (what == 5) {
      const int64_t sum = co_await number(**c, "SELECT SUM(n) FROM soak_account");
      if (sum == -1) ++b.count.failed;
      else if (sum != int64_t{kAccounts} * kEach) wrong(b, "the sum is " + std::to_string(sum));
      else ++b.count.done;
    } else if (what == 6) { // nobody reads the rest, nobody ends the transaction
      auto tx = co_await (*c)->begin();
      if (tx) (void)co_await (*tx)->execute("UPDATE soak_account SET n = n + 1000000 WHERE id = " + std::to_string(random() % kAccounts));
      auto r = co_await (*c)->query("SELECT id, n FROM soak_account");
      if (r) (void)co_await (*r)->next();
      ++b.count.done;
    } else {
      (void)co_await with_timeout(number(**c, "SELECT COUNT(*) FROM soak_account a, soak_account b WHERE a.n > b.n"), std::chrono::microseconds(random() % 3000));
      ++b.count.done;
    }
    c->reset();
    co_await sleep(1 + static_cast<int>(random() % 4));
  }
}
/// Cuts one connection after the other, and throws away what has been done.
Task<void> trouble(Bank &b, int &round) {
  for (; !g_over; ++round) {
    co_await sleep(200);
    auto c = co_await b.pool->acquire();
    if (!c) continue;
    if (round % 300 == 299) (void)co_await run(**c, "DELETE FROM soak_done WHERE n < (SELECT m FROM (SELECT MAX(n) - 2000 AS m FROM soak_done) x)");
    if (b.kill == nullptr) continue;
    if (const int64_t id = co_await number(**c, b.kill); id > 0) {
      const bool is_pg = std::string_view(b.name) == "postgresql";
      if (co_await run(**c, is_pg ? "SELECT pg_terminate_backend(" + std::to_string(id) + ")::text" : "KILL " + std::to_string(id))) ++b.count.killed;
    }
  }
}

/// All coroutines of a thread share a client.
Task<void> counters(redis::RedisClient &r, Count &count, int who, int64_t &least) {
  const std::string key = "soak:" + std::to_string(who);
  while (!g_over) {
    const std::string text(static_cast<size_t>(1) << (static_cast<unsigned>(least) % 16U), 'x');
    auto n = r.incr(key);
    auto s = r.set(key + ":t", text);
    auto g = r.get(key + ":t");
    const auto a = co_await n;
    const auto b = co_await s;
    const auto c = co_await g;
    if (a && *a <= least) {
      ++count.wrong;
      std::printf("WRONG redis: %lld after %lld\n", static_cast<long long>(*a), static_cast<long long>(least));
    }
    if (a) least = *a;
    if (b && c && (!*c || **c != text)) {
      ++count.wrong;
      std::printf("WRONG redis: another text\n");
    }
    if (a && b && c) ++count.done;
    else ++count.failed;
    co_await sleep(1);
  }
}
Task<void> listener(std::string dsn, Count &count) {
  std::unique_ptr<redis::RedisSubscriber> sub;
  while (!g_over) {
    if (sub == nullptr) {
      auto r = co_await redis::RedisSubscriber::connect(dsn, {"soak:m"});
      if (r) sub = std::move(*r);
      else co_await sleep(50);
      continue;
    }
    auto m = co_await sub->next();
    if (!m) continue;
    if (m->channel != "soak:m" || m->payload != "a message") ++count.wrong;
    else ++count.done;
  }
}
Task<void> redis_trouble(redis::RedisClient &r, std::string dsn, Count &count) {
  for (int round = 0; !g_over; ++round) {
    co_await sleep(20);
    (void)co_await r.publish("soak:m", "a message");
    if (round % 25 != 0) continue;
    auto other = co_await redis::RedisClient::connect(dsn);
    if (other && co_await (*other)->call<redis::RedisValue>("CLIENT", "KILL", "TYPE", round % 50 == 0 ? "normal" : "pubsub")) ++count.killed;
  }
}
/// For the end: the listener waits for something to be said.
Task<void> wake_the_listener(redis::RedisClient &r) {
  while (g_running > 0) {
    co_await sleep(20);
    (void)co_await r.publish("soak:m", "a message");
  }
}

size_t heap() {
#ifdef __APPLE__
  malloc_statistics_t s{};
  malloc_zone_statistics(nullptr, &s);
  return s.size_in_use;
#else
  return mallinfo2().uordblks;
#endif
}
int files() {
  int n = 0;
  for (int fd = 0; fd < 4096; ++fd) n += ::fcntl(fd, F_GETFD) != -1 ? 1 : 0;
  return n;
}
std::string of(const char *variable) {
  const char *v = std::getenv(variable); // NOLINT(concurrency-mt-unsafe)
  return v != nullptr ? v : "";
}

} // namespace

int main(int argc, char **argv) {
  const auto length = std::chrono::seconds(argc > 1 ? std::atoi(argv[1]) : 60);
  const std::string file = (std::filesystem::temp_directory_path() / ("qbuem-soak-" + std::to_string(getpid()) + ".db")).string();
  std::vector<std::unique_ptr<Bank>> banks;
  const char *my = "SELECT ID FROM information_schema.PROCESSLIST WHERE DB = DATABASE() AND ID <> CONNECTION_ID() ORDER BY RAND() LIMIT 1";
  banks.push_back(std::unique_ptr<Bank>(new Bank{"sqlite", "sqlite://" + file, make_sqlite_driver(), nullptr}));
  if (const auto d = of("QBUEM_TEST_PG"); !d.empty())
    banks.push_back(std::unique_ptr<Bank>(new Bank{"postgresql", d, make_postgresql_driver(), "SELECT pid::bigint FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() ORDER BY random() LIMIT 1"}));
  if (const auto d = of("QBUEM_TEST_MYSQL"); !d.empty()) banks.push_back(std::unique_ptr<Bank>(new Bank{"mysql", d, make_mysql_driver(), my}));
  if (const auto d = of("QBUEM_TEST_MARIADB"); !d.empty()) banks.push_back(std::unique_ptr<Bank>(new Bank{"mariadb", d, make_mysql_driver(), my}));
  const std::string redis_dsn = of("QBUEM_TEST_REDIS");

  Dispatcher d(1);
  std::thread thread([&d] { d.run(); });
  std::atomic<int> ready{0};
  std::atomic<bool> bad{false};
  Count redis;
  std::unique_ptr<redis::RedisClient> client;
  for (auto &b : banks)
    d.spawn([](Bank &bank, std::atomic<int> &n, std::atomic<bool> &no) -> Task<void> {
      if (!co_await set_up(bank)) no = true;
      ++n;
    }(*b, ready, bad));
  while (ready < static_cast<int>(banks.size())) std::this_thread::sleep_for(10ms);
  if (bad) std::_Exit(2);
  constexpr int kCustomers = 8;
  g_running = static_cast<int>(banks.size()) * (kCustomers + 1) + (redis_dsn.empty() ? 0 : 6);
  std::atomic<bool> has_begun{false};
  d.post([&] {
    for (auto &b : banks) {
      for (int i = 0; i < kCustomers; ++i)
        d.spawn(again([&bank = *b, i, random = std::minstd_rand(static_cast<unsigned>(i) * 7919U + 1), n = int64_t{0}]() mutable { return customer(bank, i, random, n); }, b->count));
      d.spawn(again([&bank = *b, round = 0]() mutable { return trouble(bank, round); }, b->count));
    }
    if (!redis_dsn.empty()) {
      client = std::make_unique<redis::RedisClient>(redis::RedisConfig::from(redis_dsn).value());
      d.spawn([](redis::RedisClient &r, Count &count, Dispatcher &there) -> Task<void> {
        for (int i = 0; i < 4; ++i) {
          (void)co_await r.del("soak:" + std::to_string(i));
          there.spawn(again([&r, &count, i, least = int64_t{0}]() mutable { return counters(r, count, i, least); }, count));
        }
      }(*client, redis, d));
      d.spawn(again([&] { return listener(redis_dsn, redis); }, redis));
      d.spawn(again([&] { return redis_trouble(*client, redis_dsn, redis); }, redis));
    }
    has_begun = true;
  });
  while (!has_begun) std::this_thread::sleep_for(10ms);
  std::this_thread::sleep_for(500ms);
  set_unhandled_exception_handler([](const std::exception_ptr & /*e*/) {});
  const int failures = argc > 2 ? std::atoi(argv[2]) : 0;
  std::thread failing([failures] {
    std::minstd_rand random(static_cast<unsigned>(getpid()));
    while (failures > 0 && !g_over) {
      std::this_thread::sleep_for(std::chrono::microseconds(1 + random() % (2'000'000U / static_cast<unsigned>(failures))));
      g_until_one_fails = static_cast<long>(random() % 50);
    }
    g_until_one_fails = -1;
  });

  struct Look {
    size_t heap;
    int files;
  };
  std::vector<Look> looks;
  const auto start = Clock::now();
  const auto step = std::min<std::chrono::milliseconds>(60s, length / 20);
  std::vector<long> before(banks.size() + 1);
  while (Clock::now() - start < length) {
    std::this_thread::sleep_for(step);
    looks.push_back({heap(), files()});
    std::printf("%6lld s  heap %.2f MB  files %d  no memory %ld ", static_cast<long long>(std::chrono::duration_cast<std::chrono::seconds>(Clock::now() - start).count()),
                static_cast<double>(looks.back().heap) / 1e6, looks.back().files, g_have_failed.load());
    const auto show = [&](const char *name, Count &c, long &old) {
      const long now = c.done;
      std::printf(" | %s %ld failed %ld cut %ld", name, now, c.failed.load(), c.killed.load());
      if (now == old) { // nothing at all in this time: somebody waits for ever
        ++c.wrong;
        std::printf(" STANDS STILL");
      }
      old = now;
    };
    for (size_t i = 0; i < banks.size(); ++i) show(banks[i]->name, banks[i]->count, before[i]);
    if (!redis_dsn.empty()) show("redis", redis, before.back());
    std::printf("\n");
    std::fflush(stdout);
  }
  g_over = true;
  failing.join();
  if (client != nullptr) d.spawn(wake_the_listener(*client));
  for (const auto end = Clock::now() + 60s; g_running > 0;) {
    std::this_thread::sleep_for(10ms);
    if (Clock::now() < end) continue;
    std::printf("WRONG: %d do not come to an end\n", g_running.load());
    std::_Exit(1);
  }
  long mistakes = redis.wrong;
  std::atomic<bool> gone{false};
  d.spawn([](std::vector<std::unique_ptr<Bank>> &all, std::unique_ptr<redis::RedisClient> &r, long &n, std::atomic<bool> &over) -> Task<void> {
    for (auto &b : all) {
      {
        auto c = co_await b->pool->acquire();
        int64_t sum = -1;
        if (c) sum = co_await number(**c, "SELECT SUM(n) FROM soak_account");
        if (sum != int64_t{kAccounts} * kEach) wrong(*b, "at the end the sum is " + std::to_string(sum));
        if (c) {
          (void)co_await run(**c, "DROP TABLE soak_account");
          (void)co_await run(**c, "DROP TABLE soak_done");
        }
      }
      n += b->count.wrong;
      b->pool.reset();
    }
    r.reset();
    over = true;
  }(banks, client, mistakes, gone));
  while (!gone) std::this_thread::sleep_for(10ms);
  d.stop();
  thread.join();
  for (const char *end : {"", "-wal", "-shm"}) std::filesystem::remove(file + end);

  // The middle of the second quarter against that of the last one: a single look may meet a moment with more.
  const size_t n = looks.size() / 4;
  bool grows = false;
  if (n > 0) {
    const auto middle = [&](size_t from, auto of) {
      std::vector<std::remove_cvref_t<decltype(looks[from].*of)>> all;
      for (size_t i = from; i < from + n; ++i) all.push_back(looks[i].*of);
      std::ranges::nth_element(all, all.begin() + static_cast<std::ptrdiff_t>(n / 2));
      return all[n / 2];
    };
    const auto h1 = middle(n, &Look::heap);
    const auto h2 = middle(looks.size() - n, &Look::heap);
    const auto f1 = middle(n, &Look::files);
    const auto f2 = middle(looks.size() - n, &Look::files);
    grows = h2 > h1 + 500'000 || f2 > f1 + 8;
    std::printf("heap %.2f -> %.2f MB, files %d -> %d%s\n", static_cast<double>(h1) / 1e6, static_cast<double>(h2) / 1e6, f1, f2, grows ? ": IT GROWS" : "");
  }
  std::printf("wrong %ld\n", mistakes);
  return mistakes != 0 || grows ? 1 : 0;
}
