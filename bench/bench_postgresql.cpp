// Latency and allocations of the PostgreSQL driver: bench_postgresql <dsn>
// Also compiles with the driver of version 2, and compares both with libpq used directly.
#if __has_include(<qbuem/db/postgresql_driver.hpp>)
#include <qbuem/db/postgresql_driver.hpp>
#else
#include "postgresql_driver.hpp"
#endif
#include <qbuem/core/dispatcher.hpp>
#include <qbuem/db/driver.hpp>

#include <libpq-fe.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <vector>

static std::atomic<uint64_t> g_allocations{0};
// Of C++ only. What libpq allocates with malloc() is not counted.
void *operator new(size_t n) {
  g_allocations.fetch_add(1, std::memory_order_relaxed);
  if (void *p = std::malloc(n)) return p;
  throw std::bad_alloc();
}
void operator delete(void *p) noexcept { std::free(p); }
void operator delete(void *p, size_t) noexcept { std::free(p); }

using namespace qbuem;
using namespace qbuem::db;
using Clock = std::chrono::steady_clock;

struct Meter {
  const char *name;
  std::vector<double> us;
  uint64_t before = 0;
  Clock::time_point start;
  Meter(const char *n, size_t rounds) : name(n) { us.reserve(rounds); before = g_allocations; }
  void begin() { start = Clock::now(); }
  void end() { us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - start).count()); }
  ~Meter() {
    const double a = static_cast<double>(g_allocations - before) / static_cast<double>(us.size());
    std::sort(us.begin(), us.end());
    const auto at = [&](double q) { return us[static_cast<size_t>(q * static_cast<double>(us.size() - 1))]; };
    std::printf("%-44s p50 %8.1f  p99 %8.1f  p99.9 %8.1f us  %6.1f allocations\n", name, at(0.5), at(0.99), at(0.999), a);
  }
};

static void direct(const char *dsn) {
  PGconn *c = PQconnectdb(dsn);
  PQclear(PQprepare(c, "s", "SELECT $1::int8", 0, nullptr));
  Meter m("libpq, blocking, prepared: one row", 20000);
  for (int i = 0; i < 20000; ++i) {
    m.begin();
    const char *v[] = {"42"};
    PGresult *r = PQexecPrepared(c, "s", 1, v, nullptr, nullptr, 0);
    if (PQntuples(r) != 1) std::abort();
    PQclear(r);
    m.end();
  }
  PQfinish(c);
}

static Task<void> run(IDBDriver &driver, std::string dsn, std::atomic<bool> &over) {
  auto made = co_await driver.pool(dsn, PoolConfig{.min_size = 1, .max_size = 4});
  if (!made) { std::puts("no connection"); over = true; co_return; }
  auto &pool = **made;
  {
    auto c = co_await pool.acquire();
    const Value p[] = {Value{int64_t{42}}};
    for (int i = 0; i < 2000; ++i) { auto r = co_await (*c)->query("SELECT $1::int8", p); while (co_await (*r)->next()) {} }
    {
      Meter m("query: one row", 20000);
      for (int i = 0; i < 20000; ++i) { m.begin(); { auto r = co_await (*c)->query("SELECT $1::int8", p); while (co_await (*r)->next()) {} } m.end(); }
    }
    {
      auto s = co_await (*c)->prepare("SELECT $1::int8 AS x");
      Meter m("IStatement: one row", 20000);
      for (int i = 0; i < 20000; ++i) { m.begin(); { auto r = co_await (*s)->execute(p); while (co_await (*r)->next()) {} } m.end(); }
    }
    {
      Meter m("10,000 rows of an integer and a text", 200);
      int64_t sum = 0;
      for (int i = 0; i < 200; ++i) {
        m.begin();
        { auto r = co_await (*c)->query("SELECT g, 'some text of a row' FROM generate_series(1,10000) g");
          while (const IRow *row = co_await (*r)->next()) sum += row->get(uint16_t{0}).get<int64_t>() + static_cast<int64_t>(row->get(uint16_t{1}).get<std::string_view>().size()); }
        m.end();
      }
      if (sum != 200 * (int64_t{10000} * 10001 / 2 + 180000)) std::puts("wrong rows");
    }
    {
      Meter m("transaction with one statement", 5000);
      for (int i = 0; i < 5000; ++i) { m.begin(); { auto t = co_await (*c)->begin(); (void)co_await (*t)->execute("SELECT $1::int8", p); (void)co_await (*t)->commit(); } m.end(); }
    }
  }
  {
    Meter m("acquire and give back", 20000);
    for (int i = 0; i < 20000; ++i) { m.begin(); { auto c = co_await pool.acquire(); } m.end(); }
  }
  over = true;
}

int main(int argc, char **argv) {
  if (argc < 2) return std::puts("bench_postgresql <dsn>"), 2;
  direct(argv[1]);
  auto driver = qbuem_routine::make_postgresql_driver();
  Dispatcher d(1);
  std::thread t([&] { d.run(); });
  std::atomic<bool> over{false};
  d.spawn(run(*driver, argv[1], over));
  while (!over) std::this_thread::sleep_for(std::chrono::milliseconds(20));
  d.stop();
  t.join();
}
