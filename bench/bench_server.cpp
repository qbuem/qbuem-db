// Latency, throughput and allocations of the drivers for PostgreSQL and MySQL: bench_server <dsn>
// It makes and removes tables named bench and bench_tx.
#include <qbuem/core/dispatcher.hpp>
#include <qbuem/db/mysql_driver.hpp>
#include <qbuem/db/postgresql_driver.hpp>

#include "meter.hpp"

#include <atomic>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace qbuem;
using namespace qbuem::db;

static size_t read(const IRow &row) {
  return static_cast<size_t>(row.get(uint16_t{0}).get<int64_t>()) + row.get(uint16_t{1}).get<std::string_view>().size();
}
static Task<size_t> ask(IConnection &c, std::string_view sql, std::span<const Value> params = {}) {
  auto r = co_await c.query(sql, params);
  if (!r) std::abort();
  size_t n = 0;
  while (const IRow *row = co_await (*r)->next()) n += read(*row);
  co_return n;
}
static constexpr std::string_view kOne = "SELECT id, name FROM bench WHERE id = $1";

static Task<void> worker(IConnectionPool &pool, int n) {
  for (int i = 0; i < n; ++i) {
    auto c = co_await pool.acquire();
    const Value id[] = {i % 1000 + 1};
    if (!c || co_await ask(**c, kOne, id) == 0) std::abort();
  }
}

static Task<void> run(std::string dsn, std::atomic<bool> &over) {
  const bool is_pg = dsn.starts_with("postgres");
  const auto driver = is_pg ? make_postgresql_driver() : make_mysql_driver();
  auto pool = co_await driver->pool(dsn, {.min_size = 8, .max_size = 8});
  if (!pool) {
    std::printf("no connection: %s\n", std::string(last_connect_error()).c_str());
    over = true;
    co_return;
  }
  {
    auto conn = co_await (*pool)->acquire();
    IConnection &c = **conn;
    for (const std::string &sql : {std::string("DROP TABLE IF EXISTS bench"), std::string("DROP TABLE IF EXISTS bench_tx"),
                                   std::string("CREATE TABLE bench(id INT PRIMARY KEY, name VARCHAR(40), large ") + (is_pg ? "TEXT)" : "LONGTEXT)"),
                                   std::string("CREATE TABLE bench_tx(id INT PRIMARY KEY, n INT)"), std::string("INSERT INTO bench_tx VALUES (1, 0)")})
      if (!co_await c.query(sql)) std::abort();
    for (int i = 1; i <= 1000; ++i) {
      const std::string name = "the name of number " + std::to_string(i);
      const Value v[] = {i, name};
      if (!co_await c.query("INSERT INTO bench(id, name) VALUES ($1, $2)", v)) std::abort();
    }
    if (!co_await c.query("UPDATE bench SET large = repeat('x', 100000) WHERE id = 1")) std::abort();
    if (!co_await c.query(is_pg ? "VACUUM ANALYZE" : "ANALYZE TABLE bench")) std::abort();
    const Value id[] = {7};
    for (int i = 0; i < 2000; ++i) (void)co_await ask(c, kOne, id);
    {
      Meter m("one row by its key, prepared", 30000);
      for (int i = 0; i < 30000; ++i) {
        m.begin();
        if (co_await ask(c, kOne, id) == 0) std::abort();
        m.end();
      }
    }
    {
      Meter m("one row by its key, as text", 30000);
      for (int i = 0; i < 30000; ++i) {
        m.begin();
        if (co_await ask(c, "SELECT id, name FROM bench WHERE id = 7") == 0) std::abort();
        m.end();
      }
    }
    const Value all[] = {0};
    {
      Meter m("1000 rows, prepared", 3000);
      for (int i = 0; i < 3000; ++i) {
        m.begin();
        if (co_await ask(c, "SELECT id, name FROM bench WHERE id > $1", all) < 1000) std::abort();
        m.end();
      }
    }
    {
      Meter m("1000 rows, as text", 3000);
      for (int i = 0; i < 3000; ++i) {
        m.begin();
        if (co_await ask(c, "SELECT id, name FROM bench") < 1000) std::abort();
        m.end();
      }
    }
    const Value first[] = {1};
    {
      Meter m("a text of 100 KB, prepared", 3000);
      for (int i = 0; i < 3000; ++i) {
        m.begin();
        if (co_await ask(c, "SELECT id, large FROM bench WHERE id = $1", first) < 100000) std::abort();
        m.end();
      }
    }
    {
      Meter m("transaction: read a row, commit", 10000);
      for (int i = 0; i < 10000; ++i) {
        m.begin();
        auto tx = co_await c.begin();
        if (!tx || co_await ask(c, kOne, id) == 0 || !co_await (*tx)->commit()) std::abort();
        m.end();
      }
    }
    {
      Meter m("transaction: change a row, commit", 5000);
      for (int i = 0; i < 5000; ++i) {
        const Value v[] = {i + 1};
        m.begin();
        auto tx = co_await c.begin();
        if (!tx || (co_await (*tx)->execute("UPDATE bench_tx SET n = $1 WHERE id = 1", v)).value_or(0) != 1 || !co_await (*tx)->commit()) std::abort();
        m.end();
      }
    }
  }
  for (int round = 0; round < 2; ++round) {
    Rate rate(round == 0 ? "(warming up)" : "32 coroutines, 8 connections, one thread", 128000);
    std::vector<Task<void>> tasks;
    for (int i = 0; i < 32; ++i) {
      tasks.push_back(worker(**pool, 4000));
      tasks.back().start();
    }
    for (auto &t : tasks) co_await t;
  }
  for (const char *sql : {"DROP TABLE bench", "DROP TABLE bench_tx"}) (void)co_await (**co_await (*pool)->acquire()).query(sql);
  pool->reset();
  over = true;
}

int main(int argc, char **argv) {
  if (argc < 2) return 2;
  Dispatcher d(1);
  std::jthread t([&] { d.run(); });
  std::atomic<bool> over{false};
  d.spawn(run(argv[1], over));
  while (!over) std::this_thread::sleep_for(std::chrono::milliseconds(5));
  d.stop();
}
