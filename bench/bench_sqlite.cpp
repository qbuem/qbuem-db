// The SQLite driver, and SQLite itself as one would use it without a driver, which blocks: bench_sqlite <directory>
#include <qbuem/core/dispatcher.hpp>
#include <qbuem/db/sqlite3_driver.hpp>

#include "meter.hpp"

#include <sqlite3.h>

#include <atomic>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace qbuem;
using namespace qbuem::db;

static constexpr const char *kOne = "SELECT id, name FROM bench WHERE id = ?";
static constexpr const char *kAll = "SELECT id, name FROM bench WHERE id <= ?";
static constexpr const char *kLarge = "SELECT id, large FROM bench WHERE id = ?";
static constexpr const char *kInsert = "INSERT INTO log(text) VALUES (?)";
static constexpr const char *kUpdate = "UPDATE counter SET n = n + 1";
static constexpr int kWriters = 8;
static constexpr int kUpdates = 2000;

// ─── The driver ──────────────────────────────────────────────────────────────

static Task<size_t> ask(IConnection &c, std::string_view sql, std::span<const Value> params = {}) {
  auto r = co_await c.query(sql, params);
  if (!r) {
    std::printf("%s: %s\n", r.error().message().c_str(), std::string(c.error_message()).c_str());
    std::abort();
  }
  size_t n = 1;
  while (const IRow *row = co_await (*r)->next())
    n += static_cast<size_t>(row->get(uint16_t{0}).get<int64_t>()) + row->get(uint16_t{1}).get<std::string_view>().size();
  co_return n;
}

static Task<void> writer(IConnectionPool &pool, Meter &m) {
  for (int i = 0; i < kUpdates; ++i) {
    const auto start = Clock::now();
    auto c = co_await pool.acquire();
    (void)co_await ask(**c, kUpdate);
    m.us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - start).count());
  }
}

static Task<void> run(std::string dsn, std::atomic<bool> &over) {
  auto pool = co_await make_sqlite_driver()->pool(dsn, {.min_size = kWriters, .max_size = kWriters});
  if (!pool) {
    std::printf("no database: %s\n", std::string(last_connect_error()).c_str());
    std::abort();
  }
  {
    auto conn = co_await (*pool)->acquire();
    IConnection &c = **conn;
    const auto select = [&](const char *name, int rounds, const char *sql, int id) -> Task<void> {
      const Value v[] = {id};
      for (int i = 0; i < 100; ++i) (void)co_await ask(c, sql, v);
      Meter m(name, static_cast<size_t>(rounds));
      for (int i = 0; i < rounds; ++i) {
        m.begin();
        (void)co_await ask(c, sql, v);
        m.end();
      }
    };
    co_await select("one row by its key", 100000, kOne, 700);
    co_await select("1000 rows", 3000, kAll, 1000);
    co_await select("a text of 100 KB", 5000, kLarge, 1);
    const Value text[] = {"some text for the log"};
    {
      Meter m("INSERT, each a transaction", 20000);
      for (int i = 0; i < 20000; ++i) {
        m.begin();
        (void)co_await ask(c, kInsert, text);
        m.end();
      }
    }
    {
      Meter m("a transaction of 100 INSERTs", 500);
      for (int i = 0; i < 500; ++i) {
        m.begin();
        auto t = co_await c.begin();
        for (int k = 0; k < 100; ++k) (void)co_await ask(c, kInsert, text);
        if (!co_await (*t)->commit()) std::abort();
        m.end();
      }
    }
  }
  {
    const auto start = Clock::now();
    {
      Meter m("UPDATE, 8 writers at once", kWriters * kUpdates);
      std::vector<Task<void>> tasks;
      for (int i = 0; i < kWriters; ++i) {
        tasks.push_back(writer(**pool, m));
        tasks.back().start();
      }
      for (auto &t : tasks) co_await t;
    }
    std::printf("%-44s %10.0f a second\n", "", kWriters * kUpdates / std::chrono::duration<double>(Clock::now() - start).count());
  }
  pool->reset();
  over = true;
}

// ─── SQLite itself ───────────────────────────────────────────────────────────

struct Raw {
  explicit Raw(const std::string &path) {
    if (sqlite3_open_v2(path.c_str(), &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX, nullptr) != SQLITE_OK) std::abort();
    sqlite3_busy_timeout(db, 30000);
    exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA cache_size=-8192");
  }
  Raw(const Raw &) = delete;
  Raw &operator=(const Raw &) = delete;
  ~Raw() { sqlite3_close(db); }
  void exec(const char *sql) const {
    if (sqlite3_exec(db, sql, nullptr, nullptr, nullptr) == SQLITE_OK) return;
    std::printf("%s\n", sqlite3_errmsg(db));
    std::abort();
  }
  sqlite3 *db = nullptr;
};
struct Statement {
  Statement(const Raw &r, const char *sql) { sqlite3_prepare_v2(r.db, sql, -1, &s, nullptr); }
  Statement(const Statement &) = delete;
  Statement &operator=(const Statement &) = delete;
  ~Statement() { sqlite3_finalize(s); }
  size_t run() const {
    size_t n = 1;
    int code = 0;
    std::string text; // the driver copies as well: a row has to stay while others run
    while ((code = sqlite3_step(s)) == SQLITE_ROW) {
      text.assign(reinterpret_cast<const char *>(sqlite3_column_text(s, 1)), static_cast<size_t>(sqlite3_column_bytes(s, 1)));
      n += static_cast<size_t>(sqlite3_column_int64(s, 0)) + text.size();
    }
    if (code != SQLITE_DONE) std::abort();
    sqlite3_reset(s);
    return n;
  }
  sqlite3_stmt *s = nullptr;
};

static void raw(const std::string &path) {
  const Raw r(path);
  const auto select = [&](const char *name, int rounds, const char *sql, int id) {
    const Statement s(r, sql);
    sqlite3_bind_int(s.s, 1, id);
    for (int i = 0; i < 100; ++i) (void)s.run();
    Meter m(name, static_cast<size_t>(rounds));
    for (int i = 0; i < rounds; ++i) {
      m.begin();
      (void)s.run();
      m.end();
    }
  };
  select("one row by its key", 100000, kOne, 700);
  select("1000 rows", 3000, kAll, 1000);
  select("a text of 100 KB", 5000, kLarge, 1);
  {
    const Statement s(r, kInsert);
    sqlite3_bind_text(s.s, 1, "some text for the log", -1, SQLITE_STATIC);
    {
      Meter m("INSERT, each a transaction", 20000);
      for (int i = 0; i < 20000; ++i) {
        m.begin();
        (void)s.run();
        m.end();
      }
    }
    Meter m("a transaction of 100 INSERTs", 500);
    for (int i = 0; i < 500; ++i) {
      m.begin();
      r.exec("BEGIN IMMEDIATE");
      for (int k = 0; k < 100; ++k) (void)s.run();
      r.exec("COMMIT");
      m.end();
    }
  }
  std::vector<double> all;
  std::mutex mutex;
  const auto start = Clock::now();
  {
    std::vector<std::jthread> threads;
    for (int i = 0; i < kWriters; ++i) {
      threads.emplace_back([&] {
        const Raw mine(path);
        const Statement s(mine, kUpdate);
        std::vector<double> us;
        us.reserve(kUpdates);
        for (int k = 0; k < kUpdates; ++k) {
          const auto begin = Clock::now();
          (void)s.run();
          us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - begin).count());
        }
        const std::scoped_lock lock(mutex);
        all.insert(all.end(), us.begin(), us.end());
      });
    }
  }
  const double s = std::chrono::duration<double>(Clock::now() - start).count();
  {
    Meter m("UPDATE, 8 writers at once, as threads", all.size());
    m.us = std::move(all);
  }
  std::printf("%-44s %10.0f a second\n", "", kWriters * kUpdates / s);
}

int main(int argc, char **argv) {
  if (argc < 2) return 2;
  const std::string path = std::string(argv[1]) + "/bench_sqlite.db";
  const auto clean = [&] {
    for (const char *end : {"", "-wal", "-shm"}) (void)std::remove((path + end).c_str());
  };
  const auto fill = [&] {
    clean();
    Raw(path).exec("CREATE TABLE bench(id INTEGER PRIMARY KEY, name TEXT, large TEXT); CREATE TABLE log(id INTEGER PRIMARY KEY, text TEXT); CREATE TABLE counter(n INT); INSERT INTO counter VALUES (0);"
                   "INSERT INTO bench WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 100000) SELECT x, 'the name of number ' || x, NULL FROM c;"
                   "UPDATE bench SET large = printf('%.*c', 100000, 'x') WHERE id = 1");
  };
  std::printf("SQLite %s\n\nqbuem-db\n", sqlite3_libversion());
  fill();
  {
    Dispatcher d(1);
    std::jthread t([&] { d.run(); });
    std::atomic<bool> over{false};
    d.spawn(run("sqlite://" + path + (argc > 2 ? argv[2] : ""), over));
    while (!over) std::this_thread::sleep_for(std::chrono::milliseconds(5));
    d.stop();
  }
  std::printf("\nSQLite alone, blocking\n");
  fill();
  raw(path);
  clean();
}
