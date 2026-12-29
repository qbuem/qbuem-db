// The SQLite driver, with files in a directory of its own.
#include "on_reactor.hpp"

#include <qbuem/core/cancel.hpp>
#include <qbuem/db/db_error.hpp>
#include <qbuem/db/sqlite3_driver.hpp>

#include <sqlite3.h>

#include <atomic>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <random>
#include <set>

using namespace dbtest;

namespace {

/// A directory that is empty, and goes away.
struct Dir {
  Dir() {
    std::string name = (std::filesystem::temp_directory_path() / "qbuem-sqlite-XXXXXX").string();
    if (mkdtemp(name.data()) == nullptr) std::abort();
    path = name;
  }
  Dir(const Dir &) = delete;
  Dir &operator=(const Dir &) = delete;
  ~Dir() {
    std::error_code e;
    std::filesystem::remove_all(path, e);
  }
  [[nodiscard]] std::string file(const std::string &name = "a.db") const { return path + "/" + name; }
  [[nodiscard]] std::string dsn(const std::string &parameters = "", const std::string &name = "a.db") const {
    return "sqlite://" + file(name) + parameters;
  }
  std::string path;
};

using PoolPtr = std::unique_ptr<IConnectionPool>;
Task<PoolPtr> open(std::string dsn, PoolConfig config = {}) {
  const auto driver = make_sqlite_driver();
  auto r = co_await driver->pool(dsn, config);
  if (!r) {
    ADD_FAILURE() << r.error().message() << ": " << last_connect_error();
    co_return nullptr;
  }
  co_return std::move(*r);
}
Task<std::error_code> code(IConnection &c, std::string sql, std::vector<Value> values = {}) {
  auto r = co_await c.query(sql, values);
  if (!r) co_return r.error();
  while (co_await (*r)->next() != nullptr) {}
  co_return (*r)->error();
}
/// How long this thread was kept from its other work, while this exists.
Task<void> watch(const bool &over, std::chrono::nanoseconds &longest) {
  auto last = std::chrono::steady_clock::now();
  while (!over) {
    co_await sleep(1);
    const auto now = std::chrono::steady_clock::now();
    longest = std::max<std::chrono::nanoseconds>(longest, now - last);
    last = now;
  }
}
/// Far less than the slow statements here take.
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
constexpr auto kShort = 1000ms;
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
constexpr auto kShort = 1000ms;
#else
constexpr auto kShort = 100ms;
#endif
#else
constexpr auto kShort = 100ms;
#endif
constexpr const char *kSlow = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 100000000) SELECT count(*) FROM c";
/// All rows of a table, for a test that wants to look from outside.
int64_t outside(const std::string &file, const char *sql) {
  sqlite3 *db = nullptr;
  sqlite3_stmt *s = nullptr;
  int64_t n = -1;
  if (sqlite3_open(file.c_str(), &db) == SQLITE_OK && sqlite3_busy_timeout(db, 10000) == SQLITE_OK && sqlite3_prepare_v2(db, sql, -1, &s, nullptr) == SQLITE_OK && sqlite3_step(s) == SQLITE_ROW) n = sqlite3_column_int64(s, 0);
  sqlite3_finalize(s);
  sqlite3_close(db);
  return n;
}

} // namespace

/// Each of these with a file and in memory, and with each way to use threads.
class Sqlite : public testing::TestWithParam<const char *> {
protected:
  [[nodiscard]] std::string dsn() const {
    const std::string_view p = GetParam();
    return p.starts_with(":memory:") ? "sqlite://" + std::string(p) : dir.dsn(std::string(p));
  }
  [[nodiscard]] bool is_memory() const { return std::string_view(GetParam()).starts_with(":memory:"); }
  Dir dir;
  Loop loop;
};
INSTANTIATE_TEST_SUITE_P(Where, Sqlite,
                         testing::Values("", "?threads=always", "?threads=avoid", "?journal=delete", "?inline_us=0", "?statement_cache=0", "?statement_cache=1&inline_us=1", ":memory:", ":memory:?threads=always"),
                         [](const auto &i) {
                           std::string s = *i.param == '\0' ? "file" : i.param;
                           for (char &c : s)
                             if (std::isalnum(static_cast<unsigned char>(c)) == 0) c = '_';
                           return s;
                         });

TEST_P(Sqlite, OthersHaveTheirTurnWhileRowsAreRead) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto c = co_await pool->acquire();
    EXPECT_GT(co_await turns_of_others(**c, "WITH RECURSIVE t(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM t WHERE i < 200000) SELECT i, 'some text' FROM t", 200'000), 10);
  });
}

TEST_P(Sqlite, Values) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await all(c, "CREATE TABLE t(a, b, c)"), "");
    const std::string zeros("a\0b", 3);
    const uint8_t bytes[] = {0, 255, 7};
    const std::vector<std::pair<Value, std::string>> values = {
        {null, "NULL"}, {0, "i0"}, {std::numeric_limits<int64_t>::min(), "i-9223372036854775808"}, {std::numeric_limits<int64_t>::max(), "i9223372036854775807"},
        {1.5, "f1.500000"}, {true, "i1"}, {false, "i0"}, {"", "''"}, {std::string_view{}, "''"}, {"\xea\xb0\x80'\"", "'\xea\xb0\x80'\"'"}, {zeros, "'" + zeros + "'"},
        {BufferView(bytes), "x00ff07"}, {BufferView{}, "x"}, {std::numeric_limits<double>::infinity(), "finf"}};
    for (const auto &[v, text] : values) {
      EXPECT_EQ(co_await all(c, "SELECT ?, ?", {v, 1}), text + ",i1");
      EXPECT_EQ(co_await all(c, "INSERT INTO t VALUES (?, 1, 2)", {v}), "");
      EXPECT_EQ(co_await all(c, "SELECT a, typeof(b) FROM t"), text + ",'integer'");
      EXPECT_EQ(co_await all(c, "DELETE FROM t"), "");
    }
    EXPECT_EQ(co_await code(c, "SELECT ?", {std::nan("")}), DbError::InvalidArgument);
    EXPECT_EQ(co_await all(c, "SELECT 1 AS one, 'x' AS two WHERE 0"), "");
    auto r = co_await c.query("SELECT 1 AS one, 'x' AS two");
    const IRow *row = co_await (*r)->next();
    EXPECT_EQ(row->column_count(), 2);
    EXPECT_EQ(row->column_name(1), "two");
    EXPECT_EQ(row->column_name(2), "");
    EXPECT_EQ(show(row->get("two")), "'x'");
    EXPECT_TRUE(row->get("three").is_null() && row->get(uint16_t{2}).is_null());
    EXPECT_EQ(co_await (*r)->next(), nullptr);
    EXPECT_EQ(co_await (*r)->next(), nullptr);
  });
}

TEST_P(Sqlite, Placeholders) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await all(c, "SELECT $2, $1, $2, '$1' -- $3", {1, "two"}), "'two',i1,'two','$1'");
    EXPECT_EQ(co_await all(c, "SELECT ?2, ?1", {1, 2}), "i2,i1");
    EXPECT_EQ(co_await code(c, "SELECT :name", {1}), DbError::InvalidArgument);
    EXPECT_EQ(co_await code(c, "SELECT $name", {1}), DbError::InvalidArgument);
    EXPECT_EQ(co_await code(c, "SELECT $0", {1}), DbError::InvalidArgument);
    EXPECT_EQ(co_await code(c, "SELECT ?, ?", {1}), DbError::InvalidArgument);
    EXPECT_EQ(c.error_message(), "the statement has 2 parameters, and 1 were given");
    EXPECT_EQ(co_await code(c, "SELECT 1", {1}), DbError::InvalidArgument);
    EXPECT_EQ(co_await code(c, "SELECT 1; SELECT 2"), DbError::InvalidArgument);
    EXPECT_EQ(co_await code(c, std::string("SELECT 1\0; SELECT 2", 19)), DbError::InvalidArgument);
    EXPECT_EQ(co_await code(c, ""), DbError::InvalidArgument);
    EXPECT_EQ(co_await code(c, " -- nothing"), DbError::InvalidArgument);
    EXPECT_EQ(co_await all(c, "/* ; */ SELECT 1 ; ; -- that was it"), "i1");
    EXPECT_EQ(co_await code(c, "SELEC 1"), DbError::QueryFailed);
    EXPECT_NE(c.error_message().find("syntax error"), std::string_view::npos) << c.error_message();
    const auto p = co_await c.prepare("SELEC 1");
    EXPECT_EQ(p.error(), DbError::PrepareStatementFailed);
  });
}

TEST_P(Sqlite, CountsAndIds) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await all(c, "CREATE TABLE t(id INTEGER PRIMARY KEY, n INT)"), "");
    auto r = co_await c.query("INSERT INTO t(n) VALUES (1), (2), (3)");
    EXPECT_EQ((*r)->affected_rows(), 3U);
    EXPECT_EQ((*r)->last_insert_id(), 3U);
    r = co_await c.query("UPDATE t SET n = 0 WHERE id < 3");
    EXPECT_EQ((*r)->affected_rows(), 2U);
    EXPECT_EQ((*r)->last_insert_id(), 0U);
    r = co_await c.query("CREATE TABLE u(a)"); // SQLite still tells the 2 of before
    EXPECT_EQ((*r)->affected_rows(), 0U);
    r = co_await c.query("INSERT OR IGNORE INTO t(id) VALUES (1)");
    EXPECT_EQ((*r)->affected_rows(), 0U);
    EXPECT_EQ((*r)->last_insert_id(), 0U);
    EXPECT_EQ(co_await all(c, "INSERT INTO t(n) VALUES (7), (8) RETURNING id, n"), "i4,i7;i5,i8");
    // It takes effect also if nobody reads what it returns.
    (void)co_await c.query("DELETE FROM t RETURNING id");
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i0");
    auto s = co_await c.prepare("INSERT INTO t(n) VALUES (?)");
    for (int i = 0; i < 100; ++i) {
      const Value v[] = {i};
      EXPECT_EQ((co_await (*s)->execute_dml(v)).value_or(0), 1U);
    }
    EXPECT_EQ(co_await all(c, "SELECT count(*), sum(n) FROM t"), "i100,i4950");
  });
}

TEST_P(Sqlite, Errors) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await all(c, "CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, n INT CHECK (n > 0))"), "");
    EXPECT_EQ(co_await all(c, "CREATE TABLE q(p INT REFERENCES p)"), "");
    EXPECT_EQ(co_await code(c, "INSERT INTO p VALUES (1, 'a', 1)"), std::error_code{});
    EXPECT_EQ(co_await code(c, "INSERT INTO p VALUES (1, 'b', 1)"), DbError::UniqueViolation);
    EXPECT_EQ(co_await code(c, "INSERT INTO p VALUES (2, 'a', 1)"), DbError::UniqueViolation);
    EXPECT_NE(c.error_message().find("p.name"), std::string_view::npos);
    EXPECT_EQ(co_await code(c, "INSERT INTO p VALUES (2, NULL, 1)"), DbError::NotNullViolation);
    EXPECT_EQ(co_await code(c, "INSERT INTO p VALUES (2, 'b', 0)"), DbError::CheckViolation);
    EXPECT_EQ(co_await code(c, "INSERT INTO q VALUES (5)"), DbError::ForeignKeyViolation);
    EXPECT_EQ(co_await code(c, "SELECT * FROM nowhere"), DbError::QueryFailed);
    // An error between two rows is not the end of them.
    EXPECT_TRUE((co_await all(c, "SELECT abs(x) FROM (SELECT 1 AS x UNION ALL SELECT -9223372036854775807 - 1)")).starts_with("error"));
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM p"), "i1");
  });
}

TEST_P(Sqlite, ManyRowsAndLargeOnes) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    constexpr int kRows = 20000;
    auto r = co_await c.query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000) SELECT x, 'row ' || x FROM c");
    int n = 0;
    while (const IRow *row = co_await (*r)->next()) {
      ++n;
      if (row->get(uint16_t{0}).get<int64_t>() != n || row->get(uint16_t{1}).get<std::string_view>() != "row " + std::to_string(n)) {
        ADD_FAILURE() << "row " << n;
        co_return;
      }
    }
    EXPECT_EQ(n, kRows);
    EXPECT_FALSE((*r)->error());
    const std::string large(5'000'000, 'x');
    EXPECT_EQ(co_await code(c, "CREATE TABLE t(a)"), std::error_code{});
    EXPECT_EQ(co_await code(c, "INSERT INTO t VALUES (?)", {large}), std::error_code{});
    r = co_await c.query("SELECT a FROM t");
    const IRow *row = co_await (*r)->next();
    EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<std::string_view>() == large);
    // The same statement again, while its rows are still being read, and others.
    auto a = co_await c.query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000) SELECT x, 'row ' || x FROM c");
    auto b = co_await c.query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000) SELECT x, 'row ' || x FROM c");
    EXPECT_EQ(co_await code(c, "INSERT INTO t VALUES (1)"), std::error_code{});
    int na = 0;
    int nb = 0;
    while (co_await (*a)->next() != nullptr) na += co_await (*b)->next() != nullptr ? 1 : 0;
    while (co_await (*b)->next() != nullptr) ++nb;
    EXPECT_EQ(na, kRows);
    EXPECT_EQ(nb, 0);
  });
}

TEST_P(Sqlite, Transactions) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await code(c, "CREATE TABLE t(a INT PRIMARY KEY)"), std::error_code{});
    for (const auto level : {IsolationLevel::ReadCommitted, IsolationLevel::RepeatableRead, IsolationLevel::Serializable}) {
      auto t = co_await c.begin(level);
      EXPECT_EQ(c.state(), ConnectionState::Transaction);
      EXPECT_EQ((co_await c.begin()).error(), DbError::Busy);
      EXPECT_EQ((co_await (*t)->execute("INSERT INTO t VALUES (1)")).value_or(0), 1U);
      EXPECT_TRUE(co_await (*t)->savepoint("s"));
      EXPECT_EQ((co_await (*t)->execute("INSERT INTO t VALUES (2)")).value_or(0), 1U);
      EXPECT_EQ((co_await (*t)->execute("INSERT INTO t VALUES (2)")).error(), DbError::UniqueViolation); // undoes nothing
      EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i2");
      EXPECT_TRUE(co_await (*t)->rollback_to("s"));
      EXPECT_FALSE(co_await (*t)->savepoint("a\"b"));
      EXPECT_TRUE(co_await (*t)->commit());
      EXPECT_EQ((co_await (*t)->commit()).error(), DbError::TransactionFailed);
      EXPECT_EQ((co_await (*t)->execute("DELETE FROM t")).error(), DbError::TransactionFailed);
      EXPECT_EQ(c.state(), ConnectionState::Idle);
      EXPECT_EQ(co_await all(c, "SELECT a FROM t"), "i1");
      t = co_await c.begin(level);
      EXPECT_TRUE(co_await (*t)->execute("DELETE FROM t"));
      EXPECT_TRUE(co_await (*t)->rollback());
      EXPECT_EQ(co_await all(c, "SELECT a FROM t"), "i1");
      {
        auto left = co_await c.begin(level);
        EXPECT_TRUE(co_await (*left)->execute("DELETE FROM t"));
      }
      EXPECT_EQ(c.state(), ConnectionState::Idle);
      EXPECT_EQ(co_await all(c, "SELECT a FROM t"), "i1");
      EXPECT_EQ(co_await code(c, "DELETE FROM t"), std::error_code{});
    }
    // SQLite ends the transaction itself here.
    auto t = co_await c.begin();
    EXPECT_TRUE(co_await (*t)->execute("INSERT INTO t VALUES (1)"));
    EXPECT_FALSE(co_await (*t)->execute("INSERT OR ROLLBACK INTO t VALUES (1)"));
    EXPECT_EQ((co_await (*t)->execute("INSERT INTO t VALUES (2)")).error(), DbError::TransactionFailed);
    EXPECT_EQ((co_await (*t)->commit()).error(), DbError::TransactionFailed);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i0");
    // What is only checked at the end. Then nothing remains.
    EXPECT_EQ(co_await code(c, "CREATE TABLE u(a INT REFERENCES t DEFERRABLE INITIALLY DEFERRED)"), std::error_code{});
    t = co_await c.begin();
    EXPECT_TRUE(co_await (*t)->execute("INSERT INTO u VALUES (9)"));
    EXPECT_EQ((co_await (*t)->commit()).error(), DbError::ForeignKeyViolation);
    EXPECT_EQ(c.state(), ConnectionState::Idle);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM u"), "i0");
  });
}

TEST_P(Sqlite, WhatNobodyWaitsForAnyMore) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn(), {.query_timeout_ms = 10000});
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    if (std::string_view(GetParam()).contains("avoid")) co_return; // it cannot be interrupted from here
    EXPECT_EQ(co_await code(c, "CREATE TABLE t(a)"), std::error_code{});
    for (int i = 0; i < 5; ++i) {
      const auto start = std::chrono::steady_clock::now();
      EXPECT_EQ((co_await with_timeout(code(c, kSlow), 20ms)).error(), std::errc::timed_out);
      EXPECT_EQ(co_await all(c, "SELECT 5"), "i5"); // the one before has ended, or this waits for it
      EXPECT_LT(std::chrono::steady_clock::now() - start, 2s);
      // The same in a transaction, which goes on.
      auto t = co_await c.begin();
      EXPECT_TRUE(co_await (*t)->execute("INSERT INTO t VALUES (1)"));
      (void)co_await with_timeout(code(c, kSlow), 5ms);
      EXPECT_TRUE(co_await (*t)->execute("INSERT INTO t VALUES (2)"));
      EXPECT_TRUE(co_await (*t)->commit());
      // A write that is interrupted takes its transaction with it. Nothing may take effect after it.
      t = co_await c.begin();
      EXPECT_TRUE(co_await (*t)->execute("INSERT INTO t VALUES (3)"));
      (void)co_await with_timeout(code(c, std::string("INSERT INTO t ") + kSlow), 5ms);
      EXPECT_EQ((co_await (*t)->execute("INSERT INTO t VALUES (4)")).error(), DbError::TransactionFailed);
      EXPECT_EQ((co_await (*t)->commit()).error(), DbError::TransactionFailed);
      // And one that is left in the middle, followed by something else at once.
      {
        auto left = co_await c.begin();
        EXPECT_TRUE(co_await (*left)->execute("INSERT INTO t VALUES (5)"));
        (void)co_await with_timeout(code(c, kSlow), 5ms);
      }
      EXPECT_EQ(co_await code(c, "INSERT INTO t VALUES (6)"), std::error_code{});
    }
    EXPECT_EQ(co_await all(c, "SELECT a, count(*) FROM t GROUP BY a"), "i1,i5;i2,i5;i6,i5");
  });
}

TEST_P(Sqlite, TimeOut) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn(), {.query_timeout_ms = 100});
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(co_await code(c, kSlow), DbError::StatementTimeout);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 5s);
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
  });
}

TEST_P(Sqlite, OneThingAtATime) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn(), {.query_timeout_ms = 200});
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    if (std::string_view(GetParam()).contains("avoid")) co_return;
    auto slow = code(c, kSlow);
    slow.start();
    EXPECT_EQ(c.state(), ConnectionState::Active);
    EXPECT_EQ(co_await code(c, "SELECT 1"), DbError::Busy);
    EXPECT_EQ((co_await c.begin()).error(), DbError::Busy);
    EXPECT_EQ(co_await slow, DbError::StatementTimeout);
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
  });
}

TEST_P(Sqlite, ConnectionsThatComeBackInTheMiddle) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn(), {.min_size = 1, .max_size = 1});
    EXPECT_EQ(co_await code(**co_await pool->acquire(), "CREATE TABLE t(a)"), std::error_code{});
    std::unique_ptr<IResultSet> rows;
    {
      auto conn = co_await pool->acquire();
      rows = std::move(*co_await (*conn)->query("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 20000) SELECT x FROM c"));
      EXPECT_NE(co_await rows->next(), nullptr);
    }
    {
      auto conn = co_await pool->acquire();
      EXPECT_EQ(co_await code(**conn, "INSERT INTO t VALUES (1)"), std::error_code{});
      EXPECT_EQ(co_await code(**conn, "BEGIN"), std::error_code{});
      EXPECT_EQ((*conn)->state(), ConnectionState::Transaction);
      EXPECT_EQ(co_await code(**conn, "INSERT INTO t VALUES (2)"), std::error_code{});
    }
    int n = 1;
    while (co_await rows->next() != nullptr) ++n;
    EXPECT_EQ(n, 20000);
    if (!std::string_view(GetParam()).contains("avoid")) {
      auto conn = co_await pool->acquire();
      (void)co_await with_timeout(code(**conn, kSlow), 5ms);
    }
    auto conn = co_await pool->acquire();
    EXPECT_EQ((*conn)->state(), ConnectionState::Idle);
    EXPECT_EQ(co_await all(**conn, "SELECT count(*) FROM t"), "i1");
  }, 90s);
}

TEST_P(Sqlite, StatementsAreKeptAndPreparedAgain) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await code(c, "CREATE TABLE t(a)"), std::error_code{});
    EXPECT_EQ(co_await code(c, "INSERT INTO t VALUES (1)"), std::error_code{});
    auto s = co_await c.prepare("SELECT * FROM t");
    for (int i = 0; i < 300; ++i) EXPECT_EQ(co_await all(c, "SELECT " + std::to_string(i)), "i" + std::to_string(i));
    EXPECT_EQ(co_await all(c, "SELECT * FROM t"), "i1");
    EXPECT_EQ(co_await code(c, "ALTER TABLE t ADD COLUMN b DEFAULT 'new'"), std::error_code{});
    EXPECT_EQ(co_await all(c, "SELECT * FROM t"), "i1,'new'");
    auto r = co_await (*s)->execute({});
    const IRow *row = co_await (*r)->next();
    EXPECT_EQ(row->column_name(1), "b");
    EXPECT_EQ(show(row->get("b")), "'new'");
    conn->reset();
    EXPECT_TRUE(co_await (*s)->execute({})); // it holds what it needs
  });
}

// ─── Files ───────────────────────────────────────────────────────────────────

TEST(SqliteFile, NothingLongHappensOnThisThread) {
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await code(c, "CREATE TABLE t(a INTEGER PRIMARY KEY, b)"), std::error_code{});
    bool over = false;
    std::chrono::nanoseconds longest{0};
    auto watching = watch(over, longest);
    watching.start();
    EXPECT_EQ(co_await code(c, "INSERT INTO t(b) WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 500000) SELECT 'row ' || x FROM c"), std::error_code{});
    for (int i = 0; i < 3; ++i) EXPECT_TRUE((co_await all(c, "SELECT count(*) FROM t WHERE b LIKE '%7%'")).starts_with("i"));
    EXPECT_EQ(co_await code(c, "SELECT b FROM t ORDER BY b"), std::error_code{});
    EXPECT_EQ(co_await code(c, "UPDATE t SET b = b || 'x'"), std::error_code{});
    over = true;
    co_await watching;
    EXPECT_LT(longest, kShort); // the statements take that long and longer; an idle machine shows 2 or 3
  });
}

TEST(SqliteFile, ShortWritesAreDoneAtOnce) {
  struct Case {
    const char *sql;
    bool is_short;
  };
  const Case cases[] = {
      {"INSERT INTO t VALUES (?, 'a', 1, 1)", true},
      {"INSERT INTO t(name, n) VALUES ('b', 1), ('c', 2), ('d', 3)", true},
      {"INSERT INTO t(name, n) VALUES ('e', 1) RETURNING id, name", true},
      {"INSERT INTO t VALUES (?, 'x', 1, 1) ON CONFLICT(id) DO UPDATE SET n = excluded.n + n", true},
      {"INSERT INTO counted(a) VALUES (?)", true}, // AUTOINCREMENT
      {"UPDATE t SET n = n + 1, p = 2 WHERE id = ?", true},
      {"UPDATE t SET n = 5 WHERE name = 'a'", true},
      {"UPDATE t SET n = n + 1 WHERE id IN (?, 2, 3) RETURNING n", true},
      {"DELETE FROM t WHERE id = ?", true},
      {"UPDATE t SET n = n + 1 WHERE n = ?", false},
      {"UPDATE t SET n = n + 1 WHERE id > ?", false},
      {"DELETE FROM t WHERE id < ?", false},
      {"DELETE FROM p WHERE id = ?", false}, // whether a row of t refers to it: there is no index
      {"INSERT INTO watched VALUES (?)", false}, // a trigger
      {"INSERT INTO counted(a) SELECT n FROM t", false},
      {"INSERT INTO counted(a) WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 1000) SELECT x FROM c", false},
      {"INSERT INTO counted(a) VALUES (length(randomblob(?)))", false},
      {"DELETE FROM counted", false},
  };
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn("?inline_us=100000"));
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    for (const char *sql : {"CREATE TABLE p(id INTEGER PRIMARY KEY)", "INSERT INTO p VALUES (1), (2), (900)",
                            "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INT CHECK(n > 0), p INT REFERENCES p(id))",
                            "CREATE TABLE counted(id INTEGER PRIMARY KEY AUTOINCREMENT, a)", "CREATE TABLE watched(a)", "CREATE TABLE log(a)",
                            "CREATE TRIGGER w AFTER INSERT ON watched BEGIN INSERT INTO log SELECT n FROM t; END"})
      EXPECT_EQ(co_await code(c, sql), std::error_code{}) << c.error_message();
    for (const auto &[sql, is_short] : cases) {
      auto tx = co_await c.begin();
      EXPECT_TRUE(tx);
      const Value v[] = {900};
      const std::span<const Value> values = std::string_view(sql).contains('?') ? std::span<const Value>(v) : std::span<const Value>{};
      for (int i = 0; i < 2; ++i) { // new, and out of the cache
        auto step = c.query(sql, values);
        const bool at_once = step.await_ready();
        auto r = co_await std::move(step);
        // The second row with the same name or key is refused, by the same thread.
        if (r) while (co_await (*r)->next()) {}
        if (i > 0 || is_short) {
          EXPECT_EQ(at_once, is_short) << sql << ", time " << i << ": " << c.error_message();
        }
      }
      EXPECT_TRUE(co_await (*tx)->rollback());
    }
    // Without its index the same statement has to look at every row.
    EXPECT_EQ(co_await code(c, "CREATE INDEX by_n ON t(n)"), std::error_code{});
    EXPECT_EQ(co_await code(c, "INSERT INTO t(name, n) VALUES ('a', 7), ('b', 8)"), std::error_code{});
    for (const char *drop : {"", "DROP INDEX by_n", ""}) {
      if (*drop != 0) {
        EXPECT_EQ(co_await code(c, drop), std::error_code{});
      }
      auto tx = co_await c.begin();
      EXPECT_TRUE((co_await (*tx)->execute("UPDATE t SET name = name || 'x' WHERE n = 7")).has_value()) << c.error_message();
      EXPECT_TRUE(co_await (*tx)->commit());
    }
    EXPECT_EQ(co_await all(c, "SELECT name FROM t WHERE n = 7"), "'axxx'");
  });
}

TEST(SqliteFile, WritersWaitInLine) {
  const Dir dir;
  Loop loop(4);
  std::atomic<int> failed{0};
  std::atomic<int> left{16};
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn(), {.max_size = 16, .acquire_timeout_ms = 60000});
    EXPECT_EQ(co_await code(**co_await pool->acquire(), "CREATE TABLE n(a INT)"), std::error_code{});
    EXPECT_EQ(co_await code(**co_await pool->acquire(), "INSERT INTO n VALUES (0)"), std::error_code{});
    for (int i = 0; i < 16; ++i) {
      loop.dispatcher.spawn([](IConnectionPool &p, std::atomic<int> &bad, std::atomic<int> &l, int me) -> Task<void> {
        for (int k = 0; k < 50; ++k) {
          auto conn = co_await p.acquire();
          if (me % 2 == 0) {
            if (co_await code(**conn, "UPDATE n SET a = a + 1")) ++bad;
            continue;
          }
          auto t = co_await (*conn)->begin();
          if (!t) {
            ++bad;
            continue;
          }
          const std::string now = co_await all(**conn, "SELECT a FROM n");
          const Value next[] = {std::stoll(now.substr(1)) + 1};
          if (!co_await (*t)->execute("UPDATE n SET a = ?", next) || !co_await (*t)->commit()) ++bad;
        }
        --l;
      }(*pool, failed, left, i));
    }
    while (left != 0) co_await sleep(5);
    EXPECT_EQ(co_await all(**co_await pool->acquire(), "SELECT a FROM n"), "i800");
  });
  EXPECT_EQ(failed, 0);
}

TEST(SqliteFile, ReadersDoNotWaitForAWriter) {
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn(), {.query_timeout_ms = 300});
    auto a = co_await pool->acquire();
    auto b = co_await pool->acquire();
    EXPECT_EQ(co_await code(**a, "CREATE TABLE t(a)"), std::error_code{});
    auto writes = co_await (*a)->begin();
    EXPECT_TRUE(co_await (*writes)->execute("INSERT INTO t VALUES (1)"));
    EXPECT_EQ(co_await all(**b, "SELECT count(*) FROM t"), "i0");
    // Another writer has to, and gives up in time.
    EXPECT_EQ(co_await code(**b, "INSERT INTO t VALUES (2)"), DbError::LockTimeout);
    EXPECT_EQ((co_await (*b)->begin()).error(), DbError::LockTimeout);
    EXPECT_EQ((co_await with_timeout(code(**b, "INSERT INTO t VALUES (2)"), 10ms)).error(), std::errc::timed_out);
    auto reads = co_await (*b)->begin(IsolationLevel::RepeatableRead);
    EXPECT_EQ(co_await all(**b, "SELECT count(*) FROM t"), "i0");
    auto third = co_await pool->acquire();
    auto waits = code(**third, "INSERT INTO t VALUES (3)");
    waits.start();
    EXPECT_TRUE(co_await (*writes)->commit());
    (void)co_await waits;
    EXPECT_EQ(co_await all(**b, "SELECT count(*) FROM t"), "i0"); // as it was when it began
    const auto r = co_await (*reads)->execute("INSERT INTO t VALUES (4)");
    EXPECT_EQ(r.error(), DbError::SerializationFailure);
    EXPECT_TRUE(is_transient(r.error()));
    EXPECT_TRUE(co_await (*reads)->rollback());
    EXPECT_EQ(co_await code(**b, "INSERT INTO t VALUES (4)"), std::error_code{});
  });
}

TEST(SqliteFile, LocksOfOthers) {
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    for (const char *how : {"", "?journal=delete"}) {
      const std::string name = std::string("b") + std::to_string(std::strlen(how)) + ".db";
      auto pool = co_await open(dir.dsn(how, name), {.query_timeout_ms = 1000});
      auto conn = co_await pool->acquire();
      EXPECT_EQ(co_await code(**conn, "CREATE TABLE t(a)"), std::error_code{});
      sqlite3 *other = nullptr;
      EXPECT_EQ(sqlite3_open(dir.file(name).c_str(), &other), SQLITE_OK);
      EXPECT_EQ(sqlite3_exec(other, "BEGIN EXCLUSIVE; INSERT INTO t VALUES (1)", nullptr, nullptr, nullptr), SQLITE_OK);
      bool over = false;
      std::chrono::nanoseconds longest{0};
      auto watching = watch(over, longest);
      watching.start();
      EXPECT_EQ(co_await code(**conn, "INSERT INTO t VALUES (2)"), DbError::LockTimeout);
      if (*how != '\0') {
        EXPECT_EQ(co_await code(**conn, "SELECT * FROM t"), DbError::LockTimeout);
      }
      auto waits = code(**conn, "INSERT INTO t VALUES (3)");
      waits.start();
      co_await sleep(50);
      // Elsewhere: it waits for the disk.
      std::jthread commits([other] { EXPECT_EQ(sqlite3_exec(other, "COMMIT", nullptr, nullptr, nullptr), SQLITE_OK); });
      EXPECT_EQ(co_await waits, std::error_code{});
      over = true;
      co_await watching;
      EXPECT_LT(longest, 500ms); // waiting for a lock on this thread would take the whole second
      EXPECT_EQ(co_await all(**conn, "SELECT count(*) FROM t"), "i2");
      sqlite3_close(other);
    }
  });
}

TEST(SqliteFile, TheLogDoesNotGrowForever) {
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn());
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await code(c, "CREATE TABLE t(a INTEGER PRIMARY KEY, b)"), std::error_code{});
    const std::string b(3000, 'b');
    for (int i = 0; i < 20000; ++i)
      if (const auto e = co_await code(c, "INSERT OR REPLACE INTO t VALUES (?, ?)", {i % 500, b})) ADD_FAILURE() << e.message();
    EXPECT_LT(std::filesystem::file_size(dir.file("a.db-wal")), 3 * 8000 * 4096U); // written: some 60000 pages
  });
  // Then everything is in the file.
  EXPECT_EQ(outside(dir.file(), "SELECT count(*) FROM t"), 500);
}

/// No room in the middle of a transaction: nothing of it may stay, also not what is written after the error by somebody who
/// has not looked at it. And with room again all goes on.
TEST(SqliteFile, NoRoomInATransaction) {
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn(), {.max_size = 1});
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_EQ(co_await code(c, "CREATE TABLE t(a INT, b)"), std::error_code{});
    EXPECT_EQ(co_await code(c, "INSERT INTO t VALUES (0, 'first')"), std::error_code{});
    (void)co_await all(c, "PRAGMA max_page_count = 50");
    for (int round = 0; round < 20; ++round) {
      auto t = co_await c.begin();
      if (!t) co_return void(ADD_FAILURE() << t.error().message());
      std::error_code e;
      for (int i = 0; i < 100 && !e; ++i)
        if (auto r = co_await (*t)->execute("INSERT INTO t VALUES (1, randomblob(4000))"); !r) e = r.error();
      EXPECT_TRUE(e) << "it has no room for that";
      (void)co_await (*t)->execute("INSERT INTO t VALUES (2, 'small')"); // may have room, or the transaction is over
      if (round % 2 == 0) (void)co_await (*t)->rollback();
      else t->reset(); // forgotten
      EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i1") << round;
    }
    (void)co_await all(c, "PRAGMA max_page_count = 100000");
    EXPECT_EQ(co_await code(c, "INSERT INTO t VALUES (3, randomblob(400000))"), std::error_code{});
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i2");
    EXPECT_EQ(co_await all(c, "PRAGMA integrity_check"), "'ok'");
  });
}

/// A server with much to do: there is always somebody who reads, though nobody for long. The log can begin again only while
/// nobody reads from it.
TEST(SqliteFile, TheLogDoesNotGrowForeverWhileOthersRead) {
  const Dir dir;
  Loop loop{3};
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn(), {.max_size = 8});
    {
      auto conn = co_await pool->acquire();
      EXPECT_EQ(co_await code(**conn, "CREATE TABLE t(a INTEGER PRIMARY KEY, b)"), std::error_code{});
      EXPECT_EQ(co_await code(**conn, "INSERT INTO t WITH RECURSIVE n(i) AS (VALUES (0) UNION ALL SELECT i + 1 FROM n WHERE i < 499) SELECT i, randomblob(3000) FROM n"), std::error_code{});
    }
    std::atomic<bool> over{false};
    std::atomic<int> reads{0};
    std::vector<Task<void>> readers;
    for (int i = 0; i < 4; ++i) {
      readers.push_back([](IConnectionPool &p, std::atomic<bool> &stop, std::atomic<int> &n) -> Task<void> {
        auto c = co_await p.acquire();
        while (!stop) {
          (void)co_await all(**c, "SELECT sum(length(b)) FROM t, (SELECT 1 UNION SELECT 2 UNION SELECT 3)");
          ++n;
          co_await sleep(0);
        }
      }(*pool, over, reads));
      readers.back().start();
    }
    uint64_t largest = 0;
    {
      auto conn = co_await pool->acquire();
      const std::string b(3000, 'b');
      for (int i = 0; i < 40000; ++i) {
        if (const auto e = co_await code(**conn, "INSERT OR REPLACE INTO t VALUES (?, ?)", {i % 500, b})) ADD_FAILURE() << e.message();
        if (i % 1000 == 0) largest = std::max<uint64_t>(largest, std::filesystem::file_size(dir.file("a.db-wal")));
      }
    }
    over = true;
    for (auto &t : readers) co_await t;
    std::printf("  %d reads, the log had %llu KB at most\n", reads.load(), static_cast<unsigned long long>(largest / 1024));
    EXPECT_LT(largest, 3 * 8000 * 4200U); // written: some 40000 pages, and it may take some tries
  }, 120s);
}

/// Whoever puts another file in its place, such as a backup, has to know when nobody uses the old one any more: SQLite
/// deletes the log by its name when it closes the last connection, and that would be the log of the new file.
TEST(SqliteFile, IsClosedWhenThePoolIsDrained) {
  const Dir dir;
  Loop loop{2};
  loop.run([&]() -> Task<void> {
    for (int i = 0; i < 100; ++i) {
      auto pool = co_await open(dir.dsn(), {.min_size = 4});
      if (!pool) co_return void(ADD_FAILURE() << "not opened");
      {
        auto c = co_await pool->acquire();
        if (!c) co_return void(ADD_FAILURE() << "not opened");
        EXPECT_FALSE(co_await code(**c, "CREATE TABLE t(a INT)")) << i;
        EXPECT_FALSE(co_await code(**c, "INSERT INTO t VALUES (?)", {int64_t{i}})) << i;
        if (i % 10 == 0) { // enough for the connection that copies the log
          EXPECT_FALSE(co_await code(**c, "INSERT INTO t WITH RECURSIVE n(i) AS (VALUES (1) UNION ALL SELECT i + 1 FROM n WHERE i < 2000) SELECT randomblob(4000) FROM n"));
        }
        co_await pool->drain(); // does not wait for the one that is in use
        EXPECT_FALSE(co_await code(**c, "SELECT * FROM t"));
      }
      co_await pool->drain();
      EXPECT_FALSE(std::filesystem::exists(dir.file() + "-wal")) << i;
      EXPECT_FALSE(std::filesystem::exists(dir.file() + "-shm")) << i;
      EXPECT_FALSE(co_await pool->acquire());
      std::filesystem::remove(dir.file());
    }
    auto memory = co_await open("sqlite://:memory:");
    if (!memory) co_return void(ADD_FAILURE() << "not opened");
    co_await memory->drain();
  }, 120s);
}

/// macOS: whoever writes to the log while another thread calls fsync() for it can stand still for seconds. So nobody does, and
/// then the log begins again each time that it has been copied. That it stays short tells more surely than a clock.
TEST(SqliteFile, NobodyWritesWhileTheLogIsCopied) {
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto pool = co_await open(dir.dsn(), {.max_size = 8});
    EXPECT_EQ(co_await code(**co_await pool->acquire(), "CREATE TABLE t(n INT)"), std::error_code{});
    EXPECT_EQ(co_await code(**co_await pool->acquire(), "INSERT INTO t VALUES (0)"), std::error_code{});
    std::vector<Task<void>> all_of_them;
    for (int i = 0; i < 8; ++i) {
      all_of_them.push_back([](IConnectionPool &p) -> Task<void> {
        for (int k = 0; k < 1500; ++k) {
          auto c = co_await p.acquire();
          if (const auto e = co_await code(**c, "UPDATE t SET n = n + 1")) ADD_FAILURE() << e.message();
        }
      }(*pool));
      all_of_them.back().start();
    }
    for (auto &t : all_of_them) co_await t;
    EXPECT_EQ(co_await all(**co_await pool->acquire(), "SELECT n FROM t"), "i12000");
#ifdef __APPLE__
    EXPECT_LT(std::filesystem::file_size(dir.file("a.db-wal")), 1100 * 4200U);
#endif
  });
}

TEST(SqliteFile, Dsn) {
  const Dir dir;
  Loop loop;
  loop.run([&]() -> Task<void> {
    const auto driver = make_sqlite_driver();
    for (const char *bad : {"sqlite:/x", "mysql://x/y", "sqlite://a.db?mode=x", "sqlite://a.db?journal=off", "sqlite://a.db?synchronous=1; DROP", "sqlite://a.db?foreign_keys=1",
                            "sqlite://a.db?cache_kb=-1", "sqlite://a.db?inline_us=x", "sqlite://a.db?what=1", "sqlite://a%zz.db", "sqlite://a.db?mode"})
      EXPECT_EQ((co_await driver->pool(bad)).error(), DbError::InvalidArgument) << bad;
    EXPECT_EQ((co_await driver->pool(dir.dsn("?mode=rw", "none.db"))).error(), DbError::ConnectionFailed);
    EXPECT_NE(last_connect_error().find("none.db"), std::string_view::npos) << last_connect_error();
    EXPECT_EQ((co_await driver->pool(dir.dsn("", "no/dir/a.db"))).error(), DbError::ConnectionFailed);
    {
      auto pool = co_await open(dir.dsn("?synchronous=full&cache_kb=100&mmap_mb=1&foreign_keys=false", "a%20b@c.db"));
      auto conn = co_await pool->acquire();
      EXPECT_EQ(co_await code(**conn, "CREATE TABLE t(a)"), std::error_code{});
      EXPECT_EQ(co_await all(**conn, "PRAGMA synchronous"), "i2");
      EXPECT_EQ(co_await all(**conn, "PRAGMA cache_size"), "i-100");
      EXPECT_EQ(co_await all(**conn, "PRAGMA foreign_keys"), "i0");
      EXPECT_EQ(co_await all(**conn, "PRAGMA journal_mode"), "'wal'");
      EXPECT_TRUE(std::filesystem::exists(dir.file("a b@c.db")));
      auto read = co_await open(dir.dsn("?mode=ro", "a%20b@c.db"));
      auto reader = co_await read->acquire();
      EXPECT_EQ(co_await all(**reader, "SELECT * FROM t"), "");
      EXPECT_EQ(co_await code(**reader, "INSERT INTO t VALUES (1)"), DbError::QueryFailed);
      auto t = co_await (*reader)->begin();
      EXPECT_TRUE(t.has_value());
      EXPECT_TRUE(co_await (*t)->commit());
    }
    std::ofstream(dir.file("text.db")) << std::string(5000, 'x');
    EXPECT_EQ((co_await driver->pool(dir.dsn("", "text.db"))).error(), DbError::ConnectionFailed);
    // One database in memory for several connections.
    auto pool = co_await open("sqlite://file:/shared?vfs=memdb", {.min_size = 2});
    auto a = co_await pool->acquire();
    auto b = co_await pool->acquire();
    EXPECT_EQ(co_await code(**a, "CREATE TABLE t(a)"), std::error_code{});
    EXPECT_EQ(co_await code(**b, "INSERT INTO t VALUES (1)"), std::error_code{});
    EXPECT_EQ(co_await all(**a, "SELECT * FROM t"), "i1");
  });
}

TEST(SqliteFile, AnotherPoolOfThreads) {
  const Dir dir;
  OffloadPool threads(2);
  threads.set_busy_poll(20us);
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto pool = co_await make_sqlite_driver(&threads)->pool(dir.dsn());
    auto conn = co_await (*pool)->acquire();
    EXPECT_EQ(co_await code(**conn, "CREATE TABLE t(a)"), std::error_code{});
    for (int i = 0; i < 100; ++i) EXPECT_EQ(co_await code(**conn, "INSERT INTO t VALUES (1)"), std::error_code{});
    EXPECT_EQ(co_await all(**conn, "SELECT count(*) FROM t"), "i100");
    // Without threads an error, and no crash.
    threads.shutdown();
    EXPECT_EQ(co_await code(**conn, "INSERT INTO t VALUES (1)"), std::errc::operation_canceled);
    EXPECT_EQ(co_await all(**conn, "SELECT count(*) FROM t"), "i100");
  });
}

/// Money goes from one account to another, by many at once who give up at any moment.
TEST(SqliteFile, Chaos) {
  for (const char *how : {"", "?inline_us=1&statement_cache=2", "?threads=always", "?journal=delete"}) {
    SCOPED_TRACE(how);
    const Dir dir;
    Loop loop(3);
    std::atomic<int> left{12};
    std::atomic<int64_t> moved{0};
    std::set<std::string> errors;
    std::mutex mutex;
    loop.run([&]() -> Task<void> {
      auto pool = co_await open(dir.dsn(how), {.max_size = 6, .acquire_timeout_ms = 60000});
      EXPECT_EQ(co_await code(**co_await pool->acquire(), "CREATE TABLE a(id INTEGER PRIMARY KEY, n INT)"), std::error_code{});
      EXPECT_EQ(co_await code(**co_await pool->acquire(), "INSERT INTO a WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 2000) SELECT x, 100 FROM c"), std::error_code{});
      for (int i = 0; i < 12; ++i) {
        loop.dispatcher.spawn([](IConnectionPool &p, std::atomic<int> &l, std::atomic<int64_t> &done, std::set<std::string> &e, std::mutex &m, unsigned seed) -> Task<void> {
          std::mt19937 random(seed);
          const auto one = [](IConnectionPool &q, unsigned r) -> Task<std::string> {
            auto conn = co_await q.acquire();
            if (!conn) co_return conn.error().message();
            IConnection &c = **conn;
            if (r % 4 == 0) {
              const std::string sum = co_await all(c, "SELECT sum(n), count(*) FROM a");
              co_return sum == "i200000,i2000" ? "" : "wrong sum: " + sum;
            }
            if (r % 4 == 1) {
              auto rows = co_await c.query("SELECT id, n FROM a ORDER BY n, id");
              if (!rows) co_return rows.error().message();
              for (unsigned k = 0; k < r % 1900; ++k)
                if (co_await (*rows)->next() == nullptr) co_return "too few rows " + (*rows)->error().message();
              co_return ""; // the rest is left
            }
            auto t = co_await c.begin(r % 4 == 2 ? IsolationLevel::Serializable : IsolationLevel::RepeatableRead);
            if (!t) co_return t.error().message();
            const Value from[] = {static_cast<int>(r % 2000) + 1};
            const Value to[] = {static_cast<int>((r / 2000) % 2000) + 1};
            for (const auto &[sql, id] : {std::pair("UPDATE a SET n = n - 1 WHERE id = ?", from), {"UPDATE a SET n = n + 1 WHERE id = ?", to}})
              if (auto x = co_await (*t)->execute(sql, {id, 1}); !x) co_return is_transient(x.error()) ? "" : x.error().message();
            if (r % 3 == 0) co_return "";
            auto x = co_await (*t)->commit();
            co_return x ? "" : x.error().message();
          };
          for (int k = 0; k < 300; ++k) {
            const std::chrono::microseconds limit(1U << (random() % 16)); // up to 33 ms
            auto x = co_await with_timeout(one(p, static_cast<unsigned>(random())), limit);
            if (x) ++done;
            const std::string bad = x ? *x : x.error() == std::errc::timed_out ? "" : x.error().message();
            if (!bad.empty()) {
              const std::scoped_lock lock(m);
              e.insert(bad);
            }
          }
          --l;
        }(*pool, left, moved, errors, mutex, static_cast<unsigned>(i)));
      }
      while (left != 0) co_await sleep(5);
      auto conn = co_await pool->acquire();
      EXPECT_EQ(co_await all(**conn, "SELECT sum(n), count(*) FROM a"), "i200000,i2000");
      EXPECT_EQ(co_await all(**conn, "PRAGMA integrity_check"), "'ok'");
      EXPECT_EQ(co_await code(**conn, "UPDATE a SET n = 0"), std::error_code{}); // nobody has kept a lock
    });
    for (const auto &e : errors) ADD_FAILURE() << e;
    EXPECT_GT(moved, 100);
  }
}
