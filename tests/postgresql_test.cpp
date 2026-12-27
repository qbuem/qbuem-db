#include "../src/detail/md5.hpp"
#include "../src/detail/pg_wire.hpp"

#include <qbuem/db/connection_pool.hpp>
#include <qbuem/db/postgresql_driver.hpp>
#include <qbuem/db/transaction.hpp>

#include "liar.hpp"
#include "on_reactor.hpp"

#include <cmath>
#include <limits>

using namespace dbtest;

namespace {

using Conn = std::unique_ptr<IConnection>;

class PostgreSql : public testing::Test {
protected:
  Loop loop;
  std::unique_ptr<IDBDriver> driver = make_postgresql_driver();
  std::string dsn = server("QBUEM_TEST_PG");

  /// Run `f(pool)`.
  template <typename F>
  void with_pool(PoolConfig config, F f, const std::string &options = {}) {
    loop.run([&]() -> Task<void> {
      auto pool = co_await driver->pool(dsn + options, config);
      EXPECT_TRUE(pool) << last_connect_error();
      if (pool) co_await f(**pool);
    });
  }
  template <typename F>
  void with(F f, const std::string &options = {}) {
    with_pool({.min_size = 1, .max_size = 4}, [&](IConnectionPool &pool) -> Task<void> {
      auto c = co_await pool.acquire();
      EXPECT_TRUE(c);
      if (c) co_await f(**c);
    }, options);
  }
};

TEST_F(PostgreSql, EveryTypeIsWhatItIs) {
  with([](IConnection &c) -> Task<void> {
    const std::pair<const char *, const char *> cases[] = {
        {"SELECT true, false, null::bool", "true,false,NULL"},
        {"SELECT 1::int2, -2::int4, 9223372036854775807::int8, 7::oid", "i1,i-2,i9223372036854775807,i7"},
        {"SELECT (-9223372036854775808)::int8", "i-9223372036854775808"},
        {"SELECT 1.5::float4, -0.25::float8", "f1.500000,f-0.250000"},
        {"SELECT 'NaN'::float8, 'Infinity'::float8, '-Infinity'::float4", "fnan,finf,f-inf"},
        {"SELECT 12.50::numeric, 'NaN'::numeric", "'12.50','NaN'"},
        {"SELECT sum(x) FROM (VALUES (1::bigint),(2)) t(x)", "'3'"},
        {"SELECT '6f9619ff-8b86-d011-b42d-00cf4fc964ff'::uuid", "'6f9619ff-8b86-d011-b42d-00cf4fc964ff'"},
        {"SELECT '{\"a\":1}'::jsonb, '[1,  2]'::json", "'{\"a\": 1}','[1,  2]'"},
        {"SELECT ARRAY[1,2], ARRAY['a b','c']", "'{1,2}','{\"a b\",c}'"},
        {"SELECT '2024-02-29'::date, 'infinity'::timestamp, '0044-03-15 BC'::date", "'2024-02-29','infinity','0044-03-15 BC'"},
        {"SELECT '12:34:56.789'::time, '2024-02-29 01:02:03'::timestamp", "'12:34:56.789','2024-02-29 01:02:03'"},
        {"SELECT '\\x00ff10'::bytea, ''::bytea, null::bytea", "x00ff10,x,NULL"},
        {"SELECT '', 'h\xc3\xa9', 'x'::char(3)", "'','h\xc3\xa9','x  '"},
        {"SELECT", ""},
        {"SELECT 0.1::float4, 0.1::float8, 1e-300::float8, 123456789.123::float4", "f0.100000,f0.100000,f0.000000,f123456790.000000"},
        {"SELECT 4294967295::oid, (-32768)::int2, (-2147483648)::int4", "i4294967295,i-32768,i-2147483648"},
        {"SELECT true, g, 'x' || g, null::int, '\\xff'::bytea FROM generate_series(1,2) g", "true,i1,'x1',NULL,xff;true,i2,'x2',NULL,xff"},
    };
    // As text the first two times, then prepared and partly binary: nobody must see a difference.
    for (int round = 0; round < 4; ++round)
      for (const auto &[sql, expected] : cases) EXPECT_EQ(co_await all(c, sql), expected) << sql << ", time " << round;
  });
}

TEST_F(PostgreSql, EveryParameterArrivesAsItIs) {
  with([](IConnection &c) -> Task<void> {
    const std::string longer = "alice;admin=true";
    const std::vector<uint8_t> bytes = {0, 255, 39, 92, 0};
    EXPECT_EQ(co_await all(c, "SELECT $1::text", {std::string_view(longer).substr(0, 5)}), "'alice'");
    EXPECT_EQ(co_await all(c, "SELECT $1::text, $2::text", {std::string_view{}, null}), "'',NULL");
    EXPECT_EQ(co_await all(c, "SELECT $1::text", {"'; DROP TABLE x; --"}), "''; DROP TABLE x; --'");
    EXPECT_EQ(co_await all(c, "SELECT $1::bool, $2::bool", {true, false}), "true,false");
    EXPECT_EQ(co_await all(c, "SELECT $1::int8, $2::int8", {std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()}),
              "i-9223372036854775808,i9223372036854775807");
    EXPECT_EQ(co_await all(c, "SELECT $1::bytea, $2::bytea", {BufferView(bytes), BufferView{}}), "x00ff275c00,x");
    EXPECT_EQ(co_await all(c, "SELECT $1::float8, $2::float8", {std::numeric_limits<double>::infinity(), std::nan("")}), "finf,fnan");
    for (const double d : {0.1, 1e300, 5e-324, -1.7976931348623157e308, 3.0}) {
      const Value p[] = {d};
      auto r = co_await c.query("SELECT $1::float8", p);
      const IRow *row = nullptr;
      if (r) row = co_await (*r)->next();
      EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<double>() == d) << d;
    }
    // A text with a zero in it does not exist in PostgreSQL. It must not arrive shortened.
    const Value zero[] = {std::string_view("a\0b", 3)};
    EXPECT_EQ((co_await c.query("SELECT $1::text", zero)).error(), DbError::InvalidArgument);
    EXPECT_EQ((co_await c.query(std::string_view("SELECT 1\0", 9))).error(), DbError::InvalidArgument);
    EXPECT_EQ((co_await c.query("SELECT 1", std::vector<Value>(65536, Value(1)))).error(), DbError::InvalidArgument);
    std::string many = "SELECT 0";
    std::vector<Value> ones;
    for (int i = 1; i <= 1000; ++i) {
      many += "+$" + std::to_string(i) + "::int";
      ones.emplace_back(1);
    }
    EXPECT_EQ(co_await all(c, many, ones), "i1000");
  });
}

TEST_F(PostgreSql, ColumnsHaveNames) {
  with([](IConnection &c) -> Task<void> {
    auto r = co_await c.query("SELECT 1 AS one, 'x' AS \"Two\"");
    const IRow *row = co_await (*r)->next();
    EXPECT_EQ(row->column_name(0), "one");
    EXPECT_EQ(row->column_name(1), "Two");
    EXPECT_EQ(row->column_name(2), "");
    EXPECT_EQ(show(row->get("Two")), "'x'");
    EXPECT_TRUE(row->get("three").is_null());
    EXPECT_TRUE(row->get(uint16_t{9}).is_null());
    EXPECT_EQ(co_await (*r)->next(), nullptr);
    EXPECT_EQ(co_await (*r)->next(), nullptr); // and stays there
    EXPECT_FALSE((*r)->error());
  });
}

TEST_F(PostgreSql, ErrorsHaveACodeAndAText) {
  with([](IConnection &c) -> Task<void> {
    EXPECT_EQ(co_await all(c, "CREATE TEMP TABLE parent(id int PRIMARY KEY, n int NOT NULL CHECK (n > 0))"), "");
    EXPECT_EQ(co_await all(c, "CREATE TEMP TABLE child(p int REFERENCES parent(id))"), "");
    EXPECT_EQ(co_await all(c, "INSERT INTO parent VALUES (1, 1)"), "");
    const std::pair<const char *, DbError> cases[] = {
        {"INSERT INTO parent VALUES (1, 1)", DbError::UniqueViolation},
        {"INSERT INTO parent VALUES (2, null)", DbError::NotNullViolation},
        {"INSERT INTO parent VALUES (2, 0)", DbError::CheckViolation},
        {"INSERT INTO child VALUES (5)", DbError::ForeignKeyViolation},
        {"SELEC 1", DbError::QueryFailed},
        {"SELECT * FROM nowhere", DbError::QueryFailed},
        {"SELECT 1/0", DbError::QueryFailed},
        {"SELECT 1; SELECT 2", DbError::QueryFailed},
    };
    for (int round = 0; round < 3; ++round) // also when they are prepared
      for (const auto &[sql, expected] : cases) {
        auto r = co_await c.query(sql);
        EXPECT_FALSE(r) << sql;
        if (!r) {
          EXPECT_EQ(r.error(), expected) << sql << ": " << r.error().message();
        }
        EXPECT_FALSE(c.error_message().empty());
        EXPECT_EQ(c.state(), ConnectionState::Idle);
      }
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
  });
}

TEST_F(PostgreSql, AnErrorHalfWayIsNoEnd) {
  with([](IConnection &c) -> Task<void> {
    auto r = co_await c.query("SELECT 10/(1000-g) FROM generate_series(1,2000) g");
    EXPECT_TRUE(r) << r.error().message();
    int n = 0;
    while (co_await (*r)->next()) ++n;
    EXPECT_LE(n, 999);
    EXPECT_EQ((*r)->error(), DbError::QueryFailed);
    EXPECT_TRUE(c.error_message().contains("division by zero")) << c.error_message();
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
  });
}

TEST_F(PostgreSql, ManyRowsAndLargeOnes) {
  with([](IConnection &c) -> Task<void> {
    auto r = co_await c.query("SELECT g, repeat('x', g % 100) FROM generate_series(1,100000) g");
    int64_t n = 0;
    while (const IRow *row = co_await (*r)->next()) {
      ++n;
      if (row->get(uint16_t{0}).get<int64_t>() != n || row->get(uint16_t{1}).get<std::string_view>().size() != static_cast<size_t>(n % 100)) break;
    }
    EXPECT_EQ(n, 100000);
    EXPECT_FALSE((*r)->error());
    EXPECT_EQ((*r)->affected_rows(), 100000U);
    // 40 MB in each direction: neither side takes it at once.
    const std::string large(40'000'000, 'z');
    const Value p[] = {large};
    auto s = co_await c.query("SELECT $1::text", p);
    const IRow *row = nullptr;
    if (s) row = co_await (*s)->next();
    EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<std::string_view>() == large);
  });
}

TEST_F(PostgreSql, RowsThatNobodyReads) {
  with([](IConnection &c) -> Task<void> {
    for (int i = 0; i < 4; ++i) {
      auto r = co_await c.query("SELECT g FROM generate_series(1,100000) g");
      EXPECT_NE(co_await (*r)->next(), nullptr);
      if (i % 2 == 0) continue; // dropped
      // They are still open: the new query fails, and they stay.
      EXPECT_EQ((co_await c.query("SELECT 1")).error(), DbError::Busy);
      int n = 1;
      while (co_await (*r)->next()) ++n;
      EXPECT_EQ(n, 100000);
      EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
    }
    // Not so many: they are kept, whether they have come already or not.
    for (int i = 0; i < 20; ++i) {
      auto r = co_await c.query("SELECT g, pg_sleep(CASE WHEN g = 900 THEN 0.01 ELSE 0 END), nullif(g % 3, 0), repeat('x', g % 5) FROM generate_series(1,3000) g");
      const IRow *row = co_await (*r)->next();
      EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
      EXPECT_EQ(show(row->get(uint16_t{0})), "i1");
      int n = 1;
      while (const IRow *next = co_await (*r)->next()) {
        ++n;
        if (show(next->get(uint16_t{0})) != "i" + std::to_string(n) || show(next->get(uint16_t{2})) != (n % 3 == 0 ? "NULL" : "i" + std::to_string(n % 3)) ||
            next->get(uint16_t{3}).get<std::string_view>().size() != static_cast<size_t>(n % 5))
          ADD_FAILURE() << "row " << n;
      }
      EXPECT_EQ(n, 3000);
      EXPECT_FALSE((*r)->error());
    }
    // One row, and nobody asked for the end: that is no obstacle.
    for (int i = 0; i < 50; ++i) {
      auto r = co_await c.query("SELECT 7");
      const IRow *row = co_await (*r)->next();
      EXPECT_EQ(co_await all(c, "SELECT 8"), "i8");
      EXPECT_EQ(show(row->get(uint16_t{0})), "i7"); // and stays valid
      EXPECT_EQ(co_await (*r)->next(), nullptr);
      EXPECT_FALSE((*r)->error());
    }
  });
}

TEST_F(PostgreSql, RowsOutliveTheUseOfTheConnection) {
  with_pool({.min_size = 1, .max_size = 1}, [](IConnectionPool &pool) -> Task<void> {
    std::unique_ptr<IResultSet> few;
    std::unique_ptr<IResultSet> many;
    const IRow *row = nullptr;
    {
      auto c = co_await pool.acquire();
      few = std::move(*co_await (*c)->query("SELECT 'a' UNION ALL SELECT 'b'"));
      row = co_await few->next();
    }
    {
      auto c = co_await pool.acquire();
      many = std::move(*co_await (*c)->query("SELECT generate_series(1,200000)"));
      EXPECT_NE(co_await many->next(), nullptr);
    }
    auto c = co_await pool.acquire();
    EXPECT_EQ(co_await all(**c, "SELECT 1"), "i1");
    EXPECT_EQ(show(row->get(uint16_t{0})), "'a'");
    EXPECT_EQ(show((co_await few->next())->get(uint16_t{0})), "'b'");
    EXPECT_EQ(co_await few->next(), nullptr);
    EXPECT_FALSE(few->error());
    int n = 1; // the pool has not given that connection to anybody else
    while (co_await many->next()) ++n;
    EXPECT_EQ(n, 200000);
    EXPECT_FALSE(many->error());
    EXPECT_EQ(co_await all(**c, "SELECT 2"), "i2");
  });
}

TEST_F(PostgreSql, PreparedStatements) {
  with([](IConnection &c) -> Task<void> {
    auto p = co_await c.prepare("SELECT $1::int + 1");
    EXPECT_TRUE(p);
    for (int i = 0; i < 4; ++i) {
      const Value v[] = {i};
      auto r = co_await (*p)->execute(v);
      EXPECT_EQ((co_await (*r)->next())->get(uint16_t{0}).get<int64_t>(), i + 1);
    }
    EXPECT_EQ((co_await c.prepare("SELEC")).error(), DbError::PrepareStatementFailed);
    EXPECT_EQ(co_await all(c, "CREATE TEMP TABLE t(a int)"), "");
    auto insert = co_await c.prepare("INSERT INTO t SELECT generate_series(1,$1)");
    const Value five[] = {5};
    EXPECT_EQ(*co_await (*insert)->execute_dml(five), 5U);
    // The table changes under statements that are prepared.
    for (int i = 0; i < 3; ++i) EXPECT_EQ(co_await all(c, "SELECT * FROM t WHERE a = 1"), "i1");
    EXPECT_EQ(co_await all(c, "ALTER TABLE t ADD b text DEFAULT 'n'"), "");
    for (int i = 0; i < 3; ++i) EXPECT_EQ(co_await all(c, "SELECT * FROM t WHERE a = 1"), "i1,'n'");
    // Somebody throws them all away.
    EXPECT_EQ(co_await all(c, "DISCARD ALL"), "");
    EXPECT_EQ((co_await (*insert)->execute_dml(five)).error(), DbError::QueryFailed); // the table is gone too
    EXPECT_EQ(co_await all(c, "CREATE TEMP TABLE t(a int)"), "");
    EXPECT_EQ(*co_await (*insert)->execute_dml(five), 5U);
  });
}

TEST_F(PostgreSql, MoreStatementsThanAreKept) {
  with([](IConnection &c) -> Task<void> {
    auto held = co_await c.prepare("SELECT 'held'");
    for (int i = 0; i < 400; ++i)
      for (int k = 0; k < 2; ++k) EXPECT_EQ(co_await all(c, "SELECT " + std::to_string(i)), "i" + std::to_string(i));
    auto r = co_await c.query("SELECT count(*) FROM pg_prepared_statements");
    const int64_t n = (co_await (*r)->next())->get(uint16_t{0}).get<int64_t>();
    EXPECT_LE(n, 128 + 17);
    EXPECT_GE(n, 100);
    r->reset();
    auto h = co_await (*held)->execute();
    EXPECT_EQ(show((co_await (*h)->next())->get(uint16_t{0})), "'held'");
  });
  with([](IConnection &c) -> Task<void> {
    for (int i = 0; i < 5; ++i) EXPECT_EQ(co_await all(c, "SELECT count(*) FROM pg_prepared_statements"), "i0");
  }, "?statement_cache=0");
}

TEST_F(PostgreSql, Transactions) {
  with([](IConnection &c) -> Task<void> {
    EXPECT_EQ(co_await all(c, "CREATE TEMP TABLE t(a int UNIQUE)"), "");
    auto tx = co_await c.begin();
    EXPECT_EQ(c.state(), ConnectionState::Transaction);
    EXPECT_EQ((co_await c.begin()).error(), DbError::Busy);
    EXPECT_EQ(*co_await (*tx)->execute("INSERT INTO t VALUES (1),(2)"), 2U);
    EXPECT_TRUE(co_await (*tx)->savepoint("s"));
    EXPECT_EQ((co_await (*tx)->execute("INSERT INTO t VALUES (1)")).error(), DbError::UniqueViolation);
    EXPECT_EQ((co_await (*tx)->execute("SELECT 1")).error(), DbError::TransactionFailed);
    EXPECT_TRUE(co_await (*tx)->rollback_to("s"));
    EXPECT_EQ((co_await (*tx)->savepoint("a\"; DROP TABLE t; --")).error(), DbError::InvalidArgument);
    EXPECT_TRUE(co_await (*tx)->commit());
    EXPECT_EQ(c.state(), ConnectionState::Idle);
    EXPECT_EQ((co_await (*tx)->commit()).error(), DbError::TransactionFailed);
    EXPECT_EQ((co_await (*tx)->execute("INSERT INTO t VALUES (9)")).error(), DbError::TransactionFailed);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i2");
    // A commit after an error commits nothing, and says so.
    auto bad = co_await c.begin();
    EXPECT_TRUE(co_await (*bad)->execute("INSERT INTO t VALUES (3)"));
    EXPECT_FALSE(co_await (*bad)->execute("INSERT INTO t VALUES (1)"));
    EXPECT_EQ((co_await (*bad)->commit()).error(), DbError::TransactionFailed);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i2");
    // Nobody ends this one.
    {
      auto gone = co_await c.begin(IsolationLevel::Serializable);
      EXPECT_TRUE(co_await (*gone)->execute("INSERT INTO t VALUES (4)"));
    }
    EXPECT_EQ(c.state(), ConnectionState::Idle);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i2");
    {
      auto gone = co_await c.begin();
      auto rows = co_await c.query("SELECT generate_series(1,100000)");
      EXPECT_NE(co_await (*rows)->next(), nullptr);
    }
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM t"), "i2");
    EXPECT_EQ(c.state(), ConnectionState::Idle);
  });
}

TEST_F(PostgreSql, AnAbandonedTransactionDoesNotCostTheConnection) {
  with_pool({.min_size = 1, .max_size = 1}, [](IConnectionPool &pool) -> Task<void> {
    std::string first;
    for (int i = 0; i < 20; ++i) {
      auto c = co_await pool.acquire();
      const std::string pid = co_await all(**c, "SELECT pg_backend_pid()");
      if (first.empty()) first = pid;
      EXPECT_EQ(pid, first);
      if (i == 0) {
        EXPECT_EQ(co_await all(**c, "CREATE TEMP TABLE t(a int)"), "");
      }
      EXPECT_EQ(co_await all(**c, "SELECT count(*) FROM t"), "i0");
      EXPECT_EQ((*c)->state(), ConnectionState::Idle);
      auto tx = co_await (*c)->begin();
      EXPECT_TRUE(co_await (*tx)->execute("INSERT INTO t VALUES (1)"));
    }
  });
}

TEST_F(PostgreSql, ConflictsAreRetried) {
  with_pool({.min_size = 2, .max_size = 8}, [this](IConnectionPool &pool) -> Task<void> {
    auto c = co_await pool.acquire();
    EXPECT_EQ(co_await all(**c, "DROP TABLE IF EXISTS qdb_counter"), "");
    EXPECT_EQ(co_await all(**c, "CREATE TABLE qdb_counter AS SELECT 0 AS n"), "");
    constexpr int kWorkers = 6;
    std::atomic<int> left{kWorkers};
    for (int w = 0; w < kWorkers; ++w)
      loop.dispatcher.spawn([](IConnectionPool &pl, std::atomic<int> &lf) -> Task<void> {
        static const auto work = [](IConnectionPool &p, std::atomic<int> &l) -> Task<void> {
          auto mine = co_await p.acquire();
          EXPECT_TRUE(mine);
          for (int i = 0; mine && i < 20; ++i) {
            auto r = co_await with_transaction(**mine, [](ITransaction &tx) -> Task<Result<void>> {
              auto u = co_await tx.execute("UPDATE qdb_counter SET n = n + 1");
              if (!u) co_return std::unexpected(u.error());
              co_return Result<void>{};
            }, IsolationLevel::Serializable, 1000);
            EXPECT_TRUE(r) << r.error().message();
          }
          --l;
        };
        co_await work(pl, lf);
      }(pool, left));
    while (left > 0) co_await sleep(5);
    EXPECT_EQ(co_await all(**c, "SELECT n FROM qdb_counter"), "i" + std::to_string(kWorkers * 20));
    EXPECT_EQ(co_await all(**c, "DROP TABLE qdb_counter"), "");
  });
}

TEST_F(PostgreSql, TheTimeIsLimited) {
  with_pool({.min_size = 1, .max_size = 2, .query_timeout_ms = 200}, [](IConnectionPool &pool) -> Task<void> {
    auto c = co_await pool.acquire();
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ((co_await (*c)->query("SELECT pg_sleep(30)")).error(), DbError::StatementTimeout);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
    EXPECT_EQ(co_await all(**c, "SELECT 1"), "i1"); // the server ended it: the connection is as good as before
    // The server does not keep to it: we do.
    EXPECT_EQ(co_await all(**c, "SET statement_timeout = 0"), "");
    EXPECT_EQ((co_await (*c)->query("SELECT pg_sleep(30)")).error(), DbError::StatementTimeout);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 5s);
    EXPECT_EQ((*c)->state(), ConnectionState::Closed);
    EXPECT_EQ((co_await (*c)->query("SELECT 1")).error(), DbError::ConnectionLost);
    c->reset();
    auto d = co_await pool.acquire();
    EXPECT_EQ(co_await all(**d, "SELECT 1"), "i1");
  });
}

TEST_F(PostgreSql, TheServerGoesAway) {
  with_pool({.min_size = 2, .max_size = 2, .check_after_ms = 0}, [](IConnectionPool &pool) -> Task<void> {
    auto a = co_await pool.acquire();
    auto b = co_await pool.acquire();
    const auto kill = [&]() -> Task<std::string> {
      auto r = co_await (*a)->query("SELECT pg_backend_pid()");
      const int64_t pid = (co_await (*r)->next())->get(uint16_t{0}).template get<int64_t>();
      r->reset();
      co_return co_await all(**b, "SELECT pg_terminate_backend($1::int)", {pid});
    };
    EXPECT_EQ(co_await kill(), "true");
    co_await sleep(50);
    EXPECT_EQ((co_await (*a)->query("SELECT 1")).error(), DbError::ConnectionLost);
    EXPECT_EQ((*a)->state(), ConnectionState::Closed);
    EXPECT_FALSE((*a)->error_message().empty());
    a->reset();
    a = co_await pool.acquire();
    EXPECT_TRUE(a);
    EXPECT_EQ(co_await all(**a, "SELECT 1"), "i1");
    // One that is idle in the pool is noticed with a ping.
    EXPECT_EQ(co_await kill(), "true");
    a->reset();
    co_await sleep(50);
    a = co_await pool.acquire();
    EXPECT_TRUE(a);
    EXPECT_EQ(co_await all(**a, "SELECT 1"), "i1");
    // While it works on a query, or on its rows.
    std::atomic<bool> over{false};
    static const auto victim = [](IConnection &c, std::atomic<bool> &o) -> Task<void> {
      EXPECT_EQ((co_await c.query("SELECT pg_sleep(20) AS victim")).error(), DbError::ConnectionLost);
      o = true;
    };
    auto t = victim(**a, over);
    t.start();
    co_await sleep(50);
    EXPECT_EQ(co_await all(**b, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE '%AS victim' AND pid <> pg_backend_pid()"), "true");
    for (int i = 0; i < 500 && !over; ++i) co_await sleep(10);
    EXPECT_TRUE(over);
  });
}

// A coroutine may be destroyed while it waits. The connection must not give its answer to the next.
TEST_F(PostgreSql, GivingUpAQuery) {
  with_pool({.min_size = 1, .max_size = 1}, [](IConnectionPool &pool) -> Task<void> {
    for (int i = 0; i < 4; ++i) {
      auto c = co_await pool.acquire();
      EXPECT_TRUE(c);
      static const auto slow = [](IConnection &q) -> Task<void> { (void)co_await q.query("SELECT pg_sleep(0.05), 'late'"); };
      {
        auto t = slow(**c);
        t.start();
        co_await sleep(1 + i);
      }
      EXPECT_EQ((*c)->state(), ConnectionState::Active);
      if (i % 2 == 0) {
        EXPECT_EQ(co_await all(**c, "SELECT 'mine'"), "'mine'");
      }
    }
  });
}

TEST_F(PostgreSql, OneThingAtATime) {
  with([](IConnection &c) -> Task<void> {
    static const auto slow = [](IConnection &q) -> Task<void> { EXPECT_EQ(co_await all(q, "SELECT 5 FROM pg_sleep(0.1)"), "i5"); };
    auto t = slow(c);
    t.start();
    EXPECT_EQ((co_await c.query("SELECT 1")).error(), DbError::Busy);
    EXPECT_EQ((co_await c.begin()).error(), DbError::Busy);
    EXPECT_EQ((co_await c.prepare("SELECT 1")).error(), DbError::Busy);
    EXPECT_FALSE(co_await c.ping());
    co_await sleep(300);
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
    EXPECT_TRUE(co_await c.ping());
    // What has no way back: the connection is closed, not confused.
    EXPECT_EQ((co_await c.query("COPY (SELECT 1) TO STDOUT")).error(), DbError::QueryFailed);
    EXPECT_EQ(c.state(), ConnectionState::Closed);
  });
}

TEST_F(PostgreSql, ConnectionsThatCannotBe) {
  loop.run([&]() -> Task<void> {
    const PoolConfig quick{.min_size = 1, .max_size = 1, .connect_timeout_ms = 500};
    EXPECT_EQ((co_await driver->pool("mysql://x", quick)).error(), DbError::InvalidArgument);
    EXPECT_EQ((co_await driver->pool("postgresql://h/d?no_such_option=1", quick)).error(), DbError::InvalidArgument);
    EXPECT_EQ((co_await driver->pool(dsn + "?statement_cache=x", quick)).error(), DbError::InvalidArgument);
    EXPECT_EQ((co_await driver->pool("postgresql://127.0.0.1:1/d", quick)).error(), DbError::ConnectionFailed);
    EXPECT_FALSE(last_connect_error().empty());
    EXPECT_EQ((co_await driver->pool("postgresql://no-such-host.invalid/d", quick)).error(), DbError::ConnectionFailed);
    // Somebody who takes the connection and says nothing.
    const int silent = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(::bind(silent, reinterpret_cast<sockaddr *>(&a), sizeof(a)), 0);
    EXPECT_EQ(::listen(silent, 8), 0);
    socklen_t size = sizeof(a);
    (void)::getsockname(silent, reinterpret_cast<sockaddr *>(&a), &size);
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ((co_await driver->pool("postgresql://u:p@127.0.0.1:" + std::to_string(ntohs(a.sin_port)) + "/d", quick)).error(),
              DbError::ConnectionFailed);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 3s);
    ::close(silent);
    // The second host answers.
    const auto at = dsn.find('@');
    auto two = co_await driver->pool(dsn.substr(0, at + 1) + "127.0.0.1:1," + dsn.substr(at + 1), {.min_size = 1, .max_size = 1});
    EXPECT_TRUE(two) << last_connect_error();
    std::string wrong = dsn;
    wrong.replace(wrong.find(":test@"), 6, ":wrong@");
    EXPECT_EQ((co_await driver->pool(wrong, quick)).error(), DbError::AuthenticationFailed) << last_connect_error();
  });
}

TEST_F(PostgreSql, Tls) {
  const char *ca = std::getenv("QBUEM_TEST_CA");
  ASSERT_NE(ca, nullptr);
  const std::string verified = std::string("?sslmode=verify-full&sslrootcert=") + ca;
  with([](IConnection &c) -> Task<void> {
    EXPECT_EQ(co_await all(c, "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"), "true");
    const std::string large(5'000'000, 'z');
    const Value p[] = {large};
    for (int i = 0; i < 3; ++i) {
      auto s = co_await c.query("SELECT $1::text", p);
      const IRow *row = nullptr;
      if (s) row = co_await (*s)->next();
      EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<std::string_view>() == large);
    }
    int n = 0;
    auto r = co_await c.query("SELECT generate_series(1,50000)");
    if (r)
      while (co_await (*r)->next()) ++n;
    EXPECT_EQ(n, 50000);
    // Rows that nobody reads may be in the memory of OpenSSL, where the reactor does not see them.
    for (int i = 0; i < 20; ++i) {
      auto some = co_await c.query("SELECT generate_series(1,500)");
      EXPECT_NE(co_await (*some)->next(), nullptr);
      EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
    }
  }, verified);
  loop.run([&]() -> Task<void> { // the certificate is not from one of the authorities of this system
    EXPECT_FALSE(co_await driver->pool(dsn + "?sslmode=verify-full&sslrootcert=/dev/null", {.min_size = 1}));
  });
}

// A connection that is idle goes from thread to thread.
TEST_F(PostgreSql, ManyThreads) {
  Loop many(4);
  std::unique_ptr<IConnectionPool> pool;
  many.run([&]() -> Task<void> {
    auto p = co_await driver->pool(dsn, {.min_size = 2, .max_size = 6});
    EXPECT_TRUE(p) << last_connect_error();
    if (p) pool = std::move(*p);
  });
  ASSERT_NE(pool, nullptr);
  std::atomic<int> left{32};
  static const auto work = [](IConnectionPool &p, std::atomic<int> &l, int id) -> Task<void> {
    for (int i = 0; i < 100; ++i) {
      auto c = co_await p.acquire();
      EXPECT_TRUE(c);
      if (!c) break;
      const int64_t n = id * 1000 + i;
      EXPECT_EQ(co_await all(**c, "SELECT $1::int8", {n}), "i" + std::to_string(n));
      if (i % 10 == 0) {
        auto tx = co_await (*c)->begin(); // and nobody ends it
        EXPECT_TRUE(tx);
      }
    }
    --l;
  };
  for (int i = 0; i < 32; ++i) many.dispatcher.spawn(work(*pool, left, i));
  for (int i = 0; i < 6000 && left > 0; ++i) std::this_thread::sleep_for(10ms);
  EXPECT_EQ(left, 0);
  EXPECT_LE(pool->active_count() + pool->idle_count(), 6U);
  many.run([&]() -> Task<void> { co_await pool->drain(); });
}

TEST_F(PostgreSql, OldBytes) {
  with([](IConnection &c) -> Task<void> {
    EXPECT_EQ(co_await all(c, "SET bytea_output = escape"), "");
    for (int i = 0; i < 3; ++i) EXPECT_EQ(co_await all(c, "SELECT '\\x00ff5c5c41275c'::bytea, 'abc'::bytea, ''::bytea"), "x00ff5c5c41275c,x616263,x");
  });
}

TEST_F(PostgreSql, WaysToLogIn) {
  loop.run([&]() -> Task<void> {
    const PoolConfig one{.min_size = 1, .max_size = 2, .connect_timeout_ms = 20'000};
    auto admin = co_await driver->pool(dsn, one);
    EXPECT_TRUE(admin) << last_connect_error();
    if (!admin) co_return;
    auto a = co_await (*admin)->acquire();
    const auto as = [&](std::string who, std::string options = {}) -> Task<std::string> {
      std::string d = dsn;
      d.replace(d.find("postgres:test@"), 14, who + "@");
      auto pool = co_await driver->pool(d + options, one);
      if (!pool) co_return pool.error().message() + ": " + std::string(last_connect_error());
      auto c = co_await (*pool)->acquire();
      auto more = co_await (*pool)->acquire(); // the second time the salted password is known
      EXPECT_TRUE(more);
      co_return co_await all(**c, "SELECT current_user, current_setting('application_name')");
    };
    for (const char *sql : {"DROP ROLE IF EXISTS qdb_a", "DROP ROLE IF EXISTS qdb_b", "CREATE ROLE qdb_a LOGIN PASSWORD '비밀 ,=번호'", "SET scram_iterations = 20000",
                            "CREATE ROLE qdb_b LOGIN PASSWORD 'b'"})
      EXPECT_EQ(co_await all(**a, sql), "") << (*a)->error_message();
    EXPECT_EQ(co_await as("qdb_a:비밀 ,=번호"), "'qdb_a','qbuem-db'");
    EXPECT_EQ(co_await as("qdb_a:%EB%B9%84%EB%B0%80%20%2C%3D%EB%B2%88%ED%98%B8", "?application_name=me"), "'qdb_a','me'");
    EXPECT_EQ(co_await as("qdb_b:b", "?options=-c%20work_mem%3D1MB"), "'qdb_b','qbuem-db'");
    EXPECT_TRUE((co_await as("qdb_b:c")).contains("password authentication failed"));
    EXPECT_TRUE((co_await as("qdb_none:c")).contains("password authentication failed"));
    EXPECT_EQ(co_await as("", "?user=qdb_b&password=b"), "'qdb_b','qbuem-db'");
    EXPECT_EQ(co_await as("qdb_b:b", "?target_session_attrs=read-write"), "'qdb_b','qbuem-db'");
    EXPECT_TRUE((co_await as("qdb_b:b", "?target_session_attrs=standby")).contains("target_session_attrs"));
    EXPECT_TRUE((co_await as("qdb_b:b", "?dbname=nowhere")).contains("does not exist"));
    for (const char *sql : {"DROP ROLE qdb_a", "DROP ROLE qdb_b"}) EXPECT_EQ(co_await all(**a, sql), "");
  });
}

// ── Without a server ─────────────────────────────────────────────────────────────────────────────

TEST(Md5, Vectors) {
  EXPECT_EQ(db::detail::md5(""), "d41d8cd98f00b204e9800998ecf8427e");
  EXPECT_EQ(db::detail::md5("abc"), "900150983cd24fb0d6963f7d28e17f72");
  EXPECT_EQ(db::detail::md5(std::string(55, 'a')), "ef1772b6dff9a122358552954ad0df65");
  EXPECT_EQ(db::detail::md5(std::string(56, 'a')), "3b0c8ac703f828b04c6c197006d17218");
  EXPECT_EQ(db::detail::md5(std::string(64, 'a')), "014842d480b571495a4a0363793f7367");
  EXPECT_EQ(db::detail::md5(std::string(1000, 'a')), "cabe45dcc9ae5b66ba86600cca6b8ba8");
}

std::string message(char type, std::string_view payload) {
  std::string s;
  pg::Message(s, type).raw(payload);
  return s;
}

TEST(PgWire, WhatComesAfterTheEnd) {
  using namespace std::string_literals;
  const std::string row = message('D', "\0\1\0\0\0\1x"s);
  const std::string end = message('C', "SELECT 1\0"s) + message('Z', "T");
  const std::string wire = row + end + message('A', "\0\0\0\1c\0p\0"s) + "N\0\0"s; // and a part of a notice
  pg::Answer a;
  a.expect(false);
  EXPECT_FALSE(a.has_all());
  const auto room = a.in.room();
  std::memcpy(room.data(), wire.data(), wire.size());
  a.in.received(wire.size(), false);
  EXPECT_EQ(a.next(), pg::Got::Row);
  a.back();
  EXPECT_TRUE(a.has_all());
  auto own = a.split();
  ASSERT_TRUE(own);
  EXPECT_EQ(a.status, 'T');
  EXPECT_TRUE(a.is_over());
  EXPECT_EQ(own->next(), pg::Got::Row);
  EXPECT_EQ(own->next(), pg::Got::Done);
  EXPECT_EQ(own->tag, "SELECT 1");
  EXPECT_EQ(own->next(), pg::Got::Ready);
  EXPECT_TRUE(own->in.unread().empty());
  EXPECT_EQ(a.in.unread(), message('A', "\0\0\0\1c\0p\0"s) + "N\0\0"s);
  // The next answer goes on where that was cut.
  a.expect(true);
  const std::string rest = "\0\5\0"s + message('1', "") + message('2', "") + message('C', "BEGIN\0"s) + row + end;
  const auto more = a.in.room();
  std::memcpy(more.data(), rest.data(), rest.size());
  a.in.received(rest.size(), false);
  EXPECT_EQ(a.next(), pg::Got::Row);
  EXPECT_EQ(a.payload.back(), 'x');
}

TEST(PgLiar, NothingWorseThanAnError) {
  using namespace std::string_literals;
  const std::string ok = message('R', "\0\0\0\0"s);
  const std::string in = ok + message('S', "server_version\0liar\0"s) + message('K', "12345678") + message('Z', "I");
  const std::string columns = message('T', "\0\1a\0\0\0\0\0\0\0\0\0\0\x17\0\4\xff\xff\xff\xff\0\0"s);
  const std::string end = message('C', "SELECT 1\0"s) + message('Z', "I");
  const std::string bound = message('1', "") + message('2', "");
  const std::string sasl = message('R', "\0\0\0\x0aSCRAM-SHA-256\0\0"s);
  const auto error = [](const char *severity, const char *code, const char *text) {
    return message('E', "S"s + severity + "\0V"s + severity + "\0C"s + code + "\0M"s + text + "\0\0"s);
  };
  struct Case {
    std::vector<std::string> answers;
    std::error_code expected;
    const char *why;
    ConnectionState state = ConnectionState::Closed;
    const char *options = "";
  };
  const Case cases[] = {
      {{"HTTP/1.1 400 Bad Request\r\n\r\n"}, DbError::ConnectionFailed, "another protocol"},
      {{"\x0a" "8.0\0\1\0\0"s}, DbError::ConnectionFailed, "MySQL"},
      {{error("FATAL", "53300", "sorry, too many clients already")}, DbError::ConnectionFailed, "full"},
      {{error("FATAL", "28P01", "password authentication failed")}, DbError::AuthenticationFailed, "a wrong password"},
      {{message('E', "Sno end")}, DbError::ConnectionFailed, "half an error"},
      {{message('R', "\0\0\0\7"s)}, DbError::AuthenticationFailed, "Kerberos"},
      {{message('R', "\0\0\0\5abc"s)}, DbError::ConnectionFailed, "half a salt"},
      {{message('R', ""s)}, DbError::ConnectionFailed, "an empty request"},
      {{message('R', "\0\0\0\x0aSCRAM-SHA-1\0\0"s)}, DbError::AuthenticationFailed, "nothing we know"},
      {{message('R', "\0\0\0\x0br=x,s=c2FsdA==,i=1"s)}, DbError::AuthenticationFailed, "a challenge before the beginning"},
      {{sasl, message('R', "\0\0\0\x0br=x,s=c2FsdA==,i=1"s)}, DbError::AuthenticationFailed, "somebody else's nonce"},
      {{sasl, message('R', "\0\0\0\x0b"s)}, DbError::AuthenticationFailed, "no challenge"},
      {{sasl, message('R', "\0\0\0\x0cv=AAAA"s)}, DbError::AuthenticationFailed, "a proof before the challenge"},
      {{sasl, in}, DbError::AuthenticationFailed, "lets us in and has proven nothing"},
      {{message('Z', "I")}, DbError::ConnectionFailed, "ready without a word"},
      {{in}, DbError::ConnectionFailed, "wants what the server has not", ConnectionState::Closed, "?target_session_attrs=standby"},
      {{"N"}, DbError::ConnectionFailed, "no TLS", ConnectionState::Closed, "?sslmode=require"},
      {{"S\x15\3\3\0\2\2\x28"s}, DbError::ConnectionFailed, "TLS that fails", ConnectionState::Closed, "?sslmode=require"},
      {{"X"}, DbError::ConnectionFailed, "neither", ConnectionState::Closed, "?sslmode=require"},
      // From here on the connection works, and the query does not.
      {{in, message('?', "")}, DbError::ConnectionLost, "an unknown message"},
      {{in, "D\xff\xff\xff\xff"}, DbError::ConnectionLost, "a length that cannot be"},
      {{in, "D\0\0\0\3"s}, DbError::ConnectionLost, "a length that is too short"},
      {{in, "D\x3f\0\0\0abc"s}, DbError::ConnectionLost, "a gigabyte that never comes"},
      {{in, bound + message('D', "\0\0"s) + end}, DbError::ConnectionLost, "a row without columns"},
      {{in, bound + message('T', "\0\2a\0"s) + end}, DbError::ConnectionLost, "half a column"},
      {{in, bound + columns + message('D', "\0\2\0\0\0\1x\0\0\0\1y"s) + end}, DbError::ConnectionLost, "a row that is too long"},
      {{in, bound + columns + message('D', "\0\1\0\0\0\7x"s) + end}, DbError::ConnectionLost, "a row that is too short"},
      {{in, bound + columns + message('D', "\0\1\0\0\0\1x"s)}, DbError::ConnectionLost, "no end"},
      {{in, bound + columns + end.substr(0, 9)}, DbError::ConnectionLost, "no end of the tag"},
      {{in, bound + message('C', "")}, DbError::ConnectionLost, "no tag"},
      {{in, message('Z', "")}, DbError::ConnectionLost, "no status"},
      {{in, bound + message('G', "\0\0\0"s)}, DbError::QueryFailed, "COPY"},
      {{in, error("FATAL", "57P01", "terminating connection due to administrator command")}, DbError::ConnectionLost, "shut down"},
      {{in, error("ERROR", "XX000", "x") + message('Z', "I")}, DbError::QueryFailed, "an error", ConnectionState::Idle},
      {{in, bound + message('n', "") + message('C', "SELECT 18446744073709551616\0"s) + message('Z', "I")}, {}, "a count that is none", ConnectionState::Idle},
  };
  Loop loop;
  const auto driver = make_postgresql_driver();
  for (const Case &c : cases) {
    Liar liar(c.answers, true);
    loop.run([&]() -> Task<void> {
      const PoolConfig one{.min_size = 1, .max_size = 1, .connect_timeout_ms = 3000, .query_timeout_ms = 0};
      auto pool = co_await driver->pool("postgresql://u:p@127.0.0.1:" + std::to_string(liar.port) + "/d" + c.options, one);
      std::error_code e = pool ? std::error_code{} : pool.error();
      if (pool) {
        auto conn = co_await (*pool)->acquire();
        auto r = co_await (*conn)->query("SELECT 1");
        e = r ? std::error_code{} : r.error();
        if (r) {
          while (co_await (*r)->next()) {}
          e = (*r)->error();
        }
        EXPECT_EQ((*conn)->state(), c.state) << c.why;
      }
      EXPECT_EQ(e, c.expected) << c.why << ": " << e.message() << ": " << last_connect_error();
    });
  }
}

// Servers that keep passwords in old ways. What goes over the wire is known.
TEST(PgLiar, OldPasswords) {
  using namespace std::string_literals;
  const std::string in = message('R', "\0\0\0\0"s) + message('Z', "I");
  Loop loop;
  const auto driver = make_postgresql_driver();
  for (const auto &[ask, answer] : {std::pair(message('R', "\0\0\0\5\1\2\3\4"s), "md5facdc455923b0a58efea84a6d9ee0e76\0"s), std::pair(message('R', "\0\0\0\3"s), "p\0"s)}) {
    Liar liar({ask, in}, true);
    loop.run([&]() -> Task<void> {
      EXPECT_TRUE(co_await driver->pool("postgresql://u:p@127.0.0.1:" + std::to_string(liar.port) + "/d", {.min_size = 1, .max_size = 1, .query_timeout_ms = 0})) << last_connect_error();
    });
    EXPECT_TRUE(liar.heard().starts_with(message('p', answer)));
  }
}

// Nobody knows who that is before the login: it may not cost much memory, nor more time than there is.
TEST(PgLiar, NeverComesToAnEnd) {
  using namespace std::string_literals;
  struct Case {
    std::string first, again;
  };
  std::string many;
  for (int i = 0; i < 3000; ++i) many += message('S', "a\0b\0"s);
  const std::vector<Case> cases = {{"E\x3f\xff\xff\xff"s, std::string(65536, 'x')}, {message('R', "\0\0\0\0"s), many}, {{}, many}};
  for (const Case &c : cases) {
    Liar liar({c.first}, true, c.again);
    Loop loop;
    const auto begun = std::chrono::steady_clock::now();
    loop.run([&]() -> Task<void> {
      auto pool = co_await make_postgresql_driver()->pool("postgresql://u:p@127.0.0.1:" + std::to_string(liar.port) + "/d", {.min_size = 1, .max_size = 1, .connect_timeout_ms = 300});
      EXPECT_FALSE(pool);
      EXPECT_TRUE(!c.first.starts_with('E') || last_connect_error().contains("closed")) << last_connect_error();
    });
    EXPECT_LT(std::chrono::steady_clock::now() - begun, 10s);
  }
}

TEST_F(PostgreSql, OthersHaveTheirTurnWhileRowsAreRead) {
  with_pool({.min_size = 1, .max_size = 1}, [](IConnectionPool &pool) -> Task<void> {
    auto c = co_await pool.acquire();
    EXPECT_GT(co_await turns_of_others(**c, "SELECT i, 'text ' || i FROM generate_series(1, 500000) i", 500'000), 20);
  });
}

} // namespace
