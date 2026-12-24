#include <qbuem/db/connection_pool.hpp>
#include <qbuem/db/postgresql_driver.hpp>
#include <qbuem/db/transaction.hpp>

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
    };
    for (const auto &[sql, expected] : cases) EXPECT_EQ(co_await all(c, sql), expected) << sql;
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
      const IRow *row = r ? co_await (*r)->next() : nullptr;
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
    const IRow *row = s ? co_await (*s)->next() : nullptr;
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

// A connection that is idle goes from thread to thread.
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
      const IRow *row = s ? co_await (*s)->next() : nullptr;
      EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<std::string_view>() == large);
    }
    int n = 0;
    auto r = co_await c.query("SELECT generate_series(1,50000)");
    while (r && co_await (*r)->next()) ++n;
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

} // namespace
