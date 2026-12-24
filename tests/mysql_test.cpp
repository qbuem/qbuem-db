#include "../src/detail/mysql_wire.hpp"
#include "../src/detail/placeholders.hpp"
#include "../src/detail/sha1.hpp"

#include <qbuem/db/mysql_driver.hpp>
#include <qbuem/db/transaction.hpp>

#include "on_reactor.hpp"

#include <cmath>
#include <limits>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace dbtest;

namespace {

// ── Without a server ─────────────────────────────────────────────────────────────────────────────

std::string rewritten(std::string_view sql, bool backslash = true) {
  db::detail::Placeholders p;
  if (!db::detail::Placeholders::rewrite(sql, backslash, p)) return "wrong";
  std::string s = p.sql + " |";
  for (const auto i : p.order) s += ' ' + std::to_string(i);
  return s;
}
TEST(Placeholders, KeepTheirOrder) {
  EXPECT_EQ(rewritten("a = $1 AND b = $2"), "a = ? AND b = ? | 0 1");
  EXPECT_EQ(rewritten("$2, $1, $2, $12"), "?, ?, ?, ? | 1 0 1 11");
  EXPECT_EQ(rewritten("a = ? AND b = ?"), "a = ? AND b = ? |");
  EXPECT_EQ(rewritten("'$1' \"$1\" `$1` $1"), "'$1' \"$1\" `$1` ? | 0");
  EXPECT_EQ(rewritten("'it''s $1' $1"), "'it''s $1' ? | 0");
  EXPECT_EQ(rewritten(R"('it\'s $1' $1)"), R"('it\'s $1' ? | 0)");
  EXPECT_EQ(rewritten(R"('\' $1 '$2')", false), R"('\' ? '$2' | 0)");
  EXPECT_EQ(rewritten("a -- $1\n$1 # $2\n /* $3 */ $2"), "a -- $1\n? # $2\n /* $3 */ ? | 0 1");
  EXPECT_EQ(rewritten("col$1 = $1, $x, $"), "col$1 = ?, $x, $ | 0");
  EXPECT_EQ(rewritten("\xc3\xa9$1 = $1"), "\xc3\xa9$1 = ? | 0");
  for (const char *s : {"$0", "$65536", "$99999999999999999999", "$1 ?"}) EXPECT_EQ(rewritten(s), "wrong") << s;
  for (const char *s : {"'$1", "/* $1", "-- $1", "'$1\\"}) EXPECT_EQ(rewritten(s), std::string(s) + " |") << s;
}

TEST(Sha1, Vectors) {
  const auto hex = [](std::string_view s) {
    std::string h;
    for (const uint8_t b : db::detail::sha1(s)) (h += "0123456789abcdef"[b >> 4U]) += "0123456789abcdef"[b & 15U];
    return h;
  };
  EXPECT_EQ(hex(""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
  EXPECT_EQ(hex("abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
  EXPECT_EQ(hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"), "84983e441c3bd26ebaae4aa1f95129e5e54670f1");
  EXPECT_EQ(hex(std::string(1'000'000, 'a')), "34aa973cd4c4daa4f61eeb2bdbad27316534016f");
}

// A payload of 16 MB and more comes in parts, whose borders may be anywhere in what is read.
TEST(MySqlWire, PayloadsInParts) {
  for (const size_t size : {size_t{0}, size_t{1}, mysql::kMaxPart - 1, mysql::kMaxPart, mysql::kMaxPart + 1, 2 * mysql::kMaxPart, 2 * mysql::kMaxPart + 5}) {
    std::string wire;
    std::string payload;
    for (int i = 0; payload.size() < size; ++i) payload += std::to_string(i) + std::string(4099, static_cast<char>(i));
    payload.resize(size);
    size_t at = mysql::begin_packet(wire);
    wire += payload;
    const uint8_t next = mysql::end_packet(wire, at);
    at = mysql::begin_packet(wire);
    wire += "next";
    (void)mysql::end_packet(wire, at, next);
    mysql::Inbox in;
    std::string_view got;
    std::vector<std::string> all;
    for (size_t sent = 0; sent < wire.size();) {
      const auto room = in.room();
      const size_t n = std::min({room.size(), wire.size() - sent, size_t{1'000'003}});
      std::memcpy(room.data(), wire.data() + sent, n);
      sent += n;
      in.received(n, n == room.size());
      while (in.has_next()) {
        ASSERT_EQ(in.next(got), mysql::Inbox::Got::Packet);
        all.emplace_back(got);
      }
    }
    ASSERT_EQ(all.size(), 2U);
    EXPECT_TRUE(all[0] == payload) << size;
    EXPECT_EQ(all[1], "next");
  }
}

// ── With each of the servers ─────────────────────────────────────────────────────────────────────

class MySql : public testing::TestWithParam<const char *> {
protected:
  Loop loop;
  std::unique_ptr<IDBDriver> driver = make_mysql_driver();
  std::string dsn = server(GetParam());
  bool is_maria = std::string_view(GetParam()).ends_with("MARIADB");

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
INSTANTIATE_TEST_SUITE_P(Servers, MySql, testing::Values("QBUEM_TEST_MYSQL", "QBUEM_TEST_MARIADB"),
                         [](const auto &i) { return std::string(std::string_view(i.param).ends_with("MARIADB") ? "MariaDB" : "MySQL"); });

/// The same through a prepared statement, which has another protocol.
Task<std::string> prepared(IConnection &c, std::string sql) {
  auto p = co_await c.prepare(sql);
  if (!p) co_return "prepare: " + p.error().message() + ": " + std::string(c.error_message());
  auto r = co_await (*p)->execute();
  if (!r) co_return "error: " + r.error().message();
  std::string s;
  while (const IRow *row = co_await (*r)->next()) {
    if (!s.empty()) s += ';';
    for (uint16_t i = 0; i < row->column_count(); ++i) (s += i > 0 ? "," : "") += show(row->get(i));
  }
  if ((*r)->error()) s += " error: " + (*r)->error().message();
  co_return s;
}

TEST_P(MySql, EveryTypeIsWhatItIsInBothProtocols) {
  with([](IConnection &c) -> Task<void> {
    EXPECT_EQ(co_await all(c, "CREATE TEMPORARY TABLE t(ti TINYINT, tu TINYINT UNSIGNED, b BOOLEAN, si SMALLINT, su SMALLINT UNSIGNED, mi MEDIUMINT, "
                              "mu MEDIUMINT UNSIGNED, i INT, iu INT UNSIGNED, bi BIGINT, bu BIGINT UNSIGNED, z INT(5) ZEROFILL, f FLOAT, d DOUBLE, "
                              "n DECIMAL(30,10), y YEAR, bt BIT(10), b64 BIT(64), da DATE, dt DATETIME, d6 DATETIME(6), d3 TIMESTAMP(3) NULL, "
                              "tm TIME, t6 TIME(2), ch CHAR(5), vc VARCHAR(50), tx TEXT, en ENUM('a','b'), se SET('x','y','z'), js JSON, "
                              "bin BINARY(3), vb VARBINARY(10), bl BLOB)"), "");
    EXPECT_EQ(co_await all(c, "INSERT INTO t VALUES(-128,255,true,-32768,65535,-8388608,16777215,-2147483648,4294967295,-9223372036854775808,"
                              "18446744073709551615,42,1.5,-0.1,12345678901234567890.0123456789,2024,b'1000000001',b'11','2024-02-29',"
                              "'2024-02-29 01:02:03','2024-02-29 01:02:03.000456','2024-02-29 01:02:03.5','-838:59:59','12:00:00.25','ab ','h\xc3\xa9',"
                              "'text','b','x,z','[1, 2]','a','\\0\\'z',x'00ff')"), "");
    EXPECT_EQ(co_await all(c, "INSERT INTO t VALUES(1,1,false,1,1,1,1,1,1,9223372036854775807,9223372036854775807,1,-0.25,1e300,-0.5,0,b'0',b'0',"
                              "'1000-01-01','1000-01-01 00:00:00','9999-12-31 23:59:59.999999',null,'00:00:00','-00:00:00.01','','','','a','','{}','','','')"), "");
    EXPECT_EQ(co_await all(c, "INSERT INTO t(ti) VALUES (null)"), "");
    std::string nulls = "NULL";
    for (int i = 1; i < 33; ++i) nulls += ",NULL";
    const std::string expected =
        "i-128,i255,i1,i-32768,i65535,i-8388608,i16777215,i-2147483648,i4294967295,i-9223372036854775808,'18446744073709551615',i42,f1.500000,"
        "f-0.100000,'12345678901234567890.0123456789',i2024,i513,i3,'2024-02-29','2024-02-29 01:02:03','2024-02-29 01:02:03.000456',"
        "'2024-02-29 01:02:03.500','-838:59:59','12:00:00.25','ab','h\xc3\xa9','text','b','x,z','[1, 2]',x610000,x00277a,x00ff;"
        "i1,i1,i0,i1,i1,i1,i1,i1,i1,i9223372036854775807,i9223372036854775807,i1,f-0.250000," + std::string("f") + std::to_string(1e300) +
        ",'-0.5000000000',i0,i0,i0,'1000-01-01','1000-01-01 00:00:00','9999-12-31 23:59:59.999999',NULL,'00:00:00','-00:00:00.01','','','','a','','{}',"
        "x000000,x,x;" + nulls;
    EXPECT_EQ(co_await all(c, "SELECT * FROM t"), expected);
    EXPECT_EQ(co_await prepared(c, "SELECT * FROM t"), expected);
    for (const char *sql : {"SELECT 1, 'x', null, 1.50, 1e0, true", "SELECT 0.1e0 + 0.2e0", "SELECT cast('10:11:12' AS TIME), cast('2024-01-02' AS DATE)",
                            "SELECT 1 WHERE false", "SELECT count(*), sum(1), avg(2) FROM t", "SHOW TABLES LIKE 'nothing'"}) {
      const std::string text = co_await all(c, sql);
      EXPECT_FALSE(text.starts_with("error")) << sql;
      EXPECT_EQ(co_await prepared(c, sql), text) << sql;
    }
    EXPECT_EQ(co_await all(c, "SELECT 1, 'x', null, 1.50"), "i1,'x',NULL,'1.50'");
  });
}

TEST_P(MySql, EveryParameterArrivesAsItIs) {
  with([](IConnection &c) -> Task<void> {
    const std::string longer = "alice;admin=true";
    const std::vector<uint8_t> bytes = {0, 255, 39, 92, 0};
    for (int round = 0; round < 2; ++round) { // the first time it is prepared
      EXPECT_EQ(co_await all(c, "SELECT ?", {std::string_view(longer).substr(0, 5)}), "'alice'");
      EXPECT_EQ(co_await all(c, "SELECT $1, $2", {std::string_view{}, null}), "'',NULL");
      EXPECT_EQ(co_await all(c, "SELECT $2, $1, $2", {1, 2}), "i2,i1,i2");
      EXPECT_EQ(co_await all(c, "SELECT ?", {"'; DROP TABLE x; -- \\"}), "''; DROP TABLE x; -- \\'");
      EXPECT_EQ(co_await all(c, "SELECT ?, ?", {true, false}), "i1,i0");
      EXPECT_EQ(co_await all(c, "SELECT ?, ?", {std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()}),
                "i-9223372036854775808,i9223372036854775807");
      EXPECT_EQ(co_await all(c, "SELECT cast(? AS BINARY), cast(? AS BINARY)", {BufferView(bytes), BufferView{}}), "x00ff275c00,x");
      EXPECT_EQ(co_await all(c, "SELECT ?", {std::string_view("a\0b", 3)}), std::string("'a\0b'", 5));
      EXPECT_EQ(co_await all(c, "SELECT 1 LIMIT ?", {1}), "i1");
      for (const double d : {0.1, 1e300, 5e-324, -1.7976931348623157e308, 3.0}) {
        const Value p[] = {d};
        auto r = co_await c.query("SELECT ?", p);
        const IRow *row = r ? co_await (*r)->next() : nullptr;
        EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<double>() == d) << d;
      }
      // What cannot be right is not sent.
      const Value nan[] = {std::nan("")};
      EXPECT_EQ((co_await c.query("SELECT ?", nan)).error(), DbError::InvalidArgument);
      const Value two[] = {1, 2};
      EXPECT_EQ((co_await c.query("SELECT ?", two)).error(), DbError::InvalidArgument);
      EXPECT_TRUE(c.error_message().contains("1 parameters, and 2 were given")) << c.error_message();
      EXPECT_EQ((co_await c.query("SELECT $1, $3", two)).error(), DbError::InvalidArgument);
      EXPECT_EQ((co_await c.query("SELECT $0", two)).error(), DbError::InvalidArgument);
      EXPECT_EQ((co_await c.query("SELECT 1", std::vector<Value>(65536, Value(1)))).error(), DbError::InvalidArgument);
    }
    std::string many = "SELECT 0";
    std::vector<Value> ones;
    for (int i = 0; i < 300; ++i) {
      many += "+?";
      ones.emplace_back(1);
    }
    EXPECT_EQ(co_await all(c, many, ones), "i300") << c.error_message();
    EXPECT_EQ(c.state(), ConnectionState::Idle);
  });
}

TEST_P(MySql, ColumnsHaveNames) {
  with([](IConnection &c) -> Task<void> {
    auto r = co_await c.query("SELECT 1 AS one, 'x' AS `Two`");
    const IRow *row = co_await (*r)->next();
    EXPECT_EQ(row->column_name(0), "one");
    EXPECT_EQ(row->column_name(1), "Two");
    EXPECT_EQ(row->column_name(2), "");
    EXPECT_EQ(show(row->get("Two")), "'x'");
    EXPECT_TRUE(row->get("three").is_null());
    EXPECT_TRUE(row->get(uint16_t{9}).is_null());
    EXPECT_EQ(co_await (*r)->next(), nullptr);
    EXPECT_EQ(co_await (*r)->next(), nullptr);
    EXPECT_FALSE((*r)->error());
  });
}

TEST_P(MySql, ErrorsHaveACodeAndAText) {
  with([](IConnection &c) -> Task<void> {
    for (const char *t : {"child", "parent"}) EXPECT_EQ(co_await all(c, std::string("DROP TABLE IF EXISTS qdb_") + t), "");
    EXPECT_EQ(co_await all(c, "CREATE TABLE qdb_parent(id int PRIMARY KEY, n int NOT NULL, CHECK (n > 0))"), "");
    EXPECT_EQ(co_await all(c, "CREATE TABLE qdb_child(p int, FOREIGN KEY (p) REFERENCES qdb_parent(id))"), "");
    EXPECT_EQ(co_await all(c, "INSERT INTO qdb_parent VALUES (1, 1)"), "");
    EXPECT_EQ(co_await all(c, "INSERT INTO qdb_child VALUES (1)"), "");
    const std::pair<const char *, DbError> cases[] = {
        {"INSERT INTO qdb_parent VALUES (?, 1)", DbError::UniqueViolation},
        {"INSERT INTO qdb_parent VALUES (1 + ?, null)", DbError::NotNullViolation},
        {"INSERT INTO qdb_parent(id) VALUES (1 + ?)", DbError::NotNullViolation},
        {"INSERT INTO qdb_parent VALUES (1 + ?, 0)", DbError::CheckViolation},
        {"INSERT INTO qdb_child VALUES (4 + ?)", DbError::ForeignKeyViolation},
        {"DELETE FROM qdb_parent WHERE id = ?", DbError::ForeignKeyViolation},
        {"SELEC ?", DbError::QueryFailed},
        {"SELECT * FROM nowhere WHERE a = ?", DbError::QueryFailed},
        {"SELECT ?; SELECT 2", DbError::QueryFailed},
    };
    for (int round = 0; round < 3; ++round)
      for (const auto &[sql, expected] : cases)
        for (const bool with_parameter : {false, true}) {
          std::string text = sql;
          if (!with_parameter) text.replace(text.find('?'), 1, "1");
          const Value one[] = {1};
          auto r = co_await c.query(text, std::span<const Value>(one, with_parameter ? 1 : 0));
          EXPECT_FALSE(r) << text;
          if (!r) {
            EXPECT_EQ(r.error(), expected) << text << ": " << c.error_message();
          }
          EXPECT_FALSE(c.error_message().empty());
          EXPECT_EQ(c.state(), ConnectionState::Idle);
        }
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
    for (const char *t : {"child", "parent"}) EXPECT_EQ(co_await all(c, std::string("DROP TABLE qdb_") + t), "");
  });
}

constexpr const char *kSeries = "WITH RECURSIVE s(g) AS (SELECT 1 UNION ALL SELECT g + 1 FROM s WHERE g < ";
Task<void> allow_series(IConnection &c, bool is_maria) {
  EXPECT_EQ(co_await all(c, is_maria ? "SET max_recursive_iterations = 1000000" : "SET cte_max_recursion_depth = 1000000"), "");
}

TEST_P(MySql, AnErrorHalfWayIsNoEnd) {
  with([this](IConnection &c) -> Task<void> {
    co_await allow_series(c, is_maria);
    // A subquery that gives two rows for the 3000th.
    auto r = co_await c.query(std::string(kSeries) + "5000) SELECT g, (SELECT 1 FROM (SELECT 1 AS a UNION ALL SELECT 2) x WHERE a = 1 OR g = 3000) FROM s");
    int n = 0;
    std::error_code e;
    if (r) {
      while (co_await (*r)->next()) ++n;
      e = (*r)->error();
    } else {
      e = r.error();
    }
    EXPECT_LT(n, 3000);
    EXPECT_EQ(e, DbError::QueryFailed);
    EXPECT_TRUE(c.error_message().contains("more than 1 row")) << c.error_message();
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
  });
}

TEST_P(MySql, ManyRowsAndLargeOnes) {
  with([this](IConnection &c) -> Task<void> {
    co_await allow_series(c, is_maria);
    for (const bool prepare : {false, true}) {
      const std::string sql = std::string(kSeries) + (prepare ? "?" : "100000") + ") SELECT g, repeat('x', g % 100) FROM s";
      const Value most[] = {100000};
      auto r = co_await c.query(sql, std::span<const Value>(most, prepare ? 1 : 0));
      EXPECT_TRUE(r) << c.error_message();
      if (!r) co_return;
      int64_t n = 0;
      while (const IRow *row = co_await (*r)->next()) {
        ++n;
        if (row->get(uint16_t{0}).get<int64_t>() != n || row->get(uint16_t{1}).get<std::string_view>().size() != static_cast<size_t>(n % 100)) break;
      }
      EXPECT_EQ(n, 100000);
      EXPECT_FALSE((*r)->error());
      EXPECT_EQ((*r)->affected_rows(), 100000U);
    }
    // Sizes around the borders of the protocol, and what neither side takes at once.
    std::string large(40'000'000, 'z');
    for (size_t i = 0; i < large.size(); i += 997) large[i] = static_cast<char>('a' + i % 23);
    for (const size_t size : {size_t{250}, size_t{251}, size_t{65535}, size_t{65536}, size_t{4'000'000}, is_maria ? size_t{16'000'000} : large.size()}) {
      const Value p[] = {std::string_view(large).substr(0, size)};
      auto s = co_await c.query("SELECT ?, 7", p);
      EXPECT_TRUE(s) << size << ": " << c.error_message();
      const IRow *row = s ? co_await (*s)->next() : nullptr;
      EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<std::string_view>() == p[0].get<std::string_view>()) << size;
      EXPECT_TRUE(row != nullptr && row->get(uint16_t{1}).get<int64_t>() == 7) << size;
    }
  });
}

TEST_P(MySql, RowsThatNobodyReads) {
  with([this](IConnection &c) -> Task<void> {
    co_await allow_series(c, is_maria);
    for (int i = 0; i < 20; ++i) {
      auto r = co_await c.query(std::string(kSeries) + "200000) SELECT g FROM s");
      EXPECT_NE(co_await (*r)->next(), nullptr);
      if (i % 2 == 0) continue; // dropped
      EXPECT_EQ((co_await c.query("SELECT 1")).error(), DbError::Busy);
      int n = 1;
      while (co_await (*r)->next()) ++n;
      EXPECT_EQ(n, 200000);
      EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
    }
    // Not so many: they are kept, whether they have come already or not.
    for (int i = 0; i < 20; ++i) {
      auto r = co_await c.query(std::string(kSeries) + "3000) SELECT g, repeat('x', 100), sleep(CASE WHEN g = 900 THEN 0.01 ELSE 0 END) FROM s");
      const IRow *row = co_await (*r)->next();
      EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
      EXPECT_EQ(show(row->get(uint16_t{0})), "i1");
      EXPECT_EQ(row->get(uint16_t{1}).get<std::string_view>(), std::string(100, 'x'));
      int n = 1;
      while (co_await (*r)->next()) ++n;
      EXPECT_EQ(n, 3000);
      EXPECT_FALSE((*r)->error());
    }
    // Few rows, and nobody asked for the end: that is no obstacle, and they stay valid.
    for (int i = 0; i < 50; ++i) {
      auto r = co_await c.query("SELECT 'seven' UNION ALL SELECT 'eight'");
      const IRow *row = co_await (*r)->next();
      EXPECT_EQ(co_await all(c, "SELECT 'other'"), "'other'");
      EXPECT_EQ(show(row->get(uint16_t{0})), "'seven'");
      EXPECT_EQ(show((co_await (*r)->next())->get(uint16_t{0})), "'eight'");
      EXPECT_EQ(co_await (*r)->next(), nullptr);
      EXPECT_FALSE((*r)->error());
    }
  });
}

TEST_P(MySql, RowsOutliveTheUseOfTheConnection) {
  with_pool({.min_size = 1, .max_size = 1}, [this](IConnectionPool &pool) -> Task<void> {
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
      EXPECT_EQ(co_await all(**c, "SELECT 1"), "i1");
      co_await allow_series(**c, is_maria);
      many = std::move(*co_await (*c)->query(std::string(kSeries) + "200000) SELECT g FROM s"));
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

TEST_P(MySql, PreparedStatements) {
  with([](IConnection &c) -> Task<void> {
    auto p = co_await c.prepare("SELECT $1 + 1");
    EXPECT_TRUE(p);
    for (int i = 0; i < 10; ++i) {
      const Value v[] = {i};
      auto r = co_await (*p)->execute(v);
      EXPECT_EQ((co_await (*r)->next())->get(uint16_t{0}).get<int64_t>(), i + 1);
    }
    EXPECT_EQ((co_await (*p)->execute()).error(), DbError::InvalidArgument);
    EXPECT_EQ((co_await c.prepare("SELEC")).error(), DbError::PrepareStatementFailed);
    EXPECT_EQ(co_await all(c, "CREATE TEMPORARY TABLE t(id int PRIMARY KEY AUTO_INCREMENT, a int)"), "");
    auto insert = co_await c.prepare("INSERT INTO t(a) VALUES (?), (?)");
    const Value two[] = {1, 2};
    EXPECT_EQ(*co_await (*insert)->execute_dml(two), 2U);
    auto r = co_await (*insert)->execute(two);
    EXPECT_EQ((*r)->last_insert_id(), 3U);
    EXPECT_EQ((*r)->affected_rows(), 2U);
    EXPECT_EQ(co_await (*r)->next(), nullptr);
    // Rows that are found count, also if nothing changes.
    EXPECT_EQ(*co_await (*co_await c.prepare("UPDATE t SET a = 1 WHERE a = 1"))->execute_dml(), 2U);
    // The table changes under statements that are prepared.
    for (int i = 0; i < 3; ++i) EXPECT_EQ(co_await all(c, "SELECT * FROM t WHERE id = ?", {1}), "i1,i1");
    EXPECT_EQ(co_await all(c, "ALTER TABLE t ADD b varchar(9) DEFAULT 'n'"), "");
    for (int i = 0; i < 3; ++i) EXPECT_EQ(co_await all(c, "SELECT * FROM t WHERE id = ?", {1}), "i1,i1,'n'");
    EXPECT_EQ(co_await all(c, "DROP TABLE t"), "");
    EXPECT_EQ((co_await (*insert)->execute_dml(two)).error(), DbError::QueryFailed);
    EXPECT_EQ(co_await all(c, "CREATE TEMPORARY TABLE t(id int PRIMARY KEY AUTO_INCREMENT, a int)"), "");
    EXPECT_EQ(*co_await (*insert)->execute_dml(two), 2U);
  });
}

Task<int64_t> statements(IConnection &c) {
  auto r = co_await c.query("SHOW GLOBAL STATUS LIKE 'Prepared_stmt_count'");
  const IRow *row = co_await (*r)->next();
  co_return std::strtoll(std::string(row->get(uint16_t{1}).get<std::string_view>()).c_str(), nullptr, 10);
}
TEST_P(MySql, MoreStatementsThanAreKept) {
  with([](IConnection &c) -> Task<void> {
    const int64_t before = co_await statements(c);
    auto held = co_await c.prepare("SELECT 'held'");
    for (int i = 0; i < 400; ++i)
      for (int k = 0; k < 2; ++k) EXPECT_EQ(co_await all(c, "SELECT ? + " + std::to_string(i), {0}), "i" + std::to_string(i));
    EXPECT_EQ(co_await statements(c) - before, 128);
    auto h = co_await (*held)->execute();
    EXPECT_EQ(show((co_await (*h)->next())->get(uint16_t{0})), "'held'");
  });
  with([](IConnection &c) -> Task<void> {
    const int64_t before = co_await statements(c);
    for (int i = 0; i < 5; ++i) EXPECT_EQ(co_await all(c, "SELECT ?", {i}), "i" + std::to_string(i));
    {
      auto p = co_await c.prepare("SELECT 1");
      EXPECT_TRUE(co_await (*p)->execute());
    }
    EXPECT_EQ(co_await statements(c), before);
  }, "?statement_cache=0");
}

TEST_P(MySql, Procedures) {
  with([](IConnection &c) -> Task<void> {
    EXPECT_EQ(co_await all(c, "DROP PROCEDURE IF EXISTS qdb_p"), "");
    EXPECT_EQ(co_await all(c, "CREATE PROCEDURE qdb_p(x int) BEGIN SELECT x; SELECT 'second', x + 1; END"), "");
    for (int i = 0; i < 3; ++i) {
      EXPECT_EQ(co_await all(c, "CALL qdb_p(5)"), "i5");
      EXPECT_EQ(co_await all(c, "CALL qdb_p(?)", {6}), "i6");
      auto r = co_await c.query("CALL qdb_p(7)"); // nobody reads it
      auto p = co_await c.prepare("CALL qdb_p(8)");
      EXPECT_TRUE(p) << c.error_message();
      if (p) {
        EXPECT_EQ(*co_await (*p)->execute_dml(), 1U);
      }
      EXPECT_EQ(show((co_await (*r)->next())->get(uint16_t{0})), "i7");
      EXPECT_EQ(co_await (*r)->next(), nullptr);
    }
    EXPECT_EQ(co_await all(c, "DROP PROCEDURE qdb_p"), "");
  });
}

TEST_P(MySql, Transactions) {
  with([](IConnection &c) -> Task<void> {
    EXPECT_EQ(co_await all(c, "DROP TABLE IF EXISTS qdb_t"), "");
    EXPECT_EQ(co_await all(c, "CREATE TABLE qdb_t(a int UNIQUE)"), "");
    auto tx = co_await c.begin();
    EXPECT_TRUE(tx);
    EXPECT_EQ(c.state(), ConnectionState::Transaction);
    EXPECT_EQ((co_await c.begin()).error(), DbError::Busy);
    EXPECT_EQ(*co_await (*tx)->execute("INSERT INTO qdb_t VALUES (1),(2)"), 2U);
    EXPECT_TRUE(co_await (*tx)->savepoint("s"));
    EXPECT_EQ(*co_await (*tx)->execute("INSERT INTO qdb_t VALUES (3)"), 1U);
    EXPECT_EQ((co_await (*tx)->execute("INSERT INTO qdb_t VALUES (1)")).error(), DbError::UniqueViolation);
    EXPECT_TRUE(co_await (*tx)->rollback_to("s"));
    EXPECT_EQ((co_await (*tx)->savepoint("a`; DROP TABLE qdb_t; --")).error(), DbError::InvalidArgument);
    EXPECT_TRUE(co_await (*tx)->commit());
    EXPECT_EQ(c.state(), ConnectionState::Idle);
    EXPECT_EQ((co_await (*tx)->commit()).error(), DbError::TransactionFailed);
    EXPECT_EQ((co_await (*tx)->execute("INSERT INTO qdb_t VALUES (9)")).error(), DbError::TransactionFailed);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM qdb_t"), "i2");
    // Nobody ends this one.
    {
      auto gone = co_await c.begin(IsolationLevel::Serializable);
      EXPECT_TRUE(co_await (*gone)->execute("INSERT INTO qdb_t VALUES (4)"));
    }
    EXPECT_EQ(c.state(), ConnectionState::Idle);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM qdb_t"), "i2");
    // A CREATE commits what was before it. What follows can still be undone.
    {
      auto ddl = co_await c.begin();
      EXPECT_TRUE(co_await (*ddl)->execute("INSERT INTO qdb_t VALUES (5)"));
      EXPECT_TRUE(co_await (*ddl)->execute("DROP TABLE IF EXISTS qdb_u"));
      EXPECT_TRUE(co_await (*ddl)->execute("INSERT INTO qdb_t VALUES (6)"));
      EXPECT_TRUE(co_await (*ddl)->execute("INSERT INTO qdb_t VALUES (7)"));
      EXPECT_EQ(c.state(), ConnectionState::Transaction);
      EXPECT_TRUE(co_await (*ddl)->rollback());
      EXPECT_EQ(co_await all(c, "SELECT count(*) FROM qdb_t"), "i3");
      // Also one that fails.
      ddl = co_await c.begin();
      EXPECT_FALSE(co_await (*ddl)->execute("CREATE TABLE qdb_t(a int)"));
      EXPECT_TRUE(co_await (*ddl)->execute("INSERT INTO qdb_t VALUES (6)"));
      EXPECT_TRUE(co_await (*ddl)->rollback());
      EXPECT_EQ(co_await all(c, "SELECT count(*) FROM qdb_t"), "i3");
      ddl = co_await c.begin();
      EXPECT_TRUE(co_await (*ddl)->execute("DROP TABLE IF EXISTS qdb_u"));
      EXPECT_TRUE(co_await (*ddl)->commit());
      EXPECT_EQ(c.state(), ConnectionState::Idle);
    }
    for (const auto level : {IsolationLevel::ReadUncommitted, IsolationLevel::ReadCommitted, IsolationLevel::RepeatableRead, IsolationLevel::Serializable}) {
      auto t = co_await c.begin(level);
      EXPECT_TRUE(t);
      EXPECT_TRUE(co_await (*t)->rollback());
      static constexpr const char *kNames[] = {"'READ-UNCOMMITTED'", "'READ-COMMITTED'", "'REPEATABLE-READ'", "'SERIALIZABLE'"};
      EXPECT_EQ(co_await all(c, "SELECT @@transaction_isolation"), kNames[static_cast<size_t>(level)]);
    }
    EXPECT_EQ(co_await all(c, "DROP TABLE qdb_t"), "");
  });
}

// The loser of a deadlock has no transaction any more. Nothing it does after that may take effect.
TEST_P(MySql, ADeadlockIsTheEndOfATransaction) {
  with_pool({.min_size = 2, .max_size = 2}, [](IConnectionPool &pool) -> Task<void> {
    auto a = co_await pool.acquire();
    auto b = co_await pool.acquire();
    EXPECT_EQ(co_await all(**a, "DROP TABLE IF EXISTS qdb_d"), "");
    EXPECT_EQ(co_await all(**a, "CREATE TABLE qdb_d(id int PRIMARY KEY, n int)"), "");
    EXPECT_EQ(co_await all(**a, "INSERT INTO qdb_d VALUES (1,0),(2,0),(3,0)"), "");
    auto ta = co_await (*a)->begin();
    auto tb = co_await (*b)->begin();
    // The one that has changed less is the victim: b.
    EXPECT_TRUE(co_await (*ta)->execute("UPDATE qdb_d SET n = n + 1 WHERE id IN (1, 3)"));
    EXPECT_TRUE(co_await (*tb)->execute("UPDATE qdb_d SET n = n + 10 WHERE id = 2"));
    bool over = false;
    static const auto wait = [](ITransaction &t, bool &o) -> Task<void> {
      EXPECT_TRUE(co_await t.execute("UPDATE qdb_d SET n = n + 1 WHERE id = 2"));
      o = true;
    };
    auto w = wait(**ta, over);
    w.start();
    co_await sleep(100);
    EXPECT_EQ((co_await (*tb)->execute("UPDATE qdb_d SET n = n + 10 WHERE id = 1")).error(), DbError::Deadlock);
    EXPECT_EQ((co_await (*tb)->execute("UPDATE qdb_d SET n = 100 WHERE id = 3")).error(), DbError::TransactionFailed);
    EXPECT_EQ((co_await (*b)->query("SELECT 1")).error(), DbError::TransactionFailed);
    EXPECT_EQ((co_await (*tb)->commit()).error(), DbError::TransactionFailed);
    EXPECT_EQ((*b)->state(), ConnectionState::Idle);
    for (int i = 0; i < 200 && !over; ++i) co_await sleep(10);
    EXPECT_TRUE(over);
    EXPECT_TRUE(co_await (*ta)->commit());
    EXPECT_EQ(co_await all(**b, "SELECT n FROM qdb_d ORDER BY id"), "i1;i1;i1");
    // A lock that is not given in time undoes the statement, and not the transaction.
    EXPECT_EQ(co_await all(**b, "SET innodb_lock_wait_timeout = 1"), "");
    ta = co_await (*a)->begin();
    tb = co_await (*b)->begin();
    EXPECT_TRUE(co_await (*ta)->execute("UPDATE qdb_d SET n = 5 WHERE id = 1"));
    EXPECT_TRUE(co_await (*tb)->execute("UPDATE qdb_d SET n = 6 WHERE id = 2"));
    EXPECT_EQ((co_await (*tb)->execute("UPDATE qdb_d SET n = 6 WHERE id = 1")).error(), DbError::LockTimeout);
    EXPECT_TRUE(co_await (*tb)->commit());
    EXPECT_TRUE(co_await (*ta)->rollback());
    EXPECT_EQ(co_await all(**b, "SELECT n FROM qdb_d ORDER BY id"), "i1;i6;i1");
    EXPECT_EQ(co_await all(**b, "DROP TABLE qdb_d"), "");
  });
}

TEST_P(MySql, AnAbandonedTransactionDoesNotCostTheConnection) {
  with_pool({.min_size = 1, .max_size = 1}, [](IConnectionPool &pool) -> Task<void> {
    std::string first;
    for (int i = 0; i < 20; ++i) {
      auto c = co_await pool.acquire();
      const std::string id = co_await all(**c, "SELECT connection_id()");
      if (first.empty()) first = id;
      EXPECT_EQ(id, first);
      if (i == 0) {
        EXPECT_EQ(co_await all(**c, "CREATE TEMPORARY TABLE t(a int) ENGINE=InnoDB"), "");
      }
      EXPECT_EQ(co_await all(**c, "SELECT count(*) FROM t"), "i0");
      EXPECT_EQ((*c)->state(), ConnectionState::Idle);
      auto tx = co_await (*c)->begin();
      EXPECT_TRUE(co_await (*tx)->execute("INSERT INTO t VALUES (1)"));
    }
  });
}

TEST_P(MySql, ConflictsAreRetried) {
  with_pool({.min_size = 2, .max_size = 8}, [this](IConnectionPool &pool) -> Task<void> {
    auto c = co_await pool.acquire();
    EXPECT_EQ(co_await all(**c, "DROP TABLE IF EXISTS qdb_counter"), "");
    EXPECT_EQ(co_await all(**c, "CREATE TABLE qdb_counter(id int PRIMARY KEY, n int)"), "");
    EXPECT_EQ(co_await all(**c, "INSERT INTO qdb_counter VALUES (1, 0)"), "");
    constexpr int kWorkers = 6;
    std::atomic<int> left{kWorkers};
    for (int w = 0; w < kWorkers; ++w)
      loop.dispatcher.spawn([](IConnectionPool &pl, std::atomic<int> &lf) -> Task<void> {
        static const auto work = [](IConnectionPool &p, std::atomic<int> &l) -> Task<void> {
          auto mine = co_await p.acquire();
          EXPECT_TRUE(mine);
          for (int i = 0; mine && i < 20; ++i) {
            IConnection &m = **mine;
            auto r = co_await with_transaction(m, [&m](ITransaction &tx) -> Task<Result<void>> {
              // Everybody may read it, so that those who want to write it wait for each other.
              const std::string n = co_await all(m, "SELECT n FROM qdb_counter WHERE id = 1");
              if (!n.starts_with('i')) co_return std::unexpected(make_error_code(DbError::Deadlock));
              const Value v[] = {std::stoi(n.substr(1)) + 1};
              auto u = co_await tx.execute("UPDATE qdb_counter SET n = ? WHERE id = 1", v);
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

TEST_P(MySql, TheTimeIsLimited) {
  with_pool({.min_size = 1, .max_size = 2, .query_timeout_ms = 200}, [this](IConnectionPool &pool) -> Task<void> {
    auto c = co_await pool.acquire();
    co_await allow_series(**c, is_maria);
    const auto start = std::chrono::steady_clock::now();
    auto r = co_await (*c)->query("SELECT count(*) FROM information_schema.columns a, information_schema.columns b, information_schema.columns d WHERE a.column_name < b.column_name AND b.column_name < d.column_name");
    if (r) { // MariaDB has told the columns already
      EXPECT_EQ(co_await (*r)->next(), nullptr);
    }
    EXPECT_EQ(r ? (*r)->error() : r.error(), DbError::StatementTimeout) << (*c)->error_message();
    if (r) r->reset();
    EXPECT_LT(std::chrono::steady_clock::now() - start, 1200ms);
    EXPECT_EQ(co_await all(**c, "SELECT 1"), "i1"); // the server ended it: the connection is as good as before
    // The server does not keep to it: we do.
    EXPECT_EQ(co_await all(**c, is_maria ? "SET max_statement_time = 0" : "SET max_execution_time = 0"), "");
    EXPECT_EQ((co_await (*c)->query("SELECT sleep(30)")).error(), DbError::StatementTimeout);
    EXPECT_LT(std::chrono::steady_clock::now() - start, 5s);
    EXPECT_EQ((*c)->state(), ConnectionState::Closed);
    EXPECT_EQ((co_await (*c)->query("SELECT 1")).error(), DbError::ConnectionLost);
    c->reset();
    auto d = co_await pool.acquire();
    EXPECT_EQ(co_await all(**d, "SELECT 1"), "i1");
  });
}

TEST_P(MySql, TheServerGoesAway) {
  with_pool({.min_size = 2, .max_size = 2, .check_after_ms = 0}, [](IConnectionPool &pool) -> Task<void> {
    auto a = co_await pool.acquire();
    auto b = co_await pool.acquire();
    const auto kill = [&]() -> Task<void> {
      const std::string id = co_await all(**a, "SELECT connection_id()");
      EXPECT_EQ(co_await all(**b, "KILL " + id.substr(1)), "");
    };
    co_await kill();
    co_await sleep(50);
    EXPECT_EQ((co_await (*a)->query("SELECT 1")).error(), DbError::ConnectionLost);
    EXPECT_EQ((*a)->state(), ConnectionState::Closed);
    EXPECT_FALSE((*a)->error_message().empty());
    a->reset();
    a = co_await pool.acquire();
    EXPECT_TRUE(a);
    EXPECT_EQ(co_await all(**a, "SELECT 1"), "i1");
    // One that is idle in the pool is noticed with a ping.
    co_await kill();
    a->reset();
    co_await sleep(50);
    a = co_await pool.acquire();
    EXPECT_TRUE(a);
    EXPECT_EQ(co_await all(**a, "SELECT 1"), "i1");
    // One that the server has closed because nothing happened.
    EXPECT_EQ(co_await all(**a, "SET SESSION wait_timeout = 1"), "");
    co_await sleep(2500);
    EXPECT_EQ((co_await (*a)->query("SELECT 1")).error(), DbError::ConnectionLost);
    a->reset();
    a = co_await pool.acquire();
    // While it works on a query.
    const std::string id = co_await all(**a, "SELECT connection_id()");
    std::atomic<bool> over{false};
    static const auto victim = [](IConnection &c, std::atomic<bool> &o) -> Task<void> {
      EXPECT_EQ((co_await c.query("SELECT sleep(20)")).error(), DbError::ConnectionLost);
      o = true;
    };
    auto t = victim(**a, over);
    t.start();
    co_await sleep(50);
    EXPECT_EQ(co_await all(**b, "KILL " + id.substr(1)), "");
    for (int i = 0; i < 500 && !over; ++i) co_await sleep(10);
    EXPECT_TRUE(over);
  });
}

// A coroutine may be destroyed while it waits. The connection must not give its answer to the next.
TEST_P(MySql, GivingUpAQuery) {
  with_pool({.min_size = 1, .max_size = 1}, [](IConnectionPool &pool) -> Task<void> {
    for (int i = 0; i < 20; ++i) {
      auto c = co_await pool.acquire();
      EXPECT_TRUE(c);
      static const auto slow = [](IConnection &q, bool prepare) -> Task<void> {
        const Value v[] = {0.05};
        (void)co_await q.query(prepare ? "SELECT sleep(?), 'late'" : "SELECT sleep(0.05), 'late'", std::span<const Value>(v, prepare ? 1 : 0));
      };
      {
        auto t = slow(**c, i % 4 >= 2);
        t.start();
        if (i % 5 != 0) co_await sleep(1 + i);
      }
      EXPECT_EQ((*c)->state(), ConnectionState::Active);
      if (i % 2 == 0) {
        EXPECT_EQ(co_await all(**c, "SELECT 'mine'"), "'mine'");
      }
    }
  });
}

TEST_P(MySql, OneThingAtATime) {
  with([](IConnection &c) -> Task<void> {
    static const auto slow = [](IConnection &q) -> Task<void> { EXPECT_EQ(co_await all(q, "SELECT sleep(0.1), 5"), "i0,i5"); };
    auto t = slow(c);
    t.start();
    EXPECT_EQ((co_await c.query("SELECT 1")).error(), DbError::Busy);
    EXPECT_EQ((co_await c.begin()).error(), DbError::Busy);
    EXPECT_EQ((co_await c.prepare("SELECT 1")).error(), DbError::Busy);
    EXPECT_FALSE(co_await c.ping());
    co_await sleep(300);
    EXPECT_EQ(co_await all(c, "SELECT 1"), "i1");
    EXPECT_TRUE(co_await c.ping());
    // A server must not get a file of the client.
    EXPECT_FALSE(co_await c.query("LOAD DATA LOCAL INFILE '/etc/passwd' INTO TABLE nowhere"));
  });
}

TEST_P(MySql, WithTls) {
  for (const char *options : {"?tls=required", "?tls=preferred", "?ssl=true"})
    with([this](IConnection &c) -> Task<void> {
      EXPECT_TRUE((co_await all(c, "SHOW STATUS LIKE 'Ssl_version'")).contains("TLSv1"));
      for (int i = 0; i < 3; ++i) EXPECT_EQ(co_await all(c, "SELECT ?, 'a'", {i}), "i" + std::to_string(i) + ",'a'");
      const std::string large(15'000'000, 'z');
      const Value p[] = {large};
      auto s = co_await c.query("SELECT ?", p);
      EXPECT_TRUE(s) << c.error_message();
      const IRow *row = s ? co_await (*s)->next() : nullptr;
      EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<std::string_view>() == large);
      s->reset();
      co_await allow_series(c, is_maria);
      auto r = co_await c.query(std::string(kSeries) + "100000) SELECT g FROM s");
      int n = 0;
      while (co_await (*r)->next()) ++n;
      EXPECT_EQ(n, 100000);
      // Given up while it is sent, or waits.
      for (int i = 0; i < 6; ++i) {
        static const auto send = [](IConnection &q, std::string l) -> Task<void> {
          const Value v[] = {l};
          (void)co_await q.query("SELECT ?, sleep(0.02)", v);
        };
        auto t = send(c, i % 2 == 0 ? std::string("x") : large);
        t.start();
        co_await sleep(1);
      }
    }, options);
  with([](IConnection &c) -> Task<void> { EXPECT_EQ(co_await all(c, "SHOW STATUS LIKE 'Ssl_version'"), "'Ssl_version',''"); }, "?tls=disabled");
}

TEST_P(MySql, ManyThreads) {
  Loop many(4);
  std::unique_ptr<IConnectionPool> pool;
  many.run([&]() -> Task<void> {
    auto p = co_await driver->pool(dsn, {.min_size = 2, .max_size = 6});
    EXPECT_TRUE(p) << last_connect_error();
    if (p) pool = std::move(*p);
  });
  ASSERT_NE(pool, nullptr);
  constexpr int kTasks = 40;
  std::atomic<int> left{kTasks};
  for (int i = 0; i < kTasks; ++i)
    many.dispatcher.spawn([](IConnectionPool &p, std::atomic<int> &l, int id) -> Task<void> {
      for (int k = 0; k < 50; ++k) {
        auto c = co_await p.acquire();
        EXPECT_TRUE(c);
        if (!c) break;
        const int n = id * 1000 + k;
        EXPECT_EQ(co_await all(**c, "SELECT ?, 'x'", {n}), "i" + std::to_string(n) + ",'x'");
      }
      --l;
    }(*pool, left, i));
  for (int i = 0; i < 6000 && left > 0; ++i) std::this_thread::sleep_for(10ms);
  EXPECT_EQ(left, 0);
  many.run([&]() -> Task<void> {
    pool.reset();
    co_return;
  });
}

TEST_P(MySql, ConnectionsThatCannotBe) {
  loop.run([&]() -> Task<void> {
    const PoolConfig quick{.min_size = 1, .max_size = 1, .connect_timeout_ms = 1000};
    for (const std::string &wrong : {std::string("postgresql://x"), std::string("mysql://h/d?no_such_option=1"), dsn + "?statement_cache=x", dsn + "?tls=maybe",
                                     dsn + "?ca=/x", dsn + "?tls=verify&ca=/no/such/file", std::string("mysql://h:99999/")})
      EXPECT_EQ((co_await driver->pool(wrong, quick)).error(), DbError::InvalidArgument) << wrong;
    EXPECT_EQ((co_await driver->pool("mysql://127.0.0.1:1/d", quick)).error(), DbError::ConnectionFailed);
    EXPECT_FALSE(last_connect_error().empty());
    EXPECT_EQ((co_await driver->pool("mysql://no-such-host.invalid/d", quick)).error(), DbError::ConnectionFailed);
    EXPECT_EQ((co_await driver->pool("mysql://x/d?socket=/no/such/socket", quick)).error(), DbError::ConnectionFailed);
    const size_t at = dsn.find("root:test");
    std::string other = dsn;
    EXPECT_EQ((co_await driver->pool(other.replace(at, 9, "root:wrong") + "?public_key_retrieval=true", quick)).error(), DbError::AuthenticationFailed);
    EXPECT_TRUE(last_connect_error().contains("Access denied")) << last_connect_error();
    other = dsn;
    EXPECT_EQ((co_await driver->pool(other.replace(dsn.rfind('/') + 1, std::string::npos, "nowhere"), quick)).error(), DbError::ConnectionFailed);
    // A server that has a certificate nobody has signed.
    if (is_maria) {
      EXPECT_EQ((co_await driver->pool(dsn + "?tls=verify", quick)).error(), DbError::ConnectionFailed);
      EXPECT_TRUE(last_connect_error().contains("TLS")) << last_connect_error();
    }
  });
}

// ── Only one of the servers has these ────────────────────────────────────────────────────────────

class MySqlOnly : public MySql {};
INSTANTIATE_TEST_SUITE_P(Servers, MySqlOnly, testing::Values("QBUEM_TEST_MYSQL"));

TEST_P(MySqlOnly, WaysToLogIn) {
  loop.run([&]() -> Task<void> {
    const PoolConfig one{.min_size = 1, .max_size = 1};
    const auto as = [&](const char *who, const char *options) -> Task<std::string> {
      std::string d = dsn;
      d.replace(d.find("root:test"), 9, who);
      auto pool = co_await driver->pool(d + options, one);
      if (!pool) co_return std::string(last_connect_error());
      auto c = co_await (*pool)->acquire();
      co_return co_await all(**c, "SELECT substring_index(user(), '@', 1)");
    };
    const auto forget = [&]() -> Task<void> {
      auto pool = co_await driver->pool(dsn + "?tls=required", one);
      EXPECT_TRUE(pool) << last_connect_error();
      auto c = co_await (*pool)->acquire();
      EXPECT_EQ(co_await all(**c, "FLUSH PRIVILEGES"), ""); // the server forgets whom it knows
    };
    EXPECT_EQ(co_await as("old:o%40%2F%3A%25x", "?tls=disabled"), "'old'"); // mysql_native_password
    EXPECT_EQ(co_await as("old:o%40%2F%3A%25x", "?tls=required"), "'old'");
    EXPECT_TRUE((co_await as("old:x", "?tls=disabled")).contains("Access denied"));
    EXPECT_EQ(co_await as("none", "?tls=disabled"), "'none'");
    // caching_sha2_password: the password itself has to go to the server once.
    co_await forget();
    EXPECT_EQ(co_await as("new:n", "?tls=required"), "'new'");
    EXPECT_EQ(co_await as("new:n", "?tls=disabled"), "'new'"); // it remembers
    co_await forget();
    if (!dsn.contains("127.0.0.1")) {
      EXPECT_TRUE((co_await as("new:n", "?tls=disabled")).contains("public_key_retrieval"));
    }
    EXPECT_EQ(co_await as("new:n", "?tls=disabled&public_key_retrieval=true"), "'new'");
    co_await forget();
    EXPECT_TRUE((co_await as("new:x", "?tls=disabled&public_key_retrieval=true")).contains("Access denied"));
  });
}

TEST_P(MySqlOnly, TheCertificateIsChecked) {
  const char *ca = std::getenv("QBUEM_TEST_CA");
  ASSERT_NE(ca, nullptr);
  loop.run([&]() -> Task<void> {
    const PoolConfig one{.min_size = 1, .max_size = 1};
    EXPECT_TRUE(co_await driver->pool(dsn + "?tls=verify&ca=" + ca, one)) << last_connect_error();
    EXPECT_EQ((co_await driver->pool(dsn + "?tls=verify", one)).error(), DbError::ConnectionFailed); // not one of the system's
  });
}

// ── A server that does not behave ────────────────────────────────────────────────────────────────

class Liar {
public:
  explicit Liar(std::vector<std::string> answers) : answers_(std::move(answers)) {
    listener_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(::bind(listener_, reinterpret_cast<sockaddr *>(&a), sizeof(a)), 0);
    EXPECT_EQ(::listen(listener_, 8), 0);
    socklen_t size = sizeof(a);
    (void)::getsockname(listener_, reinterpret_cast<sockaddr *>(&a), &size);
    port = ntohs(a.sin_port);
    thread_ = std::thread([this] { serve(); });
  }
  Liar(const Liar &) = delete;
  Liar &operator=(const Liar &) = delete;
  ~Liar() {
    ::shutdown(listener_, SHUT_RDWR);
    ::close(listener_);
    thread_.join();
  }
  uint16_t port = 0;

  static std::string packet(uint8_t number, std::string_view payload) {
    std::string s;
    mysql::store(s, static_cast<uint32_t>(payload.size()) | uint32_t{number} << 24U);
    return s.append(payload);
  }
  static std::string greeting() {
    using namespace std::string_literals;
    std::string p = "\x0a"s + "8.0-liar\0"s + "\1\0\0\0"s + "12345678\0"s;
    mysql::store(p, uint16_t{0xF7FF & ~0x800});
    p += "\x2d\x02\0"s;
    mysql::store(p, uint16_t{0x01FF});
    p += '\x15';
    p.append(10, '\0');
    return packet(0, p + "123456789012\0"s + "caching_sha2_password\0"s);
  }

private:
  void serve() {
    while (true) {
      const int c = ::accept(listener_, nullptr, nullptr);
      if (c < 0) return;
      const timeval limit{.tv_sec = 5, .tv_usec = 0};
      ::setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit));
      std::array<char, 4096> b{};
      for (const std::string &a : answers_) {
        // In two pieces, so that each border is met.
        const size_t half = a.size() / 2;
        (void)!::send(c, a.data(), half, 0);
        std::this_thread::sleep_for(2ms);
        (void)!::send(c, a.data() + half, a.size() - half, 0);
        if (::recv(c, b.data(), b.size(), 0) <= 0) break;
      }
      ::close(c);
    }
  }
  std::vector<std::string> answers_;
  int listener_ = -1;
  std::thread thread_;
};

TEST(MySqlLiar, NothingWorseThanAnError) {
  using namespace std::string_literals;
  const std::string ok = Liar::packet(2, "\0\0\0\2\0\0\0"s);
  const std::string ok1 = Liar::packet(1, "\0\0\0\2\0\0\0"s);
  const std::string column = "\3def\0\0\0\1a\0\x0c\x2d\0\1\0\0\0\x08\0\0\0\0\0"s;
  const auto rows = [&](const std::string &row) { return Liar::packet(1, "\1") + Liar::packet(2, column) + Liar::packet(3, row); };
  struct Case {
    std::vector<std::string> answers;
    DbError expected;
    const char *why;
  };
  const Case cases[] = {
      {{"HTTP/1.1 400 Bad Request\r\n\r\n"}, DbError::ConnectionFailed, "another protocol"},
      {{Liar::packet(0, "\x0a")}, DbError::ConnectionFailed, "a short greeting"},
      {{Liar::packet(0, "\xff\x10\x04Too many connections")}, DbError::ConnectionFailed, "full"},
      {{Liar::greeting(), Liar::packet(2, "\xfe")}, DbError::AuthenticationFailed, "an old password"},
      {{Liar::greeting(), Liar::packet(2, "\xfemysql_clear_password\0"s)}, DbError::AuthenticationFailed, "wants the password in the clear"},
      {{Liar::greeting(), Liar::packet(2, "\1\4"), Liar::packet(4, "\1no key")}, DbError::AuthenticationFailed, "a wrong key"},
      {{Liar::greeting(), Liar::packet(7, "\0\0\0\2\0\0\0"s)}, DbError::ConnectionFailed, "a wrong number"},
      {{Liar::greeting(), ok}, DbError::ConnectionFailed, "gone before the first command"},
      // From here on the connection works, and the query does not.
      {{Liar::greeting(), ok, ok1, Liar::packet(1, "")}, DbError::ConnectionLost, "an empty answer"},
      {{Liar::greeting(), ok, ok1, Liar::packet(1, "\xfb/etc/passwd")}, DbError::ConnectionLost, "wants a file"},
      {{Liar::greeting(), ok, ok1, Liar::packet(2, "\1")}, DbError::ConnectionLost, "a wrong number"},
      {{Liar::greeting(), ok, ok1, Liar::packet(1, "\xfe\xff\xff\xff\xff\xff\xff\xff\x7f")}, DbError::ConnectionLost, "too many columns"},
      {{Liar::greeting(), ok, ok1, Liar::packet(1, "\1") + Liar::packet(2, "\3de")}, DbError::ConnectionLost, "half a column"},
      {{Liar::greeting(), ok, ok1, rows("\x09zz")}, DbError::ConnectionLost, "a row that is too short"},
      {{Liar::greeting(), ok, ok1, rows("\1" "1\1" "2")}, DbError::ConnectionLost, "a row that is too long"},
      {{Liar::greeting(), ok, ok1, rows("\1" "1")}, DbError::ConnectionLost, "no end"},
      {{Liar::greeting(), ok, ok1, Liar::packet(0, "\xff\xbf\x0f#HY000idle for too long")}, DbError::ConnectionLost, "an error out of turn"},
  };
  Loop loop;
  const auto driver = make_mysql_driver();
  for (const Case &c : cases) {
    Liar liar(c.answers);
    loop.run([&]() -> Task<void> {
      const PoolConfig one{.min_size = 1, .max_size = 1, .connect_timeout_ms = 3000};
      auto pool = co_await driver->pool("mysql://u:p@127.0.0.1:" + std::to_string(liar.port) + "/d", one);
      std::error_code e = pool ? std::error_code{} : pool.error();
      if (pool) {
        auto conn = co_await (*pool)->acquire();
        auto r = co_await (*conn)->query("SELECT 1");
        e = r ? std::error_code{} : r.error();
        if (r) {
          while (co_await (*r)->next()) {}
          e = (*r)->error();
        }
        EXPECT_EQ((*conn)->state(), ConnectionState::Closed) << c.why;
      }
      EXPECT_EQ(e, c.expected) << c.why << ": " << e.message() << ": " << last_connect_error();
    });
  }
}

} // namespace
