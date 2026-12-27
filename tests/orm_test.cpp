// The ORM, with_transaction() and the migrations, with each database.
#include "on_reactor.hpp"

#include <qbuem/db/migration/migrator.hpp>
#include <qbuem/db/mysql_driver.hpp>
#include <qbuem/db/orm.hpp>
#include <qbuem/db/postgresql_driver.hpp>
#include <qbuem/db/sqlite3_driver.hpp>
#include <qbuem/db/transaction.hpp>

#include <filesystem>

using namespace dbtest;
using orm::Dialect;

namespace {

enum class Color : uint8_t { Red = 1, Green = 2 };
struct Item {
  int64_t id = 0;
  std::string name;
  std::optional<int> count;
  double price = 0;
  bool is_new = false;
  Color color = Color::Red;
  std::vector<uint8_t> data;
  std::string state = "?";
};
struct Named {
  std::string key;
  std::string text;
};
struct Only {
  int64_t id = 0;
};

orm::TableMeta<Item> &item(Dialect d) {
  return orm::register_table<Item>("item")
      .pk("id", &Item::id)
      .col("name", &Item::name)
      .col("count", &Item::count)
      .col_server_default("state", &Item::state)
      .col("price", &Item::price)
      .col("is_new", &Item::is_new)
      .col("color", &Item::color)
      .col("data", &Item::data)
      .dialect(d); // last: everything has to be made anew
}

struct Server {
  const char *name;
  const char *variable; ///< With the DSN.
  Dialect dialect;
  const char *create;
};
void PrintTo(const Server &s, std::ostream *o) { *o << s.name; }

class Orm : public testing::TestWithParam<Server> {
protected:
  void SetUp() override {
    if (GetParam().variable != nullptr) dsn = server(GetParam().variable);
    else dsn = "sqlite://" + (std::filesystem::temp_directory_path() / ("qbuem-orm-" + std::to_string(getpid()) + "-" + std::to_string(++files) + ".db")).string();
  }
  void TearDown() override {
    if (GetParam().variable != nullptr) return;
    for (const char *end : {"", "-wal", "-shm"}) std::filesystem::remove(dsn.substr(9) + end);
  }
  Task<std::unique_ptr<IConnectionPool>> open() const {
    const std::string_view s = dsn;
    const auto driver = s.starts_with("sqlite") ? make_sqlite_driver() : s.starts_with("postgres") ? make_postgresql_driver() : make_mysql_driver();
    auto r = co_await driver->pool(dsn);
    EXPECT_TRUE(r) << last_connect_error();
    co_return r ? std::move(*r) : nullptr;
  }
  static inline int files = 0; // each test has one of its own: the one before may not be closed yet
  std::string dsn;
  Loop loop{2};
};

INSTANTIATE_TEST_SUITE_P(
    With, Orm,
    testing::Values(Server{"PostgreSQL", "QBUEM_TEST_PG", Dialect::PostgreSQL,
                           "CREATE TABLE item(state TEXT DEFAULT 'made', id BIGSERIAL PRIMARY KEY, name TEXT UNIQUE, count INT, price NUMERIC(10,2), is_new BOOLEAN, color SMALLINT, data BYTEA)"},
                    Server{"MySQL", "QBUEM_TEST_MYSQL", Dialect::MySQL,
                           "CREATE TABLE item(state VARCHAR(9) DEFAULT 'made', id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(200) UNIQUE, count INT, price DECIMAL(10,2), is_new BOOLEAN, color SMALLINT, data BLOB)"},
                    Server{"MariaDB", "QBUEM_TEST_MARIADB", Dialect::MySQL,
                           "CREATE TABLE item(state VARCHAR(9) DEFAULT 'made', id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(200) UNIQUE, count INT, price DECIMAL(10,2), is_new BOOLEAN, color SMALLINT, data BLOB)"},
                    Server{"SQLite", nullptr, Dialect::SQLite,
                           "CREATE TABLE item(state TEXT DEFAULT 'made', id INTEGER PRIMARY KEY, name TEXT UNIQUE, count INT, price REAL, is_new BOOLEAN, color SMALLINT, data BLOB)"}),
    [](const auto &i) { return i.param.name; });

} // namespace

// ─── SQL ─────────────────────────────────────────────────────────────────────

TEST(OrmSql, OfEachDialect) {
  const auto &pg = item(Dialect::PostgreSQL);
  const std::string all = "id, name, count, state, price, is_new, color, data";
  EXPECT_EQ(pg.sql_select_all(), "SELECT " + all + " FROM item");
  EXPECT_EQ(pg.sql_insert(), "INSERT INTO item(name, count, price, is_new, color, data) VALUES ($1, $2, $3, $4, $5, $6) RETURNING " + all);
  EXPECT_EQ(pg.sql_insert(false), "INSERT INTO item(name, count, price, is_new, color, data) VALUES ($1, $2, $3, $4, $5, $6)");
  EXPECT_EQ(pg.sql_upsert_pk(false), "INSERT INTO item(id, name, count, price, is_new, color, data) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (id) DO UPDATE SET "
                                     "name = EXCLUDED.name, count = EXCLUDED.count, price = EXCLUDED.price, is_new = EXCLUDED.is_new, color = EXCLUDED.color, data = EXCLUDED.data");
  EXPECT_EQ(pg.sql_update_pk(false), "UPDATE item SET name = $1, count = $2, price = $3, is_new = $4, color = $5, data = $6 WHERE id = $7");
  EXPECT_EQ(pg.sql_delete_pk(), "DELETE FROM item WHERE id = $1");
  EXPECT_EQ(pg.sql_update_col_pk("name", false), "UPDATE item SET name = $1 WHERE id = $2");
  EXPECT_TRUE(pg.sql_insert_batch(20, false).ends_with("($115, $116, $117, $118, $119, $120)")); // more than 64
  EXPECT_EQ(pg.sql_select_where_in("id", 2, 3), pg.sql_select_all() + " WHERE id IN ($3, $4)");
  EXPECT_EQ(pg.sql_count_where_in("id", 0), "SELECT COUNT(*) FROM item WHERE id IN (NULL)");
  EXPECT_EQ(pg.sql_select_where_paged("name"), pg.sql_select_all() + " WHERE name = $1 LIMIT $2 OFFSET $3");
  EXPECT_EQ(pg.sql_select_ordered("name", "id", 1, orm::SortOrder::Desc), pg.sql_select_all() + " WHERE name = $1 ORDER BY id DESC");
  const std::string_view two[] = {"a", "b"};
  EXPECT_EQ(pg.sql_select_where_multi(two, 2), pg.sql_select_all() + " WHERE a = $2 AND b = $3");
  EXPECT_THROW((void)pg.sql_select_where_multi({}), std::invalid_argument);
  EXPECT_THROW((void)pg.sql_insert_batch(0), std::invalid_argument);
  EXPECT_THROW((void)pg.sql_insert_batch(pg.max_batch() + 1), std::invalid_argument);

  const auto &my = item(Dialect::MySQL);
  EXPECT_EQ(my.sql_insert(), "INSERT INTO item(name, count, price, is_new, color, data) VALUES (?, ?, ?, ?, ?, ?)");
  EXPECT_TRUE(my.sql_upsert_pk().starts_with("INSERT INTO item(id, name, count, price, is_new, color, data) VALUES (?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE name = VALUES(name), "));
  const auto &lite = item(Dialect::SQLite);
  EXPECT_FALSE(lite.sql_insert().contains("RETURNING"));
  EXPECT_TRUE(lite.sql_insert(true).ends_with("RETURNING " + all));
  EXPECT_EQ(lite.bind_insert(Item{}).size(), 6U);
  EXPECT_EQ(lite.bind_upsert(Item{}).size(), 7U);
  EXPECT_EQ(lite.bind_update(Item{}).size(), 7U);

  const auto &only = orm::register_table<Only>("only").pk("id", &Only::id);
  EXPECT_EQ(only.sql_upsert_pk(false), "INSERT INTO only(id) VALUES ($1) ON CONFLICT (id) DO NOTHING");
  EXPECT_EQ(only.sql_insert(), "");
}

TEST(OrmSql, Names) {
  const auto &m = item(Dialect::PostgreSQL);
  for (const char *bad : {"", "a b", "email = 1 OR 1=1", "a;DROP TABLE x--", "(SELECT 1)", "a)", "1a", "a.", ".a", "\"a", "\"a\"b\"", "\"\"", "a'"}) {
    EXPECT_THROW((void)m.sql_select_where(bad), std::invalid_argument) << bad;
    EXPECT_THROW((void)m.sql_select_all_ordered(bad), std::invalid_argument) << bad;
    EXPECT_THROW((void)orm::TableMeta<Item>(bad), std::invalid_argument) << bad;
    EXPECT_THROW((void)orm::TableMeta<Item>("t").col(bad, &Item::name), std::invalid_argument) << bad;
  }
  for (const char *good : {"a", "_a1", "public.a", "\"order\"", "`order`", "\"s\".\"t\""}) EXPECT_NO_THROW((void)m.sql_select_where(good)) << good;
  EXPECT_THROW((void)orm::TableMeta<Item>("t").pk("a", &Item::id).pk("b", &Item::id), std::invalid_argument);
}

TEST(OrmSql, Conversions) {
  EXPECT_EQ(orm::from_value<double>("12.50"), 12.5);
  EXPECT_EQ(orm::from_value<double>(3), 3.0);
  EXPECT_EQ(orm::from_value<int>("-7"), -7);
  EXPECT_EQ(orm::from_value<int>(4.0), 4);
  EXPECT_EQ(orm::from_value<bool>(1), true);
  EXPECT_EQ(orm::from_value<int16_t>(-32768), -32768);
  EXPECT_EQ(orm::from_value<std::string>(17), "17");
  EXPECT_EQ(orm::from_value<Color>(2), Color::Green);
  EXPECT_EQ(orm::from_value<int>(null), 0);
  EXPECT_EQ(orm::from_value_opt<int>(null), std::nullopt);
  EXPECT_THROW((void)orm::from_value<int16_t>(32768), std::range_error);
  EXPECT_THROW((void)orm::from_value<uint8_t>(-1), std::range_error);
  EXPECT_THROW((void)orm::from_value<int>(4.5), std::range_error);
  EXPECT_THROW((void)orm::from_value<int64_t>(1e300), std::range_error);
  EXPECT_THROW((void)orm::from_value<int64_t>("18446744073709551615"), std::range_error);
  EXPECT_THROW((void)orm::from_value<int>("7 "), std::range_error);
  EXPECT_THROW((void)orm::from_value<bool>(2), std::range_error);
  EXPECT_THROW((void)orm::from_value<double>("x"), std::range_error);
}

// ─── Rows ────────────────────────────────────────────────────────────────────

TEST_P(Orm, ThereAndBack) {
  item(GetParam().dialect);
  loop.run([&]() -> Task<void> {
    auto pool = co_await open();
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_TRUE(co_await c.query("DROP TABLE IF EXISTS item"));
    EXPECT_TRUE(co_await c.query(GetParam().create));
    Item a{.id = 0, .name = "first", .count = std::nullopt, .price = 2.25, .is_new = true, .color = Color::Green, .data = {0, 200, 7}, .state = ""};
    const auto r = co_await orm::insert(c, a);
    EXPECT_TRUE(r) << r.error().message() << c.error_message();
    EXPECT_GT(a.id, 0);
    auto found = co_await orm::find<Item>(c, a.id);
    if (!found || !*found) {
      ADD_FAILURE() << (found ? "nothing" : found.error().message());
      co_return;
    }
    const Item &b = **found;
    EXPECT_EQ(b.id, a.id);
    EXPECT_EQ(b.name, "first");
    EXPECT_EQ(b.count, std::nullopt);
    EXPECT_EQ(b.price, 2.25);
    EXPECT_TRUE(b.is_new);
    EXPECT_EQ(b.color, Color::Green);
    EXPECT_EQ(b.data, a.data);
    EXPECT_EQ(b.state, "made");
    EXPECT_FALSE((co_await orm::find<Item>(c, int64_t{999999})).value().has_value());

    a.count = 5;
    a.name = "second";
    EXPECT_TRUE((co_await orm::update(c, a)).value_or(false));
    EXPECT_EQ((co_await orm::find<Item>(c, a.id)).value()->count, 5);
    Item none = a;
    none.id = 999999;
    none.name = "none";
    EXPECT_FALSE((co_await orm::update(c, none)).value_or(true));
    // Twice with the same key: one row.
    none.count = 1;
    EXPECT_TRUE(co_await orm::upsert(c, none));
    none.count = 2;
    EXPECT_TRUE(co_await orm::upsert(c, none));
    EXPECT_EQ((co_await orm::find<Item>(c, none.id)).value()->count, 2);
    EXPECT_TRUE((co_await orm::remove(c, none)).value_or(false));
    EXPECT_FALSE((co_await orm::remove(c, none)).value_or(true));

    std::vector<Item> many;
    for (int i = 0; i < 2500; ++i) {
      many.emplace_back();
      many.back().name = "item " + std::to_string(i);
      many.back().count = i;
    }
    EXPECT_EQ((co_await orm::insert_all<Item>(c, many)).value_or(0), 2500U);
    const auto &m = orm::meta<Item>();
    const std::vector<int> wanted = {3, 5, 8};
    auto some = co_await orm::select<Item>(c, m.sql_select_where_in("count", wanted.size()) + " ORDER BY id", m.bind_in(wanted));
    EXPECT_EQ(some.value_or(std::vector<Item>{}).size(), 4U); // "second" has 5 as well
    EXPECT_EQ((co_await orm::select<Item>(c, m.sql_select_where_in("count", 0))).value_or(std::vector<Item>(1)).size(), 0U);
    // Columns in another order, and not all of them.
    some = co_await orm::select<Item>(c, "SELECT price, name FROM item WHERE name = 'second'");
    EXPECT_TRUE(some && some->size() == 1 && some->front().name == "second" && some->front().price == 2.25 && some->front().id == 0);
    EXPECT_EQ((co_await orm::select<Item>(c, "SELECT 'x' AS price")).error(), DbError::InvalidArgument);
    EXPECT_EQ((co_await orm::select<Item>(c, "SELECT nothing FROM item")).error(), DbError::QueryFailed);
    EXPECT_EQ((co_await orm::insert(c, a)).error(), DbError::UniqueViolation);

    EXPECT_TRUE(co_await c.query("DROP TABLE IF EXISTS named"));
    EXPECT_TRUE(co_await c.query("CREATE TABLE named(k VARCHAR(40) PRIMARY KEY, text VARCHAR(40))"));
    orm::register_table<Named>("named").dialect(GetParam().dialect).pk_given("k", &Named::key).col("text", &Named::text);
    Named n{.key = "a key", .text = "x"};
    EXPECT_TRUE(co_await orm::insert(c, n));
    EXPECT_EQ((co_await orm::find<Named>(c, std::string("a key"))).value()->text, "x");
    EXPECT_EQ((co_await orm::find<Named>(c, std::string_view("a key"))).value()->text, "x");
    EXPECT_TRUE(co_await c.query("DROP TABLE item"));
    EXPECT_TRUE(co_await c.query("DROP TABLE named"));
  });
}

TEST_P(Orm, TransactionsAreTriedAgain) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open();
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_TRUE(co_await c.query("DROP TABLE IF EXISTS counter"));
    EXPECT_TRUE(co_await c.query("CREATE TABLE counter(n INT)"));
    int calls = 0;
    auto r = co_await with_transaction(c, [&](ITransaction &tx) -> Task<Result<int>> {
      EXPECT_TRUE(co_await tx.execute("INSERT INTO counter VALUES (1)"));
      if (++calls < 3) co_return std::unexpected(make_error_code(DbError::Deadlock));
      co_return 42;
    });
    EXPECT_EQ(r.value_or(0), 42);
    EXPECT_EQ(calls, 3);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM counter"), "i1");
    calls = 0;
    auto bad = co_await with_transaction(c, [&](ITransaction &tx) -> Task<Result<void>> {
      ++calls;
      EXPECT_TRUE(co_await tx.execute("INSERT INTO counter VALUES (1)"));
      co_return std::unexpected(make_error_code(DbError::UniqueViolation));
    });
    EXPECT_EQ(bad.error(), DbError::UniqueViolation);
    EXPECT_EQ(calls, 1);
    bool thrown = false;
    try {
      (void)co_await with_transaction(c, [&](ITransaction &tx) -> Task<Result<void>> {
        EXPECT_TRUE(co_await tx.execute("INSERT INTO counter VALUES (1)"));
        throw std::runtime_error("x");
        co_return Result<void>{};
      });
    } catch (const std::runtime_error &) {
      thrown = true;
    }
    EXPECT_TRUE(thrown);
    EXPECT_EQ(co_await all(c, "SELECT count(*) FROM counter"), "i1");
    // Real ones: everybody reads and then writes the same row.
    std::vector<Task<void>> tasks;
    int failed = 0;
    for (int i = 0; i < 8; ++i) {
      tasks.push_back([](IConnectionPool &p, int &f) -> Task<void> {
        for (int k = 0; k < 10; ++k) {
          auto one = co_await p.acquire();
          auto done = co_await with_transaction(**one, [&](ITransaction &tx) -> Task<Result<void>> {
            const std::string n = co_await dbtest::all(**one, "SELECT n FROM counter");
            if (!n.starts_with("i")) co_return std::unexpected(make_error_code(DbError::SerializationFailure));
            const Value next[] = {std::stoi(n.substr(1)) + 1};
            if (auto x = co_await tx.execute("UPDATE counter SET n = $1", next); !x) co_return std::unexpected(x.error());
            co_return Result<void>{};
          }, IsolationLevel::Serializable, 100);
          if (!done) ++f;
        }
      }(*pool, failed));
      tasks.back().start();
    }
    for (auto &t : tasks) co_await t;
    EXPECT_EQ(failed, 0);
    EXPECT_EQ(co_await all(c, "SELECT n FROM counter"), "i81");
    EXPECT_TRUE(co_await c.query("DROP TABLE counter"));
  }, 120s);
}

/// The server hears of a transaction together with its first statement, whatever that is.
TEST_P(Orm, FirstStatements) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open();
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    EXPECT_TRUE(co_await c.query("DROP TABLE IF EXISTS firsts"));
    EXPECT_TRUE(co_await c.query("CREATE TABLE firsts(n INT PRIMARY KEY)"));
    std::string many = "INSERT INTO firsts VALUES (1)";
    for (int i = 2; i <= 5000; ++i) many += ",(" + std::to_string(i) + ")";
    EXPECT_TRUE(co_await c.query(many));
    const std::string count = "SELECT count(*) FROM firsts";
    for (int round = 0; round < 3; ++round) { // the third time everything is prepared
      const Value one[] = {-1};
      const Value there[] = {7};
      { // none
        auto tx = co_await c.begin();
        EXPECT_TRUE(tx);
        EXPECT_EQ(c.state(), ConnectionState::Transaction);
        EXPECT_TRUE(co_await (*tx)->commit());
        EXPECT_EQ(c.state(), ConnectionState::Idle);
        tx = co_await c.begin();
        EXPECT_TRUE(co_await (*tx)->rollback());
        tx = co_await c.begin();
      }
      EXPECT_EQ(c.state(), ConnectionState::Idle);
      { // a change, and nobody ends it
        auto tx = co_await c.begin(IsolationLevel::Serializable);
        EXPECT_EQ((co_await (*tx)->execute("INSERT INTO firsts VALUES ($1)", one)).value_or(0), 1U);
      }
      EXPECT_EQ(co_await all(c, count), "i5000");
      { // rows, all of them and only one
        auto tx = co_await c.begin(IsolationLevel::RepeatableRead);
        {
          auto r = co_await c.query("SELECT n FROM firsts ORDER BY n");
          int n = 0;
          EXPECT_TRUE(r);
          if (r)
            while (co_await (*r)->next()) ++n;
          EXPECT_EQ(n, 5000);
        }
        EXPECT_EQ((co_await (*tx)->execute("DELETE FROM firsts WHERE n = $1", there)).value_or(0), 1U);
        EXPECT_TRUE(co_await (*tx)->rollback());
        tx = co_await c.begin();
        {
          auto r = co_await c.query("SELECT n FROM firsts ORDER BY n");
          const IRow *first = nullptr;
          if (r) first = co_await (*r)->next();
          EXPECT_NE(first, nullptr);
        }
        EXPECT_EQ((co_await (*tx)->execute("DELETE FROM firsts WHERE n = $1", there)).value_or(0), 1U);
        EXPECT_TRUE(co_await (*tx)->rollback());
      }
      EXPECT_EQ(co_await all(c, count), "i5000");
      { // one that fails, and the next one is still not on its own
        auto tx = co_await c.begin();
        EXPECT_EQ((co_await (*tx)->execute("INSERT INTO firsts VALUES ($1)", there)).error(), DbError::UniqueViolation);
        (void)co_await (*tx)->execute("INSERT INTO firsts VALUES ($1)", one);
        EXPECT_TRUE(co_await (*tx)->rollback());
        tx = co_await c.begin();
        EXPECT_EQ((co_await (*tx)->execute("NONSENSE")).error(), DbError::QueryFailed);
        (void)co_await (*tx)->execute("INSERT INTO firsts VALUES ($1)", one);
        EXPECT_TRUE(co_await (*tx)->rollback());
      }
      EXPECT_EQ(co_await all(c, count), "i5000");
      { // a savepoint
        auto tx = co_await c.begin();
        EXPECT_TRUE(co_await (*tx)->savepoint("a"));
        EXPECT_TRUE(co_await (*tx)->execute("INSERT INTO firsts VALUES ($1)", one));
        EXPECT_TRUE(co_await (*tx)->rollback_to("a"));
        EXPECT_TRUE(co_await (*tx)->execute("INSERT INTO firsts VALUES (-2)"));
        EXPECT_TRUE(co_await (*tx)->rollback());
      }
      { // a statement that is prepared for it, and one that is dropped while it runs
        auto tx = co_await c.begin();
        {
          auto st = co_await c.prepare("INSERT INTO firsts VALUES ($1) /* " + std::to_string(round) + " */");
          EXPECT_TRUE(st);
          if (st) {
            EXPECT_TRUE(co_await (*st)->execute_dml(one));
          }
        }
        EXPECT_TRUE(co_await (*tx)->rollback());
        tx = co_await c.begin();
        {
          auto q = (*tx)->execute("INSERT INTO firsts VALUES ($1)", one);
          q.start();
        }
      }
      EXPECT_EQ(co_await all(c, count), "i5000");
      { // the rows are still open when the transaction begins
        auto r = co_await c.query("SELECT n FROM firsts WHERE n < 600 ORDER BY n");
        const IRow *first = nullptr;
        if (r) first = co_await (*r)->next();
        EXPECT_NE(first, nullptr);
        auto tx = co_await c.begin();
        EXPECT_TRUE(tx);
        if (tx) {
          EXPECT_TRUE(co_await (*tx)->execute("INSERT INTO firsts VALUES ($1)", one));
          EXPECT_TRUE(co_await (*tx)->rollback());
        }
        int n = 1;
        while (co_await (*r)->next()) ++n;
        EXPECT_EQ(n, 599);
      }
      EXPECT_EQ(co_await all(c, count), "i5000");
    }
    EXPECT_TRUE(co_await c.query("DROP TABLE firsts"));
  });
}

// ─── Migrations ──────────────────────────────────────────────────────────────

TEST(Migration, SplitSql) {
  using V = std::vector<std::string_view>;
  const auto split = [](std::string_view s, bool b = false) { return migration::split_sql(s, b); };
  EXPECT_EQ(split(""), V{});
  EXPECT_EQ(split(" ; -- a\n;/* b; */ ;"), V{});
  EXPECT_EQ(split("a;b"), (V{"a", "b"}));
  EXPECT_EQ(split("a 'x;''y;' \";\" `;` ; b -- ;\n ; c /* ; */"), (V{"a 'x;''y;' \";\" `;` ", " b -- ;\n ", " c /* ; */"}));
  EXPECT_EQ(split("a '\\'; b"), (V{"a '\\'", " b"}));
  EXPECT_EQ(split("a '\\'; b' ; c", true), (V{"a '\\'; b' ", " c"}));
  EXPECT_EQ(split("a E'\\'; b' ; c"), (V{"a E'\\'; b' ", " c"}));
  EXPECT_EQ(split("f $$ a; b $$; g $x$ ; $$ ; $x$; h $1; i"), (V{"f $$ a; b $$", " g $x$ ; $$ ; $x$", " h $1", " i"}));
  EXPECT_EQ(split("a # ; it's\n; b", true), (V{"a # ; it's\n", " b"}));
  EXPECT_EQ(split("a 'not closed; b"), V{"a 'not closed; b"});
  EXPECT_EQ(split("a $$ not closed; b"), V{"a $$ not closed; b"});
  EXPECT_EQ(split("/*!40101 SET x */; a", true), (V{"/*!40101 SET x */", " a"}));
  const std::string_view trigger = "CREATE TEMP TRIGGER t AFTER INSERT ON a BEGIN UPDATE b SET x = CASE WHEN 1 THEN 2 END; DELETE FROM c; END";
  EXPECT_EQ(split(std::string(trigger) + "; SELECT 1"), (V{trigger, " SELECT 1"}));
  const std::string_view procedure = "CREATE DEFINER=`a`@`b` PROCEDURE p() BEGIN DECLARE i INT; WHILE i < 3 DO IF i THEN SET i = 1; END IF; BEGIN END; END WHILE; CASE i WHEN 1 THEN SELECT 1; END CASE; END";
  EXPECT_EQ(split(std::string(procedure) + ";\nSELECT 1;", true), (V{procedure, "\nSELECT 1"}));
  EXPECT_EQ(split("CREATE TRIGGER t BEFORE INSERT ON a FOR EACH ROW SET NEW.x = 1; b", true).size(), 2U);
  EXPECT_EQ(split("CREATE TABLE event(begin INT); b").size(), 2U);
  EXPECT_EQ(split("BEGIN; a; END; b").size(), 4U);
}

TEST_P(Orm, Migrations) {
  loop.run([&]() -> Task<void> {
    auto pool = co_await open();
    auto conn = co_await pool->acquire();
    IConnection &c = **conn;
    for (const char *t : {"m_one", "m_two", "m_half", "__schema_migrations"}) EXPECT_TRUE(co_await c.query(std::string("DROP TABLE IF EXISTS ") + t));
    std::vector<migration::Migration> list = {
        {.version = 2, .description = "a second; with 'quotes'", .up = "ALTER TABLE m_one ADD COLUMN b INT; CREATE TABLE m_two(a INT);", .down = "DROP TABLE m_two; ALTER TABLE m_one DROP COLUMN b"},
        {.version = 1, .description = "first", .up = "-- the first;\nCREATE TABLE m_one(a INT);", .down = "DROP TABLE m_one"},
    };
    migration::MigrationRunner runner(list, c);
    auto r = co_await runner.migrate_to(1);
    EXPECT_TRUE(r && r->applied == 1 && r->latest == 1) << (runner.failure() ? runner.failure()->message : "");
    r = co_await runner.migrate();
    EXPECT_TRUE(r && r->applied == 1 && r->skipped == 1 && r->latest == 2) << (runner.failure() ? runner.failure()->message : "");
    r = co_await runner.migrate();
    EXPECT_TRUE(r && r->applied == 0 && r->skipped == 2);
    EXPECT_EQ(co_await all(c, "SELECT a, b FROM m_one"), "");
    auto status = co_await runner.status();
    EXPECT_TRUE(status && status->size() == 2 && (*status)[1].applied && (*status)[1].applied_at.value_or("").starts_with("20"));
    EXPECT_TRUE((co_await runner.is_applied(2)).value_or(false));

    // One that fails in its second statement.
    list.push_back({.version = 3, .description = "bad", .up = "CREATE TABLE m_half(a INT); CREATE TABLE m_half(a INT)", .down = ""});
    migration::MigrationRunner third(list, c);
    r = co_await third.migrate();
    EXPECT_FALSE(r);
    const bool commits_itself = GetParam().dialect == Dialect::MySQL;
    if (third.failure()) {
      EXPECT_EQ(third.failure()->version, 3U);
      EXPECT_EQ(third.failure()->statement, 2U);
      EXPECT_NE(third.failure()->message.find("m_half"), std::string::npos);
      EXPECT_EQ(third.failure()->is_partial, commits_itself);
    } else {
      ADD_FAILURE();
    }
    EXPECT_EQ((co_await c.query("SELECT * FROM m_half")).has_value(), commits_itself);
    EXPECT_EQ((co_await third.current_version()).value_or(0), 2U);
    // Without a way back nothing is undone, not even the others.
    EXPECT_TRUE(co_await c.query("DROP TABLE IF EXISTS m_half"));
    list.back().up = "CREATE TABLE m_half(a INT)";
    list.back().transaction = false;
    migration::MigrationRunner fourth(list, c);
    EXPECT_TRUE(co_await fourth.migrate());
    EXPECT_EQ((co_await fourth.rollback()).error(), migration::migration_error(5));
    EXPECT_EQ((co_await fourth.rollback_to(0)).error(), migration::migration_error(5));
    EXPECT_EQ((co_await fourth.current_version()).value_or(0), 3U);
    EXPECT_EQ((co_await runner.rollback()).error(), migration::migration_error(4)); // this one does not know the third
    EXPECT_TRUE(co_await c.query("DELETE FROM __schema_migrations WHERE version = 3"));
    EXPECT_TRUE(co_await runner.rollback());
    EXPECT_FALSE(co_await c.query("SELECT b FROM m_one"));
    EXPECT_TRUE(co_await runner.rollback_to(0));
    EXPECT_EQ((co_await runner.current_version()).value_or(9), 0U);
    EXPECT_TRUE(co_await runner.rollback()); // nothing to do

    list.push_back(list.front());
    EXPECT_EQ((co_await migration::MigrationRunner(list, c).migrate()).error(), migration::migration_error(6));

    // Many at the same time, from nothing.
    for (int round = 0; round < 5; ++round) {
      for (const char *t : {"m_one", "m_two", "m_half", "__schema_migrations"}) EXPECT_TRUE(co_await c.query(std::string("DROP TABLE IF EXISTS ") + t));
      const std::vector<migration::Migration> good(list.begin(), list.begin() + 2);
      uint32_t applied = 0;
      std::vector<Task<void>> tasks;
      for (int i = 0; i < 6; ++i) {
        tasks.push_back([](IConnectionPool &p, const std::vector<migration::Migration> &l, uint32_t &n) -> Task<void> {
          auto one = co_await p.acquire();
          migration::MigrationRunner mine(l, **one);
          auto done = co_await mine.migrate();
          EXPECT_TRUE(done) << (mine.failure() ? mine.failure()->error.message() + ": " + mine.failure()->message : "");
          if (done) n += done->applied;
        }(*pool, good, applied));
        tasks.back().start();
      }
      for (auto &t : tasks) co_await t;
      EXPECT_EQ(applied, 2U);
    }
    for (const char *t : {"m_one", "m_two", "__schema_migrations"}) EXPECT_TRUE(co_await c.query(std::string("DROP TABLE IF EXISTS ") + t));
  }, 120s);
}
