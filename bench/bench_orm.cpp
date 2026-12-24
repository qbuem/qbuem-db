// What the ORM costs on top of the driver, with SQLite in memory: everything else takes no time.
#include <qbuem/core/dispatcher.hpp>
#include <qbuem/db/orm.hpp>
#include <qbuem/db/sqlite3_driver.hpp>

#include "meter.hpp"

#include <atomic>
#include <memory>
#include <string>
#include <thread>

using namespace qbuem;
using namespace qbuem::db;

struct User {
  int64_t id = 0;
  std::string name;
  std::string email;
  std::optional<int> age;
  double score = 0;
};

static User user(int i) {
  return {.id = i, .name = "the name of number " + std::to_string(i), .email = "u" + std::to_string(i) + "@example.com", .age = i % 90, .score = i * 0.5};
}

static Task<void> run(std::atomic<bool> &over) {
  orm::register_table<User>("users").dialect(orm::Dialect::SQLite).pk("id", &User::id).col("name", &User::name).col("email", &User::email).col("age", &User::age).col("score", &User::score);
  const auto driver = make_sqlite_driver();
  auto pool = co_await driver->pool("sqlite://:memory:?inline_us=1000000");
  if (!pool) std::abort();
  {
    auto conn = co_await (*pool)->acquire();
    IConnection &c = **conn;
    if (!co_await c.query("CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT, email TEXT, age INT, score REAL)")) std::abort();
    std::vector<User> all;
    for (int i = 1; i <= 1000; ++i) all.push_back(user(i));
    if (!co_await orm::insert_all<User>(c, all)) std::abort();
    for (int i = 0; i < 1000; ++i) (void)co_await orm::find<User>(c, 7);
    {
      Meter m("driver: one row by its key", 100000);
      for (int i = 0; i < 100000; ++i) {
        m.begin();
        const Value id[] = {7};
        auto r = co_await c.query("SELECT id, name, email, age, score FROM users WHERE id = ?", id);
        const IRow *row = co_await (*r)->next();
        User u{.id = row->get(uint16_t{0}).get<int64_t>(), .name = std::string(row->get(uint16_t{1}).get<std::string_view>()),
               .email = std::string(row->get(uint16_t{2}).get<std::string_view>()), .age = static_cast<int>(row->get(uint16_t{3}).get<int64_t>()),
               .score = row->get(uint16_t{4}).get<double>()};
        (void)co_await (*r)->next();
        if (u.id != 7) std::abort();
        m.end();
      }
    }
    {
      Meter m("orm: find", 100000);
      for (int i = 0; i < 100000; ++i) {
        m.begin();
        auto u = co_await orm::find<User>(c, 7);
        if (!u || (*u)->id != 7) std::abort();
        m.end();
      }
    }
    {
      Meter m("driver: 1000 rows", 5000);
      for (int i = 0; i < 5000; ++i) {
        m.begin();
        std::vector<User> users;
        auto r = co_await c.query("SELECT id, name, email, age, score FROM users");
        while (const IRow *row = co_await (*r)->next())
          users.push_back({.id = row->get(uint16_t{0}).get<int64_t>(), .name = std::string(row->get(uint16_t{1}).get<std::string_view>()),
                           .email = std::string(row->get(uint16_t{2}).get<std::string_view>()), .age = static_cast<int>(row->get(uint16_t{3}).get<int64_t>()),
                           .score = row->get(uint16_t{4}).get<double>()});
        if (users.size() != 1000) std::abort();
        m.end();
      }
    }
    {
      Meter m("orm: 1000 rows", 5000);
      for (int i = 0; i < 5000; ++i) {
        m.begin();
        auto users = co_await orm::select<User>(c, orm::meta<User>().sql_select_all());
        if (!users || users->size() != 1000) std::abort();
        m.end();
      }
    }
    auto tx = co_await c.begin();
    User u = user(7);
    {
      Meter m("orm: update, in a transaction", 100000);
      for (int i = 0; i < 100000; ++i) {
        m.begin();
        u.score = i;
        if (!co_await orm::update(c, u)) std::abort();
        m.end();
      }
    }
    {
      Meter m("orm: insert, in a transaction", 100000);
      for (int i = 0; i < 100000; ++i) {
        m.begin();
        if (!co_await orm::insert(c, u)) std::abort();
        m.end();
      }
    }
    (void)co_await (*tx)->rollback();
  }
  over = true;
}

int main() {
  Dispatcher loop(1);
  std::jthread thread([&] { loop.run(); });
  std::atomic<bool> over{false};
  loop.spawn(run(over));
  while (!over) std::this_thread::sleep_for(std::chrono::milliseconds(5));
  loop.stop();
}
