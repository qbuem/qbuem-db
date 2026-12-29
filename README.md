# qbuem-db

PostgreSQL, MySQL and MariaDB, SQLite and Redis for C++23 coroutines on
[qbuem-stack](https://github.com/qbuem/qbuem-stack), with a small ORM and migrations.
No driver blocks the thread that calls it.

<!-- cpp-all:
struct User { int64_t id; std::string email; std::optional<int> age; std::string created_at; };
-->
<!-- cpp-top: using namespace qbuem::db; -->
```cpp
Task<Result<std::string>> name_of(IConnectionPool &pool, int64_t id) {
  auto conn = co_await pool.acquire();
  if (!conn) co_return std::unexpected(conn.error());
  const Value params[] = {id};
  auto rows = co_await (*conn)->query("SELECT name FROM users WHERE id = $1", params);
  if (!rows) co_return std::unexpected(rows.error());
  const IRow *row = co_await (*rows)->next();
  if (row == nullptr) co_return std::string("nobody");
  co_return std::string(row->get("name").get<std::string_view>());
}
```

| Component | Header | Needs |
|---|---|---|
| `qbuem-db::postgresql_driver` | [`postgresql_driver.hpp`](include/qbuem/db/postgresql_driver.hpp) | nothing: it speaks the protocol itself. Tested with PostgreSQL 17 |
| `qbuem-db::mysql_driver` | [`mysql_driver.hpp`](include/qbuem/db/mysql_driver.hpp) | nothing. Tested with MySQL 8.4 and MariaDB 11.4 |
| `qbuem-db::redis_client` | [`redis_client.hpp`](include/qbuem/db/redis_client.hpp) | nothing. Tested with Redis 7 |
| `qbuem-db::sqlite3_driver` | [`sqlite3_driver.hpp`](include/qbuem/db/sqlite3_driver.hpp) | SQLite 3.37 or later |
| `qbuem-db::orm` | [`orm.hpp`](include/qbuem/db/orm.hpp) | header only |
| `qbuem-db::migration` | [`migrator.hpp`](include/qbuem/db/migration/migrator.hpp) | header only |

TLS needs OpenSSL 3; without it, or with `-DQBUEM_DB_TLS=OFF`, everything else is there. `qbuem-db::tls` has it for programs too:
[`tls.hpp`](tls/include/qbuem/db/tls.hpp) gives a `FetchClient` https. Each header begins with the whole documentation of its component: DSN, types,
limits.

## When to use it, and when not

**Good for** servers on qbuem-stack in which many coroutines share a few threads and
connections: a query costs few allocations, a slow one holds up nobody else, and the same
interface serves four databases.

**Not good for**

- programs that are not built on qbuem-stack. The drivers need its reactor.
- one query after the other with nothing else to do. A blocking library saves the wait for an event:
  about 1 µs with libpq and libmysqlclient, 0.2 µs with SQLite.
- Windows; COPY of PostgreSQL; Kerberos; Redis Cluster and Sentinel. None of these is there.
- SQLite where only throughput of small commits counts. Another thread does them here: that keeps
  the reactor free, but one takes 30 µs in place of 4.

## Install

```cmake
include(FetchContent)
FetchContent_Declare(qbuem_db GIT_REPOSITORY https://github.com/qbuem/qbuem-db.git GIT_TAG v3.0.0)
FetchContent_MakeAvailable(qbuem_db)
target_link_libraries(app PRIVATE qbuem-db::postgresql_driver qbuem-db::orm)
```

or, once it is installed, `find_package(qbuem-db 3 REQUIRED COMPONENTS postgresql_driver orm)`.
qbuem-stack 4.2 or later is taken from the project if it has it, then from the system, and is fetched otherwise.
Linux and macOS; GCC 13, Clang 18, Apple clang, or newer. `-DQBUEM_DB_MYSQL=OFF` and the like leave out what
you do not need.

## Connect and ask

<!-- cpp-top: using namespace qbuem::db; -->
```cpp
Task<Result<void>> example() {
  const auto driver = make_postgresql_driver(); // or make_mysql_driver(), make_sqlite_driver()
  auto pool = co_await driver->pool("postgresql://shop:secret@db.example.com/shop?sslmode=verify-full", {.max_size = 8});
  if (!pool) {
    std::cerr << last_connect_error() << '\n'; // what the server said
    co_return std::unexpected(pool.error());
  }
  auto conn = co_await (*pool)->acquire(); // waits if all are in use, and goes back by itself
  if (!conn) co_return std::unexpected(conn.error());

  const Value params[] = {"%@example.com", 100};
  auto rows = co_await (*conn)->query("SELECT id, email FROM users WHERE email LIKE $1 LIMIT $2", params);
  if (!rows) co_return std::unexpected(rows.error());
  while (const IRow *row = co_await (*rows)->next()) // valid until the next one
    std::cout << row->get("id").get<int64_t>() << ' ' << row->get("email").get<std::string_view>() << '\n';
  if ((*rows)->error()) co_return std::unexpected((*rows)->error()); // the end, or an error?
  co_return Result<void>{};
}
```

`$1`, `$2` work with all of them; `?` with MySQL and SQLite as well. Statements that come again are
prepared and kept without your doing. Parameters are never put into the text.

Errors are a `DbError`, the same for all databases: `UniqueViolation`, `StatementTimeout`,
`ConnectionLost`... `error_message()` has the text of the server.

## Transactions

<!-- cpp-top: using namespace qbuem::db; -->
```cpp
Task<Result<void>> move_money(IConnection &conn, int64_t from, int64_t to, int64_t cents) {
  // Committed if it returns a value, undone if it returns an error or throws. After a deadlock or a
  // serialization failure it is tried again.
  co_return co_await with_transaction(conn, [=](ITransaction &tx) -> Task<Result<void>> {
    const Value take[] = {cents, from};
    const Value give[] = {cents, to};
    if (auto r = co_await tx.execute("UPDATE accounts SET cents = cents - $1 WHERE id = $2", take); !r) co_return std::unexpected(r.error());
    if (auto r = co_await tx.execute("UPDATE accounts SET cents = cents + $1 WHERE id = $2", give); !r) co_return std::unexpected(r.error());
    co_return Result<void>{};
  });
}
```

With PostgreSQL and MySQL, BEGIN goes out together with the first statement, which saves a
round trip. An `ITransaction` that is destroyed before `commit()` is rolled back.

## Redis

<!-- cpp-top: using namespace qbuem::redis; -->
```cpp
Task<Result<void>> example() {
  auto client = co_await RedisClient::connect("redis://:secret@localhost:6379");
  if (!client) co_return std::unexpected(client.error());
  RedisClient &redis = **client; // one for each thread, for all of its coroutines

  (void)co_await redis.set("user:7", "Ada", 1h);
  auto name = co_await redis.get("user:7"); // Result<std::optional<std::string>>
  auto some = co_await redis.mget({"user:7", "user:8"});

  auto a = redis.incr("hits"); // these two go out in one packet
  auto b = redis.incr("visits");
  (void)co_await a;
  (void)co_await b;

  // A lock: only if nobody has it, and not for ever.
  auto mine = co_await redis.set("lock", "me", SetOptions{.ttl = 5s, .only_if_new = true});
  auto bits = co_await redis.call<int64_t>("BITCOUNT", "bitmap"); // any other command
  co_return Result<void>{};
}
```

`RedisSubscriber` receives messages, and `RedisPool` has connections for commands that block.

## Structs in place of rows

<!-- cpp-top: using namespace qbuem::db; -->
```cpp
void at_the_start() {
  orm::register_table<User>("users")
      .dialect(orm::Dialect::PostgreSQL)
      .pk("id", &User::id)
      .col("email", &User::email)
      .col("age", &User::age)                               // std::optional: may be NULL
      .col_server_default("created_at", &User::created_at); // only read
}
Task<Result<void>> example(IConnection &conn) {
  User u{.email = "ada@example.com"};
  if (auto r = co_await orm::insert(conn, u); !r) co_return r; // u.id and u.created_at are set
  u.age = 36;
  (void)co_await orm::update(conn, u);
  auto found = co_await orm::find<User>(conn, u.id); // Result<std::optional<User>>
  const auto &m = orm::meta<User>();
  auto all = co_await orm::select<User>(conn, m.sql_select_where("email"), m.bind_val(u.email));
  co_return Result<void>{};
}
```

It makes SQL for one table and reads rows into structs. It does not know relations between
tables and does not build joins: write those as SQL, and `select<T>()` reads them by the names of
their columns.

## Migrations

<!-- cpp-top: using namespace qbuem::db; -->
```cpp
Task<Result<void>> bring_up_to_date(IConnection &conn) {
  static const std::vector<migration::Migration> kAll = {
      {.version = 1, .description = "users", .up = "CREATE TABLE users(id BIGINT PRIMARY KEY, email TEXT)", .down = "DROP TABLE users"},
      {.version = 2, .description = "names", .up = "ALTER TABLE users ADD COLUMN name TEXT", .down = "ALTER TABLE users DROP COLUMN name"},
  };
  migration::MigrationRunner runner(kAll, conn);
  if (auto r = co_await runner.migrate(); !r) co_return std::unexpected(r.error());
  co_return Result<void>{};
}
```

Several programs may do this at the same time. Each migration is a transaction, but not with MySQL
and MariaDB: there CREATE and ALTER commit by themselves. Put one statement in each.

## How fast it is

Everything on one machine: Linux in a VM on an Apple M-series processor, GCC 14 `-O3`, the server
beside the client, connected through the loopback. A range is that of the medians of three
rounds, two for the ORM; a single number is a median. **A real network adds its own time to all of them**, and a VM is not the
machine you will use. Run `bench/bench_server <dsn>`, `bench_redis`, `bench_sqlite` and `bench_orm`
on yours.

The libraries marked † block the thread while they wait. That is the least latency possible for one
query, and the thread can do nothing else meanwhile.

**PostgreSQL 16**, median in µs

| | qbuem-db | libpq † | libpqxx † |
|---|---|---|---|
| a row by its key, prepared | 9.9–10.2 | **9.0–9.2** | 10.1–10.2 |
| the same as text | **9.4–9.5** | 17.2–17.8 | |
| 1000 rows | **132–138** | 170–176 | 222–228 |
| a text of 100 KB | **48–49** | 64–67 | 66–67 |
| BEGIN, read a row, COMMIT | 18.1–18.8 | 18.2–18.8 | 19.5–20.7 |
| allocations for a row, for 1000 rows | **2, 2** | 3, 37 | 9, 43 |

"As text" has the value in the SQL and no parameters. qbuem-db prepares that by itself from the
second time on; with libpq it is up to you.

**MariaDB 10.11**

| | qbuem-db | libmysqlclient † | Boost.MySQL |
|---|---|---|---|
| a row by its key, prepared | 15.0–15.9 | **14.0–14.4** | 17.8–20.4 |
| the same as text | 17.9–18.5 | **17.0–17.4** | 21.0–21.4 |
| 1000 rows, prepared | **160–167** | 169–198 | 209–218 |
| a text of 100 KB | 32.9–34.8 | 32.5–34.2 | 39.8–41.2 |
| BEGIN, read a row, COMMIT | 24.8–25.2 | **23.8–24.6** | |
| 8 connections, one thread, queries a second | 105–107 K | | 106–108 K |
| allocations for a row, for 1000 rows | **3, 3** | 16, 16 | 15, 271 |

The round trip that is saved for a transaction does not show here, where it costs next to nothing.

**Redis 7**

| | qbuem-db | hiredis † | Boost.Redis |
|---|---|---|---|
| GET, µs | 4.0 | 4.1 | 6.2 |
| 50 coroutines at once, GETs a second | **1.85 M** | 1.06 M | 0.91 M |
| 100 commands at once, commands a second | **2.1 M** | 1.27 M | 1.83 M |
| LRANGE of 1000, µs | **61** | 117 | 65 |
| a text of 100 KB, µs | **16.3** | 21.9 | 20 |
| allocations for a GET | **1** | 13 | 6 |

**SQLite 3.45**, a file with a write-ahead log, µs

| | qbuem-db | SQLite itself † |
|---|---|---|
| a row by its key | 1.2–1.3 | **1.0** |
| 1000 rows | 146 | **89** |
| INSERT that commits, median | 30–32 | **4.2** |
| INSERT that commits, 1 in 1000 is slower than | **248–265** | 4169–4651 |

What may take long goes to another thread, and the way there costs time. In return the reactor
does not stand still when SQLite moves its log into the file, which is what the last row shows.
On macOS whoever wants to write waits for that, about a millisecond, in line and not on the reactor:
writing to a file for which `fsync()` is called can take seconds there.

**ORM**, with SQLite in memory, so that nothing else takes time, µs

| | qbuem-db | sqlite_orm † | sqlite_orm, prepared by hand † |
|---|---|---|---|
| find by key | 1.0 | 3.1–3.2 | **0.5** |
| 1000 rows with five columns | 334–335 | **289** | |
| update, in a transaction | 0.7–0.8 | 2.5–2.6 | **0.4** |
| insert, in a transaction | **0.7–0.8** | 2.2–2.3 | |

Of the 1.0 µs of `find()` the driver takes 0.8–0.9.

## How it is tested

Each driver runs against its real server in CI, on Linux with epoll and with io_uring, built by
GCC 13 and 14 and Clang 18 on x86-64 and arm64, and once more with AddressSanitizer,
UndefinedBehaviorSanitizer and ThreadSanitizer. macOS has no servers in CI, so only what needs none
is tested there. Beyond that

- a proxy cuts connections at random places, and the test then looks whether a committed row is
  missing, one that was rolled back is there, or an answer belongs to another question;
- a server that lies sends broken answers of every kind;
- what comes from a server is fuzzed, for a minute each in CI.

```sh
eval "$(tool/servers.sh start)"   # PostgreSQL, MySQL, MariaDB and Redis in Docker
cmake -B build && cmake --build build -j && ctest --test-dir build
tool/servers.sh stop
```

## Changes

[CHANGELOG.md](CHANGELOG.md) says what is different from version 2 and what you have to change.
License: [Apache 2.0](LICENSE).
