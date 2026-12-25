# Changes

## 3.0.0

Needs qbuem-stack 4. All drivers are new; the interface of queries, pools and transactions is that of qbuem-stack.

### What you have to change

- **CMake.** libpq and libmysqlclient are not used any more, and SQLite comes from the system.
  `QBUEM_DB_PG_SSL` is gone: TLS is there if OpenSSL is, unless `QBUEM_DB_TLS` is off. `qbuem-db::tls` has it for programs too: qbuem-stack has none since 4.0.0.
- **Names.** Everything is in `qbuem::db`, Redis in `qbuem::redis`. `qbuem_routine` still works.
- **PostgreSQL.** `PGHOST` and the like, `.pgpass` and service files are not read any more. An unknown
  parameter in the DSN is an error. `sslmode=verify-ca` is refused: use `verify-full`.
- **Rows.** Look at `rows->error()` after the last `next()`: a result may end because of an error.
- **Redis.** `get()` gives `Result<std::optional<std::string>>` in place of a `RedisValue`, `set()` and `ping()` a
  `Result<void>`, `type()`, `info()` and `keys()` text. Use `call<T>()` for all other commands.
  `transaction()` gives a vector with an answer for each command. A pool that is empty makes `acquire()` wait, in place of `PoolExhausted`.

### New

- PostgreSQL: SCRAM-SHA-256, several hosts, `target_session_attrs`, prepared statements that
  are made again by themselves after a table has changed.
- MySQL: `$1` as well as `?`, TLS with a certificate that is checked, `caching_sha2_password`.
- SQLite: writers wait in line in place of failing with "database is locked"; what takes long never
  holds up the reactor.
- Redis: all coroutines of a thread share a connection, and what they send goes out together; TLS,
  messages, commands that block, scripts, sorted sets, any command with `call<T>()`.
- ORM: `insert()`, `insert_all()`, `upsert()`, `update()`, `remove()`, `find()`, `select()`.
- `with_transaction()` can give a value: `fn` returns a `Task<Result<T>>` of any `T`.
- Errors have the same codes for all databases, and `is_transient()` tells whether to try again.
- Several programs may run the same migrations at the same time.
- Can be installed, and found with `find_package(qbuem-db)`.

### Removed

- `sql_placeholders.hpp`, which was meant for the drivers, and the integration tests that needed
  servers set up by hand: see `tool/servers.sh`.
