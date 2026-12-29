# Changes

## 3.1.0 (not released)

Needs qbuem-stack 4.2. What happens when there is no memory: every allocation of every driver was made to fail once.

- Fixed: `TlsTransport` could not check the certificate of an IPv6 address with a zone, such as `fe80::1%en0`. The tests connect to all servers over IPv6 too.
- **Security**: MySQL: what somebody on the way had added to the greeting of the server, before TLS begins, was taken for an answer that had come through TLS: also with
  `tls=verify`, "you are logged in" could be forged that way. Now such a connection is refused. PostgreSQL and Redis never had this.
- **Security**: whoever answered in place of the server could have us keep gigabytes before we had logged in (PostgreSQL, MySQL: 6 GB in 2 s; Redis: a string of
  512 MB). No message may be longer than 64 KB until then; Redis: all of them together. MySQL: afterwards none may be longer than 1 GB, which is the most that the server can be set to.
- Fixed: PostgreSQL, MySQL, SQLite in memory: while a large result was read, and the rows came faster than the reader took them, **nothing else in the thread had a turn**, also no timer: 0.7 s
  for 1.5 million rows, and `connect_timeout_ms` could be exceeded without limit. Now the others have a turn every 100 us.
- Fixed: `drain()` of a pool for SQLite returned before the file was closed. Who then put another file in its place could lose the log of the new one, or got "disk I/O error". Now it waits for that.
- An answer that was to come within a time could be waited for without any limit if there was no memory for the timer. Now that is an error.
- SQLite: a statement in a thread that ran out of memory left its coroutine asleep for ever, and nobody else could write.
  Standing in line, being woken, and giving back a statement need no memory any more.
- SQLite: if there was no memory to undo a transaction that nobody had ended, the connection stayed in it, and what the next user wrote was a part of it and
  could get lost. `ROLLBACK` is prepared when the connection is opened now, and until it has worked the connection does nothing else.
- SQLite on macOS: **all writers could stand still for seconds** while another thread moved the log into the database: the kernel stops whoever writes to a file for
  which `fsync()` is called. They wait for that in line now, which takes about a millisecond. 8 writers at once: 72 000 updates a second, before between 1 600 and 30 000 (M1 Pro).
  On Linux nothing has changed, because there it is faster to go on.
- SQLite: **the log could grow until the disk was full** if at each moment somebody was reading, though nobody for long: SQLite begins the log again only while nobody
  reads from it. With 4 readers it had 159 MB after 40 000 writes and 591 MB after 150 000. Now, when it is longer than 8000 pages, nobody writes until those who read have ended,
  for up to 100 ms, and it is tried again if somebody still does: 42 MB at most in 15 runs of 40 000 writes. A reader that goes on for longer still lets it grow.
- SQLite: a text for which SQLite had no memory was read as an empty one. Now it is an error.
- Redis: calls could wait for ever if there was no memory for the connection, for a command or for the timer. Now they fail.
- PostgreSQL, MySQL: closing a connection, or dropping rows, a statement or a transaction, could end the program.
  A transaction that could not be undone for want of memory is undone before the next command.
- PostgreSQL, MySQL: a connection is given up if there was no memory in the middle of an answer or a command. It was used again.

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
