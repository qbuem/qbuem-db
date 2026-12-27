#pragma once

/**
 * @file qbuem/db/postgresql_driver.hpp
 * @brief PostgreSQL (10 and later) without blocking a thread.
 *
 * It speaks the protocol of the server itself: libpq is not needed.
 *
 * @code
 * auto driver = qbuem::db::make_postgresql_driver();
 * auto pool = co_await driver->pool("postgresql://user:password@db.example.com/shop", {.max_size = 8});
 * auto conn = co_await (*pool)->acquire();
 * const Value id[] = {42};
 * auto rows = co_await (*conn)->query("SELECT name FROM users WHERE id = $1", id);
 * @endcode
 *
 * ## DSN
 * `postgresql://user:password@host:5432/database?name=value&...`, also with `postgres://`. Several
 * hosts with commas between them are tried one after the other. The parameters are those of libpq:
 *
 * | Parameter               | Value                                                                      |
 * |-------------------------|----------------------------------------------------------------------------|
 * | `host`, `port`, `user`, `password`, `dbname` | In place of those before the `?`. A host that begins with `/` is the directory of a Unix socket. |
 * | `sslmode`               | `disable`, `allow`, `prefer`: if the server can; `require`: encrypted, but it may be anyone, who can then ask for the password; `verify-full`: with the certificate and its name checked. Default: `prefer`, and `allow` on this machine. |
 * | `sslrootcert`           | File with the CA for `verify-full`, in place of those of the system.       |
 * | `sslcert`, `sslkey`     | Files with a certificate of the client and its key.                        |
 * | `target_session_attrs`  | Which of the hosts will do: `any`, `read-write`, `read-only`, `primary`, `standby`. |
 * | `connect_timeout`       | Seconds, in place of `connect_timeout_ms`.                                 |
 * | `application_name`, `options` | For the server.                                                      |
 * | `statement_cache`       | How many prepared statements a connection keeps. Default 128, 0: none, which is right for a pooler that knows nothing of them. |
 *
 * Others are refused, not ignored. What libpq takes from elsewhere is **not read**: the variables
 * `PGHOST` and so on, `.pgpass` and service files.
 *
 * It logs in with SCRAM-SHA-256, MD5, a client certificate, or the password itself, which is only
 * sent over TLS or within this machine. There is no Kerberos, no SCRAM with channel binding, and
 * a password that is not ASCII is used as it is, without SASLprep.
 *
 * ## Statements
 * Placeholders are `$1`, `$2`... The second time that a connection gets the same text it is
 * prepared, in the same round trip, and stays so. If a table is changed since, that is done again
 * without an error. A text with several statements and COPY are not possible.
 *
 * `begin()` sends nothing: BEGIN goes along with the first statement, which saves a round trip.
 *
 * ## Values
 * | PostgreSQL                          | `Value`                                                  |
 * |-------------------------------------|----------------------------------------------------------|
 * | boolean                             | `bool`                                                   |
 * | smallint, integer, bigint, oid      | `int64_t`                                                |
 * | real, double precision              | `double`                                                 |
 * | bytea                               | `BufferView`                                             |
 * | all others                          | text as the server writes it. Also numeric, which no other type here holds without loss: `sum()` of a bigint is one. |
 *
 * ## Rows
 * come while you ask for them: a large result need not fit into memory. A row, and what it refers
 * to, is valid until the next `next()`.
 *
 * ## Time
 * `query_timeout_ms` is given to the server as `statement_timeout`. If there is no answer a second
 * after that, the connection is closed.
 */

#include <qbuem/db/db_error.hpp>
#include <qbuem/db/driver.hpp>

#include <memory>

namespace qbuem::db {

/** @brief The driver for `postgresql://` and `postgres://`. It holds nothing: the pools may outlive it. */
[[nodiscard]] std::unique_ptr<IDBDriver> make_postgresql_driver();

} // namespace qbuem::db

/// The namespace of versions before 3.
namespace qbuem_routine {
using qbuem::db::make_postgresql_driver;
} // namespace qbuem_routine
