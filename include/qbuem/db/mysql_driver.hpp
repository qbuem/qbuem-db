#pragma once

/**
 * @file qbuem/db/mysql_driver.hpp
 * @brief MySQL (5.7 and later) and MariaDB (10.2 and later) without blocking a thread.
 *
 * It speaks the protocol of the server itself: no other library is needed.
 *
 * @code
 * auto driver = qbuem::db::make_mysql_driver();
 * auto pool = co_await driver->pool("mysql://user:password@db.example.com/shop", {.max_size = 8});
 * auto conn = co_await (*pool)->acquire();
 * const Value id[] = {42};
 * auto rows = co_await (*conn)->query("SELECT name FROM users WHERE id = ?", id);
 * @endcode
 *
 * ## DSN
 * `mysql://user:password@host:3306/database?name=value&...`, also with `mariadb://`.
 *
 * | Parameter              | Value                                                                       |
 * |------------------------|-----------------------------------------------------------------------------|
 * | `socket`               | Path of a Unix socket, in place of host and port.                           |
 * | `tls`                  | `disabled`, `preferred`: if the server can; `required`: encrypted, but it may be anyone, who is then given the password; `verify`: with the certificate checked. Default: `preferred`, and `disabled` on this machine. |
 * | `ca`                   | File with the CA for `verify`, in place of those of the system.              |
 * | `public_key_retrieval` | `true`: without TLS, encrypt the password with a key that the server sends. Whoever is in between can read it then, so only this machine is trusted without being asked. |
 * | `statement_cache`      | How many prepared statements a connection keeps. Default 128, 0: none.       |
 *
 * ## Statements
 * Placeholders are `?`, or `$1`, `$2`... as with PostgreSQL. With parameters a statement is prepared,
 * and stays so: from the second time on it takes one round trip. Without parameters it is sent as text.
 *
 * ## Values
 * | MySQL                                   | `Value`                                              |
 * |-----------------------------------------|------------------------------------------------------|
 * | TINYINT (BOOLEAN) to BIGINT, YEAR, BIT  | `int64_t`; BIGINT UNSIGNED above its range: text     |
 * | FLOAT, DOUBLE                           | `double`                                             |
 * | DECIMAL                                 | text, with all digits                                |
 * | DATE, TIME, DATETIME, TIMESTAMP         | text as the server writes it                         |
 * | CHAR, VARCHAR, TEXT, ENUM, SET, JSON    | text, always UTF-8                                   |
 * | BINARY, VARBINARY, BLOB, GEOMETRY       | `BufferView`                                         |
 *
 * ## What is different from PostgreSQL
 * - A failed statement does not undo a transaction, except a deadlock: after one, everything up to
 *   `rollback()` gives `DbError::TransactionFailed`, and so does `commit()`.
 * - CREATE, ALTER, DROP and the like commit what came before them in a transaction. What follows is
 *   in a new one, which `commit()` or `rollback()` ends.
 * - The number of rows is that of the rows an UPDATE has found, also those that had the value already.
 * - `begin(level)` sets the level for the session, if it is not the one of the last time.
 * - Of a procedure that gives several results the first is returned.
 * - `query_timeout_ms` is also given to the server: MySQL stops a SELECT in time, MariaDB any statement.
 */

#include <qbuem/db/db_error.hpp>
#include <qbuem/db/driver.hpp>

#include <memory>

namespace qbuem::db {

/** @brief The driver. It may be destroyed before its pools. */
std::unique_ptr<IDBDriver> make_mysql_driver();

} // namespace qbuem::db

/// The namespace of versions before 3.
namespace qbuem_routine {
using qbuem::db::make_mysql_driver;
} // namespace qbuem_routine
