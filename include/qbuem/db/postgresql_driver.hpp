#pragma once

/**
 * @file qbuem/db/postgresql_driver.hpp
 * @brief PostgreSQL, through libpq, without ever blocking the reactor.
 *
 * @code
 * auto driver = db::make_postgresql_driver();
 * auto pool = co_await driver->pool("postgresql://user:password@host:5432/shop", {.max_size = 8});
 * auto conn = co_await (*pool)->acquire();
 * const db::Value id[] = {42};
 * auto rows = co_await (*conn)->query("SELECT name FROM users WHERE id = $1", id);
 * @endcode
 *
 * The DSN is what libpq takes as a URI: several hosts, `?sslmode=verify-full`, Unix sockets.
 *
 * **Types.** boolean is a `bool`; smallint, integer, bigint and oid are `int64_t`; real and double
 * precision are `double`; bytea is a `BufferView`; everything else is the text that PostgreSQL
 * writes for it. That includes `numeric`, which no other type here can hold without loss: also
 * `sum()` of a bigint is one.
 *
 * **Rows** come in parts while you ask for them, so a large result does not have to fit into
 * memory. A row, and what it refers to, is valid until the next `next()`.
 *
 * **Prepared statements.** The second time that a connection gets the same text it prepares it, and
 * keeps the 128 used last. Where that is not possible, as behind a pooler that knows nothing of
 * them, add `?statement_cache=0` to the DSN.
 *
 * **Time.** `query_timeout_ms` is given to the server as `statement_timeout`. If there is no answer
 * a second after that, the connection is closed.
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
