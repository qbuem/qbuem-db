#pragma once

/**
 * @file qbuem/db/sqlite3_driver.hpp
 * @brief SQLite (3.37 or later) for code that must not block its thread.
 *
 * @code
 * auto driver = qbuem::db::make_sqlite_driver();
 * auto pool = co_await driver->pool("sqlite:///var/lib/shop/data.db", {.max_size = 8});
 * auto conn = co_await (*pool)->acquire();
 * const Value id[] = {42};
 * auto rows = co_await (*conn)->query("SELECT name FROM users WHERE id = ?", id);
 * @endcode
 *
 * ## Which thread does the work
 * SQLite reads and writes files in the thread that calls it. This driver calls it
 * - **here** to read, for at most `inline_us`: a row by its key takes a few microseconds, less than
 *   the way to another thread. What takes longer is stopped and goes on in another thread, and
 *   the same statement goes there directly the next times. A page that is not in memory is read
 *   from the disk here.
 * - **in another thread** to write: a commit may have to wait for the disk. Within a transaction
 *   only memory is written until the commit. So a statement there that has no loop, such as an
 *   INSERT of VALUES or an UPDATE by the key, is done here. Not if there is a trigger or a function
 *   in it. The driver looks at the program that SQLite makes of a statement to find that out.
 *
 * SQLite has one writer at a time. The writers of a pool wait in line, first come, first served,
 * without a thread; so there is no "database is locked" between them. Only for other pools and
 * processes one has to try again and again, in another thread, up to `query_timeout_ms`.
 *
 * ## DSN
 * `sqlite:///absolute/path.db?name=value&...`, `sqlite://relative/path.db`, `sqlite://:memory:`, or
 * a URI of SQLite itself, `sqlite://file:...`.
 *
 * | Parameter         | Value                                                                            |
 * |-------------------|----------------------------------------------------------------------------------|
 * | `mode`            | `ro`: only read; `rw`: the file must exist; `rwc`, the default: it is created.   |
 * | `journal`         | `wal`, the default: readers and a writer at the same time; `delete`, `truncate`, `persist`: needed on network file systems. |
 * | `synchronous`     | `normal`, the default: a power failure may undo the last commits, but does not damage the file; `full`: each commit waits for the disk; `off`. |
 * | `foreign_keys`    | `true`, the default, or `false`.                                                 |
 * | `cache_kb`        | Memory for pages, for each connection. Default 8192.                             |
 * | `mmap_mb`         | Map so much of the file. Default 0. An error of the disk is a SIGBUS then.       |
 * | `threads`         | `auto`: as above; `always`: use another one for each statement; `avoid`: only to wait for a lock. |
 * | `inline_us`       | How long to read here. Default 100.                                              |
 * | `statement_cache` | How many prepared statements a connection keeps. Default 128, 0: none.           |
 *
 * `:memory:` is one database for each pool, and the pool has one connection.
 *
 * ## Closing the file
 * Other threads do it, some time after the pool has been destroyed. Before the file is moved, deleted or
 * replaced, for example by a backup, give all connections back and wait for `co_await pool->drain()`: then it
 * is closed, and its log is in it. SQLite deletes the log by its name when it closes the file, so without that it
 * could be the log of the new file. A connection that is in use is not waited for; call `drain()` again after it.
 *
 * ## Statements
 * Placeholders are `?`, `?1`, or `$1`, `$2`... as with PostgreSQL. All are prepared and kept. A
 * text with more than one statement is refused.
 *
 * ## Values
 * INTEGER is `int64_t`, REAL `double`, TEXT text, BLOB `BufferView`: what is stored counts, not the
 * type of the column. A `bool` is stored as 0 or 1. NaN is refused; SQLite would store NULL.
 *
 * ## Transactions
 * They are serializable. `begin()` waits for its turn to write, so nothing in it can fail for
 * another one. `begin(IsolationLevel::RepeatableRead)` is for reading: it waits for nobody. If it
 * writes after all, and somebody else has written since, that gives `SerializationFailure`.
 * A failed statement does not undo a transaction, except if the disk is full or its time is over: then
 * everything up to `rollback()` gives `TransactionFailed`, and so does `commit()`.
 */

#include <qbuem/core/offload_pool.hpp>
#include <qbuem/db/db_error.hpp>
#include <qbuem/db/driver.hpp>

#include <memory>

namespace qbuem::db {

/**
 * @brief The driver. It may be destroyed before its pools.
 * @param threads Where SQLite works when it may take long. It has to outlive the pools. By default
 *        all share one, with threads that sleep while there is nothing to do.
 */
std::unique_ptr<IDBDriver> make_sqlite_driver(OffloadPool *threads = nullptr);

} // namespace qbuem::db

/// The namespace of versions before 3.
namespace qbuem_routine {
using qbuem::db::make_sqlite_driver;
} // namespace qbuem_routine
