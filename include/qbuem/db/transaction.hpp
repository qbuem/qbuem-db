#pragma once

/**
 * @file qbuem/db/transaction.hpp
 * @brief Do something in a transaction, and again if another one was in the way.
 *
 * @code
 * const Result<int64_t> left = co_await with_transaction(*conn, [&](ITransaction &tx) -> Task<Result<int64_t>> {
 *   const Value from[] = {amount, sender};
 *   if (auto r = co_await tx.execute("UPDATE account SET balance = balance - $1 WHERE id = $2", from); !r)
 *     co_return std::unexpected(r.error());          // undoes it
 *   ...
 *   co_return balance;                               // commits it
 * }, IsolationLevel::Serializable);
 * @endcode
 *
 * The function may be called several times, each time in a new transaction: what it does besides
 * the database has to allow that.
 */

#include <qbuem/core/awaiters.hpp>
#include <qbuem/core/task.hpp>
#include <qbuem/db/db_error.hpp>
#include <qbuem/db/driver.hpp>

#include <algorithm>
#include <system_error>
#include <type_traits>
#include <utility>

namespace qbuem::db {

/**
 * @param fn `(ITransaction &) -> Task<Result<T>>`. Its transaction is committed if it returns a
 *        value, and undone if it returns an error or throws.
 * @param max_retries How often it is tried again after a serialization failure, a deadlock or a
 *        lock that was not to be had (`is_transient()`), a little later each time.
 * @returns What `fn` returned, once that is committed; otherwise the last error.
 */
template <typename Fn>
std::invoke_result_t<Fn &, ITransaction &> with_transaction(IConnection &conn, Fn fn, IsolationLevel level = IsolationLevel::ReadCommitted,
                                                            int max_retries = 3) {
  for (int attempt = 0;; ++attempt) {
    std::error_code error;
    if (auto tx = co_await conn.begin(level); !tx) {
      error = tx.error();
    } else {
      auto result = co_await fn(**tx);
      if (result) {
        const auto r = co_await (*tx)->commit();
        if (r) co_return result;
        error = r.error();
      } else {
        error = result.error();
        (void)co_await (*tx)->rollback();
      }
    }
    if (attempt >= max_retries || !is_transient(error)) co_return std::unexpected(error);
    // Those who were in each other's way are not to meet again: a different time for each connection.
    const auto part = static_cast<int>(reinterpret_cast<std::uintptr_t>(&conn) / 64 % 8);
    co_await sleep((1 << std::min(attempt, 6)) + part);
  }
}

} // namespace qbuem::db
