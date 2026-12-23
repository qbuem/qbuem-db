#pragma once

/**
 * @file qbuem/db/db_error.hpp
 * @brief The errors of all drivers.
 *
 * @code
 * auto r = co_await conn->query("INSERT INTO users(email) VALUES ($1)", params);
 * if (!r && r.error() == DbError::UniqueViolation) co_return already_registered();
 * if (!r) log(r.error().message(), conn->error_message());   // the second is the text of the server
 * @endcode
 */

#include <string>
#include <string_view>
#include <system_error>

namespace qbuem::db {

enum class DbError : int {
  ConnectionFailed = 1,       ///< No connection to the server. `last_connect_error()` may tell more.
  PoolExhausted = 2,          ///< Not used any more: `acquire()` waits, and gives `errc::timed_out`.
  PrepareStatementFailed = 3, ///< The server does not take the statement.
  QueryFailed = 4,            ///< Any other error of a statement.
  TransactionFailed = 5,      ///< Nothing was committed: the transaction is over, or an error before has undone it.
  SerializationFailure = 6,   ///< Another transaction was in the way. Try again.
  Deadlock = 7,               ///< Another transaction was in the way. Try again.
  LockTimeout = 8,            ///< Another transaction was in the way. Try again.
  StatementTimeout = 9,       ///< Longer than `query_timeout_ms`.
  UniqueViolation = 10,       ///< There is a row with this key already.
  ForeignKeyViolation = 11,   ///< A row that this one refers to is missing, or is still referred to.
  NotNullViolation = 12,
  CheckViolation = 13,
  ConnectionLost = 14,        ///< While the statement ran. Whether it took effect is not known.
  Busy = 15,                  ///< The connection does something else at the moment: one thing at a time.
  InvalidArgument = 16,       ///< Not sent: a parameter, a name or a DSN that cannot be right.
  AuthenticationFailed = 17,  ///< The user or the password is wrong.
};

} // namespace qbuem::db

template <>
struct std::is_error_code_enum<qbuem::db::DbError> : std::true_type {};

namespace qbuem::db {

/** @brief True if the same transaction may well succeed when it is tried again. */
[[nodiscard]] constexpr bool is_transient(DbError e) noexcept {
  return e == DbError::SerializationFailure || e == DbError::Deadlock || e == DbError::LockTimeout;
}

inline const std::error_category &db_category() noexcept {
  static const struct : std::error_category {
    [[nodiscard]] const char *name() const noexcept override { return "qbuem.db"; }
    [[nodiscard]] std::string message(int code) const override {
      switch (static_cast<DbError>(code)) {
      case DbError::ConnectionFailed: return "db: connection failed";
      case DbError::PoolExhausted: return "db: connection pool exhausted";
      case DbError::PrepareStatementFailed: return "db: prepare statement failed";
      case DbError::QueryFailed: return "db: query failed";
      case DbError::TransactionFailed: return "db: transaction failed";
      case DbError::SerializationFailure: return "db: serialization failure (retryable)";
      case DbError::Deadlock: return "db: deadlock detected (retryable)";
      case DbError::LockTimeout: return "db: lock wait timeout (retryable)";
      case DbError::StatementTimeout: return "db: statement timeout";
      case DbError::UniqueViolation: return "db: unique constraint violated";
      case DbError::ForeignKeyViolation: return "db: foreign key constraint violated";
      case DbError::NotNullViolation: return "db: value missing";
      case DbError::CheckViolation: return "db: check constraint violated";
      case DbError::ConnectionLost: return "db: connection lost";
      case DbError::Busy: return "db: connection is busy";
      case DbError::InvalidArgument: return "db: invalid argument";
      case DbError::AuthenticationFailed: return "db: authentication failed";
      }
      return "db: unknown error";
    }
  } category;
  return category;
}

inline std::error_code make_error_code(DbError e) noexcept { return {static_cast<int>(e), db_category()}; }
inline std::error_code db_error(DbError e) noexcept { return make_error_code(e); }

/** @brief True if the error is one of ours, and worth another try of the transaction. */
[[nodiscard]] inline bool is_transient(const std::error_code &e) noexcept {
  return e.category() == db_category() && is_transient(static_cast<DbError>(e.value()));
}

namespace detail {
inline std::string &connect_error() {
  thread_local std::string text;
  return text;
}
} // namespace detail

/**
 * @brief What the server or the system said about the last connection that failed in this thread.
 *
 * There is no connection then that could be asked. For a log, not for a client.
 */
[[nodiscard]] inline std::string_view last_connect_error() noexcept { return detail::connect_error(); }

} // namespace qbuem::db

/// The namespace of versions before 3.
namespace qbuem_routine {
using qbuem::db::db_error;
using qbuem::db::DbError;
using qbuem::db::is_transient;
namespace db = qbuem::db;
} // namespace qbuem_routine
