#pragma once

/**
 * @file qbuem/db/migration/migrator.hpp
 * @brief Brings the schema of a database to the version that the program needs.
 *
 * @code
 * static const std::vector<migration::Migration> kMigrations = {
 *   {.version = 1, .description = "users", .up = "CREATE TABLE users(id BIGINT PRIMARY KEY, email TEXT NOT NULL)", .down = "DROP TABLE users"},
 *   {.version = 2, .description = "names", .up = "ALTER TABLE users ADD COLUMN name TEXT", .down = "ALTER TABLE users DROP COLUMN name"},
 * };
 * migration::MigrationRunner runner(kMigrations, **conn);
 * auto r = co_await runner.migrate();
 * if (!r) log(r.error().message(), runner.failure()->message);
 * @endcode
 *
 * What was applied is written to the table `__schema_migrations`.
 *
 * - Several programs may do this at the same time: one works, the others wait and find it done.
 *   They wait as long as `query_timeout_ms` of the pool allows a statement to take.
 * - Each migration is a transaction: it takes effect as a whole or not at all. **Not with MySQL and
 *   MariaDB**, where CREATE, ALTER and DROP commit by themselves: if the second of two statements
 *   fails, the first remains, and `failure()->is_partial` is true. Put one statement in each
 *   migration there.
 * - `up` and `down` may have several statements with `;` between them. It is not taken for one in
 *   strings, names, comments, `$$...$$`, and between BEGIN and END in triggers and procedures.
 */

#include <qbuem/core/task.hpp>
#include <qbuem/db/db_error.hpp>
#include <qbuem/db/driver.hpp>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace qbuem::db::migration {

struct Migration {
  uint64_t version = 0; ///< A number of its own, from 1. They are applied in this order.
  std::string description;
  std::string up;
  std::string down;        ///< What undoes it, if anything can.
  bool transaction = true; ///< false for what cannot be in one, such as CREATE INDEX CONCURRENTLY.
};

struct MigrationStatus {
  uint64_t version = 0;
  std::string description;
  bool applied = false;
  std::optional<std::string> applied_at; ///< As the database writes it.
};

struct MigrationResult {
  uint32_t applied = 0; ///< Now.
  uint32_t skipped = 0; ///< They had been applied before.
  uint64_t latest = 0;  ///< The highest of both, 0: none.
};

/** @brief Where it failed. */
struct Failure {
  uint64_t version = 0;     ///< 0: before the first migration.
  size_t statement = 0;     ///< Which one of it, from 1. 0: none of them.
  std::error_code error;    ///< Of the driver.
  std::string message;      ///< Of the database.
  bool is_partial = false;  ///< Statements before it in the same migration have taken effect.
};

/** @brief Not needed any more: the runner asks the database what it is. */
enum class PlaceholderStyle { Dollar, Question };

inline std::error_code migration_error(int code) {
  static const struct : std::error_category {
    [[nodiscard]] const char *name() const noexcept override { return "migration"; }
    [[nodiscard]] std::string message(int c) const override {
      switch (c) {
      case 1: return "migration: schema table init failed";
      case 2: return "migration: apply failed";
      case 3: return "migration: rollback failed";
      case 4: return "migration: version not found";
      case 5: return "migration: no down migration defined";
      case 6: return "migration: a version is 0, too large, or there twice";
      default: return "migration: unknown error";
      }
    }
  } category;
  return {code, category};
}

/**
 * @brief The statements in a text, without the `;`.
 * @param backslash Whether \' does not end a string, as with MySQL.
 */
inline std::vector<std::string_view> split_sql(std::string_view sql, bool backslash = false) {
  std::vector<std::string_view> all;
  size_t start = 0;
  bool has_text = false; // besides comments
  bool is_create = false; // CREATE, and it is not known yet of what
  bool has_body = false; // of a trigger or the like, where ; does not end it
  int words = 0;
  int depth = 0; // of BEGIN and CASE
  std::string before; // the word before
  const auto is_word = [](char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || static_cast<unsigned char>(c) >= 128; };
  /// In capitals, "" if there is none.
  const auto word_at = [&](size_t at) {
    std::string word;
    for (; at < sql.size() && is_word(sql[at]); ++at) word += sql[at] >= 'a' && sql[at] <= 'z' ? static_cast<char>(sql[at] - 32) : sql[at];
    return word;
  };
  static const std::set<std::string> kWithBody = {"TRIGGER", "PROCEDURE", "FUNCTION", "EVENT"};
  static const std::set<std::string> kOthers = {"TABLE", "INDEX", "VIEW", "SCHEMA", "DATABASE", "TYPE", "SEQUENCE", "DOMAIN", "EXTENSION", "ROLE", "USER"};
  static const std::set<std::string> kNotOfBlock = {"IF", "LOOP", "WHILE", "REPEAT"}; // after END
  const auto end = [&](size_t at) {
    if (has_text) all.push_back(sql.substr(start, at - start));
    start = at + 1;
    has_text = is_create = has_body = false;
    words = depth = 0;
    before.clear();
  };
  for (size_t i = 0; i < sql.size();) {
    const char c = sql[i];
    const char next = i + 1 < sql.size() ? sql[i + 1] : '\0';
    size_t to = i + 1;
    if ((c == '-' && next == '-') || (c == '#' && backslash)) {
      i = std::min(sql.find('\n', i), sql.size());
      continue;
    }
    if (c == '/' && next == '*') {
      const size_t close = sql.find("*/", i + 2);
      has_text |= i + 2 < sql.size() && sql[i + 2] == '!'; // MySQL runs these
      i = close == std::string_view::npos ? sql.size() : close + 2;
      continue;
    }
    if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f') {
      ++i;
      continue;
    }
    if (c == ';') {
      if (depth <= 0) end(i);
      ++i;
      continue;
    }
    has_text = true;
    if (c == '\'' || c == '"' || c == '`') {
      const bool escapes = c != '`' && (backslash || (c == '\'' && before == "E" && is_word(sql[i - 1])));
      while (to < sql.size() && sql[to] != c) to += escapes && sql[to] == '\\' ? 2 : 1;
      i = std::min(to + 1, sql.size());
      continue;
    }
    if (c == '$' && !backslash) {
      while (to < sql.size() && is_word(sql[to])) ++to;
      if (to < sql.size() && sql[to] == '$' && !(next >= '0' && next <= '9')) {
        const std::string_view tag = sql.substr(i, to + 1 - i);
        const size_t close = sql.find(tag, to + 1);
        i = close == std::string_view::npos ? sql.size() : close + tag.size();
        continue;
      }
      i = to;
      continue;
    }
    if (is_word(c)) {
      const std::string word = word_at(i);
      if (++words == 1) is_create = word == "CREATE";
      if (is_create && kOthers.contains(word)) is_create = false;
      if (is_create && kWithBody.contains(word)) has_body = true;
      if (has_body && (word == "BEGIN" || (word == "CASE" && before != "END"))) ++depth;
      if (has_body && word == "END" && !kNotOfBlock.contains(word_at(sql.find_first_not_of(" \t\r\n\f", i + 3)))) --depth;
      i += word.size();
      before = word;
      continue;
    }
    before.clear();
    i = to;
  }
  end(sql.size());
  return all;
}

/** @brief See the top of this file. The connection has to stay, and nobody else may use it meanwhile. */
class MigrationRunner {
public:
  MigrationRunner(std::span<const Migration> migrations, IConnection &conn, PlaceholderStyle /*not needed*/ = PlaceholderStyle::Dollar)
      : migrations_(migrations.begin(), migrations.end()), conn_(conn) {
    std::ranges::stable_sort(migrations_, {}, &Migration::version);
  }

  /** @brief Why the last call failed. */
  [[nodiscard]] const std::optional<Failure> &failure() const noexcept { return failure_; }

  /** @brief Create the table, if there is none. The others here do it as well. */
  Task<Result<void>> init() {
    failure_.reset();
    for (size_t i = 0; i < migrations_.size(); ++i)
      if (migrations_[i].version == 0 || migrations_[i].version > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
          (i > 0 && migrations_[i].version == migrations_[i - 1].version))
        co_return std::unexpected(migration_error(6));
    if (kind_ == Kind::Unknown) {
      const auto v = co_await text("SELECT version()"); // SQLite has none
      kind_ = !v ? Kind::SQLite : v->starts_with("PostgreSQL") ? Kind::PostgreSQL : Kind::MySQL;
    }
    // Two that create it at the same time would be in each other's way.
    auto tx = co_await lock();
    if (!tx) co_return std::unexpected(migration_error(1));
    const std::string sql = std::string("CREATE TABLE IF NOT EXISTS __schema_migrations(version BIGINT NOT NULL PRIMARY KEY, description TEXT NOT NULL, applied_at ") +
                            (kind_ == Kind::PostgreSQL ? "TIMESTAMPTZ" : "DATETIME") + " NOT NULL DEFAULT CURRENT_TIMESTAMP)";
    if (auto r = co_await (*tx)->execute(sql); !r) {
      failed(0, 0, r.error());
    } else if (auto done = co_await (*tx)->commit(); !done) {
      failed(0, 0, done.error());
    }
    tx->reset();
    co_await unlock();
    if (failure_) co_return std::unexpected(migration_error(1));
    co_return Result<void>{};
  }

  /** @brief The highest version that was applied, 0: none. */
  Task<Result<uint64_t>> current_version() {
    if (auto r = co_await init(); !r) co_return std::unexpected(r.error());
    auto all = co_await applied();
    if (!all) co_return std::unexpected(all.error());
    co_return all->empty() ? 0 : *all->rbegin();
  }

  Task<Result<bool>> is_applied(uint64_t version) {
    if (auto r = co_await init(); !r) co_return std::unexpected(r.error());
    auto all = co_await applied();
    if (!all) co_return std::unexpected(all.error());
    co_return all->contains(version);
  }

  Task<Result<std::vector<MigrationStatus>>> status() {
    if (auto r = co_await init(); !r) co_return std::unexpected(r.error());
    auto rows = co_await conn_.query("SELECT version, applied_at FROM __schema_migrations");
    if (!rows) co_return std::unexpected(rows.error());
    std::vector<MigrationStatus> all;
    for (const auto &m : migrations_) all.push_back({.version = m.version, .description = m.description, .applied = false, .applied_at = {}});
    while (const IRow *row = co_await (*rows)->next()) {
      const auto v = static_cast<uint64_t>(row->get(uint16_t{0}).get<int64_t>());
      const auto it = std::ranges::find(all, v, &MigrationStatus::version);
      if (it == all.end()) continue;
      it->applied = true;
      it->applied_at = std::string(row->get(uint16_t{1}).get<std::string_view>());
    }
    if ((*rows)->error()) co_return std::unexpected((*rows)->error());
    co_return all;
  }

  /** @brief Apply all that have not been applied, also those with a lower version than others that were. */
  Task<Result<MigrationResult>> migrate() { return migrate_to(std::numeric_limits<uint64_t>::max()); }

  /** @brief Up to this version, and with it. */
  Task<Result<MigrationResult>> migrate_to(uint64_t target_version) {
    if (auto r = co_await init(); !r) co_return std::unexpected(r.error());
    auto before = co_await applied();
    if (!before) co_return std::unexpected(before.error());
    MigrationResult result;
    for (const Migration &m : migrations_) {
      if (m.version > target_version) break;
      bool now = false;
      if (!before->contains(m.version)) {
        auto r = co_await change(m, true);
        if (!r) co_return std::unexpected(r.error());
        now = *r;
      }
      ++(now ? result.applied : result.skipped);
      result.latest = m.version;
    }
    co_return result;
  }

  /** @brief Undo the one with the highest version. */
  Task<Result<void>> rollback() {
    auto now = co_await current_version();
    if (!now) co_return std::unexpected(now.error());
    if (*now == 0) co_return Result<void>{};
    const auto it = std::ranges::find(migrations_, *now, &Migration::version);
    if (it == migrations_.end()) co_return std::unexpected(migration_error(4));
    auto r = co_await change(*it, false);
    if (!r) co_return std::unexpected(r.error());
    co_return Result<void>{};
  }

  /** @brief Undo all that are higher than this one. */
  Task<Result<void>> rollback_to(uint64_t target_version) {
    if (auto r = co_await init(); !r) co_return std::unexpected(r.error());
    auto all = co_await applied();
    if (!all) co_return std::unexpected(all.error());
    // Look first: better nothing than half of it.
    std::vector<const Migration *> undo;
    for (auto v = all->rbegin(); v != all->rend() && *v > target_version; ++v) {
      const auto it = std::ranges::find(migrations_, *v, &Migration::version);
      if (it == migrations_.end()) co_return std::unexpected(migration_error(4));
      if (it->down.empty()) co_return std::unexpected(migration_error(5));
      undo.push_back(&*it);
    }
    for (const Migration *m : undo)
      if (auto r = co_await change(*m, false); !r) co_return std::unexpected(r.error());
    co_return Result<void>{};
  }

private:
  enum class Kind : uint8_t { Unknown, PostgreSQL, MySQL, SQLite };
  using Transaction = std::unique_ptr<ITransaction>;

  void failed(uint64_t version, size_t statement, std::error_code e) {
    if (failure_) return; // the first counts
    failure_ = Failure{.version = version, .statement = statement, .error = e, .message = std::string(conn_.error_message()), .is_partial = false};
  }

  /// The first value of the first row.
  Task<Result<std::string>> text(std::string sql) {
    auto rows = co_await conn_.query(sql);
    if (!rows) co_return std::unexpected(rows.error());
    std::string s;
    while (const IRow *row = co_await (*rows)->next()) {
      const Value v = row->get(uint16_t{0});
      s = v.is<int64_t>() ? std::to_string(v.get<int64_t>()) : std::string(v.get<std::string_view>());
    }
    if ((*rows)->error()) co_return std::unexpected((*rows)->error());
    co_return s;
  }

  /// Begin a transaction that no other runner has at the same time.
  Task<Result<Transaction>> lock() {
    if (kind_ == Kind::MySQL) { // it is the connection that holds it: a transaction may end in between
      const auto got = co_await text("SELECT GET_LOCK(CONCAT('qbuem-', MD5(DATABASE())), 20)");
      if (!got || *got != "1") {
        failed(0, 0, got ? make_error_code(DbError::LockTimeout) : got.error());
        co_return std::unexpected(failure_->error);
      }
    }
    auto tx = co_await conn_.begin(); // with SQLite this waits for others that write
    if (tx && kind_ == Kind::PostgreSQL)
      if (auto r = co_await text("SELECT 1 FROM pg_advisory_xact_lock(hashtext('__schema_migrations'))"); !r) tx = std::unexpected(r.error());
    if (!tx) {
      failed(0, 0, tx.error());
      co_await unlock();
      co_return std::unexpected(failure_->error);
    }
    co_return std::move(*tx);
  }
  Task<void> unlock() {
    if (kind_ == Kind::MySQL) (void)co_await text("SELECT RELEASE_LOCK(CONCAT('qbuem-', MD5(DATABASE())))");
  }

  Task<Result<std::set<uint64_t>>> applied() {
    auto rows = co_await conn_.query("SELECT version FROM __schema_migrations");
    if (!rows) co_return std::unexpected(rows.error());
    std::set<uint64_t> all;
    while (const IRow *row = co_await (*rows)->next()) all.insert(static_cast<uint64_t>(row->get(uint16_t{0}).get<int64_t>()));
    if ((*rows)->error()) co_return std::unexpected((*rows)->error());
    co_return all;
  }

  /// Apply it or undo it. False: another runner has done so.
  Task<Result<bool>> change(const Migration &m, bool up) {
    failure_.reset();
    const auto error = migration_error(up ? 2 : 3);
    if (!up && m.down.empty()) co_return std::unexpected(migration_error(5));
    const auto statements = split_sql(up ? m.up : m.down, kind_ == Kind::MySQL);
    if (!m.transaction) { // no lock either: that would be a transaction
      size_t i = 0;
      for (const auto sql : statements) {
        ++i;
        auto r = co_await conn_.query(sql);
        if (!r) {
          failed(m.version, i, r.error());
          failure_->is_partial = i > 1;
          co_return std::unexpected(error);
        }
      }
    }
    auto tx = co_await lock();
    if (!tx) {
      failure_->version = m.version;
      co_return std::unexpected(error);
    }
    auto now = co_await applied(); // again, with the lock
    if (!now) failed(m.version, 0, now.error());
    const bool is_done = now && now->contains(m.version) == up;
    size_t i = 0;
    if (now && !is_done) {
      for (const auto sql : m.transaction ? std::span(statements) : std::span(statements).first(0)) {
        ++i;
        if (auto r = co_await (*tx)->execute(sql); !r) {
          failed(m.version, i, r.error());
          break;
        }
      }
      if (!failure_) {
        const Value values[] = {static_cast<int64_t>(m.version), std::string_view(m.description)};
        Result<uint64_t> r; // not with ?: and two co_await, of which GCC may run the wrong one
        if (up) r = co_await (*tx)->execute("INSERT INTO __schema_migrations(version, description) VALUES ($1, $2)", values);
        else r = co_await (*tx)->execute("DELETE FROM __schema_migrations WHERE version = $1", std::span(values).first(1));
        if (!r) failed(m.version, 0, r.error());
      }
    }
    if (failure_ || is_done) {
      (void)co_await (*tx)->rollback();
    } else if (auto r = co_await (*tx)->commit(); !r) {
      failed(m.version, 0, r.error());
    }
    if (failure_) failure_->is_partial = !m.transaction || (kind_ == Kind::MySQL && (i > 1 || failure_->statement == 0));
    tx->reset();
    co_await unlock();
    if (failure_) co_return std::unexpected(error);
    co_return !is_done;
  }

  std::vector<Migration> migrations_;
  IConnection &conn_;
  Kind kind_ = Kind::Unknown;
  std::optional<Failure> failure_;
};

} // namespace qbuem::db::migration

/// The namespace of versions before 3.
namespace qbuem_routine {
namespace migration = qbuem::db::migration;
} // namespace qbuem_routine
