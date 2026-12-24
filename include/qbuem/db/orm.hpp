#pragma once

/**
 * @file qbuem/db/orm.hpp
 * @brief Rows as structs: SQL for them, their values, and functions that do both.
 *
 * @code
 * struct User { int64_t id; std::string email; std::optional<int> age; std::string created_at; };
 *
 * orm::register_table<User>("users")          // once, before other threads use it
 *     .dialect(orm::Dialect::PostgreSQL)
 *     .pk("id", &User::id)
 *     .col("email", &User::email)
 *     .col("age", &User::age)
 *     .col_server_default("created_at", &User::created_at);
 *
 * User u{.email = "a@example.com"};
 * auto r = co_await orm::insert(*conn, u);                          // u.id is set
 * auto found = co_await orm::find<User>(*conn, u.id);               // Result<std::optional<User>>
 * const auto &m = orm::meta<User>();
 * auto all = co_await orm::select<User>(*conn, m.sql_select_where("email"), m.bind_val(u.email));
 * @endcode
 *
 * ## Members
 * Integers up to 64 bits (no `uint64_t`), enums, `bool`, `float`, `double`, `std::string`,
 * `std::vector<uint8_t>`, and `std::optional` of these. A value that comes as another type is
 * converted if nothing is lost, such as a DECIMAL, which comes as text, to `double`, or 0 and 1 to
 * `bool`. If it does not fit, `read_row()` throws `std::range_error`, and the functions here
 * return `DbError::InvalidArgument`. NULL for a member that is not optional leaves its default.
 *
 * ## Names
 * go into the SQL as they are. So only letters, digits and _ are allowed, with a schema and
 * quotes if need be: anything else throws `std::invalid_argument`. Not so for `sql_*_raw_where()`:
 * never give them something from outside.
 */

#include <qbuem/core/task.hpp>
#include <qbuem/db/db_error.hpp>
#include <qbuem/db/detail/numbers.hpp>
#include <qbuem/db/driver.hpp>
#include <qbuem/db/identifier.hpp>
#include <qbuem/db/value.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <typeinfo>
#include <utility>
#include <vector>

namespace qbuem::db::orm {

using Value = qbuem::db::Value;

enum class Dialect {
  PostgreSQL, ///< $1; RETURNING; ON CONFLICT
  MySQL,      ///< ?; ON DUPLICATE KEY UPDATE. MariaDB too.
  SQLite,     ///< ?; ON CONFLICT. RETURNING only if asked for: the id is there without it.
};

enum class SortOrder { Asc, Desc };

// ─── Members ─────────────────────────────────────────────────────────────────

template <typename T>
concept OrmInt = std::integral<T> && !std::same_as<T, bool> && !std::same_as<T, char> && !std::same_as<T, wchar_t> && !std::same_as<T, char8_t> &&
                 !std::same_as<T, char16_t> && !std::same_as<T, char32_t> && (std::is_signed_v<T> || sizeof(T) < sizeof(int64_t));
template <typename T>
concept OrmFloat = std::same_as<T, double> || std::same_as<T, float>;
template <typename T>
concept OrmText = std::same_as<T, std::string>;
template <typename T>
concept OrmBool = std::same_as<T, bool>;
template <typename T>
concept OrmBlob = std::same_as<T, std::vector<uint8_t>>;
template <typename T>
concept OrmEnum = std::is_enum_v<T>;
template <typename T>
concept OrmScalar = OrmInt<T> || OrmFloat<T> || OrmText<T> || OrmBool<T> || OrmBlob<T> || OrmEnum<T>;
template <typename T>
concept OrmOptional = requires { typename T::value_type; } && OrmScalar<typename T::value_type> && std::same_as<T, std::optional<typename T::value_type>>;
template <typename T>
concept OrmField = OrmScalar<T> || OrmOptional<T>;

/** @brief As a parameter. Text and bytes are only referred to. */
template <OrmScalar F>
[[nodiscard]] Value to_value(const F &v) {
  if constexpr (OrmEnum<F> || OrmInt<F>) return static_cast<int64_t>(v);
  else if constexpr (OrmFloat<F>) return static_cast<double>(v);
  else if constexpr (OrmText<F>) return std::string_view(v);
  else if constexpr (OrmBlob<F>) return BufferView(v);
  else return v;
}
template <OrmScalar F>
[[nodiscard]] Value to_value(const std::optional<F> &v) {
  return v ? to_value(*v) : Value(null);
}

/** @brief Out of a row. False if something would be lost. */
template <OrmScalar F>
[[nodiscard]] bool convert(const Value &v, F &to) {
  const std::string_view text = v.get<std::string_view>(); // empty if it is none
  if constexpr (OrmEnum<F>) {
    std::underlying_type_t<F> n{};
    if (!convert(v, n)) return false;
    to = static_cast<F>(n);
    return true;
  } else if constexpr (OrmInt<F>) {
    int64_t n = 0;
    if (v.is<int64_t>()) n = v.get<int64_t>();
    else if (v.is<bool>()) n = v.get<bool>() ? 1 : 0;
    else if (const double d = v.get<double>(); v.is<double>()) {
      if (!(d >= -0x1p63 && d < 0x1p63) || static_cast<double>(static_cast<int64_t>(d)) != d) return false;
      n = static_cast<int64_t>(d);
    } else if (!db::detail::to_int(text, n)) return false;
    if (!std::in_range<F>(n)) return false;
    to = static_cast<F>(n);
    return true;
  } else if constexpr (OrmFloat<F>) {
    double d = v.get<double>();
    if (v.is<int64_t>()) d = static_cast<double>(v.get<int64_t>());
    else if (!v.is<double>() && !db::detail::to_double(text, d)) return false;
    to = static_cast<F>(d);
    return true;
  } else if constexpr (OrmBool<F>) {
    const auto n = v.get<int64_t>();
    if (!v.is<bool>() && !(v.is<int64_t>() && (n == 0 || n == 1))) return false;
    to = v.get<bool>() || n == 1;
    return true;
  } else if constexpr (OrmText<F>) {
    if (v.is<std::string_view>()) to = v.get<std::string_view>();
    else if (v.is<int64_t>()) to = std::to_string(v.get<int64_t>());
    else return false;
    return true;
  } else {
    const auto b = v.get<BufferView>();
    const auto t = v.get<std::string_view>();
    if (v.is<BufferView>()) to.assign(b.begin(), b.end());
    else if (v.is<std::string_view>()) to.assign(t.begin(), t.end());
    else return false;
    return true;
  }
}
template <OrmScalar F>
[[nodiscard]] bool convert(const Value &v, std::optional<F> &to) {
  return convert(v, to.emplace());
}

/** @throws std::range_error if it cannot be one. */
template <OrmScalar F>
[[nodiscard]] F from_value(const Value &v) {
  F to{};
  if (!v.is_null() && !convert(v, to)) throw std::range_error("orm: a value does not fit its type");
  return to;
}
template <OrmScalar F>
[[nodiscard]] std::optional<F> from_value_opt(const Value &v) {
  if (v.is_null()) return std::nullopt;
  return from_value<F>(v);
}

namespace detail {
/// Parameters. A few need no memory of their own.
class Params {
public:
  void push_back(const Value &v) {
    if (n_ < few_.size()) {
      few_[n_++] = v;
      return;
    }
    if (many_.empty()) many_.assign(few_.begin(), few_.end());
    many_.push_back(v);
  }
  [[nodiscard]] std::span<const Value> all() const noexcept { return many_.empty() ? std::span(few_).first(n_) : std::span(many_); }

private:
  std::array<Value, 12> few_;
  std::vector<Value> many_;
  size_t n_ = 0;
};
} // namespace detail

// ─── A table ─────────────────────────────────────────────────────────────────

/** @brief What is known about the table of `T`. Build it with `register_table()`, get it with `meta()`. */
template <typename T>
class TableMeta {
public:
  explicit TableMeta(std::string_view table) : table_(table) { (void)ident(table_); }

  /** @brief Before or after the columns. Default: PostgreSQL. */
  TableMeta &dialect(Dialect d) {
    dialect_ = d;
    return rebuild();
  }
  /** @brief The primary key, which the database makes: it is not part of an INSERT. */
  template <OrmField F>
  TableMeta &pk(std::string_view col, F T::*member) {
    return add(col, member, Kind::Key);
  }
  /** @brief A primary key that you make, such as a UUID. */
  template <OrmField F>
  TableMeta &pk_given(std::string_view col, F T::*member) {
    return add(col, member, Kind::GivenKey);
  }
  template <OrmField F>
  TableMeta &col(std::string_view name, F T::*member) {
    return add(name, member, Kind::Plain);
  }
  /** @brief A column that the database fills in, such as `created_at`: only read. */
  template <OrmField F>
  TableMeta &col_server_default(std::string_view name, F T::*member) {
    return add(name, member, Kind::ReadOnly);
  }

  [[nodiscard]] std::string_view table_name() const noexcept { return table_; }
  [[nodiscard]] std::string_view pk_col() const noexcept { return key_ != nullptr ? std::string_view(key_->col) : std::string_view{}; }
  [[nodiscard]] size_t field_count() const noexcept { return fields_.size(); }
  [[nodiscard]] Dialect get_dialect() const noexcept { return dialect_; }
  /** @brief How many rows one `sql_insert_batch()` can have: the databases have limits for parameters. */
  [[nodiscard]] size_t max_batch() const noexcept { return (dialect_ == Dialect::SQLite ? 32766 : 65535) / std::max<size_t>(insert_count_, 1); }

  // SELECT. `p` is the number of the parameter.

  [[nodiscard]] const std::string &sql_select_all() const noexcept { return select_; }
  /** @brief For `bind_pk()`: the row with this primary key. */
  [[nodiscard]] const std::string &sql_select_pk() const noexcept { return find_; }
  [[nodiscard]] std::string sql_select_where(std::string_view col, int p = 1) const { return where(select_, equal(col, p)); }
  [[nodiscard]] std::string sql_select_ordered(std::string_view col, std::string_view order_col, int p = 1, SortOrder order = SortOrder::Asc) const {
    return sql_select_where(col, p) + ordered(order_col, order);
  }
  [[nodiscard]] std::string sql_select_all_ordered(std::string_view order_col, SortOrder order = SortOrder::Asc) const {
    return select_ + ordered(order_col, order);
  }
  /** @param raw_where Any SQL. Not from outside! */
  [[nodiscard]] std::string sql_select_raw_where(std::string_view raw_where) const { return where(select_, raw_where); }
  /** @brief `col IN (...)` with `n` parameters. 0: no row. */
  [[nodiscard]] std::string sql_select_where_in(std::string_view col, size_t n, int start_p = 1) const { return where(select_, in(col, n, start_p)); }
  [[nodiscard]] std::string sql_select_where_null(std::string_view col) const { return where(select_, std::string(ident(col)) + " IS NULL"); }
  [[nodiscard]] std::string sql_select_where_not_null(std::string_view col) const { return where(select_, std::string(ident(col)) + " IS NOT NULL"); }
  [[nodiscard]] std::string sql_select_where_between(std::string_view col, int p1 = 1, int p2 = 2) const {
    return where(select_, std::string(ident(col)) + " BETWEEN " + ph(p1) + " AND " + ph(p2));
  }
  [[nodiscard]] std::string sql_select_where_like(std::string_view col, int p = 1) const {
    return where(select_, std::string(ident(col)) + " LIKE " + ph(p));
  }
  [[nodiscard]] std::string sql_select_where_multi(std::span<const std::string_view> cols, int start_p = 1) const {
    std::string all;
    for (const auto c : cols) (all += all.empty() ? "" : " AND ") += equal(c, start_p++);
    if (all.empty()) throw std::invalid_argument("orm: a WHERE without columns");
    return where(select_, all);
  }
  [[nodiscard]] std::string sql_select_where2(std::string_view c1, std::string_view c2, int p1 = 1, int p2 = 2) const {
    return where(select_, equal(c1, p1) + " AND " + equal(c2, p2));
  }
  [[nodiscard]] std::string sql_select_where3(std::string_view c1, std::string_view c2, std::string_view c3, int p1 = 1, int p2 = 2, int p3 = 3) const {
    return where(select_, equal(c1, p1) + " AND " + equal(c2, p2) + " AND " + equal(c3, p3));
  }
  [[nodiscard]] std::string sql_select_paged(int limit_p = 1, int offset_p = 2) const { return select_ + paged(limit_p, offset_p); }
  [[nodiscard]] std::string sql_select_where_paged(std::string_view col, int where_p = 1, int limit_p = 2, int offset_p = 3) const {
    return sql_select_where(col, where_p) + paged(limit_p, offset_p);
  }
  [[nodiscard]] std::string sql_select_all_ordered_paged(std::string_view order_col, SortOrder order = SortOrder::Asc, int limit_p = 1, int offset_p = 2) const {
    return sql_select_all_ordered(order_col, order) + paged(limit_p, offset_p);
  }

  [[nodiscard]] std::string sql_count() const { return "SELECT COUNT(*) FROM " + table_; }
  [[nodiscard]] std::string sql_count_where(std::string_view col, int p = 1) const { return where(sql_count(), equal(col, p)); }
  /** @param raw_where Any SQL. Not from outside! */
  [[nodiscard]] std::string sql_count_raw_where(std::string_view raw_where) const { return where(sql_count(), raw_where); }
  [[nodiscard]] std::string sql_count_where_in(std::string_view col, size_t n, int start_p = 1) const { return where(sql_count(), in(col, n, start_p)); }

  // Others. With RETURNING they give the whole row, in the order of `sql_select_all()`.

  /** @brief For `bind_insert()`. PostgreSQL: with RETURNING. */
  [[nodiscard]] const std::string &sql_insert() const noexcept { return insert_; }
  [[nodiscard]] std::string sql_insert(bool returning) const { return build_insert(1) + tail(returning); }
  /** @brief For `bind_batch()` of `n` objects, not more than `max_batch()`. */
  [[nodiscard]] std::string sql_insert_batch(size_t n, bool returning = true) const {
    if (n == 0 || n > max_batch()) throw std::invalid_argument("orm: a batch of " + std::to_string(n) + " rows");
    return build_insert(n) + tail(returning && dialect_ != Dialect::SQLite);
  }
  /** @brief For `bind_upsert()`: insert it, or update the row with this primary key. */
  [[nodiscard]] const std::string &sql_upsert_pk() const noexcept { return upsert_; }
  [[nodiscard]] std::string sql_upsert_pk(bool returning) const { return build_upsert() + tail(returning); }
  /** @brief For `bind_update()`. */
  [[nodiscard]] const std::string &sql_update_pk() const noexcept { return update_; }
  [[nodiscard]] std::string sql_update_pk(bool returning) const { return build_update() + tail(returning); }
  /** @brief `UPDATE table SET col = $1 WHERE pk = $2` */
  [[nodiscard]] std::string sql_update_col_pk(std::string_view col, bool returning = true) const {
    return "UPDATE " + table_ + " SET " + equal(col, 1) + " WHERE " + equal(pk_col(), 2) + tail(returning && dialect_ != Dialect::SQLite);
  }
  /** @brief For `bind_pk()`. */
  [[nodiscard]] const std::string &sql_delete_pk() const noexcept { return delete_; }
  [[nodiscard]] std::string sql_delete_where(std::string_view col) const { return where("DELETE FROM " + table_, equal(col, 1)); }
  [[nodiscard]] std::string sql_delete_where2(std::string_view c1, std::string_view c2) const {
    return where("DELETE FROM " + table_, equal(c1, 1) + " AND " + equal(c2, 2));
  }

  // Parameters. Text and bytes are those of the object, which has to stay.

  [[nodiscard]] std::vector<Value> bind_insert(const T &v) const { return bind_batch(std::span(&v, 1)); }
  [[nodiscard]] std::vector<Value> bind_batch(std::span<const T> objects) const {
    std::vector<Value> to;
    to.reserve(objects.size() * insert_count_);
    for (const T &v : objects) put_insert(to, v);
    return to;
  }
  [[nodiscard]] std::vector<Value> bind_upsert(const T &v) const {
    std::vector<Value> to;
    to.reserve(fields_.size());
    put_upsert(to, v);
    return to;
  }
  [[nodiscard]] std::vector<Value> bind_update(const T &v) const {
    std::vector<Value> to;
    to.reserve(fields_.size());
    put_update(to, v);
    return to;
  }
  /** @brief The same, to the end of anything with `push_back()`. */
  template <typename To>
  void put_insert(To &to, const T &v) const {
    for (const Field &f : fields_)
      if (f.is_inserted()) to.push_back(f.get(v));
  }
  template <typename To>
  void put_upsert(To &to, const T &v) const {
    for (const Field &f : fields_)
      if (f.kind != Kind::ReadOnly) to.push_back(f.get(v));
  }
  template <typename To>
  void put_update(To &to, const T &v) const {
    for (const Field &f : fields_)
      if (f.kind == Kind::Plain) to.push_back(f.get(v));
    if (key_ != nullptr) to.push_back(key_->get(v));
  }
  [[nodiscard]] std::vector<Value> bind_pk(const T &v) const {
    if (key_ == nullptr) return {};
    return {key_->get(v)};
  }
  template <OrmScalar F>
  [[nodiscard]] std::vector<Value> bind_val(const F &v) const {
    return {to_value(v)};
  }
  template <OrmScalar F1, OrmScalar F2>
  [[nodiscard]] std::vector<Value> bind_val2(const F1 &v1, const F2 &v2) const {
    return {to_value(v1), to_value(v2)};
  }
  template <OrmScalar F1, OrmScalar F2, OrmScalar F3>
  [[nodiscard]] std::vector<Value> bind_val3(const F1 &v1, const F2 &v2, const F3 &v3) const {
    return {to_value(v1), to_value(v2), to_value(v3)};
  }
  template <OrmScalar F>
  [[nodiscard]] std::vector<Value> bind_paged(const F &v, int64_t limit, int64_t offset) const {
    return {to_value(v), limit, offset};
  }
  template <std::ranges::input_range R>
    requires OrmScalar<std::ranges::range_value_t<R>>
  [[nodiscard]] std::vector<Value> bind_in(const R &values) const {
    std::vector<Value> to;
    for (const auto &v : values) to.push_back(to_value(v));
    return to;
  }

  // Rows

  /** @brief By the names of the columns, in any order. Those that are missing keep their default. */
  [[nodiscard]] T read_row(const IRow &row) const {
    T to{};
    for (const Field &f : fields_) set(f, to, row.get(without_quotes(f.col)));
    return to;
  }
  /** @brief The columns are those of `sql_select_all()`. Faster. */
  [[nodiscard]] T read_row_indexed(const IRow &row) const {
    T to{};
    uint16_t i = 0;
    for (const Field &f : fields_) set(f, to, row.get(i++));
    return to;
  }
  /** @brief Whether `read_row_indexed()` may be used for the rows of this kind. */
  [[nodiscard]] bool is_in_order(const IRow &row) const {
    if (row.column_count() != fields_.size()) return false;
    uint16_t i = 0;
    return std::ranges::all_of(fields_, [&](const Field &f) { return row.column_name(i++) == without_quotes(f.col); });
  }
  /** @brief Give the object the key that the database has made. */
  void set_key(T &v, int64_t id) const {
    if (key_ != nullptr && key_->kind == Kind::Key) set(*key_, v, Value(id));
  }

private:
  enum class Kind : uint8_t { Plain, Key, GivenKey, ReadOnly };

  struct Field {
    using Member = std::array<std::byte, sizeof(int T::*)>; ///< Some F T::*.
    std::string col;
    Kind kind;
    Member member;
    Value (*to)(const T &, const Member &);
    bool (*from)(T &, const Member &, const Value &);

    [[nodiscard]] bool is_inserted() const noexcept { return kind == Kind::Plain || kind == Kind::GivenKey; }
    [[nodiscard]] Value get(const T &v) const { return to(v, member); }
  };

  template <typename F>
  static F T::*as(const typename Field::Member &m) {
    F T::*p = nullptr;
    static_assert(sizeof(p) == sizeof(m));
    std::memcpy(&p, m.data(), sizeof(p));
    return p;
  }
  template <typename F>
  TableMeta &add(std::string_view col, F T::*member, Kind kind) {
    (void)ident(col);
    typename Field::Member m{};
    std::memcpy(m.data(), &member, sizeof(member));
    fields_.push_back({
        .col = std::string(col),
        .kind = kind,
        .member = m,
        .to = [](const T &v, const typename Field::Member &x) { return to_value(v.*as<F>(x)); },
        .from = [](T &v, const typename Field::Member &x, const Value &from) { return convert(from, v.*as<F>(x)); },
    });
    return rebuild();
  }
  static void set(const Field &f, T &to, const Value &v) {
    if (!v.is_null() && !f.from(to, f.member, v)) throw std::range_error("orm: the value of " + f.col + " does not fit its member");
  }

  [[nodiscard]] static std::string_view ident(std::string_view s) {
    if (!is_safe_name(s)) throw std::invalid_argument("orm: not a name for SQL: " + std::string(s));
    return s;
  }
  [[nodiscard]] std::string ph(int n) const { return dialect_ == Dialect::PostgreSQL ? "$" + std::to_string(n) : "?"; }
  void add_ph(std::string &to, size_t n) const {
    if (dialect_ != Dialect::PostgreSQL) {
      to += '?';
      return;
    }
    char digits[24];
    to += '$';
    to.append(digits, std::to_chars(digits, digits + sizeof digits, n).ptr);
  }
  [[nodiscard]] std::string equal(std::string_view col, int p) const { return std::string(ident(col)) + " = " + ph(p); }
  [[nodiscard]] static std::string where(std::string_view sql, std::string_view condition) {
    return std::string(sql).append(" WHERE ").append(condition);
  }
  [[nodiscard]] static std::string ordered(std::string_view col, SortOrder order) {
    return " ORDER BY " + std::string(ident(col)) + (order == SortOrder::Desc ? " DESC" : " ASC");
  }
  [[nodiscard]] std::string paged(int limit_p, int offset_p) const { return " LIMIT " + ph(limit_p) + " OFFSET " + ph(offset_p); }
  [[nodiscard]] std::string in(std::string_view col, size_t n, int start_p) const {
    std::string to(ident(col));
    to.reserve(to.size() + 8 + n * 7);
    to += " IN (";
    if (n == 0) to += "NULL"; // equals nothing, and () is not allowed
    for (size_t i = 0; i < n; ++i) {
      if (i > 0) to += ", ";
      add_ph(to, static_cast<size_t>(start_p) + i);
    }
    return to += ')';
  }
  /// The names of the fields for which `is` is true.
  template <typename Is>
  [[nodiscard]] std::string names(Is is) const {
    std::string to;
    for (const Field &f : fields_)
      if (is(f)) (to += to.empty() ? "" : ", ") += f.col;
    return to;
  }
  [[nodiscard]] std::string tail(bool returning) const {
    return returning && dialect_ != Dialect::MySQL ? " RETURNING " + names([](const Field &) { return true; }) : "";
  }
  [[nodiscard]] std::string build_insert(size_t rows) const {
    std::string to = "INSERT INTO " + table_ + "(" + names([](const Field &f) { return f.is_inserted(); }) + ") VALUES ";
    to.reserve(to.size() + rows * (insert_count_ * 8 + 4));
    size_t p = 0;
    for (size_t r = 0; r < rows; ++r) {
      to += r > 0 ? ", (" : "(";
      for (size_t i = 0; i < insert_count_; ++i) {
        if (i > 0) to += ", ";
        add_ph(to, ++p);
      }
      to += ')';
    }
    return to;
  }
  [[nodiscard]] std::string build_upsert() const {
    std::string values;
    std::string updates;
    size_t p = 0;
    for (const Field &f : fields_) {
      if (f.kind == Kind::ReadOnly) continue;
      if (p > 0) values += ", ";
      add_ph(values, ++p);
      if (f.kind != Kind::Plain) continue;
      (updates += updates.empty() ? "" : ", ") += f.col + " = " + (dialect_ == Dialect::MySQL ? "VALUES(" + f.col + ")" : "EXCLUDED." + f.col);
    }
    std::string to = "INSERT INTO " + table_ + "(" + names([](const Field &f) { return f.kind != Kind::ReadOnly; }) + ") VALUES (" + values + ")";
    const std::string key(pk_col());
    if (dialect_ == Dialect::MySQL) return to + " ON DUPLICATE KEY UPDATE " + (updates.empty() ? key + " = " + key : updates);
    return to + " ON CONFLICT (" + key + ") DO " + (updates.empty() ? "NOTHING" : "UPDATE SET " + updates);
  }
  [[nodiscard]] std::string build_update() const {
    std::string sets;
    int p = 0;
    for (const Field &f : fields_)
      if (f.kind == Kind::Plain) (sets += sets.empty() ? "" : ", ") += equal(f.col, ++p);
    return where("UPDATE " + table_ + " SET " + sets, equal(pk_col(), p + 1));
  }
  TableMeta &rebuild() {
    key_ = nullptr;
    insert_count_ = 0;
    size_t plain = 0;
    for (const Field &f : fields_) {
      if (f.kind == Kind::Key || f.kind == Kind::GivenKey) {
        if (key_ != nullptr) throw std::invalid_argument("orm: a second primary key: " + f.col);
        key_ = &f;
      }
      if (f.is_inserted()) ++insert_count_;
      if (f.kind == Kind::Plain) ++plain;
    }
    const bool returning = dialect_ == Dialect::PostgreSQL;
    select_ = "SELECT " + names([](const Field &) { return true; }) + " FROM " + table_;
    insert_ = insert_count_ != 0 ? build_insert(1) + tail(returning) : "";
    upsert_ = key_ != nullptr ? build_upsert() + tail(returning) : "";
    update_ = key_ != nullptr && plain != 0 ? build_update() + tail(returning) : "";
    find_ = key_ != nullptr ? where(select_, equal(key_->col, 1)) : "";
    delete_ = key_ != nullptr ? where("DELETE FROM " + table_, equal(key_->col, 1)) : "";
    return *this;
  }

  std::string table_;
  std::vector<Field> fields_;
  const Field *key_ = nullptr; ///< One of them.
  size_t insert_count_ = 0;
  Dialect dialect_ = Dialect::PostgreSQL;
  std::string select_;
  std::string find_;
  std::string insert_;
  std::string upsert_;
  std::string update_;
  std::string delete_;

public:
  TableMeta(const TableMeta &) = delete; // key_ refers to a field
  TableMeta &operator=(const TableMeta &) = delete;
  ~TableMeta() = default;
};

// ─── All tables ──────────────────────────────────────────────────────────────

template <typename T>
inline std::optional<TableMeta<T>> g_meta;

/** @brief At the start of the program: not while others use the one of before. */
template <typename T>
TableMeta<T> &register_table(std::string_view table_name) {
  return g_meta<T>.emplace(table_name);
}
template <typename T>
[[nodiscard]] const TableMeta<T> &meta() {
  if (!g_meta<T>) throw std::runtime_error(std::string("orm: no table was registered for ") + typeid(T).name());
  return *g_meta<T>;
}
template <typename T>
[[nodiscard]] bool is_registered() noexcept {
  return g_meta<T>.has_value();
}

// ─── Both together ───────────────────────────────────────────────────────────

/**
 * @brief All rows of a query. Its columns are found by their names.
 * @param params What text and bytes in them refer to has to stay until this is over.
 */
template <typename T>
Task<Result<std::vector<T>>> select(IConnection &conn, std::string sql, std::vector<Value> params = {}) {
  const TableMeta<T> &m = meta<T>();
  auto rows = co_await conn.query(sql, params);
  if (!rows) co_return std::unexpected(rows.error());
  std::vector<T> all;
  std::optional<bool> in_order;
  while (const IRow *row = co_await (*rows)->next()) {
    if (!in_order) in_order = m.is_in_order(*row);
    try {
      all.push_back(*in_order ? m.read_row_indexed(*row) : m.read_row(*row));
    } catch (const std::range_error &) {
      co_return std::unexpected(make_error_code(DbError::InvalidArgument));
    }
  }
  if ((*rows)->error()) co_return std::unexpected((*rows)->error());
  co_return all;
}

/** @brief The row with this primary key, if there is one. */
template <typename T, typename Key>
Task<Result<std::optional<T>>> find(IConnection &conn, Key key) {
  const TableMeta<T> &m = meta<T>();
  if (m.pk_col().empty()) throw std::invalid_argument("orm: a table without a primary key");
  std::array<Value, 1> id;
  if constexpr (OrmScalar<Key>) id[0] = to_value(key);
  else id[0] = Value(key); // such as a string_view
  auto rows = co_await conn.query(m.sql_select_pk(), id);
  if (!rows) co_return std::unexpected(rows.error());
  std::optional<T> found;
  while (const IRow *row = co_await (*rows)->next()) {
    if (found) continue;
    try {
      found = m.read_row_indexed(*row);
    } catch (const std::range_error &) {
      co_return std::unexpected(make_error_code(DbError::InvalidArgument));
    }
  }
  if ((*rows)->error()) co_return std::unexpected((*rows)->error());
  co_return found;
}

namespace detail {
/// Run it. If it returns a row, that is `v` then. @returns How many rows were changed.
template <typename T>
Task<Result<uint64_t>> store(IConnection &conn, const std::string &sql, std::span<const Value> params, T &v, bool sets_key) {
  const TableMeta<T> &m = meta<T>();
  auto rows = co_await conn.query(sql, params);
  if (!rows) co_return std::unexpected(rows.error());
  uint64_t n = 0;
  while (const IRow *row = co_await (*rows)->next()) {
    if (n++ != 0) continue;
    try {
      v = m.read_row_indexed(*row);
    } catch (const std::range_error &) {
      co_return std::unexpected(make_error_code(DbError::InvalidArgument));
    }
  }
  if ((*rows)->error()) co_return std::unexpected((*rows)->error());
  if (n == 0 && sets_key && (*rows)->last_insert_id() != 0) m.set_key(v, static_cast<int64_t>((*rows)->last_insert_id()));
  co_return n != 0 ? n : (*rows)->affected_rows();
}
} // namespace detail

/**
 * @brief INSERT. `v` gets the key that the database makes, and with PostgreSQL everything else as well.
 * @param v Has to stay until this is over, as with those that follow.
 */
template <typename T>
Task<Result<void>> insert(IConnection &conn, T &v) {
  const TableMeta<T> &m = meta<T>();
  detail::Params params;
  m.put_insert(params, v);
  auto r = co_await detail::store(conn, m.sql_insert(), params.all(), v, true);
  if (!r) co_return std::unexpected(r.error());
  co_return Result<void>{};
}

/** @brief INSERT of many, in as few statements as possible. One that fails may follow others that did not: use a transaction. */
template <typename T>
Task<Result<uint64_t>> insert_all(IConnection &conn, std::span<const T> all) {
  const TableMeta<T> &m = meta<T>();
  uint64_t n = 0;
  while (!all.empty()) {
    const auto some = all.first(std::min({all.size(), m.max_batch(), size_t{1000}}));
    const std::string sql = m.sql_insert_batch(some.size(), false);
    const auto params = m.bind_batch(some);
    auto r = co_await conn.query(sql, params);
    if (!r) co_return std::unexpected(r.error());
    n += (*r)->affected_rows();
    all = all.subspan(some.size());
  }
  co_return n;
}

/** @brief INSERT, or UPDATE of the row that has this primary key. */
template <typename T>
Task<Result<void>> upsert(IConnection &conn, T &v) {
  const TableMeta<T> &m = meta<T>();
  detail::Params params;
  m.put_upsert(params, v);
  auto r = co_await detail::store(conn, m.sql_upsert_pk(), params.all(), v, false);
  if (!r) co_return std::unexpected(r.error());
  co_return Result<void>{};
}

/** @brief UPDATE of all columns. @returns False if there is no row with this primary key. */
template <typename T>
Task<Result<bool>> update(IConnection &conn, T &v) {
  const TableMeta<T> &m = meta<T>();
  detail::Params params;
  m.put_update(params, v);
  auto r = co_await detail::store(conn, m.sql_update_pk(), params.all(), v, false);
  if (!r) co_return std::unexpected(r.error());
  co_return *r != 0;
}

/** @brief DELETE of the row with the primary key of `v`. @returns False if there is none. */
template <typename T>
Task<Result<bool>> remove(IConnection &conn, const T &v) {
  const TableMeta<T> &m = meta<T>();
  const auto params = m.bind_pk(v);
  auto r = co_await conn.query(m.sql_delete_pk(), params);
  if (!r) co_return std::unexpected(r.error());
  co_return (*r)->affected_rows() != 0;
}

} // namespace qbuem::db::orm

/// The namespace of versions before 3.
namespace qbuem_routine {
namespace orm = qbuem::db::orm;
} // namespace qbuem_routine
