#pragma once

/**
 * @file qbuem/db/identifier.hpp
 * @brief Names in SQL. They cannot be parameters, so they have to be looked at before they go into the text.
 */

#include <algorithm>
#include <cstddef>
#include <string_view>

namespace qbuem::db {

/** @brief `[A-Za-z_][A-Za-z0-9_]*`, at most 128 of them. */
[[nodiscard]] constexpr bool is_safe_ident(std::string_view s) noexcept {
  if (s.empty() || s.size() > 128 || (s.front() >= '0' && s.front() <= '9')) return false;
  return std::ranges::all_of(s, [](char c) { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'; });
}

/** @brief Without the quotes around it, if there are: "name" or `name`. */
[[nodiscard]] constexpr std::string_view without_quotes(std::string_view s) noexcept {
  if (s.size() >= 2 && s.front() == s.back() && (s.front() == '"' || s.front() == '`')) s = s.substr(1, s.size() - 2);
  return s;
}

/** @brief The same with a schema, and quoted: `users`, `public.users`, `"order"`, `` `order` ``. */
[[nodiscard]] constexpr bool is_safe_name(std::string_view s) noexcept {
  while (true) {
    const size_t dot = s.find('.');
    if (!is_safe_ident(without_quotes(s.substr(0, dot)))) return false;
    if (dot == std::string_view::npos) return true;
    s.remove_prefix(dot + 1);
  }
}

} // namespace qbuem::db

/// The namespace of versions before 3.
namespace qbuem_routine::db_detail {
using qbuem::db::is_safe_ident;
} // namespace qbuem_routine::db_detail
