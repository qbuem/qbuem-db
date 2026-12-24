#pragma once

/// $1, $2... for a database that only knows ?.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace qbuem::db::detail {

struct Placeholders {
  std::string sql;
  std::vector<uint16_t> order; ///< Which parameter belongs to each ?, from 0. Empty: one after the other.

  /**
   * `$2 ... $1 ... $1` becomes `? ... ? ... ?` and 1, 0, 0. Not in strings, quoted names and comments.
   * A statement with ? is left alone. False if a number cannot be: $0, more than 65535, or both kinds in one.
   * @param backslash Whether \' does not end a string.
   */
  static bool rewrite(std::string_view s, bool backslash, Placeholders &to) {
    to.sql.clear();
    to.order.clear();
    if (!s.contains('$')) {
      to.sql = s;
      return true;
    }
    to.sql.reserve(s.size());
    bool has_plain = false;
    const auto word = [](char c) {
      return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '$' || static_cast<unsigned char>(c) >= 128;
    };
    for (size_t i = 0; i < s.size();) {
      const char c = s[i];
      const char next = i + 1 < s.size() ? s[i + 1] : '\0';
      size_t end = i + 1;
      if (c == '\'' || c == '"' || c == '`') {
        while (end < s.size() && s[end] != c) end += s[end] == '\\' && backslash && c != '`' ? 2 : 1;
        ++end; // a doubled quote begins another string
      } else if (c == '#' || (c == '-' && next == '-')) {
        end = s.find('\n', i);
      } else if (c == '/' && next == '*') {
        end = s.find("*/", i + 2);
        if (end != std::string_view::npos) end += 2;
      } else if (c == '$' && next >= '0' && next <= '9') {
        uint32_t n = 0;
        for (; end < s.size() && s[end] >= '0' && s[end] <= '9'; ++end)
          if (n <= UINT16_MAX) n = n * 10 + static_cast<uint32_t>(s[end] - '0');
        if (n == 0 || n > UINT16_MAX || to.order.size() == UINT16_MAX) return false;
        to.order.push_back(static_cast<uint16_t>(n - 1));
        to.sql += '?';
        i = end;
        continue;
      } else if (word(c)) { // a name may have a $1 in it
        while (end < s.size() && word(s[end])) ++end;
      } else if (c == '?') {
        has_plain = true;
      }
      if (end > s.size()) end = s.size(); // not closed: the database will say so
      to.sql.append(s.substr(i, end - i));
      i = end;
    }
    return to.order.empty() || !has_plain;
  }
};

} // namespace qbuem::db::detail
