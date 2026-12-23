#pragma once

/// Numbers out of the text of a database, whatever the locale of the program.

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <string_view>
#include <version>
#if !defined(__cpp_lib_to_chars)
#include <clocale>
#if __has_include(<xlocale.h>)
#include <xlocale.h>
#endif
#endif

namespace qbuem::db::detail {

inline bool to_int(std::string_view s, int64_t &v) noexcept {
  const auto r = std::from_chars(s.data(), s.data() + s.size(), v);
  return r.ec == std::errc{} && r.ptr == s.data() + s.size();
}

/// Also "NaN", "Infinity" and "-Infinity".
inline bool to_double(std::string_view s, double &v) {
#if defined(__cpp_lib_to_chars)
  const auto r = std::from_chars(s.data(), s.data() + s.size(), v);
  return r.ec == std::errc{} && r.ptr == s.data() + s.size();
#else
  static const locale_t c = ::newlocale(LC_ALL_MASK, "C", nullptr);
  const std::string text(s);
  char *end = nullptr;
  v = ::strtod_l(text.c_str(), &end, c);
  return !text.empty() && end == text.c_str() + text.size();
#endif
}

/// Room for any int64_t and double.
inline constexpr size_t kNumberSize = 32;

template <typename T>
size_t put_number(char *to, T v) noexcept {
  return static_cast<size_t>(std::to_chars(to, to + kNumberSize, v).ptr - to);
}

} // namespace qbuem::db::detail
