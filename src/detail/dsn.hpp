#pragma once

/// scheme://user:password@host:port/path?name=value

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace qbuem::db::detail {

struct Dsn {
  std::string scheme;
  std::string user;
  std::string password;
  std::string host; ///< An IPv6 address without its brackets.
  uint16_t port = 0;
  std::string path; ///< After the '/'.
  std::vector<std::pair<std::string, std::string>> parameters;

  /// Says what is wrong in `why`, never the password.
  static std::optional<Dsn> of(std::string_view s, std::string &why) {
    Dsn d;
    const auto fail = [&why](const char *text) {
      why = text;
      return std::nullopt;
    };
    const size_t colon = s.find("://");
    if (colon == std::string_view::npos || colon == 0) return fail("a DSN begins with a scheme and ://");
    d.scheme = s.substr(0, colon);
    s.remove_prefix(colon + 3);
    if (const size_t q = s.find('?'); q != std::string_view::npos) {
      for (std::string_view rest = s.substr(q + 1); !rest.empty();) {
        const size_t end = std::min(rest.find('&'), rest.size());
        const std::string_view one = rest.substr(0, end);
        rest.remove_prefix(std::min(end + 1, rest.size()));
        const size_t is = one.find('=');
        if (is == std::string_view::npos || is == 0) return fail("a parameter of a DSN is name=value");
        auto &p = d.parameters.emplace_back();
        if (!decode(one.substr(0, is), p.first) || !decode(one.substr(is + 1), p.second)) return fail("wrong % in a DSN");
      }
      s = s.substr(0, q);
    }
    // A password may have an '@' or '/' that somebody forgot to encode: the last '@' counts.
    if (const size_t at = s.rfind('@'); at != std::string_view::npos) {
      const std::string_view who = s.substr(0, at);
      const size_t c = who.find(':');
      if (!decode(who.substr(0, c), d.user)) return fail("wrong % in the user of a DSN");
      if (c != std::string_view::npos && !decode(who.substr(c + 1), d.password)) return fail("wrong % in the password of a DSN");
      s.remove_prefix(at + 1);
    }
    if (const size_t slash = s.find('/'); slash != std::string_view::npos) {
      if (!decode(s.substr(slash + 1), d.path)) return fail("wrong % in the path of a DSN");
      s = s.substr(0, slash);
    }
    if (s.starts_with('[')) {
      const size_t end = s.find(']');
      if (end == std::string_view::npos) return fail("a [ without ] in a DSN");
      d.host = s.substr(1, end - 1);
      s.remove_prefix(end + 1);
      if (!s.empty() && s.front() != ':') return fail("only a port can follow a ]");
    } else {
      const size_t c = s.find(':');
      if (!decode(s.substr(0, c), d.host)) return fail("wrong % in the host of a DSN");
      s.remove_prefix(c == std::string_view::npos ? s.size() : c);
    }
    if (!s.empty()) {
      s.remove_prefix(1);
      if (!number(s, d.port) || d.port == 0) return fail("the port of a DSN is a number from 1 to 65535");
    }
    return d;
  }

  template <typename T>
  static bool number(std::string_view s, T &to) {
    const auto r = std::from_chars(s.data(), s.data() + s.size(), to);
    return r.ec == std::errc{} && r.ptr == s.data() + s.size();
  }

private:
  static int hex(char c) noexcept {
    if (c >= '0' && c <= '9') return c - '0';
    c = static_cast<char>(c | 0x20);
    return c >= 'a' && c <= 'f' ? c - 'a' + 10 : -1;
  }
  static bool decode(std::string_view s, std::string &to) {
    to.clear();
    for (size_t i = 0; i < s.size(); ++i) {
      if (s[i] != '%') {
        to += s[i];
        continue;
      }
      const int high = i + 2 < s.size() ? hex(s[i + 1]) : -1;
      const int low = high >= 0 ? hex(s[i + 2]) : -1;
      if (low < 0 || (high == 0 && low == 0)) return false; // no zero bytes
      to += static_cast<char>(high * 16 + low);
      i += 2;
    }
    return true;
  }
};

} // namespace qbuem::db::detail
