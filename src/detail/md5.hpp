#pragma once

/// MD5, for servers of PostgreSQL that still keep passwords that way, and nothing else.

#include <array>
#include <bit>
#include <cstdint>
#include <string>
#include <string_view>

namespace qbuem::db::detail {

/// In hexadecimal digits, as PostgreSQL wants it.
inline std::string md5(std::string_view data) {
  // floor(2^32 * abs(sin(i + 1)))
  static constexpr std::array<uint32_t, 64> kSines = {
      0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1,
      0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453,
      0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942,
      0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05,
      0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d,
      0x85845dd1, 0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391};
  static constexpr std::array<std::array<int, 4>, 4> kTurns = {{{7, 12, 17, 22}, {5, 9, 14, 20}, {4, 11, 16, 23}, {6, 10, 15, 21}}};
  std::string all(data);
  all += '\x80';
  all.append((120 - all.size() % 64) % 64, '\0');
  for (int i = 0; i < 8; ++i) all += static_cast<char>(uint64_t{data.size()} * 8 >> (8 * i) & 0xFF);
  std::array<uint32_t, 4> h = {0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476};
  for (size_t block = 0; block < all.size(); block += 64) {
    const auto word = [&](size_t i) {
      uint32_t w = 0;
      for (size_t k = 0; k < 4; ++k) w |= uint32_t{static_cast<uint8_t>(all[block + i * 4 + k])} << (8 * k);
      return w;
    };
    auto [a, b, c, d] = h;
    for (size_t i = 0; i < 64; ++i) {
      uint32_t f = 0;
      size_t at = 0;
      switch (i / 16) {
      case 0: f = (b & c) | (~b & d), at = i; break;
      case 1: f = (d & b) | (~d & c), at = (5 * i + 1) % 16; break;
      case 2: f = b ^ c ^ d, at = (3 * i + 5) % 16; break;
      default: f = c ^ (b | ~d), at = 7 * i % 16; break;
      }
      const uint32_t turned = std::rotl(a + f + kSines[i] + word(at), kTurns[i / 16][i % 4]);
      a = d, d = c, c = b, b += turned;
    }
    h[0] += a, h[1] += b, h[2] += c, h[3] += d;
  }
  std::string text;
  for (const uint32_t v : h)
    for (int i = 0; i < 4; ++i)
      for (const int shift : {4, 0}) text += "0123456789abcdef"[v >> (8 * i + shift) & 15U];
  return text;
}

} // namespace qbuem::db::detail
