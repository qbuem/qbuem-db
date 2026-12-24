#pragma once

/// SHA-1, for mysql_native_password and nothing else: it is broken for signatures.

#include <array>
#include <bit>
#include <cstdint>
#include <span>
#include <string_view>

namespace qbuem::db::detail {

using Sha1Digest = std::array<uint8_t, 20>;

inline Sha1Digest sha1(std::span<const uint8_t> data) noexcept {
  std::array<uint32_t, 5> h = {0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0};
  const uint64_t bits = uint64_t{data.size()} * 8;
  const size_t blocks = (data.size() + 8) / 64 + 1;
  const auto byte = [&](size_t i) -> uint32_t {
    if (i < data.size()) return data[i];
    if (i == data.size()) return 0x80;
    const size_t left = blocks * 64 - i;
    return left <= 8 ? static_cast<uint32_t>(bits >> (8 * (left - 1)) & 0xFF) : 0;
  };
  for (size_t b = 0; b < blocks; ++b) {
    std::array<uint32_t, 80> w{};
    for (size_t i = 0; i < 16; ++i) {
      const size_t at = b * 64 + i * 4;
      w[i] = byte(at) << 24U | byte(at + 1) << 16U | byte(at + 2) << 8U | byte(at + 3);
    }
    for (size_t i = 16; i < 80; ++i) w[i] = std::rotl(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
    auto v = h;
    for (size_t i = 0; i < 80; ++i) {
      uint32_t f = 0;
      if (i < 20) f = ((v[1] & v[2]) | (~v[1] & v[3])) + 0x5A827999;
      else if (i < 40) f = (v[1] ^ v[2] ^ v[3]) + 0x6ED9EBA1;
      else if (i < 60) f = ((v[1] & v[2]) | (v[1] & v[3]) | (v[2] & v[3])) + 0x8F1BBCDC;
      else f = (v[1] ^ v[2] ^ v[3]) + 0xCA62C1D6;
      const uint32_t t = std::rotl(v[0], 5) + f + v[4] + w[i];
      v = {t, v[0], std::rotl(v[1], 30), v[2], v[3]};
    }
    for (size_t i = 0; i < 5; ++i) h[i] += v[i];
  }
  Sha1Digest d{};
  for (size_t i = 0; i < 20; ++i) d[i] = static_cast<uint8_t>(h[i / 4] >> (24 - 8 * (i % 4)));
  return d;
}
inline Sha1Digest sha1(std::string_view s) noexcept { return sha1({reinterpret_cast<const uint8_t *>(s.data()), s.size()}); }

} // namespace qbuem::db::detail
