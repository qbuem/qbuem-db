// What a MySQL server may send, whole and in pieces: the same events, and nothing worse.
// Also the SQL that placeholders are looked for in.
#include "../src/detail/mysql_wire.hpp"
#include "../src/detail/placeholders.hpp"

#include <cstdlib>
#include <cstring>

using namespace qbuem;
using namespace qbuem::db;
using namespace qbuem::db::mysql;

static void show(const RowValues &row, std::string &to) {
  for (const Value &v : row.values) {
    to += static_cast<char>('0' + static_cast<int>(v.type()));
    to += v.get<std::string_view>();
    to += std::to_string(v.get<int64_t>());
    for (const uint8_t b : v.get<BufferView>()) to += static_cast<char>(b);
    to += ',';
  }
}

static std::string play(std::string_view wire, uint8_t how, size_t piece) {
  Answer a;
  a.has_eof = (how & 1U) != 0;
  a.expect(1, (how & 2U) != 0);
  const bool is_binary = (how & 4U) != 0;
  RowValues row;
  std::string seen;
  while (true) {
    const bool had_all = a.has_all();
    const Got g = a.next();
    if (g == Got::Nothing) {
      if (a.is_over() || wire.empty()) break;
      const auto room = a.in.room();
      const size_t n = std::min({room.size(), wire.size(), piece});
      std::memcpy(room.data(), wire.data(), n);
      a.in.received(n, n == room.size());
      wire.remove_prefix(n);
      if (had_all) std::abort(); // it said that nothing was missing
      continue;
    }
    seen += static_cast<char>('a' + static_cast<int>(g));
    if (g == Got::Error || g == Got::Garbage) {
      seen += a.text;
      break;
    }
    if (g == Got::Ok) seen += std::to_string(a.affected) + ' ' + std::to_string(a.last_id) + ' ' + std::to_string(a.status);
    if (g == Got::Columns) {
      const auto c = columns_of(a.definitions);
      if (c == nullptr) {
        seen += "none";
        break;
      }
      for (size_t i = 0; i <= c->all.size(); ++i) seen += c->name(i);
      row.set(c);
    }
    if (g == Got::Row) {
      if (row.columns == nullptr) std::abort();
      if (is_binary ? row.read_binary(a.payload) : row.read_text(a.payload)) show(row, seen);
      else seen += "bad";
    }
    if (g != Got::Row && a.is_over()) break;
  }
  return seen;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *bytes, size_t size) {
  if (size < 2) return 0;
  const std::string_view rest(reinterpret_cast<const char *>(bytes + 2), size - 2);
  if ((bytes[0] & 8U) != 0) {
    db::detail::Placeholders p;
    if (db::detail::Placeholders::rewrite(rest, (bytes[0] & 1U) != 0, p) && p.order.empty() && p.sql != rest) std::abort();
    return 0;
  }
  // The heads of the packets are made here: the fuzzer would hardly find them.
  std::string wire;
  uint8_t number = 1;
  for (std::string_view s = rest; !s.empty(); ++number) {
    const size_t n = std::min<size_t>(static_cast<uint8_t>(s[0]) & 0x7FU, s.size() - 1);
    const bool odd = (static_cast<uint8_t>(s[0]) & 0x80U) != 0 && (bytes[1] & 0x80U) != 0;
    store(wire, static_cast<uint32_t>(n) | static_cast<uint32_t>(odd ? 0 : number) << 24U);
    wire += s.substr(1, n);
    s.remove_prefix(n + 1);
  }
  if (play(wire, bytes[0], 1 << 20) != play(wire, bytes[0], (bytes[1] & 0x7FU) + size_t{1})) std::abort();
  return 0;
}
