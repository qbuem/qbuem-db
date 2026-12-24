// What a PostgreSQL server may send, whole and in pieces: the same events, and nothing worse.
#include "../src/detail/pg_wire.hpp"

#include <cstdlib>
#include <cstring>

using namespace qbuem;
using namespace qbuem::db;
using namespace qbuem::db::pg;

static void show(const RowValues &row, std::string &to) {
  for (const Value &v : row.values) {
    to += static_cast<char>('0' + static_cast<int>(v.type()));
    if (v.is<std::string_view>()) to += v.get<std::string_view>();
    if (v.is<int64_t>()) to += std::to_string(v.get<int64_t>());
    if (v.is<BufferView>())
      for (const uint8_t b : v.get<BufferView>()) to += static_cast<char>(b);
    to += ',';
  }
}

static std::string play(std::string_view wire, uint8_t how, size_t piece) {
  Answer a;
  a.expect((how & 1U) != 0);
  std::optional<Answer> own;
  RowValues row;
  std::string seen;
  std::string formats;
  while (true) {
    if ((how & 2U) != 0 && !own) own = a.split(); // somebody else needs the connection
    Answer &from = own ? *own : a;
    const bool had_all = from.has_all();
    const Got g = from.next();
    if (g == Got::Nothing) {
      if (from.is_over() || wire.empty()) break;
      if (had_all) std::abort(); // it said that nothing was missing
      const auto room = from.in.room();
      const size_t n = std::min({room.size(), wire.size(), piece});
      std::memcpy(room.data(), wire.data(), n);
      from.in.received(n, n == room.size());
      wire.remove_prefix(n);
      continue;
    }
    seen += static_cast<char>('a' + static_cast<int>(g));
    if (g == Got::Garbage) break;
    if (g == Got::Error) seen += from.text + from.code;
    if (g == Got::Done) seen += from.tag + std::to_string(count_in(from.tag));
    if (g == Got::Ready) {
      seen += own ? a.status : from.status;
      if (own && a.status != own->status) std::abort();
      break;
    }
    if (g == Got::Columns && from.has_columns) {
      auto c = columns_of(from.definitions);
      if (c == nullptr) {
        seen += "none";
        break;
      }
      for (size_t i = 0; i <= c->all.size(); ++i) seen += c->name(i);
      if ((how & 4U) != 0) c = binary(*c, formats);
      row.set(c);
    }
    if (g == Got::Row) {
      if (row.columns == nullptr) continue;
      if (row.read(from.payload)) show(row, seen);
      else seen += "bad";
    }
  }
  return seen;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *bytes, size_t size) {
  if (size < 2) return 0;
  // The lengths are made here: the fuzzer would hardly find them.
  std::string wire;
  for (std::string_view s(reinterpret_cast<const char *>(bytes + 2), size - 2); s.size() >= 2;) {
    const size_t n = std::min<size_t>(static_cast<uint8_t>(s[1]) & 0x7FU, s.size() - 2);
    const bool odd = (static_cast<uint8_t>(s[1]) & 0x80U) != 0 && (bytes[1] & 0x80U) != 0;
    wire += s[0];
    store(wire, static_cast<uint32_t>(odd ? n : n + 4));
    wire += s.substr(2, n);
    s.remove_prefix(n + 2);
  }
  if (play(wire, bytes[0], 1 << 20) != play(wire, bytes[0], (bytes[1] & 0x7FU) + size_t{1})) std::abort();
  return 0;
}
