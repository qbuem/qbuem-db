// What a Redis server may send, whole and in pieces: the same answers, and nothing worse.
#include <qbuem/db/resp_parser.hpp>

#include <cstdlib>
#include <cstring>

using namespace qbuem::redis;

static void show(const RedisValue &v, std::string &to) {
  to += static_cast<char>('0' + static_cast<int>(v.type()));
  to += std::to_string(v.as_int());
  to += v.as_string();
  for (const auto &e : v.as_array()) show(e, to);
  to += ';';
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *bytes, size_t size) {
  if (size < 1) return 0;
  const size_t seed = bytes[0];
  const std::string_view wire(reinterpret_cast<const char *>(bytes + 1), size - 1);
  std::string whole;
  std::string pieces;
  {
    RespParser p;
    std::string_view data = wire;
    auto g = p.parse(data);
    for (; g == RespParser::Got::Answer; g = p.parse(data)) show(p.take(), whole);
    if (g == RespParser::Got::Garbage) whole += "garbage";
    else if (!data.empty()) std::abort();
  }
  {
    RespParser p;
    auto g = RespParser::Got::Nothing;
    size_t n = seed;
    for (size_t at = 0; at < wire.size() && g != RespParser::Got::Garbage;) {
      n = n * 31 + 7;
      std::string_view data = wire.substr(at, 1 + n % (seed % 2 == 0 ? 3 : 40));
      at += data.size();
      if (auto room = p.room(); !room.empty()) {
        const size_t direct = std::min(room.size(), data.size());
        std::memcpy(room.data(), data.data(), direct);
        p.received(direct);
        data.remove_prefix(direct);
      }
      while ((g = p.parse(data)) == RespParser::Got::Answer) show(p.take(), pieces);
    }
    if (g == RespParser::Got::Garbage) pieces += "garbage";
  }
  if (whole != pieces) std::abort();
  return 0;
}
