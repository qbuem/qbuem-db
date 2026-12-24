// A text with several statements is cut into pieces of itself, in order, and each piece alone is one statement.
#include <qbuem/db/migration/migrator.hpp>
#include <qbuem/db/orm.hpp>

#include <cstdlib>

using namespace qbuem;
using namespace qbuem::db;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *bytes, size_t size) {
  if (size == 0) return 0;
  const bool backslash = (bytes[0] & 1U) != 0;
  const std::string_view sql(reinterpret_cast<const char *>(bytes + 1), size - 1);
  const char *at = sql.data();
  for (const auto piece : migration::split_sql(sql, backslash)) {
    if (piece.data() < at || piece.data() + piece.size() > sql.data() + sql.size()) std::abort();
    at = piece.data() + piece.size();
    if (migration::split_sql(piece, backslash).size() != 1) std::abort();
  }
  // A name that is taken for safe has nothing in it that could end it.
  if (is_safe_name(sql))
    for (const char c : sql)
      if (std::string_view(" ;()'-/*,=\\\n\0", 13).contains(c)) std::abort();
  for (const Value &v : {Value(sql), Value(static_cast<double>(size)), Value(BufferView(bytes, size))}) {
    int16_t i = 0;
    double d = 0;
    bool b = false;
    std::string s;
    (void)(orm::convert(v, i) | orm::convert(v, d) | orm::convert(v, b) | orm::convert(v, s));
  }
  return 0;
}
