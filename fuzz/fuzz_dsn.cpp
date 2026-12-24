// A DSN comes from a configuration: it is understood or refused.
#include <cstdint>
#include <cstdlib>

#include "../src/detail/dsn.hpp"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t *bytes, size_t size) {
  std::string why;
  const auto d = qbuem::db::detail::Dsn::of({reinterpret_cast<const char *>(bytes), size}, why);
  if (!d && why.empty()) std::abort();
  if (d && d->scheme.empty()) std::abort();
  return 0;
}
