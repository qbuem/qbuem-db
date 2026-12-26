#pragma once
// The reactors to run a test with: the default one, and io_uring where it can be used.

#include <qbuem/core/platform_reactor.hpp>
#include <qbuem/core/reactor.hpp>

#include <string>
#include <utility>
#include <vector>

using NamedReactor = std::pair<std::string, qbuem::ReactorKind>;

inline std::vector<NamedReactor> kinds() {
  using qbuem::ReactorKind;
  std::vector<NamedReactor> k{{"Default", ReactorKind::Default}};
  if (qbuem::make_reactor(ReactorKind::IoUring)->name() == "io_uring") k.emplace_back("IoUring", ReactorKind::IoUring);
  return k;
}
