#!/usr/bin/env bash
# Every public header must compile on its own, without warnings.
#
#   CXX=g++-14 STACK=../qbuem-stack JOBS=4 tool/check_headers.sh [extra compiler flags]
set -uo pipefail
cd "$(dirname "$0")/.."
export CXX="${CXX:-c++}" FLAGS="-std=c++23 -Wall -Wextra -Wpedantic -Werror -Iinclude -I${STACK:-../qbuem-stack}/include $*"
OUT="$(mktemp -d)"; trap 'rm -rf "$OUT"' EXIT
export OUT
check() {
  local tu="$OUT/${1//\//_}.cpp"
  printf '#include <%s>\n#include <%s>\n' "${1#include/}" "${1#include/}" > "$tu"
  # shellcheck disable=SC2086
  $CXX $FLAGS -fsyntax-only "$tu" > "$tu.log" 2>&1 || { echo "✗ $1"; grep -E 'error' -A3 "$tu.log" | head -"${LINES_EACH:-6}" | sed 's/^/    /'; touch "$OUT/failed"; }
}
export -f check
find include -name '*.hpp' | sort | xargs -P "${JOBS:-4}" -I{} bash -c 'check {}'
# And all of them together: names must not clash.
(cd include && find qbuem -name '*.hpp' | sort | sed 's/.*/#include <&>/') > "$OUT/all.cpp"
# shellcheck disable=SC2086
$CXX $FLAGS -fsyntax-only "$OUT/all.cpp" || { echo "✗ all headers together"; touch "$OUT/failed"; }
[ ! -e "$OUT/failed" ] && echo "All headers compile on their own."
