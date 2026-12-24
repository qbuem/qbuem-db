#!/usr/bin/env bash
# Build and run every fuzz target: TIME seconds each, JOBS at once. ONLY=fuzz/fuzz_x.cpp for one.
# STACK is the source of qbuem-stack. CXX has to be a Clang with libFuzzer.
set -uo pipefail
cd "$(dirname "$0")/.."
CXX=${CXX:-clang++} TIME=${TIME:-30} JOBS=${JOBS:-2} STACK=${STACK:-../qbuem-stack}
OUT=${OUT:-$(mktemp -d)}
one() {
  local name
  name=$(basename "$1" .cpp)
  if ! $CXX -std=c++23 ${CXXFLAGS:-} -g -O1 -fexperimental-library -fsanitize=fuzzer,address,undefined -fno-sanitize-recover=all -Iinclude -I"$STACK/include" "$1" -o "$OUT/$name" 2> "$OUT/$name.log"; then
    echo "  ✗ $name does not compile"; cat "$OUT/$name.log"; return 1
  fi
  mkdir -p "$OUT/corpus_$name"
  [ -d "fuzz/seeds/$name" ] && cp fuzz/seeds/"$name"/* "$OUT/corpus_$name/"
  if (cd "$OUT" && "./$name" -max_total_time="$TIME" -max_len=4096 -rss_limit_mb=2048 -timeout=10 "corpus_$name" > "$name.log" 2>&1); then
    echo "  ✓ $name  ($(grep -oE 'cov: [0-9]+' "$OUT/$name.log" | tail -1), $(grep -oE 'Done [0-9]+ runs' "$OUT/$name.log" | tail -1))"
  else
    echo "  ✗ $name"; tail -40 "$OUT/$name.log"; return 1
  fi
}
failed=0 running=0
for t in ${ONLY:-fuzz/fuzz_*.cpp}; do
  one "$t" & running=$((running + 1))
  if [ "$running" -ge "$JOBS" ]; then wait -n 2>/dev/null || { [ $? -eq 1 ] && failed=1; }; running=$((running - 1)); fi
done
for p in $(jobs -p); do wait "$p" || failed=1; done
exit $failed
