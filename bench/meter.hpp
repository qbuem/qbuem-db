#pragma once
// How long something takes, and how often it allocates. For one program: it replaces malloc() on Linux, and
// counts only `new` elsewhere.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <vector>

inline std::atomic<uint64_t> g_allocations{0};
#ifdef __GLIBC__
extern "C" {
void *__libc_malloc(size_t);
void *__libc_calloc(size_t, size_t);
void *__libc_realloc(void *, size_t);
void *malloc(size_t n) { return g_allocations.fetch_add(1, std::memory_order_relaxed), __libc_malloc(n); }
void *calloc(size_t n, size_t m) { return g_allocations.fetch_add(1, std::memory_order_relaxed), __libc_calloc(n, m); }
void *realloc(void *p, size_t n) { return g_allocations.fetch_add(1, std::memory_order_relaxed), __libc_realloc(p, n); }
}
#else
void *operator new(size_t n) {
  g_allocations.fetch_add(1, std::memory_order_relaxed);
  if (void *p = std::malloc(n)) return p;
  throw std::bad_alloc();
}
void operator delete(void *p) noexcept { std::free(p); }
void operator delete(void *p, size_t) noexcept { std::free(p); }
#endif

using Clock = std::chrono::steady_clock;

struct Meter {
  const char *name;
  std::vector<double> us;
  uint64_t before = 0;
  Clock::time_point start;
  Meter(const char *n, size_t rounds) : name(n) {
    us.reserve(rounds);
    before = g_allocations;
  }
  void begin() { start = Clock::now(); }
  void end() { us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - start).count()); }
  ~Meter() {
    const double a = static_cast<double>(g_allocations - before) / static_cast<double>(us.size());
    std::sort(us.begin(), us.end());
    const auto at = [&](double q) { return us[static_cast<size_t>(q * static_cast<double>(us.size() - 1))]; };
    std::printf("%-44s p50 %8.1f  p99 %8.1f  p99.9 %8.1f us  %6.1f allocations\n", name, at(0.5), at(0.99), at(0.999), a);
  }
};

struct Rate {
  const char *name;
  double n;
  uint64_t before = g_allocations;
  Clock::time_point start = Clock::now();
  Rate(const char *text, double count) : name(text), n(count) {}
  ~Rate() {
    const double s = std::chrono::duration<double>(Clock::now() - start).count();
    const double a = static_cast<double>(g_allocations - before) / n;
    std::printf("%-44s %10.0f a second                       %6.1f allocations\n", name, n / s, a);
  }
};
