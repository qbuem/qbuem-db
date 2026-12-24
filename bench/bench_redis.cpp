// Latency, throughput and allocations of the Redis client: bench_redis <dsn>
#include <qbuem/core/dispatcher.hpp>
#include <qbuem/db/redis_client.hpp>

#include "meter.hpp"

#include <atomic>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace qbuem;
using namespace qbuem::redis;

static Task<void> one_after_the_other(RedisClient &r, int n, int &left) {
  for (int i = 0; i < n; ++i)
    if (!co_await r.get("small")) std::abort();
  --left;
}

static Task<void> run(std::string dsn, std::atomic<bool> &over) {
  auto made = co_await RedisClient::connect(dsn);
  if (!made) {
    std::printf("no connection: %s\n", std::string(db::last_connect_error()).c_str());
    over = true;
    co_return;
  }
  RedisClient &r = **made;
  (void)co_await r.set("small", "0123456789abcdef");
  (void)co_await r.set("large", std::string(100'000, 'x'));
  (void)co_await r.del("list");
  for (int i = 0; i < 1000; ++i) (void)co_await r.rpush("list", "item " + std::to_string(i));
  for (int i = 0; i < 2000; ++i) (void)co_await r.get("small");
  {
    Meter m("GET 16 bytes, one after the other", 50000);
    for (int i = 0; i < 50000; ++i) {
      m.begin();
      if (!co_await r.get("small")) std::abort();
      m.end();
    }
  }
  {
    Meter m("GET 100 KB", 5000);
    for (int i = 0; i < 5000; ++i) {
      m.begin();
      if (!co_await r.get("large")) std::abort();
      m.end();
    }
  }
  {
    Meter m("LRANGE of 1000 strings", 5000);
    for (int i = 0; i < 5000; ++i) {
      m.begin();
      if ((co_await r.lrange("list", 0, -1))->size() != 1000) std::abort();
      m.end();
    }
  }
  {
    Rate rate("GET 16 bytes, 50 coroutines at once", 1'000'000);
    int left = 50;
    std::vector<Task<void>> all;
    for (int i = 0; i < 50; ++i) {
      all.push_back(one_after_the_other(r, 20000, left));
      all.back().start();
    }
    for (auto &t : all) co_await t;
  }
  {
    Rate rate("GET 16 bytes, 100 in one packet", 1'000'000);
    std::vector<Call<std::optional<std::string>>> calls;
    calls.reserve(100);
    for (int i = 0; i < 10000; ++i) {
      calls.clear();
      for (int k = 0; k < 100; ++k) calls.push_back(r.get("small"));
      for (auto &c : calls)
        if (!co_await c) std::abort();
    }
  }
  over = true;
}

int main(int argc, char **argv) {
  if (argc < 2) return 2;
  Dispatcher d(1);
  std::jthread t([&] { d.run(); });
  std::atomic<bool> over{false};
  d.spawn(run(argv[1], over));
  while (!over) std::this_thread::sleep_for(std::chrono::milliseconds(5));
  d.stop();
}
