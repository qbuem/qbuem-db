#pragma once

#include <qbuem/core/awaiters.hpp>
#include <qbuem/core/dispatcher.hpp>
#include <qbuem/pipeline/task_group.hpp>
#include <qbuem/db/driver.hpp>

#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <future>
#include <string>
#include <thread>

namespace dbtest {

using namespace qbuem;
using namespace qbuem::db;
using namespace std::chrono_literals;

/// A dispatcher in the background, and `run()` to have it do something to the end.
class Loop {
public:
  explicit Loop(size_t threads = 1) : dispatcher(threads, kind()), thread_([this] { dispatcher.run(); }) {}
  Loop(const Loop &) = delete;
  Loop &operator=(const Loop &) = delete;
  ~Loop() {
    dispatcher.stop();
    thread_.join();
  }
  /// `f` returns a Task<void>. False if it has not ended in time.
  template <typename F>
  bool run(F f, std::chrono::seconds limit = 60s) {
    auto done = std::make_shared<std::promise<void>>();
    auto ended = done->get_future();
    dispatcher.spawn([](F g, std::shared_ptr<std::promise<void>> p) -> Task<void> {
      try {
        co_await g();
      } catch (const std::exception &e) {
        ADD_FAILURE() << "exception: " << e.what();
      }
      p->set_value();
    }(std::move(f), std::move(done)));
    if (ended.wait_for(limit) == std::future_status::ready) return true;
    ADD_FAILURE() << "still running after " << limit.count() << " s";
    std::_Exit(3); // what it holds is on this stack
  }
  Dispatcher dispatcher;

private:
  /// QBUEM_TEST_REACTOR=io_uring. Not to be had: then nothing was tested.
  static ReactorKind kind() {
    const char *wanted = std::getenv("QBUEM_TEST_REACTOR");
    if (wanted == nullptr) return ReactorKind::Default;
    const auto k = std::string_view(wanted) == "io_uring" ? ReactorKind::IoUring : ReactorKind::Default;
    EXPECT_EQ(make_reactor(k)->name(), wanted);
    return k;
  }
  std::thread thread_;
};

inline std::string server(const char *variable) {
  const char *dsn = std::getenv(variable);
  EXPECT_NE(dsn, nullptr) << variable << " is not set: see tool/servers.sh";
  return dsn != nullptr ? dsn : "";
}

inline std::string show(const Value &v) {
  switch (v.type()) {
  case Value::Type::Null: return "NULL";
  case Value::Type::Int64: return "i" + std::to_string(v.get<int64_t>());
  case Value::Type::Float64: return "f" + std::to_string(v.get<double>());
  case Value::Type::Bool: return v.get<bool>() ? "true" : "false";
  case Value::Type::Text: return "'" + std::string(v.get<std::string_view>()) + "'";
  case Value::Type::Blob: {
    std::string s = "x";
    static constexpr char kHex[] = "0123456789abcdef";
    for (const uint8_t b : v.get<BufferView>()) (s += kHex[b >> 4U]) += kHex[b & 15U];
    return s;
  }
  }
  return "?";
}

/// All rows as "a,b;c,d", or "error: ...".
inline Task<std::string> all(IConnection &c, std::string sql, std::vector<Value> params = {}) {
  auto r = co_await c.query(sql, params);
  if (!r) co_return "error: " + r.error().message();
  std::string s;
  while (const IRow *row = co_await (*r)->next()) {
    if (!s.empty()) s += ';';
    for (uint16_t i = 0; i < row->column_count(); ++i) (s += i > 0 ? "," : "") += show(row->get(i));
  }
  if ((*r)->error()) s += " error: " + (*r)->error().message();
  co_return s;
}

/// Reads many rows, and counts how often somebody else in the thread has a turn meanwhile.
inline Task<int> turns_of_others(IConnection &c, std::string sql, size_t rows) {
  struct Shared {
    int turns = 0;
    bool is_over = false;
  };
  const auto s = std::make_shared<Shared>();
  auto r = co_await c.query(sql, {});
  EXPECT_TRUE(r) << c.error_message();
  if (!r) co_return 0;
  TaskGroup others;
  others.spawn([](std::shared_ptr<Shared> x) -> Task<Result<void>> {
    for (; !x->is_over; ++x->turns) co_await sleep(0);
    co_return Result<void>{};
  }(s));
  size_t n = 0;
  while (co_await (*r)->next() != nullptr) ++n;
  s->is_over = true;
  (void)co_await others.join();
  EXPECT_EQ(n, rows);
  EXPECT_FALSE((*r)->error());
  co_return s->turns;
}

} // namespace dbtest
