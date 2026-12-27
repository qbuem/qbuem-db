#pragma once

/// Waiting for a socket that belongs to a library, with a deadline.

#include <qbuem/core/reactor.hpp>

#include <chrono>
#include <coroutine>
#include <cstdint>
#include <system_error>
#include <utility>

namespace qbuem::db::detail {

using Clock = std::chrono::steady_clock;
inline constexpr Clock::time_point kNever = Clock::time_point::max();

[[nodiscard]] inline Clock::time_point in_ms(uint32_t ms) { return ms == 0 ? kNever : Clock::now() + std::chrono::milliseconds(ms); }

/// What an operation waits for. Nothing: it is over. Turn: it could go on, but others are to have a turn.
enum class Need : uint8_t { Nothing = 0, Read = 1, Write = 2, Both = 3, Turn = 4 };

/**
 * `co_await Until(op, deadline)` calls `op` now and whenever its socket is ready, until it needs
 * nothing more. Gives an error if the time is up or the reactor does not take the socket.
 *
 * `op.fd()` is the socket, which may be another after each call. `Need op(bool event)` is told
 * whether the reactor has reported something. An op that says it needs to read must have seen
 * EAGAIN, or know that the reactor has watched the socket since it was empty.
 * `op.ticket(EventType)` is where the reactor's ticket for the socket is kept.
 * With `Op::kKnowsNothing` there is no such promise: the reactor is asked anew each time.
 */
template <typename Op>
class [[nodiscard]] Until : Reactor::Soon {
public:
  Until(Op op, Clock::time_point deadline) : op_(std::move(op)), deadline_(deadline) {
    run_ = [](Soon *s) {
      auto *self = static_cast<Until *>(s);
      self->is_queued_ = false;
      self->turn();
    };
  }
  Until(const Until &) = delete;
  Until &operator=(const Until &) = delete;
  ~Until() {
    if (reactor_ != nullptr) [[unlikely]] stop_waiting(); // the coroutine is destroyed
  }

  bool await_ready() {
    need_ = op_(false);
    return need_ == Need::Nothing;
  }
  bool await_suspend(std::coroutine_handle<> h) {
    Reactor *r = Reactor::current();
    if (r == nullptr) {
      error_ = std::make_error_code(std::errc::resource_unavailable_try_again);
      return false;
    }
    handle_ = h;
    reactor_ = r;
    if (!guarded([this] { return wait() && limit(); })) {
      stop_waiting();
      return false;
    }
    return true;
  }
  std::error_code await_resume() const noexcept { return error_; } // NOLINT(modernize-use-nodiscard)

private:
  void turn() {
    if (!guarded([this] {
          need_ = op_(true);
          return need_ != Need::Nothing && wait();
        }))
      end(error_);
  }
  /// `f()`, or false and an error if it throws: nobody else could wake the coroutine.
  template <typename F>
  bool guarded(F f) noexcept {
    try {
      return f();
    } catch (...) {
      error_ = std::make_error_code(std::errc::not_enough_memory);
      return false;
    }
  }
  /// Without a timer it would be a wait for ever.
  bool limit() {
    if (deadline_ == kNever) return true;
    auto t = reactor_->register_timer(std::max(deadline_ - Clock::now(), Clock::duration(0)), [this](int) {
      timer_ = -1;
      end(std::make_error_code(std::errc::timed_out));
    });
    if (t) timer_ = *t;
    else error_ = t.error();
    return t.has_value();
  }
  bool wait() {
    if (need_ != Need::Turn) return watch();
    if (!std::exchange(is_queued_, true)) reactor_->run_next_turn(this);
    return true;
  }
  /// Have the reactor watch for what is needed, and for nothing else.
  bool watch() {
    const int fd = op_.fd();
    if (Op::kKnowsNothing || fd != fd_) {
      unwatch(3);
      fd_ = fd;
    }
    const auto wanted = static_cast<uint8_t>(need_);
    unwatch(static_cast<uint8_t>(watched_ & ~wanted));
    for (const EventType type : {EventType::Read, EventType::Write}) {
      const uint8_t bit = type == EventType::Read ? 1 : 2;
      if ((wanted & bit) == 0 || (watched_ & bit) != 0) continue;
      if (auto r = reactor_->wait_event(fd_, type, [this](int) { turn(); }, op_.ticket(type)); !r) {
        error_ = r.error();
        return false;
      }
      watched_ |= bit;
    }
    return true;
  }
  void unwatch(uint8_t bits) {
    bits &= watched_;
    if ((bits & 1U) != 0) (void)reactor_->unregister_event(fd_, EventType::Read);
    if ((bits & 2U) != 0) (void)reactor_->unregister_event(fd_, EventType::Write);
    watched_ &= static_cast<uint8_t>(~bits);
  }
  void stop_waiting() {
    unwatch(3);
    if (std::exchange(is_queued_, false)) reactor_->cancel_soon(this);
    if (timer_ >= 0) (void)reactor_->unregister_timer(std::exchange(timer_, -1));
    reactor_ = nullptr;
  }
  void end(std::error_code e) {
    error_ = e;
    stop_waiting();
    handle_.resume(); // last: it may destroy this
  }

  Op op_;
  Clock::time_point deadline_;
  Reactor *reactor_ = nullptr;
  std::coroutine_handle<> handle_;
  std::error_code error_;
  int fd_ = -1;
  int timer_ = -1;
  Need need_ = Need::Nothing;
  uint8_t watched_ = 0;
  bool is_queued_ = false;
};

} // namespace qbuem::db::detail
