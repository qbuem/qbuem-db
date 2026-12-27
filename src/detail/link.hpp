#pragma once

/// The connection with a server, as the drivers with a protocol of their own use it.

#include "until.hpp"

#include <qbuem/core/cancel.hpp>
#include <qbuem/core/transport.hpp>
#include <qbuem/db/db_error.hpp>
#include <qbuem/net/tcp_stream.hpp>

#include <cerrno>
#include <exception>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <utility>

namespace qbuem::db::detail {

inline constexpr size_t kMostKept = size_t{256} * 1024;     ///< Of the memory for a command.
inline constexpr size_t kMostInATurn = size_t{1024} * 1024; ///< To read, before the others of the thread are asked.
inline constexpr size_t kMostBeforeLogin = size_t{64} * 1024; ///< In a message: nobody knows yet who that is.
inline constexpr int kSendFlags = MSG_DONTWAIT
#ifdef MSG_NOSIGNAL
                                  | MSG_NOSIGNAL
#endif
    ;

struct Link {
  /// @param t How long to wait for an answer, 0 for ever.
  Link(TcpStream s, uint32_t t) : tcp(std::move(s)), fd(tcp.fd()), timeout(t) {}
  Link(const Link &) = delete;
  Link &operator=(const Link &) = delete;
  ~Link() {
    writing.reset();
    leave_thread();
  }

  TcpStream tcp; ///< Or a Unix socket: the same calls do for it.
  int fd;        ///< Of `tcp`, or of `secure` that has taken it over.
  std::unique_ptr<ITransport> secure; ///< TLS
  std::optional<Step<Result<size_t>>> writing; ///< A write with TLS that has to wait.
  uint32_t timeout;
  uint64_t read_ticket = 0;
  uint64_t write_ticket = 0;
  std::string out;
  size_t sent = 0;
  size_t most_unread = kMostBeforeLogin; ///< An answer that is longer ends the connection.
  std::error_code broken;  ///< Of the socket.
  bool is_empty = false;   ///< The socket was, after the last read, and the reactor has watched it since.
  bool is_running = false; ///< A coroutine waits for an answer.
  bool is_lost = false;
  std::string error;

  void leave_thread() noexcept {
    if (Reactor *r = Reactor::current(); r != nullptr && (read_ticket != 0 || write_ticket != 0)) r->forget(fd);
    read_ticket = write_ticket = 0;
    is_empty = false;
    if (secure != nullptr) secure->leave_reactor();
  }

  /// Give up. Whoever holds the other end notices, and nothing that arrives late is mixed up.
  void lose(std::string_view why) noexcept {
    if (!why.empty()) say(why);
    is_lost = true;
    if (fd >= 0) ::shutdown(fd, SHUT_RDWR);
  }
  /// The reason of an error. Without memory for it there is none.
  void say(std::string_view why) noexcept {
    try {
      error = why;
    } catch (const std::bad_alloc &) {
      error.clear();
    }
  }
  std::error_code lost(std::error_code e = {}) noexcept {
    if (e == std::errc::timed_out) {
      lose("no answer in time");
      return DbError::StatementTimeout;
    }
    if (is_lost) return DbError::ConnectionLost;
    try {
      lose(e ? e.message() : broken ? broken.message() : std::string("the connection is closed"));
    } catch (const std::bad_alloc &) {
      lose({});
    }
    return DbError::ConnectionLost;
  }

  /// `flush()` of a new command. If it throws, some of the command may have gone.
  void begin_to_send() {
    sent = 0;
    try {
      (void)flush();
    } catch (...) {
      lose("no memory");
      throw;
    }
  }

  /// Send what the socket takes. False if it is full. With TLS see `send_secure()`.
  bool flush() {
    while (sent < out.size() && !writing) {
      if (secure != nullptr) {
        auto w = secure->write(std::as_bytes(std::span(out).subspan(sent)));
        if (!w.await_ready()) {
          writing.emplace(std::move(w));
          return true;
        }
        took(w.await_resume());
        continue;
      }
      const ssize_t n = ::send(fd, out.data() + sent, out.size() - sent, kSendFlags);
      if (n >= 0) took(static_cast<size_t>(n));
      else if (qbuem::detail::would_block(errno)) return false;
      else if (errno != EINTR) took(std::unexpected(std::error_code(errno, std::system_category())));
    }
    return true;
  }
  void took(const Result<size_t> &n) noexcept {
    if (n) {
      sent += *n;
      return;
    }
    broken = n.error(); // the server may have said why before
    is_empty = false;
    sent = out.size();
  }
};

/// Send the rest of the command, and read until there is a packet.
template <typename Session>
class Exchange {
public:
  static constexpr bool kKnowsNothing = false;
  /// @param beyond So many bytes are here already, and are not enough.
  explicit Exchange(Session &s, size_t beyond = 0) noexcept : s_(&s), beyond_(beyond) {}
  [[nodiscard]] int fd() const noexcept { return s_->fd; }
  uint64_t &ticket(EventType t) noexcept { return t == EventType::Read ? s_->read_ticket : s_->write_ticket; }

  Need operator()(bool event) {
    const Need more = s_->flush() ? Need::Read : Need::Both;
    size_t taken = 0;
    // With a server that is always faster than us nothing here would ever wait, and nobody else would have a turn.
    if (!event && !is_enough() && Reactor::current() != nullptr) {
      if (qbuem::detail::io_turn_is_over()) return Need::Turn;
      ++qbuem::detail::t_immediate_io;
    }
    while (!is_enough()) {
      if (s_->answer.in.unread().size() > s_->most_unread && !s_->answer.in.has_next()) {
        s_->broken = std::make_error_code(std::errc::message_size);
        return Need::Nothing;
      }
      if (taken >= kMostInATurn) return Need::Turn;
      if (!event && s_->is_empty && is_watched()) return more;
      event = false;
      const auto room = s_->answer.in.room();
      const bool watched = is_watched();
      const ssize_t n = s_->secure != nullptr ? read_secure(room) : ::recv(s_->fd, room.data(), room.size(), MSG_DONTWAIT);
      if (n > 0) {
        taken += static_cast<size_t>(n);
        s_->answer.in.received(static_cast<size_t>(n), static_cast<size_t>(n) == room.size());
        s_->is_empty = watched && s_->secure == nullptr && static_cast<size_t>(n) < room.size();
      } else if (n < 0 && errno == EINTR) {
        continue;
      } else if (n < 0 && qbuem::detail::would_block(errno) && !s_->broken) {
        return more;
      } else {
        if (!s_->broken) s_->broken = n == 0 ? std::make_error_code(std::errc::connection_reset) : std::error_code(errno, std::system_category());
        return Need::Nothing;
      }
    }
    return Need::Nothing;
  }

private:
  [[nodiscard]] bool is_enough() const noexcept { return s_->answer.in.has_next() && s_->answer.in.unread().size() > beyond_; }
  [[nodiscard]] bool is_watched() const noexcept {
    Reactor *r = Reactor::current();
    return r != nullptr && s_->read_ticket != 0 && r->is_watching(s_->fd, EventType::Read, s_->read_ticket);
  }
  /// In the way of recv().
  ssize_t read_secure(std::span<char> room) {
    const auto n = s_->secure->try_read(std::as_writable_bytes(room));
    if (n) return static_cast<ssize_t>(*n);
    if (n.error() == std::errc::operation_would_block) {
      errno = EAGAIN;
      return -1;
    }
    s_->broken = n.error();
    errno = EPROTO;
    return -1;
  }
  Session *s_;
  size_t beyond_;
};

/// Held while a coroutine uses the session. An exception ends that: nobody knows how much of the answer has been read.
class Running {
public:
  explicit Running(Link &s) noexcept : s_(s), was_(std::exchange(s.is_running, true)), thrown_(std::uncaught_exceptions()) {}
  Running(const Running &) = delete;
  Running &operator=(const Running &) = delete;
  ~Running() {
    if (std::uncaught_exceptions() > thrown_) s_.lose("no memory");
    s_.is_running = was_;
  }

private:
  Link &s_;
  bool was_;
  int thrown_;
};

/// Wait until TLS has sent the command. Nothing can be read before that.
inline Task<std::error_code> send_secure(Link &s) {
  struct Guard { // destroyed half-way: a part of a record may be missing
    ~Guard() {
      if (session != nullptr) session->lose("given up while sending");
    }
    Link *session;
  } guard{&s};
  while (s.writing) {
    Result<size_t> n;
    if (s.timeout == 0) n = co_await *s.writing;
    else n = co_await with_timeout(std::move(*s.writing), std::chrono::milliseconds(s.timeout));
    s.writing.reset();
    if (!n) co_return n.error();
    s.took(n);
    (void)s.flush();
  }
  guard.session = nullptr;
  co_return std::error_code{};
}
[[nodiscard]] inline bool must_send(const Link &s) noexcept { return s.writing.has_value(); }

/// Until something has come. An error means that the time is up; `take()` tells about others.
template <typename Session>
auto more(Session &s, size_t beyond = 0) {
  return Until(Exchange(s, beyond), in_ms(s.timeout));
}

} // namespace qbuem::db::detail
