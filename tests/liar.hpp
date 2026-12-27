#pragma once

/// A server that does not behave: it gives its answers one after the other, whatever it is asked.

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace dbtest {

class Liar {
public:
  /// @param listens It waits for the client to begin.
  /// @param again What it says without end after the last answer.
  explicit Liar(std::vector<std::string> answers, bool listens = false, std::string again = {})
      : answers_(std::move(answers)), again_(std::move(again)), listens_(listens) {
    listener_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(::bind(listener_, reinterpret_cast<sockaddr *>(&a), sizeof(a)), 0);
    EXPECT_EQ(::listen(listener_, 8), 0);
    socklen_t size = sizeof(a);
    (void)::getsockname(listener_, reinterpret_cast<sockaddr *>(&a), &size);
    port = ntohs(a.sin_port);
    thread_ = std::thread([this] { serve(); });
  }
  Liar(const Liar &) = delete;
  Liar &operator=(const Liar &) = delete;
  ~Liar() {
    ::shutdown(listener_, SHUT_RDWR);
    ::close(listener_);
    thread_.join();
  }
  uint16_t port = 0;
  /// Everything after its first answer.
  std::string heard() {
    const std::scoped_lock lock(mutex_);
    return heard_;
  }

private:
  void serve() {
    while (true) {
      const int c = ::accept(listener_, nullptr, nullptr);
      if (c < 0) return;
      const timeval limit{.tv_sec = 5, .tv_usec = 0};
      ::setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit));
      std::array<char, 4096> b{};
      if (listens_ && ::recv(c, b.data(), b.size(), 0) <= 0) {
        ::close(c);
        continue;
      }
#ifdef SO_NOSIGPIPE
      const int yes = 1;
      ::setsockopt(c, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes));
#endif
      ::setsockopt(c, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit));
      if (!again_.empty()) {
        for (const std::string &a : answers_) (void)!::send(c, a.data(), a.size(), kFlags);
        while (::send(c, again_.data(), again_.size(), kFlags) > 0) {}
        ::close(c);
        continue;
      }
      for (const std::string &a : answers_) {
        // In two pieces, so that each border is met.
        const size_t half = a.size() / 2;
        (void)!::send(c, a.data(), half, kFlags);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        (void)!::send(c, a.data() + half, a.size() - half, kFlags);
        const ssize_t n = ::recv(c, b.data(), b.size(), 0);
        if (n <= 0) break;
        const std::scoped_lock lock(mutex_);
        heard_.append(b.data(), static_cast<size_t>(n));
      }
      ::close(c);
    }
  }
#ifdef MSG_NOSIGNAL
  static constexpr int kFlags = MSG_NOSIGNAL;
#else
  static constexpr int kFlags = 0;
#endif
  std::vector<std::string> answers_;
  std::string again_;
  bool listens_;
  std::mutex mutex_;
  std::string heard_;
  int listener_ = -1;
  std::thread thread_;
};

} // namespace dbtest
