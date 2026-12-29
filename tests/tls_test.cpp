// TLS for clients, against a server that uses OpenSSL directly, with certificates made here.

#include "reactor_kinds.hpp"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <qbuem/core/cancel.hpp>
#include <qbuem/http/fetch.hpp>
#include <qbuem/net/tcp_listener.hpp>
#include <qbuem/db/db_error.hpp>
#include <qbuem/db/mysql_driver.hpp>
#include <qbuem/db/tls.hpp>

#include <openssl/pem.h>
#include <openssl/x509v3.h>

#include <array>
#include <atomic>
#include <csignal>
#include <cstdio>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace qbuem;
using namespace qbuem::db;
using namespace std::chrono_literals;

#define CO_ASSERT(x)     \
  if (!(x)) {            \
    ADD_FAILURE() << #x; \
    co_return;           \
  }

namespace {

struct Certificate {
  EVP_PKEY *key = EVP_EC_gen("P-256");
  X509 *x509 = X509_new();
  /// @param names As in "DNS:localhost,IP:127.0.0.1".
  Certificate(const char *names, const Certificate *issuer, long valid_for = 3600) {
    static std::atomic<long> serial{1};
    X509_set_version(x509, 2);
    ASN1_INTEGER_set(X509_get_serialNumber(x509), serial++);
    X509_gmtime_adj(X509_getm_notBefore(x509), -7200);
    X509_gmtime_adj(X509_getm_notAfter(x509), valid_for);
    X509_set_pubkey(x509, key);
    X509_NAME *name = X509_NAME_new();
    X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>(issuer != nullptr ? "server" : "test CA"), -1, -1, 0);
    X509_set_subject_name(x509, name);
    X509_set_issuer_name(x509, issuer != nullptr ? X509_get_subject_name(issuer->x509) : name);
    X509_NAME_free(name);
    X509V3_CTX ctx;
    X509V3_set_ctx_nodb(&ctx);
    X509V3_set_ctx(&ctx, issuer != nullptr ? issuer->x509 : x509, x509, nullptr, nullptr, 0);
    X509_EXTENSION *e = issuer != nullptr ? X509V3_EXT_conf_nid(nullptr, &ctx, NID_subject_alt_name, names)
                                          : X509V3_EXT_conf_nid(nullptr, &ctx, NID_basic_constraints, "critical,CA:TRUE");
    X509_add_ext(x509, e, -1);
    X509_EXTENSION_free(e);
    X509_sign(x509, issuer != nullptr ? issuer->key : key, EVP_sha256());
  }
  Certificate(const Certificate &) = delete;
  Certificate &operator=(const Certificate &) = delete;
  ~Certificate() {
    X509_free(x509);
    EVP_PKEY_free(key);
  }
};

const Certificate &ca() {
  static const Certificate c("", nullptr);
  return c;
}
std::string ca_file() {
  static const std::string path = [] {
    std::string p = testing::TempDir() + "qbuem_ca_" + std::to_string(::getpid()) + ".pem";
    std::FILE *f = std::fopen(p.c_str(), "w");
    PEM_write_X509(f, ca().x509);
    std::fclose(f);
    return p;
  }();
  return path;
}
TlsContext trusting() { return *TlsContext::client({.ca_file = ca_file(), .cert_file = {}, .key_file = {}}); }

/// Serves one connection after the other in a thread of its own.
struct Server {
  using Serve = std::function<void(SSL *, int fd)>;
  bool is_six;
  int listener = ::socket(is_six ? AF_INET6 : AF_INET, SOCK_STREAM, 0);
  uint16_t port = 0;
  std::atomic<SSL_CTX *> ctx = SSL_CTX_new(TLS_server_method());
  std::atomic<int> handshakes{0};
  std::atomic<int> current{-1};
  std::atomic<bool> stopping{false};
  std::thread thread;

  explicit Server(Serve serve, const char *names = "DNS:localhost,IP:127.0.0.1", long valid_for = 3600, int version = 0, bool six = false) : is_six(six) {
    const Certificate cert(names, &ca(), valid_for);
    SSL_CTX_use_certificate(ctx, cert.x509);
    SSL_CTX_use_PrivateKey(ctx, cert.key);
    if (version != 0) SSL_CTX_set_max_proto_version(ctx, version), SSL_CTX_set_min_proto_version(ctx, version);
    ::signal(SIGPIPE, SIG_IGN); // for the server, which uses OpenSSL as it is
    sockaddr_storage a{};
    socklen_t n = here(a);
    EXPECT_EQ(::bind(listener, reinterpret_cast<sockaddr *>(&a), n), 0);
    EXPECT_EQ(::listen(listener, 16), 0);
    ::getsockname(listener, reinterpret_cast<sockaddr *>(&a), &n);
    port = SocketAddr::from_sockaddr(a).port();
    thread = std::thread([this, serve = std::move(serve)] {
      while (true) {
        const int fd = ::accept(listener, nullptr, nullptr);
        if (fd < 0 || stopping) {
          if (fd >= 0) ::close(fd);
          return;
        }
        current = fd;
        SSL *ssl = SSL_new(ctx);
        SSL_set_fd(ssl, fd);
        if (SSL_accept(ssl) == 1) {
          ++handshakes;
          serve(ssl, fd);
        }
        ERR_clear_error();
        SSL_free(ssl);
        current = -1;
        ::close(fd);
      }
    });
  }
  Server(const Server &) = delete;
  Server &operator=(const Server &) = delete;
  ~Server() {
    stopping = true;
    if (const int fd = current; fd >= 0) ::shutdown(fd, SHUT_RDWR);
    const int fd = ::socket(is_six ? AF_INET6 : AF_INET, SOCK_STREAM, 0); // wakes accept()
    sockaddr_storage a{};
    const socklen_t n = here(a);
    (void)::connect(fd, reinterpret_cast<sockaddr *>(&a), n);
    thread.join();
    ::close(fd);
    ::close(listener);
    SSL_CTX_free(ctx);
  }

private:
  socklen_t here(sockaddr_storage &a) const {
    socklen_t n = 0;
    (void)(is_six ? SocketAddr::from_ipv6("::1", port) : SocketAddr::from_ipv4("127.0.0.1", port))->to_sockaddr(a, n);
    return n;
  }
};

bool write_all(SSL *ssl, std::string_view s) {
  while (!s.empty()) {
    const int n = SSL_write(ssl, s.data(), static_cast<int>(std::min<size_t>(s.size(), 100'000)));
    if (n <= 0) return false;
    s.remove_prefix(static_cast<size_t>(n));
  }
  return true;
}
/// The next HTTP request without a body.
std::string read_request(SSL *ssl) {
  std::string in;
  std::array<char, 4096> b{};
  while (in.find("\r\n\r\n") == std::string::npos) {
    const int n = SSL_read(ssl, b.data(), b.size());
    if (n <= 0) return {};
    in.append(b.data(), static_cast<size_t>(n));
  }
  return in;
}
std::string pattern(size_t n) {
  std::string s(n, 0);
  uint32_t x = 7;
  for (char &c : s) c = static_cast<char>((x = x * 1664525 + 1013904223) >> 24);
  return s;
}
void echo(SSL *ssl, int) {
  std::array<char, 50'000> b{};
  for (int n = 0; (n = SSL_read(ssl, b.data(), b.size())) > 0;)
    if (!write_all(ssl, {b.data(), static_cast<size_t>(n)})) return;
}

Task<std::string> read_n(TlsTransport &t, size_t n) {
  std::string got;
  std::array<std::byte, 9000> b{};
  while (got.size() < n) {
    const auto r = co_await t.read(b);
    if (!r || *r == 0) break;
    got.append(reinterpret_cast<const char *>(b.data()), *r);
  }
  co_return got;
}
Task<bool> write_n(TlsTransport &t, std::string_view s) {
  while (!s.empty()) {
    const auto n = co_await t.write(std::as_bytes(std::span(s)));
    if (!n) co_return false;
    s.remove_prefix(*n);
  }
  co_return true;
}

class Tls : public testing::TestWithParam<NamedReactor> {
protected:
  std::unique_ptr<Reactor> reactor = make_reactor(GetParam().second);
  void SetUp() override { Reactor::set_current(reactor.get()); }
  void TearDown() override {
    reactor.reset();
    Reactor::set_current(nullptr);
  }
  void run(Task<void> t) {
    t.resume();
    const auto end = std::chrono::steady_clock::now() + 30s;
    while (!t.await_ready() && std::chrono::steady_clock::now() < end) (void)reactor->poll(10);
    EXPECT_TRUE(t.await_ready()) << "it hangs";
  }
};

TEST_P(Tls, MuchInBothDirectionsAtOnce) {
  for (const int version : {TLS1_2_VERSION, TLS1_3_VERSION}) {
    Server s(
        [](SSL *ssl, int fd) {
          if (SSL_version(ssl) == TLS1_3_VERSION) SSL_key_update(ssl, SSL_KEY_UPDATE_REQUESTED); // reading has to write
          echo(ssl, fd);
        },
        "DNS:localhost", 3600, version);
    run([](uint16_t port) -> Task<void> {
      auto t = co_await TlsTransport::connect(trusting(), "localhost", port);
      CO_ASSERT(t);
      const std::string sent = pattern(5'000'000);
      Task<bool> writing = write_n(**t, sent);
      writing.resume();
      const std::string got = co_await read_n(**t, sent.size());
      EXPECT_TRUE(co_await writing);
      EXPECT_TRUE(got == sent);
      EXPECT_TRUE((*t)->is_quiet());
      EXPECT_TRUE((*t)->version().starts_with("TLSv1.")) << (*t)->version();
      EXPECT_EQ((*t)->negotiated_protocol(), ""); // this server does not know of any
      EXPECT_TRUE(co_await (*t)->close());
      EXPECT_FALSE((*t)->is_quiet());
      std::byte b{};
      EXPECT_EQ((co_await (*t)->read({&b, 1})).error(), std::errc::not_connected);
      EXPECT_EQ((co_await (*t)->write({&b, 1})).error(), std::errc::not_connected);
    }(s.port));
  }
}

TEST_P(Tls, OnlyTheRightServer) {
  const auto connect = [this](const Server &s, const std::string &host, const TlsContext &c) {
    std::string result;
    run([](const Server &server, std::string h, TlsContext context, std::string &out) -> Task<void> {
      const auto t = co_await TlsTransport::connect(std::move(context), std::move(h), server.port);
      out = t ? "connected" : std::string(t.error().category().name()) + ": " + t.error().message();
    }(s, host, c, result));
    return result;
  };
  Server good(echo);
  EXPECT_EQ(connect(good, "localhost", trusting()), "connected");
  EXPECT_EQ(connect(good, "127.0.0.1", trusting()), "connected");
  EXPECT_NE(connect(good, "localhost", *TlsContext::client()), "connected"); // the system does not know our CA
  Server other(echo, "DNS:example.com,DNS:*.host,IP:127.0.0.2");
  EXPECT_NE(connect(other, "localhost", trusting()).find("mismatch"), std::string::npos) << connect(other, "localhost", trusting());
  EXPECT_NE(connect(other, "127.0.0.1", trusting()).find("mismatch"), std::string::npos);
  EXPECT_EQ(connect(other, "localhost", *TlsContext::client({.ca_file = {}, .cert_file = {}, .key_file = {}, .verify = false})), "connected");
  Server expired(echo, "DNS:localhost", -60);
  EXPECT_NE(connect(expired, "localhost", trusting()).find("expired"), std::string::npos) << connect(expired, "localhost", trusting());
  EXPECT_FALSE(TlsContext::client({.ca_file = "/nowhere", .cert_file = {}, .key_file = {}}));
  EXPECT_FALSE(TlsContext::client({.ca_file = {}, .cert_file = "/nowhere", .key_file = "/nowhere"}));
}

TEST_P(Tls, OverIpv6) {
  if (!TcpListener::bind(*SocketAddr::from_ipv6("::1", 0))) GTEST_SKIP() << "no IPv6 here";
  const auto connect = [this](const Server &s, const std::string &host, const std::string &name) {
    std::string result;
    run([](uint16_t port, std::string h, std::string n, std::string &out) -> Task<void> {
      auto tcp = co_await connect_tcp(h, port);
      if (!tcp) co_return void(out = tcp.error().message());
      auto t = TlsTransport::over(trusting(), std::move(*tcp), n);
      if (!t) co_return void(out = t.error().message());
      const auto done = co_await (*t)->handshake();
      out = done ? "connected" : done.error().message();
    }(s.port, host, name, result));
    return result;
  };
  Server good(echo, "IP:::1,IP:fe80::1", 3600, 0, true);
  EXPECT_EQ(connect(good, "::1", "::1"), "connected");
  EXPECT_EQ(connect(good, "0:0:0:0:0:0:0:1", "0:0:0:0:0:0:0:1"), "connected") << "the same address";
  EXPECT_EQ(connect(good, "::1", "fe80::1%1"), "connected") << "no certificate knows the zone";
  EXPECT_NE(connect(good, "::1", "::2").find("mismatch"), std::string::npos);
  EXPECT_NE(connect(good, "::1", "localhost").find("mismatch"), std::string::npos);
  Server names(echo, "DNS:localhost,DNS:::1", 3600, 0, true);
  EXPECT_NE(connect(names, "::1", "::1").find("mismatch"), std::string::npos) << "a name is no address";
}

TEST_P(Tls, TheEndAndWhatOnlyLooksLikeIt) {
  Server s([](SSL *ssl, int fd) {
    const std::string what = read_request(ssl);
    write_all(ssl, "hello");
    if (what.starts_with("close")) SSL_shutdown(ssl);
    ::shutdown(fd, SHUT_WR); // without telling: anybody on the way could do that
    std::array<char, 16> b{};
    (void)::recv(fd, b.data(), b.size(), 0);
  });
  run([](uint16_t port) -> Task<void> {
    for (const bool proper : {true, false}) {
      auto t = co_await TlsTransport::connect(trusting(), "localhost", port);
      CO_ASSERT(t);
      EXPECT_TRUE(co_await write_n(**t, proper ? "close\r\n\r\n" : "cut\r\n\r\n"));
      EXPECT_EQ(co_await read_n(**t, 5), "hello");
      std::array<std::byte, 16> b{};
      const auto end = co_await (*t)->read(b);
      if (proper) EXPECT_EQ(end, size_t{0});
      else EXPECT_EQ(end.error(), std::errc::connection_reset);
    }
  }(s.port));
}

// For those who wait for the socket themselves: the event that they get must lead to the bytes, however often
// the transport has seen the socket empty before.
TEST_P(Tls, TryReadLooksEveryTime) {
  std::atomic<int> said{0};
  Server s([&said](SSL *ssl, int) {
    for (int i = 0; i < 50 && !read_request(ssl).empty(); ++i) {
      std::this_thread::sleep_for(1ms); // the client waits already
      ++said;
      if (!write_all(ssl, i % 2 == 0 ? "short" : std::string(40'000, 'x'))) return;
    }
    SSL_shutdown(ssl);
  });
  run([](uint16_t port) -> Task<void> {
    auto t = co_await TlsTransport::connect(trusting(), "localhost", port);
    CO_ASSERT(t);
    std::array<std::byte, 9000> b{};
    EXPECT_EQ((*t)->try_read({}), size_t{0});
    for (int i = 0; i < 50; ++i) {
      EXPECT_EQ((*t)->try_read(b).error(), std::errc::operation_would_block);
      EXPECT_TRUE(co_await write_n(**t, "more\r\n\r\n"));
      const size_t wanted = i % 2 == 0 ? 5 : 40'000;
      size_t got = 0;
      while (got < wanted) {
        auto n = (*t)->try_read(b);
        if (!n && n.error() == std::errc::operation_would_block) {
          int events = 0;
          const auto later = co_await with_timeout(async_when_ready<EventType::Read>((*t)->fd(), [&](int) -> ssize_t { return ++events; }), 5s);
          CO_ASSERT(later);
          n = (*t)->try_read(b);
          if (!n && n.error() == std::errc::operation_would_block) continue; // a part of a record
        }
        CO_ASSERT(n);
        CO_ASSERT(*n > 0);
        got += *n;
      }
      EXPECT_EQ(got, wanted);
    }
    EXPECT_EQ(co_await (*t)->read(b), size_t{0}); // and the usual way goes on working
    EXPECT_EQ((*t)->try_read(b), size_t{0});
    EXPECT_TRUE(co_await (*t)->close());
    EXPECT_EQ((*t)->try_read(b).error(), std::errc::not_connected);
  }(s.port));
  EXPECT_EQ(said, 50);
}

TEST_P(Tls, FetchHttps) {
  std::atomic<int> requests{0};
  Server s([&](SSL *ssl, int) {
    for (std::string r; !(r = read_request(ssl)).empty();) {
      ++requests;
      if (r.starts_with("GET /stop")) return;
      const std::string body = r.starts_with("GET /big") ? pattern(300'000) : r.substr(0, r.find(" HTTP"));
      write_all(ssl, "HTTP/1.1 200 OK\r\nContent-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body);
    }
  });
  run([](Server &server, std::atomic<int> &n) -> Task<void> {
    const std::string url = "https://localhost:" + std::to_string(server.port);
    FetchClient client;
    EXPECT_EQ((co_await client.request(url).send()).error(), std::errc::protocol_not_supported);
    client.set_tls(tls_connector(trusting()));
    for (int i = 0; i < 5; ++i) {
      const auto r = co_await client.request(url + "/" + std::to_string(i)).send();
      CO_ASSERT(r);
      EXPECT_EQ(r->body(), "GET /" + std::to_string(i));
    }
    const auto big = co_await client.request(url + "/big").send();
    CO_ASSERT(big);
    EXPECT_TRUE(big->body() == pattern(300'000));
    EXPECT_EQ(server.handshakes, 1); // one connection for all
    EXPECT_EQ(client.idle_count(), 1U);
    EXPECT_FALSE(co_await client.request(url + "/stop").send()); // the kept one, then a new one
    EXPECT_EQ(server.handshakes, 2);
    EXPECT_EQ(n, 8);
    const std::string plain = "http://localhost:" + std::to_string(server.port);
    EXPECT_FALSE(co_await client.request(plain).timeout(200ms).send()); // must not take a connection of https
  }(s, requests));
}

/// A connection that is cut anywhere: an error, never a success, a hang or worse.
TEST_P(Tls, CutAnywhere) {
  Server s(echo);
  run([](uint16_t port) -> Task<void> {
    for (int cut = 0; cut < 60; ++cut) {
      auto tcp = co_await connect_tcp("127.0.0.1", port);
      CO_ASSERT(tcp);
      const int fd = tcp->fd();
      auto t = TlsTransport::over(trusting(), std::move(*tcp), "localhost");
      CO_ASSERT(t);
      Task<Result<void>> handshake = (*t)->handshake();
      handshake.resume();
      if (cut % 3 == 0) ::shutdown(fd, SHUT_WR);
      else if (cut % 3 == 1) co_await sleep(cut / 20);
      if (cut % 3 != 0) ::shutdown(fd, SHUT_RDWR);
      const auto r = co_await handshake;
      std::array<std::byte, 64> b{};
      const auto n = co_await with_timeout((*t)->read(b), 5s);
      EXPECT_TRUE(!n || *n == 0);
      EXPECT_NE(n.error_or(std::error_code{}), std::errc::timed_out);
      if (!r) { EXPECT_FALSE(co_await (*t)->write(b)); }
    }
  }(s.port));
}

TEST_P(Tls, GivenUpWhileWaiting) {
  Server s([](SSL *ssl, int) { (void)read_request(ssl); });
  run([](uint16_t port) -> Task<void> {
    for (int i = 0; i < 20; ++i) {
      auto t = co_await with_timeout(TlsTransport::connect(trusting(), "localhost", port), 5s);
      CO_ASSERT(t);
      std::array<std::byte, 64> b{};
      EXPECT_EQ((co_await with_timeout((*t)->read(b), 1ms)).error(), std::errc::timed_out);
      EXPECT_TRUE((*t)->is_quiet());
    }
    // A server that takes the connection and says nothing.
    auto silent = TcpListener::bind(*SocketAddr::from_ipv4("127.0.0.1", 0));
    CO_ASSERT(silent);
    sockaddr_in in{};
    socklen_t n = sizeof(in);
    ::getsockname(silent->fd(), reinterpret_cast<sockaddr *>(&in), &n);
    const auto t = co_await with_timeout(TlsTransport::connect(trusting(), "localhost", ntohs(in.sin_port)), 20ms);
    EXPECT_EQ(t.error(), std::errc::timed_out);
  }(s.port));
}

TEST_P(Tls, ContinuesSessionsOnlyWithTheSameServer) {
  for (const int version : {TLS1_2_VERSION, TLS1_3_VERSION}) {
    Server s(echo, "DNS:localhost,IP:127.0.0.1", 3600, version);
    Server other(echo, "DNS:localhost", 3600, version);
    run([](uint16_t port, uint16_t another) -> Task<void> {
      const auto resumed = [](TlsContext c, const char *host, uint16_t to, bool proper) -> Task<int> {
        auto t = co_await TlsTransport::connect(std::move(c), host, to);
        if (!t) co_return -1;
        const bool yes = (*t)->is_resumed();
        if (!co_await write_n(**t, "ping") || co_await read_n(**t, 4) != "ping") co_return -2;
        if (proper) (void)co_await (*t)->close();
        co_return yes ? 1 : 0;
      };
      const TlsContext c = trusting();
      EXPECT_EQ(co_await resumed(c, "localhost", port, true), 0);
      for (int i = 0; i < 30; ++i) EXPECT_EQ(co_await resumed(c, "localhost", port, i % 2 == 0), 1) << i;
      EXPECT_EQ(co_await resumed(c, "127.0.0.1", port, true), 0) << "another name: its certificate is to be checked";
      EXPECT_EQ(co_await resumed(c, "127.0.0.1", port, true), 1);
      EXPECT_EQ(co_await resumed(c, "localhost", another, true), 0) << "another port";
      EXPECT_EQ(co_await resumed(trusting(), "localhost", port, true), 0) << "another context";
      const auto never = *TlsContext::client({.ca_file = ca_file(), .cert_file = {}, .key_file = {}, .resume = false});
      EXPECT_EQ(co_await resumed(never, "localhost", port, true), 0);
      EXPECT_EQ(co_await resumed(never, "localhost", port, true), 0);
      const auto small = *TlsContext::client({.ca_file = ca_file(), .cert_file = {}, .key_file = {}, .release_buffers = true});
      EXPECT_EQ(co_await resumed(small, "localhost", port, true), 0);
      EXPECT_EQ(co_await resumed(small, "localhost", port, true), 1);
    }(s.port, other.port));
  }
}

// Somebody else has the port now, whose certificate is not good: an old session must not help.
TEST_P(Tls, SessionsAreOfNoUseToOthers) {
  const TlsContext c = trusting();
  uint16_t port = 0;
  const auto connect = [&] {
    bool ok = false;
    run([](TlsContext context, uint16_t to, bool &out) -> Task<void> {
      auto t = co_await TlsTransport::connect(std::move(context), "localhost", to);
      out = t.has_value();
      if (t && co_await write_n(**t, "ping")) (void)co_await read_n(**t, 4);
    }(c, port, ok));
    return ok;
  };
  Server s(echo);
  port = s.port;
  EXPECT_TRUE(connect());
  EXPECT_TRUE(connect());
  const Certificate wrong("DNS:example.com", &ca());
  SSL_CTX *mine = SSL_CTX_new(TLS_server_method()); // has other keys for tickets
  SSL_CTX_use_certificate(mine, wrong.x509);
  SSL_CTX_use_PrivateKey(mine, wrong.key);
  mine = s.ctx.exchange(mine);
  EXPECT_FALSE(connect());
  mine = s.ctx.exchange(mine);
  EXPECT_TRUE(connect());
  SSL_CTX_free(mine);
}

// A connection that is lent from thread to thread, as pools do. The reactors take turns here on one thread.
TEST_P(Tls, GoesFromReactorToReactor) {
  Server server(echo);
  std::array<int, 2> pair{};
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair.data()), 0);
  ::fcntl(pair[0], F_SETFL, O_NONBLOCK);
  TcpStream plain(pair[0]);
  const std::unique_ptr<Reactor> second = make_reactor(GetParam().second);
  std::unique_ptr<TlsTransport> tls;
  for (int i = 0; i < 20; ++i) {
    Reactor *const now = i % 2 == 0 ? reactor.get() : second.get();
    Reactor::set_current(now);
    auto task = [](std::unique_ptr<TlsTransport> &t, TcpStream &p, uint16_t port, int peer) -> Task<void> {
      if (!t) {
        auto made = co_await TlsTransport::connect(trusting(), "localhost", port);
        EXPECT_TRUE(made) << made.error().message();
        if (!made) co_return;
        t = std::move(*made);
      }
      EXPECT_TRUE(co_await write_n(*t, "ping"));
      EXPECT_EQ(co_await read_n(*t, 4), "ping");
      std::array<std::byte, 8> b{};
      auto later = [](int fd) -> Task<void> { // so that the read has to wait
        co_await sleep(2);
        EXPECT_EQ(::write(fd, "x", 1), 1);
      }(peer);
      later.start();
      EXPECT_EQ((co_await p.read(b)).value_or(0), 1U);
      co_await later;
      t->leave_reactor();
      p.leave_reactor();
    }(tls, plain, server.port, pair[1]);
    task.resume();
    const auto end = std::chrono::steady_clock::now() + 10s;
    while (!task.await_ready() && std::chrono::steady_clock::now() < end) (void)now->poll(10);
    ASSERT_TRUE(task.await_ready()) << "it hangs in round " << i;
  }
  ::close(pair[1]);
  tls.reset();
  Reactor::set_current(reactor.get());
}

/// Somebody on the way cannot read what goes through TLS, but can send something before it begins.
TEST_P(Tls, MySqlBelievesNothingFromBefore) {
  using namespace std::string_literals;
  const auto packet = [](uint8_t number, const std::string &payload) {
    const auto n = static_cast<char>(payload.size());
    return std::string{n, 0, 0, static_cast<char>(number)} + payload;
  };
  const std::string greeting = packet(0, "\x0a" "8.0\0\1\0\0\0" "12345678\0" "\xff\xff\x2d\2\0\xff\1\x15"s + std::string(10, '\0') + "123456789012\0caching_sha2_password\0"s);
  const std::string welcome = packet(3, "\0\0\0\2\0\0\0"s);
  for (const bool is_attacked : {false, true}) {
    const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t n = sizeof(a);
    ASSERT_EQ(::bind(listener, reinterpret_cast<sockaddr *>(&a), n), 0);
    ASSERT_EQ(::listen(listener, 1), 0);
    ::getsockname(listener, reinterpret_cast<sockaddr *>(&a), &n);
    std::atomic<bool> has_login{false};
    std::thread server([&] {
      const int fd = ::accept(listener, nullptr, nullptr);
      const std::string first = is_attacked ? greeting + welcome : greeting;
      (void)!::write(fd, first.data(), first.size());
      std::array<char, 36> request{}; // for TLS
      (void)!::recv(fd, request.data(), request.size(), MSG_WAITALL);
      SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
      const Certificate cert("IP:127.0.0.1", &ca(), 3600);
      SSL_CTX_use_certificate(ctx, cert.x509);
      SSL_CTX_use_PrivateKey(ctx, cert.key);
      SSL *ssl = SSL_new(ctx);
      SSL_set_fd(ssl, fd);
      std::array<char, 512> b{};
      if (SSL_accept(ssl) == 1 && SSL_read(ssl, b.data(), b.size()) > 0) {
        has_login = true;
        const std::string no = packet(3, "\xff\x15\x04#28000Access denied"s);
        (void)SSL_write(ssl, no.data(), static_cast<int>(no.size()));
        (void)SSL_read(ssl, b.data(), b.size());
      }
      ERR_clear_error();
      SSL_free(ssl);
      SSL_CTX_free(ctx);
      ::close(fd);
    });
    run([&]() -> Task<void> {
      const std::string dsn = "mysql://u:p@127.0.0.1:" + std::to_string(ntohs(a.sin_port)) + "/?tls=verify&ca=" + ca_file();
      auto pool = co_await make_mysql_driver()->pool(dsn, {.min_size = 1, .max_size = 1, .connect_timeout_ms = 3000});
      EXPECT_FALSE(pool);
      if (!pool) { EXPECT_EQ(pool.error(), is_attacked ? DbError::ConnectionFailed : DbError::AuthenticationFailed) << last_connect_error(); }
    }());
    server.join();
    ::close(listener);
    EXPECT_EQ(has_login, !is_attacked);
  }
}

TEST(TlsThreads, ShareAContext) {
  std::vector<std::unique_ptr<Server>> servers;
  for (const int version : {TLS1_2_VERSION, TLS1_3_VERSION, TLS1_3_VERSION, TLS1_2_VERSION})
    servers.push_back(std::make_unique<Server>(echo, "DNS:localhost", 3600, version));
  std::atomic<int> good{0};
  {
    const TlsContext c = trusting();
    std::vector<std::jthread> threads;
    for (size_t t = 0; t < 4; ++t)
      threads.emplace_back([&, t] {
        const auto reactor = make_reactor(ReactorKind::Default);
        Reactor::set_current(reactor.get());
        for (size_t i = 0; i < 40; ++i) {
          auto task = [](TlsContext context, uint16_t port, std::atomic<int> &n) -> Task<void> {
            auto x = co_await TlsTransport::connect(std::move(context), "localhost", port);
            if (x && co_await write_n(**x, "ping") && co_await read_n(**x, 4) == "ping") ++n;
          }(c, servers[(i + t) % servers.size()]->port, good);
          task.resume();
          for (int k = 0; k < 3000 && !task.await_ready(); ++k) (void)reactor->poll(10);
        }
        Reactor::set_current(nullptr);
      });
  }
  EXPECT_EQ(good, 160);
}

INSTANTIATE_TEST_SUITE_P(, Tls, testing::ValuesIn(kinds()), [](const auto &i) { return i.param.first; });

} // namespace
