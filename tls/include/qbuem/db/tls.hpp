#pragma once

/**
 * @file qbuem/db/tls.hpp
 * @brief TLS for clients, with OpenSSL, for the drivers here and for a `FetchClient` or a protocol of your own.
 *
 * In CMake: link to `qbuem-db::tls`, which exists if OpenSSL (3.0 or later) was found.
 *
 * @code
 * using namespace qbuem::db;
 * auto tls = TlsContext::client();                    // one for the program: reads the CA certificates
 * if (!tls) return tls.error();
 *
 * FetchClient client;                                 // https with fetch()
 * client.set_tls(tls_connector(*tls));
 * auto r = co_await client.request("https://example.com/").send();
 *
 * auto t = co_await TlsTransport::connect(*tls, "example.com", 6380);   // a protocol of your own
 * @endcode
 *
 * The certificate of the server is checked, and that it belongs to the host. TLS 1.2 at least.
 *
 * A `TlsContext` remembers the sessions that servers offer. The next connection to the same host and
 * port continues one, which saves both sides most of the work of a handshake.
 */

#include <qbuem/core/awaiters.hpp>
#include <qbuem/core/task.hpp>
#include <qbuem/core/transport.hpp>
#include <qbuem/net/dns.hpp>
#include <qbuem/net/tcp_stream.hpp>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

namespace qbuem::db {

/** @brief The errors of OpenSSL, and those of the check of a certificate (as negative numbers). */
inline const std::error_category &tls_category() noexcept {
  static const struct : std::error_category {
    [[nodiscard]] const char *name() const noexcept override { return "tls"; }
    [[nodiscard]] std::string message(int e) const override {
      if (e < 0) return X509_verify_cert_error_string(-e);
      const char *text = ERR_reason_error_string(static_cast<unsigned long>(e));
      return text != nullptr ? text : "TLS error";
    }
  } category;
  return category;
}

/** @brief What the connections of a program have in common. Cheap to copy; for any thread. */
class TlsContext {
public:
  struct Options {
    /** @brief A file with CA certificates (PEM), in place of those of the system. */
    std::string ca_file;
    /** @brief A certificate of our own and its key (PEM files), for servers that ask for one. */
    std::string cert_file;
    std::string key_file;
    /** @brief False: talk to anybody. For tests only: it lets everyone on the way read and change everything. */
    bool verify = true;
    /**
     * @brief Continue earlier sessions. The certificate is not checked again then: it was when the session began,
     *        which TLS 1.3 allows to be 7 days ago at most.
     */
    bool resume = true;
    /**
     * @brief Give the buffers of a connection back whenever they are empty. Saves 34 KB for each that has nothing
     *        to do, and costs allocations for each message.
     */
    bool release_buffers = false;
  };

  /** @returns The error if a file cannot be read. */
  static Result<TlsContext> client(const Options &options) {
    TlsContext c;
    c.shared_ = std::make_shared<Shared>();
    SSL_CTX *ctx = c.native();
    if (ctx == nullptr) return std::unexpected(last_error());
    bool ok = SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION) == 1;
    ok = ok && (options.ca_file.empty() ? SSL_CTX_set_default_verify_paths(ctx)
                                        : SSL_CTX_load_verify_locations(ctx, options.ca_file.c_str(), nullptr)) == 1;
    if (!options.cert_file.empty())
      ok = ok && SSL_CTX_use_certificate_chain_file(ctx, options.cert_file.c_str()) == 1 &&
           SSL_CTX_use_PrivateKey_file(ctx, options.key_file.c_str(), SSL_FILETYPE_PEM) == 1 && SSL_CTX_check_private_key(ctx) == 1;
    if (!ok) return std::unexpected(last_error());
    SSL_CTX_set_verify(ctx, options.verify ? SSL_VERIFY_PEER : SSL_VERIFY_NONE, nullptr);
    if (options.release_buffers) SSL_CTX_set_mode(ctx, SSL_MODE_RELEASE_BUFFERS);
    SSL_CTX_set_read_ahead(ctx, 1); // else each record is read in two parts
    if (options.resume) {
      SSL_CTX_set_app_data(ctx, c.shared_.get());
      SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_CLIENT | SSL_SESS_CACHE_NO_INTERNAL);
      SSL_CTX_sess_set_new_cb(ctx, [](SSL *ssl, SSL_SESSION *session) {
        const auto *server = static_cast<const std::string *>(SSL_get_app_data(ssl));
        return server != nullptr && static_cast<Shared *>(SSL_CTX_get_app_data(SSL_get_SSL_CTX(ssl)))->keep(*server, session) ? 1 : 0;
      });
    }
    return c;
  }
  static Result<TlsContext> client() { return client(Options{}); }

  [[nodiscard]] SSL_CTX *native() const noexcept { return shared_->ctx.get(); }

  /** @brief The first error in the queue of OpenSSL, which is empty afterwards. */
  static std::error_code last_error() noexcept {
    const unsigned long e = ERR_get_error();
    ERR_clear_error();
    if (e == 0) return std::make_error_code(std::errc::protocol_error);
    if (ERR_SYSTEM_ERROR(e)) return {ERR_GET_REASON(e), std::system_category()};
    return {static_cast<int>(e & INT_MAX), tls_category()};
  }

private:
  friend class TlsTransport;
  struct Free {
    void operator()(SSL_CTX *c) const noexcept { SSL_CTX_free(c); }
    void operator()(SSL_SESSION *s) const noexcept { SSL_SESSION_free(s); }
  };
  using Session = std::unique_ptr<SSL_SESSION, Free>;

  struct Shared {
    std::unique_ptr<SSL_CTX, Free> ctx{SSL_CTX_new(TLS_client_method())};

    /// Takes the session, if it returns true.
    bool keep(const std::string &server, SSL_SESSION *session) noexcept try {
      Session s(session);
      if (SSL_SESSION_is_resumable(session) == 0) return static_cast<void>(s.release()), false;
      const std::lock_guard lock(mu_);
      if (sessions_.size() >= kMostServers && !sessions_.contains(server)) sessions_.erase(sessions_.begin());
      auto &all = sessions_[server];
      if (all.size() >= kMostOfOne) all.erase(all.begin());
      all.push_back(std::move(s));
      return true;
    } catch (...) { // no memory: do without it
      return true;  // it has been freed
    }
    /// The latest. One of TLS 1.3 is used once only, so that nobody can tell that two connections belong together.
    Session take(const std::string &server) {
      const std::lock_guard lock(mu_);
      const auto it = sessions_.find(server);
      if (it == sessions_.end()) return nullptr;
      while (!it->second.empty() && SSL_SESSION_is_resumable(it->second.back().get()) == 0) it->second.pop_back();
      if (it->second.empty()) return nullptr;
      SSL_SESSION *const last = it->second.back().get();
      if (SSL_SESSION_get_protocol_version(last) < TLS1_3_VERSION) {
        SSL_SESSION_up_ref(last);
        return Session(last);
      }
      Session s = std::move(it->second.back());
      it->second.pop_back();
      return s;
    }

  private:
    static constexpr size_t kMostServers = 256;
    static constexpr size_t kMostOfOne = 8;
    std::mutex mu_;
    std::unordered_map<std::string, std::vector<Session>> sessions_; ///< By host and port.
  };

  TlsContext() = default;
  std::shared_ptr<Shared> shared_;
};

/** @brief A connection with TLS. Belongs to the thread of its reactor. Destroying it closes the connection. */
class TlsTransport final : public ITransport {
public:
  /**
   * @brief Connect to a host and do the handshake. Put `with_timeout()` around it.
   * @param host Name or address. The certificate has to be made out for it.
   */
  static Task<Result<std::unique_ptr<TlsTransport>>> connect(TlsContext context, std::string host, uint16_t port) {
    auto tcp = co_await connect_tcp(host, port);
    if (!tcp) co_return std::unexpected(tcp.error());
    tcp->set_nodelay(true);
    auto t = over(context, std::move(*tcp), host);
    if (!t) co_return std::unexpected(t.error());
    if (auto r = co_await (*t)->handshake(); !r) co_return std::unexpected(r.error());
    co_return std::move(*t);
  }

  /** @brief TLS over a connection there is already. Call `handshake()` next. */
  static Result<std::unique_ptr<TlsTransport>> over(const TlsContext &context, TcpStream tcp, const std::string &host) {
    std::unique_ptr<TlsTransport> t(new TlsTransport(std::move(tcp), context)); // NOLINT(cppcoreguidelines-owning-memory)
    t->ssl_.reset(SSL_new(context.native()));
    SSL *ssl = t->ssl_.get();
    BIO *bio = ssl != nullptr ? BIO_new(method()) : nullptr;
    if (bio == nullptr) return std::unexpected(TlsContext::last_error());
    BIO_set_data(bio, t.get());
    BIO_set_init(bio, 1);
    SSL_set_bio(ssl, bio, bio);
    SSL_set_connect_state(ssl);
    const bool address = SocketAddr::from_ipv4(host.c_str(), 0) || SocketAddr::from_ipv6(host.c_str(), 0);
    const bool ok = address ? X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), host.substr(0, host.find('%')).c_str()) == 1 // without the zone of fe80::1%en0
                            : X509_VERIFY_PARAM_set1_host(SSL_get0_param(ssl), host.c_str(), host.size()) == 1 && SSL_set_tlsext_host_name(ssl, host.c_str()) == 1;
    if (!ok) return std::unexpected(TlsContext::last_error());
    X509_VERIFY_PARAM_set_hostflags(SSL_get0_param(ssl), X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
    if (SSL_CTX_get_app_data(context.native()) != nullptr) {
      sockaddr_storage peer{};
      socklen_t size = sizeof(peer);
      if (::getpeername(t->fd(), reinterpret_cast<sockaddr *>(&peer), &size) == 0)
        t->server_ = host + ':' + std::to_string(SocketAddr::from_sockaddr(peer).port());
      if (!t->server_.empty()) {
        SSL_set_app_data(ssl, &t->server_);
        if (const auto session = context.shared_->take(t->server_)) (void)SSL_set_session(ssl, session.get());
      }
    }
    return t;
  }

  ~TlsTransport() override {
    // Without this OpenSSL takes the end for an accident, after which the session must not be continued.
    if (ssl_ && !broken_) SSL_set_shutdown(ssl_.get(), SSL_SENT_SHUTDOWN | SSL_RECEIVED_SHUTDOWN);
  }
  TlsTransport(const TlsTransport &) = delete;
  TlsTransport &operator=(const TlsTransport &) = delete;

private:
  /// Repeats a call of OpenSSL until it does not want to read any more.
  template <typename F>
  auto wait(F f) {
    auto op = [this, f](int) -> ssize_t {
      if (broken_) {
        error_ = broken_;
        errno = EPROTO;
        return -1;
      }
      ERR_clear_error();
      return f(ssl_.get());
    };
    // Wanted 0 bytes: a short read does not mean that the socket is empty, only EAGAIN does.
    return StreamIo<EventType::Read, decltype(op)>(tcp_.fd(), op, 0, state_);
  }

public:
  Step<Result<void>> handshake() override { return shake_hands(); }

private:
  Task<Result<void>> shake_hands() {
    while (true) {
      const auto step = co_await wait([this](SSL *ssl) -> ssize_t {
        const int r = SSL_do_handshake(ssl);
        return r != 1 && !out_.empty() ? 2 : result(r); // send first
      });
      if (!step) co_return std::unexpected(fail(step.error()));
      if (!out_.empty())
        if (const auto sent = co_await flush(); !sent) co_return std::unexpected(sent.error());
      if (*step == 1) co_return Result<void>{};
    }
  }

  auto read_some(std::span<std::byte> buf) {
    return wait([this, buf](SSL *ssl) { return result(SSL_read(ssl, buf.data(), cut(buf.size()))); });
  }
  Result<size_t> checked(Result<size_t> n) {
    if (!n) return std::unexpected(fail(n.error()));
    return n;
  }
  Task<Result<size_t>> read_later(std::span<std::byte> buf) { co_return checked(co_await read_some(buf)); }
  /// After `n` bytes have been encrypted.
  Task<Result<size_t>> flush_after(size_t n) {
    if (const auto sent = co_await flush(); !sent) co_return std::unexpected(sent.error());
    co_return n;
  }

public:
  Step<Result<size_t>> read(std::span<std::byte> buf) override {
    if (buf.empty()) return Result<size_t>(0);
    auto now = read_some(buf);
    if (now.await_ready()) return checked(now.await_resume());
    return read_later(buf);
  }

  [[nodiscard]] Result<size_t> try_read(std::span<std::byte> buf) override {
    if (buf.empty()) return Result<size_t>(0);
    auto now = read_some(buf);
    if (!now.attempt()) return std::unexpected(std::make_error_code(std::errc::operation_would_block));
    return checked(now.await_resume());
  }

  /** @brief When it returns, all that was taken is in the hands of the system. */
  Step<Result<size_t>> write(std::span<const std::byte> buf) override {
    if (buf.empty()) return Result<size_t>(0);
    if (broken_) return std::unexpected(broken_);
    ERR_clear_error();
    // Never has to wait: what the socket does not take goes to `out_`. A record is 16 KB at most.
    const ssize_t n = result(SSL_write(ssl_.get(), buf.data(), cut(std::min(buf.size(), kMaxAtOnce))));
    if (n < 0) return std::unexpected(fail(std::error_code(errno, std::system_category())));
    if (!out_.empty()) return flush_after(static_cast<size_t>(n));
    return Result<size_t>(static_cast<size_t>(n));
  }

  /** @brief Tell the server, without waiting, and close. */
  Step<Result<void>> close() override {
    if (!broken_ && SSL_is_init_finished(ssl_.get()) == 1) (void)SSL_shutdown(ssl_.get());
    ERR_clear_error();
    broken_ = std::make_error_code(std::errc::not_connected);
    tcp_ = TcpStream{};
    return Result<void>{};
  }

  /** @brief Whether nothing has arrived and the server has not closed: it can be used for another request. */
  [[nodiscard]] bool is_quiet() noexcept override {
    if (broken_ || !out_.empty()) return false;
    ERR_clear_error();
    char c = 0;
    const int r = SSL_peek(ssl_.get(), &c, 1); // also takes in what is not data, such as session tickets
    const bool quiet = r <= 0 && SSL_get_error(ssl_.get(), r) == SSL_ERROR_WANT_READ;
    ERR_clear_error();
    return quiet;
  }

  void leave_reactor() noexcept override {
    tcp_.leave_reactor();
    state_ = {};
  }

  [[nodiscard]] std::string_view negotiated_protocol() const noexcept override {
    const unsigned char *name = nullptr;
    unsigned n = 0;
    SSL_get0_alpn_selected(ssl_.get(), &name, &n);
    return {reinterpret_cast<const char *>(name), n};
  }
  /** @brief "TLSv1.3" or "TLSv1.2". */
  [[nodiscard]] std::string_view version() const noexcept { return SSL_get_version(ssl_.get()); }
  /** @brief Whether this connection continues a session of an earlier one. After the handshake. */
  [[nodiscard]] bool is_resumed() const noexcept { return SSL_session_reused(ssl_.get()) == 1; }
  [[nodiscard]] int fd() const noexcept { return tcp_.fd(); }

private:
  static constexpr size_t kMaxAtOnce = 256 * 1024;
  struct Free {
    void operator()(SSL *s) const noexcept { SSL_free(s); }
  };

  TlsTransport(TcpStream tcp, TlsContext context) noexcept : context_(std::move(context)), tcp_(std::move(tcp)) {}

  static int cut(size_t n) noexcept { return static_cast<int>(std::min<size_t>(n, INT_MAX)); }

  /// What a call of OpenSSL returned, in the way of a system call. The error itself goes to `error_`.
  ssize_t result(int r) {
    if (r > 0) return r;
    switch (SSL_get_error(ssl_.get(), r)) {
    case SSL_ERROR_WANT_READ: errno = EAGAIN; return -1;
    case SSL_ERROR_ZERO_RETURN: return 0;
    case SSL_ERROR_SYSCALL: error_ = {errno_ != 0 ? errno_ : ECONNRESET, std::system_category()}; break;
    default: {
      const long check = SSL_get_verify_result(ssl_.get());
      const bool cut_off = ERR_GET_REASON(ERR_peek_error()) == SSL_R_UNEXPECTED_EOF_WHILE_READING;
      error_ = TlsContext::last_error();
      if (cut_off) error_ = std::make_error_code(std::errc::connection_reset); // not the end: somebody cut it off
      else if (check != X509_V_OK && SSL_is_init_finished(ssl_.get()) == 0) error_ = {static_cast<int>(-check), tls_category()};
    }
    }
    ERR_clear_error();
    errno = EPROTO;
    return -1;
  }
  std::error_code fail(std::error_code e) {
    if (e.value() == EPROTO && error_) e = error_;
    broken_ = e;
    return e;
  }

  /// Send what the socket did not take.
  Task<Result<void>> flush() {
    while (!out_.empty()) {
      const std::string now = std::exchange(out_, {}); // a read may add something meanwhile
      flushing_ = true;                                // which has to wait for its turn
      auto r = co_await tcp_.write_all(std::as_bytes(std::span(now)));
      flushing_ = false;
      if (!r) co_return std::unexpected(fail(r.error()));
    }
    co_return Result<void>{};
  }

  // ── How OpenSSL gets to the socket: without SIGPIPE, and without ever waiting to send ──────────

  static BIO_METHOD *method() {
    static BIO_METHOD *m = [] {
      BIO_METHOD *n = BIO_meth_new(BIO_get_new_index() | BIO_TYPE_SOURCE_SINK, "qbuem");
      BIO_meth_set_write(n, [](BIO *b, const char *data, int size) { return self(b)->put(data, static_cast<size_t>(size)); });
      BIO_meth_set_read(n, [](BIO *b, char *data, int size) {
        BIO_clear_retry_flags(b);
        ssize_t r = 0;
        do r = ::recv(self(b)->tcp_.fd(), data, static_cast<size_t>(size), MSG_DONTWAIT);
        while (r < 0 && errno == EINTR);
        self(b)->errno_ = r < 0 ? errno : 0;
        self(b)->at_end_ = r == 0;
        if (r < 0 && qbuem::detail::would_block(errno)) BIO_set_retry_read(b);
        return static_cast<int>(r);
      });
      BIO_meth_set_ctrl(n, [](BIO *b, int command, long, void *) -> long {
        return command == BIO_CTRL_FLUSH || (command == BIO_CTRL_EOF && self(b)->at_end_) ? 1 : 0;
      });
      return n;
    }();
    return m;
  }
  static TlsTransport *self(BIO *b) noexcept { return static_cast<TlsTransport *>(BIO_get_data(b)); }

  int put(const char *data, size_t size) {
    size_t sent = 0;
    if (out_.empty() && !flushing_) {
      ssize_t r = 0;
      do r = ::send(tcp_.fd(), data, size, MSG_DONTWAIT | qbuem::detail::kNoSignal);
      while (r < 0 && errno == EINTR);
      if (r < 0 && !qbuem::detail::would_block(errno)) {
        errno_ = errno;
        return -1;
      }
      sent = r > 0 ? static_cast<size_t>(r) : 0;
    }
    out_.append(data + sent, size - sent);
    return static_cast<int>(size);
  }

  TlsContext context_; ///< OpenSSL refers to it.
  std::string server_; ///< Host and port, for sessions.
  TcpStream tcp_;
  StreamState state_;
  std::unique_ptr<SSL, Free> ssl_;
  std::string out_;           ///< Encrypted, and not sent yet.
  bool flushing_ = false;     ///< `flush()` has taken the beginning of it.
  std::error_code error_;     ///< More than `errno` can say.
  std::error_code broken_;    ///< After an error OpenSSL must not be called again.
  int errno_ = 0;
  bool at_end_ = false;
};

/** @brief How a `FetchClient` makes connections for https: see `FetchClient::set_tls()`. */
inline auto tls_connector(TlsContext context) {
  return [context = std::move(context)](std::string host, uint16_t port) -> Task<Result<std::unique_ptr<ITransport>>> {
    // Not a coroutine itself: the function may be gone before the connection is made.
    return [](TlsContext c, std::string h, uint16_t p) -> Task<Result<std::unique_ptr<ITransport>>> {
      auto t = co_await TlsTransport::connect(std::move(c), std::move(h), p);
      if (!t) co_return std::unexpected(t.error());
      co_return std::unique_ptr<ITransport>(std::move(*t));
    }(context, std::move(host), port);
  };
}

} // namespace qbuem::db
