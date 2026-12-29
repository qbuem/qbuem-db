// A proxy between the drivers and their servers that delays, cuts into pieces, and breaks off at any byte.
#include "on_reactor.hpp"

#include <qbuem/db/mysql_driver.hpp>
#include <qbuem/db/postgresql_driver.hpp>
#include <qbuem/db/redis_client.hpp>
#include <qbuem/db/transaction.hpp>
#include <qbuem/net/tcp_listener.hpp>

#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <mutex>
#include <random>

using namespace dbtest;

namespace {

/// Each connection may move `budget` bytes, more or less, before both of its ends are closed.
class Proxy {
public:
  Proxy(std::string host, std::string service, size_t budget, bool six = false) : host_(std::move(host)), port_(std::move(service)), budget_(budget) {
    listener_ = ::socket(six ? AF_INET6 : AF_INET, SOCK_STREAM, 0);
    sockaddr_storage a{};
    socklen_t n = 0;
    (void)(six ? SocketAddr::from_ipv6("::1", 0) : SocketAddr::from_ipv4("127.0.0.1", 0))->to_sockaddr(a, n);
    EXPECT_EQ(::bind(listener_, reinterpret_cast<sockaddr *>(&a), n), 0);
    EXPECT_EQ(::listen(listener_, 64), 0);
    ::getsockname(listener_, reinterpret_cast<sockaddr *>(&a), &n);
    port = SocketAddr::from_sockaddr(a).port();
    acceptor_ = std::thread([this] { accept(); });
  }
  Proxy(const Proxy &) = delete;
  Proxy &operator=(const Proxy &) = delete;
  ~Proxy() {
    is_over_ = true;
    acceptor_.join();
    for (auto &t : threads_) t.join();
    ::close(listener_);
  }
  uint16_t port = 0;
  std::atomic<int> cut{0};

private:
  void accept() {
    unsigned seed = 1;
    while (!is_over_) {
      pollfd p{listener_, POLLIN, 0};
      if (::poll(&p, 1, 50) != 1) continue;
      const int fd = ::accept(listener_, nullptr, nullptr);
      if (fd >= 0) threads_.emplace_back([this, fd, s = seed++] { serve(fd, s); });
    }
  }
  [[nodiscard]] int upstream() const {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo *found = nullptr;
    if (::getaddrinfo(host_.c_str(), port_.c_str(), &hints, &found) != 0) return -1;
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    const bool ok = ::connect(fd, found->ai_addr, found->ai_addrlen) == 0;
    ::freeaddrinfo(found);
    if (ok) return fd;
    ::close(fd);
    return -1;
  }
  void serve(int client, unsigned seed) {
    std::mt19937 rng(seed);
    const int server = upstream();
    const int on = 1;
    ::setsockopt(client, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    ::setsockopt(server, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    size_t left = rng() % (2 * budget_);
    std::array<char, 16384> buffer{};
    while (!is_over_ && server >= 0) {
      pollfd p[] = {{client, POLLIN, 0}, {server, POLLIN, 0}};
      if (::poll(p, 2, 50) <= 0) continue;
      bool ok = true;
      for (int i = 0; ok && i < 2; ++i) {
        if (p[i].revents == 0) continue;
        const ssize_t n = ::recv(p[i].fd, buffer.data(), rng() % 4 == 0 ? 1 + rng() % 7 : buffer.size(), 0);
        if (n <= 0) ok = false;
        for (ssize_t at = 0; ok && at < n;) {
          size_t part = std::min(static_cast<size_t>(n - at), rng() % 3 == 0 ? 1 + rng() % 40 : buffer.size());
          if (part >= left) {
            part = left;
            ok = false;
            ++cut;
          }
          left -= part;
          if (rng() % 50 == 0) std::this_thread::sleep_for(std::chrono::microseconds(rng() % 3000));
          if (part > 0 && ::send(p[1 - i].fd, buffer.data() + at, part, MSG_NOSIGNAL) != static_cast<ssize_t>(part)) ok = false;
          at += static_cast<ssize_t>(part);
        }
      }
      if (!ok) break;
    }
    if (rng() % 2 == 0) { // a reset, not an end
      const linger l{1, 0};
      ::setsockopt(client, SOL_SOCKET, SO_LINGER, &l, sizeof l);
    }
    ::close(client);
    if (server >= 0) ::close(server);
  }

  std::string host_;
  std::string port_;
  size_t budget_;
  int listener_ = -1;
  std::atomic<bool> is_over_{false};
  std::vector<std::thread> threads_;
  std::thread acceptor_;
};

class Chaos : public testing::TestWithParam<const char *> {};
INSTANTIATE_TEST_SUITE_P(With, Chaos, testing::Values("PG", "MYSQL", "MARIADB"), [](const auto &i) { return std::string(i.param); });

struct Tally {
  int good = 0;
  int bad = 0;
  std::map<int, bool> rows; ///< Number → must be there. Those of which nobody can know are not in it.
};

Task<void> work(IConnectionPool &pool, int id, int rounds, Tally &t) {
  std::mt19937 rng(static_cast<unsigned>(id));
  for (int i = 0; i < rounds; ++i) {
    auto conn = co_await pool.acquire();
    if (!conn) {
      ++t.bad;
      continue;
    }
    IConnection &c = **conn;
    bool ok = true;
    switch (rng() % 4) {
    case 0: { // what comes back is what was sent
      const std::string text = std::to_string(id) + ":" + std::to_string(i) + std::string(rng() % 10 == 0 ? rng() % 60'000 : rng() % 100, 'x');
      const Value p[] = {text};
      auto r = co_await c.query("SELECT REPLACE($1, '~', '~')", p);
      const IRow *row = nullptr;
      if (r) row = co_await (*r)->next();
      if (row != nullptr) {
        EXPECT_EQ(row->get(uint16_t{0}).get<std::string_view>(), text);
      }
      ok = row != nullptr;
      break;
    }
    case 1: { // all rows, or an error
      auto r = co_await c.query("SELECT n FROM chaos_numbers ORDER BY n");
      int64_t n = 0;
      if (r) {
        while (const IRow *row = co_await (*r)->next()) {
          if (row->get(uint16_t{0}).get<int64_t>() != n) ADD_FAILURE() << "row " << n;
          ++n;
          if (rng() % 20'000 == 0) break;
        }
        ok = !(*r)->error();
        if (ok && n != 2000) { // left early
          const bool has_more = co_await (*r)->next() != nullptr;
          EXPECT_TRUE(has_more || (*r)->error()); // the connection may be cut just now
        }
      } else {
        ok = false;
      }
      break;
    }
    case 2: { // the coroutine is given up in the middle
      auto q = c.query("SELECT n FROM chaos_numbers");
      q.start();
      if (rng() % 2 == 0) co_await qbuem::sleep(rng() % 3);
      break;
    }
    default: {
      const int number = id * 1000 + i;
      const Value p[] = {number};
      auto tx = co_await c.begin();
      if (!tx) {
        ok = false;
        t.rows[number] = false;
        break;
      }
      const auto r = co_await (*tx)->execute("INSERT INTO chaos_rows VALUES ($1)", p);
      if (!r || rng() % 4 == 0) {
        ok = r.has_value();
        t.rows[number] = false; // rolled back, by us or by the server
        break;
      }
      const auto done = co_await (*tx)->commit();
      if (done) t.rows[number] = true;
      ok = done.has_value();
    }
    }
    ++(ok ? t.good : t.bad);
  }
}

/// The same server, through something at ::1 that passes all on.
struct AtIpv6 {
  explicit AtIpv6(const std::string &dsn)
      : at(dsn.find('@') + 1), colon(dsn.find(':', at)), slash(std::min(dsn.find('/', colon), dsn.size())),
        proxy(dsn.substr(at, colon - at), dsn.substr(colon + 1, slash - colon - 1), size_t{1} << 40U, true),
        dsn(dsn.substr(0, at) + "[::1]:" + std::to_string(proxy.port) + dsn.substr(slash)) {}
  size_t at, colon, slash;
  Proxy proxy;
  std::string dsn;
};
bool has_ipv6() { return TcpListener::bind(*SocketAddr::from_ipv6("::1", 0)).has_value(); }

TEST_P(Chaos, OverIpv6) {
  if (!has_ipv6()) GTEST_SKIP() << "no IPv6 here";
  const AtIpv6 there(server((std::string("QBUEM_TEST_") + GetParam()).c_str()));
  Loop loop;
  loop.run([&]() -> Task<void> {
    const auto driver = there.dsn.starts_with("postgres") ? make_postgresql_driver() : make_mysql_driver();
    auto pool = co_await driver->pool(there.dsn);
    EXPECT_TRUE(pool) << (pool ? "" : pool.error().message());
    if (!pool) co_return;
    auto c = co_await (*pool)->acquire();
    EXPECT_TRUE(c);
    if (!c) co_return;
    auto r = co_await (*c)->query("SELECT 42");
    EXPECT_TRUE(r);
    if (!r) co_return;
    const IRow *row = co_await (*r)->next();
    EXPECT_TRUE(row != nullptr && row->get(uint16_t{0}).get<int64_t>() == 42);
  });
}
TEST(Ipv6, Redis) {
  if (!has_ipv6()) GTEST_SKIP() << "no IPv6 here";
  const AtIpv6 there(server("QBUEM_TEST_REDIS"));
  Loop loop;
  loop.run([&]() -> Task<void> {
    auto c = co_await redis::RedisClient::connect(there.dsn);
    EXPECT_TRUE(c) << (c ? "" : c.error().message());
    if (!c) co_return;
    EXPECT_TRUE(co_await (*c)->set("qbuem-ipv6", "yes"));
    const auto r = co_await (*c)->get("qbuem-ipv6");
    EXPECT_TRUE(r && *r == "yes");
    (void)co_await (*c)->del("qbuem-ipv6");
  });
}

TEST_P(Chaos, NothingIsLostMixedUpOrForgotten) {
  const std::string dsn = server((std::string("QBUEM_TEST_") + GetParam()).c_str());
  const size_t at = dsn.find('@') + 1;
  const size_t colon = dsn.find(':', at);
  const size_t slash = dsn.find('/', colon);
  Proxy proxy(dsn.substr(at, colon - at), dsn.substr(colon + 1, slash - colon - 1), 100'000);
  const std::string through = dsn.substr(0, at) + "127.0.0.1:" + std::to_string(proxy.port) + dsn.substr(slash);
  Loop loop;
  Tally t;
  loop.run([&]() -> Task<void> {
    const auto driver = dsn.starts_with("postgres") ? make_postgresql_driver() : make_mysql_driver();
    auto direct = co_await driver->pool(dsn);
    EXPECT_TRUE(direct);
    if (!direct) co_return;
    {
      auto c = co_await (*direct)->acquire();
      for (const char *sql : {"DROP TABLE IF EXISTS chaos_rows", "DROP TABLE IF EXISTS chaos_numbers", "CREATE TABLE chaos_rows(n INT PRIMARY KEY)",
                              "CREATE TABLE chaos_numbers(n INT PRIMARY KEY)", "INSERT INTO chaos_numbers VALUES (0)"})
        EXPECT_TRUE(co_await (*c)->query(sql));
      std::string many = "INSERT INTO chaos_numbers VALUES (1)";
      for (int i = 2; i < 2000; ++i) many += ",(" + std::to_string(i) + ")";
      EXPECT_TRUE(co_await (*c)->query(many));
    }
    {
      // macOS forgets some resets while data is under way, also between two plain sockets: only the time limit ends that.
      Result<std::unique_ptr<IConnectionPool>> pool = std::unexpected(make_error_code(DbError::ConnectionLost));
      for (int i = 0; i < 50 && !pool; ++i)
        pool = co_await driver->pool(through, {.min_size = 0, .max_size = 6, .acquire_timeout_ms = 60'000, .query_timeout_ms = 5'000});
      EXPECT_TRUE(pool);
      if (!pool) co_return;
      std::vector<Task<void>> tasks;
      for (int i = 1; i <= 12; ++i) {
        tasks.push_back(work(**pool, i, 100, t));
        tasks.back().start();
      }
      for (auto &x : tasks) co_await x;
    }
    // What the server still does for connections that are gone comes to its end.
    auto c = co_await (*direct)->acquire();
    std::map<int64_t, bool> there;
    for (int i = 0; i < 2; ++i) {
      there.clear();
      auto r = co_await (*c)->query("SELECT n FROM chaos_rows");
      if (r)
        while (const IRow *row = co_await (*r)->next()) there[row->get(uint16_t{0}).get<int64_t>()] = true;
      if (i == 0) co_await qbuem::sleep(300);
    }
    for (const auto &[n, wanted] : t.rows) EXPECT_EQ(there.contains(n), wanted) << n;
    EXPECT_TRUE(co_await (*c)->query("DROP TABLE chaos_rows"));
    EXPECT_TRUE(co_await (*c)->query("DROP TABLE chaos_numbers"));
  }, 200s);
  std::printf("  %d good, %d failed, %d connections cut\n", t.good, t.bad, proxy.cut.load());
  EXPECT_GT(t.good, 300);
  EXPECT_GT(t.bad, 0);
  EXPECT_GT(proxy.cut, 10);
}

} // namespace
