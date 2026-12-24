#pragma once

/// The client/server protocol of MySQL and MariaDB, without the socket: bytes in, answers out.

#include "numbers.hpp"

#include <qbuem/db/value.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace qbuem::db::mysql {

// Capabilities
inline constexpr uint32_t kLongPassword = 1;
inline constexpr uint32_t kFoundRows = 1U << 1U;
inline constexpr uint32_t kLongFlag = 1U << 2U;
inline constexpr uint32_t kConnectWithDb = 1U << 3U;
inline constexpr uint32_t kProtocol41 = 1U << 9U;
inline constexpr uint32_t kSsl = 1U << 11U;
inline constexpr uint32_t kTransactions = 1U << 13U;
inline constexpr uint32_t kSecureConnection = 1U << 15U;
inline constexpr uint32_t kMultiResults = 1U << 17U;
inline constexpr uint32_t kPsMultiResults = 1U << 18U;
inline constexpr uint32_t kPluginAuth = 1U << 19U;
inline constexpr uint32_t kDeprecateEof = 1U << 24U;

// Status of the server
inline constexpr uint16_t kInTransaction = 1;
inline constexpr uint16_t kMoreResults = 8;
inline constexpr uint16_t kNoBackslashEscapes = 1U << 9U;

inline constexpr size_t kMaxPart = 0xFFFFFF; ///< A longer payload comes in parts.

/// Whatever an integer is made of, least significant byte first.
template <typename T>
T load(const char *p) noexcept {
  T v = 0;
  for (size_t i = 0; i < sizeof(T); ++i) v |= static_cast<T>(static_cast<T>(static_cast<uint8_t>(p[i])) << (8 * i));
  return v;
}
template <typename T>
void store(std::string &to, T v, size_t bytes = sizeof(T)) {
  std::array<char, sizeof(T)> b{};
  for (size_t i = 0; i < bytes; ++i) b[i] = static_cast<char>(v >> (8 * i) & 0xFF);
  to.append(b.data(), bytes);
}
inline void store_length(std::string &to, uint64_t n) {
  if (n < 251) return store<uint8_t>(to, static_cast<uint8_t>(n));
  const size_t bytes = n < 0x10000 ? 2 : n < 0x1000000 ? 3 : 8;
  to += static_cast<char>(bytes == 8 ? 0xFE : 0xFA + bytes);
  store(to, n, bytes);
}

/// Reads a payload, and not beyond it: `ok` is false after an attempt.
struct Reader {
  explicit Reader(std::string_view s) noexcept : at(s.data()), end(s.data() + s.size()) {}
  const char *at;
  const char *end;
  bool ok = true;

  [[nodiscard]] size_t left() const noexcept { return static_cast<size_t>(end - at); }
  std::string_view take(uint64_t n) noexcept {
    if (n > left()) {
      ok = false;
      at = end;
      return {};
    }
    return {std::exchange(at, at + n), static_cast<size_t>(n)};
  }
  template <typename T>
  T number() noexcept {
    const auto s = take(sizeof(T));
    return s.empty() ? T{0} : load<T>(s.data());
  }
  uint64_t length() noexcept {
    const auto first = number<uint8_t>();
    if (first < 251) return first;
    if (first == 0xFC) return number<uint16_t>();
    if (first == 0xFD) {
      const auto s = take(3);
      return s.empty() ? 0 : load<uint16_t>(s.data()) | uint64_t{static_cast<uint8_t>(s[2])} << 16U;
    }
    if (first == 0xFE) return number<uint64_t>();
    ok = false;
    return 0;
  }
  std::string_view text() noexcept { return take(length()); }
  /// Up to a zero byte, or to the end.
  std::string_view until_zero() noexcept {
    const std::string_view rest(at, left());
    const size_t n = rest.find('\0');
    at = n == std::string_view::npos ? end : at + n + 1;
    return rest.substr(0, n);
  }
};

// ── Bytes that have come ─────────────────────────────────────────────────────────────────────────

/// Payloads are views into it. They are valid until `room()` is called.
class Inbox {
public:
  /// Where to read to.
  std::span<char> room() {
    if (begin_ == end_ && !pinned_) begin_ = end_ = 0;
    const size_t have = end_ - begin_;
    const size_t want = std::max(wanted_, have + kLeast); // all of the packet that has begun
    if (size_ - begin_ < want || size_ < next_size_) move_to(size_ < want || size_ < next_size_ ? std::max({want, next_size_, have * 3 / 2}) : size_);
    return {data_.get() + end_, size_ - end_};
  }
  /// @param filled Whether there was no room for more: then there will be more next time.
  void received(size_t n, bool filled) noexcept {
    end_ += n;
    if (filled) next_size_ = std::min(next_size_ * 2, kMostAtOnce);
  }

  enum class Got : uint8_t { Nothing, Packet, Garbage };
  /// The next payload, if all of it is here.
  Got next(std::string_view &payload) noexcept {
    size_t parts = 0;
    size_t total = 0;
    size_t at = begin_;
    bool out_of_turn = false;
    for (size_t n = kMaxPart; n == kMaxPart; ++parts) {
      if (end_ - at < 4) return wait_for(at + 4);
      const char *p = data_.get() + at;
      n = load<uint16_t>(p) | size_t{static_cast<uint8_t>(p[2])} << 16U;
      const auto number = static_cast<uint8_t>(p[3]);
      if (number != static_cast<uint8_t>(sequence_ + parts)) {
        // A server that closes the connection for a reason of its own says so out of turn.
        out_of_turn = number == 0 && n != 0 && (end_ - at < 5 || p[4] == '\xFF');
        if (!out_of_turn) return Got::Garbage;
      }
      if (end_ - at < 4 + n) return wait_for(at + 4 + n);
      at += 4 + n;
      total += n;
    }
    if (parts > 1) { // close the gaps
      char *to = data_.get() + begin_ + 4;
      const char *from = to;
      for (size_t i = 0; i < parts; ++i) {
        const size_t n = std::min(kMaxPart, total - i * kMaxPart);
        std::memmove(to + i * kMaxPart, from, n);
        from += n + 4;
      }
    }
    payload = {data_.get() + begin_ + 4, total};
    sequence_ = static_cast<uint8_t>(sequence_ + parts);
    begin_ = at;
    wanted_ = 0;
    out_of_turn_ = out_of_turn;
    return Got::Packet;
  }
  /// Whether `next()` has something to say.
  [[nodiscard]] bool has_next() noexcept {
    size_t at = begin_;
    for (size_t n = kMaxPart; n == kMaxPart; at += 4 + n) {
      if (end_ - at < 4) return wait_for(at + 4) != Got::Nothing;
      const char *p = data_.get() + at;
      n = load<uint16_t>(p) | size_t{static_cast<uint8_t>(p[2])} << 16U;
      if (end_ - at < 4 + n) return wait_for(at + 4 + n) != Got::Nothing;
    }
    return true;
  }
  [[nodiscard]] std::string_view unread() const noexcept { return {data_.get() + begin_, end_ - begin_}; }

  /// A command goes out: the numbers of the packets begin anew.
  void begin_answer(uint8_t sequence) noexcept {
    if (begin_ == end_ && size_ > kMostKept) *this = Inbox{};
    sequence_ = sequence;
  }
  void set_sequence(uint8_t n) noexcept { sequence_ = n; }
  [[nodiscard]] bool was_out_of_turn() const noexcept { return out_of_turn_; }
  [[nodiscard]] uint8_t sequence() const noexcept { return sequence_; }
  /// What has been read already stays where it is, whatever else comes.
  void pin() noexcept { pinned_ = true; }
  void unpin() noexcept {
    pinned_ = false;
    kept_.reset();
  }

private:
  static constexpr size_t kLeast = 4096;
  static constexpr size_t kFirst = size_t{16} * 1024;
  static constexpr size_t kMostAtOnce = size_t{256} * 1024;
  static constexpr size_t kMostKept = size_t{1024} * 1024;

  Got wait_for(size_t end) noexcept {
    wanted_ = end - begin_ + 1024; // and the beginning of the next
    return Got::Nothing;
  }
  void move_to(size_t size) {
    const size_t have = end_ - begin_;
    if (size == size_ && !pinned_) {
      std::memmove(data_.get(), data_.get() + begin_, have);
    } else {
      auto larger = std::make_unique_for_overwrite<char[]>(size); // NOLINT(modernize-avoid-c-arrays)
      if (have != 0) std::memcpy(larger.get(), data_.get() + begin_, have);
      if (std::exchange(pinned_, false)) kept_ = std::move(data_);
      data_ = std::move(larger);
      size_ = size;
    }
    begin_ = 0;
    end_ = have;
  }

  std::unique_ptr<char[]> data_; // NOLINT(modernize-avoid-c-arrays)
  std::unique_ptr<char[]> kept_; // NOLINT(modernize-avoid-c-arrays)
  size_t size_ = 0;
  size_t begin_ = 0;
  size_t end_ = 0;
  size_t wanted_ = 0;
  size_t next_size_ = kFirst;
  uint8_t sequence_ = 0;
  bool pinned_ = false;
  bool out_of_turn_ = false;
};

// ── Columns and rows ─────────────────────────────────────────────────────────────────────────────

enum class Kind : uint8_t { Null, Int1, Int2, Int4, Int8, Float, Double, Bit, Text, Bytes, Date, DateTime, Time };

struct Column {
  uint32_t name_at = 0;
  uint32_t name_size = 0;
  Kind kind = Kind::Text;
  bool is_unsigned = false;
  uint8_t decimals = 0;
};

/// What the rows of a statement are made of.
struct Columns {
  std::vector<Column> all;
  std::string names;
  std::string definitions; ///< As the server sent them: the same again needs no work.

  bool add(std::string_view definition) {
    Reader r(definition);
    for (int i = 0; i < 4; ++i) (void)r.text(); // catalog, schema, table and its real name
    const std::string_view name = r.text();
    (void)r.text(); // the real name
    (void)r.length();
    const auto charset = r.number<uint16_t>();
    (void)r.number<uint32_t>();
    const auto type = r.number<uint8_t>();
    const auto flags = r.number<uint16_t>();
    Column c;
    c.name_at = static_cast<uint32_t>(names.size());
    c.name_size = static_cast<uint32_t>(name.size());
    c.decimals = r.number<uint8_t>();
    c.is_unsigned = (flags & 32U) != 0;
    c.kind = kind_of(type, charset);
    names += name;
    all.push_back(c);
    return r.ok;
  }
  [[nodiscard]] std::string_view name(size_t i) const noexcept {
    return i < all.size() ? std::string_view(names).substr(all[i].name_at, all[i].name_size) : std::string_view{};
  }

private:
  static Kind kind_of(uint8_t type, uint16_t charset) noexcept {
    switch (type) {
    case 1: return Kind::Int1;
    case 2:
    case 13: return Kind::Int2; // YEAR
    case 3:
    case 9: return Kind::Int4;
    case 8: return Kind::Int8;
    case 4: return Kind::Float;
    case 5: return Kind::Double;
    case 6: return Kind::Null;
    case 7:
    case 12: return Kind::DateTime;
    case 10:
    case 14: return Kind::Date;
    case 11: return Kind::Time;
    case 16: return Kind::Bit;
    case 0:
    case 246:
    case 245: return Kind::Text; // DECIMAL keeps all its digits that way; JSON
    default: return charset == 63 ? Kind::Bytes : Kind::Text;
    }
  }
};

/// The values of one row. Those that are no part of the payload are in `scratch_`.
class RowValues {
public:
  void set(std::shared_ptr<const Columns> c) {
    columns = std::move(c);
    values.assign(columns->all.size(), Value());
    scratch_.resize(columns->all.size() * kSlot);
  }
  /// False if the payload is not a row of these columns.
  bool read_text(std::string_view payload) {
    Reader r(payload);
    for (size_t i = 0; i < values.size(); ++i) {
      if (r.left() > 0 && *r.at == '\xFB') {
        ++r.at;
        values[i] = null;
        continue;
      }
      values[i] = from_text(columns->all[i], r.text());
    }
    return r.ok && r.left() == 0;
  }
  bool read_binary(std::string_view payload) {
    Reader r(payload);
    const size_t n = values.size();
    (void)r.number<uint8_t>();
    const std::string_view nulls = r.take((n + 9) / 8);
    if (!r.ok) return false;
    for (size_t i = 0; i < n; ++i) {
      const size_t bit = i + 2;
      if ((static_cast<uint8_t>(nulls[bit / 8]) >> (bit % 8) & 1U) != 0) values[i] = null;
      else values[i] = from_binary(columns->all[i], r, scratch_.data() + i * kSlot);
    }
    return r.ok && r.left() == 0;
  }

  std::shared_ptr<const Columns> columns;
  std::vector<Value> values;

private:
  static constexpr size_t kSlot = 40; ///< The longest is a DATETIME(6) or a uint64_t.

  static Value bytes(std::string_view s) noexcept { return BufferView(reinterpret_cast<const uint8_t *>(s.data()), s.size()); }
  static Value bits(std::string_view s) noexcept {
    uint64_t v = 0;
    for (const char c : s) v = v << 8U | static_cast<uint8_t>(c);
    return static_cast<int64_t>(v);
  }
  static Value from_text(const Column &c, std::string_view s) {
    switch (c.kind) {
    case Kind::Int1:
    case Kind::Int2:
    case Kind::Int4:
    case Kind::Int8:
      if (int64_t v = 0; detail::to_int(s, v)) return v;
      return s; // more than an int64_t
    case Kind::Float:
      if (double v = 0; detail::to_double(s, v)) return static_cast<float>(v); // as it is in the binary protocol
      return s;
    case Kind::Double:
      if (double v = 0; detail::to_double(s, v)) return v;
      return s;
    case Kind::Bit: return bits(s);
    case Kind::Bytes: return bytes(s);
    default: return s;
    }
  }
  static Value from_binary(const Column &c, Reader &r, char *slot) noexcept {
    switch (c.kind) {
    case Kind::Null: return null;
    case Kind::Int1: return whole<uint8_t>(c, r);
    case Kind::Int2: return whole<uint16_t>(c, r);
    case Kind::Int4: return whole<uint32_t>(c, r);
    case Kind::Int8: {
      const auto v = r.number<uint64_t>();
      if (c.is_unsigned && v > INT64_MAX) return std::string_view(slot, detail::put_number(slot, v));
      return static_cast<int64_t>(v);
    }
    case Kind::Float: return std::bit_cast<float>(r.number<uint32_t>());
    case Kind::Double: return std::bit_cast<double>(r.number<uint64_t>());
    case Kind::Bit: return bits(r.text());
    case Kind::Bytes: return bytes(r.text());
    case Kind::Text: return r.text();
    case Kind::Date:
    case Kind::DateTime: return moment(c, r, slot);
    case Kind::Time: return duration(c, r, slot);
    }
    return null;
  }
  template <typename U>
  static Value whole(const Column &c, Reader &r) noexcept {
    const auto v = r.number<U>();
    return c.is_unsigned ? static_cast<int64_t>(v) : static_cast<int64_t>(static_cast<std::make_signed_t<U>>(v));
  }

  static char *digits(char *to, uint32_t v, int n) noexcept {
    for (int i = n - 1; i >= 0; --i, v /= 10) to[i] = static_cast<char>('0' + v % 10);
    return to + n;
  }
  static char *fraction(char *to, const Column &c, uint32_t micros) noexcept {
    const int n = c.decimals <= 6 ? c.decimals : micros != 0 ? 6 : 0;
    if (n == 0) return to;
    *to++ = '.';
    for (int i = n; i < 6; ++i) micros /= 10;
    return digits(to, micros, n);
  }
  /// The same text that the server would write.
  static Value moment(const Column &c, Reader &r, char *slot) noexcept {
    Reader v(r.text());
    const bool some = v.left() >= 4;
    const bool time = v.left() >= 7;
    char *to = digits(slot, some ? v.number<uint16_t>() : 0, 4);
    *to++ = '-';
    to = digits(to, some ? v.number<uint8_t>() : 0, 2);
    *to++ = '-';
    to = digits(to, some ? v.number<uint8_t>() : 0, 2);
    if (c.kind == Kind::DateTime) {
      for (const char before : {' ', ':', ':'}) {
        *to++ = before;
        to = digits(to, time ? v.number<uint8_t>() : 0, 2);
      }
      to = fraction(to, c, v.left() >= 4 ? v.number<uint32_t>() : 0);
    }
    return std::string_view(slot, static_cast<size_t>(to - slot));
  }
  static Value duration(const Column &c, Reader &r, char *slot) noexcept {
    Reader v(r.text());
    const bool some = v.left() >= 8;
    char *to = slot;
    if (some && v.number<uint8_t>() != 0) *to++ = '-';
    const uint32_t days = some ? std::min(v.number<uint32_t>(), 40'000U) : 0; // MySQL has 34 at most
    const uint32_t hours = days * 24 + (some ? v.number<uint8_t>() : 0);
    to = digits(to, hours, hours < 100 ? 2 : hours < 1000 ? 3 : 6);
    for (int i = 0; i < 2; ++i) {
      *to++ = ':';
      to = digits(to, some ? v.number<uint8_t>() : 0, 2);
    }
    to = fraction(to, c, v.left() >= 4 ? v.number<uint32_t>() : 0);
    return std::string_view(slot, static_cast<size_t>(to - slot));
  }

  std::string scratch_;
};

// ── Answers ──────────────────────────────────────────────────────────────────────────────────────

enum class Got : uint8_t {
  Nothing,  ///< More bytes are needed.
  Ok,       ///< A command has worked, or the rows are over. Another answer follows if `is_over()` is false.
  Columns,  ///< Rows are next. `definitions` tells what they are made of.
  Row,      ///< `payload`
  Prepared, ///< `statement`, `parameters`. `definitions` is that of its rows.
  Error,    ///< `code`, `text`. That was all.
  Garbage,  ///< This is not the protocol: `text`.
};

/// What the server answers to a command, one event after the other.
class Answer {
public:
  Inbox in;
  std::string_view payload;
  std::string definitions; ///< Each with its length (4 bytes) in front.
  uint32_t column_count = 0;
  uint32_t statement = 0;
  uint16_t parameters = 0;
  uint64_t affected = 0;
  uint64_t last_id = 0;
  uint16_t status = 0;
  uint16_t code = 0;
  std::string text;
  bool has_eof = false;        ///< An old server: a packet more at the end of the definitions.
  bool is_out_of_turn = false; ///< The error is not about the command: the server closes the connection.

  /// @param sequence The number of the first packet.
  void expect(uint8_t sequence, bool prepare) noexcept {
    phase_ = prepare ? Phase::Prepare : Phase::Head;
    in.begin_answer(sequence);
  }
  [[nodiscard]] bool is_over() const noexcept { return phase_ == Phase::None; }

  Got next() {
    while (phase_ != Phase::None) {
      switch (in.next(payload)) {
      case Inbox::Got::Nothing: return Got::Nothing;
      case Inbox::Got::Garbage: return garbage("packets out of order");
      case Inbox::Got::Packet: break;
      }
      const auto first = payload.empty() ? uint8_t{0} : static_cast<uint8_t>(payload[0]);
      if (first == 0xFF) {
        is_out_of_turn = in.was_out_of_turn();
        return failed();
      }
      switch (phase_) {
      case Phase::None: break;
      case Phase::Head:
        if (payload.empty()) return garbage("an empty answer");
        if (first == 0) return ok(payload, false);
        if (first == 0xFB) return garbage("the server wants a local file");
        {
          Reader r(payload);
          const uint64_t n = r.length();
          if (!r.ok || n == 0 || n > kMaxColumns) return garbage("wrong number of columns");
          column_count = left_ = static_cast<uint32_t>(n);
          definitions.clear();
          phase_ = Phase::Columns;
        }
        break;
      case Phase::Prepare: {
        Reader r(payload);
        (void)r.number<uint8_t>();
        statement = r.number<uint32_t>();
        column_count = r.number<uint16_t>();
        parameters = r.number<uint16_t>();
        if (!r.ok || first != 0) return garbage("wrong answer to a prepare");
        definitions.clear();
        left_ = parameters;
        phase_ = Phase::Parameters;
        if (left_ == 0 && end_parameters()) return Got::Prepared;
        break;
      }
      case Phase::Parameters:
        if (left_ != 0) --left_;
        if (left_ == 0 && (!has_eof || first == 0xFE) && end_parameters()) return Got::Prepared;
        break;
      case Phase::Columns:
      case Phase::PreparedColumns: {
        if (left_ != 0) {
          store(definitions, static_cast<uint32_t>(payload.size()));
          definitions += payload;
          if (--left_ != 0 || has_eof) break;
        } else if (first != 0xFE) {
          return garbage("more columns than there are");
        }
        const bool rows = phase_ == Phase::Columns;
        phase_ = rows ? Phase::Rows : Phase::None;
        return rows ? Got::Columns : Got::Prepared;
      }
      case Phase::Rows:
        if (first != 0xFE || payload.size() >= (has_eof ? 9 : kMaxPart)) return Got::Row;
        return ok(payload, has_eof);
      }
    }
    return Got::Nothing;
  }

  /// Whether everything that is missing is here: rows, and more results after them.
  [[nodiscard]] bool has_all() const noexcept {
    if (phase_ == Phase::None) return true;
    if (phase_ != Phase::Rows) return false;
    const std::string_view s = in.unread();
    enum class Next : uint8_t { Row, Head, Column } expected = Next::Row;
    uint64_t columns = 0;
    bool is_part = false;
    for (size_t at = 0; s.size() - at >= 4;) {
      const size_t n = load<uint16_t>(s.data() + at) | size_t{static_cast<uint8_t>(s[at + 2])} << 16U;
      if (s.size() - at - 4 < n) return false;
      const std::string_view p = s.substr(at + 4, n);
      at += 4 + n;
      if (std::exchange(is_part, n == kMaxPart)) continue;
      const auto first = p.empty() ? uint8_t{1} : static_cast<uint8_t>(p[0]);
      if (first == 0xFF) return true;
      if (expected == Next::Column) {
        if (--columns == 0) expected = Next::Row;
      } else if (expected == Next::Head && first != 0) {
        columns = Reader(p).length() + (has_eof ? 1 : 0);
        if (columns == 0) return true; // nonsense, which next() will tell
        expected = Next::Column;
      } else if (expected == Next::Head || (first == 0xFE && p.size() < (has_eof ? 9 : kMaxPart))) {
        if ((status_of(p, expected == Next::Row && has_eof) & kMoreResults) == 0) return true;
        expected = Next::Head;
      }
    }
    return false;
  }

private:
  static constexpr uint64_t kMaxColumns = 65535;
  enum class Phase : uint8_t { None, Head, Columns, Rows, Prepare, Parameters, PreparedColumns };

  /// True if there are no columns either.
  bool end_parameters() noexcept {
    left_ = column_count;
    phase_ = left_ == 0 ? Phase::None : Phase::PreparedColumns;
    return left_ == 0;
  }
  static uint16_t status_of(std::string_view p, bool eof) noexcept {
    Reader r(p);
    (void)r.number<uint8_t>();
    if (eof) {
      (void)r.number<uint16_t>();
    } else {
      (void)r.length();
      (void)r.length();
    }
    return r.number<uint16_t>();
  }
  Got ok(std::string_view p, bool eof) {
    Reader r(p);
    (void)r.number<uint8_t>();
    affected = eof ? 0 : r.length();
    last_id = eof ? 0 : r.length();
    if (!r.ok || r.left() < 2) return garbage("a short OK");
    status = status_of(p, eof);
    phase_ = (status & kMoreResults) != 0 ? Phase::Head : Phase::None;
    return Got::Ok;
  }
  Got failed() {
    Reader r(payload);
    (void)r.number<uint8_t>();
    code = r.number<uint16_t>();
    if (r.left() >= 6 && *r.at == '#') (void)r.take(6); // the SQLSTATE says less than the code
    text = r.take(r.left());
    phase_ = Phase::None;
    return Got::Error;
  }
  Got garbage(const char *why) {
    text = why;
    phase_ = Phase::None;
    return Got::Garbage;
  }

  Phase phase_ = Phase::None;
  uint32_t left_ = 0; ///< Definitions that are missing.
};

/// The columns out of `Answer::definitions`. Null if they make no sense.
inline std::shared_ptr<const Columns> columns_of(const std::string &definitions) {
  auto c = std::make_shared<Columns>();
  Reader r(definitions);
  while (r.left() > 0)
    if (!c->add(r.take(r.number<uint32_t>())) || !r.ok) return nullptr;
  c->definitions = definitions;
  return c;
}

// ── Commands ─────────────────────────────────────────────────────────────────────────────────────

/// Room for the head of a packet. Gives where it is.
inline size_t begin_packet(std::string &out) {
  out.append(4, '\0');
  return out.size() - 4;
}
/// The payload is complete. Returns the number of the next packet.
inline uint8_t end_packet(std::string &out, size_t at, uint8_t sequence = 0) {
  const size_t total = out.size() - at - 4;
  const size_t parts = total / kMaxPart + 1; // an empty one after one that is full
  out.resize(out.size() + (parts - 1) * 4);
  for (size_t i = parts; i-- > 0;) {
    const size_t n = std::min(kMaxPart, total - i * kMaxPart);
    char *head = out.data() + at + i * (kMaxPart + 4);
    if (i != 0) std::memmove(head + 4, out.data() + at + 4 + i * kMaxPart, n);
    head[0] = static_cast<char>(n & 0xFF);
    head[1] = static_cast<char>(n >> 8U & 0xFF);
    head[2] = static_cast<char>(n >> 16U);
    head[3] = static_cast<char>(sequence + i);
  }
  return static_cast<uint8_t>(sequence + parts);
}

/// The parameters of COM_STMT_EXECUTE. @param order See `Placeholders`.
inline void put_parameters(std::string &out, std::span<const Value> all, std::span<const uint16_t> order) {
  const size_t n = order.empty() ? all.size() : order.size();
  if (n == 0) return;
  const auto value = [&](size_t i) -> const Value & { return all[order.empty() ? i : order[i]]; };
  const size_t nulls = out.size();
  out.append((n + 7) / 8, '\0');
  out += '\1'; // with types
  for (size_t i = 0; i < n; ++i) {
    char type = 0;
    switch (value(i).type()) {
    case Value::Type::Null:
      type = 6;
      out[nulls + i / 8] = static_cast<char>(static_cast<uint8_t>(out[nulls + i / 8]) | 1U << (i % 8));
      break;
    case Value::Type::Bool: type = 1; break;
    case Value::Type::Int64: type = 8; break;
    case Value::Type::Float64: type = 5; break;
    case Value::Type::Text: type = '\xFD'; break;
    case Value::Type::Blob: type = '\xFC'; break;
    }
    out += type;
    out += '\0';
  }
  for (size_t i = 0; i < n; ++i) {
    const Value &v = value(i);
    switch (v.type()) {
    case Value::Type::Null: break;
    case Value::Type::Bool: out += v.get<bool>() ? '\1' : '\0'; break;
    case Value::Type::Int64: store(out, static_cast<uint64_t>(v.get<int64_t>())); break;
    case Value::Type::Float64: store(out, std::bit_cast<uint64_t>(v.get<double>())); break;
    case Value::Type::Text: {
      const auto s = v.get<std::string_view>();
      store_length(out, s.size());
      out += s;
      break;
    }
    case Value::Type::Blob: {
      const auto b = v.get<BufferView>();
      store_length(out, b.size());
      out.append(reinterpret_cast<const char *>(b.data()), b.size());
      break;
    }
    }
  }
}

} // namespace qbuem::db::mysql
