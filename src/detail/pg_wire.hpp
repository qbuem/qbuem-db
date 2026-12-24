#pragma once

/// The protocol of PostgreSQL (version 3), without the socket: bytes in, answers out.

#include "inbox.hpp"
#include <qbuem/db/detail/numbers.hpp>

#include <qbuem/db/value.hpp>

#include <bit>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace qbuem::db::pg {

/// The server's own types that are more than a text here (pg_type.dat; their numbers never change).
enum Type : uint32_t { kBool = 16, kBytea = 17, kInt8 = 20, kInt2 = 21, kInt4 = 23, kOid = 26, kFloat4 = 700, kFloat8 = 701 };

inline constexpr size_t kMostInMessage = 0x4000'0000; ///< No server sends more at once.

template <typename T>
T load(const char *p) noexcept {
  T v = 0;
  std::memcpy(&v, p, sizeof(T));
  if constexpr (std::endian::native == std::endian::little) v = std::byteswap(v);
  return v;
}
template <typename T>
void store_at(char *p, T v) noexcept {
  if constexpr (std::endian::native == std::endian::little) v = std::byteswap(v);
  std::memcpy(p, &v, sizeof(T));
}
template <typename T>
void store(std::string &to, T v) {
  const size_t at = to.size();
  to.resize(at + sizeof(T));
  store_at(to.data() + at, v);
}

/// Reads a message, and not beyond it: `ok` is false after an attempt.
struct Reader {
  explicit Reader(std::string_view s) noexcept : at(s.data()), end(s.data() + s.size()) {}
  const char *at;
  const char *end;
  bool ok = true;

  [[nodiscard]] size_t left() const noexcept { return static_cast<size_t>(end - at); }
  std::string_view take(size_t n) noexcept {
    if (n > left()) {
      ok = false;
      at = end;
      return {};
    }
    return {std::exchange(at, at + n), n};
  }
  template <typename T>
  T number() noexcept {
    const auto s = take(sizeof(T));
    return s.empty() ? T{0} : load<T>(s.data());
  }
  /// Up to a zero byte, which has to be there.
  std::string_view text() noexcept {
    const std::string_view rest(at, left());
    const size_t n = rest.find('\0');
    if (n == std::string_view::npos) {
      ok = false;
      at = end;
      return {};
    }
    at += n + 1;
    return rest.substr(0, n);
  }
};

// ── What is sent ─────────────────────────────────────────────────────────────────────────────────

/// One message: its length is written when it ends.
class Message {
public:
  Message(std::string &to, char type) : to_(to) {
    to += type;
    at_ = to.size();
    to.append(4, '\0');
  }
  Message(const Message &) = delete;
  Message &operator=(const Message &) = delete;
  ~Message() { store_at(to_.data() + at_, static_cast<uint32_t>(to_.size() - at_)); }
  Message &text(std::string_view s) {
    to_ += s;
    to_ += '\0';
    return *this;
  }
  Message &raw(std::string_view s) {
    to_ += s;
    return *this;
  }

private:
  std::string &to_;
  size_t at_ = 0;
};

/// Whether these can be the parameters of a statement.
[[nodiscard]] inline bool can_send(std::span<const Value> params) noexcept {
  size_t room = 4 + params.size() * (6 + detail::kNumberSize);
  for (const Value &v : params) {
    if (v.is<std::string_view>()) {
      if (v.get<std::string_view>().contains('\0')) return false; // no text of PostgreSQL has one
      room += v.get<std::string_view>().size();
    }
    if (v.is<BufferView>()) room += v.get<BufferView>().size();
  }
  return params.size() <= 65535 && room <= kMostInMessage;
}

/// The part of a Bind that has the parameters.
inline void put_parameters(std::string &to, std::span<const Value> params) {
  bool has_bytes = false;
  for (const Value &v : params) has_bytes = has_bytes || v.is<BufferView>();
  // Texts, but for bytes. The server finds out what each is for.
  store(to, static_cast<uint16_t>(has_bytes ? params.size() : 0));
  if (has_bytes)
    for (const Value &v : params) store(to, static_cast<uint16_t>(v.is<BufferView>() ? 1 : 0));
  store(to, static_cast<uint16_t>(params.size()));
  const auto number = [&to](auto n) {
    char text[detail::kNumberSize]; // NOLINT(modernize-avoid-c-arrays)
    const size_t size = detail::put_number(text, n);
    store(to, static_cast<uint32_t>(size));
    to.append(text, size);
  };
  for (const Value &v : params) {
    switch (v.type()) {
    case Value::Type::Null: store(to, uint32_t{0xFFFF'FFFF}); break;
    case Value::Type::Bool:
      store(to, uint32_t{1});
      to += v.get<bool>() ? 't' : 'f';
      break;
    case Value::Type::Int64: number(v.get<int64_t>()); break;
    case Value::Type::Float64: number(v.get<double>()); break;
    case Value::Type::Text: {
      const auto s = v.get<std::string_view>();
      store(to, static_cast<uint32_t>(s.size()));
      to += s;
      break;
    }
    case Value::Type::Blob: {
      const auto b = v.get<BufferView>();
      store(to, static_cast<uint32_t>(b.size()));
      if (!b.empty()) to.append(reinterpret_cast<const char *>(b.data()), b.size());
      break;
    }
    }
  }
}

// ── What comes ───────────────────────────────────────────────────────────────────────────────────

class Inbox : public detail::Inbox {
public:
  enum class Got : uint8_t { Nothing, Message, Garbage };
  /// The next message, if all of it is here.
  Got next(char &type, std::string_view &payload) noexcept {
    const size_t n = size();
    if (n == 0) return Got::Nothing;
    if (n == kWrong) return Got::Garbage;
    type = data_[begin_];
    payload = {data_.get() + begin_ + 5, n - 5};
    last_ = begin_;
    begin_ += n;
    wanted_ = 0;
    return Got::Message;
  }
  /// The last message is to be the next again. Only before `room()`.
  void back() noexcept { begin_ = last_; }
  /// Whether `next()` has something to say.
  [[nodiscard]] bool has_next() noexcept { return size() != 0; }
  void begin_answer() noexcept { shrink(); }
  /// Forget all but `n` bytes of `unread()`.
  void cut(size_t n) noexcept { end_ = begin_ + n; }

private:
  static constexpr size_t kWrong = SIZE_MAX;
  /// Of the next message, 0 if it is not all here.
  size_t size() noexcept {
    const size_t have = end_ - begin_;
    size_t n = 5;
    if (have >= 5) {
      const auto length = load<uint32_t>(data_.get() + begin_ + 1);
      if (length < 4 || length > kMostInMessage) return kWrong;
      n = size_t{length} + 1;
    }
    if (have >= n) return n;
    // Not all of it at once, if it is much: what has come tells whether it is true.
    wanted_ = std::min(n + 1024, have * 2 + size_t{1024} * 1024);
    return 0;
  }
  size_t last_ = 0;
};

enum class Got : uint8_t {
  Nothing, ///< More has to come.
  Parsed,  ///< The statement has been prepared.
  Columns, ///< See `definitions`. Without columns there will be no rows.
  Row,
  Done,  ///< See `tag`.
  Error, ///< See `code` and `text`. Ready is still to come, if the server goes on.
  Ready, ///< That was all.
  Copy,  ///< COPY has begun.
  Garbage,
};

/// The answer to what ends with a Sync.
class Answer {
public:
  Inbox in;
  std::string_view payload;
  std::string definitions; ///< The payload of the message.
  bool has_columns = false;
  std::string tag;
  std::string code;
  std::string text;
  bool is_fatal = false;    ///< The server closes the connection.
  bool begin_failed = false; ///< It was the BEGIN in front of the statement.
  char status = 'I';        ///< I: idle; T: in a transaction; E: in one that has failed

  /// @param begins There is a BEGIN in front.
  void expect(bool begins) noexcept {
    is_over_ = false;
    is_beginning_ = begins;
    begin_failed = false;
    if (begins) status = 'T';
    in.begin_answer();
  }
  [[nodiscard]] bool is_over() const noexcept { return is_over_; }

  Got next() {
    while (!is_over_) {
      char type = 0;
      switch (in.next(type, payload)) {
      case Inbox::Got::Nothing: return Got::Nothing;
      case Inbox::Got::Garbage: return garbage("a message without end");
      case Inbox::Got::Message: break;
      }
      switch (type) {
      case 'D':
        if (is_beginning_) return garbage("a row of a BEGIN");
        return Got::Row;
      case 'Z':
        if (payload.size() != 1) return garbage("no status");
        status = payload[0];
        is_over_ = true;
        return Got::Ready;
      case '1':
        if (is_beginning_) break;
        return Got::Parsed;
      case 'T':
      case 'n':
        if (is_beginning_) return garbage("columns of a BEGIN");
        has_columns = type == 'T';
        definitions = payload;
        return Got::Columns;
      case 'C':
        if (std::exchange(is_beginning_, false)) break;
        if (payload.empty() || payload.back() != '\0') return garbage("no tag");
        tag = payload.substr(0, payload.size() - 1);
        return Got::Done;
      case 'I': // nothing was asked
      case 's':
        if (is_beginning_) return garbage("no BEGIN");
        tag.clear();
        return Got::Done;
      case 'E':
        begin_failed = std::exchange(is_beginning_, false);
        if (!read_error(payload)) return garbage("an error without end");
        return Got::Error;
      case 'G':
      case 'H':
      case 'W': return Got::Copy;
      case '2': // bound
      case '3': // closed
      case 't': // the types of the parameters
      case 'N': // a notice
      case 'A': // a notification
      case 'S': // a setting has changed
        break;
      default: return garbage("an unknown message");
      }
    }
    return Got::Nothing;
  }
  /// The answer goes on with the message that was the last.
  void back() noexcept { in.back(); }

  bool read_error(std::string_view s) {
    std::string_view severity;
    std::string_view message;
    std::string_view more;
    std::string_view hint;
    code.clear();
    Reader r(s);
    while (r.left() > 0 && *r.at != '\0') {
      const char field = *r.at++;
      const auto value = r.text();
      switch (field) {
      case 'S':
        if (severity.empty()) severity = value;
        break;
      case 'V': severity = value; break; // the same, but never translated
      case 'C': code = value; break;
      case 'M': message = value; break;
      case 'D': more = value; break;
      case 'H': hint = value; break;
      default: break;
      }
    }
    is_fatal = severity == "FATAL" || severity == "PANIC";
    text.assign(severity).append(": ").append(message);
    if (!more.empty()) text.append("\nDETAIL: ").append(more);
    if (!hint.empty()) text.append("\nHINT: ").append(hint);
    return r.ok && r.left() == 1;
  }

  /// Whether nothing of the answer is missing.
  [[nodiscard]] bool has_all() const noexcept { return is_over_ || rest() != 0; }
  /// The rest of it as an answer of its own, if all of that is here. This one is over then.
  std::optional<Answer> split() {
    const size_t n = is_over_ ? kWrong : rest();
    if (n == 0 || n == kWrong) return std::nullopt;
    std::optional<Answer> own(std::move(*this));
    *this = Answer{};
    status = own->in.unread()[n - 1];
    // A notice may have come since.
    for (std::string_view after = own->in.unread().substr(n); !after.empty();) {
      const auto room = in.room();
      const size_t k = std::min(room.size(), after.size());
      std::memcpy(room.data(), after.data(), k);
      in.received(k, false);
      after.remove_prefix(k);
    }
    own->in.cut(n);
    return own;
  }

private:
  static constexpr size_t kWrong = SIZE_MAX;
  /// The size of what is still to be read of it, 0 if some of that has not come.
  [[nodiscard]] size_t rest() const noexcept {
    const std::string_view s = in.unread();
    for (size_t at = 0; s.size() - at >= 5;) {
      const auto n = load<uint32_t>(s.data() + at + 1);
      if (n < 4 || n > kMostInMessage) return kWrong;
      if (s.size() - at < size_t{n} + 1) return 0;
      const bool is_end = s[at] == 'Z';
      at += size_t{n} + 1;
      if (is_end) return at;
    }
    return 0;
  }
  Got garbage(const char *why) {
    code.clear();
    text = why;
    is_over_ = true;
    return Got::Garbage;
  }
  bool is_over_ = true;
  bool is_beginning_ = false;
};

/// The number at the end of a tag, such as "INSERT 0 5".
inline uint64_t count_in(std::string_view tag) noexcept {
  const size_t space = tag.rfind(' ');
  uint64_t n = 0;
  if (space != std::string_view::npos) (void)std::from_chars(tag.data() + space + 1, tag.data() + tag.size(), n);
  return n;
}

// ── Columns and rows ─────────────────────────────────────────────────────────────────────────────

struct Column {
  uint32_t name_at = 0;
  uint32_t name_size = 0;
  uint32_t type = 0;
  bool is_binary = false;
};

/// What the rows of a statement are made of.
struct Columns {
  std::vector<Column> all;
  std::string names;
  std::string definitions; ///< As the server sent them: the same again needs no work.

  [[nodiscard]] std::string_view name(size_t i) const noexcept {
    return i < all.size() ? std::string_view(names).substr(all[i].name_at, all[i].name_size) : std::string_view{};
  }
  /// Those that say the same in fewer bytes, or with less work. (A real does not: 0.1 would be 0.10000000149.)
  [[nodiscard]] static bool is_better_binary(uint32_t type) noexcept {
    return type == kBool || type == kBytea || type == kInt2 || type == kInt4 || type == kInt8 || type == kOid || type == kFloat8;
  }
};
/// Null if they are none.
inline std::shared_ptr<const Columns> columns_of(std::string_view definitions) {
  auto c = std::make_shared<Columns>();
  Reader r(definitions);
  const auto n = r.number<uint16_t>();
  for (size_t i = 0; i < n && r.ok; ++i) {
    const std::string_view name = r.text();
    (void)r.take(6); // the table and the number there
    Column one;
    one.type = r.number<uint32_t>();
    (void)r.take(6); // size and modifier
    const auto format = r.number<uint16_t>();
    one.is_binary = format == 1;
    one.name_at = static_cast<uint32_t>(c->names.size());
    one.name_size = static_cast<uint32_t>(name.size());
    c->names += name;
    c->all.push_back(one);
  }
  if (!r.ok || r.left() != 0) return nullptr;
  c->definitions = definitions;
  return c;
}
/// The same columns, as they come if `formats` is in the Bind.
inline std::shared_ptr<const Columns> binary(const Columns &from, std::string &formats) {
  auto c = std::make_shared<Columns>(from);
  bool any = false;
  for (Column &one : c->all) any = (one.is_binary = Columns::is_better_binary(one.type)) || any;
  formats.clear();
  store(formats, static_cast<uint16_t>(any ? c->all.size() : 0));
  if (any)
    for (const Column &one : c->all) store(formats, static_cast<uint16_t>(one.is_binary ? 1 : 0));
  return c;
}

/// The values of one row, views into its message.
class RowValues {
public:
  std::shared_ptr<const Columns> columns;
  std::vector<Value> values;

  void set(std::shared_ptr<const Columns> c) {
    columns = std::move(c);
    values.resize(columns->all.size());
  }
  /// False if it is no row of these columns. Changes the message: bytes are put in place of their text.
  bool read(std::string_view payload) {
    const char *at = payload.data();
    const char *const end = at + payload.size();
    if (payload.size() < 2 || load<uint16_t>(at) != values.size()) return false;
    at += 2;
    for (size_t i = 0; i < values.size(); ++i) {
      if (end - at < 4) return false;
      const auto n = static_cast<int32_t>(load<uint32_t>(at));
      at += 4;
      if (n < 0) {
        values[i] = null;
        continue;
      }
      if (end - at < n) return false;
      const std::string_view s(at, static_cast<size_t>(n));
      const Column &c = columns->all[i];
      if (c.is_binary) {
        if (!from_binary(c.type, s, values[i])) return false;
      } else {
        values[i] = from_text(c.type, s);
      }
      at += n;
    }
    return at == end;
  }

private:
  static bool from_binary(uint32_t type, std::string_view s, Value &to) noexcept {
    const char *p = s.data();
    switch (type) {
    case kBool:
      if (s.size() != 1) return false;
      to = *p != 0;
      return true;
    case kInt2:
      if (s.size() != 2) return false;
      to = int64_t{static_cast<int16_t>(load<uint16_t>(p))};
      return true;
    case kInt4:
      if (s.size() != 4) return false;
      to = int64_t{static_cast<int32_t>(load<uint32_t>(p))};
      return true;
    case kOid:
      if (s.size() != 4) return false;
      to = int64_t{load<uint32_t>(p)};
      return true;
    case kInt8:
      if (s.size() != 8) return false;
      to = static_cast<int64_t>(load<uint64_t>(p));
      return true;
    case kFloat8:
      if (s.size() != 8) return false;
      to = std::bit_cast<double>(load<uint64_t>(p));
      return true;
    default: to = BufferView(reinterpret_cast<const uint8_t *>(p), s.size()); return true;
    }
  }
  static Value from_text(uint32_t type, std::string_view s) {
    switch (type) {
    case kBool: return s == "t";
    case kInt2:
    case kInt4:
    case kInt8:
    case kOid:
      if (int64_t v = 0; detail::to_int(s, v)) return v;
      break;
    case kFloat4:
    case kFloat8:
      if (double v = 0; detail::to_double(s, v)) return v;
      break;
    case kBytea: return bytes(s);
    default: break;
    }
    return s;
  }
  static uint8_t hex(char c) noexcept { return static_cast<uint8_t>((c <= '9' ? c - '0' : (c | 0x20) - 'a' + 10) & 15); }
  /// "\x0aff", or as before version 9: "a\\b\001".
  static BufferView bytes(std::string_view s) noexcept {
    char *const to = const_cast<char *>(s.data()); // NOLINT(cppcoreguidelines-pro-type-const-cast)
    size_t n = 0;
    if (s.starts_with("\\x")) {
      for (size_t i = 2; i + 1 < s.size(); i += 2) to[n++] = static_cast<char>(hex(s[i]) << 4U | hex(s[i + 1]));
    } else {
      for (size_t i = 0; i < s.size(); ++i) {
        char c = s[i];
        if (c == '\\' && i + 3 < s.size() && s[i + 1] != '\\') {
          c = static_cast<char>((s[i + 1] & 3) << 6U | (s[i + 2] & 7) << 3U | (s[i + 3] & 7));
          i += 3;
        } else if (c == '\\') {
          ++i;
        }
        to[n++] = c;
      }
    }
    return {reinterpret_cast<const uint8_t *>(to), n};
  }
};

} // namespace qbuem::db::pg
