#pragma once

/**
 * @file qbuem/db/resp_parser.hpp
 * @brief What a Redis server answers (RESP2), read as it arrives.
 *
 * Every byte is looked at once, however small the pieces are in which it comes. The server is not
 * trusted: lengths, numbers, nesting and line ends are checked, and memory is taken for what has
 * arrived, not for what is announced.
 */

#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace qbuem::redis {

/** @brief Any answer. The typed commands of `RedisClient` make something better of it. */
class RedisValue {
public:
  enum class Type : uint8_t { Null, Integer, String, Array, Error };
  using Array = std::vector<RedisValue>;

  RedisValue() = default;
  explicit RedisValue(int64_t i) : v_(i) {}
  explicit RedisValue(std::string s) : v_(std::move(s)) {}
  explicit RedisValue(Array a) : v_(std::move(a)) {}
  static RedisValue error(std::string text) {
    RedisValue r;
    r.v_ = Failure{std::move(text)};
    return r;
  }

  [[nodiscard]] Type type() const noexcept { return static_cast<Type>(v_.index()); }
  [[nodiscard]] bool is_null() const noexcept { return type() == Type::Null; }
  [[nodiscard]] bool is_error() const noexcept { return type() == Type::Error; }
  [[nodiscard]] bool is_ok() const noexcept { return type() == Type::String && as_string() == "OK"; }

  /** @brief A string, or the text of an error. Empty if it is something else. */
  [[nodiscard]] std::string_view as_string() const noexcept {
    if (const auto *s = std::get_if<std::string>(&v_)) return *s;
    if (const auto *e = std::get_if<Failure>(&v_)) return e->text;
    return {};
  }
  /** @brief An integer, or 0. */
  [[nodiscard]] int64_t as_int() const noexcept {
    const auto *i = std::get_if<int64_t>(&v_);
    return i != nullptr ? *i : 0;
  }
  /** @brief The elements of an array, or none. */
  [[nodiscard]] std::span<const RedisValue> as_array() const noexcept {
    const auto *a = std::get_if<Array>(&v_);
    return a != nullptr ? std::span<const RedisValue>(*a) : std::span<const RedisValue>{};
  }

  /** @brief The string or the text of an error, taken out. */
  [[nodiscard]] std::string take_string() {
    if (auto *s = std::get_if<std::string>(&v_)) return std::move(*s);
    if (auto *e = std::get_if<Failure>(&v_)) return std::move(e->text);
    return {};
  }
  [[nodiscard]] Array take_array() {
    auto *a = std::get_if<Array>(&v_);
    return a != nullptr ? std::move(*a) : Array{};
  }

private:
  friend class RespParser;
  struct Failure {
    std::string text;
  };
  std::variant<std::monostate, int64_t, std::string, Array, Failure> v_; ///< In the order of Type.
};

/** @brief Takes in bytes, gives out answers. */
class RespParser {
public:
  static constexpr int64_t kMaxString = int64_t{512} * 1024 * 1024;
  static constexpr int64_t kMaxElements = int64_t{16} * 1024 * 1024;
  static constexpr size_t kMaxDepth = 32;
  static constexpr size_t kMaxLine = size_t{64} * 1024;

  enum class Got : uint8_t {
    Nothing, ///< All of `data` is used up and the answer is not complete.
    Answer,  ///< `take()` it. The rest of `data` belongs to the next ones.
    Garbage  ///< This is not RESP. Nothing that follows can be relied on.
  };

  /** @brief Go on with `data`, from which it takes what it has used. */
  [[nodiscard]] Got parse(std::string_view &data) {
    while (true) {
      if (text_ != nullptr) {
        if (!read_text(data)) return is_garbage_ ? Got::Garbage : Got::Nothing;
      } else if (!take_short(data)) {
        std::string_view line;
        if (!read_line(data, line)) return is_garbage_ ? Got::Garbage : Got::Nothing;
        const bool complete = read_head(line);
        line_.clear();
        if (is_garbage_) return Got::Garbage;
        if (!complete) continue;
      }
      while (!open_.empty() && open_.back().missing == 0) open_.pop_back();
      if (open_.empty()) return Got::Answer;
    }
  }

  /** @brief The answer that `parse()` has found. */
  [[nodiscard]] RedisValue take() { return std::exchange(root_, RedisValue{}); }

  /**
   * @brief Where the next bytes can go directly, if a long string is being read: else empty.
   *
   * Tell with `received()` how many there were.
   */
  [[nodiscard]] std::span<char> room() {
    if (text_ == nullptr || filled_ + kDirect > size_) return {};
    if (filled_ == text_->size()) grow();
    return {text_->data() + filled_, text_->size() - filled_};
  }
  void received(size_t n) noexcept { filled_ += n; }

private:
  static constexpr size_t kDirect = size_t{16} * 1024;
  static constexpr size_t kFirst = size_t{64} * 1024;
  struct Open {
    RedisValue::Array *array; ///< Does not move before it is complete: only the last element of its parent grows.
    int64_t missing;
  };

  bool garbage() noexcept {
    is_garbage_ = true;
    return false;
  }

  /// Most of what comes: a string of less than 1000 bytes that is there as a whole.
  bool take_short(std::string_view &data) {
    if (data.size() < 6 || data.front() != '$' || !line_.empty()) return false;
    size_t n = 0;
    size_t at = 1;
    for (; at < 4; ++at) {
      const auto digit = static_cast<unsigned char>(data[at] - '0');
      if (digit > 9) break;
      n = n * 10 + digit;
    }
    if (at == 1 || data[at] != '\r' || data[at + 1] != '\n') return false;
    at += 2;
    if (data.size() < at + n + 2 || data[at + n] != '\r' || data[at + n + 1] != '\n') return false;
    next().v_.emplace<std::string>(data.data() + at, n);
    data.remove_prefix(at + n + 2);
    return true;
  }

  /// A line without its end. Usually all of it is in `data`.
  bool read_line(std::string_view &data, std::string_view &line) {
    if (data.empty()) return false;
    const auto *end = static_cast<const char *>(std::memchr(data.data(), '\n', data.size()));
    const size_t n = end != nullptr ? static_cast<size_t>(end - data.data()) + 1 : data.size();
    if (line_.size() + n > kMaxLine) return garbage();
    line = data.substr(0, n);
    data.remove_prefix(n);
    if (!line_.empty() || end == nullptr) {
      line_.append(line);
      line = line_;
    }
    if (end == nullptr) return false;
    if (line.size() < 3 || line[line.size() - 2] != '\r') return garbage();
    line.remove_suffix(2);
    return true;
  }

  /// True if that was a complete value.
  bool read_head(std::string_view line) {
    const char kind = line.front();
    line.remove_prefix(1);
    RedisValue &to = next();
    if (kind == '+') {
      to.v_.emplace<std::string>(line);
      return true;
    }
    if (kind == '-') {
      to.v_ = RedisValue::Failure{std::string(line)};
      return true;
    }
    int64_t n = 0;
    const auto r = std::from_chars(line.data(), line.data() + line.size(), n);
    if (r.ec != std::errc{} || r.ptr != line.data() + line.size()) return garbage();
    switch (kind) {
    case ':': to.v_ = n; return true;
    case '$':
      if (n == -1) return true;
      if (n < 0 || n > kMaxString) return garbage();
      text_ = &to.v_.emplace<std::string>();
      size_ = static_cast<size_t>(n);
      filled_ = 0;
      return false;
    case '*':
      if (n == -1) return true;
      if (n < 0 || n > kMaxElements || open_.size() >= kMaxDepth) return garbage();
      to.v_.emplace<RedisValue::Array>().reserve(static_cast<size_t>(std::min<int64_t>(n, 1024)));
      if (n != 0) open_.push_back({std::get_if<RedisValue::Array>(&to.v_), n});
      return n == 0;
    default: return garbage();
    }
  }
  RedisValue &next() {
    if (open_.empty()) return root_;
    --open_.back().missing;
    return open_.back().array->emplace_back();
  }

  /// The string and the line end after it. True if both are there.
  bool read_text(std::string_view &data) {
    if (filled_ == 0 && data.size() >= size_ + 2) {
      text_->assign(data.data(), size_);
      filled_ = size_;
      data.remove_prefix(size_);
    }
    while (filled_ < size_) {
      if (data.empty()) return false;
      if (filled_ == text_->size()) grow();
      const size_t n = std::min(data.size(), text_->size() - filled_);
      std::memcpy(text_->data() + filled_, data.data(), n);
      filled_ += n;
      data.remove_prefix(n);
    }
    for (; filled_ < size_ + 2; ++filled_) {
      if (data.empty()) return false;
      if (data.front() != (filled_ == size_ ? '\r' : '\n')) return garbage();
      data.remove_prefix(1);
    }
    text_ = nullptr;
    return true;
  }
  /// Twice as much as has come so far.
  void grow() { text_->resize(std::min(size_, std::max(kFirst, filled_ * 2))); }

  RedisValue root_;
  std::vector<Open> open_; ///< The arrays around the next value.
  std::string line_;       ///< The beginning of a line that came in parts.
  std::string *text_ = nullptr;
  size_t size_ = 0; ///< Of the string being read.
  size_t filled_ = 0;
  bool is_garbage_ = false;
};

} // namespace qbuem::redis

/// The namespace of versions before 3.
namespace qbuem_routine {
namespace redis = qbuem::redis;
} // namespace qbuem_routine
