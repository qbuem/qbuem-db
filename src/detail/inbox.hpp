#pragma once

/// Bytes that have come from a server, before they are taken apart.

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <memory>
#include <span>
#include <string_view>
#include <utility>

namespace qbuem::db::detail {

/// What is taken out of it are views, valid until `room()` is called.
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

  [[nodiscard]] std::string_view unread() const noexcept { return {data_.get() + begin_, end_ - begin_}; }
  /// What has been read already stays where it is, whatever else comes.
  void pin() noexcept { pinned_ = true; }
  void unpin() noexcept {
    pinned_ = false;
    kept_.reset();
  }

protected:
  static constexpr size_t kLeast = 4096;
  static constexpr size_t kFirst = size_t{16} * 1024;
  static constexpr size_t kMostAtOnce = size_t{256} * 1024;
  static constexpr size_t kMostKept = size_t{1024} * 1024;

  /// Give the memory back, if it is much and there is nothing in it.
  void shrink() noexcept {
    if (begin_ != end_ || size_ <= kMostKept) return;
    data_.reset();
    size_ = begin_ = end_ = wanted_ = 0;
    next_size_ = kFirst;
  }

  std::unique_ptr<char[]> data_; // NOLINT(modernize-avoid-c-arrays)
  size_t size_ = 0;
  size_t begin_ = 0;
  size_t end_ = 0;
  size_t wanted_ = 0; ///< The least there should be room for, from `begin_`.

private:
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

  std::unique_ptr<char[]> kept_; // NOLINT(modernize-avoid-c-arrays)
  size_t next_size_ = kFirst;
  bool pinned_ = false;
};

} // namespace qbuem::db::detail
