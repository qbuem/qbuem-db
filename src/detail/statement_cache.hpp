#pragma once

/// The prepared statements of a session.

#include <cstddef>
#include <iterator>
#include <list>
#include <memory>
#include <string_view>
#include <unordered_map>

namespace qbuem::db::detail {

/// `T` has `std::string sql`. Those used last are in front; one that somebody holds is not evicted.
template <typename T>
class StatementCache {
public:
  explicit StatementCache(size_t most) : most_(most) {}
  [[nodiscard]] bool is_on() const noexcept { return most_ != 0; }
  void clear() {
    by_text_.clear();
    order_.clear();
  }

  /// The statement, made if there is none. `on_evicted(T &)` is told which one has to go for it.
  template <typename F>
  std::shared_ptr<T> get(std::string_view sql, F on_evicted) {
    if (const auto it = by_text_.find(sql); it != by_text_.end()) {
      order_.splice(order_.begin(), order_, it->second);
      return *it->second;
    }
    auto p = std::make_shared<T>();
    p->sql = sql;
    if (order_.size() >= most_) evict(on_evicted);
    order_.push_front(p);
    try {
      by_text_.emplace(p->sql, order_.begin());
    } catch (...) {
      order_.pop_front();
      throw;
    }
    return p;
  }

private:
  template <typename F>
  void evict(F &on_evicted) {
    for (auto it = order_.end(); it != order_.begin();) {
      --it;
      if (it->use_count() != 1) continue; // an IStatement has it
      on_evicted(**it);
      by_text_.erase((*it)->sql);
      order_.erase(it);
      return;
    }
  }
  size_t most_;
  std::list<std::shared_ptr<T>> order_;
  std::unordered_map<std::string_view, typename std::list<std::shared_ptr<T>>::iterator> by_text_;
};

} // namespace qbuem::db::detail
