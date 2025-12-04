#pragma once

#include "block/manager.h"
#include "common/macros.h"
#include <cstring>
#include <mutex>
#include <vector>

namespace chfs {

template <typename Command> class LogEntry {
public:
  LogEntry() : term(0), command() {}
  LogEntry(int t, const Command &cmd) : term(t), command(cmd) {}

  int term;
  Command command;
};

/**
 * RaftLog uses a BlockManager to manage the data. For now, it keeps
 * everything in memory so other components can be implemented; persistence
 * will be added later.
 */
template <typename Command> class RaftLog {
public:
  explicit RaftLog(std::shared_ptr<BlockManager> bm);
  ~RaftLog();

  auto append(int term, const Command &command) -> int;
  auto last_log_index() const -> int;
  auto last_log_term() const -> int;
  auto size() const -> int;
  auto entry_at(int index, LogEntry<Command> &out) const -> bool;
  auto term_at(int index) const -> int;
  auto truncate_from(int index) -> void;
  auto get_entries(int start_index, int end_index) const
      -> std::vector<LogEntry<Command>>;

private:
  std::shared_ptr<BlockManager> bm_;
  mutable std::mutex mtx;
  std::vector<LogEntry<Command>> entries_;
};

// Implementations
template <typename Command>
RaftLog<Command>::RaftLog(std::shared_ptr<BlockManager> bm) : bm_(bm) {
  // reserve the first dummy entry so that real log indices start from 1
  entries_.emplace_back();
}

template <typename Command> RaftLog<Command>::~RaftLog() = default;

template <typename Command>
auto RaftLog<Command>::append(int term, const Command &command) -> int {
  std::lock_guard<std::mutex> lock(mtx);
  entries_.emplace_back(term, command);
  return static_cast<int>(entries_.size()) - 1;
}

template <typename Command>
auto RaftLog<Command>::last_log_index() const -> int {
  std::lock_guard<std::mutex> lock(mtx);
  return static_cast<int>(entries_.size()) - 1;
}

template <typename Command>
auto RaftLog<Command>::last_log_term() const -> int {
  std::lock_guard<std::mutex> lock(mtx);
  if (entries_.empty()) {
    return 0;
  }
  return entries_.back().term;
}

template <typename Command> auto RaftLog<Command>::size() const -> int {
  std::lock_guard<std::mutex> lock(mtx);
  return static_cast<int>(entries_.size());
}

template <typename Command>
auto RaftLog<Command>::entry_at(int index, LogEntry<Command> &out) const
    -> bool {
  std::lock_guard<std::mutex> lock(mtx);
  if (index < 0 || index >= static_cast<int>(entries_.size())) {
    return false;
  }
  out = entries_[index];
  return true;
}

template <typename Command>
auto RaftLog<Command>::term_at(int index) const -> int {
  std::lock_guard<std::mutex> lock(mtx);
  if (index < 0 || index >= static_cast<int>(entries_.size())) {
    return 0;
  }
  return entries_[index].term;
}

template <typename Command>
auto RaftLog<Command>::truncate_from(int index) -> void {
  std::lock_guard<std::mutex> lock(mtx);
  if (index < 0 || index >= static_cast<int>(entries_.size())) {
    return;
  }
  entries_.resize(index);
}

template <typename Command>
auto RaftLog<Command>::get_entries(int start_index, int end_index) const
    -> std::vector<LogEntry<Command>> {
  std::lock_guard<std::mutex> lock(mtx);
  std::vector<LogEntry<Command>> result;
  if (start_index < 0) {
    start_index = 0;
  }
  if (end_index >= static_cast<int>(entries_.size())) {
    end_index = static_cast<int>(entries_.size()) - 1;
  }
  if (start_index > end_index) {
    return result;
  }
  result.reserve(end_index - start_index + 1);
  for (int idx = start_index; idx <= end_index; ++idx) {
    result.push_back(entries_[idx]);
  }
  return result;
}

} /* namespace chfs */
