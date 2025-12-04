#pragma once

#include "block/manager.h"
#include "common/config.h"
#include "common/macros.h"
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <memory>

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

  // metadata accessors
  auto current_term() const -> int;
  auto voted_for() const -> int;
  auto set_current_term(int term) -> void;
  auto set_voted_for(int candidate) -> void;

private:
  auto storage_block_count() const -> usize;
  auto load_locked() -> bool;
  auto persist_locked() -> void;

private:
  struct PersistHeader {
    u32 magic;
    u32 version;
    i32 term;
    i32 voted_for;
    i32 entry_count;
    i32 bytes_used;
  };

  struct PersistEntryHeader {
    i32 term;
    i32 payload_sz;
  };

  static constexpr u32 kMagic = 0x52414654U; // 'RAFT'
  static constexpr u32 kVersion = 1U;
  static constexpr usize kMaxStorageBytes = 64U * 1024U;

  std::shared_ptr<BlockManager> bm_;
  mutable std::mutex mtx;
  std::vector<LogEntry<Command>> entries_;
  int current_term_;
  int voted_for_;
};

// Implementations
template <typename Command>
RaftLog<Command>::RaftLog(std::shared_ptr<BlockManager> bm)
    : bm_(std::move(bm)), current_term_(0), voted_for_(-1) {
  entries_.emplace_back();
  std::lock_guard<std::mutex> lock(mtx);
  if (!load_locked()) {
    persist_locked();
  }
}

template <typename Command> RaftLog<Command>::~RaftLog() = default;

template <typename Command>
auto RaftLog<Command>::append(int term, const Command &command) -> int {
  std::lock_guard<std::mutex> lock(mtx);
  entries_.emplace_back(term, command);
  persist_locked();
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
  if (entries_.empty()) {
    entries_.emplace_back();
  }
  persist_locked();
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

template <typename Command> auto RaftLog<Command>::current_term() const -> int {
  std::lock_guard<std::mutex> lock(mtx);
  return current_term_;
}

template <typename Command> auto RaftLog<Command>::voted_for() const -> int {
  std::lock_guard<std::mutex> lock(mtx);
  return voted_for_;
}

template <typename Command>
auto RaftLog<Command>::set_current_term(int term) -> void {
  std::lock_guard<std::mutex> lock(mtx);
  if (current_term_ == term) {
    return;
  }
  current_term_ = term;
  persist_locked();
}

template <typename Command>
auto RaftLog<Command>::set_voted_for(int candidate) -> void {
  std::lock_guard<std::mutex> lock(mtx);
  if (voted_for_ == candidate) {
    return;
  }
  voted_for_ = candidate;
  persist_locked();
}

template <typename Command>
auto RaftLog<Command>::storage_block_count() const -> usize {
  const usize block_sz = bm_->block_size();
  const usize blocks_needed = (kMaxStorageBytes + block_sz - 1) / block_sz;
  return std::min(blocks_needed, bm_->total_blocks());
}

template <typename Command> auto RaftLog<Command>::load_locked() -> bool {
  const usize block_sz = bm_->block_size();
  const usize blocks = storage_block_count();
  if (blocks == 0) {
    return false;
  }

  std::vector<u8> buffer(blocks * block_sz, 0);
  std::vector<u8> block(block_sz, 0);
  for (usize id = 0; id < blocks; ++id) {
    if (bm_->read_block(id, block.data()).is_err()) {
      return false;
    }
    std::memcpy(buffer.data() + id * block_sz, block.data(), block_sz);
  }

  PersistHeader header;
  std::memcpy(&header, buffer.data(), sizeof(PersistHeader));
  if (header.magic != kMagic || header.version != kVersion) {
    return false;
  }

  const size_t bytes_used = std::min(
      static_cast<size_t>(std::max(header.bytes_used, 0)), buffer.size());
  if (bytes_used < sizeof(PersistHeader)) {
    return false;
  }

  current_term_ = header.term;
  voted_for_ = header.voted_for;

  entries_.clear();
  entries_.emplace_back();

  size_t offset = sizeof(PersistHeader);
  const int total_entries = std::max(header.entry_count, 0);
  for (int i = 0; i < total_entries; ++i) {
    if (offset + sizeof(PersistEntryHeader) > bytes_used) {
      break;
    }
    PersistEntryHeader entry_header;
    std::memcpy(&entry_header, buffer.data() + offset,
                sizeof(PersistEntryHeader));
    offset += sizeof(PersistEntryHeader);
    if (entry_header.payload_sz < 0 ||
        offset + static_cast<size_t>(entry_header.payload_sz) > bytes_used) {
      break;
    }

    std::vector<u8> payload(static_cast<size_t>(entry_header.payload_sz));
    if (entry_header.payload_sz > 0) {
      std::memcpy(payload.data(), buffer.data() + offset,
                  static_cast<size_t>(entry_header.payload_sz));
    }
    Command cmd;
    cmd.deserialize(payload, entry_header.payload_sz);
    entries_.emplace_back(entry_header.term, cmd);
    offset += static_cast<size_t>(entry_header.payload_sz);
  }

  return true;
}

template <typename Command> auto RaftLog<Command>::persist_locked() -> void {
  const usize block_sz = bm_->block_size();
  const usize blocks = storage_block_count();
  CHFS_ASSERT(blocks > 0, "No space reserved for raft log");

  std::vector<u8> buffer(blocks * block_sz, 0);
  size_t offset = sizeof(PersistHeader);
  int persisted_entries = 0;

  for (int idx = 1; idx < static_cast<int>(entries_.size()); ++idx) {
    auto data = entries_[idx].command.serialize(
        static_cast<int>(entries_[idx].command.size()));
    const int payload_sz = static_cast<int>(data.size());
    if (offset + sizeof(PersistEntryHeader) + payload_sz > buffer.size()) {
      break;
    }

    PersistEntryHeader entry_header{entries_[idx].term, payload_sz};
    std::memcpy(buffer.data() + offset, &entry_header,
                sizeof(PersistEntryHeader));
    offset += sizeof(PersistEntryHeader);
    if (payload_sz > 0) {
      std::memcpy(buffer.data() + offset, data.data(), payload_sz);
      offset += payload_sz;
    }
    persisted_entries += 1;
  }

  PersistHeader header{};
  header.magic = kMagic;
  header.version = kVersion;
  header.term = current_term_;
  header.voted_for = voted_for_;
  header.entry_count = persisted_entries;
  header.bytes_used = static_cast<i32>(std::min(offset, buffer.size()));
  std::memcpy(buffer.data(), &header, sizeof(PersistHeader));

  for (usize id = 0; id < blocks; ++id) {
    auto res = bm_->write_block(id, buffer.data() + id * block_sz);
    CHFS_ASSERT(res.is_ok(), "Failed to persist raft log block");
  }
  auto flush_res = bm_->flush();
  CHFS_ASSERT(flush_res.is_ok(), "Failed to flush raft log");
}

} /* namespace chfs */
