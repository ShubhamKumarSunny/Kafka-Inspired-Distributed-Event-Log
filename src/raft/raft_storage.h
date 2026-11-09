// Durable Raft state: currentTerm + votedFor (atomically rewritten file) and
// the log (append-only file of CRC-framed LogEntry protobufs, fsynced before
// any RPC reply that depends on it).
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "elog.pb.h"

namespace elog {

class RaftStorage {
 public:
  explicit RaftStorage(std::string dir);
  ~RaftStorage();

  int64_t term() const { return term_; }
  int32_t voted_for() const { return voted_for_; }
  void save_meta(int64_t term, int32_t voted_for);

  // Entry i (1-based Raft index) is entries()[i - 1].
  const std::vector<pb::LogEntry>& entries() const { return entries_; }
  int64_t last_index() const { return int64_t(entries_.size()); }
  int64_t term_at(int64_t index) const {
    return (index <= 0 || index > last_index()) ? 0 : entries_[size_t(index - 1)].term();
  }
  void append(const std::vector<pb::LogEntry>& entries);  // durable on return
  void truncate_from(int64_t index);                      // drop entries >= index

 private:
  std::string dir_;
  int64_t term_ = 0;
  int32_t voted_for_ = -1;
  int fd_ = -1;
  std::vector<pb::LogEntry> entries_;
  std::vector<uint64_t> positions_;  // file offset of each entry
  uint64_t file_size_ = 0;
};

}  // namespace elog
