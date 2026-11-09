// Durable Raft state:
//   raft-meta      currentTerm + votedFor (atomically rewritten)
//   raft-log       CRC-framed LogEntry protobufs, fsynced before any RPC reply
//                  that depends on them
//   raft-snapshot  state machine snapshot at some applied index (atomically
//                  rewritten), so the log only needs the entries after it
//
// The log holds entries [first_index(), last_index()]; entries up to
// snapshot_index() are summarised by the snapshot (first_index() <=
// snapshot_index() + 1, so a few already-snapshotted entries may remain).
//
// Compaction writes the snapshot first and only then rewrites the log, so a
// crash in between leaves extra log entries, never missing ones.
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

  int64_t first_index() const { return first_index_; }
  int64_t last_index() const { return first_index_ + int64_t(entries_.size()) - 1; }
  bool has_entry(int64_t index) const { return index >= first_index_ && index <= last_index(); }
  const pb::LogEntry& entry(int64_t index) const { return entries_[size_t(index - first_index_)]; }
  // 0 for index 0 and beyond the end; the snapshot's term at its index;
  // -1 for compacted entries (unknown).
  int64_t term_at(int64_t index) const;

  int64_t snapshot_index() const { return snap_index_; }
  int64_t snapshot_term() const { return snap_term_; }
  const std::string& snapshot_data() const { return snap_data_; }

  void append(const std::vector<pb::LogEntry>& entries);  // assigns indexes; durable on return
  void truncate_from(int64_t index);                      // drop entries >= index

  // Saves a snapshot taken at applied entry `index` and drops log entries
  // below index - keep + 1 (a few are kept for slightly lagging followers).
  void compact(int64_t index, int64_t term, std::string data, int64_t keep);
  // Snapshot received from the leader. Keeps the log after `index` if the log
  // has that entry with the same term (Raft figure 13, step 6), else discards it.
  void install_snapshot(int64_t index, int64_t term, std::string data);

 private:
  void save_snapshot(int64_t index, int64_t term, std::string data);
  void open_log();
  void rewrite_log();  // replaces raft-log with entries_ (tmp file + rename)

  std::string dir_;
  int64_t term_ = 0;
  int32_t voted_for_ = -1;
  int fd_ = -1;
  int64_t first_index_ = 1;
  std::vector<pb::LogEntry> entries_;
  std::vector<uint64_t> positions_;  // file offset of each entry
  uint64_t file_size_ = 0;
  int64_t snap_index_ = 0, snap_term_ = 0;
  std::string snap_data_;
};

}  // namespace elog
