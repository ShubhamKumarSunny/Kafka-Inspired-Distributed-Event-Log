// Append-only partition log made of segments.
//
// Directory layout (one directory per partition replica):
//   00000000000000000000.log    records, encoded as in record.h
//   00000000000000000000.index  sparse offset index: (u32 offset - base, u32 file position)
//   00000000000000052113.log    next segment, named after its first offset
//   leader-epoch-checkpoint     EpochCache
//   producer-snapshot           ProducerState as of some offset (written by flush)
//
// Recovery on open: sealed segments trust their index file (rebuilt if it is
// missing or inconsistent); the active segment is rescanned record by record,
// and a torn or corrupt tail (CRC mismatch) is truncated away. The producer
// state is then loaded from its snapshot and brought up to date by scanning
// the records after it (or the whole log if the snapshot is unusable).
//
// Not thread-safe: the owning Partition serialises access.
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "storage/epoch_cache.h"
#include "storage/producer_state.h"

namespace elog {

struct LogConfig {
  int64_t segment_bytes = 64ll << 20;
  int32_t index_interval_bytes = 4096;
  bool fsync_each_append = false;  // otherwise the owner calls flush() periodically
};

struct RecordInput {
  std::string_view key;
  std::string_view value;
  int64_t timestamp_ms = 0;
};

class Log {
 public:
  Log(std::string dir, LogConfig cfg);
  ~Log();
  Log(const Log&) = delete;
  Log& operator=(const Log&) = delete;

  int64_t start_offset() const;
  int64_t end_offset() const { return next_offset_; }  // "log end offset" (LEO)
  EpochCache& epochs() { return epochs_; }
  const EpochCache& epochs() const { return epochs_; }
  const ProducerState& producers() const { return producers_; }

  // Leader path: assigns consecutive offsets from end_offset(); returns the
  // first. With producer_id > 0, record i gets sequence base_sequence + i.
  int64_t append(const std::vector<RecordInput>& records, int32_t epoch, int64_t timestamp_ms,
                 int64_t producer_id = -1, int32_t base_sequence = -1);

  // Follower path: `bytes` holds encoded records whose offsets must start at
  // end_offset() and be consecutive. Validates CRCs. Updates the epoch cache.
  bool append_raw(std::string_view bytes, std::string* error);

  // Encoded records with offset in [offset, max_offset), roughly max_bytes
  // (always at least one record if any is available). Stops at a segment end.
  std::string read(int64_t offset, int64_t max_offset, size_t max_bytes) const;

  // Remove every record with offset >= `offset`.
  void truncate_to(int64_t offset);

  // fsyncs the active segment, then snapshots the producer state.
  void flush();
  int64_t size_bytes() const;
  size_t segment_count() const { return segments_.size(); }
  const std::string& dir() const { return dir_; }

 private:
  struct IndexEntry {
    uint32_t rel_offset;
    uint32_t position;
  };
  struct Segment {
    int64_t base = 0;
    int64_t end = 0;  // next offset after the last record in this segment
    int log_fd = -1;
    int idx_fd = -1;
    uint32_t size = 0;
    uint32_t bytes_since_index = 0;
    std::vector<IndexEntry> index;
  };

  std::string seg_path(int64_t base, const char* ext) const;
  std::string producer_snapshot_path() const;
  std::unique_ptr<Segment> open_segment(int64_t base, bool create);
  void load_sealed(Segment* s, int64_t next_base);
  void scan_and_repair(Segment* s);  // rebuilds index, truncates corrupt tail
  void rewrite_index(Segment* s);
  void roll(int64_t base);
  // Appends pre-encoded records; positions = byte offset of each record in buf.
  void write_active(const std::string& buf, const std::vector<std::pair<int64_t, uint32_t>>& positions);
  // File position of the record with `offset` in `s` (s->size if offset == s->end).
  uint32_t find_position(const Segment& s, int64_t offset) const;
  const Segment* segment_for(int64_t offset) const;
  void load_producer_state();
  // Applies every record in [from, end_offset()) to producers_.
  void scan_producers(int64_t from);

  std::string dir_;
  LogConfig cfg_;
  EpochCache epochs_;
  ProducerState producers_;
  ProducerState snapshot_;      // producers_ as of snapshot_offset_ (also on disk)
  int64_t snapshot_offset_ = -1;  // -1: no usable snapshot
  std::vector<std::unique_ptr<Segment>> segments_;
  int64_t next_offset_ = 0;
};

}  // namespace elog
