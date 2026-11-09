// Leader-epoch cache: the (epoch, start offset) pairs of a partition's log,
// i.e. "records from offset S onwards were written by the leader of epoch E".
// Used to find where a follower's log diverges from a new leader's log
// (Kafka KIP-101/KIP-279), instead of blindly truncating to the high watermark.
#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace elog {

class EpochCache {
 public:
  explicit EpochCache(std::string path);  // loads the checkpoint if present

  // Records from start_offset on belong to `epoch`. Ignored if epoch is not
  // newer than the latest; entries starting at or after start_offset are
  // dropped (they never received records).
  void assign(int32_t epoch, int64_t start_offset);

  int32_t latest_epoch() const { return entries_.empty() ? -1 : entries_.back().first; }

  // Largest epoch <= `epoch`, and the offset at which it ends (start of the
  // next epoch, or log_end for the latest). (-1, first start) if none.
  std::pair<int32_t, int64_t> end_offset_for(int32_t epoch, int64_t log_end) const;

  // Start offset of `epoch`, or -1.
  int64_t start_offset_of(int32_t epoch) const;

  // Drop entries starting at or after end_offset (log was truncated there).
  void truncate_from_end(int64_t end_offset);

  const std::vector<std::pair<int32_t, int64_t>>& entries() const { return entries_; }
  std::string to_string() const;

 private:
  void persist();

  std::string path_;
  std::vector<std::pair<int32_t, int64_t>> entries_;
};

}  // namespace elog
