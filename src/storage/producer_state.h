// Per-partition deduplication state for idempotent producers, derived
// entirely from the log: for each producer id, the sequence numbers and
// offsets of its newest contiguous run of records.
//
// A producer numbers its records per partition (0, 1, 2, ...) and keeps one
// batch in flight, retrying only that batch. A retry whose sequence numbers
// are already in the log is a duplicate: the broker answers with the offsets
// of the original instead of appending again. Because the state is rebuilt
// from the records themselves, a follower that becomes leader recognises
// retries of batches it replicated from the old leader.
//
// "Contiguous run": consecutive sequence numbers at consecutive offsets. A
// batch is appended atomically, so the batch a producer retries always lies
// inside its newest run, and its original offsets can be computed from it.
//
// One subtlety: replication is byte-limited, so a follower can hold only the
// first records of a batch when the leader dies. A retry of that batch on the
// new leader is then partly present (kPartial): the leader appends only the
// missing records, so each record still ends up in the log exactly once.
#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

namespace elog {

class ProducerState {
 public:
  struct Run {
    int32_t first_seq = 0, last_seq = 0;
    int64_t first_offset = 0, last_offset = 0;
  };

  enum class Verdict {
    kNew,         // append it (gaps are allowed: they follow batches the producer gave up on)
    kDuplicate,   // already in the log; *dup_base = offset of its first record, or -1 if
                  // it is older than the producer's newest run
    kPartial,     // its first *dup_count records are in the log from *dup_base on; append the rest
    kOutOfOrder,  // overlaps records older than the newest run: not a retry of a batch we hold
  };

  // Records a record of the log, in offset order.
  void apply(int64_t producer_id, int32_t sequence, int64_t offset);
  Verdict check(int64_t producer_id, int32_t base_sequence, int32_t count, int64_t* dup_base,
                int32_t* dup_count) const;

  size_t size() const { return runs_.size(); }
  void clear() { runs_.clear(); }
  bool operator==(const ProducerState& o) const;

  // Text snapshot covering every record below `upto`.
  std::string encode(int64_t upto) const;
  static bool decode(const std::string& text, int64_t* upto, ProducerState* out);

 private:
  std::unordered_map<int64_t, Run> runs_;
};

}  // namespace elog
