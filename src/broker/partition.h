// One replica of one partition on a broker, plus its replication state.
//
// Leader:   appends produced records, serves follower fetches (tracking each
//           follower's log end offset), advances the high watermark (HW) to the
//           minimum log end offset over the ISR, serves consumers only below
//           the HW, and asks the controller to shrink/expand the ISR.
// Follower: a fetcher thread pulls from the leader; the leader detects a
//           diverged tail via the leader-epoch cache and tells the follower
//           where to truncate.
//
// Every request carries the sender's leader epoch; a mismatch is rejected,
// so a deposed leader can neither commit nor be replicated from.
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include "elog.pb.h"
#include "storage/log.h"

namespace elog {

class Partition {
 public:
  enum class Role { kNone, kLeader, kFollower };

  Partition(std::string topic, int32_t id, const std::string& dir, LogConfig cfg, int32_t self,
            const std::atomic<int64_t>* lease_until);

  const std::string& topic() const { return topic_; }
  int32_t id() const { return id_; }

  // Applies controller metadata (heartbeat or AlterIsr response). Stale
  // states (older epoch, or same epoch and not newer version) are ignored.
  void apply_state(const pb::PartitionState& ps);

  void produce(const pb::ProduceRequest& req, pb::ProduceResponse* resp);
  void fetch(const pb::FetchRequest& req, pb::FetchResponse* resp);
  void replica_fetch(const pb::ReplicaFetchRequest& req, pb::ReplicaFetchResponse* resp);
  void list_offsets(pb::ListOffsetsResponse* resp);
  void describe(pb::PartitionLogInfo* out);

  // ---- follower side (fetcher thread)
  struct FetchTarget {
    bool valid = false;
    int32_t leader = -1;
    int32_t epoch = -1;
    int64_t fetch_offset = 0;
    int32_t last_epoch = -1;
    int64_t hw = 0;
  };
  FetchTarget wait_fetch_target(int wait_ms);
  void apply_fetch_response(int32_t epoch, const pb::ReplicaFetchResponse& resp);

  // ---- leader side (ISR thread)
  bool isr_change_needed(int64_t now, int replica_lag_ms, int32_t broker_id, int64_t broker_epoch,
                         pb::AlterIsrRequest* req);
  void isr_change_done(bool rpc_ok, const pb::AlterIsrResponse& resp);

  void flush_and_checkpoint();
  void wake_all();

 private:
  struct FollowerState {
    int64_t leo = -1;  // unknown until it fetches in the current epoch
    int64_t caught_up_ms = 0;
    int64_t last_fetch_ms = 0;
    int64_t leo_at_last_fetch = 0;  // leader LEO when the previous fetch was answered
  };

  bool fenced() const;
  void apply_state_locked(const pb::PartitionState& ps);
  void maybe_advance_hw_locked();
  template <class Resp>
  bool check_leader_locked(int32_t req_epoch, Resp* resp);

  const std::string topic_;
  const int32_t id_;
  const int32_t self_;
  const std::atomic<int64_t>* lease_until_;
  const std::string hw_path_;

  std::mutex mu_;
  std::condition_variable cv_;  // appends, HW changes, role changes
  Log log_;
  int64_t hw_ = 0;
  int64_t hw_checkpointed_ = -1;
  Role role_ = Role::kNone;
  int32_t leader_ = -1;
  int32_t epoch_ = -1;
  int32_t version_ = -1;
  int32_t min_isr_ = 1;
  std::vector<int32_t> replicas_;
  std::vector<int32_t> isr_;
  std::map<int32_t, FollowerState> followers_;
  bool isr_inflight_ = false;
  std::set<int32_t> pending_add_;  // counted in the HW until the controller answers
  int32_t pending_version_ = -1;
  int64_t duplicates_ = 0;  // retried batches answered from the log instead of re-appended
};

}  // namespace elog
