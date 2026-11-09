// Raft (leader election, log replication, snapshots + log compaction; no
// membership changes) used by the 3-node ownership service.
//
// Threads: one ticker (election timeouts), one per peer (RequestVote while
// candidate, AppendEntries / InstallSnapshot while leader), one applier (feeds
// committed entries to the state machine in log order, completes waiting
// proposals, takes snapshots and restores received ones).
//
// Pre-Vote: a node whose election timer fires first asks the others whether
// they would vote for it, without raising its term. They refuse while they
// still hear from a leader, so a node that rejoins (or is briefly cut off)
// cannot force a healthy leader to step down with a higher term.
//
// Snapshots: every snapshot_threshold applied entries the applier serialises
// the state machine (it is the only thread that changes it, so the state is
// exactly "after entry N") and the storage drops the log before N. A follower
// that needs dropped entries gets the snapshot instead.
#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "elog.grpc.pb.h"
#include "raft/raft_storage.h"

namespace elog {

struct RaftConfig {
  int32_t id = 1;
  std::map<int32_t, std::string> peers;  // every node, including this one
  std::string data_dir;
  int election_timeout_min_ms = 400;
  int election_timeout_max_ms = 800;
  int heartbeat_ms = 80;
  int rpc_timeout_ms = 300;
  int snapshot_rpc_timeout_ms = 3000;
  size_t max_entries_per_append = 256;
  int64_t snapshot_threshold = 1000;  // applied entries between snapshots; 0 = never
  int64_t snapshot_keep = 100;        // entries kept behind a snapshot for lagging followers
};

class RaftNode {
 public:
  // Called once per committed entry, in index order, on every node.
  // Returns the result handed back to propose() on the leader.
  using ApplyFn = std::function<std::string(int64_t index, const std::string& data)>;
  // Serialises / replaces the whole state machine (both optional: without
  // them the log is never compacted).
  using SnapshotFn = std::function<std::string()>;
  using RestoreFn = std::function<void(const std::string& data)>;

  enum class Role { kFollower, kPreCandidate, kCandidate, kLeader };
  enum class ProposeStatus { kOk, kNotLeader, kTimeout };

  RaftNode(RaftConfig cfg, ApplyFn apply, SnapshotFn snapshot = nullptr, RestoreFn restore = nullptr);
  ~RaftNode();

  void start();
  void stop();

  // Appends `data` (if leader) and blocks until it is committed and applied.
  ProposeStatus propose(const std::string& data, int timeout_ms, std::string* result);

  // Leader whose state machine has applied everything up to its own term's
  // first entry - only then is its view of the state up to date.
  bool is_ready_leader() const;
  // (ready leader?, term) read atomically - the controller resets its soft
  // state whenever the term of its leadership changes.
  std::pair<bool, int64_t> leadership() const;
  int32_t leader_id() const;
  std::string leader_address() const;  // "" if unknown
  void fill_status(pb::StatusResponse* out) const;

  grpc::Service* service() { return service_.get(); }

  // RPC handlers (public for tests).
  void handle_vote(const pb::VoteRequest& req, pb::VoteResponse* resp);
  void handle_append(const pb::AppendRequest& req, pb::AppendResponse* resp);
  void handle_snapshot(const pb::SnapshotRequest& req, pb::SnapshotResponse* resp);

 private:
  struct Waiter {
    int64_t term = 0;
    bool done = false;
    bool ok = false;
    std::string result;
  };

  void ticker_loop();
  void peer_loop(int32_t peer);
  void apply_loop();
  void send_snapshot(int32_t peer, pb::Raft::Stub* stub, std::unique_lock<std::mutex>& lk);
  void maybe_snapshot(std::unique_lock<std::mutex>& lk);

  // All below require mu_ held.
  void become_follower(int64_t term);
  void become_leader();
  void start_pre_vote();
  void start_election();
  void advance_commit();
  void reset_election_deadline();
  void fail_waiters();
  size_t majority() const { return cfg_.peers.size() / 2 + 1; }

  RaftConfig cfg_;
  ApplyFn apply_;
  SnapshotFn snapshot_;
  RestoreFn restore_;
  std::unique_ptr<grpc::Service> service_;

  mutable std::mutex mu_;
  std::condition_variable cv_;        // wakes peer threads + applier
  std::condition_variable apply_cv_;  // wakes proposers
  RaftStorage storage_;
  int64_t current_term_ = 0;
  int32_t voted_for_ = -1;
  Role role_ = Role::kFollower;
  int32_t leader_id_ = -1;
  int64_t commit_index_ = 0;
  int64_t last_applied_ = 0;
  int64_t leader_first_index_ = 0;  // index of the no-op appended on election
  int64_t election_deadline_ = 0;
  std::set<int32_t> votes_, pre_votes_;
  int64_t pre_vote_round_ = 0;
  std::map<int32_t, int64_t> pre_vote_sent_round_;
  int64_t last_leader_contact_ = 0;  // mono ms of the last valid AppendEntries / InstallSnapshot
  std::map<int32_t, int64_t> next_index_, match_index_, vote_sent_term_, retry_after_, next_heartbeat_;
  std::map<int64_t, Waiter*> waiters_;
  std::mt19937 rng_;
  bool stopping_ = false;

  std::vector<std::thread> threads_;
};

}  // namespace elog
