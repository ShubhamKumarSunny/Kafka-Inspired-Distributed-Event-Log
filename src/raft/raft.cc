#include "raft/raft.h"

#include <algorithm>
#include <chrono>

#include "common/grpc_util.h"
#include "common/util.h"

namespace elog {
namespace {

const char* role_name(RaftNode::Role r) {
  switch (r) {
    case RaftNode::Role::kFollower: return "follower";
    case RaftNode::Role::kPreCandidate: return "pre-candidate";
    case RaftNode::Role::kCandidate: return "candidate";
    case RaftNode::Role::kLeader: return "leader";
  }
  return "?";
}

class RaftService final : public pb::Raft::Service {
 public:
  explicit RaftService(RaftNode* node) : node_(node) {}
  grpc::Status RequestVote(grpc::ServerContext*, const pb::VoteRequest* req,
                           pb::VoteResponse* resp) override {
    node_->handle_vote(*req, resp);
    return grpc::Status::OK;
  }
  grpc::Status AppendEntries(grpc::ServerContext*, const pb::AppendRequest* req,
                             pb::AppendResponse* resp) override {
    node_->handle_append(*req, resp);
    return grpc::Status::OK;
  }
  grpc::Status InstallSnapshot(grpc::ServerContext*, const pb::SnapshotRequest* req,
                               pb::SnapshotResponse* resp) override {
    node_->handle_snapshot(*req, resp);
    return grpc::Status::OK;
  }

 private:
  RaftNode* node_;
};

}  // namespace

RaftNode::RaftNode(RaftConfig cfg, ApplyFn apply, SnapshotFn snapshot, RestoreFn restore)
    : cfg_(std::move(cfg)),
      apply_(std::move(apply)),
      snapshot_(std::move(snapshot)),
      restore_(std::move(restore)),
      service_(std::make_unique<RaftService>(this)),
      storage_(cfg_.data_dir),
      rng_(std::random_device{}() ^ uint32_t(cfg_.id * 7919)) {
  current_term_ = storage_.term();
  voted_for_ = storage_.voted_for();
  if (storage_.snapshot_index() > 0) {
    // Everything in the snapshot is committed; replay starts after it.
    if (restore_) restore_(storage_.snapshot_data());
    commit_index_ = last_applied_ = storage_.snapshot_index();
  }
  reset_election_deadline();
  ELOG(INFO) << "raft node " << cfg_.id << " starting: term=" << current_term_ << " snapshot@"
             << storage_.snapshot_index() << " log=[" << storage_.first_index() << ".."
             << storage_.last_index() << "]";
}

RaftNode::~RaftNode() { stop(); }

void RaftNode::start() {
  threads_.emplace_back([this] { ticker_loop(); });
  threads_.emplace_back([this] { apply_loop(); });
  for (const auto& p : cfg_.peers) {
    if (p.first != cfg_.id) threads_.emplace_back([this, id = p.first] { peer_loop(id); });
  }
}

void RaftNode::stop() {
  {
    std::lock_guard<std::mutex> g(mu_);
    if (stopping_) return;
    stopping_ = true;
    fail_waiters();
  }
  cv_.notify_all();
  apply_cv_.notify_all();
  for (auto& t : threads_) t.join();
  threads_.clear();
}

void RaftNode::reset_election_deadline() {
  std::uniform_int_distribution<int> d(cfg_.election_timeout_min_ms, cfg_.election_timeout_max_ms);
  election_deadline_ = mono_ms() + d(rng_);
}

bool RaftNode::is_ready_leader() const {
  std::lock_guard<std::mutex> g(mu_);
  return role_ == Role::kLeader && last_applied_ >= leader_first_index_;
}

std::pair<bool, int64_t> RaftNode::leadership() const {
  std::lock_guard<std::mutex> g(mu_);
  return {role_ == Role::kLeader && last_applied_ >= leader_first_index_, current_term_};
}

int32_t RaftNode::leader_id() const {
  std::lock_guard<std::mutex> g(mu_);
  return leader_id_;
}

std::string RaftNode::leader_address() const {
  std::lock_guard<std::mutex> g(mu_);
  auto it = cfg_.peers.find(leader_id_);
  return it == cfg_.peers.end() ? "" : it->second;
}

void RaftNode::fill_status(pb::StatusResponse* out) const {
  std::lock_guard<std::mutex> g(mu_);
  out->set_node_id(cfg_.id);
  out->set_role(role_name(role_));
  out->set_term(current_term_);
  out->set_leader_id(leader_id_);
  auto it = cfg_.peers.find(leader_id_);
  out->set_leader_address(it == cfg_.peers.end() ? "" : it->second);
  out->set_commit_index(commit_index_);
  out->set_last_applied(last_applied_);
  out->set_last_log_index(storage_.last_index());
  out->set_snapshot_index(storage_.snapshot_index());
  out->set_first_log_index(storage_.first_index());
}

// ------------------------------------------------------------ role changes

void RaftNode::become_follower(int64_t term) {
  if (term > current_term_) {
    current_term_ = term;
    voted_for_ = -1;
    storage_.save_meta(current_term_, voted_for_);
  }
  if (role_ != Role::kFollower) {
    if (role_ == Role::kLeader) {
      ELOG(INFO) << "stepping down as leader, term " << current_term_;
      fail_waiters();
    }
    role_ = Role::kFollower;
    reset_election_deadline();
  }
  cv_.notify_all();
}

void RaftNode::start_pre_vote() {
  role_ = Role::kPreCandidate;
  leader_id_ = -1;
  pre_votes_ = {cfg_.id};
  pre_vote_round_++;
  reset_election_deadline();
  if (pre_votes_.size() >= majority()) start_election();
  cv_.notify_all();
}

void RaftNode::start_election() {
  current_term_++;
  role_ = Role::kCandidate;
  voted_for_ = cfg_.id;
  leader_id_ = -1;
  storage_.save_meta(current_term_, voted_for_);
  votes_ = {cfg_.id};
  reset_election_deadline();
  ELOG(INFO) << "election timeout: starting election for term " << current_term_;
  if (votes_.size() >= majority()) become_leader();
  cv_.notify_all();
}

void RaftNode::become_leader() {
  role_ = Role::kLeader;
  leader_id_ = cfg_.id;
  for (const auto& p : cfg_.peers) {
    next_index_[p.first] = storage_.last_index() + 1;
    match_index_[p.first] = 0;
    next_heartbeat_[p.first] = 0;
    retry_after_[p.first] = 0;
  }
  // A no-op in the new term lets earlier entries commit (Raft section 5.4.2)
  // and tells us when our state machine has caught up.
  pb::LogEntry noop;
  noop.set_term(current_term_);
  storage_.append({noop});
  leader_first_index_ = storage_.last_index();
  EVENT("controller_leader") << " term=" << current_term_ << " id=" << cfg_.id;
  ELOG(INFO) << "became leader for term " << current_term_;
  advance_commit();
  cv_.notify_all();
}

void RaftNode::advance_commit() {
  for (int64_t n = storage_.last_index(); n > commit_index_; n--) {
    if (storage_.term_at(n) != current_term_) break;  // terms only decrease going back
    size_t count = 1;
    for (const auto& m : match_index_) {
      if (m.first != cfg_.id && m.second >= n) count++;
    }
    if (count >= majority()) {
      commit_index_ = n;
      cv_.notify_all();
      break;
    }
  }
}

void RaftNode::fail_waiters() {
  for (auto& w : waiters_) {
    w.second->done = true;
    w.second->ok = false;
  }
  waiters_.clear();
  apply_cv_.notify_all();
}

// ------------------------------------------------------------ proposals

RaftNode::ProposeStatus RaftNode::propose(const std::string& data, int timeout_ms,
                                          std::string* result) {
  std::unique_lock<std::mutex> lk(mu_);
  if (role_ != Role::kLeader || stopping_) return ProposeStatus::kNotLeader;
  pb::LogEntry e;
  e.set_term(current_term_);
  e.set_data(data);
  storage_.append({e});
  int64_t index = storage_.last_index();
  Waiter w;
  w.term = current_term_;
  waiters_[index] = &w;
  advance_commit();  // single-node cluster commits immediately
  cv_.notify_all();
  bool finished = apply_cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms), [&] { return w.done; });
  if (!finished) {
    waiters_.erase(index);
    return ProposeStatus::kTimeout;
  }
  if (!w.ok) return ProposeStatus::kNotLeader;
  *result = std::move(w.result);
  return ProposeStatus::kOk;
}

// ------------------------------------------------------------ threads

void RaftNode::ticker_loop() {
  while (true) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    std::lock_guard<std::mutex> g(mu_);
    if (stopping_) return;
    if (role_ != Role::kLeader && mono_ms() >= election_deadline_) start_pre_vote();
  }
}

void RaftNode::peer_loop(int32_t peer) {
  auto stub = pb::Raft::NewStub(make_channel(cfg_.peers.at(peer)));
  std::unique_lock<std::mutex> lk(mu_);
  while (!stopping_) {
    int64_t now = mono_ms();
    if (now < retry_after_[peer]) {
      cv_.wait_for(lk, std::chrono::milliseconds(retry_after_[peer] - now));
      continue;
    }

    if (role_ == Role::kPreCandidate && pre_vote_sent_round_[peer] != pre_vote_round_) {
      int64_t round = pre_vote_round_;
      pre_vote_sent_round_[peer] = round;
      pb::VoteRequest req;
      req.set_term(current_term_ + 1);
      req.set_candidate_id(cfg_.id);
      req.set_last_log_index(storage_.last_index());
      req.set_last_log_term(storage_.term_at(storage_.last_index()));
      req.set_pre_vote(true);
      lk.unlock();
      pb::VoteResponse resp;
      grpc::ClientContext ctx;
      set_deadline_ms(&ctx, cfg_.rpc_timeout_ms);
      grpc::Status st = stub->RequestVote(&ctx, req, &resp);
      lk.lock();
      if (!st.ok()) {
        if (pre_vote_round_ == round) pre_vote_sent_round_[peer] = -1;  // retry in this round
        retry_after_[peer] = mono_ms() + cfg_.heartbeat_ms;
        continue;
      }
      if (resp.term() > current_term_) {
        become_follower(resp.term());
        continue;
      }
      if (role_ == Role::kPreCandidate && pre_vote_round_ == round && resp.granted()) {
        pre_votes_.insert(peer);
        if (pre_votes_.size() >= majority()) start_election();
      }
      continue;
    }

    if (role_ == Role::kCandidate && vote_sent_term_[peer] != current_term_) {
      vote_sent_term_[peer] = current_term_;
      pb::VoteRequest req;
      req.set_term(current_term_);
      req.set_candidate_id(cfg_.id);
      req.set_last_log_index(storage_.last_index());
      req.set_last_log_term(storage_.term_at(storage_.last_index()));
      int64_t term = current_term_;
      lk.unlock();
      pb::VoteResponse resp;
      grpc::ClientContext ctx;
      set_deadline_ms(&ctx, cfg_.rpc_timeout_ms);
      grpc::Status st = stub->RequestVote(&ctx, req, &resp);
      lk.lock();
      if (!st.ok()) {
        if (current_term_ == term) vote_sent_term_[peer] = -1;  // retry in this term
        retry_after_[peer] = mono_ms() + cfg_.heartbeat_ms;
        continue;
      }
      if (resp.term() > current_term_) {
        become_follower(resp.term());
        continue;
      }
      if (role_ == Role::kCandidate && current_term_ == term && resp.granted()) {
        votes_.insert(peer);
        if (votes_.size() >= majority()) become_leader();
      }
      continue;
    }

    if (role_ == Role::kLeader) {
      int64_t next = next_index_[peer];
      if (next < storage_.first_index() || storage_.term_at(next - 1) < 0) {
        send_snapshot(peer, stub.get(), lk);  // the entries it needs were compacted
        continue;
      }
      bool has_entries = next <= storage_.last_index();
      if (!has_entries && now < next_heartbeat_[peer]) {
        cv_.wait_for(lk, std::chrono::milliseconds(next_heartbeat_[peer] - now));
        continue;
      }
      pb::AppendRequest req;
      req.set_term(current_term_);
      req.set_leader_id(cfg_.id);
      req.set_prev_log_index(next - 1);
      req.set_prev_log_term(storage_.term_at(next - 1));
      req.set_leader_commit(commit_index_);
      int64_t last = std::min<int64_t>(storage_.last_index(), next - 1 + int64_t(cfg_.max_entries_per_append));
      for (int64_t i = next; i <= last; i++) *req.add_entries() = storage_.entry(i);
      int64_t term = current_term_;
      lk.unlock();
      pb::AppendResponse resp;
      grpc::ClientContext ctx;
      set_deadline_ms(&ctx, cfg_.rpc_timeout_ms);
      grpc::Status st = stub->AppendEntries(&ctx, req, &resp);
      lk.lock();
      next_heartbeat_[peer] = mono_ms() + cfg_.heartbeat_ms;
      if (!st.ok()) {
        retry_after_[peer] = mono_ms() + cfg_.heartbeat_ms;
        continue;
      }
      if (resp.term() > current_term_) {
        become_follower(resp.term());
        continue;
      }
      if (role_ != Role::kLeader || current_term_ != term) continue;
      if (resp.success()) {
        match_index_[peer] = std::max(match_index_[peer], resp.match_index());
        next_index_[peer] = match_index_[peer] + 1;
        advance_commit();
      } else {
        next_index_[peer] = std::max<int64_t>(1, std::min(resp.conflict_index(), next - 1));
      }
      continue;
    }

    cv_.wait_for(lk, std::chrono::milliseconds(cfg_.heartbeat_ms));
  }
}

void RaftNode::send_snapshot(int32_t peer, pb::Raft::Stub* stub, std::unique_lock<std::mutex>& lk) {
  pb::SnapshotRequest req;
  req.set_term(current_term_);
  req.set_leader_id(cfg_.id);
  req.set_last_included_index(storage_.snapshot_index());
  req.set_last_included_term(storage_.snapshot_term());
  req.set_data(storage_.snapshot_data());
  int64_t term = current_term_;
  lk.unlock();
  pb::SnapshotResponse resp;
  grpc::ClientContext ctx;
  set_deadline_ms(&ctx, cfg_.snapshot_rpc_timeout_ms);
  grpc::Status st = stub->InstallSnapshot(&ctx, req, &resp);
  lk.lock();
  next_heartbeat_[peer] = mono_ms() + cfg_.heartbeat_ms;
  if (!st.ok()) {
    retry_after_[peer] = mono_ms() + cfg_.heartbeat_ms;
    return;
  }
  if (resp.term() > current_term_) {
    become_follower(resp.term());
    return;
  }
  if (role_ != Role::kLeader || current_term_ != term || !resp.success()) return;
  match_index_[peer] = std::max(match_index_[peer], req.last_included_index());
  next_index_[peer] = match_index_[peer] + 1;
  EVENT("raft_snapshot_sent") << " to=" << peer << " index=" << req.last_included_index()
                              << " bytes=" << req.data().size();
  advance_commit();
}

// Called by the applier with the lock held, right after it applied entries.
void RaftNode::maybe_snapshot(std::unique_lock<std::mutex>& lk) {
  if (!snapshot_ || cfg_.snapshot_threshold <= 0) return;
  int64_t index = last_applied_;
  if (index - storage_.snapshot_index() < cfg_.snapshot_threshold || !storage_.has_entry(index)) return;
  int64_t term = storage_.term_at(index);
  lk.unlock();
  // Only this thread changes the state machine, so it is exactly the state
  // after `index` - serialise it without blocking Raft.
  std::string data = snapshot_();
  lk.lock();
  if (index <= storage_.snapshot_index() || !storage_.has_entry(index)) return;  // a leader's snapshot won
  int64_t dropped_before = storage_.first_index();
  storage_.compact(index, term, std::move(data), cfg_.snapshot_keep);
  EVENT("raft_snapshot") << " index=" << index << " term=" << term << " bytes="
                         << storage_.snapshot_data().size() << " log_entries_dropped="
                         << (storage_.first_index() - dropped_before);
}

void RaftNode::apply_loop() {
  std::unique_lock<std::mutex> lk(mu_);
  while (true) {
    cv_.wait(lk, [&] { return stopping_ || last_applied_ < commit_index_; });
    if (stopping_) return;
    if (last_applied_ < storage_.snapshot_index()) {
      // A snapshot from the leader replaced entries we have not applied.
      int64_t index = storage_.snapshot_index();
      std::string data = storage_.snapshot_data();
      lk.unlock();
      if (restore_) restore_(data);
      lk.lock();
      last_applied_ = std::max(last_applied_, index);
      apply_cv_.notify_all();
      continue;
    }
    std::vector<std::pair<int64_t, pb::LogEntry>> batch;
    for (int64_t i = last_applied_ + 1; i <= commit_index_; i++) batch.emplace_back(i, storage_.entry(i));
    lk.unlock();
    std::vector<std::string> results;
    results.reserve(batch.size());
    for (const auto& b : batch) {
      results.push_back(b.second.data().empty() ? std::string() : apply_(b.first, b.second.data()));
    }
    lk.lock();
    for (size_t i = 0; i < batch.size(); i++) {
      int64_t index = batch[i].first;
      last_applied_ = index;
      auto it = waiters_.find(index);
      if (it != waiters_.end()) {
        Waiter* w = it->second;
        w->done = true;
        w->ok = (w->term == batch[i].second.term());
        w->result = std::move(results[i]);
        waiters_.erase(it);
      }
    }
    apply_cv_.notify_all();
    maybe_snapshot(lk);
  }
}

// ------------------------------------------------------------ RPC handlers

void RaftNode::handle_vote(const pb::VoteRequest& req, pb::VoteResponse* resp) {
  std::lock_guard<std::mutex> g(mu_);
  int64_t my_last = storage_.last_index();
  int64_t my_last_term = storage_.term_at(my_last);
  bool up_to_date = req.last_log_term() > my_last_term ||
                    (req.last_log_term() == my_last_term && req.last_log_index() >= my_last);
  if (req.pre_vote()) {
    // Answer without changing any state: would a real vote in req.term win?
    bool leader_alive = role_ == Role::kLeader ||
                        (leader_id_ >= 0 && mono_ms() - last_leader_contact_ < cfg_.election_timeout_min_ms);
    resp->set_term(current_term_);
    resp->set_granted(req.term() > current_term_ && up_to_date && !leader_alive);
    return;
  }
  if (req.term() > current_term_) become_follower(req.term());
  bool grant = req.term() == current_term_ && up_to_date &&
               (voted_for_ == -1 || voted_for_ == req.candidate_id());
  if (grant) {
    voted_for_ = req.candidate_id();
    storage_.save_meta(current_term_, voted_for_);
    reset_election_deadline();
  }
  resp->set_term(current_term_);
  resp->set_granted(grant);
}

void RaftNode::handle_append(const pb::AppendRequest& req, pb::AppendResponse* resp) {
  std::lock_guard<std::mutex> g(mu_);
  resp->set_success(false);
  if (req.term() < current_term_) {
    resp->set_term(current_term_);
    return;
  }
  if (req.term() > current_term_ || role_ != Role::kFollower) become_follower(req.term());
  if (leader_id_ != req.leader_id()) {
    leader_id_ = req.leader_id();
    ELOG(INFO) << "following leader " << leader_id_ << " in term " << current_term_;
  }
  last_leader_contact_ = mono_ms();
  reset_election_deadline();
  resp->set_term(current_term_);

  int64_t prev = req.prev_log_index();
  int64_t snap = storage_.snapshot_index();
  if (prev > storage_.last_index()) {
    resp->set_conflict_index(storage_.last_index() + 1);
    return;
  }
  // Entries up to the snapshot are committed, so they match the leader's;
  // only check (and accept) what comes after it.
  if (prev > snap && storage_.term_at(prev) != req.prev_log_term()) {
    int64_t conflict_term = storage_.term_at(prev);
    int64_t first = prev;
    while (first - 1 > snap && storage_.term_at(first - 1) == conflict_term) first--;
    resp->set_conflict_index(first);
    return;
  }
  std::vector<pb::LogEntry> to_append;
  for (int i = 0; i < req.entries_size(); i++) {
    int64_t idx = prev + 1 + i;
    if (idx <= snap) continue;
    if (!to_append.empty() || idx > storage_.last_index()) {
      to_append.push_back(req.entries(i));
    } else if (storage_.term_at(idx) != req.entries(i).term()) {
      if (idx <= commit_index_) {
        ELOG(ERROR) << "refusing to truncate committed entry " << idx;
        return;
      }
      storage_.truncate_from(idx);
      to_append.push_back(req.entries(i));
    }
  }
  storage_.append(to_append);
  int64_t last_new = prev + req.entries_size();
  if (req.leader_commit() > commit_index_) {
    commit_index_ = std::max(commit_index_, std::min(req.leader_commit(), last_new));
    cv_.notify_all();
  }
  resp->set_success(true);
  resp->set_match_index(last_new);
}

void RaftNode::handle_snapshot(const pb::SnapshotRequest& req, pb::SnapshotResponse* resp) {
  std::lock_guard<std::mutex> g(mu_);
  resp->set_success(false);
  if (req.term() < current_term_) {
    resp->set_term(current_term_);
    return;
  }
  if (req.term() > current_term_ || role_ != Role::kFollower) become_follower(req.term());
  leader_id_ = req.leader_id();
  last_leader_contact_ = mono_ms();
  reset_election_deadline();
  resp->set_term(current_term_);
  resp->set_success(true);
  if (req.last_included_index() <= commit_index_) return;  // we already have all of it
  storage_.install_snapshot(req.last_included_index(), req.last_included_term(), req.data());
  commit_index_ = req.last_included_index();  // the applier restores it
  EVENT("raft_snapshot_installed") << " index=" << req.last_included_index() << " from=" << req.leader_id()
                                   << " bytes=" << req.data().size();
  cv_.notify_all();
}

}  // namespace elog
