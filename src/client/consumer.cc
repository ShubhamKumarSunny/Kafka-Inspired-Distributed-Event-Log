#include "client/consumer.h"

#include <chrono>

#include "storage/record.h"

namespace elog {

Consumer::Consumer(std::vector<std::string> controllers, ConsumerConfig cfg)
    : cfg_(std::move(cfg)), ctl_(std::move(controllers)), meta_(&ctl_), channels_(ctl_.channels()) {
  meta_.refresh();
  heartbeat_thread_ = std::thread([this] { heartbeat_loop(); });
}

Consumer::~Consumer() { close(); }

std::string Consumer::member_id() {
  std::lock_guard<std::mutex> g(mu_);
  return member_id_;
}

std::vector<TP> Consumer::assignment() { return assignment_; }

std::vector<ConsumedRecord> Consumer::poll(int timeout_ms) {
  int64_t deadline = mono_ms() + timeout_ms;
  std::vector<ConsumedRecord> out;
  if (closed_) return out;
  // Whatever the previous poll returned has been processed by now.
  if (cfg_.auto_commit && joined_ && mono_ms() - last_commit_ms_ >= cfg_.auto_commit_interval_ms) {
    commit_sync();
  }
  if (!joined_ || rebalance_needed_) rebalance();
  while (buffer_.empty() && !stopping_ && !rebalance_needed_) {
    if (assignment_.empty()) {
      int64_t left = deadline - mono_ms();
      if (left <= 0) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(std::min<int64_t>(left, 100)));
      continue;
    }
    size_t n = assignment_.size();
    for (size_t i = 0; i < n; i++) fetch_partition(assignment_[(rr_ + i) % n], 0, &buffer_);
    rr_++;
    if (!buffer_.empty()) break;
    int64_t left = deadline - mono_ms();
    if (left <= 0) break;
    fetch_partition(assignment_[rr_ % n], int(std::min<int64_t>(left, cfg_.fetch_max_wait_ms)), &buffer_);
  }
  while (!buffer_.empty() && int(out.size()) < cfg_.max_poll_records) {
    out.push_back(std::move(buffer_.front()));
    buffer_.pop_front();
  }
  for (const auto& r : out) returned_[{r.topic, r.partition}] = r.offset + 1;
  return out;
}

bool Consumer::fetch_partition(const TP& tp, int max_wait_ms, std::deque<ConsumedRecord>* out) {
  LeaderInfo li;
  if (!meta_.leader(tp.first, tp.second, &li)) {
    meta_.refresh_if_older(200);
    return false;
  }
  pb::FetchRequest req;
  req.set_topic(tp.first);
  req.set_partition(tp.second);
  req.set_leader_epoch(li.epoch);
  req.set_offset(position_[tp]);
  req.set_max_bytes(cfg_.fetch_max_bytes);
  req.set_max_wait_ms(max_wait_ms);
  auto stub = pb::Broker::NewStub(channels_->get(li.address));
  grpc::ClientContext ctx;
  set_deadline_ms(&ctx, max_wait_ms + 2000);
  pb::FetchResponse resp;
  grpc::Status st = stub->Fetch(&ctx, req, &resp);
  if (!st.ok()) {
    meta_.refresh_if_older(200);
    return false;
  }
  switch (resp.code()) {
    case pb::OK: {
      RecordIterator it(resp.records(), true);
      RecordView rv;
      int64_t& pos = position_[tp];
      bool any = false;
      while (it.next(&rv)) {
        if (rv.offset < pos) continue;
        out->push_back(ConsumedRecord{tp.first, tp.second, rv.offset, rv.epoch, rv.timestamp_ms,
                                      std::string(rv.key), std::string(rv.value)});
        pos = rv.offset + 1;
        any = true;
      }
      if (it.corrupt()) ELOG(WARN) << "corrupt record in fetch response for " << tp.first << "-" << tp.second;
      return any;
    }
    case pb::OFFSET_OUT_OF_RANGE:
      ELOG(WARN) << tp.first << "-" << tp.second << ": offset " << position_[tp] << " out of range [" <<
          resp.log_start_offset() << ", " << resp.log_end_offset() << "], resetting";
      position_[tp] = reset_offset(tp);
      return false;
    default:
      meta_.refresh_if_older(100);
      return false;
  }
}

int64_t Consumer::reset_offset(const TP& tp) {
  while (!stopping_) {
    LeaderInfo li;
    if (meta_.leader(tp.first, tp.second, &li)) {
      pb::ListOffsetsRequest req;
      req.set_topic(tp.first);
      req.set_partition(tp.second);
      auto stub = pb::Broker::NewStub(channels_->get(li.address));
      grpc::ClientContext ctx;
      set_deadline_ms(&ctx, 2000);
      pb::ListOffsetsResponse resp;
      if (stub->ListOffsets(&ctx, req, &resp).ok() && resp.code() == pb::OK) {
        return cfg_.reset_to_earliest ? resp.log_start_offset() : resp.high_watermark();
      }
    }
    meta_.refresh_if_older(100);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  return 0;
}

// ------------------------------------------------------------ group protocol

bool Consumer::commit_sync() {
  if (!joined_) return false;
  std::map<TP, int64_t> todo;
  for (const auto& r : returned_) {
    auto c = committed_.find(r.first);
    if (c == committed_.end() || c->second != r.second) todo.insert(r);
  }
  if (todo.empty()) {
    last_commit_ms_ = mono_ms();
    return true;
  }
  return commit(todo);
}

bool Consumer::commit(const std::map<TP, int64_t>& offsets) {
  pb::CommitOffsetsRequest req;
  req.set_group(cfg_.group);
  req.set_member_id(member_id());
  req.set_generation(generation_);
  for (const auto& o : offsets) {
    auto* e = req.add_offsets();
    e->set_topic(o.first.first);
    e->set_partition(o.first.second);
    e->set_offset(o.second);
  }
  pb::CommitOffsetsResponse resp;
  if (!ctl_.call(&pb::Controller::Stub::CommitOffsets, req, &resp, 5000)) return false;
  switch (resp.code()) {
    case pb::OK:
      for (const auto& o : offsets) committed_[o.first] = o.second;
      last_commit_ms_ = mono_ms();
      return true;
    case pb::UNKNOWN_MEMBER_ID:
      member_unknown_ = true;
      rebalance_needed_ = true;
      return false;
    case pb::ILLEGAL_GENERATION:
    case pb::REBALANCE_IN_PROGRESS:
      rebalance_needed_ = true;
      return false;
    default:
      ELOG(WARN) << "commit failed: " << pb::Code_Name(resp.code());
      return false;
  }
}

void Consumer::rebalance() {
  if (joined_) {
    if (!member_unknown_) commit_sync();
    if (on_revoked) on_revoked(generation_, assignment_);
    joined_ = false;
    assignment_.clear();
    position_.clear();
    returned_.clear();
    buffer_.clear();
    committed_.clear();
  }
  if (member_unknown_) {
    std::lock_guard<std::mutex> g(mu_);
    member_id_.clear();
    member_unknown_ = false;
  }
  rebalance_needed_ = false;
  join();
  if (stopping_) return;
  init_positions();
  joined_ = true;
  last_commit_ms_ = mono_ms();
  if (on_assigned) on_assigned(generation_, assignment_);
}

void Consumer::join() {
  while (!stopping_) {
    pb::JoinGroupRequest req;
    req.set_group(cfg_.group);
    req.set_member_id(member_id());
    req.set_client_id(cfg_.client_id);
    for (const auto& t : cfg_.topics) req.add_topics(t);
    req.set_session_timeout_ms(cfg_.session_timeout_ms);
    pb::JoinGroupResponse resp;
    if (!ctl_.call(&pb::Controller::Stub::JoinGroup, req, &resp, 5000)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
      continue;
    }
    if (resp.code() == pb::UNKNOWN_MEMBER_ID) {
      std::lock_guard<std::mutex> g(mu_);
      member_id_.clear();
      continue;
    }
    if (resp.code() != pb::OK) {
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
      continue;
    }
    {
      std::lock_guard<std::mutex> g(mu_);
      member_id_ = resp.member_id();
    }
    if (resp.stable()) {
      generation_ = resp.generation();
      assignment_.clear();
      for (const auto& a : resp.assignment()) assignment_.emplace_back(a.topic(), a.partition());
      return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

void Consumer::init_positions() {
  if (assignment_.empty()) return;
  meta_.refresh(2000);
  pb::FetchOffsetsRequest req;
  req.set_group(cfg_.group);
  for (const auto& tp : assignment_) {
    auto* p = req.add_partitions();
    p->set_topic(tp.first);
    p->set_partition(tp.second);
  }
  pb::FetchOffsetsResponse resp;
  while (!stopping_ && !(ctl_.call(&pb::Controller::Stub::FetchOffsets, req, &resp, 5000) && resp.code() == pb::OK)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  for (const auto& o : resp.offsets()) {
    TP tp{o.topic(), o.partition()};
    if (o.offset() >= 0) {
      position_[tp] = o.offset();
      committed_[tp] = o.offset();
    } else {
      position_[tp] = reset_offset(tp);
    }
    returned_[tp] = position_[tp];
  }
}

void Consumer::heartbeat_loop() {
  while (!stopping_) {
    for (int slept = 0; slept < cfg_.heartbeat_ms && !stopping_; slept += 20) {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    if (stopping_ || !joined_ || rebalance_needed_) continue;
    pb::GroupHeartbeatRequest req;
    req.set_group(cfg_.group);
    req.set_member_id(member_id());
    req.set_generation(generation_);
    pb::GroupHeartbeatResponse resp;
    if (!ctl_.call(&pb::Controller::Stub::GroupHeartbeat, req, &resp, cfg_.heartbeat_ms * 2, cfg_.heartbeat_ms)) {
      continue;
    }
    if (resp.code() == pb::UNKNOWN_MEMBER_ID) {
      member_unknown_ = true;
      rebalance_needed_ = true;
    } else if (resp.code() == pb::REBALANCE_IN_PROGRESS || resp.code() == pb::ILLEGAL_GENERATION) {
      rebalance_needed_ = true;
    }
  }
}

void Consumer::close() {
  if (closed_) return;
  closed_ = true;
  if (joined_ && !member_unknown_) commit_sync();
  std::string mid = member_id();
  if (!mid.empty()) {
    pb::LeaveGroupRequest req;
    req.set_group(cfg_.group);
    req.set_member_id(mid);
    pb::LeaveGroupResponse resp;
    ctl_.call(&pb::Controller::Stub::LeaveGroup, req, &resp, 3000);
  }
  stopping_ = true;
  if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
}

}  // namespace elog
