#include "broker/partition.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>

#include "common/fileutil.h"
#include "common/util.h"

namespace elog {
namespace {

bool has(const std::vector<int32_t>& v, int32_t x) { return std::find(v.begin(), v.end(), x) != v.end(); }

const char* role_name(Partition::Role r) {
  switch (r) {
    case Partition::Role::kNone: return "none";
    case Partition::Role::kLeader: return "leader";
    case Partition::Role::kFollower: return "follower";
  }
  return "?";
}

}  // namespace

Partition::Partition(std::string topic, int32_t id, const std::string& dir, LogConfig cfg, int32_t self,
                     const std::atomic<int64_t>* lease_until)
    : topic_(std::move(topic)),
      id_(id),
      self_(self),
      lease_until_(lease_until),
      hw_path_(dir + "/hw-checkpoint"),
      log_(dir, cfg) {
  std::string s;
  if (read_file(hw_path_, &s)) hw_ = std::strtoll(s.c_str(), nullptr, 10);
  hw_ = std::min(hw_, log_.end_offset());
  hw_checkpointed_ = hw_;
  ELOG(INFO) << topic_ << "-" << id_ << ": opened log, LEO=" << log_.end_offset() << " HW=" << hw_
             << " epochs=[" << log_.epochs().to_string() << "]";
}

bool Partition::fenced() const { return mono_ms() > lease_until_->load(); }

void Partition::wake_all() {
  std::lock_guard<std::mutex> g(mu_);
  cv_.notify_all();
}

// ------------------------------------------------------------ metadata

void Partition::apply_state(const pb::PartitionState& ps) {
  std::lock_guard<std::mutex> g(mu_);
  apply_state_locked(ps);
}

void Partition::apply_state_locked(const pb::PartitionState& ps) {
  if (ps.leader_epoch() < epoch_) return;
  if (ps.leader_epoch() == epoch_ && ps.version() <= version_) return;
  bool new_epoch = ps.leader_epoch() != epoch_;
  replicas_.assign(ps.replicas().begin(), ps.replicas().end());
  isr_.assign(ps.isr().begin(), ps.isr().end());
  version_ = ps.version();
  min_isr_ = std::max(1, ps.min_isr());
  if (version_ > pending_version_) pending_add_.clear();  // the controller has decided

  if (ps.leader() == self_) {
    if (role_ != Role::kLeader || new_epoch) {
      role_ = Role::kLeader;
      leader_ = self_;
      epoch_ = ps.leader_epoch();
      log_.epochs().assign(epoch_, log_.end_offset());
      followers_.clear();
      int64_t now = mono_ms();
      for (int32_t r : replicas_) {
        if (r != self_) followers_[r].caught_up_ms = now;
      }
      isr_inflight_ = false;
      EVENT("became_leader") << " topic=" << topic_ << " partition=" << id_ << " epoch=" << epoch_
                             << " leo=" << log_.end_offset() << " hw=" << hw_ << " isr=" << join_ints(isr_);
    }
    maybe_advance_hw_locked();
  } else {
    if (role_ != Role::kFollower || new_epoch || leader_ != ps.leader()) {
      bool was_leader = role_ == Role::kLeader;
      role_ = Role::kFollower;
      leader_ = ps.leader();
      epoch_ = ps.leader_epoch();
      followers_.clear();
      pending_add_.clear();
      EVENT("became_follower") << " topic=" << topic_ << " partition=" << id_ << " epoch=" << epoch_
                               << " leader=" << leader_ << " leo=" << log_.end_offset() << " hw=" << hw_
                               << (was_leader ? " was_leader=1" : "");
    }
  }
  cv_.notify_all();
}

template <class Resp>
bool Partition::check_leader_locked(int32_t req_epoch, Resp* resp) {
  if (role_ != Role::kLeader) {
    resp->set_code(pb::NOT_LEADER);
  } else if (fenced()) {
    resp->set_code(pb::BROKER_FENCED);
  } else if (req_epoch >= 0 && req_epoch < epoch_) {
    resp->set_code(pb::FENCED_LEADER_EPOCH);
  } else if (req_epoch > epoch_) {
    resp->set_code(pb::UNKNOWN_LEADER_EPOCH);
  } else {
    return true;
  }
  resp->set_leader_epoch(epoch_);
  return false;
}

// HW = min LEO over the leader and every ISR member (plus pending additions,
// so the HW never passes a replica the controller may already consider
// in-sync). Only moves forward.
void Partition::maybe_advance_hw_locked() {
  if (role_ != Role::kLeader) return;
  int64_t hw = log_.end_offset();
  auto consider = [&](int32_t b) {
    if (b == self_) return true;
    auto it = followers_.find(b);
    if (it == followers_.end() || it->second.leo < 0) return false;
    hw = std::min(hw, it->second.leo);
    return true;
  };
  for (int32_t b : isr_) {
    if (!consider(b)) return;
  }
  for (int32_t b : pending_add_) {
    if (!consider(b)) return;
  }
  if (hw > hw_) {
    hw_ = hw;
    cv_.notify_all();
  }
}

// ------------------------------------------------------------ client RPCs

void Partition::produce(const pb::ProduceRequest& req, pb::ProduceResponse* resp) {
  std::unique_lock<std::mutex> lk(mu_);
  if (!check_leader_locked(req.leader_epoch(), resp)) return;
  if (req.acks() == -1 && int(isr_.size()) < min_isr_) {
    resp->set_code(pb::NOT_ENOUGH_REPLICAS);
    resp->set_message("ISR " + join_ints(isr_) + " smaller than min.insync.replicas " + std::to_string(min_isr_));
    return;
  }
  if (req.records_size() == 0) {
    resp->set_code(pb::OK);
    resp->set_base_offset(log_.end_offset());
    return;
  }
  const int32_t n = req.records_size();
  int64_t producer_id = req.producer_id() > 0 ? req.producer_id() : -1;
  int64_t base = -1;   // offset of record 0
  int32_t skip = 0;    // leading records already in the log (idempotent retry)
  if (producer_id > 0) {
    // Idempotent producer: a retry of a batch we already hold gets the
    // original offsets (and still waits for the HW below), not a second copy.
    int64_t dup_base;
    switch (log_.producers().check(producer_id, req.base_sequence(), n, &dup_base, &skip)) {
      case ProducerState::Verdict::kNew: break;
      case ProducerState::Verdict::kDuplicate:
      case ProducerState::Verdict::kPartial:
        if (dup_base < 0) {
          resp->set_code(pb::DUPLICATE_SEQUENCE);
          resp->set_leader_epoch(epoch_);
          return;
        }
        base = dup_base;
        duplicates_++;
        EVENT("duplicate_batch") << " topic=" << topic_ << " partition=" << id_ << " producer=" << producer_id
                                 << " sequence=" << req.base_sequence() << " records=" << n
                                 << " already_in_log=" << skip << " offset=" << base;
        break;
      case ProducerState::Verdict::kOutOfOrder:
        resp->set_code(pb::OUT_OF_ORDER_SEQUENCE);
        resp->set_leader_epoch(epoch_);
        return;
    }
  }
  int64_t last = skip > 0 ? base + skip - 1 : -1;
  if (skip < n) {
    std::vector<RecordInput> in;
    in.reserve(size_t(n - skip));
    for (int32_t i = skip; i < n; i++) {
      const auto& r = req.records(i);
      in.push_back({r.key(), r.value(), r.timestamp_ms()});
    }
    int64_t appended = log_.append(in, epoch_, now_ms(), producer_id, req.base_sequence() + skip);
    if (skip == 0) base = appended;
    else resp->set_appended_base_offset(appended);
    last = appended + (n - skip) - 1;
    maybe_advance_hw_locked();
    cv_.notify_all();  // wake long-polling follower fetches
  }
  resp->set_duplicate_records(skip);
  int32_t my_epoch = epoch_;
  resp->set_base_offset(base);
  resp->set_leader_epoch(my_epoch);
  if (req.acks() != -1) {
    resp->set_code(pb::OK);
    resp->set_high_watermark(hw_);
    return;
  }
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(1, req.timeout_ms()));
  cv_.wait_until(lk, deadline, [&] { return hw_ > last || role_ != Role::kLeader || epoch_ != my_epoch; });
  if (role_ != Role::kLeader || epoch_ != my_epoch) {
    // Lost leadership: the records may or may not survive; the producer retries.
    resp->set_code(pb::NOT_LEADER);
  } else if (hw_ > last) {
    resp->set_code(pb::OK);
  } else {
    resp->set_code(pb::REQUEST_TIMED_OUT);
  }
  resp->set_high_watermark(hw_);
}

void Partition::fetch(const pb::FetchRequest& req, pb::FetchResponse* resp) {
  std::unique_lock<std::mutex> lk(mu_);
  if (!check_leader_locked(req.leader_epoch(), resp)) return;
  int32_t my_epoch = epoch_;
  resp->set_leader_epoch(epoch_);
  if (req.offset() < log_.start_offset() || req.offset() > log_.end_offset()) {
    resp->set_code(pb::OFFSET_OUT_OF_RANGE);
  } else {
    // Offsets in [HW, LEO] are valid but not yet readable: wait for the HW.
    if (req.offset() >= hw_ && req.max_wait_ms() > 0) {
      cv_.wait_for(lk, std::chrono::milliseconds(req.max_wait_ms()),
                   [&] { return hw_ > req.offset() || role_ != Role::kLeader || epoch_ != my_epoch; });
    }
    if (role_ != Role::kLeader || epoch_ != my_epoch) {
      resp->set_code(pb::NOT_LEADER);
    } else {
      resp->set_code(pb::OK);
      size_t max_bytes = req.max_bytes() > 0 ? size_t(req.max_bytes()) : (1u << 20);
      resp->set_records(log_.read(req.offset(), hw_, max_bytes));
    }
  }
  resp->set_high_watermark(hw_);
  resp->set_log_start_offset(log_.start_offset());
  resp->set_log_end_offset(log_.end_offset());
}

void Partition::list_offsets(pb::ListOffsetsResponse* resp) {
  std::lock_guard<std::mutex> g(mu_);
  if (!check_leader_locked(-1, resp)) return;
  resp->set_code(pb::OK);
  resp->set_log_start_offset(log_.start_offset());
  resp->set_high_watermark(hw_);
  resp->set_log_end_offset(log_.end_offset());
  resp->set_leader_epoch(epoch_);
}

void Partition::replica_fetch(const pb::ReplicaFetchRequest& req, pb::ReplicaFetchResponse* resp) {
  std::unique_lock<std::mutex> lk(mu_);
  if (!check_leader_locked(req.leader_epoch(), resp)) return;
  if (!has(replicas_, req.replica_id()) || req.replica_id() == self_) {
    resp->set_code(pb::INVALID_REQUEST);
    return;
  }
  resp->set_leader_epoch(epoch_);
  // Divergence check: does the follower's last epoch end where it thinks?
  if (req.fetch_offset() > 0 || req.last_fetched_epoch() >= 0) {
    auto end = log_.epochs().end_offset_for(req.last_fetched_epoch(), log_.end_offset());
    if (end.first != req.last_fetched_epoch() || end.second < req.fetch_offset()) {
      resp->set_code(pb::OK);
      resp->set_diverging(true);
      resp->set_diverging_epoch(end.first);
      resp->set_diverging_end_offset(end.second);
      resp->set_high_watermark(hw_);
      resp->set_log_end_offset(log_.end_offset());
      return;
    }
  }
  int64_t now = mono_ms();
  FollowerState& f = followers_[req.replica_id()];
  if (req.fetch_offset() >= log_.end_offset()) {
    f.caught_up_ms = now;
  } else if (req.fetch_offset() >= f.leo_at_last_fetch) {
    f.caught_up_ms = std::max(f.caught_up_ms, f.last_fetch_ms);
  }
  f.leo = req.fetch_offset();
  maybe_advance_hw_locked();

  int32_t my_epoch = epoch_;
  if (req.max_wait_ms() > 0) {
    cv_.wait_for(lk, std::chrono::milliseconds(req.max_wait_ms()), [&] {
      return log_.end_offset() > req.fetch_offset() || hw_ > req.known_hw() || role_ != Role::kLeader ||
             epoch_ != my_epoch;
    });
  }
  if (role_ != Role::kLeader || epoch_ != my_epoch) {
    resp->set_code(pb::NOT_LEADER);
    return;
  }
  size_t max_bytes = req.max_bytes() > 0 ? size_t(req.max_bytes()) : (1u << 20);
  resp->set_records(log_.read(req.fetch_offset(), log_.end_offset(), max_bytes));
  // Look up again: `f` may be gone if followers_ was reset while we waited.
  FollowerState& f2 = followers_[req.replica_id()];
  f2.leo_at_last_fetch = log_.end_offset();
  f2.last_fetch_ms = mono_ms();
  resp->set_code(pb::OK);
  resp->set_high_watermark(hw_);
  resp->set_log_end_offset(log_.end_offset());
}

void Partition::describe(pb::PartitionLogInfo* out) {
  std::lock_guard<std::mutex> g(mu_);
  out->set_topic(topic_);
  out->set_partition(id_);
  out->set_role(role_name(role_));
  out->set_leader(leader_);
  out->set_leader_epoch(epoch_);
  for (int32_t b : isr_) out->add_isr(b);
  out->set_log_start_offset(log_.start_offset());
  out->set_log_end_offset(log_.end_offset());
  out->set_high_watermark(hw_);
  out->set_epoch_cache(log_.epochs().to_string());
  out->set_version(version_);
  out->set_producers(int32_t(log_.producers().size()));
  out->set_duplicates_absorbed(duplicates_);
}

// ------------------------------------------------------------ follower side

Partition::FetchTarget Partition::wait_fetch_target(int wait_ms) {
  std::unique_lock<std::mutex> lk(mu_);
  FetchTarget t;
  if (role_ != Role::kFollower || leader_ < 0) {
    cv_.wait_for(lk, std::chrono::milliseconds(wait_ms));
    return t;
  }
  t.valid = true;
  t.leader = leader_;
  t.epoch = epoch_;
  t.fetch_offset = log_.end_offset();
  t.last_epoch = log_.epochs().latest_epoch();
  t.hw = hw_;
  return t;
}

void Partition::apply_fetch_response(int32_t epoch, const pb::ReplicaFetchResponse& resp) {
  std::lock_guard<std::mutex> g(mu_);
  if (role_ != Role::kFollower || epoch_ != epoch) return;  // stale response
  if (resp.diverging()) {
    int64_t own_end = log_.epochs().end_offset_for(resp.diverging_epoch(), log_.end_offset()).second;
    int64_t target = std::min({resp.diverging_end_offset(), own_end, log_.end_offset()});
    int64_t before = log_.end_offset();
    log_.truncate_to(target);
    hw_ = std::min(hw_, log_.end_offset());
    EVENT("truncated") << " topic=" << topic_ << " partition=" << id_ << " from=" << before
                       << " to=" << log_.end_offset() << " leader_epoch=" << epoch_
                       << " diverging_epoch=" << resp.diverging_epoch();
    return;
  }
  if (!resp.records().empty()) {
    std::string err;
    if (!log_.append_raw(resp.records(), &err)) {
      ELOG(ERROR) << topic_ << "-" << id_ << ": rejected fetched records: " << err;
      return;
    }
  }
  int64_t hw = std::min(resp.high_watermark(), log_.end_offset());
  if (hw > hw_) hw_ = hw;
}

// ------------------------------------------------------------ ISR maintenance

bool Partition::isr_change_needed(int64_t now, int replica_lag_ms, int32_t broker_id, int64_t broker_epoch,
                                  pb::AlterIsrRequest* req) {
  std::lock_guard<std::mutex> g(mu_);
  if (role_ != Role::kLeader || isr_inflight_ || fenced()) return false;
  std::vector<int32_t> next;
  std::vector<int32_t> removed, added;
  for (int32_t b : isr_) {
    auto it = followers_.find(b);
    if (b != self_ && it != followers_.end() && now - it->second.caught_up_ms > replica_lag_ms) {
      removed.push_back(b);
    } else {
      next.push_back(b);
    }
  }
  int64_t epoch_start = log_.epochs().start_offset_of(epoch_);
  for (int32_t r : replicas_) {
    if (has(isr_, r)) continue;
    auto it = followers_.find(r);
    if (it == followers_.end()) continue;
    const FollowerState& f = it->second;
    if (f.leo >= hw_ && f.leo >= epoch_start && now - f.last_fetch_ms < replica_lag_ms) {
      next.push_back(r);
      added.push_back(r);
    }
  }
  if (removed.empty() && added.empty()) return false;
  isr_inflight_ = true;
  pending_version_ = version_;
  for (int32_t b : added) pending_add_.insert(b);
  req->set_broker_id(broker_id);
  req->set_broker_epoch(broker_epoch);
  req->set_topic(topic_);
  req->set_partition(id_);
  req->set_leader_epoch(epoch_);
  req->set_version(version_);
  for (int32_t b : next) req->add_new_isr(b);
  ELOG(INFO) << topic_ << "-" << id_ << ": requesting ISR " << join_ints(isr_) << " -> " << join_ints(next)
             << (removed.empty() ? "" : " (lagging: " + join_ints(removed) + ")");
  return true;
}

void Partition::isr_change_done(bool rpc_ok, const pb::AlterIsrResponse& resp) {
  std::lock_guard<std::mutex> g(mu_);
  isr_inflight_ = false;
  if (!rpc_ok) return;  // outcome unknown: keep pending additions until metadata says otherwise
  if (resp.has_state() && !resp.state().topic().empty()) {
    apply_state_locked(resp.state());
    // Rejected without a version change (e.g. invalid request): nothing pending.
    if (resp.code() != pb::OK && resp.state().version() == pending_version_) pending_add_.clear();
  }
  if (resp.code() != pb::OK) {
    ELOG(INFO) << topic_ << "-" << id_ << ": AlterIsr rejected: " << pb::Code_Name(resp.code());
  }
}

void Partition::flush_and_checkpoint() {
  std::lock_guard<std::mutex> g(mu_);
  log_.flush();
  if (hw_ != hw_checkpointed_) {
    write_file_atomic(hw_path_, std::to_string(hw_) + "\n");
    hw_checkpointed_ = hw_;
  }
}

}  // namespace elog
