#include "client/metadata.h"

namespace elog {

bool Metadata::refresh(int timeout_ms) {
  pb::MetadataRequest req;
  pb::MetadataResponse resp;
  if (!ctl_->call(&pb::Controller::Stub::GetMetadata, req, &resp, timeout_ms) || resp.code() != pb::OK) {
    return false;
  }
  std::lock_guard<std::mutex> g(mu_);
  topics_.clear();
  brokers_.clear();
  for (const auto& t : resp.topics()) topics_[t.name()] = t;
  for (const auto& b : resp.brokers()) {
    if (b.alive()) brokers_[b.id()] = b.address();
  }
  last_refresh_ms_ = mono_ms();
  return true;
}

void Metadata::refresh_if_older(int64_t min_interval_ms) {
  {
    std::lock_guard<std::mutex> g(mu_);
    if (mono_ms() - last_refresh_ms_ < min_interval_ms) return;
  }
  refresh(1000);
}

int32_t Metadata::partition_count(const std::string& topic) {
  std::lock_guard<std::mutex> g(mu_);
  auto it = topics_.find(topic);
  return it == topics_.end() ? -1 : it->second.partitions_size();
}

bool Metadata::leader(const std::string& topic, int32_t partition, LeaderInfo* out) {
  std::lock_guard<std::mutex> g(mu_);
  auto it = topics_.find(topic);
  if (it == topics_.end() || partition < 0 || partition >= it->second.partitions_size()) return false;
  const auto& ps = it->second.partitions(partition);
  out->leader = ps.leader();
  out->epoch = ps.leader_epoch();
  auto b = brokers_.find(ps.leader());
  out->address = b == brokers_.end() ? "" : b->second;
  return ps.leader() >= 0 && !out->address.empty();
}

std::vector<pb::TopicInfo> Metadata::topics() {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<pb::TopicInfo> out;
  for (const auto& t : topics_) out.push_back(t.second);
  return out;
}

}  // namespace elog
