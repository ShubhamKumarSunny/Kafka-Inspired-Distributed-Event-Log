#include "controller/controller.h"

#include <chrono>
#include <set>

#include "common/grpc_util.h"
#include "common/util.h"

namespace elog {

ControllerServer::ControllerServer(ControllerConfig cfg) : cfg_(std::move(cfg)) {
  raft_ = std::make_unique<RaftNode>(
      cfg_.raft, [this](int64_t index, const std::string& data) { return state_.apply(index, data); },
      [this] { return state_.snapshot(); }, [this](const std::string& data) { state_.restore(data); });
}

ControllerServer::~ControllerServer() { stop(); }

void ControllerServer::start() {
  raft_->start();
  server_ = start_server(cfg_.listen_address, {raft_->service(), this});
  running_ = true;
  liveness_thread_ = std::thread([this] { liveness_loop(); });
  ELOG(INFO) << "controller " << cfg_.raft.id << " listening on " << cfg_.listen_address;
}

void ControllerServer::wait() { server_->Wait(); }

void ControllerServer::stop() {
  if (!running_.exchange(false)) return;
  liveness_thread_.join();
  server_->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(500));
  raft_->stop();
}

template <class Resp>
bool ControllerServer::check_leader(Resp* resp) {
  if (raft_->is_ready_leader()) return true;
  resp->set_code(pb::NOT_CONTROLLER);
  resp->set_leader_hint(raft_->leader_address());
  return false;
}

template <class Resp>
bool ControllerServer::propose(const pb::Command& cmd, pb::CommandResult* result, Resp* resp) {
  if (!check_leader(resp)) return false;
  std::string out;
  auto st = raft_->propose(cmd.SerializeAsString(), cfg_.propose_timeout_ms, &out);
  if (st == RaftNode::ProposeStatus::kOk) {
    result->ParseFromString(out);
    return true;
  }
  resp->set_code(st == RaftNode::ProposeStatus::kTimeout ? pb::REQUEST_TIMED_OUT : pb::NOT_CONTROLLER);
  resp->set_leader_hint(raft_->leader_address());
  return false;
}

void ControllerServer::touch_broker(int32_t id) {
  std::lock_guard<std::mutex> g(soft_mu_);
  broker_seen_[id] = mono_ms();
}

void ControllerServer::touch_member(const std::string& group, const std::string& member) {
  std::lock_guard<std::mutex> g(soft_mu_);
  member_seen_[{group, member}] = mono_ms();
}

// ------------------------------------------------------------ liveness

void ControllerServer::liveness_loop() {
  while (running_) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    auto lead = raft_->leadership();
    state_.set_event_logging(lead.first);
    if (!lead.first) {
      std::lock_guard<std::mutex> g(soft_mu_);
      soft_term_ = -1;
      continue;
    }
    int64_t now = mono_ms();
    std::vector<pb::Command> proposals;
    {
      std::lock_guard<std::mutex> g(soft_mu_);
      if (soft_term_ != lead.second) {
        // New leadership: forget what a previous leader may have seen and give
        // everyone a full session from now.
        soft_term_ = lead.second;
        broker_seen_.clear();
        member_seen_.clear();
        rebalance_since_.clear();
        preferred_ready_since_.clear();
      }
      for (const auto& b : state_.alive_brokers()) {
        auto it = broker_seen_.emplace(b.first, now).first;
        if (now - it->second > cfg_.broker_session_timeout_ms) {
          pb::Command c;
          c.mutable_broker_down()->set_broker_id(b.first);
          c.mutable_broker_down()->set_broker_epoch(b.second);
          c.mutable_broker_down()->set_reason("session_timeout");
          proposals.push_back(c);
          EVENT("broker_session_expired") << " broker=" << b.first << " silent_ms=" << (now - it->second);
          broker_seen_.erase(it);  // a re-registration starts a fresh session
        }
      }
      std::map<std::string, std::vector<std::string>> expired;
      std::set<std::string> rebalancing;
      for (const auto& m : state_.members()) {
        auto it = member_seen_.emplace(std::make_pair(m.group, m.member), now).first;
        if (now - it->second > m.session_timeout_ms) {
          expired[m.group].push_back(m.member);
          it->second = now;
        }
        if (m.rebalancing) {
          rebalancing.insert(m.group);
          auto since = rebalance_since_.emplace(m.group, now).first->second;
          if (!m.rejoined && now - since > cfg_.rebalance_timeout_ms) expired[m.group].push_back(m.member);
        }
      }
      for (auto it = rebalance_since_.begin(); it != rebalance_since_.end();) {
        it = rebalancing.count(it->first) ? std::next(it) : rebalance_since_.erase(it);
      }
      for (const auto& e : expired) {
        pb::Command c;
        c.mutable_remove_members()->set_group(e.first);
        for (const auto& id : e.second) c.mutable_remove_members()->add_member_ids(id);
        c.mutable_remove_members()->set_reason("session_timeout");
        proposals.push_back(c);
        rebalance_since_.erase(e.first);
      }
      if (cfg_.leader_rebalance_ms > 0) {
        std::map<std::pair<std::string, int32_t>, int64_t> still_ready;
        for (const auto& p : state_.imbalanced_partitions()) {
          auto key = std::make_pair(p.topic, p.partition);
          auto it = preferred_ready_since_.find(key);
          int64_t since = it == preferred_ready_since_.end() ? now : it->second;
          if (now - since < cfg_.leader_rebalance_ms) {
            still_ready[key] = since;
            continue;
          }
          pb::Command c;
          c.mutable_elect_preferred()->set_topic(p.topic);
          c.mutable_elect_preferred()->set_partition(p.partition);
          c.mutable_elect_preferred()->set_version(p.version);
          proposals.push_back(c);
        }
        preferred_ready_since_.swap(still_ready);
      }
    }
    for (const auto& c : proposals) {
      std::string out;
      raft_->propose(c.SerializeAsString(), cfg_.propose_timeout_ms, &out);
    }
  }
}

// ------------------------------------------------------------ broker RPCs

grpc::Status ControllerServer::RegisterBroker(grpc::ServerContext*, const pb::RegisterBrokerRequest* req,
                                              pb::RegisterBrokerResponse* resp) {
  pb::Command cmd;
  cmd.mutable_register_broker()->set_broker_id(req->broker_id());
  cmd.mutable_register_broker()->set_address(req->address());
  pb::CommandResult r;
  // Fresh session before the broker becomes alive in the state machine, so
  // the liveness loop never sees the new incarnation with a stale timestamp.
  touch_broker(req->broker_id());
  if (propose(cmd, &r, resp)) {
    resp->set_code(r.code());
    resp->set_broker_epoch(r.broker_epoch());
  }
  return grpc::Status::OK;
}

grpc::Status ControllerServer::BrokerHeartbeat(grpc::ServerContext*, const pb::BrokerHeartbeatRequest* req,
                                               pb::BrokerHeartbeatResponse* resp) {
  if (!check_leader(resp)) return grpc::Status::OK;
  pb::Code code = state_.broker_heartbeat(req->broker_id(), req->broker_epoch(), resp);
  resp->set_code(code);
  if (code == pb::OK) touch_broker(req->broker_id());
  return grpc::Status::OK;
}

grpc::Status ControllerServer::AlterIsr(grpc::ServerContext*, const pb::AlterIsrRequest* req,
                                        pb::AlterIsrResponse* resp) {
  pb::Command cmd;
  *cmd.mutable_alter_isr() = *req;
  pb::CommandResult r;
  if (propose(cmd, &r, resp)) {
    resp->set_code(r.code());
    *resp->mutable_state() = r.partition();
  }
  return grpc::Status::OK;
}

// ------------------------------------------------------------ admin RPCs

grpc::Status ControllerServer::CreateTopic(grpc::ServerContext*, const pb::CreateTopicRequest* req,
                                           pb::CreateTopicResponse* resp) {
  pb::Command cmd;
  *cmd.mutable_create_topic() = *req;
  pb::CommandResult r;
  if (propose(cmd, &r, resp)) {
    resp->set_code(r.code());
    resp->set_message(r.message());
    *resp->mutable_topic() = r.topic();
  }
  return grpc::Status::OK;
}

grpc::Status ControllerServer::GetMetadata(grpc::ServerContext*, const pb::MetadataRequest* req,
                                           pb::MetadataResponse* resp) {
  if (check_leader(resp)) state_.fill_metadata(*req, resp);
  return grpc::Status::OK;
}

grpc::Status ControllerServer::InitProducerId(grpc::ServerContext*, const pb::InitProducerIdRequest*,
                                              pb::InitProducerIdResponse* resp) {
  pb::Command cmd;
  cmd.mutable_init_producer();
  pb::CommandResult r;
  if (propose(cmd, &r, resp)) {
    resp->set_code(r.code());
    resp->set_producer_id(r.producer_id());
  }
  return grpc::Status::OK;
}

grpc::Status ControllerServer::Status(grpc::ServerContext*, const pb::StatusRequest*, pb::StatusResponse* resp) {
  raft_->fill_status(resp);
  return grpc::Status::OK;
}

// ------------------------------------------------------------ group RPCs

grpc::Status ControllerServer::JoinGroup(grpc::ServerContext*, const pb::JoinGroupRequest* req,
                                         pb::JoinGroupResponse* resp) {
  pb::Command cmd;
  *cmd.mutable_join_group() = *req;
  pb::CommandResult r;
  if (propose(cmd, &r, resp)) {
    if (r.code() == pb::OK) {
      *resp = r.join();
      touch_member(req->group(), resp->member_id());
    }
    resp->set_code(r.code());
  }
  return grpc::Status::OK;
}

grpc::Status ControllerServer::GroupHeartbeat(grpc::ServerContext*, const pb::GroupHeartbeatRequest* req,
                                              pb::GroupHeartbeatResponse* resp) {
  if (!check_leader(resp)) return grpc::Status::OK;
  pb::Code code = state_.check_member(req->group(), req->member_id(), req->generation());
  if (code != pb::UNKNOWN_MEMBER_ID) touch_member(req->group(), req->member_id());
  resp->set_code(code);
  return grpc::Status::OK;
}

grpc::Status ControllerServer::LeaveGroup(grpc::ServerContext*, const pb::LeaveGroupRequest* req,
                                          pb::LeaveGroupResponse* resp) {
  pb::Command cmd;
  cmd.mutable_remove_members()->set_group(req->group());
  cmd.mutable_remove_members()->add_member_ids(req->member_id());
  cmd.mutable_remove_members()->set_reason("left_group");
  pb::CommandResult r;
  if (propose(cmd, &r, resp)) resp->set_code(r.code());
  return grpc::Status::OK;
}

grpc::Status ControllerServer::CommitOffsets(grpc::ServerContext*, const pb::CommitOffsetsRequest* req,
                                             pb::CommitOffsetsResponse* resp) {
  pb::Command cmd;
  *cmd.mutable_commit_offsets() = *req;
  pb::CommandResult r;
  if (propose(cmd, &r, resp)) {
    resp->set_code(r.code());
    if (r.code() == pb::OK && !req->member_id().empty()) touch_member(req->group(), req->member_id());
  }
  return grpc::Status::OK;
}

grpc::Status ControllerServer::FetchOffsets(grpc::ServerContext*, const pb::FetchOffsetsRequest* req,
                                            pb::FetchOffsetsResponse* resp) {
  if (check_leader(resp)) state_.fetch_offsets(*req, resp);
  return grpc::Status::OK;
}

grpc::Status ControllerServer::DescribeGroup(grpc::ServerContext*, const pb::DescribeGroupRequest* req,
                                             pb::DescribeGroupResponse* resp) {
  if (!check_leader(resp)) return grpc::Status::OK;
  resp->set_code(state_.describe_group(req->group(), resp) ? pb::OK : pb::INVALID_REQUEST);
  return grpc::Status::OK;
}

grpc::Status ControllerServer::ListGroups(grpc::ServerContext*, const pb::ListGroupsRequest*,
                                          pb::ListGroupsResponse* resp) {
  if (!check_leader(resp)) return grpc::Status::OK;
  for (const auto& g : state_.group_names()) resp->add_groups(g);
  resp->set_code(pb::OK);
  return grpc::Status::OK;
}

}  // namespace elog
