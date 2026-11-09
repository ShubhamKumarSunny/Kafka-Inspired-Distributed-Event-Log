// One node of the ownership service: Raft + ControllerState + the gRPC API
// used by brokers and clients. Only the Raft leader answers; other nodes reply
// NOT_CONTROLLER with a leader hint.
//
// The leader also keeps soft (non-replicated) liveness state: last heartbeat
// per broker and per group member. When a session expires it proposes
// BrokerDown / RemoveMembers through Raft. A new leader restarts every
// session timer from "now", so a controller failover never expels anyone.
// It also moves leadership back to a partition's preferred replica once that
// replica has been alive and in sync for leader_rebalance_ms.
#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "controller/state.h"
#include "elog.grpc.pb.h"
#include "raft/raft.h"

namespace elog {

struct ControllerConfig {
  RaftConfig raft;
  std::string listen_address;
  int broker_session_timeout_ms = 2000;
  int rebalance_timeout_ms = 10000;
  int propose_timeout_ms = 3000;
  int leader_rebalance_ms = 10000;  // 0 disables preferred-leader election
};

class ControllerServer final : public pb::Controller::Service {
 public:
  explicit ControllerServer(ControllerConfig cfg);
  ~ControllerServer() override;

  void start();
  void wait();
  void stop();

  grpc::Status RegisterBroker(grpc::ServerContext*, const pb::RegisterBrokerRequest*,
                              pb::RegisterBrokerResponse*) override;
  grpc::Status BrokerHeartbeat(grpc::ServerContext*, const pb::BrokerHeartbeatRequest*,
                               pb::BrokerHeartbeatResponse*) override;
  grpc::Status AlterIsr(grpc::ServerContext*, const pb::AlterIsrRequest*, pb::AlterIsrResponse*) override;
  grpc::Status CreateTopic(grpc::ServerContext*, const pb::CreateTopicRequest*,
                           pb::CreateTopicResponse*) override;
  grpc::Status GetMetadata(grpc::ServerContext*, const pb::MetadataRequest*, pb::MetadataResponse*) override;
  grpc::Status JoinGroup(grpc::ServerContext*, const pb::JoinGroupRequest*, pb::JoinGroupResponse*) override;
  grpc::Status GroupHeartbeat(grpc::ServerContext*, const pb::GroupHeartbeatRequest*,
                              pb::GroupHeartbeatResponse*) override;
  grpc::Status LeaveGroup(grpc::ServerContext*, const pb::LeaveGroupRequest*, pb::LeaveGroupResponse*) override;
  grpc::Status CommitOffsets(grpc::ServerContext*, const pb::CommitOffsetsRequest*,
                             pb::CommitOffsetsResponse*) override;
  grpc::Status FetchOffsets(grpc::ServerContext*, const pb::FetchOffsetsRequest*,
                            pb::FetchOffsetsResponse*) override;
  grpc::Status DescribeGroup(grpc::ServerContext*, const pb::DescribeGroupRequest*,
                             pb::DescribeGroupResponse*) override;
  grpc::Status ListGroups(grpc::ServerContext*, const pb::ListGroupsRequest*, pb::ListGroupsResponse*) override;
  grpc::Status Status(grpc::ServerContext*, const pb::StatusRequest*, pb::StatusResponse*) override;
  grpc::Status InitProducerId(grpc::ServerContext*, const pb::InitProducerIdRequest*,
                              pb::InitProducerIdResponse*) override;

 private:
  template <class Resp>
  bool check_leader(Resp* resp);
  // Proposes `cmd`; on failure sets resp's code/hint and returns false.
  template <class Resp>
  bool propose(const pb::Command& cmd, pb::CommandResult* result, Resp* resp);

  void liveness_loop();
  void touch_broker(int32_t id);
  void touch_member(const std::string& group, const std::string& member);

  ControllerConfig cfg_;
  ControllerState state_;
  std::unique_ptr<RaftNode> raft_;
  std::unique_ptr<grpc::Server> server_;
  std::thread liveness_thread_;
  std::atomic<bool> running_{false};

  std::mutex soft_mu_;
  int64_t soft_term_ = -1;
  std::map<int32_t, int64_t> broker_seen_;
  std::map<std::pair<std::string, std::string>, int64_t> member_seen_;
  std::map<std::string, int64_t> rebalance_since_;
  // (topic, partition) -> since when its preferred replica has been ready.
  std::map<std::pair<std::string, int32_t>, int64_t> preferred_ready_since_;
};

}  // namespace elog
