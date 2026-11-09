// Replicated state machine of the ownership service. Every mutation arrives
// as a Raft-committed pb::Command and is applied deterministically on all
// controller nodes, so leader elections, epochs, ISR changes, group
// generations and committed offsets are identical everywhere.
#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "elog.pb.h"

namespace elog {

class ControllerState {
 public:
  // Applies one committed command; returns a serialized pb::CommandResult.
  std::string apply(int64_t index, const std::string& data);

  // Raft snapshot support: the whole state, and replacing it. Serialisation
  // is deterministic (ordered maps), so equal states give equal bytes.
  std::string snapshot() const;
  void restore(const std::string& data);

  // Only the Raft leader emits EVENT lines, so each event is logged once.
  void set_event_logging(bool on) { log_events_ = on; }

  // ---- reads (all thread-safe)
  void fill_metadata(const pb::MetadataRequest& req, pb::MetadataResponse* resp) const;
  // OK and the broker's partitions, or STALE_BROKER_EPOCH.
  pb::Code broker_heartbeat(int32_t broker, int64_t broker_epoch, pb::BrokerHeartbeatResponse* resp) const;
  std::vector<std::pair<int32_t, int64_t>> alive_brokers() const;  // (id, broker_epoch)
  pb::Code check_member(const std::string& group, const std::string& member, int32_t generation) const;
  void fetch_offsets(const pb::FetchOffsetsRequest& req, pb::FetchOffsetsResponse* resp) const;
  bool describe_group(const std::string& group, pb::DescribeGroupResponse* resp) const;
  std::vector<std::string> group_names() const;

  struct MemberView {
    std::string group;
    std::string member;
    int32_t session_timeout_ms;
    bool rebalancing;
    bool rejoined;
  };
  std::vector<MemberView> members() const;

  // Partitions whose preferred replica (replicas[0]) is alive and in the ISR
  // but not the leader.
  struct Imbalanced {
    std::string topic;
    int32_t partition;
    int32_t version;
  };
  std::vector<Imbalanced> imbalanced_partitions() const;

  enum class GroupState { kEmpty, kRebalancing, kStable };

 private:
  struct Member {
    std::string id;
    std::string client;
    std::vector<std::string> topics;
    int32_t session_timeout_ms = 10000;
    bool rejoined = false;
    std::vector<std::pair<std::string, int32_t>> assignment;
  };
  struct Group {
    std::string name;
    int32_t generation = 0;
    GroupState state = GroupState::kEmpty;
    std::map<std::string, Member> members;
    std::map<std::pair<std::string, int32_t>, int64_t> offsets;
  };

  // Command handlers; mu_ held.
  void apply_register(int64_t index, const pb::CmdRegisterBroker& c, pb::CommandResult* r);
  void apply_broker_down(const pb::CmdBrokerDown& c, pb::CommandResult* r);
  void apply_create_topic(const pb::CreateTopicRequest& c, pb::CommandResult* r);
  void apply_alter_isr(const pb::AlterIsrRequest& c, pb::CommandResult* r);
  void apply_join(int64_t index, const pb::JoinGroupRequest& c, pb::CommandResult* r);
  void apply_remove_members(const pb::CmdRemoveMembers& c, pb::CommandResult* r);
  void apply_commit(const pb::CommitOffsetsRequest& c, pb::CommandResult* r);
  void apply_elect_preferred(const pb::CmdElectPreferred& c, pb::CommandResult* r);
  bool preferred_ready(const pb::PartitionState& ps) const;

  void fence_broker(int32_t broker, const std::string& reason);
  void start_rebalance(Group* g, const std::string& reason);
  void maybe_complete_rebalance(Group* g);
  void assign_partitions(Group* g);
  pb::PartitionState* find_partition(const std::string& topic, int32_t partition);
  bool broker_alive(int32_t id) const;

  mutable std::mutex mu_;
  std::atomic<bool> log_events_{false};
  std::map<int32_t, pb::BrokerInfo> brokers_;
  std::map<std::string, pb::TopicInfo> topics_;
  std::map<std::string, Group> groups_;
};

const char* group_state_name(ControllerState::GroupState s);

}  // namespace elog
