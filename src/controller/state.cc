#include "controller/state.h"

#include <algorithm>
#include <set>
#include <sstream>
#include <stdexcept>

#include "common/util.h"

namespace elog {
namespace {

bool contains(const google::protobuf::RepeatedField<int32_t>& v, int32_t x) {
  return std::find(v.begin(), v.end(), x) != v.end();
}

std::vector<int32_t> to_vec(const google::protobuf::RepeatedField<int32_t>& v) {
  return std::vector<int32_t>(v.begin(), v.end());
}

void set_isr(pb::PartitionState* ps, const std::vector<int32_t>& isr) {
  ps->clear_isr();
  for (int32_t b : isr) ps->add_isr(b);
}

bool valid_topic_name(const std::string& name) {
  if (name.empty() || name.size() > 200) return false;
  for (char c : name) {
    bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
              c == '.' || c == '_' || c == '-';
    if (!ok) return false;
  }
  return true;
}

}  // namespace

const char* group_state_name(ControllerState::GroupState s) {
  switch (s) {
    case ControllerState::GroupState::kEmpty: return "Empty";
    case ControllerState::GroupState::kRebalancing: return "Rebalancing";
    case ControllerState::GroupState::kStable: return "Stable";
  }
  return "?";
}

std::string ControllerState::apply(int64_t index, const std::string& data) {
  pb::Command cmd;
  pb::CommandResult r;
  if (!cmd.ParseFromString(data)) {
    r.set_code(pb::INVALID_REQUEST);
    return r.SerializeAsString();
  }
  std::lock_guard<std::mutex> g(mu_);
  switch (cmd.cmd_case()) {
    case pb::Command::kRegisterBroker: apply_register(index, cmd.register_broker(), &r); break;
    case pb::Command::kBrokerDown: apply_broker_down(cmd.broker_down(), &r); break;
    case pb::Command::kCreateTopic: apply_create_topic(cmd.create_topic(), &r); break;
    case pb::Command::kAlterIsr: apply_alter_isr(cmd.alter_isr(), &r); break;
    case pb::Command::kJoinGroup: apply_join(index, cmd.join_group(), &r); break;
    case pb::Command::kRemoveMembers: apply_remove_members(cmd.remove_members(), &r); break;
    case pb::Command::kCommitOffsets: apply_commit(cmd.commit_offsets(), &r); break;
    case pb::Command::kElectPreferred: apply_elect_preferred(cmd.elect_preferred(), &r); break;
    case pb::Command::kInitProducer:
      r.set_code(pb::OK);
      r.set_producer_id(index);  // Raft indexes are unique and only grow
      break;
    default: r.set_code(pb::INVALID_REQUEST);
  }
  return r.SerializeAsString();
}

// ------------------------------------------------------------ snapshots

std::string ControllerState::snapshot() const {
  std::lock_guard<std::mutex> g(mu_);
  pb::ControllerSnapshot s;
  for (const auto& b : brokers_) *s.add_brokers() = b.second;
  for (const auto& t : topics_) *s.add_topics() = t.second;
  for (const auto& [name, grp] : groups_) {
    pb::GroupSnapshot* gs = s.add_groups();
    gs->set_name(name);
    gs->set_generation(grp.generation);
    gs->set_state(int32_t(grp.state));
    for (const auto& [id, m] : grp.members) {
      pb::MemberSnapshot* ms = gs->add_members();
      ms->set_id(m.id);
      ms->set_client(m.client);
      for (const auto& t : m.topics) ms->add_topics(t);
      ms->set_session_timeout_ms(m.session_timeout_ms);
      ms->set_rejoined(m.rejoined);
      for (const auto& [topic, p] : m.assignment) {
        pb::TopicPartition* tp = ms->add_assignment();
        tp->set_topic(topic);
        tp->set_partition(p);
      }
    }
    for (const auto& [tp, off] : grp.offsets) {
      pb::OffsetEntry* o = gs->add_offsets();
      o->set_topic(tp.first);
      o->set_partition(tp.second);
      o->set_offset(off);
    }
  }
  std::string out;
  s.SerializeToString(&out);
  return out;
}

void ControllerState::restore(const std::string& data) {
  pb::ControllerSnapshot s;
  if (!s.ParseFromString(data)) throw std::runtime_error("controller snapshot does not parse");
  std::lock_guard<std::mutex> g(mu_);
  brokers_.clear();
  topics_.clear();
  groups_.clear();
  for (const auto& b : s.brokers()) brokers_[b.id()] = b;
  for (const auto& t : s.topics()) topics_[t.name()] = t;
  for (const auto& gs : s.groups()) {
    Group& grp = groups_[gs.name()];
    grp.name = gs.name();
    grp.generation = gs.generation();
    grp.state = GroupState(gs.state());
    for (const auto& ms : gs.members()) {
      Member& m = grp.members[ms.id()];
      m.id = ms.id();
      m.client = ms.client();
      m.topics.assign(ms.topics().begin(), ms.topics().end());
      m.session_timeout_ms = ms.session_timeout_ms();
      m.rejoined = ms.rejoined();
      for (const auto& tp : ms.assignment()) m.assignment.emplace_back(tp.topic(), tp.partition());
    }
    for (const auto& o : gs.offsets()) grp.offsets[{o.topic(), o.partition()}] = o.offset();
  }
}

bool ControllerState::broker_alive(int32_t id) const {
  auto it = brokers_.find(id);
  return it != brokers_.end() && it->second.alive();
}

pb::PartitionState* ControllerState::find_partition(const std::string& topic, int32_t partition) {
  auto it = topics_.find(topic);
  if (it == topics_.end() || partition < 0 || partition >= it->second.partitions_size()) return nullptr;
  return it->second.mutable_partitions(partition);
}

// ------------------------------------------------------------ brokers

void ControllerState::apply_register(int64_t index, const pb::CmdRegisterBroker& c, pb::CommandResult* r) {
  auto it = brokers_.find(c.broker_id());
  if (it != brokers_.end() && it->second.alive()) {
    // Restarted before its session expired: its old incarnation lost all
    // in-memory state, so fence it exactly as if it had failed.
    fence_broker(c.broker_id(), "re-registered");
  }
  pb::BrokerInfo& b = brokers_[c.broker_id()];
  b.set_id(c.broker_id());
  b.set_address(c.address());
  b.set_broker_epoch(index);
  b.set_alive(true);
  if (log_events_) EVENT("broker_registered") << " broker=" << c.broker_id() << " epoch=" << index;
  // Partitions that went offline with this broker as their last in-sync
  // replica can come back with it as leader.
  for (auto& t : topics_) {
    for (auto& ps : *t.second.mutable_partitions()) {
      if (ps.leader() == -1 && contains(ps.isr(), c.broker_id())) {
        ps.set_leader(c.broker_id());
        ps.set_leader_epoch(ps.leader_epoch() + 1);
        ps.set_version(ps.version() + 1);
        if (log_events_) {
          EVENT("leader_elected") << " topic=" << ps.topic() << " partition=" << ps.partition()
                                  << " leader=" << ps.leader() << " epoch=" << ps.leader_epoch()
                                  << " reason=back_online";
        }
      }
    }
  }
  r->set_code(pb::OK);
  r->set_broker_epoch(index);
}

void ControllerState::apply_broker_down(const pb::CmdBrokerDown& c, pb::CommandResult* r) {
  auto it = brokers_.find(c.broker_id());
  if (it == brokers_.end() || !it->second.alive() || it->second.broker_epoch() != c.broker_epoch()) {
    r->set_code(pb::STALE_BROKER_EPOCH);
    return;
  }
  if (log_events_) EVENT("broker_down") << " broker=" << c.broker_id() << " reason=" << c.reason();
  fence_broker(c.broker_id(), c.reason());
  r->set_code(pb::OK);
}

// Marks the broker dead, moves leadership of its partitions to another
// in-sync replica (bumping the leader epoch, which fences the old leader) and
// removes it from every ISR. A partition whose only in-sync replica was this
// broker keeps ISR={broker} with no leader: electing an out-of-sync replica
// could lose committed records ("unclean" election is never done).
void ControllerState::fence_broker(int32_t broker, const std::string& reason) {
  brokers_[broker].set_alive(false);
  for (auto& t : topics_) {
    for (auto& ps : *t.second.mutable_partitions()) {
      if (!contains(ps.replicas(), broker)) continue;
      std::vector<int32_t> isr = to_vec(ps.isr());
      std::vector<int32_t> rest;
      for (int32_t b : isr) {
        if (b != broker) rest.push_back(b);
      }
      if (ps.leader() == broker) {
        int32_t new_leader = -1;
        for (int32_t cand : ps.replicas()) {
          if (std::find(rest.begin(), rest.end(), cand) != rest.end() && broker_alive(cand)) {
            new_leader = cand;
            break;
          }
        }
        if (!rest.empty()) set_isr(&ps, rest);
        ps.set_leader(new_leader);
        ps.set_leader_epoch(ps.leader_epoch() + 1);
        ps.set_version(ps.version() + 1);
        if (log_events_) {
          EVENT(new_leader >= 0 ? "leader_elected" : "partition_offline")
              << " topic=" << ps.topic() << " partition=" << ps.partition() << " leader=" << new_leader
              << " epoch=" << ps.leader_epoch() << " isr=" << join_ints(to_vec(ps.isr()))
              << " reason=" << reason << "_broker_" << broker;
        }
      } else if (rest.size() != isr.size() && !rest.empty()) {
        set_isr(&ps, rest);
        ps.set_version(ps.version() + 1);
        if (log_events_) {
          EVENT("isr_shrink") << " topic=" << ps.topic() << " partition=" << ps.partition()
                              << " isr=" << join_ints(rest) << " reason=broker_" << broker << "_down";
        }
      }
    }
  }
}

// ------------------------------------------------------------ preferred leaders

bool ControllerState::preferred_ready(const pb::PartitionState& ps) const {
  if (ps.leader() < 0 || ps.replicas_size() == 0) return false;
  int32_t preferred = ps.replicas(0);
  return preferred != ps.leader() && broker_alive(preferred) && contains(ps.isr(), preferred);
}

std::vector<ControllerState::Imbalanced> ControllerState::imbalanced_partitions() const {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<Imbalanced> out;
  for (const auto& t : topics_) {
    for (const auto& ps : t.second.partitions()) {
      if (preferred_ready(ps)) out.push_back({ps.topic(), ps.partition(), ps.version()});
    }
  }
  return out;
}

// Clean election like a failover: the new leader is an ISR member, so it holds
// every committed record, and the epoch bump fences the old leader. Until the
// old leader hears of it (next heartbeat) it cannot commit anything the new
// leader lacks, because the new leader is in the ISR it waits for.
void ControllerState::apply_elect_preferred(const pb::CmdElectPreferred& c, pb::CommandResult* r) {
  pb::PartitionState* ps = find_partition(c.topic(), c.partition());
  if (!ps || ps->version() != c.version() || !preferred_ready(*ps)) {
    r->set_code(pb::INVALID_PARTITION_VERSION);
    return;
  }
  int32_t old_leader = ps->leader();
  ps->set_leader(ps->replicas(0));
  ps->set_leader_epoch(ps->leader_epoch() + 1);
  ps->set_version(ps->version() + 1);
  if (log_events_) {
    EVENT("leader_elected") << " topic=" << ps->topic() << " partition=" << ps->partition()
                            << " leader=" << ps->leader() << " epoch=" << ps->leader_epoch()
                            << " isr=" << join_ints(to_vec(ps->isr())) << " reason=preferred_replica_from_"
                            << old_leader;
  }
  r->set_code(pb::OK);
  *r->mutable_partition() = *ps;
}

void ControllerState::apply_create_topic(const pb::CreateTopicRequest& c, pb::CommandResult* r) {
  if (!valid_topic_name(c.name()) || c.partitions() < 1 || c.partitions() > 10000 ||
      c.replication_factor() < 1) {
    r->set_code(pb::INVALID_REQUEST);
    r->set_message("bad topic name, partition count or replication factor");
    return;
  }
  if (topics_.count(c.name())) {
    r->set_code(pb::TOPIC_ALREADY_EXISTS);
    *r->mutable_topic() = topics_[c.name()];
    return;
  }
  std::vector<int32_t> alive;
  for (const auto& b : brokers_) {
    if (b.second.alive()) alive.push_back(b.first);
  }
  if (int(alive.size()) < c.replication_factor()) {
    r->set_code(pb::NOT_ENOUGH_BROKERS);
    r->set_message("replication factor " + std::to_string(c.replication_factor()) + " but only " +
                   std::to_string(alive.size()) + " live brokers");
    return;
  }
  int32_t min_isr = c.min_isr() > 0 ? c.min_isr() : std::min(2, c.replication_factor());
  min_isr = std::min(min_isr, c.replication_factor());
  pb::TopicInfo t;
  t.set_name(c.name());
  t.set_min_isr(min_isr);
  int n = int(alive.size());
  for (int32_t p = 0; p < c.partitions(); p++) {
    pb::PartitionState* ps = t.add_partitions();
    ps->set_topic(c.name());
    ps->set_partition(p);
    for (int i = 0; i < c.replication_factor(); i++) {
      int32_t b = alive[size_t((p + i) % n)];
      ps->add_replicas(b);
      ps->add_isr(b);
    }
    ps->set_leader(ps->replicas(0));
    ps->set_leader_epoch(0);
    ps->set_version(0);
    ps->set_min_isr(min_isr);
  }
  topics_[c.name()] = t;
  if (log_events_) {
    EVENT("topic_created") << " topic=" << c.name() << " partitions=" << c.partitions()
                           << " rf=" << c.replication_factor() << " min_isr=" << min_isr;
  }
  r->set_code(pb::OK);
  *r->mutable_topic() = t;
}

void ControllerState::apply_alter_isr(const pb::AlterIsrRequest& c, pb::CommandResult* r) {
  pb::PartitionState* ps = find_partition(c.topic(), c.partition());
  if (!ps) {
    r->set_code(pb::UNKNOWN_TOPIC_OR_PARTITION);
    return;
  }
  auto b = brokers_.find(c.broker_id());
  if (b == brokers_.end() || !b->second.alive() || b->second.broker_epoch() != c.broker_epoch()) {
    r->set_code(pb::STALE_BROKER_EPOCH);
  } else if (ps->leader() != c.broker_id()) {
    r->set_code(pb::NOT_LEADER);
  } else if (ps->leader_epoch() != c.leader_epoch()) {
    r->set_code(pb::FENCED_LEADER_EPOCH);
  } else if (ps->version() != c.version()) {
    r->set_code(pb::INVALID_PARTITION_VERSION);
  } else {
    bool ok = contains(c.new_isr(), c.broker_id());
    std::set<int32_t> seen;
    for (int32_t m : c.new_isr()) {
      if (!contains(ps->replicas(), m) || !seen.insert(m).second) ok = false;
      if (!contains(ps->isr(), m) && !broker_alive(m)) ok = false;  // never add a fenced broker
    }
    if (!ok) {
      r->set_code(pb::INVALID_REQUEST);
    } else {
      std::vector<int32_t> old = to_vec(ps->isr());
      set_isr(ps, to_vec(c.new_isr()));
      ps->set_version(ps->version() + 1);
      if (log_events_) {
        EVENT(old.size() < size_t(ps->isr_size()) ? "isr_expand" : "isr_shrink")
            << " topic=" << ps->topic() << " partition=" << ps->partition()
            << " isr=" << join_ints(to_vec(ps->isr())) << " reason=leader_request";
      }
      r->set_code(pb::OK);
    }
  }
  *r->mutable_partition() = *ps;
}

// ------------------------------------------------------------ consumer groups
//
// Eager rebalance protocol. A membership change starts a rebalance: every
// member must stop fetching, commit, and call JoinGroup again. Until all have
// (or the stragglers are expelled), nobody gets new partitions, so a partition
// never has two owners. The generation bumps when the rebalance completes;
// commits carrying an older generation are rejected, which fences zombies.
// While rebalancing, members may still commit for their previous assignment.

void ControllerState::start_rebalance(Group* g, const std::string& reason) {
  g->state = GroupState::kRebalancing;
  for (auto& m : g->members) m.second.rejoined = false;
  if (log_events_) {
    EVENT("rebalance_start") << " group=" << g->name << " generation=" << g->generation
                             << " members=" << g->members.size() << " reason=" << reason;
  }
}

void ControllerState::maybe_complete_rebalance(Group* g) {
  if (g->members.empty()) {
    g->state = GroupState::kEmpty;
    return;
  }
  for (const auto& m : g->members) {
    if (!m.second.rejoined) return;
  }
  g->generation++;
  assign_partitions(g);
  g->state = GroupState::kStable;
  if (log_events_) {
    std::ostringstream a;
    for (const auto& m : g->members) {
      a << " " << m.first << "=[";
      for (size_t i = 0; i < m.second.assignment.size(); i++) {
        a << (i ? "," : "") << m.second.assignment[i].first << "-" << m.second.assignment[i].second;
      }
      a << "]";
    }
    EVENT("rebalance_done") << " group=" << g->name << " generation=" << g->generation << a.str();
  }
}

// Round-robin over (topic, partition) in sorted order, skipping members that
// are not subscribed to the topic. Deterministic: same result on every node.
void ControllerState::assign_partitions(Group* g) {
  std::set<std::string> topics;
  std::vector<std::string> ids;
  for (auto& m : g->members) {
    m.second.assignment.clear();
    ids.push_back(m.first);
    topics.insert(m.second.topics.begin(), m.second.topics.end());
  }
  size_t next = 0;
  for (const auto& t : topics) {
    auto it = topics_.find(t);
    if (it == topics_.end()) continue;
    for (int32_t p = 0; p < it->second.partitions_size(); p++) {
      for (size_t tries = 0; tries < ids.size(); tries++) {
        Member& m = g->members[ids[next % ids.size()]];
        next++;
        if (std::find(m.topics.begin(), m.topics.end(), t) != m.topics.end()) {
          m.assignment.emplace_back(t, p);
          break;
        }
      }
    }
  }
}

void ControllerState::apply_join(int64_t index, const pb::JoinGroupRequest& c, pb::CommandResult* r) {
  if (c.group().empty()) {
    r->set_code(pb::INVALID_REQUEST);
    return;
  }
  Group& g = groups_[c.group()];
  g.name = c.group();
  std::vector<std::string> topics(c.topics().begin(), c.topics().end());
  std::sort(topics.begin(), topics.end());
  std::string id = c.member_id();
  if (id.empty()) {
    id = (c.client_id().empty() ? std::string("member") : c.client_id()) + "-" + std::to_string(index);
    Member m;
    m.id = id;
    m.client = c.client_id();
    m.topics = topics;
    m.session_timeout_ms = c.session_timeout_ms() > 0 ? c.session_timeout_ms() : 10000;
    g.members[id] = m;
    start_rebalance(&g, "member_joined_" + id);
    g.members[id].rejoined = true;
    maybe_complete_rebalance(&g);
  } else {
    auto it = g.members.find(id);
    if (it == g.members.end()) {
      r->set_code(pb::UNKNOWN_MEMBER_ID);
      return;
    }
    if (it->second.topics != topics) {
      it->second.topics = topics;
      start_rebalance(&g, "subscription_changed_" + id);
      it->second.rejoined = true;
      maybe_complete_rebalance(&g);
    } else if (g.state == GroupState::kRebalancing) {
      it->second.rejoined = true;
      maybe_complete_rebalance(&g);
    }
  }
  r->set_code(pb::OK);
  pb::JoinGroupResponse* j = r->mutable_join();
  j->set_code(pb::OK);
  j->set_member_id(id);
  j->set_generation(g.generation);
  j->set_stable(g.state == GroupState::kStable);
  if (g.state == GroupState::kStable) {
    for (const auto& tp : g.members[id].assignment) {
      auto* a = j->add_assignment();
      a->set_topic(tp.first);
      a->set_partition(tp.second);
    }
  }
}

void ControllerState::apply_remove_members(const pb::CmdRemoveMembers& c, pb::CommandResult* r) {
  auto git = groups_.find(c.group());
  r->set_code(pb::OK);
  if (git == groups_.end()) return;
  Group& g = git->second;
  bool removed = false;
  for (const auto& id : c.member_ids()) {
    if (g.members.erase(id)) {
      removed = true;
      if (log_events_) {
        EVENT("member_removed") << " group=" << g.name << " member=" << id << " reason=" << c.reason();
      }
    }
  }
  if (!removed) return;
  if (g.members.empty()) {
    g.generation++;
    g.state = GroupState::kEmpty;
  } else {
    start_rebalance(&g, c.reason());
    maybe_complete_rebalance(&g);
  }
}

void ControllerState::apply_commit(const pb::CommitOffsetsRequest& c, pb::CommandResult* r) {
  Group& g = groups_[c.group()];
  g.name = c.group();
  if (c.member_id().empty()) {
    // Administrative commit (e.g. offset reset): only while nobody consumes.
    if (g.state != GroupState::kEmpty) {
      r->set_code(pb::REBALANCE_IN_PROGRESS);
      return;
    }
  } else {
    auto it = g.members.find(c.member_id());
    if (it == g.members.end()) {
      r->set_code(pb::UNKNOWN_MEMBER_ID);
      return;
    }
    if (c.generation() != g.generation) {
      r->set_code(pb::ILLEGAL_GENERATION);
      return;
    }
    for (const auto& o : c.offsets()) {
      auto tp = std::make_pair(o.topic(), o.partition());
      const auto& a = it->second.assignment;
      if (std::find(a.begin(), a.end(), tp) == a.end()) {
        r->set_code(pb::INVALID_REQUEST);
        r->set_message("partition " + o.topic() + "-" + std::to_string(o.partition()) +
                       " is not assigned to " + c.member_id());
        return;
      }
    }
  }
  for (const auto& o : c.offsets()) g.offsets[{o.topic(), o.partition()}] = o.offset();
  r->set_code(pb::OK);
}

// ------------------------------------------------------------ reads

void ControllerState::fill_metadata(const pb::MetadataRequest& req, pb::MetadataResponse* resp) const {
  std::lock_guard<std::mutex> g(mu_);
  for (const auto& b : brokers_) *resp->add_brokers() = b.second;
  if (req.topics_size() == 0) {
    for (const auto& t : topics_) *resp->add_topics() = t.second;
  } else {
    for (const auto& name : req.topics()) {
      auto it = topics_.find(name);
      if (it != topics_.end()) *resp->add_topics() = it->second;
    }
  }
  resp->set_code(pb::OK);
}

pb::Code ControllerState::broker_heartbeat(int32_t broker, int64_t broker_epoch,
                                           pb::BrokerHeartbeatResponse* resp) const {
  std::lock_guard<std::mutex> g(mu_);
  auto it = brokers_.find(broker);
  if (it == brokers_.end() || !it->second.alive() || it->second.broker_epoch() != broker_epoch) {
    return pb::STALE_BROKER_EPOCH;
  }
  for (const auto& b : brokers_) {
    if (b.second.alive()) *resp->add_brokers() = b.second;
  }
  for (const auto& t : topics_) {
    for (const auto& ps : t.second.partitions()) {
      if (contains(ps.replicas(), broker)) *resp->add_partitions() = ps;
    }
  }
  return pb::OK;
}

std::vector<std::pair<int32_t, int64_t>> ControllerState::alive_brokers() const {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<std::pair<int32_t, int64_t>> out;
  for (const auto& b : brokers_) {
    if (b.second.alive()) out.emplace_back(b.first, b.second.broker_epoch());
  }
  return out;
}

pb::Code ControllerState::check_member(const std::string& group, const std::string& member,
                                       int32_t generation) const {
  std::lock_guard<std::mutex> g(mu_);
  auto git = groups_.find(group);
  if (git == groups_.end() || !git->second.members.count(member)) return pb::UNKNOWN_MEMBER_ID;
  if (git->second.state == GroupState::kRebalancing) return pb::REBALANCE_IN_PROGRESS;
  if (git->second.generation != generation) return pb::ILLEGAL_GENERATION;
  return pb::OK;
}

void ControllerState::fetch_offsets(const pb::FetchOffsetsRequest& req, pb::FetchOffsetsResponse* resp) const {
  std::lock_guard<std::mutex> g(mu_);
  auto git = groups_.find(req.group());
  for (const auto& tp : req.partitions()) {
    auto* o = resp->add_offsets();
    o->set_topic(tp.topic());
    o->set_partition(tp.partition());
    int64_t off = -1;
    if (git != groups_.end()) {
      auto it = git->second.offsets.find({tp.topic(), tp.partition()});
      if (it != git->second.offsets.end()) off = it->second;
    }
    o->set_offset(off);
  }
  resp->set_code(pb::OK);
}

bool ControllerState::describe_group(const std::string& group, pb::DescribeGroupResponse* resp) const {
  std::lock_guard<std::mutex> g(mu_);
  auto git = groups_.find(group);
  if (git == groups_.end()) return false;
  const Group& gr = git->second;
  resp->set_group(gr.name);
  resp->set_state(group_state_name(gr.state));
  resp->set_generation(gr.generation);
  for (const auto& m : gr.members) {
    auto* gm = resp->add_members();
    gm->set_member_id(m.first);
    gm->set_client_id(m.second.client);
    for (const auto& t : m.second.topics) gm->add_topics(t);
    gm->set_rejoined(m.second.rejoined);
    for (const auto& tp : m.second.assignment) {
      auto* a = gm->add_assignment();
      a->set_topic(tp.first);
      a->set_partition(tp.second);
    }
  }
  for (const auto& o : gr.offsets) {
    auto* e = resp->add_offsets();
    e->set_topic(o.first.first);
    e->set_partition(o.first.second);
    e->set_offset(o.second);
  }
  return true;
}

std::vector<std::string> ControllerState::group_names() const {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<std::string> out;
  for (const auto& gr : groups_) out.push_back(gr.first);
  return out;
}

std::vector<ControllerState::MemberView> ControllerState::members() const {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<MemberView> out;
  for (const auto& gr : groups_) {
    for (const auto& m : gr.second.members) {
      out.push_back({gr.first, m.first, m.second.session_timeout_ms,
                     gr.second.state == GroupState::kRebalancing, m.second.rejoined});
    }
  }
  return out;
}

}  // namespace elog
