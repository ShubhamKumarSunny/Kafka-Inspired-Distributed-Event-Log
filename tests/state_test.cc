#include <set>

#include "controller/state.h"
#include "test_util.h"

namespace elog {
namespace {

class StateTest : public ::testing::Test {
 protected:
  pb::CommandResult apply(const pb::Command& c) {
    pb::CommandResult r;
    r.ParseFromString(sm.apply(++index, c.SerializeAsString()));
    return r;
  }
  int64_t register_broker(int32_t id) {
    pb::Command c;
    c.mutable_register_broker()->set_broker_id(id);
    c.mutable_register_broker()->set_address("b" + std::to_string(id));
    return apply(c).broker_epoch();
  }
  pb::CommandResult broker_down(int32_t id, int64_t epoch) {
    pb::Command c;
    c.mutable_broker_down()->set_broker_id(id);
    c.mutable_broker_down()->set_broker_epoch(epoch);
    return apply(c);
  }
  pb::CommandResult create(const std::string& name, int parts, int rf) {
    pb::Command c;
    c.mutable_create_topic()->set_name(name);
    c.mutable_create_topic()->set_partitions(parts);
    c.mutable_create_topic()->set_replication_factor(rf);
    return apply(c);
  }
  pb::PartitionState partition(const std::string& topic, int p) {
    pb::MetadataRequest req;
    req.add_topics(topic);
    pb::MetadataResponse resp;
    sm.fill_metadata(req, &resp);
    return resp.topics(0).partitions(p);
  }
  pb::JoinGroupResponse join(const std::string& group, const std::string& member, const std::string& client = "c") {
    pb::Command c;
    c.mutable_join_group()->set_group(group);
    c.mutable_join_group()->set_member_id(member);
    c.mutable_join_group()->set_client_id(client);
    c.mutable_join_group()->add_topics("t");
    auto r = apply(c);
    pb::JoinGroupResponse j = r.join();
    j.set_code(r.code());
    return j;
  }
  pb::Code commit(const std::string& member, int gen, int partition, int64_t offset) {
    pb::Command c;
    auto* co = c.mutable_commit_offsets();
    co->set_group("g");
    co->set_member_id(member);
    co->set_generation(gen);
    auto* o = co->add_offsets();
    o->set_topic("t");
    o->set_partition(partition);
    o->set_offset(offset);
    return apply(c).code();
  }

  ControllerState sm;
  int64_t index = 0;
};

TEST_F(StateTest, CreateTopicSpreadsLeaders) {
  for (int b = 1; b <= 3; b++) register_broker(b);
  EXPECT_EQ(create("t", 3, 3).code(), pb::OK);
  std::set<int32_t> leaders;
  for (int p = 0; p < 3; p++) {
    auto ps = partition("t", p);
    EXPECT_EQ(ps.replicas_size(), 3);
    EXPECT_EQ(ps.isr_size(), 3);
    EXPECT_EQ(ps.leader(), ps.replicas(0));
    EXPECT_EQ(ps.min_isr(), 2);
    leaders.insert(ps.leader());
  }
  EXPECT_EQ(leaders.size(), 3u);
  EXPECT_EQ(create("t", 3, 3).code(), pb::TOPIC_ALREADY_EXISTS);
  EXPECT_EQ(create("u", 1, 4).code(), pb::NOT_ENOUGH_BROKERS);
  EXPECT_EQ(create("bad/name", 1, 1).code(), pb::INVALID_REQUEST);
}

TEST_F(StateTest, LeaderFailoverBumpsEpochAndKeepsIsr) {
  int64_t e1 = register_broker(1);
  register_broker(2);
  register_broker(3);
  create("t", 1, 3);
  auto before = partition("t", 0);
  ASSERT_EQ(before.leader(), 1);
  // Wrong broker epoch (an old incarnation) is ignored.
  EXPECT_EQ(broker_down(1, e1 + 100).code(), pb::STALE_BROKER_EPOCH);
  EXPECT_EQ(broker_down(1, e1).code(), pb::OK);
  auto after = partition("t", 0);
  EXPECT_EQ(after.leader(), 2);  // next in-sync replica in replica order
  EXPECT_EQ(after.leader_epoch(), before.leader_epoch() + 1);
  EXPECT_GT(after.version(), before.version());
  EXPECT_EQ(after.isr_size(), 2);
}

TEST_F(StateTest, NoUncleanElectionAndBackOnline) {
  int64_t e1 = register_broker(1);
  int64_t e2 = register_broker(2);
  create("t", 1, 2);
  broker_down(2, e2);  // follower dies: ISR {1}
  EXPECT_EQ(partition("t", 0).isr_size(), 1);
  broker_down(1, e1);  // last in-sync replica dies: offline, ISR keeps it
  auto off = partition("t", 0);
  EXPECT_EQ(off.leader(), -1);
  ASSERT_EQ(off.isr_size(), 1);
  EXPECT_EQ(off.isr(0), 1);
  register_broker(2);  // out-of-sync replica returns: must NOT become leader
  EXPECT_EQ(partition("t", 0).leader(), -1);
  register_broker(1);  // the in-sync one returns
  auto on = partition("t", 0);
  EXPECT_EQ(on.leader(), 1);
  EXPECT_GT(on.leader_epoch(), off.leader_epoch());
}

TEST_F(StateTest, RestartBeforeSessionExpiryFencesOldIncarnation) {
  register_broker(1);
  register_broker(2);
  register_broker(3);
  create("t", 1, 3);
  int32_t epoch = partition("t", 0).leader_epoch();
  register_broker(1);  // leader restarted quickly
  auto ps = partition("t", 0);
  EXPECT_NE(ps.leader(), 1);
  EXPECT_EQ(ps.leader_epoch(), epoch + 1);
}

TEST_F(StateTest, PreferredLeaderReturnsOnlyWhenInSync) {
  int64_t e1 = register_broker(1);
  register_broker(2);
  int64_t e3 = register_broker(3);
  (void)e3;
  create("t", 1, 3);
  broker_down(1, e1);  // failover: leader 2, ISR {2,3}
  int64_t e2 = 2;      // broker 2 registered at index 2
  auto elect = [&](int32_t version) {
    pb::Command c;
    c.mutable_elect_preferred()->set_topic("t");
    c.mutable_elect_preferred()->set_partition(0);
    c.mutable_elect_preferred()->set_version(version);
    return apply(c).code();
  };
  register_broker(1);  // back, but not yet in sync
  auto ps = partition("t", 0);
  ASSERT_EQ(ps.leader(), 2);
  EXPECT_TRUE(sm.imbalanced_partitions().empty());
  EXPECT_EQ(elect(ps.version()), pb::INVALID_PARTITION_VERSION);  // preferred replica not in the ISR

  pb::Command c;  // leader 2 re-adds the caught-up broker 1
  auto* a = c.mutable_alter_isr();
  a->set_broker_id(2);
  a->set_broker_epoch(e2);
  a->set_topic("t");
  a->set_partition(0);
  a->set_leader_epoch(ps.leader_epoch());
  a->set_version(ps.version());
  for (int32_t b : {2, 3, 1}) a->add_new_isr(b);
  ASSERT_EQ(apply(c).code(), pb::OK);
  ps = partition("t", 0);
  ASSERT_EQ(sm.imbalanced_partitions().size(), 1u);
  EXPECT_EQ(sm.imbalanced_partitions()[0].version, ps.version());

  EXPECT_EQ(elect(ps.version() - 1), pb::INVALID_PARTITION_VERSION);  // decided on a stale state
  EXPECT_EQ(elect(ps.version()), pb::OK);
  auto moved = partition("t", 0);
  EXPECT_EQ(moved.leader(), 1);
  EXPECT_EQ(moved.leader_epoch(), ps.leader_epoch() + 1);  // fences leader 2
  EXPECT_EQ(moved.isr_size(), 3);
  EXPECT_TRUE(sm.imbalanced_partitions().empty());
  EXPECT_EQ(elect(moved.version()), pb::INVALID_PARTITION_VERSION);  // nothing left to do
}

TEST_F(StateTest, AlterIsrValidation) {
  int64_t e1 = register_broker(1);
  register_broker(2);
  int64_t e3 = register_broker(3);
  create("t", 1, 3);
  auto ps = partition("t", 0);
  auto alter = [&](int32_t broker, int64_t bepoch, int32_t lepoch, int32_t version, std::vector<int32_t> isr) {
    pb::Command c;
    auto* a = c.mutable_alter_isr();
    a->set_broker_id(broker);
    a->set_broker_epoch(bepoch);
    a->set_topic("t");
    a->set_partition(0);
    a->set_leader_epoch(lepoch);
    a->set_version(version);
    for (int32_t b : isr) a->add_new_isr(b);
    return apply(c).code();
  };
  EXPECT_EQ(alter(3, e3, ps.leader_epoch(), ps.version(), {1, 3}), pb::NOT_LEADER);
  EXPECT_EQ(alter(1, e1, ps.leader_epoch() - 1, ps.version(), {1, 3}), pb::FENCED_LEADER_EPOCH);
  EXPECT_EQ(alter(1, e1 + 1, ps.leader_epoch(), ps.version(), {1, 3}), pb::STALE_BROKER_EPOCH);
  EXPECT_EQ(alter(1, e1, ps.leader_epoch(), ps.version(), {2, 3}), pb::INVALID_REQUEST);  // must keep leader
  EXPECT_EQ(alter(1, e1, ps.leader_epoch(), ps.version(), {1, 3}), pb::OK);
  EXPECT_EQ(alter(1, e1, ps.leader_epoch(), ps.version(), {1}), pb::INVALID_PARTITION_VERSION);
  broker_down(2, 2);  // broker 2 (registered at index 2) is now fenced
  ps = partition("t", 0);
  EXPECT_EQ(alter(1, e1, ps.leader_epoch(), ps.version(), {1, 2, 3}), pb::INVALID_REQUEST);
}

TEST_F(StateTest, RebalanceGivesExclusiveOwnershipAndFencesOldGeneration) {
  for (int b = 1; b <= 3; b++) register_broker(b);
  create("t", 4, 3);
  auto a = join("g", "", "a");
  ASSERT_TRUE(a.stable());
  EXPECT_EQ(a.generation(), 1);
  EXPECT_EQ(a.assignment_size(), 4);
  EXPECT_EQ(commit(a.member_id(), 1, 0, 10), pb::OK);

  auto b = join("g", "", "b");  // starts a rebalance
  EXPECT_FALSE(b.stable());
  EXPECT_EQ(sm.check_member("g", a.member_id(), 1), pb::REBALANCE_IN_PROGRESS);
  // During the rebalance a may still commit what it processed under gen 1.
  EXPECT_EQ(commit(a.member_id(), 1, 1, 20), pb::OK);
  EXPECT_EQ(commit(b.member_id(), 1, 1, 20), pb::INVALID_REQUEST);  // b owns nothing yet

  auto a2 = join("g", a.member_id());  // a rejoins: everyone has, rebalance completes
  ASSERT_TRUE(a2.stable());
  EXPECT_EQ(a2.generation(), 2);
  auto b2 = join("g", b.member_id());
  ASSERT_TRUE(b2.stable());
  std::set<int32_t> owned;
  for (const auto& tp : a2.assignment()) EXPECT_TRUE(owned.insert(tp.partition()).second);
  for (const auto& tp : b2.assignment()) EXPECT_TRUE(owned.insert(tp.partition()).second);
  EXPECT_EQ(owned.size(), 4u);  // disjoint and complete
  EXPECT_EQ(a2.assignment_size(), 2);

  // A zombie still using generation 1 is fenced.
  EXPECT_EQ(commit(a.member_id(), 1, a2.assignment(0).partition(), 99), pb::ILLEGAL_GENERATION);
  EXPECT_EQ(commit(a.member_id(), 2, a2.assignment(0).partition(), 99), pb::OK);

  pb::FetchOffsetsRequest fr;
  fr.set_group("g");
  for (int p = 0; p < 2; p++) {
    auto* tp = fr.add_partitions();
    tp->set_topic("t");
    tp->set_partition(p);
  }
  pb::FetchOffsetsResponse fo;
  sm.fetch_offsets(fr, &fo);
  EXPECT_EQ(fo.offsets(0).offset(), a2.assignment(0).partition() == 0 ? 99 : 10);
  EXPECT_EQ(fo.offsets(1).offset(), a2.assignment(0).partition() == 1 ? 99 : 20);

  // b leaves: rebalance, a takes everything in generation 3.
  pb::Command leave;
  leave.mutable_remove_members()->set_group("g");
  leave.mutable_remove_members()->add_member_ids(b.member_id());
  apply(leave);
  auto a3 = join("g", a.member_id());
  ASSERT_TRUE(a3.stable());
  EXPECT_EQ(a3.generation(), 3);
  EXPECT_EQ(a3.assignment_size(), 4);
  EXPECT_EQ(join("g", b.member_id()).code(), pb::UNKNOWN_MEMBER_ID);
}

TEST_F(StateTest, ApplyIsDeterministic) {
  // Two replicas applying the same log end in the same state.
  ControllerState other;
  std::vector<std::string> log;
  auto rec = [&](const pb::Command& c) { log.push_back(c.SerializeAsString()); };
  for (int b = 1; b <= 3; b++) {
    pb::Command c;
    c.mutable_register_broker()->set_broker_id(b);
    rec(c);
  }
  pb::Command ct;
  ct.mutable_create_topic()->set_name("t");
  ct.mutable_create_topic()->set_partitions(5);
  ct.mutable_create_topic()->set_replication_factor(2);
  rec(ct);
  pb::Command down;
  down.mutable_broker_down()->set_broker_id(2);
  down.mutable_broker_down()->set_broker_epoch(2);
  rec(down);
  for (const char* client : {"x", "y", "z"}) {
    pb::Command j;
    j.mutable_join_group()->set_group("g");
    j.mutable_join_group()->set_client_id(client);
    j.mutable_join_group()->add_topics("t");
    rec(j);
  }
  for (size_t i = 0; i < log.size(); i++) {
    EXPECT_EQ(sm.apply(int64_t(i + 1), log[i]), other.apply(int64_t(i + 1), log[i]));
  }
  pb::MetadataResponse m1, m2;
  sm.fill_metadata(pb::MetadataRequest(), &m1);
  other.fill_metadata(pb::MetadataRequest(), &m2);
  EXPECT_EQ(m1.SerializeAsString(), m2.SerializeAsString());
  pb::DescribeGroupResponse g1, g2;
  sm.describe_group("g", &g1);
  other.describe_group("g", &g2);
  EXPECT_EQ(g1.SerializeAsString(), g2.SerializeAsString());
}

TEST_F(StateTest, SnapshotRestoreContinuesIdentically) {
  for (int b = 1; b <= 3; b++) register_broker(b);
  create("t", 4, 3);
  auto j1 = join("g", "", "c1");
  auto j2 = join("g", "", "c2");
  join("g", j1.member_id(), "c1");  // both rejoin: generation completes
  join("g", j2.member_id(), "c2");
  auto d = [&](ControllerState& s) {
    pb::DescribeGroupResponse r;
    s.describe_group("g", &r);
    return r;
  };
  auto desc = d(sm);
  ASSERT_GT(desc.members_size(), 0);
  int gen = desc.generation();
  for (const auto& m : desc.members()) {
    if (m.assignment_size() > 0) commit(m.member_id(), gen, m.assignment(0).partition(), 42);
  }

  std::string snap = sm.snapshot();
  ControllerState restored;
  restored.restore(snap);
  EXPECT_EQ(restored.snapshot(), snap);  // nothing lost or reordered
  EXPECT_EQ(d(restored).SerializeAsString(), d(sm).SerializeAsString());

  // Both continue from the same log and stay identical (indexes matter:
  // broker epochs and producer ids come from them).
  pb::Command next;
  next.mutable_register_broker()->set_broker_id(4);
  std::string data = next.SerializeAsString();
  EXPECT_EQ(sm.apply(index + 1, data), restored.apply(index + 1, data));
  EXPECT_EQ(sm.snapshot(), restored.snapshot());
}

}  // namespace
}  // namespace elog
