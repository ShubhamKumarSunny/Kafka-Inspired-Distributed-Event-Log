// In-process cluster: 3 controller nodes + 3 brokers on localhost.
#include <map>
#include <memory>
#include <set>

#include "broker/broker.h"
#include "client/consumer.h"
#include "client/producer.h"
#include "controller/controller.h"
#include "test_util.h"

namespace elog {
namespace {

class ClusterTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::map<int32_t, std::string> peers;
    for (int i = 1; i <= 3; i++) {
      peers[i] = "127.0.0.1:" + std::to_string(17200 + i);
      ctl_addrs.push_back(peers[i]);
    }
    for (int i = 1; i <= 3; i++) {
      ControllerConfig cfg;
      cfg.raft.id = i;
      cfg.raft.peers = peers;
      cfg.raft.data_dir = fresh_dir("ctl" + std::to_string(i));
      cfg.raft.election_timeout_min_ms = 150;
      cfg.raft.election_timeout_max_ms = 300;
      cfg.raft.heartbeat_ms = 30;
      cfg.listen_address = peers[i];
      cfg.broker_session_timeout_ms = 1000;
      controllers.push_back(std::make_unique<ControllerServer>(cfg));
      controllers.back()->start();
    }
    for (int i = 1; i <= 3; i++) start_broker(i, fresh_dir("broker" + std::to_string(i)));
    admin = std::make_unique<ControllerClient>(ctl_addrs);
    ASSERT_TRUE(wait_until([&] { return alive_brokers() == 3; }, 10000));
  }

  void TearDown() override {
    brokers.clear();
    controllers.clear();
  }

  void start_broker(int id, const std::string& dir) {
    BrokerConfig cfg;
    cfg.id = id;
    cfg.listen_address = "127.0.0.1:" + std::to_string(17300 + id);
    cfg.advertised_address = cfg.listen_address;
    cfg.data_dir = dir;
    cfg.controllers = ctl_addrs;
    cfg.heartbeat_ms = 100;
    cfg.session_timeout_ms = 1000;
    cfg.replica_fetch_wait_ms = 200;
    broker_dirs[id] = dir;
    brokers[id] = std::make_unique<BrokerServer>(cfg);
    brokers[id]->start();
  }

  pb::MetadataResponse metadata() {
    pb::MetadataResponse md;
    admin->call(&pb::Controller::Stub::GetMetadata, pb::MetadataRequest(), &md);
    return md;
  }

  int alive_brokers() {
    int n = 0;
    auto md = metadata();
    for (const auto& b : md.brokers()) n += b.alive();
    return n;
  }

  bool full_isr(const std::string& topic) {
    auto md = metadata();
    for (const auto& t : md.topics()) {
      if (t.name() != topic) continue;
      for (const auto& p : t.partitions()) {
        if (p.leader() < 0 || p.isr_size() != p.replicas_size()) return false;
      }
      return true;
    }
    return false;
  }

  std::vector<std::string> ctl_addrs;
  std::vector<std::unique_ptr<ControllerServer>> controllers;
  std::map<int, std::unique_ptr<BrokerServer>> brokers;
  std::map<int, std::string> broker_dirs;
  std::unique_ptr<ControllerClient> admin;
};

struct Acked {
  int32_t partition;
  int64_t offset;
};

TEST_F(ClusterTest, ProduceConsumeAcrossLeaderFailure) {
  pb::CreateTopicRequest ct;
  ct.set_name("t");
  ct.set_partitions(3);
  ct.set_replication_factor(3);
  pb::CreateTopicResponse ctr;
  ASSERT_TRUE(admin->call(&pb::Controller::Stub::CreateTopic, ct, &ctr));
  ASSERT_EQ(ctr.code(), pb::OK);
  ASSERT_TRUE(wait_until([&] { return full_isr("t"); }, 10000));

  std::mutex mu;
  std::map<int64_t, Acked> acked;  // seq -> where it was acknowledged
  int failures = 0;
  {
    ProducerConfig pc;
    pc.acks = -1;
    pc.batch_records = 100;
    Producer producer(ctl_addrs, pc);
    auto send_range = [&](int64_t from, int64_t to) {
      for (int64_t i = from; i < to; i++) {
        producer.send("t", "k" + std::to_string(i % 10), std::to_string(i), [&, i](pb::Code c, int32_t p, int64_t o) {
          std::lock_guard<std::mutex> g(mu);
          if (c == pb::OK) acked[i] = {p, o};
          else failures++;
        });
      }
      producer.flush();
    };
    send_range(0, 3000);
    // Kill the leader of partition 0 and keep producing.
    int32_t victim = metadata().topics(0).partitions(0).leader();
    brokers[victim]->stop();
    brokers.erase(victim);
    send_range(3000, 6000);
    auto md = metadata();
    EXPECT_NE(md.topics(0).partitions(0).leader(), victim);
    EXPECT_GT(md.topics(0).partitions(0).leader_epoch(), 0);
    // Bring it back: it rejoins as a follower and catches up.
    start_broker(victim, broker_dirs[victim]);
    send_range(6000, 7000);
  }
  EXPECT_EQ(failures, 0);
  ASSERT_EQ(acked.size(), 7000u);
  ASSERT_TRUE(wait_until([&] { return full_isr("t"); }, 15000));

  ConsumerConfig cc;
  cc.group = "g";
  cc.topics = {"t"};
  Consumer consumer(ctl_addrs, cc);
  std::map<std::pair<int32_t, int64_t>, int64_t> seen;  // (partition, offset) -> seq
  std::set<int64_t> seen_seqs;
  std::map<std::string, int64_t> max_seq_per_key;
  int64_t deadline = mono_ms() + 20000;
  while (seen.size() < 7000 && mono_ms() < deadline) {
    for (const auto& r : consumer.poll(200)) {
      int64_t seq = std::stoll(r.value);
      seen[{r.partition, r.offset}] = seq;
      if (seen_seqs.insert(seq).second) {  // first delivery: must follow every earlier seq of its key
        auto it = max_seq_per_key.find(r.key);
        if (it != max_seq_per_key.end()) {
          EXPECT_GT(seq, it->second) << "key " << r.key;
        }
        max_seq_per_key[r.key] = std::max(seq, it == max_seq_per_key.end() ? seq : it->second);
      }
    }
  }
  // Idempotent retries across the failover left exactly one copy of each record.
  for (int64_t end = mono_ms() + 1000; mono_ms() < end;) {
    for (const auto& r : consumer.poll(100)) seen[{r.partition, r.offset}] = std::stoll(r.value);
  }
  EXPECT_EQ(seen.size(), 7000u);
  // Every acknowledged record is readable at exactly the acknowledged offset.
  for (const auto& a : acked) {
    auto it = seen.find({a.second.partition, a.second.offset});
    ASSERT_NE(it, seen.end()) << "seq " << a.first << " missing";
    EXPECT_EQ(it->second, a.first);
  }
  consumer.close();
}

// The case idempotence exists for: the leader appended a batch and the
// follower copied it, but the acknowledgement was lost and the leader died.
// The producer retries the same batch on the new leader, which must answer
// with the original offsets instead of appending a second copy.
TEST_F(ClusterTest, IdempotentRetryAfterLeaderFailover) {
  pb::CreateTopicRequest ct;
  ct.set_name("idem");
  ct.set_partitions(1);
  ct.set_replication_factor(3);
  pb::CreateTopicResponse ctr;
  ASSERT_TRUE(admin->call(&pb::Controller::Stub::CreateTopic, ct, &ctr));
  ASSERT_TRUE(wait_until([&] { return full_isr("idem"); }, 10000));
  pb::InitProducerIdResponse pid;
  ASSERT_TRUE(admin->call(&pb::Controller::Stub::InitProducerId, pb::InitProducerIdRequest(), &pid));
  ASSERT_GT(pid.producer_id(), 0);

  pb::ProduceRequest req;
  req.set_topic("idem");
  req.set_partition(0);
  req.set_acks(-1);
  req.set_timeout_ms(3000);
  req.set_producer_id(pid.producer_id());
  req.set_base_sequence(0);
  for (int i = 0; i < 5; i++) {
    auto* r = req.add_records();
    r->set_key("k");
    r->set_value("v" + std::to_string(i));
  }
  auto produce = [&](pb::ProduceResponse* resp) {
    auto md = metadata();
    const auto& ps = md.topics(0).partitions(0);
    std::string addr;
    for (const auto& b : md.brokers())
      if (b.id() == ps.leader()) addr = b.address();
    req.set_leader_epoch(ps.leader_epoch());
    auto stub = pb::Broker::NewStub(make_channel(addr));
    grpc::ClientContext ctx;
    set_deadline_ms(&ctx, 5000);
    return stub->Produce(&ctx, req, resp).ok() && resp->code() == pb::OK;
  };
  pb::ProduceResponse first, again, after_failover;
  // Brokers learn about a new partition on their next heartbeat.
  ASSERT_TRUE(wait_until([&] { return produce(&first); }, 5000));
  ASSERT_TRUE(produce(&again));  // plain retry on the same leader
  EXPECT_EQ(again.base_offset(), first.base_offset());

  int32_t victim = metadata().topics(0).partitions(0).leader();
  brokers[victim]->stop();
  brokers.erase(victim);
  ASSERT_TRUE(wait_until([&] {
    auto ps = metadata().topics(0).partitions(0);
    return ps.leader() >= 0 && ps.leader() != victim;
  }, 10000));
  ASSERT_TRUE(wait_until([&] { return produce(&after_failover); }, 10000));
  EXPECT_EQ(after_failover.base_offset(), first.base_offset());
  EXPECT_EQ(after_failover.high_watermark(), 5);  // still one copy

  req.set_base_sequence(5);  // the next batch is new
  pb::ProduceResponse next;
  ASSERT_TRUE(produce(&next));
  EXPECT_EQ(next.base_offset(), 5);
}

TEST_F(ClusterTest, ConsumerGroupRebalanceAndResume) {
  pb::CreateTopicRequest ct;
  ct.set_name("r");
  ct.set_partitions(4);
  ct.set_replication_factor(2);
  pb::CreateTopicResponse ctr;
  ASSERT_TRUE(admin->call(&pb::Controller::Stub::CreateTopic, ct, &ctr));
  ASSERT_TRUE(wait_until([&] { return full_isr("r"); }, 10000));
  {
    Producer producer(ctl_addrs, ProducerConfig{});
    for (int i = 0; i < 2000; i++) producer.send("r", "k" + std::to_string(i), std::to_string(i), nullptr);
    producer.flush();
  }
  ConsumerConfig cc;
  cc.group = "rg";
  cc.topics = {"r"};
  cc.session_timeout_ms = 2000;
  cc.heartbeat_ms = 200;
  std::set<int64_t> got;
  {
    Consumer c1(ctl_addrs, cc);
    while (got.size() < 500) {
      for (const auto& r : c1.poll(200)) got.insert(std::stoll(r.value));
    }
    EXPECT_EQ(c1.assignment().size(), 4u);
    c1.commit_sync();
  }  // c1 closes: commits and leaves
  // Two members, each polled from its own thread (a rebalance needs both to
  // rejoin). Ownership is checked at the coordinator, the source of truth.
  Consumer c2(ctl_addrs, cc), c3(ctl_addrs, cc);
  std::mutex mu;
  std::atomic<bool> done{false};
  int64_t deadline = mono_ms() + 20000;
  auto run = [&](Consumer* c) {
    while (!done && mono_ms() < deadline) {
      auto recs = c->poll(100);
      std::lock_guard<std::mutex> g(mu);
      for (const auto& r : recs) got.insert(std::stoll(r.value));
    }
  };
  std::thread t2(run, &c2), t3(run, &c3);
  pb::DescribeGroupResponse group;
  wait_until([&] {
    {
      std::lock_guard<std::mutex> g(mu);
      if (got.size() < 2000) return false;
    }
    pb::DescribeGroupRequest req;
    req.set_group("rg");
    group.Clear();
    admin->call(&pb::Controller::Stub::DescribeGroup, req, &group);
    if (group.state() != "Stable" || group.members_size() != 2) return false;
    for (const auto& m : group.members()) {
      if (m.assignment_size() == 0) return false;
    }
    return true;
  }, 20000);
  done = true;
  t2.join();
  t3.join();
  EXPECT_EQ(got.size(), 2000u);  // resumed from committed offsets, nothing skipped
  ASSERT_EQ(group.members_size(), 2);
  std::set<int32_t> owned;
  size_t total = 0;
  for (const auto& m : group.members()) {
    for (const auto& tp : m.assignment()) {
      owned.insert(tp.partition());
      total++;
    }
  }
  EXPECT_EQ(owned.size(), 4u);  // complete
  EXPECT_EQ(total, 4u);         // and disjoint: exactly one owner per partition
}

}  // namespace
}  // namespace elog
