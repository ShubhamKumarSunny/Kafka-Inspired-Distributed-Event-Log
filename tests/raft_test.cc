#include <map>
#include <memory>
#include <mutex>
#include <thread>

#include "common/grpc_util.h"
#include "raft/raft.h"
#include "test_util.h"

namespace elog {
namespace {

struct Node {
  std::unique_ptr<RaftNode> raft;
  std::unique_ptr<grpc::Server> server;
  std::mutex mu;
  std::vector<std::string> applied;

  std::vector<std::string> snapshot() {
    std::lock_guard<std::mutex> g(mu);
    return applied;
  }
};

class RaftTest : public ::testing::Test {
 protected:
  void SetUp() override {
    for (int i = 1; i <= 3; i++) {
      peers[i] = "127.0.0.1:" + std::to_string(17100 + i);
      dirs[i] = fresh_dir("raft" + std::to_string(i));
    }
    for (int i = 1; i <= 3; i++) start(i);
  }
  void TearDown() override {
    for (int i = 1; i <= 3; i++) stop(i);
  }

  void start(int i) {
    auto n = std::make_unique<Node>();
    RaftConfig cfg;
    cfg.id = i;
    cfg.peers = peers;
    cfg.data_dir = dirs[i];
    cfg.election_timeout_min_ms = 150;
    cfg.election_timeout_max_ms = 300;
    cfg.heartbeat_ms = 30;
    cfg.snapshot_threshold = snapshot_threshold;
    cfg.snapshot_keep = 2;
    Node* raw = n.get();
    n->raft = std::make_unique<RaftNode>(
        cfg,
        [raw](int64_t, const std::string& data) {
          std::lock_guard<std::mutex> g(raw->mu);
          raw->applied.push_back(data);
          return "ok:" + data;
        },
        [raw] {  // state machine snapshot: the applied sequence
          std::lock_guard<std::mutex> g(raw->mu);
          std::string s;
          for (const auto& a : raw->applied) s += a + "\n";
          return s;
        },
        [raw](const std::string& data) {
          std::lock_guard<std::mutex> g(raw->mu);
          raw->applied = split(data, '\n');
        });
    n->raft->start();
    n->server = start_server(peers[i], {n->raft->service()});
    nodes[i] = std::move(n);
  }

  void stop(int i) {
    if (!nodes[i]) return;
    nodes[i]->server->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(100));
    nodes[i]->raft->stop();
    nodes[i].reset();
  }

  int leader() {
    int found = -1;
    wait_until([&] {
      for (auto& n : nodes) {
        if (n.second && n.second->raft->is_ready_leader()) {
          found = n.first;
          return true;
        }
      }
      return false;
    }, 5000);
    return found;
  }

  pb::StatusResponse status(int i) {
    pb::StatusResponse s;
    nodes[i]->raft->fill_status(&s);
    return s;
  }

  std::map<int, std::string> peers, dirs;
  std::map<int, std::unique_ptr<Node>> nodes;
  int64_t snapshot_threshold = 0;
};

TEST_F(RaftTest, ElectsOneLeaderReplicatesAndSurvivesLeaderLoss) {
  int l = leader();
  ASSERT_GT(l, 0);
  for (auto& n : nodes) {
    if (n.first != l) {
      std::string out;
      EXPECT_EQ(n.second->raft->propose("x", 500, &out), RaftNode::ProposeStatus::kNotLeader);
    }
  }
  std::vector<std::string> expected;
  for (int i = 0; i < 20; i++) {
    std::string out, v = "a" + std::to_string(i);
    ASSERT_EQ(nodes[l]->raft->propose(v, 2000, &out), RaftNode::ProposeStatus::kOk);
    EXPECT_EQ(out, "ok:" + v);
    expected.push_back(v);
  }
  for (auto& n : nodes) {
    EXPECT_TRUE(wait_until([&] { return n.second->snapshot() == expected; }, 3000)) << "node " << n.first;
  }

  stop(l);
  int l2 = leader();
  ASSERT_GT(l2, 0);
  ASSERT_NE(l2, l);
  for (int i = 0; i < 10; i++) {
    std::string out, v = "b" + std::to_string(i);
    ASSERT_EQ(nodes[l2]->raft->propose(v, 2000, &out), RaftNode::ProposeStatus::kOk);
    expected.push_back(v);
  }
  // The old leader restarts from its disk and catches up to the same sequence.
  start(l);
  for (auto& n : nodes) {
    EXPECT_TRUE(wait_until([&] { return n.second->snapshot() == expected; }, 5000)) << "node " << n.first;
  }
}

TEST_F(RaftTest, SnapshotsCompactTheLogAndCatchUpALaggingFollower) {
  for (int i = 1; i <= 3; i++) {
    stop(i);
    dirs[i] = fresh_dir("raft-snap" + std::to_string(i));
  }
  snapshot_threshold = 10;
  for (int i = 1; i <= 3; i++) start(i);
  int l = leader();
  ASSERT_GT(l, 0);
  std::vector<std::string> expected;
  auto propose = [&](int node, const std::string& prefix, int n) {
    for (int i = 0; i < n; i++) {
      std::string out, v = prefix + std::to_string(i);
      ASSERT_EQ(nodes[node]->raft->propose(v, 2000, &out), RaftNode::ProposeStatus::kOk);
      expected.push_back(v);
    }
  };
  propose(l, "a", 30);
  for (auto& n : nodes) {
    ASSERT_TRUE(wait_until([&] { return n.second->snapshot() == expected; }, 3000)) << "node " << n.first;
    EXPECT_TRUE(wait_until([&] { return status(n.first).snapshot_index() >= 10; }, 3000));
    EXPECT_GT(status(n.first).first_log_index(), 1);  // the log really was compacted
  }

  // A follower misses more entries than the leader keeps in its log.
  int f = l == 1 ? 2 : 1;
  int64_t f_last = status(f).last_log_index();
  stop(f);
  propose(l, "b", 40);
  ASSERT_GT(status(l).first_log_index(), f_last + 1);
  start(f);  // restores its own snapshot, then gets the leader's via InstallSnapshot
  EXPECT_TRUE(wait_until([&] { return nodes[f]->snapshot() == expected; }, 5000));
  EXPECT_GT(status(f).snapshot_index(), f_last);

  // A full restart rebuilds the state from snapshot + log.
  stop(l);
  start(l);
  EXPECT_TRUE(wait_until([&] { return nodes[l]->snapshot() == expected; }, 5000));
  int l2 = leader();
  ASSERT_GT(l2, 0);
  propose(l2, "c", 5);
  for (auto& n : nodes) {
    EXPECT_TRUE(wait_until([&] { return n.second->snapshot() == expected; }, 5000)) << "node " << n.first;
  }
}

// Pre-Vote: a follower that restarts (and may time out before the leader's
// heartbeats reach it again) must not force the healthy leader out.
TEST_F(RaftTest, RejoiningNodeDoesNotDisruptTheLeader) {
  int l = leader();
  ASSERT_GT(l, 0);
  std::string out;
  ASSERT_EQ(nodes[l]->raft->propose("x", 2000, &out), RaftNode::ProposeStatus::kOk);
  int64_t term = status(l).term();
  for (int round = 0; round < 3; round++) {
    int f = l % 3 + 1;
    stop(f);
    std::this_thread::sleep_for(std::chrono::milliseconds(700));  // > election timeout
    start(f);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    EXPECT_TRUE(nodes[l]->raft->is_ready_leader()) << "round " << round;
    EXPECT_EQ(status(l).term(), term) << "round " << round;
  }
}

TEST_F(RaftTest, NoProgressWithoutMajority) {
  int l = leader();
  ASSERT_GT(l, 0);
  for (int i = 1; i <= 3; i++) {
    if (i != l) stop(i);
  }
  std::string out;
  EXPECT_NE(nodes[l]->raft->propose("lonely", 800, &out), RaftNode::ProposeStatus::kOk);
}

}  // namespace
}  // namespace elog
