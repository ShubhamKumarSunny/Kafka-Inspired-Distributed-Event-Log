#include <map>
#include <memory>
#include <mutex>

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
    Node* raw = n.get();
    n->raft = std::make_unique<RaftNode>(cfg, [raw](int64_t, const std::string& data) {
      std::lock_guard<std::mutex> g(raw->mu);
      raw->applied.push_back(data);
      return "ok:" + data;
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

  std::map<int, std::string> peers, dirs;
  std::map<int, std::unique_ptr<Node>> nodes;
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
