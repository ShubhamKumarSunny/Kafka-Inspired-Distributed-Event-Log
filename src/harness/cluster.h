// Local cluster launcher: 3 controller (Raft) nodes + N brokers as processes,
// plus helpers the demos and benchmarks use (admin queries, EVENT parsing,
// producer / consumer tool processes).
//
// Process logs go to <dir>/logs/<name>.log, data to <dir>/data/<name>/, and
// the pids of running nodes to <dir>/pids (so `elog-cluster kill` from another
// shell can find them).
#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "harness/proc.h"

namespace elog::harness {

constexpr int kControllerBasePort = 7001;
constexpr int kBrokerBasePort = 9001;

// EVENT ts=<ms> node=<name> type=<type> k=v ...
struct Event {
  int64_t ts = 0;
  std::vector<std::pair<std::string, std::string>> kv;  // in line order, includes node and type
  std::string get(const std::string& key, const std::string& def = "") const;
  bool has(const std::string& key) const;
  const std::string type() const { return get("type"); }
};

// One partition as `elog-admin describe` reports it.
struct PartitionInfo {
  int partition = -1, leader = -1, epoch = -1;
  std::vector<int> replicas, isr;
};

struct ClusterOptions {
  std::string dir = "run/cluster";
  int brokers = 3;
  int controllers = 3;
  int broker_session_ms = 2000;
  std::vector<std::string> broker_args, controller_args;
};

class Cluster {
 public:
  explicit Cluster(ClusterOptions opts);

  const std::string& dir() const { return dir_; }
  int brokers() const { return opts_.brokers; }
  std::vector<std::string> controller_addrs() const;
  std::string controllers_flag() const;
  std::string bin(const std::string& name) const;

  // ---- node processes ("controller" | "broker", id from 1). Each returns the
  // wall-clock ms at which it acted.
  int64_t start_node(const std::string& kind, int i);
  int64_t signal_node(const std::string& kind, int i, int sig);  // SIGKILL also waits for the exit
  int64_t kill(const std::string& kind, int i);
  int64_t pause(const std::string& kind, int i);   // SIGSTOP
  int64_t resume(const std::string& kind, int i);  // SIGCONT
  int64_t restart(const std::string& kind, int i);
  void start(bool fresh);  // all nodes, then waits until every broker is registered
  void stop();             // SIGKILL tools and nodes

  // ---- elog-admin wrappers
  RunResult admin(const std::vector<std::string>& args, bool check = false, bool capture = false);
  void create_topic(const std::string& name, int partitions = 3, int rf = 3, int min_isr = 0);
  // false if the partition is offline / unknown.
  bool leader_info(const std::string& topic, int partition, int* leader, int* epoch);
  int leader_of(const std::string& topic, int partition);  // -1 if none
  std::vector<PartitionInfo> partitions(const std::string& topic);
  bool wait_full_isr(const std::string& topic, int timeout_ms = 30000);
  void dump(const std::string& topic, const std::string& path);
  std::string probe(const std::string& topic, int partition, int broker, int epoch);
  std::map<int, int64_t> committed_offsets(const std::string& group);
  int raft_leader();  // -1 if none

  // All EVENT lines from every process log, sorted by time.
  std::vector<Event> events() const;

  // Producer / consumer tools; stdout goes to logs/<log_name>.stdout.
  ProcPtr producer(const std::vector<std::string>& args, const std::string& log_name);
  ProcPtr consumer(const std::vector<std::string>& args, const std::string& log_name);

 private:
  std::vector<std::string> command(const std::string& kind, int i) const;
  std::map<std::string, pid_t> load_pids() const;
  void save_pids(const std::map<std::string, pid_t>& pids) const;
  ProcPtr tool(const std::string& binary, const std::vector<std::string>& args, const std::string& log_name);

  ClusterOptions opts_;
  std::string dir_, pidfile_;
  std::map<std::string, pid_t> children_;  // nodes started by this object
  std::vector<ProcPtr> tools_;
};

// Calls stop() when a demo / benchmark scope ends, including on exceptions.
struct StopGuard {
  Cluster& c;
  ~StopGuard() { c.stop(); }
};

}  // namespace elog::harness
