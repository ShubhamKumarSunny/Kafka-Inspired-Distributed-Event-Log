// elog-controller: one node of the 3-node Raft ownership service.
//
//   elog-controller --id=1 --peers=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
//                   --data=data/controller-1 [--listen=0.0.0.0:7001] [--broker-session-ms=2000]
//                   [--leader-rebalance-ms=10000]
#include <cstdio>
#include <cstdlib>
#include <iostream>

#include "common/util.h"
#include "controller/controller.h"

namespace elog {

int tool_main(int argc, char** argv) {
  Flags f(argc, argv);
  if (!f.has("id") || !f.has("peers")) {
    std::cerr << "usage: elog-controller --id=N --peers=1=host:port,2=host:port,3=host:port --data=DIR\n"
                 "       [--listen=ADDR] [--broker-session-ms=2000] [--rebalance-timeout-ms=10000]\n"
                 "       [--leader-rebalance-ms=10000] (0: never move leaders back to preferred replicas)\n"
                 "       [--snapshot-entries=1000] (Raft log entries between snapshots; 0: never compact)\n"
                 "       [--snapshot-keep=100] (entries kept behind a snapshot for lagging followers)\n"
                 "       [--election-min-ms=400] [--election-max-ms=800] [--raft-heartbeat-ms=80]\n";
    return 2;
  }
  ControllerConfig cfg;
  cfg.raft.id = int32_t(f.get_int("id", 1));
  for (const auto& p : split(f.get("peers"), ',')) {
    auto eq = p.find('=');
    if (eq == std::string::npos) {
      std::cerr << "bad --peers entry: " << p << "\n";
      return 2;
    }
    cfg.raft.peers[std::atoi(p.substr(0, eq).c_str())] = p.substr(eq + 1);
  }
  if (!cfg.raft.peers.count(cfg.raft.id)) {
    std::cerr << "--peers must include this node's id\n";
    return 2;
  }
  cfg.raft.data_dir = f.get("data", "data/controller-" + std::to_string(cfg.raft.id));
  cfg.raft.election_timeout_min_ms = int(f.get_int("election-min-ms", 400));
  cfg.raft.election_timeout_max_ms = int(f.get_int("election-max-ms", 800));
  cfg.raft.heartbeat_ms = int(f.get_int("raft-heartbeat-ms", 80));
  cfg.raft.snapshot_threshold = f.get_int("snapshot-entries", 1000);
  cfg.raft.snapshot_keep = f.get_int("snapshot-keep", 100);
  std::string own = cfg.raft.peers[cfg.raft.id];
  cfg.listen_address = f.get("listen", "0.0.0.0:" + own.substr(own.rfind(':') + 1));
  cfg.broker_session_timeout_ms = int(f.get_int("broker-session-ms", 2000));
  cfg.rebalance_timeout_ms = int(f.get_int("rebalance-timeout-ms", 10000));
  cfg.leader_rebalance_ms = int(f.get_int("leader-rebalance-ms", 10000));

  log_init("controller-" + std::to_string(cfg.raft.id));
  ControllerServer server(cfg);
  server.start();
  server.wait();
  return 0;
}

}  // namespace elog

int main(int argc, char** argv) { return elog::tool_main(argc, argv); }
