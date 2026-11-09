// elog-broker: hosts partition replicas.
//
//   elog-broker --id=1 --listen=127.0.0.1:9001 --data=data/broker-1
//               --controllers=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
#include <iostream>

#include "broker/broker.h"
#include "common/util.h"

namespace elog {

int tool_main(int argc, char** argv) {
  Flags f(argc, argv);
  if (!f.has("id") || !f.has("listen") || !f.has("controllers")) {
    std::cerr << "usage: elog-broker --id=N --listen=HOST:PORT --controllers=A,B,C [--data=DIR]\n"
                 "       [--advertise=HOST:PORT] [--session-ms=2000] [--heartbeat-ms=200]\n"
                 "       [--replica-lag-ms=3000] [--segment-bytes=67108864] [--fsync=interval|each]\n"
                 "       [--flush-ms=1000]\n";
    return 2;
  }
  BrokerConfig cfg;
  cfg.id = int32_t(f.get_int("id", 1));
  cfg.listen_address = f.get("listen");
  std::string adv = cfg.listen_address;
  if (adv.rfind("0.0.0.0:", 0) == 0) adv = "127.0.0.1:" + adv.substr(8);
  cfg.advertised_address = f.get("advertise", adv);
  cfg.data_dir = f.get("data", "data/broker-" + std::to_string(cfg.id));
  cfg.controllers = split(f.get("controllers"), ',');
  cfg.session_timeout_ms = int(f.get_int("session-ms", 2000));
  cfg.heartbeat_ms = int(f.get_int("heartbeat-ms", 200));
  cfg.replica_lag_ms = int(f.get_int("replica-lag-ms", 3000));
  cfg.flush_interval_ms = int(f.get_int("flush-ms", 1000));
  cfg.replica_fetch_wait_ms = int(f.get_int("replica-fetch-wait-ms", 500));
  cfg.log.segment_bytes = f.get_int("segment-bytes", 64ll << 20);
  cfg.log.fsync_each_append = f.get("fsync", "interval") == "each";

  log_init("broker-" + std::to_string(cfg.id));
  BrokerServer server(cfg);
  server.start();
  server.wait();
  return 0;
}

}  // namespace elog

int main(int argc, char** argv) { return elog::tool_main(argc, argv); }
