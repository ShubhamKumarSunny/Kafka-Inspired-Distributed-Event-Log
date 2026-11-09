// elog-cluster: run a local cluster (3 controllers + N brokers) as processes.
//
//   elog-cluster start [--brokers=3] [--dir=run/cluster] [--fresh] [--session-ms=2000]
//   elog-cluster stop | status
//   elog-cluster kill broker 2        (SIGKILL)
//   elog-cluster pause broker 2       (SIGSTOP; undo with 'resume')
//   elog-cluster restart broker 2
#include <cstdio>
#include <cstdlib>
#include <exception>

#include "common/util.h"
#include "harness/cluster.h"

namespace elog::harness {

int usage() {
  std::fprintf(stderr,
               "usage: elog-cluster start [--brokers=3] [--dir=run/cluster] [--fresh] [--session-ms=2000]\n"
               "       elog-cluster stop | status\n"
               "       elog-cluster kill|pause|resume|restart controller|broker ID\n");
  return 2;
}

int cluster_main(int argc, char** argv) {
  Flags flags(argc, argv);
  auto& args = flags.positional();
  if (args.empty()) return usage();
  ClusterOptions o;
  o.dir = flags.get("dir", "run/cluster");
  o.brokers = static_cast<int>(flags.get_int("brokers", 3));
  o.broker_session_ms = static_cast<int>(flags.get_int("session-ms", 2000));
  Cluster c(o);
  const std::string& cmd = args[0];
  if (cmd == "start") {
    c.start(flags.has("fresh"));
    std::printf("cluster up: %s\n", c.controllers_flag().c_str());
  } else if (cmd == "stop") {
    c.stop();
  } else if (cmd == "status") {
    c.admin({"status"});
    c.admin({"brokers"});
  } else if ((cmd == "kill" || cmd == "pause" || cmd == "resume" || cmd == "restart") && args.size() == 3) {
    int id = std::atoi(args[2].c_str());
    int64_t t = cmd == "kill"    ? c.kill(args[1], id)
                : cmd == "pause" ? c.pause(args[1], id)
                : cmd == "resume" ? c.resume(args[1], id)
                                  : c.restart(args[1], id);
    if (t < 0) {
      std::fprintf(stderr, "%s-%s is not running\n", args[1].c_str(), args[2].c_str());
      return 1;
    }
  } else {
    return usage();
  }
  return 0;
}

}  // namespace elog::harness

int main(int argc, char** argv) {
  elog::harness::init(argv[0]);
  try {
    return elog::harness::cluster_main(argc, argv);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "elog-cluster: %s\n", e.what());
    return 1;
  }
}
