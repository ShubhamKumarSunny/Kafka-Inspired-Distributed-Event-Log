// elog-bench: throughput sweeps and leader-failover recovery time.
//
//   elog-bench throughput [--reps=3] [--quick]
//   elog-bench recovery   [--trials=3] [--sessions=1000,2000,4000]
//   elog-bench plot       re-draw results/bench/*.svg from the JSON
//
// Throughput: one producer process, acks=all unless stated, 100-byte values,
// 1000 keys; each configuration runs on a fresh cluster, repeated --reps
// times on fresh topics (the median is reported). Sweeps: partition count, replication factor
// (and acks=1), batch size, record size, fsync policy, idempotence off;
// plus consumer throughput.
//
// Recovery: the leader of partition 0 is killed (SIGKILL) under a 5000 rec/s
// load; time to the first committed write on the new leader is split into
// detection (session timeout), election (Raft commit + broker learns its role)
// and catch-up (followers fetch from the new leader, HW passes the write).
//
// Results: results/bench/{throughput,recovery}.json and .svg.
#include <signal.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "common/util.h"
#include "harness/analysis.h"
#include "harness/cluster.h"
#include "harness/plot.h"

namespace fs = std::filesystem;

namespace elog::harness {

namespace {

std::string out_dir() { return root() + "/results/bench"; }

struct Config {
  std::string sweep;
  int partitions, rf, acks, batch, size;
  int64_t records;
  bool idempotent = true;
};

Json produce(Cluster& c, const std::string& topic, const Config& cfg) {
  auto p = c.producer({"--topic=" + topic, "--count=" + std::to_string(cfg.records),
                       "--batch=" + std::to_string(cfg.batch), "--acks=" + std::to_string(cfg.acks),
                       "--size=" + std::to_string(cfg.size), "--keys=1000", "--report-ms=600000", "--id=bench",
                       std::string("--idempotence=") + (cfg.idempotent ? "true" : "false")},
                      "bench-producer");
  return tool_summary(p->communicate());
}

Json consume(Cluster& c, const std::string& topic, const std::string& path) {
  fs::remove(path);
  auto p = c.consumer({"--group=bench-" + topic, "--topics=" + topic, "--id=bench", "--log=" + path,
                       "--idle-exit-ms=1500", "--max-poll-records=5000"},
                      "bench-consumer");
  p->wait();
  std::vector<int64_t> ts;
  std::ifstream f(path);
  std::string line;
  while (std::getline(f, line)) {
    if (f.eof()) break;
    if (line.compare(0, 4, "rec,") == 0) ts.push_back(std::atoll(line.substr(line.rfind(',') + 1).c_str()));
  }
  Json r = Json::object();
  double secs = ts.empty() ? 1e-3 : std::max(1e-3, (ts.back() - ts.front()) / 1000.0);
  r["records"] = ts.size();
  r["seconds"] = secs;
  r["records_per_sec"] = ts.size() / secs;
  return r;
}

void plot_all() {
  std::string t = out_dir() + "/throughput.json", r = out_dir() + "/recovery.json";
  if (fs::exists(t)) plot_throughput(read_json(t), out_dir() + "/throughput.svg");
  if (fs::exists(r)) plot_recovery(read_json(r), out_dir() + "/recovery.svg");
}

void throughput(int reps, bool quick) {
  int64_t n = quick ? 100000 : 400000;
  std::vector<Config> configs;
  for (int p : {1, 2, 3, 6, 12}) configs.push_back({"partitions", p, 3, -1, 500, 100, n});
  for (int rf : {1, 2, 3}) configs.push_back({"replication", 6, rf, -1, 500, 100, n});
  configs.push_back({"replication", 6, 3, 1, 500, 100, n});
  configs.push_back({"idempotence", 6, 3, -1, 500, 100, n, false});
  for (int b : {1, 10, 100, 500, 2000})
    configs.push_back({"batch", 6, 3, -1, b, 100, std::min<int64_t>(n, (quick ? 5000 : 20000) * int64_t(b))});
  for (int s : {100, 1000, 10000})
    configs.push_back({"record_size", 6, 3, -1, s < 10000 ? 500 : 50, s, std::max<int64_t>(20000, n * 100 / s)});
  configs.push_back({"fsync", 6, 3, -1, 500, 100, n});
  fs::create_directories(out_dir());
  Json results = Json::array();

  // A fresh cluster per configuration, so that no configuration runs on a
  // cluster weighed down by the topics of the ones before it.
  for (size_t i = 0; i < configs.size(); i++) {
    const Config& cfg = configs[i];
    std::string fsync = cfg.sweep == "fsync" ? "each" : "interval";
    ClusterOptions o;
    o.dir = root() + "/run/bench";
    o.broker_args = {"--fsync=" + fsync};
    Cluster c(o);
    c.start(true);
    StopGuard guard{c};
    std::vector<double> rps, p50, p99;
    Json runs = Json::array();
    for (int r = 0; r < reps; r++) {
      std::string topic = "bench-" + std::to_string(i) + "-" + std::to_string(r);
      c.create_topic(topic, cfg.partitions, cfg.rf, std::min(2, cfg.rf));
      Json s = produce(c, topic, cfg);
      rps.push_back(s.get("records_per_sec").num());
      p50.push_back(s.get("latency_p50_ms").num());
      p99.push_back(s.get("latency_p99_ms").num());
      runs.push(s.get("records_per_sec").num());
      sleep_ms(500);
    }
    double m = median(rps);
    Json res = Json::object();
    res["sweep"] = cfg.sweep;
    res["partitions"] = cfg.partitions;
    res["rf"] = cfg.rf;
    res["acks"] = cfg.acks;
    res["batch"] = cfg.batch;
    res["size"] = cfg.size;
    res["records"] = cfg.records;
    res["fsync"] = fsync;
    res["idempotent"] = cfg.idempotent;
    res["records_per_sec"] = m;
    res["mb_per_sec"] = m * cfg.size / 1e6;
    res["latency_p50_ms"] = median(p50);
    res["latency_p99_ms"] = median(p99);
    res["runs"] = runs;
    std::printf("%-12s P=%-3d RF=%d acks=%-3d batch=%-5d size=%-6d fsync=%-9s %11.0f rec/s %7.1f MB/s  "
                "p50=%.0fms p99=%.0fms\n",
                cfg.sweep.c_str(), cfg.partitions, cfg.rf, cfg.acks, cfg.batch, cfg.size, fsync.c_str(), m,
                m * cfg.size / 1e6, median(p50), median(p99));
    results.push(res);
    if (cfg.sweep == "partitions" && cfg.partitions == 6) {
      // Consumer throughput: one consumer reading this configuration's first topic.
      Json cres = consume(c, "bench-" + std::to_string(i) + "-0", c.dir() + "/bench-consume.csv");
      cres["sweep"] = "consumer";
      cres["partitions"] = 6;
      cres["rf"] = 3;
      cres["size"] = 100;
      std::printf("consumer     P=6 one consumer: %.0f rec/s (%lld records)\n", cres.get("records_per_sec").num(),
                  (long long)cres.get("records").i64());
      results.push(cres);
    }
  }
  write_json(out_dir() + "/throughput.json", results);
  std::printf("wrote %s/throughput.json\n", out_dir().c_str());
}

void recovery(int trials, const std::vector<int>& sessions) {
  fs::create_directories(out_dir());
  Json results = Json::array();
  for (int session : sessions) {
    for (int t = 0; t < trials; t++) {
      ClusterOptions o;
      o.dir = root() + "/run/bench-recovery";
      o.broker_session_ms = session;
      Cluster c(o);
      c.start(true);
      StopGuard guard{c};
      c.create_topic("rec", 3, 3);
      std::string acks = c.dir() + "/acks.csv";
      fs::remove(acks);
      auto prod = c.producer({"--topic=rec", "--duration-s=" + std::to_string(3 + session / 1000.0 + 4),
                              "--rate=5000", "--keys=30", "--ack-log=" + acks, "--id=p1"},
                             "producer");
      sleep_s(3);
      int victim = c.leader_of("rec", 0);
      int64_t t_fail = c.kill("broker", victim);
      prod->wait();
      Json r = recovery_breakdown(c.events(), acks, "rec", 0, victim, t_fail);
      r["session_ms"] = session;
      r["trial"] = t;
      auto show = [&](const char* k) {
        return r.has(k) ? std::to_string(r.get(k).i64()) : std::string("None");
      };
      std::printf("session=%dms trial=%d: detection=%s election=%s catchup=%s total=%s ms\n", session, t,
                  show("detection_ms").c_str(), show("election_ms").c_str(), show("catchup_ms").c_str(),
                  show("total_ms").c_str());
      results.push(r);
    }
  }
  write_json(out_dir() + "/recovery.json", results);
  std::printf("wrote %s/recovery.json\n", out_dir().c_str());
}

int usage() {
  std::fprintf(stderr,
               "usage: elog-bench throughput [--reps=3] [--quick]\n"
               "       elog-bench recovery [--trials=3] [--sessions=1000,2000,4000]\n"
               "       elog-bench plot\n");
  return 2;
}

}  // namespace

int bench_main(int argc, char** argv) {
  Flags flags(argc, argv);
  if (flags.positional().empty()) return usage();
  const std::string& what = flags.positional()[0];
  if (what != "throughput" && what != "recovery" && what != "all" && what != "plot") return usage();
  if (what == "throughput" || what == "all")
    throughput(static_cast<int>(flags.get_int("reps", 3)), flags.has("quick"));
  if (what == "recovery" || what == "all") {
    std::vector<int> sessions;
    for (auto& s : split(flags.get("sessions", "1000,2000,4000"), ',')) sessions.push_back(std::atoi(s.c_str()));
    recovery(static_cast<int>(flags.get_int("trials", 3)), sessions);
  }
  plot_all();
  return 0;
}

}  // namespace elog::harness

int main(int argc, char** argv) {
  elog::harness::init(argv[0]);
  try {
    return elog::harness::bench_main(argc, argv);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "elog-bench: %s\n", e.what());
    return 1;
  }
}
