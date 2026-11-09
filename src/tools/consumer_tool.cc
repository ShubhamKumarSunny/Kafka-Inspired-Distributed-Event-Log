// elog-consumer: group consumer that logs every record it processes.
//
//   elog-consumer --group=G --topics=T1,T2 --id=c1 [--controllers=A,B,C] [--log=FILE]
//                 [--process-us=0] [--max-records=N] [--idle-exit-ms=MS] [--duration-s=S]
//                 [--session-ms=6000] [--commit-interval-ms=1000]
//
// Log lines (the checker reads them):
//   rec,<id>,<generation>,<topic>,<partition>,<offset>,<key>,<seq>,<ts_ms>
//   assign,<id>,<generation>,<topic-p;topic-p;...>,<ts_ms>
//   revoke,<id>,<generation>,<topic-p;...>,<ts_ms>
// The log is flushed before every poll(), i.e. before the offsets of those
// records can be committed, so a kill -9 never loses a processed record's line.
#include <atomic>
#include <csignal>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <thread>

#include "client/consumer.h"
#include "common/util.h"

namespace elog {

namespace {
std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

std::string tps(const std::vector<TP>& v) {
  std::string s;
  for (const auto& tp : v) s += (s.empty() ? "" : ";") + tp.first + "-" + std::to_string(tp.second);
  return s;
}
}  // namespace

int tool_main(int argc, char** argv) {
  Flags f(argc, argv);
  if (!f.has("group") || !f.has("topics")) {
    std::cerr << "usage: elog-consumer --group=G --topics=T [--id=c1] [--log=FILE] [--process-us=0]\n"
                 "       [--max-records=N] [--idle-exit-ms=MS] [--duration-s=S] [--session-ms=6000]\n";
    return 2;
  }
  std::string id = f.get("id", "c1");
  log_init("consumer-" + id, Level::WARN);
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  ConsumerConfig cc;
  cc.group = f.get("group");
  cc.client_id = id;
  cc.topics = split(f.get("topics"), ',');
  cc.session_timeout_ms = int(f.get_int("session-ms", 6000));
  cc.heartbeat_ms = int(f.get_int("heartbeat-ms", std::max<int64_t>(100, cc.session_timeout_ms / 6)));
  cc.auto_commit_interval_ms = int(f.get_int("commit-interval-ms", 1000));
  cc.reset_to_earliest = f.get("reset", "earliest") == "earliest";
  cc.max_poll_records = int(f.get_int("max-poll-records", 500));
  int64_t process_us = f.get_int("process-us", 0);
  int64_t max_records = f.get_int("max-records", 0);
  int64_t idle_exit_ms = f.get_int("idle-exit-ms", 0);
  double duration_s = f.get_double("duration-s", 0);

  std::ofstream log;
  if (f.has("log")) log.open(f.get("log"), std::ios::out | std::ios::app);

  Consumer consumer(split(f.get("controllers", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"), ','), cc);
  consumer.on_assigned = [&](int32_t gen, const std::vector<TP>& a) {
    std::fprintf(stderr, "[%s] generation %d assigned [%s]\n", id.c_str(), gen, tps(a).c_str());
    if (log.is_open()) log << "assign," << id << "," << gen << "," << tps(a) << "," << now_ms() << "\n" << std::flush;
  };
  consumer.on_revoked = [&](int32_t gen, const std::vector<TP>& a) {
    std::fprintf(stderr, "[%s] generation %d revoked [%s]\n", id.c_str(), gen, tps(a).c_str());
    if (log.is_open()) log << "revoke," << id << "," << gen << "," << tps(a) << "," << now_ms() << "\n" << std::flush;
  };

  int64_t start = mono_ms(), last_record = mono_ms(), total = 0, last_report = mono_ms(), at_report = 0;
  while (!g_stop) {
    if (max_records > 0 && total >= max_records) break;
    if (duration_s > 0 && mono_ms() - start >= int64_t(duration_s * 1000)) break;
    if (idle_exit_ms > 0 && total > 0 && mono_ms() - last_record > idle_exit_ms) break;
    if (log.is_open()) log.flush();  // before poll() may commit what we logged
    auto records = consumer.poll(200);
    for (const auto& r : records) {
      // value = "<producer>:<key>:<seq>:<padding>"
      std::string seq = "-1";
      auto a = r.value.find(':');
      auto b = a == std::string::npos ? a : r.value.find(':', a + 1);
      auto c = b == std::string::npos ? b : r.value.find(':', b + 1);
      if (c != std::string::npos) seq = r.value.substr(b + 1, c - b - 1);
      if (log.is_open()) {
        log << "rec," << id << "," << consumer.generation() << "," << r.topic << "," << r.partition << ","
            << r.offset << "," << r.key << "," << seq << "," << now_ms() << "\n";
      }
      if (process_us > 0) std::this_thread::sleep_for(std::chrono::microseconds(process_us));
      total++;
    }
    if (!records.empty()) last_record = mono_ms();
    if (mono_ms() - last_report >= 1000) {
      std::fprintf(stderr, "[%s] consumed=%lld rate=%.0f rec/s generation=%d\n", id.c_str(), (long long)total,
                   (total - at_report) * 1000.0 / std::max<int64_t>(1, mono_ms() - last_report), consumer.generation());
      last_report = mono_ms();
      at_report = total;
    }
  }
  if (log.is_open()) log.flush();
  double secs = (mono_ms() - start) / 1000.0;
  consumer.close();
  std::printf("{\"tool\":\"consumer\",\"id\":\"%s\",\"records\":%lld,\"seconds\":%.3f,\"records_per_sec\":%.1f}\n",
              id.c_str(), (long long)total, secs, total / std::max(secs, 1e-9));
  return 0;
}

}  // namespace elog

int main(int argc, char** argv) { return elog::tool_main(argc, argv); }
