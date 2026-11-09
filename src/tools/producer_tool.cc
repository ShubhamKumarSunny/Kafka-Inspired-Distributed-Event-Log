// elog-producer: workload generator, acknowledgement logger and throughput
// benchmark.
//
//   elog-producer --controllers=A,B,C --topic=T [--count=N | --duration-s=S] [--rate=R]
//                 [--keys=K] [--size=BYTES] [--acks=-1|1] [--batch=500] [--linger-ms=2]
//                 [--ack-log=FILE] [--id=p1] [--report-ms=1000] [--idempotence=true|false]
//
// Record i has key "k<i % K>" and value "<id>:<key>:<i>:<padding>", so a
// consumer can recover (key, seq) and check per-key order. Every acknowledged
// record is logged as "ack,seq,key,partition,offset,send_ms,ack_ms"; failures
// as "fail,seq,key,partition,code". The log starts with "producer,<id>,<topic>"
// so the checker can tell producers apart. A JSON summary goes to stdout.
#include <algorithm>
#include <atomic>
#include <csignal>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <mutex>
#include <thread>

#include "client/producer.h"
#include "common/util.h"

namespace elog {

namespace {
std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }
}  // namespace

int tool_main(int argc, char** argv) {
  Flags f(argc, argv);
  if (!f.has("topic")) {
    std::cerr << "usage: elog-producer --topic=T [--controllers=A,B,C] [--count=N|--duration-s=S] [--rate=R]\n"
                 "       [--keys=K] [--size=B] [--acks=-1|1] [--batch=N] [--linger-ms=MS] [--ack-log=FILE] [--id=ID]\n";
    return 2;
  }
  log_init("producer-" + f.get("id", "p1"), Level::WARN);
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  std::string topic = f.get("topic");
  std::string id = f.get("id", "p1");
  int64_t count = f.get_int("count", 0);
  double duration_s = f.get_double("duration-s", 0);
  if (count <= 0 && duration_s <= 0) count = 100000;
  double rate = f.get_double("rate", 0);
  int64_t keys = f.get_int("keys", 100);
  size_t size = size_t(f.get_int("size", 100));
  int report_ms = int(f.get_int("report-ms", 1000));

  ProducerConfig pc;
  pc.acks = int(f.get_int("acks", -1));
  pc.batch_records = int(f.get_int("batch", 500));
  pc.linger_ms = int(f.get_int("linger-ms", 2));
  pc.request_timeout_ms = int(f.get_int("request-timeout-ms", 2000));
  pc.delivery_timeout_ms = int(f.get_int("delivery-timeout-ms", 60000));
  pc.max_queued = size_t(f.get_int("max-queued", 200000));
  pc.idempotence = f.get_bool("idempotence", true);
  Producer producer(split(f.get("controllers", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"), ','), pc);

  std::mutex log_mu;
  std::ofstream ack_log;
  if (f.has("ack-log")) {
    ack_log.open(f.get("ack-log"), std::ios::out | std::ios::trunc);
    ack_log << "producer," << id << "," << topic << "\n";
  }
  std::atomic<int64_t> acked{0}, failed{0}, sent{0};
  std::vector<float> latencies;
  latencies.reserve(size_t(count > 0 ? count : 1000000));

  std::atomic<bool> reporter_stop{false};
  std::thread reporter([&] {
    int64_t last = 0, t0 = mono_ms(), tl = t0;
    while (!reporter_stop) {
      for (int slept = 0; slept < report_ms && !reporter_stop; slept += 50) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      if (reporter_stop) break;
      int64_t now = mono_ms(), a = acked;
      std::fprintf(stderr, "[%s] t=%.1fs sent=%lld acked=%lld failed=%lld rate=%.0f rec/s retries=%lld\n",
                   id.c_str(), (now - t0) / 1000.0, (long long)sent.load(), (long long)a,
                   (long long)failed.load(), (a - last) * 1000.0 / std::max<int64_t>(1, now - tl),
                   (long long)producer.retries.load());
      last = a;
      tl = now;
    }
  });

  int64_t start = mono_ms();
  std::string pad(size, 'x');
  for (int64_t i = 0; !g_stop; i++) {
    if (count > 0 && i >= count) break;
    if (duration_s > 0 && mono_ms() - start >= int64_t(duration_s * 1000)) break;
    if (rate > 0) {
      int64_t due = start + int64_t(double(i) * 1000.0 / rate);
      int64_t wait = due - mono_ms();
      if (wait > 0) std::this_thread::sleep_for(std::chrono::milliseconds(wait));
    }
    std::string key = keys > 0 ? "k" + std::to_string(i % keys) : "";
    std::string value = id + ":" + key + ":" + std::to_string(i) + ":";
    if (value.size() < size) value.append(pad, 0, size - value.size());
    int64_t send_ms = now_ms();
    producer.send(topic, key, std::move(value), [&, i, key, send_ms](pb::Code code, int32_t p, int64_t off) {
      int64_t ack_ms = now_ms();
      std::lock_guard<std::mutex> g(log_mu);
      if (code == pb::OK) {
        acked++;
        latencies.push_back(float(ack_ms - send_ms));
        if (ack_log.is_open()) {
          ack_log << "ack," << i << "," << key << "," << p << "," << off << "," << send_ms << "," << ack_ms << "\n";
        }
      } else {
        failed++;
        if (ack_log.is_open()) ack_log << "fail," << i << "," << key << "," << p << "," << pb::Code_Name(code) << "\n";
      }
    });
    sent++;
  }
  producer.flush();
  double secs = (mono_ms() - start) / 1000.0;
  reporter_stop = true;
  reporter.join();
  producer.close();
  {
    std::lock_guard<std::mutex> g(log_mu);
    if (ack_log.is_open()) ack_log.flush();
  }
  std::sort(latencies.begin(), latencies.end());
  auto pct = [&](double q) { return latencies.empty() ? 0.0 : double(latencies[size_t(q * (latencies.size() - 1))]); };
  double rps = acked / std::max(secs, 1e-9);
  std::printf("{\"tool\":\"producer\",\"id\":\"%s\",\"topic\":\"%s\",\"sent\":%lld,\"acked\":%lld,\"failed\":%lld,"
              "\"seconds\":%.3f,\"records_per_sec\":%.1f,\"mb_per_sec\":%.3f,\"record_bytes\":%zu,\"acks\":%d,"
              "\"batch\":%d,\"latency_p50_ms\":%.1f,\"latency_p99_ms\":%.1f,\"latency_max_ms\":%.1f,\"retries\":%lld,"
              "\"idempotent\":%s,\"producer_id\":%lld}\n",
              id.c_str(), topic.c_str(), (long long)sent.load(), (long long)acked.load(), (long long)failed.load(),
              secs, rps, rps * double(size) / 1e6, size, pc.acks, pc.batch_records, pct(0.5), pct(0.99), pct(1.0),
              (long long)producer.retries.load(), pc.idempotence ? "true" : "false",
              (long long)producer.producer_id());
  return failed > 0 ? 1 : 0;
}

}  // namespace elog

int main(int argc, char** argv) { return elog::tool_main(argc, argv); }
