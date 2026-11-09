#include "harness/check.h"

#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <map>
#include <set>
#include <stdexcept>
#include <tuple>

#include "common/util.h"
#include "harness/analysis.h"

namespace elog::harness {

namespace {

using PO = std::pair<int, int64_t>;  // (partition, offset)

struct Acked {
  std::string producer;  // "" for ack logs without a "producer," header line
  int partition;
  int64_t offset;
  std::string key;
  int64_t seq;
};

// A record value written by elog-producer: "<producer>:<key>:<seq>:<padding>".
struct Value {
  std::string producer, key;
  int64_t seq = -1;  // -1: not a producer-tool record
};

std::ifstream open_or_throw(const std::string& path) {
  std::ifstream f(path);
  if (!f) throw std::runtime_error("cannot read " + path);
  return f;
}

Value parse_value(const std::string& value) {
  Value v;
  size_t a = value.find(':');
  if (a == std::string::npos) return v;
  size_t b = value.find(':', a + 1);
  if (b == std::string::npos) return v;
  size_t e = value.find(':', b + 1);
  std::string s = value.substr(b + 1, e == std::string::npos ? std::string::npos : e - b - 1);
  if (s.empty()) return v;
  for (size_t i = s[0] == '-' ? 1 : 0; i < s.size(); i++)
    if (s[i] < '0' || s[i] > '9') return v;
  if (s == "-") return v;
  v.producer = value.substr(0, a);
  v.key = value.substr(a + 1, b - a - 1);
  v.seq = std::atoll(s.c_str());
  return v;
}

}  // namespace

Json check(const std::vector<std::string>& ack_logs, const std::string& dump,
           const std::vector<std::string>& consumer_logs, bool quiet) {
  Json report = Json::object();
  bool ok = true;

  std::vector<Acked> acked;
  int64_t failed = 0;
  for (auto& path : ack_logs) {
    auto f = open_or_throw(path);
    std::string line, producer;
    while (std::getline(f, line)) {
      auto p = csv_fields(line);
      if (p[0] == "producer" && p.size() >= 2) {
        producer = p[1];
      } else if (p[0] == "ack" && p.size() == 7) {
        acked.push_back(
            {producer, std::atoi(p[3].c_str()), std::atoll(p[4].c_str()), p[2], std::atoll(p[1].c_str())});
      } else if (p[0] == "fail") {
        failed++;
      }
    }
  }
  report["acknowledged"] = acked.size();
  report["producer_failures"] = failed;

  if (!dump.empty()) {
    std::map<PO, Value> log;
    auto f = open_or_throw(dump);
    std::string line;
    std::getline(f, line);  // header
    while (std::getline(f, line)) {
      auto p = csv_fields(line, 5);
      if (p.size() < 5) continue;
      Value v = parse_value(p[4]);
      v.key = p[3];
      log[{std::atoi(p[0].c_str()), std::atoll(p[1].c_str())}] = v;
    }
    int64_t missing = 0, wrong = 0;
    for (auto& a : acked) {
      auto it = log.find({a.partition, a.offset});
      if (it == log.end()) missing++;
      else if (it->second.key != a.key || it->second.seq != a.seq ||
               (!a.producer.empty() && it->second.producer != a.producer))
        wrong++;
    }
    // Per (producer, key), first occurrences in log order must be in send
    // order. Retries may duplicate a record; only its first copy counts.
    int64_t order_violations = 0, with_seq = 0;
    std::set<std::tuple<std::string, std::string, int64_t>> seen;
    std::map<std::pair<std::string, std::string>, int64_t> last;
    for (auto& [po, v] : log) {
      if (v.seq < 0) continue;
      with_seq++;
      if (!seen.insert({v.producer, v.key, v.seq}).second) continue;
      auto [it, inserted] = last.try_emplace({v.producer, v.key}, v.seq);
      if (!inserted) {
        if (v.seq < it->second) order_violations++;
        it->second = std::max(it->second, v.seq);
      }
    }
    report["log_records"] = log.size();
    report["acked_missing_from_log"] = missing;
    report["acked_at_wrong_offset"] = wrong;
    report["log_duplicates"] = with_seq - static_cast<int64_t>(seen.size());
    report["key_order_violations"] = order_violations;
    ok = ok && missing == 0 && wrong == 0 && order_violations == 0;
  }

  if (!consumer_logs.empty()) {
    std::map<PO, int64_t> processed;  // -> times processed
    int64_t records = 0;
    // generation -> partition -> consumer
    std::map<int, std::map<int, std::string>> owners;
    int64_t conflicts = 0;
    for (auto& path : consumer_logs) {
      auto f = open_or_throw(path);
      std::string line;
      while (std::getline(f, line)) {
        if (f.eof()) break;  // torn last line of a SIGKILLed consumer: never processed
        auto p = csv_fields(line);
        if (p[0] == "rec" && p.size() == 9) {
          processed[{std::atoi(p[4].c_str()), std::atoll(p[5].c_str())}]++;
          records++;
        } else if (p[0] == "assign" && p.size() >= 4) {
          int gen = std::atoi(p[2].c_str());
          for (auto& tp : split(p[3], ';')) {
            int part = std::atoi(tp.substr(tp.rfind('-') + 1).c_str());
            auto& owner = owners[gen][part];
            if (!owner.empty() && owner != p[1]) conflicts++;
            owner = p[1];
          }
        }
      }
    }
    int64_t lost = 0;
    for (auto& a : acked)
      if (!processed.count({a.partition, a.offset})) lost++;
    std::map<int, std::pair<int64_t, int64_t>> per_part;  // -> (max offset, count)
    for (auto& [po, n] : processed) {
      auto& pp = per_part.try_emplace(po.first, -1, 0).first->second;
      pp.first = std::max(pp.first, po.second);
      pp.second++;
    }
    int64_t gaps = 0;
    for (auto& [part, pp] : per_part) gaps += pp.first + 1 - pp.second;
    report["consumed_records"] = records;
    report["consumed_unique"] = processed.size();
    report["redelivered"] = records - static_cast<int64_t>(processed.size());
    report["acked_never_consumed"] = lost;
    report["offset_gaps"] = gaps;
    report["generations"] = owners.size();
    report["ownership_conflicts"] = conflicts;
    ok = ok && lost == 0 && gaps == 0 && conflicts == 0;
  }

  report["ok"] = ok;
  if (!quiet) {
    for (size_t i = 0; i < report.size(); i++)
      std::printf("  %-28s %s\n", report.keys()[i].c_str(), report.at(i).dump().c_str());
    std::printf("  RESULT: %s\n", ok ? "PASS" : "FAIL");
  }
  return report;
}

}  // namespace elog::harness
