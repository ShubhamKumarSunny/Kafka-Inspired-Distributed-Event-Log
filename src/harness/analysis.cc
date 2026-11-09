#include "harness/analysis.h"

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <fstream>
#include <sstream>
#include <stdexcept>

#include "common/util.h"

namespace fs = std::filesystem;

namespace elog::harness {

namespace {

const Event* first(const std::vector<Event>& events, const std::function<bool(const Event&)>& pred) {
  for (auto& e : events)
    if (pred(e)) return &e;
  return nullptr;
}

// Calls fn(fields) for every complete "rec," line of a consumer log.
template <class Fn>
void for_each_rec(const std::string& path, Fn fn) {
  std::ifstream f(path);
  std::string line;
  while (std::getline(f, line)) {
    if (f.eof()) break;  // torn last line
    if (line.compare(0, 4, "rec,") == 0) fn(csv_fields(line));
  }
}

}  // namespace

std::vector<std::string> csv_fields(const std::string& s, size_t max_parts) {
  std::vector<std::string> out;
  size_t start = 0;
  while (true) {
    if (max_parts && out.size() + 1 == max_parts) {
      out.push_back(s.substr(start));
      break;
    }
    size_t c = s.find(',', start);
    if (c == std::string::npos) {
      out.push_back(s.substr(start));
      break;
    }
    out.push_back(s.substr(start, c - start));
    start = c + 1;
  }
  return out;
}

Json recovery_breakdown(const std::vector<Event>& events, const std::string& ack_log, const std::string& topic,
                        int partition, int victim, int64_t t_fail) {
  std::string vs = std::to_string(victim), ps = std::to_string(partition);
  const Event* down = first(events, [&](const Event& e) {
    return e.type() == "broker_down" && e.get("broker") == vs && e.ts >= t_fail;
  });
  const Event* elected = first(events, [&](const Event& e) {
    return e.type() == "leader_elected" && e.get("topic") == topic && e.get("partition") == ps && e.ts >= t_fail;
  });
  const Event* became = nullptr;
  if (elected) {
    std::string epoch = elected->get("epoch");
    became = first(events, [&](const Event& e) {
      return e.type() == "became_leader" && e.get("topic") == topic && e.get("partition") == ps &&
             e.get("epoch") == epoch;
    });
  }
  int64_t first_ack = -1;
  std::ifstream f(ack_log);
  std::string line;
  while (std::getline(f, line)) {
    auto p = csv_fields(line);
    if (p.size() == 7 && p[0] == "ack" && std::atoi(p[3].c_str()) == partition) {
      int64_t ack = std::atoll(p[6].c_str());
      if (ack > t_fail && (first_ack < 0 || ack < first_ack)) first_ack = ack;
    }
  }
  Json r = Json::object();
  r["failure_ts"] = t_fail;
  if (down) r["detection_ms"] = down->ts - t_fail;
  if (down && elected && became) {
    r["election_ms"] = became->ts - down->ts;  // Raft commit + broker learns its new role
    r["new_leader"] = std::atoi(elected->get("leader").c_str());
    r["new_epoch"] = std::atoi(elected->get("epoch").c_str());
  }
  if (became && first_ack >= 0) r["catchup_ms"] = first_ack - became->ts;  // followers fetch, HW advances
  if (first_ack >= 0) r["total_ms"] = first_ack - t_fail;
  return r;
}

std::map<int, int64_t> first_offsets(const std::string& consumer_log) {
  std::map<int, int64_t> out;
  for_each_rec(consumer_log, [&](const std::vector<std::string>& p) {
    if (p.size() >= 6) out.emplace(std::atoi(p[4].c_str()), std::atoll(p[5].c_str()));
  });
  return out;
}

std::map<int, int64_t> last_offsets(const std::string& consumer_log) {
  std::map<int, int64_t> out;
  for_each_rec(consumer_log, [&](const std::vector<std::string>& p) {
    if (p.size() >= 6) out[std::atoi(p[4].c_str())] = std::atoll(p[5].c_str());
  });
  return out;
}

Json tool_summary(const std::string& stdout_text) {
  std::istringstream ss(stdout_text);
  std::string line, last;
  while (std::getline(ss, line))
    if (!line.empty()) last = line;
  if (last.empty()) throw std::runtime_error("tool printed no summary");
  return Json::parse(last);
}

double median(std::vector<double> v) {
  if (v.empty()) return 0;
  std::sort(v.begin(), v.end());
  size_t n = v.size();
  return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2;
}

void reset_dir(const std::string& dir) {
  fs::remove_all(dir);
  fs::create_directories(dir);
}

void write_json(const std::string& path, const Json& j) {
  std::ofstream f(path, std::ios::trunc);
  if (!f) throw std::runtime_error("cannot write " + path);
  f << j.dump(2) << "\n";
}

Json read_json(const std::string& path) {
  std::ifstream f(path);
  if (!f) throw std::runtime_error("cannot read " + path);
  std::stringstream ss;
  ss << f.rdbuf();
  return Json::parse(ss.str());
}

}  // namespace elog::harness
