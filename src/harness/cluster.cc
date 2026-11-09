#include "harness/cluster.h"

#include <signal.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>

#include "common/util.h"

namespace fs = std::filesystem;

namespace elog::harness {

std::string Event::get(const std::string& key, const std::string& def) const {
  for (auto& [k, v] : kv)
    if (k == key) return v;
  return def;
}

bool Event::has(const std::string& key) const {
  for (auto& [k, v] : kv)
    if (k == key) return true;
  return false;
}

Cluster::Cluster(ClusterOptions opts) : opts_(std::move(opts)) {
  dir_ = fs::absolute(opts_.dir).lexically_normal().string();
  pidfile_ = dir_ + "/pids";
}

std::vector<std::string> Cluster::controller_addrs() const {
  std::vector<std::string> out;
  for (int i = 0; i < opts_.controllers; i++) out.push_back("127.0.0.1:" + std::to_string(kControllerBasePort + i));
  return out;
}

std::string Cluster::controllers_flag() const {
  std::string s = "--controllers=";
  auto addrs = controller_addrs();
  for (size_t i = 0; i < addrs.size(); i++) s += (i ? "," : "") + addrs[i];
  return s;
}

std::string Cluster::bin(const std::string& name) const { return bin_dir() + "/" + name; }

std::vector<std::string> Cluster::command(const std::string& kind, int i) const {
  std::vector<std::string> cmd;
  if (kind == "controller") {
    std::string peers;
    auto addrs = controller_addrs();
    for (size_t j = 0; j < addrs.size(); j++) peers += (j ? "," : "") + std::to_string(j + 1) + "=" + addrs[j];
    cmd = {bin("elog-controller"), "--id=" + std::to_string(i), "--peers=" + peers,
           "--data=" + dir_ + "/data/controller-" + std::to_string(i),
           "--listen=127.0.0.1:" + std::to_string(kControllerBasePort + i - 1),
           "--broker-session-ms=" + std::to_string(opts_.broker_session_ms)};
    cmd.insert(cmd.end(), opts_.controller_args.begin(), opts_.controller_args.end());
  } else if (kind == "broker") {
    cmd = {bin("elog-broker"), "--id=" + std::to_string(i),
           "--listen=127.0.0.1:" + std::to_string(kBrokerBasePort + i - 1),
           "--data=" + dir_ + "/data/broker-" + std::to_string(i), controllers_flag(),
           "--session-ms=" + std::to_string(opts_.broker_session_ms)};
    cmd.insert(cmd.end(), opts_.broker_args.begin(), opts_.broker_args.end());
  } else {
    throw std::runtime_error("unknown node kind '" + kind + "' (controller|broker)");
  }
  return cmd;
}

std::map<std::string, pid_t> Cluster::load_pids() const {
  std::map<std::string, pid_t> pids;
  std::ifstream f(pidfile_);
  std::string name;
  long pid;
  while (f >> name >> pid) pids[name] = static_cast<pid_t>(pid);
  return pids;
}

void Cluster::save_pids(const std::map<std::string, pid_t>& pids) const {
  fs::create_directories(dir_);
  std::ofstream f(pidfile_, std::ios::trunc);
  for (auto& [name, pid] : pids) f << name << " " << pid << "\n";
}

int64_t Cluster::start_node(const std::string& kind, int i) {
  std::string name = kind + "-" + std::to_string(i);
  fs::create_directories(dir_ + "/logs");
  std::string log = dir_ + "/logs/" + name + ".log";
  pid_t pid = spawn(command(kind, i), log, log);
  children_[name] = pid;
  auto pids = load_pids();
  pids[name] = pid;
  save_pids(pids);
  return now_ms();
}

int64_t Cluster::signal_node(const std::string& kind, int i, int sig) {
  std::string name = kind + "-" + std::to_string(i);
  auto pids = load_pids();
  auto it = pids.find(name);
  if (it == pids.end()) return -1;
  pid_t pid = it->second;
  int64_t t = now_ms();
  if (sig == SIGKILL) ::kill(pid, SIGCONT);  // harmless if running; lets a paused one die promptly
  ::kill(pid, sig);
  if (sig == SIGKILL) {
    auto c = children_.find(name);
    if (c != children_.end() && c->second == pid) {
      wait_pid(pid);
      children_.erase(c);
    } else {
      wait_gone(pid);
    }
  }
  return t;
}

int64_t Cluster::kill(const std::string& kind, int i) { return signal_node(kind, i, SIGKILL); }
int64_t Cluster::pause(const std::string& kind, int i) { return signal_node(kind, i, SIGSTOP); }
int64_t Cluster::resume(const std::string& kind, int i) { return signal_node(kind, i, SIGCONT); }

int64_t Cluster::restart(const std::string& kind, int i) {
  kill(kind, i);
  return start_node(kind, i);
}

void Cluster::start(bool fresh) {
  if (fresh) {
    fs::remove_all(dir_ + "/data");
    fs::remove_all(dir_ + "/logs");
    fs::remove(pidfile_);
  }
  for (int i = 1; i <= opts_.controllers; i++) start_node("controller", i);
  for (int i = 1; i <= opts_.brokers; i++) start_node("broker", i);
  admin({"wait-ready", "--brokers=" + std::to_string(opts_.brokers), "--timeout-ms=30000"}, true);
}

void Cluster::stop() {
  for (auto& t : tools_) {
    if (t->running()) {
      t->signal(SIGCONT);
      t->signal(SIGKILL);
    }
    t->wait();
  }
  tools_.clear();
  for (auto& [name, pid] : load_pids()) {
    ::kill(pid, SIGCONT);
    if (::kill(pid, SIGKILL) != 0) continue;
    auto c = children_.find(name);
    if (c != children_.end() && c->second == pid) wait_pid(pid);
    else wait_gone(pid);
  }
  children_.clear();
  save_pids({});
}

RunResult Cluster::admin(const std::vector<std::string>& args, bool check, bool capture) {
  std::vector<std::string> cmd = {bin("elog-admin"), controllers_flag()};
  cmd.insert(cmd.end(), args.begin(), args.end());
  RunResult r = run(cmd, capture);
  if (check && r.code != 0) {
    std::string joined;
    for (auto& a : args) joined += " " + a;
    throw std::runtime_error("elog-admin" + joined + " failed (" + std::to_string(r.code) + ") " + r.err);
  }
  return r;
}

void Cluster::create_topic(const std::string& name, int partitions, int rf, int min_isr) {
  admin({"create-topic", name, "--partitions=" + std::to_string(partitions), "--rf=" + std::to_string(rf),
         "--min-isr=" + std::to_string(min_isr)},
        true);
  admin({"wait-ready", "--brokers=" + std::to_string(opts_.brokers), "--topic=" + name, "--full-isr",
         "--timeout-ms=30000"},
        true);
}

bool Cluster::leader_info(const std::string& topic, int partition, int* leader, int* epoch) {
  // elog-admin leader prints "<broker> <address> <epoch>".
  RunResult r = admin({"leader", topic, std::to_string(partition)}, false, true);
  if (r.code != 0) return false;
  std::istringstream ss(r.out);
  std::string addr;
  int l = -1, e = -1;
  if (!(ss >> l >> addr >> e)) return false;
  *leader = l;
  *epoch = e;
  return true;
}

int Cluster::leader_of(const std::string& topic, int partition) {
  int l, e;
  return leader_info(topic, partition, &l, &e) ? l : -1;
}

std::vector<PartitionInfo> Cluster::partitions(const std::string& topic) {
  // "  partition 0   leader=1   epoch=2   replicas=[1,2,3] isr=[1,2,3] version=5"
  RunResult r = admin({"describe", topic}, false, true);
  std::vector<PartitionInfo> out;
  std::istringstream ss(r.out);
  std::string line;
  auto ints = [](const std::string& s) {
    std::vector<int> v;
    for (auto& x : split(s, ',')) v.push_back(std::atoi(x.c_str()));
    return v;
  };
  while (std::getline(ss, line)) {
    std::istringstream ls(line);
    std::string word;
    if (!(ls >> word) || word != "partition") continue;
    PartitionInfo p;
    ls >> p.partition;
    while (ls >> word) {
      auto eq = word.find('=');
      if (eq == std::string::npos) continue;
      std::string k = word.substr(0, eq), v = word.substr(eq + 1);
      if (!v.empty() && v.front() == '[') v = v.substr(1, v.size() - 2);
      if (k == "leader") p.leader = std::atoi(v.c_str());
      else if (k == "epoch") p.epoch = std::atoi(v.c_str());
      else if (k == "replicas") p.replicas = ints(v);
      else if (k == "isr") p.isr = ints(v);
    }
    out.push_back(p);
  }
  return out;
}

bool Cluster::wait_full_isr(const std::string& topic, int timeout_ms) {
  return admin({"wait-ready", "--brokers=" + std::to_string(opts_.brokers), "--topic=" + topic, "--full-isr",
                "--timeout-ms=" + std::to_string(timeout_ms)})
             .code == 0;
}

void Cluster::dump(const std::string& topic, const std::string& path) {
  admin({"dump", topic, "--out=" + path}, true);
}

std::string Cluster::probe(const std::string& topic, int partition, int broker, int epoch) {
  RunResult r = admin({"probe", topic, std::to_string(partition), "--broker=" + std::to_string(broker),
                       "--epoch=" + std::to_string(epoch)},
                      false, true);
  std::string s = r.out.empty() ? r.err : r.out;
  while (!s.empty() && (s.back() == '\n' || s.back() == ' ')) s.pop_back();
  return s;
}

std::map<int, int64_t> Cluster::committed_offsets(const std::string& group) {
  // describe-group lines: "  committed <topic>-<p> = <offset>"
  RunResult r = admin({"describe-group", group}, false, true);
  std::map<int, int64_t> out;
  std::istringstream ss(r.out);
  std::string line;
  while (std::getline(ss, line)) {
    auto pos = line.find("committed ");
    if (pos == std::string::npos) continue;
    std::string rest = line.substr(pos + 10);
    auto eq = rest.find(" = ");
    auto dash = rest.rfind('-', eq);
    if (eq == std::string::npos || dash == std::string::npos) continue;
    out[std::atoi(rest.substr(dash + 1, eq - dash - 1).c_str())] = std::atoll(rest.substr(eq + 3).c_str());
  }
  return out;
}

int Cluster::raft_leader() {
  RunResult r = admin({"status"}, false, true);
  std::istringstream ss(r.out);
  std::string line;
  while (std::getline(ss, line)) {
    if (line.find("role=leader") == std::string::npos) continue;
    auto pos = line.find("node=");
    if (pos != std::string::npos) return std::atoi(line.c_str() + pos + 5);
  }
  return -1;
}

std::vector<Event> Cluster::events() const {
  std::vector<Event> out;
  std::string logdir = dir_ + "/logs";
  if (!fs::exists(logdir)) return out;
  std::vector<std::string> files;
  for (auto& e : fs::directory_iterator(logdir)) files.push_back(e.path().string());
  std::sort(files.begin(), files.end());
  for (auto& path : files) {
    std::ifstream f(path);
    std::string line;
    while (std::getline(f, line)) {
      if (line.compare(0, 6, "EVENT ") != 0) continue;
      Event ev;
      std::istringstream ss(line.substr(6));
      std::string tok;
      while (ss >> tok) {
        auto eq = tok.find('=');
        if (eq == std::string::npos) continue;
        ev.kv.emplace_back(tok.substr(0, eq), tok.substr(eq + 1));
      }
      ev.ts = std::atoll(ev.get("ts", "0").c_str());
      out.push_back(std::move(ev));
    }
  }
  std::stable_sort(out.begin(), out.end(), [](const Event& a, const Event& b) { return a.ts < b.ts; });
  return out;
}

ProcPtr Cluster::producer(const std::vector<std::string>& args, const std::string& log_name) {
  return tool("elog-producer", args, log_name);
}

ProcPtr Cluster::consumer(const std::vector<std::string>& args, const std::string& log_name) {
  return tool("elog-consumer", args, log_name);
}

ProcPtr Cluster::tool(const std::string& binary, const std::vector<std::string>& args, const std::string& log_name) {
  fs::create_directories(dir_ + "/logs");
  std::string base = dir_ + "/logs/" + (log_name.empty() ? binary : log_name);
  fs::remove(base + ".stdout");
  std::vector<std::string> cmd = {bin(binary), controllers_flag()};
  cmd.insert(cmd.end(), args.begin(), args.end());
  pid_t pid = spawn(cmd, base + ".stdout", base + ".stderr");
  auto p = std::make_shared<Proc>(pid, base + ".stdout");
  tools_.push_back(p);
  return p;
}

}  // namespace elog::harness
