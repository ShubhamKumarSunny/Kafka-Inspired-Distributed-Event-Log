// elog-demo: fault-injection demonstrations. Each starts a fresh local
// cluster (3 controllers + 3 brokers), injects the fault, runs the checker and
// writes results/<demo>/summary.json.
//
//   elog-demo leader-failure [--mode=kill|pause] [--rate=5000] [--duration=15] [--fail-at=4] [--down-for=5]
//   elog-demo consumer-restart [--records=60000] [--crash-at=6] [--session-ms=6000]
//   elog-demo rebalance [--rate=3000] [--step=6] [--session-ms=4000]
//   elog-demo controller-failover
//   elog-demo cluster-restart [--records=50000] [--after-s=15]
//   elog-demo all            every demo in turn, PASS/FAIL per demo
//
// leader-failure: the leader of orders-0 is killed (SIGKILL) or frozen
//   (SIGSTOP: alive but unreachable, the dangerous case) during an acks=all
//   produce run. The controller elects a new leader from the ISR with a higher
//   epoch; a produce claiming the old epoch is rejected; the old leader comes
//   back, is fenced and rejoins as a follower. Recovery time is split into
//   detection / election / catch-up.
// consumer-restart: consumer c1 (group billing) is SIGKILLed mid-stream and
//   restarted; it must resume every partition exactly at the committed offset
//   (re-delivering what it processed after the last commit, skipping nothing).
// rebalance: group analytics changes membership while records flow:
//   c1 joins, c2 joins, c3 joins, c2 leaves (SIGTERM), c3 crashes (SIGKILL).
//   Each generation must have exactly one owner per partition.
// controller-failover: the Raft leader of the ownership service is killed;
//   the survivors elect a new one before any broker lease runs out, so produce
//   traffic does not stop. Controllers snapshot every 20 entries here, so
//   while the killed node is down the leader compacts away the entries it
//   misses; on restart it must catch up through InstallSnapshot.
// cluster-restart: every controller and broker is SIGKILLed at once and the
//   whole cluster restarted from its data directories. Every acknowledged
//   record must still be readable at its offset, the group's committed offsets
//   must be unchanged, the consumer must resume exactly at them, and the
//   cluster must accept new writes. Restarted brokers give up their
//   leaderships, so the first one back leads everything at first; the
//   controller then moves each partition back to its preferred replica while
//   the new writes are running.
#include <signal.h>

#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "common/util.h"
#include "harness/analysis.h"
#include "harness/check.h"
#include "harness/cluster.h"

namespace elog::harness {

namespace {

std::string results_dir(const std::string& name) { return root() + "/results/" + name; }
std::string run_dir(const std::string& name) { return root() + "/run/" + name; }

Json offsets_json(const std::map<int, int64_t>& m) {
  Json j = Json::object();
  for (auto& [p, off] : m) j[std::to_string(p)] = off;
  return j;
}

int64_t get_or(const std::map<int, int64_t>& m, int k, int64_t def) {
  auto it = m.find(k);
  return it == m.end() ? def : it->second;
}

std::string rest_of(const Event& e, const std::set<std::string>& skip) {
  std::string out;
  for (auto& [k, v] : e.kv)
    if (!skip.count(k)) out += (out.empty() ? "" : " ") + k + "=" + v;
  return out;
}

// ------------------------------------------------------------------ demo 1

int leader_failure(const Flags& f) {
  const std::string topic = "orders";
  std::string mode = f.get("mode", "kill");
  if (mode != "kill" && mode != "pause") throw std::runtime_error("--mode must be kill or pause");
  int64_t rate = f.get_int("rate", 5000);
  double duration = f.get_double("duration", 15), fail_at = f.get_double("fail-at", 4),
         down_for = f.get_double("down-for", 5);
  std::string out = f.get("out", results_dir("demo_leader_failure_" + mode));
  reset_dir(out);

  ClusterOptions o;
  o.dir = run_dir("demo-leader-" + mode);
  Cluster c(o);
  std::printf("== starting cluster (3 controllers, 3 brokers) in %s\n", c.dir().c_str());
  c.start(true);
  StopGuard guard{c};
  c.create_topic(topic, 3, 3, 2);
  c.admin({"describe", topic});
  std::string acks = out + "/acks.csv", consumed = out + "/consumed-c1.csv";
  auto cons = c.consumer({"--group=demo", "--topics=" + topic, "--id=c1", "--log=" + consumed, "--idle-exit-ms=5000"},
                         "consumer-c1");
  auto prod = c.producer({"--topic=" + topic, "--duration-s=" + std::to_string(duration),
                          "--rate=" + std::to_string(rate), "--keys=50", "--ack-log=" + acks, "--id=p1", "--acks=-1"},
                         "producer-p1");
  sleep_s(fail_at);

  int victim = -1, old_epoch = -1;
  if (!c.leader_info(topic, 0, &victim, &old_epoch)) throw std::runtime_error(topic + "-0 has no leader");
  std::printf("\n== %s broker %d: leader of %s-0 at epoch %d\n", mode.c_str(), victim, topic.c_str(), old_epoch);
  int64_t t_fail = mode == "kill" ? c.kill("broker", victim) : c.pause("broker", victim);
  int new_leader = victim, new_epoch = -1;
  while (new_leader == victim || new_leader < 0) {
    sleep_ms(50);
    if (!c.leader_info(topic, 0, &new_leader, &new_epoch)) new_leader = -1;
  }
  std::printf("   new leader of %s-0: broker %d at epoch %d (%lld ms after the failure, observed via metadata)\n",
              topic.c_str(), new_leader, new_epoch, (long long)(now_ms() - t_fail));
  c.admin({"describe", topic});
  std::printf("\n== fencing: produce to the new leader claiming the old epoch %d\n", old_epoch);
  std::printf("   -> %s\n", c.probe(topic, 0, new_leader, old_epoch).c_str());

  sleep_s(down_for);
  std::printf("\n== broker %d comes back (%s)\n", victim, mode == "kill" ? "restart" : "SIGCONT");
  if (mode == "kill") c.start_node("broker", victim);
  else c.resume("broker", victim);
  sleep_s(2);
  std::printf("   produce to old leader %d with the current epoch %d\n", victim, new_epoch);
  std::printf("   -> %s\n", c.probe(topic, 0, victim, new_epoch).c_str());

  Json prod_summary = tool_summary(prod->communicate());
  std::printf("\n== producer: %s\n", prod_summary.dump().c_str());
  std::printf("   waiting for all replicas to be back in sync ...\n");
  std::printf("   full ISR: %s\n", c.wait_full_isr(topic) ? "true" : "false");
  cons->wait();
  c.admin({"broker-logs"});

  auto events = c.events();
  std::printf("\n== events around the failure (broker %d)\n", victim);
  const std::set<std::string> shown = {"broker_session_expired", "broker_down", "leader_elected", "became_leader",
                                       "became_follower", "lease_expired", "broker_fenced", "broker_registered",
                                       "truncated", "isr_shrink", "isr_expand"};
  for (auto& e : events) {
    if (e.ts >= t_fail - 50 && shown.count(e.type()))
      std::printf("   +%6lld ms  %-13s %-22s %s\n", (long long)(e.ts - t_fail), e.get("node").c_str(),
                  e.type().c_str(), rest_of(e, {"ts", "node", "type"}).c_str());
  }

  std::string dump = out + "/dump.csv";
  c.dump(topic, dump);
  std::printf("\n== checker\n");
  Json report = check({acks}, dump, {consumed});
  Json rec = recovery_breakdown(events, acks, topic, 0, victim, t_fail);
  std::printf("\n== recovery time for %s-0: %s\n", topic.c_str(), rec.dump().c_str());
  Json summary = Json::object();
  summary["mode"] = mode;
  summary["victim"] = victim;
  summary["old_epoch"] = old_epoch;
  summary["producer"] = prod_summary;
  summary["check"] = report;
  summary["recovery"] = rec;
  write_json(out + "/summary.json", summary);
  std::printf("\nresults in %s\n", out.c_str());
  return report.get("ok").boolean() ? 0 : 1;
}

// ------------------------------------------------------------------ demo 2

int consumer_restart(const Flags& f) {
  const std::string topic = "payments", group = "billing";
  int64_t records = f.get_int("records", 60000);
  double crash_at = f.get_double("crash-at", 6);
  int64_t session_ms = f.get_int("session-ms", 6000);
  std::string out = results_dir("demo_consumer_restart");
  reset_dir(out);

  ClusterOptions o;
  o.dir = run_dir("demo-consumer");
  Cluster c(o);
  std::printf("== starting cluster in %s\n", c.dir().c_str());
  c.start(true);
  StopGuard guard{c};
  c.create_topic(topic, 3, 3);
  std::string acks = out + "/acks.csv";
  auto prod = c.producer({"--topic=" + topic, "--count=" + std::to_string(records), "--rate=10000", "--keys=30",
                          "--ack-log=" + acks, "--id=p1"},
                         "producer");
  std::string log1 = out + "/consumed-c1-run1.csv", log2 = out + "/consumed-c1-run2.csv";
  std::vector<std::string> common = {"--group=" + group, "--topics=" + topic, "--id=c1", "--process-us=150",
                                     "--commit-interval-ms=1000", "--session-ms=" + std::to_string(session_ms)};
  auto args1 = common;
  args1.push_back("--log=" + log1);
  auto c1 = c.consumer(args1, "consumer-c1-run1");
  sleep_s(crash_at);

  int64_t t_kill = now_ms();
  c1->signal(SIGKILL);
  c1->wait();
  auto committed = c.committed_offsets(group);
  auto processed = last_offsets(log1);
  std::printf("\n== killed consumer c1 (SIGKILL)\n");
  for (auto& [p, off] : processed)
    std::printf("   partition %d: last processed offset %6lld, committed offset %6lld  -> %lld records to re-deliver\n",
                p, (long long)off, (long long)get_or(committed, p, -1),
                (long long)(off + 1 - get_or(committed, p, 0)));

  sleep_s(1);
  std::printf("\n== restarting c1 (old membership expires after the %lld ms session timeout)\n",
              (long long)session_ms);
  int64_t t_restart = now_ms();
  auto args2 = common;
  args2.push_back("--log=" + log2);
  args2.push_back("--idle-exit-ms=4000");
  auto c2 = c.consumer(args2, "consumer-c1-run2");
  prod->wait();
  c2->wait();
  auto resumed = first_offsets(log2);
  int64_t resume_ts = -1;
  {
    std::ifstream in(log2);
    std::string line;
    while (std::getline(in, line)) {
      if (line.compare(0, 4, "rec,") == 0) {
        resume_ts = std::atoll(line.substr(line.rfind(',') + 1).c_str());
        break;
      }
    }
  }
  if (resume_ts < 0) throw std::runtime_error("restarted consumer processed nothing");
  std::printf("   first record re-processed %lld ms after restart (%lld ms after the crash)\n",
              (long long)(resume_ts - t_restart), (long long)(resume_ts - t_kill));
  bool ok_resume = true;
  for (auto& [p, off] : resumed) {
    bool same = off == get_or(committed, p, 0);
    ok_resume = ok_resume && same;
    std::printf("   partition %d: resumed at offset %6lld (committed %6lld) %s\n", p, (long long)off,
                (long long)get_or(committed, p, 0), same ? "OK" : "MISMATCH");
  }
  c.admin({"describe-group", group});

  std::string dump = out + "/dump.csv";
  c.dump(topic, dump);
  std::printf("\n== checker\n");
  Json report = check({acks}, dump, {log1, log2});
  report["resumed_from_committed"] = ok_resume;
  Json summary = Json::object();
  summary["committed_at_crash"] = offsets_json(committed);
  summary["processed_at_crash"] = offsets_json(processed);
  summary["resumed_at"] = offsets_json(resumed);
  summary["restart_to_first_record_ms"] = resume_ts - t_restart;
  summary["check"] = report;
  write_json(out + "/summary.json", summary);
  std::printf("\nresults in %s\n", out.c_str());
  return report.get("ok").boolean() && ok_resume ? 0 : 1;
}

// ------------------------------------------------------------------ demo 3

int rebalance(const Flags& f) {
  const std::string topic = "clicks", group = "analytics";
  int64_t rate = f.get_int("rate", 3000);
  double step = f.get_double("step", 6);
  int64_t session_ms = f.get_int("session-ms", 4000);
  std::string out = results_dir("demo_rebalance");
  reset_dir(out);

  ClusterOptions o;
  o.dir = run_dir("demo-rebalance");
  Cluster c(o);
  std::printf("== starting cluster in %s\n", c.dir().c_str());
  c.start(true);
  StopGuard guard{c};
  c.create_topic(topic, 6, 3);
  std::string acks = out + "/acks.csv";
  auto prod = c.producer({"--topic=" + topic, "--duration-s=" + std::to_string(step * 5),
                          "--rate=" + std::to_string(rate), "--keys=60", "--ack-log=" + acks, "--id=p1"},
                         "producer");
  std::map<std::string, std::string> logs;
  std::map<std::string, ProcPtr> procs;
  int64_t t0 = now_ms();

  auto start = [&](const std::string& name, std::vector<std::string> extra) {
    logs[name] = out + "/consumed-" + name + ".csv";
    std::vector<std::string> args = {"--group=" + group, "--topics=" + topic, "--id=" + name,
                                     "--log=" + logs[name], "--process-us=50",
                                     "--session-ms=" + std::to_string(session_ms)};
    args.insert(args.end(), extra.begin(), extra.end());
    procs[name] = c.consumer(args, name);
  };
  double settle = std::min(2.5, step - 0.5);
  auto show = [&](const std::string& label) {
    sleep_s(settle);
    std::printf("\n== t=%5.1fs  %s\n", (now_ms() - t0) / 1000.0, label.c_str());
    c.admin({"describe-group", group});
  };

  start("c1", {"--idle-exit-ms=4000"});
  show("c1 joined");
  sleep_s(step - settle);
  start("c2", {});
  show("c2 joined");
  sleep_s(step - settle);
  start("c3", {});
  show("c3 joined");
  sleep_s(step - settle);
  procs["c2"]->signal(SIGTERM);  // graceful: commit + LeaveGroup
  procs["c2"]->wait();
  show("c2 left gracefully");
  sleep_s(step - settle);
  int64_t t_crash = now_ms();
  procs["c3"]->signal(SIGKILL);
  procs["c3"]->wait();
  show("c3 crashed (its session expires after " + std::to_string(session_ms) + " ms)");
  prod->wait();
  procs["c1"]->wait();

  std::printf("\n== rebalances (controller events)\n");
  std::map<int, const Event*> starts;
  Json rebalances = Json::array();
  auto events = c.events();
  for (auto& e : events) {
    if (e.get("group") != group) continue;
    if (e.type() == "rebalance_start") {
      starts.emplace(std::atoi(e.get("generation").c_str()), &e);
    } else if (e.type() == "rebalance_done") {
      int gen = std::atoi(e.get("generation").c_str());
      auto it = starts.find(gen - 1);
      const Event* st = it == starts.end() ? nullptr : it->second;
      Json r = Json::object();
      r["generation"] = gen;
      r["took_ms"] = st ? Json(e.ts - st->ts) : Json();
      r["reason"] = st ? Json(st->get("reason")) : Json();
      Json owners = Json::object();
      for (auto& [k, v] : e.kv)
        if (k != "ts" && k != "node" && k != "type" && k != "group" && k != "generation") owners[k] = v;
      r["assignment"] = owners;
      std::printf("   generation %2d  took %5s ms  reason=%s\n", gen,
                  st ? std::to_string(e.ts - st->ts).c_str() : "-", st ? st->get("reason").c_str() : "-");
      for (size_t i = 0; i < owners.size(); i++)
        std::printf("        %-12s %s\n", owners.keys()[i].c_str(), owners.at(i).str().c_str());
      rebalances.push(r);
    } else if (e.type() == "member_removed") {
      if (e.ts >= t_crash)
        std::printf("   member removed: %s (%s, +%lld ms after the crash)\n", e.get("member").c_str(),
                    e.get("reason").c_str(), (long long)(e.ts - t_crash));
      else
        std::printf("   member removed: %s (%s)\n", e.get("member").c_str(), e.get("reason").c_str());
    }
  }

  std::string dump = out + "/dump.csv";
  c.dump(topic, dump);
  std::printf("\n== checker\n");
  std::vector<std::string> consumed;
  for (auto& [name, path] : logs) consumed.push_back(path);
  Json report = check({acks}, dump, consumed);
  Json summary = Json::object();
  summary["rebalances"] = rebalances;
  summary["check"] = report;
  write_json(out + "/summary.json", summary);
  std::printf("\nresults in %s\n", out.c_str());
  return report.get("ok").boolean() ? 0 : 1;
}

// ------------------------------------------------------------------ demo 4

int controller_failover(const Flags&) {
  const std::string topic = "audit";
  std::string out = results_dir("demo_controller_failover");
  reset_dir(out);
  ClusterOptions o;
  o.dir = run_dir("demo-controller");
  o.controller_args = {"--snapshot-entries=20", "--snapshot-keep=5"};
  Cluster c(o);
  std::printf("== starting cluster in %s\n", c.dir().c_str());
  c.start(true);
  StopGuard guard{c};
  c.create_topic(topic, 3, 3);
  std::string acks = out + "/acks.csv", consumed = out + "/consumed-c1.csv";
  auto prod = c.producer({"--topic=" + topic, "--duration-s=14", "--rate=5000", "--keys=30", "--ack-log=" + acks,
                          "--id=p1"},
                         "producer");
  auto cons = c.consumer({"--group=auditors", "--topics=" + topic, "--id=c1", "--log=" + consumed,
                          "--idle-exit-ms=4000", "--commit-interval-ms=100"},
                         "consumer");
  sleep_s(4);
  c.admin({"status"});
  int leader = c.raft_leader();
  if (leader < 0) throw std::runtime_error("no controller leader");
  std::printf("\n== killing controller %d (Raft leader)\n", leader);
  int64_t t_kill = c.kill("controller", leader);
  int now_leader = -1;
  while (now_leader < 0 || now_leader == leader) {
    sleep_ms(20);
    now_leader = c.raft_leader();
  }
  int64_t t_new = now_ms();
  std::printf("   controller %d is the new leader after %lld ms\n", now_leader, (long long)(t_new - t_kill));
  c.admin({"status"});
  sleep_s(4);
  std::printf("\n== restarting controller %d\n", leader);
  int64_t t_restart = c.start_node("controller", leader);
  sleep_s(3);
  c.admin({"status"});
  bool snapshot_installed = false;
  for (auto& e : c.events()) {
    if (e.ts < t_restart) continue;
    if (e.type() == "raft_snapshot_sent" || e.type() == "raft_snapshot_installed") {
      std::printf("   +%5lld ms  %-13s %-24s %s\n", (long long)(e.ts - t_restart), e.get("node").c_str(),
                  e.type().c_str(), rest_of(e, {"ts", "node", "type"}).c_str());
      if (e.type() == "raft_snapshot_installed" && e.get("node") == "controller-" + std::to_string(leader))
        snapshot_installed = true;
    }
  }
  std::printf("   restarted controller caught up via InstallSnapshot: %s\n", snapshot_installed ? "yes" : "NO");
  Json prod_summary = tool_summary(prod->communicate());
  cons->wait();
  std::printf("\n== producer: %s\n", prod_summary.dump().c_str());

  // Acks per 500 ms window around the failover: traffic never stops.
  std::map<int64_t, int64_t> buckets;
  {
    std::ifstream in(acks);
    std::string line;
    while (std::getline(in, line)) {
      auto p = csv_fields(line);
      if (p[0] == "ack" && p.size() == 7) {
        int64_t d = std::atoll(p[6].c_str()) - t_kill;
        buckets[d >= 0 ? d / 500 : -((-d + 499) / 500)]++;  // floor division
      }
    }
  }
  std::printf("   acknowledged records per 500 ms (0 = the kill):\n  ");
  for (int b = -2; b < 7; b++) std::printf(" %+.1fs:%lld", b * 0.5, (long long)buckets[b]);
  std::printf("\n");
  int64_t lost_leases = 0;
  for (auto& e : c.events())
    if ((e.type() == "lease_expired" || e.type() == "broker_fenced") && e.ts >= t_kill) lost_leases++;
  std::printf("   broker leases lost during the election: %lld\n", (long long)lost_leases);

  std::string dump = out + "/dump.csv";
  c.dump(topic, dump);
  std::printf("\n== checker\n");
  Json report = check({acks}, dump, {consumed});
  Json summary = Json::object();
  summary["killed"] = leader;
  summary["new_leader"] = now_leader;
  summary["election_ms"] = t_new - t_kill;
  summary["broker_leases_lost"] = lost_leases;
  summary["snapshot_installed_on_restart"] = snapshot_installed;
  summary["producer"] = prod_summary;
  summary["check"] = report;
  write_json(out + "/summary.json", summary);
  std::printf("\nresults in %s\n", out.c_str());
  return report.get("ok").boolean() && snapshot_installed && lost_leases == 0 ? 0 : 1;
}

// ------------------------------------------------------------------ demo 5

// (partition, offset) -> rest of the dump line (epoch,key,value).
std::map<std::pair<int, int64_t>, std::string> read_dump(const std::string& path) {
  std::map<std::pair<int, int64_t>, std::string> out;
  std::ifstream in(path);
  std::string line;
  std::getline(in, line);  // header
  while (std::getline(in, line)) {
    auto p = csv_fields(line, 3);
    if (p.size() == 3) out[{std::atoi(p[0].c_str()), std::atoll(p[1].c_str())}] = p[2];
  }
  return out;
}

int cluster_restart(const Flags& f) {
  const std::string topic = "ledger", group = "auditors";
  int64_t records = f.get_int("records", 50000);
  double after_s = f.get_double("after-s", 15);
  std::string out = results_dir("demo_cluster_restart");
  reset_dir(out);

  ClusterOptions o;
  o.dir = run_dir("demo-restart");
  Cluster c(o);
  std::printf("== starting cluster in %s\n", c.dir().c_str());
  c.start(true);
  StopGuard guard{c};
  c.create_topic(topic, 3, 3, 2);
  std::string acks1 = out + "/acks-before.csv", acks2 = out + "/acks-after.csv";
  std::string log1 = out + "/consumed-c1-run1.csv", log2 = out + "/consumed-c1-run2.csv";
  std::vector<std::string> common = {"--group=" + group, "--topics=" + topic, "--id=c1",
                                     "--commit-interval-ms=500", "--session-ms=3000"};

  std::printf("\n== producing %lld records (acks=all) while c1 reads slowly and commits every 500 ms\n",
              (long long)records);
  auto prod = c.producer({"--topic=" + topic, "--count=" + std::to_string(records), "--rate=10000", "--keys=40",
                          "--ack-log=" + acks1, "--id=p1"},
                         "producer-p1");
  auto args1 = common;
  args1.push_back("--log=" + log1);
  args1.push_back("--process-us=150");
  auto c1 = c.consumer(args1, "consumer-c1-run1");
  Json prod_summary = tool_summary(prod->communicate());
  std::printf("   producer: %s\n", prod_summary.dump().c_str());
  sleep_s(1);
  c1->signal(SIGKILL);
  c1->wait();
  auto committed_before = c.committed_offsets(group);
  std::string dump_before = out + "/dump-before.csv";
  c.dump(topic, dump_before);
  std::printf("   c1 killed; committed offsets:");
  for (auto& [p, off] : committed_before) std::printf(" %s-%d=%lld", topic.c_str(), p, (long long)off);
  std::printf("\n");
  c.admin({"describe", topic});

  std::printf("\n== SIGKILL every node: 3 controllers + 3 brokers\n");
  c.stop();
  sleep_s(1);
  std::printf("\n== restarting the whole cluster from its data directories\n");
  int64_t t_restart = now_ms();
  c.start(false);
  int64_t t_registered = now_ms();
  bool full_isr = c.wait_full_isr(topic);
  int64_t t_ready = now_ms();
  std::printf("   brokers registered after %lld ms; every partition led with a full ISR after %lld ms (%s)\n",
              (long long)(t_registered - t_restart), (long long)(t_ready - t_restart), full_isr ? "ok" : "TIMEOUT");
  c.admin({"describe", topic});

  auto committed_after = c.committed_offsets(group);
  bool offsets_survived = committed_after == committed_before;
  std::printf("\n== committed offsets after restart:");
  for (auto& [p, off] : committed_after) std::printf(" %s-%d=%lld", topic.c_str(), p, (long long)off);
  std::printf("  -> %s\n", offsets_survived ? "unchanged" : "CHANGED");

  std::string dump_mid = out + "/dump-restarted.csv";
  c.dump(topic, dump_mid);
  auto before = read_dump(dump_before), restarted = read_dump(dump_mid);
  int64_t changed = 0;
  for (auto& [po, rest] : before) {
    auto it = restarted.find(po);
    if (it == restarted.end() || it->second != rest) changed++;
  }
  std::printf("   log after restart: %zu records readable by offset; %lld of the %zu pre-crash records missing "
              "or different\n",
              restarted.size(), (long long)changed, before.size());

  std::printf("\n== new writes after the restart: producer p2 for %.0f s at 5000 rec/s\n", after_s);
  int64_t t_produce = now_ms();
  auto prod2 = c.producer({"--topic=" + topic, "--duration-s=" + std::to_string(after_s), "--rate=5000",
                           "--keys=40", "--ack-log=" + acks2, "--id=p2"},
                          "producer-p2");
  int64_t first_ack = -1;
  Json prod2_summary = tool_summary(prod2->communicate());
  {
    std::ifstream in(acks2);
    std::string line;
    while (std::getline(in, line)) {
      auto p = csv_fields(line);
      if (p[0] == "ack" && p.size() == 7) {
        int64_t t = std::atoll(p[6].c_str());
        if (first_ack < 0 || t < first_ack) first_ack = t;
      }
    }
  }
  std::printf("   producer: %s\n", prod2_summary.dump().c_str());
  for (auto& e : c.events()) {
    if (e.ts >= t_restart && e.type() == "leader_elected" && e.get("reason").rfind("preferred_replica", 0) == 0)
      std::printf("   +%6lld ms after restart: %s-%s leader %s -> %s (epoch %s, %s)\n",
                  (long long)(e.ts - t_restart), e.get("topic").c_str(), e.get("partition").c_str(),
                  e.get("reason").substr(e.get("reason").rfind('_') + 1).c_str(), e.get("leader").c_str(),
                  e.get("epoch").c_str(), "preferred replica back in sync");
  }
  bool balanced = true;
  std::printf("   leaders now:");
  for (auto& p : c.partitions(topic)) {
    bool pref = !p.replicas.empty() && p.leader == p.replicas[0];
    balanced = balanced && pref;
    std::printf(" %s-%d=broker %d%s", topic.c_str(), p.partition, p.leader, pref ? "" : " (not preferred)");
  }
  std::printf("  -> %s\n", balanced ? "balanced again" : "NOT BALANCED");

  std::printf("\n== restarting c1: it must resume exactly at the committed offsets\n");
  auto args2 = common;
  args2.push_back("--log=" + log2);
  args2.push_back("--idle-exit-ms=3000");
  auto c2 = c.consumer(args2, "consumer-c1-run2");
  c2->wait();
  auto resumed = first_offsets(log2);
  bool ok_resume = !resumed.empty();
  for (auto& [p, off] : resumed) {
    bool same = off == get_or(committed_before, p, 0);
    ok_resume = ok_resume && same;
    std::printf("   partition %d: resumed at offset %6lld (committed before the crash %6lld) %s\n", p, (long long)off,
                (long long)get_or(committed_before, p, 0), same ? "OK" : "MISMATCH");
  }

  std::string dump = out + "/dump.csv";
  c.dump(topic, dump);
  std::printf("\n== checker (both producers, both consumer runs)\n");
  Json report = check({acks1, acks2}, dump, {log1, log2});
  report["committed_offsets_unchanged"] = offsets_survived;
  report["prerestart_records_changed"] = changed;
  report["resumed_from_committed"] = ok_resume;
  report["leaders_balanced_after_restart"] = balanced;
  bool ok = report.get("ok").boolean() && offsets_survived && changed == 0 && ok_resume && full_isr &&
            balanced && prod2_summary.get("failed").i64() == 0;
  report["ok"] = ok;

  Json summary = Json::object();
  summary["committed_before"] = offsets_json(committed_before);
  summary["committed_after"] = offsets_json(committed_after);
  summary["resumed_at"] = offsets_json(resumed);
  summary["records_before_crash"] = before.size();
  summary["restart_to_brokers_registered_ms"] = t_registered - t_restart;
  summary["restart_to_full_isr_ms"] = t_ready - t_restart;
  summary["first_write_after_restart_ms"] = first_ack >= 0 ? Json(first_ack - t_produce) : Json();
  summary["producer_before"] = prod_summary;
  summary["producer_after"] = prod2_summary;
  summary["check"] = report;
  write_json(out + "/summary.json", summary);
  std::printf("  RESULT (with restart checks): %s\n", ok ? "PASS" : "FAIL");
  std::printf("\nresults in %s\n", out.c_str());
  return ok ? 0 : 1;
}

int run_demo(int (*fn)(const Flags&), const Flags& f, const char* name) {
  try {
    return fn(f);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "%s: %s\n", name, e.what());
    return 1;
  }
}

int usage() {
  std::fprintf(stderr, "usage: elog-demo leader-failure|consumer-restart|rebalance|controller-failover|cluster-restart|all "
               "[flags]\n");
  return 2;
}

}  // namespace

int demo_main(int argc, char** argv) {
  Flags flags(argc, argv);
  if (flags.positional().empty()) return usage();
  const std::string& what = flags.positional()[0];
  if (what == "leader-failure") return run_demo(leader_failure, flags, "leader-failure");
  if (what == "consumer-restart") return run_demo(consumer_restart, flags, "consumer-restart");
  if (what == "rebalance") return run_demo(rebalance, flags, "rebalance");
  if (what == "controller-failover") return run_demo(controller_failover, flags, "controller-failover");
  if (what == "cluster-restart") return run_demo(cluster_restart, flags, "cluster-restart");
  if (what != "all") return usage();

  struct Item {
    const char* label;
    int (*fn)(const Flags&);
    std::vector<std::string> args;
  };
  std::vector<Item> items = {{"leader-failure --mode=kill", leader_failure, {"--mode=kill"}},
                             {"leader-failure --mode=pause", leader_failure, {"--mode=pause"}},
                             {"consumer-restart", consumer_restart, {}},
                             {"rebalance", rebalance, {}},
                             {"controller-failover", controller_failover, {}},
                             {"cluster-restart", cluster_restart, {}}};
  std::vector<std::pair<std::string, int>> results;
  for (auto& it : items) {
    std::printf("=================== %s\n", it.label);
    std::vector<std::string> sargs = {"elog-demo"};
    sargs.insert(sargs.end(), it.args.begin(), it.args.end());
    std::vector<char*> av;
    for (auto& s : sargs) av.push_back(s.data());
    Flags f(static_cast<int>(av.size()), av.data());
    int rc = run_demo(it.fn, f, it.label);
    std::printf("%s  %s\n", rc == 0 ? "PASS" : "FAIL", it.label);
    results.emplace_back(it.label, rc);
  }
  int status = 0;
  std::printf("\n=================== summary\n");
  for (auto& [label, rc] : results) {
    std::printf("%s  %s\n", rc == 0 ? "PASS" : "FAIL", label.c_str());
    if (rc) status = 1;
  }
  return status;
}

}  // namespace elog::harness

int main(int argc, char** argv) {
  elog::harness::init(argv[0]);
  return elog::harness::demo_main(argc, argv);
}
