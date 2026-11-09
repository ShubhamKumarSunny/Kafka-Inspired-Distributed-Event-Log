// elog-admin: topics, groups, cluster status and log inspection.
//
//   elog-admin --controllers=A,B,C <command> [args]
//     status                                   Raft role/term/commit of every controller node
//     brokers                                  registered brokers
//     create-topic NAME --partitions=N --rf=R [--min-isr=M]
//     describe [TOPIC]                         leader, epoch, replicas, ISR per partition
//     leader TOPIC PARTITION                   prints "<broker> <address> <epoch>"
//     groups | describe-group GROUP
//     broker-logs                              LEO / HW / role / epoch cache on every broker
//     dump TOPIC [--out=FILE]                  every committed record, as CSV
//     wait-ready --brokers=N [--topic=T --full-isr] [--timeout-ms=30000]
//     probe TOPIC PARTITION --broker=ID --epoch=E
//                                              send one record to broker ID claiming leader epoch E
//                                              and print the broker's answer (fencing demo)
#include <cstdio>
#include <fstream>
#include <iostream>
#include <thread>

#include "client/controller_client.h"
#include "common/util.h"
#include "storage/record.h"

namespace elog {

namespace {

int usage() {
  std::cerr << "usage: elog-admin --controllers=A,B,C <status|brokers|create-topic|describe|leader|groups|"
               "describe-group|broker-logs|dump|wait-ready|probe> ...\n";
  return 2;
}

bool metadata(ControllerClient& ctl, pb::MetadataResponse* resp, const std::string& topic = "") {
  pb::MetadataRequest req;
  if (!topic.empty()) req.add_topics(topic);
  if (!ctl.call(&pb::Controller::Stub::GetMetadata, req, resp) || resp->code() != pb::OK) {
    std::cerr << "cannot reach a controller leader: " << ctl.last_error() << "\n";
    return false;
  }
  return true;
}

std::string broker_addr(const pb::MetadataResponse& md, int32_t id) {
  for (const auto& b : md.brokers()) {
    if (b.id() == id) return b.address();
  }
  return "";
}

int cmd_status(ControllerClient& ctl) {
  int rc = 0;
  for (const auto& addr : ctl.addresses()) {
    auto stub = pb::Controller::NewStub(ctl.channels()->get(addr));
    grpc::ClientContext ctx;
    set_deadline_ms(&ctx, 1000);
    pb::StatusResponse s;
    grpc::Status st = stub->Status(&ctx, pb::StatusRequest(), &s);
    if (!st.ok()) {
      std::printf("%-22s DOWN (%s)\n", addr.c_str(), st.error_message().c_str());
      rc = 1;
      continue;
    }
    std::printf("%-22s node=%d role=%-9s term=%lld leader=%d commit=%lld applied=%lld log=%lld..%lld snapshot=%lld\n",
                addr.c_str(), s.node_id(), s.role().c_str(), (long long)s.term(), s.leader_id(),
                (long long)s.commit_index(), (long long)s.last_applied(), (long long)s.first_log_index(),
                (long long)s.last_log_index(), (long long)s.snapshot_index());
  }
  return rc;
}

int cmd_brokers(ControllerClient& ctl) {
  pb::MetadataResponse md;
  if (!metadata(ctl, &md)) return 1;
  for (const auto& b : md.brokers()) {
    std::printf("broker %d  %-22s %s  broker_epoch=%lld\n", b.id(), b.address().c_str(),
                b.alive() ? "alive " : "FENCED", (long long)b.broker_epoch());
  }
  return 0;
}

int cmd_create(ControllerClient& ctl, const Flags& f, const std::vector<std::string>& args) {
  if (args.size() < 2) return usage();
  pb::CreateTopicRequest req;
  req.set_name(args[1]);
  req.set_partitions(int32_t(f.get_int("partitions", 3)));
  req.set_replication_factor(int32_t(f.get_int("rf", 3)));
  req.set_min_isr(int32_t(f.get_int("min-isr", 0)));
  pb::CreateTopicResponse resp;
  if (!ctl.call(&pb::Controller::Stub::CreateTopic, req, &resp)) {
    std::cerr << "cannot reach a controller leader\n";
    return 1;
  }
  if (resp.code() == pb::TOPIC_ALREADY_EXISTS) {
    std::printf("topic %s already exists\n", args[1].c_str());
    return f.get_bool("if-not-exists", false) ? 0 : 1;
  }
  if (resp.code() != pb::OK) {
    std::cerr << "create-topic failed: " << pb::Code_Name(resp.code()) << " " << resp.message() << "\n";
    return 1;
  }
  std::printf("created topic %s: %d partitions, rf=%d, min.insync.replicas=%d\n", args[1].c_str(),
              resp.topic().partitions_size(), req.replication_factor(), resp.topic().min_isr());
  return 0;
}

int cmd_describe(ControllerClient& ctl, const std::vector<std::string>& args) {
  pb::MetadataResponse md;
  if (!metadata(ctl, &md, args.size() > 1 ? args[1] : "")) return 1;
  for (const auto& t : md.topics()) {
    std::printf("topic %s  partitions=%d  min.insync.replicas=%d\n", t.name().c_str(), t.partitions_size(), t.min_isr());
    for (const auto& p : t.partitions()) {
      std::vector<int32_t> reps(p.replicas().begin(), p.replicas().end());
      std::vector<int32_t> isr(p.isr().begin(), p.isr().end());
      std::printf("  partition %-3d leader=%-3d epoch=%-3d replicas=[%s] isr=[%s] version=%d\n", p.partition(),
                  p.leader(), p.leader_epoch(), join_ints(reps).c_str(), join_ints(isr).c_str(), p.version());
    }
  }
  return 0;
}

int cmd_leader(ControllerClient& ctl, const std::vector<std::string>& args) {
  if (args.size() < 3) return usage();
  pb::MetadataResponse md;
  if (!metadata(ctl, &md, args[1]) || md.topics_size() == 0) return 1;
  int p = std::atoi(args[2].c_str());
  if (p < 0 || p >= md.topics(0).partitions_size()) return 1;
  const auto& ps = md.topics(0).partitions(p);
  std::printf("%d %s %d\n", ps.leader(), broker_addr(md, ps.leader()).c_str(), ps.leader_epoch());
  return ps.leader() >= 0 ? 0 : 1;
}

int cmd_groups(ControllerClient& ctl) {
  pb::ListGroupsResponse resp;
  if (!ctl.call(&pb::Controller::Stub::ListGroups, pb::ListGroupsRequest(), &resp)) return 1;
  for (const auto& g : resp.groups()) std::printf("%s\n", g.c_str());
  return 0;
}

int cmd_describe_group(ControllerClient& ctl, const std::vector<std::string>& args) {
  if (args.size() < 2) return usage();
  pb::DescribeGroupRequest req;
  req.set_group(args[1]);
  pb::DescribeGroupResponse resp;
  if (!ctl.call(&pb::Controller::Stub::DescribeGroup, req, &resp) || resp.code() != pb::OK) {
    std::cerr << "unknown group or controller unreachable\n";
    return 1;
  }
  std::printf("group %s  state=%s  generation=%d  members=%d\n", resp.group().c_str(), resp.state().c_str(),
              resp.generation(), resp.members_size());
  for (const auto& m : resp.members()) {
    std::string a;
    for (const auto& tp : m.assignment()) a += (a.empty() ? "" : ",") + tp.topic() + "-" + std::to_string(tp.partition());
    std::printf("  member %-24s rejoined=%d assignment=[%s]\n", m.member_id().c_str(), m.rejoined(), a.c_str());
  }
  for (const auto& o : resp.offsets()) {
    std::printf("  committed %s-%d = %lld\n", o.topic().c_str(), o.partition(), (long long)o.offset());
  }
  return 0;
}

int cmd_broker_logs(ControllerClient& ctl) {
  pb::MetadataResponse md;
  if (!metadata(ctl, &md)) return 1;
  for (const auto& b : md.brokers()) {
    auto stub = pb::Broker::NewStub(ctl.channels()->get(b.address()));
    grpc::ClientContext ctx;
    set_deadline_ms(&ctx, 1000);
    pb::DescribeLogResponse resp;
    if (!stub->DescribeLog(&ctx, pb::DescribeLogRequest(), &resp).ok()) {
      std::printf("broker %d (%s): unreachable\n", b.id(), b.address().c_str());
      continue;
    }
    std::printf("broker %d (%s)%s\n", b.id(), b.address().c_str(), resp.fenced() ? "  [no lease]" : "");
    for (const auto& p : resp.partitions()) {
      std::vector<int32_t> isr(p.isr().begin(), p.isr().end());
      std::printf("  %s-%d %-8s epoch=%-3d LEO=%-8lld HW=%-8lld isr=[%s] epochs=[%s] producers=%d dedup=%lld\n",
                  p.topic().c_str(), p.partition(), p.role().c_str(), p.leader_epoch(),
                  (long long)p.log_end_offset(), (long long)p.high_watermark(), join_ints(isr).c_str(),
                  p.epoch_cache().c_str(), p.producers(), (long long)p.duplicates_absorbed());
    }
  }
  return 0;
}

// Reads every committed record of every partition from its current leader.
int cmd_dump(ControllerClient& ctl, const Flags& f, const std::vector<std::string>& args) {
  if (args.size() < 2) return usage();
  std::string out_path = f.get("out", "");
  std::ofstream file;
  if (!out_path.empty()) file.open(out_path);
  std::ostream& out = out_path.empty() ? std::cout : file;
  out << "partition,offset,epoch,key,value\n";
  pb::MetadataResponse md;
  if (!metadata(ctl, &md, args[1]) || md.topics_size() == 0) {
    std::cerr << "unknown topic\n";
    return 1;
  }
  int64_t total = 0;
  for (int p = 0; p < md.topics(0).partitions_size(); p++) {
    int64_t offset = 0, hw = -1;
    for (int attempt = 0; attempt < 100 && (hw < 0 || offset < hw); attempt++) {
      pb::MetadataResponse m2;
      if (!metadata(ctl, &m2, args[1])) return 1;
      const auto& ps = m2.topics(0).partitions(p);
      auto stub = pb::Broker::NewStub(ctl.channels()->get(broker_addr(m2, ps.leader())));
      while (true) {
        pb::FetchRequest req;
        req.set_topic(args[1]);
        req.set_partition(p);
        req.set_leader_epoch(ps.leader_epoch());
        req.set_offset(offset);
        req.set_max_bytes(4 << 20);
        grpc::ClientContext ctx;
        set_deadline_ms(&ctx, 5000);
        pb::FetchResponse resp;
        if (!stub->Fetch(&ctx, req, &resp).ok() || resp.code() != pb::OK) break;
        hw = resp.high_watermark();
        RecordIterator it(resp.records());
        RecordView rv;
        bool any = false;
        while (it.next(&rv)) {
          out << p << "," << rv.offset << "," << rv.epoch << "," << rv.key << "," << rv.value << "\n";
          offset = rv.offset + 1;
          total++;
          any = true;
        }
        if (!any || offset >= hw) break;
      }
      if (hw >= 0 && offset >= hw) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    if (hw < 0 || offset < hw) {
      std::cerr << "could not read partition " << p << " completely\n";
      return 1;
    }
  }
  std::cerr << "dumped " << total << " records\n";
  return 0;
}

int cmd_probe(ControllerClient& ctl, const Flags& f, const std::vector<std::string>& args) {
  if (args.size() < 3 || !f.has("broker")) return usage();
  pb::MetadataResponse md;
  if (!metadata(ctl, &md)) return 1;
  std::string addr = broker_addr(md, int32_t(f.get_int("broker", -1)));
  if (addr.empty()) {
    std::cerr << "unknown broker\n";
    return 1;
  }
  pb::ProduceRequest req;
  req.set_topic(args[1]);
  req.set_partition(std::atoi(args[2].c_str()));
  req.set_leader_epoch(int32_t(f.get_int("epoch", -1)));
  req.set_acks(-1);
  req.set_timeout_ms(2000);
  pb::Record* r = req.add_records();
  r->set_key("probe");
  r->set_value("probe:probe:-1:");
  auto stub = pb::Broker::NewStub(ctl.channels()->get(addr));
  grpc::ClientContext ctx;
  set_deadline_ms(&ctx, 4000);
  pb::ProduceResponse resp;
  grpc::Status st = stub->Produce(&ctx, req, &resp);
  if (!st.ok()) {
    std::printf("RPC_FAILED %s\n", st.error_message().c_str());
    return 1;
  }
  std::printf("%s broker_epoch_view=%d base_offset=%lld\n", pb::Code_Name(resp.code()).c_str(), resp.leader_epoch(),
              (long long)resp.base_offset());
  return 0;
}

int cmd_wait_ready(ControllerClient& ctl, const Flags& f) {
  int want = int(f.get_int("brokers", 3));
  std::string topic = f.get("topic", "");
  bool full_isr = f.get_bool("full-isr", false);
  int64_t deadline = mono_ms() + f.get_int("timeout-ms", 30000);
  while (mono_ms() < deadline) {
    pb::MetadataRequest req;
    if (!topic.empty()) req.add_topics(topic);
    pb::MetadataResponse md;
    if (ctl.call(&pb::Controller::Stub::GetMetadata, req, &md, 1000) && md.code() == pb::OK) {
      int alive = 0;
      for (const auto& b : md.brokers()) alive += b.alive();
      bool ok = alive >= want;
      if (ok && !topic.empty()) {
        ok = md.topics_size() == 1;
        for (int i = 0; ok && i < md.topics(0).partitions_size(); i++) {
          const auto& ps = md.topics(0).partitions(i);
          ok = ps.leader() >= 0 && (!full_isr || ps.isr_size() == ps.replicas_size());
        }
      }
      if (ok) return 0;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  std::cerr << "timed out waiting for cluster\n";
  return 1;
}

}  // namespace

int tool_main(int argc, char** argv) {
  Flags f(argc, argv);
  log_init("admin", Level::WARN);
  const auto& args = f.positional();
  if (args.empty()) return usage();
  ControllerClient ctl(split(f.get("controllers", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"), ','));
  const std::string& cmd = args[0];
  if (cmd == "status") return cmd_status(ctl);
  if (cmd == "brokers") return cmd_brokers(ctl);
  if (cmd == "create-topic") return cmd_create(ctl, f, args);
  if (cmd == "describe") return cmd_describe(ctl, args);
  if (cmd == "leader") return cmd_leader(ctl, args);
  if (cmd == "groups") return cmd_groups(ctl);
  if (cmd == "describe-group") return cmd_describe_group(ctl, args);
  if (cmd == "broker-logs") return cmd_broker_logs(ctl);
  if (cmd == "dump") return cmd_dump(ctl, f, args);
  if (cmd == "wait-ready") return cmd_wait_ready(ctl, f);
  if (cmd == "probe") return cmd_probe(ctl, f, args);
  return usage();
}

}  // namespace elog

int main(int argc, char** argv) { return elog::tool_main(argc, argv); }
