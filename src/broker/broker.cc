#include "broker/broker.h"

#include <chrono>

#include "common/fileutil.h"
#include "common/util.h"

namespace elog {

BrokerServer::BrokerServer(BrokerConfig cfg)
    : cfg_(std::move(cfg)), ctl_(cfg_.controllers), channels_(std::make_shared<ChannelCache>()) {
  make_dirs(cfg_.data_dir);
  running_ = true;
  // Re-open replicas already on disk so their logs are recovered up front.
  for (const auto& name : list_dir(cfg_.data_dir)) {
    auto dash = name.rfind('-');
    if (dash == std::string::npos || dash == 0) continue;
    std::string num = name.substr(dash + 1);
    if (num.empty() || num.find_first_not_of("0123456789") != std::string::npos) continue;
    get_or_create(name.substr(0, dash), std::stoi(num));
  }
}

BrokerServer::~BrokerServer() { stop(); }

void BrokerServer::start() {
  server_ = start_server(cfg_.listen_address, {this});
  threads_.emplace_back([this] { heartbeat_loop(); });
  threads_.emplace_back([this] { isr_loop(); });
  threads_.emplace_back([this] { flush_loop(); });
  ELOG(INFO) << "broker " << cfg_.id << " listening on " << cfg_.listen_address << " (advertised "
             << cfg_.advertised_address << ")";
}

void BrokerServer::wait() { server_->Wait(); }

void BrokerServer::stop() {
  if (!running_.exchange(false)) return;
  for (auto& p : all_partitions()) p->wake_all();
  if (server_) server_->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(500));
  std::vector<std::thread> threads;
  {
    std::lock_guard<std::mutex> g(mu_);
    threads.swap(threads_);
  }
  for (auto& t : threads) t.join();
  for (auto& p : all_partitions()) p->flush_and_checkpoint();
}

std::shared_ptr<Partition> BrokerServer::get(const std::string& topic, int32_t partition) {
  std::lock_guard<std::mutex> g(mu_);
  auto it = partitions_.find({topic, partition});
  return it == partitions_.end() ? nullptr : it->second;
}

std::shared_ptr<Partition> BrokerServer::get_or_create(const std::string& topic, int32_t partition) {
  std::lock_guard<std::mutex> g(mu_);
  auto& p = partitions_[{topic, partition}];
  if (!p) {
    std::string dir = cfg_.data_dir + "/" + topic + "-" + std::to_string(partition);
    p = std::make_shared<Partition>(topic, partition, dir, cfg_.log, cfg_.id, &lease_until_);
    if (running_) threads_.emplace_back([this, p] { fetcher_loop(p); });
  }
  return p;
}

std::vector<std::shared_ptr<Partition>> BrokerServer::all_partitions() {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<std::shared_ptr<Partition>> out;
  for (const auto& p : partitions_) out.push_back(p.second);
  return out;
}

std::string BrokerServer::broker_address(int32_t id) {
  std::lock_guard<std::mutex> g(mu_);
  auto it = broker_addrs_.find(id);
  return it == broker_addrs_.end() ? "" : it->second;
}

// ------------------------------------------------------------ background

void BrokerServer::heartbeat_loop() {
  bool had_lease = false;
  while (running_) {
    int64_t start = mono_ms();
    if (broker_epoch_ < 0) {
      pb::RegisterBrokerRequest req;
      req.set_broker_id(cfg_.id);
      req.set_address(cfg_.advertised_address);
      pb::RegisterBrokerResponse resp;
      if (ctl_.call(&pb::Controller::Stub::RegisterBroker, req, &resp, 1000, 1000) && resp.code() == pb::OK) {
        broker_epoch_ = resp.broker_epoch();
        EVENT("broker_registered") << " broker=" << cfg_.id << " broker_epoch=" << resp.broker_epoch();
      } else {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        continue;
      }
    }
    pb::BrokerHeartbeatRequest req;
    req.set_broker_id(cfg_.id);
    req.set_broker_epoch(broker_epoch_);
    pb::BrokerHeartbeatResponse resp;
    bool ok = ctl_.call(&pb::Controller::Stub::BrokerHeartbeat, req, &resp, cfg_.heartbeat_ms * 3,
                        cfg_.heartbeat_ms * 2);
    if (ok && resp.code() == pb::OK) {
      lease_until_ = start + cfg_.session_timeout_ms;
      if (!had_lease) EVENT("lease_acquired") << " broker=" << cfg_.id;
      had_lease = true;
      {
        std::lock_guard<std::mutex> g(mu_);
        for (const auto& b : resp.brokers()) broker_addrs_[b.id()] = b.address();
      }
      for (const auto& ps : resp.partitions()) get_or_create(ps.topic(), ps.partition())->apply_state(ps);
    } else if (ok && resp.code() == pb::STALE_BROKER_EPOCH) {
      // The controller declared us dead (e.g. we were paused). Stop leading
      // immediately and register again as a new incarnation.
      EVENT("broker_fenced") << " broker=" << cfg_.id << " broker_epoch=" << broker_epoch_.load();
      lease_until_ = 0;
      broker_epoch_ = -1;
      had_lease = false;
      for (auto& p : all_partitions()) p->wake_all();
      continue;
    }
    if (had_lease && mono_ms() > lease_until_) {
      EVENT("lease_expired") << " broker=" << cfg_.id;
      had_lease = false;
      for (auto& p : all_partitions()) p->wake_all();
    }
    int64_t sleep = cfg_.heartbeat_ms - (mono_ms() - start);
    if (sleep > 0) std::this_thread::sleep_for(std::chrono::milliseconds(sleep));
  }
}

void BrokerServer::isr_loop() {
  while (running_) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    int64_t epoch = broker_epoch_;
    if (epoch < 0) continue;
    for (auto& p : all_partitions()) {
      pb::AlterIsrRequest req;
      if (!p->isr_change_needed(mono_ms(), cfg_.replica_lag_ms, cfg_.id, epoch, &req)) continue;
      pb::AlterIsrResponse resp;
      bool ok = ctl_.call(&pb::Controller::Stub::AlterIsr, req, &resp, 2000, 1000);
      p->isr_change_done(ok, resp);
    }
  }
}

void BrokerServer::flush_loop() {
  while (running_) {
    std::this_thread::sleep_for(std::chrono::milliseconds(std::max(10, cfg_.flush_interval_ms)));
    for (auto& p : all_partitions()) p->flush_and_checkpoint();
  }
}

void BrokerServer::fetcher_loop(std::shared_ptr<Partition> p) {
  while (running_) {
    Partition::FetchTarget t = p->wait_fetch_target(100);
    if (!t.valid) continue;
    std::string addr = broker_address(t.leader);
    if (addr.empty()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      continue;
    }
    pb::ReplicaFetchRequest req;
    req.set_topic(p->topic());
    req.set_partition(p->id());
    req.set_replica_id(cfg_.id);
    req.set_leader_epoch(t.epoch);
    req.set_fetch_offset(t.fetch_offset);
    req.set_last_fetched_epoch(t.last_epoch);
    req.set_known_hw(t.hw);
    req.set_max_bytes(cfg_.replica_fetch_max_bytes);
    req.set_max_wait_ms(cfg_.replica_fetch_wait_ms);
    auto stub = pb::Broker::NewStub(channels_->get(addr));
    grpc::ClientContext ctx;
    set_deadline_ms(&ctx, cfg_.replica_fetch_wait_ms + 2000);
    pb::ReplicaFetchResponse resp;
    grpc::Status st = stub->ReplicaFetch(&ctx, req, &resp);
    if (!st.ok()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      continue;
    }
    if (resp.code() == pb::OK) {
      p->apply_fetch_response(t.epoch, resp);
    } else {
      // Leader and follower disagree on the epoch; wait for fresh metadata.
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
  }
}

// ------------------------------------------------------------ RPCs

grpc::Status BrokerServer::Produce(grpc::ServerContext*, const pb::ProduceRequest* req,
                                   pb::ProduceResponse* resp) {
  auto p = get(req->topic(), req->partition());
  if (!p) {
    resp->set_code(pb::UNKNOWN_TOPIC_OR_PARTITION);
  } else {
    p->produce(*req, resp);
  }
  return grpc::Status::OK;
}

grpc::Status BrokerServer::Fetch(grpc::ServerContext*, const pb::FetchRequest* req, pb::FetchResponse* resp) {
  auto p = get(req->topic(), req->partition());
  if (!p) {
    resp->set_code(pb::UNKNOWN_TOPIC_OR_PARTITION);
  } else {
    p->fetch(*req, resp);
  }
  return grpc::Status::OK;
}

grpc::Status BrokerServer::ReplicaFetch(grpc::ServerContext*, const pb::ReplicaFetchRequest* req,
                                        pb::ReplicaFetchResponse* resp) {
  auto p = get(req->topic(), req->partition());
  if (!p) {
    resp->set_code(pb::UNKNOWN_TOPIC_OR_PARTITION);
  } else {
    p->replica_fetch(*req, resp);
  }
  return grpc::Status::OK;
}

grpc::Status BrokerServer::ListOffsets(grpc::ServerContext*, const pb::ListOffsetsRequest* req,
                                       pb::ListOffsetsResponse* resp) {
  auto p = get(req->topic(), req->partition());
  if (!p) {
    resp->set_code(pb::UNKNOWN_TOPIC_OR_PARTITION);
  } else {
    p->list_offsets(resp);
  }
  return grpc::Status::OK;
}

grpc::Status BrokerServer::DescribeLog(grpc::ServerContext*, const pb::DescribeLogRequest*,
                                       pb::DescribeLogResponse* resp) {
  resp->set_broker_id(cfg_.id);
  resp->set_fenced(mono_ms() > lease_until_);
  resp->set_broker_epoch(broker_epoch_);
  for (auto& p : all_partitions()) p->describe(resp->add_partitions());
  return grpc::Status::OK;
}

}  // namespace elog
