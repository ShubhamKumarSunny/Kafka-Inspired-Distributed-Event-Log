// Broker process: hosts partition replicas and the Broker gRPC service.
//
// Background threads:
//   heartbeat  - registers with the controller, then heartbeats; each reply
//                renews the broker's lease and carries the authoritative
//                state (leader, epoch, ISR) of every partition it replicates.
//   isr        - for partitions it leads, shrinks/expands the ISR via AlterIsr.
//   flush      - periodic fsync + high-watermark checkpoint.
//   fetcher    - one per partition; pulls from the leader while a follower.
//
// Lease: the broker only acts as a leader while its last successful heartbeat
// was *sent* less than session_timeout ago. The controller declares it dead
// only after session_timeout since it *received* that heartbeat, so the old
// leader always stops serving before a new leader is elected.
#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "broker/partition.h"
#include "client/controller_client.h"
#include "elog.grpc.pb.h"

namespace elog {

struct BrokerConfig {
  int32_t id = 1;
  std::string listen_address;
  std::string advertised_address;
  std::string data_dir;
  std::vector<std::string> controllers;
  LogConfig log;
  int heartbeat_ms = 200;
  int session_timeout_ms = 2000;
  int replica_lag_ms = 3000;
  int flush_interval_ms = 1000;
  int replica_fetch_max_bytes = 1 << 20;
  int replica_fetch_wait_ms = 500;
};

class BrokerServer final : public pb::Broker::Service {
 public:
  explicit BrokerServer(BrokerConfig cfg);
  ~BrokerServer() override;

  void start();
  void wait();
  void stop();

  grpc::Status Produce(grpc::ServerContext*, const pb::ProduceRequest*, pb::ProduceResponse*) override;
  grpc::Status Fetch(grpc::ServerContext*, const pb::FetchRequest*, pb::FetchResponse*) override;
  grpc::Status ReplicaFetch(grpc::ServerContext*, const pb::ReplicaFetchRequest*,
                            pb::ReplicaFetchResponse*) override;
  grpc::Status ListOffsets(grpc::ServerContext*, const pb::ListOffsetsRequest*, pb::ListOffsetsResponse*) override;
  grpc::Status DescribeLog(grpc::ServerContext*, const pb::DescribeLogRequest*, pb::DescribeLogResponse*) override;

 private:
  std::shared_ptr<Partition> get(const std::string& topic, int32_t partition);
  std::shared_ptr<Partition> get_or_create(const std::string& topic, int32_t partition);
  std::vector<std::shared_ptr<Partition>> all_partitions();
  std::string broker_address(int32_t id);

  void heartbeat_loop();
  void isr_loop();
  void flush_loop();
  void fetcher_loop(std::shared_ptr<Partition> p);

  BrokerConfig cfg_;
  ControllerClient ctl_;
  std::shared_ptr<ChannelCache> channels_;
  std::unique_ptr<grpc::Server> server_;
  std::atomic<bool> running_{false};
  std::atomic<int64_t> broker_epoch_{-1};
  std::atomic<int64_t> lease_until_{0};

  std::mutex mu_;
  std::map<std::pair<std::string, int32_t>, std::shared_ptr<Partition>> partitions_;
  std::map<int32_t, std::string> broker_addrs_;
  std::vector<std::thread> threads_;
};

}  // namespace elog
