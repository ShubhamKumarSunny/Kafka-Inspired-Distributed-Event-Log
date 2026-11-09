// Producer: routes each record to a partition by hashing its key (records
// without a key go round-robin), batches per partition, sends each batch to the
// partition leader and retries on leadership/epoch errors after refreshing
// metadata.
//
// Ordering: one sender thread per partition with at most one batch in flight,
// so retries never reorder records within a partition. Retries can duplicate
// a batch whose acknowledgement was lost - delivery is at-least-once.
#pragma once

#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/metadata.h"

namespace elog {

struct ProducerConfig {
  int acks = -1;              // -1: all in-sync replicas, 1: leader only
  int batch_records = 500;
  int linger_ms = 2;
  int request_timeout_ms = 2000;  // RPC deadline; a hung leader is abandoned after this
  int delivery_timeout_ms = 30000;
  int retry_backoff_ms = 50;
  size_t max_queued = 200000;
};

// Called once per record: OK with its partition and offset, or the final error.
using DeliveryCallback = std::function<void(pb::Code code, int32_t partition, int64_t offset)>;

class Producer {
 public:
  Producer(std::vector<std::string> controllers, ProducerConfig cfg);
  ~Producer();

  // Returns the chosen partition, or -1 if the topic is unknown (cb is called).
  int32_t send(const std::string& topic, std::string key, std::string value, DeliveryCallback cb);
  void flush();
  void close();

  static int32_t partition_for(const std::string& key, int32_t partitions);

  // Counters for reporting.
  std::atomic<int64_t> retries{0};
  std::atomic<int64_t> metadata_refreshes{0};

 private:
  struct Pending {
    std::string key;
    std::string value;
    int64_t timestamp_ms;
    int64_t enqueued_ms;
    DeliveryCallback cb;
  };
  struct Queue {
    std::mutex mu;
    std::condition_variable cv;
    std::deque<Pending> q;
    std::thread thread;
  };

  void sender_loop(std::string topic, int32_t partition, Queue* q);
  void send_batch(const std::string& topic, int32_t partition, std::vector<Pending>& batch);
  void complete(std::vector<Pending>& batch, pb::Code code, int32_t partition, int64_t base);

  ProducerConfig cfg_;
  ControllerClient ctl_;
  Metadata meta_;
  std::shared_ptr<ChannelCache> channels_;

  std::mutex mu_;
  std::condition_variable space_cv_;
  std::map<std::pair<std::string, int32_t>, std::unique_ptr<Queue>> queues_;
  std::atomic<bool> stopping_{false};
  std::atomic<uint32_t> round_robin_{0};
  int64_t outstanding_ = 0;  // guarded by mu_
};

}  // namespace elog
