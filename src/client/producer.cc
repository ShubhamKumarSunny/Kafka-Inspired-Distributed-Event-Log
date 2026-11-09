#include "client/producer.h"

#include <algorithm>
#include <chrono>
#include <stdexcept>

namespace elog {

Producer::Producer(std::vector<std::string> controllers, ProducerConfig cfg)
    : cfg_(cfg), ctl_(std::move(controllers)), meta_(&ctl_), channels_(ctl_.channels()) {
  if (cfg_.idempotence) {
    pb::InitProducerIdResponse resp;
    if (!ctl_.call(&pb::Controller::Stub::InitProducerId, pb::InitProducerIdRequest(), &resp, 30000) ||
        resp.code() != pb::OK) {
      throw std::runtime_error("cannot get a producer id from the controller: " + ctl_.last_error());
    }
    producer_id_ = resp.producer_id();
  }
  meta_.refresh();
}

Producer::~Producer() { close(); }

int32_t Producer::partition_for(const std::string& key, int32_t partitions) {
  uint32_t h = 2166136261u;  // FNV-1a
  for (unsigned char c : key) {
    h ^= c;
    h *= 16777619u;
  }
  return int32_t((h & 0x7fffffffu) % uint32_t(partitions));
}

int32_t Producer::send(const std::string& topic, std::string key, std::string value, DeliveryCallback cb) {
  int32_t n = meta_.partition_count(topic);
  if (n < 0) {
    meta_.refresh();
    n = meta_.partition_count(topic);
  }
  if (n < 0) {
    cb(pb::UNKNOWN_TOPIC_OR_PARTITION, -1, -1);
    return -1;
  }
  int32_t p = key.empty() ? int32_t(round_robin_++ % uint32_t(n)) : partition_for(key, n);
  Queue* q;
  {
    std::unique_lock<std::mutex> lk(mu_);
    space_cv_.wait(lk, [&] { return outstanding_ < int64_t(cfg_.max_queued) || stopping_; });
    outstanding_++;
    auto& slot = queues_[{topic, p}];
    if (!slot) {
      slot = std::make_unique<Queue>();
      Queue* raw = slot.get();
      raw->thread = std::thread([this, topic, p, raw] { sender_loop(topic, p, raw); });
    }
    q = slot.get();
  }
  {
    std::lock_guard<std::mutex> g(q->mu);
    q->q.push_back(Pending{std::move(key), std::move(value), now_ms(), mono_ms(), std::move(cb)});
  }
  q->cv.notify_one();
  return p;
}

void Producer::sender_loop(std::string topic, int32_t partition, Queue* q) {
  while (true) {
    std::vector<Pending> batch;
    {
      std::unique_lock<std::mutex> lk(q->mu);
      q->cv.wait(lk, [&] { return !q->q.empty() || stopping_; });
      if (q->q.empty()) return;
      if (int(q->q.size()) < cfg_.batch_records && cfg_.linger_ms > 0 && !stopping_) {
        auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(cfg_.linger_ms);
        q->cv.wait_until(lk, until, [&] { return int(q->q.size()) >= cfg_.batch_records || stopping_; });
      }
      size_t n = std::min(q->q.size(), size_t(cfg_.batch_records));
      batch.reserve(n);
      for (size_t i = 0; i < n; i++) {
        batch.push_back(std::move(q->q.front()));
        q->q.pop_front();
      }
    }
    send_batch(topic, partition, q, batch);
  }
}

void Producer::send_batch(const std::string& topic, int32_t partition, Queue* q, std::vector<Pending>& batch) {
  int64_t deadline = batch.front().enqueued_ms + cfg_.delivery_timeout_ms;
  pb::ProduceRequest req;
  req.set_topic(topic);
  req.set_partition(partition);
  req.set_acks(cfg_.acks);
  // The broker gives up waiting for the ISR a little before our deadline, so
  // a slow commit is reported as REQUEST_TIMED_OUT rather than a lost RPC.
  req.set_timeout_ms(std::max(100, cfg_.request_timeout_ms - 250));
  if (producer_id_ > 0) {
    // Every attempt carries the same sequence numbers. They are used up even
    // if the batch fails for good: it may have been appended anyway, so they
    // must never name different records (the broker accepts the gap).
    req.set_producer_id(producer_id_);
    req.set_base_sequence(q->next_sequence);
    q->next_sequence += int32_t(batch.size());
  }
  for (const auto& r : batch) {
    pb::Record* rec = req.add_records();
    rec->set_key(r.key);
    rec->set_value(r.value);
    rec->set_timestamp_ms(r.timestamp_ms);
  }
  while (true) {
    LeaderInfo li;
    pb::Code code;
    if (!meta_.leader(topic, partition, &li)) {
      code = pb::LEADER_NOT_AVAILABLE;
      meta_.refresh_if_older(100);
      metadata_refreshes++;
    } else {
      req.set_leader_epoch(li.epoch);
      auto stub = pb::Broker::NewStub(channels_->get(li.address));
      grpc::ClientContext ctx;
      set_deadline_ms(&ctx, cfg_.request_timeout_ms);
      pb::ProduceResponse resp;
      grpc::Status st = stub->Produce(&ctx, req, &resp);
      if (st.ok() && resp.code() == pb::OK) {
        complete(batch, pb::OK, partition, resp.base_offset(), resp.duplicate_records(),
                 resp.appended_base_offset());
        return;
      }
      if (st.ok() && resp.code() == pb::DUPLICATE_SEQUENCE) {
        // Already in the log, but too old for the broker to know its offsets.
        complete(batch, pb::OK, partition, -1);
        return;
      }
      code = st.ok() ? resp.code() : pb::LEADER_NOT_AVAILABLE;
      bool retriable = code == pb::NOT_LEADER || code == pb::FENCED_LEADER_EPOCH ||
                       code == pb::UNKNOWN_LEADER_EPOCH || code == pb::BROKER_FENCED ||
                       code == pb::NOT_ENOUGH_REPLICAS || code == pb::REQUEST_TIMED_OUT ||
                       code == pb::LEADER_NOT_AVAILABLE || code == pb::UNKNOWN_TOPIC_OR_PARTITION;
      if (!retriable) {
        complete(batch, code, partition, -1);
        return;
      }
      // UNKNOWN_LEADER_EPOCH: the broker is behind us, it will catch up.
      if (code != pb::UNKNOWN_LEADER_EPOCH && code != pb::REQUEST_TIMED_OUT) {
        meta_.refresh_if_older(50);
        metadata_refreshes++;
      }
    }
    if (mono_ms() >= deadline || stopping_) {
      complete(batch, code, partition, -1);
      return;
    }
    retries++;
    std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.retry_backoff_ms));
  }
}

void Producer::complete(std::vector<Pending>& batch, pb::Code code, int32_t partition, int64_t base, int32_t dup,
                        int64_t appended_base) {
  for (size_t i = 0; i < batch.size(); i++) {
    int64_t offset = -1;
    if (code == pb::OK && base >= 0) {
      offset = (dup > 0 && int64_t(i) >= dup && appended_base >= 0) ? appended_base + (int64_t(i) - dup)
                                                                    : base + int64_t(i);
    }
    if (batch[i].cb) batch[i].cb(code, partition, offset);
  }
  std::lock_guard<std::mutex> g(mu_);
  outstanding_ -= int64_t(batch.size());
  space_cv_.notify_all();
}

void Producer::flush() {
  std::unique_lock<std::mutex> lk(mu_);
  space_cv_.wait(lk, [&] { return outstanding_ == 0; });
}

void Producer::close() {
  if (stopping_) return;
  flush();
  stopping_ = true;
  std::vector<Queue*> qs;
  {
    std::lock_guard<std::mutex> g(mu_);
    for (auto& q : queues_) qs.push_back(q.second.get());
  }
  for (Queue* q : qs) {
    { std::lock_guard<std::mutex> g(q->mu); }
    q->cv.notify_all();
    q->thread.join();
  }
}

}  // namespace elog
