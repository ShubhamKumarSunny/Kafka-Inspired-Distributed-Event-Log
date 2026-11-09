// Group consumer with at-least-once delivery.
//
//   poll()   - first commits (if due) the records returned by the *previous*
//              poll, which the application has processed by now; then
//              returns new records from the assigned partitions.
//   rebalance- when the coordinator reports a rebalance, the consumer commits
//              what it processed, revokes its partitions, rejoins and resumes
//              every new partition from its committed offset.
//
// A crash between processing and committing re-delivers those records to the
// next owner (duplicates, never gaps): at-least-once.
#pragma once

#include <atomic>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/metadata.h"

namespace elog {

struct ConsumerConfig {
  std::string group;
  std::string client_id = "consumer";
  std::vector<std::string> topics;
  int session_timeout_ms = 6000;
  int heartbeat_ms = 500;
  bool auto_commit = true;
  int auto_commit_interval_ms = 1000;
  int fetch_max_bytes = 1 << 20;
  int fetch_max_wait_ms = 200;
  // poll() returns at most this many records; the rest stay buffered. Keeps
  // the processed-but-uncommitted window (re-delivered after a crash) small.
  int max_poll_records = 500;
  bool reset_to_earliest = true;  // where to start without a committed offset
};

struct ConsumedRecord {
  std::string topic;
  int32_t partition;
  int64_t offset;
  int32_t epoch;
  int64_t timestamp_ms;
  std::string key;
  std::string value;
};

using TP = std::pair<std::string, int32_t>;

class Consumer {
 public:
  Consumer(std::vector<std::string> controllers, ConsumerConfig cfg);
  ~Consumer();

  std::vector<ConsumedRecord> poll(int timeout_ms);
  // Commits everything returned by poll() so far (call after processing it).
  bool commit_sync();
  // Commit, leave the group (triggers an immediate rebalance for the others).
  void close();

  int32_t generation() const { return generation_; }
  std::string member_id();
  std::vector<TP> assignment();

  std::function<void(int32_t generation, const std::vector<TP>&)> on_assigned;
  std::function<void(int32_t generation, const std::vector<TP>&)> on_revoked;

 private:
  void heartbeat_loop();
  void rebalance();
  void join();
  void init_positions();
  bool commit(const std::map<TP, int64_t>& offsets);
  bool fetch_partition(const TP& tp, int max_wait_ms, std::deque<ConsumedRecord>* out);
  int64_t reset_offset(const TP& tp);

  ConsumerConfig cfg_;
  ControllerClient ctl_;
  Metadata meta_;
  std::shared_ptr<ChannelCache> channels_;

  std::mutex mu_;  // member_id_, generation_ (for the heartbeat thread)
  std::string member_id_;
  std::atomic<int32_t> generation_{-1};
  std::atomic<bool> joined_{false};
  bool closed_ = false;
  std::vector<TP> assignment_;
  std::map<TP, int64_t> position_;   // next offset to fetch
  std::map<TP, int64_t> returned_;   // offset after the last record returned by poll
  std::map<TP, int64_t> committed_;  // last committed
  std::deque<ConsumedRecord> buffer_;  // fetched, not yet returned by poll()
  size_t rr_ = 0;
  int64_t last_commit_ms_ = 0;

  std::atomic<bool> rebalance_needed_{false};
  std::atomic<bool> member_unknown_{false};
  std::atomic<bool> stopping_{false};
  std::thread heartbeat_thread_;
};

}  // namespace elog
