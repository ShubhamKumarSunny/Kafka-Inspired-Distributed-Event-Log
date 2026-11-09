// Client-side cache of cluster metadata (partition leaders + epochs, broker
// addresses), refreshed from the controller whenever a broker reports that
// the client's view is stale.
#pragma once

#include <map>
#include <mutex>
#include <string>
#include <vector>

#include "client/controller_client.h"

namespace elog {

struct LeaderInfo {
  int32_t leader = -1;
  int32_t epoch = -1;
  std::string address;
};

class Metadata {
 public:
  explicit Metadata(ControllerClient* ctl) : ctl_(ctl) {}

  bool refresh(int timeout_ms = 3000);
  // Refresh unless another caller refreshed in the last `min_interval_ms`.
  void refresh_if_older(int64_t min_interval_ms);

  int32_t partition_count(const std::string& topic);  // -1 if unknown
  bool leader(const std::string& topic, int32_t partition, LeaderInfo* out);
  std::vector<pb::TopicInfo> topics();

 private:
  ControllerClient* ctl_;
  std::mutex mu_;
  std::map<std::string, pb::TopicInfo> topics_;
  std::map<int32_t, std::string> brokers_;
  int64_t last_refresh_ms_ = 0;
};

}  // namespace elog
