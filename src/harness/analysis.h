// Shared measurements for the demos and benchmarks.
#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "harness/cluster.h"
#include "harness/json.h"

namespace elog::harness {

// Comma-separated fields, keeping empty ones; with max_parts the last field
// takes the rest of the line.
std::vector<std::string> csv_fields(const std::string& s, size_t max_parts = 0);

// Times (ms) from a leader failure at t_fail to: detection (controller commits
// broker_down), election (the new leader learns its role), catch-up (first
// write acknowledged on the partition after the failure). Fields present only
// when the corresponding event was found: failure_ts, detection_ms,
// election_ms, new_leader, new_epoch, catchup_ms, total_ms.
Json recovery_breakdown(const std::vector<Event>& events, const std::string& ack_log, const std::string& topic,
                        int partition, int victim, int64_t t_fail);

// partition -> first / last offset processed, from a consumer log.
std::map<int, int64_t> first_offsets(const std::string& consumer_log);
std::map<int, int64_t> last_offsets(const std::string& consumer_log);

// The JSON summary a tool prints as its last stdout line.
Json tool_summary(const std::string& stdout_text);

double median(std::vector<double> v);

// Removes and recreates a results directory.
void reset_dir(const std::string& dir);
void write_json(const std::string& path, const Json& j);
Json read_json(const std::string& path);

}  // namespace elog::harness
