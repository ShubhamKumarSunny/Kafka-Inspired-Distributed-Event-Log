// SVG charts of the benchmark results (no plotting library needed).
#pragma once

#include <string>

#include "harness/json.h"

namespace elog::harness {

// rows: results/bench/throughput.json. Four panels: partitions, replication
// factor / acks / fsync, batch size, record size.
void plot_throughput(const Json& rows, const std::string& svg_path);
// rows: results/bench/recovery.json. Stacked detection / election / catch-up
// per broker session timeout (medians).
void plot_recovery(const Json& rows, const std::string& svg_path);

}  // namespace elog::harness
