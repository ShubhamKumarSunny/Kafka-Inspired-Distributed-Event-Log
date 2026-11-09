// Small shared helpers: clocks, string utilities, command-line flags, logging.
#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <sstream>
#include <string>
#include <vector>

namespace elog {

// Wall-clock milliseconds (comparable across processes on one machine; used
// for EVENT lines and recovery-time measurements).
inline int64_t now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

// Monotonic milliseconds (timeouts, leases, election timers).
inline int64_t mono_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}

std::vector<std::string> split(const std::string& s, char sep);
std::string join_ints(const std::vector<int32_t>& v, const char* sep = ",");

// --key=value / --flag style arguments; everything else is positional.
class Flags {
 public:
  Flags(int argc, char** argv);
  bool has(const std::string& name) const { return values_.count(name) > 0; }
  std::string get(const std::string& name, const std::string& def = "") const;
  int64_t get_int(const std::string& name, int64_t def) const;
  double get_double(const std::string& name, double def) const;
  bool get_bool(const std::string& name, bool def) const;
  const std::vector<std::string>& positional() const { return positional_; }

 private:
  std::map<std::string, std::string> values_;
  std::vector<std::string> positional_;
};

// ------------------------------------------------------------------ logging

enum class Level { DEBUG = 0, INFO = 1, WARN = 2, ERROR = 3 };

void log_init(const std::string& node_name, Level level = Level::INFO);
Level log_level();
const std::string& log_node();

class LogLine {
 public:
  LogLine(Level level, const char* file, int line);
  ~LogLine();
  std::ostringstream& stream() { return ss_; }

 private:
  std::ostringstream ss_;
};

// Machine-readable event line, parsed by the harness (harness/cluster.h):
//   EVENT ts=<wall ms> node=<name> type=<type> key=value ...
class EventLine {
 public:
  explicit EventLine(const char* type);
  ~EventLine();
  std::ostringstream& stream() { return ss_; }

 private:
  std::ostringstream ss_;
};

struct LogVoidify {
  void operator&(std::ostream&) {}
};

}  // namespace elog

#define ELOG(level)                                         \
  (elog::Level::level < elog::log_level()) ? (void)0        \
      : elog::LogVoidify() & elog::LogLine(elog::Level::level, __FILE__, __LINE__).stream()

#define EVENT(type) elog::EventLine(type).stream()
