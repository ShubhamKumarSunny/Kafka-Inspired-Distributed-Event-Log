#include "common/util.h"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <mutex>

namespace elog {

std::vector<std::string> split(const std::string& s, char sep) {
  std::vector<std::string> out;
  std::string cur;
  for (char c : s) {
    if (c == sep) {
      if (!cur.empty()) out.push_back(cur);
      cur.clear();
    } else {
      cur.push_back(c);
    }
  }
  if (!cur.empty()) out.push_back(cur);
  return out;
}

std::string join_ints(const std::vector<int32_t>& v, const char* sep) {
  std::string out;
  for (size_t i = 0; i < v.size(); i++) {
    if (i) out += sep;
    out += std::to_string(v[i]);
  }
  return out;
}

Flags::Flags(int argc, char** argv) {
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    if (a.size() > 2 && a[0] == '-' && a[1] == '-') {
      auto eq = a.find('=');
      if (eq == std::string::npos) {
        values_[a.substr(2)] = "true";
      } else {
        values_[a.substr(2, eq - 2)] = a.substr(eq + 1);
      }
    } else {
      positional_.push_back(a);
    }
  }
}

std::string Flags::get(const std::string& name, const std::string& def) const {
  auto it = values_.find(name);
  return it == values_.end() ? def : it->second;
}

int64_t Flags::get_int(const std::string& name, int64_t def) const {
  auto it = values_.find(name);
  return it == values_.end() ? def : std::strtoll(it->second.c_str(), nullptr, 10);
}

double Flags::get_double(const std::string& name, double def) const {
  auto it = values_.find(name);
  return it == values_.end() ? def : std::strtod(it->second.c_str(), nullptr);
}

bool Flags::get_bool(const std::string& name, bool def) const {
  auto it = values_.find(name);
  if (it == values_.end()) return def;
  return it->second == "true" || it->second == "1" || it->second == "yes";
}

// ------------------------------------------------------------------ logging

namespace {
std::mutex g_log_mu;
std::string g_node = "?";
Level g_level = Level::INFO;

const char* level_name(Level l) {
  switch (l) {
    case Level::DEBUG: return "D";
    case Level::INFO: return "I";
    case Level::WARN: return "W";
    case Level::ERROR: return "E";
  }
  return "?";
}

std::string timestamp() {
  int64_t ms = now_ms();
  time_t secs = static_cast<time_t>(ms / 1000);
  struct tm tm_buf;
  localtime_r(&secs, &tm_buf);
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%02d:%02d:%02d.%03d", tm_buf.tm_hour, tm_buf.tm_min,
                tm_buf.tm_sec, static_cast<int>(ms % 1000));
  return buf;
}
}  // namespace

void log_init(const std::string& node_name, Level level) {
  std::lock_guard<std::mutex> g(g_log_mu);
  g_node = node_name;
  g_level = level;
  if (const char* env = std::getenv("ELOG_DEBUG")) {
    if (std::strcmp(env, "1") == 0) g_level = Level::DEBUG;
  }
}

Level log_level() { return g_level; }
const std::string& log_node() { return g_node; }

LogLine::LogLine(Level level, const char* file, int line) {
  const char* base = std::strrchr(file, '/');
  ss_ << timestamp() << " " << level_name(level) << " [" << g_node << "] "
      << (base ? base + 1 : file) << ":" << line << "  ";
}

LogLine::~LogLine() {
  ss_ << "\n";
  std::string s = ss_.str();
  std::lock_guard<std::mutex> g(g_log_mu);
  std::fwrite(s.data(), 1, s.size(), stderr);
  std::fflush(stderr);
}

EventLine::EventLine(const char* type) {
  ss_ << "EVENT ts=" << now_ms() << " node=" << g_node << " type=" << type;
}

EventLine::~EventLine() {
  ss_ << "\n";
  std::string s = ss_.str();
  std::lock_guard<std::mutex> g(g_log_mu);
  std::fwrite(s.data(), 1, s.size(), stderr);
  std::fflush(stderr);
}

}  // namespace elog
