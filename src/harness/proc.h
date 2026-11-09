// Child processes for the harness: spawn (own session, stdout/stderr to
// files), signal, wait, run-and-capture. Every spawned pid is registered so
// that Ctrl-C / SIGTERM on the harness kills the whole cluster it started.
#pragma once

#include <sys/types.h>

#include <memory>
#include <string>
#include <vector>

namespace elog::harness {

// Sets bin_dir (ELOG_BUILD or the directory of argv0) and root (ELOG_ROOT or
// bin_dir/..), line-buffers stdout and installs the SIGINT/SIGTERM cleanup.
void init(const char* argv0);
const std::string& bin_dir();
const std::string& root();

void sleep_ms(int64_t ms);
void sleep_s(double s);

// out_path / err_path: "" inherits the harness's stream. err_path == out_path
// sends both to one file. Files are opened in append mode.
pid_t spawn(const std::vector<std::string>& argv, const std::string& out_path, const std::string& err_path);
// Blocks until pid exits; returns its exit code, or 128 + signal.
int wait_pid(pid_t pid);
// For processes that are not our children: polls until pid is gone.
void wait_gone(pid_t pid, int64_t timeout_ms = 5000);

struct RunResult {
  int code = -1;
  std::string out, err;
};
// Runs to completion. capture=false: output goes to the terminal.
RunResult run(const std::vector<std::string>& argv, bool capture);

// A tool process (producer / consumer) whose stdout goes to a file.
class Proc {
 public:
  Proc(pid_t pid, std::string out_path) : pid_(pid), out_path_(std::move(out_path)) {}
  pid_t pid() const { return pid_; }
  bool done() const { return done_; }
  void signal(int sig);
  int wait();                 // idempotent; returns the exit code
  std::string communicate();  // wait, then return everything it wrote to stdout
  bool running();             // non-blocking

 private:
  pid_t pid_;
  std::string out_path_;
  bool done_ = false;
  int code_ = -1;
};
using ProcPtr = std::shared_ptr<Proc>;

}  // namespace elog::harness
