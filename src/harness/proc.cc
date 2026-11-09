#include "harness/proc.h"

#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <thread>

#include "common/util.h"

namespace fs = std::filesystem;

namespace elog::harness {

namespace {

std::string g_bin_dir, g_root;

// Pids to kill if the harness is interrupted. Fixed array: the signal handler
// may only touch async-signal-safe state.
constexpr int kMaxPids = 256;
std::atomic<pid_t> g_pids[kMaxPids];

void register_pid(pid_t pid) {
  for (auto& slot : g_pids) {
    pid_t empty = 0;
    if (slot.compare_exchange_strong(empty, pid)) return;
  }
}

void unregister_pid(pid_t pid) {
  for (auto& slot : g_pids) {
    pid_t p = pid;
    if (slot.compare_exchange_strong(p, 0)) return;
  }
}

void on_interrupt(int sig) {
  for (auto& slot : g_pids) {
    pid_t p = slot.load();
    if (p > 0) {
      ::kill(p, SIGCONT);  // a SIGSTOPped broker must die too
      ::kill(p, SIGKILL);
    }
  }
  const char msg[] = "\ninterrupted: killed the cluster processes started by this run\n";
  ssize_t ignored = ::write(2, msg, sizeof msg - 1);
  (void)ignored;
  _exit(128 + sig);
}

int open_out(const std::string& path) {
  int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd < 0) {
    std::fprintf(stderr, "cannot open %s: %s\n", path.c_str(), std::strerror(errno));
    _exit(127);
  }
  return fd;
}

std::string slurp(const std::string& path) {
  std::ifstream f(path, std::ios::binary);
  std::stringstream ss;
  ss << f.rdbuf();
  return ss.str();
}

}  // namespace

void init(const char* argv0) {
  setvbuf(stdout, nullptr, _IOLBF, 0);
  const char* b = std::getenv("ELOG_BUILD");
  if (b) {
    g_bin_dir = fs::absolute(b).string();
  } else {
    std::error_code ec;
    fs::path self = fs::canonical(argv0, ec);
    g_bin_dir = (ec ? fs::current_path() / "build" : self.parent_path()).string();
  }
  const char* r = std::getenv("ELOG_ROOT");
  g_root = r ? fs::absolute(r).string() : fs::path(g_bin_dir).parent_path().string();

  struct sigaction sa;
  std::memset(&sa, 0, sizeof sa);
  sa.sa_handler = on_interrupt;
  sigaction(SIGINT, &sa, nullptr);
  sigaction(SIGTERM, &sa, nullptr);
  signal(SIGPIPE, SIG_IGN);
}

const std::string& bin_dir() { return g_bin_dir; }
const std::string& root() { return g_root; }

void sleep_ms(int64_t ms) {
  if (ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}
void sleep_s(double s) { sleep_ms(static_cast<int64_t>(s * 1000)); }

pid_t spawn(const std::vector<std::string>& argv, const std::string& out_path, const std::string& err_path) {
  std::vector<char*> args;
  for (auto& a : argv) args.push_back(const_cast<char*>(a.c_str()));
  args.push_back(nullptr);
  std::fflush(stdout);
  std::fflush(stderr);
  pid_t pid = fork();
  if (pid < 0) throw std::runtime_error(std::string("fork: ") + std::strerror(errno));
  if (pid == 0) {
    setsid();  // own session: a terminal Ctrl-C does not reach the cluster directly
    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);
    signal(SIGPIPE, SIG_DFL);
    int devnull = ::open("/dev/null", O_RDONLY);
    if (devnull >= 0) dup2(devnull, 0);
    if (!out_path.empty()) dup2(open_out(out_path), 1);
    if (!err_path.empty()) {
      if (err_path == out_path) dup2(1, 2);
      else dup2(open_out(err_path), 2);
    }
    execv(args[0], args.data());
    std::fprintf(stderr, "exec %s: %s\n", args[0], std::strerror(errno));
    _exit(127);
  }
  register_pid(pid);
  return pid;
}

int wait_pid(pid_t pid) {
  int status = 0;
  while (waitpid(pid, &status, 0) < 0) {
    if (errno != EINTR) {
      unregister_pid(pid);
      return -1;
    }
  }
  unregister_pid(pid);
  if (WIFEXITED(status)) return WEXITSTATUS(status);
  if (WIFSIGNALED(status)) return 128 + WTERMSIG(status);
  return -1;
}

void wait_gone(pid_t pid, int64_t timeout_ms) {
  int64_t end = mono_ms() + timeout_ms;
  while (mono_ms() < end) {
    if (::kill(pid, 0) != 0 && errno == ESRCH) return;
    sleep_ms(20);
  }
}

RunResult run(const std::vector<std::string>& argv, bool capture) {
  RunResult r;
  std::string out, err;
  if (capture) {
    char tmpl_out[] = "/tmp/elog-harness-out-XXXXXX";
    char tmpl_err[] = "/tmp/elog-harness-err-XXXXXX";
    int fo = mkstemp(tmpl_out), fe = mkstemp(tmpl_err);
    if (fo < 0 || fe < 0) throw std::runtime_error("mkstemp failed");
    ::close(fo);
    ::close(fe);
    out = tmpl_out;
    err = tmpl_err;
  }
  pid_t pid = spawn(argv, out, err);
  r.code = wait_pid(pid);
  if (capture) {
    r.out = slurp(out);
    r.err = slurp(err);
    ::unlink(out.c_str());
    ::unlink(err.c_str());
  }
  return r;
}

void Proc::signal(int sig) {
  if (!done_) ::kill(pid_, sig);
}

int Proc::wait() {
  if (!done_) {
    code_ = wait_pid(pid_);
    done_ = true;
  }
  return code_;
}

bool Proc::running() {
  if (done_) return false;
  int status = 0;
  pid_t r = waitpid(pid_, &status, WNOHANG);
  if (r == pid_) {
    unregister_pid(pid_);
    done_ = true;
    code_ = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + (WIFSIGNALED(status) ? WTERMSIG(status) : 0);
    return false;
  }
  return r == 0;
}

std::string Proc::communicate() {
  wait();
  return slurp(out_path_);
}

}  // namespace elog::harness
