#pragma once

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <string>
#include <thread>

#include "common/util.h"

namespace elog {

// Fresh, empty directory under the test temp dir.
inline std::string fresh_dir(const std::string& name) {
  static std::atomic<int> counter{0};
  std::string d = ::testing::TempDir() + "elog-test-" + std::to_string(::getpid()) + "-" +
                  std::to_string(counter++) + "-" + name;
  std::string cmd = "rm -rf '" + d + "'";
  if (std::system(cmd.c_str()) != 0) ADD_FAILURE() << "cannot clear " << d;
  return d;
}

inline bool wait_until(const std::function<bool()>& cond, int timeout_ms) {
  int64_t end = mono_ms() + timeout_ms;
  while (mono_ms() < end) {
    if (cond()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return cond();
}

}  // namespace elog
