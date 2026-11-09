// Client for the ownership service: finds the Raft leader among the
// controller nodes, follows NOT_CONTROLLER hints and retries until a deadline.
#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/grpc_util.h"
#include "common/util.h"
#include "elog.grpc.pb.h"

namespace elog {

class ControllerClient {
 public:
  explicit ControllerClient(std::vector<std::string> addresses,
                            std::shared_ptr<ChannelCache> channels = std::make_shared<ChannelCache>())
      : addrs_(std::move(addresses)), channels_(std::move(channels)) {}

  template <class Req, class Resp>
  using Method = grpc::Status (pb::Controller::Stub::*)(grpc::ClientContext*, const Req&, Resp*);

  // True once some controller answered with a code other than NOT_CONTROLLER
  // (the caller still checks resp->code()).
  template <class Req, class Resp>
  bool call(Method<Req, Resp> method, const Req& req, Resp* resp, int timeout_ms = 5000,
            int rpc_timeout_ms = 2000) {
    int64_t deadline = mono_ms() + timeout_ms;
    for (int attempt = 0;; attempt++) {
      std::string addr = current();
      auto stub = pb::Controller::NewStub(channels_->get(addr));
      grpc::ClientContext ctx;
      int64_t left = deadline - mono_ms();
      set_deadline_ms(&ctx, std::max<int64_t>(50, std::min<int64_t>(rpc_timeout_ms, left)));
      resp->Clear();
      grpc::Status st = (stub.get()->*method)(&ctx, req, resp);
      if (st.ok() && resp->code() != pb::NOT_CONTROLLER) return true;
      bool hinted = st.ok() && !resp->leader_hint().empty() && resp->leader_hint() != addr;
      if (hinted) {
        set_current(resp->leader_hint());
      } else {
        rotate(addr);
      }
      if (mono_ms() >= deadline) {
        std::lock_guard<std::mutex> g(mu_);
        last_error_ = st.ok() ? "no controller leader" : st.error_message();
        return false;
      }
      if (!hinted) std::this_thread::sleep_for(std::chrono::milliseconds(attempt < 3 ? 20 : 100));
    }
  }

  const std::vector<std::string>& addresses() const { return addrs_; }
  std::shared_ptr<ChannelCache> channels() const { return channels_; }
  std::string last_error() {
    std::lock_guard<std::mutex> g(mu_);
    return last_error_;
  }

 private:
  std::string current() {
    std::lock_guard<std::mutex> g(mu_);
    return leader_.empty() ? addrs_[idx_ % addrs_.size()] : leader_;
  }
  void set_current(const std::string& a) {
    std::lock_guard<std::mutex> g(mu_);
    leader_ = a;
  }
  void rotate(const std::string& failed) {
    std::lock_guard<std::mutex> g(mu_);
    if (leader_ == failed) leader_.clear();
    idx_++;
  }

  std::vector<std::string> addrs_;
  std::shared_ptr<ChannelCache> channels_;
  std::mutex mu_;
  std::string leader_;
  size_t idx_ = 0;
  std::string last_error_;
};

}  // namespace elog
