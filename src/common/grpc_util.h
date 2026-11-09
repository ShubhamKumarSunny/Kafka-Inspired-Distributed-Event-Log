// gRPC plumbing shared by every component.
#pragma once

#include <grpcpp/grpcpp.h>

#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace elog {

// Channel with short reconnect backoff: the default backoff grows to 2 minutes,
// which would hide a restarted broker/controller from its peers.
std::shared_ptr<grpc::Channel> make_channel(const std::string& address);

// One channel per address, shared by all stubs in the process.
class ChannelCache {
 public:
  std::shared_ptr<grpc::Channel> get(const std::string& address);

 private:
  std::mutex mu_;
  std::map<std::string, std::shared_ptr<grpc::Channel>> channels_;
};

void set_deadline_ms(grpc::ClientContext* ctx, int64_t ms);

std::unique_ptr<grpc::Server> start_server(const std::string& listen_address,
                                           const std::vector<grpc::Service*>& services);

}  // namespace elog
