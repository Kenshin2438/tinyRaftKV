#pragma once

#include <sys/types.h>

#include <chrono>
#include <expected>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tinyraftkv/client/client.hpp>
#include <utility>
#include <vector>

#include "test.hpp"
#include "test_directory.hpp"

namespace tinyraftkv::test {

inline void eventually(auto condition, std::string_view message) {
  using namespace std::chrono_literals;
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (!condition()) {
    check(std::chrono::steady_clock::now() < deadline, message);
    std::this_thread::sleep_for(20ms);
  }
}

template <typename T>
auto require(std::expected<T, client::ClientError> result) -> T {
  if (!result) {
    throw std::runtime_error(result.error().message);
  }
  return *std::move(result);
}

class Cluster {
 public:
  Cluster(std::string program, std::size_t voters);

  auto endpoint(raft::NodeId id) const -> std::string;
  auto status(raft::NodeId id) const { return client::Client{{endpoint(id)}}.status(); }
  auto wait_for_leader() const -> raft::NodeId;
  void start_learner(raft::NodeId id, std::optional<raft::NodeId> seed = std::nullopt);
  void stop(raft::NodeId id);
  void restart(raft::NodeId id);

 private:
  struct Server {
    explicit Server(std::vector<std::string> arguments);
    ~Server();
    Server(const Server&)                    = delete;
    auto operator=(const Server&) -> Server& = delete;

    void start();
    void stop();

    std::vector<std::string> arguments;
    pid_t                    pid{-1};
  };

  void launch(const raft::BootstrapConfig& config);

  TestDirectory                  directory_;
  std::string                    program_;
  std::map<raft::NodeId, Server> servers_;
};

}  // namespace tinyraftkv::test
