#pragma once

#include <chrono>
#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <tinyraftkv/kv/write_command.hpp>
#include <tinyraftkv/raft/message.hpp>
#include <tinyraftkv/raft/node_types.hpp>

namespace tinyraftkv::raft {
class StateMachine;
class RaftStore;
}  // namespace tinyraftkv::raft

namespace tinyraftkv::runtime {

using Deadline = std::chrono::steady_clock::time_point;

struct RequestError {
  raft::ProposeError code;
  raft::LeaderHint   leader{};
};

template <typename T>
using Result = std::expected<T, RequestError>;

class NodeRuntime {
 public:
  NodeRuntime(raft::RaftStore&    storage,
              raft::StateMachine& state_machine,
              raft::LogIndex      snapshot_interval = raft::kDefaultSnapshotInterval);
  ~NodeRuntime();

  NodeRuntime(const NodeRuntime&)                    = delete;
  auto operator=(const NodeRuntime&) -> NodeRuntime& = delete;

  using Reply = std::move_only_function<void(Result<raft::PeerResponse>)>;
  void exchange(raft::PeerRequest request, Deadline deadline, Reply reply);

  // 超时只结束等待；已追加的日志仍可提交。
  [[nodiscard]] auto write(std::vector<std::byte> command, Deadline deadline) -> Result<kv::WriteResult>;
  [[nodiscard]] auto get(std::string key, Deadline deadline) -> Result<std::optional<std::string>>;
  [[nodiscard]] auto add_node(raft::NodeId id, std::string address, Deadline deadline) -> Result<void>;
  [[nodiscard]] auto remove_node(raft::NodeId id, Deadline deadline) -> Result<void>;
  [[nodiscard]] auto status(Deadline deadline) -> Result<raft::NodeStatus>;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace tinyraftkv::runtime
