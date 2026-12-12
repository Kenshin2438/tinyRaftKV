#pragma once

#include <functional>
#include <memory>
#include <string_view>
#include <tinyraftkv/raft/message.hpp>

namespace tinyraftkv::rpc {

class RaftTransport {
 public:
  using Receive = std::function<void(raft::PeerResponse)>;

  explicit RaftTransport(Receive receive);
  ~RaftTransport();

  RaftTransport(const RaftTransport&)                    = delete;
  auto operator=(const RaftTransport&) -> RaftTransport& = delete;

  void shutdown();

  // 端点和发送只由 Raft 节点所在的线程访问。
  void send(raft::NodeId to, std::string_view address, const raft::PeerRequest& request);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace tinyraftkv::rpc
