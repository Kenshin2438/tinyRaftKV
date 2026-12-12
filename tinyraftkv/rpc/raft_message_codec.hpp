#pragma once

#include <optional>
#include <tinyraftkv/raft/message.hpp>

namespace tinyraftkv::proto {
class PeerRequest;
class PeerResponse;
}  // namespace tinyraftkv::proto

namespace tinyraftkv::rpc::message_codec {

[[nodiscard]] auto encode(raft::NodeId recipient, const raft::PeerRequest& request) -> proto::PeerRequest;
[[nodiscard]] auto encode(const raft::PeerResponse& response) -> proto::PeerResponse;
[[nodiscard]] auto decode(const proto::PeerRequest& request) -> raft::PeerRequest;
[[nodiscard]] auto decode(const proto::PeerRequest& request, const proto::PeerResponse& response)
  -> std::optional<raft::PeerResponse>;

}  // namespace tinyraftkv::rpc::message_codec
