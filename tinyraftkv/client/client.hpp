#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tinyraftkv/raft/node_types.hpp>
#include <vector>

namespace tinyraftkv::client {

struct WriteIdentity {
  std::string   client_id;
  std::uint64_t sequence;
};

enum class ClientErrorCode : std::uint8_t {
  kOther,
  kStaleRequest,
  kRequestConflict,
  kInvalidRequest,
  kUnknownOutcome
};

struct ClientError {
  std::string     message;
  ClientErrorCode code{ClientErrorCode::kOther};
};

class Client {
 public:
  explicit Client(std::vector<std::string> endpoints);
  ~Client();

  Client(const Client&)                    = delete;
  auto operator=(const Client&) -> Client& = delete;

  // 同一会话的新写入递增序号；重试复用身份与载荷。
  [[nodiscard]] auto put(std::string_view             key,
                         std::string_view             value,
                         std::optional<WriteIdentity> identity = std::nullopt)
    -> std::expected<void, ClientError>;
  [[nodiscard]] auto append(std::string_view             key,
                            std::string_view             value,
                            std::optional<WriteIdentity> identity = std::nullopt)
    -> std::expected<void, ClientError>;
  [[nodiscard]] auto get(std::string_view key) -> std::expected<std::optional<std::string>, ClientError>;
  [[nodiscard]] auto erase(std::string_view key, std::optional<WriteIdentity> identity = std::nullopt)
    -> std::expected<void, ClientError>;

  // 返回响应端点的本地状态。
  [[nodiscard]] auto status() -> std::expected<raft::NodeStatus, ClientError>;
  // 成员变更发送后失去响应时返回 kUnknownOutcome，需核对集群状态。
  [[nodiscard]] auto add_node(raft::NodeId id, std::string_view address) -> std::expected<void, ClientError>;
  [[nodiscard]] auto remove_node(raft::NodeId id) -> std::expected<void, ClientError>;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace tinyraftkv::client
