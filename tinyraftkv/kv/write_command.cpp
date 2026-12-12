#include "write_command.hpp"

#include <tinyraftkv/kv_command.pb.h>

#include <limits>
#include <stdexcept>

namespace tinyraftkv::kv {
namespace {

auto write_error(const Command& command) -> const char* {
  if (command.operation_case() == Command::OPERATION_NOT_SET) {
    return "write requires a put, append or delete operation";
  }
  const auto& identity = command.identity();
  if (command.has_identity() &&
      (identity.client_id().empty() || identity.client_id().size() > 128 || identity.sequence() == 0)) {
    return "write identity requires a client ID of 1–128 bytes and a positive sequence";
  }
  return nullptr;
}

}  // namespace

auto encode_write(Command command) -> std::expected<std::vector<std::byte>, std::string> {
  if (command.has_append()) {
    command.mutable_append()->set_max_value_bytes(kMaxValueBytes);
  }
  if (const auto* error = write_error(command)) {
    return std::unexpected(error);
  }
  // 为 Raft 消息和 gRPC 封装预留空间。
  constexpr auto max_command_bytes = 3UZ * 1024 * 1024;
  const auto     size              = command.ByteSizeLong();
  if (size > max_command_bytes) {
    return std::unexpected("encoded write command exceeds 3 MiB");
  }
  std::vector<std::byte> bytes(size);
  if (!command.SerializeToArray(bytes.data(), static_cast<int>(size))) {
    throw std::runtime_error("could not encode KV command");
  }
  return bytes;
}

auto decode_write(std::span<const std::byte> bytes) -> Command {
  Command command;
  if (bytes.size() > static_cast<std::size_t>(std::numeric_limits<int>::max()) ||
      !command.ParseFromArray(bytes.data(), static_cast<int>(bytes.size())) || write_error(command)) {
    throw std::runtime_error("invalid KV command");
  }
  return command;
}

}  // namespace tinyraftkv::kv
