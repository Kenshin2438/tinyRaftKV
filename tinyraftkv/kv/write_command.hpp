#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <span>
#include <string>
#include <vector>

namespace tinyraftkv::kv {

class Command;

inline constexpr std::size_t kMaxValueBytes = 256UZ * 1024 * 1024;
// 历史日志可能包含比新追加上限更大的值，读取范围以 protobuf 可编码长度为准。
inline constexpr int kMaxGetResponseBytes = std::numeric_limits<int>::max();

enum class WriteResult : std::uint8_t { kOk, kStale, kConflict, kValueTooLarge };

[[nodiscard]] auto encode_write(Command command) -> std::expected<std::vector<std::byte>, std::string>;
[[nodiscard]] auto decode_write(std::span<const std::byte> bytes) -> Command;

}  // namespace tinyraftkv::kv
