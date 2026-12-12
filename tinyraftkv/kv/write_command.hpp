#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <span>
#include <string>
#include <vector>

namespace tinyraftkv::kv {

class Command;

enum class WriteResult : std::uint8_t { kOk, kStale, kConflict };

[[nodiscard]] auto encode_write(const Command& command) -> std::expected<std::vector<std::byte>, std::string>;
[[nodiscard]] auto decode_write(std::span<const std::byte> bytes) -> Command;

}  // namespace tinyraftkv::kv
