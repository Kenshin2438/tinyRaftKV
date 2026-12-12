#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace tinyraftkv::encoding {

inline constexpr std::size_t kU64Bytes = sizeof(std::uint64_t);

inline auto encode_u64(std::uint64_t value) -> std::string {
  // 高位在前，使 RocksDB 的字节序与数值顺序一致。
  std::string encoded(kU64Bytes, '\0');
  for (auto index = encoded.size(); index != 0; --index) {
    encoded[index - 1]   = static_cast<char>(value & 0xffU);
    value              >>= 8U;
  }
  return encoded;
}

inline auto decode_u64(std::string_view encoded) -> std::uint64_t {
  if (encoded.size() != kU64Bytes) {
    throw std::invalid_argument("uint64 encoding must contain exactly 8 bytes");
  }
  std::uint64_t value = 0;
  for (const char byte : encoded) {
    value = (value << 8U) | static_cast<unsigned char>(byte);
  }
  return value;
}

// 视图借用原记录；在缩窄长度类型或移动游标前校验长度。
class Cursor {
 public:
  explicit Cursor(std::string_view bytes) : remaining_(bytes) {}

  [[nodiscard]] auto remaining() const -> std::string_view { return remaining_; }

  [[nodiscard]] auto take(std::uint64_t size) -> std::optional<std::string_view> {
    if (size > remaining_.size()) {
      return std::nullopt;
    }
    const auto count = static_cast<std::size_t>(size);
    const auto bytes = remaining_.substr(0, count);
    remaining_.remove_prefix(count);
    return bytes;
  }

  [[nodiscard]] auto take_u64() -> std::optional<std::uint64_t> {
    if (const auto bytes = take(kU64Bytes)) {
      return decode_u64(*bytes);
    }
    return std::nullopt;
  }

 private:
  std::string_view remaining_;
};

inline auto byte_view(std::span<const std::byte> bytes) -> std::string_view {
  if (bytes.empty()) {
    return "";
  }
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

inline auto copy_bytes(std::string_view bytes) -> std::vector<std::byte> {
  if (bytes.empty()) {
    return {};
  }
  const auto data = std::as_bytes(std::span{bytes});
  return {data.begin(), data.end()};
}

}  // namespace tinyraftkv::encoding
