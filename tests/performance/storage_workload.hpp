#pragma once

#include <tinyraftkv/kv_command.pb.h>

#include <filesystem>
#include <random>
#include <string>
#include <tinyraftkv/kv/write_command.hpp>

namespace tinyraftkv::test {

inline auto random_put(std::mt19937_64& random, std::size_t key, std::size_t bytes) {
  kv::Command command;
  auto*       put = command.mutable_put();
  put->set_key(std::to_string(key));
  auto& value = *put->mutable_value();
  value.resize(bytes);
  for (auto& byte : value) byte = static_cast<char>('!' + random() % 94);
  return kv::encode_write(command).value();
}

inline auto directory_bytes(const std::filesystem::path& path) -> std::uintmax_t {
  std::uintmax_t bytes = 0;
  for (const auto& file : std::filesystem::recursive_directory_iterator(path)) {
    std::error_code error;
    if (!file.is_regular_file(error) && !error) continue;
    const auto size = file.file_size(error);
    if (error == std::errc::no_such_file_or_directory) continue;
    if (error) throw std::filesystem::filesystem_error("measure storage", file.path(), error);
    bytes += size;
  }
  return bytes;
}

}  // namespace tinyraftkv::test
