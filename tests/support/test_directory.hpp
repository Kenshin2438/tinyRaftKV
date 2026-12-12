#pragma once

#include <filesystem>
#include <random>
#include <stdexcept>
#include <string>

namespace tinyraftkv::test {

struct TestDirectory {
  const std::filesystem::path path = "tinyraftkv-test-" + std::to_string(std::random_device{}());

  TestDirectory() {
    if (!std::filesystem::create_directory(path)) {
      throw std::runtime_error("could not create isolated test directory");
    }
  }

  TestDirectory(const TestDirectory&)                    = delete;
  auto operator=(const TestDirectory&) -> TestDirectory& = delete;

  ~TestDirectory() {
    std::error_code error;
    std::filesystem::remove_all(path, error);
  }
};

}  // namespace tinyraftkv::test
