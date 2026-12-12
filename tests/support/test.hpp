#pragma once

#include <cstdio>
#include <cstdlib>
#include <exception>
#include <print>
#include <stdexcept>
#include <string>
#include <string_view>

namespace tinyraftkv::test {

inline void check(bool condition, std::string_view message) {
  if (!condition) {
    throw std::runtime_error(std::string{message});
  }
}

inline auto run(auto scenario) -> int {
  try {
    scenario();
    return EXIT_SUCCESS;
  } catch (const std::exception& error) {
    std::println(stderr, "{}", error.what());
    return EXIT_FAILURE;
  }
}

}  // namespace tinyraftkv::test
