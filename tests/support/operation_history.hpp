#pragma once

#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <format>
#include <fstream>
#include <iomanip>
#include <nlohmann/json.hpp>
#include <string>
#include <system_error>
#include <vector>

#include "test.hpp"

namespace tinyraftkv::test {

class OperationHistory {
 public:
  explicit OperationHistory(std::uint64_t seed) : seed_(seed) {}

  void record_call(int id, int client, const nlohmann::json& input) {
    events_.push_back({
      {"client_id", client},
      {"kind",      "call"},
      {"id",        id    },
      {"value",     input }
    });
  }

  void record_return(int id, int client, const nlohmann::json& output) {
    events_.push_back({
      {"client_id", client  },
      {"kind",      "return"},
      {"id",        id      },
      {"value",     output  }
    });
  }

  void save(const std::filesystem::path& path) const {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream output{path};
    check(output.is_open(), "could not create operation history: " + path.string());
    output << std::setw(2) << nlohmann::json{{"seed", seed_}, {"events", events_}} << '\n';
    output.close();
    check(output.good(), "could not write operation history: " + path.string());
  }

  void verify(const std::filesystem::path& checker, const std::filesystem::path& path) const {
    save(path);
    const std::string        history = "-history=" + path.string();
    std::vector<std::string> arguments{checker.string(), history, "-timeout=20s"};
    std::vector<char*>       argv;
    for (auto& argument : arguments) {
      argv.push_back(argument.data());
    }
    argv.push_back(nullptr);
    pid_t     child = 0;
    const int error = posix_spawn(&child, argv.front(), nullptr, nullptr, argv.data(), environ);
    if (error != 0) {
      throw std::system_error(error, std::generic_category(), "launch Porcupine checker");
    }
    int   status = 0;
    pid_t waited = 0;
    while ((waited = waitpid(child, &status, 0)) == -1 && errno == EINTR) {
    }
    check(
      waited == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
      std::format("Porcupine rejected the history or could not complete; seed={} path={}", seed_, path.string()));
    std::filesystem::remove(path);
  }

 private:
  std::uint64_t  seed_;
  nlohmann::json events_ = nlohmann::json::array();
};

}  // namespace tinyraftkv::test
