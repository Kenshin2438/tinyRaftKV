#include "cluster.hpp"

#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#include <format>
#include <system_error>

namespace tinyraftkv::test {

ServerProcess::ServerProcess(std::vector<std::string> arguments) : arguments_(std::move(arguments)) { start(); }

ServerProcess::~ServerProcess() { stop(); }

void ServerProcess::start() {
  check(!running() && !arguments_.empty(), "invalid server start");
  std::vector<char*> argv;
  for (auto& argument : arguments_) {
    argv.push_back(argument.data());
  }
  argv.push_back(nullptr);
  pid_t     child;
  const int error = posix_spawn(&child, argv.front(), nullptr, nullptr, argv.data(), environ);
  if (error != 0) {
    throw std::system_error(error, std::generic_category(), "launch " + arguments_.front());
  }
  pid_ = child;
}

void ServerProcess::stop() {
  if (!running()) {
    return;
  }
  kill(pid_, SIGKILL);
  while (waitpid(pid_, nullptr, 0) == -1 && errno == EINTR) {
  }
  pid_ = -1;
}

Cluster::Cluster(std::string program, std::size_t voters) : program_(std::move(program)) {
  raft::PeerAddresses peers;
  for (raft::NodeId id = 1; id <= voters; ++id) {
    peers.emplace(id, endpoint(id));
  }
  for (const auto& [id, address] : peers) {
    launch({.id = id, .peers = peers});
  }
}

auto Cluster::endpoint(raft::NodeId id) const -> std::string {
  return std::format("unix:{}/{}.sock", directory_.path.string(), id);
}

void Cluster::launch(const raft::BootstrapConfig& config) {
  std::string peers;
  for (const auto& [id, address] : config.peers) {
    if (!peers.empty()) {
      peers += ',';
    }
    peers += std::format("{}={}", id, address);
  }
  const auto               id = std::to_string(config.id);
  std::vector<std::string> arguments{
    program_, "--data-dir", (directory_.path / id).string(), "--id", id, "--peers", std::move(peers)};
  if (config.joining) {
    arguments.emplace_back("--join");
  }
  check(servers_.try_emplace(config.id, std::move(arguments)).second, "duplicate server ID");
}

void Cluster::start_learner(raft::NodeId id, std::optional<raft::NodeId> seed) {
  raft::PeerAddresses peers{
    {id, endpoint(id)}
  };
  if (seed) {
    peers.emplace(*seed, endpoint(*seed));
  }
  launch({.id = id, .peers = std::move(peers), .joining = true});
  eventually(
    [&] {
      const auto learner = status(id);
      return learner && learner->members.empty();
    },
    "learner did not start with an empty voting configuration");
}

auto Cluster::wait_for_leader() const -> raft::NodeId {
  raft::NodeId leader = 0;
  eventually(
    [&] {
      for (const auto& [id, server] : servers_) {
        if (!server.running()) {
          continue;
        }
        const auto node = status(id);
        if (node && node->role == raft::Role::kLeader && node->applied_index > 0) {
          leader = id;
          return true;
        }
      }
      return false;
    },
    "cluster did not elect a leader and apply its first entry");
  return leader;
}

void Cluster::stop(raft::NodeId id) { servers_.at(id).stop(); }

void Cluster::restart(raft::NodeId id) {
  auto& server = servers_.at(id);
  server.stop();
  server.start();
}

}  // namespace tinyraftkv::test
