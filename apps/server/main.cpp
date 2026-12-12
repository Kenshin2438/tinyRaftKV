#include <argparse/argparse.hpp>
#include <charconv>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <print>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tinyraftkv/raft/node_types.hpp>
#include <tinyraftkv/rpc/grpc_server.hpp>
#include <tinyraftkv/runtime/node_runtime.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_store.hpp>
#include <utility>

namespace tinyraftkv::app::server {
namespace {

auto parse_peers(std::string_view text) -> raft::PeerAddresses {
  if (text.empty()) {
    throw std::invalid_argument("--peers: peer list is empty");
  }
  raft::PeerAddresses peers;
  for (const auto entry : text | std::views::split(',')) {
    const std::string_view item(entry.begin(), entry.end());
    const std::size_t      separator = item.find('=');
    if (separator == std::string_view::npos || separator == 0 || separator + 1 == item.size()) {
      throw std::invalid_argument("--peers: expected comma-separated id=address entries");
    }
    const auto   id_text = item.substr(0, separator);
    raft::NodeId id{};
    const auto [end, error] = std::from_chars(id_text.data(), id_text.data() + id_text.size(), id);
    if (error != std::errc{} || end != id_text.data() + id_text.size() || id == 0) {
      throw std::invalid_argument("--peers: invalid positive node id");
    }
    if (!peers.emplace(id, item.substr(separator + 1)).second) {
      throw std::invalid_argument("--peers: duplicate peer id");
    }
  }
  return peers;
}

void serve(const std::filesystem::path& data_directory, raft::BootstrapConfig bootstrap) {
  std::filesystem::create_directories(data_directory);
  storage::RocksDBRaftStore      storage{data_directory / "raft", std::move(bootstrap)};
  storage::RocksDBKvStateMachine state_machine{data_directory / "kv"};
  runtime::NodeRuntime           node{storage, state_machine};

  const auto& persisted = storage.bootstrap();
  rpc::serve(persisted.id, persisted.peers.at(persisted.id), node);
}

void run(int argc, char** argv) {
  if (argc <= 0) {
    throw std::invalid_argument("Program name is required");
  }
  argparse::ArgumentParser app("tinyraftkv_server", "", argparse::default_arguments::help);
  app.add_description("Run a tinyRaftKV server. For a single node, list only the local node in --peers.");
  app.add_argument("--data-dir").required().metavar("PATH").help("Storage directory");
  app.add_argument("--id").scan<'u', raft::NodeId>().help("Local node ID (default: 1)");
  app.add_argument("--peers")
    .required()
    .metavar("ID=ADDRESS,...")
    .help("Bootstrap addresses, including the local listen address; keep unchanged on restart");
  app.add_argument("--join").flag().help("Start as a learner; only the local address is required");
  app.parse_args(argc, argv);

  const std::filesystem::path data_directory{app.get("--data-dir")};
  if (data_directory.empty()) {
    throw std::invalid_argument("--data-dir: must not be empty");
  }
  const auto id = app.present<raft::NodeId>("--id").value_or(1);
  if (id == 0) {
    throw std::invalid_argument("--id: must be positive");
  }
  auto peers = parse_peers(app.get("--peers"));
  if (!peers.contains(id)) {
    throw std::invalid_argument("--peers: peer list does not contain local node id");
  }
  serve(data_directory, {.id = id, .peers = std::move(peers), .joining = app.get<bool>("--join")});
}

}  // namespace
}  // namespace tinyraftkv::app::server

auto main(int argc, char** argv) -> int {
  try {
    tinyraftkv::app::server::run(argc, argv);
    return EXIT_SUCCESS;
  } catch (const std::exception& error) {
    std::println(stderr, "{}", error.what());
    return EXIT_FAILURE;
  }
}
