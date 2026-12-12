#include <argparse/argparse.hpp>
#include <cstdint>
#include <cstdio>  // IWYU pragma: keep
#include <cstdlib>
#include <exception>
#include <expected>
#include <initializer_list>
#include <optional>
#include <print>
#include <stdexcept>
#include <string>
#include <tinyraftkv/client/client.hpp>
#include <utility>

namespace tinyraftkv::app::cli {
namespace {

using argparse::ArgumentParser;
constexpr auto kHelpOnly            = argparse::default_arguments::help;
constexpr int  kKeyNotFoundExitCode = 2;

void add_identity_arguments(ArgumentParser& parser) {
  parser.add_argument("client-id").nargs(argparse::nargs_pattern::optional).help("Optional write session ID");
  parser.add_argument("sequence")
    .nargs(argparse::nargs_pattern::optional)
    .scan<'u', std::uint64_t>()
    .help("Write sequence number (requires client-id)");
}

auto read_identity(const ArgumentParser& parser) -> std::optional<client::WriteIdentity> {
  auto       client_id = parser.present("client-id");
  const auto sequence  = parser.present<std::uint64_t>("sequence");
  if (!client_id && !sequence) {
    return std::nullopt;
  }
  if (!client_id || client_id->empty() || !sequence || *sequence == 0) {
    throw std::invalid_argument("Write identity requires a nonempty client-id and positive sequence");
  }
  return client::WriteIdentity{.client_id = std::move(*client_id), .sequence = *sequence};
}

auto read_node_id(const ArgumentParser& parser) -> raft::NodeId {
  const auto node_id = parser.get<raft::NodeId>("node-id");
  if (node_id == 0) {
    throw std::invalid_argument("Node ID must be positive");
  }
  return node_id;
}

template <typename Value, typename Error>
auto value_or_throw(std::expected<Value, Error> result) -> Value {
  if (!result) {
    throw std::runtime_error(result.error().message);
  }
  return *std::move(result);
}

auto run(int argc, char** argv) -> int {
  if (argc <= 0) {
    throw std::invalid_argument("Program name is required");
  }
  ArgumentParser app("tinyraftkv_cli", "", kHelpOnly);
  app.add_description(
    "Read and write keys, inspect node status, and manage tinyRaftKV cluster membership. "
    "Writes without an explicit identity use a new session per invocation.");
  app.add_argument("--address").required().metavar("HOST:PORT").help("Server address");

  ArgumentParser put("put", "", kHelpOnly);
  put.add_description("Set a key");
  ArgumentParser append("append", "", kHelpOnly);
  append.add_description("Append to a key, creating it if absent");
  for (auto* command : {&put, &append}) {
    command->add_argument("key");
    command->add_argument("value");
    add_identity_arguments(*command);
  }

  ArgumentParser get("get", "", kHelpOnly);
  get.add_description("Get a key (exit 2 if missing)");
  get.add_argument("key");

  ArgumentParser erase("delete", "", kHelpOnly);
  erase.add_description("Delete a key");
  erase.add_argument("key");
  add_identity_arguments(erase);

  ArgumentParser status("status", "", kHelpOnly);
  status.add_description("Show node status");

  ArgumentParser add_node("add-node", "", kHelpOnly);
  add_node.add_description("Add a cluster node");
  add_node.add_argument("node-id").scan<'u', raft::NodeId>();
  add_node.add_argument("node-address");

  ArgumentParser remove_node("remove-node", "", kHelpOnly);
  remove_node.add_description("Remove a cluster node");
  remove_node.add_argument("node-id").scan<'u', raft::NodeId>();

  for (auto* command : {&put, &append, &get, &erase, &status, &add_node, &remove_node}) {
    app.add_subparser(*command);
  }
  app.parse_args(argc, argv);

  const auto address = app.get("--address");
  if (address.empty()) {
    throw std::invalid_argument("Server address must not be empty");
  }
  client::Client client{{address}};
  if (app.is_subcommand_used(put)) {
    value_or_throw(client.put(put.get("key"), put.get("value"), read_identity(put)));
    return EXIT_SUCCESS;
  }
  if (app.is_subcommand_used(append)) {
    value_or_throw(client.append(append.get("key"), append.get("value"), read_identity(append)));
    return EXIT_SUCCESS;
  }
  if (app.is_subcommand_used(get)) {
    const auto value = value_or_throw(client.get(get.get("key")));
    if (!value) {
      return kKeyNotFoundExitCode;
    }
    std::println("{}", *value);
    return EXIT_SUCCESS;
  }
  if (app.is_subcommand_used(erase)) {
    value_or_throw(client.erase(erase.get("key"), read_identity(erase)));
    return EXIT_SUCCESS;
  }
  if (app.is_subcommand_used(status)) {
    const auto node = value_or_throw(client.status());
    std::println(
      "node={} role={} term={} leader={}", node.id, static_cast<unsigned>(node.role), node.term, node.leader.id);
    return EXIT_SUCCESS;
  }
  if (app.is_subcommand_used(add_node)) {
    const auto node_id      = read_node_id(add_node);
    const auto node_address = add_node.get("node-address");
    if (node_address.empty()) {
      throw std::invalid_argument("Node address must not be empty");
    }
    value_or_throw(client.add_node(node_id, node_address));
    return EXIT_SUCCESS;
  }
  if (app.is_subcommand_used(remove_node)) {
    value_or_throw(client.remove_node(read_node_id(remove_node)));
    return EXIT_SUCCESS;
  }
  throw std::invalid_argument("A command is required");
}

}  // namespace
}  // namespace tinyraftkv::app::cli

auto main(int argc, char** argv) -> int {
  try {
    return tinyraftkv::app::cli::run(argc, argv);
  } catch (const std::exception& error) {
    std::println(stderr, "{}", error.what());
    return EXIT_FAILURE;
  }
}
