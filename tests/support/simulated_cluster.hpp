#pragma once

#include <tinyraftkv/raft.pb.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <format>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <ranges>
#include <set>
#include <string>
#include <tinyraftkv/raft/node.hpp>
#include <tinyraftkv/rpc/raft_message_codec.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_store.hpp>
#include <type_traits>
#include <variant>
#include <vector>

#include "test.hpp"
#include "test_directory.hpp"

namespace tinyraftkv::test {

using raft::NodeId;

struct FaultStatistics {
  std::uint64_t                 delayed_replies_delivered{};
  std::uint64_t                 bytes{};
  std::map<NodeId, std::size_t> appends;
  std::map<NodeId, std::size_t> entries;
  std::map<NodeId, std::size_t> installs;
  std::uint64_t                 requests_delivered{0};
  std::uint64_t                 responses_delivered{0};
  std::uint64_t                 dropped{0};
  std::uint64_t                 delayed_messages{0};
  std::uint64_t                 duplicates_delivered{0};
  std::uint64_t                 partition_drops{0};
  std::uint64_t                 crashes{0};
  std::uint64_t                 restarts{0};
};

class SimulatedCluster {
 public:
  explicit SimulatedCluster(std::mt19937_64& random,
                            std::size_t      count    = 3,
                            raft::LogIndex   interval = raft::kDefaultSnapshotInterval)
      : snapshot_interval_(interval), random_(random) {
    for (NodeId id = 1; id <= count; ++id) {
      peers_.emplace(id, std::to_string(id));
    }
    start_all();
    statistics_.restarts = 0;
  }

  auto node(NodeId id) -> raft::Node& { return replicas_.at(id)->node; }
  auto state(NodeId id) -> storage::RocksDBKvStateMachine& { return replicas_.at(id)->state; }
  auto online(NodeId id) const -> bool { return replicas_.contains(id); }

  auto leaders() const -> std::vector<NodeId> {
    std::vector<NodeId> leaders;
    for (const auto& [id, replica] : replicas_) {
      if (replica->node.status().role == raft::Role::kLeader) {
        leaders.push_back(id);
      }
    }
    return leaders;
  }

  auto leader() const -> std::optional<NodeId> {
    const auto candidates = leaders();
    if (candidates.size() != 1 || node_status(candidates.front()).applied_index == 0) {
      return std::nullopt;
    }
    return candidates.front();
  }

  auto crash(NodeId id) -> bool {
    if (!replicas_.erase(id)) {
      return false;
    }
    std::erase_if(network_,
                  [id](const Message& message) { return message.recipient == id || message.sender == id; });
    ++statistics_.crashes;
    return true;
  }

  void start(NodeId id) {
    if (online(id)) {
      return;
    }
    replicas_.emplace(id, std::make_unique<Replica>(directory_.path, id, peers_, *this));
    ++statistics_.restarts;
  }

  void start_all() {
    for (const auto& [id, address] : peers_) {
      start(id);
    }
  }

  void restore_from_snapshot(NodeId id) {
    check(!online(id), "must stop the replica before restoring its state machine");
    const auto path = directory_.path / (std::to_string(id) + "-kv");
    std::filesystem::rename(path, directory_.path / std::format("{}-before-{}", id, statistics_.restarts));
    start(id);
    const auto snapshot = store(id).snapshot().value();
    check(state(id).applied_index() == snapshot.last_included_index && state(id).snapshot() == snapshot.data,
          "restart did not restore the persisted snapshot before replay");
  }

  void isolate(NodeId id) { disconnect({id}); }

  void disconnect(std::set<NodeId> nodes) {
    partition(std::move(nodes));
    isolated_individually_ = true;
  }

  void partition(std::set<NodeId> side) {
    isolated_              = std::move(side);
    isolated_individually_ = false;
    ++partition_count_;
  }

  void heal() { isolated_.clear(); }

  void step(int ticks = 1) {
    for (int i = 0; i < ticks; ++i) {
      advance(current_tick_ + 1, 512);
    }
  }

  void  reorder_replies() { long_delays_ = true; }
  auto  store(NodeId id) -> storage::RocksDBRaftStore& { return replicas_.at(id)->store; }
  auto& applied() const { return applied_; }
  void  enable_network_faults(bool enabled) { network_faults_ = enabled; }

  void advance(std::uint64_t tick, std::size_t delivery_limit) {
    current_tick_ = tick;
    auto ids      = peers_ | std::views::keys | std::ranges::to<std::vector>();
    std::ranges::shuffle(ids, random_);
    for (const NodeId id : ids) {
      if (online(id)) {
        node(id).tick();
        observe_leader(id);
      }
    }
    for (std::size_t delivery = 0; delivery < delivery_limit && deliver_one(tick); ++delivery) {
    }
  }

  auto converged() const -> bool {
    const auto current_leader = leader();
    if (!current_leader) {
      return false;
    }
    const auto reference = node_status(*current_leader);
    const auto snapshot  = replicas_.at(*current_leader)->state.snapshot();
    return std::ranges::all_of(peers_ | std::views::keys, [&](NodeId id) {
      if (!online(id)) {
        return false;
      }
      const auto status = node_status(id);
      return status.role != raft::Role::kCandidate && status.leader.id == *current_leader &&
             status.applied_index == reference.applied_index &&
             status.last_log_index == reference.last_log_index &&
             status.last_log_term == reference.last_log_term && status.members == reference.members &&
             replicas_.at(id)->state.snapshot() == snapshot;
    });
  }

  auto statistics() const -> const FaultStatistics& { return statistics_; }
  auto partition_count() const -> std::uint64_t { return partition_count_; }
  auto pending_messages() const -> std::size_t { return network_.size(); }

 private:
  struct Message {
    NodeId                                              sender;
    NodeId                                              recipient;
    std::uint64_t                                       delivery_tick;
    bool                                                duplicate;
    std::variant<raft::PeerRequest, raft::PeerResponse> payload;
    bool                                                delayed_reply;
  };

  class ObservedState : public storage::RocksDBKvStateMachine {
   public:
    ObservedState(const std::filesystem::path& path, NodeId id, SimulatedCluster& cluster)
        : RocksDBKvStateMachine(path), id_(id), cluster_(cluster) {}

    auto apply(raft::LogIndex index, std::span<const std::byte> bytes) -> kv::WriteResult override {
      check(index == applied_index() + 1, "non-contiguous apply");
      const auto result      = RocksDBKvStateMachine::apply(index, bytes);
      auto [entry, inserted] = cluster_.applied_.try_emplace(index, bytes.begin(), bytes.end());
      check(inserted || std::ranges::equal(entry->second, bytes), "different commands applied at one index");
      return result;
    }

    void install_snapshot(raft::LogIndex index, std::span<const std::byte> payload) override {
      check(index > applied_index(), "snapshot did not advance applied index");
      RocksDBKvStateMachine::install_snapshot(index, payload);
      ++cluster_.statistics_.installs[id_];
    }

   private:
    NodeId            id_;
    SimulatedCluster& cluster_;
  };

  struct Replica {
    Replica(const std::filesystem::path& directory,
            NodeId                       id,
            const raft::PeerAddresses&   peers,
            SimulatedCluster&            cluster)
        : store(directory / (std::to_string(id) + "-raft"), raft::BootstrapConfig{.id = id, .peers = peers}),
          state(directory / (std::to_string(id) + "-kv"), id, cluster),
          node(
            store,
            [&cluster, id](NodeId peer, std::string_view, const raft::PeerRequest& request) {
              cluster.enqueue(id, peer, request);
            },
            state,
            cluster.snapshot_interval_) {}

    storage::RocksDBRaftStore store;
    ObservedState             state;
    raft::Node                node;
  };

  auto node_status(NodeId id) const -> raft::NodeStatus { return replicas_.at(id)->node.status(); }

  void observe_leader(NodeId id) {
    const auto status = node_status(id);
    if (status.role != raft::Role::kLeader) {
      return;
    }
    const auto [winner, inserted] = elected_.try_emplace(status.term, id);
    check(inserted || winner->second == id, "two leaders in the same term");
  }

  auto chance(unsigned percent) -> bool {
    return std::uniform_int_distribution<unsigned>(1, 100)(random_) <= percent;
  }

  void enqueue(NodeId sender, NodeId recipient, const auto& payload) {
    if (!online(recipient)) {
      return;
    }
    if (disconnected(sender, recipient)) {
      ++statistics_.partition_drops;
      return;
    }
    if (network_faults_ && chance(7)) {
      ++statistics_.dropped;
      return;
    }
    auto       delay   = network_faults_ ? std::uniform_int_distribution<std::uint64_t>(0, 10)(random_) : 0;
    const bool delayed = std::same_as<std::decay_t<decltype(payload)>, raft::PeerResponse> && network_faults_ &&
                         long_delays_ && chance(25);
    if (delayed) {
      delay += 100;
    }
    if (delay > 0) ++statistics_.delayed_messages;
    network_.push_back(Message{sender, recipient, current_tick_ + delay, false, payload, delayed});
    if (network_faults_ && chance(6)) {
      network_.push_back(Message{sender, recipient, current_tick_ + delay, true, payload, delayed});
    }
  }

  auto disconnected(NodeId first, NodeId second) const -> bool {
    const bool from = isolated_.contains(first);
    const bool to   = isolated_.contains(second);
    return isolated_individually_ ? from || to : from != to;
  }

  auto deliver_one(std::uint64_t tick) -> bool {
    std::vector<std::size_t> eligible;
    for (std::size_t index = 0; index < network_.size(); ++index) {
      const auto& message = network_[index];
      if (message.delivery_tick <= tick) {
        eligible.push_back(index);
      }
    }
    if (eligible.empty()) {
      return false;
    }
    const auto selected = eligible[std::uniform_int_distribution<std::size_t>(0, eligible.size() - 1)(random_)];
    auto       message  = std::move(network_[selected]);
    network_.erase(network_.begin() + static_cast<std::ptrdiff_t>(selected));
    if (disconnected(message.sender, message.recipient)) {
      ++statistics_.partition_drops;
      return true;
    }
    if (message.duplicate) {
      ++statistics_.duplicates_delivered;
    }
    if (const auto* request = std::get_if<raft::PeerRequest>(&message.payload)) {
      const auto wire = rpc::message_codec::encode(message.recipient, *request);
      if (wire.has_append()) {
        ++statistics_.appends[message.recipient];
        statistics_.entries[message.recipient] += wire.append().entries_size();
      }
      const auto response =
        rpc::message_codec::encode(node(message.recipient).receive(rpc::message_codec::decode(wire)));
      statistics_.bytes += wire.ByteSizeLong() + response.ByteSizeLong();
      ++statistics_.requests_delivered;
      const auto decoded = rpc::message_codec::decode(wire, response);
      check(decoded.has_value(), "Raft response does not match the request");
      enqueue(message.recipient, message.sender, *decoded);
    } else {
      node(message.recipient).receive(std::get<raft::PeerResponse>(message.payload));
      if (message.delayed_reply) {
        ++statistics_.delayed_replies_delivered;
      }
      ++statistics_.responses_delivered;
    }
    observe_leader(message.recipient);
    return true;
  }

  const raft::LogIndex                             snapshot_interval_;
  raft::PeerAddresses                              peers_;
  std::map<raft::LogIndex, std::vector<std::byte>> applied_;
  bool                                             long_delays_{};
  test::TestDirectory                              directory_;
  std::mt19937_64&                                 random_;
  std::map<NodeId, std::unique_ptr<Replica>>       replicas_;
  std::vector<Message>                             network_;
  std::set<NodeId>                                 isolated_;
  bool                                             isolated_individually_{};
  std::map<raft::Term, NodeId>                     elected_;
  FaultStatistics                                  statistics_;
  std::uint64_t                                    partition_count_{0};
  std::uint64_t                                    current_tick_{0};
  bool                                             network_faults_{true};
};

}  // namespace tinyraftkv::test
