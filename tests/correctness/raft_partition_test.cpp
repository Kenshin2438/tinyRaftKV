#include <tinyraftkv/kv_command.pb.h>

#include <deque>
#include <map>
#include <string_view>
#include <tests/support/test.hpp>
#include <tests/support/test_directory.hpp>
#include <tinyraftkv/raft/node.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_store.hpp>
#include <utility>
#include <vector>

namespace {

using namespace tinyraftkv;
using raft::NodeId;
using test::check;

struct Packet {
  NodeId            sender;
  NodeId            recipient;
  raft::PeerRequest request;
};

struct Replica {
  storage::RocksDBRaftStore      store;
  storage::RocksDBKvStateMachine state;
  raft::Node                     node;

  Replica(const std::filesystem::path& directory, raft::BootstrapConfig config, std::deque<Packet>& network)
      : store(directory / (std::to_string(config.id) + "-raft"), config),
        state(directory / (std::to_string(config.id) + "-kv")),
        node(
          store,
          [id = config.id, &network](NodeId peer, std::string_view, const raft::PeerRequest& request) {
            network.push_back({id, peer, request});
          },
          state) {}
};

class SimulatedCluster {
 public:
  SimulatedCluster() {
    const raft::PeerAddresses voters{
      {1, "one"  },
      {2, "two"  },
      {3, "three"}
    };
    for (const auto& [id, address] : voters) {
      replicas_.try_emplace(id, directory_.path, raft::BootstrapConfig{id, voters}, network_);
    }
    for (int tick = 0; tick < 40; ++tick) {
      initial_leader().tick();
      deliver();
    }
    check(initial_leader().status().role == raft::Role::kLeader, "node 1 was not elected");
  }

  auto initial_leader() -> raft::Node& { return replicas_.at(1).node; }

  void add_learner() {
    replicas_.try_emplace(4, directory_.path, raft::BootstrapConfig{4, {{4, "four"}}, true}, network_);
  }

  auto deliver_request(const Packet& packet) -> raft::PeerResponse {
    return replicas_.at(packet.recipient).node.receive(packet.request);
  }

  void deliver() {
    for (int remaining = 100; !network_.empty(); --remaining) {
      check(remaining > 0, "replication failed to settle");
      auto packet = std::move(network_.front());
      network_.pop_front();
      if (partitioned_ && (packet.sender == 1 || packet.recipient == 1)) {
        continue;
      }
      auto response = deliver_request(packet);
      replicas_.at(packet.sender).node.receive(response);
    }
  }

  auto partition_before_replies() -> std::vector<raft::PeerResponse> {
    std::vector<raft::PeerResponse> delayed;
    for (const auto& packet : network_) {
      check(packet.sender == 1, "expected only promotion requests from node 1");
      delayed.push_back(deliver_request(packet));
    }
    network_.clear();
    partitioned_ = true;
    return delayed;
  }

  auto elect_successor() -> Replica& {
    for (int tick = 0; tick < 150; ++tick) {
      for (auto& [id, replica] : replicas_) {
        if (id == 1) {
          continue;
        }
        replica.node.tick();
        deliver();
        if (replica.node.status().role == raft::Role::kLeader) {
          return replica;
        }
      }
    }
    throw std::runtime_error("surviving voters could not elect a leader");
  }

  void reconnect(raft::Node& leader) {
    partitioned_ = false;
    for (int tick = 0; tick < 10; ++tick) {
      leader.tick();
      deliver();
    }
  }

  auto replicas() const -> const std::map<NodeId, Replica>& { return replicas_; }

 private:
  test::TestDirectory       directory_;
  std::deque<Packet>        network_;
  std::map<NodeId, Replica> replicas_;
  bool                      partitioned_{false};
};

auto put(raft::Node& node, std::string value) -> raft::Proposal {
  kv::Command command;
  command.mutable_put()->set_key("key");
  command.mutable_put()->set_value(std::move(value));
  return node.propose(kv::encode_write(command).value()).value();
}

void synchronous_reply_stops_broadcast() {
  const test::TestDirectory   directory;
  const raft::BootstrapConfig config{
    .id = 1, .peers = {{1, "one"}, {2, "two"}, {3, "three"}}
  };
  storage::RocksDBRaftStore      store{directory.path / "raft", config};
  storage::RocksDBKvStateMachine state{directory.path / "kv"};
  int                            probes = 0;
  raft::Node                     node(
    store,
    [&](NodeId id, std::string_view, const raft::PeerRequest& request) {
      if (const auto* append = std::get_if<raft::AppendEntriesRequest>(&request)) {
        ++probes;
        node.receive(raft::AppendEntriesResponse{.term = append->term + 1, .follower_id = id});
      }
    },
    state);
  for (int tick = 0; tick < 40 && node.status().role != raft::Role::kCandidate; ++tick) {
    node.tick();
  }
  node.receive(raft::RequestVoteResponse{.term = node.status().term, .voter_id = 2, .vote_granted = true});
  check(probes == 1 && node.status().role == raft::Role::kFollower, "broadcast continued after inline step-down");
}

void self_removal_with_in_flight_write() {
  SimulatedCluster cluster;
  auto&            leader  = cluster.initial_leader();
  const auto       write   = put(leader, "before removal");
  const auto       removal = leader.propose_remove_member(1).value();
  cluster.deliver();
  check(leader.poll_proposal(write).value() == kv::WriteResult::kOk, "in-flight write did not commit");
  check(leader.poll_proposal(removal).value() == kv::WriteResult::kOk,
        "leader stepped down on an earlier commit before its removal was acknowledged");
  check(leader.status().role == raft::Role::kFollower, "removed leader did not step down");
}

void partition_during_promotion() {
  SimulatedCluster cluster;
  cluster.add_learner();
  auto&      original = cluster.initial_leader();
  const auto first    = put(original, "before");
  cluster.deliver();
  check(original.poll_proposal(first).value() == kv::WriteResult::kOk, "initial write was not confirmed");
  check(!original.ensure_member(4, "four").value(), "learner promoted before catching up");
  cluster.deliver();
  check(!original.ensure_member(4, "four").value(), "promotion confirmed without a quorum");

  auto delayed = cluster.partition_before_replies();
  check(delayed.size() == 3, "missing promotion acknowledgements");
  auto& majority = cluster.elect_successor();
  check(majority.state.get("key") == "before", "new leader lost a confirmed write");
  const auto second = put(majority.node, "after");
  cluster.deliver();
  check(majority.node.poll_proposal(second).value() == kv::WriteResult::kOk, "new majority could not write");

  const auto stale_read = original.begin_read().value();
  const auto isolated   = put(original, "isolated");
  cluster.deliver();
  while (!delayed.empty()) {
    original.receive(delayed.back());
    delayed.pop_back();
  }
  check(!original.poll_read(stale_read).value(), "old acknowledgements allowed a stale read");
  check(!original.poll_proposal(isolated).value(), "old leader confirmed a minority write");
  const auto read = majority.node.begin_read().value();
  cluster.deliver();
  check(majority.node.poll_read(read).value() && majority.state.get("key") == "after",
        "majority read missed the latest write");

  cluster.reconnect(majority.node);
  check(!original.poll_proposal(isolated), "overwritten proposal survived reconciliation");
  for (const auto& [id, replica] : cluster.replicas()) {
    check(replica.node.status().members == std::vector<NodeId>{1, 2, 3, 4}, "replicas disagree on voters");
    check(replica.state.get("key") == "after", "replicas disagree on the last confirmed value");
  }
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2, "scenario required");
    const std::string_view scenario = argv[1];
    if (scenario == "step-down") {
      synchronous_reply_stops_broadcast();
      return;
    }
    if (scenario == "self-removal") {
      self_removal_with_in_flight_write();
      return;
    }
    check(scenario == "promotion", "unknown scenario");
    partition_during_promotion();
  });
}
