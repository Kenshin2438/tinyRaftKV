#include <tinyraftkv/kv_command.pb.h>

#include <barrier>
#include <future>
#include <mutex>
#include <string_view>
#include <tests/support/simulated_cluster.hpp>

namespace {

using namespace tinyraftkv;
using raft::NodeId;
using test::check;

auto command(int value, bool large = false) {
  kv::Command write;
  write.mutable_put()->set_key("key");
  write.mutable_put()->set_value(std::to_string(value));
  if (large) {
    auto& payload = *write.mutable_put()->mutable_value();
    payload.resize(5000, 'x');
    payload.resize(payload.size() - (write.ByteSizeLong() - 5000));
  }
  auto bytes = kv::encode_write(write).value();
  check(!large || bytes.size() == 5000, "wrong RPC payload size");
  return bytes;
}

struct RaftLab : test::SimulatedCluster {
  RaftLab(std::mt19937_64& random, std::size_t count, raft::LogIndex interval = 0)
      : SimulatedCluster(random, count, interval), size(count) {
    enable_network_faults(false);
  }
  const std::size_t size;
  auto              next_peer(NodeId id) const { return id % size + 1; }

  auto elect(const std::set<NodeId>& excluded = {}) -> NodeId {
    constexpr auto timeout = std::chrono::seconds{5} / raft::Node::kTickInterval;
    for (int i = 0; i < timeout; ++i) {
      step();
      for (auto id : leaders()) {
        if (excluded.contains(id)) {
          continue;
        }
        const auto status = node(id).status();
        if (status.applied_index && store(id).entry_at(status.applied_index).value().term == status.term) {
          return id;
        }
      }
    }
    throw std::runtime_error("no leader with a current-term commit within 5 seconds");
  }

  void settle() {
    for (int i = 0; i < 500; ++i) {
      step();
      if (converged() && node(leader().value()).status().applied_index == store(*leader()).last_log_index())
        return;
    }
    check(false, "replicas did not converge");
  }

  auto submit(NodeId id, int value, bool large = false) {
    auto proposal = node(id).propose(command(value, large)).value();
    node(id).cancel_proposal(proposal);
    return proposal.index;
  }

  void agree(int value, bool large = false) {
    auto index = submit(leader().value(), value, large);
    settle();
    check(applied().at(index) == command(value, large), "proposal replaced");
  }

  void restart_all() {
    for (NodeId id = 1; id <= size; ++id) crash(id);
    start_all();
    settle();
  }

  void commit(int value, const std::set<NodeId>& excluded = {}) {
    const auto bytes = command(value);
    for (int attempt = 0; attempt < 10; ++attempt) {
      const auto id    = elect(excluded);
      const auto index = submit(id, value);
      for (int i = 0; i < 200; ++i) {
        step();
        if (applied().contains(index) && applied().at(index) == bytes &&
            node(id).status().applied_index >= index) {
          return;
        }
        if (node(id).status().role != raft::Role::kLeader) {
          break;
        }
      }
    }
    check(false, "command never committed");
  }
};

void elections(std::string_view name, std::mt19937_64& random) {
  RaftLab lab(random, name == "ManyElections" ? 7 : 3);
  auto    leader = lab.elect();
  if (name == "InitialElection") {
    auto term = lab.node(leader).status().term;
    lab.step(205);
    check(term && lab.leader() == leader, "unstable initial leader");
    for (NodeId id = 1; id <= 3; ++id) check(lab.node(id).status().term == term, "term drift");
    auto before = lab.statistics();
    lab.step(100);
    for (auto [id, count] : lab.statistics().appends) {
      auto heartbeats = count - before.appends[id];
      std::println("peer {}: {} idle heartbeats/s", id, heartbeats);
      check(heartbeats > 0 && heartbeats <= 10, "heartbeat budget exceeded");
    }
    return;
  }
  if (name == "ReElection") {
    lab.isolate(leader);
    lab.elect({leader});
    lab.heal();
    lab.settle();
    auto survivor = lab.next_peer(*lab.leader());
    lab.disconnect({1, 2, 3});
    lab.step(200);
    check(lab.node(survivor).status().role != raft::Role::kLeader && lab.leaders().size() <= 1,
          "minority elected leader");
    lab.heal();
    lab.settle();
    return;
  }
  for (int i = 0; i < 9; ++i) {
    std::set<NodeId> side{*lab.leader()};
    while (side.size() < 3) side.insert(random() % 7 + 1);
    lab.partition(side);
    lab.elect(side);
    lab.heal();
    lab.settle();
  }
}

void rejoin(RaftLab& lab) {
  const auto original = lab.leader().value();
  lab.isolate(original);
  for (int i = 0; i < 3; ++i) {
    lab.submit(original, i);
  }
  lab.commit(10, {original});
  const auto successor = lab.elect({original});
  lab.step(10);
  lab.isolate(successor);
  lab.commit(11, {successor});
  lab.step(10);
  check(lab.state(original).get("key") == "11", "old leader did not participate in the new quorum");
  lab.heal();
  lab.settle();
  lab.agree(12);
}

void backup_across_majorities(RaftLab& lab) {
  const auto             first   = lab.leader().value();
  const auto             partner = lab.next_peer(first);
  const std::set<NodeId> minority{first, partner};
  lab.partition(minority);
  for (int entry = 0; entry < 50; ++entry) {
    lab.submit(first, entry);
    lab.step();
  }
  const auto second = lab.elect(minority);
  for (int entry = 0; entry < 50; ++entry) {
    lab.commit(100 + entry, minority);
  }
  lab.step(10);
  const auto             other          = lab.next_peer(second);
  const auto             second_partner = minority.contains(other) ? lab.next_peer(partner) : other;
  const std::set<NodeId> next_minority{second, second_partner};
  check(next_minority.size() == 2, "missing second minority");
  lab.partition(next_minority);
  for (int entry = 0; entry < 50; ++entry) {
    lab.submit(second, 200 + entry);
    lab.step();
  }
  lab.commit(300, next_minority);
  lab.heal();
  lab.settle();
  lab.agree(301);
  for (NodeId id = 1; id <= lab.size; ++id) {
    for (const auto& [index, bytes] : lab.applied()) {
      check(lab.store(id).entry_at(index).value().command == bytes, "rejoin lost a committed command");
    }
  }
}

void fast_backup(RaftLab& lab) {
  const auto             original = lab.leader().value();
  const std::set<NodeId> minority{original, lab.next_peer(original)};
  lab.partition(minority);
  constexpr int length = 250;
  for (int i = 0; i < length; ++i) {
    lab.submit(original, i);
    lab.step();
  }
  const auto successor = lab.elect(minority);
  for (int i = 0; i < length; ++i) {
    lab.submit(successor, 1000 + i);
    lab.step();
  }
  check(lab.state(successor).get("key") == std::to_string(999 + length), "majority stalled");
  auto before = lab.statistics();
  lab.heal();
  lab.settle();
  check(lab.state(original).get("key") == std::to_string(999 + length), "conflicting suffix survived");
  const auto requests = lab.statistics().appends.at(original) - before.appends[original];
  const auto entries  = lab.statistics().entries.at(original) - before.entries[original];
  std::println("repair: {} RPCs, {} entries", requests, entries);
  check(requests <= 5 && entries <= 2 * length + 2, "slow conflict repair");
  lab.agree(2000);
}

void concurrent_starts(RaftLab& lab, NodeId leader) {
  constexpr int                            count = 5;
  const auto                               term  = lab.node(leader).status().term;
  std::mutex                               node_mutex;
  std::barrier                             start(count);
  std::vector<std::future<raft::Proposal>> calls;
  for (int i = 0; i < count; ++i) {
    calls.push_back(std::async(std::launch::async, [&, i] {
      start.arrive_and_wait();
      // Node 由单个事件循环驱动；并发请求只在进入 Node 时串行化。
      std::scoped_lock lock(node_mutex);
      return lab.node(leader).propose(command(i)).value();
    }));
  }
  std::vector<raft::Proposal> pending;
  for (auto& call : calls) {
    pending.push_back(call.get());
  }
  lab.settle();
  for (int i = 0; i < count; ++i) {
    const auto proposal = pending[i];
    check(proposal.term == term && lab.applied().at(proposal.index) == command(i), "lost concurrent command");
    check(lab.node(leader).poll_proposal(proposal).value() == kv::WriteResult::kOk, "missing proposal result");
  }
}

void replication(std::string_view name, std::mt19937_64& random) {
  const bool five_voters = name == "Backup" || name == "FastBackupBudget" || name == "FailNoAgree";
  RaftLab    lab(random, five_voters ? 5 : 3);
  const auto leader  = lab.elect();
  auto       initial = lab.statistics().requests_delivered;
  lab.settle();
  if (name == "Backup") return backup_across_majorities(lab);
  if (name == "FastBackupBudget") return fast_backup(lab);
  if (name == "Rejoin") return rejoin(lab);
  if (name == "FailAgree") {
    auto follower = lab.next_peer(leader);
    lab.isolate(follower);
    lab.submit(leader, 10);
    lab.step(10);
    check(lab.state(leader).get("key") == "10" && !lab.state(follower).get("key"), "failed majority write");
    lab.heal();
    lab.settle();
    lab.agree(11);
  } else if (name == "FailNoAgree") {
    lab.agree(19);
    std::set<NodeId> disconnected;
    for (NodeId id = 1; id <= lab.size; ++id) {
      if (id != leader && id != lab.next_peer(leader)) disconnected.insert(id);
    }
    lab.disconnect(disconnected);
    auto index = lab.submit(leader, 20);
    lab.step(200);
    check(!lab.applied().contains(index), "minority committed");
    lab.heal();
    lab.settle();
    lab.agree(21);
  } else if (name == "Count") {
    check(initial >= 1 && initial <= 30, "initial election RPC count");
    auto before = lab.statistics().requests_delivered;
    for (int i = 0; i < 12; ++i) {
      auto index = lab.submit(leader, i);
      lab.step();
      check(lab.applied().at(index) == command(i), "batch did not commit");
    }
    lab.settle();
    check(lab.statistics().requests_delivered - before <= 42, "batch RPC count");
    before = lab.statistics().requests_delivered;
    lab.step(100);
    check(lab.statistics().requests_delivered - before <= 60, "idle RPC count");
  } else if (name == "RPCBytes") {
    lab.agree(0);
    auto before = lab.statistics().bytes;
    for (int i = 1; i <= 10; ++i) lab.agree(i, true);
    check(lab.statistics().bytes - before <= 200000, "protobuf byte budget exceeded");
  } else if (name == "ConcurrentStarts") {
    concurrent_starts(lab, leader);
  } else {
    check(name == "BasicAgree", "unknown replication scenario");
    for (int i = 1; i <= 3; ++i) {
      auto next = lab.node(leader).status().last_log_index + 1;
      check(!lab.applied().contains(next), "already applied");
      lab.agree(i);
      check(lab.applied().at(next) == command(i), "index gap");
    }
  }
}
void persistence(std::string_view name, std::mt19937_64& random) {
  RaftLab lab(random, name == "Persist2" ? 5 : 3);
  lab.settle();
  lab.agree(1);
  if (name == "Persist1") {
    lab.restart_all();
    check(lab.state(*lab.leader()).get("key") == "1", "lost committed value on restart");
    for (bool stop_leader : {true, false}) {
      auto id = stop_leader ? *lab.leader() : lab.next_peer(*lab.leader());
      lab.crash(id);
      lab.commit(stop_leader ? 2 : 3);
      lab.start(id);
      lab.settle();
    }
  } else if (name == "Persist2") {
    for (int i = 0; i < 5; ++i) {
      auto first  = *lab.leader();
      auto second = lab.next_peer(first);
      lab.crash(first);
      lab.crash(second);
      lab.commit(i * 2 + 2);
      auto third = lab.next_peer(second);
      lab.crash(third);
      lab.crash(lab.next_peer(third));
      lab.start(first);
      lab.start(second);
      lab.commit(i * 2 + 3);
      lab.start_all();
      lab.settle();
    }
  } else {
    auto leader  = *lab.leader();
    auto lagging = lab.next_peer(leader);
    lab.isolate(lagging);
    lab.commit(2);
    lab.crash(leader);
    lab.crash(lab.next_peer(lagging));
    lab.heal();
    lab.start(leader);
    lab.commit(3);
    lab.start_all();
    lab.settle();
  }
  lab.agree(20);
}

void figure_eight(bool unreliable, std::mt19937_64& random) {
  {
    RaftLab       single(random, 1);
    raft::RaftLog log(single.store(1), single.state(1));
    log.append_local({.index = 1, .term = 2, .command = command(1)}, false);
    log.append_local({.index = 2, .term = 4, .command = command(2)}, false);
    check(!log.maybe_commit(1, 4) && log.committed_index() == 0, "old term committed by replica count");
    check(log.maybe_commit(2, 4) && log.committed_index() == 2, "current term failed to commit prefix");
  }
  RaftLab lab(random, 5);
  lab.settle();
  lab.agree(0);
  lab.enable_network_faults(unreliable);
  std::set<NodeId> down;
  int              failures = 0;
  for (int i = 1; i <= 1000; ++i) {
    if (unreliable && i == 200) lab.reorder_replies();
    auto leaders = lab.leaders();
    for (auto id : leaders) lab.submit(id, i);
    if (random() % 10 == 0) lab.step(10);
    for (auto id : leaders) {
      if (down.contains(id)) continue;
      ++failures;
      down.insert(id);
      if (unreliable)
        lab.disconnect(down);
      else
        lab.crash(id);
    }
    while (down.size() >= 3) {
      auto victim = std::next(down.begin(), random() % down.size());
      if (!unreliable) lab.start(*victim);
      down.erase(victim);
      if (unreliable) lab.disconnect(down);
    }
    lab.step(1 + random() % 3);
  }
  check(failures > 5, "insufficient leadership changes");
  if (unreliable) {
    check(lab.statistics().dropped > 0 && lab.statistics().delayed_replies_delivered > 0,
          "Figure 8 did not exercise loss and long-delayed replies");
  }
  lab.enable_network_faults(false);
  lab.heal();
  lab.start_all();
  lab.settle();
  lab.agree(1001);
}

void churn(std::string_view name, std::mt19937_64& random) {
  RaftLab lab(random, 5);
  lab.settle();
  const bool unreliable = name.starts_with("Unreliable");
  lab.enable_network_faults(unreliable);
  if (name == "UnreliableAgree") {
    for (int i = 0; i < 49; ++i) {
      auto leader = lab.elect();
      for (int j = 0; j < 4; ++j) lab.submit(leader, 5 * i + j);
      lab.commit(5 * i + 4);
    }
  } else {
    for (int i = 0; i < 20; ++i) {
      auto id = random() % 5 + 1;
      if (i % 2)
        lab.crash(id);
      else
        lab.isolate(id);
      for (int tick = 0; tick < 70; tick += 10) {
        for (auto leader : lab.leaders()) {
          for (int client = 0; client < 3; ++client) lab.submit(leader, 100 * i + tick + client);
        }
        lab.step(10);
      }
      lab.start_all();
      lab.heal();
    }
    check(lab.applied().size() > 20, "no progress during churn");
  }
  if (unreliable) check(lab.statistics().dropped > 0, "no RPC loss");
  lab.enable_network_faults(false);
  lab.settle();
  lab.agree(3000);
  for (NodeId id = 1; id <= 5; ++id) {
    for (const auto& [index, bytes] : lab.applied())
      check(lab.store(id).entry_at(index).value().command == bytes, "applied command lost after churn");
  }
}

enum class SnapshotFault { kNone, kIsolate, kCrash, kCrashAll };

void snapshots(SnapshotFault fault, bool unreliable, std::mt19937_64& random) {
  RaftLab lab(random, 3, 10);
  lab.settle();
  const bool all     = fault == SnapshotFault::kCrashAll;
  const bool install = fault == SnapshotFault::kIsolate || fault == SnapshotFault::kCrash;
  for (int round = 0; round < (all ? 5 : 30); ++round) {
    auto lagging = lab.next_peer(*lab.leader());
    auto before  = lab.statistics();
    if (fault == SnapshotFault::kCrash) {
      lab.crash(lagging);
    } else if (fault == SnapshotFault::kIsolate) {
      lab.isolate(lagging);
    }
    lab.enable_network_faults(unreliable);
    for (int j = 0; j < 11; ++j) lab.commit(round * 12 + j, {lagging});
    lab.start_all();
    lab.heal();
    if (install) {
      lab.settle();
      check(lab.statistics().installs.at(lagging) > before.installs[lagging], "missing snapshot transfer");
    }
    lab.enable_network_faults(false);
    lab.settle();
    auto previous = lab.state(1).applied_index();
    if (all) {
      for (NodeId id = 1; id <= 3; ++id) {
        lab.crash(id);
      }
      for (NodeId id = 1; id <= 3; ++id) {
        lab.restore_from_snapshot(id);
      }
      lab.settle();
      for (NodeId id = 1; id <= 3; ++id) {
        check(lab.state(id).get("key") == std::to_string(round * 12 + 10), "snapshot recovery lost data");
      }
    }
    lab.agree(round * 12 + 11);
    for (NodeId id = 1; id <= 3; ++id) {
      check(lab.state(id).applied_index() > previous, "index regressed across restart");
      check(lab.store(id).snapshot_metadata() && lab.store(id).raft_state_bytes() < 2000,
            "Raft compaction budget");
    }
  }
  if (unreliable) check(lab.statistics().dropped > 0, "no RPC loss during snapshots");
}
}  // namespace

int main(int argc, char** argv) {
  return test::run([&] {
    check(argc == 2, "expected scenario");
    std::string_view name = argv[1];
    std::mt19937_64  random(824);
    if (name == "InitialElection" || name == "ReElection" || name == "ManyElections") {
      return elections(name, random);
    }
    if (name == "Persist1" || name == "Persist2" || name == "Persist3") {
      return persistence(name, random);
    }
    if (name == "Figure8" || name == "Figure8Unreliable") {
      return figure_eight(name == "Figure8Unreliable", random);
    }
    if (name == "ReliableChurn" || name == "UnreliableChurn" || name == "UnreliableAgree") {
      return churn(name, random);
    }
    if (name == "SnapshotBasic") return snapshots(SnapshotFault::kNone, false, random);
    if (name == "SnapshotAllCrash") return snapshots(SnapshotFault::kCrashAll, false, random);
    if (name == "SnapshotInstall") return snapshots(SnapshotFault::kIsolate, false, random);
    if (name == "SnapshotInstallUnreliable") return snapshots(SnapshotFault::kIsolate, true, random);
    if (name == "SnapshotInstallCrash") return snapshots(SnapshotFault::kCrash, false, random);
    if (name == "SnapshotInstallUnCrash") return snapshots(SnapshotFault::kCrash, true, random);
    replication(name, random);
  });
}
