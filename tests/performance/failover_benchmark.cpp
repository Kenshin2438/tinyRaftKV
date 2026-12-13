#include <chrono>
#include <format>
#include <future>
#include <print>
#include <tests/support/cluster.hpp>
#include <thread>

#include "measurements.hpp"

namespace {

using namespace tinyraftkv;
using namespace std::chrono_literals;
using raft::NodeId;
using test::check;
using test::Clock;
using test::require;

auto probe(Clock::time_point start, auto request) -> double {
  for (;;) {
    const bool ready   = request();
    const auto elapsed = Clock::now() - start;
    check(elapsed <= 10s, "failover probe timed out");
    if (ready) return std::chrono::duration<double, std::milli>(elapsed).count();
    std::this_thread::sleep_for(5ms);
  }
}

bool succeeded(const auto& result) {
  if (!result && result.error().code != client::ClientErrorCode::kOther) {
    throw std::runtime_error(result.error().message);
  }
  return result.has_value();
}

auto restore(test::Cluster& cluster, NodeId stopped) -> NodeId {
  cluster.restart(stopped);
  NodeId leader = 0;
  test::eventually(
    [&] {
      const auto restored = cluster.status(stopped);
      if (!restored || !restored->leader.id) return false;
      const auto current = cluster.status(restored->leader.id);
      if (!current || current->role != raft::Role::kLeader || current->term != restored->term) return false;
      if (current->last_log_term != current->term || current->applied_index != current->last_log_index ||
          restored->applied_index != current->applied_index)
        return false;
      leader = current->id;
      return true;
    },
    "old leader failed to catch up");
  return leader;
}

struct Recovery {
  double election_ms;
  double read_ms;
  double write_ms;
};

auto failover(test::Cluster& cluster, NodeId leader, client::Client& reader, client::Client& writer, int round)
  -> Recovery {
  const auto value = std::to_string(round);
  require(writer.put("before", value));
  check(require(reader.get("before")) == value, "missing pre-failure write");
  const auto previous = require(cluster.status(leader));
  check(previous.role == raft::Role::kLeader, "expected current leader");
  const client::WriteIdentity identity{"recovery", static_cast<std::uint64_t>(round + 1)};
  const auto                  start = Clock::now();
  cluster.stop(leader);
  auto           read        = std::async(std::launch::async, [&] {
    return probe(start, [&] {
      const auto result = reader.get("before");
      if (!succeeded(result)) return false;
      check(*result == value, "stale read after failover");
      return true;
    });
  });
  auto           write       = std::async(std::launch::async, [&] {
    return probe(start, [&] { return succeeded(writer.put("after", value, identity)); });
  });
  const auto     election_ms = probe(start, [&] {
    for (auto id : previous.members) {
      if (id == leader) continue;
      const auto state = cluster.status(id);
      if (state && state->term > previous.term && state->role == raft::Role::kLeader) return true;
    }
    return false;
  });
  const Recovery result{election_ms, read.get(), write.get()};
  check(require(reader.get("after")) == value, "new leader lost recovery write");
  return result;
}

void measure(const std::string& program, NodeId voters) {
  test::Cluster            cluster(program, voters);
  std::vector<std::string> endpoints;
  for (NodeId id = 1; id <= voters; ++id) endpoints.push_back(cluster.endpoint(id));
  client::Client      reader(endpoints);
  client::Client      writer(endpoints);
  auto                leader = cluster.wait_for_leader();
  std::vector<double> elections, reads, writes;
  for (int round = 0; round <= 100; ++round) {
    const auto result = failover(cluster, leader, reader, writer, round);
    leader            = restore(cluster, leader);
    if (!round) continue;
    elections.push_back(result.election_ms);
    reads.push_back(result.read_ms);
    writes.push_back(result.write_ms);
  }
  const auto label = std::format("nodes={}", voters);
  test::print_latency(label + " election", std::move(elections));
  test::print_latency(label + " first_get", std::move(reads));
  test::print_latency(label + " first_put", std::move(writes));
  std::fflush(stdout);
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2, "server path required");
    for (auto voters : {3, 5}) measure(argv[1], voters);
  });
}
