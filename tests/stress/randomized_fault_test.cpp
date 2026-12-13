#include <tinyraftkv/kv_command.pb.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <format>
#include <nlohmann/json.hpp>
#include <optional>
#include <print>
#include <random>
#include <ranges>
#include <string>
#include <string_view>
#include <tests/support/operation_history.hpp>
#include <tests/support/simulated_cluster.hpp>
#include <tests/support/test.hpp>
#include <tinyraftkv/raft/node.hpp>
#include <utility>
#include <variant>
#include <vector>

namespace {

using namespace tinyraftkv;
using raft::NodeId;
using test::check;

using test::OperationHistory;
using test::SimulatedCluster;

enum class OperationKind : std::uint8_t { kPut, kGet, kDelete };

struct Operation {
  int                                        id;
  int                                        client;
  OperationKind                              kind;
  std::string                                key;
  NodeId                                     node;
  std::uint64_t                              deadline;
  std::variant<raft::Proposal, raft::ReadId> handle;
};

struct AbandonedOperation {
  int id;
  int client;
};

class RandomizedScenario {
 public:
  RandomizedScenario(std::uint64_t seed, std::filesystem::path checker, std::filesystem::path artifacts)
      : seed_(seed),
        random_(seed),
        cluster_(random_),
        history_(seed),
        checker_(std::move(checker)),
        history_path_(std::move(artifacts) / std::format("seed-{}.json", seed)) {
    const auto offset = std::uniform_int_distribution<std::uint64_t>(0, 15)(random_);
    partition_start_  = 45 + offset;
    first_crash_      = partition_start_ + 25;
    partition_end_    = partition_start_ + 70;
    second_crash_     = partition_start_ + 100;
  }

  void run() {
    try {
      for (tick_ = 1; tick_ <= 600 && (tick_ <= 300 || !random_coverage_complete()); ++tick_) {
        inject_scheduled_faults();
        cluster_.advance(tick_, 12);
        launch_operations();
        poll_operations();
      }
      check(random_coverage_complete(),
            std::format("insufficient random-phase coverage: writes={} reads={} unknown_writes={}",
                        acknowledged_writes_,
                        completed_reads_,
                        unknown_writes_));
      abandon_all();
      cluster_.enable_network_faults(false);
      cluster_.heal();
      cluster_.start_all();
      converge();
      verify_final_state();
      finish_history();
      check_coverage();
      history_.verify(checker_, history_path_);
      print_summary();
    } catch (const std::exception& error) {
      history_.save(history_path_);
      throw std::runtime_error(std::format(
        "seed={} history={} crashes={} restarts={} partitions={} drops={} duplicates={} pending_messages={}: {}",
        seed_,
        history_path_.string(),
        cluster_.statistics().crashes,
        cluster_.statistics().restarts,
        cluster_.partition_count(),
        cluster_.statistics().dropped,
        cluster_.statistics().duplicates_delivered,
        cluster_.pending_messages(),
        error.what()));
    }
  }

 private:
  void inject_scheduled_faults() {
    if (tick_ == partition_start_) {
      cluster_.isolate(random_node());
    }
    if (!first_crash_done_ && tick_ >= first_crash_) {
      crash_leader(first_crash_done_, first_restart_);
    }
    if (!second_crash_done_ && tick_ >= second_crash_) {
      crash_leader(second_crash_done_, second_restart_);
    }
    if (first_restart_ == tick_ || second_restart_ == tick_) {
      cluster_.start_all();
    }
    if (tick_ == partition_end_) {
      cluster_.heal();
    }
  }

  void crash_leader(bool& completed, std::optional<std::uint64_t>& restart) {
    const auto candidates = cluster_.leaders();
    if (candidates.empty()) {
      return;
    }
    const auto victim = candidates[random_index(candidates.size())];
    ensure_write_can_be_interrupted(victim);
    abandon_on(victim);
    check(cluster_.crash(victim), "scheduled crash selected an offline replica");
    completed = true;
    restart   = tick_ + 35;
  }

  auto random_node() -> NodeId { return std::uniform_int_distribution<NodeId>(1, 3)(random_); }

  auto random_index(std::size_t size) -> std::size_t {
    return std::uniform_int_distribution<std::size_t>(0, size - 1)(random_);
  }

  auto chance(unsigned percent) -> bool {
    return std::uniform_int_distribution<unsigned>(1, 100)(random_) <= percent;
  }

  auto random_coverage_complete() const -> bool {
    return acknowledged_writes_ >= 10 && completed_reads_ >= 6 && unknown_writes_ >= 1;
  }

  void launch_operations() {
    for (std::size_t client = 0; client < pending_.size() && next_operation_id_ < 120; ++client) {
      if (pending_[client] || !chance(40)) {
        continue;
      }
      const auto leaders = cluster_.leaders();
      if (leaders.empty()) {
        continue;
      }
      const auto kind =
        chance(45) ? OperationKind::kPut : (chance(55) ? OperationKind::kGet : OperationKind::kDelete);
      (void)start_on(leaders[random_index(leaders.size())],
                     client,
                     kind,
                     "key-" + std::to_string(random_index(4)),
                     std::format("seed-{}-operation-{}", seed_, next_operation_id_));
    }
  }

  auto start_on(NodeId leader, std::size_t client, OperationKind kind, std::string key, std::string value = {})
    -> std::expected<void, raft::ProposeError> {
    check(!pending_[client], "logical client already has an operation");
    auto&          node = cluster_.node(leader);
    const int      id   = next_operation_id_;
    nlohmann::json input{
      {"operation", operation_name(kind)},
      {"key",       key                 }
    };
    std::optional<std::variant<raft::Proposal, raft::ReadId>> handle;
    if (kind == OperationKind::kGet) {
      const auto read = node.begin_read();
      if (!read) {
        return std::unexpected(read.error());
      }
      handle = *read;
    } else {
      kv::Command command;
      // 独立会话避免去重状态掩盖 KV 操作本身的线性一致性。
      command.mutable_identity()->set_client_id(std::format("operation-{}", id));
      command.mutable_identity()->set_sequence(1);
      if (kind == OperationKind::kPut) {
        command.mutable_put()->set_key(key);
        command.mutable_put()->set_value(value);
        input["value"] = value;
      } else {
        command.mutable_delete_()->set_key(key);
      }
      const auto encoded = kv::encode_write(command);
      check(encoded.has_value(), "could not encode generated write");
      const auto proposal = node.propose(*encoded);
      if (!proposal) {
        return std::unexpected(proposal.error());
      }
      handle = *proposal;
    }
    history_.record_call(id, static_cast<int>(client), input);
    pending_[client] = Operation{id, static_cast<int>(client), kind, key, leader, tick_ + 30, *handle};
    ++next_operation_id_;
    return {};
  }

  void poll_operations() {
    for (auto& pending : pending_) {
      if (!pending) {
        continue;
      }
      if (!cluster_.online(pending->node)) {
        abandon(pending);
        continue;
      }
      auto& node = cluster_.node(pending->node);
      if (auto* proposal = std::get_if<raft::Proposal>(&pending->handle)) {
        const auto result = node.poll_proposal(*proposal);
        if (result && *result) {
          check(**result == kv::WriteResult::kOk, "unique write identity was rejected");
          history_.record_return(pending->id,
                                 pending->client,
                                 {
                                   {"ok", true}
          });
          ++acknowledged_writes_;
          pending.reset();
          continue;
        }
        if (!result) {
          abandon(pending);
          continue;
        }
      } else {
        const auto read = node.poll_read(std::get<raft::ReadId>(pending->handle));
        if (read && *read) {
          const auto value  = cluster_.state(pending->node).get(pending->key);
          auto       output = nlohmann::json{
            {"found", value.has_value()}
          };
          if (value) {
            output["value"] = *value;
          }
          history_.record_return(pending->id, pending->client, output);
          ++completed_reads_;
          pending.reset();
          continue;
        }
        if (!read) {
          abandon(pending);
          continue;
        }
      }
      if (tick_ >= pending->deadline) {
        abandon(pending);
      }
    }
  }

  void abandon(std::optional<Operation>& pending) {
    if (!pending) {
      return;
    }
    if (cluster_.online(pending->node)) {
      auto& node = cluster_.node(pending->node);
      if (const auto* proposal = std::get_if<raft::Proposal>(&pending->handle)) {
        node.cancel_proposal(*proposal);
      } else {
        node.cancel_read(std::get<raft::ReadId>(pending->handle));
      }
    }
    if (pending->kind != OperationKind::kGet) {
      ++unknown_writes_;
    }
    abandoned_.push_back({pending->id, pending->client});
    pending.reset();
  }

  void ensure_write_can_be_interrupted(NodeId victim) {
    if (!cluster_.online(victim)) {
      return;
    }
    const auto has_write = [&](const std::optional<Operation>& pending) {
      return pending && pending->node == victim && pending->kind != OperationKind::kGet;
    };
    if (std::ranges::any_of(pending_, has_write)) {
      return;
    }
    auto client = std::ranges::find_if(pending_, [](const auto& pending) { return !pending; });
    if (client == pending_.end()) {
      client = pending_.begin();
      abandon(*client);
    }
    const auto index = static_cast<std::size_t>(client - pending_.begin());
    const auto started =
      start_on(victim, index, OperationKind::kPut, "crash-key", std::format("interrupted-{}-{}", seed_, tick_));
    check(started.has_value(),
          std::format("could not start interrupted write: error={} role={}",
                      started ? 0 : static_cast<int>(started.error()),
                      static_cast<int>(cluster_.node(victim).status().role)));
    check(pending_[index] && pending_[index]->kind == OperationKind::kPut,
          "could not create an interrupted write");
  }

  void abandon_on(NodeId id) {
    for (auto& pending : pending_) {
      if (pending && pending->node == id) {
        abandon(pending);
      }
    }
  }

  void abandon_all() {
    for (auto& pending : pending_) {
      abandon(pending);
    }
  }

  void reliable_tick() {
    ++tick_;
    cluster_.advance(tick_, cluster_.pending_messages() + 64);
    poll_operations();
  }

  void converge() {
    for (int attempt = 0, stable = 0; attempt < 700; ++attempt) {
      reliable_tick();
      stable = cluster_.converged() ? stable + 1 : 0;
      if (stable == 15) {
        return;
      }
    }
    check(false, "replicas did not converge after faults stopped");
  }

  void verify_final_state() {
    for (int key = 0; key < 4; ++key) {
      const auto name  = "key-" + std::to_string(key);
      const auto value = std::format("final-{}-{}", seed_, key);
      execute_final(OperationKind::kPut, name, value);
      execute_final(OperationKind::kGet, name);
    }
    converge();
    const auto leader = cluster_.leader();
    check(leader.has_value(), "no stable leader for final replica comparison");
    const auto snapshot = cluster_.state(*leader).snapshot();
    for (NodeId id = 1; id <= 3; ++id) {
      check(cluster_.node(id).status().applied_index == cluster_.node(*leader).status().applied_index,
            "replicas have different applied indexes after convergence");
      check(cluster_.state(id).snapshot() == snapshot,
            "replicas have different applied states after convergence");
      for (int key = 0; key < 4; ++key) {
        check(cluster_.state(id).get("key-" + std::to_string(key)) == std::format("final-{}-{}", seed_, key),
              "final acknowledged write is missing on replica " + std::to_string(id));
      }
    }
  }

  void execute_final(OperationKind kind, const std::string& key, const std::string& value = {}) {
    const auto abandoned = abandoned_.size();
    for (int attempt = 0; attempt < 100; ++attempt) {
      const auto leader = cluster_.leader();
      check(leader.has_value(), "no stable leader for final operation");
      const auto started = start_on(*leader, 0, kind, key, value);
      if (!started) {
        reliable_tick();
        continue;
      }
      for (int elapsed = 0; pending_[0] && elapsed < 250; ++elapsed) {
        reliable_tick();
      }
      if (!pending_[0] && abandoned_.size() == abandoned) {
        return;
      }
      check(false, "final operation remained unresolved without network faults");
    }
    check(false, "could not start final operation");
  }

  void finish_history() {
    // 未知写入可能稍后生效，其历史区间保持到观察期结束。
    std::ranges::sort(abandoned_, {}, &AbandonedOperation::id);
    for (const auto& operation : abandoned_) {
      history_.record_return(operation.id,
                             operation.client,
                             {
                               {"unknown", true}
      });
    }
  }

  void check_coverage() const {
    const auto& faults = cluster_.statistics();
    check(faults.crashes == 2 && faults.restarts >= 2, "scenario did not exercise both crash/restarts");
    check(cluster_.partition_count() == 1 && faults.partition_drops > 0, "scenario did not exercise a partition");
    check(faults.dropped > 0 && faults.duplicates_delivered > 0,
          "scenario did not exercise loss and duplication");
    check(acknowledged_writes_ >= 14 && completed_reads_ >= 10 && unknown_writes_ >= 1,
          std::format("insufficient operation coverage: writes={} reads={} unknown_writes={}",
                      acknowledged_writes_,
                      completed_reads_,
                      unknown_writes_));
  }

  void print_summary() const {
    const auto& faults = cluster_.statistics();
    std::println(
      "seed={} writes={} reads={} unknown_writes={} requests={} responses={} drops={} duplicates={} crashes={} "
      "restarts={} delayed={} partition_drops={}",
      seed_,
      acknowledged_writes_,
      completed_reads_,
      unknown_writes_,
      faults.requests_delivered,
      faults.responses_delivered,
      faults.dropped,
      faults.duplicates_delivered,
      faults.crashes,
      faults.restarts,
      faults.delayed_messages,
      faults.partition_drops);
  }

  static auto operation_name(OperationKind kind) -> std::string_view {
    switch (kind) {
      case OperationKind::kPut:
        return "put";
      case OperationKind::kGet:
        return "get";
      case OperationKind::kDelete:
        return "delete";
    }
    std::unreachable();
  }

  std::uint64_t                           seed_;
  std::mt19937_64                         random_;
  SimulatedCluster                        cluster_;
  OperationHistory                        history_;
  std::filesystem::path                   checker_;
  std::filesystem::path                   history_path_;
  std::array<std::optional<Operation>, 4> pending_;
  std::vector<AbandonedOperation>         abandoned_;
  std::uint64_t                           tick_{0};
  std::uint64_t                           partition_start_{0};
  std::uint64_t                           first_crash_{0};
  std::optional<std::uint64_t>            first_restart_;
  std::uint64_t                           partition_end_{0};
  std::uint64_t                           second_crash_{0};
  std::optional<std::uint64_t>            second_restart_;
  bool                                    first_crash_done_{false};
  bool                                    second_crash_done_{false};
  int                                     next_operation_id_{0};
  std::uint64_t                           acknowledged_writes_{0};
  std::uint64_t                           completed_reads_{0};
  std::uint64_t                           unknown_writes_{0};
};

auto parse_seed(std::string_view encoded) -> std::uint64_t {
  std::uint64_t seed      = 0;
  const auto [end, error] = std::from_chars(encoded.data(), encoded.data() + encoded.size(), seed);
  check(error == std::errc{} && end == encoded.data() + encoded.size(), "invalid random seed");
  return seed;
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 4, "usage: randomized_fault_test PORCUPINE_CHECKER SEED ARTIFACT_DIRECTORY");
    RandomizedScenario(parse_seed(argv[2]), argv[1], argv[3]).run();
  });
}
