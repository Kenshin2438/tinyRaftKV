#include <chrono>
#include <future>
#include <stdexcept>
#include <tests/support/test.hpp>
#include <tests/support/test_directory.hpp>
#include <tinyraftkv/runtime/node_runtime.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_store.hpp>

namespace {

using namespace std::chrono_literals;
using namespace tinyraftkv;
using runtime::NodeRuntime;

using test::check;

class FailingInstall final : public storage::RocksDBKvStateMachine {
 public:
  using RocksDBKvStateMachine::RocksDBKvStateMachine;

  void install_snapshot(raft::LogIndex, std::span<const std::byte>) override {
    throw std::runtime_error("injected failure installing KV snapshot");
  }
};

auto exchange(NodeRuntime& node, raft::PeerRequest request) {
  std::promise<runtime::Result<raft::PeerResponse>> completed;
  auto                                              result = completed.get_future();
  node.exchange(
    std::move(request),
    std::chrono::steady_clock::now() + 1s,
    [completion = std::move(completed)](auto response) mutable { completion.set_value(std::move(response)); });
  check(result.wait_for(2s) == std::future_status::ready, "exchange did not complete");
  return result.get();
}

class FailingVote final : public storage::RocksDBRaftStore {
 public:
  using RocksDBRaftStore::RocksDBRaftStore;

  void save_hard_state(raft::HardState state) override {
    if (state.voted_for != 0) {
      throw std::runtime_error("injected vote write failure");
    }
    RocksDBRaftStore::save_hard_state(state);
  }
};

void failed_vote() {
  const test::TestDirectory   directory;
  const raft::BootstrapConfig config{
    .id = 2, .peers = {{1, "leader"}, {2, "local"}}
  };
  FailingVote                    store{directory.path / "raft", config};
  storage::RocksDBKvStateMachine state{directory.path / "kv"};
  NodeRuntime                    node{store, state};
  const raft::RequestVoteRequest vote{.term = 2, .candidate_id = 1};
  check(!exchange(node, vote) && !exchange(node, vote), "acknowledged an unpersisted vote");
  check(store.hard_state().term == 2 && store.hard_state().voted_for == 0, "unexpected durable vote");
}

void shutdown_drains_exchanges() {
  const test::TestDirectory directory;
  storage::RocksDBRaftStore store{
    directory.path / "raft", {.id = 2, .peers = {{2, "local"}}, .joining = true}
  };
  storage::RocksDBKvStateMachine state{directory.path / "kv"};
  int                            replies  = 0;
  constexpr int                  requests = 100;
  {
    NodeRuntime node{store, state};
    for (int i = 1; i <= requests; ++i) {
      node.exchange(raft::AppendEntriesRequest{.term = static_cast<raft::Term>(i), .leader_id = 1},
                    std::chrono::steady_clock::now() + 1s,
                    [&](auto) { ++replies; });
    }
  }
  check(replies == requests, "shutdown abandoned queued Exchange replies");
}

void interrupted_install() {
  const test::TestDirectory          directory;
  const raft::BootstrapConfig        config{.id = 2, .peers = {{2, "local"}}, .joining = true};
  storage::RocksDBKvStateMachine     source{directory.path / "source"};
  const raft::InstallSnapshotRequest request{
    .term                = 2,
    .leader_id           = 1,
    .last_included_index = 10,
    .last_included_term  = 1,
    .configuration       = {{1, "leader"}},
    .data                = source.snapshot(),
    .done                = true,
    .transfer_generation = 1,
  };
  {
    storage::RocksDBRaftStore store{directory.path / "raft", config};
    store.append({.index = 1, .term = 1});
    FailingInstall state{directory.path / "kv"};
    NodeRuntime    node{store, state};
    const auto     failed = exchange(node, request);
    check(!failed && failed.error().code == raft::ProposeError::kUnavailable,
          "failed installation was acknowledged");
    check(!exchange(node, request), "retry acknowledged a snapshot which was never installed");
    check(
      !exchange(node,
                raft::AppendEntriesRequest{.term = 2, .leader_id = 1, .prev_log_index = 10, .prev_log_term = 1}),
      "node acknowledged data after storage failed");
    const auto status = node.status(std::chrono::steady_clock::now() + 1s);
    check(!status && status.error().code == raft::ProposeError::kUnavailable,
          "failed node still reported healthy");
  }
  storage::RocksDBRaftStore      store{directory.path / "raft", config};
  storage::RocksDBKvStateMachine state{directory.path / "kv"};
  check(state.applied_index() == 0 && store.snapshot_metadata() &&
          store.snapshot_metadata()->last_included_index == 10,
        "did not interrupt installation between the two durable writes");
  NodeRuntime recovered{store, state};
  const auto  response = exchange(recovered, request);
  check(response && std::get<raft::InstallSnapshotResponse>(*response).done && state.applied_index() == 10,
        "restart did not finish installing the durable snapshot");
  check(!store.entry_at(1), "recovery left compacted log records on disk");
}

}  // namespace

int main() {
  return tinyraftkv::test::run([] {
    shutdown_drains_exchanges();
    failed_vote();
    interrupted_install();
  });
}
