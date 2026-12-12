#include <filesystem>
#include <string_view>
#include <tests/support/test.hpp>
#include <tests/support/test_directory.hpp>
#include <tinyraftkv/raft/node.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_store.hpp>

namespace {

using namespace tinyraftkv;
using test::check;

const raft::BootstrapConfig kFollowerConfig{
  .id    = 2,
  .peers = {{1, "one"}, {2, "two"}, {3, "three"}},
};

struct Follower {
  explicit Follower(const std::filesystem::path& path)
      : store(path / "raft", kFollowerConfig),
        state(path / "kv"),
        node(store, [](auto, auto, const auto&) {}, state) {}

  auto append(const raft::AppendEntriesRequest& request) -> raft::AppendEntriesResponse {
    return std::get<raft::AppendEntriesResponse>(node.receive(request));
  }

  storage::RocksDBRaftStore      store;
  storage::RocksDBKvStateMachine state;
  raft::Node                     node;
};

void vote_survives_restart() {
  const test::TestDirectory      directory;
  const raft::RequestVoteRequest request{.term = 2, .candidate_id = 1};
  {
    Follower   follower{directory.path};
    const auto first = std::get<raft::RequestVoteResponse>(follower.node.receive(request));
    check(first.vote_granted && first.term == 2, "first vote was not granted");
  }
  Follower   restarted{directory.path};
  const auto vote = [&](const raft::RequestVoteRequest& candidate) {
    return std::get<raft::RequestVoteResponse>(restarted.node.receive(candidate));
  };
  check(!vote({.term = 2, .candidate_id = 3}).vote_granted, "voted twice in the same term after restart");
  check(vote(request).vote_granted, "a repeated vote request was rejected after restart");
  const auto invalid = vote({.term = 3, .candidate_id = 3, .last_log_index = 1, .last_log_term = 4});
  check(!invalid.vote_granted, "granted a vote using a log term newer than the election");
  check(vote({.term = 3, .candidate_id = 1}).vote_granted, "invalid request consumed the next term's vote");
}

void committed_prefix_survives_conflict() {
  const test::TestDirectory directory;
  {
    Follower   follower{directory.path};
    const auto initial = follower.append({
      .term          = 1,
      .leader_id     = 1,
      .entries       = {{.index = 1, .term = 1}, {.index = 2, .term = 1}},
      .leader_commit = 2,
    });
    check(initial.success && follower.node.status().applied_index == 2, "initial entries were not committed");
    const auto conflict = follower.append({
      .term           = 2,
      .leader_id      = 3,
      .prev_log_index = 1,
      .prev_log_term  = 1,
      .entries        = {{.index = 2, .term = 2}},
    });
    check(!conflict.success, "follower acknowledged a conflicting entry at a committed index");
  }
  Follower   restarted{directory.path};
  const auto status = restarted.node.status();
  check(status.applied_index == 2 && status.last_log_index == 2 && status.last_log_term == 1,
        "committed prefix changed on disk");
}

void snapshot_protects_compacted_prefix() {
  const test::TestDirectory          directory;
  Follower                           follower{directory.path};
  const raft::InstallSnapshotRequest snapshot{
    .term                = 2,
    .leader_id           = 1,
    .last_included_index = 2,
    .last_included_term  = 1,
    .configuration       = kFollowerConfig.peers,
    .data                = follower.state.snapshot(),
    .done                = true,
    .transfer_generation = 1,
  };
  const auto installed = std::get<raft::InstallSnapshotResponse>(follower.node.receive(snapshot));
  check(installed.done && installed.match_index == 2, "snapshot was not installed");
  const auto conflict = follower.append({
    .term      = 2,
    .leader_id = 1,
    .entries   = {{.index = 1, .term = 1}, {.index = 2, .term = 2}},
  });
  check(!conflict.success, "replaced the snapshot boundary with a conflicting term");
  const auto suffix = follower.append({
    .term           = 2,
    .leader_id      = 1,
    .prev_log_index = 2,
    .prev_log_term  = 1,
    .entries        = {{.index = 3, .term = 2}},
    .leader_commit  = 3,
  });
  check(suffix.success && follower.node.status().applied_index == 3, "could not extend the snapshot prefix");
}

void replace_only_the_uncommitted_suffix() {
  const test::TestDirectory directory;
  Follower                  follower{directory.path};
  const auto                initial = follower.append({
    .term          = 1,
    .leader_id     = 1,
    .entries       = {{.index = 1, .term = 1}, {.index = 2, .term = 1}, {.index = 3, .term = 1}},
    .leader_commit = 1,
  });
  check(initial.success && initial.match_index == 3, "initial suffix was not replicated");
  raft::AppendEntriesRequest request{
    .term           = 2,
    .leader_id      = 3,
    .prev_log_index = 1,
    .prev_log_term  = 1,
    .leader_commit  = 3,
  };
  const auto heartbeat = follower.append(request);
  check(heartbeat.success && heartbeat.match_index == 1 && follower.node.status().applied_index == 1,
        "heartbeat committed an unverified suffix");
  request.entries.push_back({.index = 2, .term = 2});
  check(follower.append(request).success, "uncommitted conflict was rejected");
  check(follower.append(request).success, "replaying a matching entry failed");
  const auto status = follower.node.status();
  check(status.last_log_index == 2 && status.last_log_term == 2 && status.applied_index == 2,
        "replacement did not truncate and commit through the matched index");
}

void conflict_hints_respect_snapshot_boundary() {
  const test::TestDirectory directory;
  Follower                  follower{directory.path};
  const auto                initial = follower.append({
    .term      = 4,
    .leader_id = 1,
    .entries   = {{.index = 1, .term = 1},
                  {.index = 2, .term = 2},
                  {.index = 3, .term = 2},
                  {.index = 4, .term = 2},
                  {.index = 5, .term = 3}},
  });
  check(initial.success, "could not seed follower log");
  auto probe = [&](raft::LogIndex index, raft::Term term) {
    return follower.append({.term = 4, .leader_id = 1, .prev_log_index = index, .prev_log_term = term});
  };
  const auto missing = probe(100, 4);
  check(!missing.success && missing.conflict_index == 6 && !missing.conflict_term, "wrong missing suffix hint");
  const auto conflict = probe(4, 3);
  check(!conflict.success && conflict.conflict_term == 2 && conflict.conflict_index == 2, "wrong term boundary");
  const raft::InstallSnapshotRequest snapshot{
    .term                = 4,
    .leader_id           = 1,
    .last_included_index = 3,
    .last_included_term  = 2,
    .configuration       = kFollowerConfig.peers,
    .data                = follower.state.snapshot(),
    .done                = true,
    .transfer_generation = 1,
  };
  check(std::get<raft::InstallSnapshotResponse>(follower.node.receive(snapshot)).done, "snapshot not installed");
  const auto compacted = probe(4, 3);
  check(!compacted.success && compacted.conflict_term == 2 && compacted.conflict_index == 3,
        "hint points into the compacted prefix");
  const auto stale = follower.append({.term = 4, .leader_id = 1, .entries = {{.index = 1, .term = 4}}});
  check(!stale.success && stale.compacted_index == 3, "acknowledged a prefix hidden by the snapshot");
}

void reject_decreasing_terms_before_appending() {
  const test::TestDirectory directory;
  Follower                  follower{directory.path};
  const auto                result = follower.append({
    .term          = 2,
    .leader_id     = 1,
    .entries       = {{.index = 1, .term = 2}, {.index = 2, .term = 1}},
    .leader_commit = 2,
  });
  const auto                status = follower.node.status();
  check(!result.success && status.last_log_index == 0 && status.term == 0,
        "batch with decreasing terms modified the log or advanced the term");
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2, "scenario required");
    const std::string_view scenario = argv[1];
    if (scenario == "vote") {
      vote_survives_restart();
      return;
    }
    check(scenario == "append", "unknown scenario");
    committed_prefix_survives_conflict();
    snapshot_protects_compacted_prefix();
    conflict_hints_respect_snapshot_boundary();
    replace_only_the_uncommitted_suffix();
    reject_decreasing_terms_before_appending();
  });
}
