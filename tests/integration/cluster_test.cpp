#include <optional>
#include <string>
#include <string_view>
#include <tests/support/cluster.hpp>
#include <vector>

namespace {

using namespace tinyraftkv;
using client::Client;
using raft::NodeId;
using test::check;
using test::eventually;
using test::require;

void learner_restart(const std::string& program, bool include_follower) {
  test::Cluster cluster{program, 3};
  const auto    leader   = cluster.wait_for_leader();
  const auto    follower = leader % 3 + 1;
  eventually(
    [&] {
      const auto status = cluster.status(follower);
      return status && status->leader.address == cluster.endpoint(leader);
    },
    "follower did not learn the leader address");
  Client writer{{cluster.endpoint(leader)}};
  require(writer.put("key", "before"));

  constexpr NodeId learner = 4;
  cluster.start_learner(learner, include_follower ? std::optional{follower} : std::nullopt);
  Client admin{{cluster.endpoint(follower)}};
  require(admin.add_node(learner, cluster.endpoint(learner)));
  const auto committed = require(writer.status());
  check(committed.members == std::vector<NodeId>{1, 2, 3, 4}, "leader did not promote learner");
  const auto caught_up = [&] {
    const auto status = cluster.status(learner);
    return status && status->members == committed.members && status->applied_index >= committed.applied_index;
  };
  eventually(caught_up, "learner did not apply the membership change");
  cluster.restart(learner);
  eventually(caught_up, "promoted learner did not recover its configuration");

  cluster.stop(leader);
  eventually(
    [&] {
      const auto status = cluster.status(learner);
      return status && status->leader.id != 0 && status->leader.id != leader && status->term > committed.term &&
             status->applied_index > committed.applied_index;
    },
    "surviving voters could not commit after the leader exited");
  Client survivor{{cluster.endpoint(learner)}};
  check(require(survivor.get("key")) == "before", "lost a confirmed write across leadership change");
  require(survivor.put("key", "after"));
  check(require(survivor.get("key")) == "after", "read did not observe the new majority's write");
}

void large_append(const std::string& program) {
  test::Cluster     cluster{program, 3};
  Client            client{{cluster.endpoint(cluster.wait_for_leader())}};
  const std::string chunk(2 * 1024 * 1024, 'x');
  require(client.put("append", "prefix"));
  require(client.append("append", chunk));
  require(client.append("append", chunk));
  check(require(client.get("append")) == "prefix" + chunk + chunk, "large append result truncated");
}

void snapshot_promotion(const std::string& program) {
  test::Cluster     cluster{program, 1};
  const auto        leader = cluster.wait_for_leader();
  Client            client{{cluster.endpoint(leader)}};
  const std::string value(1700 * 1024, 'v');
  require(client.put("large", value, client::WriteIdentity{"initial", 1}));
  for (int i = 0; i < 1000; ++i) {
    require(client.put("counter", std::to_string(i)));
  }
  const auto snapshot = require(client.status());
  check(snapshot.snapshot_index > 0, "leader did not compact its log");

  constexpr NodeId learner = 2;
  cluster.start_learner(learner);
  require(client.add_node(learner, cluster.endpoint(learner)));
  eventually(
    [&] {
      const auto status = cluster.status(learner);
      return status && status->snapshot_index == snapshot.snapshot_index &&
             status->members == std::vector<NodeId>{1, 2} && status->applied_index > snapshot.applied_index;
    },
    "learner did not install snapshot and suffix");
  require(client.remove_node(leader));
  eventually(
    [&] {
      const auto status = cluster.status(learner);
      return status && status->role == raft::Role::kLeader && status->members == std::vector<NodeId>{learner};
    },
    "promoted voter did not take over");
  Client promoted{{cluster.endpoint(learner)}};
  check(require(promoted.get("large")) == value, "snapshot lost a large value");
  check(require(promoted.get("counter")) == "999", "snapshot suffix is missing");
  const auto conflict = promoted.put("large", "other", client::WriteIdentity{"initial", 1});
  check(!conflict && conflict.error().code == client::ClientErrorCode::kRequestConflict,
        "snapshot lost write identity");
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 3, "server path and scenario required");
    const std::string_view scenario = argv[2];
    if (scenario == "large-append") {
      large_append(argv[1]);
      return;
    }
    if (scenario == "snapshot") {
      snapshot_promotion(argv[1]);
      return;
    }
    check(scenario == "local" || scenario == "follower", "unknown scenario");
    learner_restart(argv[1], scenario == "follower");
  });
}
