#pragma once

#include <compare>
#include <cstdint>
#include <string>
#include <tinyraftkv/raft/log_types.hpp>
#include <vector>

namespace tinyraftkv::raft {

inline constexpr LogIndex kDefaultSnapshotInterval = 1000;

struct BootstrapConfig {
  NodeId        id{0};
  PeerAddresses peers;
  bool          joining{false};
};

enum class Role : std::uint8_t {
  kFollower,
  kCandidate,
  kLeader,
};

struct Proposal {
  Term     term{0};
  LogIndex index{0};

  auto operator<=>(const Proposal&) const = default;
};

enum class ProposeError : std::uint8_t {
  kNotLeader,
  kTimeout,
  kInvalidConfiguration,
  kConfigurationPending,
  kLogExhausted,
  kUnavailable,
};

struct LeaderHint {
  NodeId      id{0};
  std::string address;
};

struct NodeStatus {
  NodeId              id{0};
  Role                role{Role::kFollower};
  Term                term{0};
  LeaderHint          leader;
  std::vector<NodeId> members;
  LogIndex            applied_index{0};
  LogIndex            snapshot_index{0};
  LogIndex            last_log_index{0};
  Term                last_log_term{0};
  NodeId              voted_for{0};
};

}  // namespace tinyraftkv::raft
