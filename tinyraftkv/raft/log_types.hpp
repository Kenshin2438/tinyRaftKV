#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace tinyraftkv::raft {

using NodeId        = std::uint64_t;
using Term          = std::uint64_t;
using LogIndex      = std::uint64_t;
using PeerAddresses = std::map<NodeId, std::string>;

inline auto valid_peer_addresses(const PeerAddresses& peers) -> bool {
  return !peers.contains(0) && std::ranges::all_of(peers, [](const auto& peer) { return !peer.second.empty(); });
}

struct LogEntry {
  LogIndex               index{0};
  Term                   term{0};
  std::vector<std::byte> command;
  PeerAddresses          configuration;
};

struct SnapshotMetadata {
  LogIndex      last_included_index{0};
  Term          last_included_term{0};
  PeerAddresses configuration;
  std::uint64_t data_size{0};

  auto operator==(const SnapshotMetadata&) const -> bool = default;
};

struct Snapshot {
  LogIndex               last_included_index{0};
  Term                   last_included_term{0};
  PeerAddresses          configuration;
  std::vector<std::byte> data;
};

struct HardState {
  Term   term{0};
  NodeId voted_for{0};
};

}  // namespace tinyraftkv::raft
