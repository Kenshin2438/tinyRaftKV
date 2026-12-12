#pragma once

#include <cstddef>
#include <cstdint>
#include <tinyraftkv/raft/log_types.hpp>
#include <variant>
#include <vector>

namespace tinyraftkv::raft {

using ReadId = std::uint64_t;

struct RequestVoteRequest {
  Term     term{0};
  NodeId   candidate_id{0};
  LogIndex last_log_index{0};
  Term     last_log_term{0};
};

struct RequestVoteResponse {
  Term   term{0};
  NodeId voter_id{0};
  bool   vote_granted{false};
};

struct AppendEntriesRequest {
  Term                  term{0};
  NodeId                leader_id{0};
  LogIndex              prev_log_index{0};
  Term                  prev_log_term{0};
  std::vector<LogEntry> entries;
  LogIndex              leader_commit{0};
  ReadId                read_id{0};
};

struct AppendEntriesResponse {
  Term     term{0};
  NodeId   follower_id{0};
  bool     success{false};
  LogIndex match_index{0};
  ReadId   read_id{0};
  LogIndex rejected_prev_log_index{0};
  LogIndex compacted_index{0};  // 前一日志索引低于跟随者快照边界时的拒绝提示。
  Term     conflict_term{0};
  LogIndex conflict_index{0};  // 冲突任期的首项，或缺失后缀的起点。
};

struct InstallSnapshotRequest {
  Term                   term{0};
  NodeId                 leader_id{0};
  LogIndex               last_included_index{0};
  Term                   last_included_term{0};
  PeerAddresses          configuration;
  std::uint64_t          offset{0};
  std::vector<std::byte> data;
  bool                   done{false};
  std::uint64_t          transfer_generation{0};
};

struct InstallSnapshotResponse {
  Term          term{0};
  NodeId        follower_id{0};
  bool          success{false};
  bool          done{false};
  LogIndex      match_index{0};
  std::uint64_t next_offset{0};
  std::uint64_t transfer_generation{0};
  std::uint64_t request_offset{0};
};

using PeerRequest  = std::variant<RequestVoteRequest, AppendEntriesRequest, InstallSnapshotRequest>;
using PeerResponse = std::variant<RequestVoteResponse, AppendEntriesResponse, InstallSnapshotResponse>;

}  // namespace tinyraftkv::raft
