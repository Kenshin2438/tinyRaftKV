#include <ranges>

#include "node.hpp"

namespace tinyraftkv::raft {

auto Node::begin_read() -> std::expected<ReadId, ProposeError> {
  if (role_ != Role::kLeader) {
    return std::unexpected(ProposeError::kNotLeader);
  }
  const ReadId id        = ++next_read_id_;
  auto&        confirmed = pending_reads_[id];
  if (membership_.contains(bootstrap_.id)) {
    confirmed.insert(bootstrap_.id);
  }
  for (const NodeId member : membership_.voters() | std::views::keys) {
    if (member != bootstrap_.id) {
      send_entries_to(member, id);
      if (role_ != Role::kLeader) {
        return std::unexpected(ProposeError::kNotLeader);
      }
    }
  }
  return id;
}

auto Node::poll_read(ReadId id) -> std::expected<bool, ProposeError> {
  if (const auto confirmed = confirmed_reads_.find(id); confirmed != confirmed_reads_.end()) {
    if (log_.applied_index() < confirmed->second) {
      return false;
    }
    confirmed_reads_.erase(confirmed);
    return true;
  }

  const auto pending = pending_reads_.find(id);
  if (pending == pending_reads_.end() || role_ != Role::kLeader) {
    return std::unexpected(ProposeError::kNotLeader);
  }
  // 配置变更和退位时会清空尚未确认的读请求。
  if (log_.committed_term() != current_term_ || !membership_.has_quorum(pending->second.size())) {
    return false;
  }
  pending_reads_.erase(pending);
  const auto index = log_.committed_index();
  if (log_.applied_index() < index) {
    confirmed_reads_.emplace(id, index);
    return false;
  }
  return true;
}

void Node::cancel_read(ReadId id) {
  pending_reads_.erase(id);
  confirmed_reads_.erase(id);
}

void Node::record_read_confirmation(const AppendEntriesResponse& response) {
  if (response.read_id == 0 || !membership_.contains(response.follower_id)) {
    return;
  }
  if (const auto read = pending_reads_.find(response.read_id); read != pending_reads_.end()) {
    read->second.insert(response.follower_id);
  }
}

}  // namespace tinyraftkv::raft
