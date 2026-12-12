#include <algorithm>
#include <functional>
#include <ranges>
#include <utility>

#include "node.hpp"

namespace tinyraftkv::raft {
namespace {

auto valid_append_batch(const AppendEntriesRequest& request) -> bool {
  auto index = request.prev_log_index;
  auto term  = request.prev_log_term;
  for (const auto& entry : request.entries) {
    if (entry.index != index + 1 || entry.term < term ||
        !RaftLog::valid_position(entry.index, entry.term, request.term)) {
      return false;
    }
    if (!entry.configuration.empty() && (!entry.command.empty() || !valid_peer_addresses(entry.configuration))) {
      return false;
    }
    index = entry.index;
    term  = entry.term;
  }
  return true;
}

}  // namespace

void Node::ReplicationProgress::acknowledge(LogIndex index) {
  matched = std::max(matched, index);
  if (index == 0 && matched == 0) {
    next = 1;
  } else {
    next = std::max(next, index + 1);
  }
}

auto Node::ReplicationProgress::retry_after_rejection(const AppendEntriesResponse& response, const RaftLog& log)
  -> bool {
  const auto previous = response.rejected_prev_log_index;
  if (previous > log.last_index() || (matched != 0 && previous <= matched)) {
    return false;
  }
  // 压缩提示只用于探查，不代表前缀匹配。
  if (response.compacted_index > previous && response.compacted_index <= log.last_index()) {
    next = response.compacted_index + 1;
    return true;
  }
  if (previous == 0) {
    return false;
  }
  auto retry = previous;
  if (response.conflict_index > 0 && response.conflict_index <= previous) {
    retry = response.conflict_index;
    if (response.conflict_term != 0) {
      const auto after = log.first_after_term(response.conflict_term);
      if (after <= previous && log.term_at(after - 1) == response.conflict_term) {
        retry = after;
      }
    }
  }
  next = std::max(matched + 1, std::min(retry, next));
  return true;
}

auto Node::handle(const AppendEntriesRequest& request) -> AppendEntriesResponse {
  const auto reject = [&](RaftLog::AppendRejection hint = {}) -> AppendEntriesResponse {
    return {
      .term                    = current_term_,
      .follower_id             = bootstrap_.id,
      .read_id                 = request.read_id,
      .rejected_prev_log_index = request.prev_log_index,
      .compacted_index         = hint.compacted_index,
      .conflict_term           = hint.conflict_term,
      .conflict_index          = hint.conflict_index,
    };
  };

  if (request.term == 0 || request.term < current_term_ || request.leader_id == 0 ||
      !RaftLog::valid_position(request.prev_log_index, request.prev_log_term, request.term) ||
      request.leader_commit > RaftLog::kMaxIndex || !valid_append_batch(request)) {
    return reject();
  }
  if (request.term > current_term_) {
    advance_term(request.term);
  }

  // 即使前一条日志不匹配，有效探查仍算作领导者联系。
  become_follower(request.leader_id);

  const auto matched = log_.append_from_leader(
    request.prev_log_index,
    request.prev_log_term,
    request.entries,
    [this] { rebuild_configuration(); },
    [this](const LogEntry& entry) { apply_configuration(entry); });
  if (!matched) {
    return reject(matched.error());
  }
  log_.commit_from_leader(request.leader_commit, *matched);
  apply_committed_entries();
  maybe_take_snapshot();

  return {
    .term        = current_term_,
    .follower_id = bootstrap_.id,
    .success     = true,
    .match_index = *matched,
    .read_id     = request.read_id,
  };
}

void Node::handle(const AppendEntriesResponse& response) {
  if (response.term > current_term_) {
    advance_term(response.term);
    return;
  }
  if (role_ != Role::kLeader || response.term != current_term_ || !is_replication_peer(response.follower_id)) {
    return;
  }

  if (!response.success) {
    handle_append_rejection(response);
    return;
  }

  record_read_confirmation(response);
  if (membership_.contains(response.follower_id) ||
      (staged_learner_ && response.match_index <= staged_learner_->append_sent_through)) {
    update_replication_progress(response.follower_id, response.match_index);
  }
}

void Node::handle_append_rejection(const AppendEntriesResponse& response) {
  auto& progress = replication_progress_[response.follower_id];
  if (!progress.retry_after_rejection(response, log_)) {
    return;
  }
  send_entries_to(response.follower_id, membership_.contains(response.follower_id) ? response.read_id : 0);
}

void Node::broadcast_heartbeat() {
  for (const NodeId member : membership_.voters() | std::views::keys) {
    if (member == bootstrap_.id) {
      continue;
    }
    bool sent = false;
    for (const auto& [id, read] : pending_reads_) {
      if (read.contains(member)) {
        continue;
      }
      sent                = true;
      const bool snapshot = send_entries_to(member, id);
      if (role_ != Role::kLeader) {
        return;
      }
      if (snapshot) {
        break;  // 快照分块不携带读请求 ID，无需为每个读请求重复发送。
      }
    }
    if (!sent) {
      send_entries_to(member);
      if (role_ != Role::kLeader) {
        return;
      }
    }
  }
  if (staged_learner_) {
    send_entries_to(staged_learner_->id);
  }
}

void Node::broadcast_entries() {
  for (const NodeId member : membership_.voters() | std::views::keys) {
    if (member != bootstrap_.id) {
      send_entries_to(member);
      if (role_ != Role::kLeader) {
        return;
      }
    }
  }
  if (staged_learner_) {
    send_entries_to(staged_learner_->id);
  }
}

auto Node::send_entries_to(NodeId to, ReadId read_id) -> bool {
  auto& next_index = replication_progress_[to].next;
  if (next_index == 0) {
    next_index = 1;
  }
  const auto& snapshot = log_.snapshot_metadata();
  if (snapshot && next_index <= snapshot->last_included_index) {
    send_snapshot_to(to);
    return true;
  }
  snapshot_transfers_.erase(to);

  auto           batch        = log_.append_batch(next_index, kAppendBytes);
  const LogIndex sent_through = batch.last_index();
  if (staged_learner_ && staged_learner_->id == to) {
    staged_learner_->append_sent_through = std::max(staged_learner_->append_sent_through, sent_through);
  }

  // 同步回复可能触发退位并释放复制进度。
  next_index = sent_through + 1;
  send_to(to,
          AppendEntriesRequest{
            .term           = current_term_,
            .leader_id      = bootstrap_.id,
            .prev_log_index = batch.previous,
            .prev_log_term  = log_.term_at(batch.previous),
            .entries        = std::move(batch.entries),
            .leader_commit  = log_.committed_index(),
            .read_id        = read_id,
          });
  return false;
}

void Node::update_replication_progress(NodeId follower, LogIndex acknowledged) {
  acknowledged = std::min(acknowledged, log_.last_index());
  replication_progress_[follower].acknowledge(acknowledged);
  advance_commit();
}

void Node::clear_leadership_state() {
  replication_progress_.clear();
  pending_reads_.clear();
  staged_learner_.reset();
  term_replication_ids_.clear();
  term_learner_addresses_.clear();
  snapshot_transfers_.clear();
}

auto Node::propose(std::vector<std::byte> command) -> std::expected<Proposal, ProposeError> {
  if (role_ != Role::kLeader) {
    return std::unexpected(ProposeError::kNotLeader);
  }
  if (!log_.has_capacity()) {
    return std::unexpected(ProposeError::kLogExhausted);
  }

  const bool track_proposal = !command.empty();
  return append_leader_entry(
    LogEntry{
      .index   = log_.next_index(),
      .term    = current_term_,
      .command = std::move(command),
    },
    track_proposal);
}

auto Node::append_leader_entry(const LogEntry& entry, bool track_proposal) -> Proposal {
  const auto proposal = log_.append_local(entry, track_proposal);
  try {
    // 复制和计算多数前先启用新配置。
    apply_configuration(entry);
    replication_progress_[bootstrap_.id].matched = entry.index;
    broadcast_entries();
    advance_commit();
  } catch (...) {
    log_.cancel_proposal(proposal);
    throw;
  }
  return proposal;
}

void Node::advance_commit() {
  const auto& voters = membership_.voters();
  if (role_ != Role::kLeader || voters.empty()) {
    return;
  }

  std::vector<LogIndex> matches;
  matches.reserve(voters.size());
  for (const NodeId member : voters | std::views::keys) {
    matches.push_back(replication_progress_[member].matched);
  }
  const auto middle = matches.begin() + static_cast<std::vector<LogIndex>::difference_type>(matches.size() / 2);
  std::ranges::nth_element(matches, middle, std::greater<>{});
  if (!log_.maybe_commit(*middle, current_term_)) {
    return;
  }

  apply_committed_entries();
  if (!membership_.local_can_lead()) {
    become_follower();
  }
  maybe_take_snapshot();
}

void Node::apply_committed_entries() {
  log_.apply_committed();
  membership_.commit_through(log_.committed_index());
}

}  // namespace tinyraftkv::raft
