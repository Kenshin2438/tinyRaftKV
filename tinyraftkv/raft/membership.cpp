#include <utility>

#include "node.hpp"

namespace tinyraftkv::raft {

auto Node::Membership::local_can_lead() const -> bool {
  // 自移除条目提交前，原成员仍须能参选或继续复制该条目。
  return contains(local_id_) || (pending_ && pending_->previous_voters.contains(local_id_));
}

auto Node::Membership::classify(NodeId id, std::string_view address) const -> Admission {
  const auto existing = voters_.find(id);
  if (existing == voters_.end()) {
    return Admission::kNew;
  }
  if (existing->second != address) {
    return Admission::kAddressMismatch;
  }
  if (pending_) {
    const auto previous = pending_->previous_voters.find(id);
    if (previous == pending_->previous_voters.end() || previous->second != address) {
      return Admission::kPending;
    }
  }
  return Admission::kCommitted;
}

auto Node::Membership::with(NodeId id, const std::string& address) const -> PeerAddresses {
  auto configuration = voters_;
  configuration.emplace(id, address);
  return configuration;
}

auto Node::Membership::without(NodeId id) const -> std::optional<PeerAddresses> {
  if (voters_.size() <= 1 || !contains(id)) {
    return std::nullopt;
  }
  auto configuration = voters_;
  configuration.erase(id);
  return configuration;
}

void Node::Membership::activate(const LogEntry& entry, LogIndex committed) {
  pending_.reset();
  if (entry.index > committed) {
    pending_.emplace(PendingChange{.index = entry.index, .previous_voters = std::move(voters_)});
  }
  voters_ = entry.configuration;
}

void Node::Membership::restore(const PeerAddresses& configuration) {
  pending_.reset();
  voters_ = configuration;
}

void Node::Membership::commit_through(LogIndex committed) {
  if (pending_ && pending_->index <= committed) {
    pending_.reset();
  }
}

auto Node::propose_remove_member(NodeId id) -> std::expected<Proposal, ProposeError> {
  if (role_ != Role::kLeader) {
    return std::unexpected(ProposeError::kNotLeader);
  }
  if (!log_.has_capacity()) {
    return std::unexpected(ProposeError::kLogExhausted);
  }
  if (membership_.change_pending()) {
    return std::unexpected(ProposeError::kConfigurationPending);
  }
  auto configuration = membership_.without(id);
  if (!configuration) {
    return std::unexpected(ProposeError::kInvalidConfiguration);
  }
  if (log_.committed_term() != current_term_) {
    return std::unexpected(ProposeError::kConfigurationPending);
  }
  return append_configuration(std::move(*configuration), true);
}

auto Node::ensure_member(NodeId id, std::string_view address) -> std::expected<bool, ProposeError> {
  if (role_ != Role::kLeader) {
    return std::unexpected(ProposeError::kNotLeader);
  }
  if (id == 0 || address.empty()) {
    return std::unexpected(ProposeError::kInvalidConfiguration);
  }
  using Admission      = Membership::Admission;
  const auto admission = membership_.classify(id, address);
  if (admission == Admission::kAddressMismatch) {
    return std::unexpected(ProposeError::kInvalidConfiguration);
  }
  if (admission == Admission::kCommitted) {
    return true;
  }
  if (!log_.has_capacity()) {
    return std::unexpected(ProposeError::kLogExhausted);
  }
  if (admission == Admission::kPending) {
    return false;
  }
  const auto reservation = term_learner_addresses_.find(id);
  if (id == bootstrap_.id || (reservation != term_learner_addresses_.end() && reservation->second != address) ||
      (term_replication_ids_.contains(id) && reservation == term_learner_addresses_.end())) {
    return std::unexpected(ProposeError::kInvalidConfiguration);
  }
  constexpr std::uint64_t lease_ticks = 1000;
  if (staged_learner_ && staged_learner_->id == id) {
    staged_learner_->lease_ticks = lease_ticks;
  }
  if (membership_.change_pending() || log_.committed_term() != current_term_) {
    return false;
  }
  if (!staged_learner_) {
    // 回复不含端点或代次，租约到期后仍保留端点绑定供迟到回复使用。
    term_learner_addresses_.try_emplace(id, address);
    staged_learner_.emplace(StagedLearner{.id = id, .address = std::string{address}, .lease_ticks = lease_ticks});
    replication_progress_[id] = ReplicationProgress{.matched = 0, .next = log_.next_index()};
    send_entries_to(id);
    return false;
  }
  if (staged_learner_->id != id || replication_progress_.at(id).matched < log_.last_index()) {
    return false;
  }
  auto configuration = membership_.with(id, staged_learner_->address);
  staged_learner_.reset();  // 晋升后沿用学习者的复制进度。
  append_configuration(std::move(configuration), false);
  return false;
}

auto Node::append_configuration(PeerAddresses configuration, bool track_proposal) -> Proposal {
  return append_leader_entry(
    LogEntry{
      .index         = log_.next_index(),
      .term          = current_term_,
      .configuration = std::move(configuration),
    },
    track_proposal);
}

auto Node::is_replication_peer(NodeId id) const -> bool {
  return membership_.contains(id) || (staged_learner_ && staged_learner_->id == id);
}

void Node::apply_configuration(const LogEntry& entry) {
  if (entry.configuration.empty()) {
    return;
  }
  membership_.activate(entry, log_.committed_index());
  pending_reads_.clear();
}

void Node::rebuild_configuration() {
  const auto& snapshot = log_.snapshot_metadata();
  membership_.restore(snapshot ? snapshot->configuration : initial_configuration_);
  log_.visit_configurations(snapshot ? snapshot->last_included_index : 0,
                            log_.last_index(),
                            [this](const LogEntry& entry) { apply_configuration(entry); });
}

void Node::tick_staged_learner() {
  if (staged_learner_ && --staged_learner_->lease_ticks == 0) {
    const NodeId id = staged_learner_->id;
    staged_learner_.reset();
    replication_progress_.erase(id);
    snapshot_transfers_.erase(id);
  }
}

}  // namespace tinyraftkv::raft
