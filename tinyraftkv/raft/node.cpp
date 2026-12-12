#include "node.hpp"

#include <limits>
#include <ranges>
#include <utility>

#include "storage.hpp"

namespace tinyraftkv::raft {

Node::Node(RaftStore& storage, Send send, StateMachine& state_machine, LogIndex snapshot_interval)
    : bootstrap_(storage.bootstrap()),
      initial_configuration_(bootstrap_.joining ? PeerAddresses{} : bootstrap_.peers),
      storage_(storage),
      send_(std::move(send)),
      log_(storage, state_machine, snapshot_interval),
      membership_(bootstrap_.id) {
  const auto hard_state = storage_.hard_state();
  current_term_         = hard_state.term;
  voted_for_            = hard_state.voted_for;
  log_.recover();
  rebuild_configuration();
  reset_election_timer();
}

void Node::tick() {
  ++ticks_since_role_change_;
  if (ticks_since_leader_contact_ != std::numeric_limits<std::uint64_t>::max()) {
    ++ticks_since_leader_contact_;
  }
  if (role_ == Role::kLeader) {
    tick_staged_learner();
    if (ticks_since_role_change_ >= kHeartbeatTicks) {
      ticks_since_role_change_ = 0;
      broadcast_heartbeat();
    }
    return;
  }
  if (ticks_since_leader_contact_ >= kElectionTimeoutTicks) {
    incoming_snapshot_.reset();
  }
  if (ticks_since_role_change_ >= election_deadline_ticks_ && membership_.local_can_lead()) {
    start_election();
  }
}

auto Node::receive(const PeerRequest& request) -> PeerResponse {
  return std::visit([this](const auto& payload) -> PeerResponse { return handle(payload); }, request);
}

void Node::receive(const PeerResponse& response) {
  std::visit([this](const auto& payload) { handle(payload); }, response);
}

void Node::send_to(NodeId peer, const PeerRequest& request) {
  const auto address = peer_address(peer);
  if (!address.empty()) {
    send_(peer, address, request);
  }
}

auto Node::peer_address(NodeId peer) const -> std::string_view {
  if (const auto voter = membership_.voters().find(peer); voter != membership_.voters().end()) {
    return voter->second;
  }
  if (staged_learner_ && staged_learner_->id == peer) {
    return staged_learner_->address;
  }
  if (const auto bootstrap_peer = bootstrap_.peers.find(peer); bootstrap_peer != bootstrap_.peers.end()) {
    return bootstrap_peer->second;
  }
  return {};
}

auto Node::poll_proposal(Proposal proposal) -> std::expected<std::optional<kv::WriteResult>, ProposeError> {
  return log_.poll_proposal(proposal);
}

void Node::cancel_proposal(Proposal proposal) { log_.cancel_proposal(proposal); }

auto Node::leader_hint() const -> LeaderHint {
  if (leader_id_ == 0) {
    return {};
  }
  const auto address = peer_address(leader_id_);
  return {.id = leader_id_, .address = std::string{address}};
}

auto Node::status() const -> NodeStatus {
  const auto& snapshot       = log_.snapshot_metadata();
  const auto  last_log_index = log_.last_index();
  return NodeStatus{
    .id             = bootstrap_.id,
    .role           = role_,
    .term           = current_term_,
    .leader         = leader_hint(),
    .members        = membership_.voters() | std::views::keys | std::ranges::to<std::vector>(),
    .applied_index  = log_.applied_index(),
    .snapshot_index = snapshot ? snapshot->last_included_index : 0,
    .last_log_index = last_log_index,
    .last_log_term  = log_.term_at(last_log_index),
    .voted_for      = voted_for_,
  };
}

}  // namespace tinyraftkv::raft
