#include <limits>
#include <ranges>
#include <stdexcept>
#include <utility>

#include "node.hpp"
#include "storage.hpp"

namespace tinyraftkv::raft {

void Node::reset_election_timer() {
  ticks_since_role_change_ = 0;
  // 混合完整的节点 ID 和任期，避免同余的 ID 在每一轮同时参选。
  auto seed                = bootstrap_.id + 0x9e3779b97f4a7c15ULL * (current_term_ + 1);
  seed                     = (seed ^ (seed >> 30)) * 0xbf58476d1ce4e5b9ULL;
  seed                     = (seed ^ (seed >> 27)) * 0x94d049bb133111ebULL;
  election_deadline_ticks_ = kElectionTimeoutTicks + (seed ^ (seed >> 31)) % kElectionTimeoutTicks;
}

void Node::start_election() {
  // 新领导者必须有可用的任期和空日志条目索引。
  if (current_term_ == std::numeric_limits<Term>::max() || !log_.has_capacity()) {
    reset_election_timer();
    return;
  }
  incoming_snapshot_.reset();
  role_      = Role::kCandidate;
  leader_id_ = 0;
  ++current_term_;
  voted_for_ = bootstrap_.id;
  reset_election_timer();
  votes_granted_.clear();
  if (membership_.contains(bootstrap_.id)) {
    votes_granted_.insert(bootstrap_.id);
  }
  storage_.save_hard_state(HardState{.term = current_term_, .voted_for = voted_for_});

  const LogIndex           last_log_index = log_.last_index();
  const RequestVoteRequest request{
    .term           = current_term_,
    .candidate_id   = bootstrap_.id,
    .last_log_index = last_log_index,
    .last_log_term  = log_.term_at(last_log_index),
  };
  for (const NodeId member : membership_.voters() | std::views::keys) {
    if (member != bootstrap_.id) {
      send_to(member, request);
      if (role_ != Role::kCandidate) {
        return;
      }
    }
  }

  if (membership_.has_quorum(votes_granted_.size())) {
    become_leader();
  }
}

void Node::become_leader() {
  if (!log_.has_capacity()) {
    return;
  }
  role_      = Role::kLeader;
  leader_id_ = bootstrap_.id;
  reset_election_timer();
  clear_leadership_state();
  for (const NodeId member : membership_.voters() | std::views::keys) {
    term_replication_ids_.insert(member);
    replication_progress_[member] = ReplicationProgress{.matched = 0, .next = log_.next_index()};
  }
  replication_progress_[bootstrap_.id].matched = log_.last_index();
  const auto noop                              = propose({});
  if (!noop) {
    throw std::logic_error("new leader could not append no-op");
  }
}

void Node::advance_term(Term term) {
  current_term_ = term;
  voted_for_    = 0;
  become_follower();
  storage_.save_hard_state(HardState{.term = current_term_, .voted_for = voted_for_});
}

void Node::become_follower(NodeId leader) {
  if (leader == 0 || leader != leader_id_) {
    incoming_snapshot_.reset();
  }
  if (leader != 0) {
    ticks_since_leader_contact_ = 0;
  }
  if (role_ != Role::kFollower) {
    votes_granted_.clear();
    clear_leadership_state();
    role_ = Role::kFollower;
  }
  leader_id_ = leader;
  reset_election_timer();
}

auto Node::handle(const RequestVoteRequest& request) -> RequestVoteResponse {
  const auto reply = [&](bool vote_granted) -> RequestVoteResponse {
    return {.term = current_term_, .voter_id = bootstrap_.id, .vote_granted = vote_granted};
  };
  if (request.term < current_term_ || request.term == 0 || request.candidate_id == 0 ||
      !RaftLog::valid_position(request.last_log_index, request.last_log_term, request.term) ||
      (leader_id_ != 0 && ticks_since_leader_contact_ < kElectionTimeoutTicks)) {
    return reply(false);
  }

  const auto candidate_is_behind = [&](LogIndex index) -> bool {
    return std::pair{request.last_log_term, request.last_log_index} < std::pair{log_.term_at(index), index};
  };
  const bool log_is_up_to_date = !candidate_is_behind(log_.last_index());

  if (request.term > current_term_) {
    // 被移除的节点可能仍在参选。多投票者仅凭已提交的配置和日志忽略新任期。
    // 唯一投票者可自行完成选举，无需等待配置提交。
    if (!log_is_up_to_date && !membership_.contains(request.candidate_id) &&
        membership_.contains(bootstrap_.id) &&
        (membership_.voters().size() == 1 ||
         (!membership_.change_pending() && candidate_is_behind(log_.committed_index())))) {
      return reply(false);
    }
    advance_term(request.term);
  }

  const bool vote_granted = (voted_for_ == 0 || voted_for_ == request.candidate_id) && log_is_up_to_date;

  if (vote_granted) {
    become_follower();
    voted_for_ = request.candidate_id;
    // 回复前持久化投票，防止重启后在同一任期重复投票。
    storage_.save_hard_state(HardState{.term = current_term_, .voted_for = voted_for_});
  }

  return reply(vote_granted);
}

void Node::handle(const RequestVoteResponse& response) {
  if (response.term > current_term_) {
    advance_term(response.term);
    return;
  }
  if (role_ != Role::kCandidate || response.term != current_term_ || !response.vote_granted ||
      !membership_.contains(response.voter_id)) {
    return;
  }

  votes_granted_.insert(response.voter_id);
  if (membership_.has_quorum(votes_granted_.size())) {
    become_leader();
  }
}

}  // namespace tinyraftkv::raft
