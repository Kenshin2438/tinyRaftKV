#include "raft_message_codec.hpp"

#include <tinyraftkv/raft.pb.h>

#include <algorithm>
#include <iterator>
#include <stdexcept>
#include <tinyraftkv/binary_encoding.hpp>
#include <variant>

namespace tinyraftkv::rpc::message_codec {

namespace {

using raft::AppendEntriesRequest;
using raft::AppendEntriesResponse;
using raft::InstallSnapshotRequest;
using raft::InstallSnapshotResponse;
using raft::LogEntry;
using raft::RequestVoteRequest;
using raft::RequestVoteResponse;

void write_configuration(const raft::PeerAddresses& configuration, auto* output) {
  auto& peers = *output->mutable_configuration();
  for (const auto& [id, address] : configuration) {
    peers[id] = address;
  }
}

auto read_configuration(const auto& input) -> raft::PeerAddresses {
  raft::PeerAddresses peers;
  for (const auto& [id, address] : input.configuration()) {
    peers.emplace(id, address);
  }
  return peers;
}

void write_entry(const LogEntry& entry, proto::LogEntry* output) {
  output->set_index(entry.index);
  output->set_term(entry.term);
  if (!entry.command.empty()) {
    output->set_command(entry.command.data(), entry.command.size());
  }
  write_configuration(entry.configuration, output);
}

auto read_entry(const proto::LogEntry& input) -> LogEntry {
  return {
    .index         = input.index(),
    .term          = input.term(),
    .command       = encoding::copy_bytes(input.command()),
    .configuration = read_configuration(input),
  };
}

struct EncodeRequest {
  proto::PeerRequest& output;

  template <typename T>
  void operator()(const T&) const = delete;

  void operator()(const RequestVoteRequest& request) const {
    auto* vote = output.mutable_vote();
    vote->set_term(request.term);
    vote->set_candidate_id(request.candidate_id);
    vote->set_last_log_index(request.last_log_index);
    vote->set_last_log_term(request.last_log_term);
  }

  void operator()(const AppendEntriesRequest& request) const {
    auto* append = output.mutable_append();
    append->set_term(request.term);
    append->set_leader_id(request.leader_id);
    append->set_prev_log_index(request.prev_log_index);
    append->set_prev_log_term(request.prev_log_term);
    for (const auto& entry : request.entries) {
      write_entry(entry, append->add_entries());
    }
    append->set_leader_commit(request.leader_commit);
    append->set_read_id(request.read_id);
  }

  void operator()(const InstallSnapshotRequest& request) const {
    auto* snapshot = output.mutable_snapshot();
    snapshot->set_term(request.term);
    snapshot->set_leader_id(request.leader_id);
    snapshot->set_last_included_index(request.last_included_index);
    snapshot->set_last_included_term(request.last_included_term);
    write_configuration(request.configuration, snapshot);
    snapshot->set_offset(request.offset);
    if (!request.data.empty()) {
      snapshot->set_data(request.data.data(), request.data.size());
    }
    snapshot->set_done(request.done);
    snapshot->set_transfer_generation(request.transfer_generation);
  }
};

struct EncodeResponse {
  proto::PeerResponse& output;

  template <typename T>
  void operator()(const T&) const = delete;

  void operator()(const RequestVoteResponse& response) const {
    auto* vote = output.mutable_vote();
    vote->set_term(response.term);
    vote->set_voter_id(response.voter_id);
    vote->set_vote_granted(response.vote_granted);
  }

  void operator()(const AppendEntriesResponse& response) const {
    auto* append = output.mutable_append();
    append->set_term(response.term);
    append->set_follower_id(response.follower_id);
    append->set_success(response.success);
    append->set_match_index(response.match_index);
    append->set_read_id(response.read_id);
    append->set_rejected_prev_log_index(response.rejected_prev_log_index);
    append->set_compacted_index(response.compacted_index);
    append->set_conflict_term(response.conflict_term);
    append->set_conflict_index(response.conflict_index);
  }

  void operator()(const InstallSnapshotResponse& response) const {
    auto* snapshot = output.mutable_snapshot();
    snapshot->set_term(response.term);
    snapshot->set_follower_id(response.follower_id);
    snapshot->set_success(response.success);
    snapshot->set_done(response.done);
    snapshot->set_match_index(response.match_index);
    snapshot->set_next_offset(response.next_offset);
    snapshot->set_transfer_generation(response.transfer_generation);
    snapshot->set_request_offset(response.request_offset);
  }
};

}  // namespace

auto encode(raft::NodeId recipient, const raft::PeerRequest& request) -> proto::PeerRequest {
  proto::PeerRequest output;
  output.set_recipient_id(recipient);
  std::visit(EncodeRequest{output}, request);
  return output;
}

auto encode(const raft::PeerResponse& response) -> proto::PeerResponse {
  proto::PeerResponse output;
  std::visit(EncodeResponse{output}, response);
  return output;
}

auto decode(const proto::PeerRequest& input) -> raft::PeerRequest {
  switch (input.payload_case()) {
    case proto::PeerRequest::kVote: {
      const auto& vote = input.vote();
      return RequestVoteRequest{
        .term           = vote.term(),
        .candidate_id   = vote.candidate_id(),
        .last_log_index = vote.last_log_index(),
        .last_log_term  = vote.last_log_term(),
      };
    }
    case proto::PeerRequest::kAppend: {
      const auto&          append = input.append();
      AppendEntriesRequest request{
        .term           = append.term(),
        .leader_id      = append.leader_id(),
        .prev_log_index = append.prev_log_index(),
        .prev_log_term  = append.prev_log_term(),
        .leader_commit  = append.leader_commit(),
        .read_id        = append.read_id(),
      };
      request.entries.reserve(append.entries_size());
      std::ranges::transform(append.entries(), std::back_inserter(request.entries), read_entry);
      return request;
    }
    case proto::PeerRequest::kSnapshot: {
      const auto& snapshot = input.snapshot();
      return InstallSnapshotRequest{
        .term                = snapshot.term(),
        .leader_id           = snapshot.leader_id(),
        .last_included_index = snapshot.last_included_index(),
        .last_included_term  = snapshot.last_included_term(),
        .configuration       = read_configuration(snapshot),
        .offset              = snapshot.offset(),
        .data                = encoding::copy_bytes(snapshot.data()),
        .done                = snapshot.done(),
        .transfer_generation = snapshot.transfer_generation(),
      };
    }
    case proto::PeerRequest::PAYLOAD_NOT_SET:
      break;
  }
  throw std::invalid_argument("empty Raft peer request");
}

auto decode(const proto::PeerRequest& request, const proto::PeerResponse& input)
  -> std::optional<raft::PeerResponse> {
  const auto peer = request.recipient_id();
  switch (input.payload_case()) {
    case proto::PeerResponse::kVote: {
      const auto& vote = input.vote();
      if (!request.has_vote() || vote.voter_id() != peer) {
        return std::nullopt;
      }
      return RequestVoteResponse{.term = vote.term(), .voter_id = peer, .vote_granted = vote.vote_granted()};
    }
    case proto::PeerResponse::kAppend: {
      const auto& sent   = request.append();
      const auto& append = input.append();
      if (!request.has_append() || append.follower_id() != peer || append.read_id() != sent.read_id()) {
        return std::nullopt;
      }
      const auto last = sent.prev_log_index() + sent.entries_size();
      if (append.success()) {
        if (append.match_index() != last || append.rejected_prev_log_index() || append.compacted_index() ||
            append.conflict_index() || append.conflict_term()) {
          return std::nullopt;
        }
      } else {
        const auto previous = sent.prev_log_index();
        if (append.rejected_prev_log_index() != previous || append.match_index() ||
            append.conflict_index() > previous || append.conflict_term() > append.term() ||
            (append.conflict_term() &&
             (!append.conflict_index() || append.conflict_term() == sent.prev_log_term())) ||
            (append.compacted_index() && (append.compacted_index() <= previous || append.conflict_index()))) {
          return std::nullopt;
        }
      }
      return AppendEntriesResponse{
        .term                    = append.term(),
        .follower_id             = peer,
        .success                 = append.success(),
        .match_index             = append.match_index(),
        .read_id                 = append.read_id(),
        .rejected_prev_log_index = append.rejected_prev_log_index(),
        .compacted_index         = append.compacted_index(),
        .conflict_term           = append.conflict_term(),
        .conflict_index          = append.conflict_index(),
      };
    }
    case proto::PeerResponse::kSnapshot: {
      const auto& sent     = request.snapshot();
      const auto& snapshot = input.snapshot();
      if (!request.has_snapshot() || snapshot.follower_id() != peer ||
          snapshot.request_offset() != sent.offset() ||
          snapshot.transfer_generation() != sent.transfer_generation()) {
        return std::nullopt;
      }
      return InstallSnapshotResponse{
        .term                = snapshot.term(),
        .follower_id         = peer,
        .success             = snapshot.success(),
        .done                = snapshot.done(),
        .match_index         = snapshot.match_index(),
        .next_offset         = snapshot.next_offset(),
        .transfer_generation = snapshot.transfer_generation(),
        .request_offset      = snapshot.request_offset(),
      };
    }
    case proto::PeerResponse::PAYLOAD_NOT_SET:
      return std::nullopt;
  }
  return std::nullopt;
}

}  // namespace tinyraftkv::rpc::message_codec
