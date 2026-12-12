#include <algorithm>
#include <span>
#include <utility>

#include "node.hpp"

namespace tinyraftkv::raft {

void Node::maybe_take_snapshot() {
  if (!membership_.voters().empty() && log_.maybe_compact(initial_configuration_)) {
    snapshot_transfers_.clear();
  }
}

void Node::handle(const InstallSnapshotResponse& response) {
  if (response.term > current_term_) {
    advance_term(response.term);
    return;
  }
  if (role_ != Role::kLeader || response.term != current_term_ || !is_replication_peer(response.follower_id)) {
    return;
  }
  const auto transfer = snapshot_transfers_.find(response.follower_id);
  if (transfer == snapshot_transfers_.end() || response.transfer_generation == 0 ||
      response.transfer_generation != transfer->second.generation ||
      response.request_offset != transfer->second.pending_offset) {
    return;
  }
  const auto& snapshot = log_.snapshot_metadata();
  if (!snapshot || snapshot->last_included_index != transfer->second.index) {
    snapshot_transfers_.erase(transfer);
    return;
  }
  if (!response.success) {
    // 等到下次心跳再重试，避免对拒绝快照的接收端忙循环。
    snapshot_transfers_.erase(transfer);
    return;
  }
  if (!response.done) {
    if (response.next_offset > response.request_offset && response.next_offset <= transfer->second.sent_through) {
      transfer->second.pending_offset = response.next_offset;
      send_snapshot_to(response.follower_id);
    }
    return;
  }
  if (response.match_index < transfer->second.index || response.next_offset != 0) {
    return;
  }

  const bool final_sent = transfer->second.final_sent;
  snapshot_transfers_.erase(transfer);
  if (membership_.contains(response.follower_id)) {
    update_replication_progress(response.follower_id, response.match_index);
  } else if (final_sent && response.match_index == snapshot->last_included_index) {
    // 回应仅证明快照边界，后缀仍须由 AppendEntries 确认。
    update_replication_progress(response.follower_id, snapshot->last_included_index);
  } else if (replication_progress_[response.follower_id].next <= snapshot->last_included_index) {
    // 已达到边界的学习者可提前回复；回应不含快照任期，只能用于选择 AppendEntries 的探测位置。
    auto&      progress = replication_progress_[response.follower_id];
    const auto probe    = std::min(response.match_index, log_.last_index());
    progress.next       = std::max(progress.matched, probe) + 1;
    send_entries_to(response.follower_id);
  }
}

void Node::send_snapshot_to(NodeId to) {
  const auto& snapshot = log_.snapshot_metadata();
  if (!snapshot) {
    snapshot_transfers_.erase(to);
    return;
  }
  auto& transfer = snapshot_transfers_[to];
  if (transfer.index != snapshot->last_included_index) {
    if (++snapshot_generation_ == 0) {
      ++snapshot_generation_;
    }
    transfer = OutgoingSnapshot{.index = snapshot->last_included_index, .generation = snapshot_generation_};
  }
  const auto offset     = transfer.pending_offset;
  auto       chunk      = log_.read_snapshot_chunk(offset, kAppendBytes);
  const auto end        = offset + chunk.size();
  const bool done       = end == snapshot->data_size;
  transfer.sent_through = std::max(transfer.sent_through, end);
  transfer.final_sent   = done;
  send_to(to,
          InstallSnapshotRequest{
            .term                = current_term_,
            .leader_id           = bootstrap_.id,
            .last_included_index = snapshot->last_included_index,
            .last_included_term  = snapshot->last_included_term,
            .configuration       = snapshot->configuration,
            .offset              = offset,
            .data                = std::move(chunk),
            .done                = done,
            .transfer_generation = transfer.generation,
          });
}

auto Node::handle(const InstallSnapshotRequest& request) -> InstallSnapshotResponse {
  InstallSnapshotResponse response{
    .term                = current_term_,
    .follower_id         = bootstrap_.id,
    .transfer_generation = request.transfer_generation,
    .request_offset      = request.offset,
  };
  if (request.term == 0 || request.term < current_term_ || request.leader_id == 0 ||
      request.last_included_index == 0) {
    return response;
  }
  if (!RaftLog::valid_position(request.last_included_index, request.last_included_term, request.term) ||
      request.configuration.empty() || !valid_peer_addresses(request.configuration)) {
    incoming_snapshot_.reject(request);
    return response;
  }
  if (request.term > current_term_) {
    advance_term(request.term);
    response.term = current_term_;
  }
  become_follower(request.leader_id);

  if (const auto covered = log_.snapshot_covered_through(request.last_included_index)) {
    response.success     = true;
    response.done        = true;
    response.match_index = *covered;
    return response;
  }
  auto received = incoming_snapshot_.receive(request, RaftLog::kMaxSnapshotBytes);
  if (const auto* progress = std::get_if<SnapshotReception::Progress>(&received)) {
    response.success     = progress->success;
    response.next_offset = progress->next_offset;
    return response;
  }
  const auto& snapshot = std::get<Snapshot>(received);
  if (!log_.install_snapshot(snapshot)) {
    return response;
  }
  rebuild_configuration();
  response.success     = true;
  response.done        = true;
  response.match_index = snapshot.last_included_index;
  return response;
}

void Node::SnapshotReception::reject(const InstallSnapshotRequest& request) {
  if (transfer_ && request.term == transfer_->term && request.leader_id == transfer_->leader_id &&
      request.transfer_generation == transfer_->generation) {
    reset();
  }
}

auto Node::SnapshotReception::prepare(const InstallSnapshotRequest& request) -> bool {
  if (transfer_) {
    const auto& transfer    = *transfer_;
    const auto& snapshot    = transfer.snapshot;
    const bool  same_sender = transfer.term == request.term && transfer.leader_id == request.leader_id;
    if (same_sender && transfer.generation == request.transfer_generation &&
        snapshot.last_included_index == request.last_included_index &&
        snapshot.last_included_term == request.last_included_term &&
        snapshot.configuration == request.configuration) {
      return true;
    }
    const bool newer = request.term > transfer.term ||
                       (same_sender && (request.last_included_index > snapshot.last_included_index ||
                                        (request.last_included_index == snapshot.last_included_index &&
                                         request.transfer_generation > transfer.generation)));
    if (!newer || request.offset != 0) {
      if (request.transfer_generation != 0 && request.transfer_generation == transfer.generation) {
        reset();
      }
      return false;
    }
  } else if (request.offset != 0) {
    return false;
  }

  reset();
  transfer_.emplace(Transfer{
    .term       = request.term,
    .leader_id  = request.leader_id,
    .generation = request.transfer_generation,
    .snapshot =
      Snapshot{
               .last_included_index = request.last_included_index,
               .last_included_term  = request.last_included_term,
               .configuration       = request.configuration,
               },
  });
  return true;
}

auto Node::SnapshotReception::receive(const InstallSnapshotRequest& request, std::size_t byte_limit)
  -> std::variant<Progress, Snapshot> {
  if (!prepare(request)) {
    return Progress{};
  }
  auto&      data            = transfer_->snapshot.data;
  const auto expected_offset = data.size();
  if (request.offset != expected_offset) {
    const bool overlap = request.offset < expected_offset;
    const bool duplicate =
      overlap && request.data.size() <= expected_offset - request.offset &&
      std::ranges::equal(request.data, std::span{data}.subspan(request.offset, request.data.size()));
    if (overlap && !duplicate) {
      reset();
      return Progress{};
    }
    return Progress{.success = duplicate, .next_offset = expected_offset};
  }

  const auto limit = std::min(byte_limit, data.max_size());
  if (expected_offset > limit || request.data.size() > limit - expected_offset) {
    reset();
    return Progress{};
  }
  data.insert(data.end(), request.data.begin(), request.data.end());
  if (!request.done) {
    return Progress{.success = true, .next_offset = data.size()};
  }

  auto snapshot = std::move(transfer_->snapshot);
  reset();
  return snapshot;
}

}  // namespace tinyraftkv::raft
