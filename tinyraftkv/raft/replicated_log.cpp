#include "replicated_log.hpp"

#include <algorithm>
#include <numeric>
#include <stdexcept>
#include <utility>

#include "storage.hpp"

namespace tinyraftkv::raft {

void RaftLog::recover() {
  const auto& snapshot = snapshot_metadata();
  const auto  applied  = state_machine_.applied_index();
  if (last_index() > kMaxIndex || applied > kMaxIndex) {
    throw std::overflow_error("Raft log index exceeds Node capacity");
  }
  // 快照安装跨两个存储；先清除冲突后缀，再恢复状态机。
  if (snapshot) {
    const auto boundary = snapshot->last_included_index;
    if (term_at(boundary) != snapshot->last_included_term) {
      storage_.truncate_suffix(boundary);
    }
    if (applied < boundary) {
      const auto stored = storage_.snapshot();
      if (!stored || stored->last_included_index != boundary) {
        throw std::logic_error("recovery snapshot is unavailable");
      }
      state_machine_.install_snapshot(boundary, stored->data);
    }
    // 安装可能在状态机落盘后、旧前缀清理前中断。
    storage_.compact_prefix(boundary);
  }
  applied_ = state_machine_.applied_index();
  if (applied_ > last_index()) {
    throw std::logic_error("state machine is ahead of the Raft log");
  }
  committed_ = applied_;
}

auto RaftLog::last_index() const -> LogIndex { return storage_.last_log_index(); }

auto RaftLog::term_at(LogIndex index) const -> Term {
  if (index != 0) {
    if (const auto entry = storage_.entry_at(index)) {
      return entry->term;
    }
  }
  return 0;
}

auto RaftLog::committed_term() const -> Term { return term_at(committed_); }

auto RaftLog::first_after_term(Term term) const -> LogIndex {
  const auto& snapshot = snapshot_metadata();
  LogIndex    first    = snapshot ? snapshot->last_included_index : 1;
  auto        end      = next_index();
  while (first < end) {
    const auto middle = std::midpoint(first, end);
    if (term_at(middle) <= term) {
      first = middle + 1;
    } else {
      end = middle;
    }
  }
  return first;
}

auto RaftLog::append_from_leader(LogIndex                     previous,
                                 Term                         previous_term,
                                 std::span<const LogEntry>    entries,
                                 const std::function<void()>& on_truncate,
                                 const ConfigurationObserver& on_configuration)
  -> std::expected<LogIndex, AppendRejection> {
  const auto& snapshot  = snapshot_metadata();
  const auto  compacted = snapshot ? snapshot->last_included_index : 0;
  if (previous < compacted) {
    return std::unexpected(AppendRejection{.compacted_index = compacted});
  }
  if (previous != 0) {
    const auto entry = storage_.entry_at(previous);
    if (!entry) {
      return std::unexpected(AppendRejection{.conflict_index = next_index()});
    }
    if (entry->term != previous_term) {
      return std::unexpected(
        AppendRejection{.conflict_term = entry->term, .conflict_index = first_after_term(entry->term - 1)});
    }
  }
  if (entries.empty()) {
    return previous;
  }
  for (const auto& entry : entries) {
    const auto existing = storage_.entry_at(entry.index);
    if (existing && existing->term == entry.term) {
      continue;
    }
    if (entry.index <= committed_) {
      return std::unexpected(AppendRejection{});
    }
    if (existing) {
      storage_.truncate_suffix(entry.index);
      std::erase_if(proposals_, [&](const auto& tracked) {
        const auto& [proposal, result] = tracked;
        return proposal.index >= entry.index && !result;
      });
      on_truncate();
    }
    storage_.append(entry);
    if (!entry.configuration.empty()) {
      on_configuration(entry);
    }
  }
  return entries.back().index;
}

auto RaftLog::append_local(const LogEntry& entry, bool track_proposal) -> Proposal {
  storage_.append(entry);
  const Proposal proposal{.term = entry.term, .index = entry.index};
  if (track_proposal) {
    proposals_.try_emplace(proposal);
  }
  return proposal;
}

auto RaftLog::poll_proposal(Proposal proposal) -> std::expected<std::optional<kv::WriteResult>, ProposeError> {
  auto tracked = proposals_.find(proposal);
  if (tracked == proposals_.end()) {
    return std::unexpected(ProposeError::kNotLeader);
  }
  if (!tracked->second) {
    return std::nullopt;
  }
  return proposals_.extract(tracked).mapped();
}

void RaftLog::cancel_proposal(Proposal proposal) { proposals_.erase(proposal); }

auto RaftLog::append_batch(LogIndex next, std::size_t byte_limit) const -> AppendBatch {
  constexpr auto entry_overhead_bytes = 64UZ;
  const auto     last                 = last_index();
  AppendBatch    batch{.previous = next - 1};
  std::size_t    append_bytes = 0;
  for (LogIndex index = next; index <= last; ++index) {
    auto entry = storage_.entry_at(index);
    if (!entry) {
      break;
    }
    const auto entry_bytes = entry_overhead_bytes + entry->command.size();
    // 至少发送一项，否则超大的命令无法复制。
    if (!batch.entries.empty() && (append_bytes > byte_limit || entry_bytes > byte_limit - append_bytes)) {
      break;
    }
    batch.entries.push_back(std::move(*entry));
    append_bytes += entry_bytes;
  }
  return batch;
}

void RaftLog::commit_from_leader(LogIndex leader_commit, LogIndex matched) {
  committed_ = std::max(committed_, std::min(leader_commit, matched));
}

auto RaftLog::maybe_commit(LogIndex quorum_index, Term term) -> bool {
  // 旧任期的日志项不能单凭多数派复制而提交。
  if (quorum_index <= committed_ || term_at(quorum_index) != term) {
    return false;
  }
  committed_ = quorum_index;
  return true;
}

void RaftLog::apply_committed() {
  while (applied_ < committed_) {
    const auto entry = storage_.entry_at(applied_ + 1);
    if (!entry) {
      throw std::logic_error("committed Raft log entry is unavailable");
    }
    const auto result   = state_machine_.apply(entry->index, entry->command);
    applied_            = entry->index;
    const auto proposal = proposals_.find(Proposal{.term = entry->term, .index = entry->index});
    if (proposal != proposals_.end()) {
      proposal->second = result;
    }
  }
}

auto RaftLog::snapshot_metadata() const -> const std::optional<SnapshotMetadata>& {
  return storage_.snapshot_metadata();
}

auto RaftLog::read_snapshot_chunk(std::uint64_t offset, std::size_t byte_limit) const -> std::vector<std::byte> {
  return storage_.snapshot_chunk(offset, byte_limit);
}

void RaftLog::visit_configurations(LogIndex                     after,
                                   LogIndex                     through,
                                   const ConfigurationObserver& observer) const {
  for (LogIndex index = after + 1; index <= through; ++index) {
    if (const auto entry = storage_.entry_at(index); entry && !entry->configuration.empty()) {
      observer(*entry);
    }
  }
}

auto RaftLog::maybe_compact(const PeerAddresses& initial_configuration) -> bool {
  constexpr auto entry_threshold = 1000;
  const auto&    previous        = snapshot_metadata();
  const auto     compacted       = previous ? previous->last_included_index : 0;
  // 快照超限也计入生成间隔，直到更新的快照替代它。
  const auto retry_from = std::max(compacted, last_oversized_snapshot_index_);
  if (applied_ <= retry_from || applied_ - retry_from < entry_threshold) {
    return false;
  }
  // 当前成员配置可能还未提交；快照只记录已应用的配置。
  auto configuration = previous ? previous->configuration : initial_configuration;
  visit_configurations(
    compacted, applied_, [&configuration](const LogEntry& entry) { configuration = entry.configuration; });
  if (configuration.empty()) {
    return false;
  }
  auto payload = state_machine_.snapshot();
  // 被压缩的前缀仍须能通过快照传给落后的节点。
  if (payload.size() > kMaxSnapshotBytes) {
    last_oversized_snapshot_index_ = applied_;
    return false;
  }
  storage_.save_snapshot(Snapshot{
    .last_included_index = applied_,
    .last_included_term  = term_at(applied_),
    .configuration       = std::move(configuration),
    .data                = std::move(payload),
  });
  storage_.compact_prefix(applied_);
  return true;
}

auto RaftLog::snapshot_covered_through(LogIndex incoming_index) const -> std::optional<LogIndex> {
  if (const auto& current = snapshot_metadata(); current && current->last_included_index >= incoming_index) {
    return current->last_included_index;
  }
  return incoming_index <= applied_ ? std::optional{applied_} : std::nullopt;
}

auto RaftLog::install_snapshot(const Snapshot& snapshot) -> bool {
  if (!state_machine_.validate_snapshot(snapshot.data)) {
    return false;
  }
  const auto boundary = snapshot.last_included_index;
  // 先查本地任期，再持久化快照，以便重启时修复中断的安装。
  const bool retain_suffix = term_at(boundary) == snapshot.last_included_term;
  storage_.save_snapshot(snapshot);
  if (!retain_suffix) {
    storage_.truncate_suffix(boundary);
  }
  // 安装跳过此前缀的应用，无法得知确切结果。
  std::erase_if(proposals_, [&](const auto& tracked) {
    const auto& [proposal, result] = tracked;
    return !result && (!retain_suffix || proposal.index <= boundary);
  });
  state_machine_.install_snapshot(boundary, snapshot.data);
  storage_.compact_prefix(boundary);
  applied_   = boundary;
  committed_ = std::max(committed_, applied_);
  return true;
}

}  // namespace tinyraftkv::raft
