#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <tinyraftkv/kv/write_command.hpp>
#include <utility>
#include <vector>

#include "node_types.hpp"

namespace tinyraftkv::raft {

class RaftStore;
class StateMachine;

class RaftLog {
 public:
  // 每个存储索引都必须留出可表示的下一个复制索引。
  static constexpr auto kMaxIndex         = std::numeric_limits<LogIndex>::max() - 1;
  static constexpr auto kMaxSnapshotBytes = 256UZ * 1024 * 1024;

  static constexpr auto valid_position(LogIndex index, Term entry_term, Term sender_term) -> bool {
    if (index == 0) {
      return entry_term == 0;
    }
    return index <= kMaxIndex && entry_term != 0 && entry_term <= sender_term;
  }

  RaftLog(RaftStore& storage, StateMachine& state_machine, LogIndex snapshot_interval = kDefaultSnapshotInterval)
      : storage_(storage), state_machine_(state_machine), snapshot_interval_(snapshot_interval) {}

  void               recover();
  [[nodiscard]] auto last_index() const -> LogIndex;
  [[nodiscard]] auto next_index() const -> LogIndex { return last_index() + 1; }
  [[nodiscard]] auto has_capacity() const -> bool { return last_index() < kMaxIndex; }
  [[nodiscard]] auto term_at(LogIndex index) const -> Term;
  [[nodiscard]] auto committed_index() const -> LogIndex { return committed_; }
  [[nodiscard]] auto applied_index() const -> LogIndex { return applied_; }
  [[nodiscard]] auto committed_term() const -> Term;

  using ConfigurationObserver = std::function<void(const LogEntry&)>;

  struct AppendRejection {
    LogIndex compacted_index{0};
    Term     conflict_term{0};
    LogIndex conflict_index{0};
  };

  [[nodiscard]] auto first_after_term(Term term) const -> LogIndex;

  // 配置须在截断后重建，再按新条目的追加顺序生效。
  [[nodiscard]] auto append_from_leader(LogIndex                     previous,
                                        Term                         previous_term,
                                        std::span<const LogEntry>    entries,
                                        const std::function<void()>& on_truncate,
                                        const ConfigurationObserver& on_configuration)
    -> std::expected<LogIndex, AppendRejection>;
  auto append_local(const LogEntry& entry, bool track_proposal) -> Proposal;
  auto poll_proposal(Proposal proposal) -> std::expected<std::optional<kv::WriteResult>, ProposeError>;
  void cancel_proposal(Proposal proposal);

  struct AppendBatch {
    LogIndex              previous;
    std::vector<LogEntry> entries;

    [[nodiscard]] auto last_index() const -> LogIndex {
      return entries.empty() ? previous : entries.back().index;
    }
  };

  [[nodiscard]] auto append_batch(LogIndex next, std::size_t byte_limit) const -> AppendBatch;
  void               commit_from_leader(LogIndex leader_commit, LogIndex matched);
  [[nodiscard]] auto maybe_commit(LogIndex quorum_index, Term term) -> bool;
  void               apply_committed();

  [[nodiscard]] auto snapshot_metadata() const -> const std::optional<SnapshotMetadata>&;
  [[nodiscard]] auto read_snapshot_chunk(std::uint64_t offset, std::size_t byte_limit) const
    -> std::vector<std::byte>;
  void visit_configurations(LogIndex after, LogIndex through, const ConfigurationObserver& observer) const;
  [[nodiscard]] auto maybe_compact(const PeerAddresses& initial_configuration) -> bool;
  [[nodiscard]] auto snapshot_covered_through(LogIndex incoming_index) const -> std::optional<LogIndex>;
  [[nodiscard]] auto install_snapshot(const Snapshot& snapshot) -> bool;

 private:
  RaftStore&     storage_;
  StateMachine&  state_machine_;
  const LogIndex snapshot_interval_;
  LogIndex       committed_{0};
  LogIndex       applied_{0};
  LogIndex       last_oversized_snapshot_index_{0};

  std::map<Proposal, std::optional<kv::WriteResult>> proposals_;
};

}  // namespace tinyraftkv::raft
