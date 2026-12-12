#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "message.hpp"
#include "node_types.hpp"
#include "replicated_log.hpp"

namespace tinyraftkv::raft {

class Node {
 public:
  static constexpr auto kTickInterval = std::chrono::milliseconds{10};
  using Send = std::move_only_function<void(NodeId, std::string_view, const PeerRequest&)>;

  Node(RaftStore&    storage,
       Send          send,
       StateMachine& state_machine,
       LogIndex      snapshot_interval = kDefaultSnapshotInterval);

  Node(const Node&)                    = delete;
  auto operator=(const Node&) -> Node& = delete;

  void               tick();
  [[nodiscard]] auto receive(const PeerRequest& request) -> PeerResponse;
  void               receive(const PeerResponse& response);
  [[nodiscard]] auto propose(std::vector<std::byte> command) -> std::expected<Proposal, ProposeError>;
  [[nodiscard]] auto propose_remove_member(NodeId id) -> std::expected<Proposal, ProposeError>;
  // 返回 false 时重试并续租；本轮领导期间，租约到期也不释放端点绑定。
  [[nodiscard]] auto ensure_member(NodeId id, std::string_view address) -> std::expected<bool, ProposeError>;
  [[nodiscard]] auto begin_read() -> std::expected<ReadId, ProposeError>;
  // 只有多数派确认且本地应用到读索引后，才能读取状态机。
  [[nodiscard]] auto poll_read(ReadId id) -> std::expected<bool, ProposeError>;
  void               cancel_read(ReadId id);
  [[nodiscard]] auto poll_proposal(Proposal proposal)
    -> std::expected<std::optional<kv::WriteResult>, ProposeError>;
  void cancel_proposal(Proposal proposal);

  [[nodiscard]] auto leader_hint() const -> LeaderHint;
  [[nodiscard]] auto status() const -> NodeStatus;

 private:
  static constexpr auto kElectionTimeoutTicks = 20U;
  static constexpr auto kHeartbeatTicks       = std::chrono::milliseconds{100} / kTickInterval;
  static constexpr auto kAppendBytes          = 3UZ * 1024 * 1024;

  const BootstrapConfig& bootstrap_;
  const PeerAddresses    initial_configuration_;
  RaftStore&             storage_;
  Send                   send_;
  RaftLog                log_;

  void send_to(NodeId peer, const PeerRequest& request);
  auto peer_address(NodeId peer) const -> std::string_view;

  void start_election();
  void become_leader();
  void advance_term(Term term);
  void become_follower(NodeId leader = 0);
  void reset_election_timer();
  auto handle(const RequestVoteRequest& request) -> RequestVoteResponse;
  void handle(const RequestVoteResponse& response);

  Role             role_{Role::kFollower};
  Term             current_term_{0};
  NodeId           voted_for_{0};
  NodeId           leader_id_{0};
  std::uint64_t    ticks_since_role_change_{0};
  std::uint64_t    ticks_since_leader_contact_{kElectionTimeoutTicks};
  std::uint64_t    election_deadline_ticks_{0};
  std::set<NodeId> votes_granted_;

  struct ReplicationProgress {
    // matched 是已确认的前缀末尾，next 仅是发送或探查的位置。
    LogIndex matched{0};
    LogIndex next{0};

    void               acknowledge(LogIndex index);
    [[nodiscard]] auto retry_after_rejection(const AppendEntriesResponse& response, const RaftLog& log) -> bool;
  };

  auto handle(const AppendEntriesRequest& request) -> AppendEntriesResponse;
  void handle(const AppendEntriesResponse& response);
  void handle_append_rejection(const AppendEntriesResponse& response);
  void broadcast_heartbeat();
  void broadcast_entries();
  // 走快照路径时返回 true，此时不携带读请求 ID。
  auto send_entries_to(NodeId to, ReadId read_id = 0) -> bool;
  void update_replication_progress(NodeId follower, LogIndex acknowledged);
  void clear_leadership_state();

  std::map<NodeId, ReplicationProgress> replication_progress_;

  class Membership {
   public:
    explicit Membership(NodeId local_id) : local_id_(local_id) {}

    auto voters() const -> const PeerAddresses& { return voters_; }
    auto contains(NodeId id) const -> bool { return voters_.contains(id); }
    auto has_quorum(std::size_t count) const -> bool { return count > voters_.size() / 2; }
    auto change_pending() const -> bool { return pending_.has_value(); }
    auto local_can_lead() const -> bool;

    enum class Admission { kNew, kCommitted, kPending, kAddressMismatch };
    auto classify(NodeId id, std::string_view address) const -> Admission;
    auto with(NodeId id, const std::string& address) const -> PeerAddresses;
    auto without(NodeId id) const -> std::optional<PeerAddresses>;
    void activate(const LogEntry& entry, LogIndex committed);
    void restore(const PeerAddresses& configuration);
    void commit_through(LogIndex committed);

   private:
    struct PendingChange {
      LogIndex      index;
      PeerAddresses previous_voters;
    };

    const NodeId                 local_id_;
    PeerAddresses                voters_;
    std::optional<PendingChange> pending_;
  };

  void apply_configuration(const LogEntry& entry);
  void rebuild_configuration();
  auto append_configuration(PeerAddresses configuration, bool track_proposal) -> Proposal;

  struct StagedLearner {
    NodeId        id;
    std::string   address;
    std::uint64_t lease_ticks;
    LogIndex      append_sent_through{0};
  };

  void tick_staged_learner();
  auto is_replication_peer(NodeId id) const -> bool;

  Membership                    membership_;
  std::optional<StagedLearner>  staged_learner_;
  std::set<NodeId>              term_replication_ids_;
  std::map<NodeId, std::string> term_learner_addresses_;

  auto append_leader_entry(const LogEntry& entry, bool track_proposal) -> Proposal;
  void advance_commit();
  void apply_committed_entries();

  void record_read_confirmation(const AppendEntriesResponse& response);

  ReadId                             next_read_id_{0};
  std::map<ReadId, std::set<NodeId>> pending_reads_;
  // 已锁定的读索引在退位或配置变更后仍可等待本地应用。
  std::map<ReadId, LogIndex> confirmed_reads_;

  class SnapshotReception {
   public:
    struct Progress {
      bool          success{false};
      std::uint64_t next_offset{0};
    };

    void reset() { transfer_.reset(); }
    void reject(const InstallSnapshotRequest& request);
    auto receive(const InstallSnapshotRequest& request, std::size_t byte_limit)
      -> std::variant<Progress, Snapshot>;

   private:
    struct Transfer {
      Term          term;
      NodeId        leader_id;
      std::uint64_t generation;
      Snapshot      snapshot;
    };

    auto prepare(const InstallSnapshotRequest& request) -> bool;

    std::optional<Transfer> transfer_;
  };

  auto handle(const InstallSnapshotRequest& request) -> InstallSnapshotResponse;

  SnapshotReception incoming_snapshot_;

  struct OutgoingSnapshot {
    LogIndex      index{0};
    std::uint64_t generation{0};
    std::uint64_t pending_offset{0};
    std::uint64_t sent_through{0};
    bool          final_sent{false};
  };

  void maybe_take_snapshot();
  void send_snapshot_to(NodeId to);
  void handle(const InstallSnapshotResponse& response);

  std::map<NodeId, OutgoingSnapshot> snapshot_transfers_;
  std::uint64_t                      snapshot_generation_{0};
};

}  // namespace tinyraftkv::raft
