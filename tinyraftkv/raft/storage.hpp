#pragma once

#include <cstddef>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tinyraftkv/kv/write_command.hpp>
#include <vector>

#include "node_types.hpp"

namespace tinyraftkv::raft {

class RaftStore {
 public:
  virtual ~RaftStore()                                                             = default;
  virtual auto bootstrap() const -> const BootstrapConfig&                         = 0;
  virtual auto hard_state() const -> HardState                                     = 0;
  virtual void save_hard_state(HardState state)                                    = 0;
  virtual auto last_log_index() const -> LogIndex                                  = 0;
  virtual auto entry_at(LogIndex index) const -> std::optional<LogEntry>           = 0;
  virtual void append(const LogEntry& entry)                                       = 0;
  virtual void truncate_suffix(LogIndex from_index)                                = 0;
  virtual auto snapshot() const -> std::optional<Snapshot>                         = 0;
  virtual auto snapshot_metadata() const -> const std::optional<SnapshotMetadata>& = 0;
  virtual auto snapshot_chunk(std::uint64_t offset, std::size_t max_bytes) const -> std::vector<std::byte> = 0;
  virtual void save_snapshot(const Snapshot& snapshot)                                                     = 0;
  virtual void compact_prefix(LogIndex last_included_index)                                                = 0;
};

class StateMachine {
 public:
  virtual ~StateMachine()                                                                   = default;
  virtual auto applied_index() const -> LogIndex                                            = 0;
  virtual auto apply(LogIndex index, std::span<const std::byte> command) -> kv::WriteResult = 0;
  virtual auto snapshot() const -> std::vector<std::byte>                                   = 0;
  virtual auto validate_snapshot(std::span<const std::byte> payload) const -> bool          = 0;
  virtual void install_snapshot(LogIndex index, std::span<const std::byte> payload)         = 0;
  virtual auto get(std::string_view key) const -> std::optional<std::string>                = 0;
};

}  // namespace tinyraftkv::raft
