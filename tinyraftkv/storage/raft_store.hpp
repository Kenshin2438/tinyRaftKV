#pragma once

#include <filesystem>
#include <memory>
#include <tinyraftkv/raft/storage.hpp>

namespace rocksdb {
class DB;
}

namespace tinyraftkv::storage {

class RocksDBRaftStore : public raft::RaftStore {
 public:
  RocksDBRaftStore(const std::filesystem::path& path, raft::BootstrapConfig bootstrap);
  ~RocksDBRaftStore() override;

  RocksDBRaftStore(const RocksDBRaftStore&)                    = delete;
  auto operator=(const RocksDBRaftStore&) -> RocksDBRaftStore& = delete;

  [[nodiscard]] auto bootstrap() const -> const raft::BootstrapConfig& override { return bootstrap_; }
  [[nodiscard]] auto hard_state() const -> raft::HardState override;
  void               save_hard_state(raft::HardState state) override;
  [[nodiscard]] auto last_log_index() const -> raft::LogIndex override;
  [[nodiscard]] auto entry_at(raft::LogIndex index) const -> std::optional<raft::LogEntry> override;
  void               append(const raft::LogEntry& entry) override;
  void               truncate_suffix(raft::LogIndex from_index) override;
  [[nodiscard]] auto snapshot() const -> std::optional<raft::Snapshot> override;
  [[nodiscard]] auto snapshot_metadata() const -> const std::optional<raft::SnapshotMetadata>& override;
  [[nodiscard]] auto snapshot_chunk(std::uint64_t offset, std::size_t max_bytes) const
    -> std::vector<std::byte> override;
  void               save_snapshot(const raft::Snapshot& snapshot) override;
  void               compact_prefix(raft::LogIndex last_included_index) override;
  [[nodiscard]] auto raft_state_bytes() const -> std::size_t;

 private:
  const raft::BootstrapConfig  bootstrap_;
  std::unique_ptr<rocksdb::DB> db_;
  // 快照可能先于后缀截断写入，故须单独记录日志末项。
  raft::LogIndex                        last_stored_log_index_{0};
  std::optional<raft::SnapshotMetadata> cached_snapshot_;
};

}  // namespace tinyraftkv::storage
