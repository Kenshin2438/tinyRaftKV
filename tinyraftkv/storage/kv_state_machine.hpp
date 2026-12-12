#pragma once

#include <filesystem>
#include <memory>
#include <tinyraftkv/raft/storage.hpp>

namespace rocksdb {
class DB;
}

namespace tinyraftkv::storage {

class RocksDBKvStateMachine : public raft::StateMachine {
 public:
  explicit RocksDBKvStateMachine(const std::filesystem::path& path);
  ~RocksDBKvStateMachine() override;

  RocksDBKvStateMachine(const RocksDBKvStateMachine&)                    = delete;
  auto operator=(const RocksDBKvStateMachine&) -> RocksDBKvStateMachine& = delete;

  [[nodiscard]] auto applied_index() const -> raft::LogIndex override;
  auto               apply(raft::LogIndex index, std::span<const std::byte> command) -> kv::WriteResult override;
  [[nodiscard]] auto snapshot() const -> std::vector<std::byte> override;
  [[nodiscard]] auto validate_snapshot(std::span<const std::byte> payload) const -> bool override;
  void               install_snapshot(raft::LogIndex index, std::span<const std::byte> payload) override;
  [[nodiscard]] auto get(std::string_view key) const -> std::optional<std::string> override;

 private:
  std::unique_ptr<rocksdb::DB> db_;
};

}  // namespace tinyraftkv::storage
