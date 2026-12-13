#pragma once

#include <string>
#include <tinyraftkv/raft/log_types.hpp>

namespace tinyraftkv::storage::raft_records {

[[nodiscard]] auto log_key(raft::LogIndex index) -> std::string;
[[nodiscard]] auto encode_entry(const raft::LogEntry& entry) -> std::string;

}  // namespace tinyraftkv::storage::raft_records
