#pragma once

#include <rocksdb/db.h>
#include <rocksdb/write_batch.h>

#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace tinyraftkv::storage::rocksdb_io {

inline void require_ok(const rocksdb::Status& status, std::string_view operation) {
  if (!status.ok()) {
    throw std::runtime_error(std::string(operation) + ": " + status.ToString());
  }
}

inline auto open(const std::filesystem::path& path, std::string_view operation) -> std::unique_ptr<rocksdb::DB> {
  rocksdb::Options options;
  options.create_if_missing = true;
  std::unique_ptr<rocksdb::DB> db;
  require_ok(rocksdb::DB::Open(options, path.string(), &db), operation);
  return db;
}

// 只有键不存在才返回 nullopt；读取失败会抛异常。
inline auto read(rocksdb::DB& db, std::string_view key, std::string_view operation)
  -> std::optional<std::string> {
  std::string value;
  const auto  status = db.Get(rocksdb::ReadOptions{}, key, &value);
  if (status.IsNotFound()) {
    return std::nullopt;
  }
  require_ok(status, operation);
  return value;
}

inline auto synced_writes() -> rocksdb::WriteOptions {
  rocksdb::WriteOptions options;
  options.sync = true;
  return options;
}

inline void write(rocksdb::DB& db, rocksdb::WriteBatch& batch, std::string_view operation) {
  require_ok(db.Write(synced_writes(), &batch), operation);
}

inline void put(rocksdb::DB& db, std::string_view key, std::string_view value, std::string_view operation) {
  require_ok(db.Put(synced_writes(), key, value), operation);
}

inline void erase_range(rocksdb::DB&     db,
                        std::string_view begin,
                        std::string_view end,
                        std::string_view operation) {
  require_ok(db.DeleteRange(synced_writes(), begin, end), operation);
}

}  // namespace tinyraftkv::storage::rocksdb_io
