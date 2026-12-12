#include "kv_state_machine.hpp"

#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <rocksdb/write_batch.h>
#include <tinyraftkv/kv_command.pb.h>

#include <limits>
#include <stdexcept>
#include <tinyraftkv/binary_encoding.hpp>

#include "rocksdb_io.hpp"

namespace tinyraftkv::storage {
namespace {

using kv::WriteResult;
using rocksdb_io::require_ok;

// 用户键和会话键占相邻的字节区间，应用索引键不在其中。
constexpr std::string_view kDataBegin       = "\x04";
constexpr std::string_view kDataEnd         = "\x06";
constexpr std::string_view kAppliedIndexKey = "applied_index";
constexpr std::string_view kSnapshotMagic   = "TKV2";
constexpr char             kUserPrefix      = kDataBegin.front();
constexpr char             kSessionPrefix   = '\x05';

auto user_key(std::string_view key) -> std::string { return std::string(1, kUserPrefix).append(key); }

auto is_data_key(std::string_view key) -> bool {
  return !key.empty() && (key.front() == kUserPrefix || key.front() == kSessionPrefix);
}

// 去掉身份和未知字段后比较操作，避免把 protobuf 编码细节当作写入语义。
auto canonical_operation(kv::Command operation) -> std::string {
  operation.clear_identity();
  operation.DiscardUnknownFields();
  return operation.SerializeAsString();
}

auto valid_session(std::string_view record) -> bool {
  encoding::Cursor cursor{record};
  const auto       sequence  = cursor.take_u64();
  const auto       operation = cursor.remaining();
  kv::Command      command;
  return sequence && *sequence != 0 &&
         operation.size() <= static_cast<std::size_t>(std::numeric_limits<int>::max()) &&
         command.ParseFromArray(operation.data(), static_cast<int>(operation.size())) &&
         command.operation_case() != kv::Command::OPERATION_NOT_SET && canonical_operation(command) == operation;
}

auto stage_write(rocksdb::DB& db, rocksdb::WriteBatch& batch, const kv::Command& write) -> WriteResult {
  if (write.has_identity()) {
    const auto& identity  = write.identity();
    const auto  key       = kSessionPrefix + identity.client_id();
    const auto  operation = canonical_operation(write);
    if (const auto previous = rocksdb_io::read(db, key, "read KV session")) {
      encoding::Cursor cursor{*previous};
      const auto       sequence = cursor.take_u64();
      if (!sequence || cursor.remaining().empty()) {
        throw std::runtime_error("corrupt KV session");
      }
      if (*sequence > identity.sequence()) {
        return WriteResult::kStale;
      }
      if (*sequence == identity.sequence()) {
        return cursor.remaining() == operation ? WriteResult::kOk : WriteResult::kConflict;
      }
    }
    require_ok(batch.Put(key, encoding::encode_u64(identity.sequence()) + operation), "prepare KV session");
  }
  switch (write.operation_case()) {
    case kv::Command::kPut:
      require_ok(batch.Put(user_key(write.put().key()), write.put().value()), "prepare KV put");
      break;
    case kv::Command::kDelete:
      require_ok(batch.Delete(user_key(write.delete_().key())), "prepare KV delete");
      break;
    case kv::Command::OPERATION_NOT_SET:
      throw std::invalid_argument("KV command has no operation");
  }
  return WriteResult::kOk;
}

void stage_applied_index(rocksdb::WriteBatch& batch, raft::LogIndex index) {
  require_ok(batch.Put(kAppliedIndexKey, encoding::encode_u64(index)), "prepare KV applied index");
}

// 条目借用原载荷；整个载荷校验通过后才提交批次。
auto visit_snapshot_entries(std::span<const std::byte> bytes, auto visit) -> bool {
  const auto encoded = encoding::byte_view(bytes);
  if (!encoded.starts_with(kSnapshotMagic)) {
    return false;
  }
  encoding::Cursor                cursor{encoded.substr(kSnapshotMagic.size())};
  std::optional<std::string_view> previous_key;
  while (!cursor.remaining().empty()) {
    const auto key_size   = cursor.take_u64();
    const auto value_size = cursor.take_u64();
    if (!key_size || !value_size) {
      return false;
    }
    const auto key   = cursor.take(*key_size);
    const auto value = cursor.take(*value_size);
    if (!key || !value || !is_data_key(*key) || (previous_key && previous_key->compare(*key) >= 0)) {
      return false;
    }
    if (key->front() == kSessionPrefix && !valid_session(*value)) {
      return false;
    }
    visit(*key, *value);
    previous_key = key;
  }
  return true;
}

}  // namespace

RocksDBKvStateMachine::RocksDBKvStateMachine(const std::filesystem::path& path)
    : db_(rocksdb_io::open(path, "open KV RocksDB")) {}

RocksDBKvStateMachine::~RocksDBKvStateMachine() = default;

auto RocksDBKvStateMachine::applied_index() const -> raft::LogIndex {
  if (const auto value = rocksdb_io::read(*db_, kAppliedIndexKey, "read KV applied index")) {
    return encoding::decode_u64(*value);
  }
  return 0;
}

auto RocksDBKvStateMachine::apply(raft::LogIndex index, std::span<const std::byte> command) -> WriteResult {
  const auto current = applied_index();
  if (index <= current) {
    return WriteResult::kOk;
  }
  if (index != current + 1) {
    throw std::invalid_argument("KV log application is not contiguous");
  }
  rocksdb::WriteBatch batch;
  const auto result = command.empty() ? WriteResult::kOk : stage_write(*db_, batch, kv::decode_write(command));
  // 空操作和被抑制的写入也在同一原子批次推进索引。
  stage_applied_index(batch, index);
  rocksdb_io::write(*db_, batch, "apply KV command");
  return result;
}

auto RocksDBKvStateMachine::snapshot() const -> std::vector<std::byte> {
  const std::unique_ptr<rocksdb::Iterator> iterator{db_->NewIterator(rocksdb::ReadOptions{})};
  std::string                              encoded{kSnapshotMagic};
  for (iterator->Seek(kDataBegin); iterator->Valid(); iterator->Next()) {
    const auto key = iterator->key().ToStringView();
    if (!is_data_key(key)) {
      break;
    }
    const auto value  = iterator->value().ToStringView();
    encoded          += encoding::encode_u64(key.size());
    encoded          += encoding::encode_u64(value.size());
    encoded.append(key).append(value);
  }
  require_ok(iterator->status(), "create KV snapshot");
  return encoding::copy_bytes(encoded);
}

auto RocksDBKvStateMachine::validate_snapshot(std::span<const std::byte> payload) const -> bool {
  return visit_snapshot_entries(payload, [](std::string_view, std::string_view) {});
}

void RocksDBKvStateMachine::install_snapshot(raft::LogIndex index, std::span<const std::byte> payload) {
  rocksdb::WriteBatch batch;
  require_ok(batch.DeleteRange(kDataBegin, kDataEnd), "prepare KV snapshot replacement");
  const bool valid = visit_snapshot_entries(payload, [&](std::string_view key, std::string_view value) {
    require_ok(batch.Put(key, value), "prepare KV snapshot entry");
  });
  if (!valid) {
    throw std::invalid_argument("invalid KV snapshot payload");
  }
  stage_applied_index(batch, index);
  rocksdb_io::write(*db_, batch, "install KV snapshot");
}

auto RocksDBKvStateMachine::get(std::string_view key) const -> std::optional<std::string> {
  return rocksdb_io::read(*db_, user_key(key), "read KV value");
}

}  // namespace tinyraftkv::storage
