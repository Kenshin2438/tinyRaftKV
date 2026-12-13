#include <rocksdb/db.h>
#include <rocksdb/iterator.h>
#include <rocksdb/slice.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tinyraftkv/binary_encoding.hpp>
#include <tinyraftkv/storage/raft_records.hpp>
#include <tinyraftkv/storage/raft_store.hpp>
#include <tinyraftkv/storage/rocksdb_io.hpp>
#include <utility>
#include <vector>

namespace tinyraftkv::storage {

using raft::BootstrapConfig;
using raft::HardState;
using raft::LogEntry;
using raft::LogIndex;
using raft::NodeId;
using raft::PeerAddresses;
using raft::Snapshot;
using raft::SnapshotMetadata;

namespace raft_records {
namespace {

using encoding::Cursor;
using encoding::kU64Bytes;

constexpr std::string_view kFormatKey    = "raft_format";
constexpr std::string_view kFormat       = "2";
constexpr std::string_view kBootstrapKey = "bootstrap";
constexpr std::string_view kHardStateKey = "hard_state";
constexpr std::string_view kSnapshotKey  = "snapshot";
constexpr char             kLogPrefix    = '\x02';
constexpr std::string_view kLogEnd       = "\x03";

auto read_u64(Cursor& cursor, const char* corruption) -> std::uint64_t {
  if (const auto value = cursor.take_u64()) {
    return *value;
  }
  throw std::runtime_error(corruption);
}

void append_peers(std::string& encoded, const PeerAddresses& peers) {
  if (!raft::valid_peer_addresses(peers)) {
    throw std::invalid_argument("invalid Raft peer configuration");
  }
  encoded += encoding::encode_u64(peers.size());
  for (const auto& [id, address] : peers) {
    encoded += encoding::encode_u64(id);
    encoded += encoding::encode_u64(address.size());
    encoded.append(address);
  }
}

auto read_peers(Cursor& cursor) -> PeerAddresses {
  constexpr auto corruption = "corrupt Raft peers";
  const auto     count      = read_u64(cursor, corruption);
  if (count > cursor.remaining().size() / (2 * kU64Bytes)) {
    throw std::runtime_error(corruption);
  }
  PeerAddresses peers;
  for (std::uint64_t index = 0; index < count; ++index) {
    const NodeId id      = read_u64(cursor, corruption);
    const auto   address = cursor.take(read_u64(cursor, corruption));
    if (id == 0 || !address || address->empty() || !peers.emplace(id, *address).second) {
      throw std::runtime_error(corruption);
    }
  }
  return peers;
}

auto encode_bootstrap(const BootstrapConfig& bootstrap) -> std::string {
  auto encoded = encoding::encode_u64(bootstrap.id);
  encoded.push_back(bootstrap.joining ? '\x01' : '\x00');
  append_peers(encoded, bootstrap.peers);
  return encoded;
}

auto log_key_index(std::string_view key) -> std::optional<LogIndex> {
  if (key.size() != 1 + kU64Bytes || key.front() != kLogPrefix) {
    return std::nullopt;
  }
  return Cursor{key.substr(1)}.take_u64();
}

auto encode_hard_state(const HardState& state) -> std::string {
  auto encoded  = encoding::encode_u64(state.term);
  encoded      += encoding::encode_u64(state.voted_for);
  return encoded;
}

auto decode_hard_state(std::string_view encoded) -> HardState {
  constexpr auto corruption = "corrupt Raft hard state";
  if (encoded.size() != 2 * kU64Bytes) {
    throw std::runtime_error(corruption);
  }
  Cursor cursor{encoded};
  return {.term = read_u64(cursor, corruption), .voted_for = read_u64(cursor, corruption)};
}

auto decode_entry(LogIndex index, std::string_view encoded) -> LogEntry {
  constexpr auto corruption = "corrupt RocksDB log entry";
  Cursor         cursor{encoded};
  LogEntry       entry{.index = index, .term = read_u64(cursor, corruption)};
  const auto     command = cursor.take(read_u64(cursor, corruption));
  if (!command) {
    throw std::runtime_error(corruption);
  }
  entry.configuration = read_peers(cursor);
  if (!cursor.remaining().empty()) {
    throw std::runtime_error(corruption);
  }
  entry.command = encoding::copy_bytes(*command);
  return entry;
}

auto encode_snapshot(const Snapshot& snapshot) -> std::string {
  auto encoded  = encoding::encode_u64(snapshot.last_included_index);
  encoded      += encoding::encode_u64(snapshot.last_included_term);
  append_peers(encoded, snapshot.configuration);
  if (snapshot.data.size() > encoded.max_size() - encoded.size()) {
    throw std::length_error("Raft snapshot payload is too large");
  }
  encoded.reserve(encoded.size() + snapshot.data.size());
  encoded.append(encoding::byte_view(snapshot.data));
  return encoded;
}

struct SnapshotRecordView {
  SnapshotMetadata metadata;
  std::string_view payload;
};

auto decode_snapshot_record(std::string_view encoded) -> SnapshotRecordView {
  constexpr auto   corruption = "corrupt Raft snapshot";
  Cursor           cursor{encoded};
  SnapshotMetadata metadata{
    .last_included_index = read_u64(cursor, corruption),
    .last_included_term  = read_u64(cursor, corruption),
  };
  metadata.configuration = read_peers(cursor);
  if (metadata.last_included_index == 0 || metadata.last_included_term == 0 || metadata.configuration.empty()) {
    throw std::runtime_error(corruption);
  }
  metadata.data_size = cursor.remaining().size();
  return {.metadata = std::move(metadata), .payload = cursor.remaining()};
}

}  // namespace

auto log_key(LogIndex index) -> std::string { return kLogPrefix + encoding::encode_u64(index); }

auto encode_entry(const LogEntry& entry) -> std::string {
  auto encoded  = encoding::encode_u64(entry.term);
  encoded      += encoding::encode_u64(entry.command.size());
  encoded.append(encoding::byte_view(entry.command));
  append_peers(encoded, entry.configuration);
  return encoded;
}

}  // namespace raft_records

namespace {
namespace records = raft_records;
using rocksdb_io::require_ok;

void ensure_bootstrap(rocksdb::DB& db, const BootstrapConfig& bootstrap) {
  if (!bootstrap.peers.contains(bootstrap.id) || !raft::valid_peer_addresses(bootstrap.peers)) {
    throw std::invalid_argument("Raft bootstrap requires the local ID and valid peer addresses");
  }
  const auto requested = records::encode_bootstrap(bootstrap);
  if (const auto format = rocksdb_io::read(db, records::kFormatKey, "read Raft store format")) {
    if (*format != records::kFormat) {
      throw std::runtime_error(
        "unsupported Raft store format: cannot verify the original bootstrap configuration");
    }
    const auto stored = rocksdb_io::read(db, records::kBootstrapKey, "read Raft bootstrap configuration");
    if (!stored) {
      throw std::runtime_error("Raft store is missing its bootstrap configuration");
    }
    if (*stored != requested) {
      throw std::invalid_argument(
        "Raft bootstrap configuration differs from storage; reuse the original --id, --peers and --join");
    }
    return;
  }
  const std::unique_ptr<rocksdb::Iterator> iterator{db.NewIterator(rocksdb::ReadOptions{})};
  iterator->SeekToFirst();
  require_ok(iterator->status(), "check whether the Raft store is empty");
  if (iterator->Valid()) {
    throw std::runtime_error("non-empty Raft store has no format marker; use a fresh data directory");
  }
  rocksdb::WriteBatch batch;
  require_ok(batch.Put(records::kFormatKey, records::kFormat), "prepare Raft store format");
  require_ok(batch.Put(records::kBootstrapKey, requested), "prepare Raft bootstrap configuration");
  rocksdb_io::write(db, batch, "initialize Raft store");
}

auto last_log_index_before(rocksdb::DB& db, std::string_view upper_bound) -> LogIndex {
  const rocksdb::Slice upper_bound_slice{upper_bound};
  rocksdb::ReadOptions options;
  options.iterate_upper_bound = &upper_bound_slice;
  const std::unique_ptr<rocksdb::Iterator> iterator{db.NewIterator(options)};
  iterator->SeekForPrev(upper_bound_slice);
  require_ok(iterator->status(), "seek last Raft log entry");
  if (iterator->Valid()) {
    return records::log_key_index(iterator->key().ToStringView()).value_or(0);
  }
  return 0;
}

auto read_snapshot_record(rocksdb::DB& db, std::string_view operation) -> std::optional<rocksdb::PinnableSlice> {
  rocksdb::PinnableSlice encoded;
  const auto status = db.Get(rocksdb::ReadOptions{}, db.DefaultColumnFamily(), records::kSnapshotKey, &encoded);
  if (status.IsNotFound()) {
    return std::nullopt;
  }
  require_ok(status, operation);
  return encoded;
}

}  // namespace

RocksDBRaftStore::RocksDBRaftStore(const std::filesystem::path& path, BootstrapConfig bootstrap)
    : bootstrap_(std::move(bootstrap)), db_(rocksdb_io::open(path, "open RocksDB")) {
  ensure_bootstrap(*db_, bootstrap_);
  last_stored_log_index_ = last_log_index_before(*db_, records::kLogEnd);
  if (const auto encoded = read_snapshot_record(*db_, "read Raft snapshot metadata")) {
    cached_snapshot_ = records::decode_snapshot_record(encoded->ToStringView()).metadata;
  }
}

RocksDBRaftStore::~RocksDBRaftStore() = default;

auto RocksDBRaftStore::hard_state() const -> HardState {
  if (const auto encoded = rocksdb_io::read(*db_, records::kHardStateKey, "read Raft hard state")) {
    return records::decode_hard_state(*encoded);
  }
  return {};
}

void RocksDBRaftStore::save_hard_state(HardState state) {
  rocksdb_io::put(*db_, records::kHardStateKey, records::encode_hard_state(state), "persist Raft hard state");
}

auto RocksDBRaftStore::raft_state_bytes() const -> std::size_t {
  std::unique_ptr<rocksdb::Iterator> records_iterator{db_->NewIterator({})};
  std::size_t                        bytes = 0;
  for (records_iterator->SeekToFirst(); records_iterator->Valid(); records_iterator->Next()) {
    if (records_iterator->key().ToStringView() != records::kSnapshotKey) {
      bytes += records_iterator->key().size() + records_iterator->value().size();
    }
  }
  rocksdb_io::require_ok(records_iterator->status(), "measure Raft state");
  return bytes;
}

auto RocksDBRaftStore::last_log_index() const -> LogIndex {
  return std::max(last_stored_log_index_,
                  cached_snapshot_.has_value() ? cached_snapshot_->last_included_index : 0);
}

auto RocksDBRaftStore::entry_at(LogIndex index) const -> std::optional<LogEntry> {
  const auto encoded = rocksdb_io::read(*db_, records::log_key(index), "read Raft log entry");
  if (!encoded) {
    if (cached_snapshot_ && cached_snapshot_->last_included_index == index) {
      return LogEntry{.index = index, .term = cached_snapshot_->last_included_term};
    }
    return std::nullopt;
  }
  return records::decode_entry(index, *encoded);
}

void RocksDBRaftStore::append(const LogEntry& entry) {
  if (entry.index == 0 || entry.term == 0) {
    throw std::invalid_argument("Raft log index and term must be positive");
  }
  if (!entry.command.empty() && !entry.configuration.empty()) {
    throw std::invalid_argument("Raft log entry cannot contain both a command and a configuration");
  }
  rocksdb_io::put(*db_, records::log_key(entry.index), records::encode_entry(entry), "append Raft log entry");
  last_stored_log_index_ = std::max(last_stored_log_index_, entry.index);
}

void RocksDBRaftStore::truncate_suffix(LogIndex from_index) {
  LogIndex retained_index = last_stored_log_index_;
  if (from_index <= last_stored_log_index_) {
    // 日志可能稀疏；先查找保留的末项，避免写入后因读取失败留下过期缓存。
    retained_index = from_index <= 1 ? 0 : last_log_index_before(*db_, records::log_key(from_index));
  }
  rocksdb_io::erase_range(*db_, records::log_key(from_index), records::kLogEnd, "truncate Raft log");
  last_stored_log_index_ = retained_index;
}

auto RocksDBRaftStore::snapshot() const -> std::optional<Snapshot> {
  const auto encoded = read_snapshot_record(*db_, "read Raft snapshot");
  if (!encoded) {
    return std::nullopt;
  }
  auto [metadata, payload] = records::decode_snapshot_record(encoded->ToStringView());
  return Snapshot{
    .last_included_index = metadata.last_included_index,
    .last_included_term  = metadata.last_included_term,
    .configuration       = std::move(metadata.configuration),
    .data                = encoding::copy_bytes(payload),
  };
}

auto RocksDBRaftStore::snapshot_metadata() const -> const std::optional<SnapshotMetadata>& {
  return cached_snapshot_;
}

auto RocksDBRaftStore::snapshot_chunk(std::uint64_t offset, std::size_t max_bytes) const
  -> std::vector<std::byte> {
  if (!cached_snapshot_ || offset > cached_snapshot_->data_size) {
    throw std::logic_error("snapshot chunk is outside the stored snapshot");
  }
  const auto encoded = read_snapshot_record(*db_, "read Raft snapshot chunk");
  if (!encoded) {
    throw std::runtime_error("read Raft snapshot chunk: cached snapshot is missing");
  }
  const auto [metadata, payload] = records::decode_snapshot_record(encoded->ToStringView());
  if (metadata != *cached_snapshot_) {
    throw std::runtime_error("Raft snapshot differs from cached metadata");
  }
  return encoding::copy_bytes(payload.substr(static_cast<std::size_t>(offset), max_bytes));
}

void RocksDBRaftStore::save_snapshot(const Snapshot& snapshot) {
  if (snapshot.last_included_index == 0 || snapshot.last_included_term == 0 || snapshot.configuration.empty()) {
    throw std::invalid_argument("Raft snapshot requires a log boundary and a voting configuration");
  }
  const auto                      record = records::encode_snapshot(snapshot);
  std::optional<SnapshotMetadata> next_snapshot{
    std::in_place,
    SnapshotMetadata{
                     .last_included_index = snapshot.last_included_index,
                     .last_included_term  = snapshot.last_included_term,
                     .configuration       = snapshot.configuration,
                     .data_size           = snapshot.data.size(),
                     }
  };
  // 写入后更新缓存不得抛异常。
  static_assert(noexcept(cached_snapshot_.swap(next_snapshot)));
  rocksdb_io::put(*db_, records::kSnapshotKey, record, "persist Raft snapshot");
  cached_snapshot_.swap(next_snapshot);
}

void RocksDBRaftStore::compact_prefix(LogIndex last_included_index) {
  if (last_included_index <= 1) {
    return;
  }
  rocksdb_io::erase_range(*db_, records::log_key(1), records::log_key(last_included_index), "compact Raft log");
  if (last_stored_log_index_ < last_included_index) {
    last_stored_log_index_ = 0;
  }
}

}  // namespace tinyraftkv::storage
