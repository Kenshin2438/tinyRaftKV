#include <rocksdb/db.h>

#include <filesystem>
#include <print>
#include <random>
#include <tests/support/test.hpp>
#include <tests/support/test_directory.hpp>
#include <tinyraftkv/raft/replicated_log.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_records.hpp>
#include <tinyraftkv/storage/raft_store.hpp>
#include <tinyraftkv/storage/rocksdb_io.hpp>

#include "measurements.hpp"
#include "storage_workload.hpp"

namespace {

using namespace tinyraftkv;
using storage::rocksdb_io::require_ok;
using test::check;
using Path = std::filesystem::path;

const raft::BootstrapConfig kConfig{1, {{1, "local"}}};
constexpr auto              kKeys = 1000UZ;

// 只测压缩：批量装载生产格式的日志，状态机保留每个键的最后一次覆盖写。
void prepare(const Path& path, std::size_t count) {
  {
    storage::RocksDBRaftStore store(path / "raft", kConfig);
    store.save_hard_state({.term = 1, .voted_for = 1});
  }
  auto                           db = storage::rocksdb_io::open(path / "raft", "open benchmark log");
  storage::RocksDBKvStateMachine latest(path / "latest");
  std::mt19937_64                random(824);
  rocksdb::WriteBatch            batch;
  for (std::size_t i = 1; i <= count; ++i) {
    const raft::LogEntry entry{.index = i, .term = 1, .command = test::random_put(random, i % kKeys, 256)};
    require_ok(batch.Put(storage::raft_records::log_key(i), storage::raft_records::encode_entry(entry)),
               "stage benchmark log");
    if (i % kKeys == 0) {
      storage::rocksdb_io::write(*db, batch, "load benchmark log");
      batch.Clear();
    }
    if (i > count - kKeys) {
      check(latest.apply(i + kKeys - count, entry.command) == kv::WriteResult::kOk, "failed to prepare state");
    }
  }
  storage::RocksDBKvStateMachine state(path / "kv");
  state.install_snapshot(count, latest.snapshot());
}

void reclaim(const Path& path) {
  auto db = storage::rocksdb_io::open(path, "open benchmark log for compaction");
  require_ok(db->Flush(rocksdb::FlushOptions{}), "flush benchmark log");
  rocksdb::CompactRangeOptions options;
  options.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kForce;
  require_ok(db->CompactRange(options, nullptr, nullptr), "compact benchmark log");
}

struct Compaction {
  std::size_t state_before;
  std::size_t state_after;
  std::size_t snapshot_bytes;
  double      elapsed_ms;
};

auto compact(const Path& directory, std::size_t count) -> Compaction {
  storage::RocksDBRaftStore      store(directory / "raft", kConfig);
  storage::RocksDBKvStateMachine state(directory / "kv");
  raft::RaftLog                  log(store, state, count);
  log.recover();
  check(log.last_index() == count && log.applied_index() == count && store.entry_at(1), "invalid log");
  const auto state_before = store.raft_state_bytes();
  const auto start        = test::Clock::now();
  check(log.maybe_compact(kConfig.peers), "log compaction skipped");
  const auto elapsed_ms = test::elapsed_ms(start);
  const auto snapshot   = store.snapshot().value();
  check(snapshot.last_included_index == count && snapshot.data == state.snapshot(), "snapshot mismatch");
  check(!store.entry_at(count - 1) && store.entry_at(count), "wrong compaction boundary");
  return {state_before, store.raft_state_bytes(), snapshot.data.size(), elapsed_ms};
}

void measure(std::size_t count, int round) {
  test::TestDirectory directory;
  const auto          path = directory.path / "raft";
  prepare(directory.path, count);
  reclaim(path);
  const auto before           = test::directory_bytes(path);
  const auto result           = compact(directory.path, count);
  const auto after_compaction = test::directory_bytes(path);
  reclaim(path);
  const auto                after_reclaim = test::directory_bytes(path);
  storage::RocksDBRaftStore reopened(path, kConfig);
  check(reopened.last_log_index() == count &&
          reopened.snapshot_metadata().value().data_size == result.snapshot_bytes &&
          reopened.raft_state_bytes() == result.state_after,
        "reclamation changed live state");
  std::println(
    "entries={} round={} state_before={} state_after={} snapshot={} disk_before={} disk_after={} "
    "disk_after_reclaim={} compact_ms={:.3f}",
    count,
    round,
    result.state_before,
    result.state_after,
    result.snapshot_bytes,
    before,
    after_compaction,
    after_reclaim,
    result.elapsed_ms);
  std::fflush(stdout);
}

}  // namespace

int main() {
  return tinyraftkv::test::run([] {
    for (auto count : {10000UZ, 100000UZ, 1000000UZ}) {
      for (int round = 0; round <= 3; ++round) measure(count, round);
    }
  });
}
