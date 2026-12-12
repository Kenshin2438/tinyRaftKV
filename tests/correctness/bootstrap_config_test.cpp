#include <rocksdb/db.h>

#include <filesystem>
#include <stdexcept>
#include <string_view>
#include <tests/support/test.hpp>
#include <tests/support/test_directory.hpp>
#include <tinyraftkv/storage/raft_store.hpp>

namespace {

using namespace tinyraftkv;
using raft::BootstrapConfig;
using storage::RocksDBRaftStore;

void expect_rejected(auto operation, std::string_view reason) {
  try {
    operation();
  } catch (const std::exception& error) {
    if (std::string_view{error.what()}.contains(reason)) {
      return;
    }
    throw;
  }
  throw std::runtime_error("expected rejection: " + std::string{reason});
}

void restart(const std::filesystem::path& path) {
  const BootstrapConfig original{
    .id    = 1,
    .peers = {{1, "127.0.0.1:21001"}, {2, "127.0.0.1:21002"}, {3, "127.0.0.1:21003"}},
  };
  {
    RocksDBRaftStore store{path, original};
    store.save_hard_state({.term = 3, .voted_for = 2});
  }
  auto changed = [&](const BootstrapConfig& config) {
    expect_rejected([&] { RocksDBRaftStore store{path, config}; }, "differs from storage");
  };
  changed({.id = 1, .peers = {{1, "127.0.0.1:21001"}}});
  changed({.id = 2, .peers = original.peers});
  changed({.id = 1, .peers = original.peers, .joining = true});
  auto moved        = original;
  moved.peers.at(2) = "127.0.0.1:21004";
  changed(moved);

  RocksDBRaftStore store{path, original};
  if (store.hard_state().voted_for != 2 || store.hard_state().term != 3) {
    throw std::runtime_error("failed restart changed the recorded vote");
  }
  const raft::PeerAddresses invalid{
    {0, "127.0.0.1:21000"}
  };
  expect_rejected([&] { store.append({.index = 1, .term = 3, .configuration = invalid}); }, "configuration");
  expect_rejected(
    [&] { store.save_snapshot({.last_included_index = 1, .last_included_term = 3, .configuration = invalid}); },
    "configuration");
  if (store.last_log_index() || store.snapshot_metadata()) {
    throw std::runtime_error("invalid configuration became durable");
  }
}

void legacy_store(const std::filesystem::path& path) {
  rocksdb::Options options;
  options.create_if_missing = true;
  std::unique_ptr<rocksdb::DB> db;
  if (!rocksdb::DB::Open(options, path.string(), &db).ok() || !db->Put({}, "raft_format", "1").ok()) {
    throw std::runtime_error("could not initialize a legacy store");
  }
  db.reset();
  expect_rejected(
    [&] {
      RocksDBRaftStore store{
        path, {.id = 1, .peers = {{1, "local"}}}
      };
    },
    "format");
  if (!rocksdb::DB::Open(options, path.string(), &db).ok()) {
    throw std::runtime_error("failed to reopen legacy store");
  }
  std::string value;
  if (!db->Get({}, "raft_format", &value).ok() || value != "1" ||
      !db->Get({}, "bootstrap", &value).IsNotFound()) {
    throw std::runtime_error("legacy store was re-bootstrapped from unverified flags");
  }
}

}  // namespace

int main() {
  return tinyraftkv::test::run([] {
    const tinyraftkv::test::TestDirectory directory;
    restart(directory.path / "raft");
    legacy_store(directory.path / "legacy");
  });
}
