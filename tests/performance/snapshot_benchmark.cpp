#include <grpcpp/create_channel.h>
#include <tinyraftkv/kv_command.pb.h>
#include <tinyraftkv/raft.grpc.pb.h>

#include <chrono>
#include <filesystem>
#include <print>
#include <random>
#include <tests/support/cluster.hpp>
#include <tinyraftkv/raft/replicated_log.hpp>
#include <tinyraftkv/rpc/raft_message_codec.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_store.hpp>

#include "measurements.hpp"
#include "storage_workload.hpp"

namespace {

using namespace tinyraftkv;
using test::check;
using test::Clock;
using Path = std::filesystem::path;

constexpr std::size_t       kMiB           = 1024 * 1024;
constexpr std::size_t       kSuffixEntries = 10;
const raft::BootstrapConfig kSource{1, {{1, "source"}}};

auto put(std::string key, std::string value) {
  kv::Command command;
  command.mutable_put()->set_key(std::move(key));
  command.mutable_put()->set_value(std::move(value));
  return kv::encode_write(command).value();
}

auto prepare(const Path& path, std::size_t size) -> raft::Snapshot {
  storage::RocksDBKvStateMachine state(path);
  std::mt19937_64                random(824);
  for (std::size_t i = 1; i <= size; ++i) {
    check(state.apply(i, test::random_put(random, i, kMiB)) == kv::WriteResult::kOk, "seed snapshot");
  }
  return {.last_included_index = size,
          .last_included_term  = 1,
          .configuration       = kSource.peers,
          .data                = state.snapshot()};
}

auto install(const Path& path, const raft::Snapshot& snapshot) -> double {
  std::filesystem::create_directories(path);
  storage::RocksDBRaftStore      store(path / "raft", kSource);
  storage::RocksDBKvStateMachine state(path / "kv");
  raft::RaftLog                  log(store, state);
  const auto                     start = Clock::now();
  check(log.install_snapshot(snapshot), "local snapshot install failed");
  const auto elapsed = test::elapsed_ms(start);
  check(state.snapshot() == snapshot.data, "local snapshot mismatch");
  return elapsed;
}

auto exchange(proto::RaftBus::Stub& peer, const raft::PeerRequest& message) -> raft::PeerResponse {
  const auto          request = rpc::message_codec::encode(2, message);
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
  proto::PeerResponse response;
  auto                status = peer.Exchange(&context, request, &response);
  check(status.ok(), status.error_message());
  return rpc::message_codec::decode(request, response).value();
}

auto make_suffix(raft::LogIndex boundary) -> raft::AppendEntriesRequest {
  raft::AppendEntriesRequest suffix{.term           = 1,
                                    .leader_id      = 1,
                                    .prev_log_index = boundary,
                                    .prev_log_term  = 1,
                                    .leader_commit  = boundary + kSuffixEntries};
  for (std::size_t i = 1; i <= kSuffixEntries; ++i) {
    suffix.entries.push_back({.index = boundary + i, .term = 1, .command = put("suffix", std::to_string(i))});
  }
  return suffix;
}

void transfer_snapshot(proto::RaftBus::Stub&            peer,
                       const storage::RocksDBRaftStore& source,
                       const raft::Snapshot&            snapshot) {
  const auto boundary = snapshot.last_included_index;
  for (std::size_t offset = 0; offset < snapshot.data.size();) {
    auto data = source.snapshot_chunk(offset, 3 * kMiB);
    check(!data.empty(), "empty snapshot chunk");
    const auto next  = offset + data.size();
    const bool done  = next == snapshot.data.size();
    const auto reply = std::get<raft::InstallSnapshotResponse>(
      exchange(peer,
               raft::InstallSnapshotRequest{.term                = 1,
                                            .leader_id           = 1,
                                            .last_included_index = boundary,
                                            .last_included_term  = 1,
                                            .configuration       = kSource.peers,
                                            .offset              = offset,
                                            .data                = std::move(data),
                                            .done                = done,
                                            .transfer_generation = 1}));
    check(
      reply.success && reply.done == done && (done ? reply.match_index == boundary : reply.next_offset == next),
      "snapshot transfer failed");
    offset = next;
  }
}

void verify_storage(const Path& directory, const std::string& endpoint, const raft::Snapshot& snapshot) {
  const auto                     path = directory / "learner";
  storage::RocksDBRaftStore      store(path / "raft", {2, {{2, endpoint}}, true});
  storage::RocksDBKvStateMachine state(path / "kv");
  check(store.snapshot().value().data == snapshot.data && state.get("suffix") == std::to_string(kSuffixEntries),
        "learner restart mismatch");
  storage::RocksDBKvStateMachine reference(directory / "local" / "kv");
  for (std::size_t i = 1; i <= snapshot.last_included_index; ++i) {
    const auto key      = std::to_string(i);
    const auto expected = reference.get(key);
    check(expected && state.get(key) == expected, "learner value mismatch");
  }
}

void measure(const std::string&               program,
             const storage::RocksDBRaftStore& source,
             const raft::Snapshot&            snapshot,
             int                              round) {
  test::TestDirectory directory;
  const auto          local_ms = install(directory.path / "local", snapshot);
  const auto          path     = directory.path / "learner";
  const auto          endpoint = "unix:" + (directory.path / "learner.sock").string();
  test::ServerProcess learner(
    {program, "--id", "2", "--peers", "2=" + endpoint, "--join", "--data-dir", path.string()});
  client::Client admin({endpoint});
  test::eventually([&] { return admin.status().has_value(); }, "learner did not start");
  auto channel = grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
  check(channel->WaitForConnected(std::chrono::system_clock::now() + std::chrono::seconds(2)),
        "learner unavailable");
  auto       peer     = proto::RaftBus::NewStub(channel);
  const auto boundary = snapshot.last_included_index;
  auto       suffix   = make_suffix(boundary);
  const auto before   = test::directory_bytes(path);
  const auto start    = Clock::now();
  transfer_snapshot(*peer, source, snapshot);
  const auto transfer_ms = test::elapsed_ms(start);
  const auto installed   = test::directory_bytes(path);
  const auto resume      = Clock::now();
  const auto response    = std::get<raft::AppendEntriesResponse>(exchange(*peer, std::move(suffix)));
  const auto catch_up_ms = transfer_ms + test::elapsed_ms(resume);
  const auto status      = test::require(admin.status());
  check(
    response.success && status.snapshot_index == boundary && status.applied_index == boundary + kSuffixEntries,
    "learner did not catch up");
  const auto after = test::directory_bytes(path);
  learner.stop();
  verify_storage(directory.path, endpoint, snapshot);
  std::println(
    "mib={} round={} payload={} local_ms={:.3f} transfer_ms={:.3f} mib_per_sec={:.2f} catch_up_ms={:.3f} "
    "before={} installed={} after={}",
    boundary,
    round,
    snapshot.data.size(),
    local_ms,
    transfer_ms,
    snapshot.data.size() * 1000.0 / kMiB / transfer_ms,
    catch_up_ms,
    before,
    installed,
    after);
  std::fflush(stdout);
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2, "server path required");
    for (auto size : {1, 10, 100}) {
      test::TestDirectory       directory;
      const auto                snapshot = prepare(directory.path / "kv", size);
      storage::RocksDBRaftStore source(directory.path / "raft", kSource);
      source.save_snapshot(snapshot);
      for (int round = 0; round <= 3; ++round) measure(argv[1], source, snapshot, round);
    }
  });
}
