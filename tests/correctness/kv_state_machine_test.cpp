#include <tinyraftkv/kv_command.pb.h>

#include <stdexcept>
#include <tests/support/test.hpp>
#include <tests/support/test_directory.hpp>
#include <tinyraftkv/kv/write_command.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>

namespace {

using namespace tinyraftkv;
using kv::Command;
using kv::WriteResult;
using storage::RocksDBKvStateMachine;

using test::check;

auto apply(RocksDBKvStateMachine& state_machine, const Command& command, std::uint64_t index) -> WriteResult {
  const auto encoded = kv::encode_write(command);
  if (!encoded) {
    throw std::runtime_error(encoded.error());
  }
  return state_machine.apply(index, *encoded);
}

void replay_append_limits() {
  const test::TestDirectory directory;
  RocksDBKvStateMachine     state{directory.path / "kv"};
  Command                   append;
  append.mutable_identity()->set_client_id("legacy");
  append.mutable_identity()->set_sequence(1);
  append.mutable_append()->set_key("k");
  append.mutable_append()->set_value("ab");
  auto replay = [&](std::uint64_t index) {
    const auto encoded = append.SerializeAsString();
    return state.apply(index, std::as_bytes(std::span{encoded}));
  };
  check(replay(1) == WriteResult::kOk, "legacy append was not applied");
  check(apply(state, append, 2) == WriteResult::kOk && state.get("k") == "ab", "retry changed legacy identity");
  append.mutable_append()->set_max_value_bytes(4);
  const auto encoded = kv::encode_write(append).value();
  check(kv::decode_write(encoded).append().max_value_bytes() == kv::kMaxValueBytes, "accepted a client limit");
  append.mutable_identity()->set_sequence(2);
  check(replay(3) == WriteResult::kOk && state.get("k") == "abab", "append at exact limit failed");
  append.mutable_identity()->set_sequence(3);
  check(replay(4) == WriteResult::kValueTooLarge && state.get("k") == "abab", "replay ignored logged limit");
  Command erase;
  erase.mutable_delete_()->set_key("k");
  check(apply(state, erase, 5) == WriteResult::kOk, "delete failed");
  RocksDBKvStateMachine restored{directory.path / "restored"};
  restored.install_snapshot(5, state.snapshot());
  check(apply(restored, append, 6) == WriteResult::kValueTooLarge && !restored.get("k"),
        "retry changed a rejected append after snapshot restore");
}

void deduplicate() {
  const test::TestDirectory directory;
  RocksDBKvStateMachine     state_machine{directory.path / "kv"};
  Command                   put;
  put.mutable_identity()->set_client_id("session");
  put.mutable_identity()->set_sequence(2);
  put.mutable_put()->set_key("key");
  put.mutable_put()->set_value("value");
  check(apply(state_machine, put, 1) == WriteResult::kOk, "initial put failed");
  check(state_machine.get("key") == "value", "initial put was not applied");

  Command erase;
  erase.mutable_delete_()->set_key("key");
  check(apply(state_machine, erase, 2) == WriteResult::kOk, "delete failed");
  check(!state_machine.get("key"), "deleted key remains visible");

  auto* operation = put.mutable_put();
  operation->GetReflection()->MutableUnknownFields(operation)->AddVarint(99, 42);
  put.GetReflection()->MutableUnknownFields(&put)->AddVarint(100, 43);
  check(apply(state_machine, put, 3) == WriteResult::kOk, "unknown fields changed the write identity");
  check(!state_machine.get("key"), "duplicate write resurrected deleted data");
  check(state_machine.applied_index() == 3, "duplicate write did not advance the applied index");

  RocksDBKvStateMachine restored{directory.path / "restored"};
  restored.install_snapshot(3, state_machine.snapshot());
  put.mutable_put()->set_value("conflict");
  check(apply(restored, put, 4) == WriteResult::kConflict, "conflicting identity was accepted");
  put.mutable_identity()->set_sequence(1);
  check(apply(restored, put, 5) == WriteResult::kStale, "stale write was accepted");
  check(!restored.get("key") && restored.applied_index() == 5, "rejected writes changed data or lost progress");
  Command append;
  append.mutable_append()->set_key("key");
  append.mutable_append()->set_value("a");
  append.mutable_identity()->set_client_id("session");
  append.mutable_identity()->set_sequence(3);
  check(apply(restored, append, 6) == WriteResult::kOk, "append to absent key failed");
  append.mutable_append()->set_value("b");
  append.mutable_identity()->set_sequence(4);
  check(apply(restored, append, 7) == WriteResult::kOk, "second append failed");
  state_machine.install_snapshot(7, restored.snapshot());
  check(apply(state_machine, append, 8) == WriteResult::kOk && state_machine.get("key") == "ab",
        "snapshot lost append deduplication");
  append.mutable_append()->set_value("c");
  check(apply(state_machine, append, 9) == WriteResult::kConflict && state_machine.get("key") == "ab",
        "conflicting append changed value");
  Command overwrite;
  *overwrite.mutable_identity() = append.identity();
  overwrite.mutable_put()->set_key("key");
  overwrite.mutable_put()->set_value("b");
  check(apply(state_machine, overwrite, 10) == WriteResult::kConflict && state_machine.get("key") == "ab",
        "put and append shared the same operation identity");
}

}  // namespace

int main() {
  return tinyraftkv::test::run([] {
    deduplicate();
    replay_append_limits();
  });
}
