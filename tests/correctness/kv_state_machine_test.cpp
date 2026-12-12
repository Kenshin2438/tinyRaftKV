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
}

}  // namespace

int main() { return tinyraftkv::test::run(deduplicate); }
