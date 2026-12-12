#include <grpcpp/server_builder.h>
#include <tinyraftkv/admin.grpc.pb.h>
#include <tinyraftkv/kv.grpc.pb.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <tests/support/test.hpp>
#include <tests/support/test_directory.hpp>
#include <thread>
#include <tinyraftkv/client/client.hpp>

namespace {

using namespace std::chrono_literals;
using namespace tinyraftkv;
using client::Client;
using grpc::ServerContext;
using grpc::Status;

using test::check;

enum class Outcome { kSuccess, kTimeout, kStall, kMissingStatus };

class FakeKv final : public kv::KV::Service {
 public:
  explicit FakeKv(Outcome outcome) : outcome_(outcome) {}

  auto Write(ServerContext*, const kv::Command* request, kv::WriteResponse* response) -> Status override {
    ++writes;
    std::scoped_lock lock{mutex};
    last_write = *request;
    if (outcome_ == Outcome::kMissingStatus) {
      return Status::OK;
    }
    response->mutable_status()->set_code(outcome_ == Outcome::kSuccess ? kv::STATUS_OK : kv::STATUS_TIMEOUT);
    return Status::OK;
  }

  auto Get(ServerContext* context, const kv::GetRequest*, kv::GetResponse* response) -> Status override {
    ++gets;
    if (outcome_ == Outcome::kStall) {
      while (!context->IsCancelled()) {
        std::this_thread::sleep_for(5ms);
      }
      return Status::CANCELLED;
    }
    response->mutable_status()->set_code(outcome_ == Outcome::kSuccess ? kv::STATUS_OK : kv::STATUS_TIMEOUT);
    response->set_found(true);
    response->set_value("value");
    return Status::OK;
  }

  std::atomic_size_t writes{0};
  std::atomic_size_t gets{0};
  std::mutex         mutex;
  kv::Command        last_write;

 private:
  Outcome outcome_;
};

class FakeAdmin final : public proto::Admin::Service {
 public:
  auto AddNode(ServerContext*, const proto::MembershipRequest*, proto::MembershipResponse*)
    -> grpc::Status override {
    ++additions;
    return grpc::Status::OK;
  }

  auto RemoveNode(ServerContext*, const proto::MembershipRequest*, proto::MembershipResponse* response)
    -> grpc::Status override {
    ++removals;
    auto& status = *response->mutable_status();
    status.set_code(kv::STATUS_TIMEOUT);
    status.set_message("membership change timed out; result may be unknown");
    return grpc::Status::OK;
  }

  std::atomic_size_t additions{0};
  std::atomic_size_t removals{0};
};

struct FakeServer {
  explicit FakeServer(Outcome outcome) : service(outcome) {
    int                 port = 0;
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    builder.RegisterService(&admin);
    server = builder.BuildAndStart();
    check(server && port != 0, "failed to start fake KV server");
    address = "127.0.0.1:" + std::to_string(port);
  }

  ~FakeServer() { server->Shutdown(); }

  FakeKv                        service;
  FakeAdmin                     admin;
  std::unique_ptr<grpc::Server> server;
  std::string                   address;
};

void missing_status() {
  FakeServer missing{Outcome::kMissingStatus};
  FakeServer healthy{Outcome::kSuccess};
  Client     writer{{missing.address}};
  check(!writer.put("key", "value"), "write succeeded without a response status");
  Client admin{
    {missing.address, healthy.address}
  };
  const auto added = admin.add_node(4, "four");
  check(!added && added.error().code == client::ClientErrorCode::kUnknownOutcome,
        "missing membership status should leave the outcome unknown");
  check(missing.admin.additions == 1 && healthy.admin.additions == 0, "replayed a possibly committed addition");
}

void retry_timeout() {
  FakeServer isolated{Outcome::kTimeout};
  FakeServer healthy{Outcome::kSuccess};
  Client     writer{
    {isolated.address, healthy.address}
  };
  check(writer.put("key", "value").has_value(), "write failed after timeout");
  check(isolated.service.writes == 1 && healthy.service.writes == 1, "expected one write per endpoint");
  {
    std::scoped_lock lock{isolated.service.mutex, healthy.service.mutex};
    const auto&      first = isolated.service.last_write;
    check(!first.identity().client_id().empty() && first.identity().sequence() == 1,
          "write has no automatic identity");
    check(first.SerializeAsString() == healthy.service.last_write.SerializeAsString(),
          "retry changed the identity or payload");
  }
  Client reader{
    {isolated.address, healthy.address}
  };
  const auto read = reader.get("key");
  check(read && *read == "value", "read failed after timeout");
  check(isolated.service.gets == 1 && healthy.service.gets == 1, "expected one read per endpoint");
}

void ambiguous_removal() {
  FakeServer first{Outcome::kSuccess};
  FakeServer second{Outcome::kSuccess};
  Client     client{
    {first.address, second.address}
  };
  auto result = client.remove_node(4);
  check(!result && result.error().code == client::ClientErrorCode::kUnknownOutcome,
        "lost the unknown outcome of removal");
  check(result.error().message == "membership change timed out; result unknown", "unexpected timeout message");
  check(first.admin.removals == 1 && second.admin.removals == 0, "replayed a possibly committed removal");
}

void offline_endpoint_before_removal() {
  FakeServer                online{Outcome::kSuccess};
  const test::TestDirectory directory;
  Client                    client{
    {"unix:" + (directory.path / "offline.sock").string(), online.address}
  };
  const auto result = client.remove_node(4);
  check(!result && online.admin.removals == 1, "offline endpoint prevented delivery to a healthy endpoint");
}

void reserve_time_for_last_endpoint() {
  FakeServer first{Outcome::kStall};
  FakeServer second{Outcome::kStall};
  FakeServer third{Outcome::kSuccess};
  Client     client{
    {first.address, second.address, third.address}
  };
  const auto start  = std::chrono::steady_clock::now();
  const auto result = client.get("key");
  check(result && *result == "value", "two slow endpoints exhausted the healthy endpoint's budget");
  check(std::chrono::steady_clock::now() - start < 6s, "read exceeded the total deadline");
}

}  // namespace

int main() {
  return tinyraftkv::test::run([] {
    missing_status();
    retry_timeout();
    ambiguous_removal();
    offline_endpoint_before_removal();
    reserve_time_for_last_endpoint();
  });
}
