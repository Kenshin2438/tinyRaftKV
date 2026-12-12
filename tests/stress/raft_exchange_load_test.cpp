#include <grpcpp/create_channel.h>
#include <tinyraftkv/admin.grpc.pb.h>
#include <tinyraftkv/raft.grpc.pb.h>

#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <tests/support/cluster.hpp>
#include <vector>

namespace {

using namespace std::chrono_literals;
using namespace tinyraftkv;
using test::check;

void exchange_under_load(const std::string& program) {
  test::Cluster cluster{program, 1};
  const auto    leader   = cluster.wait_for_leader();
  const auto    status   = test::require(cluster.status(leader));
  auto          channel  = grpc::CreateChannel(cluster.endpoint(leader), grpc::InsecureChannelCredentials());
  auto          admin    = proto::Admin::NewStub(channel);
  auto          raft_bus = proto::RaftBus::NewStub(channel);
  proto::MembershipRequest change;
  change.set_node_id(2);
  change.set_address(cluster.endpoint(2));
  std::atomic_size_t             rejected{0};
  std::atomic_size_t             waiting_for_reply{0};
  std::atomic_size_t             redirected{0};
  std::vector<std::future<void>> waiting;
  for (int i = 0; i < 80; ++i) {
    waiting.push_back(std::async(std::launch::async, [&] {
      grpc::ClientContext context;
      context.set_deadline(std::chrono::system_clock::now() + 3s);
      proto::MembershipResponse response;
      ++waiting_for_reply;
      const auto result = admin->AddNode(&context, change, &response);
      --waiting_for_reply;
      if (result.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED) {
        ++rejected;
      } else if (result.ok() && response.status().code() == kv::STATUS_NOT_LEADER &&
                 response.status().leader_id() == 2) {
        ++redirected;
      }
    }));
  }
  test::eventually([&] { return rejected.load() > 0; }, "load did not saturate the blocking request pool");

  proto::PeerRequest request;
  request.set_recipient_id(leader);
  request.mutable_append()->set_term(status.term + 1);
  request.mutable_append()->set_leader_id(2);
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + 500ms);
  proto::PeerResponse response;
  check(waiting_for_reply > 0, "admin load ended before the heartbeat");
  const auto heartbeat = raft_bus->Exchange(&context, request, &response);
  check(heartbeat.ok() && response.append().success(),
        "Raft heartbeat starved by waiting admin requests: " + heartbeat.error_message());
  for (auto& pending : waiting) {
    pending.get();
  }
  check(redirected > 0, "heartbeat did not interrupt any pending membership change");
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2, "server path required");
    exchange_under_load(argv[1]);
  });
}
