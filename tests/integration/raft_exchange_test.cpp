#include <grpcpp/server_builder.h>
#include <tinyraftkv/raft.grpc.pb.h>

#include <atomic>
#include <chrono>
#include <future>
#include <tests/support/test.hpp>
#include <tinyraftkv/rpc/raft_transport.hpp>

namespace {

using namespace tinyraftkv;
using namespace std::chrono_literals;

class Peer final : public proto::RaftBus::Service {
 public:
  auto Exchange(grpc::ServerContext*, const proto::PeerRequest* request, proto::PeerResponse* response)
    -> grpc::Status override {
    auto* append = response->mutable_append();
    append->set_follower_id(request->recipient_id());
    append->set_term(request->append().term());
    append->set_success(true);
    append->set_match_index(request->append().prev_log_index());
    append->set_read_id(request->append().read_id());
    switch (request->append().read_id()) {
      case 1:
        append->set_match_index(100);
        break;
      case 2:
        append->set_read_id(1);
        break;
      case 3:
        response->mutable_vote()->set_voter_id(request->recipient_id());
        break;
      case 4:
        append->set_follower_id(request->recipient_id() + 1);
        break;
      case 6:
        append->set_success(false);
        append->set_match_index(0);
        append->set_rejected_prev_log_index(request->append().prev_log_index());
        append->set_conflict_index(request->append().prev_log_index() + 1);
        break;
      case 7:
        append->set_conflict_term(1);
        append->set_conflict_index(1);
        break;
    }
    return grpc::Status::OK;
  }
};

void validate_replies() {
  Peer                peer;
  int                 port = 0;
  grpc::ServerBuilder builder;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&peer);
  auto server = builder.BuildAndStart();
  test::check(server && port != 0, "could not start peer");
  const auto         address = "127.0.0.1:" + std::to_string(port);
  std::promise<void> valid;
  std::promise<void> invalid;
  auto               accepted = valid.get_future();
  auto               rejected = invalid.get_future();
  std::atomic_bool   unexpected{false};
  rpc::RaftTransport transport{[&](raft::PeerResponse response) {
    const auto* append = std::get_if<raft::AppendEntriesResponse>(&response);
    if (append && append->read_id == 5) {
      valid.set_value();
    } else if (!unexpected.exchange(true)) {
      invalid.set_value();
    }
  }};
  for (raft::ReadId id = 1; id <= 7; ++id) {
    transport.send(2,
                   address,
                   raft::AppendEntriesRequest{
                     .term           = 2,
                     .leader_id      = 1,
                     .prev_log_index = 3,
                     .prev_log_term  = 2,
                     .read_id        = id,
                   });
  }
  test::check(accepted.wait_for(1s) == std::future_status::ready, "matching reply was lost");
  test::check(rejected.wait_for(300ms) != std::future_status::ready, "a mismatched reply reached Raft");
}

}  // namespace

int main() { return tinyraftkv::test::run(validate_replies); }
