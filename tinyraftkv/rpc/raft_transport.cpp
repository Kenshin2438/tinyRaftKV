#include "raft_transport.hpp"

#include <grpcpp/create_channel.h>
#include <tinyraftkv/raft.grpc.pb.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <string>
#include <utility>

#include "raft_message_codec.hpp"

namespace tinyraftkv::rpc {
namespace {

using PeerStub             = proto::RaftBus::Stub;
constexpr auto kRpcTimeout = std::chrono::milliseconds{250};
constexpr auto kMaxCalls   = 1024UZ;

struct SharedState {
  std::atomic_size_t      active{0};
  std::mutex              mutex;
  std::condition_variable idle;
  RaftTransport::Receive  receive;
};

struct PeerCall {
  PeerCall(std::shared_ptr<SharedState> state, std::shared_ptr<PeerStub> stub)
      : state(std::move(state)), stub(std::move(stub)) {
    ++this->state->active;
  }

  ~PeerCall() {
    if (--state->active == 0) {
      std::scoped_lock lock{state->mutex};
      state->idle.notify_all();
    }
  }

  std::shared_ptr<SharedState> state;
  std::shared_ptr<PeerStub>    stub;
  grpc::ClientContext          context;
  proto::PeerRequest           request;
  proto::PeerResponse          response;
};

}  // namespace

struct RaftTransport::Impl {
  struct Peer {
    std::string               address;
    std::shared_ptr<PeerStub> stub;
  };

  explicit Impl(Receive receive) : state(std::make_shared<SharedState>()) { state->receive = std::move(receive); }

  std::map<raft::NodeId, Peer> peers;
  std::shared_ptr<SharedState> state;
};

RaftTransport::RaftTransport(Receive receive) : impl_(std::make_unique<Impl>(std::move(receive))) {}

RaftTransport::~RaftTransport() { shutdown(); }

void RaftTransport::shutdown() {
  std::unique_lock lock{impl_->state->mutex};
  impl_->state->receive = {};
  impl_->state->idle.wait(lock, [this] { return impl_->state->active == 0; });
}

void RaftTransport::send(raft::NodeId to, std::string_view address, const raft::PeerRequest& request) {
  if (address.empty() || impl_->state->active >= kMaxCalls) {
    return;
  }
  auto peer = impl_->peers.find(to);
  if (peer == impl_->peers.end() || peer->second.address != address) {
    auto stub =
      std::make_shared<PeerStub>(grpc::CreateChannel(std::string{address}, grpc::InsecureChannelCredentials()));
    peer = impl_->peers.insert_or_assign(to, Impl::Peer{.address = std::string{address}, .stub = std::move(stub)})
             .first;
  }
  auto call     = std::make_shared<PeerCall>(impl_->state, peer->second.stub);
  call->request = message_codec::encode(to, request);
  call->context.set_deadline(std::chrono::system_clock::now() + kRpcTimeout);
  call->stub->async()->Exchange(
    &call->context, &call->request, &call->response, [call](const grpc::Status& status) {
      if (!status.ok()) {
        return;
      }
      auto             response = message_codec::decode(call->request, call->response);
      std::scoped_lock lock{call->state->mutex};
      if (response && call->state->receive) {
        call->state->receive(std::move(*response));
      }
    });
}

}  // namespace tinyraftkv::rpc
