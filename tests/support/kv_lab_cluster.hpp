#pragma once

#include <grpcpp/create_channel.h>
#include <grpcpp/server_builder.h>
#include <tinyraftkv/kv.grpc.pb.h>
#include <tinyraftkv/raft.grpc.pb.h>

#include <atomic>
#include <filesystem>
#include <format>
#include <memory>
#include <mutex>
#include <semaphore>
#include <tinyraftkv/kv/write_command.hpp>
#include <tinyraftkv/rpc/grpc_server.hpp>
#include <tinyraftkv/runtime/node_runtime.hpp>
#include <tinyraftkv/storage/kv_state_machine.hpp>
#include <tinyraftkv/storage/raft_store.hpp>

#include "cluster.hpp"

namespace tinyraftkv::test {

using raft::NodeId;

struct RpcLoss {
  std::atomic_uint requests{}, replies{}, lost_requests{}, lost_replies{};

  auto drop_request() -> bool {
    if (requests++ % 17 != 0) return false;
    ++lost_requests;
    return true;
  }

  auto drop_reply() -> bool {
    if (replies++ % 19 != 0) return false;
    ++lost_replies;
    return true;
  }
};

class AppendInterruption {
 public:
  void arm() {
    std::scoped_lock lock(mutex_);
    armed_ = true;
    interrupted_.clear();
    retried_ = false;
  }

  auto forward(const kv::Command& request, kv::WriteResponse& response, auto invoke) -> grpc::Status {
    if (!request.has_append()) return invoke();
    const auto identity = request.identity().SerializeAsString();
    bool       retry_after_resume;
    {
      std::scoped_lock lock(mutex_);
      if (paused_ && identity == interrupted_) return {grpc::StatusCode::UNAVAILABLE, "restart pending"};
      retry_after_resume = !paused_ && identity == interrupted_;
    }
    auto result = invoke();
    if (!result.ok() || !response.has_status() || response.status().code() != kv::STATUS_OK) return result;
    std::scoped_lock lock(mutex_);
    if (armed_) {
      armed_       = false;
      paused_      = true;
      interrupted_ = identity;
      committed_.release();
      return {grpc::StatusCode::UNAVAILABLE, "lost committed append reply"};
    }
    if (identity == interrupted_) {
      if (!retry_after_resume) return {grpc::StatusCode::UNAVAILABLE, "stale append reply"};
      retried_ = true;
    }
    return result;
  }

  void interrupt(auto change_cluster) {
    check(committed_.try_acquire_for(std::chrono::seconds{12}), "no successful append to interrupt");
    change_cluster();
    std::scoped_lock lock(mutex_);
    paused_ = false;
  }

  void verify_retry() {
    std::scoped_lock lock(mutex_);
    check(retried_, "interrupted append did not succeed on retry");
  }

 private:
  std::mutex            mutex_;
  std::binary_semaphore committed_{0};
  std::string           interrupted_;
  bool                  armed_   = false;
  bool                  paused_  = false;
  bool                  retried_ = false;
};

struct Network {
  std::atomic_uint64_t partition{};
  std::atomic_bool     unreliable{};
  RpcLoss              peer_loss;
  RpcLoss              client_loss;
  std::atomic_uint     blocked{};
  AppendInterruption   append;

  bool disconnected(NodeId from, NodeId to) const {
    const auto side = partition.load();
    return ((side >> from) & 1) != ((side >> to) & 1);
  }
};

class Proxy final : public proto::RaftBus::Service, public kv::KV::Service {
 public:
  Proxy(Network& network, const std::string& listen, const std::string& target) : network_(network) {
    grpc::ChannelArguments options;
    options.SetMaxReceiveMessageSize(kv::kMaxGetResponseBytes);
    auto channel = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), options);
    raft_        = proto::RaftBus::NewStub(channel);
    kv_          = kv::KV::NewStub(channel);
    grpc::ServerBuilder builder;
    builder.AddListeningPort(listen, grpc::InsecureServerCredentials());
    builder.RegisterService(static_cast<proto::RaftBus::Service*>(this));
    builder.RegisterService(static_cast<kv::KV::Service*>(this));
    server_ = builder.BuildAndStart();
    check(server_ != nullptr, "proxy startup failed");
  }

  ~Proxy() override {
    server_->Shutdown();
    server_->Wait();
  }

  auto Exchange(grpc::ServerContext* context, const proto::PeerRequest* request, proto::PeerResponse* response)
    -> grpc::Status override {
    auto sender = request->vote().candidate_id();
    if (request->has_append()) sender = request->append().leader_id();
    if (request->has_snapshot()) sender = request->snapshot().leader_id();
    const auto blocked = [&] { return network_.disconnected(sender, request->recipient_id()); };
    if (blocked()) return partition_failure();
    auto result = forward(
      context, network_.peer_loss, [&](auto& call) { return raft_->Exchange(&call, *request, response); });
    if (blocked()) return partition_failure();
    if (result.ok() && request->has_snapshot() && response->has_snapshot() && response->snapshot().success() &&
        response->snapshot().done()) {
      ++snapshot_completion_replies;
    }
    return result;
  }

  auto Write(grpc::ServerContext* context, const kv::Command* request, kv::WriteResponse* response)
    -> grpc::Status override {
    return forward(context, network_.client_loss, [&](auto& call) {
      return network_.append.forward(*request, *response, [&] { return kv_->Write(&call, *request, response); });
    });
  }

  auto Get(grpc::ServerContext* context, const kv::GetRequest* request, kv::GetResponse* response)
    -> grpc::Status override {
    return forward(
      context, network_.client_loss, [&](auto& call) { return kv_->Get(&call, *request, response); });
  }

  std::atomic_uint snapshot_completion_replies{};

 private:
  auto partition_failure() -> grpc::Status {
    ++network_.blocked;
    return {grpc::StatusCode::UNAVAILABLE, "partition"};
  }

  auto forward(grpc::ServerContext* context, RpcLoss& loss, auto invoke) -> grpc::Status {
    if (network_.unreliable && loss.drop_request()) {
      return {grpc::StatusCode::UNAVAILABLE, "lost request"};
    }
    grpc::ClientContext call;
    call.set_deadline(context->deadline());
    auto result = invoke(call);
    if (result.ok() && network_.unreliable && loss.drop_reply()) {
      return {grpc::StatusCode::UNAVAILABLE, "lost reply"};
    }
    return result;
  }

  Network&                              network_;
  std::unique_ptr<proto::RaftBus::Stub> raft_;
  std::unique_ptr<kv::KV::Stub>         kv_;
  std::unique_ptr<grpc::Server>         server_;
};

struct KvLabCluster {
  TestDirectory                            directory;
  Network                                  network;
  raft::PeerAddresses                      peers;
  std::vector<std::string>                 endpoints;
  std::map<NodeId, std::unique_ptr<Proxy>> proxies;
  std::map<NodeId, ServerProcess>          servers;

  static auto direct(const std::filesystem::path& path, NodeId id) {
    return std::format("unix:{}/{}.sock", path.string(), id);
  }

  static void serve(char** argv, int argc) {
    const std::filesystem::path path     = argv[2];
    const auto                  id       = std::stoull(argv[3]);
    const auto                  interval = std::stoull(argv[4]);
    raft::PeerAddresses         peers;
    for (int i = 5; i < argc; ++i) peers.emplace(i - 4, argv[i]);
    storage::RocksDBRaftStore      store(path / (std::to_string(id) + "-raft"), {.id = id, .peers = peers});
    storage::RocksDBKvStateMachine state(path / (std::to_string(id) + "-kv"));
    runtime::NodeRuntime           runtime(store, state, interval);
    rpc::serve(id, direct(path, id), runtime);
  }

  KvLabCluster(const std::string& program, std::size_t count, bool snapshots, bool proxy) {
    for (NodeId id = 1; id <= count; ++id) {
      auto address = direct(directory.path, id);
      if (proxy) {
        auto listen = address + ".proxy";
        proxies.emplace(id, std::make_unique<Proxy>(network, listen, address));
        address = listen;
      }
      peers.emplace(id, address);
      endpoints.push_back(address);
    }
    for (NodeId id = 1; id <= count; ++id) {
      std::vector<std::string> args{
        program, "serve", directory.path.string(), std::to_string(id), snapshots ? "10" : "0"};
      args.insert(args.end(), endpoints.begin(), endpoints.end());
      servers.try_emplace(id, std::move(args));
    }
  }

  auto status(NodeId id) const { return client::Client({direct(directory.path, id)}).status(); }

  auto leader(std::uint64_t exclude = 0) const -> NodeId {
    NodeId leader = 0;
    eventually(
      [&] {
        for (const auto& [id, address] : peers) {
          if (exclude & (1ULL << id)) continue;
          auto state = status(id);
          if (state && state->role == raft::Role::kLeader && state->applied_index == state->last_log_index &&
              state->last_log_term == state->term && state->applied_index > 0) {
            leader = id;
            return true;
          }
        }
        return false;
      },
      "no ready KV leader");
    return leader;
  }

  void stop() {
    for (auto& [id, server] : servers) server.stop();
  }

  void restart() {
    stop();
    for (auto& [id, server] : servers) server.start();
  }

  void verify_storage(bool snapshots, std::optional<std::size_t> snapshot_budget = std::nullopt) {
    const auto index = require(status(leader())).applied_index;
    for (auto& [id, server] : servers) {
      eventually(
        [&] {
          auto state = status(id);
          return state && state->applied_index >= index;
        },
        "follower failed to catch up");
    }
    stop();
    std::optional<std::vector<std::byte>> reference;
    for (const auto& [id, address] : peers) {
      storage::RocksDBRaftStore      store(directory.path / (std::to_string(id) + "-raft"),
                                           {.id = id, .peers = peers});
      storage::RocksDBKvStateMachine state(directory.path / (std::to_string(id) + "-kv"));
      check(state.applied_index() >= index, "applied index regressed after restart");
      if (!reference) {
        reference = state.snapshot();
      } else {
        check(state.snapshot() == *reference, "replica KV or session data diverged");
      }
      const auto& metadata = store.snapshot_metadata();
      check(metadata.has_value() == snapshots, "unexpected snapshot state");
      if (snapshots) check(store.raft_state_bytes() <= 8000, "Raft state exceeds 8000 bytes");
      if (snapshot_budget) {
        check(metadata && metadata->data_size <= *snapshot_budget, "KV snapshot exceeds size budget");
      }
    }
  }
};

}  // namespace tinyraftkv::test
