#include "grpc_server.hpp"

#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/resource_quota.h>
#include <grpcpp/server_builder.h>
#include <tinyraftkv/admin.grpc.pb.h>
#include <tinyraftkv/kv.grpc.pb.h>
#include <tinyraftkv/raft.grpc.pb.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <exception>
#include <format>
#include <print>
#include <stdexcept>
#include <tinyraftkv/kv/write_command.hpp>
#include <tinyraftkv/runtime/node_runtime.hpp>
#include <utility>

#include "raft_message_codec.hpp"

namespace tinyraftkv::rpc {
namespace {

using grpc::ServerContext;
using grpc::Status;
using grpc::StatusCode;
using runtime::Deadline;

using Clock                    = std::chrono::steady_clock;
constexpr auto kRequestTimeout = std::chrono::seconds{2};

auto request_deadline(const grpc::ServerContextBase& context) -> Deadline {
  const auto now      = std::chrono::system_clock::now();
  const auto deadline = std::clamp(context.deadline(), now, now + kRequestTimeout);
  return Clock::now() + std::chrono::duration_cast<Clock::duration>(deadline - now);
}

auto reply(kv::ResponseStatus& status, kv::StatusCode code, std::string message = {}) -> Status {
  status.set_code(code);
  status.set_message(std::move(message));
  return Status::OK;
}

auto not_leader(kv::ResponseStatus& status, const raft::LeaderHint& leader) -> Status {
  status.set_leader_id(leader.id);
  status.set_leader_address(leader.address);
  return reply(status, kv::STATUS_NOT_LEADER, "not leader");
}

auto run_rpc(const ServerContext& context, auto handle, kv::ResponseStatus* error_reply = nullptr) -> Status {
  try {
    return handle(request_deadline(context));
  } catch (const std::exception& error) {
    if (error_reply) {
      return reply(*error_reply, kv::STATUS_ERROR, error.what());
    }
    return {StatusCode::INTERNAL, error.what()};
  } catch (...) {
    return {StatusCode::INTERNAL, "unhandled server exception"};
  }
}

auto rpc_failure(const runtime::RequestError& error) -> Status {
  if (error.code == raft::ProposeError::kUnavailable) {
    return {StatusCode::UNAVAILABLE, "Raft node needs recovery"};
  }
  return {StatusCode::DEADLINE_EXCEEDED, "request deadline exceeded"};
}

auto kv_failure(kv::ResponseStatus& status, const runtime::RequestError& error) -> Status {
  if (error.code == raft::ProposeError::kUnavailable) {
    return rpc_failure(error);
  }
  if (error.code == raft::ProposeError::kNotLeader) {
    return not_leader(status, error.leader);
  }
  return reply(status, error.code == raft::ProposeError::kTimeout ? kv::STATUS_TIMEOUT : kv::STATUS_ERROR);
}

auto membership_reply(kv::ResponseStatus& status, const runtime::Result<void>& result) -> Status {
  if (result) {
    return reply(status, kv::STATUS_OK);
  }
  const auto& error = result.error();
  switch (error.code) {
    case raft::ProposeError::kNotLeader:
      return not_leader(status, error.leader);
    case raft::ProposeError::kTimeout:
      return reply(status, kv::STATUS_TIMEOUT, "membership change timed out; result may be unknown");
    case raft::ProposeError::kInvalidConfiguration:
      return reply(status, kv::STATUS_ERROR, "membership change must add or remove exactly one node");
    case raft::ProposeError::kConfigurationPending:
      return reply(status, kv::STATUS_ERROR, "a Raft commit barrier is still pending");
    case raft::ProposeError::kLogExhausted:
      return reply(status, kv::STATUS_ERROR, "Raft log index capacity exhausted");
    case raft::ProposeError::kUnavailable:
      return rpc_failure(error);
  }
  return reply(status, kv::STATUS_ERROR);
}

class KvService final : public kv::KV::Service {
 public:
  explicit KvService(runtime::NodeRuntime& node) : node_(node) {}

  auto Write(ServerContext* context, const kv::Command* request, kv::WriteResponse* response) -> Status override {
    auto& status = *response->mutable_status();
    return run_rpc(
      *context,
      [&](Deadline deadline) {
        auto command = kv::encode_write(*request);
        if (!command) {
          return reply(status, kv::STATUS_INVALID_REQUEST, std::move(command.error()));
        }
        const auto result = node_.write(std::move(*command), deadline);
        if (!result) {
          return kv_failure(status, result.error());
        }
        switch (*result) {
          case kv::WriteResult::kOk:
            return reply(status, kv::STATUS_OK);
          case kv::WriteResult::kStale:
            return reply(status, kv::STATUS_STALE_REQUEST, "stale write sequence");
          case kv::WriteResult::kValueTooLarge:
            return reply(status,
                         kv::STATUS_INVALID_REQUEST,
                         std::format("appended value exceeds {} bytes", kv::kMaxValueBytes));
          case kv::WriteResult::kConflict:
            return reply(
              status, kv::STATUS_REQUEST_CONFLICT, "write identity already used with a different payload");
        }
        return reply(status, kv::STATUS_ERROR);
      },
      &status);
  }

  auto Get(ServerContext* context, const kv::GetRequest* request, kv::GetResponse* response) -> Status override {
    auto& status = *response->mutable_status();
    return run_rpc(
      *context,
      [&](Deadline deadline) {
        auto result = node_.get(request->key(), deadline);
        if (!result) {
          return kv_failure(status, result.error());
        }
        response->set_found(result->has_value());
        if (*result) {
          response->set_value(std::move(**result));
        }
        return reply(status, kv::STATUS_OK);
      },
      &status);
  }

 private:
  runtime::NodeRuntime& node_;
};

class AdminService final : public proto::Admin::Service {
 public:
  explicit AdminService(runtime::NodeRuntime& node) : node_(node) {}

  auto Status(ServerContext* context, const proto::StatusRequest*, proto::StatusResponse* response)
    -> grpc::Status override {
    return run_rpc(*context, [&](Deadline deadline) -> grpc::Status {
      const auto status = node_.status(deadline);
      if (!status) {
        return rpc_failure(status.error());
      }
      response->set_node_id(status->id);
      response->set_role(std::to_underlying(status->role));
      response->set_term(status->term);
      response->set_leader_id(status->leader.id);
      response->set_leader_address(status->leader.address);
      for (const auto member : status->members) {
        response->add_members(member);
      }
      response->set_applied_index(status->applied_index);
      response->set_snapshot_index(status->snapshot_index);
      response->set_last_log_index(status->last_log_index);
      response->set_last_log_term(status->last_log_term);
      response->set_voted_for(status->voted_for);
      return grpc::Status::OK;
    });
  }

  auto AddNode(ServerContext*                  context,
               const proto::MembershipRequest* request,
               proto::MembershipResponse*      response) -> grpc::Status override {
    return run_rpc(*context, [&](Deadline deadline) {
      return membership_reply(*response->mutable_status(),
                              node_.add_node(request->node_id(), request->address(), deadline));
    });
  }

  auto RemoveNode(ServerContext*                  context,
                  const proto::MembershipRequest* request,
                  proto::MembershipResponse*      response) -> grpc::Status override {
    return run_rpc(*context, [&](Deadline deadline) {
      return membership_reply(*response->mutable_status(), node_.remove_node(request->node_id(), deadline));
    });
  }

 private:
  runtime::NodeRuntime& node_;
};

class RaftService final : public proto::RaftBus::CallbackService {
 public:
  RaftService(raft::NodeId id, runtime::NodeRuntime& node) : id_(id), node_(node) {}

  auto Exchange(grpc::CallbackServerContext* context,
                const proto::PeerRequest*    request,
                proto::PeerResponse*         response) -> grpc::ServerUnaryReactor* override {
    auto* reactor = context->DefaultReactor();
    if (request->recipient_id() != id_) {
      reactor->Finish({StatusCode::INVALID_ARGUMENT, "Raft request has an unexpected recipient"});
      return reactor;
    }
    try {
      node_.exchange(message_codec::decode(*request),
                     request_deadline(*context),
                     [reactor, response](runtime::Result<raft::PeerResponse> result) {
                       if (!result) {
                         reactor->Finish(rpc_failure(result.error()));
                         return;
                       }
                       try {
                         *response = message_codec::encode(*result);
                         reactor->Finish(Status::OK);
                       } catch (const std::exception& error) {
                         reactor->Finish({StatusCode::INTERNAL, error.what()});
                       }
                     });
    } catch (const std::invalid_argument& error) {
      reactor->Finish({StatusCode::INVALID_ARGUMENT, error.what()});
    } catch (const std::exception& error) {
      reactor->Finish({StatusCode::INTERNAL, error.what()});
    }
    return reactor;
  }

 private:
  raft::NodeId          id_;
  runtime::NodeRuntime& node_;
};

}  // namespace

void serve(raft::NodeId id, const std::string& listen_address, runtime::NodeRuntime& node) {
  KvService    kv_service{node};
  AdminService admin_service{node};
  RaftService  raft_service{id, node};

  // 同步 KV/管理请求可以等待提交；Raft 收包使用独立的 gRPC 回调。
  grpc::ResourceQuota quota;
  quota.SetMaxThreads(64);
  grpc::ServerBuilder builder;
  builder.SetResourceQuota(quota);
  builder.AddChannelArgument(GRPC_ARG_ALLOW_REUSEPORT, 0);
  builder.AddListeningPort(listen_address, grpc::InsecureServerCredentials());
  builder.RegisterService(&kv_service);
  builder.RegisterService(&admin_service);
  builder.RegisterService(&raft_service);
  auto server = builder.BuildAndStart();
  if (!server) {
    throw std::runtime_error("failed to start gRPC server");
  }

  std::println("node {} listening on {}", id, listen_address);
  std::fflush(stdout);
  server->Wait();
}

}  // namespace tinyraftkv::rpc
