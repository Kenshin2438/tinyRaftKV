#include "client.hpp"

#include <grpcpp/create_channel.h>
#include <tinyraftkv/admin.grpc.pb.h>
#include <tinyraftkv/kv.grpc.pb.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <mutex>
#include <random>
#include <stdexcept>
#include <tinyraftkv/kv/write_command.hpp>
#include <type_traits>
#include <utility>

namespace tinyraftkv::client {
namespace {

using namespace std::chrono_literals;

template <typename Request>
auto unconfirmed_request_error(std::string message) -> ClientError {
  if constexpr (std::is_same_v<Request, proto::MembershipRequest>) {
    return {.message = "membership change result unknown: " + message, .code = ClientErrorCode::kUnknownOutcome};
  }
  return {.message = std::move(message)};
}

template <typename Stub, typename Request, typename Response>
auto call_rpc(const std::string&        address,
              std::chrono::milliseconds timeout,
              const Request&            request,
              grpc::Status (Stub::*method)(grpc::ClientContext*, const Request&, Response*))
  -> std::expected<Response, ClientError> {
  constexpr bool         membership = std::is_same_v<Request, proto::MembershipRequest>;
  const auto             now        = std::chrono::system_clock::now();
  grpc::ChannelArguments options;
  if constexpr (std::is_same_v<Request, kv::GetRequest>) {
    options.SetMaxReceiveMessageSize(kv::kMaxGetResponseBytes);
  }
  auto channel = grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(), options);
  if constexpr (membership) {
    // 成员变更没有去重身份，只有发送前的连接失败可以安全切换端点。
    if (!channel->WaitForConnected(now + std::min(500ms, timeout))) {
      return std::unexpected(ClientError{.message = "could not connect to " + address});
    }
  }
  Stub                stub{channel};
  grpc::ClientContext context;
  context.set_deadline(now + timeout);
  Response   response;
  const auto status = (stub.*method)(&context, request, &response);
  if (!status.ok()) {
    const auto message = status.error_message().empty() ? "transport error" : status.error_message();
    return std::unexpected(unconfirmed_request_error<Request>(message));
  }
  return response;
}

void prioritize_leader(std::vector<std::string>& candidates, std::size_t attempt, const std::string& hint) {
  if (hint.empty()) {
    return;
  }
  const auto next  = candidates.begin() + attempt + 1;
  const auto found = std::ranges::find(candidates, hint);
  if (found == candidates.end()) {
    candidates.insert(next, hint);
  } else if (found >= next) {
    std::iter_swap(next, found);
  }
}

auto new_session_id() -> std::string {
  constexpr std::string_view                 hex = "0123456789abcdef";
  std::random_device                         random;
  std::uniform_int_distribution<std::size_t> digit{0, hex.size() - 1};
  std::string                                id = "auto-";
  for (int i = 0; i < 32; ++i) {
    id += hex[digit(random)];
  }
  return id;
}

auto client_error(const kv::ResponseStatus& status) -> ClientError {
  auto code = ClientErrorCode::kOther;
  switch (status.code()) {
    case kv::STATUS_STALE_REQUEST:
      code = ClientErrorCode::kStaleRequest;
      break;
    case kv::STATUS_REQUEST_CONFLICT:
      code = ClientErrorCode::kRequestConflict;
      break;
    case kv::STATUS_INVALID_REQUEST:
      code = ClientErrorCode::kInvalidRequest;
      break;
    default:
      break;
  }
  return {.message = status.message().empty() ? "request failed" : status.message(), .code = code};
}

}  // namespace

struct Client::Impl {
  explicit Impl(std::vector<std::string> addresses) : endpoints(std::move(addresses)) {
    if (endpoints.empty() || std::ranges::any_of(endpoints, &std::string::empty)) {
      throw std::invalid_argument("client requires nonempty endpoint addresses");
    }
  }

  template <typename Stub, typename Request, typename Response>
  auto call_leader(const Request& request,
                   grpc::Status (Stub::*method)(grpc::ClientContext*, const Request&, Response*))
    -> std::expected<Response, ClientError> {
    constexpr bool           membership = std::is_same_v<Request, proto::MembershipRequest>;
    const auto               deadline   = std::chrono::steady_clock::now() + 6s;
    std::vector<std::string> candidates;
    if (!leader.empty()) {
      candidates.push_back(std::exchange(leader, {}));
    }
    for (const auto& address : endpoints) {
      if (!std::ranges::contains(candidates, address)) {
        candidates.push_back(address);
      }
    }
    ClientError error{.message = "request timed out"};
    const auto  limit = candidates.size() + 6;
    for (std::size_t attempt = 0; attempt < candidates.size() && attempt < limit; ++attempt) {
      const auto remaining = deadline - std::chrono::steady_clock::now();
      const auto count     = membership ? 1 : std::ssize(candidates) - static_cast<std::ptrdiff_t>(attempt);
      const auto budget    = std::chrono::duration_cast<std::chrono::milliseconds>(remaining / count);
      if (budget <= 0ms) {
        break;
      }
      auto response = call_rpc(candidates[attempt], std::min(3000ms, budget), request, method);
      // 缺失状态时 Protobuf 也会返回默认枚举 STATUS_OK。
      if (response && !response->has_status()) {
        response = std::unexpected(unconfirmed_request_error<Request>("missing response status"));
      }
      if (!response) {
        if (response.error().code == ClientErrorCode::kUnknownOutcome) {
          return std::unexpected(std::move(response.error()));
        }
        error = std::move(response.error());
        continue;
      }
      const auto& status = response->status();
      switch (status.code()) {
        case kv::STATUS_OK:
          leader = std::move(candidates[attempt]);
          return response;
        case kv::STATUS_TIMEOUT:
          if constexpr (membership) {
            return std::unexpected(ClientError{.message = "membership change timed out; result unknown",
                                               .code    = ClientErrorCode::kUnknownOutcome});
          }
          error.message = status.message().empty() ? "request timed out" : status.message();
          break;
        case kv::STATUS_NOT_LEADER:
          error.message = status.message().empty() ? "not leader" : status.message();
          prioritize_leader(candidates, attempt, status.leader_address());
          break;
        default:
          return std::unexpected(client_error(status));
      }
    }
    return std::unexpected(std::move(error));
  }

  auto write(kv::Command request, std::optional<WriteIdentity> identity) -> std::expected<void, ClientError> {
    std::scoped_lock lock{mutex};
    if (!identity) {
      if (session_id.empty() || sequence == std::numeric_limits<std::uint64_t>::max()) {
        session_id = new_session_id();
        sequence   = 0;
      }
      identity.emplace(session_id, ++sequence);
    }
    auto& write_identity = *request.mutable_identity();
    write_identity.set_client_id(std::move(identity->client_id));
    write_identity.set_sequence(identity->sequence);
    return call_leader(request, &kv::KV::Stub::Write).transform([](const kv::WriteResponse&) {});
  }

  const std::vector<std::string> endpoints;
  std::mutex                     mutex;
  std::string                    leader;
  std::string                    session_id;
  std::uint64_t                  sequence{0};
};

Client::Client(std::vector<std::string> endpoints) : impl_(std::make_unique<Impl>(std::move(endpoints))) {}
Client::~Client() = default;

auto Client::put(std::string_view key, std::string_view value, std::optional<WriteIdentity> identity)
  -> std::expected<void, ClientError> {
  kv::Command request;
  request.mutable_put()->set_key(std::string(key));
  request.mutable_put()->set_value(std::string(value));
  return impl_->write(std::move(request), std::move(identity));
}

auto Client::append(std::string_view key, std::string_view value, std::optional<WriteIdentity> identity)
  -> std::expected<void, ClientError> {
  kv::Command request;
  request.mutable_append()->set_key(std::string(key));
  request.mutable_append()->set_value(std::string(value));
  return impl_->write(std::move(request), std::move(identity));
}

auto Client::get(std::string_view key) -> std::expected<std::optional<std::string>, ClientError> {
  std::scoped_lock lock{impl_->mutex};
  kv::GetRequest   request;
  request.set_key(std::string(key));
  return impl_->call_leader(request, &kv::KV::Stub::Get)
    .transform([](kv::GetResponse&& response) -> std::optional<std::string> {
      if (response.found()) {
        return std::move(*response.mutable_value());
      }
      return std::nullopt;
    });
}

auto Client::erase(std::string_view key, std::optional<WriteIdentity> identity)
  -> std::expected<void, ClientError> {
  kv::Command request;
  request.mutable_delete_()->set_key(std::string(key));
  return impl_->write(std::move(request), std::move(identity));
}

auto Client::status() -> std::expected<raft::NodeStatus, ClientError> {
  ClientError error;
  for (const auto& address : impl_->endpoints) {
    auto result = call_rpc(address, 500ms, proto::StatusRequest{}, &proto::Admin::Stub::Status);
    if (result) {
      return raft::NodeStatus{
        .id             = result->node_id(),
        .role           = static_cast<raft::Role>(result->role()),
        .term           = result->term(),
        .leader         = {.id = result->leader_id(), .address = std::move(*result->mutable_leader_address())},
        .members        = {result->members().begin(), result->members().end()                                },
        .applied_index  = result->applied_index(),
        .snapshot_index = result->snapshot_index(),
        .last_log_index = result->last_log_index(),
        .last_log_term  = result->last_log_term(),
        .voted_for      = result->voted_for(),
      };
    }
    error = std::move(result.error());
  }
  return std::unexpected(std::move(error));
}

auto Client::add_node(raft::NodeId id, std::string_view address) -> std::expected<void, ClientError> {
  std::scoped_lock         lock{impl_->mutex};
  proto::MembershipRequest request;
  request.set_node_id(id);
  request.set_address(std::string(address));
  return impl_->call_leader(request, &proto::Admin::Stub::AddNode)
    .transform([](const proto::MembershipResponse&) {});
}

auto Client::remove_node(raft::NodeId id) -> std::expected<void, ClientError> {
  std::scoped_lock         lock{impl_->mutex};
  proto::MembershipRequest request;
  request.set_node_id(id);
  return impl_->call_leader(request, &proto::Admin::Stub::RemoveNode)
    .transform([](const proto::MembershipResponse&) {});
}

}  // namespace tinyraftkv::client
