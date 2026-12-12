#include "node_runtime.hpp"

#include <condition_variable>
#include <cstdio>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <list>
#include <mutex>
#include <stop_token>
#include <thread>
#include <tinyraftkv/raft/node.hpp>
#include <tinyraftkv/raft/storage.hpp>
#include <tinyraftkv/rpc/raft_transport.hpp>
#include <utility>
#include <variant>

namespace tinyraftkv::runtime {
namespace {

using Clock                  = std::chrono::steady_clock;
constexpr auto kTickInterval = raft::Node::kTickInterval;

template <typename T>
using Attempt = std::optional<Result<T>>;

struct Request {
  Deadline                                deadline;
  std::move_only_function<bool(Request&)> advance;
  std::optional<raft::Proposal>           proposal;
  std::optional<raft::ReadId>             read;
};

struct Exchange {
  raft::PeerRequest  request;
  Deadline           deadline;
  NodeRuntime::Reply reply;
};

using Work = std::variant<raft::PeerResponse, Exchange, Request>;

constexpr auto timeout() -> std::unexpected<RequestError> {
  return std::unexpected(RequestError{.code = raft::ProposeError::kTimeout});
}

}  // namespace

struct NodeRuntime::Impl {
  Impl(raft::RaftStore& storage, raft::StateMachine& state_machine, raft::LogIndex snapshot_interval)
      : transport([this](raft::PeerResponse response) { enqueue(std::move(response)); }),
        node(
          storage,
          [this](raft::NodeId id, std::string_view address, const raft::PeerRequest& request) {
            transport.send(id, address, request);
          },
          state_machine,
          snapshot_interval),
        state_machine(state_machine),
        worker([this](std::stop_token stop) { run(stop); }) {}

  ~Impl() {
    worker.request_stop();
    worker.join();
    transport.shutdown();
    for (auto& work : queue) {
      if (auto* exchange = std::get_if<Exchange>(&work)) {
        exchange->reply(reject(raft::ProposeError::kUnavailable));
      }
    }
  }

  void enqueue(Work work) {
    {
      std::scoped_lock lock{mutex};
      queue.push_back(std::move(work));
    }
    available.notify_one();
  }

  // 落盘可能只完成了一部分，必须等重启恢复后才能继续投票或确认复制。
  auto run_if_healthy(auto step) -> bool {
    if (failed) {
      return false;
    }
    try {
      step();
      return true;
    } catch (const std::exception& error) {
      failed = true;
      std::fprintf(stderr, "Raft node stopped; restart required: %s\n", error.what());
      return false;
    }
  }

  template <typename T, typename Step>
  auto submit(Deadline deadline, Step step) -> Result<T> {
    if (Clock::now() >= deadline) {
      return timeout();
    }
    std::promise<Result<T>> result;
    auto                    waiting = result.get_future();
    enqueue(Request{
      .deadline = deadline,
      .advance  = [this, step = std::move(step), result = std::move(result)](Request& request) mutable -> bool {
        Attempt<T> outcome;
        if (!run_if_healthy([&] { outcome = step(*this, request); })) {
          outcome = reject(raft::ProposeError::kUnavailable);
        }
        if (!outcome) {
          return false;
        }
        result.set_value(std::move(*outcome));
        return true;
      },
    });
    if (waiting.wait_until(deadline) != std::future_status::ready || Clock::now() >= deadline) {
      return timeout();
    }
    return waiting.get();
  }

  auto reject(raft::ProposeError code) const -> std::unexpected<RequestError> {
    return std::unexpected(RequestError{
      .code   = code,
      .leader = code == raft::ProposeError::kNotLeader ? node.leader_hint() : raft::LeaderHint{},
    });
  }

  auto advance_proposal(Request& request, auto start) -> Attempt<kv::WriteResult> {
    if (!request.proposal) {
      const auto proposal = start();
      if (!proposal) {
        return reject(proposal.error());
      }
      request.proposal = *proposal;
    }
    if (Clock::now() >= request.deadline) {
      return timeout();
    }
    const auto result = node.poll_proposal(*request.proposal);
    if (!result) {
      return reject(result.error());
    }
    if (*result) {
      return **result;
    }
    return std::nullopt;
  }

  void advance_requests(std::list<Request>& pending) {
    for (auto request = pending.begin(); request != pending.end();) {
      if (Clock::now() < request->deadline && !request->advance(*request)) {
        ++request;
        continue;
      }
      if (request->proposal) {
        node.cancel_proposal(*request->proposal);
      }
      if (request->read) {
        node.cancel_read(*request->read);
      }
      request = pending.erase(request);
    }
  }

  void run(std::stop_token stop) {
    std::list<Request> pending;
    auto               next_tick = Clock::now() + kTickInterval;
    while (!stop.stop_requested()) {
      std::optional<Work> work;
      {
        std::unique_lock lock{mutex};
        available.wait_until(lock, stop, next_tick, [this] { return !queue.empty(); });
        if (stop.stop_requested()) {
          return;
        }
        if (!queue.empty()) {
          work.emplace(std::move(queue.front()));
          queue.pop_front();
        }
      }
      if (work) {
        if (auto* request = std::get_if<Request>(&*work)) {
          pending.push_back(std::move(*request));
        } else if (auto* exchange = std::get_if<Exchange>(&*work)) {
          Result<raft::PeerResponse> response = timeout();
          if (Clock::now() < exchange->deadline &&
              !run_if_healthy([&] { response = node.receive(exchange->request); })) {
            response = reject(raft::ProposeError::kUnavailable);
          }
          exchange->reply(std::move(response));
        } else {
          run_if_healthy([&] { node.receive(std::get<raft::PeerResponse>(*work)); });
        }
        advance_requests(pending);
      }
      if (Clock::now() >= next_tick) {
        run_if_healthy([&] { node.tick(); });
        next_tick = Clock::now() + kTickInterval;
        advance_requests(pending);
      }
    }
  }

  rpc::RaftTransport          transport;
  raft::Node                  node;
  raft::StateMachine&         state_machine;
  std::mutex                  mutex;
  std::condition_variable_any available;
  std::deque<Work>            queue;
  bool                        failed{false};
  std::jthread                worker;
};

NodeRuntime::NodeRuntime(raft::RaftStore&    storage,
                         raft::StateMachine& state_machine,
                         raft::LogIndex      snapshot_interval)
    : impl_(std::make_unique<Impl>(storage, state_machine, snapshot_interval)) {}

NodeRuntime::~NodeRuntime() = default;

void NodeRuntime::exchange(raft::PeerRequest request, Deadline deadline, Reply reply) {
  impl_->enqueue(Exchange{std::move(request), deadline, std::move(reply)});
}

auto NodeRuntime::write(std::vector<std::byte> command, Deadline deadline) -> Result<kv::WriteResult> {
  return impl_->submit<kv::WriteResult>(
    deadline, [command = std::move(command)](Impl& loop, Request& request) mutable {
      return loop.advance_proposal(request, [&] { return loop.node.propose(std::move(command)); });
    });
}

auto NodeRuntime::get(std::string key, Deadline deadline) -> Result<std::optional<std::string>> {
  return impl_->submit<std::optional<std::string>>(
    deadline, [key = std::move(key)](Impl& loop, Request& request) -> Attempt<std::optional<std::string>> {
      if (!request.read) {
        const auto read = loop.node.begin_read();
        if (!read) {
          return loop.reject(read.error());
        }
        request.read = *read;
      }
      if (Clock::now() >= request.deadline) {
        return timeout();
      }
      const auto ready = loop.node.poll_read(*request.read);
      if (!ready) {
        return loop.reject(ready.error());
      }
      if (*ready) {
        return Result<std::optional<std::string>>{loop.state_machine.get(key)};
      }
      return std::nullopt;
    });
}

auto NodeRuntime::add_node(raft::NodeId id, std::string address, Deadline deadline) -> Result<void> {
  return impl_->submit<void>(deadline, [id, address = std::move(address)](Impl& loop, Request&) -> Attempt<void> {
    if (address.empty()) {
      return loop.reject(raft::ProposeError::kInvalidConfiguration);
    }
    const auto added = loop.node.ensure_member(id, address);
    if (!added) {
      return loop.reject(added.error());
    }
    return *added ? Attempt<void>{std::in_place} : std::nullopt;
  });
}

auto NodeRuntime::remove_node(raft::NodeId id, Deadline deadline) -> Result<void> {
  return impl_->submit<void>(deadline, [id](Impl& loop, Request& request) -> Attempt<void> {
    auto applied = loop.advance_proposal(request, [&] { return loop.node.propose_remove_member(id); });
    if (!applied || (!*applied && applied->error().code == raft::ProposeError::kConfigurationPending)) {
      return std::nullopt;
    }
    return std::move(*applied).transform([](kv::WriteResult) {});
  });
}

auto NodeRuntime::status(Deadline deadline) -> Result<raft::NodeStatus> {
  return impl_->submit<raft::NodeStatus>(
    deadline, [](Impl& loop, Request&) -> Attempt<raft::NodeStatus> { return loop.node.status(); });
}

}  // namespace tinyraftkv::runtime
