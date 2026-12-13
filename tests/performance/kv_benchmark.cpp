#include <chrono>
#include <format>
#include <future>
#include <latch>
#include <memory>
#include <optional>
#include <print>
#include <string>
#include <string_view>
#include <tests/support/cluster.hpp>
#include <thread>
#include <vector>

#include "measurements.hpp"

namespace {

using namespace tinyraftkv;
using namespace std::chrono_literals;
using test::check;
using test::Clock;

enum class Operation { kPut, kGet };

struct Record {
  std::string key;
  std::string value;
};

struct Workload {
  std::string         endpoint;
  std::size_t         clients;
  std::size_t         rounds;
  std::vector<Record> records;
};

struct Batch {
  std::vector<double> samples;
  std::size_t         retries{};
  Clock::time_point   finished;
};

struct Worker {
  explicit Worker(const std::string& endpoint) : client({endpoint}) {}

  client::Client                       client;
  std::optional<client::WriteIdentity> identity;
  std::size_t                          retries{};

  auto request(const Record& record) -> double {
    if (identity) ++identity->sequence;
    const auto start = Clock::now();
    for (;;) {
      auto result = identity ? client.put(record.key, record.value, identity)
                             : client.get(record.key).transform([&](const auto& value) {
                                 check(value == record.value, "read did not match the written value");
                               });
      if (result) return test::elapsed_ms(start);
      if (result.error().code != client::ClientErrorCode::kOther || Clock::now() - start >= 6s) {
        throw std::runtime_error(result.error().message);
      }
      ++retries;
      std::this_thread::sleep_for(1ms);
    }
  }

  auto sample(const Workload& workload, std::size_t id) -> Batch {
    Batch batch;
    batch.samples.reserve(workload.records.size() / workload.clients);
    retries = 0;
    for (auto i = id; i < workload.records.size(); i += workload.clients) {
      batch.samples.push_back(request(workload.records[i]));
    }
    batch.finished = Clock::now();
    batch.retries  = retries;
    return batch;
  }
};

auto run_round(const Workload& workload, Operation operation, std::size_t round, Batch& total) -> double {
  std::latch                      ready(workload.clients);
  std::vector<std::future<Batch>> tasks;
  tasks.reserve(workload.clients);
  // 启动中途抛异常时，先销毁 promise，唤醒已就绪的线程，再等待它们退出。
  std::promise<void> start;
  const auto         signal = start.get_future().share();
  for (std::size_t id = 0; id < workload.clients; ++id) {
    auto worker = std::make_unique<Worker>(workload.endpoint);
    if (operation == Operation::kPut) {
      worker->identity.emplace(std::format("matrix-{}-{}-{}", workload.clients, round, id), 0);
    }
    tasks.push_back(std::async(std::launch::async, [&, id, signal, worker = std::move(worker)] {
      try {
        for (auto i = id; i < std::max(32UZ, workload.clients); i += workload.clients) {
          worker->request(workload.records[i]);
        }
      } catch (...) {
        ready.count_down();
        throw;
      }
      ready.count_down();
      signal.get();
      return worker->sample(workload, id);
    }));
  }
  ready.wait();
  const auto before = Clock::now();
  start.set_value();
  for (auto& task : tasks) {
    const auto batch = task.get();
    total.samples.append_range(batch.samples);
    total.retries  += batch.retries;
    total.finished  = std::max(total.finished, batch.finished);
  }
  return std::chrono::duration<double>(total.finished - before).count();
}

void measure(const Workload& workload, std::size_t voters, Operation operation) {
  Batch  total;
  double seconds = 0;
  for (std::size_t round = 0; round < workload.rounds; ++round) {
    seconds += run_round(workload, operation, round, total);
  }
  check(total.samples.size() == workload.rounds * workload.records.size(), "incomplete benchmark");
  const auto summary = std::format("nodes={} {} clients={} rounds={} ops/s={:.1f} retries={}",
                                   voters,
                                   operation == Operation::kPut ? "PUT" : "GET",
                                   workload.clients,
                                   workload.rounds,
                                   total.samples.size() / seconds,
                                   total.retries);
  test::print_latency(summary, std::move(total.samples));
  std::fflush(stdout);
}

void benchmark(const std::string& program, std::size_t voters, bool matrix) {
  test::Cluster cluster{program, voters};
  const auto    endpoint = cluster.endpoint(cluster.wait_for_leader());
  for (std::size_t concurrency : {1, 4, 8, 16, 32, 64}) {
    Workload workload{endpoint, concurrency, matrix ? 3UZ : 1UZ};
    for (std::size_t i = 0; i < (matrix ? 512UZ : 500UZ); ++i) {
      workload.records.push_back({std::format("key-{}", i), std::format("{:0>256}", concurrency * 1000 + i)});
    }
    measure(workload, voters, Operation::kPut);
    measure(workload, voters, Operation::kGet);
    if (!matrix) return;
  }
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2 || (argc == 3 && std::string_view(argv[2]) == "matrix"), "expected server path [matrix]");
    benchmark(argv[1], 3, argc == 3);
    if (argc == 3) benchmark(argv[1], 5, true);
  });
}
