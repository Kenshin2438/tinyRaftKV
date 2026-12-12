#include <algorithm>
#include <chrono>
#include <format>
#include <print>
#include <string>
#include <string_view>
#include <tests/support/cluster.hpp>
#include <vector>

namespace {

using namespace tinyraftkv;
using test::check;
using test::require;
using Clock = std::chrono::steady_clock;

constexpr std::size_t kWarmup     = 32;
constexpr std::size_t kOperations = 500;
constexpr std::size_t kValueBytes = 256;

void measure(std::string_view operation, auto invoke) {
  std::vector<double> samples;
  samples.reserve(kOperations);
  for (std::size_t i = 0; i < kWarmup; ++i) {
    invoke(i);
  }
  const auto start = Clock::now();
  for (std::size_t i = 0; i < kOperations; ++i) {
    const auto before = Clock::now();
    invoke(i);
    samples.push_back(std::chrono::duration<double, std::milli>(Clock::now() - before).count());
  }
  const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
  std::ranges::sort(samples);
  const auto percentile = [&](std::size_t percent) { return samples[(samples.size() * percent + 99) / 100 - 1]; };
  std::println("{}: {} operations, {:.1f} ops/s, p50={:.3f} ms, p95={:.3f} ms, p99={:.3f} ms",
               operation,
               samples.size(),
               samples.size() / seconds,
               percentile(50),
               percentile(95),
               percentile(99));
}

void benchmark(const std::string& program) {
  test::Cluster  cluster{program, 3};
  client::Client client{{cluster.endpoint(cluster.wait_for_leader())}};
  struct Record {
    std::string key;
    std::string value;
  };
  std::vector<Record> records;
  for (std::size_t i = 0; i < kOperations; ++i) {
    records.push_back({std::format("key-{}", i), std::format("{:0>{}}", i, kValueBytes)});
  }
  std::println(
    "3 nodes, 1 synchronous client, {}-byte values, {} warmup requests per operation", kValueBytes, kWarmup);
  measure("PUT", [&](std::size_t i) { require(client.put(records[i].key, records[i].value)); });
  measure("GET", [&](std::size_t i) {
    check(require(client.get(records[i].key)) == records[i].value, "read did not match the written value");
  });
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2, "server path required");
    benchmark(argv[1]);
  });
}
