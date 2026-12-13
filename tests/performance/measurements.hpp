#pragma once

#include <algorithm>
#include <chrono>
#include <numeric>
#include <print>
#include <string_view>
#include <vector>

namespace tinyraftkv::test {

using Clock = std::chrono::steady_clock;

inline auto elapsed_ms(Clock::time_point start) -> double {
  return std::chrono::duration<double, std::milli>(Clock::now() - start).count();
}

inline void print_latency(std::string_view name, std::vector<double> samples) {
  std::ranges::sort(samples);
  const auto percentile = [&](std::size_t percent) { return samples[(samples.size() * percent + 99) / 100 - 1]; };
  std::println("{} samples={} avg_ms={:.3f} p50_ms={:.3f} p95_ms={:.3f} p99_ms={:.3f} max_ms={:.3f}",
               name,
               samples.size(),
               std::accumulate(samples.begin(), samples.end(), 0.0) / samples.size(),
               percentile(50),
               percentile(95),
               percentile(99),
               samples.back());
}

}  // namespace tinyraftkv::test
