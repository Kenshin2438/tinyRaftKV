#include <format>
#include <future>
#include <optional>
#include <string>
#include <tests/support/cluster.hpp>
#include <vector>

namespace {

using namespace tinyraftkv;
using test::check;
using test::require;

constexpr int kWriters       = 8;
constexpr int kKeysPerWriter = 16;

struct Record {
  std::string                key;
  std::optional<std::string> value;
};

auto write_records(const std::string& endpoint, int writer) -> std::vector<Record> {
  client::Client      client{{endpoint}};
  std::vector<Record> records;
  for (int index = 0; index < kKeysPerWriter; ++index) {
    auto key   = std::format("writer-{}/{}", writer, index);
    auto value = std::format("value-{}-{}", index, writer);
    require(client.put(key, value));
    check(require(client.get(key)) == value, "read missed acknowledged write: " + key);
    if (index % 2 == 0) {
      require(client.erase(key));
      records.push_back({key, std::nullopt});
    } else {
      records.push_back({key, value});
    }
  }
  return records;
}

void concurrent_writes_survive_failover(const std::string& program) {
  test::Cluster                                 cluster{program, 3};
  const auto                                    leader = cluster.wait_for_leader();
  std::vector<std::future<std::vector<Record>>> writers;
  for (int id = 0; id < kWriters; ++id) {
    writers.push_back(std::async(std::launch::async, write_records, cluster.endpoint(leader), id));
  }
  std::vector<Record> confirmed;
  for (auto& writer : writers) {
    confirmed.append_range(writer.get());
  }

  const client::WriteIdentity identity{"retry-after-failover", 1};
  client::Client              original{{cluster.endpoint(leader)}};
  require(original.append("append", "once", identity));
  cluster.stop(leader);
  client::Client survivor{{cluster.endpoint(cluster.wait_for_leader())}};
  require(survivor.append("append", "once", identity));
  check(require(survivor.get("append")) == "once", "duplicate append after leader change");
  for (const auto& [key, value] : confirmed) {
    check(require(survivor.get(key)) == value, "confirmed state changed after failover: " + key);
  }
}

}  // namespace

int main(int argc, char** argv) {
  return tinyraftkv::test::run([&] {
    check(argc == 2, "server path required");
    concurrent_writes_survive_failover(argv[1]);
  });
}
