#include <chrono>
#include <filesystem>
#include <format>
#include <future>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <string_view>
#include <tests/support/kv_lab_cluster.hpp>
#include <tests/support/operation_history.hpp>
#include <thread>
#include <vector>

namespace {

using namespace tinyraftkv;
using namespace std::chrono_literals;
using client::Client;
using test::check;
using test::eventually;
using test::KvLabCluster;
using test::require;

constexpr int kWritesPerRound = 10;
constexpr int kRandomKeys     = 100;

enum class Keys { kPerClient, kShared, kRandom };

struct Workload {
  int  clients    = 5;
  Keys keys       = Keys::kPerClient;
  bool partition  = false;
  bool restart    = false;
  bool unreliable = false;
};

const std::map<std::string_view, Workload> kWorkloads{
  {"Basic",                                                    {.clients = 1}                                          },
  {"Concurrent",                                               {}                                                      },
  {"Unreliable",                                               {.unreliable = true}                                    },
  {"UnreliableOneKey",                                         {.keys = Keys::kShared, .unreliable = true}             },
  {"ManyPartitionsOneClient",                                  {.clients = 1, .partition = true}                       },
  {"ManyPartitionsManyClients",                                {.partition = true}                                     },
  {"PersistOneClient",                                         {.clients = 1, .restart = true}                         },
  {"PersistConcurrent",                                        {.restart = true}                                       },
  {"PersistConcurrentUnreliable",                              {.restart = true, .unreliable = true}                   },
  {"PersistPartition",                                         {.partition = true, .restart = true}                    },
  {"PersistPartitionUnreliable",                               {.partition = true, .restart = true, .unreliable = true}},
  {"PersistPartitionUnreliableLinearizable",
   {.clients = 15, .keys = Keys::kRandom, .partition = true, .restart = true, .unreliable = true}                      },
  {"SnapshotRecover",                                          {.clients = 1, .restart = true}                         },
  {"SnapshotRecoverManyClients",                               {.clients = 20, .restart = true}                        },
  {"SnapshotUnreliable",                                       {.unreliable = true}                                    },
  {"SnapshotUnreliableRecover",                                {.restart = true, .unreliable = true}                   },
  {"SnapshotUnreliableRecoverConcurrentPartition",             {.partition = true, .restart = true, .unreliable = true}},
  {"SnapshotUnreliableRecoverConcurrentPartitionLinearizable",
   {.clients = 15, .keys = Keys::kRandom, .partition = true, .restart = true, .unreliable = true}                      },
};

auto retry(auto action) {
  const auto deadline = std::chrono::steady_clock::now() + 12s;
  auto       result   = action();
  while (!result && result.error().code == client::ClientErrorCode::kOther &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(25ms);
    result = action();
  }
  return require(std::move(result));
}

void speed(Client& client) {
  require(client.put("speed", ""));
  std::string expected;
  const auto  start = std::chrono::steady_clock::now();
  for (int i = 0; i < 1000; ++i) {
    const auto token = std::format("[{}]", i);
    require(client.append("speed", token));
    expected += token;
  }
  const auto elapsed = std::chrono::steady_clock::now() - start;
  std::println("1000 appends: {} ms", std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
  check(elapsed * 3 <= 100s, "1000 serial appends exceeded 33.33 seconds");
  check(require(client.get("speed")) == expected, "wrong serial append order");
}

void one_partition(KvLabCluster& cluster) {
  const auto original       = cluster.leader();
  const auto partner        = original % 5 + 1;
  const auto minority       = (1ULL << original) | (1ULL << partner);
  cluster.network.partition = minority;
  Client majority({cluster.peers.at(cluster.leader(minority))});
  require(majority.put("key", "14"));
  check(require(majority.get("key")) == "14", "majority failed");
  auto write = std::async(std::launch::async, [&] {
    Client writer({cluster.peers.at(original)});
    retry([&] { return writer.put("key", "15", client::WriteIdentity{"minority", 1}); });
  });
  auto read  = std::async(std::launch::async, [&] {
    Client reader({cluster.peers.at(original)});
    return retry([&] { return reader.get("key"); });
  });
  std::this_thread::sleep_for(1s);
  const bool pending =
    write.wait_for(0s) == std::future_status::timeout && read.wait_for(0s) == std::future_status::timeout;
  cluster.network.partition = 0;
  check(pending, "minority completed a request");
  std::this_thread::sleep_for(1s);
  check(write.wait_for(3s) == std::future_status::ready, "minority write did not resume");
  write.get();
  const auto observed = read.get();
  check(observed == "14" || observed == "15", "stale minority read");
  check(require(majority.get("key")) == "15", "write lost after heal");
}

void snapshot_rpc(KvLabCluster& cluster, Client& client) {
  const auto leader         = cluster.leader();
  const auto lagging        = leader % 3 + 1;
  const auto partner        = lagging % 3 + 1;
  cluster.network.partition = 1ULL << lagging;
  for (int i = 0; i < 50; ++i) {
    require(client.put(std::to_string(i), std::to_string(i)));
  }
  const auto boundary = require(cluster.status(leader)).snapshot_index;
  check(boundary > require(cluster.status(lagging)).last_log_index, "prefix not compacted");
  const auto& installs      = cluster.proxies.at(lagging)->snapshot_completion_replies;
  const auto  before        = installs.load();
  cluster.network.partition = 1ULL << partner;
  retry([&] { return client.put("after", "ok", client::WriteIdentity{"snapshot", 1}); });
  const auto committed = require(cluster.status(leader)).applied_index;
  eventually(
    [&] {
      const auto state = cluster.status(lagging);
      return installs > before && state && state->snapshot_index >= boundary && state->applied_index >= committed;
    },
    "lagging voter did not install the snapshot and apply the new majority's write");
  for (int i = 0; i < 50; ++i) {
    check(require(client.get(std::to_string(i))) == std::to_string(i), "lost snapshot value");
  }
  cluster.network.partition = 0;
  check(require(client.get("after")) == "ok", "lost write after snapshot");
}

class History {
 public:
  void write(
    Client& client, int worker, int sequence, const std::string& key, const std::string& token, bool put) {
    const client::WriteIdentity identity{std::to_string(worker), static_cast<std::uint64_t>(sequence)};
    const auto id = call(worker,
                         {
                           {"operation", put ? "put" : "append"},
                           {"key",       key                   },
                           {"value",     token                 }
    });
    retry([&] { return put ? client.put(key, token, identity) : client.append(key, token, identity); });
    finish(id,
           worker,
           {
             {"ok", true}
    });
  }

  auto read(Client& client, int worker, const std::string& key) {
    const auto id    = call(worker,
                            {
                              {"operation", "get"},
                              {"key",       key  }
    });
    auto       value = retry([&] { return client.get(key); });
    finish(id,
           worker,
           {
             {"found", value.has_value() },
             {"value", value.value_or("")}
    });
    return value;
  }

  void verify(const std::string& checker, const std::filesystem::path& path) const {
    history_.verify(checker, path);
  }

 private:
  int call(int worker, const nlohmann::json& input) {
    std::scoped_lock lock(mutex_);
    history_.record_call(next_, worker, input);
    return next_++;
  }

  void finish(int id, int worker, const nlohmann::json& output) {
    std::scoped_lock lock(mutex_);
    history_.record_return(id, worker, output);
  }

  std::mutex             mutex_;
  test::OperationHistory history_{824};
  int                    next_{};
};

void run_client(
  const KvLabCluster& cluster, History& trace, Keys keys, int worker, int round, std::string& expected) {
  Client          client(cluster.endpoints);
  std::mt19937_64 random(824 + worker + round * 100);
  for (int i = 0; i < kWritesPerRound; ++i) {
    auto key = std::to_string(keys == Keys::kShared ? 0 : worker);
    if (keys == Keys::kRandom) key = std::to_string(random() % kRandomKeys);
    const int  sequence = round * kWritesPerRound + i + 1;
    const auto token    = std::format("[{},{}]", worker, sequence);
    const bool put      = keys != Keys::kShared && i == 4;
    trace.write(client, worker, sequence, key, token, put);
    const auto value = trace.read(client, worker, key);
    if (keys == Keys::kPerClient) {
      if (put) expected.clear();
      expected += token;
      check(value == expected, "lost or duplicated append");
    }
  }
}

void repartition(KvLabCluster& cluster, std::mt19937_64& random) {
  auto&      network  = cluster.network;
  const auto all      = (1ULL << cluster.peers.size()) - 1;
  const auto previous = network.partition.load() >> 1;
  auto       mask     = previous;
  while (mask == previous || mask == (all ^ previous)) {
    mask = 1 + random() % (all - 1);
  }
  network.partition = mask << 1;
  const auto before = network.blocked.load();
  eventually([&] { return network.blocked > before; }, "no Raft traffic crossed the partition");
}

void run_round(KvLabCluster&             cluster,
               const Workload&           options,
               History&                  trace,
               int                       round,
               std::vector<std::string>& expected,
               std::mt19937_64&          random) {
  auto& network      = cluster.network;
  network.unreliable = options.unreliable;
  if (options.partition) repartition(cluster, random);
  const bool interrupt = options.restart || options.unreliable;
  if (interrupt) network.append.arm();
  std::vector<std::future<void>> workers;
  for (int worker = 0; worker < options.clients; ++worker) {
    workers.push_back(std::async(std::launch::async, [&, worker] {
      run_client(cluster, trace, options.keys, worker, round, expected[worker]);
    }));
  }
  if (interrupt)
    network.append.interrupt([&] {
      if (options.restart) cluster.restart();
    });
  if (options.partition) {
    Client probe(cluster.endpoints);
    for (int topology = 0; topology < 2; ++topology) {
      if (topology) repartition(cluster, random);
      const auto token = std::format("{}:{}", round, topology);
      trace.write(probe, options.clients, 2 * round + topology + 1, "partition-probe", token, true);
      check(trace.read(probe, options.clients, "partition-probe") == token, "partition stalled client traffic");
    }
    network.partition = 0;
  }
  for (auto& worker : workers) worker.get();
  network.unreliable = false;
  if (interrupt) network.append.verify_retry();
  cluster.leader();
}

void check_shared_key(std::string_view value, int clients) {
  for (int writer = 0; writer < clients; ++writer) {
    std::size_t offset = 0;
    for (int j = 1; j <= kWritesPerRound; ++j) {
      const auto token    = std::format("[{},{}]", writer, j);
      const auto position = value.find(token, offset);
      check(position != std::string_view::npos && position == value.find(token) && position == value.rfind(token),
            "missing, repeated or reordered append");
      offset = position + token.size();
    }
  }
}

void workload(KvLabCluster& cluster, const Workload& options, std::string_view name, const std::string& checker) {
  History                  trace;
  std::mt19937_64          random(824);
  std::vector<std::string> expected(options.clients);
  const int                rounds = options.keys == Keys::kShared ? 1 : 3;
  for (int round = 0; round < rounds; ++round) {
    run_round(cluster, options, trace, round, expected, random);
  }
  if (options.unreliable) {
    for (const auto* loss : {&cluster.network.client_loss, &cluster.network.peer_loss}) {
      check(loss->lost_requests && loss->lost_replies, "missing request or reply loss");
    }
  }
  Client    reader(cluster.endpoints);
  const int key_count = options.keys == Keys::kRandom   ? kRandomKeys
                        : options.keys == Keys::kShared ? 1
                                                        : options.clients;
  for (int i = 0; i < key_count; ++i) {
    const auto value = trace.read(reader, options.clients, std::to_string(i));
    if (options.keys == Keys::kPerClient) check(value == expected[i], "lost durable write");
    if (options.keys == Keys::kShared) check_shared_key(value.value(), options.clients);
  }
  const auto file = std::format("{}-{}.json", name, cluster.directory.path.filename().string());
  trace.verify(checker, std::filesystem::path("kv-lab-histories") / file);
}

void run(const std::string& program, std::string_view name, const std::string& checker, std::string_view label) {
  const bool snapshots = label == "kv-3b";
  check(snapshots || label == "kv-3a", "unknown KV lab");
  check(name == "Speed" || name.starts_with("Snapshot") == snapshots, "scenario belongs to a different KV lab");
  const auto scenario = kWorkloads.find(name);
  if (scenario != kWorkloads.end()) {
    const auto&  options = scenario->second;
    const int    voters  = options.keys == Keys::kRandom ? 7 : options.keys == Keys::kShared ? 3 : 5;
    KvLabCluster cluster(program, voters, snapshots, options.partition || options.restart || options.unreliable);
    cluster.leader();
    workload(cluster, options, name, checker);
    cluster.verify_storage(snapshots);
    return;
  }
  const bool partition = name == "OnePartition";
  const bool small     = name == "SnapshotSize";
  check(partition || small || name == "Speed" || name == "SnapshotRPC", "unknown KV scenario");
  KvLabCluster cluster(program, partition ? 5 : 3, snapshots, partition || name == "SnapshotRPC");
  cluster.leader();
  Client client(cluster.endpoints);
  if (name == "Speed") {
    speed(client);
  } else if (partition) {
    one_partition(cluster);
  } else if (name == "SnapshotRPC") {
    snapshot_rpc(cluster, client);
  } else {
    for (int i = 0; i < 400; ++i) {
      const auto value = std::to_string(i);
      require(client.put("key", value));
      check(require(client.get("key")) == value, "wrong overwritten value");
    }
  }
  cluster.verify_storage(snapshots, small ? std::optional<std::size_t>{500} : std::nullopt);
}

}  // namespace

int main(int argc, char** argv) {
  return test::run([&] {
    if (argc >= 6 && std::string_view(argv[1]) == "serve") return KvLabCluster::serve(argv, argc);
    check(argc == 4, "expected scenario, checker and lab");
    run(argv[0], argv[1], argv[2], argv[3]);
  });
}
