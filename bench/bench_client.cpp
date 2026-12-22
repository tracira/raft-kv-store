// Load generator and failover timer. Results go to stderr because the library code logs to stdout.
//   bench_client load <config> <clients> <warmup seconds> <measure seconds> [<pid0> <pid1> <pid2>]
//       with PIDs, the leader is killed halfway through the measurement
//   bench_client failover <config> <pid of node0> <pid of node1> <pid of node2>
#include <signal.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "clerk.h"
#include "util.h"

using SteadyClock = std::chrono::steady_clock;

static double elapsedMs(SteadyClock::time_point from) {
  return std::chrono::duration<double, std::milli>(SteadyClock::now() - from).count();
}

struct Worker {
  std::unique_ptr<Clerk> clerk;
  std::mutex mutex;
  std::vector<double> latencies;
  long staleReads = 0;
};

static double percentile(const std::vector<double>& sorted, double q) {
  if (sorted.empty()) return 0;
  size_t index = static_cast<size_t>(q * sorted.size());
  return sorted[std::min(index, sorted.size() - 1)];
}

static int findLeader(const std::string& config, int nodes);

// Each client owns one key, so every Get must return the value of that client's last Put.
static int runLoad(const std::string& config, int clients, int warmupSeconds, int measureSeconds,
                   const std::vector<pid_t>& pids) {
  std::vector<std::unique_ptr<Worker>> workers;
  // Built one after another: client IDs come from unseeded rand(), which only differs within one process.
  for (int i = 0; i < clients; ++i) {
    auto worker = std::make_unique<Worker>();
    worker->clerk = std::make_unique<Clerk>();
    worker->clerk->Init(config);
    workers.push_back(std::move(worker));
  }

  std::atomic<bool> measuring{false};
  std::atomic<bool> stop{false};
  std::atomic<int> finished{0};
  std::atomic<long> completed{0};
  for (int i = 0; i < clients; ++i) {
    Worker* worker = workers[i].get();
    std::thread([worker, i, &measuring, &stop, &finished, &completed]() {
      const std::string key = "k" + std::to_string(i);
      std::string last;
      for (long op = 0; !stop; ++op) {
        const auto start = SteadyClock::now();
        bool stale = false;
        if (op % 2 == 0) {
          last = "v" + std::to_string(op);
          worker->clerk->Put(key, last);
        } else {
          stale = worker->clerk->Get(key) != last;
        }
        const double latency = elapsedMs(start);
        ++completed;
        std::lock_guard<std::mutex> lock(worker->mutex);
        if (stale) ++worker->staleReads;
        if (measuring) worker->latencies.push_back(latency);
      }
      ++finished;
    }).detach();
  }

  sleep(warmupSeconds);
  measuring = true;
  int killed = -1;
  long completedAtKill = 0;
  if (pids.empty()) {
    sleep(measureSeconds);
  } else {
    sleep(measureSeconds / 2);
    killed = findLeader(config, static_cast<int>(pids.size()));
    if (killed >= 0) kill(pids[killed], SIGKILL);
    completedAtKill = completed;
    sleep(measureSeconds - measureSeconds / 2);
  }
  measuring = false;
  stop = true;
  for (int i = 0; i < 50 && finished < clients; ++i) usleep(100 * 1000);

  std::vector<double> all;
  long staleReads = 0;
  for (auto& worker : workers) {
    std::lock_guard<std::mutex> lock(worker->mutex);
    all.insert(all.end(), worker->latencies.begin(), worker->latencies.end());
    staleReads += worker->staleReads;
  }
  std::sort(all.begin(), all.end());
  std::fprintf(stderr,
               "clients=%d ops=%zu throughput=%.1f ops/s p50=%.1f ms p95=%.1f ms p99=%.1f ms "
               "stale_reads=%ld stuck_clients=%d\n",
               clients, all.size(), static_cast<double>(all.size()) / measureSeconds, percentile(all, 0.50),
               percentile(all, 0.95), percentile(all, 0.99), staleReads, clients - finished.load());
  if (!pids.empty()) {
    std::fprintf(stderr, "clients=%d killed_node=%d ops_after_kill=%ld\n", clients, killed,
                 completed.load() - completedAtKill);
  }
  _exit(0);  // detached threads may still be inside a blocking RPC
}

// A node is the leader if it accepts a write.
static int findLeader(const std::string& config, int nodes) {
  MprpcConfig nodeConfig;
  nodeConfig.LoadConfigFile(config.c_str());
  for (int i = 0; i < nodes; ++i) {
    const std::string node = "node" + std::to_string(i);
    raftServerRpcUtil server(nodeConfig.Load(node + "ip"),
                             static_cast<short>(std::atoi(nodeConfig.Load(node + "port").c_str())));
    raftKVRpcProctoc::PutAppendArgs args;
    args.set_key("probe");
    args.set_value("probe");
    args.set_op("Put");
    args.set_clientid("probe-" + std::to_string(i));
    args.set_requestid(1);
    raftKVRpcProctoc::PutAppendReply reply;
    if (server.PutAppend(&args, &reply) && reply.err() == OK) return i;
  }
  return -1;
}

// Time from SIGKILL of the leader until the next write succeeds.
static int runFailover(const std::string& config, const std::vector<pid_t>& pids) {
  alarm(30);  // give up if the cluster never recovers
  Clerk client;
  client.Init(config);
  for (int i = 0; i < 20; ++i) client.Put("warmup", std::to_string(i));

  const int leader = findLeader(config, static_cast<int>(pids.size()));
  if (leader < 0) {
    std::fprintf(stderr, "failover_error=no_leader\n");
    return 1;
  }
  const auto start = SteadyClock::now();
  kill(pids[leader], SIGKILL);
  usleep(10 * 1000);  // let the process die so it cannot answer the next write
  client.Put("after", "failover");
  std::fprintf(stderr, "failover_ms=%.0f\n", elapsedMs(start));
  return 0;
}

int main(int argc, char** argv) {
  signal(SIGPIPE, SIG_IGN);  // writing to a killed node must fail, not terminate the client
  const std::string mode = argc > 1 ? argv[1] : "";
  if (mode == "load" && (argc == 6 || argc == 9)) {
    std::vector<pid_t> pids;
    for (int i = 6; i < argc; ++i) pids.push_back(std::atoi(argv[i]));
    return runLoad(argv[2], std::atoi(argv[3]), std::atoi(argv[4]), std::atoi(argv[5]), pids);
  }
  if (mode == "failover" && argc == 6) {
    return runFailover(argv[2], {std::atoi(argv[3]), std::atoi(argv[4]), std::atoi(argv[5])});
  }
  std::fprintf(stderr, "usage: bench_client load|failover <config> ...\n");
  return 2;
}
