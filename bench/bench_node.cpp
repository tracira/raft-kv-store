// One KV server process, so the benchmark script can kill a specific node.
// Usage: bench_node <id> <maxraftstate> <config file> <port>
#include <unistd.h>

#include <cstdlib>

#include "kvServer.h"

int main(int argc, char** argv) {
  if (argc != 5) return 2;
  int id = std::atoi(argv[1]);
  int maxRaftState = std::atoi(argv[2]);  // -1 disables snapshots
  short port = static_cast<short>(std::atoi(argv[4]));
  new KvServer(id, maxRaftState, argv[3], port);  // blocks forever
  pause();
}
