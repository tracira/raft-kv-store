// One KV server process for the web console. Besides the normal RPC port it listens on a
// loopback status port: every connection receives one JSON snapshot of this node, then closes.
// Usage: web_node <id> <maxraftstate> <config file> <rpc port> <status port>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <thread>

#include "kvServer.h"

static std::string jsonString(const std::string& s) {
  std::string out = "\"";
  for (unsigned char c : s) {
    if (c == '"' || c == '\\') {
      out += '\\';
      out += c;
    } else if (c < 0x20) {
      char buf[8];
      std::snprintf(buf, sizeof(buf), "\\u%04x", c);
      out += buf;
    } else {
      out += c;
    }
  }
  return out + "\"";
}

static std::string array(const std::vector<int>& values) {
  std::string out = "[";
  for (size_t i = 0; i < values.size(); ++i) out += (i ? "," : "") + std::to_string(values[i]);
  return out + "]";
}

static std::string describe(KvServer* server) {
  const RaftView v = server->InspectRaft(64);
  std::string out = "{\"term\":" + std::to_string(v.term) + ",\"votedFor\":" + std::to_string(v.votedFor) +
                    ",\"role\":" + std::to_string(v.role) + ",\"commit\":" + std::to_string(v.commitIndex) +
                    ",\"applied\":" + std::to_string(v.lastApplied) + ",\"last\":" + std::to_string(v.lastLogIndex) +
                    ",\"snapshot\":" + std::to_string(v.snapshotIndex) +
                    ",\"snapshotTerm\":" + std::to_string(v.snapshotTerm) + ",\"match\":" + array(v.matchIndex) +
                    ",\"next\":" + array(v.nextIndex) + ",\"log\":[";
  bool first = true;
  for (const auto& entry : v.tail) {
    Op op;
    op.parseFromString(entry.command());
    out += std::string(first ? "" : ",") + "{\"i\":" + std::to_string(entry.logindex()) +
           ",\"t\":" + std::to_string(entry.logterm()) + ",\"op\":" + jsonString(op.Operation) +
           ",\"k\":" + jsonString(op.Key) + ",\"v\":" + jsonString(op.Value) + ",\"c\":" + jsonString(op.ClientId) + "}";
    first = false;
  }
  out += "],\"data\":[";
  first = true;
  int total = 0;
  server->InspectData([&](const std::string& key, const std::string& value, int height) {
    if (++total > 128) return;  // the page draws the first 128 keys
    out += std::string(first ? "" : ",") + "{\"k\":" + jsonString(key) + ",\"v\":" + jsonString(value) +
           ",\"h\":" + std::to_string(height) + "}";
    first = false;
  });
  return out + "],\"keys\":" + std::to_string(total) + "}";
}

static void serveStatus(KvServer* server, int port) {
  const int listener = socket(AF_INET, SOCK_STREAM, 0);
  const int yes = 1;
  setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(port);
  address.sin_addr.s_addr = inet_addr("127.0.0.1");
  if (bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 || listen(listener, 16) != 0) {
    std::perror("status port");
    std::exit(1);
  }
  while (true) {
    const int fd = accept(listener, nullptr, nullptr);
    if (fd < 0) continue;
    const std::string body = describe(server);
    size_t sent = 0;
    while (sent < body.size()) {
      const ssize_t n = send(fd, body.data() + sent, body.size() - sent, MSG_NOSIGNAL);
      if (n <= 0) break;
      sent += n;
    }
    close(fd);
  }
}

int main(int argc, char** argv) {
  if (argc != 6) return 2;
  const int statusPort = std::atoi(argv[5]);
  new KvServer(std::atoi(argv[1]), std::atoi(argv[2]), argv[3], static_cast<short>(std::atoi(argv[4])),
               [statusPort](KvServer* server) { std::thread(serveStatus, server, statusPort).detach(); });
  pause();
}
