# Web console

A page for watching and poking a real 3-node cluster: leader and terms, log replication,
Put / Get / Append, the skip list, process faults and the load test.

From the repo root:

```bash
docker build -f web/Dockerfile -t kv-console .
```

```bash
docker run --rm --init -p 127.0.0.1:8787:8080 kv-console
```

Then open http://localhost:8787. The nodes take about 10 seconds to elect a leader.

| File | Role |
|---|---|
| `gateway.py` | Starts the nodes, serves the page, speaks the project's RPC protocol |
| `node.cpp` | One KV server plus a loopback status port |
| `static/` | The page (no build step, no external assets) |

The console itself only adds to the core code read-only accessors (`Raft::Inspect`, `KvServer::InspectData`,
`SkipList::for_each`) and an optional `onReady` callback. The published port is bound to 127.0.0.1;
the console has no authentication, so do not expose it.
