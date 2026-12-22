# Raft Key-Value Store in C++20

A replicated in-memory key-value store. A 3-node cluster uses Raft for leader election and log replication, communicates over a custom RPC layer built on Protocol Buffers, muduo and TCP, and applies committed entries to a skip list.

## Results

3 nodes on one machine over loopback, 50% Put and 50% Get, 30 s measured per run.

| Clients | ops/s before | ops/s after | p99 before | p99 after |
|---:|---:|---:|---:|---:|
| 1 | 42 | 1,513 | 35.6 ms | 2.1 ms |
| 4 | 167 | 2,274 | 35.3 ms | 5.1 ms |
| 16 | 167 | 2,484 | 154.2 ms | 8.0 ms |
| 64 | 167 | 2,261 | 726.3 ms | 43.8 ms |

- Median leader failover is 375 ms over 20 `kill -9` trials. It was 363 ms before, since it mostly depends on the 300 to 500 ms election timeout.
- No stale reads in 5 runs that killed the leader under load.

Full numbers and test conditions are in [bench/RESULTS.md](bench/RESULTS.md).

## Performance and correctness work

- **Replication:** one thread per follower sends new entries immediately instead of waiting for the 25 ms heartbeat.
- **Apply:** committed entries are applied on notification instead of 10 ms polling.
- **Request handling:** server replies are asynchronous, so IO threads no longer block while waiting for commit.
- **RPC:** length-prefixed frames in both directions, one call at a time per connection, 2 s socket timeouts.
- **Bug fixes:** conflicting log suffix not truncated, wrong follower commit index, assert on entries already covered by a snapshot, snapshot file read cut off at the first space, keys restored as values, busy loop in the election timer.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|Put / Get RPC| L[Leader<br>KvServer + Raft]
    L -->|AppendEntries| F1[Follower]
    L -->|AppendEntries| F2[Follower]
    L -->|apply committed entries| S[(Skip list)]
```

Reads and writes both go through the Raft log. Every node applies committed entries to its own skip list.

| Path | Contents |
|---|---|
| `src/raftCore` | Raft node, key-value server, persistence |
| `src/rpc` | RPC channel and provider |
| `src/skipList` | Storage engine |
| `src/raftClerk` | Client library |
| `src/fiber` | Coroutine scheduler |
| `bench` | Docker benchmark and crash tests |

## Run

Requires Docker.

```bash
docker build -f bench/Dockerfile -t kv-bench .
```

```bash
docker run --rm kv-bench
```

For a shorter run:

```bash
docker run --rm -e CLIENTS=16 -e CHAOS_TRIALS=1 -e TRIALS=3 kv-bench
```

## Limitations

- Tested on a single machine only. Real network latency and network partitions are not covered.
- State is not fsynced and a restarted node loses its persisted state, so crashed nodes cannot safely rejoin.
- The stale-read check is a sanity check, not a linearizability proof.
- Every read goes through the log. ReadIndex and lease reads are not implemented.
- Client IDs come from an unseeded `rand()`, so separate client processes can collide.

## Credits

Built on [youngyangyang04/KVstorageBaseRaft-cpp](https://github.com/youngyangyang04/KVstorageBaseRaft-cpp).
