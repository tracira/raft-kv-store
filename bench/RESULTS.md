# Benchmark: before and after optimization

Run: `docker build -f bench/Dockerfile -t kv-bench . && docker run --rm kv-bench`

"Before" is the base code in the first commit. "After" is the current source.

## Conditions (same for both)

- 3-node cluster in one container (loopback network) on an Apple Silicon Mac, Docker Desktop, Ubuntu 22.04, 12 CPUs
- Release build, debug logging off, snapshot threshold 500 (same as `example/raftCoreExample`)
- 50% Put / 50% Get with small values, one key per client, 5 s warmup, 30 s measured
- Protobuf files regenerated inside the container

## Load

| Clients | ops/s before | ops/s after | p50 / p99 before (ms) | p50 / p99 after (ms) |
|---:|---:|---:|---:|---:|
| 1 | 41.7 | 1513 | 23.2 / 35.6 | 0.6 / 2.1 |
| 4 | 166.7 | 2274 | 22.9 / 35.3 | 1.6 / 5.1 |
| 16 | 166.7 | 2484 | 76.7 / 154.2 | 6.5 / 8.0 |
| 64 | 166.7 | 2261 | 360.8 / 726.3 | 28.5 / 43.8 |

All runs: 0 stale reads, 0 stuck clients, 3/3 nodes alive afterwards.

## Leader failover, idle cluster (20 trials)

Time from SIGKILL of the leader to the next successful write, including a 10 ms pause after the kill.

| | min | median | max |
|---|---:|---:|---:|
| before | 306 ms | 363 ms | 496 ms |
| after | 305 ms | 375 ms | 463 ms |

## Leader killed under load (after only, 5 runs, 16 clients)

Every run: 0 stale reads, 0 stuck clients, 2/3 nodes alive, about 40,000 operations completed after the kill.

## What changed

- One replication thread per follower sends new entries at once (before: only on the 25 ms heartbeat)
- Committed entries are applied on notification (before: polled every 10 ms)
- Server replies are asynchronous, so IO threads no longer block waiting for commit
- RPC: length-prefixed frames both ways, one call at a time per connection, 2 s socket timeouts
- Fixed: conflicting log suffix not truncated, follower commit index, assert on entries already in a snapshot,
  snapshot file read truncated at the first space, keys restored as values, election ticker busy loop

## Limits

- Not measured: multiple machines, real network latency, network partitions, restart of a killed node.
- One run per load level. The 1-client figure was 1704 ops/s in a shorter trial run and 1513 in the full run.
- State is not fsynced, and a restarted node still loses its persisted state.
- The stale-read check is a sanity check, not a linearizability proof.
- At the time of these runs client IDs came from unseeded `rand()` (since fixed); the load generator
  avoided collisions by using one process.
