<p align="center">
  <img src="assets/logo.svg" width="88" height="88" alt="">
</p>

<h1 align="center">Raft Key-Value Store</h1>

<p align="center">
  <strong>Three servers, one copy of the truth</strong><br>
  A replicated key-value store in C++20. Break a server from the browser and watch the other two carry on.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/C%2B%2B-20-d9480f?style=flat-square" alt="C++20">
  <img src="https://img.shields.io/badge/Consensus-Raft-d9480f?style=flat-square" alt="Raft">
  <img src="https://img.shields.io/badge/RPC-Protobuf_+_muduo-d9480f?style=flat-square" alt="Protobuf and muduo">
  <img src="https://img.shields.io/badge/Storage-Skip_list-d9480f?style=flat-square" alt="Skip list">
  <img src="https://img.shields.io/badge/Run_with-Docker-d9480f?style=flat-square" alt="Docker">
</p>

<p align="center">
  <a href="#preview">Preview</a> ·
  <a href="#features">Features</a> ·
  <a href="#how-it-flows">How it flows</a> ·
  <a href="#performance">Performance</a> ·
  <a href="#running-it-locally">Running it locally</a> ·
  <a href="#limitations">Limitations</a>
</p>

---

## Preview

<a href="assets/console.jpg"><img src="assets/console.jpg" width="100%" alt="The web console after freezing one server: the other two keep the data"></a>

<table>
  <tr>
    <td width="50%" align="center" valign="top">
      <a href="assets/history.jpg"><img src="assets/history.jpg" width="100%" alt="The same requests recorded on all three servers"></a><br>
      <b>Every server keeps the same history</b>
    </td>
    <td width="50%" align="center" valign="top">
      <a href="assets/skiplist.jpg"><img src="assets/skiplist.jpg" width="100%" alt="The skip list with the search path to one key"></a><br>
      <b>The skip list, and the path to a key</b>
    </td>
  </tr>
</table>

<details>
<summary>Speed test and phone layout</summary>

<table>
  <tr>
    <td width="50%" align="center" valign="top">
      <a href="assets/speed.jpg"><img src="assets/speed.jpg" width="100%" alt="Live load test with requests saved per second"></a><br>
      <b>Load test from the page</b>
    </td>
    <td width="50%" align="center" valign="top">
      <a href="assets/mobile.jpg"><img src="assets/mobile.jpg" width="60%" alt="The three servers on a phone"></a><br>
      <b>On a phone</b>
    </td>
  </tr>
</table>

</details>

Screenshots use sample data.

---

## Features

### Replication with Raft

- **Leader election.** Randomised 300 to 500 ms timeouts.
- **Fast replication.** One thread per follower sends new entries at once instead of waiting for the heartbeat.
- **Reads through the log,** like writes, so a deposed leader cannot answer from old data.
- **Snapshots.** The log is compacted once it grows past a threshold, and slow followers receive the snapshot.

### Storage and RPC

- **Skip list** as the storage engine, with `Put`, `Get` and `Append`.
- **Custom RPC** over TCP: length-prefixed Protobuf frames on muduo, with socket timeouts.
- **Client library** that finds the leader and retries without applying a write twice.

### A web console anyone can follow

- **Live, not simulated.** State, history and keys are read from the running processes.
- **Real faults.** Freeze (`SIGSTOP`), wake, or shut down (`SIGKILL`) any server.
- **Plain words.** "In charge" and "Backup" instead of leader and follower.
- **No build step.** Plain HTML, CSS and JavaScript; a Python standard-library gateway speaks the project's RPC.

---

## How it flows

```mermaid
sequenceDiagram
    autonumber
    actor U as You
    participant L as Leader
    participant F as Two followers
    participant S as Skip list

    U->>L: Put / Get / Append
    L->>F: AppendEntries
    F-->>L: Stored
    L->>S: Apply
    L-->>U: Reply
    L->>F: Commit index
```

## Tech stack

| Layer | Technology | Where |
| :--- | :--- | :--- |
| Consensus and KV server | C++20, Raft | `src/raftCore` |
| RPC | Protocol Buffers, muduo, TCP | `src/rpc` |
| Storage | Skip list | `src/skipList` |
| Client | C++ library | `src/raftClerk` |
| Coroutines | Own fiber scheduler | `src/fiber` |
| Web console | Python, HTML, CSS, JavaScript | [`web/`](web/README.md) |
| Benchmarks and crash tests | Docker | `bench/` |

## Performance

Three nodes in one container over loopback on an Apple Silicon Mac, 50% Put and 50% Get, 30 s per run.
"Before" is the imported base code.

| Clients | ops/s before | ops/s after | p99 before | p99 after |
|---:|---:|---:|---:|---:|
| 1 | 42 | 1,513 | 35.6 ms | 2.1 ms |
| 4 | 167 | 2,274 | 35.3 ms | 5.1 ms |
| 16 | 167 | 2,484 | 154.2 ms | 8.0 ms |
| 64 | 167 | 2,261 | 726.3 ms | 43.8 ms |

- Median leader failover is 375 ms over 20 `kill -9` trials (363 ms before).
- No stale reads in 5 runs that killed the leader under load.

Full numbers and conditions: [bench/RESULTS.md](bench/RESULTS.md).

---

## Running it locally

Only Docker is required.

### Web console

```bash
docker build -f web/Dockerfile -t kv-console .
```

```bash
docker run --rm --init -p 127.0.0.1:8787:8080 kv-console
```

Open <http://localhost:8787>. The servers need about 10 seconds to start.

### Benchmark and crash tests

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
- The web console has no authentication. Keep it bound to `127.0.0.1`.
