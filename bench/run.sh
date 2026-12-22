#!/usr/bin/env bash
# 3-node cluster on one machine (loopback network). Runs inside the container.
#   MAXRAFTSTATE  snapshot threshold; 500 matches example/raftCoreExample, -1 disables snapshots
#   CLIENTS       concurrency levels to test
#   TRIALS        number of leader kills
#   CHAOS_CLIENTS concurrent clients for the leader-kill-under-load run
#   CHAOS_TRIALS  how many times to repeat that run
set -u
BIN=/src/bin
MAXRAFTSTATE=${MAXRAFTSTATE:-500}
CLIENTS=${CLIENTS:-"1 4 16 64"}
TRIALS=${TRIALS:-20}
CHAOS_CLIENTS=${CHAOS_CLIENTS:-16}
CHAOS_TRIALS=${CHAOS_TRIALS:-5}
PIDS=()

start_cluster() {
  rm -rf /tmp/cluster && mkdir -p /tmp/cluster && cd /tmp/cluster || exit 1
  : > test.conf
  PIDS=()
  local base=$((17000 + RANDOM % 1000 * 3))
  for i in 0 1 2; do
    "$BIN/bench_node" "$i" "$MAXRAFTSTATE" test.conf $((base + i)) > /dev/null 2> "node$i.err" &
    PIDS+=($!)
    sleep 1
  done
  sleep 12  # each node waits about 9 s before starting Raft
}

alive_nodes() {
  local count=0
  for pid in "${PIDS[@]}"; do
    [ -r "/proc/$pid/status" ] && ! grep -q '^State:.*Z' "/proc/$pid/status" && count=$((count + 1))
  done
  echo "$count"
}

stop_cluster() {
  kill -9 "${PIDS[@]}" 2> /dev/null
  wait 2> /dev/null
}

echo "maxraftstate=$MAXRAFTSTATE cpus=$(nproc)"
echo "== load: 50% Put / 50% Get, 5 s warmup, 30 s measured"
for clients in $CLIENTS; do
  start_cluster
  # stderr carries the result, stdout is library logging
  timeout 90 "$BIN/bench_client" load test.conf "$clients" 5 30 2>&1 > /dev/null | grep '^clients=' \
    || echo "clients=$clients FAILED"
  echo "  nodes_alive_after_run=$(alive_nodes)/3"
  grep -h -m3 -i -E 'terminate|exception|assert|what\(\)' node*.err | sed 's/^/  node: /'
  stop_cluster
done

echo "== load with the leader killed halfway: acknowledged writes must still be readable"
for trial in $(seq 1 "$CHAOS_TRIALS"); do
  start_cluster
  timeout 90 "$BIN/bench_client" load test.conf "$CHAOS_CLIENTS" 5 30 "${PIDS[@]}" 2>&1 > /dev/null | grep '^clients=' \
    || echo "clients=$CHAOS_CLIENTS FAILED"
  echo "  nodes_alive_after_run=$(alive_nodes)/3 (2 expected)"
  grep -h -m3 -i -E 'terminate|exception|assert|what\(\)' node*.err | sed 's/^/  node: /'
  stop_cluster
done

echo "== failover: kill the leader, time until the next write succeeds ($TRIALS trials)"
results=()
for trial in $(seq 1 "$TRIALS"); do
  start_cluster
  line=$(timeout 60 "$BIN/bench_client" failover test.conf "${PIDS[@]}" 2>&1 > /dev/null | grep '^failover_')
  echo "  trial=$trial ${line:-FAILED}"
  [[ $line == failover_ms=* ]] && results+=("${line#failover_ms=}")
  stop_cluster
done
if [ ${#results[@]} -gt 0 ]; then
  printf '%s\n' "${results[@]}" | sort -n | awk '
    { v[NR] = $1 }
    END {
      median = NR % 2 ? v[(NR + 1) / 2] : (v[NR / 2] + v[NR / 2 + 1]) / 2
      printf "failover: ok=%d min=%d ms median=%d ms max=%d ms\n", NR, v[1], median, v[NR]
    }'
fi
echo "failover_trials_failed=$((TRIALS - ${#results[@]}))"
