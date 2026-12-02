#!/usr/bin/env bash
# Full P2Place verification: build, CTest, Python offline/live tests,
# dashboard JavaScript tests, and tests against a pre-started 3-peer cluster.
#
# Usage: ./verify_all.sh [--quick] [--dry-run]
#   --quick    skip long adversarial suites and pre-started-cluster tests
#   --dry-run  print the commands without executing anything
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

PEER="$ROOT/build/bin/p2place-peer"
QUICK=0
DRY_RUN=0
for arg in "$@"; do
  case "$arg" in
    --quick) QUICK=1 ;;
    --dry-run) DRY_RUN=1 ;;
    -h|--help) sed -n '2,8p' "$0"; exit 0 ;;
    *) echo "Unknown option: $arg" >&2; exit 2 ;;
  esac
done

STAMP="$(date +%Y%m%d_%H%M%S)"
LOGDIR="${LOGDIR:-$ROOT/logs/verify_all_$STAMP}"
[ "$DRY_RUN" -eq 1 ] || mkdir -p "$LOGDIR"

PASS_LIST=()
FAIL_LIST=()
CLUSTER_PIDS=()

cleanup_cluster() {
  if [ "${#CLUSTER_PIDS[@]}" -gt 0 ]; then
    kill "${CLUSTER_PIDS[@]}" 2>/dev/null || true
    wait "${CLUSTER_PIDS[@]}" 2>/dev/null || true
    CLUSTER_PIDS=()
  fi
}
trap cleanup_cluster EXIT

section() {
  printf '\n==================== %s ====================\n' "$1"
}

run() {
  local name="$1" timeout_s="$2"
  shift 2
  section "$name"
  if [ "$DRY_RUN" -eq 1 ]; then
    echo "DRY: $*"
    PASS_LIST+=("$name")
    return 0
  fi
  local log="$LOGDIR/${name//[^A-Za-z0-9_.-]/_}.log"
  local rc
  if command -v timeout >/dev/null 2>&1; then
    timeout "$timeout_s" "$@" 2>&1 | tee "$log" | tail -n 40
    rc=${PIPESTATUS[0]}
  else
    "$@" 2>&1 | tee "$log" | tail -n 40
    rc=${PIPESTATUS[0]}
  fi
  if [ "$rc" -eq 0 ]; then
    PASS_LIST+=("$name")
    echo "PASS: $name"
  else
    FAIL_LIST+=("$name (exit $rc)")
    echo "FAIL: $name (exit $rc) — full log: $log"
  fi
}

start_cluster() {
  section "start 3-peer cluster (ports 9000/9010/9020 and 9001/9011/9021)"
  local dir="$LOGDIR/cluster"
  if [ "$DRY_RUN" -eq 1 ]; then
    echo "DRY: $PEER --id 1 --port 9000 --ws-port 9001 --state-file $dir/node1.state --metrics-dir $dir/metrics1"
    echo "DRY: $PEER --id 2 --port 9010 --ws-port 9011 --peers 1:127.0.0.1:9000 --state-file $dir/node2.state --metrics-dir $dir/metrics2"
    echo "DRY: $PEER --id 3 --port 9020 --ws-port 9021 --peers 1:127.0.0.1:9000 --state-file $dir/node3.state --metrics-dir $dir/metrics3"
    return 0
  fi
  mkdir -p "$dir" "$dir/metrics1" "$dir/metrics2" "$dir/metrics3"
  "$PEER" --id 1 --port 9000 --ws-port 9001 \
    --state-file "$dir/node1.state" --metrics-dir "$dir/metrics1" \
    >"$dir/node1.log" 2>&1 &
  CLUSTER_PIDS+=("$!")
  "$PEER" --id 2 --port 9010 --ws-port 9011 --peers 1:127.0.0.1:9000 \
    --state-file "$dir/node2.state" --metrics-dir "$dir/metrics2" \
    >"$dir/node2.log" 2>&1 &
  CLUSTER_PIDS+=("$!")
  "$PEER" --id 3 --port 9020 --ws-port 9021 --peers 1:127.0.0.1:9000 \
    --state-file "$dir/node3.state" --metrics-dir "$dir/metrics3" \
    >"$dir/node3.log" 2>&1 &
  CLUSTER_PIDS+=("$!")

  # Wait for the browser ports, then give membership admission time to settle.
  local p i up
  for p in 9001 9011 9021; do
    up=0
    for i in $(seq 1 60); do
      if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
        up=1
        break
      fi
      sleep 0.5
    done
    if [ "$up" -eq 0 ]; then
      echo "Port $p did not open; see $dir/node*.log" >&2
      tail -n 20 "$dir"/node*.log 2>/dev/null || true
      return 1
    fi
  done
  sleep 10
  return 0
}

# ---------------------------------------------------------------- build
section "build"
if [ "$DRY_RUN" -eq 1 ]; then
  echo "DRY: cmake -S . -B build"
  echo "DRY: cmake --build build -j$(nproc)"
else
  if ! cmake -S . -B build >"$LOGDIR/build.log" 2>&1; then
    echo "Configure failed; see $LOGDIR/build.log" >&2
    tail -n 40 "$LOGDIR/build.log" >&2
    exit 1
  fi
  if ! cmake --build build -j"$(nproc)" >>"$LOGDIR/build.log" 2>&1; then
    echo "Build failed; see $LOGDIR/build.log" >&2
    tail -n 60 "$LOGDIR/build.log" >&2
    exit 1
  fi
  echo "build OK"
fi

# ---------------------------------------------------------------- compiled tests
run "CTest: 24 C++ unit tests" 600 ctest --test-dir build --output-on-failure

# ---------------------------------------------------------------- offline python
run "offline: harness guardrails" 120 python3 tests/test_guardrails.py
run "offline: replication-N timeline reconstruction" 120 python3 tests/test_timeline_reconstruct.py

# ---------------------------------------------------------------- live python
run "live: lab06 join via seed-independent admission" 900 python3 tests/test_lab06_join_seed_independent.py
run "live: lab06 churn stress" 900 python3 tests/test_lab06_churn_stress.py --peer "$PEER" --pixels 32 --rounds 1
run "live: lab06 stale rejoin" 900 python3 tests/test_lab06_stale_rejoin.py
run "live: lab06 auto-remove revalidation" 900 python3 tests/test_lab06_auto_remove_stale.py
run "live: lab06 strategy B" 1800 python3 tests/test_lab06_strategy_b.py
run "live: strategy C" 1800 python3 tests/test_strategy_c.py
run "live: join via seed" 900 python3 tests/test_join_via_seed.py
run "live: ring election failover" 900 python3 tests/test_ring_election_live.py --peer "$PEER"
run "live: membership" 900 python3 tests/test_live_membership.py --peer "$PEER"
run "live: lab05 quorum" 900 python3 tests/test_lab05_live_quorum.py --peer "$PEER"
run "live: lab06 browser sync" 900 python3 tests/test_lab06_live_browser_sync.py --peer "$PEER"

# ---------------------------------------------------------------- long suites
if [ "$QUICK" -eq 0 ]; then
  run "long: strategy C blind-fault harness" 1800 python3 tests/test_strategy_c_blind.py --binary "$PEER"
  run "long: strategy C independent harness" 1800 python3 tests/test_strategy_c_independent.py --binary "$PEER"
  run "long: PUT buffer join 4->5" 1800 python3 tests/test_put_buffer_live.py join45 --peer "$PEER" --out "$ROOT/experiments/results/put_buffer/join45"
  run "long: PUT buffer crash 5->4" 1800 python3 tests/test_put_buffer_live.py crash54 --peer "$PEER" --out "$ROOT/experiments/results/put_buffer/crash54"
else
  echo "quick mode: skipping long adversarial suites"
fi

# ---------------------------------------------------------------- cluster tests
if [ "$QUICK" -eq 0 ]; then
  if start_cluster; then
    run "cluster: lab04 canvas sync" 600 python3 tests/test_lab04_canvas_sync.py
    run "cluster: lab04 all regions" 600 python3 tests/test_lab04_all_regions.py
    run "cluster: full canvas three nodes" 1200 python3 tests/test_full_canvas_three_nodes.py
    run "cluster: websocket protocol manual" 300 python3 tests/test_websocket_manual.py
  else
    FAIL_LIST+=("start 3-peer cluster")
  fi
  cleanup_cluster
else
  echo "quick mode: skipping pre-started-cluster tests"
fi

# ---------------------------------------------------------------- dashboard
if command -v node >/dev/null 2>&1; then
  run "dashboard: dual-verification JS tests" 120 node p2place_dashboard/verification_test.js
  run "dashboard: replication-timeline JS tests" 120 node p2place_dashboard/dashboard_test.js
else
  echo "SKIP: node not found; dashboard JS tests not run"
fi

# ---------------------------------------------------------------- summary
section "summary"
echo "PASSED: ${#PASS_LIST[@]}   FAILED: ${#FAIL_LIST[@]}"
for name in "${PASS_LIST[@]}"; do echo "  PASS $name"; done
for name in "${FAIL_LIST[@]}"; do echo "  FAIL $name"; done
[ "$DRY_RUN" -eq 1 ] && echo "DRY RUN: nothing was executed"
echo "Logs: $LOGDIR"
[ "${#FAIL_LIST[@]}" -eq 0 ]
