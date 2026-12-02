# P2Place

A Dynamo-inspired, decentralized collaborative pixel canvas in C++20 (TCSS 558).
Peers form a mesh, replicate canvas regions with quorum writes, detect failures,
and recover replicas. Strategies A/B/C differ in how replicas are placed and repaired.

## Prerequisites

- Linux (WSL Ubuntu works), CMake ≥ 3.22, a C++20 compiler, Python 3.10+
- Run every command below **from the repository root**

## Build

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure   # optional
```

Full verification (build, CTest, Python live suites, dashboard tests):

```bash
./verify_all.sh           # full suite, including long and cluster tests
./verify_all.sh --quick   # skip long adversarial and pre-started-cluster tests
```

## Demo (live churn painting)

Starts 4 nodes, paints a centered 128×128 image, admits node 5 at 35% progress,
and crashes node 4 at 70%:

```bash
python3 tests/paint_image_live_demo_center50_churn.py \
  --image "godzilla_vs_ghidorah_256_pixels (1).json" \
  --duration 60 \
  --strategy A
```

Watch the `[EVENT]` / `[CHURN]` lines in the terminal. Per-run logs go to
`paint_demo_runs/<timestamp>/` (`events.csv`, `pixels_sent.csv`, node logs).
Use `--dry-run` to preview the plan without starting nodes; `--strategy B` or `C`
to demo the adaptive strategies.

## Web UI (interactive canvas)

Terminal 1 — start a peer with the browser channel on port 9001:

```bash
./build/bin/p2place-peer --id 1 --port 9000 --ws-port 9001
```

Terminal 2 — serve the static UI:

```bash
python3 -m http.server 8080 --directory webUI
```

Open <http://localhost:8080/> in Chrome or Edge. The page connects to
`ws://<page-hostname>:9001` by default; use `?ws=9001` to set the port or
`?ws_url=ws://<host>:9001` for a full override (useful if WSL port forwarding
does not expose `localhost`). Draw with the mouse and use **Refresh Canvas** to
request a fresh snapshot. Multiple tabs — or browsers connected to any peer's
WebSocket port — share the canvas; status text shows reconnects.

## Read the results

Every run folder has a `summary.json`. Key fields:

| Field | Meaning |
|---|---|
| `attempts`, `acked`, `failed`, `success_pct` | Workload outcome |
| `latency_ms_acked_avg` | Mean ACKed PUT latency (A/B; the dashboard derives it from `runner_operations.csv` for B/C) |
| `verification_immediate.missing` | Pixel mismatches right after the workload |
| `verification_after_settle.missing` | Mismatches after recovery/settle |
| `verification_comparison.net_mismatch_reduction` | Improvement between checkpoints |
| `planned_faults`, `executed_faults` | Fault schedule vs what actually ran |

Quick comparison:

```bash
python3 - <<'PY'
import json
for s in ("A", "B"):
    d = json.load(open(f"experiments/results/ab_stress600/{s}/summary.json"))
    print(f"{s}: acked={d['acked']}/{d['attempts']} ({d['success_pct']:.1f}%) "
          f"avg={d['latency_ms_acked_avg']:.2f}ms "
          f"immediate={d['verification_immediate']['missing']} "
          f"settled={d['verification_after_settle']['missing']}")
PY
```

Raw evidence lives beside it: `runner_operations.csv` (per-attempt), `config.json`,
`fault_plan.json`, `metrics/`, `replication_summary.csv`, `placement_snapshots.jsonl`,
and `*.log`. The B/C exporter additionally writes `region_replication_events.csv`,
`node_replication_timeline.csv`, `replica_backfill_events.csv`, and per-boot metrics.

## Experiments

Both experiments run real 10-node clusters using `build/bin/p2place-peer`.
Each run takes roughly 12–20 minutes; keep the terminal open.

### 1. Strategy A vs B (10-node targeted stress, 600 s workload)

```bash
python3 -u experiments/run_experiment_A_vs_B.py \
  --strategy A \
  --nodes 10 \
  --seconds 600 \
  --seed 43 \
  --rate 16 \
  --workers 12 \
  --churn-profile stress50-spread \
  --targeted-write-percent 92 \
  --settle 120 \
  --out experiments/results/ab_stress600/A && \
python3 -u experiments/run_experiment_A_vs_B.py \
  --strategy B \
  --nodes 10 \
  --seconds 600 \
  --seed 43 \
  --rate 16 \
  --workers 12 \
  --churn-profile stress50-spread \
  --targeted-write-percent 92 \
  --settle 120 \
  --out experiments/results/ab_stress600/B
```

Results: `experiments/results/ab_stress600/A/` and `.../B/`.

### 2. Strategy B vs C (900 s aggressive repeated-fault experiment)

Run **B first**: it writes `scenario.json` (the shared region + owner pair). C must
reuse the same `--out-root` and `--seed` so both strategies face the identical fault.

```bash
python3 -u experiments/run_targeted_bc_900.py \
  --strategy B \
  --seed 712367 \
  --out-root experiments/results/bc_900_aggressive && \
python3 -u experiments/run_targeted_bc_900.py \
  --strategy C \
  --seed 712367 \
  --out-root experiments/results/bc_900_aggressive
```

Results: `experiments/results/bc_900_aggressive/seed712367/{B,C}/`.


## Package and view in the dashboard

The dashboard imports **ZIPs**, not folders. Bundle each pair of profiles:

```bash
cd experiments/results

python3 -m zipfile -c ab_stress600_dashboard.zip ab_stress600/A ab_stress600/B
python3 -m zipfile -c bc900_dashboard.zip bc_900_aggressive/seed712367/B bc_900_aggressive/seed712367/C
```

Each ZIP now contains one folder per profile (`A/summary.json`, `B/summary.json`, …).

1. Open `p2place_dashboard/index.html` in Chrome or Edge (works from `file://`).
2. Click **Import ZIP / JSON** and select the ZIP(s). Add both ZIPs if you want
   A/B and B/C profiles side by side; each folder with a `summary.json` becomes one profile.
3. Open the **Compare profiles** tab, select the runs, and compare success rate,
   latency, verification checkpoints, throughput, and replication N over time.

Profiles are saved in the browser (IndexedDB); nothing is uploaded. To use the
optional **Load example profiles** button, serve the folder instead:
`cd p2place_dashboard && python3 start_server.py` → `http://localhost:8080`.

> Keep seed, workload, duration, node count, and fault plan identical between
> strategies — otherwise the comparison is not fair.
