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
python3 tests/paint_image_live_demo_fullscreen_churn_no_pause. \
  --image "godzilla_vs_ghidorah_256_pixels (1).json" \
  --duration 60 \
  --strategy A
```

Watch the `[EVENT]` / `[CHURN]` lines in the terminal. Per-run logs go to
`paint_demo_runs/<timestamp>/` (`events.csv`, `pixels_sent.csv`, node logs).
Use `--dry-run` to preview the plan without starting nodes; `--strategy B` or `C`
to demo the adaptive strategies.

## Web UI (interactive canvas)

```bash
python3 -m http.server 8080 --directory webUI
```

Open <http://localhost:8080/> in Chrome or Edge. The page connects to
`ws://<page-hostname>:9001` by default; use `?ws=9001` 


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
