# P2Place Experiment Lab

A fully local, browser-based dashboard for P2Place distributed-systems experiments.

## Start

1. Extract `p2place_experiment_lab.zip`.
2. Open `index.html` in Chrome or Edge.
3. Click **Import ZIP / JSON**, and select one or several experiment ZIPs. Each experiment folder with its own `summary.json` becomes one profile; a ZIP containing multiple experiment folders creates multiple profiles.
4. Navigate the analysis tabs and use **Compare profiles** to compare Strategy A/B/C results.
5. Profiles are saved automatically to your browser's IndexedDB storage. Use **Export profile JSON** for portability.

No internet connection or backend is required. Charting and ZIP parsing libraries are bundled.

**Day / night theme:** the header button toggles between night mode (default) and day mode. Charts, tables, notices and controls are themed together, and the choice is remembered in this browser. Clearing browser storage returns the dashboard to night mode.

**Example data:** Two user-provided Strategy A ZIPs are bundled under `examples/`. For the **Load example profiles** button, run `python3 start_server.py` (or serve the extracted directory through `python3 -m http.server 8080`) and visit `http://localhost:8080`. Otherwise you can simply import those example ZIPs with the Import button, even from `file://`.

## Recognized fields

- `summary.json`: metrics, metadata, **dual verification checkpoints** (`verification_immediate`, `verification_after_settle`, `verification_comparison`), and final placement. The legacy `verification` field is shown as "Final verification (legacy)" when the after-settle checkpoint is absent and is never duplicated into the immediate checkpoint.
- `config.json`, `fault_plan.json`: experiment settings and planned events
- `runner_operations.csv`: per-attempt timestamp, destination, latency, result, error
- `metrics/*/operations_node*.csv`: per-peer operations (kept separate from runner attempts)
- `metrics/*/peer_health_node*.csv`: peer observation events (time is reporter-local)
- `metrics/*/policy_node*.csv`: adaptive policy observations
- `replication_summary.csv`: 1 Hz cluster replication timeline (n2/n3/n4 regions, desired/assigned copies, under-assigned regions)
- `node_replication_timeline.csv`: 1 Hz per-node assignments (assigned regions, N buckets, membership, health)
- `region_replication_events.csv`: per-region N events (initial snapshot + n_change + placement_change; authority-accepted state only)
- `placement_snapshots.jsonl`: committed placement versions (members, generation, fingerprint)
- `replica_backfill_events.csv`: backfill completions/failures
- `*.state`: saved balanced partition placement generation and membership
- `*.log`: log sizes and selected membership/departure warnings (not whole logs stored)

## Graphs & interpretation

- Overview: 5 KPIs (write availability, immediate verification, post-recovery verification, failed writes, latency), ACK timeline, throughput, latency, failure categories, phase-by-phase performance
- **Verification comparison**: two-step checkpoint chart (after workload vs after recovery), net mismatch reduction in comparisons, same-sample pairing note, and quality flags (read failures, zero sample, incomplete reader coverage). `missing` counts failed pixel-reader comparisons against reader snapshots — it is not a count of permanently lost pixels, and the two checkpoints are never merged into one.
- Fault timeline: scheduled online/offline state with timestamps and timing drifts
- Latency: histogram, percentiles, P95 by destination, temporal response
- Nodes & health: per-node ACK ratio, workload counts, observed health transitions and scores
- Placement: generations, membership matrix, desired vs confirmed replicas, policy risk, log flags
- **Replication N**: cluster N distribution over time (stacked n2/n3/n4), desired vs assigned copies with under-assigned regions, per-node assigned regions, 256-region × time heatmap, per-region N(t) step chart, and backfill events — all reconstructed from the canonical event stream
- Compare: multiple strategy/seed runs, success, tail latency, time series, throughput, errors, normalized progress, **verification checkpoints** (immediate vs post-recovery mismatches, sample size, reader count, net reduction), comparative table
- Data & export: raw config, all raw verification records (immediate / after-settle / comparison / legacy alias), error samples, JSON profile export and phase CSV

## Research caveats

The uptime chart shows the **scheduled** node state, not measured network reachability. Peer-health event timestamps are local to each reporting process and may not share the same absolute origin across restarts. Percentiles are calculated from runner-acknowledged writes; they do not include failed calls. If only summary data is available, charts with no operation records will be empty. Verification `missing` counts failed pixel-reader comparisons (sampled coordinates × checked reader snapshots), not unique pixels; a reduction to zero shows post-write convergence in the checked readers, not proof of global replica convergence or permanent data-loss claims. For a fair strategy comparison, keep seed, workload, duration, number of nodes and fault plan the same.

All analysis runs in the browser. No uploads are sent to any server. Browser storage may be cleared by incognito mode, browser resets, or storage cleanup.
