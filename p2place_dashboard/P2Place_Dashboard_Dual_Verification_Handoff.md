# P2Place Dashboard — Display Immediate vs. Post-Recovery Verification

## Objective

Update the existing `p2place_dashboard` (locate its actual project folder and components) so that experiment-profile views and A/B comparison views show **both** verification checkpoints emitted by the updated `experiments/run_experiment.py`.

**Example from a real Strategy B run (`B_10_seed43_timeline_v2`):**

- Immediately after the 600-second PUT workload: **189 pixel-node mismatches**.
- After the 60-second recovery/anti-entropy period: **0 pixel-node mismatches**.
- Write availability: **100% (14,400 / 14,400 ACKs)**.

The goal is to demonstrate **write availability vs. post-write convergence**, without describing mismatches as permanently lost pixels.

## Source of truth: `summary.json`

The updated Python runner writes these top-level fields:

```json
{
  "verification_immediate": {
    "sampled_pixels": 1500,
    "checked_nodes": [1, 2, 3],
    "missing": 189,
    "read_failures": [],
    "examples": [],
    "elapsed_since_writes_s": 1.2
  },
  "verification_after_settle": {
    "sampled_pixels": 1500,
    "checked_nodes": [1, 2, 3],
    "missing": 0,
    "read_failures": [],
    "examples": [],
    "elapsed_since_writes_s": 60.4
  },
  "verification_comparison": {
    "same_sample": true,
    "requested_settle_s": 60,
    "immediate_missing_comparisons": 189,
    "followup_missing_comparisons": 0,
    "net_mismatch_reduction": 189,
    "note": "Counts are pixel-reader comparisons, not necessarily unique pixels. A reduction does not prove every copy converged."
  },
  "verification": {
    "sampled_pixels": 1500,
    "checked_nodes": [1, 2, 3],
    "missing": 0,
    "read_failures": [],
    "examples": []
  }
}
```

The values `1.2` and `60.4` are illustrative elapsed times. **Do not hardcode any of the example numbers.** `verification` is a compatibility alias of the **after-settle** result. Do not count this alias as a third verification event. The two verification calls sample the **same deterministic set of acknowledged PUTs**, but compare each pixel against up to three separate reader-node snapshots.

## Required dashboard changes

1. **Profile summary cards:** Replace/augment the single `Verification missing` card with two adjacent metrics:
   - `Immediate verification` / **189** / `Pixel-node mismatches`.
   - `After 60s recovery` / **0** / `Pixel-node mismatches`.
   - Show supporting text `1,500 sampled pixels × 3 checked nodes`, when data supports it. Calculate reader count from `checked_nodes` (and warn if `read_failures` are nonempty). Do **not** imply 189/1500 is the mismatch fraction: with 3 valid reader snapshots, 1,500 sampled coordinates produce up to **4,500 pixel-node comparisons**.
   - Optionally show `189 fewer mismatches` / `reduced to zero in checked readers`, but **not** “189 unique pixels recovered” or “0 data loss across cluster.”
2. **Verification section:** Add a simple two-step comparison chart or two numeric cards. Label check times: `After workload` and `After recovery (≥60s)` using `elapsed_since_writes_s` if available, otherwise `requested_settle_s` for a *requested* recovery time. Never invent exact actual timestamps.
3. **A/B compare mode:** Show both columns for A and B: immediate mismatches, post-recovery mismatches, sample size, checked reader count, and write availability; keep the two checkpoints separate. For a useful derived comparison, `immediate_missing - after_settle_missing` is **net reduction in comparisons**, not unique recovered pixels.
4. **Profile importing:** Parse the new fields whenever `summary.json` is imported (ZIP, dropped files, directory, or existing supported formats). Keep raw summaries unchanged; adapt the display model so both checkpoints survive loading, refreshing, exporting, and comparisons.
5. **Backward compatibility:** Older profiles contain only `summary.verification`. Display it as `Final verification (legacy)`; show `Immediate verification: Not recorded` rather than duplicating the legacy result into both checkpoints. If the dual fields are present, prefer them. If `verification_after_settle` is absent but `verification` exists, show the latter as legacy final. Missing/invalid numbers must display `N/A`, **never zero**.
6. **Quality flags:** Show a warning if either checkpoint has `read_failures`, sampled count is zero, or reader coverage is incomplete. Do not label the verification “PASS” based solely on `missing === 0` when snapshot reads failed.
7. **Semantics/tooltips:** Explain: “The runner samples acknowledged writes and compares their expected colors against snapshots retrieved from each selected reader. `missing` counts failed pixel-reader comparisons; it does not establish permanent loss or complete replica convergence.”
8. **No backend changes needed:** The Python runner already writes the fields. **Do not** change the P2Place C++ replication behavior, ACK logic, fault schedule, or Python workload to implement this dashboard request.

## Suggested UI layout

```text
B_10_seed43_timeline_v2     Strategy B · Seed 43 · 10 nodes · 600s

Write availability        Immediate verification       After 60s recovery
100%                      189                          0
14,400/14,400 ACK         Pixel-node mismatches        Pixel-node mismatches
                          1,500 sampled pixels         1,500 sampled pixels
                          3 reader nodes               3 reader nodes

Verification comparison (same sampled acknowledged writes)
After workload     189  ━━━━━━━━━━━━━━━━━━━
After recovery       0
Net mismatch reduction: 189 comparisons
```

Use the dashboard's existing typography, colors, and chart library; do not add an unnecessary dependency.

## Implementation guidance

- First inspect the actual dashboard parser/state/card/compare components; update their existing data pipeline rather than creating a separate dashboard.
- Implement one shared normalization helper, e.g. `getVerificationStages(summary)`; return `immediate`, `afterSettle`, `legacyFinal`, and `comparison` with explicit `null` for unavailable stages.
- Treat `missing` as a **nonnegative integer**; preserve zero as valid. Handle missing `summary`, malformed JSON, partial results, and missing `checked_nodes` safely.
- Use `verification_comparison.same_sample` where available; do not claim a paired recovery comparison if it is false or absent. The raw checkpoint values can still be shown.
- Do not assume `sampled_pixels * checked_nodes.length` actual completed comparisons when `read_failures` exist. That total is the theoretical maximum for those requested reader snapshots.
- Dashboard metrics are **offline post-run data**; do not present the final after-settle result as available during the 600-second workload if only a partial log/CSV was imported.

## Tests / acceptance criteria

1. **New B profile:** Import a fixture with `immediate.missing=189`, `after_settle.missing=0`, `sampled_pixels=1500`, `checked_nodes=[1,2,3]`, `requested_settle_s=60` → cards show exactly those values; availability remains 100%.
2. **Legacy A profile:** Import a fixture with only `verification.missing=0` → display `Final verification (legacy): 0`, immediate `Not recorded`.
3. **Compare A/B:** New and legacy summaries can be compared without errors, duplicating results, or falsely showing missing fields as zero.
4. **Read failure:** `missing=0` plus `read_failures=[...]` must visibly warn that verification is incomplete.
5. **Zero sample:** `sampled_pixels=0` does not show a successful verification badge.
6. **Consistency:** All profile views, comparison charts, exports, and refreshed/imported views show the same data; no old `verification` field overwrites the new immediate stage.
7. Run existing lint/build/tests and include screenshots or a short local implementation report listing changed files.

## Deliverable

Implement these changes directly in `p2place_dashboard` (use its actual name/path), preserve existing experiments and charts, and report which components were changed. Do not manufacture data or alter experimental outcomes.
