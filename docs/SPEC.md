# Technical Specification: Curling Blade Select

## 1. Data Contracts

### Candidate Telemetry Input
Each candidate blade measurement contains:
- `rink_sheet`: Rink sheet identifier (e.g., `sheet_a` .. `sheet_f`).
- `blade_sku`: Blade model identifier (e.g., `iceking_42_hrc60`).
- `pass_seq`: Integer resurfacing pass sequence number.
- `bevel_angle_deg`: Scraper blade bevel angle in degrees (`10.0..65.0`).
- `steel_hardness_hrc`: Rockwell C steel hardness (`45.0..70.0`).
- `ice_temp_c`: Ice surface temperature in Celsius (`-12.0..-0.5`).
- `pebble_mm`: Pebble droplet diameter in millimeters (`0.2..5.0`).
- `hog_time_s`: Hog-to-hog stone glide time in seconds (`8.0..30.0`).
- `measured_ts`: Measurement timestamp in integer epoch seconds.
- `humidity_pct`: Optional arena relative humidity percentage (`0.0..100.0`).
- `frost_index`: Optional sheet frost buildup index (`>= 0.0`).
- `is_padding`: Boolean flag marking fixed-batch padding slots.
- `blade_condition`: Condition label (`"ready"`, `"nicked"`, `"warped"`).

### Causal and Mask Filtering Rules
- Candidates with `is_padding=True` or `blade_condition != "ready"` are excluded prior to normalization.
- Candidates with non-finite floating-point fields (`NaN`, `+Inf`, `-Inf`) or out-of-range measurements are rejected and tallied in the intake report.
- When `flood_cutoff_ts` is provided, candidates with `measured_ts > flood_cutoff_ts` are excluded to prevent future resurfacing leakage.
- When `flood_window_start_ts` is provided, candidates with `measured_ts < flood_window_start_ts` are excluded as stale pre-flood ice inspections; they must not affect the current session's board. A new flooding therefore opens a new flood session (`flood:<flood_window_start_ts>` when no explicit `session_key` is given).

## 2. Numerical Precision & Ranking Rules

- **Two-Pass Anchor Scaling**: For each numeric feature, the canonical anchor is selected first, then centered deltas `(x - anchor)` are accumulated in exact `Decimal` precision to compute shift-invariant mean and population standard deviation. Empty batches return neutral zero stats; zero-variance features yield normalized score `0.0`.
- **Fixed-Point Micro-Drag Reduction**: Per-candidate composite scores and feature projections are quantized to `int` units scaled by `10^11`. Shard totals sum strictly as exact Python arbitrary-precision integers.
- **Deterministic Tie-Breaking**: Top-K ranking sorts candidates by `(-score_micro, blade_sku, rink_sheet, pass_seq)`.
- **Late Blade Withdrawal**: Withdrawing a `(rink_sheet, blade_sku, pass_seq)` key subtracts its exact integer contribution from the shard state and records the tombstone in `withdrawn_blades`.

### Flood-Session Publish Semantics
- Each flood session accumulates accepted records across batches in `session_accepted` (persisted atomically with each commit), and pins its scoring context in `session_pins` at the session's first commit: ranking weights and frost humidity baseline. Boards are always scored under the pinned context, so the board is a pure function of the session's received record set.
- At the selection entry point the publish gate decides per batch:
  - **`per_sheet` （先发榜）**: the session roster is incomplete (`expected_sheets` not all reported) or active sheets are ice-incompatible (max pairwise spread of per-sheet mean ice temperature above `publish_gate.max_sheet_temp_spread_c`). Each active sheet's board is normalized under a sheet-local profile with unit sheet weight, so one sheet's late telemetry cannot change another sheet's ranks or scores.
  - **`merged` （合榜）**: the roster is complete and all active sheets share one ice band. One session-wide normalization profile and frost sheet weights are applied; the merged board equals the full-batch precise ranking over the received set.
  - **`empty`**: no accepted records in the session yet.
- Quarantined sheets are excluded from all boards and from the spread computation; their exclusion is recorded in the decision reasons.
- For the same received record set, any batch split, arrival order, or crash-resume sequence yields identical decision, ranks, scores, and fold digest.

## 3. Persistence & Concurrency Specification

SQLite database configured with:
- `PRAGMA journal_mode=WAL`
- `PRAGMA synchronous=NORMAL`
- `PRAGMA foreign_keys=ON`

Tables:
- `rink_generations`: Tracks generation number, parent generation, active JSON weights, active digest, and creation timestamp.
- `blade_rank_commits`: Tracks unique `batch_key`, payload SHA-256 digest, generation number, candidate count, Top-K JSON summary, publish board payload, and status (`committed`, `rolled_back`).
- `withdrawn_blades`: Tracks `(batch_key, rink_sheet, blade_sku, pass_seq)` tombstones and generation number.
- `session_accepted`: Tracks every accepted record per flood session keyed by `(session_key, rink_sheet, blade_sku, pass_seq)`, so interrupted runs recover exactly the received set.
- `session_pins`: Tracks per-session pinned ranking weights and frost humidity baseline captured at the session's first commit.

Concurrency semantics:
- Every write runs inside `BEGIN IMMEDIATE`.
- Optimistic lock validates `expected_generation == current_generation`, raising `GenerationConflictError` on mismatch.
- Re-submitting an existing `batch_key` with an identical payload digest returns the cached commit (`idempotent_replay=True`).
- Re-submitting an existing `batch_key` with a different payload digest raises `BatchConflictError`.

## 4. Phase-2 Evolution Boundaries

- Cross-node distributed locking beyond single-node SQLite WAL is intentionally deferred to Phase 2.
- Custom blade geometry profiles (hollow-ground vs. flat-ground) can extend `BladeCandidate` without breaking existing `10^11` micro-drag contracts.
