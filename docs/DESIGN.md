# Architecture Design: Curling Blade Select

## 1. Domain Problem

In championship curling, ice technicians pebble each sheet with warm water droplets before shaving the top of the droplets with precision scraper blades. Blade selection depends on bevel angle, steel hardness, ice surface temperature, pebble droplet size, and measured hog-to-hog stone glide time.

Candidate blade telemetry arrives across multiple rink sheets in uneven micro-batches, shuffled shard deliveries, or padded fixed-width slots. If scoring depends on batch boundaries, arrival order, sensor baseline offsets, or unmasked padding slots, different worker partitions recommend incompatible blades for the same ice condition.

## 2. Module Dependency Graph

The codebase is organized into seven physically isolated subpackages with a strict DAG:

1. `blade_cand_intake`: Leaf module. Validates raw blade records, drops non-finite readings and nicked/padding slots, enforces causal flood-session cutoffs (both the future-leakage upper bound and the stale pre-flood lower bound), and assigns deterministic shard IDs from `(rink_sheet, blade_sku, pass_seq)`.
2. `pebble_drag_norm`: Depends on `blade_cand_intake.contracts`. Computes anchor-centered two-pass scaling per metric so large baseline offsets do not degrade precision, with safe handling for empty sheets and zero-variance metrics.
3. `sheet_publish_gate`: Depends on `blade_cand_intake.contracts`. Pure policy evaluated at the selection entry point over the flood session's accumulated accepted records: decides per-sheet early publication (incomplete roster or incompatible ice band) vs. one merged board (full roster, compatible ice), and emits machine-readable reasons.
4. `sheet_shard_fold`: Depends on `blade_cand_intake.contracts` and `pebble_drag_norm.contracts`. Converts per-candidate scores and feature projections into fixed-point integer micro-drag units (`10^11`) for exact associative reduction across shards, deterministic tie-breaking Top-K ranking, and exact late-blade subtraction.
5. `curl_rank_step`: Depends on `sheet_shard_fold.contracts`. Accumulates fixed-point micro-batch ranking gradients, applies coordinate-wise clipping and periodic warm-restart step decay, fences updates by grooming generation, and discards staged buffers on rollback.
6. `frost_drift_gate`: Depends on `pebble_drag_norm.contracts` and `sheet_shard_fold.contracts`. Tracks arena humidity frost buildup across batches, computes max-shifted exponential sheet weights immune to extreme logit overflow/underflow, quarantines frosted outlier sheets, and fences state by grooming version. Also exposes a pure `assess_fold` that evaluates quarantine and sheet weights under an explicit pinned baseline without mutating gate state.
7. `rink_epoch_store`: Depends on `sheet_shard_fold.contracts` and `curl_rank_step.contracts`. Persists `rink_generations`, `blade_rank_commits`, `withdrawn_blades`, `session_accepted`, and `session_pins` in SQLite WAL with `BEGIN IMMEDIATE` optimistic generation locks, idempotent batch-key replay/conflict checks, late withdrawal recording, and atomic generation rollback.
8. `blade_parity_bench`: Depends on all six domain modules. Verifies six-mode parity, runs rollback and withdrawal fault-replay checks, and measures `tracemalloc` peak memory scaling.

## 3. Numerical and Concurrency Invariants

- **Exact Associative Aggregation**: Scaling normalized feature scores into `10^11` integer micro-drag units and reducing in canonical key order ensures identical Top-K rankings and digest hashes across single-item, micro-batch, full-batch, shuffled, sharded, and padded execution.
- **Anchor-Centered Scaling**: Computing sample-minimum anchors before accumulating shifted deltas preserves variance and z-score accuracy even when sensor baselines are shifted by `10^9`.
- **Safe Sheet Weighting**: Subtracting the maximum sheet logit prior to exponentiation prevents overflow on extreme positive logits and avoids zero-sum division on extreme negative logits.
- **Cross-Module Rollback Fencing**: Rolling back `rink_epoch_store` to an earlier grooming generation atomically restores weights and generation fences across `pebble_drag_norm`, `sheet_shard_fold`, `curl_rank_step`, and `frost_drift_gate`, wiping any staged gradients or post-target drift records.
- **Session-Pinned Scoring Context**: Within one flood session, boards are scored with the ranking weights and frost humidity baseline pinned at the session's first commit (persisted in `session_pins`). The per-batch learning path (gradient step, humidity EMA) evolves independently and never retroactively moves a published board.
- **Session Union Determinism**: Every committed batch's accepted records are persisted in `session_accepted` inside the same `BEGIN IMMEDIATE` transaction. The published board is a pure function of the session's received record set (canonically sorted, deduplicated), the pinned context, and the publish policy — so shuffled arrivals, arbitrary batch splits, and crash-resume replays reproduce the full-batch precise ranking exactly.
- **Sheet-Local Isolation in Per-Sheet Mode**: When the gate decides `per_sheet`, each active sheet's board is normalized under a sheet-local profile with unit sheet weight. A sheet's board therefore depends only on that sheet's own received records; late or cold-sheet telemetry from other sheets cannot change its ranks or scores (no crosstalk). Merged mode is the only mode that uses a session-wide profile and frost sheet weights, and it is entered only when the roster is complete and all active sheets share one ice band.

## 4. Phase-2 Extension Hooks

1. **Federated Multi-Arena Sync**: `RinkEpochStore` can expose a read-only generation snapshot export method for cross-venue weight replication without altering the core SQLite WAL schema.
2. **Blade Edge Wear Telemetry**: `BladeCandidate` reserves an optional metadata extension point for blade sharpening cycles and cumulative linear meters shaved.
3. **Async Sheet Telemetry Streaming**: `BladeSelectPipeline.select_batch` is stateless per batch key once persisted, allowing a future asynchronous queue consumer to invoke it directly.
