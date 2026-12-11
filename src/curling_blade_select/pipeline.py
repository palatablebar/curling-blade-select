"""End-to-end curling ice-scraper blade ranking pipeline and rollback coordinator."""

from __future__ import annotations

import json
from pathlib import Path
import threading
import time
from typing import Any, Mapping, Sequence

from curling_blade_select.blade_cand_intake.contracts import BladeCandidate, IntakeConfig
from curling_blade_select.blade_cand_intake.service import BladeCandidateIntakeService
from curling_blade_select.curl_rank_step.contracts import RankStepConfig
from curling_blade_select.curl_rank_step.service import CurlRankStepAccumulator
from curling_blade_select.frost_drift_gate.contracts import FrostGateConfig
from curling_blade_select.frost_drift_gate.service import FrostDriftGate
from curling_blade_select.pebble_drag_norm.contracts import NormConfig
from curling_blade_select.pebble_drag_norm.service import PebbleDragNormalizer
from curling_blade_select.rink_epoch_store.contracts import SessionPin
from curling_blade_select.rink_epoch_store.service import RinkEpochStore, compute_payload_digest
from curling_blade_select.sheet_publish_gate.contracts import (
    MODE_MERGED,
    MODE_PER_SHEET,
    PublishPolicyConfig,
)
from curling_blade_select.sheet_publish_gate.service import SheetPublishGate
from curling_blade_select.sheet_shard_fold.contracts import RankingWeights
from curling_blade_select.sheet_shard_fold.service import SheetShardFolder

_DEFAULT_SESSION_KEY = "default"


def load_default_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load default JSON configuration from config/defaults.json if present."""
    path = Path(config_path) if config_path is not None else Path(__file__).resolve().parents[2] / "config" / "defaults.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


class BladeSelectPipeline:
    """Coordinates intake, scaling, sharded reduction, ranking steps, frost gate, and WAL store.

    The selection entry point accumulates each flood session's accepted records in
    the WAL store, pins the session's scoring weights and frost baseline at the
    session's first commit, and lets the sheet publish gate decide per batch whether
    to publish per-sheet boards early (incomplete roster or incompatible ice) or one
    merged board (full roster, one ice band). Boards are a deterministic function of
    the session's received record set, so batch splits, shuffled arrivals, and
    crash-resume replays reproduce the full-batch precise ranking exactly.
    """

    def __init__(self, db_path: str = ":memory:", config: Mapping[str, Any] | None = None) -> None:
        cfg = dict(config) if config is not None else load_default_config()
        intake_cfg, norm_cfg = cfg.get("intake", {}), cfg.get("normalization", {})
        step_cfg, frost_cfg = cfg.get("ranking_step", {}), cfg.get("frost_gate", {})
        storage_cfg, publish_cfg = cfg.get("storage", {}), cfg.get("publish_gate", {})
        init_w = RankingWeights.from_dict(step_cfg.get("initial_weights", {}))
        self._default_top_k = int(cfg.get("default_top_k", 5))
        self._num_shards = int(cfg.get("default_shards", 4))
        self._lock = threading.RLock()

        self.intake = BladeCandidateIntakeService(
            IntakeConfig(
                num_shards=self._num_shards,
                min_bevel_deg=float(intake_cfg.get("min_bevel_deg", 10.0)),
                max_bevel_deg=float(intake_cfg.get("max_bevel_deg", 65.0)),
                min_hardness_hrc=float(intake_cfg.get("min_hardness_hrc", 45.0)),
                max_hardness_hrc=float(intake_cfg.get("max_hardness_hrc", 70.0)),
                min_ice_temp_c=float(intake_cfg.get("min_ice_temp_c", -12.0)),
                max_ice_temp_c=float(intake_cfg.get("max_ice_temp_c", -0.5)),
                min_pebble_mm=float(intake_cfg.get("min_pebble_mm", 0.2)),
                max_pebble_mm=float(intake_cfg.get("max_pebble_mm", 5.0)),
                min_hog_time_s=float(intake_cfg.get("min_hog_time_s", 8.0)),
                max_hog_time_s=float(intake_cfg.get("max_hog_time_s", 30.0)),
            )
        )
        self.normalizer = PebbleDragNormalizer(NormConfig(min_std_floor=float(norm_cfg.get("min_std_floor", 1e-12))))
        self.folder = SheetShardFolder(generation=0)
        self.stepper = CurlRankStepAccumulator(
            initial_weights=init_w,
            config=RankStepConfig(
                base_learning_rate=float(step_cfg.get("base_learning_rate", 0.08)),
                min_learning_rate=float(step_cfg.get("min_learning_rate", 0.01)),
                restart_period=int(step_cfg.get("restart_period", 4)),
                coordinate_clip=float(step_cfg.get("coordinate_clip", 0.35)),
            ),
        )
        self.frost_gate = FrostDriftGate(
            FrostGateConfig(
                max_frost_index=float(frost_cfg.get("max_frost_index", 3.5)),
                max_humidity_drift=float(frost_cfg.get("max_humidity_drift", 18.0)),
                softmax_temperature=float(frost_cfg.get("softmax_temperature", 1.0)),
            )
        )
        self.publish_gate = SheetPublishGate(
            PublishPolicyConfig(
                max_sheet_temp_spread_c=float(publish_cfg.get("max_sheet_temp_spread_c", 3.0)),
                expected_sheets=tuple(str(s) for s in publish_cfg.get("expected_sheets", ())),
            )
        )
        self.store = RinkEpochStore(db_path=db_path, initial_weights=init_w, busy_timeout_ms=int(storage_cfg.get("busy_timeout_ms", 5000)))
        self._session_accepted: dict[str, dict[tuple[str, str, int], BladeCandidate]] = {}
        self._session_pins: dict[str, SessionPin] = {}
        self._sync_from_store()

    def _sync_from_store(self) -> None:
        gen = self.store.current_generation()
        rec = self.store.get_generation(gen)
        if gen > 0 and rec is not None:
            self.normalizer.rollback_to_generation(gen)
            self.folder.rollback_to_generation(gen)
            self.stepper.rollback_to_generation(gen, restored_weights=rec.weights)
            self.frost_gate.rollback_to_generation(gen)
        self._reload_sessions()

    def _reload_sessions(self) -> None:
        """Rebuild in-memory session maps from the WAL store (startup and rollback)."""
        accepted: dict[str, dict[tuple[str, str, int], BladeCandidate]] = {}
        for entry in self.store.load_session_accepted():
            payload = json.loads(entry.payload_json)
            accepted.setdefault(entry.session_key, {})[entry.canonical_key()] = BladeCandidate(**payload)
        self._session_accepted = accepted
        self._session_pins = {pin.session_key: pin for pin in self.store.list_session_pins()}

    @staticmethod
    def _resolve_session(session_key: str | None, flood_window_start_ts: int | None) -> str:
        """Derive the flood-session key; a new flooding implicitly opens a new session."""
        if session_key:
            return str(session_key)
        if flood_window_start_ts is not None:
            return f"flood:{flood_window_start_ts}"
        return _DEFAULT_SESSION_KEY

    def close(self) -> None:
        """Close backing SQLite WAL connection."""
        with self._lock:
            self.store.close()

    def _build_boards(
        self,
        mode: str,
        union: tuple[BladeCandidate, ...],
        union_state: Any,
        board_frost: Any,
        pin: SessionPin,
        k: int,
        target_gen: int,
        withdrawn: Sequence[tuple[str, str, int]],
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Compute the publishable board(s) for the decided mode.

        Merged mode ranks the whole session union under the session-wide profile with
        pinned frost sheet weights. Per-sheet mode scores each active sheet under its
        own sheet-local profile with unit sheet weight, so one sheet's late telemetry
        can never move another sheet's ranks or scores.
        """
        if mode == MODE_MERGED:
            top = self.folder.select_top_k(
                union_state, k, board_frost.active_weights, board_frost.quarantined_sheets
            )
            items = [dict(choice.to_dict(), board_scope=MODE_MERGED) for choice in top]
            return {"mode": MODE_MERGED, "merged": items}, items

        if mode != MODE_PER_SHEET:
            return {"mode": mode, "sheets": {}}, []

        quarantined = set(board_frost.quarantined_sheets)
        by_sheet: dict[str, list[BladeCandidate]] = {}
        for cand in union:
            if cand.rink_sheet not in quarantined:
                by_sheet.setdefault(cand.rink_sheet, []).append(cand)
        sheet_boards: dict[str, list[dict[str, Any]]] = {}
        flat: list[dict[str, Any]] = []
        for sheet in sorted(by_sheet):
            _, sheet_norm = self.normalizer.fit_transform(
                by_sheet[sheet], rink_sheet=sheet, generation=target_gen
            )
            sheet_state = self.folder.fold_batch(
                sheet_norm, pin.weights, shard_id=0, generation=target_gen
            )
            if withdrawn:
                sheet_state = self.folder.retract_blades(sheet_state, sorted(withdrawn))
            top_sheet = self.folder.select_top_k(sheet_state, k, None, ())
            items = [dict(choice.to_dict(), board_scope=MODE_PER_SHEET) for choice in top_sheet]
            sheet_boards[sheet] = items
            flat.extend(items)
        return {"mode": MODE_PER_SHEET, "sheets": sheet_boards}, flat

    def select_batch(
        self,
        batch_key: str,
        raw_records: Sequence[BladeCandidate | Mapping[str, Any]],
        top_k: int | None = None,
        flood_cutoff_ts: int | None = None,
        expected_generation: int | None = None,
        withdrawn_keys: Sequence[tuple[str, str, int]] = (),
        session_key: str | None = None,
        flood_window_start_ts: int | None = None,
        expected_sheets: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Run full blade ranking workflow and commit deterministically to WAL store."""
        with self._lock:
            k = self._default_top_k if top_k is None else int(top_k)
            cur_gen = self.store.current_generation()
            exp_gen = cur_gen if expected_generation is None else int(expected_generation)
            session = self._resolve_session(session_key, flood_window_start_ts)
            intake_rep = self.intake.ingest(
                raw_records,
                flood_cutoff_ts=flood_cutoff_ts,
                num_shards=self._num_shards,
                flood_window_start_ts=flood_window_start_ts,
            )
            payload_digest = compute_payload_digest(
                {
                    "batch_key": batch_key,
                    "top_k": k,
                    "session_key": session,
                    "flood_cutoff_ts": flood_cutoff_ts,
                    "flood_window_start_ts": flood_window_start_ts,
                    "accepted": [item.to_dict() for item in intake_rep.accepted],
                    "withdrawn": [list(key) for key in sorted(set(withdrawn_keys))],
                }
            )
            commits_map = {c.batch_key: c for c in self.store.list_commits(include_rolled_back=False)}
            if batch_key in commits_map:
                prior = commits_map[batch_key]
                res = self.store.commit_batch(batch_key, payload_digest, exp_gen, self.stepper.weights, prior.fold_digest, prior.candidate_count, ())
                board = json.loads(prior.board_json) if prior.board_json else {}
                return {
                    "batch_key": batch_key,
                    "generation": res.commit.generation,
                    "idempotent_replay": res.idempotent_replay,
                    "session_key": board.get("session_key", session),
                    "publish_mode": board.get("publish_mode"),
                    "publish_decision": board.get("decision"),
                    "boards": board.get("boards"),
                    "fold_digest": res.commit.fold_digest,
                    "weights": res.generation_record.weights.to_dict(),
                    "board_weights": board.get("board_weights"),
                    "top_k": list(res.commit.top_k_items),
                    "session": board.get("session"),
                    "intake": intake_rep.summary_dict(),
                    "frost_gate": {
                        "quarantined_sheets": list(self.frost_gate.quarantined_sheets),
                        "baseline_humidity_pct": self.frost_gate.baseline_humidity_pct,
                    },
                }

            target_gen = cur_gen + 1
            saved_weights = self.stepper.weights
            saved_baseline = self.frost_gate.baseline_humidity_pct
            try:
                # Learning path (per committed batch, unchanged): batch profile, batch
                # fold, stateful frost evaluation, and one fenced gradient step.
                _, batch_norm = self.normalizer.fit_transform(intake_rep.accepted, generation=target_gen)
                _, batch_merged = self.folder.fold_by_shards(batch_norm, weights=saved_weights, generation=target_gen)
                all_withdrawn = set(self.store.list_withdrawn_keys(max_generation=cur_gen)) | set(withdrawn_keys)
                if all_withdrawn:
                    batch_merged = self.folder.retract_blades(batch_merged, sorted(all_withdrawn))
                self.frost_gate.evaluate_fold(batch_merged, grooming_version=target_gen)
                self.stepper.clear_staged()
                self.stepper.stage_fold_state(batch_merged, generation=cur_gen)
                step_out = self.stepper.apply_step(generation=cur_gen)

                # Board path (per flood session): union of every accepted record
                # received so far, scored under the session-pinned weights and frost
                # baseline, published per sheet or merged as the gate decides.
                session_map = self._session_accepted.setdefault(session, {})
                new_accepted = [c for c in intake_rep.accepted if c.canonical_key() not in session_map]
                union_map = dict(session_map)
                union_map.update((c.canonical_key(), c) for c in new_accepted)
                union = tuple(union_map[key] for key in sorted(union_map))

                pin = self._session_pins.get(session)
                pin_is_new = pin is None
                if pin is None:
                    pin = SessionPin(
                        session_key=session,
                        weights=saved_weights,
                        baseline_humidity_pct=saved_baseline,
                        pinned_generation=target_gen,
                        created_ts=int(time.time()),
                    )

                _, union_norm = self.normalizer.fit_transform(union, generation=target_gen)
                _, union_state = self.folder.fold_by_shards(union_norm, weights=pin.weights, generation=target_gen)
                if all_withdrawn:
                    union_state = self.folder.retract_blades(union_state, sorted(all_withdrawn))
                board_frost = self.frost_gate.assess_fold(
                    union_state, baseline_humidity_pct=pin.baseline_humidity_pct
                )
                decision = self.publish_gate.decide(
                    union,
                    session_key=session,
                    quarantined_sheets=board_frost.quarantined_sheets,
                    expected_sheets=expected_sheets,
                )
                boards, top_k_items = self._build_boards(
                    decision.mode, union, union_state, board_frost, pin, k, target_gen, sorted(all_withdrawn)
                )
                board_payload = {
                    "session_key": session,
                    "publish_mode": decision.mode,
                    "decision": decision.to_dict(),
                    "boards": boards,
                    "top_k": top_k_items,
                    "fold_digest": union_state.fold_digest,
                    "board_weights": pin.weights.to_dict(),
                    "session": {
                        "accepted_total": len(union),
                        "new_accepted": len(new_accepted),
                        "recovered": len(union) - len(new_accepted),
                    },
                }
                session_entries = [
                    (c.rink_sheet, c.blade_sku, c.pass_seq, json.dumps(c.to_dict(), sort_keys=True))
                    for c in new_accepted
                ]
                res = self.store.commit_batch(
                    batch_key,
                    payload_digest,
                    exp_gen,
                    step_out.weights,
                    union_state.fold_digest,
                    union_state.count,
                    top_k_items,
                    session_key=session,
                    session_entries=session_entries,
                    session_pin=pin if pin_is_new else None,
                    board_json=json.dumps(board_payload, sort_keys=True),
                )
            except Exception:
                self.normalizer.rollback_to_generation(cur_gen)
                self.folder.rollback_to_generation(cur_gen)
                self.stepper.rollback_to_generation(cur_gen, restored_weights=saved_weights)
                self.frost_gate.rollback_to_generation(cur_gen)
                raise

            session_map.update((c.canonical_key(), c) for c in new_accepted)
            if pin_is_new:
                self._session_pins[session] = pin
            if withdrawn_keys:
                self.store.record_withdrawal(batch_key, withdrawn_keys, expected_generation=res.commit.generation)
            return {
                "batch_key": batch_key,
                "generation": res.commit.generation,
                "idempotent_replay": res.idempotent_replay,
                "session_key": session,
                "publish_mode": decision.mode,
                "publish_decision": decision.to_dict(),
                "boards": boards,
                "fold_digest": union_state.fold_digest,
                "weights": step_out.weights.to_dict(),
                "board_weights": pin.weights.to_dict(),
                "weights_digest": step_out.weights_digest,
                "top_k": top_k_items,
                "session": board_payload["session"],
                "intake": intake_rep.summary_dict(),
                "frost_gate": board_frost.to_dict(),
            }

    def withdraw_blades(
        self,
        batch_key: str,
        withdrawn_keys: Sequence[tuple[str, str, int]],
        reason: str = "late_blade_retraction",
    ) -> dict[str, Any]:
        """Record late blade withdrawals and retract them from active shard state."""
        with self._lock:
            cur_gen = self.store.current_generation()
            inserted = self.store.record_withdrawal(batch_key, withdrawn_keys, cur_gen, reason=reason)
            digest = ""
            if self.folder.active_state is not None:
                digest = self.folder.retract_blades(self.folder.active_state, withdrawn_keys).fold_digest
            return {
                "generation": cur_gen,
                "withdrawn_inserted": inserted,
                "total_withdrawn": len(self.store.list_withdrawn_keys()),
                "active_fold_digest": digest,
            }

    def rollback_generation(self, target_generation: int) -> dict[str, Any]:
        """Atomically roll back ledger and fence all downstream stateful modules."""
        with self._lock:
            receipt = self.store.rollback_to_generation(target_generation)
            fenced = {
                "pebble_drag_norm_dropped": self.normalizer.rollback_to_generation(target_generation),
                "sheet_shard_fold_dropped": self.folder.rollback_to_generation(target_generation),
                "curl_rank_step_dropped": self.stepper.rollback_to_generation(target_generation, receipt.restored_weights),
                "frost_drift_gate_dropped": self.frost_gate.rollback_to_generation(target_generation),
            }
            self._reload_sessions()
            return {
                "receipt": receipt.to_dict(),
                "fenced_modules": fenced,
                "active_generation": self.store.current_generation(),
            }

    def inspect_state(self) -> dict[str, Any]:
        """Return complete observability snapshot across persistence and runtime modules."""
        with self._lock:
            commits = [item.to_dict() for item in self.store.list_commits()]
            sessions: dict[str, Any] = {}
            for key in sorted(self._session_accepted):
                pin = self._session_pins.get(key)
                sessions[key] = {
                    "accepted_total": len(self._session_accepted[key]),
                    "pinned": pin is not None,
                    "pinned_generation": pin.pinned_generation if pin is not None else None,
                    "board_weights": pin.weights.to_dict() if pin is not None else None,
                    "baseline_humidity_pct": pin.baseline_humidity_pct if pin is not None else None,
                }
            return {
                "generation": self.store.current_generation(),
                "journal_mode": self.store.journal_mode(),
                "weights": self.stepper.weights.to_dict(),
                "staged_gradients": self.stepper.staged_summary().to_dict(),
                "baseline_humidity_pct": self.frost_gate.baseline_humidity_pct,
                "quarantined_sheets": list(self.frost_gate.quarantined_sheets),
                "withdrawn_count": len(self.store.list_withdrawn_keys()),
                "commit_count": len(commits),
                "commits": commits,
                "sessions": sessions,
            }
