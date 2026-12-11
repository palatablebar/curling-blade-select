"""Integration tests for session accumulation, publish gating, resume, and parity."""

from __future__ import annotations

import gc
import json
import tempfile
import tracemalloc
import unittest
from pathlib import Path

from curling_blade_select.blade_parity_bench import generate_curling_candidates
from curling_blade_select.http_api import BladeSelectDispatcher
from curling_blade_select.pipeline import BladeSelectPipeline
from curling_blade_select.rink_epoch_store.contracts import BatchConflictError


def _record(
    sheet: str,
    sku: str,
    seq: int,
    ice_temp: float = -4.0,
    ts: int = 1700000200,
    **overrides: object,
) -> dict[str, object]:
    rec: dict[str, object] = {
        "rink_sheet": sheet,
        "blade_sku": sku,
        "pass_seq": seq,
        "bevel_angle_deg": 36.0,
        "steel_hardness_hrc": 60.0,
        "ice_temp_c": ice_temp,
        "pebble_mm": 1.9,
        "hog_time_s": 14.8,
        "measured_ts": ts,
        "humidity_pct": 46.0,
        "frost_index": 0.6,
        "is_padding": False,
        "blade_condition": "ready",
    }
    rec.update(overrides)
    return rec


def _sheet_batch(sheet: str, temps: list[float], sku_tag: str = "blade") -> list[dict[str, object]]:
    return [
        _record(sheet, f"{sku_tag}_{sheet}_{idx}", idx, ice_temp=temp, ts=1700000200 + idx)
        for idx, temp in enumerate(temps, start=1)
    ]


class TestSplitBatchParity(unittest.TestCase):
    """Out-of-order split batches must reproduce the full-batch precise ranking."""

    def test_shuffled_split_batches_match_full_batch_board(self) -> None:
        records = generate_curling_candidates(count=24, seed=1524)
        chunks = [records[0::3], records[1::3], records[2::3]]

        pipe_split = BladeSelectPipeline(db_path=":memory:")
        pipe_full = BladeSelectPipeline(db_path=":memory:")
        try:
            split_res = None
            for idx, chunk in enumerate(chunks):
                split_res = pipe_split.select_batch(f"split_b{idx}", chunk, top_k=5)
            full_res = pipe_full.select_batch("full_b", records, top_k=5)

            self.assertIsNotNone(split_res)
            assert split_res is not None
            self.assertEqual(split_res["publish_mode"], "merged")
            self.assertEqual(full_res["publish_mode"], "merged")
            self.assertEqual(split_res["fold_digest"], full_res["fold_digest"])
            self.assertEqual(split_res["top_k"], full_res["top_k"])
            self.assertEqual(split_res["boards"], full_res["boards"])
            self.assertEqual(split_res["session"]["accepted_total"], 24)
        finally:
            pipe_split.close()
            pipe_full.close()

    def test_split_memory_peak_stays_bounded_vs_full_batch(self) -> None:
        records = generate_curling_candidates(count=240, seed=2026)
        chunks = [records[i : i + 40] for i in range(0, 240, 40)]

        tracemalloc.start()
        try:
            pipe_split = BladeSelectPipeline(db_path=":memory:")
            split_res = None
            for idx, chunk in enumerate(chunks):
                split_res = pipe_split.select_batch(f"mem_split_{idx}", chunk, top_k=5)
            _, peak_split = tracemalloc.get_traced_memory()
            pipe_split.close()
            del pipe_split
            gc.collect()
            tracemalloc.reset_peak()

            pipe_full = BladeSelectPipeline(db_path=":memory:")
            full_res = pipe_full.select_batch("mem_full", records, top_k=5)
            _, peak_full = tracemalloc.get_traced_memory()
            pipe_full.close()
            del pipe_full
            gc.collect()
        finally:
            tracemalloc.stop()

        self.assertIsNotNone(split_res)
        assert split_res is not None
        self.assertEqual(split_res["fold_digest"], full_res["fold_digest"])
        self.assertEqual(split_res["top_k"], full_res["top_k"])
        # Peak memory of split submission stays on the same order as one full batch.
        self.assertLessEqual(peak_split, peak_full * 1.6 + 512 * 1024)


class TestCrashResume(unittest.TestCase):
    """Power-loss resume must recover received records and reproduce full-batch boards."""

    def test_resume_recovers_records_and_matches_full_batch(self) -> None:
        records = generate_curling_candidates(count=24, seed=77)
        first, second = records[:12], records[12:]
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "rink.db")
            pipe_a = BladeSelectPipeline(db_path=db_path)
            res_a = pipe_a.select_batch("batch_1", first, top_k=5)
            pipe_a.close()

            # Resume after power loss: previously committed records are recovered.
            pipe_b = BladeSelectPipeline(db_path=db_path)
            try:
                state = pipe_b.inspect_state()
                self.assertEqual(state["sessions"]["default"]["accepted_total"], 12)
                self.assertTrue(state["sessions"]["default"]["pinned"])

                # Re-submitting the interrupted batch replays the identical board.
                replay = pipe_b.select_batch("batch_1", first, top_k=5)
                self.assertTrue(replay["idempotent_replay"])
                self.assertEqual(replay["top_k"], res_a["top_k"])
                self.assertEqual(replay["publish_mode"], res_a["publish_mode"])
                self.assertEqual(replay["fold_digest"], res_a["fold_digest"])

                res_b = pipe_b.select_batch("batch_2", second, top_k=5)
                self.assertEqual(res_b["session"]["accepted_total"], 24)
                self.assertEqual(res_b["session"]["recovered"], 12)
            finally:
                pipe_b.close()

        pipe_c = BladeSelectPipeline(db_path=":memory:")
        try:
            res_c = pipe_c.select_batch("batch_full", records, top_k=5)
        finally:
            pipe_c.close()
        self.assertEqual(res_b["fold_digest"], res_c["fold_digest"])
        self.assertEqual(res_b["top_k"], res_c["top_k"])
        self.assertEqual(res_b["publish_mode"], res_c["publish_mode"])


class TestColdSheetCrosstalk(unittest.TestCase):
    """Late cold-sheet reports must not move warm-sheet boards."""

    def _config(self) -> dict[str, object]:
        return {
            "publish_gate": {
                "expected_sheets": ["sheet_cold", "sheet_warm_1", "sheet_warm_2"],
                "max_sheet_temp_spread_c": 3.0,
            }
        }

    def test_late_cold_sheet_does_not_change_warm_boards(self) -> None:
        pipe = BladeSelectPipeline(db_path=":memory:", config=self._config())
        try:
            warm = _sheet_batch("sheet_warm_1", [-3.0, -3.1, -3.2]) + _sheet_batch(
                "sheet_warm_2", [-3.3, -3.1, -3.4]
            )
            res_1 = pipe.select_batch("warm_b1", warm, top_k=3)
            self.assertEqual(res_1["publish_mode"], "per_sheet")
            self.assertIn("coverage_incomplete:awaiting=sheet_cold", res_1["publish_decision"]["reasons"])

            cold = _sheet_batch("sheet_cold", [-9.0, -9.1, -9.2])
            res_2 = pipe.select_batch("cold_b2", cold, top_k=3)
            self.assertEqual(res_2["publish_mode"], "per_sheet")
            self.assertFalse(res_2["publish_decision"]["compatible"])
            self.assertGreater(res_2["publish_decision"]["temp_spread_c"], 3.0)

            # Warm sheets' per-sheet boards are byte-identical after the cold sheet arrived.
            self.assertEqual(
                res_2["boards"]["sheets"]["sheet_warm_1"], res_1["boards"]["sheets"]["sheet_warm_1"]
            )
            self.assertEqual(
                res_2["boards"]["sheets"]["sheet_warm_2"], res_1["boards"]["sheets"]["sheet_warm_2"]
            )
            self.assertIn("sheet_cold", res_2["boards"]["sheets"])

            # A warm sheet's own late records move only its own board.
            res_3 = pipe.select_batch(
                "warm_b3", _sheet_batch("sheet_warm_1", [-3.05], sku_tag="late"), top_k=3
            )
            self.assertEqual(
                res_3["boards"]["sheets"]["sheet_warm_2"], res_2["boards"]["sheets"]["sheet_warm_2"]
            )
            self.assertEqual(
                res_3["boards"]["sheets"]["sheet_cold"], res_2["boards"]["sheets"]["sheet_cold"]
            )
        finally:
            pipe.close()

    def test_compatible_full_roster_merges_into_one_board(self) -> None:
        cfg = {"publish_gate": {"expected_sheets": ["sheet_warm_1", "sheet_warm_2"]}}
        pipe = BladeSelectPipeline(db_path=":memory:", config=cfg)
        try:
            warm = _sheet_batch("sheet_warm_1", [-3.0, -3.1]) + _sheet_batch("sheet_warm_2", [-3.2, -3.3])
            res = pipe.select_batch("warm_all", warm, top_k=3)
            self.assertEqual(res["publish_mode"], "merged")
            self.assertEqual(len(res["top_k"]), 3)
            self.assertTrue(all(item["board_scope"] == "merged" for item in res["top_k"]))
        finally:
            pipe.close()


class TestStaleAndPaddingFilter(unittest.TestCase):
    """Padding slots and pre-flood stale inspections must not affect the board."""

    def test_pre_flood_and_padding_records_are_excluded(self) -> None:
        pipe = BladeSelectPipeline(db_path=":memory:")
        try:
            rows = [
                _record("sheet_a", "blade_ok", 1, ts=1700001001),
                _record("sheet_a", "blade_stale", 2, ts=1700000500),
                _record("sheet_a", "blade_pad", 3, ts=1700001002, is_padding=True),
                _record("sheet_a", "blade_nicked", 4, ts=1700001003, blade_condition="nicked"),
            ]
            res = pipe.select_batch(
                "flood_b1", rows, top_k=3, flood_window_start_ts=1700001000
            )
            self.assertEqual(res["session_key"], "flood:1700001000")
            self.assertEqual(res["intake"]["stale_dropped_count"], 1)
            self.assertEqual(res["intake"]["masked_count"], 2)
            self.assertEqual(res["intake"]["accepted_count"], 1)
            self.assertEqual(res["session"]["accepted_total"], 1)
            skus = {item["blade_sku"] for item in res["top_k"]}
            self.assertEqual(skus, {"blade_ok"})
        finally:
            pipe.close()


class TestSessionReplayAndRollback(unittest.TestCase):
    """Idempotent replay, conflict fencing, and rollback must respect session state."""

    def test_idempotent_replay_and_conflict_with_session(self) -> None:
        pipe = BladeSelectPipeline(db_path=":memory:")
        try:
            records = generate_curling_candidates(count=12, seed=101)
            res_1 = pipe.select_batch("b1", records, top_k=3)
            res_2 = pipe.select_batch("b1", records, top_k=3)
            self.assertFalse(res_1["idempotent_replay"])
            self.assertTrue(res_2["idempotent_replay"])
            self.assertEqual(res_2["publish_mode"], res_1["publish_mode"])
            self.assertEqual(res_2["top_k"], res_1["top_k"])
            self.assertEqual(res_2["boards"], res_1["boards"])
            with self.assertRaises(BatchConflictError):
                pipe.select_batch("b1", records[:6], top_k=3)
        finally:
            pipe.close()

    def test_rollback_shrinks_session_and_reboards(self) -> None:
        records = generate_curling_candidates(count=24, seed=303)
        pipe = BladeSelectPipeline(db_path=":memory:")
        try:
            pipe.select_batch("rb_b1", records[:12], top_k=3)
            pipe.select_batch("rb_b2", records[12:], top_k=3)
            self.assertEqual(pipe.inspect_state()["sessions"]["default"]["accepted_total"], 24)

            rb = pipe.rollback_generation(1)
            self.assertEqual(rb["active_generation"], 1)
            self.assertEqual(pipe.inspect_state()["sessions"]["default"]["accepted_total"], 12)

            extra = [
                _record("sheet_a", f"late_blade_{idx}", 900 + idx, ts=1700009000 + idx)
                for idx in range(4)
            ]
            res = pipe.select_batch("rb_b3", extra, top_k=3)
            self.assertEqual(res["session"]["accepted_total"], 16)
        finally:
            pipe.close()


class TestHttpPublishDecision(unittest.TestCase):
    """The HTTP entry point exposes the publish decision and per-sheet boards."""

    def test_dispatcher_select_returns_publish_decision(self) -> None:
        cfg = {"publish_gate": {"expected_sheets": ["sheet_a", "sheet_cold"], "max_sheet_temp_spread_c": 3.0}}
        pipe = BladeSelectPipeline(db_path=":memory:", config=cfg)
        try:
            disp = BladeSelectDispatcher(pipe)
            warm = _sheet_batch("sheet_a", [-3.0, -3.1])
            body = json.dumps({"batch_key": "http_warm", "candidates": warm, "top_k": 2}).encode()
            code, res = disp.dispatch("POST", "/api/v1/blades/select", body)
            self.assertEqual(code, 200)
            self.assertEqual(res["publish_mode"], "per_sheet")
            self.assertIn("coverage_incomplete:awaiting=sheet_cold", res["publish_decision"]["reasons"])
            self.assertIn("sheet_a", res["boards"]["sheets"])

            cold = _sheet_batch("sheet_cold", [-9.0, -9.2])
            body_2 = json.dumps(
                {
                    "batch_key": "http_cold",
                    "candidates": cold,
                    "top_k": 2,
                    "session_key": "default",
                    "flood_window_start_ts": 1700000000,
                }
            ).encode()
            code_2, res_2 = disp.dispatch("POST", "/api/v1/blades/select", body_2)
            self.assertEqual(code_2, 200)
            self.assertEqual(res_2["publish_mode"], "per_sheet")
            self.assertEqual(
                res_2["boards"]["sheets"]["sheet_a"], res["boards"]["sheets"]["sheet_a"]
            )
        finally:
            pipe.close()


if __name__ == "__main__":
    unittest.main()
