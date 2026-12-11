"""Unit tests for the sheet publish gate (early per-sheet vs merged board decision)."""

from __future__ import annotations

import random
import unittest

from curling_blade_select.blade_cand_intake.contracts import BladeCandidate
from curling_blade_select.sheet_publish_gate import (
    MODE_EMPTY,
    MODE_MERGED,
    MODE_PER_SHEET,
    PublishPolicyConfig,
    SheetPublishGate,
)


def _cand(sheet: str, sku: str, seq: int, ice_temp: float = -4.0, ts: int = 1700000000) -> BladeCandidate:
    return BladeCandidate(
        rink_sheet=sheet,
        blade_sku=sku,
        pass_seq=seq,
        bevel_angle_deg=36.0,
        steel_hardness_hrc=60.0,
        ice_temp_c=ice_temp,
        pebble_mm=1.9,
        hog_time_s=14.8,
        measured_ts=ts,
        humidity_pct=46.0,
        frost_index=0.6,
    )


def _sheet_records(sheet: str, temps: list[float], sku_prefix: str = "blade") -> list[BladeCandidate]:
    return [
        _cand(sheet, f"{sku_prefix}_{sheet}_{idx}", idx, ice_temp=temp, ts=1700000000 + idx)
        for idx, temp in enumerate(temps, start=1)
    ]


class TestSheetPublishGate(unittest.TestCase):
    """Tests coverage, compatibility, quarantine, and determinism of the publish decision."""

    def test_empty_session_decides_empty(self) -> None:
        gate = SheetPublishGate()
        decision = gate.decide([], session_key="s0")
        self.assertEqual(decision.mode, MODE_EMPTY)
        self.assertIn("no_accepted_records", decision.reasons)
        self.assertEqual(decision.active_sheets, ())

    def test_full_coverage_compatible_sheets_merge(self) -> None:
        gate = SheetPublishGate(PublishPolicyConfig(max_sheet_temp_spread_c=3.0, expected_sheets=("sheet_a", "sheet_b")))
        records = _sheet_records("sheet_a", [-4.0, -4.2]) + _sheet_records("sheet_b", [-4.5, -4.1])
        decision = gate.decide(records, session_key="s1")
        self.assertEqual(decision.mode, MODE_MERGED)
        self.assertTrue(decision.coverage_complete)
        self.assertTrue(decision.compatible)
        self.assertIn("coverage_complete:2/2", decision.reasons)
        self.assertTrue(any(r.startswith("temp_spread_c:") and r.endswith("<=3.0") for r in decision.reasons))

    def test_incomplete_coverage_publishes_per_sheet_early(self) -> None:
        gate = SheetPublishGate(PublishPolicyConfig(expected_sheets=("sheet_a", "sheet_b", "sheet_c")))
        records = _sheet_records("sheet_a", [-4.0]) + _sheet_records("sheet_b", [-4.1])
        decision = gate.decide(records, session_key="s2")
        self.assertEqual(decision.mode, MODE_PER_SHEET)
        self.assertFalse(decision.coverage_complete)
        self.assertEqual(decision.sheets_missing, ("sheet_c",))
        self.assertIn("coverage_incomplete:awaiting=sheet_c", decision.reasons)

    def test_incompatible_ice_spread_blocks_merge(self) -> None:
        gate = SheetPublishGate(PublishPolicyConfig(max_sheet_temp_spread_c=3.0, expected_sheets=("sheet_cold", "sheet_warm")))
        records = _sheet_records("sheet_cold", [-9.0, -9.2]) + _sheet_records("sheet_warm", [-3.0, -3.1])
        decision = gate.decide(records, session_key="s3")
        self.assertEqual(decision.mode, MODE_PER_SHEET)
        self.assertTrue(decision.coverage_complete)
        self.assertFalse(decision.compatible)
        self.assertGreater(decision.temp_spread_c, 3.0)
        self.assertTrue(any(r.startswith("temp_spread_c:") and r.endswith(">3.0") for r in decision.reasons))

    def test_quarantined_sheet_excluded_from_spread_and_boards(self) -> None:
        gate = SheetPublishGate(
            PublishPolicyConfig(max_sheet_temp_spread_c=3.0, expected_sheets=("sheet_a", "sheet_b", "sheet_frost"))
        )
        records = (
            _sheet_records("sheet_a", [-4.0])
            + _sheet_records("sheet_b", [-4.2])
            + _sheet_records("sheet_frost", [-11.0])
        )
        decision = gate.decide(records, session_key="s4", quarantined_sheets=("sheet_frost",))
        self.assertEqual(decision.mode, MODE_MERGED)
        self.assertEqual(decision.active_sheets, ("sheet_a", "sheet_b"))
        self.assertEqual(decision.quarantined_sheets, ("sheet_frost",))
        self.assertIn("quarantined_excluded:sheet_frost", decision.reasons)
        # Spread is computed over active sheets only (frost sheet's -11C excluded).
        self.assertLessEqual(decision.temp_spread_c, 3.0)

    def test_single_active_sheet_merges_trivially(self) -> None:
        gate = SheetPublishGate(PublishPolicyConfig(expected_sheets=("sheet_a",)))
        decision = gate.decide(_sheet_records("sheet_a", [-4.0, -4.3]), session_key="s5")
        self.assertEqual(decision.mode, MODE_MERGED)
        self.assertTrue(any(r.startswith("single_active_sheet") for r in decision.reasons))

    def test_unrostered_session_merges_when_compatible(self) -> None:
        gate = SheetPublishGate()
        records = _sheet_records("sheet_a", [-4.0]) + _sheet_records("sheet_b", [-4.4])
        decision = gate.decide(records, session_key="s6")
        self.assertEqual(decision.mode, MODE_MERGED)
        self.assertTrue(any(r.startswith("coverage_unrostered") for r in decision.reasons))

    def test_decision_is_order_invariant(self) -> None:
        gate = SheetPublishGate(PublishPolicyConfig(expected_sheets=("sheet_a", "sheet_b", "sheet_c")))
        records = (
            _sheet_records("sheet_a", [-4.0, -4.1])
            + _sheet_records("sheet_b", [-4.2, -4.3])
            + _sheet_records("sheet_c", [-4.4, -4.5])
        )
        shuffled = list(records)
        random.Random(99).shuffle(shuffled)
        base = gate.decide(records, session_key="s7")
        for trial in range(5):
            rng = random.Random(trial)
            rng.shuffle(shuffled)
            self.assertEqual(gate.decide(shuffled, session_key="s7"), base)


if __name__ == "__main__":
    unittest.main()
