"""Publish-gate policy: when to publish per-sheet boards early and when to merge.

The gate runs at the blade-selection entry point on the session's accumulated
accepted records. It is a pure function of its inputs, so any arrival order,
batch split, or crash-resume replay of the same received records yields the
identical decision.

Decision basis (依据):

- **先发榜 (per_sheet)** when the session roster is not fully reported
  (``coverage_incomplete``) or when active sheets are ice-incompatible
  (mean ice-temperature spread above ``max_sheet_temp_spread_c``). Waiting for
  stragglers would delay ice maintenance, and merging incompatible sheets would
  let one sheet's late telemetry shift every other sheet's z-scores (crosstalk).
  Per-sheet boards are scored under sheet-local normalization profiles, so a
  sheet's board depends only on that sheet's own received records.
- **合榜 (merged)** when every expected sheet has reported and all active
  sheets share one ice band. Then a single session-wide normalization profile
  is exact and the merged board equals the full-batch precise ranking.
- Quarantined sheets are excluded from the boards and from the spread
  computation; their exclusion is recorded but does not by itself block a merge.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Sequence

from curling_blade_select.blade_cand_intake.contracts import BladeCandidate
from curling_blade_select.sheet_publish_gate.contracts import (
    MODE_EMPTY,
    MODE_MERGED,
    MODE_PER_SHEET,
    PublishDecision,
    PublishPolicyConfig,
    SheetConditionSummary,
)


def _mean_ice_temp(candidates: Sequence[BladeCandidate]) -> Decimal:
    """Compute exact Decimal mean ice temperature over canonically ordered records."""
    ordered = sorted(candidates, key=lambda c: c.canonical_key())
    total = sum((Decimal(str(c.ice_temp_c)) for c in ordered), Decimal("0"))
    return total / Decimal(len(ordered))


class SheetPublishGate:
    """Decides merged vs per-sheet publication from session sheet coverage and ice band."""

    def __init__(self, config: PublishPolicyConfig | None = None) -> None:
        self._config = config or PublishPolicyConfig()

    @property
    def config(self) -> PublishPolicyConfig:
        """Return active publish policy configuration."""
        return self._config

    def decide(
        self,
        accepted: Sequence[BladeCandidate],
        session_key: str = "default",
        quarantined_sheets: Sequence[str] = (),
        expected_sheets: Sequence[str] | None = None,
    ) -> PublishDecision:
        """Return a deterministic publish decision for the session's accepted records."""
        cfg = self._config
        expected = tuple(sorted(expected_sheets)) if expected_sheets is not None else tuple(sorted(cfg.expected_sheets))
        quarantined = tuple(sorted(set(quarantined_sheets)))
        quarantined_set = set(quarantined)

        by_sheet: dict[str, list[BladeCandidate]] = {}
        for cand in sorted(accepted, key=lambda c: c.canonical_key()):
            by_sheet.setdefault(cand.rink_sheet, []).append(cand)
        sheets_present = tuple(sorted(by_sheet))

        if not sheets_present:
            return PublishDecision(
                session_key=session_key,
                mode=MODE_EMPTY,
                coverage_complete=False,
                compatible=False,
                sheets_present=(),
                sheets_missing=expected,
                quarantined_sheets=quarantined,
                active_sheets=(),
                temp_spread_c=0.0,
                max_sheet_temp_spread_c=cfg.max_sheet_temp_spread_c,
                reasons=("no_accepted_records",),
                sheet_summaries=(),
            )

        sheets_missing = tuple(sheet for sheet in expected if sheet not in by_sheet)
        coverage_complete = not sheets_missing
        active_sheets = tuple(sheet for sheet in sheets_present if sheet not in quarantined_set)

        summaries: list[SheetConditionSummary] = []
        mean_temps: dict[str, Decimal] = {}
        for sheet in sheets_present:
            mean_temp = _mean_ice_temp(by_sheet[sheet])
            mean_temps[sheet] = mean_temp
            summaries.append(
                SheetConditionSummary(
                    rink_sheet=sheet,
                    sample_count=len(by_sheet[sheet]),
                    mean_ice_temp_c=float(mean_temp),
                    quarantined=sheet in quarantined_set,
                )
            )

        active_temps = [mean_temps[sheet] for sheet in active_sheets]
        if len(active_temps) >= 2:
            spread_dec = max(active_temps) - min(active_temps)
        else:
            spread_dec = Decimal("0")
        temp_spread = float(spread_dec)
        compatible = spread_dec <= Decimal(str(cfg.max_sheet_temp_spread_c))

        reasons: list[str] = []
        if expected:
            if coverage_complete:
                reasons.append(f"coverage_complete:{len(sheets_present)}/{len(expected)}")
            else:
                reasons.append(f"coverage_incomplete:awaiting={','.join(sheets_missing)}")
        else:
            reasons.append(f"coverage_unrostered:{len(sheets_present)}_sheets")
        if len(active_sheets) <= 1:
            reasons.append(f"single_active_sheet:{len(active_sheets)}")
        elif compatible:
            reasons.append(f"temp_spread_c:{temp_spread}<={cfg.max_sheet_temp_spread_c}")
        else:
            reasons.append(f"temp_spread_c:{temp_spread}>{cfg.max_sheet_temp_spread_c}")
        if quarantined:
            reasons.append(f"quarantined_excluded:{','.join(quarantined)}")

        mode = MODE_MERGED if (coverage_complete and compatible) else MODE_PER_SHEET
        reasons.append(f"decision:{mode}")
        return PublishDecision(
            session_key=session_key,
            mode=mode,
            coverage_complete=coverage_complete,
            compatible=compatible,
            sheets_present=sheets_present,
            sheets_missing=sheets_missing,
            quarantined_sheets=quarantined,
            active_sheets=active_sheets,
            temp_spread_c=temp_spread,
            max_sheet_temp_spread_c=cfg.max_sheet_temp_spread_c,
            reasons=tuple(reasons),
            sheet_summaries=tuple(summaries),
        )
