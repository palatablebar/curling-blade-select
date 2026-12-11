"""Data contracts for the sheet publish gate (early per-sheet vs merged board decision)."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

MODE_MERGED = "merged"
MODE_PER_SHEET = "per_sheet"
MODE_EMPTY = "empty"

_PUBLISH_MODES = (MODE_MERGED, MODE_PER_SHEET, MODE_EMPTY)


@dataclass(frozen=True)
class PublishPolicyConfig:
    """Thresholds controlling when the entry point merges sheets into one board.

    ``max_sheet_temp_spread_c`` is the largest allowed spread between the warmest
    and coldest active sheet mean ice temperature for a merged board to be safe.
    ``expected_sheets`` is the session roster; when empty, coverage is considered
    complete as soon as any sheet has reported.
    """

    max_sheet_temp_spread_c: float = 3.0
    expected_sheets: tuple[str, ...] = ()


@dataclass(frozen=True)
class SheetConditionSummary:
    """Per-sheet condition digest used by the publish decision."""

    rink_sheet: str
    sample_count: int
    mean_ice_temp_c: float
    quarantined: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize summary to a JSON-compatible dictionary."""
        return asdict(self)


@dataclass(frozen=True)
class PublishDecision:
    """Deterministic publish-mode verdict with machine-readable justification."""

    session_key: str
    mode: str
    coverage_complete: bool
    compatible: bool
    sheets_present: tuple[str, ...]
    sheets_missing: tuple[str, ...]
    quarantined_sheets: tuple[str, ...]
    active_sheets: tuple[str, ...]
    temp_spread_c: float
    max_sheet_temp_spread_c: float
    reasons: tuple[str, ...]
    sheet_summaries: tuple[SheetConditionSummary, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize decision with full justification for audit and replay."""
        return {
            "session_key": self.session_key,
            "mode": self.mode,
            "coverage_complete": self.coverage_complete,
            "compatible": self.compatible,
            "sheets_present": list(self.sheets_present),
            "sheets_missing": list(self.sheets_missing),
            "quarantined_sheets": list(self.quarantined_sheets),
            "active_sheets": list(self.active_sheets),
            "temp_spread_c": self.temp_spread_c,
            "max_sheet_temp_spread_c": self.max_sheet_temp_spread_c,
            "reasons": list(self.reasons),
            "sheet_summaries": [item.to_dict() for item in self.sheet_summaries],
        }
