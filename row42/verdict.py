"""Pure 4-state backup freshness and verdict engine (P1)."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

from row42.drill_contract import DrillObservations


@dataclass(frozen=True)
class FreshnessReference:
    expected_row_count: int
    expected_max_id: int
    expected_newest_date: str

    def __post_init__(self) -> None:
        if (
            not isinstance(self.expected_newest_date, str)
            or len(self.expected_newest_date) != 10
        ):
            raise ValueError(f"expected_newest_date must be YYYY-MM-DD: {self.expected_newest_date!r}")
        dt.date.fromisoformat(self.expected_newest_date)


@dataclass(frozen=True)
class VerdictResult:
    verdict: str
    missing_rows: int | None
    lag_days: int | None
    expected_row_count: int | None
    expected_max_id: int | None
    expected_newest_date: str | None


def compute_verdict(
    observations: DrillObservations,
    ref: FreshnessReference | None,
) -> VerdictResult:
    """Compute deterministic 4-state verdict (PASS | STALE_DATA_LOSS | CORRUPT | INCONCLUSIVE)."""
    if not observations.integrity_ok:
        return VerdictResult(
            verdict="CORRUPT",
            missing_rows=None,
            lag_days=None,
            expected_row_count=ref.expected_row_count if ref is not None else None,
            expected_max_id=ref.expected_max_id if ref is not None else None,
            expected_newest_date=ref.expected_newest_date if ref is not None else None,
        )

    if ref is None:
        return VerdictResult(
            verdict="INCONCLUSIVE",
            missing_rows=None,
            lag_days=None,
            expected_row_count=None,
            expected_max_id=None,
            expected_newest_date=None,
        )

    ref_date = dt.date.fromisoformat(ref.expected_newest_date)
    actual_rows = observations.row_count
    if actual_rows is None:
        return VerdictResult(
            verdict="CORRUPT",
            missing_rows=None,
            lag_days=None,
            expected_row_count=ref.expected_row_count,
            expected_max_id=ref.expected_max_id,
            expected_newest_date=ref.expected_newest_date,
        )

    missing_rows = max(0, ref.expected_row_count - actual_rows)
    actual_date = (
        dt.date.fromisoformat(observations.newest_row_date)
        if observations.newest_row_date is not None
        else None
    )
    lag_days = max(0, (ref_date - actual_date).days) if actual_date is not None else None

    rows_fresh = actual_rows >= ref.expected_row_count
    id_fresh = observations.max_id is not None and observations.max_id >= ref.expected_max_id
    date_fresh = actual_date is not None and actual_date >= ref_date

    verdict = "PASS" if (rows_fresh and id_fresh and date_fresh) else "STALE_DATA_LOSS"
    return VerdictResult(
        verdict=verdict,
        missing_rows=missing_rows,
        lag_days=lag_days,
        expected_row_count=ref.expected_row_count,
        expected_max_id=ref.expected_max_id,
        expected_newest_date=ref.expected_newest_date,
    )
