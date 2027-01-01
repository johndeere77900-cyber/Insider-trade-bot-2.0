"""Quarter-aligned retention policy for SEC operational data.

Neon keeps a rolling window of recent operational transaction data; older
historical data lives in R2 and is retrieved on demand. This module computes
the policy boundaries only. It never deletes data.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Iterable


@dataclass(frozen=True)
class RetentionBoundary:
    reference_date: str
    retention_quarters: int
    last_complete_quarter: str
    neon_retain_from: str
    neon_retain_through: str
    r2_only_before: str
    neon_quarters: tuple[str, ...]
    r2_only_quarters: tuple[str, ...]


def _quarter_of(d: date) -> tuple[int, int]:
    return d.year, (d.month - 1) // 3 + 1


def _quarter_string(year: int, quarter: int) -> str:
    return f"{year}-Q{quarter}"


def _previous_quarter(year: int, quarter: int) -> tuple[int, int]:
    if quarter == 1:
        return year - 1, 4
    return year, quarter - 1


def _add_quarters(year: int, quarter: int, delta: int) -> tuple[int, int]:
    total = year * 4 + (quarter - 1) + delta
    new_year = total // 4
    new_quarter = (total % 4) + 1
    return new_year, new_quarter


def _quarter_list(start: tuple[int, int], end: tuple[int, int]) -> tuple[str, ...]:
    result: list[str] = []
    y, q = start
    ey, eq = end
    while (y, q) <= (ey, eq):
        result.append(_quarter_string(y, q))
        y, q = _add_quarters(y, q, 1)
    return tuple(result)


def last_complete_quarter(reference_date: str) -> str:
    """Return the last fully completed quarter on or before reference_date.

    A quarter is complete only after its final day has passed.
    """
    d = date.fromisoformat(str(reference_date).strip()[:10])
    year, quarter = _quarter_of(d)
    # Determine if the current quarter is complete.
    quarter_end_month = quarter * 3
    # last day of quarter
    if quarter == 1:
        end = date(year, 3, 31)
    elif quarter == 2:
        end = date(year, 6, 30)
    elif quarter == 3:
        end = date(year, 9, 30)
    else:
        end = date(year, 12, 31)
    if d < end:
        # current quarter not complete; use previous
        year, quarter = _previous_quarter(year, quarter)
    return _quarter_string(year, quarter)


def compute_retention_boundary(
    reference_date: str,
    *,
    retention_quarters: int = 8,
    all_quarters: Iterable[str] | None = None,
) -> RetentionBoundary:
    """Compute the retention boundary for a reference date.

    retention_quarters: number of quarters Neon retains (default 8 = 24 months).
    """
    if retention_quarters < 1:
        raise ValueError("retention_quarters must be positive")
    last_q = last_complete_quarter(reference_date)
    ly, lq = int(last_q[:4]), int(last_q[-1])
    # Neon retains the last retention_quarters complete quarters.
    neon_start_y, neon_start_q = _add_quarters(ly, lq, -(retention_quarters - 1))
    neon_retain_from = _quarter_string(neon_start_y, neon_start_q)
    neon_retain_through = last_q
    # R2-only: everything before neon_retain_from.
    r2_cutoff_y, r2_cutoff_q = _add_quarters(neon_start_y, neon_start_q, -1)
    r2_only_before = _quarter_string(r2_cutoff_y, r2_cutoff_q)
    neon_quarters = _quarter_list((neon_start_y, neon_start_q), (ly, lq))
    # r2_only_quarters: from all_quarters if provided, else empty (caller supplies)
    if all_quarters is not None:
        r2_qs = tuple(q for q in all_quarters if q < neon_retain_from)
    else:
        r2_qs = ()
    return RetentionBoundary(
        reference_date=str(reference_date).strip()[:10],
        retention_quarters=retention_quarters,
        last_complete_quarter=last_q,
        neon_retain_from=neon_retain_from,
        neon_retain_through=neon_retain_through,
        r2_only_before=r2_only_before,
        neon_quarters=neon_quarters,
        r2_only_quarters=r2_qs,
    )
