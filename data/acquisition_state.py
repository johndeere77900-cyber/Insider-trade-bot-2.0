"""
Acquisition State and Resumption Manager for Historical SEC Ingestion.

Tracks completed periods (quarters), records summary statistics per period,
and enables idempotent, resumable execution across runs.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from database.connection import connect, initialize_database, is_postgresql_url
from storage.repository import _placeholder, _row_value, utc_now


_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")

# Values that mean "resolve the reference from authoritative storage".
_REFERENCE_ALIASES = {"AUTO", "LATEST", "AUTHORITATIVE"}


def get_current_sec_period(reference_date: Optional[datetime] = None) -> str:
    """Return the SEC dataset period string ('YYYY-QX') corresponding to reference_date (or current UTC date)."""
    if reference_date is None:
        reference_date = datetime.now(timezone.utc)
    qtr = (reference_date.month - 1) // 3 + 1
    return f"{reference_date.year}-Q{qtr}"


def get_latest_completed_ingestion_period(database_url: str) -> Optional[str]:
    """Return the newest period marked COMPLETED in the local ingestion state.

    This is local evidence only. It is not proof that the period is the latest
    authoritative SEC dataset period.
    """
    completed = AcquisitionStateManager(database_url).get_completed_periods()
    return max(completed) if completed else None


def get_latest_archived_sec_period(archive_backend: Any) -> Optional[str]:
    """Return the newest period with a complete archive object pair (ZIP + manifest).

    This is archive evidence only. It is not proof that the period is the latest
    authoritative SEC dataset period.
    """
    archived = [
        AcquisitionStateManager.normalize_period(period)
        for period in archive_backend.list()
    ]
    valid = [p for p in archived if _QUARTER_PERIOD_PATTERN.fullmatch(p)]
    return max(valid) if valid else None


def get_latest_authoritative_sec_period(
    database_url: Optional[str] = None,
    archive_backend: Any = None,
) -> str:
    """
    Determine the latest authoritative SEC dataset period from cross-verified evidence.

    A period is authoritative only when it is BOTH:
    - marked COMPLETED in the ingestion state, AND
    - stored in the archive with a complete, independently verified ZIP + manifest.

    A period that exists in only one of the two locations is not authoritative.
    When neither source is configured, or no period is cross-verified, this fails
    closed with RuntimeError. Storage, database and archive errors propagate.
    """
    if not database_url or archive_backend is None:
        raise RuntimeError(
            "An authoritative SEC dataset period needs both completed ingestion "
            "state and the archive backend. Local evidence alone is not enough."
        )

    # Imported late to avoid a circular import at module load time.
    from scripts.verify_ingestion import ArchiveVerificationError, verify_archive_period

    completed = set(
        AcquisitionStateManager(database_url).get_completed_periods()
    )
    archived = set(
        AcquisitionStateManager.normalize_period(period)
        for period in archive_backend.list()
    )

    for candidate in sorted(completed & archived, reverse=True):
        if not _QUARTER_PERIOD_PATTERN.fullmatch(candidate):
            continue
        try:
            verify_archive_period(candidate, archive_backend)
        except ArchiveVerificationError:
            continue
        return candidate

    raise RuntimeError(
        "No authoritative SEC dataset period is available: no period is both "
        "COMPLETED in ingestion state and independently verified in the archive."
    )


def get_period_authority_report(
    database_url: Optional[str] = None,
    archive_backend: Any = None,
) -> Dict[str, Optional[str]]:
    """Report each period source separately so they are never conflated."""
    report: Dict[str, Optional[str]] = {
        "latest_completed_ingestion": None,
        "latest_archived": None,
        "latest_authoritative": None,
    }

    if database_url:
        report["latest_completed_ingestion"] = get_latest_completed_ingestion_period(
            database_url
        )
    if archive_backend is not None:
        report["latest_archived"] = get_latest_archived_sec_period(archive_backend)

    try:
        report["latest_authoritative"] = get_latest_authoritative_sec_period(
            database_url, archive_backend
        )
    except RuntimeError:
        pass

    return report


def period_index(period: str) -> int:
    """Return the absolute quarter index for a 'YYYY-QX' period. Raises ValueError when invalid."""
    norm = AcquisitionStateManager.normalize_period(period)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
        raise ValueError(
            f"Invalid period '{period}'. Expected format YYYY-Q1, YYYY-Q2, "
            "YYYY-Q3, or YYYY-Q4."
        )
    return int(norm[:4]) * 4 + (int(norm[-1]) - 1)


def validate_retention_reference_input(reference_period: Optional[str]) -> str:
    """
    Validate the requested retention reference before any infrastructure is touched.

    Returns either 'auto' (resolve from authoritative storage) or a normalized
    'YYYY-QX' period. A missing or malformed reference raises ValueError so the
    run fails closed before any download, archive write, or database write.
    """
    if reference_period is None or not str(reference_period).strip():
        raise ValueError(
            "reference_period is required for historical acquisition. "
            "Pass the latest authoritative SEC dataset period (YYYY-Q1 to YYYY-Q4), "
            "or 'auto' to resolve it from completed ingestion state and the archive. "
            "The requested backfill end period must never define the retention window."
        )

    cleaned = str(reference_period).strip().upper()
    if cleaned in _REFERENCE_ALIASES:
        return "auto"

    norm = AcquisitionStateManager.normalize_period(cleaned)
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
        raise ValueError(
            f"Invalid reference_period '{reference_period}'. "
            "Expected format YYYY-Q1, YYYY-Q2, YYYY-Q3, or YYYY-Q4, or 'auto'."
        )
    return norm


def resolve_retention_reference_period(
    reference_period: Optional[str],
    *,
    end_period: Optional[str] = None,
    database_url: Optional[str] = None,
    archive_backend: Any = None,
) -> str:
    """
    Resolve and validate the operational retention reference period.

    The reference must represent the latest authoritative SEC dataset period.
    Rules:
    - A missing or malformed reference period raises ValueError (fail closed).
    - 'auto' resolves the latest authoritative period from cross-verified evidence:
      a period that is both COMPLETED in ingestion state and verified in the
      archive. Local or archive evidence alone is never treated as authoritative.
      When no cross-verified period exists, the run fails closed.
    - An explicit reference older than the requested end period raises ValueError,
      so a historical backfill cannot narrow the retention window by choosing an
      older end date.
    - An explicit reference older than a cross-verified authoritative period raises
      ValueError, so a stale reference cannot silently redefine the window. When
      no cross-verified evidence exists, the explicit value is operator-declared
      and this is reported, never claimed as verified.

    Storage, database and archive errors propagate instead of being treated as
    "no authoritative period".
    """
    requested = validate_retention_reference_input(reference_period)

    if requested == "auto":
        try:
            latest_authoritative = AcquisitionStateManager.normalize_period(
                get_latest_authoritative_sec_period(database_url, archive_backend)
            )
        except RuntimeError as exc:
            raise ValueError(
                "reference_period 'auto' cannot be resolved: no period is both "
                "COMPLETED in ingestion state and independently verified in the "
                "archive. Pass the latest authoritative period explicitly only "
                "after independent verification."
            ) from exc
        return latest_authoritative

    if end_period is not None and str(end_period).strip():
        end_index = period_index(end_period)
        if period_index(requested) < end_index:
            raise ValueError(
                f"Invalid reference_period '{requested}': it is older than the "
                f"requested end period '{end_period}'. A historical backfill must "
                "not narrow the operational retention window."
            )

    if database_url and archive_backend is not None:
        try:
            authoritative = get_latest_authoritative_sec_period(
                database_url, archive_backend
            )
        except RuntimeError:
            authoritative = None
        if authoritative is not None and period_index(requested) < period_index(authoritative):
            raise ValueError(
                f"Stale reference_period '{requested}': the latest authoritative SEC "
                f"dataset period verified for this deployment is '{authoritative}'. A "
                "stale explicit reference must not redefine the operational "
                "retention window."
            )

    return requested


@dataclass
class PeriodStats:
    period: str
    status: str
    records_parsed: int
    records_inserted: int
    duplicates_count: int
    invalid_count: int
    failures_count: int
    completed_at: str


class AcquisitionStateManager:
    """Manages acquisition state in the ingestion_state database table."""

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        initialize_database(self.database_url)

    def get_period_status(self, period: str) -> Optional[str]:
        """Return the status of a given period (e.g. COMPLETED, FAILED, PARTIAL, None)."""
        norm_period = self.normalize_period(period)
        placeholder = _placeholder(self.database_url)

        query = f"""
            SELECT status FROM ingestion_state
            WHERE period = {placeholder}
        """

        with connect(self.database_url) as connection:
            cursor = connection.execute(query, (norm_period,))
            row = cursor.fetchone()

        if row is None:
            return None

        status = _row_value(row, "status")
        return str(status) if status else None

    def is_period_completed(self, period: str) -> bool:
        """Check if a quarter is marked as COMPLETED."""
        return self.get_period_status(period) == "COMPLETED"

    def should_skip_period(self, period: str) -> bool:
        """
        Skip if COMPLETED.
        Retry if FAILED, PARTIAL, or UNKNOWN (None).
        """
        status = self.get_period_status(period)
        return status == "COMPLETED"

    def record_period_completion(
        self,
        period: str,
        records_parsed: int,
        records_inserted: int,
        duplicates_count: int,
        invalid_count: int,
        failures_count: int,
        status: str = "COMPLETED",
    ) -> None:
        """Record or update a completed acquisition period."""
        norm_period = self.normalize_period(period)
        placeholder = _placeholder(self.database_url)
        now = utc_now()

        if is_postgresql_url(self.database_url):
            query = f"""
                INSERT INTO ingestion_state (
                    period, status, records_parsed, records_inserted,
                    duplicates_count, invalid_count, failures_count, completed_at
                )
                VALUES ({placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder})
                ON CONFLICT (period) DO UPDATE SET
                    status = EXCLUDED.status,
                    records_parsed = EXCLUDED.records_parsed,
                    records_inserted = EXCLUDED.records_inserted,
                    duplicates_count = EXCLUDED.duplicates_count,
                    invalid_count = EXCLUDED.invalid_count,
                    failures_count = EXCLUDED.failures_count,
                    completed_at = EXCLUDED.completed_at
            """
        else:
            query = f"""
                INSERT OR REPLACE INTO ingestion_state (
                    period, status, records_parsed, records_inserted,
                    duplicates_count, invalid_count, failures_count, completed_at
                )
                VALUES ({placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder}, {placeholder})
            """

        values = (
            norm_period,
            status,
            records_parsed,
            records_inserted,
            duplicates_count,
            invalid_count,
            failures_count,
            now,
        )

        with connect(self.database_url) as connection:
            connection.execute(query, values)
            connection.commit()

    def get_completed_periods(self) -> List[str]:
        """Return all completed periods in order."""
        query = "SELECT period FROM ingestion_state WHERE status = 'COMPLETED' ORDER BY period"
        with connect(self.database_url) as connection:
            cursor = connection.execute(query)
            rows = cursor.fetchall()

        return [str(_row_value(r, "period")) for r in rows]

    @staticmethod
    def normalize_period(period: str) -> str:
        """Normalize period string into 'YYYY-QX' format (e.g. '2006-Q1')."""
        cleaned = str(period).strip().upper().replace(" ", "")
        if "Q" in cleaned and "-" not in cleaned:
            # 2006Q1 -> 2006-Q1
            idx = cleaned.find("Q")
            return f"{cleaned[:idx]}-{cleaned[idx:]}"
        return cleaned

    @staticmethod
    def is_within_operational_retention(
        period: str,
        reference_period: str,
        retention_years: int = 3,
    ) -> bool:
        """
        Determine if `period` falls within `retention_years` of `reference_period`.
        `reference_period` is required to anchor operational retention.

        Deterministic calculation based on SEC quarter indexes:
        diff_quarters = (ref_year * 4 + (ref_qtr - 1)) - (period_year * 4 + (period_qtr - 1))
        Returns True if 0 <= diff_quarters < retention_years * 4.
        """
        if retention_years <= 0:
            return False

        if not reference_period:
            raise ValueError(
                "reference_period is required for operational retention evaluation"
            )

        norm_period = AcquisitionStateManager.normalize_period(period)
        norm_ref = AcquisitionStateManager.normalize_period(reference_period)

        p_year, p_qtr = int(norm_period[:4]), int(norm_period[-1])
        r_year, r_qtr = int(norm_ref[:4]), int(norm_ref[-1])

        p_idx = p_year * 4 + (p_qtr - 1)
        r_idx = r_year * 4 + (r_qtr - 1)

        diff = r_idx - p_idx
        return 0 <= diff < retention_years * 4

    @staticmethod
    def parse_period_range(start_period: str, end_period: str) -> List[Tuple[int, int, str]]:
        """
        Generate a list of (year, quarter, period_str) tuples from start_period to end_period inclusive.
        e.g. ('2006-Q1', '2006-Q3') -> [(2006, 1, '2006-Q1'), (2006, 2, '2006-Q2'), (2006, 3, '2006-Q3')]
        """
        start_norm = AcquisitionStateManager.normalize_period(start_period)
        end_norm = AcquisitionStateManager.normalize_period(end_period)

        try:
            start_year, start_qtr = int(start_norm[:4]), int(start_norm[-1])
            end_year, end_qtr = int(end_norm[:4]), int(end_norm[-1])
        except (ValueError, IndexError) as exc:
            raise ValueError(f"Invalid period range format: '{start_period}' to '{end_period}'") from exc

        result = []
        curr_year, curr_qtr = start_year, start_qtr

        while (curr_year < end_year) or (curr_year == end_year and curr_qtr <= end_qtr):
            period_str = f"{curr_year}-Q{curr_qtr}"
            result.append((curr_year, curr_qtr, period_str))

            curr_qtr += 1
            if curr_qtr > 4:
                curr_qtr = 1
                curr_year += 1

        return result
