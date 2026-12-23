"""
Ticker Universe Helper for Insider Trade Bot.

Extracts deterministic ticker universes from SEC insider transaction data.

The operational Neon database remains the source for retained periods. When an
archive backend is supplied, quarters outside the operational retention window
are read from the verified R2 historical archive instead, so the historical
universe stays complete after operational transaction rows are removed.
"""

from __future__ import annotations

import datetime
import re
from dataclasses import dataclass
from typing import Any, Optional

from data.acquisition_state import AcquisitionStateManager
from data.sec_dataset_pipeline import normalize_bulk_record, parse_dataset_zip
from database.connection import connect, is_postgresql_url
from research.research_data_access import (
    DatasetIntegrityError,
    PeriodNotFoundError,
    _quarter_date_range,
    load_verified_archive_payload,
    resolve_period_storage_location,
)


@dataclass(frozen=True)
class TickerUniverseResult:
    """Diagnostic result for ticker universe extraction."""

    tickers: tuple[str, ...]
    unique_ticker_count: int
    source_transaction_count: int


_SOURCE_URL_DEFAULT = ""

_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")


def _within_date_window(
    filing_date: Optional[str],
    transaction_date: Optional[str],
    start_date: Optional[str],
    end_date: Optional[str],
) -> bool:
    """Apply the existing filing-date OR transaction-date range condition."""
    if start_date is None and end_date is None:
        return True

    def _inside(value: Optional[str]) -> bool:
        if value is None:
            return False
        text = str(value).strip()
        if not text:
            return False
        if start_date is not None and text < start_date:
            return False
        if end_date is not None and text > end_date:
            return False
        return True

    return _inside(filing_date) or _inside(transaction_date)


def _row_value(row: Any, key: str, index: int) -> Any:
    if isinstance(row, (tuple, list)):
        return row[index]
    return row[key]


def _query_neon_rows(
    database_url: str,
    start_date: Optional[str],
    end_date: Optional[str],
) -> list[tuple[Any, Any, Any]]:
    """Read candidate rows from the operational database (legacy global query)."""
    placeholder = "%s" if is_postgresql_url(database_url) else "?"

    query = """
        SELECT ticker, filing_date, transaction_date
        FROM insider_transactions
        WHERE ticker IS NOT NULL
          AND ticker != ''
    """
    params: list[str] = []

    if start_date is not None or end_date is not None:
        norm_start = str(start_date).strip() if start_date else "0000-01-01"
        norm_end = str(end_date).strip() if end_date else "9999-12-31"

        query += f"""
            AND (
                (filing_date IS NOT NULL AND filing_date >= {placeholder} AND filing_date <= {placeholder})
                OR
                (transaction_date IS NOT NULL AND transaction_date >= {placeholder} AND transaction_date <= {placeholder})
            )
        """
        params.extend([norm_start, norm_end, norm_start, norm_end])

    with connect(database_url) as connection:
        cursor = connection.execute(query, tuple(params))
        rows = cursor.fetchall()

    return [
        (
            _row_value(row, "ticker", 0),
            _row_value(row, "filing_date", 1),
            _row_value(row, "transaction_date", 2),
        )
        for row in rows
    ]


def _query_neon_period_rows(
    database_url: str,
    period: str,
) -> list[tuple[Any, Any, Any]]:
    """Read candidate rows for one retained quarter from the operational database."""
    placeholder = "%s" if is_postgresql_url(database_url) else "?"
    quarter_start, quarter_end = _quarter_date_range(period)

    query = f"""
        SELECT ticker, filing_date, transaction_date
        FROM insider_transactions
        WHERE ticker IS NOT NULL
          AND ticker != ''
          AND filing_date IS NOT NULL
          AND filing_date >= {placeholder}
          AND filing_date <= {placeholder}
    """

    with connect(database_url) as connection:
        cursor = connection.execute(query, (quarter_start, quarter_end))
        rows = cursor.fetchall()

    return [
        (
            _row_value(row, "ticker", 0),
            _row_value(row, "filing_date", 1),
            _row_value(row, "transaction_date", 2),
        )
        for row in rows
    ]


def _query_archive_period_rows(
    archive_backend: Any,
    period: str,
) -> list[tuple[Any, Any, Any]]:
    """Read candidate rows for one historical quarter from the verified R2 archive."""
    manifest, zip_bytes = load_verified_archive_payload(archive_backend, period)
    source_url = manifest.source_url or _SOURCE_URL_DEFAULT

    rows: list[tuple[Any, Any, Any]] = []
    for raw_record in parse_dataset_zip(zip_bytes, source_url=source_url):
        transaction = normalize_bulk_record(raw_record)
        rows.append(
            (transaction.ticker, transaction.filing_date, transaction.transaction_date)
        )
    return rows


def _periods_for_date_window(
    start_date: str,
    end_date: str,
) -> list[str]:
    """Return the quarters that can hold records for the requested date window."""
    try:
        start = datetime.date.fromisoformat(str(start_date).strip())
        end = datetime.date.fromisoformat(str(end_date).strip())
    except ValueError as exc:
        raise ValueError(
            "start_date and end_date must be ISO dates (YYYY-MM-DD) when "
            "archive_backend is provided."
        ) from exc

    if start > end:
        raise ValueError(
            f"start_date ({start}) cannot be later than end_date ({end})."
        )

    start_period = f"{start.year}-Q{(start.month - 1) // 3 + 1}"
    end_period = f"{end.year}-Q{(end.month - 1) // 3 + 1}"
    return [
        period
        for _, _, period in AcquisitionStateManager.parse_period_range(
            start_period, end_period
        )
    ]


def _quarter_period_for_date(value: str) -> str:
    """Return the 'YYYY-QX' quarter that contains an ISO date."""
    date = datetime.date.fromisoformat(str(value).strip())
    return f"{date.year}-Q{(date.month - 1) // 3 + 1}"


def _archive_periods(archive_backend: Any) -> list[str]:
    """Return the archived quarters in sorted order."""
    try:
        listed = archive_backend.list()
    except Exception as exc:
        raise DatasetIntegrityError(
            f"Archive period listing failed: {exc}. The set of archived "
            "quarters is required before cross-quarter records can be found."
        ) from exc

    periods: set[str] = set()
    for raw_period in listed:
        try:
            norm_period = AcquisitionStateManager.normalize_period(raw_period)
        except Exception:
            continue
        if _QUARTER_PERIOD_PATTERN.fullmatch(norm_period):
            periods.add(norm_period)
    return sorted(periods)


def _cross_quarter_periods(
    window_periods: list[str],
    start_date: str,
    end_date: str,
    reference_period: str,
    archive_backend: Any,
) -> list[str]:
    """
    Return archived quarters outside the requested window that may still hold
    records for it.

    SEC quarterly datasets are filed by ``filing_date``, but the universe query
    matches on ``filing_date`` OR ``transaction_date``. A record can therefore
    be filed in a later quarter than its transaction (late filing) or, in
    anomalous data, in an earlier quarter. Every other archived quarter up to
    the newest operational period is scanned so both directions are covered.
    """
    window_set = set(window_periods)
    upper_period = max(
        _quarter_period_for_date(end_date),
        AcquisitionStateManager.normalize_period(reference_period),
    )

    return [
        period
        for period in _archive_periods(archive_backend)
        if period not in window_set and period <= upper_period
    ]


def get_ticker_universe(
    database_url: str,
    start_date: str | None = None,
    end_date: str | None = None,
    *,
    archive_backend: Any = None,
    reference_period: Optional[str] = None,
    retention_years: int = 3,
) -> TickerUniverseResult:
    """
    Extract a deterministic ticker universe from SEC insider transaction records.

    Rules:
        - Exclude NULL/blank tickers.
        - Trim whitespace.
        - Normalize uppercase.
        - Deduplicate.
        - Return deterministic alphabetical ordering.
        - Optionally filter by transaction_date or filing_date range.
        - Report total source transactions scanned and unique tickers found.

    Routing:
        - Without ``archive_backend``, retained and historical matching rows are
          read from Neon exactly as before. The read is strictly read-only and
          never initializes the database schema, so the operational database must
          already be provisioned.
        - With ``archive_backend`` and an explicit ``reference_period``, each
          quarter in the requested date window is routed once. Quarters inside
          the operational retention window and marked COMPLETED are read from
          Neon. All other window quarters are read from the verified R2 archive.
          A window quarter missing from both sources fails closed with
          ``PeriodNotFoundError``; an invalid archive fails closed with
          ``DatasetIntegrityError``.
        - Archive mode also scans every other archived quarter up to the newest
          operational period, because a record's filing quarter can differ from
          its transaction quarter in either direction. Those quarters are read
          from the archive only, and are never read again as window quarters, so
          each record is counted once. Archive mode therefore performs one
          verified archive read per archived quarter; the window is narrow, but
          the scan is intentionally complete.
    """
    use_archive = archive_backend is not None

    if use_archive:
        if start_date is None or end_date is None:
            raise ValueError(
                "start_date and end_date are required when archive_backend is "
                "provided, so the affected quarters can be routed."
            )
        if not reference_period:
            raise ValueError(
                "reference_period is required when archive_backend is provided, "
                "so the operational retention window can be evaluated."
            )

        window_periods = _periods_for_date_window(start_date, end_date)
        window_set = set(window_periods)

        location_map: dict[str, str] = {}
        missing_periods: list[str] = []
        for period in window_periods:
            location = resolve_period_storage_location(
                database_url,
                archive_backend,
                period,
                reference_period=reference_period,
                retention_years=retention_years,
                initialize_state=False,
            )
            if location == "MISSING":
                missing_periods.append(period)
            else:
                location_map[period] = location

        if missing_periods:
            raise PeriodNotFoundError(
                f"Requested SEC period(s) {missing_periods} missing from both "
                "Neon database and R2 archive."
            )

        cross_periods = _cross_quarter_periods(
            window_periods,
            start_date,
            end_date,
            reference_period,
            archive_backend,
        )

        rows: list[tuple[Any, Any, Any]] = []
        for period in sorted(window_set | set(cross_periods)):
            if period in window_set:
                if location_map[period] == "NEON":
                    rows.extend(_query_neon_period_rows(database_url, period))
                else:
                    rows.extend(_query_archive_period_rows(archive_backend, period))
                continue

            # A quarter outside the requested window can still hold a matching
            # record through the other date column. It is read exactly once.
            if archive_backend.exists(period):
                rows.extend(_query_archive_period_rows(archive_backend, period))
            elif AcquisitionStateManager.is_within_operational_retention(
                period,
                reference_period=reference_period,
                retention_years=retention_years,
            ):
                rows.extend(_query_neon_period_rows(database_url, period))
    else:
        rows = _query_neon_rows(database_url, start_date, end_date)

    norm_start = str(start_date).strip() if start_date else None
    norm_end = str(end_date).strip() if end_date else None

    source_transaction_count = 0
    unique_tickers: set[str] = set()

    for ticker, filing_date, transaction_date in rows:
        if not _within_date_window(
            filing_date, transaction_date, norm_start, norm_end
        ):
            continue
        if ticker is None or ticker == "":
            continue

        source_transaction_count += 1
        cleaned = str(ticker).strip().upper()
        if cleaned:
            unique_tickers.add(cleaned)

    sorted_tickers = tuple(sorted(unique_tickers))

    return TickerUniverseResult(
        tickers=sorted_tickers,
        unique_ticker_count=len(sorted_tickers),
        source_transaction_count=source_transaction_count,
    )
