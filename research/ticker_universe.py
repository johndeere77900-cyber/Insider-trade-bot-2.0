"""
Ticker Universe Helper for Insider Trade Bot.

Extracts deterministic ticker universes from SEC insider transaction data.

The operational Neon database remains the source for retained periods. When an
archive backend is supplied, quarters outside the operational retention window
are read from the verified R2 historical archive instead, so the historical
universe stays complete after operational transaction rows are removed.

Archive mode therefore depends on Neon connectivity even when the requested
range is fully archived: the retained Neon quarters are discovered from the
``ingestion_state`` metadata table. Only that metadata is read, never the
historical transaction table. A Neon metadata connection or query failure is
not caught, so the operation fails closed instead of returning an R2-only
universe that could omit records held in Neon.

Records with a NULL ``filing_date`` still qualify through the
``transaction_date`` half of the matching rule. Stored transaction rows carry
no SEC dataset period column, so the originating period of such a record
cannot be recovered from the row. Archive-mode retrieval therefore reads those
rows from Neon with a separate, bounded ``transaction_date`` window query
instead of guessing a quarter from the transaction date. Rows from all sources
are deduplicated by ``record_hash``, so a record that is also present in an R2
archive is counted once.
"""

from __future__ import annotations

import datetime
import os
import re
from dataclasses import dataclass
from typing import Any, Optional

from data.acquisition_state import AcquisitionStateManager
from data.sec_dataset_pipeline import normalize_bulk_record, parse_dataset_zip
from database.connection import (
    connect,
    get_database_path,
    is_postgresql_url,
    is_sqlite_url,
)
from research.research_data_access import (
    DatasetIntegrityError,
    PeriodNotFoundError,
    _quarter_date_range,
    load_verified_archive_payload,
    load_verified_normalized_archive_payload,
    resolve_period_storage_location,
)
from archive.normalized import (
    NormalizedArchiveIntegrityError,
    NormalizedArchiveNotFoundError,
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
) -> list[tuple[Any, Any, Any, Any]]:
    """Read candidate rows from the operational database (legacy global query)."""
    placeholder = "%s" if is_postgresql_url(database_url) else "?"

    query = """
        SELECT ticker, filing_date, transaction_date, record_hash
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
            _row_value(row, "record_hash", 3),
        )
        for row in rows
    ]


def _query_neon_period_rows(
    database_url: str,
    period: str,
) -> list[tuple[Any, Any, Any, Any]]:
    """Read candidate rows for one retained quarter from the operational database.

    A quarter is defined by ``filing_date``: ingestion and verification both
    treat the SEC dataset period as the quarter of the filing date. Rows with a
    NULL ``filing_date`` are read by ``_query_neon_null_filing_date_rows()``
    instead, because their period cannot be recovered from the row.
    """
    placeholder = "%s" if is_postgresql_url(database_url) else "?"
    quarter_start, quarter_end = _quarter_date_range(period)

    query = f"""
        SELECT ticker, filing_date, transaction_date, record_hash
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
            _row_value(row, "record_hash", 3),
        )
        for row in rows
    ]


def _query_neon_null_filing_date_rows(
    database_url: str,
    start_date: str,
    end_date: str,
) -> list[tuple[Any, Any, Any, Any]]:
    """Read Neon rows with a NULL filing date that match the transaction window.

    Source-period provenance is now available on each stored transaction row
    (``source_period``). A row with a NULL ``filing_date`` gives no
    filing-quarter evidence, so its originating period is not inferred from
    the transaction date. Instead, the row is matched directly against the
    requested ``transaction_date`` window, and only rows whose
    ``source_period`` is associated with ``ingestion_state`` and belongs to a
    ``COMPLETED`` period are eligible. Failed, incomplete, unknown and NULL
    source periods are excluded.

    The read is bounded by the transaction-date window and uses the existing
    (transaction_date, filing_date) index, so no full-history scan happens.

    The read is strictly read-only and never creates the database. An absent
    SQLite file holds no rows, so it is not created here.
    """
    if is_sqlite_url(database_url) and not os.path.exists(
        get_database_path(database_url)
    ):
        return []

    placeholder = "%s" if is_postgresql_url(database_url) else "?"

    query = f"""
        SELECT t.ticker, t.filing_date, t.transaction_date, t.record_hash
        FROM insider_transactions t
        JOIN ingestion_state i ON i.period = t.source_period
        WHERE t.ticker IS NOT NULL
          AND t.ticker != ''
          AND t.filing_date IS NULL
          AND t.transaction_date IS NOT NULL
          AND t.transaction_date >= {placeholder}
          AND t.transaction_date <= {placeholder}
          AND i.status = 'COMPLETED'
    """

    with connect(database_url) as connection:
        cursor = connection.execute(
            query, (str(start_date).strip(), str(end_date).strip())
        )
        rows = cursor.fetchall()

    return [
        (
            _row_value(row, "ticker", 0),
            _row_value(row, "filing_date", 1),
            _row_value(row, "transaction_date", 2),
            _row_value(row, "record_hash", 3),
        )
        for row in rows
    ]


def _query_archive_period_rows(
    archive_backend: Any,
    period: str,
    *,
    normalized_archive_backend: Any = None,
) -> list[tuple[Any, Any, Any, Any]]:
    """Read candidate rows for one historical quarter from the verified R2 archive."""
    if normalized_archive_backend is not None:
        if normalized_archive_backend.is_incomplete(period):
            raise NormalizedArchiveIntegrityError(
                f"Incomplete normalized archive pair for period '{period}'."
            )
        if normalized_archive_backend.exists(period):
            n_manifest, _nb, n_records = load_verified_normalized_archive_payload(
                normalized_archive_backend, period, source_archive_backend=archive_backend
            )
            rows: list[tuple[Any, Any, Any, Any]] = []
            for transaction in n_records:
                rows.append(
                    (
                        transaction.ticker,
                        transaction.filing_date,
                        transaction.transaction_date,
                        transaction.record_hash,
                    )
                )
            return rows
    manifest, zip_bytes = load_verified_archive_payload(archive_backend, period)
    source_url = manifest.source_url or _SOURCE_URL_DEFAULT

    rows = []
    for raw_record in parse_dataset_zip(zip_bytes, source_url=source_url):
        transaction = normalize_bulk_record(raw_record)
        rows.append(
            (
                transaction.ticker,
                transaction.filing_date,
                transaction.transaction_date,
                transaction.record_hash,
            )
        )
    return rows


def _deduplicate_rows(
    rows: list[tuple[Any, Any, Any, Any]],
) -> list[tuple[Any, Any, Any, Any]]:
    """Keep one row per SEC transaction identity, first occurrence wins.

    ``record_hash`` is the deterministic SEC transaction identity and is unique
    per stored transaction, so it collapses a record that is available from
    more than one source or candidate quarter. Quarter reads run before the
    NULL-filing-date supplement, so an R2 or period copy wins over the
    supplement copy. Rows without an identity fall back to their date triple.
    """
    unique_rows: list[tuple[Any, Any, Any, Any]] = []
    seen: set[Any] = set()

    for ticker, filing_date, transaction_date, record_hash in rows:
        key: Any = record_hash
        if key is None:
            key = (ticker, filing_date, transaction_date)
        if key in seen:
            continue
        seen.add(key)
        unique_rows.append((ticker, filing_date, transaction_date, record_hash))

    return unique_rows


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


def _neon_cross_quarter_periods(
    database_url: str,
    reference_period: str,
    retention_years: int,
) -> list[str]:
    """Return COMPLETED Neon quarters inside the operational retention window.

    Only the ``ingestion_state`` metadata is read, and only quarters inside the
    retention window are kept, so no full-history transaction scan happens. A
    quarter marked COMPLETED is the marker of usable Neon data.

    The read is strictly read-only and never creates the database schema. An
    absent SQLite file holds no completed periods, so it is not created here.

    The metadata connection and query are not caught. A failure here raises the
    underlying database exception, so archive-mode research fails closed rather
    than silently returning an R2-only universe.
    """
    if retention_years <= 0:
        return []

    if is_sqlite_url(database_url) and not os.path.exists(
        get_database_path(database_url)
    ):
        return []

    with connect(database_url) as connection:
        cursor = connection.execute(
            "SELECT period FROM ingestion_state WHERE status = 'COMPLETED'"
        )
        rows = cursor.fetchall()

    periods: set[str] = set()
    for row in rows:
        raw_period = _row_value(row, "period", 0)
        if raw_period is None:
            continue
        try:
            norm_period = AcquisitionStateManager.normalize_period(raw_period)
        except Exception:
            continue
        if not _QUARTER_PERIOD_PATTERN.fullmatch(norm_period):
            continue
        if AcquisitionStateManager.is_within_operational_retention(
            norm_period,
            reference_period=reference_period,
            retention_years=retention_years,
        ):
            periods.add(norm_period)
    return sorted(periods)


def _cross_quarter_periods(
    database_url: str,
    window_periods: list[str],
    start_date: str,
    end_date: str,
    reference_period: str,
    retention_years: int,
    archive_backend: Any,
) -> list[str]:
    """
    Return the quarters outside the requested window that may still hold
    records for it.

    SEC quarterly datasets are filed by ``filing_date``, but the universe query
    matches on ``filing_date`` OR ``transaction_date``. A record can therefore
    be filed in a later quarter than its transaction (late filing) or, in
    anomalous data, in an earlier quarter. Every other candidate quarter up to
    the newest operational period is scanned so both directions are covered.

    Candidates come from both sources, because not every retained quarter has an
    R2 archive and not every archived quarter is retained in Neon:

    - complete, listed R2 archive quarters, and
    - COMPLETED Neon quarters inside the operational retention window.

    Source selection happens once per candidate in ``get_ticker_universe()``.
    """
    window_set = set(window_periods)
    upper_period = max(
        _quarter_period_for_date(end_date),
        AcquisitionStateManager.normalize_period(reference_period),
    )

    candidates = set(_archive_periods(archive_backend))
    candidates.update(
        _neon_cross_quarter_periods(
            database_url, reference_period, retention_years
        )
    )

    return sorted(
        period
        for period in candidates
        if period not in window_set and period <= upper_period
    )


def _select_quarter_source(
    period: str,
    archive_backend: Any,
    reference_period: str,
    retention_years: int,
) -> str:
    """Select exactly one source for a cross-quarter candidate.

    A complete R2 archive wins. Otherwise a quarter inside the operational
    retention window is read from Neon. A quarter that neither source can
    provide fails closed instead of being treated as empty.
    """
    if archive_backend.exists(period):
        return "R2"

    if AcquisitionStateManager.is_within_operational_retention(
        period,
        reference_period=reference_period,
        retention_years=retention_years,
    ):
        return "NEON"

    raise DatasetIntegrityError(
        f"Cross-quarter SEC period '{period}' cannot be read from a complete "
        "R2 archive or from the operational retention window. It is not "
        "treated as empty; operator investigation is required."
    )


def get_ticker_universe(
    database_url: str,
    start_date: str | None = None,
    end_date: str | None = None,
    *,
    archive_backend: Any = None,
    normalized_archive_backend: Any = None,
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
        - Archive mode also scans every quarter outside the window that can hold
          a matching record, because a record's filing quarter can differ from
          its transaction quarter in either direction. Candidates are the listed
          complete archive quarters plus the COMPLETED Neon quarters inside the
          operational retention window. Each candidate is read from exactly one
          source: the verified archive when it exists, otherwise Neon.
          A candidate that neither source can provide fails closed with
          ``DatasetIntegrityError``. Cross-quarter candidates are never read
          again as window quarters, so each record is counted once.
        - Archive mode requires readable Neon ``ingestion_state`` metadata, even
          for a fully archived range, because retained Neon quarters are
          discovered from that table. Only completed-period metadata is read; no
          full-history transaction scan is used for discovery. If the metadata
          connection or query fails, the database exception propagates and no
          R2-only ticker universe is returned, because that could omit records
          held in Neon.
        - A record with a NULL ``filing_date`` is matched using its
          ``transaction_date``. Its originating period is obtained from the
          stored transaction-level ``source_period``, not inferred from
          ``transaction_date``. Only rows whose ``source_period`` matches an
          ``ingestion_state`` entry with status ``COMPLETED`` are eligible;
          failed, incomplete, unknown and NULL source periods are excluded.
          Such rows are read from Neon with a bounded transaction-date window
          query. Eligible rows from all sources are deduplicated by
          ``record_hash``, so a record present more than once is counted once.
    """
    if archive_backend is None and normalized_archive_backend is not None:
        archive_backend = normalized_archive_backend
    use_archive = archive_backend is not None or normalized_archive_backend is not None
    if normalized_archive_backend is not None and archive_backend is None:
        archive_backend = normalized_archive_backend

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
            database_url,
            window_periods,
            start_date,
            end_date,
            reference_period,
            retention_years,
            archive_backend,
        )

        rows: list[tuple[Any, Any, Any, Any]] = []
        for period in sorted(window_set | set(cross_periods)):
            if period in window_set:
                if location_map[period] == "NEON":
                    rows.extend(_query_neon_period_rows(database_url, period))
                else:
                    rows.extend(_query_archive_period_rows(archive_backend, period, normalized_archive_backend=normalized_archive_backend))
                continue

            # A quarter outside the requested window can still hold a matching
            # record through the other date column. Exactly one source is used,
            # so a record that exists in both Neon and R2 is counted once.
            source = _select_quarter_source(
                period,
                archive_backend,
                reference_period,
                retention_years,
            )
            if source == "R2":
                rows.extend(_query_archive_period_rows(archive_backend, period, normalized_archive_backend=normalized_archive_backend))
            else:
                rows.extend(_query_neon_period_rows(database_url, period))

        # A NULL filing date carries no quarter evidence, so these rows are
        # matched by the requested transaction-date window instead of an
        # inferred originating quarter. They are read after the quarter reads,
        # so deduplication keeps the R2 or period copy when both exist.
        rows.extend(
            _query_neon_null_filing_date_rows(database_url, start_date, end_date)
        )
    else:
        rows = _query_neon_rows(database_url, start_date, end_date)

    rows = _deduplicate_rows(rows)

    norm_start = str(start_date).strip() if start_date else None
    norm_end = str(end_date).strip() if end_date else None

    source_transaction_count = 0
    unique_tickers: set[str] = set()

    for ticker, filing_date, transaction_date, _record_hash in rows:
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
