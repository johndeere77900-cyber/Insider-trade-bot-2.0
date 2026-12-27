"""
Permanent storage repository for Insider Trade Bot.

This module provides controlled database-write operations for validated
records and provenance information.

Raw external data must not be treated as validated merely because it was
retrieved successfully.

The repository supports both SQLite and PostgreSQL through the database
backend selected by database_url.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
from datetime import datetime, timezone
from typing import Any, Mapping

from core.hashing import generate_market_price_hash, sha256_record
from database.connection import (
    connect,
    initialize_database,
    is_postgresql_url,
)
from archive.interface import ArchiveError

try:
    import psycopg.errors
    PSYCOPG_INTEGRITY_ERRORS: tuple[type[BaseException], ...] = (
        psycopg.errors.UniqueViolation,
        psycopg.errors.IntegrityError,
    )
except ImportError:
    PSYCOPG_INTEGRITY_ERRORS = ()

INTEGRITY_ERRORS: tuple[type[BaseException], ...] = (
    sqlite3.IntegrityError,
) + PSYCOPG_INTEGRITY_ERRORS


ALLOWED_PAYLOAD_TABLES = {
    "insider_transactions",
    "market_prices",
    "corporate_actions",
}


class MarketDataConflictError(ValueError):
    """Raised when an insertion conflicts with an existing different record for the same symbol/date/source."""


class ProvenanceChecksumError(ArchiveError, ValueError):
    """Raised when a completed period's original provenance checksum cannot be protected."""


class ProvenanceChecksumMismatchError(ProvenanceChecksumError):
    """Raised when a newly downloaded SEC ZIP differs from the original Neon provenance checksum."""


class ProvenanceChecksumMissingError(ProvenanceChecksumError):
    """Raised when a completed period has no usable original provenance checksum."""


def utc_now() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def _should_store_raw_payload(override: bool | None = None) -> bool:
    """Determine if raw_payload should be stored based on parameter or SEC_STORE_RAW_PAYLOAD env var."""
    if override is not None:
        return bool(override)
    value = os.getenv("SEC_STORE_RAW_PAYLOAD")
    if value is None:
        return False
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _placeholder(database_url: str) -> str:
    """Return the SQL parameter placeholder for the configured backend."""
    return "%s" if is_postgresql_url(database_url) else "?"


def _row_value(row: Any, key: str, index: int = 0) -> Any:
    """
    Read a value from either a mapping-style row or a tuple-style row.

    SQLite is configured with sqlite3.Row. PostgreSQL psycopg connections
    may return ordinary tuples unless a row factory is explicitly configured.
    """
    if row is None:
        return None

    if isinstance(row, Mapping) or hasattr(row, "keys"):
        return row[key]

    return row[index]


def _quote_identifier(identifier: str) -> str:
    """
    Quote a trusted SQL identifier.

    Identifiers passed here are always checked against an explicit allowlist
    before this helper is used.
    """
    return '"' + identifier.replace('"', '""') + '"'


def _table_columns(
    database_url: str,
    table: str,
) -> set[str]:
    """Return the columns for an approved table."""

    if is_postgresql_url(database_url):
        query = """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = %s
        """
        parameters = (table,)
    else:
        query = f"""
            PRAGMA table_info({_quote_identifier(table)})
        """
        parameters = ()

    with connect(database_url) as connection:
        cursor = connection.execute(
            query,
            parameters,
        )
        rows = cursor.fetchall()

    if is_postgresql_url(database_url):
        return {
            str(_row_value(row, "column_name", index=0))
            for row in rows
        }

    return {
        str(_row_value(row, "name", index=1))
        for row in rows
    }


def _insert_ignore_sql(database_url: str) -> str:
    """Return the backend-specific conflict-ignore clause."""
    if is_postgresql_url(database_url):
        return "ON CONFLICT DO NOTHING"

    return "INSERT OR IGNORE"


def store_provenance(
    database_url: str,
    record_type: str,
    record_id: str,
    source: str,
    source_reference: str | None,
    checksum: str | None,
    validation_status: str,
    archive_object_key: str | None = None,
    manifest_object_key: str | None = None,
    file_size_bytes: int | None = None,
    archive_format: str | None = None,
) -> None:
    """Store provenance information for a record (idempotent).

    The optional archive fields hold explicit R2 archive pointers and metadata.
    They are additive and nullable: a call that omits them never clears pointers
    stored by an earlier call.
    """

    if not record_type.strip():
        raise ValueError("record_type cannot be empty.")

    if not record_id.strip():
        raise ValueError("record_id cannot be empty.")

    if not source.strip():
        raise ValueError("source cannot be empty.")

    if not validation_status.strip():
        raise ValueError("validation_status cannot be empty.")

    initialize_database(database_url)

    placeholder = _placeholder(database_url)

    with connect(database_url) as connection:
        connection.execute(
            f"""
            INSERT INTO provenance (
                record_type,
                record_id,
                source,
                source_reference,
                retrieved_at,
                checksum,
                validation_status,
                archive_object_key,
                manifest_object_key,
                file_size_bytes,
                archive_format
            )
            VALUES (
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder},
                {placeholder}
            )
            ON CONFLICT (record_type, record_id, source)
            DO UPDATE SET
                source_reference = EXCLUDED.source_reference,
                retrieved_at = EXCLUDED.retrieved_at,
                checksum = EXCLUDED.checksum,
                validation_status = EXCLUDED.validation_status,
                archive_object_key = COALESCE(
                    EXCLUDED.archive_object_key, provenance.archive_object_key
                ),
                manifest_object_key = COALESCE(
                    EXCLUDED.manifest_object_key, provenance.manifest_object_key
                ),
                file_size_bytes = COALESCE(
                    EXCLUDED.file_size_bytes, provenance.file_size_bytes
                ),
                archive_format = COALESCE(
                    EXCLUDED.archive_format, provenance.archive_format
                )
            """,
            (
                record_type,
                record_id,
                source,
                source_reference,
                utc_now(),
                checksum,
                validation_status,
                archive_object_key,
                manifest_object_key,
                file_size_bytes,
                archive_format,
            ),
        )

        connection.commit()


def _normalize_provenance_period(period: str) -> str:
    return str(period).strip().upper()


def get_dataset_period_provenance(
    database_url: str,
    period: str | None = None,
    source: str = "SEC",
    record_type: str = "dataset_period",
    record_id: str | None = None,
) -> dict[str, Any] | None:
    """Return the stored dataset-period provenance row for a period, if any."""

    initialize_database(database_url)

    if record_id is None:
        record_id = period
    if record_id is None:
        raise ValueError("period/record_id is required.")

    norm_period = _normalize_provenance_period(record_id)
    placeholder = _placeholder(database_url)

    query = f"""
        SELECT
            record_type,
            record_id,
            source,
            source_reference,
            retrieved_at,
            checksum,
            validation_status,
            archive_object_key,
            manifest_object_key,
            file_size_bytes,
            archive_format
        FROM provenance
        WHERE record_type = {placeholder}
          AND record_id = {placeholder}
          AND source = {placeholder}
    """

    with connect(database_url) as connection:
        cursor = connection.execute(
            query,
            (record_type, norm_period, source),
        )
        row = cursor.fetchone()

    if row is None:
        return None

    return {
        "record_type": _row_value(row, "record_type", 0),
        "record_id": _row_value(row, "record_id", 1),
        "source": _row_value(row, "source", 2),
        "source_reference": _row_value(row, "source_reference", 3),
        "retrieved_at": _row_value(row, "retrieved_at", 4),
        "checksum": _row_value(row, "checksum", 5),
        "validation_status": _row_value(row, "validation_status", 6),
        "archive_object_key": _row_value(row, "archive_object_key", 7),
        "manifest_object_key": _row_value(row, "manifest_object_key", 8),
        "file_size_bytes": _row_value(row, "file_size_bytes", 9),
        "archive_format": _row_value(row, "archive_format", 10),
    }


def get_dataset_period_provenance_checksum(
    database_url: str,
    period: str | None = None,
    source: str = "SEC",
    record_type: str = "dataset_period",
    record_id: str | None = None,
) -> str | None:
    """Return the original dataset-period provenance checksum, if usable."""

    record = get_dataset_period_provenance(
        database_url,
        period=period,
        source=source,
        record_type=record_type,
        record_id=record_id,
    )
    if record is None:
        return None

    checksum = record.get("checksum")
    if checksum is None:
        return None

    checksum = str(checksum).strip()
    return checksum or None


# Compatibility aliases for callers and tests that use other names.
get_original_dataset_period_provenance_checksum = get_dataset_period_provenance_checksum
get_original_provenance_checksum = get_dataset_period_provenance_checksum
get_provenance_checksum = get_dataset_period_provenance_checksum
get_provenance = get_dataset_period_provenance
get_provenance_record = get_dataset_period_provenance


def store_insider_transaction(
    database_url: str,
    *,
    source: str,
    accession_number: str,
    issuer_cik: str,
    issuer_name: str | None,
    ticker: str | None = None,
    insider_name: str | None = None,
    insider_cik: str | None = None,
    transaction_date: str | None = None,
    filing_date: str | None = None,
    form_type: str | None = None,
    transaction_code: str | None = None,
    security_title: str | None = None,
    shares: float | None = None,
    price: float | None = None,
    transaction_type: str | None = None,
    ownership_type: str | None = None,
    ownership_nature: str | None = None,
    source_url: str | None = None,
    raw_payload: dict[str, Any],
    store_raw_payload: bool | None = None,
    source_period: str | None = None,
) -> str:
    """Store an insider transaction and return its record hash."""

    initialize_database(database_url)

    record_hash = sha256_record(raw_payload)
    placeholder = _placeholder(database_url)

    columns = """
        source,
        accession_number,
        issuer_cik,
        issuer_name,
        ticker,
        insider_name,
        insider_cik,
        transaction_date,
        filing_date,
        form_type,
        transaction_code,
        security_title,
        shares,
        price,
        transaction_type,
        acquired_disposed,
        ownership_type,
        ownership_nature,
        source_url,
        is_amendment,
        date_of_orig_submission,
        raw_payload,
        record_hash,
        created_at,
        source_period
    """

    raw_payload_str = (
        json.dumps(
            raw_payload,
            sort_keys=True,
            default=str,
        )
        if _should_store_raw_payload(store_raw_payload)
        else None
    )

    values = (
        source,
        accession_number,
        issuer_cik,
        issuer_name,
        ticker,
        insider_name,
        insider_cik,
        transaction_date,
        filing_date,
        form_type,
        transaction_code,
        security_title,
        shares,
        price,
        transaction_type,
        None,  # acquired_disposed
        ownership_type,
        ownership_nature,
        source_url,
        False,  # is_amendment
        None,  # date_of_orig_submission
        raw_payload_str,
        record_hash,
        utc_now(),
        source_period,
    )

    placeholders = ", ".join(
        placeholder
        for _ in values
    )

    with connect(database_url) as connection:
        if is_postgresql_url(database_url):
            connection.execute(
                f"""
                INSERT INTO insider_transactions (
                    {columns}
                )
                VALUES (
                    {placeholders}
                            )
            ON CONFLICT (
                source,
                accession_number,
                record_hash
            )
            DO UPDATE SET
                source_period = COALESCE(
                    insider_transactions.source_period,
                    EXCLUDED.source_period
                )
                """,
                values,
            )
        else:
            connection.execute(
                f"""
                INSERT INTO insider_transactions (
                    {columns}
                )
                VALUES (
                    {placeholders}
                )
                ON CONFLICT (
                    source,
                    accession_number,
                    record_hash
                )
                DO UPDATE SET
                    source_period = COALESCE(
                        insider_transactions.source_period,
                        excluded.source_period
                    )
                """,
                values,
            )

        connection.commit()

    return record_hash


def store_bulk_insider_transactions(
    database_url: str,
    records: list[Any],
    *,
    store_raw_payload: bool | None = None,
    source_period: str | None = None,
) -> tuple[int, int]:
    """
    Batch store normalized insider transactions with deduplication.

    The bulk acquisition caller supplies the authoritative dataset
    ``source_period`` for every record in the batch. That explicit period is
    the sole provenance source; record-level metadata never overrides it.
    When no trusted period is supplied, the persisted ``source_period``
    remains NULL.

    Provenance is recorded at two levels: dataset-level ``dataset_period``
    provenance records describe the downloaded SEC dataset, and each stored
    transaction row also carries its per-transaction ``source_period``. These
    are complementary and are not mutually exclusive.

    Returns:
        (inserted_count, duplicates_count)
    """
    if not records:
        return 0, 0

    initialize_database(database_url)

    columns = """
        source, accession_number, issuer_cik, issuer_name, ticker,
        insider_name, insider_cik, transaction_date, filing_date,
        form_type, transaction_code, security_title, shares, price,
        transaction_type, acquired_disposed, ownership_type, ownership_nature, source_url,
        is_amendment, date_of_orig_submission,
        raw_payload, record_hash, created_at, source_period
    """

    now = utc_now()
    rows_to_insert = []
    should_store_raw = _should_store_raw_payload(store_raw_payload)

    for r in records:
        # Use persisted semantic transaction identity (record_hash) if available
        r_hash = getattr(r, "record_hash", None)
        raw_payload_val = getattr(r, "raw_payload", None)

        if not r_hash:
            if raw_payload_val:
                r_hash = sha256_record(raw_payload_val)
            else:
                raise ValueError(
                    "Transaction record identity cannot be established: "
                    "both record_hash and raw_payload are missing."
                )

        raw_json = (
            json.dumps(raw_payload_val, sort_keys=True, default=str)
            if should_store_raw and raw_payload_val is not None
            else None
        )

        form_t = getattr(r, "form_type", None) or getattr(r, "form", None) or "4"
        acq_disp = getattr(r, "acquired_disposed", None)
        # PostgreSQL stores is_amendment as BOOLEAN, so the application must
        # send a genuine bool. An integer value raises DatatypeMismatch
        # (boolean column, smallint expression). SQLite accepts bool as 0/1.
        is_amend = bool(getattr(r, "is_amendment", False))
        orig_sub_date = getattr(r, "date_of_orig_submission", None)
        # The explicit acquisition period supplied by the orchestrator is the
        # sole authoritative provenance source for bulk ingestion. Record-level
        # metadata is unrelated and must never override or substitute for it.
        record_source_period = source_period

        val_tuple = (
            r.source,
            r.accession_number,
            r.issuer_cik,
            r.issuer_name,
            r.ticker,
            r.reporting_owner_name,
            r.reporting_owner_cik,
            r.transaction_date,
            r.filing_date,
            form_t,
            r.transaction_code,
            r.security_title,
            r.shares,
            r.price_per_share,
            r.transaction_type,
            acq_disp,
            r.ownership_type,
            r.ownership_nature,
            r.source_url,
            is_amend,
            orig_sub_date,
            raw_json,
            r_hash,
            now,
            record_source_period,
        )
        rows_to_insert.append(val_tuple)

    placeholder_str = ", ".join(_placeholder(database_url) for _ in rows_to_insert[0])

    initial_count = count_records(database_url, "insider_transactions")

    with connect(database_url) as connection:
        if is_postgresql_url(database_url):
            insert_sql = f"""
                INSERT INTO insider_transactions ({columns})
                VALUES ({placeholder_str})
                ON CONFLICT (source, accession_number, record_hash)
                DO UPDATE SET
                    source_period = COALESCE(
                        insider_transactions.source_period,
                        EXCLUDED.source_period
                    )
            """
        else:
            insert_sql = f"""
                INSERT INTO insider_transactions ({columns})
                VALUES ({placeholder_str})
                ON CONFLICT (source, accession_number, record_hash)
                DO UPDATE SET
                    source_period = COALESCE(
                        insider_transactions.source_period,
                        excluded.source_period
                    )
            """

        if is_postgresql_url(database_url):
            with connection.cursor() as cursor:
                cursor.executemany(insert_sql, rows_to_insert)
        else:
            connection.executemany(insert_sql, rows_to_insert)

        connection.commit()

    final_count = count_records(database_url, "insider_transactions")
    inserted_count = final_count - initial_count
    duplicates_count = len(records) - inserted_count

    return inserted_count, max(0, duplicates_count)


def store_market_price(
    database_url: str,
    *,
    symbol: str,
    price_date: str,
    open_price: float | None,
    high: float | None,
    low: float | None,
    close: float | None,
    adjusted_close: float | None,
    volume: float | None,
    source: str,
    raw_payload: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """
    Store a normalized market-price record idempotently and return (record_hash, outcome).

    Outcome is 'INSERTED', 'DUPLICATE', or 'CONFLICT'.
    Raises MarketDataConflictError if a record for the same symbol/price_date/source
    already exists with materially different price data (for SQLite or pre-check callers).
    """

    initialize_database(database_url)

    normalized_symbol = str(symbol).strip().upper()
    normalized_date = str(price_date).strip()
    normalized_source = str(source).strip()

    record_hash = generate_market_price_hash(
        symbol=normalized_symbol,
        price_date=normalized_date,
        source=normalized_source,
        open_price=open_price,
        high=high,
        low=low,
        close=close,
        adjusted_close=adjusted_close,
        volume=volume,
    )

    placeholder = _placeholder(database_url)

    select_sql = f"""
        SELECT record_hash
        FROM market_prices
        WHERE symbol = {placeholder}
          AND price_date = {placeholder}
          AND source = {placeholder}
    """

    values = (
        normalized_symbol,
        normalized_date,
        open_price,
        high,
        low,
        close,
        adjusted_close,
        volume,
        normalized_source,
        record_hash,
        utc_now(),
    )

    placeholders = ", ".join(
        placeholder
        for _ in values
    )

    if is_postgresql_url(database_url):
        insert_sql = f"""
            INSERT INTO market_prices (
                symbol,
                price_date,
                open,
                high,
                low,
                close,
                adjusted_close,
                volume,
                source,
                record_hash,
                created_at
            )
            VALUES (
                {placeholders}
            )
            ON CONFLICT (
                symbol,
                price_date,
                source
            )
            DO NOTHING
            RETURNING record_hash
        """

        with connect(database_url) as connection:
            cursor = connection.execute(insert_sql, values)
            row = cursor.fetchone()

            if row is not None:
                connection.commit()
                return record_hash, "INSERTED"

            connection.rollback()

            cursor = connection.execute(
                select_sql,
                (normalized_symbol, normalized_date, normalized_source),
            )
            existing = cursor.fetchone()

            if existing is not None:
                existing_hash = _row_value(existing, "record_hash", index=0)
                if existing_hash == record_hash:
                    return record_hash, "DUPLICATE"
                return record_hash, "CONFLICT"

            return record_hash, "CONFLICT"

    with connect(database_url) as connection:
        cursor = connection.execute(
            f"""
            INSERT OR IGNORE INTO market_prices (
                symbol,
                price_date,
                open,
                high,
                low,
                close,
                adjusted_close,
                volume,
                source,
                record_hash,
                created_at
            )
            VALUES (
                {placeholders}
            )
            """,
            values,
        )

        if cursor.rowcount > 0:
            connection.commit()
            return record_hash, "INSERTED"

        cursor = connection.execute(
            select_sql,
            (normalized_symbol, normalized_date, normalized_source),
        )
        existing = cursor.fetchone()

        if existing is None:
            raise RuntimeError(
                f"Data consistency error: INSERT OR IGNORE was ignored for symbol '{normalized_symbol}', "
                f"date '{normalized_date}', source '{normalized_source}', but no existing record was found."
            )

        existing_hash = _row_value(existing, "record_hash", index=0)
        if existing_hash == record_hash:
            return record_hash, "DUPLICATE"

        return record_hash, "CONFLICT"


def store_corporate_action(
    database_url: str,
    *,
    symbol: str,
    action_type: str,
    action_date: str,
    ratio: str | None,
    cash_amount: float | None,
    source: str,
    raw_payload: dict[str, Any],
    record_hash: str | None = None,
) -> tuple[str, str]:
    """
    Store a normalized corporate-action record idempotently and return (record_hash, outcome).

    Identity is provider-neutral: (symbol, action_type, action_date, source).
    Outcomes:
        - 'INSERTED': New identity row stored.
        - 'DUPLICATE': Identity exists with identical normalized record_hash (no-op).
        - 'CONFLICT': Identity exists with different normalized record_hash (no-op, report conflict).
    """

    initialize_database(database_url)

    norm_symbol = str(symbol).strip().upper()
    norm_action_type = str(action_type).strip().lower()
    norm_action_date = str(action_date).strip()
    norm_source = str(source).strip().lower()

    if record_hash is None:
        norm_dict = {
            "symbol": norm_symbol,
            "action_type": norm_action_type,
            "action_date": norm_action_date,
            "ratio": str(ratio).strip() if ratio is not None else None,
            "cash_amount": float(cash_amount) if cash_amount is not None else None,
            "source": norm_source,
        }
        record_hash = sha256_record(norm_dict)

    placeholder = _placeholder(database_url)

    select_sql = f"""
        SELECT record_hash
        FROM corporate_actions
        WHERE symbol = {placeholder}
          AND action_type = {placeholder}
          AND action_date = {placeholder}
          AND source = {placeholder}
    """

    with connect(database_url) as connection:
        cursor = connection.execute(
            select_sql,
            (norm_symbol, norm_action_type, norm_action_date, norm_source),
        )
        existing = cursor.fetchone()

        if existing is not None:
            existing_hash = _row_value(existing, "record_hash", index=0)
            if existing_hash == record_hash:
                return record_hash, "DUPLICATE"
            return record_hash, "CONFLICT"

        values = (
            norm_symbol,
            norm_action_type,
            norm_action_date,
            ratio,
            cash_amount,
            norm_source,
            json.dumps(
                raw_payload,
                sort_keys=True,
                default=str,
            ),
            record_hash,
            utc_now(),
        )

        placeholders = ", ".join(placeholder for _ in values)

        try:
            connection.execute(
                f"""
                INSERT INTO corporate_actions (
                    symbol,
                    action_type,
                    action_date,
                    ratio,
                    cash_amount,
                    source,
                    raw_payload,
                    record_hash,
                    created_at
                )
                VALUES (
                    {placeholders}
                )
                """,
                values,
            )
            connection.commit()
            return record_hash, "INSERTED"

        except INTEGRITY_ERRORS as exc:
            connection.rollback()

            is_expected_unique_race = False

            if PSYCOPG_INTEGRITY_ERRORS and isinstance(exc, PSYCOPG_INTEGRITY_ERRORS):
                diag = getattr(exc, "diag", None)
                diag_table = getattr(diag, "table_name", None) if diag else None
                diag_constraint = getattr(diag, "constraint_name", None) if diag else None

                # Require exact table AND canonical constraint match
                if diag_table == "corporate_actions" and diag_constraint == "corporate_actions_identity_key":
                    is_expected_unique_race = True

            elif isinstance(exc, sqlite3.IntegrityError):
                msg = str(exc)
                if "UNIQUE constraint failed:" in msg:
                    match = re.search(r"UNIQUE constraint failed:\s*(.+)$", msg, re.IGNORECASE)
                    if match:
                        cols = {c.strip() for c in match.group(1).split(",")}
                        expected = {
                            "corporate_actions.symbol",
                            "corporate_actions.action_type",
                            "corporate_actions.action_date",
                            "corporate_actions.source",
                        }
                        if cols == expected:
                            is_expected_unique_race = True

            if is_expected_unique_race:
                cursor = connection.execute(
                    select_sql,
                    (norm_symbol, norm_action_type, norm_action_date, norm_source),
                )
                race_existing = cursor.fetchone()
                if race_existing is not None:
                    race_hash = _row_value(race_existing, "record_hash", index=0)
                    if race_hash == record_hash:
                        return record_hash, "DUPLICATE"
                    return record_hash, "CONFLICT"

            raise


def table_exists(
    database_url: str,
    table_name: str,
) -> bool:
    """Check whether a table exists in the configured database."""

    allowed_tables = {
        "insider_transactions",
        "market_prices",
        "corporate_actions",
        "research_events",
        "signals",
        "trade_runs",
        "provenance",
    }

    if table_name not in allowed_tables:
        raise ValueError("Unsupported table.")

    initialize_database(database_url)

    if is_postgresql_url(database_url):
        query = """
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'public'
              AND table_name = %s
        """
        parameters = (table_name,)
    else:
        query = """
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
              AND name = ?
        """
        parameters = (table_name,)

    with connect(database_url) as connection:
        row = connection.execute(
            query,
            parameters,
        ).fetchone()

    return row is not None


def count_records(
    database_url: str,
    table_name: str,
) -> int:
    """Return the number of records in an approved storage table."""

    allowed_tables = {
        "insider_transactions",
        "market_prices",
        "corporate_actions",
        "research_events",
        "signals",
        "trade_runs",
        "provenance",
    }

    if table_name not in allowed_tables:
        raise ValueError("Unsupported table.")

    initialize_database(database_url)

    with connect(database_url) as connection:
        row = connection.execute(
            f"""
            SELECT COUNT(*) AS count
            FROM {_quote_identifier(table_name)}
            """
        ).fetchone()

    return int(_row_value(row, "count"))


class Repository:
    """
    Compatibility repository interface.

    This class provides the object-oriented interface expected by callers
    while preserving the existing specialized storage functions above.
    """

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url

        initialize_database(
            self.database_url
        )

    def store(
        self,
        *,
        table: str,
        record: Mapping[str, Any],
    ) -> dict[str, Any]:
        """
        Store a generic compatibility record.

        The compatibility API accepts the lightweight normalized shape used
        by the existing repository tests.

        The compatibility path is retained for existing callers and tests.
        It does not replace the validated SEC ingestion path.
        """

        allowed_tables = {
            "insider_transactions",
            "market_prices",
            "corporate_actions",
            "research_events",
            "signals",
            "trade_runs",
            "provenance",
        }

        if table not in allowed_tables:
            raise ValueError(
                f"Unsupported table: {table!r}"
            )

        if not record:
            raise ValueError(
                "record cannot be empty."
            )

        supplied = {
            str(key): value
            for key, value in record.items()
        }

        if table == "insider_transactions":
            return self._store_compat_insider(
                supplied
            )

        columns = _table_columns(
            self.database_url,
            table,
        )

        unknown = set(supplied) - columns

        if unknown:
            raise ValueError(
                "Record contains unsupported columns: "
                + ", ".join(sorted(unknown))
            )

        insert_columns = list(
            supplied.keys()
        )

        placeholder = _placeholder(
            self.database_url
        )

        placeholders = ", ".join(
            placeholder
            for _ in insert_columns
        )

        column_sql = ", ".join(
            _quote_identifier(column)
            for column in insert_columns
        )

        values = [
            supplied[column]
            for column in insert_columns
        ]

        with connect(self.database_url) as connection:
            if is_postgresql_url(self.database_url):
                cursor = connection.execute(
                    f"""
                    INSERT INTO {_quote_identifier(table)} (
                        {column_sql}
                    )
                    VALUES (
                        {placeholders}
                    )
                    RETURNING id
                    """,
                    values,
                )
                row = cursor.fetchone()

                if row is None:
                    raise RuntimeError(
                        "Generic repository insert did not return an id."
                    )

                row_id = _row_value(row, "id")
            else:
                connection.execute(
                    f"""
                    INSERT INTO {_quote_identifier(table)} (
                        {column_sql}
                    )
                    VALUES (
                        {placeholders}
                    )
                    """,
                    values,
                )

                row = connection.execute(
                    "SELECT last_insert_rowid() AS id"
                ).fetchone()

                row_id = _row_value(row, "id")

            connection.commit()

        return {
            "table": table,
            "id": row_id,
            "record": dict(record),
        }

    def _store_compat_insider(
        self,
        record: Mapping[str, Any],
        store_raw_payload: bool | None = None,
    ) -> dict[str, Any]:
        """
        Store the legacy lightweight insider-record compatibility shape.

        The permanent insider schema requires issuer and accession metadata.
        The compatibility interface supplies neither, so deterministic
        compatibility values are derived without pretending they came from
        the SEC.
        """

        source = str(
            record.get(
                "source",
                "UNKNOWN",
            )
        )

        record_hash = str(
            record.get(
                "record_hash",
                sha256_record(record),
            )
        )

        symbol = record.get(
            "symbol"
        )

        raw_payload = (
            json.dumps(
                dict(record),
                sort_keys=True,
                default=str,
            )
            if _should_store_raw_payload(store_raw_payload)
            else None
        )

        placeholder = _placeholder(
            self.database_url
        )

        values = (
            source,
            record_hash,
            "UNKNOWN",
            symbol,
            raw_payload,
            record_hash,
            utc_now(),
        )

        placeholders = ", ".join(
            placeholder
            for _ in values
        )

        with connect(self.database_url) as connection:
            if is_postgresql_url(self.database_url):
                cursor = connection.execute(
                    f"""
                    INSERT INTO insider_transactions (
                        source,
                        accession_number,
                        issuer_cik,
                        issuer_name,
                        raw_payload,
                        record_hash,
                        created_at
                    )
                    VALUES (
                        {placeholders}
                    )
                    RETURNING id
                    """,
                    values,
                )
                row = cursor.fetchone()

                if row is None:
                    raise RuntimeError(
                        "Compatibility insider insert did not return an id."
                    )

                row_id = _row_value(row, "id")
            else:
                cursor = connection.execute(
                    f"""
                    INSERT INTO insider_transactions (
                        source,
                        accession_number,
                        issuer_cik,
                        issuer_name,
                        raw_payload,
                        record_hash,
                        created_at
                    )
                    VALUES (
                        {placeholders}
                    )
                    """,
                    values,
                )

                row_id = cursor.lastrowid

            connection.commit()

        return {
            "table": "insider_transactions",
            "id": row_id,
            "record": dict(record),
    }
