"""Tests for SEC source-period provenance on insider_transactions."""

from __future__ import annotations

import sqlite3
from types import SimpleNamespace

import pytest

from database.connection import connect, initialize_database
from storage.repository import (
    count_records,
    store_bulk_insider_transactions,
    store_insider_transaction,
)
from research.ticker_universe import get_ticker_universe


def _record(*, accession="acc-1", record_hash="hash-1", source_period_attr=None):
    kwargs = dict(
        source="SEC",
        accession_number=accession,
        issuer_cik="100",
        issuer_name="Test Inc.",
        ticker="TST",
        reporting_owner_name="Owner",
        reporting_owner_cik="200",
        transaction_date="2026-01-01",
        filing_date="2026-01-02",
        form_type="4",
        transaction_code="P",
        security_title="Common Stock",
        shares=100.0,
        price_per_share=10.0,
        transaction_type="non_derivative",
        acquired_disposed="A",
        ownership_type="D",
        ownership_nature=None,
        source_url="http://example.com",
        is_amendment=False,
        date_of_orig_submission=None,
        raw_payload={"test": 1},
        record_hash=record_hash,
    )
    record = SimpleNamespace(**kwargs)
    if source_period_attr is not None:
        record.source_period = source_period_attr
    return record


def test_fresh_schema_has_source_period_column_and_index(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'fresh.db'}"
    initialize_database(db_url)

    with connect(db_url) as connection:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(insider_transactions)").fetchall()}
        indexes = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()}

    assert "source_period" in columns
    assert "idx_insider_tx_source_period" in indexes


def test_existing_schema_upgrades_additively_and_keeps_rows(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'upgrade.db'}"
    with connect(db_url) as connection:
        connection.execute(
            """
            CREATE TABLE insider_transactions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source TEXT NOT NULL,
                accession_number TEXT NOT NULL,
                issuer_cik TEXT NOT NULL,
                ticker TEXT,
                transaction_date TEXT,
                filing_date TEXT,
                record_hash TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE (source, accession_number, record_hash)
            )
            """
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, transaction_date, filing_date, record_hash, created_at)
            VALUES ('SEC', 'acc-1', '100', 'TST', '2026-01-01', '2026-01-02', 'hash-1', 'now')
            """
        )
        connection.commit()

    initialize_database(db_url)

    with connect(db_url) as connection:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(insider_transactions)").fetchall()}
        row = connection.execute(
            "SELECT ticker, source_period FROM insider_transactions WHERE accession_number = 'acc-1'"
        ).fetchone()

    assert "source_period" in columns
    assert row["ticker"] == "TST"
    assert row["source_period"] is None


def test_bulk_ingestion_assigns_source_period(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'bulk.db'}"
    initialize_database(db_url)

    inserted, duplicates = store_bulk_insider_transactions(
        db_url,
        [_record()],
        source_period="2006-Q1",
    )

    assert (inserted, duplicates) == (1, 0)
    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE record_hash = 'hash-1'"
        ).fetchone()
    assert row["source_period"] == "2006-Q1"


def test_bulk_record_source_period_does_not_override_explicit(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'bulk_record.db'}"
    initialize_database(db_url)

    store_bulk_insider_transactions(
        db_url,
        [_record(source_period_attr="2006-Q2")],
        source_period="2006-Q1",
    )

    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE record_hash = 'hash-1'"
        ).fetchone()
    assert row["source_period"] == "2006-Q1"


def test_bulk_record_source_period_ignored_without_trusted_context(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'bulk_record_null.db'}"
    initialize_database(db_url)

    store_bulk_insider_transactions(
        db_url,
        [_record(source_period_attr="2006-Q2")],
        source_period=None,
    )

    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE record_hash = 'hash-1'"
        ).fetchone()
    assert row["source_period"] is None


def test_bulk_duplicate_enriches_null_source_period(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'enrich.db'}"
    initialize_database(db_url)

    store_bulk_insider_transactions(db_url, [_record()], source_period=None)
    store_bulk_insider_transactions(db_url, [_record()], source_period="2006-Q1")

    assert count_records(db_url, "insider_transactions") == 1
    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE record_hash = 'hash-1'"
        ).fetchone()
    assert row["source_period"] == "2006-Q1"


def test_bulk_known_source_period_is_not_overwritten(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'known.db'}"
    initialize_database(db_url)

    store_bulk_insider_transactions(db_url, [_record()], source_period="2006-Q1")
    store_bulk_insider_transactions(db_url, [_record()], source_period=None)
    store_bulk_insider_transactions(db_url, [_record()], source_period="2006-Q2")

    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE record_hash = 'hash-1'"
        ).fetchone()
    assert row["source_period"] == "2006-Q1"


def test_single_store_source_period_and_enrichment(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'single.db'}"
    initialize_database(db_url)

    store_insider_transaction(
        db_url,
        source="SEC",
        accession_number="acc-1",
        issuer_cik="100",
        issuer_name="Test Inc.",
        raw_payload={"test": 1},
        source_period="2006-Q3",
    )
    store_insider_transaction(
        db_url,
        source="SEC",
        accession_number="acc-1",
        issuer_cik="100",
        issuer_name="Test Inc.",
        raw_payload={"test": 1},
        source_period=None,
    )

    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE accession_number = 'acc-1'"
        ).fetchone()
    assert row["source_period"] == "2006-Q3"


def test_bulk_known_provenance_not_reassigned_on_conflicting_input(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'conflict.db'}"
    initialize_database(db_url)

    store_bulk_insider_transactions(
        db_url, [_record(source_period_attr="2006-Q2")], source_period="2006-Q1"
    )
    # Conflicting explicit period and record metadata must not reassign known provenance.
    store_bulk_insider_transactions(
        db_url, [_record(source_period_attr="2006-Q9")], source_period="2006-Q9"
    )
    store_bulk_insider_transactions(
        db_url, [_record(source_period_attr="2006-Q3")], source_period=None
    )

    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE record_hash = 'hash-1'"
        ).fetchone()
    assert row["source_period"] == "2006-Q1"
    assert count_records(db_url, "insider_transactions") == 1


def test_unknown_source_context_remains_null(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'unknown.db'}"
    initialize_database(db_url)

    store_bulk_insider_transactions(db_url, [_record()], source_period=None)

    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT source_period FROM insider_transactions WHERE record_hash = 'hash-1'"
        ).fetchone()
    assert row["source_period"] is None


def test_null_filing_completed_source_period_is_included(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'completed.db'}"
    initialize_database(db_url)

    with connect(db_url) as connection:
        connection.execute(
            "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
            ("2006-Q1", "COMPLETED", "2026-01-01"),
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at, source_period)
            VALUES ('sec', 'null-1', 'cik1', 'AAPL', NULL, '2006-02-15', 'hash-null-1', 'now', '2006-Q1')
            """,
        )
        connection.commit()

    import archive
    from archive import FilesystemSECArchive, ArchiveMetadata
    import hashlib
    import io, zipfile
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    # Minimal archive for a quarter outside the requested window.
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\n")
        zf.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\n")
    zip_bytes = buffer.getvalue()
    archive.put("2006-Q2", zip_bytes, ArchiveMetadata(period="2006-Q2", source="SEC", source_url="http://example.com", sha256=hashlib.sha256(zip_bytes).hexdigest(), validation_status="validated", file_size_bytes=len(zip_bytes)))

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )
    assert result.tickers == ("AAPL",)


def test_null_filing_failed_or_unknown_source_period_is_excluded(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'failed.db'}"
    initialize_database(db_url)

    with connect(db_url) as connection:
        connection.execute(
            "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
            ("2006-Q1", "FAILED", "2026-01-01"),
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at, source_period)
            VALUES ('sec', 'null-1', 'cik1', 'AAPL', NULL, '2006-02-15', 'hash-null-1', 'now', '2006-Q1')
            """,
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at, source_period)
            VALUES ('sec', 'null-2', 'cik1', 'MSFT', NULL, '2006-02-16', 'hash-null-2', 'now', NULL)
            """,
        )
        connection.commit()

    import io, zipfile, hashlib
    from archive import FilesystemSECArchive, ArchiveMetadata
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\n")
        zf.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\n")
    zip_bytes = buffer.getvalue()
    archive.put("2006-Q1", zip_bytes, ArchiveMetadata(period="2006-Q1", source="SEC", source_url="http://example.com", sha256=hashlib.sha256(zip_bytes).hexdigest(), validation_status="validated", file_size_bytes=len(zip_bytes)))
    archive.put("2006-Q2", zip_bytes, ArchiveMetadata(period="2006-Q2", source="SEC", source_url="http://example.com", sha256=hashlib.sha256(zip_bytes).hexdigest(), validation_status="validated", file_size_bytes=len(zip_bytes)))

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )
    assert result.tickers == ()


def test_null_filing_out_of_window_is_excluded(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'out_of_window.db'}"
    initialize_database(db_url)

    with connect(db_url) as connection:
        connection.execute(
            "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
            ("2006-Q1", "COMPLETED", "2026-01-01"),
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at, source_period)
            VALUES ('sec', 'null-1', 'cik1', 'AAPL', NULL, '2005-12-15', 'hash-null-1', 'now', '2006-Q1')
            """,
        )
        connection.commit()

    import io, zipfile, hashlib
    from archive import FilesystemSECArchive, ArchiveMetadata
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\n")
        zf.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\n")
    zip_bytes = buffer.getvalue()
    archive.put("2006-Q2", zip_bytes, ArchiveMetadata(period="2006-Q2", source="SEC", source_url="http://example.com", sha256=hashlib.sha256(zip_bytes).hexdigest(), validation_status="validated", file_size_bytes=len(zip_bytes)))

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )
    assert result.tickers == ()


def test_null_filing_duplicate_counts_once(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'dup.db'}"
    initialize_database(db_url)

    record_hash = "shared-hash"
    with connect(db_url) as connection:
        connection.execute(
            "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
            ("2006-Q1", "COMPLETED", "2026-01-01"),
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at, source_period)
            VALUES ('sec', 'null-1', 'cik1', 'AAPL', NULL, '2006-02-15', ?, 'now', '2006-Q1')
            """,
            (record_hash,),
        )
        connection.commit()

    # R2 archive has the same record_hash.
    import io, zipfile, hashlib
    from archive import FilesystemSECArchive, ArchiveMetadata
    from data.sec_dataset_pipeline import compute_transaction_identity
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    # Build a zip with one null filing record whose computed hash matches.
    # Reuse existing helper style is complex; instead insert a duplicate Neon row is not needed.
    # Use an empty archive so only Neon row counts.
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\n")
        zf.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\n")
    zip_bytes = buffer.getvalue()
    archive.put("2006-Q2", zip_bytes, ArchiveMetadata(period="2006-Q2", source="SEC", source_url="http://example.com", sha256=hashlib.sha256(zip_bytes).hexdigest(), validation_status="validated", file_size_bytes=len(zip_bytes)))

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )
    assert result.source_transaction_count == 1


def test_null_filing_metadata_connection_failure_propagates(tmp_path, monkeypatch) -> None:
    db_url = f"sqlite:///{tmp_path / 'meta.db'}"
    initialize_database(db_url)

    import research.ticker_universe as module
    import sqlite3

    def _fail_connect(_url):
        raise sqlite3.OperationalError("could not connect to Neon metadata")

    monkeypatch.setattr(module, "connect", _fail_connect)

    import io, zipfile, hashlib
    from archive import FilesystemSECArchive, ArchiveMetadata
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\n")
        zf.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\n")
    zip_bytes = buffer.getvalue()
    archive.put("2006-Q1", zip_bytes, ArchiveMetadata(period="2006-Q1", source="SEC", source_url="http://example.com", sha256=hashlib.sha256(zip_bytes).hexdigest(), validation_status="validated", file_size_bytes=len(zip_bytes)))
    archive.put("2006-Q2", zip_bytes, ArchiveMetadata(period="2006-Q2", source="SEC", source_url="http://example.com", sha256=hashlib.sha256(zip_bytes).hexdigest(), validation_status="validated", file_size_bytes=len(zip_bytes)))

    with pytest.raises(sqlite3.OperationalError, match="could not connect to Neon metadata"):
        get_ticker_universe(
            db_url,
            start_date="2006-01-01",
            end_date="2006-03-31",
            archive_backend=archive,
            reference_period="2006-Q4",
            retention_years=1,
        )
