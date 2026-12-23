"""Cross-quarter date matching tests for get_ticker_universe() archive mode."""

from __future__ import annotations

import hashlib
import io
import json
import sqlite3
import zipfile

import pytest

import research.ticker_universe as ticker_universe_module
from archive import ArchiveMetadata, FilesystemSECArchive
from data.sec_dataset_pipeline import compute_transaction_identity
from database.connection import connect, initialize_database
from research.research_data_access import DatasetIntegrityError, PeriodNotFoundError
from research.ticker_universe import get_ticker_universe

_SOURCE_URL = "https://www.sec.gov/files/test_form345.zip"
_REFERENCE_OUTSIDE_RETENTION = "2026-Q4"


def _build_zip(rows: list[dict[str, str]]) -> bytes:
    submission_lines = [
        "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE"
    ]
    transaction_lines = [
        "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\t"
        "TRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\t"
        "DIRECT_INDIRECT_OWNERSHIP"
    ]

    for index, row in enumerate(rows):
        accession = row["accession"]
        submission_lines.append(
            "\t".join(
                [
                    accession,
                    "0000320193",
                    "Example Inc.",
                    row["ticker"],
                    row["filing_date"],
                ]
            )
        )
        transaction_lines.append(
            "\t".join(
                [
                    accession,
                    str(index + 1),
                    row["transaction_date"],
                    "P",
                    "1000",
                    "50.0",
                    "A",
                    "D",
                ]
            )
        )

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive_zip:
        archive_zip.writestr("SUBMISSION.tsv", "\n".join(submission_lines) + "\n")
        archive_zip.writestr(
            "NONDERIV_TRANS.tsv", "\n".join(transaction_lines) + "\n"
        )
    return buffer.getvalue()


def _put_archive(archive_dir, period: str, rows: list[dict[str, str]]):
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    zip_bytes = _build_zip(rows)
    archive.put(
        period,
        zip_bytes,
        ArchiveMetadata(
            period=period,
            source="SEC",
            source_url=_SOURCE_URL,
            sha256=hashlib.sha256(zip_bytes).hexdigest(),
            validation_status="validated",
            file_size_bytes=len(zip_bytes),
        ),
    )
    return archive


def test_q1_window_finds_record_filed_in_q2(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive = _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "MSFT",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-03-20",
            }
        ],
    )

    result = get_ticker_universe(
        f"sqlite:///{tmp_path / 'never_created.db'}",
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
    )

    assert result.tickers == ("AAPL", "MSFT")
    assert result.unique_ticker_count == 2
    assert result.source_transaction_count == 2


def test_q2_window_finds_record_filed_in_q1(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive = _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "GOOG",
                "filing_date": "2006-02-10",
                "transaction_date": "2006-04-15",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "NVDA",
                "filing_date": "2006-05-10",
                "transaction_date": "2006-05-08",
            }
        ],
    )

    result = get_ticker_universe(
        f"sqlite:///{tmp_path / 'never_created.db'}",
        start_date="2006-04-01",
        end_date="2006-06-30",
        archive_backend=archive,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
    )

    assert result.tickers == ("GOOG", "NVDA")
    assert result.unique_ticker_count == 2
    assert result.source_transaction_count == 2


def test_record_with_both_dates_outside_window_is_excluded(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive = _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "OLD",
                "filing_date": "2006-02-01",
                "transaction_date": "2006-01-15",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "MID",
                "filing_date": "2006-05-10",
                "transaction_date": "2006-05-08",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2006-Q3",
        [
            {
                "accession": "q3-1",
                "ticker": "FAR",
                "filing_date": "2006-07-10",
                "transaction_date": "2006-08-01",
            }
        ],
    )

    result = get_ticker_universe(
        f"sqlite:///{tmp_path / 'never_created.db'}",
        start_date="2006-04-01",
        end_date="2006-06-30",
        archive_backend=archive,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
    )

    assert result.tickers == ("MID",)
    assert result.unique_ticker_count == 1
    assert result.source_transaction_count == 1


def test_mixed_neon_and_r2_routing_counts_each_record_once(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'mixed.db'}"
    initialize_database(db_url)

    archive_dir = tmp_path / "archive"
    archive = _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-02-10",
                "transaction_date": "2006-02-08",
            }
        ],
    )
    # The same Q2 record exists in both the archive and Neon. The archive is
    # read for the cross-quarter scan, so the Neon copy must not be added again.
    _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "MSFT",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-03-20",
            }
        ],
    )

    with connect(db_url) as connection:
        connection.execute(
            "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
            ("2006-Q2", "COMPLETED", "2006-07-01T00:00:00Z"),
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at)
            VALUES ('sec', 'q2-1', 'cik1', 'MSFT', '2006-04-10',
                    '2006-03-20', 'hash-q2', 'now')
            """
        )
        connection.commit()

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q3",
        retention_years=1,
    )

    assert result.tickers == ("AAPL", "MSFT")
    assert result.unique_ticker_count == 2
    assert result.source_transaction_count == 2


def _insert_neon_row(
    db_url: str,
    *,
    accession: str,
    ticker: str,
    filing_date: str,
    transaction_date: str,
) -> None:
    with connect(db_url) as connection:
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at)
            VALUES ('sec', ?, 'cik1', ?, ?, ?, ?, 'now')
            """,
            (accession, ticker, filing_date, transaction_date, f"hash-{accession}"),
        )
        connection.commit()


def _mark_completed(db_url: str, period: str) -> None:
    with connect(db_url) as connection:
        connection.execute(
            "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
            (period, "COMPLETED", "2006-12-31T00:00:00Z"),
        )
        connection.commit()


class _PhantomListingArchive:
    """Archive wrapper that lists a quarter it cannot actually provide."""

    def __init__(self, inner, phantom_period: str) -> None:
        self._inner = inner
        self._phantom = phantom_period

    def list(self):
        return sorted(set(self._inner.list()) | {self._phantom})

    def exists(self, period: str) -> bool:
        return self._inner.exists(period)

    def get(self, period: str):
        return self._inner.get(period)

    def metadata(self, period: str):
        return self._inner.metadata(period)


def test_q1_window_finds_q2_record_when_q2_exists_only_in_neon(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'neon_only_q2.db'}"
    initialize_database(db_url)
    _insert_neon_row(
        db_url,
        accession="q2-neon-1",
        ticker="MSFT",
        filing_date="2006-04-10",
        transaction_date="2006-03-20",
    )
    _mark_completed(db_url, "2006-Q2")

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("AAPL", "MSFT")
    assert result.source_transaction_count == 2


def test_q2_window_finds_q1_record_when_q1_exists_only_in_neon(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'neon_only_q1.db'}"
    initialize_database(db_url)
    _insert_neon_row(
        db_url,
        accession="q1-neon-1",
        ticker="GOOG",
        filing_date="2006-02-10",
        transaction_date="2006-04-15",
    )
    _mark_completed(db_url, "2006-Q1")

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "NVDA",
                "filing_date": "2006-05-10",
                "transaction_date": "2006-05-08",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-04-01",
        end_date="2006-06-30",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("GOOG", "NVDA")
    assert result.source_transaction_count == 2


def test_quarter_in_both_sources_is_read_from_archive_only(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'both_sources.db'}"
    initialize_database(db_url)
    # Same quarter, same dates, different ticker in Neon. If Neon were also read
    # for this cross-quarter, ZZZ would appear and the count would be 3.
    _insert_neon_row(
        db_url,
        accession="q2-neon-1",
        ticker="ZZZ",
        filing_date="2006-04-10",
        transaction_date="2006-03-20",
    )
    _mark_completed(db_url, "2006-Q2")

    archive_dir = tmp_path / "archive"
    archive = _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "MSFT",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-03-20",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("AAPL", "MSFT")
    assert result.source_transaction_count == 2


def test_mixed_neon_and_r2_cross_quarters_do_not_double_count(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'mixed_cross.db'}"
    initialize_database(db_url)
    # Q1 exists only in Neon and is found by the Q2 window through the
    # transaction date.
    _insert_neon_row(
        db_url,
        accession="q1-neon-1",
        ticker="GOOG",
        filing_date="2006-02-10",
        transaction_date="2006-04-15",
    )
    _mark_completed(db_url, "2006-Q1")

    archive_dir = tmp_path / "archive"
    archive = _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "NVDA",
                "filing_date": "2006-05-10",
                "transaction_date": "2006-05-08",
            }
        ],
    )
    # Q3 exists only in the archive and is found by the Q2 window through the
    # transaction date.
    _put_archive(
        archive_dir,
        "2006-Q3",
        [
            {
                "accession": "q3-1",
                "ticker": "TSLA",
                "filing_date": "2006-07-10",
                "transaction_date": "2006-05-15",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-04-01",
        end_date="2006-06-30",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("GOOG", "NVDA", "TSLA")
    assert result.source_transaction_count == 3


def test_window_quarter_missing_from_both_sources_fails_closed(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'missing.db'}"
    initialize_database(db_url)

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )

    with pytest.raises(PeriodNotFoundError):
        get_ticker_universe(
            db_url,
            start_date="2006-07-01",
            end_date="2006-09-30",
            archive_backend=archive,
            reference_period="2006-Q4",
            retention_years=1,
        )


def test_cross_quarter_archive_integrity_failure_fails_closed(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'integrity.db'}"
    initialize_database(db_url)

    archive_dir = tmp_path / "archive"
    archive = _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "MSFT",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-03-20",
            }
        ],
    )
    # Corrupt the cross-quarter manifest so its checksum no longer matches.
    manifest_path = archive_dir / "2006-Q2.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(DatasetIntegrityError):
        get_ticker_universe(
            db_url,
            start_date="2006-01-01",
            end_date="2006-03-31",
            archive_backend=archive,
            reference_period="2006-Q4",
            retention_years=1,
        )


def test_neon_metadata_connection_failure_fails_closed(tmp_path, monkeypatch) -> None:
    """A Neon metadata connection failure must not return an R2-only universe."""
    db_url = f"sqlite:///{tmp_path / 'meta_connect.db'}"
    initialize_database(db_url)

    archive = _put_archive(
        tmp_path / "archive",
        "2005-Q3",
        [
            {
                "accession": "q3-1",
                "ticker": "AAPL",
                "filing_date": "2005-08-05",
                "transaction_date": "2005-08-04",
            }
        ],
    )

    scanned_transactions: list[tuple] = []

    def _fail_connect(_database_url):
        raise sqlite3.OperationalError("could not connect to Neon metadata")

    def _record_full_scan(*args, **kwargs):
        scanned_transactions.append(args)
        return []

    # Archive mode must fail closed on the metadata read instead of falling
    # back to a full-history transaction scan or an R2-only result.
    monkeypatch.setattr(ticker_universe_module, "connect", _fail_connect)
    monkeypatch.setattr(
        ticker_universe_module, "_query_neon_rows", _record_full_scan
    )

    with pytest.raises(
        sqlite3.OperationalError, match="could not connect to Neon metadata"
    ):
        get_ticker_universe(
            db_url,
            start_date="2005-07-01",
            end_date="2005-09-30",
            archive_backend=archive,
            reference_period="2006-Q4",
            retention_years=1,
        )

    assert scanned_transactions == []


def test_neon_metadata_query_failure_stays_on_metadata_only(tmp_path) -> None:
    """A metadata query failure fails closed without reading transaction rows."""
    db_url = f"sqlite:///{tmp_path / 'meta_query.db'}"
    initialize_database(db_url)

    # Both tables are dropped. The error names ingestion_state only if the
    # discovery query stays on the metadata table and never scans the full
    # historical transaction table.
    with connect(db_url) as connection:
        connection.execute("DROP TABLE ingestion_state")
        connection.execute("DROP TABLE insider_transactions")
        connection.commit()

    archive = _put_archive(
        tmp_path / "archive",
        "2005-Q3",
        [
            {
                "accession": "q3-1",
                "ticker": "AAPL",
                "filing_date": "2005-08-05",
                "transaction_date": "2005-08-04",
            }
        ],
    )

    with pytest.raises(sqlite3.OperationalError, match="ingestion_state"):
        get_ticker_universe(
            db_url,
            start_date="2005-07-01",
            end_date="2005-09-30",
            archive_backend=archive,
            reference_period="2006-Q4",
            retention_years=1,
        )


def _insert_neon_null_filing_row(
    db_url: str,
    *,
    accession: str,
    ticker: str,
    transaction_date: str,
    record_hash: str | None = None,
    source_period: str = "2006-Q1",
) -> None:
    with connect(db_url) as connection:
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at, source_period)
            VALUES ('sec', ?, 'cik1', ?, NULL, ?, ?, 'now', ?)
            """,
            (accession, ticker, transaction_date, record_hash or f"hash-{accession}", source_period),
        )
        connection.commit()


def test_neon_null_filing_date_inside_window_is_included(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'null_in_window.db'}"
    initialize_database(db_url)
    _insert_neon_null_filing_row(
        db_url,
        accession="null-1",
        ticker="AAPL",
        transaction_date="2006-02-15",
    )
    _mark_completed(db_url, "2006-Q1")

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "NVDA",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-05-08",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("AAPL",)
    assert result.source_transaction_count == 1


def test_neon_null_filing_date_outside_window_is_excluded(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'null_out_of_window.db'}"
    initialize_database(db_url)
    _insert_neon_null_filing_row(
        db_url,
        accession="null-1",
        ticker="AAPL",
        transaction_date="2005-12-15",
    )
    _mark_completed(db_url, "2006-Q1")

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "NVDA",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-05-08",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ()
    assert result.source_transaction_count == 0


def test_cross_quarter_null_filing_date_is_matched_by_transaction_window(
    tmp_path,
) -> None:
    db_url = f"sqlite:///{tmp_path / 'null_cross.db'}"
    initialize_database(db_url)
    # The NULL-filing row was ingested from the later Q2 dataset, but no period
    # column is stored. It must still be found through its transaction date.
    _insert_neon_null_filing_row(
        db_url,
        accession="null-q2",
        ticker="AAPL",
        transaction_date="2006-03-15",
        source_period="2006-Q2",
    )
    _insert_neon_row(
        db_url,
        accession="q2-late",
        ticker="GOOG",
        filing_date="2006-04-10",
        transaction_date="2006-03-20",
    )
    _mark_completed(db_url, "2006-Q2")

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "MSFT",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("AAPL", "GOOG", "MSFT")
    assert result.source_transaction_count == 3


def test_record_matching_both_date_conditions_is_counted_once(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'both_dates.db'}"
    initialize_database(db_url)
    _insert_neon_row(
        db_url,
        accession="both-1",
        ticker="AAPL",
        filing_date="2006-02-01",
        transaction_date="2006-02-10",
    )
    _mark_completed(db_url, "2006-Q1")

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "NVDA",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-05-08",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("AAPL",)
    assert result.source_transaction_count == 1


class _CountingArchive:
    """Archive wrapper that records every period read."""

    def __init__(self, inner) -> None:
        self._inner = inner
        self.read_periods: list[str] = []

    def list(self):
        return self._inner.list()

    def exists(self, period: str) -> bool:
        return self._inner.exists(period)

    def get(self, period: str):
        self.read_periods.append(period)
        return self._inner.get(period)

    def metadata(self, period: str):
        return self._inner.metadata(period)


def test_mixed_sources_read_each_cross_quarter_once(tmp_path, monkeypatch) -> None:
    db_url = f"sqlite:///{tmp_path / 'one_source.db'}"
    initialize_database(db_url)
    # Q2 exists in both sources. The archive must win and Neon must not be read
    # for that quarter. ZZZ would appear if the Neon copy were read too.
    _insert_neon_row(
        db_url,
        accession="q2-neon-1",
        ticker="ZZZ",
        filing_date="2006-04-10",
        transaction_date="2006-03-20",
    )
    _mark_completed(db_url, "2006-Q2")

    archive_dir = tmp_path / "archive"
    inner = _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2006-Q2",
        [
            {
                "accession": "q2-1",
                "ticker": "MSFT",
                "filing_date": "2006-04-10",
                "transaction_date": "2006-03-20",
            }
        ],
    )
    archive = _CountingArchive(inner)

    neon_periods: list[str] = []
    original_period_query = ticker_universe_module._query_neon_period_rows

    def _tracking_period_query(database_url, period):
        neon_periods.append(period)
        return original_period_query(database_url, period)

    monkeypatch.setattr(
        ticker_universe_module, "_query_neon_period_rows", _tracking_period_query
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("AAPL", "MSFT")
    assert result.source_transaction_count == 2
    assert "2006-Q2" in archive.read_periods
    assert "2006-Q2" not in neon_periods
    assert set(archive.read_periods).isdisjoint(neon_periods)


def test_null_filing_record_present_in_r2_and_neon_is_counted_once(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'null_duplicate.db'}"
    initialize_database(db_url)

    record_hash = compute_transaction_identity(
        accession_number="q2-null",
        transaction_type="non_derivative",
        transaction_sk="1",
        is_amendment=False,
        form_type="4",
    )
    _insert_neon_null_filing_row(
        db_url,
        accession="q2-null",
        ticker="AAPL",
        transaction_date="2006-03-15",
        record_hash=record_hash,
        source_period="2006-Q2",
    )
    _insert_neon_row(
        db_url,
        accession="q1-1",
        ticker="MSFT",
        filing_date="2006-02-01",
        transaction_date="2006-02-08",
    )
    _mark_completed(db_url, "2006-Q1")
    _mark_completed(db_url, "2006-Q2")

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q2",
        [
            {
                "accession": "q2-null",
                "ticker": "AAPL",
                "filing_date": "",
                "transaction_date": "2006-03-15",
            }
        ],
    )

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-03-31",
        archive_backend=archive,
        reference_period="2006-Q4",
        retention_years=1,
    )

    assert result.tickers == ("AAPL", "MSFT")
    assert result.source_transaction_count == 2


def test_listed_archive_quarter_that_cannot_be_read_fails_closed(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'phantom.db'}"
    initialize_database(db_url)

    archive = _put_archive(
        tmp_path / "archive",
        "2006-Q1",
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )
    # 2005-Q4 is listed but is neither readable in the archive nor inside the
    # 2006 retention window, so it must fail closed instead of reading as empty.
    listed_archive = _PhantomListingArchive(archive, "2005-Q4")

    with pytest.raises(DatasetIntegrityError):
        get_ticker_universe(
            db_url,
            start_date="2006-01-01",
            end_date="2006-03-31",
            archive_backend=listed_archive,
            reference_period="2006-Q4",
            retention_years=1,
        )
