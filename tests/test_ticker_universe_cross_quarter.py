"""Cross-quarter date matching tests for get_ticker_universe() archive mode."""

from __future__ import annotations

import hashlib
import io
import zipfile

from archive import ArchiveMetadata, FilesystemSECArchive
from database.connection import connect, initialize_database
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
