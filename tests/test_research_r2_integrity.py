"""Focused tests for historical R2 retrieval integrity and ticker-universe routing."""

from __future__ import annotations

import hashlib
import io
import json
import zipfile

import pytest

from archive import ArchiveMetadata, FilesystemSECArchive
from database.connection import connect, initialize_database
from research.research_data_access import (
    DatasetIntegrityError,
    PeriodNotFoundError,
    get_historical_transactions,
)
from research.ticker_universe import get_ticker_universe

_PERIOD = "2006-Q1"
_REFERENCE_OUTSIDE_RETENTION = "2026-Q4"
_SOURCE_URL = "https://www.sec.gov/files/2006q1_form345.zip"


def _build_zip(rows: list[dict[str, str]], *, compression: int = zipfile.ZIP_DEFLATED) -> bytes:
    """Build a synthetic SEC bulk dataset ZIP with the required TSV files."""
    submission_lines = [
        "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE"
    ]
    transaction_lines = [
        "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\t"
        "TRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\t"
        "DIRECT_INDIRECT_OWNERSHIP"
    ]

    for index, row in enumerate(rows):
        accession = row.get("accession", f"0000000001-06-00000{index}")
        submission_lines.append(
            "\t".join(
                [
                    accession,
                    row.get("cik", "0000320193"),
                    row.get("issuer", "Example Inc."),
                    row.get("ticker", "AAPL"),
                    row.get("filing_date", "2006-02-10"),
                ]
            )
        )
        transaction_lines.append(
            "\t".join(
                [
                    accession,
                    str(index + 1),
                    row.get("transaction_date", "2006-02-08"),
                    row.get("code", "P"),
                    "1000",
                    "50.0",
                    "A",
                    "D",
                ]
            )
        )

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=compression) as archive_zip:
        archive_zip.writestr("SUBMISSION.tsv", "\n".join(submission_lines) + "\n")
        archive_zip.writestr("NONDERIV_TRANS.tsv", "\n".join(transaction_lines) + "\n")
    return buffer.getvalue()


def _manifest_dict(period: str, zip_bytes: bytes) -> dict:
    return {
        "period": period,
        "source": "SEC",
        "source_url": _SOURCE_URL,
        "sha256": hashlib.sha256(zip_bytes).hexdigest(),
        "retrieved_at": "2026-12-01T00:00:00+00:00",
        "archive_path": f"{period}.zip",
        "validation_status": "validated",
        "file_size_bytes": len(zip_bytes),
    }


def _write_raw_manifest(archive_dir, period: str, data) -> None:
    path = archive_dir / f"{period}.json"
    if isinstance(data, str):
        path.write_text(data, encoding="utf-8")
    else:
        path.write_text(json.dumps(data), encoding="utf-8")


def _put_valid_archive(archive_dir, period: str, zip_bytes: bytes, source_url: str = _SOURCE_URL):
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    metadata = ArchiveMetadata(
        period=period,
        source="SEC",
        source_url=source_url,
        validation_status="validated",
    )
    archive.put(period, zip_bytes, metadata)
    return archive


def _corrupt_first_entry_data(zip_bytes: bytes) -> bytes:
    """Flip one byte in the first stored entry so its CRC no longer matches."""
    raw = bytearray(zip_bytes)
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive_zip:
        info = archive_zip.infolist()[0]
        name_length = int.from_bytes(
            raw[info.header_offset + 26 : info.header_offset + 28], "little"
        )
        extra_length = int.from_bytes(
            raw[info.header_offset + 28 : info.header_offset + 30], "little"
        )
        data_offset = info.header_offset + 30 + name_length + extra_length
    raw[data_offset] ^= 0xFF
    return bytes(raw)


def _sqlite_url(tmp_path, name: str) -> str:
    return f"sqlite:///{tmp_path / name}"


def test_r2_archive_with_valid_manifest_is_parsed(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    zip_bytes = _build_zip([{"ticker": "AAPL"}])
    archive = _put_valid_archive(archive_dir, _PERIOD, zip_bytes)

    records = get_historical_transactions(
        _sqlite_url(tmp_path, "valid.db"),
        archive,
        _PERIOD,
        _PERIOD,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
    )

    assert len(records) == 1
    assert records[0].ticker == "AAPL"
    assert records[0].source_url == _SOURCE_URL


@pytest.mark.parametrize(
    "mutate",
    [
        lambda data: {**data, "sha256": "0" * 64},
        lambda data: {**data, "file_size_bytes": data["file_size_bytes"] + 1},
        lambda data: {**data, "period": "2005-Q4"},
        lambda data: {**data, "source": "OTHER"},
        lambda data: {**data, "validation_status": "unvalidated"},
        lambda data: {**data, "sha256": "not-a-sha256"},
    ],
    ids=[
        "checksum-mismatch",
        "size-mismatch",
        "wrong-period",
        "wrong-source",
        "not-validated",
        "malformed-sha256",
    ],
)
def test_r2_manifest_mismatch_fails_closed(tmp_path, mutate) -> None:
    archive_dir = tmp_path / "archive"
    archive_dir.mkdir()
    zip_bytes = _build_zip([{"ticker": "AAPL"}])
    (archive_dir / f"{_PERIOD}.zip").write_bytes(zip_bytes)
    _write_raw_manifest(archive_dir, _PERIOD, mutate(_manifest_dict(_PERIOD, zip_bytes)))
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    with pytest.raises(DatasetIntegrityError):
        get_historical_transactions(
            _sqlite_url(tmp_path, "mismatch.db"),
            archive,
            _PERIOD,
            _PERIOD,
            reference_period=_REFERENCE_OUTSIDE_RETENTION,
        )


def test_r2_malformed_manifest_fails_closed(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive_dir.mkdir()
    zip_bytes = _build_zip([{"ticker": "AAPL"}])
    (archive_dir / f"{_PERIOD}.zip").write_bytes(zip_bytes)
    _write_raw_manifest(archive_dir, _PERIOD, "{ not valid json")
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    with pytest.raises(DatasetIntegrityError):
        get_historical_transactions(
            _sqlite_url(tmp_path, "malformed.db"),
            archive,
            _PERIOD,
            _PERIOD,
            reference_period=_REFERENCE_OUTSIDE_RETENTION,
        )


def test_r2_crc_failure_fails_closed(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive_dir.mkdir()
    valid_zip = _build_zip([{"ticker": "AAPL"}], compression=zipfile.ZIP_STORED)
    corrupt_zip = _corrupt_first_entry_data(valid_zip)
    (archive_dir / f"{_PERIOD}.zip").write_bytes(corrupt_zip)
    # The manifest matches the corrupt bytes, so only ZIP/CRC validation can catch it.
    _write_raw_manifest(
        archive_dir, _PERIOD, _manifest_dict(_PERIOD, corrupt_zip)
    )
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    with pytest.raises(DatasetIntegrityError, match="integrity"):
        get_historical_transactions(
            _sqlite_url(tmp_path, "crc.db"),
            archive,
            _PERIOD,
            _PERIOD,
            reference_period=_REFERENCE_OUTSIDE_RETENTION,
        )


def test_r2_manifest_source_url_reaches_parser(tmp_path, monkeypatch) -> None:
    archive_dir = tmp_path / "archive"
    zip_bytes = _build_zip([{"ticker": "AAPL"}])
    archive = _put_valid_archive(archive_dir, _PERIOD, zip_bytes)

    captured: dict[str, str] = {}

    def fake_parse(zip_payload, source_url=""):
        captured["source_url"] = source_url
        return iter(())

    monkeypatch.setattr(
        "research.research_data_access.parse_dataset_zip", fake_parse
    )

    records = get_historical_transactions(
        _sqlite_url(tmp_path, "source_url.db"),
        archive,
        _PERIOD,
        _PERIOD,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
    )

    assert records == []
    assert captured["source_url"] == _SOURCE_URL


def test_invalid_r2_archive_never_reaches_parser(tmp_path, monkeypatch) -> None:
    archive_dir = tmp_path / "archive"
    archive_dir.mkdir()
    zip_bytes = _build_zip([{"ticker": "AAPL"}])
    (archive_dir / f"{_PERIOD}.zip").write_bytes(zip_bytes)
    data = _manifest_dict(_PERIOD, zip_bytes)
    data["sha256"] = "f" * 64
    _write_raw_manifest(archive_dir, _PERIOD, data)
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    def forbidden_parse(*args, **kwargs):
        raise AssertionError("parse_dataset_zip must not run for an invalid archive")

    monkeypatch.setattr(
        "research.research_data_access.parse_dataset_zip", forbidden_parse
    )

    with pytest.raises(DatasetIntegrityError):
        get_historical_transactions(
            _sqlite_url(tmp_path, "no_parse.db"),
            archive,
            _PERIOD,
            _PERIOD,
            reference_period=_REFERENCE_OUTSIDE_RETENTION,
        )


# ---------------------------------------------------------------------------
# Ticker universe tests
# ---------------------------------------------------------------------------


def test_ticker_universe_from_r2_without_neon_transaction_rows(tmp_path) -> None:
    db_url = _sqlite_url(tmp_path, "r2_only.db")
    initialize_database(db_url)
    archive_dir = tmp_path / "archive"
    zip_bytes = _build_zip(
        [
            {"accession": "a1", "ticker": " msft ", "filing_date": "2006-01-05", "transaction_date": "2006-01-04"},
            {"accession": "a2", "ticker": "AAPL", "filing_date": "2006-01-06", "transaction_date": "2006-01-05"},
            {"accession": "a3", "ticker": "aapl", "filing_date": "2006-01-07", "transaction_date": "2006-01-06"},
            {"accession": "a4", "ticker": "GOOG", "filing_date": "2006-02-01", "transaction_date": "2006-01-09"},
            {"accession": "a5", "ticker": "TSLA", "filing_date": "2006-02-02", "transaction_date": "2006-02-02"},
        ]
    )
    archive = _put_valid_archive(archive_dir, _PERIOD, zip_bytes)

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-01-10",
        archive_backend=archive,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
    )

    # a4 matches through transaction_date even though its filing_date is outside.
    assert result.tickers == ("AAPL", "GOOG", "MSFT")
    assert result.unique_ticker_count == 3
    assert result.source_transaction_count == 4


def test_ticker_universe_r2_read_does_not_initialize_database(tmp_path) -> None:
    fresh_db_path = tmp_path / "never_created.db"
    db_url = f"sqlite:///{fresh_db_path}"
    archive_dir = tmp_path / "archive"
    archive = _put_valid_archive(archive_dir, _PERIOD, _build_zip([{"ticker": "AAPL"}]))

    get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-01-10",
        archive_backend=archive,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
    )

    assert not fresh_db_path.exists()


def test_ticker_universe_routes_neon_and_r2_once_per_quarter(tmp_path) -> None:
    db_url = _sqlite_url(tmp_path, "mixed.db")
    initialize_database(db_url)
    archive_dir = tmp_path / "archive"
    q1_zip = _build_zip(
        [
            {
                "accession": "q1-1",
                "ticker": "AAPL",
                "filing_date": "2006-02-10",
                "transaction_date": "2006-02-08",
            }
        ]
    )
    archive = _put_valid_archive(archive_dir, "2006-Q1", q1_zip)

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
            VALUES ('sec', 'q2-1', 'cik1', 'NVDA', '2006-05-10',
                    '2006-05-08', 'hash-q2', 'now')
            """
        )
        connection.commit()

    result = get_ticker_universe(
        db_url,
        start_date="2006-01-01",
        end_date="2006-06-30",
        archive_backend=archive,
        reference_period="2006-Q3",
        retention_years=1,
    )

    assert result.tickers == ("AAPL", "NVDA")
    assert result.unique_ticker_count == 2
    assert result.source_transaction_count == 2


def test_ticker_universe_missing_archive_fails_closed(tmp_path) -> None:
    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty_archive"))

    with pytest.raises(PeriodNotFoundError, match="2006-Q1"):
        get_ticker_universe(
            _sqlite_url(tmp_path, "missing.db"),
            start_date="2006-01-01",
            end_date="2006-01-10",
            archive_backend=archive,
            reference_period=_REFERENCE_OUTSIDE_RETENTION,
        )


def test_ticker_universe_invalid_archive_fails_closed(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive_dir.mkdir()
    zip_bytes = _build_zip([{"ticker": "AAPL"}])
    (archive_dir / f"{_PERIOD}.zip").write_bytes(zip_bytes)
    data = _manifest_dict(_PERIOD, zip_bytes)
    data["sha256"] = "e" * 64
    _write_raw_manifest(archive_dir, _PERIOD, data)
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    with pytest.raises(DatasetIntegrityError):
        get_ticker_universe(
            _sqlite_url(tmp_path, "invalid.db"),
            start_date="2006-01-01",
            end_date="2006-01-10",
            archive_backend=archive,
            reference_period=_REFERENCE_OUTSIDE_RETENTION,
        )


def test_ticker_universe_legacy_neon_only_call_is_unchanged(tmp_path) -> None:
    db_url = _sqlite_url(tmp_path, "legacy.db")
    initialize_database(db_url)

    with connect(db_url) as connection:
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at)
            VALUES
                ('sec', 'acc1', 'cik1', ' msft ', '2006-01-05', '2006-01-04', 'h1', 'now'),
                ('sec', 'acc2', 'cik2', 'AAPL', '2006-01-06', '2006-01-05', 'h2', 'now'),
                ('sec', 'acc3', 'cik3', 'aapl', '2006-02-07', '2006-01-06', 'h3', 'now')
            """
        )
        connection.commit()

    result = get_ticker_universe(
        db_url, start_date="2006-01-01", end_date="2006-01-10"
    )

    assert result.tickers == ("AAPL", "MSFT")
    assert result.unique_ticker_count == 2
    assert result.source_transaction_count == 3


def test_r2_only_does_not_query_neon_for_completed_period(tmp_path, monkeypatch) -> None:
    import hashlib
    import io
    import zipfile

    from archive.filesystem import FilesystemSECArchive
    from archive.interface import ArchiveMetadata
    from archive.normalized import FilesystemNormalizedArchive, export_period_to_normalized_archive
    from database.connection import connect, initialize_database
    from research.research_data_access import get_normalized_historical_transactions

    db_url = f"sqlite:///{tmp_path / 'completed.db'}"
    initialize_database(db_url)
    with connect(db_url) as connection:
        connection.execute(
            "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
            (_PERIOD, "COMPLETED", "2026-01-01T00:00:00Z"),
        )
        connection.commit()

    archive_dir = tmp_path / "archive"
    zip_bytes = _build_zip([{"ticker": "AAPL"}])
    archive = _put_valid_archive(archive_dir, _PERIOD, zip_bytes)
    norm_dir = tmp_path / "normalized"
    normalized = FilesystemNormalizedArchive(base_path=str(norm_dir))
    meta = archive.metadata(_PERIOD)
    export_period_to_normalized_archive(
        _PERIOD,
        zip_bytes,
        meta,
        normalized,
        source_zip_object_key=meta.archive_path,
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=meta.file_size_bytes,
        source_identity=meta.source_url,
    )

    def fail_connect(*args, **kwargs):
        raise AssertionError("Neon must not be queried in R2-only mode")

    monkeypatch.setattr("research.research_data_access.connect", fail_connect)

    records = get_normalized_historical_transactions(
        db_url,
        normalized,
        _PERIOD,
        _PERIOD,
        reference_period=_REFERENCE_OUTSIDE_RETENTION,
        source_archive_backend=archive,
    )

    assert len(records) == 1
