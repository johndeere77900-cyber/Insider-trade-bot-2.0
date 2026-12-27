"""Archive integration tests for the market-data ticker universe resolution.

These tests use an isolated filesystem archive and SQLite database. They never
need production R2 credentials.
"""

from __future__ import annotations

import hashlib
import io
import zipfile
from unittest.mock import MagicMock

import pytest

from archive import ArchiveError, ArchiveMetadata, FilesystemSECArchive
from config.environment import load_environment
from data.acquisition_state import AcquisitionStateManager
from database.connection import initialize_database
from research.ticker_universe import TickerUniverseResult
from scripts.acquire_market_data import parse_args, run_acquisition

_SOURCE_URL = "https://www.sec.gov/files/test_form345.zip"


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


def _settings(
    db_url: str,
    archive_dir,
    *,
    retention_years: str = "3",
):
    return load_environment(
        {
            "DATABASE_URL": db_url,
            "SEC_USER_AGENT": "TestBot/1.0 test@example.com",
            "SEC_ARCHIVE_BACKEND": "filesystem",
            "SEC_ARCHIVE_PATH": str(archive_dir),
            "SEC_OPERATIONAL_RETENTION_YEARS": retention_years,
            "FMP_API_KEY": "test_key",
        }
    )


def _install_fake_provider(monkeypatch):
    """Replace the provider and the acquisition service with inert fakes."""
    service = MagicMock()
    report = MagicMock()
    report.source = "fmp"
    service.acquire_historical_data.return_value = report
    monkeypatch.setattr(
        "scripts.acquire_market_data.get_market_data_provider", lambda **kwargs: MagicMock()
    )
    monkeypatch.setattr(
        "scripts.acquire_market_data.MarketDataAcquisitionService", lambda provider: service
    )
    return service


def _window_args(db_url: str) -> list[str]:
    return [
        "--provider",
        "fmp",
        "--start-date",
        "2006-01-01",
        "--end-date",
        "2006-03-31",
        "--database-url",
        db_url,
    ]


def test_historical_tickers_outside_retention_resolve_through_archive(
    tmp_path, monkeypatch
) -> None:
    """An archived ticker outside the Neon retention window is discoverable."""
    db_url = f"sqlite:///{tmp_path / 'tickers.db'}"
    archive_dir = tmp_path / "archive"

    _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "old-1",
                "ticker": "OLDCO",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )
    _put_archive(
        archive_dir,
        "2026-Q2",
        [
            {
                "accession": "new-1",
                "ticker": "NEWCO",
                "filing_date": "2026-04-10",
                "transaction_date": "2026-04-09",
            }
        ],
    )
    AcquisitionStateManager(db_url).record_period_completion(
        "2026-Q2", 1, 1, 0, 0, 0, status="COMPLETED"
    )

    settings = _settings(db_url, archive_dir)
    monkeypatch.setattr(
        "scripts.acquire_market_data.load_environment", lambda *a, **k: settings
    )
    service = _install_fake_provider(monkeypatch)

    report, unique_ticker_count = run_acquisition(parse_args(_window_args(db_url)))

    requested_symbols = service.acquire_historical_data.call_args.kwargs["symbols"]
    assert requested_symbols == ("OLDCO",)
    assert unique_ticker_count == 1
    assert report is service.acquire_historical_data.return_value


def test_authoritative_reference_period_and_configured_retention_are_passed(
    tmp_path, monkeypatch
) -> None:
    """The resolved period and the configured retention value reach the helper."""
    db_url = f"sqlite:///{tmp_path / 'capture.db'}"
    archive_dir = tmp_path / "archive"
    settings = _settings(db_url, archive_dir, retention_years="2")

    captured: dict[str, object] = {}

    def fake_universe(**kwargs):
        captured.update(kwargs)
        return TickerUniverseResult(
            tickers=("AAPL",), unique_ticker_count=1, source_transaction_count=1
        )

    archive_sentinel = object()
    monkeypatch.setattr(
        "scripts.acquire_market_data.get_ticker_universe", fake_universe
    )
    monkeypatch.setattr(
        "scripts.acquire_market_data.get_latest_authoritative_sec_period",
        lambda database_url, backend: "2026-Q2",
    )
    monkeypatch.setattr(
        "scripts.acquire_market_data.build_archive_backend",
        lambda configured: archive_sentinel,
    )
    monkeypatch.setattr(
        "scripts.acquire_market_data.load_environment", lambda *a, **k: settings
    )
    _install_fake_provider(monkeypatch)

    run_acquisition(parse_args(_window_args(db_url)))

    assert captured["database_url"] == db_url
    assert captured["start_date"] == "2006-01-01"
    assert captured["end_date"] == "2006-03-31"
    assert captured["archive_backend"] is archive_sentinel
    assert captured["reference_period"] == "2026-Q2"
    assert captured["retention_years"] == 2


def test_explicit_symbols_path_is_unchanged(tmp_path, monkeypatch) -> None:
    """--symbols never touches the archive or the ticker universe helper."""
    db_url = f"sqlite:///{tmp_path / 'symbols.db'}"
    settings = _settings(db_url, tmp_path / "archive")
    monkeypatch.setattr(
        "scripts.acquire_market_data.load_environment", lambda *a, **k: settings
    )

    def forbidden(*args, **kwargs):
        raise AssertionError("archive resolution must not run for --symbols")

    monkeypatch.setattr("scripts.acquire_market_data.build_archive_backend", forbidden)
    monkeypatch.setattr("scripts.acquire_market_data.get_ticker_universe", forbidden)
    service = _install_fake_provider(monkeypatch)

    args = parse_args(
        [
            "--provider",
            "fmp",
            "--symbols",
            " aapl, MSFT ,aapl ",
            "--start-date",
            "2026-01-02",
            "--end-date",
            "2026-01-05",
            "--database-url",
            db_url,
        ]
    )
    _, unique_ticker_count = run_acquisition(args)

    assert unique_ticker_count == 2
    assert service.acquire_historical_data.call_args.kwargs["symbols"] == (
        "AAPL",
        "MSFT",
    )


def test_archive_verification_failure_fails_closed(tmp_path, monkeypatch) -> None:
    """An archive failure never returns an incomplete Neon-only universe."""
    db_url = f"sqlite:///{tmp_path / 'archive_failure.db'}"
    settings = _settings(db_url, tmp_path / "archive")
    monkeypatch.setattr(
        "scripts.acquire_market_data.load_environment", lambda *a, **k: settings
    )

    def boom(configured):
        raise ArchiveError("403 AccessDenied: R2 credentials rejected")

    monkeypatch.setattr("scripts.acquire_market_data.build_archive_backend", boom)
    service = _install_fake_provider(monkeypatch)

    with pytest.raises(ArchiveError, match="403 AccessDenied"):
        run_acquisition(parse_args(_window_args(db_url)))

    service.acquire_historical_data.assert_not_called()


def test_missing_authoritative_period_fails_closed(tmp_path, monkeypatch) -> None:
    """No cross-verified authoritative period stops the run before acquisition."""
    db_url = f"sqlite:///{tmp_path / 'no_authority.db'}"
    settings = _settings(db_url, tmp_path / "archive")
    monkeypatch.setattr(
        "scripts.acquire_market_data.load_environment", lambda *a, **k: settings
    )
    monkeypatch.setattr(
        "scripts.acquire_market_data.build_archive_backend", lambda configured: object()
    )

    def no_authority(database_url, backend):
        raise RuntimeError(
            "No authoritative SEC dataset period is available: no period is both "
            "COMPLETED in ingestion state and independently verified in the archive."
        )

    monkeypatch.setattr(
        "scripts.acquire_market_data.get_latest_authoritative_sec_period", no_authority
    )
    service = _install_fake_provider(monkeypatch)

    with pytest.raises(RuntimeError, match="No authoritative SEC dataset period"):
        run_acquisition(parse_args(_window_args(db_url)))

    service.acquire_historical_data.assert_not_called()


def test_missing_authoritative_period_value_fails_safely(tmp_path, monkeypatch) -> None:
    """A missing period value is rejected by the universe helper, not ignored."""
    db_url = f"sqlite:///{tmp_path / 'invalid_authority.db'}"
    archive_dir = tmp_path / "archive"
    initialize_database(db_url)
    _put_archive(
        archive_dir,
        "2006-Q1",
        [
            {
                "accession": "old-1",
                "ticker": "OLDCO",
                "filing_date": "2006-01-05",
                "transaction_date": "2006-01-04",
            }
        ],
    )
    settings = _settings(db_url, archive_dir)
    monkeypatch.setattr(
        "scripts.acquire_market_data.load_environment", lambda *a, **k: settings
    )
    monkeypatch.setattr(
        "scripts.acquire_market_data.get_latest_authoritative_sec_period",
        lambda database_url, backend: "",
    )
    service = _install_fake_provider(monkeypatch)

    with pytest.raises(ValueError, match="reference_period is required"):
        run_acquisition(parse_args(_window_args(db_url)))

    service.acquire_historical_data.assert_not_called()
