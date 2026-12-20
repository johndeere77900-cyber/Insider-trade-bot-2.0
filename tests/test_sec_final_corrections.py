"""Regression tests for the final SEC production-safety corrections."""

from __future__ import annotations

import sqlite3
import zipfile
from pathlib import Path

import pytest

from archive import FilesystemSECArchive
from data.acquisition_state import (
    AcquisitionStateManager,
    get_latest_available_sec_period,
    resolve_retention_reference_period,
)
from database.connection import connect, initialize_database
from scripts.verify_lean_storage import (
    IsolationError,
    check_database_is_empty,
)


def test_check_database_empty_connection_failure_raises(monkeypatch) -> None:
    def _boom(*a, **k):
        raise RuntimeError("connection refused")

    monkeypatch.setattr("database.connection.connect", _boom)
    monkeypatch.setattr("scripts.verify_lean_storage.connect", _boom, raising=False)

    with pytest.raises(IsolationError, match="Database isolation check failed|connection"):
        check_database_is_empty("postgresql://user:pass@127.0.0.1:1/nope")


def test_check_database_empty_unreachable_postgres_raises() -> None:
    with pytest.raises(IsolationError):
        check_database_is_empty("postgresql://user:pass@127.0.0.1:1/nope")


def test_check_database_empty_nonexistent_sqlite_raises(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.db"
    with pytest.raises(IsolationError, match="does not exist"):
        check_database_is_empty(f"sqlite:///{missing}")


def test_check_database_empty_schema_introspection_failure_raises(tmp_path: Path, monkeypatch) -> None:
    db_url = f"sqlite:///{tmp_path / 'intro.db'}"
    initialize_database(db_url)

    def _fail_introspection(conn, database_url):
        raise RuntimeError("introspection boom")

    monkeypatch.setattr("scripts.verify_lean_storage._application_tables", _fail_introspection)
    with pytest.raises(IsolationError, match="Database isolation check failed|Schema introspection"):
        check_database_is_empty(db_url)


def test_check_database_empty_missing_individual_table_tolerated(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'missing_table.db'}"
    sqlite3.connect(str(tmp_path / "missing_table.db")).close()
    check_database_is_empty(db_url)


def test_check_database_empty_nonempty_table_raises(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'nonempty.db'}"
    initialize_database(db_url)
    with connect(db_url) as conn:
        conn.execute(
            "INSERT INTO insider_transactions (source, accession_number, issuer_cik, record_hash, created_at) "
            "VALUES ('SEC', 'a', 'c', 'h', '2026-01-01')"
        )
        conn.commit()

    with pytest.raises(IsolationError, match="insider_transactions"):
        check_database_is_empty(db_url)


def test_check_database_empty_genuinely_empty_passes(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'empty.db'}"
    initialize_database(db_url)
    check_database_is_empty(db_url)


def test_latest_available_sec_period_invalid_reference_raises() -> None:
    with pytest.raises(ValueError, match="Invalid SEC coverage reference"):
        get_latest_available_sec_period(sec_coverage_reference="not-a-period")


def test_latest_available_sec_period_unverifiable_raises(monkeypatch) -> None:
    monkeypatch.setenv("SEC_LATEST_AVAILABLE_PERIOD", "2026-Q1")
    monkeypatch.setattr("data.acquisition_state._verify_sec_coverage_reference", lambda p: False)
    with pytest.raises(RuntimeError, match="could not be independently verified"):
        get_latest_available_sec_period()


def test_latest_available_sec_period_valid_verified_returns(monkeypatch) -> None:
    monkeypatch.setenv("SEC_LATEST_AVAILABLE_PERIOD", "2026-Q1")
    monkeypatch.setattr("data.acquisition_state._verify_sec_coverage_reference", lambda p: True)
    assert get_latest_available_sec_period() == "2026-Q1"


def test_auto_fails_closed_when_independent_verification_unavailable(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("SEC_LATEST_AVAILABLE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE", raising=False)
    db_url = f"sqlite:///{tmp_path / 'auto_fail.db'}"
    initialize_database(db_url)
    with pytest.raises(ValueError, match="cannot be resolved"):
        resolve_retention_reference_period("auto", database_url=db_url)


def test_local_coverage_newer_or_older_than_independent_reference(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("SEC_LATEST_AVAILABLE_PERIOD", "2025-Q1")
    monkeypatch.setattr("data.acquisition_state._verify_sec_coverage_reference", lambda p: True)

    db_url = f"sqlite:///{tmp_path / 'stale.db'}"
    initialize_database(db_url)
    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion("2025-Q1", 5, 5, 0, 0, 0, status="COMPLETED")

    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    z = tmp_path / "2025-Q1.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
    archive.put("2025-Q1", str(z))

    with pytest.raises(ValueError, match="Stale reference_period"):
        resolve_retention_reference_period(
            "2024-Q1", end_period="2006-Q1", database_url=db_url, archive_backend=archive
        )

    assert (
        resolve_retention_reference_period(
            "2025-Q1", end_period="2006-Q1", database_url=db_url, archive_backend=archive
        )
        == "2025-Q1"
    )
