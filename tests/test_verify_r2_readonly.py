"""Focused tests for the read-only R2 verification helper."""

from __future__ import annotations

import hashlib
import io
import json
import sqlite3
import zipfile
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from archive import ArchiveMetadata, FilesystemSECArchive
from database.connection import initialize_database
from storage.repository import store_provenance
from scripts.verify_r2_readonly import (
    ArchiveWriteBlockedError,
    ReadOnlyArchive,
    ReadOnlyDatabaseRoleError,
    ReadOnlyPreflightError,
    ensure_readonly_session,
    fetch_neon_provenance,
    preflight_check,
    resolve_r2_credential_mode,
    self_check,
    verify_neon_provenance,
    verify_period,
    verify_read_only_database_role,
    verify_ticker_universe,
)

_READ_OPERATIONS = (
    "exists",
    "metadata",
    "get",
    "checksum",
    "list",
    "zip_object_key",
    "manifest_object_key",
)


def test_self_check_passes():
    assert self_check() == 0


def test_wrapper_exposes_only_approved_read_methods():
    backend = MagicMock()
    guard = ReadOnlyArchive(backend)
    for name in _READ_OPERATIONS:
        assert callable(getattr(guard, name))
    for attr in ("_backend", "backend", "_archive", "archive_backend", "_client", "bucket"):
        with pytest.raises(ArchiveWriteBlockedError):
            getattr(guard, attr)
    for op in ("put", "delete_incomplete_archive", "delete_object", "_get_client"):
        with pytest.raises(ArchiveWriteBlockedError):
            getattr(guard, op)
    assert "_backend" not in getattr(guard, "__dict__", {})


def test_wrapper_delegates_read_calls():
    backend = MagicMock()
    backend.exists.return_value = True
    guard = ReadOnlyArchive(backend)
    assert guard.exists("2024-Q1") is True
    backend.exists.assert_called_once_with("2024-Q1")


def _make_archive_and_db(tmp_path, checksum_override=None, skip_prov=False):
    db_url = f"sqlite:///{tmp_path / 't.db'}"
    initialize_database(db_url)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("a.txt", "hello")
    payload = buf.getvalue()
    arch_dir = tmp_path / "arch"
    archive = FilesystemSECArchive(base_path=str(arch_dir))
    digest = hashlib.sha256(payload).hexdigest()
    archive.put(
        "2024-Q1",
        payload,
        ArchiveMetadata(
            period="2024-Q1",
            source="SEC",
            sha256=digest,
            validation_status="validated",
            file_size_bytes=len(payload),
        ),
    )
    if not skip_prov:
        store_provenance(
            db_url,
            record_type="dataset_period",
            record_id="2024-Q1",
            source="SEC",
            source_reference="x",
            checksum=checksum_override if checksum_override is not None else digest,
            validation_status="validated",
        )
    guard = ReadOnlyArchive(archive)
    return db_url, guard, digest, arch_dir


def _prepare_ticker_universe_db(db_url: str) -> None:
    """Add the ingestion state and one transaction needed by the read-only path."""
    path = db_url[len("sqlite:///"):]
    with sqlite3.connect(path) as connection:
        connection.execute(
            """
            INSERT INTO ingestion_state (period, status, completed_at)
            VALUES (?, 'COMPLETED', ?)
            """,
            ("2024-Q1", "2024-04-01T00:00:00Z"),
        )
        connection.execute(
            """
            INSERT INTO insider_transactions
            (source, accession_number, issuer_cik, ticker, filing_date,
             transaction_date, record_hash, created_at, source_period)
            VALUES ('sec', 'acc-1', 'cik-1', 'AAPL', '2024-02-01',
                    '2024-01-31', 'hash-1', '2024-02-02T00:00:00Z', '2024-Q1')
            """
        )
        connection.commit()


def _query_only_sqlite_connect(database_url: str):
    """Open SQLite in a query-only session, which rejects every DDL/DML statement."""
    path = database_url[len("sqlite:///"):]
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def test_ticker_universe_read_only_path_succeeds_without_schema_initialization(
    tmp_path, monkeypatch
):
    """The ticker path reads existing schema in a read-only session without DDL/DML."""
    import data.acquisition_state as acquisition_state
    import research.research_data_access as research_data_access
    import research.ticker_universe as ticker_universe_module

    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    _prepare_ticker_universe_db(db_url)

    monkeypatch.setattr(acquisition_state, "connect", _query_only_sqlite_connect)
    monkeypatch.setattr(research_data_access, "connect", _query_only_sqlite_connect)
    monkeypatch.setattr(ticker_universe_module, "connect", _query_only_sqlite_connect)

    initialization_calls = []
    monkeypatch.setattr(
        acquisition_state,
        "initialize_database",
        lambda url: initialization_calls.append(url),
    )

    result = verify_ticker_universe(guard, "2024-Q1", db_url, 3)

    assert result["result"] == "verified", result
    assert result["reference_period"] == "2024-Q1"
    assert result["sample_tickers"] == ["AAPL"]
    assert initialization_calls == []


def test_ticker_universe_read_only_missing_schema_fails_without_initialization(
    tmp_path, monkeypatch
):
    """A missing ingestion_state table fails closed and is never created."""
    import data.acquisition_state as acquisition_state

    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    empty_db = tmp_path / "empty.db"
    sqlite3.connect(empty_db).close()
    empty_db_url = f"sqlite:///{empty_db}"

    initialization_calls = []
    monkeypatch.setattr(
        acquisition_state,
        "initialize_database",
        lambda url: initialization_calls.append(url),
    )

    result = verify_ticker_universe(guard, "2024-Q1", empty_db_url, 3)

    assert result["result"] == "failed"
    assert "ingestion_state" in result["error"]
    assert initialization_calls == []


def test_acquisition_state_manager_initializes_schema_by_default(monkeypatch):
    """The write-capable constructor keeps its schema initialization behavior."""
    import data.acquisition_state as acquisition_state

    initialization_calls = []
    monkeypatch.setattr(
        acquisition_state,
        "initialize_database",
        lambda url: initialization_calls.append(url),
    )

    acquisition_state.AcquisitionStateManager("sqlite:///default.db")
    acquisition_state.AcquisitionStateManager(
        "sqlite:///read_only.db", initialize_schema=False
    )

    assert initialization_calls == ["sqlite:///default.db"]


def test_authoritative_period_default_keeps_schema_initialization(
    tmp_path, monkeypatch
):
    """Acquisition and retention callers keep the default schema initialization."""
    import data.acquisition_state as acquisition_state

    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    _prepare_ticker_universe_db(db_url)

    initialization_calls = []
    monkeypatch.setattr(
        acquisition_state,
        "initialize_database",
        lambda url: initialization_calls.append(url),
    )

    period = acquisition_state.get_latest_authoritative_sec_period(db_url, guard)

    assert period == "2024-Q1"
    assert initialization_calls == [db_url]


def test_all_three_checks_agree_succeeds(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    entry = verify_period(guard, "2024-Q1", database_url=db_url)
    assert entry["result"] == "verified"
    assert entry["provenance_result"] == "verified"
    assert entry["provenance_verified"] is True
    assert entry["provenance_record_count"] == 1


def test_missing_provenance_fails_closed(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path, skip_prov=True)
    entry = verify_period(guard, "2024-Q1", database_url=db_url)
    assert entry["result"] == "failed"
    assert entry["provenance_result"] == "failed"
    assert "Missing" in entry["provenance_error"]


def test_invalid_provenance_checksum_fails_closed(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path, checksum_override="zzz")
    entry = verify_period(guard, "2024-Q1", database_url=db_url)
    assert entry["result"] == "failed"
    assert "invalid" in entry["provenance_error"].lower()


def test_checksum_disagreement_fails_closed(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path, checksum_override="f" * 64)
    entry = verify_period(guard, "2024-Q1", database_url=db_url)
    assert entry["result"] == "failed"
    assert "does not match" in entry["provenance_error"]


def test_manifest_zip_disagreement_fails_closed(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    # Tamper manifest sha256 so it no longer matches the ZIP.
    manifest_path = arch_dir / "2024-Q1.json"
    data = json.loads(manifest_path.read_text())
    data["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(data))
    entry = verify_period(guard, "2024-Q1", database_url=db_url)
    assert entry["result"] == "failed"


def test_duplicate_provenance_fails_closed(tmp_path, monkeypatch):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    import scripts.verify_r2_readonly as mod

    monkeypatch.setattr(
        mod, "fetch_neon_provenance", lambda db, p: [{"checksum": digest}, {"checksum": digest}]
    )
    entry = verify_period(guard, "2024-Q1", database_url=db_url)
    assert entry["result"] == "failed"
    assert "Duplicate" in entry["provenance_error"]


def test_verify_neon_provenance_missing(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path, skip_prov=True)
    result = verify_neon_provenance(db_url, "2024-Q1", guard=guard)
    assert result["result"] == "failed"
    assert "Missing" in result["error"]


def test_verify_neon_provenance_all_agree(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    result = verify_neon_provenance(db_url, "2024-Q1", guard=guard)
    assert result["result"] == "verified"
    assert result["verified"] is True


def test_fetch_neon_provenance_read_only_session(monkeypatch):
    import scripts.verify_r2_readonly as mod

    calls = []

    class FakeCursor:
        def fetchall(self):
            return []

    class FakeConn:
        def execute(self, sql, *a, **k):
            calls.append(sql)
            return FakeCursor()

        def close(self):
            pass

    monkeypatch.setattr(mod, "_database_connection", lambda u: FakeConn())
    monkeypatch.setattr(mod, "_is_postgresql", lambda u: True)

    seen = []

    def fake_ensure(conn, url):
        seen.append(url)
        return True

    monkeypatch.setattr(mod, "ensure_readonly_session", fake_ensure)
    rows = fetch_neon_provenance("postgresql://x", "2024-Q1")
    assert rows == []
    assert seen == ["postgresql://x"]


def test_ensure_readonly_session_raises_when_not_read_only(monkeypatch):
    class FakeCursor:
        def fetchone(self):
            return ("off",)

    class FakeConn:
        def execute(self, sql, *a, **k):
            return FakeCursor()

        def commit(self):
            pass

    monkeypatch.setattr(
        "scripts.verify_r2_readonly._is_postgresql", lambda u: True
    )
    with pytest.raises(RuntimeError):
        ensure_readonly_session(FakeConn(), "postgresql://x")


def test_verify_period_database_url_none_fails(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    entry = verify_period(guard, "2024-Q1", database_url=None)
    assert entry["result"] == "failed"
    assert entry["provenance_verified"] is False
    assert entry["provenance_result"] == "failed"


def test_verify_period_database_url_empty_fails(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    entry = verify_period(guard, "2024-Q1", database_url="")
    assert entry["result"] == "failed"
    assert entry["provenance_verified"] is False


def test_verify_period_database_url_whitespace_fails(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    entry = verify_period(guard, "2024-Q1", database_url="   ")
    assert entry["result"] == "failed"
    assert entry["provenance_verified"] is False


def test_skip_ticker_universe_does_not_bypass_provenance(tmp_path, monkeypatch):
    import scripts.verify_r2_readonly as mod

    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path, skip_prov=True)
    backend = mod._backend_of(guard)

    class _Settings:
        sec_operational_retention_years = 3

    monkeypatch.setattr("config.environment.load_environment", lambda: _Settings())
    monkeypatch.setattr("scripts.verify_ingestion.build_archive_backend", lambda: backend)
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("DATABASE_READ_ONLY_URL", db_url)
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("DATABASE_URL_SOURCE", "DATABASE_READ_ONLY_URL")
    rc = mod.main(
        [
            "--skip-ticker-universe",
            "--periods",
            "2024-Q1",
            "--json-output",
            str(tmp_path / "r.json"),
        ]
    )
    assert rc == 1


def test_verify_period_no_verified_without_provenance(tmp_path):
    # Covers several failure paths: none may report a verified period.
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path, skip_prov=True)
    entry = verify_period(guard, "2024-Q1", database_url=db_url)
    assert entry["result"] != "verified"
    assert entry["provenance_verified"] is not True

    db_url2, guard2, digest2, arch_dir2 = _make_archive_and_db(
        tmp_path / "x", checksum_override="f" * 64
    )
    entry2 = verify_period(guard2, "2024-Q1", database_url=db_url2)
    assert entry2["result"] != "verified"


def test_verify_neon_provenance_valid_passes(tmp_path):
    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    result = verify_neon_provenance(db_url, "2024-Q1", guard=guard)
    assert result["result"] == "verified"
    assert result["verified"] is True


def _restricted_role_result():
    return {
        "database_role": "sec_archive_verify_ro",
        "database_role_verified": True,
        "database_role_restricted_permissions": True,
        "database_role_objects_checked": 8,
        "database_role_privileges_checked": [
            "INSERT",
            "UPDATE",
            "DELETE",
            "TRUNCATE",
        ],
        "postgres_transaction_read_only_verified": True,
        "database_role_memberships_verified": True,
    }


def _run_main_report(
    tmp_path, monkeypatch, env_overrides=None, extra_args=None, role_error=None
):
    import scripts.verify_r2_readonly as mod
    import os

    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    backend = mod._backend_of(guard)

    class _Settings:
        sec_operational_retention_years = 3

    monkeypatch.setattr("config.environment.load_environment", lambda: _Settings())
    monkeypatch.setattr("scripts.verify_ingestion.build_archive_backend", lambda: backend)

    # The archive fixtures use SQLite. Stub the PostgreSQL role verification so
    # the archive, report and preflight paths can be tested. Individual tests
    # override this stub to exercise role-verification failure.
    role_calls = []

    def _fake_role_check(url, *a, **k):
        role_calls.append(url)
        if role_error:
            raise ReadOnlyDatabaseRoleError(role_error)
        return _restricted_role_result()

    monkeypatch.setattr(mod, "verify_read_only_database_role", _fake_role_check)

    # Clean reporting-related env to avoid leakage between tests.
    for key in (
        "R2_CREDENTIAL_MODE",
        "R2_READ_ONLY_PAIR",
        "R2_READ_ONLY_ACCESS_KEY_ID",
        "R2_READ_ONLY_SECRET_ACCESS_KEY",
        "R2_RO_KEY",
        "R2_RO_SECRET",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "DATABASE_URL_MODE",
        "DATABASE_URL_SOURCE",
        "DATABASE_READ_ONLY_URL",
        "DATABASE_URL",
    ):
        monkeypatch.delenv(key, raising=False)

    # Default to a complete read-only configuration, matching the hardened
    # workflow. Individual tests override or remove these keys as needed.
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("DATABASE_READ_ONLY_URL", db_url)
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("DATABASE_URL_SOURCE", "DATABASE_READ_ONLY_URL")
    if env_overrides:
        for key, value in env_overrides.items():
            if value is None:
                monkeypatch.delenv(key, raising=False)
            else:
                monkeypatch.setenv(key, value)

    report_path = tmp_path / "report.json"
    args = ["--skip-ticker-universe", "--periods", "2024-Q1", "--json-output", str(report_path)]
    if extra_args:
        args = extra_args + args
    rc = mod.main(args)
    report = json.loads(report_path.read_text()) if report_path.exists() else None
    return rc, report, db_url, digest


def test_main_creates_missing_report_parent_directory(tmp_path, monkeypatch):
    """Regression: the verifier writes its JSON report when reports/ is absent."""
    import scripts.verify_r2_readonly as mod

    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    backend = mod._backend_of(guard)

    class _Settings:
        sec_operational_retention_years = 3

    monkeypatch.setattr("config.environment.load_environment", lambda: _Settings())
    monkeypatch.setattr("scripts.verify_ingestion.build_archive_backend", lambda: backend)
    monkeypatch.setattr(
        mod,
        "verify_read_only_database_role",
        lambda url, *a, **k: _restricted_role_result(),
    )
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("DATABASE_READ_ONLY_URL", db_url)
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("DATABASE_URL_SOURCE", "DATABASE_READ_ONLY_URL")

    reports_dir = tmp_path / "reports"
    report_path = reports_dir / "raw-r2-verification-report.json"
    assert not reports_dir.exists()

    rc = mod.main(
        [
            "--skip-ticker-universe",
            "--periods",
            "2024-Q1",
            "--json-output",
            str(report_path),
        ]
    )
    assert rc == 0
    assert report_path.exists()
    report = json.loads(report_path.read_text())
    assert report["mode"] == "verification"
    assert len(report["periods"]) == 1


def test_report_complete_r2_read_only_pair(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_PAIR": "complete",
            "R2_CREDENTIAL_MODE": "read-only",
            "DATABASE_URL_MODE": "read-only",
        },
    )
    assert rc == 0
    assert report["r2_credential_mode"] == "configured_read_only_credential_pair"
    assert report["infrastructure_permissions_verified"] is False
    assert report["infrastructure_enforced_read_only"] is None
    assert report["r2_read_only_pair"] is True
    assert report["database_url_mode"] == "read_only_url"
    assert report["database_url_source"] == "DATABASE_READ_ONLY_URL"


def test_report_write_capable_fallback_explicit(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": None,
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_ACCESS_KEY_ID": None,
            "AWS_SECRET_ACCESS_KEY": None,
            "DATABASE_READ_ONLY_URL": None,
            "DATABASE_URL_SOURCE": None,
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
            "R2_CREDENTIAL_MODE": "write-capable-fallback",
            "DATABASE_URL": "sqlite:///fallback.db",
        },
    )
    assert rc == 1
    assert report is None


def test_report_missing_or_incomplete_credentials_not_read_only(tmp_path, monkeypatch):
    # Incomplete read-only pair (only one half) must fail closed.
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_SECRET_ACCESS_KEY": None,
        },
    )
    assert rc == 1
    assert report is None


def test_report_database_url_source_accurate(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(tmp_path, monkeypatch, {})
    assert rc == 0
    assert report["database_url_mode"] == "read_only_url"
    assert report["database_url_source"] == "DATABASE_READ_ONLY_URL"

    # A fallback database URL must be rejected.
    (tmp_path / "x").mkdir()
    rc2, report2, db_url2, digest2 = _run_main_report(
        tmp_path / "x",
        monkeypatch,
        {
            "DATABASE_READ_ONLY_URL": None,
            "DATABASE_URL_SOURCE": None,
            "DATABASE_URL": "sqlite:///fallback.db",
        },
    )
    assert rc2 == 1
    assert report2 is None


def test_report_postgres_transaction_ro_distinct_from_role_claim(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
            "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
            "R2_READ_ONLY_PAIR": "complete",
            "R2_CREDENTIAL_MODE": "read-only",
            "DATABASE_URL_MODE": "read-only",
        },
        role_error="transaction_read_only is not ON. The session is not read-only.",
    )
    # A failed read-only check aborts the run: no report and no archive checks.
    assert rc == 1
    assert report is None


def test_report_no_infra_read_only_without_pair(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": None,
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_ACCESS_KEY_ID": None,
            "AWS_SECRET_ACCESS_KEY": None,
        },
    )
    assert rc == 1
    assert report is None


def test_resolve_r2_forged_mode_no_credentials():
    import scripts.verify_r2_readonly as mod

    env = {"R2_CREDENTIAL_MODE": "read-only"}
    assert mod.resolve_r2_credential_mode(env) == "unavailable"


def test_resolve_r2_forged_mode_one_credential():
    import scripts.verify_r2_readonly as mod

    env = {
        "R2_CREDENTIAL_MODE": "read-only",
        "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key-only",
    }
    assert mod.resolve_r2_credential_mode(env) == "unavailable"


def test_resolve_r2_forged_mode_with_fallback_credentials():
    import scripts.verify_r2_readonly as mod

    env = {
        "R2_CREDENTIAL_MODE": "read-only",
        "R2_ACCESS_KEY_ID": "fb-key",
        "R2_SECRET_ACCESS_KEY": "fb-secret",
    }
    assert mod.resolve_r2_credential_mode(env) == "write_capable_fallback"


def test_resolve_r2_complete_pair():
    import scripts.verify_r2_readonly as mod

    env = {
        "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
        "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
    }
    assert mod.resolve_r2_credential_mode(env) == "configured_read_only_credential_pair"


def test_resolve_r2_missing_credentials():
    import scripts.verify_r2_readonly as mod

    assert mod.resolve_r2_credential_mode({}) == "unavailable"


def test_resolve_r2_rejects_incomplete_pair():
    import scripts.verify_r2_readonly as mod

    env = {"R2_READ_ONLY_ACCESS_KEY_ID": "ro-key-only"}
    assert mod.resolve_r2_credential_mode(env) == "unavailable"


def test_report_complete_pair_no_verified_infra(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {"R2_CREDENTIAL_MODE": "read-only"},
    )
    assert rc == 0
    assert report["r2_credential_mode"] == "configured_read_only_credential_pair"
    assert report["infrastructure_permissions_verified"] is False
    assert report["infrastructure_enforced_read_only"] is None
    assert report["python_read_only_wrapper"] is True


def test_report_forged_mode_no_creds(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": None,
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_ACCESS_KEY_ID": None,
            "AWS_SECRET_ACCESS_KEY": None,
            "R2_CREDENTIAL_MODE": "read-only",
        },
    )
    assert rc == 1
    assert report is None


def test_report_forged_mode_one_cred(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_CREDENTIAL_MODE": "read-only",
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key-only",
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_ACCESS_KEY_ID": "ro-key-only",
            "AWS_SECRET_ACCESS_KEY": None,
        },
    )
    assert rc == 1
    assert report is None


def test_report_forged_mode_fallback_creds(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_CREDENTIAL_MODE": "read-only",
            "R2_READ_ONLY_ACCESS_KEY_ID": None,
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_ACCESS_KEY_ID": None,
            "AWS_SECRET_ACCESS_KEY": None,
            "DATABASE_READ_ONLY_URL": None,
            "DATABASE_URL_SOURCE": None,
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
            "DATABASE_URL": "sqlite:///fallback.db",
        },
    )
    assert rc == 1
    assert report is None


def test_report_missing_credentials(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": None,
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_ACCESS_KEY_ID": None,
            "AWS_SECRET_ACCESS_KEY": None,
            "DATABASE_READ_ONLY_URL": None,
            "DATABASE_URL_SOURCE": None,
            "DATABASE_URL": None,
        },
    )
    assert rc == 1
    assert report is None


def test_resolve_db_mode_ignores_forged_label():
    import scripts.verify_r2_readonly as mod

    env = {
        "DATABASE_URL_MODE": "read-only",
        "DATABASE_URL": "sqlite:///fallback.db",
    }
    assert mod.resolve_database_url_mode(env) == "fallback_url"


def test_resolve_db_source_forged_mode():
    import scripts.verify_r2_readonly as mod

    env = {
        "DATABASE_URL_MODE": "read-only",
        "DATABASE_URL": "sqlite:///fallback.db",
    }
    assert mod.resolve_database_url_source(env) == "DATABASE_URL"


def test_resolve_db_source_read_only_url():
    import scripts.verify_r2_readonly as mod

    env = {
        "DATABASE_READ_ONLY_URL": "sqlite:///ro.db",
        "DATABASE_URL": "sqlite:///fb.db",
        "DATABASE_URL_SOURCE": "DATABASE_READ_ONLY_URL",
    }
    assert mod.resolve_database_url_source(env) == "DATABASE_READ_ONLY_URL"


def test_resolve_db_source_fallback_url():
    import scripts.verify_r2_readonly as mod

    env = {
        "DATABASE_URL": "sqlite:///fb.db",
        "DATABASE_URL_SOURCE": "DATABASE_URL",
    }
    assert mod.resolve_database_url_source(env) == "DATABASE_URL"


def test_report_wrapper_separate_from_infra(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_CREDENTIAL_MODE": "write-capable-fallback",
        },
    )
    assert report["python_read_only_wrapper"] is True
    assert report["infrastructure_permissions_verified"] is False


def test_report_postgres_ro_separate_from_role(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {},
    )
    assert rc == 0
    # Role verification is reported separately from the configured URL source.
    assert report["database_role_permissions_verified"] is True
    assert report["database_role_restricted_permissions"] is True
    assert report["database_role"] == "sec_archive_verify_ro"
    assert report["postgres_transaction_read_only_verified"] is True
    assert report["database_url_mode"] == "read_only_url"
    assert report["database_url_source"] == "DATABASE_READ_ONLY_URL"
    # R2 permissions stay unverified; no write test is attempted.
    assert report["r2_permissions_verified"] is False
    assert report["infrastructure_permissions_verified"] is False


def test_workflow_env_read_only_url_source(tmp_path, monkeypatch):
    # Mimic the hardened workflow's actual exported variables after transfer.
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "DATABASE_URL_SOURCE": "DATABASE_READ_ONLY_URL",
            "DATABASE_URL_MODE": "fallback",  # forged label; must be ignored
        },
    )
    assert rc == 0
    assert report["database_url_mode"] == "read_only_url"
    assert report["database_url_source"] == "DATABASE_READ_ONLY_URL"


def test_workflow_env_fallback_url_source(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "DATABASE_READ_ONLY_URL": None,
            "DATABASE_URL": "sqlite:///fallback.db",
            "DATABASE_URL_SOURCE": "DATABASE_URL",
            "DATABASE_URL_MODE": "read-only",  # forged label; must be ignored
        },
    )
    assert rc == 1
    assert report is None


def test_resolve_db_source_workflow_read_only():
    import scripts.verify_r2_readonly as mod

    env = {
        "DATABASE_URL": "sqlite:///readonly.db",
        "DATABASE_URL_SOURCE": "DATABASE_READ_ONLY_URL",
    }
    assert mod.resolve_database_url_source(env) == "DATABASE_READ_ONLY_URL"
    assert mod.resolve_database_url_mode(env) == "read_only_url"


def test_resolve_db_source_workflow_fallback():
    import scripts.verify_r2_readonly as mod

    env = {
        "DATABASE_URL": "sqlite:///fallback.db",
        "DATABASE_URL_SOURCE": "DATABASE_URL",
    }
    assert mod.resolve_database_url_source(env) == "DATABASE_URL"
    assert mod.resolve_database_url_mode(env) == "fallback_url"


def test_removed_misleading_infra_fields(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
            "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
        },
    )
    assert "infrastructure_read_only" not in report
    assert "r2_infrastructure_read_only" not in report
    assert report["infrastructure_permissions_verified"] is False
    assert report["infrastructure_enforced_read_only"] is None
    assert report["python_read_only_wrapper"] is True
    assert report["r2_credential_mode"] == "configured_read_only_credential_pair"


def _complete_preflight_env():
    return {
        "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
        "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
        "AWS_ACCESS_KEY_ID": "ro-key",
        "AWS_SECRET_ACCESS_KEY": "ro-secret",
        "DATABASE_READ_ONLY_URL": "postgresql://readonly.example/db",
        "DATABASE_URL": "postgresql://readonly.example/db",
        "DATABASE_URL_SOURCE": "DATABASE_READ_ONLY_URL",
    }


def test_preflight_accepts_complete_read_only_pair():
    result = preflight_check(_complete_preflight_env())
    assert result["r2_credential_mode"] == "configured_read_only_credential_pair"
    assert result["database_url_mode"] == "read_only_url"
    assert result["database_url_source"] == "DATABASE_READ_ONLY_URL"
    assert "ro-key" not in json.dumps(result)
    assert "ro-secret" not in json.dumps(result)


def test_preflight_rejects_missing_r2_key():
    env = _complete_preflight_env()
    env.pop("R2_READ_ONLY_ACCESS_KEY_ID")
    env.pop("AWS_ACCESS_KEY_ID")
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_preflight_rejects_missing_r2_secret():
    env = _complete_preflight_env()
    env.pop("R2_READ_ONLY_SECRET_ACCESS_KEY")
    env.pop("AWS_SECRET_ACCESS_KEY")
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_preflight_rejects_incomplete_read_only_pair():
    env = _complete_preflight_env()
    env.pop("R2_READ_ONLY_SECRET_ACCESS_KEY")
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_preflight_rejects_missing_database_read_only_url():
    env = _complete_preflight_env()
    env.pop("DATABASE_READ_ONLY_URL")
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_preflight_rejects_write_capable_fallback_r2_credentials():
    env = _complete_preflight_env()
    env.pop("R2_READ_ONLY_ACCESS_KEY_ID")
    env.pop("R2_READ_ONLY_SECRET_ACCESS_KEY")
    env.pop("AWS_ACCESS_KEY_ID")
    env.pop("AWS_SECRET_ACCESS_KEY")
    env["R2_ACCESS_KEY_ID"] = "write-key"
    env["R2_SECRET_ACCESS_KEY"] = "write-secret"
    assert resolve_r2_credential_mode(env) == "write_capable_fallback"
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_preflight_rejects_aws_write_fallback_credentials():
    env = _complete_preflight_env()
    env["AWS_ACCESS_KEY_ID"] = "write-key"
    env["AWS_SECRET_ACCESS_KEY"] = "write-secret"
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_preflight_rejects_fallback_database_url():
    env = _complete_preflight_env()
    env.pop("DATABASE_READ_ONLY_URL")
    env.pop("DATABASE_URL_SOURCE")
    env["DATABASE_URL"] = "postgresql://write.example/db"
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_preflight_rejects_mismatched_database_url():
    env = _complete_preflight_env()
    env["DATABASE_URL"] = "postgresql://write.example/db"
    with pytest.raises(ReadOnlyPreflightError):
        preflight_check(env)


def test_main_missing_r2_key_fails(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": None,
            "AWS_ACCESS_KEY_ID": None,
        },
    )
    assert rc == 1
    assert report is None


def test_main_missing_r2_secret_fails(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_SECRET_ACCESS_KEY": None,
            "AWS_SECRET_ACCESS_KEY": None,
        },
    )
    assert rc == 1
    assert report is None


def test_main_missing_database_read_only_url_fails(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "DATABASE_READ_ONLY_URL": None,
            "DATABASE_URL_SOURCE": None,
        },
    )
    assert rc == 1
    assert report is None


def test_main_complete_read_only_credentials_selected(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(tmp_path, monkeypatch, {})
    assert rc == 0
    assert report["r2_credential_mode"] == "configured_read_only_credential_pair"
    assert report["r2_read_only_pair"] is True
    assert report["infrastructure_permissions_verified"] is False
    assert report["infrastructure_enforced_read_only"] is None


def test_main_does_not_print_secret_values(tmp_path, monkeypatch, capsys):
    secret_key = "RO-KEY-DO-NOT-PRINT-123"
    secret_value = "RO-SECRET-DO-NOT-PRINT-456"
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": secret_key,
            "R2_READ_ONLY_SECRET_ACCESS_KEY": secret_value,
            "AWS_ACCESS_KEY_ID": secret_key,
            "AWS_SECRET_ACCESS_KEY": secret_value,
        },
    )
    captured = capsys.readouterr()
    assert rc == 0
    combined = captured.out + captured.err + json.dumps(report)
    assert secret_key not in combined
    assert secret_value not in combined


class _FakeCursor:
    def __init__(self, rows):
        self._rows = list(rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class _FakePGConnection:
    """Scripted PostgreSQL connection for database-role checks."""

    def __init__(
        self,
        *,
        current_user="sec_archive_verify_ro",
        attributes=(False, False, False, False),
        table_rows=(),
        column_rows=(),
        schema_rows=(),
        database_create=False,
        read_only="on",
        object_count=7,
        membership_rows=(),
        membership_error=False,
    ):
        self.current_user = current_user
        self.attributes = attributes
        self.table_rows = table_rows
        self.column_rows = column_rows
        self.schema_rows = schema_rows
        self.database_create = database_create
        self.read_only = read_only
        self.object_count = object_count
        self.membership_rows = membership_rows
        self.membership_error = membership_error
        self.statements = []
        self.commits = 0

    def execute(self, sql, *args, **kwargs):
        self.statements.append(" ".join(str(sql).split()))
        text = " ".join(str(sql).split()).lower()
        if "from pg_auth_members" in text:
            if self.membership_error:
                raise RuntimeError("pg_auth_members is not readable")
            return _FakeCursor(self.membership_rows)
        if "from pg_roles" in text:
            rows = [self.attributes] if self.attributes is not None else []
            return _FakeCursor(rows)
        if "has_database_privilege" in text:
            return _FakeCursor([(self.database_create,)])
        if "from pg_attribute" in text:
            return _FakeCursor(self.column_rows)
        if "from pg_class" in text and "has_table_privilege" in text:
            return _FakeCursor(self.table_rows)
        if "from pg_namespace" in text:
            return _FakeCursor(self.schema_rows)
        if "select count(*)" in text:
            return _FakeCursor([(self.object_count,)])
        if text.startswith("show transaction_read_only"):
            return _FakeCursor([(self.read_only,)])
        if text.startswith("set default_transaction_read_only"):
            return _FakeCursor([])
        if "select current_user" in text:
            return _FakeCursor([(self.current_user,)])
        raise AssertionError(f"Unexpected SQL in role check: {text}")

    def commit(self):
        self.commits += 1

    def close(self):
        pass


def test_role_verification_rejects_owner_role():
    conn = _FakePGConnection(current_user="postgres")
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "sec_archive_verify_ro" in str(excinfo.value)
    assert "postgres" in str(excinfo.value)


def test_role_verification_rejects_missing_role_row():
    conn = _FakePGConnection(attributes=None)
    with pytest.raises(ReadOnlyDatabaseRoleError):
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)


def test_role_verification_rejects_superuser():
    conn = _FakePGConnection(attributes=(True, False, False, False))
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "rolsuper" in str(excinfo.value)


def test_role_verification_rejects_role_creation():
    conn = _FakePGConnection(attributes=(False, True, False, False))
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "rolcreaterole" in str(excinfo.value)


def test_role_verification_rejects_database_creation():
    conn = _FakePGConnection(attributes=(False, False, True, False))
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "rolcreatedb" in str(excinfo.value)


def test_role_verification_rejects_rls_bypass():
    conn = _FakePGConnection(attributes=(False, False, False, True))
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "rolbypassrls" in str(excinfo.value)


@pytest.mark.parametrize(
    "row, privilege",
    [
        (("public", "provenance", True, False, False, False), "INSERT"),
        (("public", "provenance", False, True, False, False), "UPDATE"),
        (("public", "provenance", False, False, True, False), "DELETE"),
        (("public", "provenance", False, False, False, True), "TRUNCATE"),
    ],
)
def test_role_verification_rejects_table_write_privilege(row, privilege):
    conn = _FakePGConnection(table_rows=[row])
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert privilege in str(excinfo.value)
    assert "provenance" in str(excinfo.value)


@pytest.mark.parametrize(
    "row, privilege",
    [
        ({"nspname": "public", "relname": "provenance", "can_insert": False,
          "can_update": False, "can_delete": False, "can_truncate": True}, "TRUNCATE"),
        ({"nspname": "public", "relname": "provenance", "can_insert": False,
          "can_update": True, "can_delete": False, "can_truncate": False}, "UPDATE"),
    ],
)
def test_role_verification_rejects_mapping_style_table_write_privilege(
    row, privilege
):
    conn = _FakePGConnection(table_rows=[row])
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert privilege in str(excinfo.value)
    assert "provenance" in str(excinfo.value)


def test_table_privilege_query_uses_explicit_aliases():
    import scripts.verify_r2_readonly as mod

    query = mod._TABLE_PRIVILEGE_QUERY.lower()
    for alias in ("can_insert", "can_update", "can_delete", "can_truncate"):
        assert f"as {alias}" in query
    assert mod._BLOCKED_PRIVILEGES == ("INSERT", "UPDATE", "DELETE", "TRUNCATE")


def test_role_verification_accepts_mapping_style_row_without_write():
    conn = _FakePGConnection(
        table_rows=[
            {"nspname": "public", "relname": "provenance", "can_insert": False,
             "can_update": False, "can_delete": False, "can_truncate": False}
        ]
    )
    result = verify_read_only_database_role(
        "postgresql://ro.example/db", connection=conn
    )
    assert result["database_role_verified"] is True


def test_role_verification_rejects_membership_with_set_role():
    conn = _FakePGConnection(membership_rows=[("pg_write_all_data", False)])
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    message = str(excinfo.value)
    assert "pg_write_all_data" in message
    assert "SET ROLE" in message


def test_role_verification_rejects_membership_with_inherited_privileges():
    conn = _FakePGConnection(membership_rows=[("prod_owner", True)])
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "prod_owner" in str(excinfo.value)
    assert "ADMIN" in str(excinfo.value)


def test_role_verification_fails_closed_when_membership_query_fails():
    conn = _FakePGConnection(membership_error=True)
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "pg_auth_members" in str(excinfo.value)
    assert conn.commits == 0


def test_role_verification_rejects_column_write_privilege():
    conn = _FakePGConnection(
        column_rows=[("public", "provenance", "checksum", "INSERT")]
    )
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "INSERT" in str(excinfo.value)
    assert "provenance.checksum" in str(excinfo.value)


def test_role_verification_rejects_schema_create():
    conn = _FakePGConnection(schema_rows=[("public",)])
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "CREATE" in str(excinfo.value)


def test_role_verification_rejects_database_create():
    conn = _FakePGConnection(database_create=True)
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "database:CREATE" in str(excinfo.value)


def test_role_verification_rejects_transaction_not_read_only():
    conn = _FakePGConnection(read_only="off")
    with pytest.raises(ReadOnlyDatabaseRoleError) as excinfo:
        verify_read_only_database_role("postgresql://ro.example/db", connection=conn)
    assert "transaction_read_only" in str(excinfo.value)
    assert conn.commits == 1


def test_role_verification_rejects_non_postgresql_url():
    with pytest.raises(ReadOnlyDatabaseRoleError):
        verify_read_only_database_role("sqlite:///local.db")


def test_role_verification_rejects_missing_url():
    with pytest.raises(ReadOnlyDatabaseRoleError):
        verify_read_only_database_role("")


def test_role_verification_rejects_connection_failure(monkeypatch):
    import scripts.verify_r2_readonly as mod

    def _boom(url):
        raise RuntimeError("could not connect")

    monkeypatch.setattr(mod, "_database_connection", _boom)
    with pytest.raises(ReadOnlyDatabaseRoleError):
        verify_read_only_database_role("postgresql://ro.example/db")


def test_role_verification_accepts_restricted_role():
    conn = _FakePGConnection()
    result = verify_read_only_database_role(
        "postgresql://ro.example/db", connection=conn
    )
    assert result["database_role"] == "sec_archive_verify_ro"
    assert result["database_role_verified"] is True
    assert result["database_role_restricted_permissions"] is True
    assert result["postgres_transaction_read_only_verified"] is True
    assert result["database_role_memberships_verified"] is True
    assert any(
        "from pg_auth_members" in sql.lower() for sql in conn.statements
    )
    assert result["database_role_objects_checked"] == 7
    assert "ro.example" not in json.dumps(result)
    assert "postgresql://" not in json.dumps(result)


def test_main_aborts_when_role_verification_fails(tmp_path, monkeypatch):
    import scripts.verify_r2_readonly as mod

    calls = []

    def _fake_role_check(url, *a, **k):
        calls.append(url)
        raise ReadOnlyDatabaseRoleError("Role has forbidden attributes: rolsuper.")

    def _backend():
        raise AssertionError("archive backend must not be built on role failure")

    monkeypatch.setattr(mod, "verify_read_only_database_role", _fake_role_check)
    monkeypatch.setattr("scripts.verify_ingestion.build_archive_backend", _backend)
    for key, value in _complete_preflight_env().items():
        monkeypatch.setenv(key, value)

    rc = mod.main(
        [
            "--skip-ticker-universe",
            "--periods",
            "2024-Q1",
            "--json-output",
            str(tmp_path / "report.json"),
        ]
    )
    assert rc == 1
    assert calls == ["postgresql://readonly.example/db"]
    assert not (tmp_path / "report.json").exists()


def test_main_role_check_uses_database_read_only_url(tmp_path, monkeypatch):
    import scripts.verify_r2_readonly as mod

    seen = []

    def _fake_role_check(url, *a, **k):
        seen.append(url)
        raise ReadOnlyDatabaseRoleError("stop after URL capture")

    monkeypatch.setattr(mod, "verify_read_only_database_role", _fake_role_check)
    env = _complete_preflight_env()
    env["DATABASE_READ_ONLY_URL"] = "postgresql://ro-only.example/db"
    env["DATABASE_URL"] = "postgresql://ro-only.example/db"
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    rc = mod.main(
        ["--skip-ticker-universe", "--periods", "2024-Q1", "--json-output", str(tmp_path / "r.json")]
    )
    assert rc == 1
    assert seen == ["postgresql://ro-only.example/db"]


def test_main_never_falls_back_to_database_url(tmp_path, monkeypatch):
    import scripts.verify_r2_readonly as mod

    env = _complete_preflight_env()
    env["DATABASE_READ_ONLY_URL"] = "postgresql://ro-only.example/db"
    env["DATABASE_URL"] = "postgresql://write.example/db"
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    rc = mod.main(["--periods", "2024-Q1", "--json-output", str(tmp_path / "r.json")])
    assert rc == 1
    assert not (tmp_path / "r.json").exists()


def test_workflow_requires_read_only_secrets_and_has_no_write_fallback():
    workflow = Path(".github/workflows/r2-readonly-verification.yml").read_text()
    assert "secrets.R2_READ_ONLY_ACCESS_KEY_ID" in workflow
    assert "secrets.R2_READ_ONLY_SECRET_ACCESS_KEY" in workflow
    assert "secrets.DATABASE_READ_ONLY_URL" in workflow
    assert "secrets.R2_ACCESS_KEY_ID" not in workflow
    assert "secrets.R2_SECRET_ACCESS_KEY" not in workflow
    assert "secrets.DATABASE_URL }}" not in workflow
    assert "write_capable_fallback" not in workflow


# ---------------------------------------------------------------------------
# Normalized R2 read-only verifier (appended; no new test file)
# ---------------------------------------------------------------------------


def _make_normalized_pair(tmp_path):
    import hashlib
    from tests.test_normalized_parquet_archives import _build_zip, _PERIOD, _SOURCE_URL
    from archive.interface import ArchiveMetadata
    from archive.filesystem import FilesystemSECArchive
    from archive.normalized import FilesystemNormalizedArchive, export_period_to_normalized_archive

    zip_bytes = _build_zip()
    meta = ArchiveMetadata(
        period=_PERIOD,
        source="SEC",
        source_url=_SOURCE_URL,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path=f"{_PERIOD}.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    za.put(_PERIOD, zip_bytes, meta)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD,
        zip_bytes,
        meta,
        na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    return _PERIOD, za, na, meta, zip_bytes


def test_normalized_verify_period_valid(tmp_path, monkeypatch):
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "VERIFIED"
    assert entry["provenance_verified"] is True


def test_normalized_verify_period_missing_parquet(tmp_path, monkeypatch):
    import shutil
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    parquet_path = tmp_path / "na" / f"{period}.parquet"
    shutil.move(str(parquet_path), str(tmp_path / "parquet.bak"))
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "MISSING_PARQUET"
    shutil.move(str(tmp_path / "parquet.bak"), str(parquet_path))


def test_normalized_verify_period_missing_manifest(tmp_path, monkeypatch):
    import shutil
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    manifest_path = tmp_path / "na" / f"{period}.json"
    shutil.move(str(manifest_path), str(tmp_path / "manifest.bak"))
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "MISSING_MANIFEST"
    shutil.move(str(tmp_path / "manifest.bak"), str(manifest_path))


def test_normalized_verify_period_both_missing(tmp_path, monkeypatch):
    import shutil
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    parquet_path = tmp_path / "na" / f"{period}.parquet"
    manifest_path = tmp_path / "na" / f"{period}.json"
    shutil.move(str(parquet_path), str(tmp_path / "parquet.bak"))
    shutil.move(str(manifest_path), str(tmp_path / "manifest.bak"))
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "INCOMPLETE_PAIR"
    shutil.move(str(tmp_path / "parquet.bak"), str(parquet_path))
    shutil.move(str(tmp_path / "manifest.bak"), str(manifest_path))


def test_normalized_verify_period_head_permission(tmp_path, monkeypatch):
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    orig = getattr(na, "_object_exists", None)
    na._object_exists = lambda key: (_ for _ in ()).throw(PermissionError("access denied 403"))
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "PERMISSION_FAILURE"
    if orig is None:
        del na._object_exists
    else:
        na._object_exists = orig


def test_normalized_verify_period_get_permission(tmp_path, monkeypatch):
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    orig = na.get_manifest
    na.get_manifest = lambda p: (_ for _ in ()).throw(PermissionError("access denied"))
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "PERMISSION_FAILURE"
    na.get_manifest = orig


def test_normalized_verify_period_missing_source_manifest(tmp_path, monkeypatch):
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    entry = verify_period(na, period, source_backend=None, source_manifest=None)
    assert entry["status"] == "PROVENANCE_FAILURE"


def test_normalized_verify_period_source_key_mismatch(tmp_path, monkeypatch):
    from archive.interface import ArchiveMetadata
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    bad = ArchiveMetadata(
        period=period,
        source="SEC",
        source_url=meta.source_url,
        sha256=meta.sha256,
        retrieved_at=meta.retrieved_at,
        archive_path=f"{period}_other.zip",
        validation_status="validated",
        file_size_bytes=meta.file_size_bytes,
    )
    entry = verify_period(na, period, source_backend=None, source_manifest=bad)
    assert entry["status"] == "PROVENANCE_FAILURE"


def test_normalized_verify_period_source_sha_mismatch(tmp_path, monkeypatch):
    from archive.interface import ArchiveMetadata
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    bad = ArchiveMetadata(
        period=period,
        source="SEC",
        source_url=meta.source_url,
        sha256="f" * 64,
        retrieved_at=meta.retrieved_at,
        archive_path=f"{period}.zip",
        validation_status="validated",
        file_size_bytes=meta.file_size_bytes,
    )
    entry = verify_period(na, period, source_backend=None, source_manifest=bad)
    assert entry["status"] == "PROVENANCE_FAILURE"


def test_normalized_verify_period_source_size_mismatch(tmp_path, monkeypatch):
    from archive.interface import ArchiveMetadata
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    bad = ArchiveMetadata(
        period=period,
        source="SEC",
        source_url=meta.source_url,
        sha256=meta.sha256,
        retrieved_at=meta.retrieved_at,
        archive_path=f"{period}.zip",
        validation_status="validated",
        file_size_bytes=meta.file_size_bytes + 1,
    )
    entry = verify_period(na, period, source_backend=None, source_manifest=bad)
    assert entry["status"] == "PROVENANCE_FAILURE"


def test_normalized_verify_period_source_identity_mismatch(tmp_path, monkeypatch):
    from archive.interface import ArchiveMetadata
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    bad = ArchiveMetadata(
        period=period,
        source="SEC",
        source_url="https://other",
        sha256=meta.sha256,
        retrieved_at=meta.retrieved_at,
        archive_path=f"{period}.zip",
        validation_status="validated",
        file_size_bytes=meta.file_size_bytes,
    )
    entry = verify_period(na, period, source_backend=None, source_manifest=bad)
    assert entry["status"] == "PROVENANCE_FAILURE"


def test_normalized_main_subset_cannot_pass(tmp_path, monkeypatch):
    import os
    from scripts.verify_normalized_r2_readonly import main

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(tmp_path / "za"))
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PATH", str(tmp_path / "na"))
    monkeypatch.setenv("SEC_USER_AGENT", "test")
    rc = main(["--periods", period, "--json-output", str(tmp_path / "r.json")])
    assert rc == 1
    import json

    rep = json.loads((tmp_path / "r.json").read_text())
    assert rep["overall_status"] != "PASS"
    assert rep["requested_period_count"] == 1


def test_normalized_expected_periods_count():
    from scripts.verify_normalized_r2_readonly import EXPECTED_PERIODS, expected_periods

    assert len(EXPECTED_PERIODS) == 83
    assert len(expected_periods) == 83
    assert expected_periods() == EXPECTED_PERIODS


def test_normalized_self_check():
    from scripts.verify_normalized_r2_readonly import self_check

    assert self_check() == 0


def test_normalized_self_check_catches_source_violation():
    from scripts.verify_normalized_r2_readonly import self_check

    bad_source = "backend.put(period, payload)\n"
    assert self_check(source=bad_source) == 1


def test_normalized_self_check_catches_env_violation():
    from scripts.verify_normalized_r2_readonly import self_check

    env = {
        "R2_ACCESS_KEY_ID": "write-key",
        "R2_SECRET_ACCESS_KEY": "write-secret",
    }
    assert self_check(env=env) == 1


def test_normalized_self_check_passes_valid_env():
    from scripts.verify_normalized_r2_readonly import self_check

    env = {
        "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
        "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
        "AWS_ACCESS_KEY_ID": "ro-key",
        "AWS_SECRET_ACCESS_KEY": "ro-secret",
    }
    assert self_check(env=env) == 0


def test_normalized_self_check_catches_forged_mode():
    from scripts.verify_normalized_r2_readonly import self_check

    env = {"R2_CREDENTIAL_MODE": "read-only"}
    assert self_check(env=env) == 1


def _normalized_all_periods_results(status_by_period=None):
    from scripts.verify_normalized_r2_readonly import EXPECTED_PERIODS

    status_by_period = status_by_period or {}
    return [
        {"period": p, "status": status_by_period.get(p, "VERIFIED"), "error": ""}
        for p in EXPECTED_PERIODS
    ]


def test_normalized_overall_status_partial_for_missing_periods():
    from scripts.verify_normalized_r2_readonly import EXPECTED_PERIODS, _compute_overall_status

    periods = list(EXPECTED_PERIODS)
    results = _normalized_all_periods_results({periods[0]: "MISSING_PARQUET"})
    assert _compute_overall_status(periods, results) == "PARTIAL"


def test_normalized_overall_status_blocked_for_permission_failure():
    from scripts.verify_normalized_r2_readonly import EXPECTED_PERIODS, _compute_overall_status

    periods = list(EXPECTED_PERIODS)
    results = _normalized_all_periods_results({periods[0]: "PERMISSION_FAILURE"})
    assert _compute_overall_status(periods, results) == "BLOCKED"


def test_normalized_overall_status_fail_beats_blocked_for_integrity_failure():
    from scripts.verify_normalized_r2_readonly import EXPECTED_PERIODS, _compute_overall_status

    periods = list(EXPECTED_PERIODS)
    results = _normalized_all_periods_results(
        {periods[0]: "INTEGRITY_FAILURE", periods[1]: "PERMISSION_FAILURE"}
    )
    assert _compute_overall_status(periods, results) == "FAIL"


def test_normalized_overall_status_pass_requires_all_83_verified():
    from scripts.verify_normalized_r2_readonly import EXPECTED_PERIODS, _compute_overall_status

    periods = list(EXPECTED_PERIODS)
    results = _normalized_all_periods_results()
    assert _compute_overall_status(periods, results) == "PASS"
    assert _compute_overall_status(periods[:1], results[:1]) == "FAIL"


def test_normalized_step_summary_written(tmp_path, monkeypatch):
    from scripts.verify_normalized_r2_readonly import _write_step_summary

    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    _write_step_summary(
        {
            "overall_status": "PARTIAL",
            "bucket": "bucket",
            "prefix": "sec-archives/normalized/",
            "verified_count": 1,
            "expected_period_count": 2,
            "failure_counts": {"MISSING_MANIFEST": 1},
            "period_results": [
                {"period": "2024-Q1", "parquet_exists": True, "manifest_exists": False, "status": "MISSING_MANIFEST", "error": "Manifest object is missing."}
            ],
        }
    )
    text = summary.read_text()
    assert "PARTIAL" in text
    assert "2024-Q1" in text
    assert "MISSING_MANIFEST" in text


# ---------------------------------------------------------------------------
# Normalized R2 target, inventory, and compression regression tests
# ---------------------------------------------------------------------------


def test_normalized_wrong_bucket_rejected_before_r2_access(tmp_path, monkeypatch):
    import json
    from scripts import verify_normalized_r2_readonly as mod

    with pytest.raises(mod.ProductionTargetError):
        mod._validate_production_target(
            "wrong-bucket",
            mod.PRODUCTION_R2_ENDPOINT_URL,
            mod.PRODUCTION_NORMALIZED_PREFIX,
        )

    constructed = []
    monkeypatch.setattr(
        mod,
        "_construct_backends_from_environment",
        lambda: constructed.append(True),
    )
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "s3")
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", "wrong-bucket")
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", mod.PRODUCTION_R2_ENDPOINT_URL)
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PREFIX", mod.PRODUCTION_NORMALIZED_PREFIX)
    monkeypatch.setenv("SEC_USER_AGENT", "test")

    out = tmp_path / "report.json"
    rc = mod.main(["--periods", "2024-Q1", "--json-output", str(out)])
    assert rc == 1
    assert constructed == []
    report = json.loads(out.read_text())
    assert report["overall_status"] == "FAIL"
    assert report["target_verified"] is False
    assert report["bucket"] == "wrong-bucket"
    assert "ProductionTargetError" in report["error"]


def test_normalized_wrong_endpoint_rejected_before_r2_access(tmp_path, monkeypatch):
    import json
    from scripts import verify_normalized_r2_readonly as mod

    host = mod.PRODUCTION_R2_ENDPOINT_HOST
    bad_endpoints = [
        f"http://{host}",
        "https://other-account.r2.cloudflarestorage.com",
        f"https://{host}/insider-trade-sec-archive",
        f"https://{host}/",
        f"https://{host}?bucket=insider-trade-sec-archive",
        f"https://{host}#fragment",
        f"https://user@{host}",
        f"https://{host}:443",
        "not-a-url",
        "",
    ]
    for bad in bad_endpoints:
        with pytest.raises(mod.ProductionTargetError):
            mod._validate_production_target(
                mod.PRODUCTION_R2_BUCKET,
                bad,
                mod.PRODUCTION_NORMALIZED_PREFIX,
            )

    constructed = []
    monkeypatch.setattr(
        mod,
        "_construct_backends_from_environment",
        lambda: constructed.append(True),
    )
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "s3")
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", mod.PRODUCTION_R2_BUCKET)
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", f"https://{host}/bucket")
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PREFIX", mod.PRODUCTION_NORMALIZED_PREFIX)
    monkeypatch.setenv("SEC_USER_AGENT", "test")

    out = tmp_path / "report.json"
    rc = mod.main(["--periods", "2024-Q1", "--json-output", str(out)])
    assert rc == 1
    assert constructed == []
    report = json.loads(out.read_text())
    assert report["overall_status"] == "FAIL"
    assert report["target_verified"] is False


def test_normalized_invalid_prefix_reports_fail_before_r2_access(tmp_path, monkeypatch):
    import json
    from scripts import verify_normalized_r2_readonly as mod

    constructed = []
    monkeypatch.setattr(
        mod,
        "_construct_backends_from_environment",
        lambda: constructed.append(True),
    )
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "s3")
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", mod.PRODUCTION_R2_BUCKET)
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", mod.PRODUCTION_R2_ENDPOINT_URL)
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PREFIX", "sec-archives/other/")
    monkeypatch.setenv("SEC_USER_AGENT", "test")

    out = tmp_path / "report.json"
    rc = mod.main(["--periods", "2024-Q1", "--json-output", str(out)])
    assert rc == 1
    assert constructed == []
    report = json.loads(out.read_text())
    assert report["overall_status"] == "FAIL"
    assert report["target_verified"] is False
    assert report["prefix"] == "sec-archives/other/"
    assert "ProductionTargetError" in report["error"]


def test_normalized_constructed_backend_mismatch_reports_fail(tmp_path, monkeypatch):
    import json
    import types
    from scripts import verify_normalized_r2_readonly as mod

    fake_backend = types.SimpleNamespace(
        bucket="other-bucket",
        prefix=mod.PRODUCTION_NORMALIZED_PREFIX,
    )
    monkeypatch.setattr(
        mod,
        "_construct_backends_from_environment",
        lambda: (fake_backend, fake_backend),
    )
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "s3")
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", mod.PRODUCTION_R2_BUCKET)
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", mod.PRODUCTION_R2_ENDPOINT_URL)
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PREFIX", mod.PRODUCTION_NORMALIZED_PREFIX)
    monkeypatch.setenv("SEC_USER_AGENT", "test")

    out = tmp_path / "report.json"
    rc = mod.main(["--periods", "2024-Q1", "--json-output", str(out)])
    assert rc == 1
    report = json.loads(out.read_text())
    assert report["overall_status"] == "FAIL"
    assert report["target_verified"] is False
    assert report["bucket"] == "other-bucket"
    assert "does not match" in report["error"]


def test_normalized_constructed_backend_prefix_mismatch_reports_fail(tmp_path, monkeypatch):
    import json
    import types
    from scripts import verify_normalized_r2_readonly as mod

    fake_backend = types.SimpleNamespace(
        bucket=mod.PRODUCTION_R2_BUCKET,
        prefix="sec-archives/other/",
    )
    monkeypatch.setattr(
        mod,
        "_construct_backends_from_environment",
        lambda: (fake_backend, fake_backend),
    )
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "s3")
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", mod.PRODUCTION_R2_BUCKET)
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", mod.PRODUCTION_R2_ENDPOINT_URL)
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PREFIX", mod.PRODUCTION_NORMALIZED_PREFIX)
    monkeypatch.setenv("SEC_USER_AGENT", "test")

    out = tmp_path / "report.json"
    rc = mod.main(["--periods", "2024-Q1", "--json-output", str(out)])
    assert rc == 1
    report = json.loads(out.read_text())
    assert report["overall_status"] == "FAIL"
    assert report["target_verified"] is False
    assert report["prefix"] == "sec-archives/other/"
    assert "does not match" in report["error"]


def test_normalized_correct_bucket_and_endpoint_accepted(tmp_path, monkeypatch):
    import json
    from scripts import verify_normalized_r2_readonly as mod

    result = mod._validate_production_target(
        "insider-trade-sec-archive",
        "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
        "sec-archives/normalized/",
    )
    assert result == {
        "bucket": "insider-trade-sec-archive",
        "endpoint_url": "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
        "prefix": "sec-archives/normalized/",
    }
    with pytest.raises(mod.ProductionTargetError):
        mod._validate_production_target(
            mod.PRODUCTION_R2_BUCKET,
            mod.PRODUCTION_R2_ENDPOINT_URL,
            "sec-archives/other/",
        )

    reached = []
    monkeypatch.setattr(
        mod,
        "_construct_backends_from_environment",
        lambda: (_ for _ in ()).throw(RuntimeError("stop before R2")) if reached.append(True) else None,
    )
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "s3")
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", mod.PRODUCTION_R2_BUCKET)
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", mod.PRODUCTION_R2_ENDPOINT_URL)
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PREFIX", mod.PRODUCTION_NORMALIZED_PREFIX)
    monkeypatch.setenv("SEC_USER_AGENT", "test")

    out = tmp_path / "report.json"
    rc = mod.main(["--periods", "2024-Q1", "--json-output", str(out)])
    assert rc == 1
    assert reached == [True]
    report = json.loads(out.read_text())
    assert report["target_verified"] is True
    assert report["bucket"] == "insider-trade-sec-archive"
    assert report["prefix"] == "sec-archives/normalized/"
    assert report["overall_status"] == "BLOCKED"


def test_normalized_unexpected_object_detected(tmp_path, monkeypatch):
    from scripts import verify_normalized_r2_readonly as mod

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    stray = tmp_path / "na" / "stray.parquet"
    stray.write_bytes(b"unexpected")
    inventory = mod._inventory_normalized_objects(na)
    stray_key = f"{mod.PRODUCTION_NORMALIZED_PREFIX}stray.parquet"
    assert inventory["listing_complete"] is True
    assert stray_key in inventory["unexpected_object_keys"]
    assert stray_key in inventory["malformed_period_keys"]
    assert inventory["inventory_complete"] is False

    periods = list(mod.EXPECTED_PERIODS)
    results = _normalized_all_periods_results()
    assert mod._compute_overall_status(periods, results, inventory=inventory) == "FAIL"


def test_normalized_inventory_processes_every_page():
    from scripts import verify_normalized_r2_readonly as mod

    prefix = mod.PRODUCTION_NORMALIZED_PREFIX
    expected_keys = sorted(
        [f"{prefix}{p}.parquet" for p in mod.EXPECTED_PERIODS]
        + [f"{prefix}{p}.json" for p in mod.EXPECTED_PERIODS]
    )
    pages = [expected_keys[0:60], expected_keys[60:120], expected_keys[120:166]]
    tokens_seen = []

    class FakeClient:
        def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
            tokens_seen.append(ContinuationToken)
            index = 0 if ContinuationToken is None else int(ContinuationToken.split(":")[1])
            page = {
                "Contents": [{"Key": key} for key in pages[index]],
                "IsTruncated": index < len(pages) - 1,
            }
            if page["IsTruncated"]:
                page["NextContinuationToken"] = f"page:{index + 1}"
            return page

    class FakeBackend:
        bucket = mod.PRODUCTION_R2_BUCKET
        prefix = mod.PRODUCTION_NORMALIZED_PREFIX

        def _get_client(self):
            return FakeClient()

    inventory = mod._inventory_normalized_objects(FakeBackend())
    assert tokens_seen == [None, "page:1", "page:2"]
    assert inventory["pages_listed"] == 3
    assert inventory["listed_object_count"] == 166
    assert inventory["listing_complete"] is True
    assert inventory["missing_parquet_keys"] == []
    assert inventory["missing_manifest_keys"] == []
    assert inventory["unexpected_object_keys"] == []
    assert inventory["duplicate_keys"] == []
    assert inventory["inventory_complete"] is True

    periods = list(mod.EXPECTED_PERIODS)
    results = _normalized_all_periods_results()
    assert mod._compute_overall_status(periods, results, inventory=inventory) == "PASS"


def test_normalized_inventory_failure_cannot_produce_pass():
    from scripts import verify_normalized_r2_readonly as mod

    prefix = mod.PRODUCTION_NORMALIZED_PREFIX

    class FailingClient:
        def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
            raise PermissionError("403 AccessDenied")

    class FailingBackend:
        bucket = mod.PRODUCTION_R2_BUCKET
        prefix = mod.PRODUCTION_NORMALIZED_PREFIX

        def _get_client(self):
            return FailingClient()

    inventory = mod._inventory_normalized_objects(FailingBackend())
    assert inventory["listing_complete"] is False
    assert inventory["inventory_complete"] is False
    assert "PERMISSION_FAILURE" in inventory["listing_error"]

    periods = list(mod.EXPECTED_PERIODS)
    results = _normalized_all_periods_results()
    assert mod._compute_overall_status(periods, results, inventory=inventory) == "BLOCKED"

    class TruncatedClient:
        def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
            return {
                "Contents": [{"Key": f"{prefix}2024-Q1.parquet"}],
                "IsTruncated": True,
            }

    class TruncatedBackend:
        bucket = mod.PRODUCTION_R2_BUCKET
        prefix = mod.PRODUCTION_NORMALIZED_PREFIX

        def _get_client(self):
            return TruncatedClient()

    truncated = mod._inventory_normalized_objects(TruncatedBackend())
    assert truncated["listing_complete"] is False
    assert truncated["pagination_error"]
    assert truncated["inventory_complete"] is False
    assert mod._compute_overall_status(periods, results, inventory=truncated) == "BLOCKED"


def test_normalized_parquet_metadata_inspection_failure_is_integrity_failure(
    tmp_path, monkeypatch
):
    import types
    import pyarrow.parquet as real_pq
    from archive import normalized as normmod
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    table = real_pq.read_table(tmp_path / "na" / f"{period}.parquet")

    monkeypatch.setattr(
        normmod,
        "pq",
        types.SimpleNamespace(read_table=lambda *a, **k: table),
    )

    def _boom(*a, **k):
        raise RuntimeError("metadata inspection unavailable")

    monkeypatch.setattr(real_pq, "ParquetFile", _boom)
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "INTEGRITY_FAILURE"
    assert entry["compression_match"] is not True
    assert entry["compression_verified"] is False
    assert "metadata inspection failed" in entry["error"]


def test_normalized_compression_mismatch_in_any_row_group_is_integrity_failure(
    tmp_path, monkeypatch
):
    import types
    import pyarrow.parquet as real_pq
    from archive import normalized as normmod
    from scripts.verify_normalized_r2_readonly import verify_period

    period, za, na, meta, zip_bytes = _make_normalized_pair(tmp_path)
    table = real_pq.read_table(tmp_path / "na" / f"{period}.parquet")

    class FakeColumn:
        def __init__(self, compression):
            self.compression = compression

    class FakeRowGroup:
        def __init__(self, compressions):
            self._compressions = compressions
            self.num_columns = len(compressions)

        def column(self, index):
            return FakeColumn(self._compressions[index])

    class FakeMetadata:
        num_row_groups = 2

        def row_group(self, index):
            if index == 0:
                return FakeRowGroup(["ZSTD", "ZSTD"])
            return FakeRowGroup(["ZSTD", "SNAPPY"])

    class FakeParquetFile:
        metadata = FakeMetadata()

    monkeypatch.setattr(
        normmod,
        "pq",
        types.SimpleNamespace(read_table=lambda *a, **k: table),
    )
    monkeypatch.setattr(real_pq, "ParquetFile", lambda *a, **k: FakeParquetFile())
    entry = verify_period(na, period, source_backend=za)
    assert entry["status"] == "INTEGRITY_FAILURE"
    assert entry["compression_match"] is not True
    assert entry["compression_verified"] is False
    assert "row group 1" in entry["error"]


def _clean_normalized_inventory(**overrides):
    inventory = {
        "listing_complete": True,
        "listing_error": None,
        "pagination_error": None,
        "missing_parquet_keys": [],
        "missing_manifest_keys": [],
        "incomplete_pair_keys": [],
        "unexpected_object_keys": [],
        "duplicate_keys": [],
        "malformed_period_keys": [],
        "inventory_complete": True,
    }
    inventory.update(overrides)
    return inventory


def test_normalized_overall_status_precedence_with_inventory():
    from scripts.verify_normalized_r2_readonly import (
        EXPECTED_PERIODS,
        _compute_overall_status,
    )

    periods = list(EXPECTED_PERIODS)
    clean = _clean_normalized_inventory()
    assert _compute_overall_status(periods, _normalized_all_periods_results(), inventory=clean) == "PASS"

    partial_results = _normalized_all_periods_results({periods[0]: "MISSING_PARQUET"})
    partial_inventory = _clean_normalized_inventory(
        missing_parquet_keys=[f"sec-archives/normalized/{periods[0]}.parquet"],
        incomplete_pair_keys=[periods[0]],
        inventory_complete=False,
    )
    assert _compute_overall_status(periods, partial_results, inventory=partial_inventory) == "PARTIAL"

    mixed_results = _normalized_all_periods_results(
        {periods[0]: "INTEGRITY_FAILURE", periods[1]: "PERMISSION_FAILURE"}
    )
    assert _compute_overall_status(periods, mixed_results, inventory=clean) == "FAIL"

    blocked_results = _normalized_all_periods_results({periods[0]: "PERMISSION_FAILURE"})
    assert _compute_overall_status(periods, blocked_results, inventory=clean) == "BLOCKED"

    all_verified = _normalized_all_periods_results()
    listing_failed = _clean_normalized_inventory(
        listing_complete=False,
        listing_error="AccessDenied",
        inventory_complete=False,
    )
    assert _compute_overall_status(periods, all_verified, inventory=listing_failed) == "BLOCKED"

    unexpected = _clean_normalized_inventory(
        unexpected_object_keys=["sec-archives/normalized/extra.parquet"],
        inventory_complete=False,
    )
    assert _compute_overall_status(periods, all_verified, inventory=unexpected) == "FAIL"

    missing_on_verified = _clean_normalized_inventory(
        missing_manifest_keys=["sec-archives/normalized/2006-Q1.json"],
        inventory_complete=False,
    )
    assert _compute_overall_status(periods, all_verified, inventory=missing_on_verified) == "FAIL"
