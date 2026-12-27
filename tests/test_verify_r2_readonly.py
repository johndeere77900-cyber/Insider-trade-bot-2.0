"""Focused tests for the read-only R2 verification helper."""

from __future__ import annotations

import hashlib
import io
import json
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
    ensure_readonly_session,
    fetch_neon_provenance,
    self_check,
    verify_neon_provenance,
    verify_period,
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
    monkeypatch.setenv("DATABASE_URL", db_url)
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


def _run_main_report(tmp_path, monkeypatch, env_overrides=None, extra_args=None):
    import scripts.verify_r2_readonly as mod
    import os

    db_url, guard, digest, arch_dir = _make_archive_and_db(tmp_path)
    backend = mod._backend_of(guard)

    class _Settings:
        sec_operational_retention_years = 3

    monkeypatch.setattr("config.environment.load_environment", lambda: _Settings())
    monkeypatch.setattr("scripts.verify_ingestion.build_archive_backend", lambda: backend)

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
        "DATABASE_READ_ONLY_URL",
        "DATABASE_URL",
    ):
        monkeypatch.delenv(key, raising=False)

    monkeypatch.setenv("DATABASE_URL", db_url)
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
    report = json.loads(report_path.read_text())
    return rc, report, db_url, digest


def test_report_complete_r2_read_only_pair(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
            "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
            "R2_READ_ONLY_PAIR": "complete",
            "R2_CREDENTIAL_MODE": "read-only",
            "DATABASE_READ_ONLY_URL": "sqlite:///readonly.db",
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
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
            "R2_CREDENTIAL_MODE": "write-capable-fallback",
            "DATABASE_URL": "sqlite:///fallback.db",
        },
    )
    assert report["r2_credential_mode"] == "write_capable_fallback"
    assert report["infrastructure_enforced_read_only"] is False
    assert report["r2_read_only_pair"] is False
    # The hardcoded "read-only" claim must not remain in the mode field.
    assert report["mode"] != "read-only"
    assert report["mode"] == "verification"


def test_report_missing_or_incomplete_credentials_not_read_only(tmp_path, monkeypatch):
    # Incomplete read-only pair (only one half) with no fallback.
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key-only",
        },
    )
    assert report["r2_credential_mode"] == "unavailable"
    assert report["infrastructure_enforced_read_only"] is False


def test_report_database_url_source_accurate(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
            "R2_CREDENTIAL_MODE": "write-capable-fallback",
            "DATABASE_URL": "sqlite:///fallback.db",
        },
    )
    assert report["database_url_mode"] == "fallback_url"
    assert report["database_url_source"] == "DATABASE_URL"

    # read-only URL case
    rc2, report2, db_url2, digest2 = _run_main_report(
        tmp_path / "x",
        monkeypatch,
        {
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
            "R2_CREDENTIAL_MODE": "write-capable-fallback",
            "DATABASE_READ_ONLY_URL": "sqlite:///readonly.db",
            "DATABASE_URL": "sqlite:///fallback.db",
            "DATABASE_URL_MODE": "read-only",
        },
    )
    assert report2["database_url_mode"] == "read_only_url"
    assert report2["database_url_source"] == "DATABASE_READ_ONLY_URL"


def test_report_postgres_transaction_ro_distinct_from_role_claim(tmp_path, monkeypatch):
    import scripts.verify_r2_readonly as mod

    monkeypatch.setattr(mod, "ensure_readonly_session", lambda conn, url: False)

    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
            "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
            "R2_READ_ONLY_PAIR": "complete",
            "R2_CREDENTIAL_MODE": "read-only",
            "DATABASE_READ_ONLY_URL": "sqlite:///readonly.db",
            "DATABASE_URL_MODE": "read-only",
        },
    )
    # Even with a "read-only URL" configured, the script does not claim that
    # the database role has restricted permissions.
    assert report["database_role_permissions_verified"] is False
    assert report["database_role_restricted_permissions"] is False
    # Transaction read-only verification is a separate field.
    assert report["postgres_transaction_read_only_verified"] is False
    assert "postgres_transaction_read_only_verified" in report
    assert report["database_url_mode"] == "read_only_url"


def test_report_no_infra_read_only_without_pair(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_CREDENTIAL_MODE": "write-capable-fallback",
        },
    )
    assert report["r2_credential_mode"] in ("write_capable_fallback", "unavailable")
    assert report["infrastructure_enforced_read_only"] is False
    assert report["r2_read_only_pair"] is False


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
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
            "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
            "R2_CREDENTIAL_MODE": "read-only",
        },
    )
    assert report["r2_credential_mode"] == "configured_read_only_credential_pair"
    assert report["infrastructure_permissions_verified"] is False
    assert report["infrastructure_enforced_read_only"] is None
    assert report["python_read_only_wrapper"] is True


def test_report_forged_mode_no_creds(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {"R2_CREDENTIAL_MODE": "read-only"},
    )
    assert report["r2_credential_mode"] == "unavailable"
    assert report["infrastructure_enforced_read_only"] is not True


def test_report_forged_mode_one_cred(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_CREDENTIAL_MODE": "read-only",
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key-only",
        },
    )
    assert report["r2_credential_mode"] == "unavailable"


def test_report_forged_mode_fallback_creds(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_CREDENTIAL_MODE": "read-only",
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
        },
    )
    assert report["r2_credential_mode"] == "write_capable_fallback"
    assert report["infrastructure_enforced_read_only"] is not True


def test_report_missing_credentials(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(tmp_path, monkeypatch, {})
    assert report["r2_credential_mode"] == "unavailable"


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
    import scripts.verify_r2_readonly as mod

    monkeypatch.setattr(mod, "ensure_readonly_session", lambda conn, url: True)
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_READ_ONLY_ACCESS_KEY_ID": "ro-key",
            "R2_READ_ONLY_SECRET_ACCESS_KEY": "ro-secret",
            "DATABASE_READ_ONLY_URL": "sqlite:///readonly.db",
        },
    )
    assert report["database_role_permissions_verified"] is False
    assert report["database_role_restricted_permissions"] is False
    assert "postgres_transaction_read_only_verified" in report


def test_workflow_env_read_only_url_source(tmp_path, monkeypatch):
    # Mimic the workflow's actual exported variables after transfer.
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
            "DATABASE_URL": "sqlite:///readonly.db",
            "DATABASE_URL_SOURCE": "DATABASE_READ_ONLY_URL",
            "DATABASE_URL_MODE": "fallback",  # forged label; must be ignored
        },
    )
    assert report["database_url_mode"] == "read_only_url"
    assert report["database_url_source"] == "DATABASE_READ_ONLY_URL"


def test_workflow_env_fallback_url_source(tmp_path, monkeypatch):
    rc, report, db_url, digest = _run_main_report(
        tmp_path,
        monkeypatch,
        {
            "R2_ACCESS_KEY_ID": "fb-key",
            "R2_SECRET_ACCESS_KEY": "fb-secret",
            "DATABASE_URL": "sqlite:///fallback.db",
            "DATABASE_URL_SOURCE": "DATABASE_URL",
            "DATABASE_URL_MODE": "read-only",  # forged label; must be ignored
        },
    )
    assert report["database_url_mode"] == "fallback_url"
    assert report["database_url_source"] == "DATABASE_URL"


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
