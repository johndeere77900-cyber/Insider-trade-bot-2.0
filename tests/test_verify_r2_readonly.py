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
