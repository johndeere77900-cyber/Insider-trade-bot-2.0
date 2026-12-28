"""
Regression tests for SEC production-readiness corrections.

Covers:
- The operational retention reference period can only be the latest
  authoritative SEC dataset period, never the requested backfill end period.
- Historical workflow invocations pass an explicit, validated reference period.
- Archive verification proves a period independently of Neon ingestion state.
- The diagnostic workflow does not mutate production data.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

import main
from archive import ArchiveMetadata, FilesystemSECArchive
from data.acquisition_state import (
    AcquisitionStateManager,
    get_latest_authoritative_sec_period,
    get_latest_available_sec_period,
    get_latest_completed_ingestion_period,
    get_latest_cross_verified_sec_period,
    get_period_authority_report,
    resolve_retention_reference_period,
    validate_retention_reference_input,
)
from database.connection import connect, initialize_database
from scripts.verify_ingestion import (
    ArchiveVerificationError,
    verify_archive_period,
    verify_run1,
)
from scripts.verify_lean_storage import (
    IsolationError,
    validate_isolated_environment,
    verify_lean_run1,
    verify_lean_run2_and_summary,
)

WORKFLOW_DIR = Path(__file__).resolve().parent.parent / ".github" / "workflows"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _workflow_text(name: str) -> str:
    path = WORKFLOW_DIR / name
    assert path.exists(), f"Missing workflow file: {path}"
    return path.read_text(encoding="utf-8")


def _valid_sec_zip(path: Path) -> Path:
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(
            "SUBMISSION.tsv",
            "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\n"
            "0000000001-06-000001\t0000320193\tApple Inc.\tAAPL\t2006-02-10\n",
        )
        zf.writestr(
            "NONDERIV_TRANS.tsv",
            "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\t"
            "TRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\t"
            "DIRECT_INDIRECT_OWNERSHIP\n"
            "0000000001-06-000001\t1\t2006-02-08\tP\t1000\t50.0\tA\tD\n",
        )
    return path


def _archive_with_valid_period(tmp_path: Path, period: str = "2006-Q1") -> FilesystemSECArchive:
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    zip_path = _valid_sec_zip(tmp_path / f"{period}.zip")
    archive.put(period, str(zip_path))
    return archive


def _rewrite_manifest(archive: FilesystemSECArchive, period_name: str, **changes) -> None:
    manifest_path = Path(archive._manifest_path(period_name))
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    data.update(changes)
    manifest_path.write_text(json.dumps(data, indent=2), encoding="utf-8")


# ---------------------------------------------------------------------------
# 1. Retention reference handling
# ---------------------------------------------------------------------------


def test_reference_period_older_than_end_period_is_rejected() -> None:
    """A historical backfill cannot narrow retention by choosing an older end date."""
    with pytest.raises(ValueError, match="older than the requested end period"):
        resolve_retention_reference_period("2006-Q4", end_period="2010-Q4")


def test_explicit_reference_period_skips_latest_period_lookup(monkeypatch) -> None:
    """An explicit reference period is used as given, without archive listing."""
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: _fake_index("2026-Q2") if False else "<a href=\"/x/2026q2_form345.zip\">x</a>",
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)

    class UnusedArchive:
        def list(self):
            raise AssertionError("archive listing must not run for an explicit reference")

    assert (
        resolve_retention_reference_period(
            "2026-Q2",
            end_period="2006-Q1",
            archive_backend=UnusedArchive(),
        )
        == "2026-Q2"
    )


def test_auto_reference_period_resolves_latest_authoritative_period(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: "<a href=\"/x/2025q1_form345.zip\">x</a>",
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)

    db_url = f"sqlite:///{tmp_path / 'auto_ref.db'}"
    initialize_database(db_url)
    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion("2024-Q4", 5, 5, 0, 0, 0, status="COMPLETED")
    state_mgr.record_period_completion("2025-Q1", 5, 5, 0, 0, 0, status="COMPLETED")

    archive = FilesystemSECArchive(base_path=str(tmp_path / "auto_archive"))
    for period in ("2024-Q4", "2025-Q1"):
        archive.put(period, str(_valid_sec_zip(tmp_path / f"{period}.zip")))

    assert (
        resolve_retention_reference_period(
            "auto",
            end_period="2006-Q1",
            database_url=db_url,
            archive_backend=archive,
        )
        == "2025-Q1"
    )


def test_auto_reference_period_without_authority_fails_closed(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("data.acquisition_state._fetch_sec_dataset_index", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    db_url = f"sqlite:///{tmp_path / 'no_authority.db'}"
    initialize_database(db_url)

    with pytest.raises(ValueError, match="cannot be resolved"):
        resolve_retention_reference_period("auto", database_url=db_url)


def test_missing_or_malformed_reference_period_fails_closed() -> None:
    with pytest.raises(ValueError, match="reference_period is required"):
        validate_retention_reference_input(None)
    with pytest.raises(ValueError, match="reference_period is required"):
        validate_retention_reference_input("   ")

    for invalid in ("2006", "2006-Q0", "2006-Q5", "Q1-2006", "2006-Q1-extra"):
        with pytest.raises(ValueError, match="Invalid reference_period"):
            validate_retention_reference_input(invalid)


def test_historical_acquisition_rejects_reference_older_than_end(tmp_path: Path, monkeypatch) -> None:
    """run_historical_acquisition fails closed when the reference narrows the window."""
    db_url = f"sqlite:///{tmp_path / 'stale_ref.db'}"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(tmp_path / "archive"))

    initialize_database(db_url)

    with pytest.raises(ValueError, match="operational retention window"):
        main.run_historical_acquisition(
            "2006-Q1",
            "2010-Q4",
            reference_period="2006-Q4",
        )


def test_cli_historical_requires_reference_period(monkeypatch, capsys) -> None:
    """The historical CLI without --reference-period fails closed."""
    monkeypatch.setattr(
        sys,
        "argv",
        ["main.py", "historical", "--start", "2006-Q1", "--end", "2006-Q1"],
    )

    assert main.main() == 2
    err = capsys.readouterr().err
    assert "reference_period is required" in err


# ---------------------------------------------------------------------------
# 2. Smoke-test and backfill workflow invocations
# ---------------------------------------------------------------------------


def test_smoke_workflow_passes_reference_period() -> None:
    text = _workflow_text("historical-sec-smoke.yml")

    assert "reference_period:" in text
    assert "--reference-period" in text
    assert "--start 2006-Q1 --end 2006-Q1" not in text


def test_lean_storage_workflow_passes_reference_period() -> None:
    text = _workflow_text("lean-storage-validation.yml")

    assert "reference_period:" in text
    assert "--reference-period" in text
    assert "--start 2006-Q1 --end 2006-Q1" not in text


def test_backfill_workflow_does_not_derive_reference_from_end_period() -> None:
    text = _workflow_text("historical-sec-backfill.yml")

    assert "REFERENCE_PERIOD: ${{ github.event.inputs.end_period }}" not in text
    assert "REFERENCE_PERIOD: ${{ github.event.inputs.reference_period }}" in text
    assert "--reference-period \"${REFERENCE_PERIOD}\"" in text
    assert "--verify-archive" in text


def test_backfill_workflow_validates_r2_secrets_before_ingestion() -> None:
    """R2 configuration must be validated before any ingestion or DB operation."""
    text = _workflow_text("historical-sec-backfill.yml")

    r2_validation_index = text.index("Verify R2 Secrets Configuration")
    install_index = text.index("Install dependencies")
    ingestion_index = text.index("Run Historical Ingestion Engine")

    assert r2_validation_index < install_index
    assert r2_validation_index < ingestion_index

    for secret_name in (
        "R2_BUCKET_NAME",
        "R2_ENDPOINT",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
    ):
        assert secret_name in text

    assert 'echo "PASS: All required R2 secrets are present."' in text


def test_backfill_workflow_preserves_database_and_sec_user_agent_checks() -> None:
    """Existing DATABASE_URL and SEC_USER_AGENT validation must remain intact."""
    text = _workflow_text("historical-sec-backfill.yml")

    assert "DATABASE_URL secret is missing or empty" in text
    assert "SEC_USER_AGENT secret is missing or empty" in text


def test_backfill_workflow_keeps_s3_backend_and_auto_region() -> None:
    """No fallback to local archive storage and region stays auto."""
    text = _workflow_text("historical-sec-backfill.yml")

    assert 'SEC_ARCHIVE_BACKEND: "s3"' in text
    assert 'AWS_REGION: "auto"' in text


def test_backfill_workflow_verification_step_receives_sec_user_agent() -> None:
    """The range verifier calls load_environment(), which requires SEC_USER_AGENT."""
    text = _workflow_text("historical-sec-backfill.yml")

    marker = "      - name: Verify Range Ingestion, Archive Integrity & Output Final Report"
    start = text.index(marker)
    segment = text[start:]
    next_step = segment.find("\n      - name:", 1)
    if next_step != -1:
        segment = segment[:next_step]

    assert "SEC_USER_AGENT: ${{ secrets.SEC_USER_AGENT }}" in segment
    assert "DATABASE_URL: ${{ secrets.DATABASE_URL }}" in segment


# ---------------------------------------------------------------------------
# 3. Independent archive verification
# ---------------------------------------------------------------------------


def test_archive_verification_passes_for_valid_archive(tmp_path: Path) -> None:
    archive = _archive_with_valid_period(tmp_path)
    zip_bytes = archive.get("2006-Q1")

    meta = verify_archive_period("2006-Q1", archive)

    assert isinstance(meta, ArchiveMetadata)
    assert meta.period == "2006-Q1"
    assert meta.sha256 == hashlib.sha256(zip_bytes).hexdigest()
    assert meta.file_size_bytes == len(zip_bytes)


def test_normalized_period_is_verified(tmp_path: Path) -> None:
    archive = _archive_with_valid_period(tmp_path)

    assert verify_archive_period(" 2006-q1 ", archive).period == "2006-Q1"


def test_archive_verification_fails_when_zip_is_missing(tmp_path: Path) -> None:
    archive = _archive_with_valid_period(tmp_path)
    Path(archive._zip_path("2006-Q1")).unlink()

    with pytest.raises(ArchiveVerificationError, match="missing"):
        verify_archive_period("2006-Q1", archive)


def test_archive_verification_fails_when_manifest_is_missing(tmp_path: Path) -> None:
    archive = _archive_with_valid_period(tmp_path)
    Path(archive._manifest_path("2006-Q1")).unlink()

    with pytest.raises(ArchiveVerificationError, match="missing"):
        verify_archive_period("2006-Q1", archive)


def test_archive_verification_fails_on_checksum_mismatch(tmp_path: Path) -> None:
    archive = _archive_with_valid_period(tmp_path)
    _rewrite_manifest(archive, "2006-Q1", sha256="0" * 64)

    with pytest.raises(ArchiveVerificationError, match="does not match the stored ZIP sha256"):
        verify_archive_period("2006-Q1", archive)


def test_archive_verification_fails_on_size_mismatch(tmp_path: Path) -> None:
    archive = _archive_with_valid_period(tmp_path)
    _rewrite_manifest(archive, "2006-Q1", file_size_bytes=1)

    with pytest.raises(ArchiveVerificationError, match="does not match the stored ZIP size"):
        verify_archive_period("2006-Q1", archive)


def test_archive_verification_fails_on_incorrect_manifest_period(tmp_path: Path) -> None:
    archive = _archive_with_valid_period(tmp_path)
    _rewrite_manifest(archive, "2006-Q1", period="2006-Q2")

    with pytest.raises(ArchiveVerificationError, match="instead of '2006-Q1'"):
        verify_archive_period("2006-Q1", archive)


def test_archive_verification_fails_on_invalid_zip_crc(tmp_path: Path) -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000009-24-000001\n")

    tampered = bytearray(buf.getvalue())
    offset = tampered.find(b"ACCESSION_NUMBER")
    assert offset > 0
    tampered[offset] ^= 0xFF
    payload = bytes(tampered)

    archive = FilesystemSECArchive(base_path=str(tmp_path / "crc_archive"))
    archive.put("2006-Q1", payload)

    with pytest.raises(ArchiveVerificationError, match="CRC"):
        verify_archive_period("2006-Q1", archive)


def test_archive_verification_fails_on_malformed_zip_bytes(tmp_path: Path) -> None:
    archive = FilesystemSECArchive(base_path=str(tmp_path / "bad_zip_archive"))
    archive.put("2006-Q1", b"NOT A ZIP FILE")

    with pytest.raises(ArchiveVerificationError, match="not a structurally valid ZIP"):
        verify_archive_period("2006-Q1", archive)


def test_neon_completed_period_with_missing_archive_fails_verification(
    tmp_path: Path, monkeypatch
) -> None:
    """A COMPLETED ingestion state alone must not satisfy archive verification."""
    db_url = f"sqlite:///{tmp_path / 'missing_archive.db'}"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(tmp_path / "empty_archive"))

    initialize_database(db_url)
    with connect(db_url) as conn:
        conn.execute(
            """
            INSERT INTO insider_transactions (
                source, accession_number, issuer_cik, filing_date, transaction_date,
                form_type, raw_payload, record_hash, created_at
            ) VALUES (
                'SEC', '0000000000-06-000001', '0000001234', '2006-01-15', '2006-01-14',
                '4', NULL, 'hash1', '2026-01-01T00:00:00Z'
            )
            """
        )
        conn.execute(
            """
            INSERT INTO provenance (
                record_type, record_id, source, source_reference, retrieved_at, checksum, validation_status
            ) VALUES ('dataset_period', '2006-Q1', 'SEC', '2006q1_form345.zip', '2026-01-01', 'chk', 'validated')
            """
        )
        conn.execute(
            """
            INSERT INTO ingestion_state (
                period, status, records_parsed, records_inserted, duplicates_count, invalid_count, failures_count, completed_at
            ) VALUES ('2006-Q1', 'COMPLETED', 1, 1, 0, 0, 0, '2026-01-01')
            """
        )
        conn.commit()

    state_file = str(tmp_path / "missing_archive_run1.json")

    with pytest.raises(SystemExit):
        verify_run1("2006-Q1", state_file)

    assert not Path(state_file).exists()


def test_completed_period_with_verified_archive_passes_verification(
    tmp_path: Path, monkeypatch
) -> None:
    """A correctly archived and verified historical period passes verification."""
    db_url = f"sqlite:///{tmp_path / 'verified_archive.db'}"
    archive = _archive_with_valid_period(tmp_path, "2006-Q1")

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(tmp_path / "archive"))

    initialize_database(db_url)
    with connect(db_url) as conn:
        conn.execute(
            """
            INSERT INTO insider_transactions (
                source, accession_number, issuer_cik, filing_date, transaction_date,
                form_type, raw_payload, record_hash, created_at
            ) VALUES (
                'SEC', '0000000001-06-000001', '0000320193', '2006-02-10', '2006-02-08',
                '4', NULL, 'hash_verified_1', '2026-01-01T00:00:00Z'
            )
            """
        )
        conn.execute(
            """
            INSERT INTO provenance (
                record_type, record_id, source, source_reference, retrieved_at, checksum, validation_status
            ) VALUES ('dataset_period', '2006-Q1', 'SEC', '2006q1_form345.zip', '2026-01-01', 'chk', 'validated')
            """
        )
        conn.execute(
            """
            INSERT INTO ingestion_state (
                period, status, records_parsed, records_inserted, duplicates_count, invalid_count, failures_count, completed_at
            ) VALUES ('2006-Q1', 'COMPLETED', 1, 1, 0, 0, 0, '2026-01-01')
            """
        )
        conn.commit()

    state_file = str(tmp_path / "verified_archive_run1.json")

    assert verify_run1("2006-Q1", state_file) == 0

    saved = json.loads(Path(state_file).read_text(encoding="utf-8"))
    assert saved["archive_verification"] == "PASS"
    assert saved["archive_sha256"] == archive.checksum("2006-Q1")


# ---------------------------------------------------------------------------
# 4. Production diagnostics must stay read-only
# ---------------------------------------------------------------------------


def test_diagnostic_workflow_does_not_mutate_production_data() -> None:
    text = _workflow_text("agent-diagnostic.yml")

    assert "INSERT INTO trade_runs" not in text
    assert "DELETE FROM trade_runs" not in text
    assert "repository.store(" not in text
    assert "information_schema.tables" in text
    assert "read-only" in text


def test_diagnostic_workflow_uses_python_3_12() -> None:
    """Diagnostic workflow must use Python 3.12 to match the verified test env."""
    text = _workflow_text("agent-diagnostic.yml")

    assert 'python-version: "3.12"' in text
    assert 'python-version: "3.14"' not in text


# ---------------------------------------------------------------------------
# 5. Lean-storage validation must use isolated resources only
# ---------------------------------------------------------------------------


PRODUCTION_DB = "postgresql://prod.example.neon.tech/neondb"


def _isolated_env(**overrides) -> dict:
    env = {
        "LEAN_TEST_DATABASE_URL": "postgresql://test.example.neon.tech/lean_test",
        "LEAN_TEST_R2_BUCKET": "lean-test-bucket",
        "SEC_STORE_RAW_PAYLOAD": "false",
    }
    env.update(overrides)
    return env


def test_production_database_url_is_rejected_by_isolated_validation() -> None:
    """The production DATABASE_URL must never be used as the validation database."""
    with pytest.raises(IsolationError, match="production database"):
        validate_isolated_environment(
            _isolated_env(
                LEAN_TEST_DATABASE_URL=PRODUCTION_DB,
                PRODUCTION_DATABASE_URL=PRODUCTION_DB,
            )
        )

    with pytest.raises(IsolationError, match="production database"):
        validate_isolated_environment(
            _isolated_env(LEAN_TEST_DATABASE_URL=PRODUCTION_DB, DATABASE_URL=PRODUCTION_DB)
        )


def test_missing_test_database_configuration_fails_before_initialization() -> None:
    with pytest.raises(IsolationError, match="LEAN_TEST_DATABASE_URL is required"):
        validate_isolated_environment({"LEAN_TEST_R2_BUCKET": "lean-test"})

    text = _workflow_text("lean-storage-validation.yml")
    assert "--check-isolation" in text
    assert text.index("--check-isolation") < text.index(
        "Initialize Isolated Test Database Schema"
    )


def test_missing_isolated_r2_configuration_fails() -> None:
    with pytest.raises(IsolationError, match="LEAN_TEST_R2_BUCKET is required"):
        validate_isolated_environment(
            {
                "LEAN_TEST_DATABASE_URL": "postgresql://test.example.neon.tech/lean_test",
                "SEC_STORE_RAW_PAYLOAD": "false",
            }
        )

    with pytest.raises(IsolationError, match="production archive bucket"):
        validate_isolated_environment(
            _isolated_env(LEAN_TEST_R2_BUCKET="prod-bucket", PRODUCTION_R2_BUCKET="prod-bucket")
        )


def test_lean_workflow_uses_isolated_resources_only() -> None:
    text = _workflow_text("lean-storage-validation.yml")

    assert "\n          DATABASE_URL: ${{ secrets.DATABASE_URL }}" not in text
    assert "PRODUCTION_DATABASE_URL: ${{ secrets.DATABASE_URL }}" in text
    assert "DATABASE_URL: ${{ secrets.LEAN_TEST_DATABASE_URL }}" in text
    assert "SEC_ARCHIVE_BUCKET: ${{ secrets.LEAN_TEST_R2_BUCKET }}" in text
    assert "--run 2" in text


# ---------------------------------------------------------------------------
# 6. Authoritative period resolution
# ---------------------------------------------------------------------------


def test_local_ingestion_period_is_not_globally_authoritative(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: "<a href=\"/x/2006q1_form345.zip\">x</a>",
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)
    """The newest local Neon period must not be reported as the latest authoritative period."""
    db_url = f"sqlite:///{tmp_path / 'local_only.db'}"
    initialize_database(db_url)
    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion("2006-Q1", 5, 5, 0, 0, 0, status="COMPLETED")
    state_mgr.record_period_completion("2025-Q1", 5, 5, 0, 0, 0, status="COMPLETED")

    archive = _archive_with_valid_period(tmp_path, "2006-Q1")

    assert get_latest_completed_ingestion_period(db_url) == "2025-Q1"
    assert get_latest_authoritative_sec_period(db_url, archive) == "2006-Q1"
    assert (
        resolve_retention_reference_period(
            "auto", database_url=db_url, archive_backend=archive
        )
        == "2006-Q1"
    )


def test_stale_explicit_reference_is_rejected(tmp_path: Path, monkeypatch) -> None:
    """A stale explicit reference cannot silently redefine the retention window."""
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: "<a href=\"/x/2025q1_form345.zip\">x</a>",
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)
    db_url = f"sqlite:///{tmp_path / 'stale_explicit.db'}"
    initialize_database(db_url)
    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion("2025-Q1", 5, 5, 0, 0, 0, status="COMPLETED")

    archive = _archive_with_valid_period(tmp_path, "2025-Q1")

    with pytest.raises(ValueError, match="Stale reference_period"):
        resolve_retention_reference_period(
            "2024-Q1", end_period="2006-Q1", database_url=db_url, archive_backend=archive
        )

    # A reference equal to the cross-verified authoritative period is accepted.
    assert (
        resolve_retention_reference_period(
            "2025-Q1", end_period="2006-Q1", database_url=db_url, archive_backend=archive
        )
        == "2025-Q1"
    )


# ---------------------------------------------------------------------------
# 7. Lean-storage archive verification
# ---------------------------------------------------------------------------


def _lean_env(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path / 'lean_dummy.db'}")
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(tmp_path / "archive"))


def _lean_archive(tmp_path: Path) -> FilesystemSECArchive:
    return _archive_with_valid_period(tmp_path, "2006-Q1")


def test_lean_storage_verification_fails_on_missing_zip(tmp_path: Path, monkeypatch) -> None:
    _lean_env(monkeypatch, tmp_path)
    archive = _lean_archive(tmp_path)
    Path(archive._zip_path("2006-Q1")).unlink()

    with pytest.raises(SystemExit) as exc:
        verify_lean_run1("2006-Q1", str(tmp_path / "lean_state.json"), archive)
    assert exc.value.code == 1


def test_lean_storage_verification_fails_on_missing_manifest(tmp_path: Path, monkeypatch) -> None:
    _lean_env(monkeypatch, tmp_path)
    archive = _lean_archive(tmp_path)
    Path(archive._manifest_path("2006-Q1")).unlink()

    with pytest.raises(SystemExit) as exc:
        verify_lean_run1("2006-Q1", str(tmp_path / "lean_state.json"), archive)
    assert exc.value.code == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"sha256": "0" * 64},
        {"file_size_bytes": 1},
        {"period": "2006-Q2"},
    ],
)
def test_lean_storage_verification_fails_on_manifest_errors(
    tmp_path: Path, monkeypatch, changes
) -> None:
    _lean_env(monkeypatch, tmp_path)
    archive = _lean_archive(tmp_path)
    _rewrite_manifest(archive, "2006-Q1", **changes)

    with pytest.raises(SystemExit) as exc:
        verify_lean_run1("2006-Q1", str(tmp_path / "lean_state.json"), archive)
    assert exc.value.code == 1


def test_lean_storage_verification_fails_on_invalid_zip_crc(tmp_path: Path, monkeypatch) -> None:
    _lean_env(monkeypatch, tmp_path)

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000009-24-000001\n")
    tampered = bytearray(buf.getvalue())
    offset = tampered.find(b"ACCESSION_NUMBER")
    assert offset > 0
    tampered[offset] ^= 0xFF

    archive = FilesystemSECArchive(base_path=str(tmp_path / "crc_archive"))
    archive.put("2006-Q1", bytes(tampered))

    with pytest.raises(SystemExit) as exc:
        verify_lean_run1("2006-Q1", str(tmp_path / "lean_state.json"), archive)
    assert exc.value.code == 1


def test_valid_isolated_lean_validation_succeeds(tmp_path: Path, monkeypatch) -> None:
    db_url = f"sqlite:///{tmp_path / 'isolated_lean.db'}"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(tmp_path / "archive"))
    initialize_database(db_url)

    period = "2006-Q1"
    archive = _archive_with_valid_period(tmp_path, period)

    with connect(db_url) as conn:
        conn.execute(
            """
            INSERT INTO insider_transactions (
                source, accession_number, issuer_cik, filing_date, transaction_date,
                form_type, raw_payload, record_hash, created_at
            ) VALUES (
                'SEC', '0000000001-06-000001', '0000320193', '2006-02-10', '2006-02-08',
                '4', NULL, 'hash_isolated_1', '2026-01-01T00:00:00Z'
            )
            """
        )
        conn.execute(
            """
            INSERT INTO provenance (
                record_type, record_id, source, source_reference, retrieved_at, checksum, validation_status
            ) VALUES ('dataset_period', '2006-Q1', 'SEC', '2006q1_form345.zip', '2026-01-01', 'chk', 'validated')
            """
        )
        conn.execute(
            """
            INSERT INTO ingestion_state (
                period, status, records_parsed, records_inserted, duplicates_count, invalid_count, failures_count, completed_at
            ) VALUES ('2006-Q1', 'COMPLETED', 1, 1, 0, 0, 0, '2026-01-01')
            """
        )
        conn.commit()

    state_file = str(tmp_path / "lean_state.json")
    run1 = verify_lean_run1(period, state_file, archive)
    assert run1["archive_verification"] == "PASS"
    assert run1["archive_sha256"] == archive.checksum(period)

    summary_file = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary_file))
    verify_lean_run2_and_summary(period, state_file, archive)

    summary = summary_file.read_text(encoding="utf-8")
    assert "FINAL RESULT:\nPASS" in summary
    assert "verification: PASS" in summary



# ---------------------------------------------------------------------------
# 8. Final smoke-workflow isolation
# ---------------------------------------------------------------------------

def test_smoke_workflow_uses_isolated_resources_only_final() -> None:
    text = _workflow_text("historical-sec-smoke.yml")

    assert "\n          DATABASE_URL: ${{ secrets.DATABASE_URL }}" not in text
    assert "PRODUCTION_DATABASE_URL: ${{ secrets.DATABASE_URL }}" in text
    assert "DATABASE_URL: ${{ secrets.LEAN_TEST_DATABASE_URL }}" in text
    assert "SEC_ARCHIVE_BUCKET: ${{ secrets.LEAN_TEST_R2_BUCKET }}" in text
    assert "--check-isolation" in text


# ---------------------------------------------------------------------------
# 9. SEC period authority: independent reference fails closed
# ---------------------------------------------------------------------------

def test_latest_available_sec_period_fails_closed_without_discovery(monkeypatch) -> None:
    monkeypatch.delenv("SEC_LATEST_AVAILABLE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE", raising=False)
    monkeypatch.setattr("data.acquisition_state._fetch_sec_dataset_index", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="could not be discovered"):
        get_latest_available_sec_period()


def test_cross_verified_period_distinct_from_available_sec(monkeypatch) -> None:
    monkeypatch.setenv("SEC_LATEST_AVAILABLE_PERIOD", "2026-Q1")
    monkeypatch.setattr("data.acquisition_state._fetch_sec_dataset_index", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="could not be discovered"):
        get_latest_available_sec_period()
    report = get_period_authority_report()
    assert report["latest_available_sec"] is None


# ---------------------------------------------------------------------------
# 10. Test database empty check covers multiple tables
# ---------------------------------------------------------------------------

def test_check_database_empty_rejects_ingestion_state_rows(tmp_path: Path) -> None:
    from scripts.verify_lean_storage import IsolationError, check_database_is_empty

    db_url = f"sqlite:///{tmp_path / 'multi_table.db'}"
    from database.connection import initialize_database, connect

    initialize_database(db_url)

    with connect(db_url) as conn:
        conn.execute(
            "INSERT INTO ingestion_state (period, status, records_parsed, records_inserted, duplicates_count, invalid_count, failures_count, completed_at) VALUES ('2006-Q1', 'COMPLETED', 1, 1, 0, 0, 0, '2026-01-01')"
        )
        conn.commit()

    with pytest.raises(IsolationError, match="ingestion_state"):
        check_database_is_empty(db_url)


# ---------------------------------------------------------------------------
# 11. R2 fail-fast validation: behavioral execution of the workflow script
# ---------------------------------------------------------------------------


R2_VALIDATION_VARS = (
    "R2_BUCKET_NAME",
    "R2_ENDPOINT",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
)

TEST_R2_VALUES = {
    "R2_BUCKET_NAME": "test-bucket-name",
    "R2_ENDPOINT": "https://test.example.com",
    "R2_ACCESS_KEY_ID": "test-access-key-id",
    "R2_SECRET_ACCESS_KEY": "test-secret-access-key",
}


def _extract_r2_validation_script() -> str:
    """Extract the shell validation script from the historical backfill workflow."""
    text = _workflow_text("historical-sec-backfill.yml")
    marker = "      - name: Verify R2 Secrets Configuration\n"
    assert marker in text, "R2 validation step missing from workflow"
    rest = text[text.index(marker):]
    run_marker = "        run: |"
    assert run_marker in rest, "R2 validation run block missing"
    after_run = rest[rest.index(run_marker) + len(run_marker):]
    lines = after_run.splitlines()
    i = 0
    while i < len(lines) and lines[i].strip() == "":
        i += 1
    script_lines = []
    for line in lines[i:]:
        if line.strip() == "":
            break
        if line.startswith("          "):
            script_lines.append(line[10:])
        else:
            break
    assert script_lines, "Failed to extract R2 validation script"
    return "\n".join(script_lines) + "\n"


def _run_r2_validation(env_overrides: dict) -> subprocess.CompletedProcess:
    script = _extract_r2_validation_script()
    env = dict(os.environ)
    for var in R2_VALIDATION_VARS:
        env.pop(var, None)
    env.update(env_overrides)
    return subprocess.run(
        ["bash", "-s"],
        input=script,
        capture_output=True,
        text=True,
        env=env,
    )


def _combined_output(result: subprocess.CompletedProcess) -> str:
    return (result.stdout or "") + (result.stderr or "")


def test_r2_validation_script_extracts_from_workflow() -> None:
    script = _extract_r2_validation_script()
    assert "R2_BUCKET_NAME" in script
    assert "R2_SECRET_ACCESS_KEY" in script
    assert "PASS: All required R2 secrets are present." in script


def test_r2_validation_all_four_populated_exits_zero() -> None:
    result = _run_r2_validation(dict(TEST_R2_VALUES))
    assert result.returncode == 0, _combined_output(result)
    assert "PASS: All required R2 secrets are present." in _combined_output(result)


def test_r2_validation_missing_bucket_fails() -> None:
    env = {k: v for k, v in TEST_R2_VALUES.items() if k != "R2_BUCKET_NAME"}
    result = _run_r2_validation(env)
    assert result.returncode != 0
    assert "::error::R2_BUCKET_NAME secret is missing or empty." in _combined_output(result)


def test_r2_validation_missing_endpoint_fails() -> None:
    env = {k: v for k, v in TEST_R2_VALUES.items() if k != "R2_ENDPOINT"}
    result = _run_r2_validation(env)
    assert result.returncode != 0
    assert "::error::R2_ENDPOINT secret is missing or empty." in _combined_output(result)


def test_r2_validation_missing_access_key_fails() -> None:
    env = {k: v for k, v in TEST_R2_VALUES.items() if k != "R2_ACCESS_KEY_ID"}
    result = _run_r2_validation(env)
    assert result.returncode != 0
    assert "::error::R2_ACCESS_KEY_ID secret is missing or empty." in _combined_output(result)


def test_r2_validation_missing_secret_key_fails() -> None:
    env = {k: v for k, v in TEST_R2_VALUES.items() if k != "R2_SECRET_ACCESS_KEY"}
    result = _run_r2_validation(env)
    assert result.returncode != 0
    assert "::error::R2_SECRET_ACCESS_KEY secret is missing or empty." in _combined_output(result)


@pytest.mark.parametrize("var_name", R2_VALIDATION_VARS)
def test_r2_validation_empty_value_fails(var_name: str) -> None:
    env = dict(TEST_R2_VALUES)
    env[var_name] = ""
    result = _run_r2_validation(env)
    assert result.returncode != 0
    assert f"::error::{var_name} secret is missing or empty." in _combined_output(result)


def test_r2_validation_does_not_print_secret_values() -> None:
    secret_values = {
        "R2_BUCKET_NAME": "super-secret-bucket-value-abc123",
        "R2_ENDPOINT": "https://super-secret-endpoint-xyz.example.com",
        "R2_ACCESS_KEY_ID": "AKIAIOSFODNN7EXAMPLE",
        "R2_SECRET_ACCESS_KEY": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    }
    result = _run_r2_validation(secret_values)
    assert result.returncode == 0, _combined_output(result)
    output = _combined_output(result)
    for value in secret_values.values():
        assert value not in output, f"Secret value leaked into output: {value}"


def test_r2_validation_failure_occurs_before_ingestion() -> None:
    """The validation script itself exits non-zero before any ingestion step runs."""
    env = {k: v for k, v in TEST_R2_VALUES.items() if k != "R2_BUCKET_NAME"}
    result = _run_r2_validation(env)
    assert result.returncode != 0
    # Ensure the failure is from validation, not ingestion.
    assert "PASS: All required R2 secrets are present." not in _combined_output(result)
