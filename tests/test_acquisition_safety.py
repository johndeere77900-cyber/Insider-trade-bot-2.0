"""
Focused regression tests for historical SEC acquisition safety, retry semantics, and lean storage propagation.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import struct
import zipfile
import pytest

from archive import (
    ArchiveError,
    ArchiveIntegrityError,
    ArchiveMetadata,
    FilesystemSECArchive,
    S3SECArchive,
    get_archive_backend,
)
from data.acquisition_state import (
    AcquisitionStateManager,
    get_current_sec_period,
    get_latest_archived_sec_period,
    get_latest_authoritative_sec_period,
    get_latest_completed_ingestion_period,
)
from main import _verify_archive_integrity, run_historical_acquisition
from storage.repository import count_records, store_bulk_insider_transactions, store_provenance, get_dataset_period_provenance_checksum
from data.sec_dataset_pipeline import NormalizedBulkTransaction


def test_historical_acquisition_requires_explicit_reference_period(tmp_path, monkeypatch):
    """TEST A: Verify historical acquisition raises ValueError if reference_period is None, empty, or malformed."""
    db_file = tmp_path / "req_ref_test.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))

    with pytest.raises(ValueError, match="reference_period is required"):
        run_historical_acquisition(
            "2006-Q1",
            "2006-Q1",
            reference_period=None,
        )

    for invalid_ref in [
        "INVALID", "2026", "2026-Q", "2026-Q0", "2026-Q5", "2026-QX",
        "2026-Q11", "X2026-Q2", "2026-Q2-extra"
    ]:
        with pytest.raises(ValueError, match="Invalid reference_period"):
            run_historical_acquisition(
                "2006-Q1",
                "2006-Q1",
                reference_period=invalid_ref,
            )

    # Verify " 2026-Q2 " normalizes successfully and proceeds past validation
    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("test.txt", "data")
        return target_path

    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    ret_code = run_historical_acquisition("2006-Q1", "2006-Q1", reference_period=" 2026-Q2 ", force=True)
    assert ret_code == 0


def test_invalid_reference_period_fails_before_infrastructure(monkeypatch):
    """Verify malformed reference_period fails BEFORE load_environment or archive backend initialization."""
    called_infra = []

    def fail_env():
        called_infra.append("env")
        raise RuntimeError("load_environment should NOT be called!")

    def fail_archive(*args, **kwargs):
        called_infra.append("archive")
        raise RuntimeError("get_archive_backend should NOT be called!")

    monkeypatch.setattr("config.environment.load_environment", fail_env)
    monkeypatch.setattr("archive.get_archive_backend", fail_archive)

    with pytest.raises(ValueError, match="Invalid reference_period"):
        run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="INVALID-REF")

    assert len(called_infra) == 0

    with pytest.raises(ValueError, match="reference_period is required"):
        AcquisitionStateManager.is_within_operational_retention("2006-Q1", reference_period=None)


def test_partial_database_retention_unaffected_by_neon_stored_periods():
    """TEST B: Partial database in Neon (2006-Q1, 2006-Q2) with reference_period=2026-Q2 strictly evaluates relative to 2026-Q2."""
    ref = "2026-Q2"
    assert AcquisitionStateManager.is_within_operational_retention("2006-Q1", reference_period=ref) is False
    assert AcquisitionStateManager.is_within_operational_retention("2006-Q2", reference_period=ref) is False
    assert AcquisitionStateManager.is_within_operational_retention("2025-Q1", reference_period=ref) is True


def test_fatal_archive_error_propagates_out_of_acquisition(tmp_path, monkeypatch):
    """TEST D: Fatal R2/S3 archive infrastructure error propagates out rather than marking period FAILED."""
    db_file = tmp_path / "fatal_arch_test.db"
    db_url = f"sqlite:///{db_file}"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")

    class FatalS3Archive(FilesystemSECArchive):
        def exists(self, period: str) -> bool:
            raise ArchiveError("403 Access Denied: S3 credentials invalid")

    fatal_backend = FatalS3Archive(base_path=str(tmp_path / "archive"))
    monkeypatch.setattr("archive.get_archive_backend", lambda *a, **k: fatal_backend)

    with pytest.raises(ArchiveError, match="403 Access Denied"):
        run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="2026-Q2")


def test_historical_acquisition_uses_explicit_reference_period(tmp_path, monkeypatch):
    """TEST B: Verify historical acquisition uses normalized explicit reference_period."""
    db_file = tmp_path / "explicit_ref_test.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))

    captured = []

    def fake_retention(period, reference_period=None, retention_years=3, **kwargs):
        captured.append(reference_period)
        return False

    monkeypatch.setattr(
        "data.acquisition_state.AcquisitionStateManager.is_within_operational_retention",
        fake_retention,
    )

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("test.txt", "data")
        return target_path

    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    run_historical_acquisition("2006-Q1", "2006-Q2", reference_period="2026-Q2", force=True)

    assert captured
    assert all(value == "2026-Q2" for value in captured)


def test_explicit_reference_period_prevents_latest_period_lookup(tmp_path, monkeypatch):
    """TEST C: Verify passing explicit reference_period prevents get_latest_available_sec_period lookup."""
    db_file = tmp_path / "no_latest_lookup.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))

    def no_cross_verified_authority(*args, **kwargs):
        raise RuntimeError("no cross-verified authority available")

    # An explicit reference is used as given when no cross-verified authority exists.
    monkeypatch.setattr(
        "data.acquisition_state.get_latest_authoritative_sec_period",
        no_cross_verified_authority,
    )

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("test.txt", "data")
        return target_path

    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    res = run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="2026-Q2", force=True)
    assert res == 0


def test_frozen_retention_reference_called_once(tmp_path, monkeypatch):
    """Test A: Verify retention reference is normalized once before loop and passed to is_within_operational_retention for each period."""
    db_file = tmp_path / "frozen_ref_test.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))

    captured_refs = []

    def mock_retention(period, reference_period=None, retention_years=3, **kwargs):
        captured_refs.append(reference_period)
        return False

    monkeypatch.setattr("data.acquisition_state.AcquisitionStateManager.is_within_operational_retention", mock_retention)

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("test.txt", "data")
        return target_path

    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    # Process 3 periods: 2006-Q1, 2006-Q2, 2006-Q3
    run_historical_acquisition("2006-Q1", "2006-Q3", reference_period="2026-Q2", force=True)

    # Retention check was called for all 3 periods with the frozen reference_period "2026-Q2"
    assert len(captured_refs) == 3
    assert all(r == "2026-Q2" for r in captured_refs)


def test_invalid_orphan_zip_preserved_without_deletion(tmp_path, monkeypatch):
    """An invalid orphan ZIP is preserved, no deletion call is made, and recovery stops."""
    db_url, archive = _env(tmp_path, monkeypatch, "corrupt_orphan_preserved")
    period = "2024-Q1"

    zip_path = archive._zip_path(period)
    corrupt_bytes = b"CORRUPT NON ZIP CONTENT"
    with open(zip_path, "wb") as f:
        f.write(corrupt_bytes)

    assert archive.is_incomplete(period) is True

    delete_calls = []
    monkeypatch.setattr(
        FilesystemSECArchive,
        "delete_incomplete_archive",
        lambda self, p: delete_calls.append(p),
    )

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    with pytest.raises(ArchiveError, match="invalid or unreadable ZIP"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert os.path.exists(zip_path)
    with open(zip_path, "rb") as f:
        assert f.read() == corrupt_bytes
    assert delete_calls == []
    assert downloads == []


def test_storage_error_not_treated_as_incomplete_no_deletion_no_download(tmp_path, monkeypatch):
    """Test C: Storage error during is_incomplete raises fatal ArchiveError without deleting or downloading."""
    db_file = tmp_path / "storage_error_test.db"
    db_url = f"sqlite:///{db_file}"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")

    class ErrorArchive(FilesystemSECArchive):
        def is_incomplete(self, period: str) -> bool:
            raise ArchiveError("500 Internal Error from S3 storage")

    error_archive = ErrorArchive(base_path=str(tmp_path / "archive"))
    monkeypatch.setattr("archive.get_archive_backend", lambda *a, **k: error_archive)

    download_calls = []
    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", lambda *a, **k: download_calls.append(1))

    # Acquisition run propagates fatal ArchiveError
    with pytest.raises(ArchiveError, match="500 Internal Error"):
        run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="2006-Q1")
    assert len(download_calls) == 0  # Storage error must NOT trigger SEC download!


def test_s3_orphan_zip_recovery_zero_sec_downloads(tmp_path, monkeypatch):
    """Test D: S3 orphan ZIP recovery with get_incomplete_zip and 0 SEC downloads."""
    db_file = tmp_path / "s3_orphan_test.db"
    db_url = f"sqlite:///{db_file}"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")

    period = "2006-Q1"

    # Create dummy zip bytes
    z_file = tmp_path / "valid.zip"
    with zipfile.ZipFile(z_file, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000001-06-000001\n")
    z_bytes = z_file.read_bytes()

    store = {}
    store[f"sec-archives/{period}.zip"] = z_bytes

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content
        def read(self) -> bytes:
            return self._content

    class MockS3Client:
        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            store[Key] = Body

        def get_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def get_paginator(self, operation_name: str):
            class MockPaginator:
                def paginate(self, Bucket: str, Prefix: str):
                    class Page:
                        def get(self, name, default=None):
                            if name != "Contents":
                                return default
                            return [{"Key": k} for k in store if k.startswith(Prefix)]

                    yield Page()

            return MockPaginator()

    mock_client = MockS3Client()
    s3_backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=mock_client)
    monkeypatch.setattr("archive.get_archive_backend", lambda *a, **k: s3_backend)

    assert s3_backend.is_incomplete(period) is True

    download_calls = []
    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", lambda *a, **k: download_calls.append(1))
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    res_code = run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="2006-Q1")
    assert res_code == 0

    assert len(download_calls) == 0  # Zero SEC downloads
    assert s3_backend.is_incomplete(period) is False
    assert s3_backend.exists(period) is True


def test_latest_authoritative_period_requires_cross_verified_evidence(tmp_path):
    """Local Neon or R2 evidence alone is never the latest authoritative SEC period."""
    db_file = tmp_path / "latest_period_test.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    # 1. Uninitialized state (no completed DB period, no archived period) -> RuntimeError
    with pytest.raises(RuntimeError, match="No authoritative SEC dataset period is available"):
        get_latest_authoritative_sec_period(db_url, archive)

    # 2. A completed period in the local database is local evidence only.
    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion("2025-Q3", 100, 100, 0, 0, 0, status="COMPLETED")
    assert get_latest_completed_ingestion_period(db_url) == "2025-Q3"
    with pytest.raises(RuntimeError, match="No authoritative SEC dataset period is available"):
        get_latest_authoritative_sec_period(db_url, archive)

    # 3. Verify the same period in the archive: now it is cross-verified.
    zfile = tmp_path / "2025Q3.zip"
    with zipfile.ZipFile(zfile, "w") as zf:
        zf.writestr("test.txt", "content")
    archive.put("2025-Q3", str(zfile))
    assert get_latest_authoritative_sec_period(db_url, archive) == "2025-Q3"

    # 4. A newer archive-only period must not become authoritative.
    newer_zip = tmp_path / "2026Q1.zip"
    with zipfile.ZipFile(newer_zip, "w") as zf:
        zf.writestr("test.txt", "content")
    archive.put("2026-Q1", str(newer_zip))
    assert get_latest_archived_sec_period(archive) == "2026-Q1"
    assert get_latest_authoritative_sec_period(db_url, archive) == "2025-Q3"

    # 5. Verify historical acquisition end_period="2010-Q4" evaluated relative to a 2026-Q1 reference
    assert AcquisitionStateManager.is_within_operational_retention(
        "2010-Q4",
        reference_period="2026-Q1",
        retention_years=3,
    ) is False


def test_incomplete_archive_recovery_zero_sec_downloads(tmp_path, monkeypatch):
    db_file = tmp_path / "incomplete_test.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")

    period = "2006-Q1"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    # Create orphaned ZIP file without manifest (simulating manifest upload failure)
    zip_file = archive._zip_path(period)
    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr(
            "SUBMISSION.tsv",
            "ACCESSION_NUMBER\tISSUER_CIK\tISSUER_NAME\tFILING_DATE\n"
            "0000000001-06-000001\t0000320193\tApple Inc.\t2006-01-15\n",
        )

    assert archive.is_incomplete(period) is True
    assert archive.exists(period) is False

    # Track SEC download calls during acquisition run
    download_calls = []

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        download_calls.append((year, qtr))
        raise RuntimeError("Download should NOT be called because valid incomplete ZIP exists!")

    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download)

    dummy_tx = NormalizedBulkTransaction(
        accession_number="0000000001-06-000001",
        issuer_cik="0000320193",
        issuer_name="Apple Inc.",
        ticker="AAPL",
        reporting_owner_name="Cook Tim",
        reporting_owner_cik="0001214156",
        transaction_date="2006-01-15",
        filing_date="2006-01-16",
        transaction_code="S",
        security_title="Common Stock",
        shares=100.0,
        price_per_share=150.0,
        transaction_type="non_derivative",
        acquired_disposed="D",
        ownership_type="D",
        ownership_nature=None,
        source_url="https://sec.gov",
        is_amendment=False,
        date_of_orig_submission=None,
        raw_payload={"test": "payload"},
        source="SEC",
        record_hash="hash_incomplete_rec",
        form_type="4",
    )

    def mock_parse_success(*args, **kwargs):
        return [{"dummy": "record"}]

    class MockVal:
        is_valid = True

    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", mock_parse_success)
    monkeypatch.setattr("data.sec_dataset_pipeline.normalize_bulk_record", lambda r: dummy_tx)
    monkeypatch.setattr("data.sec_dataset_pipeline.validate_bulk_record", lambda r: MockVal())

    # Execute acquisition: should detect incomplete ZIP, reconcile/write manifest, with ZERO SEC downloads
    res_code = run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="2006-Q1")
    assert res_code == 0

    # CRITICAL ASSERTIONS:
    assert len(download_calls) == 0  # Proves zero SEC downloads performed
    assert archive.is_incomplete(period) is False  # Archive is now complete
    assert archive.exists(period) is True


def test_archive_survives_ingestion_failure_and_retry_reuses_archive(tmp_path, monkeypatch):
    db_file = tmp_path / "acq_test.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")

    # 1. Prepare dummy zip for 2006-Q1
    period = "2006-Q1"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    zip_file = tmp_path / "dummy_2006Q1.zip"
    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr(
            "SUBMISSION.tsv",
            "ACCESSION_NUMBER\tISSUER_CIK\tISSUER_NAME\tFILING_DATE\n"
            "0000000001-06-000001\t0000320193\tApple Inc.\t2006-01-15\n",
        )

    # Put dummy archive directly in archive layer
    meta = archive.put(period, str(zip_file))
    assert archive.exists(period) is True

    # 2. Simulate recoverable parsing failure on first run by raising SECDatasetError in parse_dataset_zip
    from data.sec_dataset_pipeline import SECDatasetError

    def mock_parse_fail(*args, **kwargs):
        raise SECDatasetError("Simulated period dataset parse error")

    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", mock_parse_fail)

    state_mgr = AcquisitionStateManager(db_url)

    # Run historical acquisition (should handle recoverable error and mark FAILED)
    res_code = run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="2006-Q1")
    assert res_code == 1
    assert state_mgr.get_period_status(period) == "FAILED"

    # CRITICAL VERIFICATION: Archive remains intact after ingestion failure
    assert archive.exists(period) is True
    assert archive.checksum(period) == meta.sha256

    # 3. Simulate fixed ingestion on retry
    download_calls = []

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        download_calls.append((year, qtr))
        raise RuntimeError("Download should NOT be called because intact archive exists!")

    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download)

    dummy_tx = NormalizedBulkTransaction(
        accession_number="0000000001-06-000001",
        issuer_cik="0000320193",
        issuer_name="Apple Inc.",
        ticker="AAPL",
        reporting_owner_name="Cook Tim",
        reporting_owner_cik="0001214156",
        transaction_date="2006-01-15",
        filing_date="2006-01-16",
        transaction_code="S",
        security_title="Common Stock",
        shares=100.0,
        price_per_share=150.0,
        transaction_type="non_derivative",
        acquired_disposed="D",
        ownership_type="D",
        ownership_nature=None,
        source_url="https://sec.gov",
        is_amendment=False,
        date_of_orig_submission=None,
        raw_payload={"test": "payload"},
        source="SEC",
        record_hash="hash_acq_retry",
        form_type="4",
    )

    def mock_parse_success(*args, **kwargs):
        return [{"dummy": "record"}]

    def mock_normalize(raw):
        return dummy_tx

    class MockVal:
        is_valid = True

    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", mock_parse_success)
    monkeypatch.setattr("data.sec_dataset_pipeline.normalize_bulk_record", mock_normalize)
    monkeypatch.setattr("data.sec_dataset_pipeline.validate_bulk_record", lambda r: MockVal())

    # Retry acquisition (force=False because period is FAILED)
    retry_code = run_historical_acquisition("2006-Q1", "2006-Q1", reference_period="2006-Q1")
    assert retry_code == 0
    assert len(download_calls) == 0  # Proves intact archive was reused without re-downloading
    assert state_mgr.get_period_status(period) == "COMPLETED"


def test_sec_store_raw_payload_false_lean_storage_propagation(tmp_path):
    db_file = tmp_path / "lean_test.db"
    db_url = f"sqlite:///{db_file}"

    tx = NormalizedBulkTransaction(
        accession_number="0000000002-06-000002",
        issuer_cik="0000320193",
        issuer_name="Apple Inc.",
        ticker="AAPL",
        reporting_owner_name="Cook Tim",
        reporting_owner_cik="0001214156",
        transaction_date="2006-01-15",
        filing_date="2006-01-16",
        transaction_code="S",
        security_title="Common Stock",
        shares=100.0,
        price_per_share=150.0,
        transaction_type="non_derivative",
        acquired_disposed="D",
        ownership_type="D",
        ownership_nature=None,
        source_url="https://sec.gov",
        is_amendment=False,
        date_of_orig_submission=None,
        raw_payload={"sample": "data"},
        source="SEC",
        record_hash="hash_lean_prop",
        form_type="4",
    )

    # Store with store_raw_payload=False
    ins, dup = store_bulk_insider_transactions(db_url, [tx], store_raw_payload=False)
    assert ins == 1

    from database.connection import connect
    with connect(db_url) as conn:
        cursor = conn.execute("SELECT raw_payload, record_hash FROM insider_transactions WHERE record_hash = 'hash_lean_prop'")
        row = cursor.fetchone()
        assert row is not None
        assert row["raw_payload"] is None  # Lean storage requirement: raw_payload NULL
        assert row["record_hash"] == "hash_lean_prop"


def test_operational_retention_calculation_and_selective_neon_insertion(tmp_path, monkeypatch):
    # Test Retention Calculation helper across boundaries relative to reference period "2026-Q2"
    ref = "2026-Q2"
    # Same quarter: diff = 0 -> inside
    assert AcquisitionStateManager.is_within_operational_retention("2026-Q2", ref, retention_years=3) is True
    # Exactly inside boundary: 11 quarters back (2023-Q3 to 2026-Q2 = 11 quarters)
    assert AcquisitionStateManager.is_within_operational_retention("2023-Q3", ref, retention_years=3) is True
    # Exactly outside boundary: 12 quarters back (2023-Q2 to 2026-Q2 = 12 quarters)
    assert AcquisitionStateManager.is_within_operational_retention("2023-Q2", ref, retention_years=3) is False
    # Far outside boundary
    assert AcquisitionStateManager.is_within_operational_retention("2006-Q1", ref, retention_years=3) is False

    # Explicit reference period override test
    ref_override = "2020-Q4"
    assert AcquisitionStateManager.is_within_operational_retention("2020-Q4", ref_override, retention_years=3) is True
    assert AcquisitionStateManager.is_within_operational_retention("2018-Q1", ref_override, retention_years=3) is True # diff 11 quarters
    assert AcquisitionStateManager.is_within_operational_retention("2017-Q4", ref_override, retention_years=3) is False # diff 12 quarters

    db_file = tmp_path / "retention_test.db"
    db_url = f"sqlite:///{db_file}"
    archive_dir = tmp_path / "archive"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")
    monkeypatch.setenv("SEC_OPERATIONAL_RETENTION_YEARS", "3")

    archive = FilesystemSECArchive(base_path=str(archive_dir))

    # Create dummy zip files for an old period (2006-Q1) and recent period (2026-Q2)
    for p in ["2006-Q1", "2026-Q2"]:
        zfile = tmp_path / f"dummy_{p}.zip"
        with zipfile.ZipFile(zfile, "w") as zf:
            zf.writestr("SUBMISSION.tsv", f"ACCESSION_NUMBER\n0000000001-{p}\n")
        archive.put(p, str(zfile))

    dummy_tx_2006 = NormalizedBulkTransaction(
        accession_number="0000000001-2006",
        issuer_cik="0000320193",
        issuer_name="Apple Inc.",
        ticker="AAPL",
        reporting_owner_name="Cook Tim",
        reporting_owner_cik="0001214156",
        transaction_date="2006-01-15",
        filing_date="2006-01-16",
        transaction_code="S",
        security_title="Common Stock",
        shares=100.0,
        price_per_share=150.0,
        transaction_type="non_derivative",
        acquired_disposed="D",
        ownership_type="D",
        ownership_nature=None,
        source_url="https://sec.gov",
        is_amendment=False,
        date_of_orig_submission=None,
        raw_payload={"dummy": "2006"},
        source="SEC",
        record_hash="hash_2006",
        form_type="4",
    )

    def mock_parse(zip_path, source_url):
        return [{"raw": "data"}]

    def mock_norm(raw):
        return dummy_tx_2006

    class MockVal:
        is_valid = True

    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", mock_parse)
    monkeypatch.setattr("data.sec_dataset_pipeline.normalize_bulk_record", mock_norm)
    monkeypatch.setattr("data.sec_dataset_pipeline.validate_bulk_record", lambda r: MockVal())

    # Run historical acquisition range from 2006-Q1 to 2026-Q2 with explicit reference_period="2026-Q2"
    res_code = run_historical_acquisition("2006-Q1", "2026-Q2", reference_period="2026-Q2")
    assert res_code == 0

    state_mgr = AcquisitionStateManager(db_url)
    assert state_mgr.get_period_status("2006-Q1") == "COMPLETED"
    assert state_mgr.get_period_status("2026-Q2") == "COMPLETED"

    # Verify R2 archive exists for both
    assert archive.exists("2006-Q1") is True
    assert archive.exists("2026-Q2") is True

    # Verify Neon (SQLite test DB) received records ONLY for 2026-Q2 (within 3yr window relative to 2026-Q2)
    # and 2006-Q1 records were skipped in Neon
    from database.connection import connect
    with connect(db_url) as conn:
        cursor = conn.execute("SELECT count(*) FROM insider_transactions")
        tx_count = cursor.fetchone()[0]
        # 2006-Q1 skipped insertion, 2026-Q2 inserted 1 row
        assert tx_count == 1


def _dummy_transaction(record_hash: str = "hash_archive_regression") -> NormalizedBulkTransaction:
    return NormalizedBulkTransaction(
        accession_number="0000000009-24-000001",
        issuer_cik="0000320193",
        issuer_name="Apple Inc.",
        ticker="AAPL",
        reporting_owner_name="Cook Tim",
        reporting_owner_cik="0001214156",
        transaction_date="2024-02-15",
        filing_date="2024-02-16",
        transaction_code="S",
        security_title="Common Stock",
        shares=100.0,
        price_per_share=150.0,
        transaction_type="non_derivative",
        acquired_disposed="D",
        ownership_type="D",
        ownership_nature=None,
        source_url="https://sec.gov",
        is_amendment=False,
        date_of_orig_submission=None,
        raw_payload={"test": "payload"},
        source="SEC",
        record_hash=record_hash,
        form_type="4",
    )


def _env(tmp_path, monkeypatch, name: str):
    db_url = f"sqlite:///{tmp_path / name}.db"
    archive_dir = tmp_path / f"{name}_archive"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))
    monkeypatch.setenv("SEC_STORE_RAW_PAYLOAD", "false")
    return db_url, FilesystemSECArchive(base_path=str(archive_dir))


# One deterministic ZIP fixture for both ZIP creation paths in these tests: the
# mocked SEC download and the expected ZIP. Python's default ZipInfo timestamp is
# the current local time, so two ZIPs with the same content could have different
# bytes and different SHA-256 values. A fixed timestamp and fixed entry metadata
# make the bytes identical on every machine and every run.
DETERMINISTIC_ZIP_ENTRY_NAME = "SUBMISSION.tsv"
DETERMINISTIC_ZIP_ENTRY_CONTENT = "ACCESSION_NUMBER\n0000000009-24-000001\n"
DETERMINISTIC_ZIP_SHA256 = (
    "8ab90b8bcfbf52b60919cc702fee97a00e00fc03f7334443f3b8c549cb126651"
)


def _build_deterministic_zip(
    content: str = DETERMINISTIC_ZIP_ENTRY_CONTENT,
    entry_name: str = DETERMINISTIC_ZIP_ENTRY_NAME,
) -> bytes:
    """Return a ZIP with fixed bytes: fixed timestamp, ZIP_STORED, fixed metadata."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_STORED) as zf:
        info = zipfile.ZipInfo(entry_name, date_time=(2024, 1, 1, 0, 0, 0))
        info.compress_type = zipfile.ZIP_STORED
        info.create_system = 3
        info.external_attr = 0
        zf.writestr(info, content)
    return buffer.getvalue()


def _write_deterministic_zip(path) -> bytes:
    """Write the deterministic ZIP to path and return its bytes."""
    data = _build_deterministic_zip()
    with open(path, "wb") as f:
        f.write(data)
    return data


def test_deterministic_zip_fixture_is_reproducible():
    """The shared fixture must be byte-identical, so checksum tests are stable."""
    first = _build_deterministic_zip()
    second = _build_deterministic_zip()
    assert first == second
    assert hashlib.sha256(first).hexdigest() == DETERMINISTIC_ZIP_SHA256

    info = zipfile.ZipFile(io.BytesIO(first)).infolist()[0]
    assert info.filename == DETERMINISTIC_ZIP_ENTRY_NAME
    assert info.date_time == (2024, 1, 1, 0, 0, 0)
    assert info.compress_type == zipfile.ZIP_STORED
    assert info.create_system == 3
    # external_attr is set to 0 before writestr. ZipFile.writestr then applies
    # one fixed POSIX mode (0o600 << 16) instead, which is still deterministic.
    assert info.external_attr == 0o600 << 16


def _install_download(monkeypatch, calls):
    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        calls.append((year, qtr))
        _write_deterministic_zip(target_path)
        return target_path

    monkeypatch.setattr("data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download)


def test_completed_neon_period_with_missing_r2_archive_reacquires_without_reinsert(tmp_path, monkeypatch):
    """Neon says COMPLETED but R2 has no archive: reacquire+verify the archive, insert nothing."""
    db_url, archive = _env(tmp_path, monkeypatch, "missing_r2")
    period = "2024-Q1"

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    expected_zip = tmp_path / "missing_r2_expected.zip"
    expected_hash = hashlib.sha256(_write_deterministic_zip(expected_zip)).hexdigest()
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=period,
        source="SEC",
        source_reference="url",
        checksum=expected_hash,
        validation_status="validated",
    )

    downloads = []
    _install_download(monkeypatch, downloads)

    def fail_parse(*args, **kwargs):
        raise AssertionError("parse must not run when only the archive is missing")

    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", fail_parse)

    assert run_historical_acquisition(period, period, reference_period="2026-Q2") == 0

    assert len(downloads) == 1
    assert archive.exists(period) is True
    assert archive.checksum(period) == hashlib.sha256(archive.get(period)).hexdigest()
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 0


def test_completed_neon_period_with_valid_r2_archive_skips(tmp_path, monkeypatch):
    """Complete archive plus matching provenance checksum: skip with no mutation."""
    db_url, archive = _env(tmp_path, monkeypatch, "valid_r2")
    period = "2024-Q1"

    zip_file = tmp_path / "valid_r2.zip"
    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
    archive.put(period, str(zip_file))
    meta = archive.metadata(period)
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=period,
        source="SEC",
        source_reference="url",
        checksum=meta.sha256,
        validation_status="validated",
    )

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    put_calls = []
    original_put = FilesystemSECArchive.put

    def spy_put(self, period, content, metadata=None, **kwargs):
        put_calls.append(period)
        return original_put(self, period, content, metadata, **kwargs)

    monkeypatch.setattr(FilesystemSECArchive, "put", spy_put)

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.parse_dataset_zip",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("parse must not run on skip")),
    )

    assert run_historical_acquisition(period, period, reference_period="2026-Q2") == 0

    assert len(downloads) == 0
    assert put_calls == []
    assert archive.checksum(period) == meta.sha256
    assert get_dataset_period_provenance_checksum(db_url, period) == meta.sha256
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 0


def _seed_completed_period_with_archive(tmp_path, monkeypatch, name, checksum):
    """Create a complete verified archive for a COMPLETED period and optional provenance."""
    db_url, archive = _env(tmp_path, monkeypatch, name)
    period = "2024-Q1"

    zip_file = tmp_path / f"{name}.zip"
    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
    archive.put(period, str(zip_file))
    meta = archive.metadata(period)

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    if checksum is not None:
        store_provenance(
            db_url,
            record_type="dataset_period",
            record_id=period,
            source="SEC",
            source_reference="url",
            checksum=checksum,
            validation_status="validated",
        )

    store_bulk_insider_transactions(
        db_url,
        [_dummy_transaction(f"{name}_existing")],
        store_raw_payload=False,
    )
    return db_url, archive, period, meta


def test_completed_period_archive_mismatching_provenance_fails_closed(tmp_path, monkeypatch):
    """A complete archive that does not match Neon provenance must not be skipped."""
    db_url, archive, period, meta = _seed_completed_period_with_archive(
        tmp_path, monkeypatch, "skip_mismatch", "f" * 64
    )
    other_checksum = "f" * 64
    assert other_checksum != meta.sha256

    from database.connection import connect

    with connect(db_url) as conn:
        rows_before = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    archive_bytes_before = archive.get(period)
    manifest_before = archive.metadata(period)

    put_calls = []
    original_put = FilesystemSECArchive.put

    def spy_put(self, period, content, metadata=None, **kwargs):
        put_calls.append(period)
        return original_put(self, period, content, metadata, **kwargs)

    monkeypatch.setattr(FilesystemSECArchive, "put", spy_put)

    downloads = []
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file",
        lambda *a, **k: downloads.append(1) or (_ for _ in ()).throw(AssertionError("download must not run")),
    )
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.parse_dataset_zip",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("parse must not run")),
    )

    from main import ProvenanceChecksumMismatchError

    with pytest.raises(ProvenanceChecksumMismatchError, match="checksum mismatch"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert len(downloads) == 0
    assert put_calls == []
    assert archive.get(period) == archive_bytes_before
    assert archive.metadata(period) == manifest_before
    assert get_dataset_period_provenance_checksum(db_url, period) == other_checksum
    assert AcquisitionStateManager(db_url).get_period_status(period) == "COMPLETED"
    with connect(db_url) as conn:
        rows_after = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    assert rows_after == rows_before


def test_completed_period_archive_missing_provenance_fails_closed(tmp_path, monkeypatch):
    """A complete archive with no original Neon checksum must not be skipped."""
    db_url, archive, period, meta = _seed_completed_period_with_archive(
        tmp_path, monkeypatch, "skip_missing", None
    )

    from database.connection import connect

    with connect(db_url) as conn:
        rows_before = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    archive_bytes_before = archive.get(period)
    manifest_before = archive.metadata(period)

    put_calls = []
    original_put = FilesystemSECArchive.put

    def spy_put(self, period, content, metadata=None, **kwargs):
        put_calls.append(period)
        return original_put(self, period, content, metadata, **kwargs)

    monkeypatch.setattr(FilesystemSECArchive, "put", spy_put)

    downloads = []
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file",
        lambda *a, **k: downloads.append(1) or (_ for _ in ()).throw(AssertionError("download must not run")),
    )

    from main import ProvenanceChecksumMissingError

    with pytest.raises(ProvenanceChecksumMissingError, match="manual reconciliation"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert len(downloads) == 0
    assert put_calls == []
    assert archive.get(period) == archive_bytes_before
    assert archive.metadata(period) == manifest_before
    assert get_dataset_period_provenance_checksum(db_url, period) is None
    assert AcquisitionStateManager(db_url).get_period_status(period) == "COMPLETED"
    with connect(db_url) as conn:
        rows_after = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    assert rows_after == rows_before


def test_completed_neon_period_with_zip_but_missing_manifest_recovers(tmp_path, monkeypatch):
    """ZIP exists but manifest is missing: recover the manifest from the ZIP, insert nothing."""
    db_url, archive = _env(tmp_path, monkeypatch, "zip_only")
    period = "2024-Q1"

    with open(archive._zip_path(period), "wb") as f:
        f.write(b"")  # placeholder, replaced below
    with zipfile.ZipFile(archive._zip_path(period), "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")

    assert archive.is_incomplete(period) is True

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    with open(archive._zip_path(period), "rb") as f:
        original_hash = hashlib.sha256(f.read()).hexdigest()
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=period,
        source="SEC",
        source_reference="url",
        checksum=original_hash,
        validation_status="validated",
    )

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.parse_dataset_zip",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("parse must not run on archive-only recovery")),
    )

    assert run_historical_acquisition(period, period, reference_period="2026-Q2") == 0

    assert len(downloads) == 0
    assert archive.is_incomplete(period) is False
    assert archive.exists(period) is True
    assert archive.checksum(period) == hashlib.sha256(archive.get(period)).hexdigest()
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 0


def test_completed_neon_period_with_manifest_but_missing_zip_not_marked_archived(tmp_path, monkeypatch):
    """A valid manifest with a mismatched SHA blocks ZIP restoration and is preserved."""
    db_url, archive = _env(tmp_path, monkeypatch, "manifest_only")
    period = "2024-Q1"

    manifest = {
        "period": period,
        "source": "SEC",
        "source_url": "",
        "sha256": "0" * 64,
        "retrieved_at": "2024-01-01T00:00:00+00:00",
        "archive_path": f"{period}.zip",
        "validation_status": "validated",
        "file_size_bytes": 123,
    }
    with open(archive._manifest_path(period), "w", encoding="utf-8") as f:
        json.dump(manifest, f)

    assert archive.is_incomplete(period) is True

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    expected_zip = tmp_path / "manifest_only_expected.zip"
    expected_hash = hashlib.sha256(_write_deterministic_zip(expected_zip)).hexdigest()
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=period,
        source="SEC",
        source_reference="url",
        checksum=expected_hash,
        validation_status="validated",
    )

    downloads = []
    _install_download(monkeypatch, downloads)

    with pytest.raises(ArchiveError, match="does not match the incoming ZIP"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert archive.exists(period) is False
    with open(archive._manifest_path(period), "r", encoding="utf-8") as f:
        assert json.load(f) == manifest
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 0


def test_archive_checksum_mismatch_raises_without_deleting(tmp_path, monkeypatch):
    """A manifest checksum that does not match the ZIP bytes is a fatal, non-destructive error."""
    db_url, archive = _env(tmp_path, monkeypatch, "checksum_mismatch")
    period = "2024-Q1"

    zip_file = tmp_path / "checksum.zip"
    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
    archive.put(period, str(zip_file))

    with open(archive._manifest_path(period), "r", encoding="utf-8") as f:
        manifest = json.load(f)
    manifest["sha256"] = "0" * 64
    with open(archive._manifest_path(period), "w", encoding="utf-8") as f:
        json.dump(manifest, f)

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    downloads = []
    _install_download(monkeypatch, downloads)

    with pytest.raises(ArchiveError, match="checksum mismatch"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert len(downloads) == 0
    assert os.path.exists(archive._zip_path(period)) is True
    assert os.path.exists(archive._manifest_path(period)) is True
    with open(archive._manifest_path(period), "r", encoding="utf-8") as f:
        assert json.load(f)["sha256"] == "0" * 64


def test_r2_authentication_failure_during_archive_verification_propagates(tmp_path, monkeypatch):
    """An R2 storage/auth failure during archive verification propagates and does not insert."""
    db_url = f"sqlite:///{tmp_path / 'auth_failure'}.db"
    period = "2024-Q1"

    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")

    class AuthFailureArchive(FilesystemSECArchive):
        def exists(self, period: str) -> bool:
            raise ArchiveError("403 AccessDenied: R2 credentials rejected")

    backend = AuthFailureArchive(base_path=str(tmp_path / "auth_archive"))
    monkeypatch.setattr("archive.get_archive_backend", lambda *a, **k: backend)

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    downloads = []
    _install_download(monkeypatch, downloads)

    with pytest.raises(ArchiveError, match="403 AccessDenied"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert len(downloads) == 0
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 0


def test_repeated_execution_does_not_duplicate_records(tmp_path, monkeypatch):
    """Two runs: the first ingests and marks COMPLETED, the second skips without duplicates."""
    db_url, archive = _env(tmp_path, monkeypatch, "repeat")
    period = "2024-Q1"

    downloads = []
    _install_download(monkeypatch, downloads)

    dummy_tx = _dummy_transaction()

    class MockVal:
        is_valid = True

    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [{"raw": "data"}])
    monkeypatch.setattr("data.sec_dataset_pipeline.normalize_bulk_record", lambda r: dummy_tx)
    monkeypatch.setattr("data.sec_dataset_pipeline.validate_bulk_record", lambda r: MockVal())

    assert run_historical_acquisition(period, period, reference_period="2026-Q2") == 0
    state_mgr = AcquisitionStateManager(db_url)
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 1

    # Second run must skip: archive is verified, no download, no duplicate insert.
    assert run_historical_acquisition(period, period, reference_period="2026-Q2") == 0
    assert len(downloads) == 1
    assert count_records(db_url, "insider_transactions") == 1
    assert archive.checksum(period) == hashlib.sha256(archive.get(period)).hexdigest()


def _make_valid_zip(path) -> None:
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000009-24-000001\n")


def _archive_metadata(period: str, size: int) -> ArchiveMetadata:
    return ArchiveMetadata(
        period=period,
        source="SEC",
        source_url=f"https://www.sec.gov/files/dera/data/form-345/{period}.zip",
        validation_status="validated",
        file_size_bytes=size,
    )


def _put_archive_bytes(archive, tmp_path, period: str, payload: bytes) -> None:
    src = tmp_path / f"{period}_payload.zip"
    src.write_bytes(payload)
    archive.put(period, str(src), metadata=_archive_metadata(period, len(payload)))


def _rewrite_manifest(archive, period: str, mutate) -> None:
    with open(archive._manifest_path(period), "r", encoding="utf-8") as f:
        manifest = json.load(f)
    mutate(manifest)
    with open(archive._manifest_path(period), "w", encoding="utf-8") as f:
        json.dump(manifest, f)


def test_verify_archive_integrity_rejects_non_zip_with_matching_checksum(tmp_path):
    """Non-ZIP bytes with a matching manifest SHA-256 must fail verification."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    payload = b"THIS IS NOT A ZIP ARCHIVE"
    _put_archive_bytes(archive, tmp_path, period, payload)

    assert archive.checksum(period) == hashlib.sha256(payload).hexdigest()

    with pytest.raises(ArchiveError, match="not a structurally valid ZIP"):
        _verify_archive_integrity(archive, period)


def test_verify_archive_integrity_accepts_valid_zip_with_matching_manifest(tmp_path):
    """A structurally valid ZIP with matching metadata passes verification."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    archive.put(period, str(zip_file), metadata=_archive_metadata(period, zip_file.stat().st_size))

    meta = _verify_archive_integrity(archive, period)
    assert meta is not None
    assert meta.period == period
    assert meta.sha256 == hashlib.sha256(zip_file.read_bytes()).hexdigest()


def test_verify_archive_integrity_rejects_wrong_period_identity(tmp_path):
    """A manifest whose period does not match the requested period fails verification."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    archive.put(period, str(zip_file), metadata=_archive_metadata(period, zip_file.stat().st_size))
    _rewrite_manifest(archive, period, lambda m: m.__setitem__("period", "2024-Q2"))

    with pytest.raises(ArchiveError, match="period mismatch"):
        _verify_archive_integrity(archive, period)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m.pop("period"),
        lambda m: m.pop("sha256"),
        lambda m: m.__setitem__("sha256", "not-a-sha256"),
        lambda m: m.pop("source"),
        lambda m: m.pop("validation_status"),
        lambda m: m.__setitem__("validation_status", "unvalidated"),
        lambda m: m.pop("retrieved_at"),
        lambda m: m.pop("archive_path"),
        lambda m: m.pop("file_size_bytes"),
        lambda m: m.__setitem__("file_size_bytes", 1),
    ],
)
def test_verify_archive_integrity_rejects_missing_or_invalid_metadata(tmp_path, mutate):
    """Missing or malformed required manifest metadata fails verification."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    archive.put(period, str(zip_file), metadata=_archive_metadata(period, zip_file.stat().st_size))
    _rewrite_manifest(archive, period, mutate)

    with pytest.raises(ArchiveError):
        _verify_archive_integrity(archive, period)


def test_verify_archive_integrity_rejects_malformed_manifest_json(tmp_path):
    """A manifest that is not valid JSON fails closed with ArchiveError."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    archive.put(period, str(zip_file), metadata=_archive_metadata(period, zip_file.stat().st_size))

    with open(archive._manifest_path(period), "w", encoding="utf-8") as f:
        f.write("{not valid json")

    with pytest.raises(ArchiveError, match="Malformed archive manifest"):
        _verify_archive_integrity(archive, period)


def test_completed_neon_period_not_skipped_when_archive_verification_fails(tmp_path, monkeypatch):
    """A Neon COMPLETED period is not skipped when archive verification fails."""
    db_url, archive = _env(tmp_path, monkeypatch, "invalid_zip")
    period = "2024-Q1"

    payload = b"NOT A ZIP BUT MANIFEST CHECKSUM MATCHES"
    _put_archive_bytes(archive, tmp_path, period, payload)

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.parse_dataset_zip",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("parse must not run when verification fails")),
    )

    with pytest.raises(ArchiveError, match="not a structurally valid ZIP"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert len(downloads) == 0
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 0


def _read_manifest_bytes(archive, period: str) -> bytes:
    with open(archive._manifest_path(period), "rb") as f:
        return f.read()


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m.pop("source"),
        lambda m: m.__setitem__("source", "OTHER"),
        lambda m: m.pop("validation_status"),
        lambda m: m.__setitem__("validation_status", "unvalidated"),
        lambda m: m.pop("retrieved_at"),
        lambda m: m.__setitem__("retrieved_at", "not-a-timestamp"),
        lambda m: m.pop("archive_path"),
        lambda m: m.pop("file_size_bytes"),
        lambda m: m.__setitem__("file_size_bytes", 1),
        lambda m: m.__setitem__("file_size_bytes", "123"),
        lambda m: m.pop("sha256"),
        lambda m: m.__setitem__("sha256", "not-a-sha256"),
        lambda m: m.__setitem__("period", "2024-Q2"),
    ],
)
def test_manifest_only_recovery_rejects_invalid_manifest_before_upload(tmp_path, mutate):
    """A manifest with missing or invalid metadata blocks ZIP restoration and is unchanged."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    archive.put(period, str(zip_file))

    zip_path = archive._zip_path(period)
    os.remove(zip_path)

    _rewrite_manifest(archive, period, mutate)
    rejected_manifest = _read_manifest_bytes(archive, period)

    with pytest.raises(ArchiveIntegrityError):
        archive.put(period, str(zip_file))

    assert os.path.exists(zip_path) is False
    assert _read_manifest_bytes(archive, period) == rejected_manifest


@pytest.mark.parametrize("payload", [b"{not valid json", b"[]", b""])
def test_manifest_only_recovery_rejects_unreadable_manifest(tmp_path, payload):
    """A manifest that is not a valid JSON object blocks ZIP restoration and is unchanged."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    archive.put(period, str(zip_file))

    zip_path = archive._zip_path(period)
    os.remove(zip_path)

    with open(archive._manifest_path(period), "wb") as f:
        f.write(payload)

    with pytest.raises(ArchiveIntegrityError):
        archive.put(period, str(zip_file))

    assert os.path.exists(zip_path) is False
    assert _read_manifest_bytes(archive, period) == payload


def test_manifest_only_recovery_restores_zip_with_valid_manifest(tmp_path):
    """A fully valid matching manifest permits safe restoration of only the missing ZIP."""
    archive = FilesystemSECArchive(base_path=str(tmp_path / "archive"))
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    archive.put(period, str(zip_file))

    zip_path = archive._zip_path(period)
    manifest_before = _read_manifest_bytes(archive, period)
    os.remove(zip_path)

    restored = archive.put(period, str(zip_file))

    assert os.path.exists(zip_path) is True
    assert restored.period == period
    assert _read_manifest_bytes(archive, period) == manifest_before
    assert archive.checksum(period) == hashlib.sha256(zip_file.read_bytes()).hexdigest()


class _MockBody:
    def __init__(self, content: bytes):
        self._content = content

    def read(self) -> bytes:
        return self._content


class _MockS3Client:
    def __init__(self, store):
        self.store = store

    def head_object(self, Bucket: str, Key: str):
        if Key not in self.store:
            raise Exception("NotFound 404")
        return {}

    def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
        if kwargs.get("IfNoneMatch") == "*" and Key in self.store:
            raise Exception("PreconditionFailed 412")
        self.store[Key] = Body
        return {}

    def get_object(self, Bucket: str, Key: str):
        if Key not in self.store:
            raise Exception("NotFound 404")
        return {"Body": _MockBody(self.store[Key])}


def _s3_backend_with_store(store):
    return S3SECArchive(
        bucket="test-bucket",
        prefix="sec-archives",
        s3_client=_MockS3Client(store),
    )


def test_s3_manifest_only_recovery_rejects_invalid_manifest(tmp_path):
    """S3 manifest-only recovery fails closed on invalid metadata and never uploads."""
    store = {}
    backend = _s3_backend_with_store(store)
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    backend.put(period, str(zip_file))

    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"
    del store[zip_key]

    manifest = json.loads(store[manifest_key])
    manifest.pop("validation_status")
    rejected = json.dumps(manifest).encode("utf-8")
    store[manifest_key] = rejected

    with pytest.raises(ArchiveIntegrityError):
        backend.put(period, str(zip_file))

    assert zip_key not in store
    assert store[manifest_key] == rejected


def test_s3_manifest_only_recovery_restores_zip_with_valid_manifest(tmp_path):
    """S3 manifest-only recovery restores the ZIP and never rewrites the manifest."""
    store = {}
    backend = _s3_backend_with_store(store)
    period = "2024-Q1"
    zip_file = tmp_path / "valid.zip"
    _make_valid_zip(zip_file)
    backend.put(period, str(zip_file))

    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"
    manifest_before = store[manifest_key]
    del store[zip_key]

    restored = backend.put(period, str(zip_file))

    assert zip_key in store
    assert restored.period == period
    assert store[manifest_key] == manifest_before



def _corrupt_crc_zip_bytes() -> bytes:
    """Return a ZIP with a valid central directory but one corrupted entry CRC."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000009-24-000001\n")
    data = bytearray(buf.getvalue())
    offset = data.find(b"ACCESSION_NUMBER")
    assert offset > 0
    data[offset] ^= 0xFF
    return bytes(data)


def test_corrupt_crc_zip_is_structurally_recognizable():
    """is_zipfile() accepts the fixture, and testzip() detects the bad CRC."""
    payload = _corrupt_crc_zip_bytes()
    assert zipfile.is_zipfile(io.BytesIO(payload)) is True
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        assert zf.testzip() == "SUBMISSION.tsv"


def test_corrupt_crc_orphan_zip_not_promoted_filesystem(tmp_path, monkeypatch):
    """A CRC-corrupt orphan ZIP is preserved, not promoted, not deleted, not re-downloaded."""
    db_url, archive = _env(tmp_path, monkeypatch, "crc_orphan_fs")
    period = "2024-Q1"

    payload = _corrupt_crc_zip_bytes()
    zip_path = archive._zip_path(period)
    with open(zip_path, "wb") as f:
        f.write(payload)

    assert archive.is_incomplete(period) is True

    delete_calls = []
    monkeypatch.setattr(
        FilesystemSECArchive,
        "delete_incomplete_archive",
        lambda self, p: delete_calls.append(p),
    )

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    with pytest.raises(ArchiveError, match="invalid or unreadable ZIP"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    with open(zip_path, "rb") as f:
        assert f.read() == payload
    assert os.path.exists(archive._manifest_path(period)) is False
    assert archive.exists(period) is False
    assert delete_calls == []
    assert downloads == []


def test_corrupt_crc_orphan_zip_not_promoted_s3(tmp_path, monkeypatch):
    """S3/R2: a CRC-corrupt orphan ZIP is preserved, no manifest, no delete, no download."""
    db_url = f"sqlite:///{tmp_path / 'crc_orphan_s3'}.db"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")

    period = "2006-Q1"
    payload = _corrupt_crc_zip_bytes()
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"
    store = {zip_key: payload}
    deletes = []

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class MockS3Client:
        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def get_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            store[Key] = Body

        def delete_object(self, Bucket: str, Key: str):
            deletes.append(Key)
            store.pop(Key, None)

        def get_paginator(self, operation_name: str):
            class MockPaginator:
                def paginate(self, Bucket: str, Prefix: str):
                    class Page:
                        def get(self, name, default=None):
                            if name != "Contents":
                                return default
                            return [{"Key": k} for k in store if k.startswith(Prefix)]

                    yield Page()

            return MockPaginator()

    s3_backend = S3SECArchive(
        bucket="test-bucket", prefix="sec-archives", s3_client=MockS3Client()
    )
    monkeypatch.setattr("archive.get_archive_backend", lambda *a, **k: s3_backend)

    assert s3_backend.is_incomplete(period) is True

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    with pytest.raises(ArchiveError, match="invalid or unreadable ZIP"):
        run_historical_acquisition(period, period, reference_period="2006-Q1")

    assert store[zip_key] == payload
    assert manifest_key not in store
    assert deletes == []
    assert downloads == []
    assert s3_backend.exists(period) is False


def _unsupported_compression_zip_bytes() -> bytes:
    """Return a structurally recognizable ZIP with an unsupported compression method."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000009-24-000001\n")
    data = bytearray(buf.getvalue())
    pos = data.find(b"PK\x03\x04")
    assert pos >= 0
    cd = data.find(b"PK\x01\x02")
    assert cd >= 0
    struct.pack_into("<H", data, pos + 8, 99)
    struct.pack_into("<H", data, cd + 10, 99)
    payload = bytes(data)
    assert zipfile.is_zipfile(io.BytesIO(payload)) is True
    return payload


def test_unsupported_compression_zip_is_structurally_recognizable_acq():
    payload = _unsupported_compression_zip_bytes()
    assert zipfile.is_zipfile(io.BytesIO(payload)) is True
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        assert zf.namelist() == ["SUBMISSION.tsv"]
    with pytest.raises(NotImplementedError):
        with zipfile.ZipFile(io.BytesIO(payload)) as zf:
            zf.testzip()


def test_unsupported_compression_orphan_zip_not_promoted_filesystem(tmp_path, monkeypatch):
    db_url, archive = _env(tmp_path, monkeypatch, "uc_orphan_fs")
    period = "2024-Q1"

    payload = _unsupported_compression_zip_bytes()
    zip_path = archive._zip_path(period)
    with open(zip_path, "wb") as f:
        f.write(payload)

    assert archive.is_incomplete(period) is True

    delete_calls = []
    monkeypatch.setattr(
        FilesystemSECArchive,
        "delete_incomplete_archive",
        lambda self, p: delete_calls.append(p),
    )

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    with pytest.raises(ArchiveError, match="invalid or unreadable ZIP"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    with open(zip_path, "rb") as f:
        assert f.read() == payload
    assert os.path.exists(archive._manifest_path(period)) is False
    assert archive.exists(period) is False
    assert delete_calls == []
    assert downloads == []


def test_unsupported_compression_orphan_zip_not_promoted_s3(tmp_path, monkeypatch):
    db_url = f"sqlite:///{tmp_path / 'uc_orphan_s3'}.db"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")

    period = "2006-Q1"
    payload = _unsupported_compression_zip_bytes()
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"
    store = {zip_key: payload}
    deletes = []

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class MockS3Client:
        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def get_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            store[Key] = Body

        def delete_object(self, Bucket: str, Key: str):
            deletes.append(Key)
            store.pop(Key, None)

        def get_paginator(self, operation_name: str):
            class MockPaginator:
                def paginate(self, Bucket: str, Prefix: str):
                    class Page:
                        def get(self, name, default=None):
                            if name != "Contents":
                                return default
                            return [{"Key": k} for k in store if k.startswith(Prefix)]

                    yield Page()

            return MockPaginator()

    s3_backend = S3SECArchive(
        bucket="test-bucket", prefix="sec-archives", s3_client=MockS3Client()
    )
    monkeypatch.setattr("archive.get_archive_backend", lambda *a, **k: s3_backend)

    assert s3_backend.is_incomplete(period) is True

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    with pytest.raises(ArchiveError, match="invalid or unreadable ZIP"):
        run_historical_acquisition(period, period, reference_period="2006-Q1")

    assert store[zip_key] == payload
    assert manifest_key not in store
    assert deletes == []
    assert downloads == []
    assert s3_backend.exists(period) is False


@pytest.fixture(autouse=True)
def _mock_sec_discovery(monkeypatch):
    """Scope SEC index discovery to the quarter requested by each acquisition test.

    These tests exercise acquisition mechanics. The production path still calls
    genuine discovery for both 'auto' and explicit inputs; the fake index simply
    publishes the requested quarter as the latest available one.
    """
    import data.acquisition_state as acq

    state = {}
    original_validate = acq.validate_retention_reference_input

    def tracking_validate(reference_period):
        result = original_validate(reference_period)
        state["requested"] = result
        return result

    monkeypatch.setattr(acq, "validate_retention_reference_input", tracking_validate)

    def fake_discover_index(*args, **kwargs):
        requested = state.get("requested", "2006-Q1")
        period = "2006-Q1" if requested in ("auto", None, "") else requested
        published = {}
        for year in range(2006, 2027):
            for quarter in range(1, 5):
                candidate = f"{year}-Q{quarter}"
                published[candidate] = (
                    "https://www.sec.gov/files/structureddata/data/"
                    f"insider-transactions-data-sets/{year}q{quarter}_form345.zip"
                )
        if period not in published:
            year, quarter = period[:4], period[-1]
            published[period] = (
                "https://www.sec.gov/files/structureddata/data/"
                f"insider-transactions-data-sets/{year}q{quarter}_form345.zip"
            )
        return acq.SecDatasetIndex(published_urls=published, latest_period=period)

    monkeypatch.setattr(acq, "discover_sec_dataset_index", fake_discover_index)
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)


def test_sec_provenance_checksum_mismatch_stops_before_r2_upload(tmp_path, monkeypatch):
    """A completed period's recovered SEC ZIP must match the original Neon provenance checksum."""
    db_url, archive = _env(tmp_path, monkeypatch, "prov_mismatch")
    period = "2024-Q1"

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")
    original_checksum = "0" * 64
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=period,
        source="SEC",
        source_reference="url",
        checksum=original_checksum,
        validation_status="validated",
    )

    # An existing transaction proves the recovery path does not insert or
    # modify rows when the recovered SEC ZIP fails the checksum guard.
    store_bulk_insider_transactions(
        db_url,
        [_dummy_transaction("prov_mismatch_existing")],
        store_raw_payload=False,
    )
    from database.connection import connect

    with connect(db_url) as conn:
        rows_before = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    assert len(rows_before) == 1

    # Spy on the archive backend write so the test proves no R2 upload happens.
    put_calls = []
    original_put = FilesystemSECArchive.put

    def spy_put(self, period, content, metadata=None, **kwargs):
        put_calls.append((period, content, metadata))
        return original_put(self, period, content, metadata, **kwargs)

    monkeypatch.setattr(FilesystemSECArchive, "put", spy_put)

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.parse_dataset_zip",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("parse must not run")),
    )

    from main import ProvenanceChecksumMismatchError

    with pytest.raises(ProvenanceChecksumMismatchError, match="checksum mismatch"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert len(downloads) == 1
    assert put_calls == []
    assert archive.exists(period) is False
    assert os.path.exists(archive._manifest_path(period)) is False
    assert get_dataset_period_provenance_checksum(db_url, period) == original_checksum
    assert state_mgr.get_period_status(period) == "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 1
    with connect(db_url) as conn:
        rows_after = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    assert rows_after == rows_before


def test_sec_provenance_missing_checksum_fails_closed(tmp_path, monkeypatch):
    """A completed period without a usable original provenance checksum cannot be recovered."""
    db_url, archive = _env(tmp_path, monkeypatch, "prov_missing")
    period = "2024-Q1"

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    downloads = []
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file",
        lambda *a, **k: downloads.append(1) or (_ for _ in ()).throw(AssertionError("download must not run")),
    )

    from main import ProvenanceChecksumMissingError

    with pytest.raises(ProvenanceChecksumMissingError, match="manual reconciliation"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert len(downloads) == 0
    assert archive.exists(period) is False
    assert count_records(db_url, "insider_transactions") == 0


def test_sec_provenance_matching_checksum_preserves_original_provenance(tmp_path, monkeypatch):
    """When checksums match, recovery proceeds and the original provenance row is not overwritten."""
    db_url, archive = _env(tmp_path, monkeypatch, "prov_match")
    period = "2024-Q1"

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion(period, 1, 1, 0, 0, 0, status="COMPLETED")

    expected_zip = tmp_path / "prov_match_expected.zip"
    expected_hash = hashlib.sha256(_write_deterministic_zip(expected_zip)).hexdigest()
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=period,
        source="SEC",
        source_reference="url",
        checksum=expected_hash,
        validation_status="validated",
    )

    downloads = []
    _install_download(monkeypatch, downloads)
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.parse_dataset_zip",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("parse must not run")),
    )

    assert run_historical_acquisition(period, period, reference_period="2026-Q2") == 0
    assert len(downloads) == 1
    assert archive.exists(period) is True
    assert get_dataset_period_provenance_checksum(db_url, period) == expected_hash
    assert count_records(db_url, "insider_transactions") == 0


def _spy_mkstemp(monkeypatch):
    """Record every temporary file the acquisition creates."""
    import tempfile as tempfile_module

    created = []
    original_mkstemp = tempfile_module.mkstemp

    def spy_mkstemp(*args, **kwargs):
        fd, path = original_mkstemp(*args, **kwargs)
        created.append(path)
        return fd, path

    monkeypatch.setattr(tempfile_module, "mkstemp", spy_mkstemp)
    return created


def _run_fresh_download_with_payload(tmp_path, monkeypatch, name, payload):
    """Run a forced fresh download of the given bytes and prove nothing was persisted."""
    from database.connection import connect

    db_url, archive = _env(tmp_path, monkeypatch, name)
    period = "2024-Q1"

    store_bulk_insider_transactions(
        db_url,
        [_dummy_transaction(f"{name}_existing")],
        store_raw_payload=False,
    )
    with connect(db_url) as conn:
        rows_before = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    assert len(rows_before) == 1

    put_calls = []
    original_put = FilesystemSECArchive.put

    def spy_put(self, period, content, metadata=None, **kwargs):
        put_calls.append((period, content, metadata))
        return original_put(self, period, content, metadata, **kwargs)

    monkeypatch.setattr(FilesystemSECArchive, "put", spy_put)

    downloads = []

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        downloads.append((year, qtr))
        with open(target_path, "wb") as f:
            f.write(payload)
        return target_path

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download
    )
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.parse_dataset_zip",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("parse must not run")),
    )

    temp_files = _spy_mkstemp(monkeypatch)

    with pytest.raises(ArchiveIntegrityError, match="invalid or unreadable ZIP"):
        run_historical_acquisition(
            period, period, reference_period="2026-Q2", force=True
        )

    assert downloads == [(2024, 1)]
    assert put_calls == []
    assert archive.exists(period) is False
    assert archive.is_incomplete(period) is False
    assert os.path.exists(archive._manifest_path(period)) is False
    assert get_dataset_period_provenance_checksum(db_url, period) is None
    assert AcquisitionStateManager(db_url).get_period_status(period) != "COMPLETED"
    assert count_records(db_url, "insider_transactions") == 1
    with connect(db_url) as conn:
        rows_after = conn.execute(
            "SELECT * FROM insider_transactions ORDER BY record_hash"
        ).fetchall()
    assert rows_after == rows_before
    assert temp_files
    assert all(not os.path.exists(path) for path in temp_files)


def test_fresh_download_crc_corrupt_zip_fails_before_r2_upload(tmp_path, monkeypatch):
    """A downloaded ZIP that fails entry CRC validation never reaches R2 or ingestion."""
    payload = _corrupt_crc_zip_bytes()
    assert zipfile.is_zipfile(io.BytesIO(payload)) is True

    _run_fresh_download_with_payload(tmp_path, monkeypatch, "fresh_crc", payload)


def test_fresh_download_empty_zip_fails_before_r2_upload(tmp_path, monkeypatch):
    """An empty downloaded ZIP is rejected before any immutable write."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w"):
        pass
    payload = buf.getvalue()

    _run_fresh_download_with_payload(tmp_path, monkeypatch, "fresh_empty", payload)


def test_fresh_download_malformed_zip_fails_before_r2_upload(tmp_path, monkeypatch):
    """Bytes that are not a ZIP are rejected before any immutable write."""
    _run_fresh_download_with_payload(
        tmp_path, monkeypatch, "fresh_malformed", b"NOT A ZIP FILE"
    )


def test_missing_provenance_checksum_cleans_up_temp_zip(tmp_path, monkeypatch):
    """The temporary ZIP is removed when the original provenance checksum is missing."""
    db_url, archive = _env(tmp_path, monkeypatch, "prov_missing_cleanup")
    period = "2024-Q1"

    AcquisitionStateManager(db_url).record_period_completion(
        period, 1, 1, 0, 0, 0, status="COMPLETED"
    )

    downloads = []
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file",
        lambda *a, **k: downloads.append(1),
    )

    temp_files = _spy_mkstemp(monkeypatch)

    from main import ProvenanceChecksumMissingError

    with pytest.raises(ProvenanceChecksumMissingError, match="manual reconciliation"):
        run_historical_acquisition(period, period, reference_period="2026-Q2")

    assert downloads == []
    assert archive.exists(period) is False
    assert count_records(db_url, "insider_transactions") == 0
    assert temp_files
    assert all(not os.path.exists(path) for path in temp_files)
