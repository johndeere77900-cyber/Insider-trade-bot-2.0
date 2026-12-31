from __future__ import annotations

import hashlib
import io
import json
import os
import tempfile
import zipfile

import pytest

from archive.filesystem import FilesystemSECArchive
from archive.interface import ArchiveMetadata
from archive.normalized import (
    FilesystemNormalizedArchive,
    NormalizedArchiveIntegrityError,
    NormalizedArchiveNotFoundError,
    export_period_to_normalized_archive,
)
from archive.normalized_export import run_normalized_archive_export
from database.connection import initialize_database


def _zip():
    submission_lines = [
        "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE",
        "acc-1\t0000320193\tExample Inc.\tAAPL\t2006-02-10",
    ]
    transaction_lines = [
        "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\tTRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\tDIRECT_INDIRECT_OWNERSHIP",
        "acc-1\t1\t2006-02-08\tP\t1000\t50.0\tA\tD",
    ]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("SUBMISSION.tsv", "\n".join(submission_lines) + "\n")
        z.writestr("NONDERIV_TRANS.tsv", "\n".join(transaction_lines) + "\n")
    return buf.getvalue()


def test_export_dry_run_does_not_write(tmp_path):
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    zip_bytes = _zip()
    meta = ArchiveMetadata(
        period="2006-Q1",
        source="SEC",
        source_url="https://www.sec.gov/files/2006q1_form345.zip",
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path="2006-Q1.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    za.put("2006-Q1", zip_bytes, meta)

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "report.json"),
    )

    assert report["mode"] == "dry-run"
    assert report["source_archives_verified"] == 1
    assert report["periods_eligible_for_conversion"] == 1
    assert report["periods"][0]["status"] == "eligible"
    assert not na.exists("2006-Q1")
    assert os.path.exists(tmp_path / "report.json")


def test_export_already_normalized_detected(tmp_path):
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    zip_bytes = _zip()
    meta = ArchiveMetadata(
        period="2006-Q1",
        source="SEC",
        source_url="https://www.sec.gov/files/2006q1_form345.zip",
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path="2006-Q1.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    za.put("2006-Q1", zip_bytes, meta)
    export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        na,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "report.json"),
    )

    assert report["periods_already_normalized"] == 1
    assert report["periods"][0]["status"] == "already_normalized"


def test_export_missing_source_reported(tmp_path):
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "report.json"),
    )

    assert report["source_archives_verified"] == 0
    assert report["periods"][0]["status"] == "missing_source"


def test_real_backend_construction_dry_run_discovers_existing(tmp_path, monkeypatch):
    import os

    src = tmp_path / "src"
    norm = tmp_path / "norm"
    src.mkdir()
    norm.mkdir()

    from archive.filesystem import FilesystemSECArchive
    from archive.interface import ArchiveMetadata
    from archive.normalized import (
    FilesystemNormalizedArchive,
    NormalizedArchiveIntegrityError,
    NormalizedArchiveNotFoundError,
    export_period_to_normalized_archive,
)

    za = FilesystemSECArchive(base_path=str(src))
    na = FilesystemNormalizedArchive(base_path=str(norm))
    import io, hashlib, zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\nacc-1\t0000320193\tExample Inc.\tAAPL\t2006-02-10\n")
        z.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\tTRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\tDIRECT_INDIRECT_OWNERSHIP\nacc-1\t1\t2006-02-08\tP\t1000\t50.0\tA\tD\n")
    zip_bytes = buf.getvalue()
    meta = ArchiveMetadata(
        period="2006-Q1",
        source="SEC",
        source_url="https://www.sec.gov/files/2006q1_form345.zip",
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path="2006-Q1.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    za.put("2006-Q1", zip_bytes, meta)
    export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        na,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )

    monkeypatch.setenv("APP_ENVIRONMENT", "testing")
    monkeypatch.setenv("APP_STRICT_MODE", "false")
    monkeypatch.setenv("APP_LIVE_TRADING", "false")
    monkeypatch.setenv("APP_PAPER_TRADING", "true")
    monkeypatch.setenv("APP_TELEGRAM_ENABLED", "false")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path / 'db.sqlite'}")
    monkeypatch.setenv("SEC_USER_AGENT", "test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(src))
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PATH", str(norm))

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        report_path=str(tmp_path / "constructed-report.json"),
    )

    assert report["periods_already_normalized"] == 1
    assert report["periods"][0]["status"] == "already_normalized"


def test_eighty_three_period_discovery_dry_run(tmp_path):
    from archive.interface import ArchiveMetadata
    import hashlib, io, zipfile

    class FakeSourceBackend:
        def __init__(self, zip_bytes, meta):
            self.zip_bytes = zip_bytes
            self.meta = meta

        def list(self):
            from data.acquisition_state import AcquisitionStateManager

            return [
                item[2]
                for item in AcquisitionStateManager.parse_period_range("2006-Q1", "2026-Q3")
            ]

        def metadata(self, period):
            return self.meta

        def get(self, period):
            return self.zip_bytes

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE\nacc-1\t0000320193\tExample Inc.\tAAPL\t2006-02-10\n")
        z.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\tTRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\tDIRECT_INDIRECT_OWNERSHIP\nacc-1\t1\t2006-02-08\tP\t1000\t50.0\tA\tD\n")
    zip_bytes = buf.getvalue()
    meta = ArchiveMetadata(
        period="2006-Q1",
        source="SEC",
        source_url="https://www.sec.gov/files/2006q1_form345.zip",
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path="2006-Q1.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    # Metadata period must match each requested period; create a factory.
    class PeriodMetadata(ArchiveMetadata):
        pass

    def metadata(period):
        m = ArchiveMetadata(
            period=period,
            source="SEC",
            source_url="https://www.sec.gov/files/2006q1_form345.zip",
            sha256=hashlib.sha256(zip_bytes).hexdigest(),
            retrieved_at="2026-12-01T00:00:00+00:00",
            archive_path=f"{period}.zip",
            validation_status="validated",
            file_size_bytes=len(zip_bytes),
        )
        return m

    backend = FakeSourceBackend(zip_bytes, meta)
    backend.metadata = metadata

    from archive.normalized import FilesystemNormalizedArchive

    report = run_normalized_archive_export(
        "2006-Q1",
        "2026-Q3",
        dry_run=True,
        archive_backend=backend,
        normalized_archive_backend=FilesystemNormalizedArchive(base_path=str(tmp_path / "norm")),
        report_path=str(tmp_path / "historical-report.json"),
    )

    assert report["candidate_periods"] == 83
    assert report["source_archives_verified"] == 83
    assert report["periods_eligible_for_conversion"] == 83
    assert report["periods_missing_sources"] == 0


def _valid_source_for_period(tmp_path, period="2006-Q1"):
    from archive.filesystem import FilesystemSECArchive
    from archive.interface import ArchiveMetadata
    import hashlib

    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    zip_bytes = _zip()
    meta = ArchiveMetadata(
        period=period,
        source="SEC",
        source_url="https://www.sec.gov/files/2006q1_form345.zip",
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path=f"{period}.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    za.put(period, zip_bytes, meta)
    return za, zip_bytes, meta


def test_export_timeout_does_not_become_missing_source(tmp_path):
    class TimeoutSourceBackend:
        def list(self):
            return ["2006-Q1"]

        def metadata(self, period):
            raise TimeoutError("timed out")

        def get(self, period):
            raise AssertionError("get should not be reached")

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=TimeoutSourceBackend(),
        normalized_archive_backend=FilesystemNormalizedArchive(base_path=str(tmp_path / "na")),
        report_path=str(tmp_path / "timeout-report.json"),
    )

    assert report["periods"][0]["status"] != "missing_source"
    assert report["periods"][0]["status"] == "backend_failure"
    assert "timed out" in (report["periods"][0].get("error") or "")


def test_export_permission_failure_does_not_become_source_invalid(tmp_path):
    class PermissionSourceBackend:
        def list(self):
            return ["2006-Q1"]

        def metadata(self, period):
            raise PermissionError("access denied")

        def get(self, period):
            raise AssertionError("get should not be reached")

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=PermissionSourceBackend(),
        normalized_archive_backend=FilesystemNormalizedArchive(base_path=str(tmp_path / "na")),
        report_path=str(tmp_path / "permission-report.json"),
    )

    assert report["periods"][0]["status"] != "source_invalid"
    assert report["periods"][0]["status"] == "backend_failure"
    assert "access denied" in (report["periods"][0].get("error") or "")


def test_export_integrity_failure_during_exists_propagates(tmp_path):
    _, zip_bytes, meta = _valid_source_for_period(tmp_path)

    class IntegrityExistsBackend(FilesystemNormalizedArchive):
        def exists(self, period):
            raise NormalizedArchiveIntegrityError("exists integrity boom")

    normalized = IntegrityExistsBackend(base_path=str(tmp_path / "na"))

    with pytest.raises(NormalizedArchiveIntegrityError, match="exists integrity boom"):
        export_period_to_normalized_archive(
            "2006-Q1",
            zip_bytes,
            meta,
            normalized,
            source_zip_object_key="2006-Q1.zip",
            source_zip_sha256=meta.sha256,
            source_zip_size_bytes=len(zip_bytes),
            source_identity=meta.source_url,
        )

    assert not os.path.exists(str(tmp_path / "na" / "2006-Q1.parquet"))
    assert not os.path.exists(str(tmp_path / "na" / "2006-Q1.json"))


def test_export_integrity_failure_during_get_manifest_propagates(tmp_path):
    _, zip_bytes, meta = _valid_source_for_period(tmp_path)

    class IntegrityManifestBackend(FilesystemNormalizedArchive):
        def exists(self, period):
            return True

        def get_manifest(self, period):
            raise NormalizedArchiveIntegrityError("manifest integrity boom")

    normalized = IntegrityManifestBackend(base_path=str(tmp_path / "na"))

    with pytest.raises(NormalizedArchiveIntegrityError, match="manifest integrity boom"):
        export_period_to_normalized_archive(
            "2006-Q1",
            zip_bytes,
            meta,
            normalized,
            source_zip_object_key="2006-Q1.zip",
            source_zip_sha256=meta.sha256,
            source_zip_size_bytes=len(zip_bytes),
            source_identity=meta.source_url,
        )

    assert not os.path.exists(str(tmp_path / "na" / "2006-Q1.parquet"))
    assert not os.path.exists(str(tmp_path / "na" / "2006-Q1.json"))


def test_export_genuine_not_found_remains_recoverable(tmp_path):
    _, zip_bytes, meta = _valid_source_for_period(tmp_path)

    class NotFoundManifestBackend(FilesystemNormalizedArchive):
        def exists(self, period):
            return True

        def get_manifest(self, period):
            raise NormalizedArchiveNotFoundError("normalized manifest genuinely missing")

    normalized = NotFoundManifestBackend(base_path=str(tmp_path / "na"))

    result = export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        normalized,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )

    assert result is not None
    assert normalized.exists("2006-Q1") or os.path.exists(str(tmp_path / "na" / "2006-Q1.parquet"))


# ---------------------------------------------------------------------------
# Exporter target, exit-code, recovery, manifest-equivalence and reporting tests
# ---------------------------------------------------------------------------


def _exporter_manifest(period="2006-Q1"):
    zip_bytes = _zip()
    return (
        zip_bytes,
        ArchiveMetadata(
            period=period,
            source="SEC",
            source_url="https://www.sec.gov/files/2006q1_form345.zip",
            sha256=hashlib.sha256(zip_bytes).hexdigest(),
            retrieved_at="2026-12-01T00:00:00+00:00",
            archive_path=f"{period}.zip",
            validation_status="validated",
            file_size_bytes=len(zip_bytes),
        ),
    )


def _set_exporter_env(monkeypatch, tmp_path, source_dir, normalized_dir):
    monkeypatch.setenv("APP_ENVIRONMENT", "testing")
    monkeypatch.setenv("APP_STRICT_MODE", "false")
    monkeypatch.setenv("APP_LIVE_TRADING", "false")
    monkeypatch.setenv("APP_PAPER_TRADING", "true")
    monkeypatch.setenv("APP_TELEGRAM_ENABLED", "false")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{tmp_path / 'db.sqlite'}")
    monkeypatch.setenv("SEC_USER_AGENT", "test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(source_dir))
    monkeypatch.setenv("SEC_NORMALIZED_ARCHIVE_PATH", str(normalized_dir))


def test_validate_production_target_accepts_exact_target():
    from archive.normalized_export import (
        PRODUCTION_NORMALIZED_PREFIX,
        PRODUCTION_R2_BUCKET,
        PRODUCTION_R2_ENDPOINT_URL,
        validate_production_target,
    )

    assert validate_production_target(
        PRODUCTION_R2_BUCKET,
        PRODUCTION_R2_ENDPOINT_URL,
        PRODUCTION_NORMALIZED_PREFIX,
    ) == {
        "bucket": PRODUCTION_R2_BUCKET,
        "endpoint_url": PRODUCTION_R2_ENDPOINT_URL,
        "prefix": PRODUCTION_NORMALIZED_PREFIX,
    }


@pytest.mark.parametrize(
    "bucket,endpoint,prefix",
    [
        ("other-bucket", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com", "sec-archives/normalized/"),
        ("", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com", "sec-archives/normalized/"),
        ("insider-trade-sec-archive", "https://other.r2.cloudflarestorage.com", "sec-archives/normalized/"),
        ("insider-trade-sec-archive", "http://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com", "sec-archives/normalized/"),
        ("insider-trade-sec-archive", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com/other-bucket", "sec-archives/normalized/"),
        ("insider-trade-sec-archive", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com?x=1", "sec-archives/normalized/"),
        ("insider-trade-sec-archive", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com:443", "sec-archives/normalized/"),
        ("insider-trade-sec-archive", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com", ""),
        ("insider-trade-sec-archive", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com", "sec-archives/other/"),
        ("insider-trade-sec-archive", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com", "sec-archives/normalized/../evil/"),
    ],
)
def test_validate_production_target_rejects_invalid_targets(bucket, endpoint, prefix):
    from archive.normalized_export import NormalizedTargetError, validate_production_target

    with pytest.raises(NormalizedTargetError):
        validate_production_target(bucket, endpoint, prefix)


@pytest.mark.parametrize(
    "period,key,suffix",
    [
        ("2006-Q1", "sec-archives/normalized/2006-Q2.parquet", "parquet"),
        ("2006-Q1", "sec-archives/2006-Q1.parquet", "parquet"),
        ("2006-Q1", "sec-archives/normalized/../2006-Q1.parquet", "parquet"),
        ("2006-Q1", "sec-archives/normalized/2006-Q1.json", "parquet"),
        ("../2006-Q1", "sec-archives/normalized/../2006-Q1.parquet", "parquet"),
        ("2006-Q1", "", "json"),
    ],
)
def test_validate_normalized_object_key_rejects_unexpected_keys(period, key, suffix):
    from archive.normalized_export import NormalizedTargetError, validate_normalized_object_key

    with pytest.raises(NormalizedTargetError):
        validate_normalized_object_key(period, key, suffix)


def test_exporter_rejects_alternate_target_before_source_reads(tmp_path):
    from archive.normalized import S3NormalizedArchive
    from archive.normalized_export import run_normalized_archive_export

    class NoReadSource:
        def list(self):
            raise AssertionError("source read must not happen after target rejection")

    normalized = S3NormalizedArchive(
        bucket="wrong-bucket",
        prefix="sec-archives/normalized/",
        endpoint_url="https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
        s3_client=object(),
    )
    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=NoReadSource(),
        normalized_archive_backend=normalized,
        report_path=str(tmp_path / "target-report.json"),
    )
    assert report["success"] is False
    assert report["overall_status"] == "FAIL"
    assert report["target_verified"] is False
    assert "bucket" in report["error"].lower()
    assert report["periods"] == []


def test_main_exit_codes_and_dry_run_zero_write(tmp_path, monkeypatch):
    from archive.normalized_export import main

    source_dir = tmp_path / "source"
    normalized_dir = tmp_path / "normalized"
    _set_exporter_env(monkeypatch, tmp_path, source_dir, normalized_dir)

    missing_report = tmp_path / "missing.json"
    rc = main(
        [
            "--start",
            "2006-Q1",
            "--end",
            "2006-Q1",
            "--dry-run",
            "--report",
            str(missing_report),
        ]
    )
    assert rc == 1
    missing = json.loads(missing_report.read_text())
    assert missing["periods"][0]["status"] == "missing_source"
    assert missing["success"] is False

    za, _, _ = _valid_source_for_period(tmp_path)
    # Point the exporter at the populated source directory.
    _set_exporter_env(monkeypatch, tmp_path, tmp_path / "za", normalized_dir)
    ok_report = tmp_path / "ok.json"
    rc = main(
        [
            "--start",
            "2006-Q1",
            "--end",
            "2006-Q1",
            "--dry-run",
            "--report",
            str(ok_report),
        ]
    )
    assert rc == 0
    ok = json.loads(ok_report.read_text())
    assert ok["success"] is True
    assert ok["overall_status"] == "PASS"
    assert not os.path.exists(str(normalized_dir / "2006-Q1.parquet"))
    assert not os.path.exists(str(normalized_dir / "2006-Q1.json"))


def test_incomplete_pair_dry_run_reports_recovery_without_write(tmp_path):
    from archive.normalized_export import run_normalized_archive_export

    za, zip_bytes, meta = _valid_source_for_period(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        na,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )
    parquet_path = tmp_path / "na" / "2006-Q1.parquet"
    manifest_path = tmp_path / "na" / "2006-Q1.json"
    original_parquet = parquet_path.read_bytes()
    original_inode = parquet_path.stat().st_ino
    manifest_path.unlink()

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "dry-recovery.json"),
    )
    assert report["success"] is True
    assert report["overall_status"] == "PASS"
    period_report = report["periods"][0]
    assert period_report["status"] == "recovery_eligible"
    assert period_report["recovery_eligible"] is True
    assert period_report["recovery_verified"] is True
    assert period_report["source_verified"] is True
    assert period_report["recovery_missing_component"] == "manifest"
    assert period_report["recovery_action"] == "write_missing_manifest"
    assert period_report["recovery_checks"]["source_verified"] is True
    assert period_report["recovery_checks"]["existing_parquet_sha256_matches"] is True
    assert period_report["recovery_checks"]["existing_parquet_size_matches"] is True
    assert report["periods_recovery_eligible"] == 1
    assert report["failure_status_counts"] == {}
    assert not manifest_path.exists()
    assert parquet_path.read_bytes() == original_parquet
    assert parquet_path.stat().st_ino == original_inode


def test_incomplete_pair_dry_run_missing_parquet_reports_recovery_without_write(tmp_path):
    from archive.normalized_export import run_normalized_archive_export

    za, zip_bytes, meta = _valid_source_for_period(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        na,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )
    parquet_path = tmp_path / "na" / "2006-Q1.parquet"
    manifest_path = tmp_path / "na" / "2006-Q1.json"
    original_manifest = manifest_path.read_bytes()
    original_inode = manifest_path.stat().st_ino
    parquet_path.unlink()

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "dry-recovery-parquet.json"),
    )
    assert report["success"] is True
    assert report["overall_status"] == "PASS"
    period_report = report["periods"][0]
    assert period_report["status"] == "recovery_eligible"
    assert period_report["recovery_eligible"] is True
    assert period_report["recovery_verified"] is True
    assert period_report["recovery_missing_component"] == "parquet"
    assert period_report["recovery_action"] == "write_missing_parquet"
    assert period_report["recovery_checks"]["existing_manifest_equivalent"] is True
    assert report["periods_recovery_eligible"] == 1
    assert not parquet_path.exists()
    assert manifest_path.read_bytes() == original_manifest
    assert manifest_path.stat().st_ino == original_inode


def test_incomplete_pair_execute_recovers_and_preserves_existing(tmp_path):
    from archive.normalized_export import run_normalized_archive_export

    za, zip_bytes, meta = _valid_source_for_period(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        na,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )
    parquet_path = tmp_path / "na" / "2006-Q1.parquet"
    manifest_path = tmp_path / "na" / "2006-Q1.json"
    original_parquet = parquet_path.read_bytes()
    original_inode = parquet_path.stat().st_ino
    manifest_path.unlink()

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        execute=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "execute-recovery.json"),
    )
    assert report["success"] is True
    assert report["overall_status"] == "PASS"
    assert report["periods"][0]["status"] == "recovered"
    assert report["periods_recovered"] == 1
    assert report["periods_recovery_eligible"] == 0
    assert manifest_path.exists()
    assert parquet_path.read_bytes() == original_parquet
    assert parquet_path.stat().st_ino == original_inode
    assert na.exists("2006-Q1") is True


def test_incomplete_pair_conflicting_existing_parquet_is_not_recovered(tmp_path):
    from archive.normalized_export import run_normalized_archive_export

    za, zip_bytes, meta = _valid_source_for_period(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        na,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )
    parquet_path = tmp_path / "na" / "2006-Q1.parquet"
    manifest_path = tmp_path / "na" / "2006-Q1.json"
    conflicting_parquet = b"conflicting parquet bytes"
    parquet_path.write_bytes(conflicting_parquet)
    original_inode = parquet_path.stat().st_ino
    manifest_path.unlink()

    dry_report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "conflict-parquet-dry.json"),
    )
    assert dry_report["success"] is False
    assert dry_report["overall_status"] == "FAIL"
    assert dry_report["periods"][0]["status"] == "incomplete_pair"
    assert dry_report["periods"][0]["recovery_missing_component"] is None
    assert dry_report["periods"][0]["recovery_checks"]["existing_parquet_sha256_matches"] is False
    assert not manifest_path.exists()
    assert parquet_path.read_bytes() == conflicting_parquet

    execute_report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        execute=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "conflict-parquet-execute.json"),
    )
    assert execute_report["success"] is False
    assert execute_report["periods"][0]["status"] == "incomplete_pair"
    assert not manifest_path.exists()
    assert parquet_path.read_bytes() == conflicting_parquet
    assert parquet_path.stat().st_ino == original_inode


def test_incomplete_pair_conflicting_existing_manifest_is_not_recovered(tmp_path):
    from archive.normalized_export import run_normalized_archive_export

    za, zip_bytes, meta = _valid_source_for_period(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        "2006-Q1",
        zip_bytes,
        meta,
        na,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )
    parquet_path = tmp_path / "na" / "2006-Q1.parquet"
    manifest_path = tmp_path / "na" / "2006-Q1.json"
    data = json.loads(manifest_path.read_text())
    data["source_zip_sha256"] = "b" * 64
    manifest_path.write_text(json.dumps(data))
    parquet_path.unlink()

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        execute=True,
        archive_backend=za,
        normalized_archive_backend=na,
        report_path=str(tmp_path / "conflict-recovery.json"),
    )
    assert report["success"] is False
    assert report["overall_status"] == "FAIL"
    assert report["periods"][0]["status"] == "incomplete_pair"
    assert report["periods"][0]["recovery_missing_component"] is None
    assert report["periods"][0]["recovery_checks"]["existing_manifest_equivalent"] is False
    assert not parquet_path.exists()
    assert manifest_path.exists()


def test_manifests_equivalent_ignores_only_created_at(tmp_path):
    from archive.normalized import build_normalized_parquet, manifests_equivalent

    zip_bytes, meta = _exporter_manifest()
    _, manifest = build_normalized_parquet(
        "2006-Q1",
        zip_bytes,
        meta,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )
    first = manifest.to_dict()
    second = dict(first)
    second["created_at"] = "2030-01-01T00:00:00+00:00"
    assert manifests_equivalent(first, second) is True
    assert manifests_equivalent(second, first) is True
    third = dict(second)
    third["source_zip_sha256"] = "c" * 64
    assert manifests_equivalent(first, third) is False
    assert manifests_equivalent(first, second, ignore_created_at=False) is False


class _FakeS3Client:
    def __init__(self):
        self.store = {}

    def _not_found(self, operation):
        from botocore.exceptions import ClientError

        raise ClientError(
            {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
            operation,
        )

    def head_object(self, Bucket, Key):
        if Key not in self.store:
            self._not_found("HeadObject")
        return {"ContentLength": len(self.store[Key])}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            self._not_found("GetObject")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, IfNoneMatch=None):
        from botocore.exceptions import ClientError

        if Key in self.store:
            raise ClientError(
                {
                    "Error": {"Code": "PreconditionFailed"},
                    "ResponseMetadata": {"HTTPStatusCode": 412},
                },
                "PutObject",
            )
        self.store[Key] = bytes(Body)
        return {}


class _RaceS3Client(_FakeS3Client):
    """Fake client that reports objects absent for the first existence checks."""

    def __init__(self):
        super().__init__()
        self.head_calls = 0

    def head_object(self, Bucket, Key):
        self.head_calls += 1
        if self.head_calls <= 2:
            self._not_found("HeadObject")
        return super().head_object(Bucket, Key)


def _build_s3_race_fixture():
    from archive.normalized import NormalizedArchiveManifest, build_normalized_parquet
    from archive.normalized import S3NormalizedArchive, _sha256_bytes

    zip_bytes, meta = _exporter_manifest()
    parquet_bytes, manifest = build_normalized_parquet(
        "2006-Q1",
        zip_bytes,
        meta,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=meta.source_url,
    )
    parquet_key = "sec-archives/normalized/2006-Q1.parquet"
    manifest_key = "sec-archives/normalized/2006-Q1.json"
    manifest.parquet_object_key = parquet_key
    manifest.parquet_sha256 = _sha256_bytes(parquet_bytes)
    manifest.parquet_size_bytes = len(parquet_bytes)
    competing_dict = manifest.to_dict()
    competing_dict["created_at"] = "2025-01-01T00:00:00+00:00"
    competing_manifest = NormalizedArchiveManifest.from_dict(competing_dict)
    client = _RaceS3Client()
    client.store[parquet_key] = bytes(parquet_bytes)
    client.store[manifest_key] = json.dumps(competing_manifest.to_dict(), indent=2).encode("utf-8")
    backend = S3NormalizedArchive(
        bucket="insider-trade-sec-archive",
        prefix="sec-archives/normalized/",
        endpoint_url="https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
        s3_client=client,
    )
    return backend, client, zip_bytes, meta, parquet_bytes, manifest, parquet_key, manifest_key


def test_s3_put_race_accepts_equivalent_manifest_with_different_created_at():
    backend, client, _, _, parquet_bytes, manifest, parquet_key, manifest_key = (
        _build_s3_race_fixture()
    )
    before = client.store[manifest_key]
    result = backend.put("2006-Q1", parquet_bytes, manifest)
    assert result.created_at == "2025-01-01T00:00:00+00:00"
    assert client.store[manifest_key] == before
    assert client.store[parquet_key] == bytes(parquet_bytes)
    assert backend.exists("2006-Q1") is True


def test_s3_put_race_rejects_conflicting_manifest_with_different_created_at():
    backend, client, _, _, parquet_bytes, manifest, _, manifest_key = (
        _build_s3_race_fixture()
    )
    stored = json.loads(client.store[manifest_key].decode("utf-8"))
    stored["source_zip_sha256"] = "b" * 64
    client.store[manifest_key] = json.dumps(stored, indent=2).encode("utf-8")
    before = client.store[manifest_key]
    with pytest.raises(Exception):
        backend.put("2006-Q1", parquet_bytes, manifest)
    assert client.store[manifest_key] == before


def test_s3_recover_race_accepts_equivalent_manifest_with_different_created_at():
    backend, client, _, meta, parquet_bytes, manifest, _, manifest_key = (
        _build_s3_race_fixture()
    )
    before = client.store[manifest_key]
    result = backend.recover("2006-Q1", parquet_bytes, manifest, source_manifest=meta)
    assert result.created_at == "2025-01-01T00:00:00+00:00"
    assert client.store[manifest_key] == before
    assert backend.exists("2006-Q1") is True


def test_partial_export_report_lists_all_candidates_and_fails(tmp_path):
    from archive.interface import ArchiveMetadata
    from archive.normalized_export import run_normalized_archive_export

    zip_bytes, meta = _exporter_manifest()

    class OneMissingSource:
        def list(self):
            return ["2006-Q1"]

        def metadata(self, period):
            if period != "2006-Q1":
                from archive.interface import ArchiveNotFoundError

                raise ArchiveNotFoundError("missing")
            return meta

        def get(self, period):
            return zip_bytes

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q2",
        dry_run=True,
        archive_backend=OneMissingSource(),
        normalized_archive_backend=FilesystemNormalizedArchive(base_path=str(tmp_path / "na")),
        report_path=str(tmp_path / "partial.json"),
    )
    assert report["candidate_periods"] == 2
    assert len(report["periods"]) == 2
    assert [item["period"] for item in report["periods"]] == ["2006-Q1", "2006-Q2"]
    assert report["periods"][0]["status"] == "eligible"
    assert report["periods"][1]["status"] == "missing_source"
    assert report["periods_missing_sources"] == 1
    assert report["success"] is False
    assert report["overall_status"] == "FAIL"


def test_all_83_dry_run_reports_success(tmp_path, monkeypatch):
    from archive.interface import ArchiveMetadata
    from archive.normalized_export import main

    _set_exporter_env(monkeypatch, tmp_path, tmp_path / "source", tmp_path / "normalized")
    zip_bytes = _zip()

    class All83Source:
        def list(self):
            from data.acquisition_state import AcquisitionStateManager

            return [
                item[2]
                for item in AcquisitionStateManager.parse_period_range("2006-Q1", "2026-Q3")
            ]

        def metadata(self, period):
            return ArchiveMetadata(
                period=period,
                source="SEC",
                source_url="https://www.sec.gov/files/2006q1_form345.zip",
                sha256=hashlib.sha256(zip_bytes).hexdigest(),
                retrieved_at="2026-12-01T00:00:00+00:00",
                archive_path=f"{period}.zip",
                validation_status="validated",
                file_size_bytes=len(zip_bytes),
            )

        def get(self, period):
            return zip_bytes

    # Use the runner directly with the fake 83-period source and a real filesystem backend.
    from archive.normalized_export import run_normalized_archive_export

    report = run_normalized_archive_export(
        "2006-Q1",
        "2026-Q3",
        dry_run=True,
        archive_backend=All83Source(),
        normalized_archive_backend=FilesystemNormalizedArchive(base_path=str(tmp_path / "na")),
        report_path=str(tmp_path / "all83.json"),
    )
    assert report["candidate_periods"] == 83
    assert len(report["periods"]) == 83
    assert report["success"] is True
    assert report["overall_status"] == "PASS"
    assert report["periods_eligible_for_conversion"] == 83
    assert report["periods_missing_sources"] == 0
    assert not os.path.exists(str(tmp_path / "na" / "2006-Q1.parquet"))


def test_normalized_export_workflow_safety_invariants():
    from pathlib import Path

    workflow = Path(".github/workflows/normalized-r2-export.yml").read_text()
    assert "workflow_dispatch:" in workflow
    assert "push:" not in workflow
    assert "pull_request:" not in workflow
    assert "schedule:" not in workflow
    assert "default: \"dry-run\"" in workflow
    assert "EXECUTE_NORMALIZED_EXPORT" in workflow
    assert "2006-Q1" in workflow and "2026-Q3" in workflow
    assert "secrets.R2_READ_ONLY_ACCESS_KEY_ID" in workflow
    assert "secrets.R2_READ_ONLY_SECRET_ACCESS_KEY" in workflow
    assert "secrets.R2_BUCKET_NAME" in workflow
    assert "secrets.R2_ENDPOINT" in workflow
    assert "secrets.SEC_USER_AGENT" in workflow
    assert "secrets.DATABASE_READ_ONLY_URL" in workflow
    assert "secrets.R2_ACCESS_KEY_ID" in workflow
    assert "secrets.R2_SECRET_ACCESS_KEY" in workflow
    assert "secrets.DATABASE_URL" not in workflow
    assert "environment:" not in workflow

    preflight = workflow.split("  execute:")[0]
    execute = workflow.split("  execute:")[1].split("  post-export-verification:")[0]
    post = workflow.split("  post-export-verification:")[1]
    assert "secrets.R2_ACCESS_KEY_ID" not in preflight
    assert "secrets.R2_SECRET_ACCESS_KEY" not in preflight
    assert "secrets.DATABASE_READ_ONLY_URL" in preflight
    assert "secrets.R2_ACCESS_KEY_ID" in execute
    assert "secrets.R2_SECRET_ACCESS_KEY" in execute
    assert "DATABASE_" not in execute
    assert "R2_READ_ONLY" not in execute
    assert "secrets.R2_ACCESS_KEY_ID" not in post
    assert "secrets.R2_SECRET_ACCESS_KEY" not in post
    assert "DATABASE_" not in post
    assert "if: always()" in workflow
    assert '"recovery_eligible"' in preflight
    assert "recovery_verified" in preflight
    assert "recovery_missing_component" in preflight
    assert "existing_parquet_sha256_matches" in preflight
    assert "existing_parquet_size_matches" in preflight
    assert "existing_manifest_equivalent" in preflight
