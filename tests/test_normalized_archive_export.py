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
