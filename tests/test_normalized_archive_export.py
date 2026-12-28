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
from archive.normalized import FilesystemNormalizedArchive, export_period_to_normalized_archive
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
