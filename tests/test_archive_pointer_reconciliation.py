"""Dry-run tests for the archive pointer reconciliation report.

These tests use an isolated filesystem archive and SQLite database. They prove
that the report is read-only: the provenance pointer fields stay NULL.
"""

from __future__ import annotations

import hashlib
import io
import json
import zipfile

from archive import ArchiveMetadata, FilesystemSECArchive
from database.connection import connect, initialize_database
from scripts.reconcile_archive_pointers import build_report
from storage.repository import store_provenance

_PERIOD = "2024-Q1"


def _build_zip() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000009-24-000001\n")
    return buffer.getvalue()


def _put_archive(archive_dir, payload: bytes) -> FilesystemSECArchive:
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    archive.put(
        _PERIOD,
        payload,
        ArchiveMetadata(
            period=_PERIOD,
            source="SEC",
            source_url="https://www.sec.gov/files/test_form345.zip",
            sha256=hashlib.sha256(payload).hexdigest(),
            validation_status="validated",
            file_size_bytes=len(payload),
        ),
    )
    return archive


def _read_pointer_row(db_url: str) -> dict:
    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT archive_object_key, manifest_object_key, file_size_bytes, "
            "archive_format, checksum FROM provenance WHERE record_id = '2024-Q1'"
        ).fetchone()
    return dict(row)


def test_dry_run_reports_verified_period_and_keeps_pointers_null(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'reconcile.db'}"
    initialize_database(db_url)

    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    archive = _put_archive(tmp_path / "archive", payload)
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=_PERIOD,
        source="SEC",
        source_reference="https://www.sec.gov/files/test_form345.zip",
        checksum=digest,
        validation_status="validated",
    )

    report = build_report(db_url, archive, backend_label="FilesystemSECArchive")

    assert report["mode"] == "dry-run"
    assert report["totals"]["pending"] == 1
    assert report["totals"]["verified"] == 1
    assert report["totals"]["mismatched"] == 0
    assert report["totals"]["missing"] == 0
    assert report["totals"]["unable_to_verify"] == 0

    entry = report["periods"][0]
    assert entry["period"] == _PERIOD
    assert entry["status"] == "verified"
    assert entry["can_populate"] is True
    assert entry["zip_object_key"].endswith(f"{_PERIOD}.zip")
    assert entry["manifest_object_key"].endswith(f"{_PERIOD}.json")
    assert entry["manifest_period"] == _PERIOD
    assert entry["manifest_source"] == "SEC"
    assert entry["validation_status"] == "validated"
    assert entry["checksum_matches"] is True
    assert entry["size_matches"] is True
    assert entry["crc_valid"] is True
    assert entry["declared_file_size_bytes"] == len(payload)

    # The report is machine-readable.
    json.dumps(report)

    # Nothing was written: the four pointer fields are still NULL.
    row = _read_pointer_row(db_url)
    assert row["archive_object_key"] is None
    assert row["manifest_object_key"] is None
    assert row["file_size_bytes"] is None
    assert row["archive_format"] is None
    assert row["checksum"] == digest


def test_dry_run_reports_checksum_mismatch_without_writing(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'reconcile_mismatch.db'}"
    initialize_database(db_url)

    payload = _build_zip()
    archive = _put_archive(tmp_path / "archive", payload)
    other_checksum = "f" * 64
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=_PERIOD,
        source="SEC",
        source_reference="https://www.sec.gov/files/test_form345.zip",
        checksum=other_checksum,
        validation_status="validated",
    )

    report = build_report(db_url, archive, backend_label="FilesystemSECArchive")

    assert report["totals"]["mismatched"] == 1
    entry = report["periods"][0]
    assert entry["status"] == "mismatched"
    assert entry["can_populate"] is False
    assert entry["checksum_matches"] is False
    assert "does not match" in entry["detail"]

    row = _read_pointer_row(db_url)
    assert row["archive_object_key"] is None
    assert row["checksum"] == other_checksum


def test_dry_run_reports_missing_archive_object(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'reconcile_missing.db'}"
    initialize_database(db_url)

    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty_archive"))
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=_PERIOD,
        source="SEC",
        source_reference="https://www.sec.gov/files/test_form345.zip",
        checksum="a" * 64,
        validation_status="validated",
    )

    report = build_report(db_url, archive, backend_label="FilesystemSECArchive")

    assert report["totals"]["missing"] == 1
    assert report["periods"][0]["can_populate"] is False
