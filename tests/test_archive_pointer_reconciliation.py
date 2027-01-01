"""Focused tests for read-only SEC archive pointer reconciliation.

The tests use isolated filesystem archives and SQLite databases. They prove
that the reconciliation report covers every target provenance row, reports the
exact record identity, and never writes pointers or archive objects.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import zipfile
from pathlib import Path

import pytest

from archive import ArchiveError, ArchiveMetadata, FilesystemSECArchive
from database.connection import connect, initialize_database
from scripts import reconcile_archive_pointers as mod
from scripts.reconcile_archive_pointers import (
    DatabaseWriteBlockedError,
    ReadOnlyDatabase,
    build_report,
    validate_r2_target,
)
from storage.repository import store_provenance

_PERIOD = "2024-Q1"
_REQUIRED_RESULT_FIELDS = (
    "record_type",
    "record_id",
    "source",
    "period",
    "provenance_checksum",
    "archive_object_key",
    "manifest_object_key",
    "file_size_bytes",
    "archive_format",
    "manifest_period",
    "manifest_source",
    "validation_status",
    "neon_validation_status",
    "neon_validation_status_normalized",
    "neon_validation_status_category",
    "neon_validation_status_eligible",
    "neon_validation_status_problem",
    "manifest_sha256",
    "declared_file_size_bytes",
    "actual_zip_bytes",
    "actual_zip_sha256",
    "zip_entry_count",
    "crc_valid",
    "checksum_matches",
    "size_matches",
    "can_populate",
    "status",
    "detail",
)


def _build_zip(content: str = "hello") -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("SUBMISSION.tsv", content)
    return buffer.getvalue()


def _build_empty_zip() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w"):
        pass
    return buffer.getvalue()


def _build_bad_crc_zip() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("SUBMISSION.tsv", "unique-crc-payload")
    payload = bytearray(buffer.getvalue())
    marker = b"unique-crc-payload"
    index = payload.index(marker)
    payload[index] ^= 0x01
    return bytes(payload)


def _put_archive(
    archive_dir: Path,
    payload: bytes | None = None,
    period: str = _PERIOD,
    *,
    source: str = "SEC",
    validation_status: str = "validated",
    declared_size: int | None = None,
    manifest_sha256: str | None = None,
) -> FilesystemSECArchive:
    payload = _build_zip() if payload is None else payload
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    archive.put(
        period,
        payload,
        ArchiveMetadata(
            period=period,
            source=source,
            source_url="https://www.sec.gov/files/test_form345.zip",
            sha256=(
                manifest_sha256
                if manifest_sha256 is not None
                else hashlib.sha256(payload).hexdigest()
            ),
            validation_status=validation_status,
            file_size_bytes=(
                declared_size if declared_size is not None else len(payload)
            ),
        ),
    )
    return archive


def _rewrite_manifest(archive_dir: Path, target_period: str, **changes) -> None:
    path = archive_dir / f"{target_period}.json"
    data = json.loads(path.read_text())
    data.update(changes)
    path.write_text(json.dumps(data, indent=2))


def _store_row(
    db_url: str,
    period: str = _PERIOD,
    *,
    checksum: str | None = "a" * 64,
    validation_status: str = "validated",
    archive_object_key: str | None = None,
    manifest_object_key: str | None = None,
    file_size_bytes: int | None = None,
    archive_format: str | None = None,
) -> None:
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id=period,
        source="SEC",
        source_reference="https://www.sec.gov/files/test_form345.zip",
        checksum=checksum,
        validation_status=validation_status,
        archive_object_key=archive_object_key,
        manifest_object_key=manifest_object_key,
        file_size_bytes=file_size_bytes,
        archive_format=archive_format,
    )


def _read_pointer_row(db_url: str, period: str = _PERIOD) -> dict:
    with connect(db_url) as connection:
        row = connection.execute(
            "SELECT archive_object_key, manifest_object_key, file_size_bytes, "
            "archive_format, checksum FROM provenance WHERE record_id = ?",
            (period,),
        ).fetchone()
    return dict(row)


def _make_case(
    tmp_path: Path,
    *,
    payload: bytes | None = None,
    checksum: str | None = None,
    expected_period: str = _PERIOD,
    **store_kwargs,
):
    db_url = f"sqlite:///{tmp_path / 'reconcile.db'}"
    initialize_database(db_url)
    payload = _build_zip() if payload is None else payload
    digest = hashlib.sha256(payload).hexdigest()
    archive_dir = tmp_path / "archive"
    archive = _put_archive(archive_dir, payload, expected_period)
    _store_row(
        db_url,
        expected_period,
        checksum=digest if checksum is None else checksum,
        **store_kwargs,
    )
    return db_url, archive, archive_dir, payload, digest


def _entry(report: dict, period: str = _PERIOD) -> dict:
    return next(r for r in report["periods"] if r["record_id"] == period)


def _all_periods() -> list[str]:
    periods = []
    for year in range(2006, 2027):
        for quarter in range(1, 5):
            period = f"{year}-Q{quarter}"
            if period <= "2026-Q3":
                periods.append(period)
    assert len(periods) == 83
    return periods


# ---------------------------------------------------------------------------
# Core report and read-only behavior
# ---------------------------------------------------------------------------


def test_dry_run_reports_verified_period_and_keeps_pointers_null(tmp_path) -> None:
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    db_url = f"sqlite:///{tmp_path / 'reconcile.db'}"
    initialize_database(db_url)
    archive = _put_archive(tmp_path / "archive", payload)
    _store_row(db_url, _PERIOD, checksum=digest)

    report = build_report(
        db_url,
        archive,
        backend_label="FilesystemSECArchive",
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
    )

    assert report["mode"] == "dry-run"
    assert report["overall_status"] == "PASS"
    assert report["totals"]["pending"] == 1
    assert report["totals"]["verified"] == 1
    assert report["totals"]["mismatched"] == 0
    assert report["totals"]["missing"] == 0
    assert report["totals"]["unable_to_verify"] == 0

    entry = report["periods"][0]
    for field in _REQUIRED_RESULT_FIELDS:
        assert field in entry, field
    assert entry["record_type"] == "dataset_period"
    assert entry["record_id"] == _PERIOD
    assert entry["source"] == "SEC"
    assert entry["period"] == _PERIOD
    assert entry["status"] == "verified"
    assert entry["can_populate"] is True
    assert entry["archive_object_key"].endswith(f"{_PERIOD}.zip")
    assert entry["zip_object_key"].endswith(f"{_PERIOD}.zip")
    assert entry["manifest_object_key"].endswith(f"{_PERIOD}.json")
    assert entry["file_size_bytes"] == len(payload)
    assert entry["archive_format"] == "zip"
    assert entry["manifest_period"] == _PERIOD
    assert entry["manifest_source"] == "SEC"
    assert entry["validation_status"] == "validated"
    assert entry["checksum_matches"] is True
    assert entry["size_matches"] is True
    assert entry["crc_valid"] is True
    assert entry["declared_file_size_bytes"] == len(payload)
    assert entry["actual_zip_bytes"] == len(payload)
    assert entry["actual_zip_sha256"] == digest

    # The report is machine-readable.
    json.dumps(report)

    # Nothing was written: the four pointer fields are still NULL.
    row = _read_pointer_row(db_url)
    assert row["archive_object_key"] is None
    assert row["manifest_object_key"] is None
    assert row["file_size_bytes"] is None
    assert row["archive_format"] is None
    assert row["checksum"] == digest


def test_all_83_records_accounted_and_two_complete_preserved(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'all83.db'}"
    initialize_database(db_url)
    periods = _all_periods()
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    for period in periods:
        _put_archive(archive_dir, payload, period)
        if period in {"2026-Q2", "2026-Q3"}:
            _store_row(
                db_url,
                period,
                checksum=digest,
                archive_object_key=f"{period}.zip",
                manifest_object_key=f"{period}.json",
                file_size_bytes=len(payload),
                archive_format="zip",
            )
        else:
            _store_row(db_url, period, checksum=digest)

    complete_before = {
        period: _read_pointer_row(db_url, period)
        for period in ("2026-Q2", "2026-Q3")
    }
    report = build_report(
        db_url, archive, backend_label="FilesystemSECArchive", expected_count=83
    )

    assert report["observed_provenance_count"] == 83
    assert report["expected_provenance_count"] == 83
    assert report["accounting"]["all_accounted_for"] is True
    assert report["overall_status"] == "PASS"
    assert len(report["periods"]) == 83
    assert [r["record_id"] for r in report["periods"]] == periods
    for entry in report["periods"]:
        for field in _REQUIRED_RESULT_FIELDS:
            assert field in entry, (entry["record_id"], field)

    totals = report["totals"]
    assert totals["complete_pointer_records"] == 2
    assert totals["incomplete_pointer_records"] == 81
    assert totals["verified_incomplete_records"] == 81
    assert totals["already_complete_verified"] == 2
    assert totals["existing_complete_failed"] == 0
    assert totals["existing_complete_preserved"] == 2
    assert totals["duplicate_record_id_count"] == 0
    assert totals["unexpected_provenance_row_count"] == 0
    assert totals["missing_checksum_count"] == 0

    for period in ("2026-Q2", "2026-Q3"):
        entry = _entry(report, period)
        assert entry["status"] == "already_complete_verified"
        assert entry["can_populate"] is False
        assert entry["pointer_complete"] is True
        assert entry["pointer_matches"] is True
        assert entry["existing_archive_object_key"] == f"{period}.zip"
        assert _read_pointer_row(db_url, period) == complete_before[period]

    for period in periods:
        if period in {"2026-Q2", "2026-Q3"}:
            continue
        entry = _entry(report, period)
        assert entry["status"] == "verified"
        assert entry["can_populate"] is True
        assert _read_pointer_row(db_url, period)["archive_object_key"] is None


def test_complete_record_pointer_mismatch_is_reported_and_preserved(tmp_path) -> None:
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    db_url = f"sqlite:///{tmp_path / 'complete.db'}"
    initialize_database(db_url)
    archive = _put_archive(tmp_path / "archive", payload)
    _store_row(
        db_url,
        _PERIOD,
        checksum=digest,
        archive_object_key="wrong.zip",
        manifest_object_key=f"{_PERIOD}.json",
        file_size_bytes=len(payload),
        archive_format="zip",
    )
    before = _read_pointer_row(db_url)

    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["can_populate"] is False
    assert entry["pointer_complete"] is True
    assert entry["pointer_matches"] is False
    assert "existing archive_object_key" in entry["detail"]
    assert report["totals"]["existing_complete_failed"] == 1
    assert report["overall_status"] == "FAIL"
    assert _read_pointer_row(db_url) == before


def test_missing_pointer_fields_are_classified_incomplete(tmp_path) -> None:
    db_url, archive, _, payload, digest = _make_case(
        tmp_path, archive_object_key="partial.zip"
    )
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["pointer_complete"] is False
    assert entry["status"] == "verified"
    assert entry["can_populate"] is True
    assert report["totals"]["incomplete_pointer_records"] == 1
    assert report["totals"]["complete_pointer_records"] == 0

    row = _read_pointer_row(db_url)
    assert row["archive_object_key"] == "partial.zip"
    assert row["manifest_object_key"] is None
    assert row["file_size_bytes"] is None
    assert row["archive_format"] is None


# ---------------------------------------------------------------------------
# Archive and verification failure cases
# ---------------------------------------------------------------------------


def test_missing_zip_reports_missing(tmp_path) -> None:
    db_url, archive, archive_dir, _, _ = _make_case(tmp_path)
    (archive_dir / f"{_PERIOD}.zip").unlink()
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "missing"
    assert entry["can_populate"] is False
    assert "ZIP" in entry["detail"] or "missing" in entry["detail"]
    assert report["totals"]["missing_records"] == 1
    assert report["overall_status"] == "PARTIAL"


def test_missing_manifest_reports_missing(tmp_path) -> None:
    db_url, archive, archive_dir, _, _ = _make_case(tmp_path)
    (archive_dir / f"{_PERIOD}.json").unlink()
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "missing"
    assert entry["can_populate"] is False
    assert "manifest" in entry["detail"].lower()
    assert report["overall_status"] == "PARTIAL"


def test_missing_zip_and_manifest_reports_missing(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'missing_both.db'}"
    initialize_database(db_url)
    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty_archive"))
    _store_row(db_url, checksum="a" * 64)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    assert _entry(report)["status"] == "missing"
    assert _entry(report)["can_populate"] is False
    assert report["totals"]["missing"] == 1


def test_wrong_manifest_period_is_mismatched(tmp_path) -> None:
    db_url, archive, archive_dir, _, _ = _make_case(tmp_path)
    _rewrite_manifest(archive_dir, _PERIOD, period="2024-Q2")
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["can_populate"] is False
    assert "manifest period" in entry["detail"]


def test_wrong_manifest_source_is_mismatched(tmp_path) -> None:
    db_url, archive, archive_dir, _, _ = _make_case(tmp_path)
    _rewrite_manifest(archive_dir, _PERIOD, source="FINRA")
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert "manifest source" in entry["detail"]


def test_wrong_manifest_validation_status_is_mismatched(tmp_path) -> None:
    db_url, archive, archive_dir, _, _ = _make_case(tmp_path)
    _rewrite_manifest(archive_dir, _PERIOD, validation_status="failed")
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert "validation_status" in entry["detail"]


def test_missing_provenance_checksum_is_mismatched(tmp_path) -> None:
    db_url, archive, _, _, _ = _make_case(tmp_path, checksum="")
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["can_populate"] is False
    assert entry["checksum_matches"] is False
    assert "checksum is missing" in entry["detail"]
    assert report["accounting"]["missing_checksum_record_ids"] == [_PERIOD]
    assert report["overall_status"] == "FAIL"
    assert report["totals"]["missing_checksum_count"] == 1


def test_malformed_provenance_checksum_is_mismatched(tmp_path) -> None:
    db_url, archive, _, _, _ = _make_case(tmp_path, checksum="not-a-checksum")
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert "malformed" in entry["detail"]
    assert entry["checksum_matches"] is False


def test_neon_checksum_mismatch_is_mismatched(tmp_path) -> None:
    db_url, archive, _, _, _ = _make_case(tmp_path, checksum="f" * 64)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["can_populate"] is False
    assert entry["checksum_matches"] is False
    assert "does not match" in entry["detail"]
    row = _read_pointer_row(db_url)
    assert row["archive_object_key"] is None
    assert row["checksum"] == "f" * 64


def test_manifest_checksum_mismatch_is_mismatched(tmp_path) -> None:
    db_url, archive, archive_dir, _, _ = _make_case(tmp_path)
    _rewrite_manifest(archive_dir, _PERIOD, sha256="0" * 64)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["manifest_checksum_matches"] is False
    assert entry["checksum_matches"] is False
    assert "manifest sha256" in entry["detail"]


def test_file_size_mismatch_is_mismatched(tmp_path) -> None:
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    db_url = f"sqlite:///{tmp_path / 'size.db'}"
    initialize_database(db_url)
    archive_dir = tmp_path / "archive"
    archive = _put_archive(archive_dir, payload)
    _rewrite_manifest(archive_dir, _PERIOD, file_size_bytes=len(payload) + 1)
    _store_row(db_url, checksum=digest)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["size_matches"] is False
    assert entry["can_populate"] is False
    assert "declared file_size_bytes" in entry["detail"]


def test_invalid_zip_is_mismatched(tmp_path) -> None:
    payload = b"this is not a zip file"
    db_url, archive, _, _, _ = _make_case(tmp_path, payload=payload)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["crc_valid"] is False
    assert entry["can_populate"] is False
    assert "not structurally valid" in entry["detail"]


def test_crc_failure_is_mismatched(tmp_path) -> None:
    payload = _build_bad_crc_zip()
    db_url, archive, _, _, _ = _make_case(tmp_path, payload=payload)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["crc_valid"] is False
    assert entry["can_populate"] is False
    assert "CRC" in entry["detail"] or "CRC" in entry["detail"].upper()


def test_empty_zip_is_mismatched(tmp_path) -> None:
    payload = _build_empty_zip()
    db_url, archive, _, _, _ = _make_case(tmp_path, payload=payload)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    entry = _entry(report)
    assert entry["status"] == "mismatched"
    assert entry["zip_entry_count"] == 0
    assert entry["can_populate"] is False
    assert "no entries" in entry["detail"]


def test_r2_read_failure_is_unable_to_verify(tmp_path, monkeypatch) -> None:
    db_url = f"sqlite:///{tmp_path / 'r2fail.db'}"
    initialize_database(db_url)
    _store_row(db_url, checksum="a" * 64)

    class _FailingBackend:
        def exists(self, period):
            raise ArchiveError("R2 read failed")

        def metadata(self, period):
            raise ArchiveError("R2 read failed")

        def get(self, period):
            raise ArchiveError("R2 read failed")

        def get_incomplete_zip(self, period):
            raise ArchiveError("R2 read failed")

    report = build_report(
        db_url,
        _FailingBackend(),
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FailingBackend",
    )
    entry = _entry(report)
    assert entry["status"] == "unable_to_verify"
    assert entry["can_populate"] is False
    assert "Archive read failed" in entry["detail"]
    assert report["totals"]["unable_to_verify_records"] == 1
    assert report["overall_status"] == "PARTIAL"


# ---------------------------------------------------------------------------
# Population accounting and JSON/artifact generation
# ---------------------------------------------------------------------------


def test_duplicate_record_ids_fail_accounting(tmp_path, monkeypatch) -> None:
    db_url, archive, _, payload, digest = _make_case(tmp_path)
    row = {
        "record_type": "dataset_period",
        "record_id": _PERIOD,
        "source": "SEC",
        "checksum": digest,
        "archive_object_key": None,
        "manifest_object_key": None,
        "file_size_bytes": None,
        "archive_format": None,
    }
    monkeypatch.setattr(mod, "load_provenance_rows", lambda *a, **k: [row, dict(row)])
    report = build_report(
        db_url,
        archive,
        expected_count=2,
        expected_period_start=_PERIOD,
        expected_period_end="2024-Q2",
        backend_label="FilesystemSECArchive"
    )
    assert report["accounting"]["duplicate_record_ids"] == [_PERIOD]
    assert report["accounting"]["all_accounted_for"] is False
    assert report["totals"]["duplicate_record_id_count"] == 1
    assert report["overall_status"] == "FAIL"


def test_unexpected_provenance_rows_fail_accounting(tmp_path) -> None:
    db_url, archive, _, payload, digest = _make_case(tmp_path)
    _store_row(db_url, "2024-Q2", checksum=digest)
    store_provenance(
        db_url,
        record_type="other_type",
        record_id="unexpected-1",
        source="SEC",
        source_reference="x",
        checksum=digest,
        validation_status="validated",
    )
    with connect(db_url) as connection:
        connection.execute(
            "UPDATE provenance SET source = 'OTHER' "
            "WHERE record_type = 'dataset_period' AND record_id = '2024-Q2'"
        )
        connection.commit()

    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive"
    )
    assert report["totals"]["total_sec_dataset_period_records"] == 1
    assert report["totals"]["unexpected_provenance_row_count"] == 2
    assert len(report["unexpected_provenance_rows"]) == 2
    ids = {row["record_id"] for row in report["unexpected_provenance_rows"]}
    assert ids == {"2024-Q2", "unexpected-1"}
    assert report["accounting"]["all_accounted_for"] is False
    assert report["overall_status"] == "FAIL"


def test_json_serialization_and_report_identities(tmp_path) -> None:
    db_url, archive, _, payload, digest = _make_case(tmp_path)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive",
        commit_sha="a" * 40,
        run_id="123456",
    )
    encoded = json.dumps(report)
    decoded = json.loads(encoded)
    assert decoded["repository_commit_sha"] == "a" * 40
    assert decoded["workflow_run_id"] == "123456"
    assert decoded["generated_at"]
    assert decoded["periods"][0]["record_type"] == "dataset_period"
    assert decoded["periods"][0]["record_id"] == _PERIOD
    assert decoded["periods"][0]["source"] == "SEC"


def test_main_writes_report_and_does_not_leak_secrets(
    tmp_path, monkeypatch, capsys
) -> None:
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    db_url = f"sqlite:///{tmp_path / 'main.db'}"
    initialize_database(db_url)
    archive = _put_archive(tmp_path / "archive", payload)
    _store_row(db_url, checksum=digest)
    secret_key = "RO-KEY-DO-NOT-PRINT-123"
    secret_value = "RO-SECRET-DO-NOT-PRINT-456"
    report_path = tmp_path / "reports" / "archive-pointer-reconciliation.json"

    monkeypatch.setenv("DATABASE_READ_ONLY_URL", db_url)
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", secret_key)
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", secret_value)
    monkeypatch.setenv("R2_BUCKET_NAME", "insider-trade-sec-archive")
    monkeypatch.setenv(
        "R2_ENDPOINT",
        "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
    )
    monkeypatch.setattr(mod, "preflight_check", lambda: {
        "r2_credential_mode": "configured_read_only_credential_pair",
        "database_url_mode": "read_only_url",
        "database_url_source": "DATABASE_READ_ONLY_URL",
    })
    monkeypatch.setattr(
        mod,
        "verify_read_only_database_role",
        lambda url: {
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
            "database_role_memberships_verified": True,
            "postgres_transaction_read_only_verified": True,
        },
    )
    monkeypatch.setattr(
        "scripts.verify_ingestion.build_archive_backend", lambda: archive
    )

    rc = mod.main(
        [
            "--json-output",
            str(report_path),
            "--expected-count",
            "1",
            "--expected-start",
            _PERIOD,
            "--expected-end",
            _PERIOD,
            "--commit-sha",
            "b" * 40,
            "--run-id",
            "98765",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 0
    assert report_path.exists()
    report = json.loads(report_path.read_text())
    assert report["overall_status"] == "PASS"
    assert report["self_check"]["result"] == "PASS"
    assert report["database_role_verification"]["database_role_verified"] is True
    assert report["database_role_verification"]["select_access_verified"] is True
    assert report["r2_target_verification"]["result"] == "verified"
    assert report["repository_commit_sha"] == "b" * 40
    assert report["workflow_run_id"] == "98765"
    combined = captured.out + captured.err + json.dumps(report)
    assert secret_key not in combined
    assert secret_value not in combined
    assert db_url not in combined


def test_main_role_failure_writes_blocked_report(
    tmp_path, monkeypatch, capsys
) -> None:
    report_path = tmp_path / "blocked-role.json"
    monkeypatch.setenv("DATABASE_READ_ONLY_URL", "postgresql://ro.example/db")
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("R2_BUCKET_NAME", "insider-trade-sec-archive")
    monkeypatch.setenv(
        "R2_ENDPOINT",
        "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
    )
    monkeypatch.setattr(mod, "preflight_check", lambda: {})
    monkeypatch.setattr(
        mod,
        "verify_read_only_database_role",
        lambda url: (_ for _ in ()).throw(
            mod.ReadOnlyDatabaseRoleError("Role holds write privileges: public.provenance:UPDATE.")
        ),
    )
    monkeypatch.setattr(
        "scripts.verify_ingestion.build_archive_backend",
        lambda: (_ for _ in ()).throw(AssertionError("archive must not be built")),
    )

    rc = mod.main(["--json-output", str(report_path), "--expected-count", "83"])
    captured = capsys.readouterr()
    assert rc == 1
    report = json.loads(report_path.read_text())
    assert report["overall_status"] == "BLOCKED"
    assert report["database_role_verification"]["result"] == "failed"
    assert report["periods"] == []
    assert "postgresql://" not in (captured.out + captured.err + json.dumps(report))


def test_main_database_read_failure_writes_blocked_report(
    tmp_path, monkeypatch, capsys
) -> None:
    report_path = tmp_path / "blocked-db.json"
    secret_url = "postgresql://user:super-secret@db.example/prod"
    monkeypatch.setenv("DATABASE_READ_ONLY_URL", secret_url)
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("R2_BUCKET_NAME", "insider-trade-sec-archive")
    monkeypatch.setenv(
        "R2_ENDPOINT",
        "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
    )
    monkeypatch.setattr(mod, "preflight_check", lambda: {})
    monkeypatch.setattr(
        mod,
        "verify_read_only_database_role",
        lambda url: {
            "database_role": "sec_archive_verify_ro",
            "database_role_verified": True,
        },
    )
    monkeypatch.setattr(
        "scripts.verify_ingestion.build_archive_backend",
        lambda: FilesystemSECArchive(base_path=str(tmp_path / "archive")),
    )

    def _boom(url):
        raise RuntimeError(f"connection failed for {url}")

    monkeypatch.setattr(mod, "connect", _boom)
    rc = mod.main(["--json-output", str(report_path), "--expected-count", "83"])
    captured = capsys.readouterr()
    assert rc == 1
    report = json.loads(report_path.read_text())
    assert report["overall_status"] == "BLOCKED"
    assert "Reconciliation could not read provenance" in report["blocking_reason"]
    combined = captured.out + captured.err + json.dumps(report)
    assert "super-secret" not in combined
    assert "postgresql://" not in combined


# ---------------------------------------------------------------------------
# Read-only guards and target checks
# ---------------------------------------------------------------------------


def test_self_check_passes() -> None:
    result = mod.run_self_check()
    assert result["result"] == "PASS"
    assert result["archive_guard_verified"] is True
    assert result["database_guard_verified"] is True
    assert mod.main(["--self-check"]) == 0


def test_read_only_database_guard_blocks_write_statements(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'guard.db'}"
    initialize_database(db_url)
    _store_row(db_url)
    connection = connect(db_url)
    guard = ReadOnlyDatabase(connection)
    try:
        row = guard.execute("SELECT record_id FROM provenance").fetchone()
        assert row["record_id"] == _PERIOD
        for sql in (
            "UPDATE provenance SET checksum = 'x'",
            "INSERT INTO provenance (record_type, record_id, source, retrieved_at, validation_status) "
            "VALUES ('dataset_period', 'x', 'SEC', 'now', 'validated')",
            "DELETE FROM provenance",
            "CREATE TABLE forbidden (id integer)",
            "ALTER TABLE provenance ADD COLUMN forbidden text",
            "DROP TABLE provenance",
            "TRUNCATE TABLE provenance",
        ):
            with pytest.raises(DatabaseWriteBlockedError):
                guard.execute(sql)
        with pytest.raises(DatabaseWriteBlockedError):
            guard.commit()
    finally:
        guard.close()

    # The row is unchanged.
    assert _read_pointer_row(db_url)["archive_object_key"] is None


def test_r2_target_validation_requires_exact_target() -> None:
    env = {
        "R2_BUCKET_NAME": "insider-trade-sec-archive",
        "R2_ENDPOINT": "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
        "SEC_ARCHIVE_BUCKET": "insider-trade-sec-archive",
        "SEC_ARCHIVE_ENDPOINT_URL": "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
    }
    assert validate_r2_target(env)["result"] == "verified"

    wrong_bucket = dict(env, R2_BUCKET_NAME="other-bucket")
    assert validate_r2_target(wrong_bucket)["result"] == "failed"
    assert validate_r2_target(wrong_bucket)["bucket_matches"] is False

    wrong_endpoint = dict(env, R2_ENDPOINT="https://example.com")
    assert validate_r2_target(wrong_endpoint)["result"] == "failed"
    assert validate_r2_target(wrong_endpoint)["endpoint_matches"] is False


def test_workflow_is_manual_read_only_and_pinned() -> None:
    workflow = Path(
        ".github/workflows/archive-pointer-reconciliation-readonly.yml"
    ).read_text()
    assert "workflow_dispatch:" in workflow
    assert "confirm_read_only:" in workflow
    assert '!= "READ_ONLY"' in workflow
    assert "permissions:\n  contents: read" in workflow
    assert 'python-version: "3.12"' in workflow
    assert "timeout-minutes:" in workflow
    assert "secrets.DATABASE_READ_ONLY_URL" in workflow
    assert "secrets.R2_READ_ONLY_ACCESS_KEY_ID" in workflow
    assert "secrets.R2_READ_ONLY_SECRET_ACCESS_KEY" in workflow
    assert "secrets.R2_BUCKET_NAME" in workflow
    assert "secrets.R2_ENDPOINT" in workflow
    assert "secrets.R2_ACCESS_KEY_ID" not in workflow
    assert "secrets.R2_SECRET_ACCESS_KEY" not in workflow
    assert "secrets.DATABASE_URL }}" not in workflow
    assert "insider-trade-sec-archive" in workflow
    assert (
        "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com"
        in workflow
    )
    assert "name: archive-pointer-reconciliation-report" in workflow
    assert "retention-days:" in workflow
    for line in workflow.splitlines():
        stripped = line.strip()
        if stripped.startswith("uses:"):
            assert re.search(r"@[0-9a-f]{40}(?:\s|#|$)", stripped), stripped
    assert "set -x" not in workflow
    assert "set +x" in workflow
    assert "env |" not in workflow


# ---------------------------------------------------------------------------
# Exact expected-period coverage (Finding A)
# ---------------------------------------------------------------------------


def _row(
    period: str,
    checksum: str = "a" * 64,
    *,
    validation_status: object = "validated",
    record_type: str = "dataset_period",
    source: str = "SEC",
    **overrides,
) -> dict:
    row = {
        "record_type": record_type,
        "record_id": period,
        "source": source,
        "source_reference": "https://www.sec.gov/files/test_form345.zip",
        "retrieved_at": "2026-01-01T00:00:00+00:00",
        "checksum": checksum,
        "validation_status": validation_status,
        "archive_object_key": None,
        "manifest_object_key": None,
        "file_size_bytes": None,
        "archive_format": None,
    }
    row.update(overrides)
    return row


def _validated_single_archive(tmp_path: Path, periods: list[str]):
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    for period in periods:
        _put_archive(archive_dir, payload, period)
    return archive, digest


def _single_report(rows, archive, *, expected_start="2024-Q1", expected_end="2024-Q1"):
    expected_count = 1 if expected_start == expected_end else None
    expected_periods = mod.generate_expected_periods(expected_start, expected_end)
    return mod.build_report_from_rows(
        rows,
        archive,
        backend_label="FilesystemSECArchive",
        expected_count=(
            len(expected_periods) if expected_count is None else expected_count
        ),
        expected_period_start=expected_start,
        expected_period_end=expected_end,
    )


def test_expected_coverage_all_83_periods_pass(tmp_path) -> None:
    periods = mod.generate_expected_periods("2006-Q1", "2026-Q3")
    assert periods == _all_periods()
    assert len(periods) == 83
    db_url = f"sqlite:///{tmp_path / 'coverage83.db'}"
    initialize_database(db_url)
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    for period in periods:
        _put_archive(archive_dir, payload, period)
        _store_row(db_url, period, checksum=digest)

    report = build_report(
        db_url, archive, backend_label="FilesystemSECArchive", expected_count=83
    )
    assert report["overall_status"] == "PASS"
    assert report["expected_period_count"] == 83
    assert report["observed_record_count"] == 83
    assert report["unique_normalized_period_count"] == 83
    assert report["missing_periods"] == []
    assert report["unexpected_periods"] == []
    assert report["invalid_period_ids"] == []
    assert report["duplicate_normalized_period_ids"] == []
    assert report["period_coverage"]["result"] == "pass"
    totals = report["totals"]
    assert totals["observed_record_count"] == 83
    assert totals["unique_normalized_period_count"] == 83
    assert totals["expected_period_count"] == 83
    assert totals["missing_period_count"] == 0
    assert totals["unexpected_period_count"] == 0
    assert totals["invalid_period_id_count"] == 0
    assert totals["duplicate_normalized_period_id_count"] == 0


def test_expected_coverage_missing_quarter_fails_and_names_it(tmp_path) -> None:
    archive, digest = _validated_single_archive(tmp_path, ["2024-Q1", "2024-Q2", "2024-Q4"])
    rows = [_row(period, checksum=digest) for period in ("2024-Q1", "2024-Q2", "2024-Q4")]
    report = _single_report(rows, archive, expected_start="2024-Q1", expected_end="2024-Q4")
    assert report["missing_periods"] == ["2024-Q3"]
    assert report["unexpected_periods"] == []
    assert report["period_coverage"]["result"] == "fail"
    assert report["totals"]["missing_period_count"] == 1
    assert report["overall_status"] == "FAIL"


def test_expected_coverage_unexpected_quarter_fails(tmp_path) -> None:
    archive, digest = _validated_single_archive(tmp_path, ["2024-Q1", "2024-Q2"])
    rows = [_row(period, checksum=digest) for period in ("2024-Q1", "2024-Q2")]
    report = _single_report(rows, archive)
    assert report["unexpected_periods"] == ["2024-Q2"]
    assert report["unexpected_period_records"][0]["period"] == "2024-Q2"
    assert report["unexpected_period_records"][0]["record_id"] == "2024-Q2"
    assert report["unexpected_period_records"][0]["source"] == "SEC"
    assert report["period_coverage"]["result"] == "fail"
    assert report["overall_status"] == "FAIL"


def test_expected_coverage_duplicate_exact_period_id_fails(tmp_path) -> None:
    archive, digest = _validated_single_archive(tmp_path, ["2024-Q1"])
    rows = [
        _row("2024-Q1", checksum=digest),
        _row("2024-Q1", checksum=digest),
    ]
    report = _single_report(rows, archive)
    assert "2024-Q1" in report["accounting"]["duplicate_record_ids"]
    assert report["duplicate_normalized_period_ids"] == ["2024-Q1"]
    assert report["observed_record_count"] == 2
    assert report["unique_normalized_period_count"] == 1
    assert report["period_coverage"]["result"] == "fail"
    assert report["overall_status"] == "FAIL"


def test_expected_coverage_normalized_duplicate_different_raw_ids_fails(tmp_path) -> None:
    archive, digest = _validated_single_archive(tmp_path, ["2024-Q1"])
    rows = [
        _row("2024-Q1", checksum=digest),
        _row("2024q1", checksum=digest),
    ]
    report = _single_report(rows, archive)
    assert report["duplicate_normalized_period_ids"] == ["2024-Q1"]
    details = report["duplicate_normalized_period_records"]
    assert details[0]["period"] == "2024-Q1"
    assert {item["record_id"] for item in details[0]["records"]} == {
        "2024-Q1",
        "2024q1",
    }
    assert report["accounting"]["duplicate_record_ids"] == []
    assert report["overall_status"] == "FAIL"
    # Raw record identity is preserved in every per-record result.
    assert {entry["record_id"] for entry in report["periods"]} == {
        "2024-Q1",
        "2024q1",
    }


def test_expected_coverage_invalid_quarter_identifier_fails(tmp_path) -> None:
    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty"))
    rows = [_row("2024-Q5")]
    report = _single_report(rows, archive)
    assert report["invalid_period_ids"] == ["2024-Q5"]
    assert report["invalid_period_records"][0]["record_id"] == "2024-Q5"
    assert report["invalid_period_records"][0]["record_type"] == "dataset_period"
    assert report["invalid_period_records"][0]["source"] == "SEC"
    assert report["missing_periods"] == ["2024-Q1"]
    entry = report["periods"][0]
    assert entry["period_valid"] is False
    assert entry["status"] == "mismatched"
    assert entry["can_populate"] is False
    assert "Invalid period identifier" in entry["detail"]
    assert report["period_coverage"]["result"] == "fail"
    assert report["overall_status"] == "FAIL"


def test_83_rows_with_one_missing_and_one_unexpected_period_fails(tmp_path) -> None:
    expected = mod.generate_expected_periods("2006-Q1", "2026-Q3")
    rows = [_row(period) for period in expected if period != "2024-Q2"]
    rows.append(_row("2027-Q1"))
    assert len(rows) == 83
    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty"))
    report = _single_report(rows, archive, expected_start="2006-Q1", expected_end="2026-Q3")
    assert report["observed_record_count"] == 83
    assert report["missing_periods"] == ["2024-Q2"]
    assert report["unexpected_periods"] == ["2027-Q1"]
    assert report["period_coverage"]["result"] == "fail"
    assert report["accounting"]["all_accounted_for"] is False
    assert report["overall_status"] == "FAIL"


def test_unexpected_provenance_row_type_or_source_cannot_pass(tmp_path) -> None:
    archive, digest = _validated_single_archive(tmp_path, ["2024-Q1"])
    rows = [
        _row("2024-Q1", checksum=digest),
        _row("unexpected-1", checksum=digest, record_type="other_type", source="SEC"),
        _row("2024-Q2", checksum=digest, source="OTHER"),
    ]
    report = _single_report(rows, archive)
    assert report["totals"]["unexpected_provenance_row_count"] == 2
    identities = {
        (item["record_type"], item["record_id"], item["source"])
        for item in report["unexpected_provenance_rows"]
    }
    assert identities == {
        ("other_type", "unexpected-1", "SEC"),
        ("dataset_period", "2024-Q2", "OTHER"),
    }
    assert report["accounting"]["all_accounted_for"] is False
    assert report["overall_status"] == "FAIL"


def test_expected_coverage_empty_result_set_fails_closed(tmp_path) -> None:
    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty"))
    report = _single_report([], archive)
    assert report["observed_record_count"] == 0
    assert report["missing_periods"] == ["2024-Q1"]
    assert report["periods"] == []
    assert report["period_coverage"]["result"] == "fail"
    assert report["accounting"]["all_accounted_for"] is False
    assert report["overall_status"] == "FAIL"


def test_json_report_preserves_coverage_failure_details(tmp_path) -> None:
    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty"))
    rows = [
        _row("2024-Q1"),
        _row("2024q1"),
        _row("2024-Q3"),
        _row("2027-Q1"),
        _row("bad-quarter"),
    ]
    report = _single_report(rows, archive, expected_start="2024-Q1", expected_end="2024-Q4")
    decoded = json.loads(json.dumps(report))
    assert decoded["missing_periods"] == ["2024-Q2", "2024-Q4"]
    assert decoded["unexpected_periods"] == ["2027-Q1"]
    assert decoded["invalid_period_ids"] == ["bad-quarter"]
    assert decoded["duplicate_normalized_period_ids"] == ["2024-Q1"]
    assert decoded["invalid_period_records"][0]["record_id"] == "bad-quarter"
    assert decoded["invalid_period_records"][0]["record_type"] == "dataset_period"
    assert decoded["invalid_period_records"][0]["source"] == "SEC"
    assert decoded["duplicate_normalized_period_records"][0]["records"][0][
        "record_type"
    ] == "dataset_period"
    assert decoded["period_coverage"]["missing_periods"] == [
        "2024-Q2",
        "2024-Q4",
    ]
    assert decoded["overall_status"] == "FAIL"


def test_expected_period_range_configuration_is_validated(tmp_path) -> None:
    assert mod.generate_expected_periods("2006-Q1", "2026-Q3") == _all_periods()
    for start, end in (
        ("2024-Q4", "2024-Q1"),
        ("2024-Q0", "2024-Q4"),
        ("bad", "2024-Q4"),
        ("2024-Q1", "2024-Q5"),
    ):
        result = mod.validate_expected_period_range(start, end)
        assert result["result"] == "failed"
        assert result["error"]
    mismatch = mod.validate_expected_period_range("2024-Q1", "2024-Q4", 3)
    assert mismatch["result"] == "failed"
    assert "does not match" in mismatch["error"]

    archive = FilesystemSECArchive(base_path=str(tmp_path / "empty"))
    report = _single_report([_row("2024-Q1")], archive)
    assert report["expected_period_start"] == "2024-Q1"


def test_invalid_expected_range_blocks_report(tmp_path, monkeypatch) -> None:
    report_path = tmp_path / "bad-range.json"
    monkeypatch.setenv("DATABASE_READ_ONLY_URL", "postgresql://ro.example/db")
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "ro-key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "ro-secret")
    monkeypatch.setenv("R2_BUCKET_NAME", "insider-trade-sec-archive")
    monkeypatch.setenv(
        "R2_ENDPOINT",
        "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com",
    )
    monkeypatch.setattr(
        mod, "preflight_check", lambda: (_ for _ in ()).throw(AssertionError("no access"))
    )
    rc = mod.main(
        [
            "--json-output",
            str(report_path),
            "--expected-start",
            "2024-Q4",
            "--expected-end",
            "2024-Q1",
            "--expected-count",
            "1",
        ]
    )
    assert rc == 1
    report = json.loads(report_path.read_text())
    assert report["overall_status"] == "BLOCKED"
    assert report["expected_period_range"]["result"] == "failed"
    assert "Expected period range configuration is invalid" in report["blocking_reason"]


# ---------------------------------------------------------------------------
# Neon provenance validation_status contract (Finding B)
# ---------------------------------------------------------------------------


def test_eligible_neon_validation_status_is_accepted(tmp_path) -> None:
    db_url, archive, _, payload, digest = _make_case(tmp_path)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive",
    )
    entry = _entry(report)
    assert entry["neon_validation_status"] == "validated"
    assert entry["neon_validation_status_normalized"] == "validated"
    assert entry["neon_validation_status_category"] == "eligible"
    assert entry["neon_validation_status_eligible"] is True
    assert entry["neon_validation_status_problem"] == ""
    assert entry["status"] == "verified"
    assert entry["can_populate"] is True


@pytest.mark.parametrize(
    "raw_status, expected_category",
    [
        (None, "missing"),
        ("", "empty"),
        ("   ", "empty"),
        ("unknown-status", "unknown"),
        ("failed", "failed"),
        ("invalid", "failed"),
        ("unvalidated", "ineligible"),
        (" Validated ", "malformed"),
        ("VALIDATED", "ineligible"),
    ],
)
def test_ineligible_neon_validation_statuses_never_populate(
    tmp_path, raw_status, expected_category
) -> None:
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    archive = _put_archive(tmp_path / "archive", payload)
    rows = [_row(_PERIOD, checksum=digest, validation_status=raw_status)]
    report = mod.build_report_from_rows(
        rows,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive",
    )
    entry = _entry(report)
    assert entry["neon_validation_status_category"] == expected_category
    assert entry["neon_validation_status_eligible"] is False
    assert entry["neon_validation_status_problem"]
    assert entry["status"] == "mismatched"
    assert entry["can_populate"] is False
    assert "provenance validation_status" in entry["detail"]
    assert report["totals"]["eligible_neon_validation_status_count"] == 0
    assert report["totals"]["ineligible_neon_validation_status_count"] == 1


def test_r2_manifest_validated_but_neon_status_invalid_cannot_populate(tmp_path) -> None:
    db_url, archive, _, payload, digest = _make_case(
        tmp_path, validation_status="failed"
    )
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive",
    )
    entry = _entry(report)
    assert entry["validation_status"] == "validated"
    assert entry["checksum_matches"] is True
    assert entry["crc_valid"] is True
    assert entry["neon_validation_status_eligible"] is False
    assert entry["can_populate"] is False
    assert entry["status"] == "mismatched"
    assert _read_pointer_row(db_url)["archive_object_key"] is None


def test_neon_status_eligible_but_r2_manifest_invalid_cannot_populate(tmp_path) -> None:
    db_url, archive, archive_dir, _, _ = _make_case(tmp_path)
    _rewrite_manifest(archive_dir, _PERIOD, validation_status="failed")
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive",
    )
    entry = _entry(report)
    assert entry["neon_validation_status_eligible"] is True
    assert entry["validation_status"] == "failed"
    assert entry["can_populate"] is False
    assert entry["status"] == "mismatched"


def test_both_statuses_eligible_but_checksum_mismatch_cannot_populate(tmp_path) -> None:
    db_url, archive, _, _, _ = _make_case(tmp_path, checksum="f" * 64)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive",
    )
    entry = _entry(report)
    assert entry["neon_validation_status_eligible"] is True
    assert entry["validation_status"] == "validated"
    assert entry["checksum_matches"] is False
    assert entry["can_populate"] is False
    assert entry["status"] == "mismatched"


def test_complete_pointer_with_invalid_neon_status_reports_and_preserves(tmp_path) -> None:
    payload = _build_zip()
    digest = hashlib.sha256(payload).hexdigest()
    db_url = f"sqlite:///{tmp_path / 'complete_bad_status.db'}"
    initialize_database(db_url)
    archive = _put_archive(tmp_path / "archive", payload)
    _store_row(
        db_url,
        _PERIOD,
        checksum=digest,
        validation_status="failed",
        archive_object_key=f"{_PERIOD}.zip",
        manifest_object_key=f"{_PERIOD}.json",
        file_size_bytes=len(payload),
        archive_format="zip",
    )
    before = _read_pointer_row(db_url)
    report = build_report(
        db_url,
        archive,
        expected_count=1,
        expected_period_start=_PERIOD,
        expected_period_end=_PERIOD,
        backend_label="FilesystemSECArchive",
    )
    entry = _entry(report)
    assert entry["pointer_complete"] is True
    assert entry["pointer_matches"] is True
    assert entry["neon_validation_status_category"] == "failed"
    assert entry["neon_validation_status_eligible"] is False
    assert entry["can_populate"] is False
    assert entry["status"] == "mismatched"
    assert "provenance validation_status" in entry["detail"]
    assert report["totals"]["existing_complete_failed"] == 1
    assert report["totals"]["existing_complete_preserved"] == 1
    assert report["overall_status"] == "FAIL"
    assert _read_pointer_row(db_url) == before
