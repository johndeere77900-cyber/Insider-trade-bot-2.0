"""Tests for quarter-aligned retention and R2-backed historical archive access."""

from __future__ import annotations

import hashlib
import io
import zipfile

import pytest

from archive.interface import ArchiveMetadata
from research.r2_historical_access import (
    HistoricalAccessError,
    verify_and_load_archive,
)
from storage.retention import compute_retention_boundary, last_complete_quarter


def _make_zip(payload: bytes = b"hello") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("entry.txt", payload)
    return buf.getvalue()


class FakeArchiveBackend:
    def __init__(self, *, period, meta, zip_bytes, raise_on=None):
        self._period = period
        self._meta = meta
        self._zip = zip_bytes
        self.raise_on = raise_on

    def metadata(self, period):
        if self.raise_on == "metadata":
            raise RuntimeError("boom")
        return self._meta

    def zip_object_key(self, period):
        return f"sec-archives/{period}.zip"

    def manifest_object_key(self, period):
        return f"sec-archives/{period}.json"

    def get(self, period):
        if self.raise_on == "get":
            raise RuntimeError("boom")
        return self._zip


def _meta_for(period, zip_bytes, *, source="SEC", status="validated"):
    return ArchiveMetadata(
        period=period,
        source=source,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2025-01-01T00:00:00+00:00",
        archive_path=f"sec-archives/{period}.zip",
        validation_status=status,
        file_size_bytes=len(zip_bytes),
    )


# ---------------------------------------------------------------- retention


def test_last_complete_quarter_before_quarter_end():
    assert last_complete_quarter("2025-01-15") == "2024-Q4"
    assert last_complete_quarter("2025-03-31") == "2025-Q1"


def test_last_complete_quarter_after_quarter_end():
    assert last_complete_quarter("2025-04-01") == "2025-Q1"
    assert last_complete_quarter("2025-07-15") == "2025-Q2"


def test_retention_boundary_default_eight_quarters():
    # reference date 2026-09-30 => last complete 2026-Q3, retain 8 quarters
    b = compute_retention_boundary("2026-09-30")
    assert b.last_complete_quarter == "2026-Q3"
    assert b.neon_retain_through == "2026-Q3"
    assert b.neon_retain_from == "2024-Q4"
    assert b.r2_only_before == "2024-Q3"
    assert len(b.neon_quarters) == 8
    assert b.neon_quarters[0] == "2024-Q4"
    assert b.neon_quarters[-1] == "2026-Q3"


def test_retention_boundary_r2_only_quarters_from_all_quarters():
    all_qs = ["2023-Q4", "2024-Q1", "2024-Q2", "2024-Q3", "2024-Q4", "2025-Q1", "2026-Q3"]
    b = compute_retention_boundary("2026-09-30", all_quarters=all_qs)
    assert b.r2_only_quarters == ("2023-Q4", "2024-Q1", "2024-Q2", "2024-Q3")


def test_retention_validation():
    with pytest.raises(ValueError):
        compute_retention_boundary("2025-01-01", retention_quarters=0)


# ---------------------------------------------------------------- r2 historical access


def test_verify_and_load_archive_success():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    va = verify_and_load_archive(backend, "2024-q3")
    assert va.period == "2024-Q3"
    assert va.sha256 == hashlib.sha256(zb).hexdigest()
    assert va.file_size_bytes == len(zb)
    assert va.zip_entry_count == 1
    assert va.zip_bytes == zb


def test_verify_and_load_archive_expected_sha_and_size():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    va = verify_and_load_archive(backend, "2024-Q3", expected_sha256=meta.sha256, expected_size=len(zb))
    assert va.period == "2024-Q3"


def test_verify_and_load_archive_metadata_failure():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb, raise_on="metadata")
    with pytest.raises(HistoricalAccessError, match="manifest not found"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_period_mismatch():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    meta.period = "2024-Q2"
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="manifest period mismatch"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_source_mismatch():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb, source="OTHER")
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="unexpected manifest source"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_status_mismatch():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb, status="pending")
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="manifest not validated"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_size_mismatch():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    meta.file_size_bytes = len(zb) + 5
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="size mismatch"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_checksum_mismatch():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    meta.sha256 = "0" * 64
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="checksum mismatch"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_retrieval_failure():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb, raise_on="get")
    with pytest.raises(HistoricalAccessError, match="archive retrieval failed"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_corrupt_zip():
    zb = b"not a zip"
    # size/sha must match the bad bytes for earlier checks to pass
    meta = ArchiveMetadata(
        period="2024-Q3",
        source="SEC",
        sha256=hashlib.sha256(zb).hexdigest(),
        retrieved_at="2025-01-01T00:00:00+00:00",
        archive_path="sec-archives/2024-Q3.zip",
        validation_status="validated",
        file_size_bytes=len(zb),
    )
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_expected_sha_mismatch():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="expected checksum mismatch"):
        verify_and_load_archive(backend, "2024-Q3", expected_sha256="1" * 64)


def test_verify_and_load_archive_expected_size_mismatch():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="expected size mismatch"):
        verify_and_load_archive(backend, "2024-Q3", expected_size=len(zb) + 1)


def test_verify_and_load_archive_empty_period():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="period is required"):
        verify_and_load_archive(backend, "")


def test_verify_and_load_archive_missing_sha():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    meta.sha256 = ""
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="manifest sha256 is missing"):
        verify_and_load_archive(backend, "2024-Q3")


def test_verify_and_load_archive_invalid_size():
    zb = _make_zip()
    meta = _meta_for("2024-Q3", zb)
    meta.file_size_bytes = 0
    backend = FakeArchiveBackend(period="2024-Q3", meta=meta, zip_bytes=zb)
    with pytest.raises(HistoricalAccessError, match="manifest file size is invalid"):
        verify_and_load_archive(backend, "2024-Q3")
