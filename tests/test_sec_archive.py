"""
Unit tests for provider-agnostic immutable SEC quarterly dataset archive.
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
    ArchiveExistsError,
    ArchiveIntegrityError,
    ArchiveMetadata,
    ArchiveNotFoundError,
    FilesystemSECArchive,
    S3SECArchive,
    get_archive_backend,
)


def create_dummy_zip(zip_path: str, content_map: dict[str, str]) -> None:
    with zipfile.ZipFile(zip_path, "w") as zf:
        for fname, data in content_map.items():
            zf.writestr(fname, data)


def build_manifest(period: str, sha256: str, size: int, **overrides) -> str:
    data = {
        "period": period,
        "source": "SEC",
        "source_url": "",
        "sha256": sha256,
        "retrieved_at": "2024-01-01T00:00:00+00:00",
        "archive_path": f"{period}.zip",
        "validation_status": "validated",
        "file_size_bytes": size,
    }
    data.update(overrides)
    return json.dumps(data)


def test_archive_put_and_get(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    zip_file = tmp_path / "test_2006Q1.zip"
    create_dummy_zip(str(zip_file), {"SUBMISSION.tsv": "ACCESSION_NUMBER\t12345"})

    meta = ArchiveMetadata(
        period="2006-Q1",
        source="SEC",
        source_url="https://sec.gov/test.zip",
    )

    saved_meta = archive.put("2006-Q1", str(zip_file), metadata=meta)

    assert archive.exists("2006-Q1")
    assert saved_meta.period == "2006-Q1"
    assert saved_meta.source == "SEC"
    assert len(saved_meta.sha256) == 64
    assert saved_meta.file_size_bytes > 0

    zip_bytes = archive.get("2006-Q1")
    assert len(zip_bytes) == saved_meta.file_size_bytes
    assert archive.checksum("2006-Q1") == saved_meta.sha256


def test_archive_idempotency_and_immutability(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    zip_file1 = tmp_path / "test1.zip"
    create_dummy_zip(str(zip_file1), {"SUBMISSION.tsv": "SAME_CONTENT"})

    saved_meta1 = archive.put("2006-Q1", str(zip_file1))

    # 1. Both exist with identical SHA-256 -> Idempotent success
    saved_meta2 = archive.put("2006-Q1", str(zip_file1))
    assert saved_meta1.sha256 == saved_meta2.sha256
    assert saved_meta2.archive_path == "2006-Q1.zip"

    # 2. Both exist with different SHA-256 -> ArchiveExistsError
    zip_file2 = tmp_path / "test2.zip"
    create_dummy_zip(str(zip_file2), {"SUBMISSION.tsv": "DIFFERENT_CONTENT"})

    with pytest.raises(ArchiveExistsError, match="already exists with different SHA-256"):
        archive.put("2006-Q1", str(zip_file2))

    # 3. ZIP exists but manifest missing -> Same SHA completes manifest safely
    zip_only_period = "2006-Q2"
    z_file = archive_dir / f"{zip_only_period}.zip"
    z_file.write_bytes(zip_file1.read_bytes())
    assert archive.is_incomplete(zip_only_period) is True

    m_completed = archive.put(zip_only_period, str(zip_file1))
    assert m_completed.period == zip_only_period
    assert archive.exists(zip_only_period) is True

    # 3b. Incomplete ZIP exists with DIFFERENT SHA -> Rejects with ArchiveExistsError (immutability)
    incomplete_diff_period = "2006-Q4"
    diff_zip_file = archive_dir / f"{incomplete_diff_period}.zip"
    diff_zip_file.write_bytes(zip_file1.read_bytes())
    assert archive.is_incomplete(incomplete_diff_period) is True

    with pytest.raises(ArchiveExistsError, match="Conflicting incomplete archives cannot be overwritten"):
        archive.put(incomplete_diff_period, str(zip_file2))

    # 4. Manifest exists but ZIP missing -> valid manifest with a differing SHA
    # rejects with ArchiveIntegrityError and preserves the manifest byte for byte.
    manifest_only_period = "2006-Q3"
    m_file = archive_dir / f"{manifest_only_period}.json"
    differing_manifest = build_manifest(
        manifest_only_period,
        hashlib.sha256(zip_file2.read_bytes()).hexdigest(),
        zip_file2.stat().st_size,
    )
    m_file.write_text(differing_manifest)
    assert archive.is_incomplete(manifest_only_period) is True

    with pytest.raises(ArchiveIntegrityError, match="does not match the incoming ZIP"):
        archive.put(manifest_only_period, str(zip_file1))

    assert m_file.exists() is True
    assert m_file.read_text() == differing_manifest
    assert not (archive_dir / f"{manifest_only_period}.zip").exists()

    # 4b. Manifest exists but ZIP missing -> valid manifest with matching SHA and
    # size safely restores only the ZIP; the manifest is never rewritten.
    m_matching_period = "2006-Q4"
    m_file_match = archive_dir / f"{m_matching_period}.json"
    matching_manifest = build_manifest(
        m_matching_period,
        saved_meta1.sha256,
        zip_file1.stat().st_size,
    )
    m_file_match.write_text(matching_manifest)

    m_recreated = archive.put(m_matching_period, str(zip_file1))
    assert m_recreated.period == m_matching_period
    assert archive.exists(m_matching_period) is True
    assert m_file_match.read_text() == matching_manifest


def test_archive_metadata_and_list(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    z1 = tmp_path / "q1.zip"
    z2 = tmp_path / "q2.zip"
    create_dummy_zip(str(z1), {"file": "1"})
    create_dummy_zip(str(z2), {"file": "2"})

    archive.put("2006-Q1", str(z1))
    archive.put("2006-Q2", str(z2))

    listed = archive.list()
    assert listed == ["2006-Q1", "2006-Q2"]

    meta1 = archive.metadata("2006-Q1")
    assert meta1.period == "2006-Q1"


def test_filesystem_get_incomplete_zip(tmp_path):
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    zip_file = tmp_path / "orphan.zip"
    create_dummy_zip(
        str(zip_file),
        {"SUBMISSION.tsv": "ORPHAN"},
    )

    orphan_path = archive_dir / "2006-Q1.zip"
    orphan_path.write_bytes(zip_file.read_bytes())

    assert archive.is_incomplete("2006-Q1") is True
    assert archive.get_incomplete_zip("2006-Q1") == zip_file.read_bytes()


def test_archive_missing_handling(tmp_path) -> None:
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))

    assert archive.exists("2099-Q4") is False

    with pytest.raises(ArchiveNotFoundError):
        archive.get("2099-Q4")

    with pytest.raises(ArchiveNotFoundError):
        archive.get_incomplete_zip("2099-Q4")

    with pytest.raises(ArchiveNotFoundError):
        archive.metadata("2099-Q4")

    with pytest.raises(ArchiveNotFoundError):
        archive.checksum("2099-Q4")


def test_archive_factory() -> None:
    backend_fs = get_archive_backend("filesystem", "data/archive")
    assert isinstance(backend_fs, FilesystemSECArchive)

    backend_s3 = get_archive_backend("s3", bucket="my-sec-bucket")
    assert isinstance(backend_s3, S3SECArchive)

    backend_obj = get_archive_backend("object_storage", bucket="my-sec-bucket")
    assert isinstance(backend_obj, S3SECArchive)

    with pytest.raises(ValueError, match="Unsupported archive backend type"):
        get_archive_backend("invalid_type")


def test_s3_archive_requires_bucket_config() -> None:
    s3_backend = S3SECArchive(bucket="")
    with pytest.raises(ArchiveError, match="requires bucket to be configured"):
        s3_backend.exists("2006-Q1")


def test_s3_archive_cases_a_through_f(tmp_path) -> None:
    # Verify cases A through F for S3/R2 archive backend
    store = {}
    fail_manifest_write = False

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
            nonlocal fail_manifest_write
            if fail_manifest_write and Key.endswith(".json"):
                raise ArchiveError("Simulated network failure on manifest upload")
            if kwargs.get("IfNoneMatch") == "*" and Key in store:
                raise Exception("PreconditionFailed 412")
            store[Key] = Body

        def delete_object(self, Bucket: str, Key: str):
            if Key in store:
                del store[Key]

        def get_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def get_paginator(self, operation_name: str):
            class MockPaginator:
                def paginate(self, Bucket: str, Prefix: str):
                    contents = [{"Key": k} for k in store.keys() if k.startswith(Prefix)]
                    return [{"Contents": contents}]
            return MockPaginator()

    mock_client = MockS3Client()
    s3_backend = S3SECArchive(bucket="insider-trade-sec-archive", prefix="sec-archives", s3_client=mock_client)

    z1 = tmp_path / "z1.zip"
    create_dummy_zip(str(z1), {"SUBMISSION.tsv": "DATA1"})

    # CASE A: Neither exists -> upload both ZIP and metadata
    period_a = "2006-Q1"
    meta_a = s3_backend.put(period_a, str(z1))
    assert s3_backend.exists(period_a) is True
    assert f"sec-archives/{period_a}.zip" in store
    assert f"sec-archives/{period_a}.json" in store

    # CASE B: Both exist and SHA matches -> idempotent return
    meta_b = s3_backend.put(period_a, str(z1))
    assert meta_b.sha256 == meta_a.sha256

    # CASE C: Both exist and SHA differs -> ArchiveExistsError
    z2 = tmp_path / "z2.zip"
    create_dummy_zip(str(z2), {"SUBMISSION.tsv": "DIFFERENT_DATA2"})
    with pytest.raises(ArchiveExistsError, match="already exists with different SHA-256"):
        s3_backend.put(period_a, str(z2))

    # CASE D: ZIP exists but metadata does not -> if SHA matches, completes manifest
    period_d = "2006-Q2"
    store[f"sec-archives/{period_d}.zip"] = z1.read_bytes()
    assert s3_backend.is_incomplete(period_d) is True
    assert s3_backend.get_incomplete_zip(period_d) == z1.read_bytes()
    meta_d = s3_backend.put(period_d, str(z1))
    assert meta_d.period == period_d
    assert s3_backend.exists(period_d) is True

    # Test missing ZIP raises ArchiveNotFoundError in get_incomplete_zip
    with pytest.raises(ArchiveNotFoundError):
        s3_backend.get_incomplete_zip("2099-Q4")

    # CASE E: Metadata exists but ZIP does not -> a valid manifest with a differing
    # SHA rejects with ArchiveIntegrityError, uploads no ZIP, and preserves the manifest.
    period_e = "2006-Q3"
    differing_manifest = build_manifest(
        period_e,
        hashlib.sha256(z2.read_bytes()).hexdigest(),
        z2.stat().st_size,
    ).encode("utf-8")
    store[f"sec-archives/{period_e}.json"] = differing_manifest
    assert s3_backend.is_incomplete(period_e) is True
    with pytest.raises(ArchiveIntegrityError, match="does not match the incoming ZIP"):
        s3_backend.put(period_e, str(z1))
    assert f"sec-archives/{period_e}.zip" not in store
    assert store[f"sec-archives/{period_e}.json"] == differing_manifest

    # CASE E2: Metadata exists but ZIP does not -> valid matching manifest restores
    # only the ZIP and is never rewritten.
    period_e2 = "2006-Q4"
    matching_meta_json = build_manifest(
        period_e2,
        meta_a.sha256,
        z1.stat().st_size,
    ).encode("utf-8")
    store[f"sec-archives/{period_e2}.json"] = matching_meta_json
    assert s3_backend.is_incomplete(period_e2) is True
    meta_e = s3_backend.put(period_e2, str(z1))
    assert meta_e.period == period_e2
    assert s3_backend.exists(period_e2) is True
    assert store[f"sec-archives/{period_e2}.json"] == matching_meta_json

    # CASE F: ZIP upload succeeds but metadata upload fails -> next retry completes manifest safely
    period_f = "2007-Q1"
    fail_manifest_write = True
    with pytest.raises(ArchiveError, match="Simulated network failure"):
        s3_backend.put(period_f, str(z1))

    # ZIP was uploaded before manifest failure occurred
    assert f"sec-archives/{period_f}.zip" in store
    assert f"sec-archives/{period_f}.json" not in store
    assert s3_backend.is_incomplete(period_f) is True

    # On next retry, put with matching SHA completes manifest safely
    fail_manifest_write = False
    meta_f = s3_backend.put(period_f, str(z1))
    assert meta_f.period == period_f
    assert s3_backend.exists(period_f) is True


def test_s3_manifest_concurrency_and_immutability_races(tmp_path) -> None:
    """
    Genuinely exercise the conditional manifest write put_object(..., IfNoneMatch="*").

    A competing writer creates the manifest AFTER the initial existence check but
    BEFORE our conditional manifest write, so the conditional write itself returns
    HTTP 412 (PreconditionFailed). Covered:
    A. Same SHA-256 race -> returns existing metadata, original manifest unchanged
    B. Different SHA-256 race -> ArchiveIntegrityError, original manifest unchanged
    C. Non-412 storage failure on the manifest write -> ArchiveError
    D. Existing complete archive with different bytes cannot be overwritten
    """
    import hashlib

    store = {}

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class RacingS3Client:
        def __init__(self) -> None:
            self.manifest_conditional_writes = 0
            self.inject_manifest_before_write = None
            self.fail_manifest_write = False

        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if Key.endswith(".json") and kwargs.get("IfNoneMatch") == "*":
                self.manifest_conditional_writes += 1
                if self.fail_manifest_write:
                    raise Exception("500 Internal Server Error")
                # Competing writer wins the race between our initial existence
                # check and this conditional manifest write.
                if self.inject_manifest_before_write is not None:
                    store[Key] = self.inject_manifest_before_write
                    self.inject_manifest_before_write = None
                if Key in store:
                    raise Exception("PreconditionFailed 412")
                store[Key] = Body
                return {}

            if kwargs.get("IfNoneMatch") == "*" and Key in store:
                raise Exception("PreconditionFailed 412")
            store[Key] = Body
            return {}

        def get_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

    racing_client = RacingS3Client()
    s3_backend = S3SECArchive(bucket="insider-trade-sec-archive", prefix="sec-archives", s3_client=racing_client)

    z_file1 = tmp_path / "race_same.zip"
    create_dummy_zip(str(z_file1), {"data.tsv": "RACE_SAME_SHA"})
    z1_sha = hashlib.sha256(z_file1.read_bytes()).hexdigest()

    z_file2 = tmp_path / "race_diff.zip"
    create_dummy_zip(str(z_file2), {"data.tsv": "RACE_DIFFERENT_SHA"})

    # CASE A: same SHA-256 race -> idempotent success, original manifest preserved
    same_period = "2024-Q1"
    competing_same = build_manifest(
        same_period,
        z1_sha,
        z_file1.stat().st_size,
        archive_path=f"sec-archives/{same_period}.zip",
    ).encode("utf-8")
    racing_client.inject_manifest_before_write = competing_same

    meta_same = s3_backend.put(same_period, str(z_file1))

    # The conditional manifest write was genuinely attempted and hit the 412 race.
    assert racing_client.manifest_conditional_writes == 1
    assert meta_same.sha256 == z1_sha
    # The competing manifest is preserved byte-for-byte; it is not overwritten.
    assert store[f"sec-archives/{same_period}.json"] == competing_same
    # ZIP/manifest pair stays consistent after the race.
    stored_zip_sha = hashlib.sha256(store[f"sec-archives/{same_period}.zip"]).hexdigest()
    stored_manifest_sha = json.loads(store[f"sec-archives/{same_period}.json"])["sha256"]
    assert stored_zip_sha == stored_manifest_sha == z1_sha
    assert s3_backend.exists(same_period) is True

    # CASE B: different SHA-256 race -> ArchiveExistsError, manifest untouched
    diff_period = "2024-Q2"
    competing_diff = json.dumps(
        {"period": diff_period, "source": "SEC", "sha256": "0" * 64, "validation_status": "validated"}
    ).encode("utf-8")
    racing_client.inject_manifest_before_write = competing_diff

    with pytest.raises(ArchiveIntegrityError, match="does not match the incoming ZIP"):
        s3_backend.put(diff_period, str(z_file2))

    assert store[f"sec-archives/{diff_period}.json"] == competing_diff
    assert json.loads(store[f"sec-archives/{diff_period}.json"])["sha256"] == "0" * 64

    # CASE C: non-412 storage failure on the manifest write -> ArchiveError
    err_period = "2024-Q3"
    racing_client.fail_manifest_write = True
    with pytest.raises(ArchiveError, match="500 Internal Server Error"):
        s3_backend.put(err_period, str(z_file1))
    racing_client.fail_manifest_write = False
    # ZIP exists, manifest does not: the pair is left recoverable, never half-overwritten.
    assert s3_backend.is_incomplete(err_period) is True

    # CASE D: existing complete archive cannot be overwritten with different bytes
    with pytest.raises(ArchiveExistsError, match="already exists with different SHA-256"):
        s3_backend.put(same_period, str(z_file2))
    assert store[f"sec-archives/{same_period}.json"] == competing_same
    assert s3_backend.metadata(same_period).sha256 == z1_sha


def test_s3_strict_error_classification(tmp_path) -> None:
    # Test that 403 / AccessDenied or network errors raise ArchiveError and are NOT converted to missing object
    class MockErrorS3Client:
        def head_object(self, Bucket: str, Key: str):
            raise Exception("403 AccessDenied")

    mock_client = MockErrorS3Client()
    s3_backend = S3SECArchive(bucket="insider-trade-sec-archive", s3_client=mock_client)

    with pytest.raises(ArchiveError, match="403 AccessDenied"):
        s3_backend.exists("2006-Q1")


def test_s3_archive_configuration_environment_wiring(monkeypatch) -> None:
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", "env-bucket")
    monkeypatch.setenv("SEC_ARCHIVE_PREFIX", "custom-prefix")
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", "https://account.r2.cloudflarestorage.com")
    monkeypatch.setenv("AWS_REGION", "auto")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key123")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret456")

    archive = S3SECArchive()
    assert archive.bucket == "env-bucket"
    assert archive.prefix == "custom-prefix/"
    assert archive._endpoint_url == "https://account.r2.cloudflarestorage.com"
    assert archive._region_name == "auto"
    assert archive._aws_access_key_id == "key123"
    assert archive._aws_secret_access_key == "secret456"


def make_corrupt_crc_zip_bytes() -> bytes:
    """Return a ZIP with a valid central directory but corrupted entry data."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000009-24-000001\n")
    data = bytearray(buf.getvalue())
    payload = b"ACCESSION_NUMBER"
    offset = data.find(payload)
    assert offset > 0
    data[offset] ^= 0xFF
    payload = bytes(data)
    # The ZIP structure is still recognizable, so is_zipfile() alone accepts it.
    assert zipfile.is_zipfile(io.BytesIO(payload)) is True
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        assert zf.testzip() == "SUBMISSION.tsv"
    return payload


def make_unsupported_compression_zip_bytes() -> bytes:
    """Return a ZIP with a valid central directory but an unsupported compression method."""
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
    # The ZIP structure is still recognizable, so is_zipfile() alone accepts it.
    assert zipfile.is_zipfile(io.BytesIO(payload)) is True
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        assert zf.namelist() == ["SUBMISSION.tsv"]
    with pytest.raises(NotImplementedError):
        with zipfile.ZipFile(io.BytesIO(payload)) as zf:
            zf.testzip()
    return payload

def test_filesystem_orphan_zip_with_bad_crc_creates_no_manifest(tmp_path) -> None:
    """Filesystem ZIP-only recovery rejects a CRC-corrupt orphan and preserves it."""
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    period = "2006-Q1"

    corrupt = make_corrupt_crc_zip_bytes()
    orphan = archive_dir / f"{period}.zip"
    orphan.write_bytes(corrupt)

    valid = tmp_path / "incoming.zip"
    create_dummy_zip(str(valid), {"SUBMISSION.tsv": "SAME_CONTENT"})

    with pytest.raises(ArchiveIntegrityError, match="CRC check failed"):
        archive.put(period, str(valid))

    assert orphan.read_bytes() == corrupt
    assert (archive_dir / f"{period}.json").exists() is False
    assert archive.exists(period) is False


def test_s3_orphan_zip_with_bad_crc_creates_no_manifest(tmp_path) -> None:
    """S3 ZIP-only recovery rejects a CRC-corrupt orphan and preserves it."""
    period = "2006-Q1"
    corrupt = make_corrupt_crc_zip_bytes()
    store = {f"sec-archives/{period}.zip": corrupt}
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

    backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=MockS3Client())

    valid = tmp_path / "incoming.zip"
    create_dummy_zip(str(valid), {"SUBMISSION.tsv": "SAME_CONTENT"})

    with pytest.raises(ArchiveIntegrityError, match="CRC check failed"):
        backend.put(period, str(valid))

    assert store[f"sec-archives/{period}.zip"] == corrupt
    assert f"sec-archives/{period}.json" not in store
    assert deletes == []
    assert backend.exists(period) is False


def test_unsupported_compression_zip_is_structurally_recognizable() -> None:
    payload = make_unsupported_compression_zip_bytes()
    assert zipfile.is_zipfile(io.BytesIO(payload)) is True
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        assert zf.namelist() == ["SUBMISSION.tsv"]
    with pytest.raises(NotImplementedError):
        with zipfile.ZipFile(io.BytesIO(payload)) as zf:
            zf.testzip()


def test_validate_zip_bytes_for_recovery_unsupported_compression() -> None:
    from archive import ArchiveIntegrityError, validate_zip_bytes_for_recovery

    payload = make_unsupported_compression_zip_bytes()
    with pytest.raises(ArchiveIntegrityError, match="invalid or unreadable ZIP") as exc_info:
        validate_zip_bytes_for_recovery(payload, "2006-Q1")
    assert isinstance(exc_info.value.__cause__, NotImplementedError)
    msg = str(exc_info.value)
    assert "ZIP object is preserved" in msg
    assert "no manifest was created" in msg
    assert "no SEC download was started" in msg


def test_filesystem_orphan_zip_with_unsupported_compression_creates_no_manifest(tmp_path) -> None:
    """Filesystem ZIP-only recovery rejects an unsupported-compression orphan and preserves it."""
    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    period = "2006-Q1"

    corrupt = make_unsupported_compression_zip_bytes()
    orphan = archive_dir / f"{period}.zip"
    orphan.write_bytes(corrupt)

    valid = tmp_path / "incoming.zip"
    create_dummy_zip(str(valid), {"SUBMISSION.tsv": "SAME_CONTENT"})

    with pytest.raises(ArchiveIntegrityError, match="invalid or unreadable ZIP"):
        archive.put(period, str(valid))

    assert orphan.read_bytes() == corrupt
    assert (archive_dir / f"{period}.json").exists() is False
    assert archive.exists(period) is False


def test_s3_orphan_zip_with_unsupported_compression_creates_no_manifest(tmp_path) -> None:
    """S3 ZIP-only recovery rejects an unsupported-compression orphan and preserves it."""
    period = "2006-Q1"
    corrupt = make_unsupported_compression_zip_bytes()
    store = {f"sec-archives/{period}.zip": corrupt}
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

    backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=MockS3Client())

    valid = tmp_path / "incoming.zip"
    create_dummy_zip(str(valid), {"SUBMISSION.tsv": "SAME_CONTENT"})

    with pytest.raises(ArchiveIntegrityError, match="invalid or unreadable ZIP"):
        backend.put(period, str(valid))

    assert store[f"sec-archives/{period}.zip"] == corrupt
    assert f"sec-archives/{period}.json" not in store
    assert deletes == []
    assert backend.exists(period) is False


def test_s3_concurrent_zip_race_corrupt_raises_integrity_error(tmp_path) -> None:
    """A competing worker's CRC-corrupt ZIP surfaced via the 412 race aborts with integrity error."""
    period = "2006-Q1"
    corrupt = make_corrupt_crc_zip_bytes()
    store = {}
    deletes = []

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class RacingClient:
        def __init__(self) -> None:
            self.zip_conditional_writes = 0

        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if Key.endswith(".zip") and kwargs.get("IfNoneMatch") == "*":
                self.zip_conditional_writes += 1
                store[Key] = corrupt
                raise Exception("PreconditionFailed 412")
            if kwargs.get("IfNoneMatch") == "*" and Key in store:
                raise Exception("PreconditionFailed 412")
            store[Key] = Body
            return {}

        def get_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def delete_object(self, Bucket: str, Key: str):
            deletes.append(Key)
            store.pop(Key, None)

    client = RacingClient()
    backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=client)

    valid = tmp_path / "incoming.zip"
    create_dummy_zip(str(valid), {"SUBMISSION.tsv": "SAME_CONTENT"})

    with pytest.raises(ArchiveIntegrityError, match="invalid or unreadable ZIP"):
        backend.put(period, str(valid))

    assert client.zip_conditional_writes == 1
    assert store[f"sec-archives/{period}.zip"] == corrupt
    assert f"sec-archives/{period}.json" not in store
    assert deletes == []
    assert backend.exists(period) is False


def test_s3_concurrent_corrupt_zip_with_matching_manifest_rejects_before_return(tmp_path) -> None:
    """A 412 race validates the competing ZIP before accepting a matching manifest."""
    period = "2006-Q1"
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"

    corrupt = make_corrupt_crc_zip_bytes()
    corrupt_sha = hashlib.sha256(corrupt).hexdigest()
    competing_manifest = build_manifest(
        period,
        corrupt_sha,
        len(corrupt),
        archive_path=zip_key,
    ).encode("utf-8")

    store = {}
    deletes = []
    get_keys = []

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class RacingClient:
        def __init__(self) -> None:
            self.zip_conditional_writes = 0

        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if Key == zip_key and kwargs.get("IfNoneMatch") == "*":
                self.zip_conditional_writes += 1
                # The competing worker creates the corrupt ZIP and a manifest
                # whose SHA-256 matches those corrupt bytes.
                store[zip_key] = corrupt
                store[manifest_key] = competing_manifest
                raise Exception("PreconditionFailed 412")
            if kwargs.get("IfNoneMatch") == "*" and Key in store:
                raise Exception("PreconditionFailed 412")
            store[Key] = Body
            return {}

        def get_object(self, Bucket: str, Key: str):
            get_keys.append(Key)
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def delete_object(self, Bucket: str, Key: str):
            deletes.append(Key)
            store.pop(Key, None)

    client = RacingClient()
    backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=client)

    with pytest.raises(ArchiveIntegrityError, match="CRC check failed"):
        backend.put(period, corrupt)

    assert client.zip_conditional_writes == 1
    assert get_keys == [zip_key]
    assert store[zip_key] == corrupt
    assert store[manifest_key] == competing_manifest
    assert deletes == []


def test_s3_concurrent_valid_zip_with_matching_manifest_recovers(tmp_path) -> None:
    """A 412 race accepts a verified ZIP and validates its existing manifest."""
    period = "2006-Q1"
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"

    valid = tmp_path / "incoming.zip"
    create_dummy_zip(str(valid), {"SUBMISSION.tsv": "SAME_CONTENT"})
    valid_bytes = valid.read_bytes()
    valid_sha = hashlib.sha256(valid_bytes).hexdigest()
    competing_manifest = build_manifest(
        period,
        valid_sha,
        len(valid_bytes),
        archive_path=zip_key,
    ).encode("utf-8")

    store = {}
    deletes = []
    get_keys = []

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class RacingClient:
        def __init__(self) -> None:
            self.zip_conditional_writes = 0

        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if Key == zip_key and kwargs.get("IfNoneMatch") == "*":
                self.zip_conditional_writes += 1
                # The competing worker wins with the same valid bytes and manifest.
                store[zip_key] = valid_bytes
                store[manifest_key] = competing_manifest
                raise Exception("PreconditionFailed 412")
            if kwargs.get("IfNoneMatch") == "*" and Key in store:
                raise Exception("PreconditionFailed 412")
            store[Key] = Body
            return {}

        def get_object(self, Bucket: str, Key: str):
            get_keys.append(Key)
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def delete_object(self, Bucket: str, Key: str):
            deletes.append(Key)
            store.pop(Key, None)

    client = RacingClient()
    backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=client)

    meta = backend.put(period, str(valid))

    assert client.zip_conditional_writes == 1
    assert get_keys == [zip_key, manifest_key]
    assert meta.sha256 == valid_sha
    assert meta.period == period
    assert store[zip_key] == valid_bytes
    assert store[manifest_key] == competing_manifest
    assert deletes == []


def _build_manifest_412_race(store, deletes, get_keys, competing_manifest: bytes):
    """Return a backend whose conditional manifest write always hits a 412 race.

    The ZIP conditional write succeeds normally. The competing worker writes the
    given manifest bytes between our existence check and the manifest write.
    """

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class RacingClient:
        def __init__(self) -> None:
            self.manifest_conditional_writes = 0

        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if Key.endswith(".zip") and kwargs.get("IfNoneMatch") == "*":
                if Key in store:
                    raise Exception("PreconditionFailed 412")
                store[Key] = Body
                return {}
            if Key.endswith(".json") and kwargs.get("IfNoneMatch") == "*":
                self.manifest_conditional_writes += 1
                # The competing worker wins the race with this manifest.
                store[Key] = competing_manifest
                raise Exception("PreconditionFailed 412")
            store[Key] = Body
            return {}

        def get_object(self, Bucket: str, Key: str):
            get_keys.append(Key)
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def delete_object(self, Bucket: str, Key: str):
            deletes.append(Key)
            store.pop(Key, None)

    client = RacingClient()
    backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=client)
    return backend, client


def test_s3_manifest_412_race_incomplete_manifest_rejects(tmp_path) -> None:
    """A 412 race rejects a competing manifest with missing required metadata."""
    period = "2006-Q1"
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"

    incoming = tmp_path / "incoming.zip"
    create_dummy_zip(str(incoming), {"SUBMISSION.tsv": "SAME_CONTENT"})
    incoming_bytes = incoming.read_bytes()
    incoming_sha = hashlib.sha256(incoming_bytes).hexdigest()

    competing_manifest = json.dumps(
        {
            "period": period,
            "source": "SEC",
            "sha256": incoming_sha,
            "validation_status": "validated",
        }
    ).encode("utf-8")

    store, deletes, get_keys = {}, [], []
    backend, client = _build_manifest_412_race(
        store, deletes, get_keys, competing_manifest
    )

    with pytest.raises(ArchiveIntegrityError, match="retrieved_at"):
        backend.put(period, str(incoming))

    assert client.manifest_conditional_writes == 1
    assert store[zip_key] == incoming_bytes
    assert store[manifest_key] == competing_manifest
    assert deletes == []


def test_s3_manifest_412_race_wrong_period_rejects(tmp_path) -> None:
    """A 412 race rejects a competing manifest for a different period."""
    period = "2006-Q1"
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"

    incoming = tmp_path / "incoming.zip"
    create_dummy_zip(str(incoming), {"SUBMISSION.tsv": "SAME_CONTENT"})
    incoming_bytes = incoming.read_bytes()
    incoming_sha = hashlib.sha256(incoming_bytes).hexdigest()

    competing_manifest = build_manifest(
        "2005-Q4",
        incoming_sha,
        len(incoming_bytes),
        archive_path=zip_key,
    ).encode("utf-8")

    store, deletes, get_keys = {}, [], []
    backend, client = _build_manifest_412_race(
        store, deletes, get_keys, competing_manifest
    )

    with pytest.raises(ArchiveIntegrityError, match="does not match the requested period"):
        backend.put(period, str(incoming))

    assert client.manifest_conditional_writes == 1
    assert store[zip_key] == incoming_bytes
    assert store[manifest_key] == competing_manifest
    assert deletes == []


def test_s3_manifest_412_race_wrong_file_size_rejects(tmp_path) -> None:
    """A 412 race rejects a competing manifest with an incorrect file size."""
    period = "2006-Q1"
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"

    incoming = tmp_path / "incoming.zip"
    create_dummy_zip(str(incoming), {"SUBMISSION.tsv": "SAME_CONTENT"})
    incoming_bytes = incoming.read_bytes()
    incoming_sha = hashlib.sha256(incoming_bytes).hexdigest()

    competing_manifest = build_manifest(
        period,
        incoming_sha,
        len(incoming_bytes) + 1,
        archive_path=zip_key,
    ).encode("utf-8")

    store, deletes, get_keys = {}, [], []
    backend, client = _build_manifest_412_race(
        store, deletes, get_keys, competing_manifest
    )

    with pytest.raises(ArchiveIntegrityError, match="does not match the incoming ZIP size"):
        backend.put(period, str(incoming))

    assert client.manifest_conditional_writes == 1
    assert store[zip_key] == incoming_bytes
    assert store[manifest_key] == competing_manifest
    assert deletes == []


def test_s3_manifest_412_race_valid_manifest_recovers(tmp_path) -> None:
    """A 412 race returns metadata only after the competing manifest is fully validated."""
    period = "2006-Q1"
    zip_key = f"sec-archives/{period}.zip"
    manifest_key = f"sec-archives/{period}.json"

    incoming = tmp_path / "incoming.zip"
    create_dummy_zip(str(incoming), {"SUBMISSION.tsv": "SAME_CONTENT"})
    incoming_bytes = incoming.read_bytes()
    incoming_sha = hashlib.sha256(incoming_bytes).hexdigest()

    competing_manifest = build_manifest(
        period,
        incoming_sha,
        len(incoming_bytes),
        archive_path=zip_key,
    ).encode("utf-8")

    store, deletes, get_keys = {}, [], []
    backend, client = _build_manifest_412_race(
        store, deletes, get_keys, competing_manifest
    )

    meta = backend.put(period, str(incoming))

    assert client.manifest_conditional_writes == 1
    assert get_keys == [manifest_key, zip_key]
    assert meta.sha256 == incoming_sha
    assert meta.period == period
    assert meta.file_size_bytes == len(incoming_bytes)
    assert store[zip_key] == incoming_bytes
    assert store[manifest_key] == competing_manifest
    assert deletes == []


def test_s3_concurrent_zip_race_valid_same_content_recovers(tmp_path) -> None:
    """A competing worker's valid same-content ZIP surfaced via the 412 race recovers successfully."""
    period = "2006-Q1"
    valid = tmp_path / "incoming.zip"
    create_dummy_zip(str(valid), {"SUBMISSION.tsv": "SAME_CONTENT"})
    incoming_bytes = valid.read_bytes()
    incoming_sha = hashlib.sha256(incoming_bytes).hexdigest()

    store = {}
    deletes = []

    class MockBody:
        def __init__(self, content: bytes):
            self._content = content

        def read(self) -> bytes:
            return self._content

    class RacingClient:
        def __init__(self) -> None:
            self.zip_conditional_writes = 0
            self.manifest_conditional_writes = 0

        def head_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {}

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if Key.endswith(".zip") and kwargs.get("IfNoneMatch") == "*":
                self.zip_conditional_writes += 1
                store[Key] = incoming_bytes
                raise Exception("PreconditionFailed 412")
            if Key.endswith(".json") and kwargs.get("IfNoneMatch") == "*":
                self.manifest_conditional_writes += 1
                if Key in store:
                    raise Exception("PreconditionFailed 412")
                store[Key] = Body
                return {}
            if kwargs.get("IfNoneMatch") == "*" and Key in store:
                raise Exception("PreconditionFailed 412")
            store[Key] = Body
            return {}

        def get_object(self, Bucket: str, Key: str):
            if Key not in store:
                raise Exception("NotFound 404")
            return {"Body": MockBody(store[Key])}

        def delete_object(self, Bucket: str, Key: str):
            deletes.append(Key)
            store.pop(Key, None)

    client = RacingClient()
    backend = S3SECArchive(bucket="test-bucket", prefix="sec-archives", s3_client=client)

    meta = backend.put(period, str(valid))

    assert client.zip_conditional_writes == 1
    assert meta.sha256 == incoming_sha
    assert store[f"sec-archives/{period}.zip"] == incoming_bytes
    assert f"sec-archives/{period}.json" in store
    assert deletes == []
    assert backend.exists(period) is True


def test_s3_endpoint_url_valid_host_only_accepted() -> None:
    backend = S3SECArchive(
        bucket="bucket",
        endpoint_url="https://account.r2.cloudflarestorage.com",
    )

    assert backend._endpoint_url == "https://account.r2.cloudflarestorage.com"


def test_s3_endpoint_url_rejects_bucket_name_path_suffix() -> None:
    with pytest.raises(ArchiveError, match="path"):
        S3SECArchive(
            bucket="bucket",
            endpoint_url="https://account.r2.cloudflarestorage.com/bucket-name",
        )


def test_s3_endpoint_url_rejects_other_non_empty_paths() -> None:
    with pytest.raises(ArchiveError, match="path"):
        S3SECArchive(
            bucket="bucket",
            endpoint_url="https://account.r2.cloudflarestorage.com/sec-archives/",
        )


def test_s3_endpoint_url_rejects_query_strings() -> None:
    with pytest.raises(ArchiveError, match="query"):
        S3SECArchive(
            bucket="bucket",
            endpoint_url="https://account.r2.cloudflarestorage.com?bucket=bucket",
        )


def test_s3_endpoint_url_rejects_fragments() -> None:
    with pytest.raises(ArchiveError, match="fragment"):
        S3SECArchive(
            bucket="bucket",
            endpoint_url="https://account.r2.cloudflarestorage.com#fragment",
        )


def test_s3_endpoint_url_rejects_missing_hostname() -> None:
    with pytest.raises(ArchiveError, match="hostname"):
        S3SECArchive(bucket="bucket", endpoint_url="https:///bucket-name")


def test_s3_endpoint_url_rejects_invalid_format() -> None:
    with pytest.raises(ArchiveError):
        S3SECArchive(bucket="bucket", endpoint_url="not-a-url")

    with pytest.raises(ArchiveError):
        S3SECArchive(bucket="bucket", endpoint_url="http://account.r2.cloudflarestorage.com")

    with pytest.raises(ArchiveError):
        S3SECArchive(bucket="bucket", endpoint_url=123)  # type: ignore[arg-type]


def test_s3_endpoint_url_invalid_fails_before_network_request() -> None:
    class NoNetworkS3Client:
        def __getattr__(self, name: str) -> object:
            raise AssertionError(f"unexpected S3 client call: {name}")

    with pytest.raises(ArchiveError):
        S3SECArchive(
            bucket="bucket",
            endpoint_url="https://account.r2.cloudflarestorage.com/bucket-name",
            s3_client=NoNetworkS3Client(),
        )


def test_s3_endpoint_url_environment_value_is_validated(monkeypatch) -> None:
    monkeypatch.setenv(
        "SEC_ARCHIVE_ENDPOINT_URL",
        "https://account.r2.cloudflarestorage.com/bucket-name",
    )

    with pytest.raises(ArchiveError, match="path"):
        S3SECArchive(bucket="bucket")


def test_s3_backend_initialization_without_endpoint_remains_compatible() -> None:
    backend = S3SECArchive(bucket="bucket", s3_client=object())

    assert backend._endpoint_url is None
    assert backend.bucket == "bucket"


def test_s3_list_propagates_listing_failures() -> None:
    class FailingPaginator:
        def paginate(self, Bucket: str, Prefix: str):
            raise Exception("NoSuchKey The specified key does not exist.")

    class FailingS3Client:
        def get_paginator(self, operation_name: str) -> FailingPaginator:
            return FailingPaginator()

    backend = S3SECArchive(bucket="bucket", s3_client=FailingS3Client())

    with pytest.raises(ArchiveError, match="NoSuchKey"):
        backend.list()


def test_s3_endpoint_url_rejects_whitespace_only_strings() -> None:
    for endpoint in ("   ", "\t", "  \t  ", "\n"):
        with pytest.raises(ArchiveError):
            S3SECArchive(bucket="bucket", endpoint_url=endpoint)


def test_s3_endpoint_url_rejects_whitespace_only_environment_value(monkeypatch) -> None:
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", "   ")
    with pytest.raises(ArchiveError):
        S3SECArchive(bucket="bucket")


def test_s3_endpoint_url_rejects_malformed_ipv6_authority() -> None:
    for endpoint in ("https://[::1", "https://[::g]", "https://[", "https://[]"):
        with pytest.raises(ArchiveError):
            S3SECArchive(bucket="bucket", endpoint_url=endpoint)


def test_s3_endpoint_url_valid_host_only_https_accepted() -> None:
    for endpoint in (
        "https://account.r2.cloudflarestorage.com",
        "https://s3.amazonaws.com",
        "https://my-bucket.s3.us-east-1.amazonaws.com",
    ):
        backend = S3SECArchive(bucket="bucket", endpoint_url=endpoint)
        assert backend._endpoint_url == endpoint


def test_s3_endpoint_url_missing_preserves_aws_default_behavior() -> None:
    backend = S3SECArchive(bucket="bucket")
    assert not backend._endpoint_url
    backend2 = S3SECArchive(bucket="bucket", endpoint_url="")
    assert not backend2._endpoint_url


def test_s3_endpoint_url_missing_preserves_aws_default_environment(monkeypatch) -> None:
    monkeypatch.delenv("SEC_ARCHIVE_ENDPOINT_URL", raising=False)
    backend = S3SECArchive(bucket="bucket")
    assert not backend._endpoint_url


def test_s3_endpoint_url_invalid_fails_before_s3_client_creation(monkeypatch) -> None:
    import boto3

    calls = {"count": 0}

    def fake_client(*args: object, **kwargs: object) -> object:
        calls["count"] += 1
        raise AssertionError(
            "boto3.client must not be invoked for invalid endpoint configuration"
        )

    # Spy on the actual factory used by archive.s3 (boto3.client). If endpoint
    # validation were moved after client creation, this spy would be invoked and
    # the assertions below would fail.
    monkeypatch.setattr(boto3, "client", fake_client)

    invalid_endpoints = ("   ", "\t", "https://[::1", "https://example.com/bucket", "http://example.com", "not-a-url", 123)
    for endpoint in invalid_endpoints:
        with pytest.raises(ArchiveError) as exc_info:
            S3SECArchive(
                bucket="bucket",
                endpoint_url=endpoint,  # type: ignore[arg-type]
            )
        assert exc_info.type is ArchiveError

    assert calls["count"] == 0


def test_s3_endpoint_url_whitespace_and_ipv6_fail_before_network(monkeypatch) -> None:
    monkeypatch.setenv("SEC_ARCHIVE_ENDPOINT_URL", "https://[::1")

    class NoNetworkS3Client:
        def __getattr__(self, name: str) -> object:
            raise AssertionError(f"unexpected S3 client call: {name}")

    with pytest.raises(ArchiveError):
        S3SECArchive(bucket="bucket", s3_client=NoNetworkS3Client())
