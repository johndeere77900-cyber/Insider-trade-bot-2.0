"""Focused tests for normalized quarterly Parquet archives."""

from __future__ import annotations

import hashlib
import io
import json
import os
import zipfile

import pytest

from archive.normalized import (
    FilesystemNormalizedArchive,
    NormalizedArchiveError,
    NormalizedArchiveExistsError,
    NormalizedArchiveIntegrityError,
    NormalizedArchiveNotFoundError,
    build_normalized_parquet,
    export_period_to_normalized_archive,
    load_verified_normalized_archive_payload,
)
from archive.interface import ArchiveMetadata
from database.connection import connect, initialize_database
import threading

from research.research_data_access import (
    get_historical_transactions,
    get_normalized_historical_transactions,
    resolve_period_storage_location,
)


_PERIOD = "2006-Q1"
_SOURCE_URL = "https://www.sec.gov/files/2006q1_form345.zip"


def _build_zip(rows=None):
    if rows is None:
        rows = [{"ticker": "AAPL", "accession": "0000000001-06-000001"}]
    submission_lines = [
        "ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE"
    ]
    transaction_lines = [
        "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\t"
        "TRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\t"
        "DIRECT_INDIRECT_OWNERSHIP"
    ]
    for index, row in enumerate(rows):
        accession = row.get("accession", f"0000000001-06-00000{index}")
        submission_lines.append(
            "\t".join(
                [
                    accession,
                    row.get("cik", "0000320193"),
                    row.get("issuer", "Example Inc."),
                    row.get("ticker", "AAPL"),
                    row.get("filing_date", "2006-02-10"),
                ]
            )
        )
        transaction_lines.append(
            "\t".join(
                [
                    accession,
                    str(index + 1),
                    row.get("transaction_date", "2006-02-08"),
                    row.get("code", "P"),
                    "1000",
                    "50.0",
                    "A",
                    "D",
                ]
            )
        )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive_zip:
        archive_zip.writestr("SUBMISSION.tsv", "\n".join(submission_lines) + "\n")
        archive_zip.writestr("NONDERIV_TRANS.tsv", "\n".join(transaction_lines) + "\n")
    return buffer.getvalue()


def _manifest(zip_bytes):
    return ArchiveMetadata(
        period=_PERIOD,
        source="SEC",
        source_url=_SOURCE_URL,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path=f"{_PERIOD}.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )


def test_deterministic_output(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na1"))
    m1 = export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    # rebuild in separate dir
    na2 = FilesystemNormalizedArchive(base_path=str(tmp_path / "na2"))
    m2 = export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na2,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    b1 = na.get_parquet(_PERIOD)
    b2 = na2.get_parquet(_PERIOD)
    assert b1 == b2
    assert m1.parquet_sha256 == m2.parquet_sha256


def test_source_zip_checksum_mismatch_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    with pytest.raises(Exception):
        export_period_to_normalized_archive(
            _PERIOD, zip_bytes, meta, na,
            source_zip_object_key=f"{_PERIOD}.zip",
            source_zip_sha256="0" * 64,
            source_zip_size_bytes=len(zip_bytes),
            source_identity=_SOURCE_URL,
        )


def test_source_zip_size_mismatch_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    with pytest.raises(Exception):
        export_period_to_normalized_archive(
            _PERIOD, zip_bytes, meta, na,
            source_zip_object_key=f"{_PERIOD}.zip",
            source_zip_sha256=meta.sha256,
            source_zip_size_bytes=len(zip_bytes) + 1,
            source_identity=_SOURCE_URL,
        )


def test_duplicate_records_raises(tmp_path):
    rows = [
        {"accession": "dup-1", "ticker": "AAPL"},
        {"accession": "dup-1", "ticker": "MSFT"},
    ]
    zip_bytes = _build_zip(rows)
    # force same record_hash by same accession+sk? accession same and sk 1 vs 2 -> different hash actually.
    # Make identical accession and sk by using same index? Instead craft duplicate by same accession and sk=1 both.
    # Rebuild manually with same sk
    submission_lines = ["ACCESSION_NUMBER\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tFILING_DATE",
                       "dup-1\t0000320193\tExample Inc.\tAAPL\t2006-02-10",
                       "dup-1\t0000320193\tExample Inc.\tMSFT\t2006-02-10"]
    transaction_lines = ["ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tTRANS_DATE\tTRANS_CODE\tTRANS_SHARES\tTRANS_PRICEPERSHARE\tTRANS_ACQUIRED_DISP_CD\tDIRECT_INDIRECT_OWNERSHIP",
                        "dup-1\t1\t2006-02-08\tP\t1000\t50.0\tA\tD",
                        "dup-1\t1\t2006-02-09\tP\t1000\t50.0\tA\tD"]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("SUBMISSION.tsv", "\n".join(submission_lines) + "\n")
        z.writestr("NONDERIV_TRANS.tsv", "\n".join(transaction_lines) + "\n")
    zip_bytes = buf.getvalue()
    meta = _manifest(zip_bytes)
    # fix meta sha/size
    meta.sha256 = hashlib.sha256(zip_bytes).hexdigest()
    meta.file_size_bytes = len(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    with pytest.raises(Exception):
        export_period_to_normalized_archive(
            _PERIOD, zip_bytes, meta, na,
            source_zip_object_key=f"{_PERIOD}.zip",
            source_zip_sha256=meta.sha256,
            source_zip_size_bytes=len(zip_bytes),
            source_identity=_SOURCE_URL,
        )


def test_row_count_mismatch_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    m = export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    # tamper manifest row_count
    man_path = na._manifest_path(_PERIOD)
    with open(man_path) as f:
        d = json.load(f)
    d["row_count"] = 999
    with open(man_path, "w") as f:
        json.dump(d, f)
    with pytest.raises(NormalizedArchiveIntegrityError):
        load_verified_normalized_archive_payload(na, _PERIOD)


def test_parquet_checksum_mismatch_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    # tamper parquet
    p = na._parquet_path(_PERIOD)
    with open(p, "ab") as f:
        f.write(b"\x00")
    with pytest.raises(NormalizedArchiveIntegrityError):
        load_verified_normalized_archive_payload(na, _PERIOD)


def test_corrupt_parquet_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    p = na._parquet_path(_PERIOD)
    with open(p, "wb") as f:
        f.write(b"not a parquet")
    with pytest.raises(NormalizedArchiveIntegrityError):
        load_verified_normalized_archive_payload(na, _PERIOD)


def test_unsupported_schema_version_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    man_path = na._manifest_path(_PERIOD)
    with open(man_path) as f:
        d = json.load(f)
    d["normalized_schema_version"] = "999"
    with open(man_path, "w") as f:
        json.dump(d, f)
    with pytest.raises(NormalizedArchiveIntegrityError):
        load_verified_normalized_archive_payload(na, _PERIOD, normalized_schema_version="1")


def test_malformed_manifest_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    man_path = na._manifest_path(_PERIOD)
    with open(man_path, "w") as f:
        f.write("{bad json")
    with pytest.raises(Exception):
        load_verified_normalized_archive_payload(na, _PERIOD)


def test_conflicting_manifest_raises(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    # second export with different content (modify zip) should conflict
    zip_bytes2 = _build_zip([{"ticker": "MSFT"}])
    meta2 = _manifest(zip_bytes2)
    meta2.sha256 = hashlib.sha256(zip_bytes2).hexdigest()
    meta2.file_size_bytes = len(zip_bytes2)
    with pytest.raises(NormalizedArchiveExistsError):
        export_period_to_normalized_archive(
            _PERIOD, zip_bytes2, meta2, na,
            source_zip_object_key=f"{_PERIOD}.zip",
            source_zip_sha256=meta2.sha256,
            source_zip_size_bytes=len(zip_bytes2),
            source_identity=_SOURCE_URL,
        )


def test_idempotent_retry(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    m1 = export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    m2 = export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    assert m1.parquet_sha256 == m2.parquet_sha256


def test_partial_upload_incomplete(tmp_path):
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    # create only parquet file
    os.makedirs(na.base_path, exist_ok=True)
    with open(na._parquet_path(_PERIOD), "wb") as f:
        f.write(b"data")
    assert na.is_incomplete(_PERIOD) is True
    assert na.exists(_PERIOD) is False


def test_r2_only_retrieval(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    from archive.filesystem import FilesystemSECArchive
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    za.put(_PERIOD, zip_bytes, meta)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    db_url = f"sqlite:///{tmp_path}/db.sqlite"
    initialize_database(db_url)
    recs = get_normalized_historical_transactions(db_url, na, _PERIOD, _PERIOD, source_archive_backend=za)
    assert len(recs) == 1
    assert recs[0].ticker == "AAPL"


def test_zip_compatibility_fallback(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    # filesystem archive for zip
    from archive.filesystem import FilesystemSECArchive
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    za.put(_PERIOD, zip_bytes, meta)
    db_url = f"sqlite:///{tmp_path}/db2.sqlite"
    initialize_database(db_url)
    # no normalized backend -> falls back to zip
    recs = get_historical_transactions(db_url, za, _PERIOD, _PERIOD)
    assert len(recs) == 1


def test_cross_quarter_retention_boundary(tmp_path):
    # two periods
    for period in ["2006-Q1", "2006-Q2"]:
        rows = [{"ticker": "AAPL", "accession": f"acc-{period}"}]
        zip_bytes = _build_zip(rows)
        # adjust accession in zip? _build_zip uses provided
        meta = ArchiveMetadata(
            period=period, source="SEC", source_url=_SOURCE_URL,
            sha256=hashlib.sha256(zip_bytes).hexdigest(),
            retrieved_at="2026-12-01T00:00:00+00:00",
            archive_path=f"{period}.zip", validation_status="validated",
            file_size_bytes=len(zip_bytes),
        )
        from archive.filesystem import FilesystemSECArchive
        za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
        za.put(period, zip_bytes, meta)
    # just ensure no crash listing
    from archive.filesystem import FilesystemSECArchive
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    assert sorted(za.list()) == ["2006-Q1", "2006-Q2"]


def test_no_db_writes_during_retrieval(tmp_path):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    db_url = f"sqlite:///{tmp_path}/db3.sqlite"
    initialize_database(db_url)
    # count rows before/after
    with connect(db_url) as conn:
        before = conn.execute("SELECT COUNT(*) FROM insider_transactions").fetchone()[0]
    from archive.filesystem import FilesystemSECArchive
    za = FilesystemSECArchive(base_path=str(tmp_path / "za3"))
    za.put(_PERIOD, zip_bytes, meta)
    get_normalized_historical_transactions(db_url, na, _PERIOD, _PERIOD, source_archive_backend=za)
    with connect(db_url) as conn:
        after = conn.execute("SELECT COUNT(*) FROM insider_transactions").fetchone()[0]
    assert before == after == 0


# ---------------------------------------------------------------------------
# Additional coverage: cross-quarter ticker universe, S3 backend, fallback
# ---------------------------------------------------------------------------

import types

from research.ticker_universe import get_ticker_universe


def _export_period(tmp_path, period, ticker="AAPL"):
    rows = [{"ticker": ticker, "accession": f"acc-{period}"}]
    zip_bytes = _build_zip(rows)
    meta = ArchiveMetadata(
        period=period, source="SEC", source_url=_SOURCE_URL,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path=f"{period}.zip", validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    from archive.filesystem import FilesystemSECArchive
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    za.put(period, zip_bytes, meta)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        period, zip_bytes, meta, na,
        source_zip_object_key=f"{period}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    return za, na, zip_bytes


def test_ticker_universe_cross_quarter_normalized(tmp_path):
    za1, na1, _ = _export_period(tmp_path, "2006-Q1", "AAPL")
    za2, na2, _ = _export_period(tmp_path, "2006-Q2", "MSFT")
    # combine into single backends
    from archive.filesystem import FilesystemSECArchive
    from archive.normalized import FilesystemNormalizedArchive
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    # re-export both into same dirs by using existing? Instead use separate and pass first only for cross-quarter not needed.
    # Use a single normalized backend containing both periods:
    na_all = FilesystemNormalizedArchive(base_path=str(tmp_path / "na_all"))
    za_all = FilesystemSECArchive(base_path=str(tmp_path / "za_all"))
    for period, ticker in [("2006-Q1", "AAPL"), ("2006-Q2", "MSFT")]:
        rows = [{"ticker": ticker, "accession": f"acc-{period}"}]
        zip_bytes = _build_zip(rows)
        meta = ArchiveMetadata(
            period=period, source="SEC", source_url=_SOURCE_URL,
            sha256=hashlib.sha256(zip_bytes).hexdigest(),
            retrieved_at="2026-12-01T00:00:00+00:00",
            archive_path=f"{period}.zip", validation_status="validated",
            file_size_bytes=len(zip_bytes),
        )
        za_all.put(period, zip_bytes, meta)
        export_period_to_normalized_archive(
            period, zip_bytes, meta, na_all,
            source_zip_object_key=f"{period}.zip",
            source_zip_sha256=meta.sha256,
            source_zip_size_bytes=len(zip_bytes),
            source_identity=_SOURCE_URL,
        )
    db_url = f"sqlite:///{tmp_path}/tu.db"
    initialize_database(db_url)
    res = get_ticker_universe(
        db_url,
        "2006-01-01",
        "2006-06-30",
        archive_backend=za_all,
        normalized_archive_backend=na_all,
        reference_period="2006-Q2",
        retention_years=0,
    )
    assert "AAPL" in res.tickers
    assert "MSFT" in res.tickers


def test_retention_boundary_routing(tmp_path):
    na_all = FilesystemNormalizedArchive(base_path=str(tmp_path / "na_rb"))
    za_all = None
    from archive.filesystem import FilesystemSECArchive
    za_all = FilesystemSECArchive(base_path=str(tmp_path / "za_rb"))
    for period in ["2006-Q1", "2006-Q2"]:
        rows = [{"ticker": "AAPL", "accession": f"acc-{period}"}]
        zip_bytes = _build_zip(rows)
        meta = ArchiveMetadata(
            period=period, source="SEC", source_url=_SOURCE_URL,
            sha256=hashlib.sha256(zip_bytes).hexdigest(),
            retrieved_at="2026-12-01T00:00:00+00:00",
            archive_path=f"{period}.zip", validation_status="validated",
            file_size_bytes=len(zip_bytes),
        )
        za_all.put(period, zip_bytes, meta)
        export_period_to_normalized_archive(
            period, zip_bytes, meta, na_all,
            source_zip_object_key=f"{period}.zip",
            source_zip_sha256=meta.sha256,
            source_zip_size_bytes=len(zip_bytes),
            source_identity=_SOURCE_URL,
        )
    db_url = f"sqlite:///{tmp_path}/tu2.db"
    initialize_database(db_url)
    # reference_period such that 2006-Q1 outside retention (0 years) -> R2
    res = get_ticker_universe(
        db_url, "2006-01-01", "2006-03-31",
        archive_backend=za_all, normalized_archive_backend=na_all,
        reference_period="2006-Q2", retention_years=0,
    )
    assert res.unique_ticker_count >= 1


# ---- Fake S3 client for backend tests ----

class FakeS3Client:
    def __init__(self):
        self.store = {}
        self.fail_head = False
        self.fail_get = False
        self._lock = threading.Lock()

    def head_object(self, Bucket, Key):
        if self.fail_head:
            raise RuntimeError("network error")
        if Key not in self.store:
            raise Exception("404 NoSuchKey")
        return {"ContentLength": len(self.store[Key])}

    def get_object(self, Bucket, Key):
        if self.fail_get:
            raise RuntimeError("network error")
        if Key not in self.store:
            raise Exception("404 NoSuchKey")
        body = io.BytesIO(self.store[Key])
        return {"Body": body}

    def put_object(self, Bucket, Key, Body, IfNoneMatch=None):
        with self._lock:
            if IfNoneMatch == "*" and Key in self.store:
                raise Exception("412 PreconditionFailed")
            data = Body if isinstance(Body, (bytes, bytearray)) else Body.read() if hasattr(Body, "read") else bytes(Body)
            self.store[Key] = bytes(data)
            return {}

    def get_paginator(self, name):
        client = self

        class P:
            def paginate(self, Bucket, Prefix):
                keys = [k for k in client.store if k.startswith(Prefix)]
                yield {"Contents": [{"Key": k} for k in keys]}

        return P()


def _is_404(exc):
    return "404" in str(exc) or "NoSuchKey" in str(exc)


# monkeypatch _is_not_found_exception in normalized module? It imports from s3. We'll patch archive.normalized._is_not_found_exception? It uses imported function. Instead patch archive.s3._is_not_found_exception.
import archive.s3 as _s3mod
_s3mod._is_not_found_exception = _is_404
import archive.normalized as _normmod
_normmod._is_not_found_exception = _is_404


def test_s3_conditional_create_and_conflict(tmp_path):
    client = FakeS3Client()
    from archive.normalized import S3NormalizedArchive
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    from archive.normalized import build_normalized_parquet
    parquet_bytes, manifest = build_normalized_parquet(
        _PERIOD, zip_bytes, meta,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    m1 = backend.put(_PERIOD, parquet_bytes, manifest)
    assert backend.exists(_PERIOD)
    # retry same content -> idempotent via exists check in export not here; put conflict on parquet
    with pytest.raises(Exception):
        backend.put(_PERIOD, parquet_bytes + b"\x00", manifest)


def test_s3_incomplete_pair(tmp_path):
    client = FakeS3Client()
    from archive.normalized import S3NormalizedArchive
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    # only parquet
    client.store[f"sec-archives/normalized/{_PERIOD}.parquet"] = b"data"
    assert backend.is_incomplete(_PERIOD) is True
    assert backend.exists(_PERIOD) is False


def test_s3_permission_error_not_missing(tmp_path):
    client = FakeS3Client()
    client.fail_head = True
    from archive.normalized import S3NormalizedArchive
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    with pytest.raises(Exception) as ei:
        backend.exists(_PERIOD)
    assert "network" in str(ei.value).lower() or "error" in str(ei.value).lower()


def test_zip_fallback_only_missing_normalized(tmp_path):
    # normalized backend missing -> ZIP fallback used in get_historical_transactions
    from archive.filesystem import FilesystemSECArchive
    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    za.put(_PERIOD, zip_bytes, meta)
    db_url = f"sqlite:///{tmp_path}/dbfb.sqlite"
    initialize_database(db_url)
    from archive.normalized import FilesystemNormalizedArchive
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na_empty"))
    # no normalized object
    recs = get_historical_transactions(db_url, za, _PERIOD, _PERIOD, normalized_archive_backend=na)
    assert len(recs) == 1
    # if normalized exists but corrupt, should propagate, not fallback
    na2 = FilesystemNormalizedArchive(base_path=str(tmp_path / "na2"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na2,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    # corrupt parquet
    with open(na2._parquet_path(_PERIOD), "wb") as f:
        f.write(b"bad")
    with pytest.raises(Exception):
        get_historical_transactions(db_url, za, _PERIOD, _PERIOD, normalized_archive_backend=na2)


# Negative manifest field tests
def test_negative_missing_manifest_fields():
    from archive.normalized import NormalizedArchiveManifest
    base = {
        "period": _PERIOD,
        "manifest_format": "normalized-parquet-manifest",
        "manifest_version": "1",
        "source": "SEC",
        "source_identity": _SOURCE_URL,
        "source_zip_object_key": f"{_PERIOD}.zip",
        "source_zip_sha256": "a" * 64,
        "source_zip_size_bytes": 10,
        "parser_version": "sec-bulk-parser-1",
        "normalized_schema_version": "1",
        "parquet_object_key": f"{_PERIOD}.parquet",
        "parquet_sha256": "b" * 64,
        "parquet_size_bytes": 10,
        "parquet_compression": "zstd",
        "row_count": 1,
        "schema_fields": ["x"],
        "record_identity_verified": True,
        "record_identity_verification": "passed",
        "created_at": "2026-12-01T00:00:00+00:00",
    }
    # baseline parses
    NormalizedArchiveManifest.from_dict(base)

    required = list(base.keys())
    for key in required:
        d = dict(base)
        del d[key]
        with pytest.raises(ValueError, match=f"missing required field '{key}'"):
            NormalizedArchiveManifest.from_dict(d)

    # invalid types
    for key, bad in [
        ("source_zip_size_bytes", "ten"),
        ("parquet_size_bytes", "ten"),
        ("row_count", "one"),
        ("record_identity_verified", "true"),
        ("schema_fields", "x"),
        ("created_at", 123),
    ]:
        d = dict(base)
        d[key] = bad
        with pytest.raises(ValueError):
            NormalizedArchiveManifest.from_dict(d)


def test_integrity_failure_no_fallback_ticker_universe(tmp_path):
    # normalized exists but load raises integrity error -> propagate
    from archive.filesystem import FilesystemSECArchive
    na_all = FilesystemNormalizedArchive(base_path=str(tmp_path / "na_i"))
    za_all = FilesystemSECArchive(base_path=str(tmp_path / "za_i"))
    rows = [{"ticker": "AAPL", "accession": "acc-2006-Q1"}]
    zip_bytes = _build_zip(rows)
    meta = ArchiveMetadata(
        period="2006-Q1", source="SEC", source_url=_SOURCE_URL,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path="2006-Q1.zip", validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    za_all.put("2006-Q1", zip_bytes, meta)
    export_period_to_normalized_archive(
        "2006-Q1", zip_bytes, meta, na_all,
        source_zip_object_key="2006-Q1.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    # corrupt normalized
    with open(na_all._parquet_path("2006-Q1"), "wb") as f:
        f.write(b"bad")
    db_url = f"sqlite:///{tmp_path}/tu3.db"
    initialize_database(db_url)
    with pytest.raises(Exception):
        get_ticker_universe(
            db_url, "2006-01-01", "2006-03-31",
            archive_backend=za_all, normalized_archive_backend=na_all,
            reference_period="2006-Q1", retention_years=0,
        )


# ---------------------------------------------------------------------------
# Manifest-only incomplete-pair read tests
# ---------------------------------------------------------------------------

def test_filesystem_manifest_only_incomplete_reads(tmp_path):
    from archive.normalized import NormalizedArchiveIntegrityError

    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    os.makedirs(na.base_path, exist_ok=True)
    # manifest only
    with open(na._manifest_path(_PERIOD), "w", encoding="utf-8") as f:
        f.write("{}")

    assert na.is_incomplete(_PERIOD) is True
    assert na.exists(_PERIOD) is False
    with pytest.raises(NormalizedArchiveIntegrityError):
        na.get_parquet(_PERIOD)
    with pytest.raises(NormalizedArchiveIntegrityError):
        na.get_manifest(_PERIOD)


def test_s3_manifest_only_incomplete_reads():
    from archive.normalized import NormalizedArchiveIntegrityError, S3NormalizedArchive

    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    client.store[f"sec-archives/normalized/{_PERIOD}.json"] = b"{}"

    assert backend.is_incomplete(_PERIOD) is True
    assert backend.exists(_PERIOD) is False
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.get_parquet(_PERIOD)
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.get_manifest(_PERIOD)


# ---------------------------------------------------------------------------
# Deterministic filesystem publication tests
# ---------------------------------------------------------------------------

def _build_parquet_and_manifest(tmp_path, period=_PERIOD):
    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    meta.sha256 = hashlib.sha256(zip_bytes).hexdigest()
    meta.file_size_bytes = len(zip_bytes)
    from archive.normalized import build_normalized_parquet

    parquet_bytes, manifest = build_normalized_parquet(
        period,
        zip_bytes,
        meta,
        source_zip_object_key=f"{period}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    return zip_bytes, meta, parquet_bytes, manifest


def test_filesystem_concurrent_identical_publication(tmp_path):
    from archive.normalized import NormalizedArchiveExistsError

    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))

    barrier = threading.Barrier(8)
    errors = []

    def worker():
        barrier.wait()
        try:
            na.put(_PERIOD, parquet_bytes, manifest)
        except Exception as exc:  # pragma: no cover - should not happen
            errors.append(type(exc).__name__)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert na.exists(_PERIOD) is True


def test_filesystem_controlled_identical_publication_interleaving(tmp_path, monkeypatch):
    from archive.normalized import NormalizedArchiveIntegrityError

    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))

    original_link = os.link
    first_done = threading.Event()

    def controlled_link(src, dst):
        # Simulate a slow first (Parquet) publication to force overlap attempts.
        result = original_link(src, dst)
        # Identify Parquet link by destination suffix.
        if str(dst).endswith(".parquet"):
            first_done.set()
            # Give the other publisher a chance to observe/attempt publication.
            time.sleep(0.05)
        return result

    import time

    monkeypatch.setattr("os.link", controlled_link)

    barrier = threading.Barrier(4)
    errors = []

    def worker():
        barrier.wait()
        try:
            na.put(_PERIOD, parquet_bytes, manifest)
        except Exception as exc:
            errors.append(type(exc).__name__)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == [], errors
    assert na.exists(_PERIOD) is True
    # Readers never see a partially published archive as complete.
    assert na.get_parquet(_PERIOD) == parquet_bytes
    import hashlib

    assert na.get_manifest(_PERIOD).parquet_sha256 == hashlib.sha256(parquet_bytes).hexdigest()


def test_filesystem_concurrent_conflicting_provenance(tmp_path):
    from archive.normalized import NormalizedArchiveExistsError, NormalizedArchiveManifest

    _zip_bytes, _meta, parquet_bytes, manifest_a = _build_parquet_and_manifest(tmp_path)
    conflicting_dict = manifest_a.to_dict()
    conflicting_dict["source_zip_sha256"] = "b" * 64
    conflicting_dict["parquet_object_key"] = f"{_PERIOD}.parquet"
    conflicting_dict["created_at"] = "2026-12-02T00:00:00+00:00"
    manifest_b = NormalizedArchiveManifest.from_dict(conflicting_dict)

    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))

    barrier = threading.Barrier(2)
    outcomes = {}

    def worker(label, manifest):
        barrier.wait()
        try:
            na.put(_PERIOD, parquet_bytes, manifest)
            outcomes[label] = "ok"
        except NormalizedArchiveExistsError:
            outcomes[label] = "conflict"
        except Exception as exc:  # pragma: no cover
            outcomes[label] = type(exc).__name__

    threads = [
        threading.Thread(target=worker, args=("a", manifest_a)),
        threading.Thread(target=worker, args=("b", manifest_b)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(outcomes.values()) == ["conflict", "ok"]
    winning = na.get_manifest(_PERIOD)
    assert winning.source_zip_sha256 in {
        manifest_a.source_zip_sha256,
        manifest_b.source_zip_sha256,
    }
    assert na.get_parquet(_PERIOD) == parquet_bytes
    # The losing provenance did not overwrite the winner.
    assert winning.source_zip_sha256 != (
        manifest_b.source_zip_sha256
        if outcomes["a"] == "ok"
        else manifest_a.source_zip_sha256
    )


def test_filesystem_interruption_after_parquet_before_manifest(tmp_path):
    from archive.normalized import NormalizedArchiveIntegrityError

    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    os.makedirs(na.base_path, exist_ok=True)
    with open(na._parquet_path(_PERIOD), "wb") as f:
        f.write(parquet_bytes)

    assert na.is_incomplete(_PERIOD) is True
    assert na.exists(_PERIOD) is False

    with pytest.raises(NormalizedArchiveIntegrityError):
        na.get_parquet(_PERIOD)
    with pytest.raises(NormalizedArchiveIntegrityError):
        na.get_manifest(_PERIOD)
    with pytest.raises(NormalizedArchiveIntegrityError):
        na.put(_PERIOD, parquet_bytes, manifest)


def test_filesystem_real_interruption_after_parquet_before_manifest(tmp_path, monkeypatch):
    from archive.normalized import NormalizedArchiveIntegrityError

    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))

    original_link = os.link
    call_count = {"n": 0}

    def failing_link(src, dst):
        call_count["n"] += 1
        # First link (Parquet) succeeds; second (manifest) fails.
        if call_count["n"] == 2:
            raise RuntimeError("injected interruption")
        return original_link(src, dst)

    monkeypatch.setattr("os.link", failing_link)

    with pytest.raises(NormalizedArchiveIntegrityError):
        na.put(_PERIOD, parquet_bytes, manifest)

    # Parquet landed, manifest did not.
    assert os.path.exists(na._parquet_path(_PERIOD))
    assert not os.path.exists(na._manifest_path(_PERIOD))
    assert na.is_incomplete(_PERIOD) is True
    assert na.exists(_PERIOD) is False

    with pytest.raises(NormalizedArchiveIntegrityError):
        na.get_parquet(_PERIOD)
    with pytest.raises(NormalizedArchiveIntegrityError):
        na.get_manifest(_PERIOD)

    # Restore link and attempt repair; incomplete state must not be silently accepted.
    monkeypatch.undo()
    with pytest.raises(NormalizedArchiveIntegrityError):
        na.put(_PERIOD, parquet_bytes, manifest)


def test_filesystem_no_overwrite_existing_object(tmp_path):
    from archive.normalized import NormalizedArchiveExistsError

    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    na.put(_PERIOD, parquet_bytes, manifest)

    original = na.get_parquet(_PERIOD)
    with pytest.raises(NormalizedArchiveExistsError):
        na.put(_PERIOD, parquet_bytes + b"\x00", manifest)
    assert na.get_parquet(_PERIOD) == original


# ---------------------------------------------------------------------------
# Three-year retention routing tests
# ---------------------------------------------------------------------------

def test_retention_routing_three_years(tmp_path):
    db_url = f"sqlite:///{tmp_path}/retention.db"
    initialize_database(db_url)

    from archive.filesystem import FilesystemSECArchive

    za = FilesystemSECArchive(base_path=str(tmp_path / "za"))

    # Archived R2 period (outside retention window)
    outside_period = "2023-Q3"
    rows = [{"ticker": "ARCHIVE", "accession": f"acc-{outside_period}"}]
    zip_bytes = _build_zip(rows)
    meta = ArchiveMetadata(
        period=outside_period,
        source="SEC",
        source_url=_SOURCE_URL,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path=f"{outside_period}.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    za.put(outside_period, zip_bytes, meta)

    # Completed Neon periods (inside retention window, including boundary)
    with connect(db_url) as conn:
        for period, ticker, accession, filing_date in [
            ("2026-Q2", "NEON", "neon-1", "2026-05-10"),
            ("2023-Q4", "BOUNDARY", "boundary-1", "2023-11-10"),
        ]:
            conn.execute(
                "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
                (period, "COMPLETED", "2026-01-01T00:00:00+00:00"),
            )
            conn.execute(
                "INSERT INTO insider_transactions "
                "(accession_number, issuer_cik, ticker, filing_date, source, record_hash, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    accession,
                    "0000320193",
                    ticker,
                    filing_date,
                    "SEC",
                    accession,
                    "2026-01-01T00:00:00+00:00",
                ),
            )
        conn.commit()

    ref = "2026-Q3"
    ry = 3

    # Inside window -> Neon
    assert (
        resolve_period_storage_location(
            db_url, za, "2026-Q2", reference_period=ref, retention_years=ry, initialize_state=False
        )
        == "NEON"
    )
    # Exact boundary -> Neon (completed state wins)
    assert (
        resolve_period_storage_location(
            db_url, za, "2023-Q4", reference_period=ref, retention_years=ry, initialize_state=False
        )
        == "NEON"
    )
    # Outside window with archive -> R2
    assert (
        resolve_period_storage_location(
            db_url, za, "2023-Q3", reference_period=ref, retention_years=ry, initialize_state=False
        )
        == "R2"
    )
    # Outside window without archive -> MISSING
    assert (
        resolve_period_storage_location(
            db_url, za, "2022-Q4", reference_period=ref, retention_years=ry, initialize_state=False
        )
        == "MISSING"
    )

    # Actual returned records
    neon_recs = get_historical_transactions(
        db_url, za, "2026-Q2", "2026-Q2", reference_period=ref, retention_years=ry
    )
    assert any(r.ticker == "NEON" for r in neon_recs)

    boundary_recs = get_historical_transactions(
        db_url, za, "2023-Q4", "2023-Q4", reference_period=ref, retention_years=ry
    )
    assert any(r.ticker == "BOUNDARY" for r in boundary_recs)

    r2_recs = get_historical_transactions(
        db_url, za, "2023-Q3", "2023-Q3", reference_period=ref, retention_years=ry
    )
    assert any(r.ticker == "ARCHIVE" for r in r2_recs)


def test_retention_routing_backend_calls(tmp_path, monkeypatch):
    import research.research_data_access as rda

    db_url = f"sqlite:///{tmp_path}/retention2.db"
    initialize_database(db_url)

    from archive.filesystem import FilesystemSECArchive

    original_archive = FilesystemSECArchive(base_path=str(tmp_path / "za"))
    normalized_archive = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))

    # Completed Neon periods (inside retention window, including boundary)
    with connect(db_url) as conn:
        for period, ticker, accession, filing_date in [
            ("2026-Q2", "NEON", "neon-1", "2026-05-10"),
            ("2023-Q4", "BOUNDARY", "boundary-1", "2023-11-10"),
        ]:
            conn.execute(
                "INSERT INTO ingestion_state (period, status, completed_at) VALUES (?, ?, ?)",
                (period, "COMPLETED", "2026-01-01T00:00:00+00:00"),
            )
            conn.execute(
                "INSERT INTO insider_transactions "
                "(accession_number, issuer_cik, ticker, filing_date, source, record_hash, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    accession,
                    "0000320193",
                    ticker,
                    filing_date,
                    "SEC",
                    accession,
                    "2026-01-01T00:00:00+00:00",
                ),
            )
        conn.commit()

    # Archived R2 period (outside retention window) with original SEC zip + normalized archive.
    r2_period = "2023-Q3"
    rows = [{"ticker": "ARCHIVE", "accession": f"acc-{r2_period}"}]
    zip_bytes = _build_zip(rows)
    meta = ArchiveMetadata(
        period=r2_period,
        source="SEC",
        source_url=_SOURCE_URL,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path=f"{r2_period}.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    original_archive.put(r2_period, zip_bytes, meta)

    # Build normalized archive with mandatory original provenance.
    from archive.normalized import build_normalized_parquet, export_period_to_normalized_archive

    na_meta = ArchiveMetadata(
        period=r2_period,
        source="SEC",
        source_url=_SOURCE_URL,
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path=f"{r2_period}.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )
    export_period_to_normalized_archive(
        r2_period,
        zip_bytes,
        na_meta,
        normalized_archive,
        source_zip_object_key=f"{r2_period}.zip",
        source_zip_sha256=na_meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )

    # Instrumented proxies.
    orig_calls = {}
    norm_calls = {}

    class OrigProxy:
        def __init__(self, wrapped):
            self.wrapped = wrapped

        def exists(self, period):
            orig_calls.setdefault("exists", []).append(period)
            return self.wrapped.exists(period)

        def metadata(self, period):
            orig_calls.setdefault("metadata", []).append(period)
            return self.wrapped.metadata(period)

        def __getattr__(self, name):
            return getattr(self.wrapped, name)

    class NormProxy:
        def __init__(self, wrapped):
            self.wrapped = wrapped

        def exists(self, period):
            norm_calls.setdefault("exists", []).append(period)
            return self.wrapped.exists(period)

        def is_incomplete(self, period):
            norm_calls.setdefault("is_incomplete", []).append(period)
            return self.wrapped.is_incomplete(period)

        def get_manifest(self, period):
            norm_calls.setdefault("get_manifest", []).append(period)
            return self.wrapped.get_manifest(period)

        def get_parquet(self, period):
            norm_calls.setdefault("get_parquet", []).append(period)
            return self.wrapped.get_parquet(period)

        def __getattr__(self, name):
            return getattr(self.wrapped, name)

    orig_proxy = OrigProxy(original_archive)
    norm_proxy = NormProxy(normalized_archive)

    db_calls = {"connect": 0}
    real_connect = rda.connect

    def counted_connect(*args, **kwargs):
        db_calls["connect"] += 1
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(rda, "connect", counted_connect)

    ref = "2026-Q3"
    ry = 3

    # 2026-Q2 reads from Neon: DB queried, archive not queried.
    db_calls["connect"] = 0
    orig_calls.clear()
    norm_calls.clear()
    before = db_calls["connect"]
    recs = get_historical_transactions(
        db_url,
        orig_proxy,
        "2026-Q2",
        "2026-Q2",
        reference_period=ref,
        retention_years=ry,
        normalized_archive_backend=norm_proxy,
        prefer_normalized=True,
    )
    assert any(r.ticker == "NEON" for r in recs)
    assert db_calls["connect"] > before
    assert orig_calls.get("exists", []) == []
    assert norm_calls.get("exists", []) == []
    assert norm_calls.get("get_parquet", []) == []

    # 2023-Q4 inclusive boundary reads from Neon.
    db_calls["connect"] = 0
    orig_calls.clear()
    norm_calls.clear()
    before = db_calls["connect"]
    recs = get_historical_transactions(
        db_url,
        orig_proxy,
        "2023-Q4",
        "2023-Q4",
        reference_period=ref,
        retention_years=ry,
        normalized_archive_backend=norm_proxy,
        prefer_normalized=True,
    )
    assert any(r.ticker == "BOUNDARY" for r in recs)
    assert db_calls["connect"] > before
    assert orig_calls.get("exists", []) == []
    assert norm_calls.get("exists", []) == []
    assert norm_calls.get("get_parquet", []) == []

    # 2023-Q3 reads from R2 via normalized Parquet with original SEC manifest verification.
    db_calls["connect"] = 0
    orig_calls.clear()
    norm_calls.clear()
    recs = get_historical_transactions(
        db_url,
        orig_proxy,
        "2023-Q3",
        "2023-Q3",
        reference_period=ref,
        retention_years=ry,
        normalized_archive_backend=norm_proxy,
        prefer_normalized=True,
        source_archive_backend=orig_proxy,
    )
    assert any(r.ticker == "ARCHIVE" for r in recs)
    assert db_calls["connect"] == 0
    assert r2_period in orig_calls.get("exists", [])
    assert r2_period in orig_calls.get("metadata", [])
    assert r2_period in norm_calls.get("exists", [])
    assert r2_period in norm_calls.get("is_incomplete", [])
    assert r2_period in norm_calls.get("get_manifest", [])
    assert r2_period in norm_calls.get("get_parquet", [])

    # 2022-Q4 missing from both fails closed.
    orig_calls.clear()
    norm_calls.clear()
    db_calls["connect"] = 0
    with pytest.raises(rda.PeriodNotFoundError):
        get_historical_transactions(
            db_url,
            orig_proxy,
            "2022-Q4",
            "2022-Q4",
            reference_period=ref,
            retention_years=ry,
            normalized_archive_backend=norm_proxy,
            prefer_normalized=True,
            source_archive_backend=orig_proxy,
        )
    assert db_calls["connect"] == 0


# ---------------------------------------------------------------------------
# S3/R2 normalized publication recovery tests
# ---------------------------------------------------------------------------

def test_s3_first_upload_failure(tmp_path, monkeypatch):
    client = FakeS3Client()
    from archive.normalized import S3NormalizedArchive
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)

    original_put = client.put_object
    calls = {"n": 0}

    def failing_put(Bucket, Key, Body, IfNoneMatch=None):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("upload failed")
        return original_put(Bucket, Key, Body, IfNoneMatch=IfNoneMatch)

    monkeypatch.setattr(client, "put_object", failing_put)

    with pytest.raises(NormalizedArchiveError):
        backend.put(_PERIOD, parquet_bytes, manifest)

    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    manifest_key = f"sec-archives/normalized/{_PERIOD}.json"
    assert parquet_key not in client.store
    assert manifest_key not in client.store
    assert backend.exists(_PERIOD) is False


def test_s3_second_upload_failure(tmp_path, monkeypatch):
    client = FakeS3Client()
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveIntegrityError
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)

    original_put = client.put_object
    calls = {"n": 0}

    def failing_put(Bucket, Key, Body, IfNoneMatch=None):
        calls["n"] += 1
        # First upload (parquet) succeeds; second (manifest) fails.
        if calls["n"] == 2:
            raise RuntimeError("manifest upload failed")
        return original_put(Bucket, Key, Body, IfNoneMatch=IfNoneMatch)

    monkeypatch.setattr(client, "put_object", failing_put)

    with pytest.raises(NormalizedArchiveError):
        backend.put(_PERIOD, parquet_bytes, manifest)

    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    manifest_key = f"sec-archives/normalized/{_PERIOD}.json"
    assert parquet_key in client.store
    assert manifest_key not in client.store
    assert backend.is_incomplete(_PERIOD) is True
    assert backend.exists(_PERIOD) is False

    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.get_parquet(_PERIOD)
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.get_manifest(_PERIOD)

    # Normal writes must still reject the incomplete pair.
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.put(_PERIOD, parquet_bytes, manifest)


def test_s3_safe_retry_recovery(tmp_path):
    client = FakeS3Client()
    from archive.normalized import S3NormalizedArchive
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)

    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    # Simulate successful parquet upload followed by failed manifest upload.
    client.store[parquet_key] = bytes(parquet_bytes)

    assert backend.is_incomplete(_PERIOD) is True
    assert backend.exists(_PERIOD) is False

    recovered = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert backend.exists(_PERIOD) is True
    assert backend.is_incomplete(_PERIOD) is False
    assert backend.get_parquet(_PERIOD) == parquet_bytes
    assert recovered.parquet_sha256 == __import__("hashlib").sha256(parquet_bytes).hexdigest()

    # Idempotent recovery returns the same completed archive.
    recovered2 = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert recovered2.parquet_sha256 == recovered.parquet_sha256


def test_s3_conflicting_existing_manifest(tmp_path):
    client = FakeS3Client()
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveExistsError
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)

    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    manifest_key = f"sec-archives/normalized/{_PERIOD}.json"
    client.store[parquet_key] = bytes(parquet_bytes)

    conflicting_dict = manifest.to_dict()
    conflicting_dict["source_zip_sha256"] = "b" * 64
    conflicting_dict["parquet_object_key"] = parquet_key
    conflicting_dict["created_at"] = "2026-12-02T00:00:00+00:00"
    from archive.normalized import NormalizedArchiveManifest
    conflicting_manifest = NormalizedArchiveManifest.from_dict(conflicting_dict)
    client.store[manifest_key] = json.dumps(conflicting_manifest.to_dict(), indent=2).encode("utf-8")

    with pytest.raises(NormalizedArchiveExistsError):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)

    # Conflicting manifest must remain unchanged.
    stored = json.loads(client.store[manifest_key].decode("utf-8"))
    assert stored["source_zip_sha256"] == "b" * 64


def test_s3_concurrent_competing_recovery(tmp_path):
    client = FakeS3Client()
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveExistsError
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)

    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    conflicting_dict = manifest.to_dict()
    conflicting_dict["source_zip_sha256"] = "c" * 64
    conflicting_dict["parquet_object_key"] = parquet_key
    conflicting_dict["created_at"] = "2026-12-02T00:00:00+00:00"
    from archive.normalized import NormalizedArchiveManifest
    conflicting_manifest = NormalizedArchiveManifest.from_dict(conflicting_dict)

    om = _valid_original_manifest(_zip_bytes)
    barrier = threading.Barrier(2)
    outcomes = {}

    def worker(label, man):
        barrier.wait()
        try:
            backend.recover(_PERIOD, parquet_bytes, man, source_manifest=om)
            outcomes[label] = "ok"
        except NormalizedArchiveIntegrityError:
            outcomes[label] = "integrity"
        except Exception as exc:  # pragma: no cover
            outcomes[label] = type(exc).__name__

    threads = [
        threading.Thread(target=worker, args=("a", manifest)),
        threading.Thread(target=worker, args=("b", conflicting_manifest)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(outcomes.values()) == ["integrity", "ok"]
    assert backend.exists(_PERIOD) is True


# ---------------------------------------------------------------------------
# Consolidated recovery self-audit tests
# ---------------------------------------------------------------------------

def _valid_original_manifest(zip_bytes):
    m = _manifest(zip_bytes)
    m.sha256 = hashlib.sha256(zip_bytes).hexdigest()
    m.file_size_bytes = len(zip_bytes)
    return m


def test_s3_recovery_requires_original_manifest(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveIntegrityError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, manifest)
    assert client.store.get(f"sec-archives/normalized/{_PERIOD}.json") is None


def test_s3_recovery_missing_backend_fails(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveIntegrityError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_archive_backend=object())


def test_s3_recovery_backend_retrieval_exception_fails(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveIntegrityError

    class BadBackend:
        def metadata(self, period):
            raise RuntimeError("backend down")

    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_archive_backend=BadBackend())


def _mutate_original(om, **changes):
    for k, v in changes.items():
        setattr(om, k, v)
    return om


def test_s3_recovery_original_provenance_failures(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveIntegrityError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    base_om = _valid_original_manifest(_zip_bytes)

    cases = [
        {"source": "X"},
        {"validation_status": "pending"},
        {"period": "2007-Q1"},
        {"archive_path": "other.zip"},
        {"sha256": "a" * 64},
        {"file_size_bytes": len(_zip_bytes) + 1},
        {"source_url": "https://example.com/other.zip"},
    ]
    # source identity is stored as source_url in ArchiveMetadata
    for change in cases:
        om = _valid_original_manifest(_zip_bytes)
        _mutate_original(om, **change)
        # reset state
        client.store[parquet_key] = bytes(parquet_bytes)
        mk = f"sec-archives/normalized/{_PERIOD}.json"
        client.store.pop(mk, None)
        with pytest.raises(NormalizedArchiveIntegrityError):
            backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)


def test_s3_recovery_original_dict_strict(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveIntegrityError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    # valid dict
    recovered = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om.to_dict())
    assert recovered is not None

    # invalid dict
    client.store[parquet_key] = bytes(parquet_bytes)
    client.store.pop(f"sec-archives/normalized/{_PERIOD}.json", None)
    bad = om.to_dict()
    bad["sha256"] = "not-a-hash"
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=bad)


def test_s3_recovery_expected_manifest_failures(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveIntegrityError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    # wrong SHA
    m = _build_parquet_and_manifest(tmp_path)[3]
    m.parquet_sha256 = "a" * 64
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)

    # wrong size
    m = _build_parquet_and_manifest(tmp_path)[3]
    m.parquet_size_bytes = len(parquet_bytes) + 1
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)

    # conflicting nonblank key
    m = _build_parquet_and_manifest(tmp_path)[3]
    m.parquet_object_key = "other.parquet"
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)

    # blank key accepted
    m = _build_parquet_and_manifest(tmp_path)[3]
    m.parquet_object_key = ""
    client.store[parquet_key] = bytes(parquet_bytes)
    client.store.pop(f"sec-archives/normalized/{_PERIOD}.json", None)
    r = backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)
    assert r.parquet_object_key == parquet_key

    # wrong version/compression
    for field, bad in [("manifest_version", "2"), ("normalized_schema_version", "2"), ("parser_version", "x"), ("parquet_compression", "snappy")]:
        m = _build_parquet_and_manifest(tmp_path)[3]
        setattr(m, field, bad)
        client.store[parquet_key] = bytes(parquet_bytes)
        client.store.pop(f"sec-archives/normalized/{_PERIOD}.json", None)
        with pytest.raises(NormalizedArchiveIntegrityError):
            backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)

    # conflicting fields/schema_fields
    m = _build_parquet_and_manifest(tmp_path)[3]
    m.fields = ["different"]
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)

    # invalid record identity
    m = _build_parquet_and_manifest(tmp_path)[3]
    m.record_identity_verified = False
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)

    # invalid row count
    m = _build_parquet_and_manifest(tmp_path)[3]
    m.row_count = 0
    with pytest.raises(NormalizedArchiveIntegrityError):
        backend.recover(_PERIOD, parquet_bytes, m, source_manifest=om)


def test_s3_recovery_parquet_only_with_provenance(tmp_path):
    from archive.normalized import S3NormalizedArchive
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    r = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert backend.exists(_PERIOD)
    assert backend.get_parquet(_PERIOD) == parquet_bytes
    assert r.parquet_sha256 == hashlib.sha256(parquet_bytes).hexdigest()


def test_s3_recovery_manifest_only_with_provenance(tmp_path):
    from archive.normalized import S3NormalizedArchive
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    # store a valid manifest only
    manifest.parquet_object_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    manifest_key = f"sec-archives/normalized/{_PERIOD}.json"
    import json as _json
    client.store[manifest_key] = _json.dumps(manifest.to_dict(), indent=2).encode("utf-8")

    r = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert backend.exists(_PERIOD)
    assert backend.get_parquet(_PERIOD) == parquet_bytes


def test_s3_recovery_invalid_existing_parquet_not_overwritten(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveExistsError, NormalizedArchiveIntegrityError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    bad = b"not-a-parquet"
    client.store[parquet_key] = bad

    with pytest.raises((NormalizedArchiveExistsError, NormalizedArchiveIntegrityError)):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert client.store[parquet_key] == bad


def test_s3_recovery_idempotent(tmp_path):
    from archive.normalized import S3NormalizedArchive
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    r1 = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    r2 = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert r1.parquet_sha256 == r2.parquet_sha256
    assert backend.exists(_PERIOD)


def test_s3_recovery_conflicting_existing_parquet_unchanged(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveExistsError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    other = parquet_bytes + b"\\x00"
    client.store[parquet_key] = other

    with pytest.raises(NormalizedArchiveExistsError):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert client.store[parquet_key] == other


def test_s3_recovery_conflicting_existing_manifest_unchanged(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveExistsError
    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    manifest_key = f"sec-archives/normalized/{_PERIOD}.json"
    client.store[parquet_key] = bytes(parquet_bytes)
    conflicting = manifest.to_dict()
    conflicting["source_zip_sha256"] = "b" * 64
    conflicting["parquet_object_key"] = parquet_key
    conflicting["created_at"] = "2026-12-02T00:00:00+00:00"
    import json as _json
    client.store[manifest_key] = _json.dumps(conflicting, indent=2).encode("utf-8")
    original_manifest_bytes = client.store[manifest_key]

    with pytest.raises(NormalizedArchiveExistsError):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert client.store[manifest_key] == original_manifest_bytes


def test_s3_recovery_concurrent_two_instances(tmp_path):
    from archive.normalized import S3NormalizedArchive, NormalizedArchiveExistsError
    client = FakeS3Client()
    backend1 = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    backend2 = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    conflicting_dict = manifest.to_dict()
    conflicting_dict["source_zip_sha256"] = "d" * 64
    conflicting_dict["parquet_object_key"] = parquet_key
    conflicting_dict["created_at"] = "2026-12-02T00:00:00+00:00"
    from archive.normalized import NormalizedArchiveManifest
    conflicting_manifest = NormalizedArchiveManifest.from_dict(conflicting_dict)

    barrier = threading.Barrier(2)
    outcomes = {}

    def worker(label, backend, man):
        barrier.wait()
        try:
            backend.recover(_PERIOD, parquet_bytes, man, source_manifest=om)
            outcomes[label] = "ok"
        except NormalizedArchiveIntegrityError:
            outcomes[label] = "integrity"
        except Exception as exc:  # pragma: no cover
            outcomes[label] = type(exc).__name__

    threads = [
        threading.Thread(target=worker, args=("a", backend1, manifest)),
        threading.Thread(target=worker, args=("b", backend2, conflicting_manifest)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(outcomes.values()) == ["integrity", "ok"]
    assert backend1.exists(_PERIOD)
    # final manifest valid
    m = backend1.get_manifest(_PERIOD)
    assert m.source_zip_sha256 == om.sha256


def test_s3_recovery_concurrent_identical_two_instances(tmp_path):
    from archive.normalized import S3NormalizedArchive
    client = FakeS3Client()
    backend1 = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    backend2 = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    client.store[parquet_key] = bytes(parquet_bytes)

    barrier = threading.Barrier(2)
    outcomes = {}

    def worker(label, backend):
        barrier.wait()
        try:
            backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
            outcomes[label] = "ok"
        except Exception as exc:  # pragma: no cover
            outcomes[label] = type(exc).__name__

    threads = [
        threading.Thread(target=worker, args=("a", backend1)),
        threading.Thread(target=worker, args=("b", backend2)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert outcomes == {"a": "ok", "b": "ok"}
    assert backend1.exists(_PERIOD)


# ---------------------------------------------------------------------------
# Retrieval and conditional-race regression coverage
# ---------------------------------------------------------------------------


def test_load_verified_invalid_original_retrieved_at(tmp_path):
    from archive.normalized import (
        FilesystemNormalizedArchive,
        NormalizedArchiveIntegrityError,
        export_period_to_normalized_archive,
        load_verified_normalized_archive_payload,
    )

    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    om = _valid_original_manifest(zip_bytes)
    om.retrieved_at = "not-a-timestamp"
    with pytest.raises(NormalizedArchiveIntegrityError):
        load_verified_normalized_archive_payload(na, _PERIOD, source_manifest=om)


def test_load_verified_wrong_parquet_object_key(tmp_path):
    from archive.normalized import (
        FilesystemNormalizedArchive,
        NormalizedArchiveIntegrityError,
        export_period_to_normalized_archive,
        load_verified_normalized_archive_payload,
    )
    import json

    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    manifest_path = na._manifest_path(_PERIOD)
    with open(manifest_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    data["parquet_object_key"] = "wrong.parquet"
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(data, f)
    om = _valid_original_manifest(zip_bytes)
    with pytest.raises(NormalizedArchiveIntegrityError):
        load_verified_normalized_archive_payload(na, _PERIOD, source_manifest=om)


def test_load_verified_conflicting_fields_alias(tmp_path):
    from archive.normalized import NormalizedArchiveManifest, NormalizedArchiveIntegrityError

    base = {
        "period": _PERIOD,
        "manifest_format": "normalized-parquet-manifest",
        "manifest_version": "1",
        "source": "SEC",
        "source_identity": _SOURCE_URL,
        "source_zip_object_key": f"{_PERIOD}.zip",
        "source_zip_sha256": "a" * 64,
        "source_zip_size_bytes": 10,
        "parser_version": "sec-bulk-parser-1",
        "normalized_schema_version": "1",
        "parquet_object_key": f"{_PERIOD}.parquet",
        "parquet_sha256": "b" * 64,
        "parquet_size_bytes": 10,
        "parquet_compression": "zstd",
        "row_count": 1,
        "schema_fields": ["accession_number"],
        "record_identity_verified": True,
        "record_identity_verification": "passed",
        "created_at": "2026-12-01T00:00:00+00:00",
    }

    for bad_fields in (["different"], []):
        d = dict(base)
        d["fields"] = bad_fields
        with pytest.raises(ValueError):
            NormalizedArchiveManifest.from_dict(d)


def test_load_verified_valid_original_manifest_retrieves(tmp_path):
    from archive.normalized import (
        FilesystemNormalizedArchive,
        export_period_to_normalized_archive,
        load_verified_normalized_archive_payload,
    )

    zip_bytes = _build_zip()
    meta = _manifest(zip_bytes)
    na = FilesystemNormalizedArchive(base_path=str(tmp_path / "na"))
    export_period_to_normalized_archive(
        _PERIOD, zip_bytes, meta, na,
        source_zip_object_key=f"{_PERIOD}.zip",
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_bytes),
        source_identity=_SOURCE_URL,
    )
    om = _valid_original_manifest(zip_bytes)
    m, b, recs = load_verified_normalized_archive_payload(na, _PERIOD, source_manifest=om)
    assert m.period == _PERIOD
    assert len(recs) == 1


def test_s3_recovery_matching_conditional_winner(tmp_path):
    from botocore.exceptions import ClientError

    from archive.normalized import S3NormalizedArchive

    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    manifest.parquet_object_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    manifest_key = f"sec-archives/normalized/{_PERIOD}.json"
    import json as _json

    client.store[parquet_key] = bytes(parquet_bytes)
    client.store[manifest_key] = _json.dumps(manifest.to_dict(), indent=2).encode()

    calls = {"n": 0}
    original_exists = backend._object_exists

    def fake_exists(key):
        calls["n"] += 1
        if calls["n"] <= 2:
            return False
        return original_exists(key)

    backend._object_exists = fake_exists

    def conditional_conflict(*args, **kwargs):
        raise ClientError(
            {"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {"HTTPStatusCode": 412}},
            "PutObject",
        )

    client.put_object = conditional_conflict

    result = backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert result.parquet_sha256 == __import__("hashlib").sha256(parquet_bytes).hexdigest()
    assert backend.exists(_PERIOD)

    # Final pair passes complete retrieval validation.
    from archive.normalized import load_verified_normalized_archive_payload

    m, b, recs = load_verified_normalized_archive_payload(backend, _PERIOD, source_manifest=om)
    assert len(recs) == manifest.row_count


def test_s3_recovery_conflicting_conditional_winner(tmp_path):
    from botocore.exceptions import ClientError

    from archive.normalized import S3NormalizedArchive, NormalizedArchiveExistsError

    client = FakeS3Client()
    backend = S3NormalizedArchive(bucket="b", s3_client=client, prefix="sec-archives/normalized/")
    _zip_bytes, _meta, parquet_bytes, manifest = _build_parquet_and_manifest(tmp_path)
    manifest.parquet_object_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    om = _valid_original_manifest(_zip_bytes)
    parquet_key = f"sec-archives/normalized/{_PERIOD}.parquet"
    manifest_key = f"sec-archives/normalized/{_PERIOD}.json"
    import json as _json

    winner_bytes = b"winner-parquet-bytes"
    client.store[parquet_key] = winner_bytes
    client.store[manifest_key] = _json.dumps(manifest.to_dict(), indent=2).encode()

    calls = {"n": 0}
    original_exists = backend._object_exists

    def fake_exists(key):
        calls["n"] += 1
        if calls["n"] <= 2:
            return False
        return original_exists(key)

    backend._object_exists = fake_exists

    def conditional_conflict(*args, **kwargs):
        raise ClientError(
            {"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {"HTTPStatusCode": 412}},
            "PutObject",
        )

    client.put_object = conditional_conflict

    before = client.store[parquet_key]
    with pytest.raises(NormalizedArchiveExistsError):
        backend.recover(_PERIOD, parquet_bytes, manifest, source_manifest=om)
    assert client.store[parquet_key] == before
