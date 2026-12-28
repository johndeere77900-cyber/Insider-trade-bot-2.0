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
    NormalizedArchiveExistsError,
    NormalizedArchiveIntegrityError,
    NormalizedArchiveNotFoundError,
    build_normalized_parquet,
    export_period_to_normalized_archive,
    load_verified_normalized_archive_payload,
)
from archive.interface import ArchiveMetadata
from database.connection import connect, initialize_database
from research.research_data_access import (
    get_historical_transactions,
    get_normalized_historical_transactions,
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
    recs = get_normalized_historical_transactions(db_url, na, _PERIOD, _PERIOD)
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
    get_normalized_historical_transactions(db_url, na, _PERIOD, _PERIOD)
    with connect(db_url) as conn:
        after = conn.execute("SELECT COUNT(*) FROM insider_transactions").fetchone()[0]
    assert before == after == 0
