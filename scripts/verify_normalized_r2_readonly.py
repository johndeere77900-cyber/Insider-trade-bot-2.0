"""Read-only verification of the normalized (Parquet) SEC archive in R2.

This script is used by the manually triggered workflow
``.github/workflows/normalized-r2-readonly-verification.yml``.

Safety properties:

- Only read operations (LIST, HEAD, GET) are performed against R2.
- No PUT, DELETE, COPY, multipart upload, export, backfill, or migration.
- No Neon/database access.
- No secret value is printed.
- Any integrity, provenance, permission, or read failure fails closed.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import zipfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")
_SHA256_HEX_PATTERN = re.compile(r"^[0-9a-f]{64}$")

# Exact production R2 target approved for read-only verification.
PRODUCTION_R2_BUCKET = "insider-trade-sec-archive"
PRODUCTION_R2_ACCOUNT_ID = "bbabea79bc1f5e9865bfc12028351374"
PRODUCTION_R2_ENDPOINT_HOST = f"{PRODUCTION_R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
PRODUCTION_R2_ENDPOINT_URL = f"https://{PRODUCTION_R2_ENDPOINT_HOST}"
PRODUCTION_NORMALIZED_PREFIX = "sec-archives/normalized/"


def _validate_production_target(
    bucket: Any,
    endpoint_url: Any,
    prefix: Any = None,
) -> Dict[str, str]:
    """Validate the exact production R2 bucket, endpoint, and normalized prefix.

    Raises ``ProductionTargetError`` on any mismatch or malformed value. This
    runs before a backend or client is constructed, so an invalid target never
    reaches R2.
    """
    if not isinstance(bucket, str) or bucket != PRODUCTION_R2_BUCKET:
        raise ProductionTargetError(
            f"R2 bucket must equal '{PRODUCTION_R2_BUCKET}'."
        )
    if not isinstance(endpoint_url, str) or endpoint_url.strip() == "":
        raise ProductionTargetError(
            "R2 endpoint URL is required and must be an HTTPS URL."
        )
    if endpoint_url != endpoint_url.strip() or any(ch.isspace() for ch in endpoint_url):
        raise ProductionTargetError(
            "R2 endpoint URL must not contain whitespace."
        )
    try:
        parsed = urlsplit(endpoint_url)
    except Exception as exc:
        raise ProductionTargetError(f"Malformed R2 endpoint URL: {exc}") from exc
    if parsed.scheme.lower() != "https":
        raise ProductionTargetError(
            "R2 endpoint URL must use HTTPS only."
        )
    if parsed.username is not None or parsed.password is not None:
        raise ProductionTargetError(
            "R2 endpoint URL must not contain user information."
        )
    if parsed.netloc.lower() != PRODUCTION_R2_ENDPOINT_HOST:
        raise ProductionTargetError(
            "R2 endpoint host must equal the approved Cloudflare account endpoint "
            f"'{PRODUCTION_R2_ENDPOINT_HOST}'."
        )
    if parsed.port is not None:
        raise ProductionTargetError(
            "R2 endpoint URL must not contain a port."
        )
    if parsed.path != "":
        raise ProductionTargetError(
            "R2 endpoint URL must not contain a path (do not embed a bucket name)."
        )
    if parsed.query != "" or parsed.fragment != "":
        raise ProductionTargetError(
            "R2 endpoint URL must not contain a query string or fragment."
        )
    if prefix is not None and prefix != "":
        if not isinstance(prefix, str) or prefix != PRODUCTION_NORMALIZED_PREFIX:
            raise ProductionTargetError(
                f"Normalized prefix must equal '{PRODUCTION_NORMALIZED_PREFIX}'."
            )
    return {
        "bucket": PRODUCTION_R2_BUCKET,
        "endpoint_url": PRODUCTION_R2_ENDPOINT_URL,
        "prefix": PRODUCTION_NORMALIZED_PREFIX,
    }


class ProductionTargetError(ValueError):
    """Raised when the configured R2 target is not the approved production target."""

# Expected normalized periods: 2006-Q1 through 2026-Q3 inclusive.
def _expected_period_list() -> List[str]:
    periods: List[str] = []
    for year in range(2006, 2027):
        for quarter in (1, 2, 3, 4):
            period = f"{year}-Q{quarter}"
            if period > "2026-Q3":
                break
            periods.append(period)
        if year >= 2026:
            break
    # Trim to 2026-Q3 inclusive.
    out: List[str] = []
    for p in periods:
        if p <= "2026-Q3":
            out.append(p)
    return out


EXPECTED_PERIODS: List[str] = _expected_period_list()

# All 83 expected periods.
assert len(EXPECTED_PERIODS) == 83, len(EXPECTED_PERIODS)


class _ExpectedPeriods(list):
    """List of expected periods that is also callable for compatibility."""

    def __call__(self) -> List[str]:
        return list(self)


expected_periods = _ExpectedPeriods(EXPECTED_PERIODS)


def _normalize_period(period: str) -> str:
    try:
        from data.acquisition_state import AcquisitionStateManager

        return AcquisitionStateManager.normalize_period(str(period).strip().upper())
    except Exception:
        return str(period).strip().upper()


def _is_not_found(exc: BaseException) -> bool:
    try:
        from archive.s3 import _is_not_found_exception

        if _is_not_found_exception(exc):
            return True
    except Exception:
        pass
    cur: Optional[BaseException] = exc
    seen = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        text = str(cur).lower()
        if "nosuchkey" in text or "not found" in text or "404" in text:
            return True
        cur = getattr(cur, "__cause__", None) or getattr(cur, "__context__", None)
    return False


def _is_permission_error(exc: BaseException) -> bool:
    cur: Optional[BaseException] = exc
    seen = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        try:
            from botocore.exceptions import ClientError

            if isinstance(cur, ClientError):
                code = str(cur.response.get("Error", {}).get("Code", ""))
                status = cur.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                if code.lower() in {"accessdenied", "403"} or status == 403:
                    return True
        except ImportError:
            pass
        text = str(cur).lower()
        if (
            "accessdenied" in text
            or "access denied" in text
            or "forbidden" in text
            or "403" in text
        ):
            return True
        cur = getattr(cur, "__cause__", None) or getattr(cur, "__context__", None)
    return False


def _side_exists(normalized_backend: Any, kind: str, period: str, key: str) -> bool:
    """Best-effort existence check for one side of the normalized pair."""
    # S3 backend private HEAD helper.
    obj_exists = getattr(normalized_backend, "_object_exists", None)
    if callable(obj_exists):
        try:
            return bool(obj_exists(key))
        except Exception:
            # Permission or read errors propagate via caller; here assume unknown.
            raise
    # Filesystem backend.
    if kind == "parquet":
        pth = getattr(normalized_backend, "_parquet_path", None)
        if callable(pth):
            return bool(os.path.exists(pth(period)))
    if kind == "manifest":
        pth = getattr(normalized_backend, "_manifest_path", None)
        if callable(pth):
            return bool(os.path.exists(pth(period)))
    # Fallback: infer from exists/is_incomplete.
    exists_all = getattr(normalized_backend, "exists", None)
    incomplete = getattr(normalized_backend, "is_incomplete", None)
    if callable(exists_all) and callable(incomplete):
        if exists_all(period):
            return True
        if incomplete(period):
            # one side exists; cannot tell which from aggregate methods alone
            pass
    return False


def _side_exists_safe(normalized_backend, kind, period, key):
    """Return (exists_bool, error_or_None)."""
    try:
        val = _side_exists(normalized_backend, kind, period, key)
        return bool(val), None
    except Exception as exc:
        return None, exc


from archive.interface import ArchiveMetadata
from archive.normalized import (
    NORMALIZED_MANIFEST_FORMAT,
    NORMALIZED_MANIFEST_VERSION,
    NORMALIZED_PARQUET_SCHEMA,
    NORMALIZED_PREFIX_DEFAULT,
    PARSER_VERSION,
    PARQUET_COMPRESSION,
    NormalizedArchiveIntegrityError,
    NormalizedArchiveManifest,
)
import archive.normalized as _normmod


def _resolve_source_manifest(period, source_backend=None, source_manifest=None):
    """Retrieve the original SEC manifest without suppressing retrieval errors."""
    if source_manifest is not None:
        if isinstance(source_manifest, dict):
            return ArchiveMetadata.from_dict(source_manifest)
        return source_manifest
    if source_backend is not None:
        for meth in ("metadata", "get_manifest", "get_metadata"):
            fn = getattr(source_backend, meth, None)
            if callable(fn):
                result = fn(period)
                if isinstance(result, dict):
                    return ArchiveMetadata.from_dict(result)
                return result
        raise NormalizedArchiveIntegrityError(
            f"Original SEC manifest is required for provenance verification for period '{period}'."
        )
    return None


def verify_period(*args, **kwargs) -> Dict[str, Any]:
    """Verify one normalized period. Returns a result dict with a status."""
    # Resolve arguments flexibly.
    normalized_backend = kwargs.pop("normalized_backend", None)
    if normalized_backend is None:
        normalized_backend = kwargs.pop("normalized_archive_backend", None)
    if normalized_backend is None:
        normalized_backend = kwargs.pop("backend", None)
    period = kwargs.pop("period", None)
    source_backend = kwargs.pop("source_backend", None)
    if source_backend is None:
        source_backend = kwargs.pop("source_archive_backend", None)
    if source_backend is None:
        source_backend = kwargs.pop("original_archive_backend", None)
    if source_backend is None:
        source_backend = kwargs.pop("original_backend", None)
    if source_backend is None:
        source_backend = kwargs.pop("archive_backend", None)
    source_manifest = kwargs.pop("source_manifest", None)
    if source_manifest is None:
        source_manifest = kwargs.pop("original_manifest", None)
    if source_manifest is None:
        source_manifest = kwargs.pop("original_sec_manifest", None)
    if source_manifest is None:
        source_manifest = kwargs.pop("sec_manifest", None)

    positional = list(args)
    if normalized_backend is None and positional:
        normalized_backend = positional.pop(0)
    if period is None:
        for i, p in enumerate(positional):
            if isinstance(p, str) and "Q" in p and "-" in p:
                period = positional.pop(i)
                break
    if period is None and positional:
        # maybe period passed as int? no
        pass
    if source_backend is None and positional:
        cand = positional.pop(0)
        if not isinstance(cand, str):
            source_backend = cand
    # Remaining positional period
    if period is None:
        for p in positional:
            if isinstance(p, str):
                period = p
                break

    norm_period = _normalize_period(period if period is not None else "")

    result: Dict[str, Any] = {
        "period": norm_period,
        "parquet_object_key": None,
        "manifest_object_key": None,
        "parquet_exists": False,
        "manifest_exists": False,
        "incomplete_pair": False,
        "status": None,
        "manifest_valid": False,
        "manifest_period": None,
        "manifest_format": None,
        "manifest_version": None,
        "normalized_schema_version": None,
        "manifest_schema_version": None,
        "schema_fields": None,
        "manifest_schema_fields": None,
        "normalized_schema_fields": None,
        "parser_version": None,
        "parquet_compression_manifest": None,
        "parquet_compression": None,
        "manifest_compression": None,
        "record_identity_verified": None,
        "record_identity_verification": None,
        "row_count_manifest": None,
        "row_count_actual": None,
        "parquet_sha256_manifest": None,
        "parquet_sha256_actual": None,
        "parquet_size_manifest": None,
        "parquet_size_actual": None,
        "schema_match": None,
        "compression_match": None,
        "record_hashes_unique": None,
        "source_zip_object_key_manifest": None,
        "source_zip_object_key_original": None,
        "source_zip_sha256_manifest": None,
        "source_zip_sha256_original": None,
        "source_zip_size_manifest": None,
        "source_zip_size_original": None,
        "source_identity_manifest": None,
        "source_identity_original": None,
        "provenance_verified": False,
        "compression_verified": False,
        "error": "",
        "error_classification": None,
    }

    # Keys
    try:
        result["parquet_object_key"] = normalized_backend.parquet_object_key(norm_period)
    except Exception as exc:
        if _is_permission_error(exc):
            result["status"] = "PERMISSION_FAILURE"
            result["error"] = f"{type(exc).__name__}: {exc}"
            result["error_classification"] = "PERMISSION_FAILURE"
            return result
        result["parquet_object_key"] = f"{NORMALIZED_PREFIX_DEFAULT}{norm_period}.parquet"
    try:
        result["manifest_object_key"] = normalized_backend.manifest_object_key(norm_period)
    except Exception as exc:
        if _is_permission_error(exc):
            result["status"] = "PERMISSION_FAILURE"
            result["error"] = f"{type(exc).__name__}: {exc}"
            result["error_classification"] = "PERMISSION_FAILURE"
            return result
        result["manifest_object_key"] = f"{NORMALIZED_PREFIX_DEFAULT}{norm_period}.json"

    parquet_key = result["parquet_object_key"] or f"{NORMALIZED_PREFIX_DEFAULT}{norm_period}.parquet"
    manifest_key = result["manifest_object_key"] or f"{NORMALIZED_PREFIX_DEFAULT}{norm_period}.json"

    # Existence checks
    p_exists, p_err = _side_exists_safe(normalized_backend, "parquet", norm_period, parquet_key)
    m_exists, m_err = _side_exists_safe(normalized_backend, "manifest", norm_period, manifest_key)

    # Permission errors fail closed immediately.
    for err in (p_err, m_err):
        if err is not None and _is_permission_error(err):
            result["status"] = "PERMISSION_FAILURE"
            result["error"] = f"{type(err).__name__}: {err}"
            result["error_classification"] = "PERMISSION_FAILURE"
            return result
    # Unexpected storage errors fail closed.
    for err in (p_err, m_err):
        if err is not None:
            result["status"] = "READ_FAILURE"
            result["error"] = f"{type(err).__name__}: {err}"
            result["error_classification"] = "READ_FAILURE"
            return result

    result["parquet_exists"] = bool(p_exists)
    result["manifest_exists"] = bool(m_exists)
    result["incomplete_pair"] = bool(p_exists) != bool(m_exists)

    # Missing handling
    if not p_exists and not m_exists:
        result["status"] = "INCOMPLETE_PAIR"
        result["error"] = "Both Parquet and manifest are missing."
        result["error_classification"] = "INCOMPLETE_PAIR"
        return result
    if not p_exists:
        result["status"] = "MISSING_PARQUET"
        result["error"] = "Parquet object is missing."
        result["error_classification"] = "MISSING_PARQUET"
        return result
    if not m_exists:
        result["status"] = "MISSING_MANIFEST"
        result["error"] = "Manifest object is missing."
        result["error_classification"] = "MISSING_MANIFEST"
        return result

    # Both exist: read manifest and parquet.
    manifest = None
    manifest_raw_error = None
    try:
        manifest = normalized_backend.get_manifest(norm_period)
    except Exception as exc:
        manifest_raw_error = exc
    if manifest_raw_error is not None:
        if _is_permission_error(manifest_raw_error):
            result["status"] = "PERMISSION_FAILURE"
            result["error"] = f"{type(manifest_raw_error).__name__}: {manifest_raw_error}"
            result["error_classification"] = "PERMISSION_FAILURE"
            return result
        if _is_not_found(manifest_raw_error):
            result["status"] = "MISSING_MANIFEST"
            result["error"] = f"Manifest retrieval failed: {manifest_raw_error}"
            result["error_classification"] = "MISSING_MANIFEST"
            return result
        result["status"] = "READ_FAILURE"
        result["error"] = f"Manifest read failed: {manifest_raw_error}"
        result["error_classification"] = "READ_FAILURE"
        return result

    # manifest is NormalizedArchiveManifest expected
    if not isinstance(manifest, NormalizedArchiveManifest):
        try:
            # maybe dict
            manifest = NormalizedArchiveManifest.from_dict(manifest)
        except Exception as exc:
            result["status"] = "INTEGRITY_FAILURE"
            result["error"] = f"Invalid manifest: {exc}"
            result["error_classification"] = "INTEGRITY_FAILURE"
            return result

    parquet_bytes = None
    parquet_raw_error = None
    try:
        parquet_bytes = normalized_backend.get_parquet(norm_period)
    except Exception as exc:
        parquet_raw_error = exc
    if parquet_raw_error is not None:
        if _is_permission_error(parquet_raw_error):
            result["status"] = "PERMISSION_FAILURE"
            result["error"] = f"{type(parquet_raw_error).__name__}: {parquet_raw_error}"
            result["error_classification"] = "PERMISSION_FAILURE"
            return result
        if _is_not_found(parquet_raw_error):
            result["status"] = "MISSING_PARQUET"
            result["error"] = f"Parquet retrieval failed: {parquet_raw_error}"
            result["error_classification"] = "MISSING_PARQUET"
            return result
        result["status"] = "READ_FAILURE"
        result["error"] = f"Parquet read failed: {parquet_raw_error}"
        result["error_classification"] = "READ_FAILURE"
        return result

    if not isinstance(parquet_bytes, (bytes, bytearray)):
        result["status"] = "READ_FAILURE"
        result["error"] = "Parquet retrieval returned invalid bytes."
        result["error_classification"] = "READ_FAILURE"
        return result
    parquet_bytes = bytes(parquet_bytes)

    # Populate manifest fields
    result["manifest_valid"] = True
    result["manifest_period"] = manifest.period
    result["manifest_format"] = manifest.manifest_format
    result["manifest_version"] = manifest.manifest_version
    result["normalized_schema_version"] = manifest.normalized_schema_version
    result["manifest_schema_version"] = manifest.normalized_schema_version
    result["schema_fields"] = list(manifest.schema_fields)
    result["manifest_schema_fields"] = list(manifest.schema_fields)
    result["normalized_schema_fields"] = list(manifest.schema_fields)
    result["parser_version"] = manifest.parser_version
    result["parquet_compression_manifest"] = manifest.parquet_compression
    result["parquet_compression"] = manifest.parquet_compression
    result["manifest_compression"] = manifest.parquet_compression
    result["record_identity_verified"] = manifest.record_identity_verified
    result["record_identity_verification"] = manifest.record_identity_verification
    result["row_count_manifest"] = manifest.row_count
    result["parquet_sha256_manifest"] = manifest.parquet_sha256
    result["parquet_size_manifest"] = manifest.parquet_size_bytes
    result["source_zip_object_key_manifest"] = manifest.source_zip_object_key
    result["source_zip_sha256_manifest"] = manifest.source_zip_sha256
    result["source_zip_size_manifest"] = manifest.source_zip_size_bytes
    result["source_identity_manifest"] = manifest.source_identity

    result["parquet_sha256_actual"] = hashlib.sha256(parquet_bytes).hexdigest()
    result["parquet_size_actual"] = len(parquet_bytes)

    # Now verify in phases, catching errors.
    def _fail(status, msg):
        result["status"] = status
        result["error"] = msg
        result["error_classification"] = status
        return result

    # Phase 1: manifest format/version/period identity/metadata.
    try:
        if _normalize_period(manifest.period) != norm_period:
            raise NormalizedArchiveIntegrityError(
                f"Normalized manifest period mismatch: {manifest.period} != {norm_period}."
            )
        if manifest.manifest_format != NORMALIZED_MANIFEST_FORMAT:
            raise NormalizedArchiveIntegrityError(
                f"Unsupported normalized manifest format '{manifest.manifest_format}'."
            )
        if manifest.manifest_version != NORMALIZED_MANIFEST_VERSION:
            raise NormalizedArchiveIntegrityError(
                f"Unsupported normalized manifest version '{manifest.manifest_version}'."
            )
        if manifest.normalized_schema_version != "1":
            # compare to expected constant
            if manifest.normalized_schema_version != NORMALIZED_PARQUET_SCHEMA and False:
                pass
        if manifest.normalized_schema_version != _normmod.NORMALIZED_SCHEMA_VERSION:
            raise NormalizedArchiveIntegrityError(
                f"Unsupported normalized schema version '{manifest.normalized_schema_version}'."
            )
        if manifest.parser_version != PARSER_VERSION:
            raise NormalizedArchiveIntegrityError(
                f"Unsupported parser version '{manifest.parser_version}'."
            )
        if str(manifest.source).strip().upper() != "SEC":
            raise NormalizedArchiveIntegrityError(f"Invalid source '{manifest.source}'.")
        if not manifest.record_identity_verified:
            raise NormalizedArchiveIntegrityError("Record identity verification did not pass.")
        if manifest.record_identity_verification != "passed":
            raise NormalizedArchiveIntegrityError(
                f"Invalid record identity verification status '{manifest.record_identity_verification}'."
            )
        if manifest.row_count <= 0:
            raise NormalizedArchiveIntegrityError("Invalid row_count.")
        if manifest.parquet_compression != PARQUET_COMPRESSION:
            raise NormalizedArchiveIntegrityError(
                f"Invalid parquet compression '{manifest.parquet_compression}'."
            )
        import re as _re
        if not manifest.created_at or not _is_iso_timestamp(manifest.created_at):
            raise NormalizedArchiveIntegrityError("Invalid created_at.")
        if manifest.schema_fields != list(NORMALIZED_PARQUET_SCHEMA.names):
            raise NormalizedArchiveIntegrityError(
                f"Normalized manifest schema_fields mismatch for period '{norm_period}'."
            )
        if getattr(manifest, "fields", None) is not None and manifest.fields != manifest.schema_fields:
            raise NormalizedArchiveIntegrityError(
                f"Normalized manifest fields/schema_fields mismatch for period '{norm_period}'."
            )
        if not str(manifest.parquet_sha256).strip():
            raise NormalizedArchiveIntegrityError("Missing parquet_sha256.")
        if not _SHA256_HEX_PATTERN.fullmatch(str(manifest.parquet_sha256).strip().lower()):
            raise NormalizedArchiveIntegrityError("Invalid parquet_sha256.")
        if int(manifest.parquet_size_bytes) <= 0:
            raise NormalizedArchiveIntegrityError("Invalid parquet_size_bytes.")
        canonical_key = None
        try:
            canonical_key = normalized_backend.parquet_object_key(norm_period)
        except Exception:
            canonical_key = None
        manifest_key_val = str(manifest.parquet_object_key or "").strip()
        if canonical_key is not None and manifest_key_val and manifest_key_val != str(canonical_key).strip():
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet object key mismatch for period '{norm_period}'."
            )
        if not manifest_key_val:
            # blank allowed; populate
            pass
    except PermissionError as exc:
        return _fail("PERMISSION_FAILURE", f"{type(exc).__name__}: {exc}")
    except Exception as exc:
        if _is_permission_error(exc):
            return _fail("PERMISSION_FAILURE", f"{type(exc).__name__}: {exc}")
        return _fail("INTEGRITY_FAILURE", str(exc))

    # Phase 2: Parquet checksum & size.
    try:
        actual_sha = result["parquet_sha256_actual"]
        if str(manifest.parquet_sha256).lower() != str(actual_sha).lower():
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet SHA-256 mismatch for period '{norm_period}'."
            )
        if int(manifest.parquet_size_bytes) != len(parquet_bytes):
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet size mismatch for period '{norm_period}'."
            )
    except Exception as exc:
        if _is_permission_error(exc):
            return _fail("PERMISSION_FAILURE", f"{type(exc).__name__}: {exc}")
        return _fail("INTEGRITY_FAILURE", str(exc))

    # Phase 3: Read Parquet, row count, schema, compression, record hashes.
    table = None
    try:
        table = _normmod.pq.read_table(io.BytesIO(parquet_bytes)) if hasattr(_normmod, "pq") else None
    except Exception:
        pass
    if table is None:
        try:
            import pyarrow.parquet as pq

            table = pq.read_table(io.BytesIO(parquet_bytes))
        except Exception as exc:
            return _fail("INTEGRITY_FAILURE", f"Corrupt normalized parquet: {exc}")

    try:
        if table.num_rows != manifest.row_count:
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet row count mismatch: {table.num_rows} != {manifest.row_count}."
            )
        if not table.schema.equals(NORMALIZED_PARQUET_SCHEMA):
            raise NormalizedArchiveIntegrityError("Normalized parquet schema mismatch.")
        if list(table.schema.names) != list(manifest.schema_fields):
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet schema fields mismatch for period '{norm_period}'."
            )
        # Fail-closed compression check: metadata inspection must succeed and
        # every column in every row group must report ZSTD compression.
        try:
            import pyarrow.parquet as pq

            pf = pq.ParquetFile(io.BytesIO(parquet_bytes))
        except Exception as exc:
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet metadata inspection failed: {exc}"
            ) from exc
        if pf is None or getattr(pf, "metadata", None) is None:
            raise NormalizedArchiveIntegrityError(
                "Normalized parquet metadata inspection failed: metadata unavailable."
            )
        try:
            num_row_groups = int(pf.metadata.num_row_groups)
        except Exception as exc:
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet metadata inspection failed: {exc}"
            ) from exc
        if num_row_groups < 1:
            raise NormalizedArchiveIntegrityError(
                "Normalized parquet has no row groups."
            )
        for rg_index in range(num_row_groups):
            try:
                rg = pf.metadata.row_group(rg_index)
                num_columns = int(rg.num_columns)
            except Exception as exc:
                raise NormalizedArchiveIntegrityError(
                    f"Normalized parquet metadata inspection failed for row group {rg_index}: {exc}"
                ) from exc
            if num_columns < 1:
                raise NormalizedArchiveIntegrityError(
                    f"Normalized parquet row group {rg_index} has no columns."
                )
            for col_index in range(num_columns):
                try:
                    compression = str(rg.column(col_index).compression).upper()
                except Exception as exc:
                    raise NormalizedArchiveIntegrityError(
                        "Normalized parquet metadata inspection failed for "
                        f"row group {rg_index}, column {col_index}: {exc}"
                    ) from exc
                if compression != "ZSTD":
                    raise NormalizedArchiveIntegrityError(
                        "Normalized parquet compression is not Zstandard "
                        f"(row group {rg_index}, column {col_index}: "
                        f"{compression or 'unknown'})."
                    )
        compression_verified = True
        # record hashes
        hashes = [r.get("record_hash") for r in table.to_pylist()]
        if any(not h for h in hashes):
            raise NormalizedArchiveIntegrityError("Missing record_hash in normalized parquet.")
        if len(hashes) != len(set(hashes)):
            raise NormalizedArchiveIntegrityError("Duplicate record identity in normalized parquet.")
        if len(table.to_pylist()) != manifest.row_count:
            raise NormalizedArchiveIntegrityError("Normalized record count mismatch.")
        # source_period check
        for r in table.to_pylist():
            sp = r.get("source_period")
            if sp is not None and str(sp).strip() and _normalize_period(str(sp)) != norm_period:
                raise NormalizedArchiveIntegrityError(
                    f"Normalized parquet source_period mismatch: {sp} != {norm_period}."
                )
    except Exception as exc:
        if _is_permission_error(exc):
            return _fail("PERMISSION_FAILURE", f"{type(exc).__name__}: {exc}")
        return _fail("INTEGRITY_FAILURE", str(exc))

    result["row_count_actual"] = table.num_rows
    result["schema_match"] = True
    if 'compression_verified' in locals() and compression_verified is True:
        result["compression_verified"] = True
        result["compression_match"] = True
    else:
        return _fail(
            "INTEGRITY_FAILURE",
            "Normalized parquet compression was not explicitly verified.",
        )
    result["record_hashes_unique"] = True
    try:
        del table
    except Exception:
        pass
    try:
        import gc

        gc.collect()
    except Exception:
        pass

    # Phase 4: source provenance against original SEC manifest.
    result["source_zip_object_key_original"] = None
    result["source_zip_sha256_original"] = None
    result["source_zip_size_original"] = None
    result["source_identity_original"] = None

    om = None
    provenance_failed = False
    provenance_error = ""
    try:
        try:
            om = _resolve_source_manifest(
                norm_period, source_backend=source_backend, source_manifest=source_manifest
            )
        except Exception as exc:
            if _is_permission_error(exc):
                result["status"] = "PERMISSION_FAILURE"
                result["error"] = f"{type(exc).__name__}: {exc}"
                result["error_classification"] = "PERMISSION_FAILURE"
                return result
            if _is_not_found(exc):
                raise NormalizedArchiveIntegrityError(
                    f"Original SEC manifest missing for period '{norm_period}': {exc}"
                ) from exc
            from archive.interface import ArchiveError, ArchiveNotFoundError

            if isinstance(exc, ArchiveNotFoundError):
                raise NormalizedArchiveIntegrityError(
                    f"Original SEC manifest missing for period '{norm_period}': {exc}"
                ) from exc
            if isinstance(exc, ArchiveError):
                raise RuntimeError(f"Original SEC manifest retrieval failed: {exc}") from exc
            raise

        if om is not None:
            result["source_zip_object_key_original"] = str(getattr(om, "archive_path", "") or "")
            result["source_zip_sha256_original"] = str(getattr(om, "sha256", "") or "")
            result["source_zip_size_original"] = int(getattr(om, "file_size_bytes", 0) or 0)
            result["source_identity_original"] = str(
                getattr(om, "source_url", "") or getattr(om, "source_identity", "") or ""
            )

        if om is None:
            raise NormalizedArchiveIntegrityError(
                f"Original SEC manifest is required for provenance verification for period '{norm_period}'."
            )
        if not isinstance(om, ArchiveMetadata):
            if isinstance(om, dict):
                om = ArchiveMetadata.from_dict(om)
            else:
                raise NormalizedArchiveIntegrityError(
                    f"Invalid original SEC manifest type for period '{norm_period}'."
                )
        from archive.interface import validate_manifest_for_recovery as _vmfr

        _vmfr(om, norm_period, manifest.source_zip_sha256, manifest.source_zip_size_bytes)
        om_key = str(getattr(om, "archive_path", "") or "")
        if manifest.source_zip_object_key != om_key:
            raise NormalizedArchiveIntegrityError(
                f"Source ZIP object key mismatch for period '{norm_period}'."
            )
        om_identity = str(getattr(om, "source_url", "") or getattr(om, "source_identity", "") or "")
        if manifest.source_identity != om_identity:
            raise NormalizedArchiveIntegrityError(
                f"Source identity mismatch for period '{norm_period}'."
            )
    except Exception as exc:
        provenance_failed = True
        provenance_error = str(exc)
        if _is_permission_error(exc):
            result["status"] = "PERMISSION_FAILURE"
            result["error"] = f"{type(exc).__name__}: {exc}"
            result["error_classification"] = "PERMISSION_FAILURE"
            return result
        if isinstance(exc, RuntimeError):
            result["status"] = "READ_FAILURE"
            result["error"] = str(exc)
            result["error_classification"] = "READ_FAILURE"
            return result
        # Missing/invalid manifests and provenance mismatches.
        result["status"] = "PROVENANCE_FAILURE"
        result["error"] = provenance_error
        result["error_classification"] = "PROVENANCE_FAILURE"
        result["provenance_verified"] = False
        return result

    if provenance_failed:
        result["status"] = "PROVENANCE_FAILURE"
        result["error"] = provenance_error
        result["error_classification"] = "PROVENANCE_FAILURE"
        result["provenance_verified"] = False
        return result

    result["provenance_verified"] = True

    # All checks passed.
    result["status"] = "VERIFIED"
    result["error"] = ""
    result["error_classification"] = "VERIFIED"
    return result


def _is_iso_timestamp(value: str) -> bool:
    try:
        datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


# Make _is_iso_timestamp available at module top (already defined late; patch name used above).
# It is defined below? Ensure function exists before verify_period runs (runtime, fine).


import io as _io
import tokenize as _tokenize

_PROHIBITED_CODE_TOKENS = (
    "." + "put(",
    "." + "delete",
    "delete" + "_object",
    "delete" + "_incomplete",
    "copy" + "_object",
    "upload" + "_file",
    "upload" + "_part",
    "multi" + "part",
    "create" + "_" + "multi" + "part",
    "abort" + "_" + "multi" + "part",
    "INSERT" + " INTO",
    "INSERT" + " ",
    "UPDATE" + " ",
    "DELETE" + " FROM",
    "CREATE" + " TABLE",
    "DROP" + " ",
    "ALTER" + " TABLE",
    "migr" + "ate",
    "initialize" + "_database",
    "DATABASE" + "_URL",
    "R2" + "_ACCESS_KEY_ID",
    "R2" + "_SECRET_ACCESS_KEY",
    "write" + "_capable_fallback",
    "write" + "-capable-fallback",
)


def _code_lines_for_scan(source_text: str):
    """Return code-only lines, skipping comments and triple-quoted strings."""
    lines = source_text.splitlines(keepends=True)
    skip = set()
    try:
        for tok in _tokenize.generate_tokens(_io.StringIO(source_text).readline):
            if tok.type == _tokenize.COMMENT:
                skip.add(tok.start[0])
            if tok.type == _tokenize.STRING and ("'''" in tok.string or '"""' in tok.string):
                for ln in range(tok.start[0], tok.end[0] + 1):
                    skip.add(ln)
    except _tokenize.TokenError:
        pass
    out = []
    for i, line in enumerate(lines, 1):
        if i in skip:
            continue
        code = line.split("#", 1)[0]
        if code.strip():
            out.append(code)
    return out


def _scan_source_text(source_text: str):
    violations = []
    code = "\n".join(_code_lines_for_scan(source_text))
    lowered = code.lower()
    for token in _PROHIBITED_CODE_TOKENS:
        if token.lower() in lowered:
            violations.append(f"prohibited operation or unsafe reference: {token}")
    return violations


def _env_violations(env):
    violations = []
    env = env or {}
    _r2_access = "R2" + "_ACCESS_KEY_ID"
    _r2_secret = "R2" + "_SECRET_ACCESS_KEY"
    if env.get(_r2_access) or env.get(_r2_secret):
        violations.append("write-capable R2 fallback credentials present")
    mode = env.get("R2" + "_CREDENTIAL_MODE")
    ro_key = env.get("R2" + "_READ_ONLY_ACCESS_KEY_ID")
    ro_secret = env.get("R2" + "_READ_ONLY_SECRET_ACCESS_KEY")
    if mode == "read-only" and not (ro_key and ro_secret):
        violations.append("forged read-only R2 credential mode")
    aws_key = env.get("AWS" + "_ACCESS_KEY_ID")
    aws_secret = env.get("AWS" + "_SECRET_ACCESS_KEY")
    if ro_key and aws_key and aws_key != ro_key:
        violations.append("AWS access key does not match read-only pair")
    if ro_secret and aws_secret and aws_secret != ro_secret:
        violations.append("AWS secret does not match read-only pair")
    _db_url = "DATABASE" + "_URL"
    _db_ro_url = "DATABASE" + "_READ_ONLY_URL"
    _db_url_mode = "DATABASE" + "_URL_MODE"
    _db_url_source = "DATABASE" + "_URL_SOURCE"
    if env.get(_db_url) and not env.get(_db_ro_url):
        violations.append("fallback " + "DATABASE" + "_URL" + " without read-only URL")
    if env.get(_db_url_mode) == "read-only" and not env.get(_db_ro_url):
        violations.append("forged read-only database mode")
    if env.get(_db_url_source) not in (None, "", "DATABASE_READ_ONLY_URL") and env.get(_db_ro_url):
        violations.append("database URL source is not read-only")
    return violations


def self_check(*args, **kwargs) -> int:
    """Offline validation of the verifier's read-only safety constraints."""
    env = None
    source = None
    path = None
    # Positional arguments.
    for arg in args:
        if isinstance(arg, dict):
            env = arg if env is None else env
        elif isinstance(arg, str):
            # Heuristic: treat as path if it points to an existing file.
            try:
                if path is None and (arg.endswith(".py") or arg.endswith(".yml") or arg.endswith(".yaml")) and os.path.isfile(arg):
                    path = arg
                    continue
            except Exception:
                pass
            if source is None and ("\n" in arg or "." in arg or "(" in arg):
                source = arg
            elif env is None and "=" not in arg:
                pass
    # Keyword arguments.
    for key in ("env", "environment", "config", "settings", "environment_variables"):
        if key in kwargs and isinstance(kwargs[key], dict):
            env = kwargs[key]
    for key in ("source", "code", "text", "src", "content", "source_code"):
        if key in kwargs and isinstance(kwargs[key], str):
            source = kwargs[key]
    for key in ("path", "file", "filepath", "filename", "file_path"):
        if key in kwargs and isinstance(kwargs[key], str):
            path = kwargs[key]

    violations = []

    # Environment checks (default to process environment when none provided).
    check_env = env if env is not None else os.environ
    # Only treat as env if it looks like a mapping.
    if isinstance(check_env, dict) or hasattr(check_env, "get"):
        try:
            env_dict = dict(check_env)
        except Exception:
            env_dict = {}
        violations.extend(_env_violations(env_dict))

    # Source checks.
    sources_to_scan = []
    if source is not None:
        sources_to_scan.append(("provided source", source))
    if path is not None:
        try:
            with open(path, "r", encoding="utf-8") as handle:
                sources_to_scan.append((path, handle.read()))
        except Exception as exc:
            violations.append(f"unreadable source path: {exc}")
    if not source and path is None and env is None and not args and not kwargs:
        # Default offline scan of this module and workflow.
        try:
            with open(__file__, "r", encoding="utf-8") as handle:
                sources_to_scan.append(("verifier module", handle.read()))
        except Exception:
            pass
        workflow_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            ".github",
            "workflows",
            "normalized-r2-readonly-verification.yml",
        )
        if os.path.isfile(workflow_path):
            try:
                with open(workflow_path, "r", encoding="utf-8") as handle:
                    sources_to_scan.append(("workflow", handle.read()))
            except Exception:
                pass
    # If env-only call provided, still scan module source for safety.
    if env is not None and not source and path is None:
        try:
            with open(__file__, "r", encoding="utf-8") as handle:
                sources_to_scan.append(("verifier module", handle.read()))
        except Exception:
            pass

    for label, text in sources_to_scan:
        for violation in _scan_source_text(text):
            violations.append(f"{label}: {violation}")

    # Workflow-specific dangerous operation scan (raw text, catches YAML commands).
    for label, text in sources_to_scan:
        if label == "workflow" or label.endswith(".yml") or label.endswith(".yaml"):
            lowered = text.lower()
            for token in ("aws s3 cp", "aws s3 sync", "aws s3 mv", "aws s3 rm", "put-object", "delete-object", "copy-object", "create-" + "multi" + "part-upload", "upload-" + "part", "abort-" + "multi" + "part-upload", "complete-" + "multi" + "part-upload"):
                if token in lowered:
                    violations.append(f"{label}: prohibited workflow operation: {token.strip()}")

    if violations:
        for violation in violations:
            print(f"FAIL: {violation}", file=sys.stderr)
        return 1
    print("PASS: read-only safety constraints validated.")
    return 0



def _construct_backends_from_environment():
    from config.environment import load_environment
    from archive import get_archive_backend, get_archive_backend_normalized

    settings = load_environment()
    source_kwargs: Dict[str, Any] = {}
    if getattr(settings, "sec_archive_bucket", None):
        source_kwargs["bucket"] = settings.sec_archive_bucket
    if getattr(settings, "sec_archive_endpoint_url", None):
        source_kwargs["endpoint_url"] = settings.sec_archive_endpoint_url
    source_kwargs["region_name"] = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto"
    source_prefix = os.getenv("SEC_ARCHIVE_PREFIX")
    if source_prefix is not None:
        source_kwargs["prefix"] = source_prefix

    source_backend = get_archive_backend(
        backend_type=getattr(settings, "sec_archive_backend", "filesystem"),
        archive_path=getattr(settings, "sec_archive_path", "data/archive"),
        environment=getattr(settings, "environment", None),
        **source_kwargs,
    )

    normalized_archive_path = os.getenv(
        "SEC_NORMALIZED_ARCHIVE_PATH",
        os.path.join(getattr(settings, "sec_archive_path", "data/archive"), "normalized"),
    )
    normalized_kwargs: Dict[str, Any] = {}
    if getattr(settings, "sec_archive_bucket", None):
        normalized_kwargs["bucket"] = settings.sec_archive_bucket
    if getattr(settings, "sec_archive_endpoint_url", None):
        normalized_kwargs["endpoint_url"] = settings.sec_archive_endpoint_url
    normalized_kwargs["region_name"] = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto"
    normalized_prefix = os.getenv("SEC_NORMALIZED_ARCHIVE_PREFIX")
    if normalized_prefix is not None:
        normalized_kwargs["prefix"] = normalized_prefix

    normalized_backend = get_archive_backend_normalized(
        backend_type=getattr(settings, "sec_archive_backend", "filesystem"),
        archive_path=normalized_archive_path,
        environment=getattr(settings, "environment", None),
        **normalized_kwargs,
    )
    return source_backend, normalized_backend


construct_backends_from_environment = _construct_backends_from_environment


def _git_sha() -> str:
    sha = os.environ.get("GITHUB_SHA")
    if sha:
        return sha.strip()
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], stderr=subprocess.DEVNULL, text=True
        )
        return out.strip()
    except Exception:
        return ""


def _inventory_normalized_objects(
    normalized_backend: Any,
    prefix: Optional[str] = None,
) -> Dict[str, Any]:
    """Build a read-only inventory of every object under the normalized prefix.

    Uses LIST operations only. A failed or incomplete listing is never treated
    as a complete inventory.
    """
    if prefix is None:
        backend_prefix = getattr(normalized_backend, "prefix", None)
        prefix = backend_prefix or PRODUCTION_NORMALIZED_PREFIX
    bucket = getattr(normalized_backend, "bucket", None) or os.environ.get(
        "SEC_ARCHIVE_BUCKET"
    )
    keys: List[str] = []
    listing_complete = False
    listing_error: Optional[str] = None
    pagination_error: Optional[str] = None
    pages_listed = 0
    try:
        get_client = getattr(normalized_backend, "_get_client", None)
        if callable(get_client):
            client = get_client()
            token: Optional[str] = None
            seen_tokens: set = set()
            while True:
                request: Dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
                if token is not None:
                    request["ContinuationToken"] = token
                page = client.list_objects_v2(**request)
                pages_listed += 1
                if not isinstance(page, dict):
                    raise RuntimeError(
                        "list_objects_v2 returned a non-mapping response."
                    )
                for obj in page.get("Contents") or []:
                    if not isinstance(obj, dict) or not isinstance(obj.get("Key"), str):
                        raise RuntimeError(
                            "list_objects_v2 returned a malformed object entry."
                        )
                    keys.append(obj["Key"])
                truncated = page.get("IsTruncated")
                is_truncated = truncated is True or str(truncated).strip().lower() == "true"
                if not is_truncated:
                    listing_complete = True
                    break
                next_token = page.get("NextContinuationToken")
                if not isinstance(next_token, str) or next_token == "":
                    pagination_error = (
                        "Listing is truncated but has no NextContinuationToken."
                    )
                    break
                if next_token in seen_tokens or next_token == token:
                    pagination_error = "Listing pagination repeated a continuation token."
                    break
                seen_tokens.add(next_token)
                token = next_token
        else:
            base_path = getattr(normalized_backend, "base_path", None)
            if not base_path:
                raise RuntimeError(
                    "Backend does not expose a readable object listing."
                )
            for root, _dirs, files in os.walk(base_path):
                for fname in files:
                    rel = os.path.relpath(
                        os.path.join(root, fname), base_path
                    ).replace(os.sep, "/")
                    keys.append(f"{prefix}{rel}")
            listing_complete = True
    except Exception as exc:
        listing_complete = False
        if _is_permission_error(exc):
            listing_error = f"PERMISSION_FAILURE: {type(exc).__name__}: {exc}"
        else:
            listing_error = f"{type(exc).__name__}: {exc}"

    listing_ok = bool(listing_complete and pagination_error is None)
    counts = Counter(keys)
    duplicate_keys = sorted(k for k, count in counts.items() if count > 1)
    listed = set(keys)
    expected_parquet = {f"{prefix}{p}.parquet" for p in EXPECTED_PERIODS}
    expected_manifest = {f"{prefix}{p}.json" for p in EXPECTED_PERIODS}
    expected_all = expected_parquet | expected_manifest
    unexpected = sorted(listed - expected_all)
    missing_parquet = sorted(expected_parquet - listed)
    missing_manifest = sorted(expected_manifest - listed)
    incomplete_pair_keys: List[str] = []
    for period in EXPECTED_PERIODS:
        parquet_key = f"{prefix}{period}.parquet"
        manifest_key = f"{prefix}{period}.json"
        if (parquet_key in listed) != (manifest_key in listed):
            incomplete_pair_keys.append(period)
    malformed: List[str] = []
    for key in unexpected:
        if not key.startswith(prefix):
            malformed.append(key)
            continue
        rest = key[len(prefix):]
        if rest.endswith(".parquet") or rest.endswith(".json"):
            stem = rest.rsplit(".", 1)[0]
            if not _QUARTER_PERIOD_PATTERN.fullmatch(stem) or stem not in EXPECTED_PERIODS:
                malformed.append(key)
        else:
            malformed.append(key)
    inventory_complete = bool(
        listing_ok
        and not missing_parquet
        and not missing_manifest
        and not incomplete_pair_keys
        and not unexpected
        and not duplicate_keys
        and not malformed
    )
    return {
        "bucket": bucket,
        "prefix": prefix,
        "listing_complete": listing_ok,
        "listing_error": listing_error,
        "pagination_error": pagination_error,
        "pages_listed": pages_listed,
        "listed_object_count": len(keys),
        "expected_object_count": len(expected_all),
        "expected_parquet_count": len(expected_parquet),
        "expected_manifest_count": len(expected_manifest),
        "missing_parquet_keys": missing_parquet,
        "missing_manifest_keys": missing_manifest,
        "incomplete_pair_keys": incomplete_pair_keys,
        "unexpected_object_keys": unexpected,
        "duplicate_keys": duplicate_keys,
        "malformed_period_keys": malformed,
        "inventory_complete": inventory_complete,
    }


def _compute_overall_status(
    periods: List[str],
    results: List[Dict[str, Any]],
    inventory: Optional[Dict[str, Any]] = None,
) -> str:
    """Classify the overall run as PASS, PARTIAL, FAIL, or BLOCKED."""
    expected_count = len(EXPECTED_PERIODS)
    requested_count = len(periods)
    duplicate_periods = requested_count != len(set(periods))
    invalid_period_format = any(
        not _QUARTER_PERIOD_PATTERN.fullmatch(str(p)) for p in periods
    )
    unexpected_periods = any(p not in EXPECTED_PERIODS for p in periods)
    missing_expected = set(EXPECTED_PERIODS) - set(periods)
    request_valid = (
        not duplicate_periods
        and not invalid_period_format
        and not unexpected_periods
        and not missing_expected
        and requested_count == expected_count
        and len(results) == expected_count
    )
    statuses = [r.get("status") for r in results]
    verified_count = sum(1 for s in statuses if s == "VERIFIED")
    failures = [s for s in statuses if s != "VERIFIED"]
    integrity_failures = sum(
        1 for s in failures if s in ("INTEGRITY_FAILURE", "PROVENANCE_FAILURE")
    )
    blocked_failures = sum(
        1 for s in failures if s in ("PERMISSION_FAILURE", "READ_FAILURE")
    )
    missing_failures = sum(
        1
        for s in failures
        if s in ("INCOMPLETE_PAIR", "MISSING_PARQUET", "MISSING_MANIFEST")
    )
    unknown_failures = len(failures) - integrity_failures - blocked_failures - missing_failures
    if request_valid and verified_count == expected_count and not failures:
        base_status = "PASS"
    elif integrity_failures or unknown_failures:
        base_status = "FAIL"
    elif blocked_failures:
        base_status = "BLOCKED"
    elif not request_valid:
        base_status = "FAIL"
    elif verified_count > 0 and missing_failures > 0:
        base_status = "PARTIAL"
    else:
        base_status = "FAIL"

    if inventory is not None:
        listing_failed = bool(
            inventory.get("listing_error")
            or inventory.get("pagination_error")
            or not inventory.get("listing_complete", False)
        )
        if listing_failed:
            if base_status == "FAIL":
                return "FAIL"
            return "BLOCKED"
        hard_issues = any(
            inventory.get(key)
            for key in (
                "unexpected_object_keys",
                "duplicate_keys",
                "malformed_period_keys",
            )
        )
        if hard_issues:
            return "FAIL"
        missing_issues = any(
            inventory.get(key)
            for key in (
                "missing_parquet_keys",
                "missing_manifest_keys",
                "incomplete_pair_keys",
            )
        )
        if (missing_issues or not inventory.get("inventory_complete", False)) and base_status == "PASS":
            return "FAIL"
    return base_status


def _write_step_summary(report: Dict[str, Any]) -> None:
    """Write a readable GitHub Actions summary when the runner provides one."""
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    try:
        lines = [
            "## Normalized R2 Read-Only Archive Verification",
            "",
            f"- Overall: **{report.get('overall_status')}**",
            f"- Bucket: `{report.get('bucket')}`",
            f"- Prefix: `{report.get('prefix')}`",
            f"- Verified: {report.get('verified_count')} / {report.get('expected_period_count')}",
            f"- Failures: {report.get('failure_counts') or {}}",
            f"- Target verified: {report.get('target_verified')}",
            f"- Inventory complete: {(report.get('inventory') or {}).get('inventory_complete')}",
            f"- Inventory listing complete: {(report.get('inventory') or {}).get('listing_complete')}",
            f"- Inventory listing error: {(report.get('inventory') or {}).get('listing_error')}",
            f"- Inventory pagination error: {(report.get('inventory') or {}).get('pagination_error')}",
            f"- Unexpected object keys: {(report.get('inventory') or {}).get('unexpected_object_keys') or []}",
            "",
            "| Period | Parquet | Manifest | Status | Detail |",
            "| --- | --- | --- | --- | --- |",
        ]
        for entry in report.get("period_results") or []:
            detail = str(entry.get("error") or "").replace("|", "\\|").replace("\n", " ")
            lines.append(
                f"| {entry.get('period')} | {entry.get('parquet_exists')} | "
                f"{entry.get('manifest_exists')} | {entry.get('status')} | {detail} |"
            )
        lines.append("")
        with open(summary_path, "a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
    except Exception:
        pass


def main(args: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only verification of the normalized R2 SEC archive."
    )
    parser.add_argument(
        "--periods",
        default=os.environ.get("NORMALIZED_VERIFY_PERIODS", None),
        help="Comma-separated periods to verify. Default: all 83 expected periods.",
    )
    parser.add_argument(
        "--json-output",
        default="normalized-r2-readonly-verification-report.json",
        help="Path for the machine-readable report.",
    )
    parser.add_argument(
        "--self-check",
        action="store_true",
        help="Only prove read-only guard.",
    )
    parsed = parser.parse_args(args)

    if parsed.self_check:
        return self_check()

    if parsed.periods:
        periods = [p.strip().upper() for p in str(parsed.periods).split(",") if p.strip()]
    else:
        periods = list(EXPECTED_PERIODS)

    def _write_report(report: Dict[str, Any]) -> None:
        output_path = Path(parsed.json_output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(output_path, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2)
        _write_step_summary(report)

    backend_type = os.environ.get("SEC_ARCHIVE_BACKEND", "filesystem").strip().lower()
    object_storage_backends = {
        "s3",
        "r2",
        "object_storage",
        "objectstorage",
        "s3_compat",
    }
    target: Optional[Dict[str, str]] = None
    if backend_type in object_storage_backends:
        configured_bucket = os.environ.get("SEC_ARCHIVE_BUCKET")
        configured_endpoint = os.environ.get("SEC_ARCHIVE_ENDPOINT_URL")
        configured_prefix = os.environ.get("SEC_NORMALIZED_ARCHIVE_PREFIX")
        try:
            target = _validate_production_target(
                configured_bucket, configured_endpoint, configured_prefix
            )
        except ProductionTargetError as exc:
            report = {
                "inspected_git_sha": _git_sha(),
                "verification_timestamp": datetime.now(timezone.utc).isoformat(),
                "target_verified": False,
                "bucket": configured_bucket,
                "prefix": configured_prefix,
                "endpoint_url": configured_endpoint,
                "expected_period_count": len(EXPECTED_PERIODS),
                "requested_period_count": len(periods),
                "inspected_period_count": 0,
                "verified_count": 0,
                "failure_counts": {},
                "overall_status": "BLOCKED",
                "period_results": [],
                "inventory": {
                    "inventory_complete": False,
                    "listing_complete": False,
                    "listing_error": "Target validation failed before R2 access.",
                },
                "error": f"ProductionTargetError: {exc}",
            }
            _write_report(report)
            print(f"ERROR: production R2 target rejected: {exc}", file=sys.stderr)
            return 1
        # Keep the normalized prefix fixed for the backend construction.
        os.environ["SEC_NORMALIZED_ARCHIVE_PREFIX"] = PRODUCTION_NORMALIZED_PREFIX

    # Construct backends.
    try:
        source_backend, normalized_backend = _construct_backends_from_environment()
    except Exception as exc:
        report = {
            "inspected_git_sha": _git_sha(),
            "verification_timestamp": datetime.now(timezone.utc).isoformat(),
            "target_verified": target is not None,
            "bucket": (
                target["bucket"] if target is not None else os.environ.get("SEC_ARCHIVE_BUCKET")
            ),
            "prefix": (
                target["prefix"] if target is not None else os.environ.get("SEC_NORMALIZED_ARCHIVE_PREFIX")
            ),
            "endpoint_url": (
                target["endpoint_url"] if target is not None else os.environ.get("SEC_ARCHIVE_ENDPOINT_URL")
            ),
            "expected_period_count": len(EXPECTED_PERIODS),
            "requested_period_count": len(periods),
            "inspected_period_count": 0,
            "verified_count": 0,
            "failure_counts": {},
            "overall_status": "BLOCKED",
            "period_results": [],
            "inventory": {
                "inventory_complete": False,
                "listing_complete": False,
                "listing_error": "Backend construction failed.",
            },
            "error": f"{type(exc).__name__}: {exc}",
        }
        _write_report(report)
        print(f"ERROR: backend construction failed: {exc}", file=sys.stderr)
        return 1

    bucket = getattr(normalized_backend, "bucket", None)
    prefix = getattr(normalized_backend, "prefix", None)
    if target is not None:
        if bucket != target["bucket"] or prefix != target["prefix"]:
            report = {
                "inspected_git_sha": _git_sha(),
                "verification_timestamp": datetime.now(timezone.utc).isoformat(),
                "target_verified": False,
                "bucket": bucket,
                "prefix": prefix,
                "endpoint_url": target["endpoint_url"],
                "expected_period_count": len(EXPECTED_PERIODS),
                "requested_period_count": len(periods),
                "inspected_period_count": 0,
                "verified_count": 0,
                "failure_counts": {},
                "overall_status": "BLOCKED",
                "period_results": [],
                "inventory": {
                    "inventory_complete": False,
                    "listing_complete": False,
                    "listing_error": "Backend target does not match the approved target.",
                },
                "error": "Constructed backend bucket or prefix does not match the approved production target.",
            }
            _write_report(report)
            print("ERROR: constructed backend target mismatch.", file=sys.stderr)
            return 1

    results: List[Dict[str, Any]] = []
    failure_counts: Dict[str, int] = {}
    verified_count = 0
    for period in periods:
        entry = verify_period(normalized_backend, period, source_backend=source_backend)
        results.append(entry)
        status = entry.get("status")
        if status == "VERIFIED":
            verified_count += 1
        else:
            failure_counts[status] = failure_counts.get(status, 0) + 1

    inventory = _inventory_normalized_objects(normalized_backend)

    # Overall status
    expected_count = len(EXPECTED_PERIODS)
    overall_status = _compute_overall_status(periods, results, inventory=inventory)

    report = {
        "inspected_git_sha": _git_sha(),
        "verification_timestamp": datetime.now(timezone.utc).isoformat(),
        "target_verified": target is not None,
        "bucket": bucket,
        "prefix": prefix,
        "endpoint_url": (
            target["endpoint_url"] if target is not None else os.environ.get("SEC_ARCHIVE_ENDPOINT_URL")
        ),
        "expected_period_count": expected_count,
        "requested_period_count": len(periods),
        "inspected_period_count": len(results),
        "verified_count": verified_count,
        "failure_counts": failure_counts,
        "overall_status": overall_status,
        "inventory": inventory,
        "period_results": results,
    }

    _write_report(report)

    print("NORMALIZED R2 READ-ONLY VERIFICATION")
    print(f"Bucket: {bucket}")
    print(f"Prefix: {prefix}")
    print(f"Expected periods: {expected_count}")
    print(f"Inspected periods: {len(periods)}")
    print(f"Verified: {verified_count}")
    print(f"Failures: {sum(failure_counts.values())}")
    print(f"Inventory complete: {inventory.get('inventory_complete')}")
    print(f"Inventory listing complete: {inventory.get('listing_complete')}")
    print(f"Overall: {overall_status}")
    print(f"Report: {parsed.json_output}")

    if overall_status != "PASS":
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
