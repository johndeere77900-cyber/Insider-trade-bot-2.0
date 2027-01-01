"""Historical export runner for normalized SEC Parquet archives.

This module discovers SEC periods from the authoritative original archive
catalog, validates each source ZIP and manifest, builds deterministic
normalized Parquet payloads, and produces a machine-readable JSON report plus
a concise human-readable summary.

Safety properties:

- The production target is fixed to the approved bucket, endpoint and
  normalized prefix. Alternate targets, traversal and unexpected keys fail
  before any archive object is read or written.
- Dry-run performs no archive writes. Execute writes only missing objects
  conditionally and never overwrites or deletes existing archive objects.
- The process exits non-zero on any missing source, failed conversion,
  conflict, incomplete pair or integrity failure.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlsplit

from archive import get_archive_backend, get_archive_backend_normalized
from archive.filesystem import FilesystemSECArchive
from archive.interface import ArchiveError, ArchiveIntegrityError, ArchiveNotFoundError
from archive.normalized import (
    NormalizedArchiveError,
    NormalizedArchiveExistsError,
    NormalizedArchiveIntegrityError,
    NormalizedRecordValidationError,
    FilesystemNormalizedArchive,
    S3NormalizedArchive,
    build_normalized_parquet,
    export_period_to_normalized_archive,
    load_verified_normalized_archive_payload,
    manifests_equivalent,
)

PRODUCTION_R2_BUCKET = "insider-trade-sec-archive"
PRODUCTION_R2_ACCOUNT_ID = "bbabea79bc1f5e9865bfc12028351374"
PRODUCTION_R2_ENDPOINT_HOST = f"{PRODUCTION_R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
PRODUCTION_R2_ENDPOINT_URL = f"https://{PRODUCTION_R2_ENDPOINT_HOST}"
PRODUCTION_NORMALIZED_PREFIX = "sec-archives/normalized/"
EXPECTED_START_PERIOD = "2006-Q1"
EXPECTED_END_PERIOD = "2026-Q3"
EXPECTED_PERIOD_COUNT = 83


class NormalizedTargetError(ValueError):
    """Raised when the configured R2 target or object key is not approved."""


def validate_production_target(
    bucket: Any,
    endpoint_url: Any,
    prefix: Any,
) -> Dict[str, str]:
    """Validate the exact production R2 bucket, endpoint and normalized prefix."""
    if not isinstance(bucket, str) or bucket != PRODUCTION_R2_BUCKET:
        raise NormalizedTargetError(
            f"R2 bucket must equal '{PRODUCTION_R2_BUCKET}'."
        )
    if not isinstance(endpoint_url, str) or endpoint_url.strip() == "":
        raise NormalizedTargetError(
            "R2 endpoint URL is required and must be an HTTPS URL."
        )
    if endpoint_url != endpoint_url.strip() or any(ch.isspace() for ch in endpoint_url):
        raise NormalizedTargetError("R2 endpoint URL must not contain whitespace.")
    try:
        parsed = urlsplit(endpoint_url)
    except Exception as exc:
        raise NormalizedTargetError(f"Malformed R2 endpoint URL: {exc}") from exc
    if parsed.scheme.lower() != "https":
        raise NormalizedTargetError("R2 endpoint URL must use HTTPS only.")
    if parsed.username is not None or parsed.password is not None:
        raise NormalizedTargetError("R2 endpoint URL must not contain user information.")
    if parsed.netloc.lower() != PRODUCTION_R2_ENDPOINT_HOST:
        raise NormalizedTargetError(
            "R2 endpoint host must equal the approved Cloudflare account endpoint "
            f"'{PRODUCTION_R2_ENDPOINT_HOST}'."
        )
    if parsed.port is not None:
        raise NormalizedTargetError("R2 endpoint URL must not contain a port.")
    if parsed.path != "":
        raise NormalizedTargetError(
            "R2 endpoint URL must not contain a path (do not embed a bucket name)."
        )
    if parsed.query != "" or parsed.fragment != "":
        raise NormalizedTargetError(
            "R2 endpoint URL must not contain a query string or fragment."
        )
    if not isinstance(prefix, str) or prefix.strip() == "":
        raise NormalizedTargetError("Normalized prefix is required and must not be empty.")
    if prefix != PRODUCTION_NORMALIZED_PREFIX:
        raise NormalizedTargetError(
            f"Normalized prefix must equal '{PRODUCTION_NORMALIZED_PREFIX}'."
        )
    if ".." in prefix or "\\" in prefix or "//" in prefix:
        raise NormalizedTargetError("Normalized prefix must not contain traversal.")
    return {
        "bucket": PRODUCTION_R2_BUCKET,
        "endpoint_url": PRODUCTION_R2_ENDPOINT_URL,
        "prefix": PRODUCTION_NORMALIZED_PREFIX,
    }


def validate_normalized_object_key(period: str, key: Any, suffix: str) -> str:
    """Require the canonical key for one normalized object."""
    norm_period = str(period or "").strip().upper()
    expected = f"{PRODUCTION_NORMALIZED_PREFIX}{norm_period}.{suffix}"
    if not isinstance(key, str) or key != expected:
        raise NormalizedTargetError(
            f"Unexpected normalized object key '{key}'; expected '{expected}'."
        )
    if ".." in key or "\\" in key or "//" in key:
        raise NormalizedTargetError(
            f"Normalized object key '{key}' contains traversal or malformed separators."
        )
    return key


def validate_period_identifier(period: Any) -> str:
    """Require a real quarter identifier with no traversal characters."""
    value = str(period or "").strip().upper()
    if (
        len(value) != 7
        or value[4] != "-"
        or value[5] != "Q"
        or value[6] not in "1234"
        or not value[:4].isdigit()
    ):
        raise NormalizedTargetError(f"Invalid SEC period identifier: {period!r}.")
    return value


def _acquisition_state():
    from data.acquisition_state import AcquisitionStateManager

    return AcquisitionStateManager


def _load_verified_archive_payload():
    from research.research_data_access import load_verified_archive_payload

    return load_verified_archive_payload


def _load_verified_normalized_payload():
    return load_verified_normalized_archive_payload


def _normalize_period(value: Any) -> str:
    AcquisitionStateManager = _acquisition_state()
    return AcquisitionStateManager.normalize_period(str(value or "").strip())


def _quarter_periods(start_period: str, end_period: str) -> List[str]:
    AcquisitionStateManager = _acquisition_state()
    return [item[2] for item in AcquisitionStateManager.parse_period_range(start_period, end_period)]


def _available_source_periods(archive_backend: Any) -> set[str]:
    if archive_backend is None or not hasattr(archive_backend, "list"):
        raise ValueError("Original archive backend is required for period discovery.")
    return {_normalize_period(period) for period in archive_backend.list()}


def _source_manifest_fields(manifest: Any) -> Tuple[str, str, str, int]:
    source_identity = str(
        getattr(manifest, "source_url", "")
        or getattr(manifest, "source_identity", "")
        or ""
    ).strip()
    source_zip_object_key = str(getattr(manifest, "archive_path", "") or "").strip()
    source_zip_sha256 = str(getattr(manifest, "sha256", "") or "").strip()
    source_zip_size_bytes = int(getattr(manifest, "file_size_bytes", 0) or 0)
    return source_identity, source_zip_object_key, source_zip_sha256, source_zip_size_bytes


def _classify_source_error(exc: Exception) -> str:
    """Classify a source-loading failure without guessing from message text."""
    from research.research_data_access import DatasetIntegrityError

    original = getattr(exc, "__cause__", None)
    if original is None:
        original = exc
    if (
        getattr(original, "__cause__", None) is not None
        and not isinstance(original, (ArchiveError, ArchiveIntegrityError, ArchiveNotFoundError, DatasetIntegrityError))
    ):
        original = original.__cause__

    if isinstance(exc, ArchiveNotFoundError) or isinstance(original, ArchiveNotFoundError):
        return "missing_source"
    if isinstance(exc, ArchiveIntegrityError) or isinstance(original, ArchiveIntegrityError):
        return "source_integrity_error"
    if isinstance(exc, ArchiveError) or isinstance(original, ArchiveError):
        return "backend_failure"
    if isinstance(original, (OSError, TimeoutError, ConnectionError, RuntimeError)):
        return "backend_failure"
    if isinstance(original, (ValueError, TypeError, KeyError)):
        return "source_invalid"
    if isinstance(exc, DatasetIntegrityError):
        text = str(exc).lower()
        if "integrity" in text:
            return "source_integrity_error"
        if "retrieval failed" in text and original is not None and not isinstance(
            original, (ValueError, TypeError, KeyError)
        ):
            return "backend_failure"
        return "source_invalid"
    return "backend_failure"


def _classify_build_error(exc: Exception) -> str:
    text = str(exc).lower()
    if "invalid record" in text or "invalid records" in text:
        return "invalid_records"
    if "duplicate" in text:
        return "duplicate_records"
    return "failed"


def _construct_backends_from_environment(dry_run: bool = False) -> Tuple[Any, Any]:
    """Construct real source and normalized backends from configuration.

    Backend construction failures propagate. No objects are written here.
    """
    from config.environment import load_environment

    settings = load_environment()
    source_kwargs: Dict[str, Any] = {}
    if getattr(settings, "sec_archive_bucket", None):
        source_kwargs["bucket"] = settings.sec_archive_bucket
    if getattr(settings, "sec_archive_endpoint_url", None):
        source_kwargs["endpoint_url"] = settings.sec_archive_endpoint_url
    source_kwargs["region_name"] = (
        os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto"
    )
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
    normalized_kwargs["region_name"] = (
        os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto"
    )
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


def _validate_backends_target(
    source_backend: Any,
    normalized_backend: Any,
) -> Optional[Dict[str, str]]:
    """Validate production S3/R2 targets before any object read or write.

    Explicit local/fake backends used by tests are not rejected. Any S3
    normalized backend, and any S3 source backend with target attributes, must
    match the approved production target exactly.
    """
    is_s3_normalized = isinstance(normalized_backend, S3NormalizedArchive) or (
        normalized_backend is not None
        and not isinstance(normalized_backend, FilesystemNormalizedArchive)
        and (
            hasattr(normalized_backend, "bucket")
            or hasattr(normalized_backend, "prefix")
            or hasattr(normalized_backend, "_endpoint_url")
        )
    )
    source_class = type(source_backend).__name__
    is_s3_source = source_class in {"S3SECArchive"} or (
        source_backend is not None
        and not isinstance(source_backend, FilesystemSECArchive)
        and hasattr(source_backend, "bucket")
        and hasattr(source_backend, "_endpoint_url")
    )
    if not is_s3_normalized and not is_s3_source:
        return None
    if is_s3_normalized:
        target = validate_production_target(
            getattr(normalized_backend, "bucket", None),
            getattr(normalized_backend, "_endpoint_url", None),
            getattr(normalized_backend, "prefix", None),
        )
    else:
        target = None
    if is_s3_source:
        source_bucket = getattr(source_backend, "bucket", None)
        source_endpoint = getattr(source_backend, "_endpoint_url", None)
        # Validate the source bucket and endpoint against the same approved
        # production target. The normalized prefix check is separate.
        validate_production_target(
            source_bucket,
            source_endpoint,
            PRODUCTION_NORMALIZED_PREFIX,
        )
        source_prefix = getattr(source_backend, "prefix", None)
        if not isinstance(source_prefix, str) or source_prefix.strip() == "":
            raise NormalizedTargetError("Source archive prefix must not be empty.")
        if ".." in source_prefix or "\\" in source_prefix:
            raise NormalizedTargetError("Source archive prefix must not contain traversal.")
    return target


def _write_report(report_obj: Dict[str, Any], report_path: Optional[str]) -> Dict[str, Any]:
    if report_path:
        path = Path(report_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            json.dump(report_obj, handle, indent=2)
    return report_obj


def _base_period_report(period: str, available_sources: set[str]) -> Dict[str, Any]:
    return {
        "period": period,
        "source_verified": False,
        "source_available": period in available_sources,
        "normalized_exists": False,
        "normalized_incomplete": False,
        "recovery_eligible": False,
        "recovery_verified": False,
        "recovery_missing_component": None,
        "recovery_action": None,
        "recovery_checks": None,
        "status": "skipped",
        "row_count": None,
        "parquet_bytes": None,
        "manifest_bytes": None,
        "estimated_parquet_bytes": None,
        "estimated_manifest_bytes": None,
        "source_zip_sha256": None,
        "source_zip_size_bytes": None,
        "source_zip_object_key": None,
        "source_identity": None,
        "conflict_detail": None,
        "error": None,
        "validation_diagnostics": None,
        "quarantined_record_count": 0,
        "source_record_count": None,
    }


def _inspect_recovery_state(
    normalized_backend: Any,
    period: str,
    built_parquet: bytes,
    built_manifest: Any,
) -> Dict[str, Any]:
    """Inspect an incomplete pair without writing.

    Only a matching existing object is preserved. A mismatched existing parquet
    or manifest makes the pair a conflict, not a recovery candidate.
    """
    state: Dict[str, Any] = {
        "recoverable": False,
        "missing_component": None,
        "action": None,
        "conflict_detail": None,
        "checks": {
            "existing_parquet_sha256_matches": None,
            "existing_parquet_size_matches": None,
            "existing_manifest_equivalent": None,
        },
    }
    read_components = getattr(normalized_backend, "read_pair_components", None)
    if not callable(read_components):
        state["conflict_detail"] = "Backend cannot inspect incomplete pair components."
        return state
    try:
        components = read_components(period)
    except Exception as exc:
        state["conflict_detail"] = f"Incomplete pair inspection failed: {exc}"
        return state
    parquet_exists = bool(components.get("parquet_exists"))
    manifest_exists = bool(components.get("manifest_exists"))
    if parquet_exists == manifest_exists:
        state["conflict_detail"] = "Pair state changed during inspection."
        return state
    existing_parquet = components.get("parquet_bytes")
    existing_manifest = components.get("manifest")
    from archive.normalized import _sha256_bytes

    built_sha = _sha256_bytes(built_parquet)
    built_size = len(built_parquet)
    if parquet_exists:
        if existing_parquet is None:
            state["conflict_detail"] = "Existing parquet object could not be read."
            return state
        existing_bytes = bytes(existing_parquet)
        sha_matches = _sha256_bytes(existing_bytes) == built_sha
        size_matches = len(existing_bytes) == built_size
        state["checks"]["existing_parquet_sha256_matches"] = sha_matches
        state["checks"]["existing_parquet_size_matches"] = size_matches
        if not sha_matches or not size_matches:
            state["conflict_detail"] = (
                "Existing parquet conflicts with the verified source export."
            )
            return state
        state["recoverable"] = True
        state["missing_component"] = "manifest"
        state["action"] = "write_missing_manifest"
        return state
    if existing_manifest is None:
        state["conflict_detail"] = "Existing manifest object could not be read."
        return state
    equivalent = manifests_equivalent(existing_manifest, built_manifest)
    state["checks"]["existing_manifest_equivalent"] = equivalent
    if not equivalent:
        state["conflict_detail"] = (
            "Existing manifest conflicts with the verified source export."
        )
        return state
    state["recoverable"] = True
    state["missing_component"] = "parquet"
    state["action"] = "write_missing_parquet"
    return state


def run_normalized_archive_export(
    start_period: str = "2006-Q1",
    end_period: str = "2026-Q3",
    *,
    dry_run: bool = True,
    archive_backend: Any = None,
    normalized_archive_backend: Any = None,
    source_archive_backend: Any = None,
    database_url: Optional[str] = None,
    report_path: Optional[str] = "reports/normalized-archive-export.json",
    execute: bool = False,
    **kwargs: Any,
) -> Dict[str, Any]:
    """Run the historical normalized archive export or dry run."""
    if execute:
        dry_run = False
    if dry_run and execute:
        raise ValueError("dry_run and execute cannot both be true.")

    if source_archive_backend is None:
        source_archive_backend = archive_backend
    if archive_backend is None:
        archive_backend = source_archive_backend

    if source_archive_backend is None and archive_backend is None:
        constructed_source, constructed_normalized = _construct_backends_from_environment(dry_run)
        archive_backend = constructed_source
        source_archive_backend = constructed_source
        if normalized_archive_backend is None:
            normalized_archive_backend = constructed_normalized
    elif normalized_archive_backend is None:
        _, constructed_normalized = _construct_backends_from_environment(dry_run)
        normalized_archive_backend = constructed_normalized

    candidate_periods = _quarter_periods(start_period, end_period)
    started_at = datetime.now(timezone.utc).isoformat()
    mode = "dry-run" if dry_run else "execute"

    target: Optional[Dict[str, str]] = None
    target_error: Optional[str] = None
    try:
        validate_period_identifier(start_period)
        validate_period_identifier(end_period)
        for period in candidate_periods:
            validate_period_identifier(period)
        target = _validate_backends_target(archive_backend, normalized_archive_backend)
    except NormalizedTargetError as exc:
        target_error = str(exc)

    if target_error is not None:
        report_obj: Dict[str, Any] = {
            "mode": mode,
            "dry_run": dry_run,
            "success": False,
            "overall_status": "FAIL",
            "target_verified": False,
            "expected_start_period": EXPECTED_START_PERIOD,
            "expected_end_period": EXPECTED_END_PERIOD,
            "expected_period_count": EXPECTED_PERIOD_COUNT,
            "started_at": started_at,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "start_period": str(start_period).strip().upper(),
            "end_period": str(end_period).strip().upper(),
            "candidate_periods": len(candidate_periods),
            "source_archives_verified": 0,
            "periods_eligible_for_conversion": 0,
            "periods_already_normalized": 0,
            "periods_recovery_eligible": 0,
            "periods_recovered": 0,
            "periods_with_conflicts": 0,
            "periods_with_invalid_records": 0,
            "periods_skipped": 0,
            "periods_failed": 0,
            "periods_missing_sources": 0,
            "periods_incomplete_pairs": 0,
            "estimated_parquet_bytes": 0,
            "estimated_manifest_bytes": 0,
            "estimated_storage_bytes": 0,
            "estimated_storage_requirements_bytes": 0,
            "error": target_error,
            "periods": [],
        }
        return _write_report(report_obj, report_path)

    available_sources = _available_source_periods(archive_backend)
    period_reports: List[Dict[str, Any]] = []
    is_s3_normalized = isinstance(normalized_archive_backend, S3NormalizedArchive) or (
        normalized_archive_backend is not None
        and not isinstance(normalized_archive_backend, FilesystemNormalizedArchive)
        and (
            hasattr(normalized_archive_backend, "bucket")
            or hasattr(normalized_archive_backend, "prefix")
            or hasattr(normalized_archive_backend, "_endpoint_url")
        )
    )

    for period in candidate_periods:
        report = _base_period_report(period, available_sources)

        # Validate exact normalized object keys before touching the backend.
        if is_s3_normalized:
            try:
                pkey = normalized_archive_backend.parquet_object_key(period)
                mkey = normalized_archive_backend.manifest_object_key(period)
                validate_normalized_object_key(period, pkey, "parquet")
                validate_normalized_object_key(period, mkey, "json")
            except Exception as exc:
                report["status"] = "failed"
                report["error"] = f"Target key validation failed: {exc}"
                period_reports.append(report)
                continue

        # Validate the original SEC source archive.
        manifest = None
        zip_bytes = None
        try:
            if archive_backend is None:
                raise RuntimeError("Original archive backend is required.")
            _lvap = _load_verified_archive_payload()
            manifest, zip_bytes = _lvap(archive_backend, period)
            report["source_verified"] = True
            identity, zip_key, sha256, size = _source_manifest_fields(manifest)
            report["source_identity"] = identity
            report["source_zip_object_key"] = zip_key
            report["source_zip_sha256"] = sha256
            report["source_zip_size_bytes"] = size
        except Exception as exc:
            report["status"] = _classify_source_error(exc)
            report["error"] = str(exc)
            period_reports.append(report)
            continue

        try:
            identity, zip_key, sha256, size = _source_manifest_fields(manifest)
            parquet_bytes, norm_manifest = build_normalized_parquet(
                period,
                zip_bytes,
                manifest,
                source_zip_object_key=zip_key,
                source_zip_sha256=sha256,
                source_zip_size_bytes=size,
                source_identity=identity,
            )
            if getattr(norm_manifest, "validation_diagnostics", None) is not None:
                report["validation_diagnostics"] = norm_manifest.validation_diagnostics
            report["quarantined_record_count"] = int(
                getattr(norm_manifest, "quarantined_record_count", 0) or 0
            )
            report["source_record_count"] = int(
                getattr(norm_manifest, "source_record_count", 0) or 0
            )
        except Exception as exc:
            if isinstance(exc, NormalizedRecordValidationError):
                report["validation_diagnostics"] = exc.diagnostics
            report["status"] = _classify_build_error(exc)
            report["error"] = str(exc)
            period_reports.append(report)
            continue

        if normalized_archive_backend is not None:
            try:
                canonical_key = normalized_archive_backend.parquet_object_key(period)
            except Exception:
                canonical_key = None
            if canonical_key:
                norm_manifest.parquet_object_key = str(canonical_key)
        manifest_bytes = len(json.dumps(norm_manifest.to_dict(), indent=2).encode("utf-8"))
        report["row_count"] = int(getattr(norm_manifest, "row_count", 0))
        report["parquet_bytes"] = len(parquet_bytes)
        report["manifest_bytes"] = manifest_bytes
        report["estimated_parquet_bytes"] = len(parquet_bytes)
        report["estimated_manifest_bytes"] = manifest_bytes

        # Inspect normalized state using read-only operations.
        normalized_exists = False
        normalized_incomplete = False
        if normalized_archive_backend is not None:
            try:
                normalized_exists = bool(normalized_archive_backend.exists(period))
                normalized_incomplete = bool(normalized_archive_backend.is_incomplete(period))
            except Exception as exc:
                report["status"] = "failed"
                report["error"] = f"Normalized state inspection failed: {exc}"
                period_reports.append(report)
                continue

        report["normalized_exists"] = normalized_exists
        report["normalized_incomplete"] = normalized_incomplete

        if normalized_incomplete:
            recovery_state = _inspect_recovery_state(
                normalized_archive_backend, period, parquet_bytes, norm_manifest
            )
            report["recovery_checks"] = dict(recovery_state["checks"])
            if not recovery_state["recoverable"]:
                report["status"] = "incomplete_pair"
                report["conflict_detail"] = (
                    recovery_state["conflict_detail"]
                    or "Normalized pair is incomplete."
                )
                period_reports.append(report)
                continue
            recovery_checks = dict(recovery_state["checks"])
            recovery_checks["source_verified"] = bool(report["source_verified"])
            missing_component = recovery_state["missing_component"]
            if missing_component == "manifest":
                required_checks = (
                    "existing_parquet_sha256_matches",
                    "existing_parquet_size_matches",
                )
            else:
                required_checks = ("existing_manifest_equivalent",)
            recovery_verified = bool(report["source_verified"]) and all(
                recovery_checks.get(name) is True for name in required_checks
            )
            report["recovery_checks"] = recovery_checks
            report["recovery_eligible"] = True
            if not recovery_verified:
                report["status"] = "failed"
                report["error"] = "Recovery eligibility could not be fully verified."
                period_reports.append(report)
                continue
            report["recovery_verified"] = True
            report["recovery_missing_component"] = missing_component
            report["recovery_action"] = recovery_state["action"]
            if dry_run:
                report["status"] = "recovery_eligible"
                report["estimated_parquet_bytes"] = 0
                report["estimated_manifest_bytes"] = 0
                period_reports.append(report)
                continue
            recover = getattr(normalized_archive_backend, "recover", None)
            if not callable(recover):
                report["status"] = "failed"
                report["error"] = "Backend does not implement incomplete-pair recovery."
                period_reports.append(report)
                continue
            try:
                result_manifest = recover(
                    period,
                    parquet_bytes,
                    norm_manifest,
                    source_manifest=manifest,
                )
                # Re-verify the completed pair before claiming success.
                verified_manifest, verified_parquet, _ = _load_verified_normalized_payload()(
                    normalized_archive_backend,
                    period,
                    source_archive_backend=archive_backend,
                    source_manifest=manifest,
                )
                report["status"] = "recovered"
                report["row_count"] = int(getattr(verified_manifest, "row_count", report["row_count"]))
                report["parquet_bytes"] = len(verified_parquet)
                report["manifest_bytes"] = len(
                    json.dumps(verified_manifest.to_dict(), indent=2).encode("utf-8")
                )
                report["estimated_parquet_bytes"] = 0
                report["estimated_manifest_bytes"] = 0
            except NormalizedArchiveExistsError as exc:
                report["status"] = "conflict"
                report["conflict_detail"] = str(exc)
            except (NormalizedArchiveError, NormalizedArchiveIntegrityError, ValueError, OSError) as exc:
                report["status"] = "failed"
                report["error"] = str(exc)
            period_reports.append(report)
            continue

        if normalized_exists:
            # Verify the existing normalized archive against source provenance.
            try:
                _lvnp = _load_verified_normalized_payload()
                n_manifest, n_parquet, n_records = _lvnp(
                    normalized_archive_backend,
                    period,
                    source_archive_backend=source_archive_backend or archive_backend,
                    source_manifest=manifest,
                )
                report["status"] = "already_normalized"
                report["row_count"] = int(getattr(n_manifest, "row_count", len(n_records)))
                report["parquet_bytes"] = len(n_parquet)
                report["manifest_bytes"] = len(
                    json.dumps(n_manifest.to_dict(), indent=2).encode("utf-8")
                )
                report["quarantined_record_count"] = int(
                    getattr(n_manifest, "quarantined_record_count", 0) or 0
                )
                if getattr(n_manifest, "validation_diagnostics", None) is not None:
                    report["validation_diagnostics"] = n_manifest.validation_diagnostics
                report["estimated_parquet_bytes"] = 0
                report["estimated_manifest_bytes"] = 0
                period_reports.append(report)
                continue
            except (NormalizedArchiveError, NormalizedArchiveIntegrityError, ValueError, OSError) as exc:
                report["status"] = "conflict"
                report["conflict_detail"] = str(exc)
                period_reports.append(report)
                continue

        if dry_run:
            report["status"] = "eligible"
        else:
            if normalized_archive_backend is None:
                report["status"] = "failed"
                report["error"] = "No normalized archive backend available for writing."
            else:
                try:
                    result_manifest = export_period_to_normalized_archive(
                        period,
                        zip_bytes,
                        manifest,
                        normalized_archive_backend,
                        source_zip_object_key=zip_key,
                        source_zip_sha256=sha256,
                        source_zip_size_bytes=size,
                        source_identity=identity,
                    )
                    verified_manifest, verified_parquet, _ = _load_verified_normalized_payload()(
                        normalized_archive_backend,
                        period,
                        source_archive_backend=archive_backend,
                        source_manifest=manifest,
                    )
                    report["status"] = "converted"
                    report["row_count"] = int(
                        getattr(verified_manifest, "row_count", report["row_count"])
                    )
                    report["parquet_bytes"] = len(verified_parquet)
                    report["manifest_bytes"] = len(
                        json.dumps(verified_manifest.to_dict(), indent=2).encode("utf-8")
                    )
                    report["estimated_parquet_bytes"] = 0
                    report["estimated_manifest_bytes"] = 0
                except NormalizedArchiveExistsError as exc:
                    report["status"] = "conflict"
                    report["conflict_detail"] = str(exc)
                except NormalizedArchiveIntegrityError as exc:
                    if "incomplete" in str(exc).lower():
                        report["status"] = "incomplete_pair"
                    else:
                        report["status"] = "conflict"
                    report["conflict_detail"] = str(exc)
                except (NormalizedArchiveError, ValueError, OSError) as exc:
                    report["status"] = "failed"
                    report["error"] = str(exc)

        period_reports.append(report)

    def _count(statuses: set[str]) -> int:
        return sum(1 for item in period_reports if item["status"] in statuses)

    source_verified_count = sum(1 for item in period_reports if item["source_verified"])
    eligible_count = _count({"eligible", "converted"})
    already_count = _count({"already_normalized"})
    recovery_eligible_count = _count({"recovery_eligible"})
    recovered_count = _count({"recovered"})
    conflict_count = _count({"conflict"})
    quarantined_periods = sum(
        1 for item in period_reports if int(item.get("quarantined_record_count") or 0) > 0
    )
    invalid_count = quarantined_periods + _count({"duplicate_records"})
    skipped_count = _count({"skipped"})
    failed_count = _count(
        {"failed", "source_invalid", "source_integrity_error", "backend_failure"}
    )
    missing_source_count = _count({"missing_source"})
    incomplete_count = _count({"incomplete_pair"})

    estimated_parquet_bytes = sum(
        int(item.get("estimated_parquet_bytes") or 0)
        for item in period_reports
        if item["status"] in {"eligible", "converted"}
    )
    estimated_manifest_bytes = sum(
        int(item.get("estimated_manifest_bytes") or 0)
        for item in period_reports
        if item["status"] in {"eligible", "converted"}
    )
    estimated_storage_bytes = estimated_parquet_bytes + estimated_manifest_bytes

    if dry_run:
        allowed_success_statuses = {"eligible", "already_normalized", "recovery_eligible"}
    else:
        allowed_success_statuses = {"converted", "recovered", "already_normalized"}
    success = (
        bool(period_reports)
        and len(period_reports) == len(candidate_periods)
        and all(item["status"] in allowed_success_statuses for item in period_reports)
        and all(
            item.get("recovery_verified") is True
            for item in period_reports
            if item["status"] == "recovery_eligible"
        )
    )
    failure_status_counts: Dict[str, int] = {}
    for item in period_reports:
        if item["status"] not in allowed_success_statuses:
            failure_status_counts[item["status"]] = (
                failure_status_counts.get(item["status"], 0) + 1
            )

    completed_at = datetime.now(timezone.utc).isoformat()
    report_obj = {
        "mode": mode,
        "dry_run": dry_run,
        "success": success,
        "overall_status": "PASS" if success else "FAIL",
        "target_verified": True,
        "expected_start_period": EXPECTED_START_PERIOD,
        "expected_end_period": EXPECTED_END_PERIOD,
        "expected_period_count": EXPECTED_PERIOD_COUNT,
        "started_at": started_at,
        "completed_at": completed_at,
        "start_period": _normalize_period(start_period),
        "end_period": _normalize_period(end_period),
        "candidate_periods": len(candidate_periods),
        "source_archives_verified": source_verified_count,
        "periods_eligible_for_conversion": eligible_count,
        "periods_already_normalized": already_count,
        "periods_recovery_eligible": recovery_eligible_count,
        "periods_recovered": recovered_count,
        "periods_with_conflicts": conflict_count,
        "periods_with_invalid_records": invalid_count,
        "periods_skipped": skipped_count,
        "periods_failed": failed_count,
        "periods_missing_sources": missing_source_count,
        "periods_incomplete_pairs": incomplete_count,
        "estimated_parquet_bytes": estimated_parquet_bytes,
        "estimated_manifest_bytes": estimated_manifest_bytes,
        "estimated_storage_bytes": estimated_storage_bytes,
        "estimated_storage_requirements_bytes": estimated_storage_bytes,
        "failure_status_counts": failure_status_counts,
        "periods": period_reports,
    }
    return _write_report(report_obj, report_path)


def build_normalized_archive_export_report(*args: Any, **kwargs: Any) -> Dict[str, Any]:
    return run_normalized_archive_export(*args, **kwargs)


def build_normalized_export_report(*args: Any, **kwargs: Any) -> Dict[str, Any]:
    return run_normalized_archive_export(*args, **kwargs)


# Compatibility aliases.
run_normalized_parquet_export = run_normalized_archive_export
run_historical_normalized_export = run_normalized_archive_export
export_normalized_archives = run_normalized_archive_export
export_historical_normalized_archives = run_normalized_archive_export
normalized_archive_export = run_normalized_archive_export
export_normalized_archive = run_normalized_archive_export


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Historical normalized archive export runner.")
    parser.add_argument("--start", default=EXPECTED_START_PERIOD)
    parser.add_argument("--end", default=EXPECTED_END_PERIOD)
    parser.add_argument("--execute", action="store_true", help="Perform writes. Default is dry-run.")
    parser.add_argument("--dry-run", dest="dry_run", action="store_true", default=True)
    parser.add_argument("--report", default="reports/normalized-archive-export.json")
    args = parser.parse_args(argv)

    dry_run = not args.execute and args.dry_run
    report = run_normalized_archive_export(
        start_period=args.start,
        end_period=args.end,
        dry_run=dry_run,
        report_path=args.report,
    )
    print("NORMALIZED ARCHIVE EXPORT")
    print(f"Mode: {report['mode']}")
    print(f"Overall status: {report['overall_status']}")
    print(f"Candidate periods: {report['candidate_periods']}")
    print(f"Source archives verified: {report['source_archives_verified']}")
    print(f"Periods eligible for conversion: {report['periods_eligible_for_conversion']}")
    print(f"Periods already normalized: {report['periods_already_normalized']}")
    print(f"Periods recovery eligible: {report.get('periods_recovery_eligible', 0)}")
    print(f"Periods recovered: {report.get('periods_recovered', 0)}")
    print(f"Periods with conflicts: {report['periods_with_conflicts']}")
    print(f"Periods with invalid records: {report['periods_with_invalid_records']}")
    print(f"Periods skipped: {report['periods_skipped']}")
    print(f"Periods failed: {report['periods_failed']}")
    print(f"Periods missing sources: {report.get('periods_missing_sources', 0)}")
    print(f"Periods incomplete pairs: {report.get('periods_incomplete_pairs', 0)}")
    print(f"Estimated Parquet bytes: {report['estimated_parquet_bytes']}")
    print(f"Estimated storage bytes: {report['estimated_storage_bytes']}")
    print(f"Machine-readable report: {args.report}")
    if report.get("error"):
        print(f"Error: {report['error']}")
    if dry_run:
        print("No normalized archive objects were created or changed.")
    if not report.get("success"):
        print("OVERALL: FAIL", file=os.sys.stderr)
        return 1
    print("OVERALL: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
