"""Historical export runner for normalized SEC Parquet archives.

This module discovers SEC periods from the authoritative original archive
catalog, validates each source ZIP and manifest, builds deterministic
normalized Parquet payloads, and produces a machine-readable JSON report plus
a concise human-readable summary.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from archive import get_archive_backend, get_archive_backend_normalized
from archive.interface import ArchiveError, ArchiveIntegrityError, ArchiveNotFoundError
from archive.normalized import (
    NormalizedArchiveError,
    NormalizedArchiveExistsError,
    NormalizedArchiveIntegrityError,
    build_normalized_parquet,
    export_period_to_normalized_archive,
    load_verified_normalized_archive_payload,
)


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
    """Classify a source-loading failure without guessing from message text.

    Only genuine not-found states become ``missing_source``. Backend and
    operational failures remain distinct from invalid SEC data and integrity
    failures.
    """
    from research.research_data_access import DatasetIntegrityError

    original = getattr(exc, "__cause__", None)
    if original is None:
        original = exc
    # Unwrap one additional layer when an intermediate wrapper preserved the
    # original failure as its cause.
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
    """Run the historical normalized archive export or dry run.

    In dry-run mode no archive object is created, updated or deleted. The
    report contains per-period validation, row counts, Parquet sizes and
    conflict diagnostics.
    """
    if execute:
        dry_run = False

    if source_archive_backend is None:
        source_archive_backend = archive_backend
    if archive_backend is None:
        archive_backend = source_archive_backend

    # Construct real backends from configuration in both dry-run and execute
    # mode. Dry-run uses only read operations after construction.
    if source_archive_backend is None and archive_backend is None:
        constructed_source, constructed_normalized = _construct_backends_from_environment(dry_run)
        archive_backend = constructed_source
        source_archive_backend = constructed_source
        if normalized_archive_backend is None:
            normalized_archive_backend = constructed_normalized
    elif normalized_archive_backend is None:
        _, constructed_normalized = _construct_backends_from_environment(dry_run)
        normalized_archive_backend = constructed_normalized

    # Imported at module load; names are already available.

    candidate_periods = _quarter_periods(start_period, end_period)
    available_sources = _available_source_periods(archive_backend)

    period_reports: List[Dict[str, Any]] = []
    started_at = datetime.now(timezone.utc).isoformat()

    for period in candidate_periods:
        report: Dict[str, Any] = {
            "period": period,
            "source_verified": False,
            "source_available": period in available_sources,
            "normalized_exists": False,
            "normalized_incomplete": False,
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
        }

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

        # Inspect normalized backend state using read-only operations.
        normalized_exists = False
        normalized_incomplete = False
        if normalized_archive_backend is not None:
            normalized_exists = bool(normalized_archive_backend.exists(period))
            normalized_incomplete = bool(normalized_archive_backend.is_incomplete(period))

        report["normalized_exists"] = normalized_exists
        report["normalized_incomplete"] = normalized_incomplete

        if normalized_incomplete:
            report["status"] = "incomplete_pair"
            report["conflict_detail"] = "Normalized Parquet/manifest pair is incomplete."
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
                report["estimated_parquet_bytes"] = 0
                report["estimated_manifest_bytes"] = 0
                period_reports.append(report)
                continue
            except (NormalizedArchiveError, NormalizedArchiveIntegrityError, ValueError, OSError) as exc:
                report["status"] = "conflict"
                report["conflict_detail"] = str(exc)
                period_reports.append(report)
                continue

        # Build normalized payload without writing.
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
        except Exception as exc:
            report["status"] = _classify_build_error(exc)
            report["error"] = str(exc)
            period_reports.append(report)
            continue

        manifest_bytes = len(json.dumps(norm_manifest.to_dict(), indent=2).encode("utf-8"))
        report["row_count"] = int(getattr(norm_manifest, "row_count", 0))
        report["parquet_bytes"] = len(parquet_bytes)
        report["manifest_bytes"] = manifest_bytes
        report["estimated_parquet_bytes"] = len(parquet_bytes)
        report["estimated_manifest_bytes"] = manifest_bytes

        if dry_run:
            report["status"] = "eligible"
        else:
            # Execute mode: persist only when a normalized backend is available.
            if normalized_archive_backend is None:
                report["status"] = "skipped"
                report["conflict_detail"] = "No normalized archive backend available for writing."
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
                    report["status"] = "converted"
                    report["row_count"] = int(getattr(result_manifest, "row_count", report["row_count"]))
                    report["parquet_bytes"] = int(getattr(result_manifest, "parquet_size_bytes", len(parquet_bytes)))
                    report["manifest_bytes"] = len(
                        json.dumps(result_manifest.to_dict(), indent=2).encode("utf-8")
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
    conflict_count = _count({"conflict"})
    invalid_count = _count({"invalid_records", "duplicate_records"})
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

    completed_at = datetime.now(timezone.utc).isoformat()
    mode = "dry-run" if dry_run else "execute"
    report_obj: Dict[str, Any] = {
        "mode": mode,
        "dry_run": dry_run,
        "started_at": started_at,
        "completed_at": completed_at,
        "start_period": _normalize_period(start_period),
        "end_period": _normalize_period(end_period),
        "candidate_periods": len(candidate_periods),
        "source_archives_verified": source_verified_count,
        "periods_eligible_for_conversion": eligible_count,
        "periods_already_normalized": already_count,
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
        "periods": period_reports,
    }

    if report_path:
        path = Path(report_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            json.dump(report_obj, handle, indent=2)

    return report_obj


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
    parser.add_argument("--start", default="2006-Q1")
    parser.add_argument("--end", default="2026-Q3")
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
    print(f"Candidate periods: {report['candidate_periods']}")
    print(f"Source archives verified: {report['source_archives_verified']}")
    print(f"Periods eligible for conversion: {report['periods_eligible_for_conversion']}")
    print(f"Periods already normalized: {report['periods_already_normalized']}")
    print(f"Periods with conflicts: {report['periods_with_conflicts']}")
    print(f"Periods with invalid records: {report['periods_with_invalid_records']}")
    print(f"Periods skipped: {report['periods_skipped']}")
    print(f"Periods failed: {report['periods_failed']}")
    print(f"Estimated Parquet bytes: {report['estimated_parquet_bytes']}")
    print(f"Estimated storage bytes: {report['estimated_storage_bytes']}")
    print(f"Machine-readable report: {args.report}")
    if dry_run:
        print("No normalized archive objects were created or changed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
