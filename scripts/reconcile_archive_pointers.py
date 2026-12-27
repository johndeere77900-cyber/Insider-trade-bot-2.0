"""Dry-run reconciliation report for missing Neon SEC archive pointers.

The tool is read-only. It runs SELECT queries against the database and read
operations against the archive backend. It never writes, updates or deletes a
Neon row and never uploads, rewrites or deletes an R2 object.

For each dataset-period provenance row whose archive pointer fields are NULL it
reads the archive manifest and ZIP, and reports whether the four pointer fields
can safely be populated:

- ``archive_object_key``
- ``manifest_object_key``
- ``file_size_bytes``
- ``archive_format``

Checks per period: manifest period, source, validation status, manifest SHA-256
against the stored provenance checksum, declared size against the actual ZIP
byte length, and ZIP structure with every entry CRC.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import sys
import zipfile
import zlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from archive import ArchiveError, ArchiveNotFoundError  # noqa: E402
from data.acquisition_state import AcquisitionStateManager  # noqa: E402
from database.connection import connect, is_postgresql_url  # noqa: E402
from storage.repository import _row_value  # noqa: E402

_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")
_SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
_DEFAULT_ZIP_PREFIX = "sec-archives/"

POINTER_FIELDS = (
    "archive_object_key",
    "manifest_object_key",
    "file_size_bytes",
    "archive_format",
)

_STATUS_VERIFIED = "verified"
_STATUS_MISMATCHED = "mismatched"
_STATUS_MISSING = "missing"
_STATUS_UNABLE = "unable_to_verify"


def _parse_periods(raw: str | None) -> list[str] | None:
    """Return normalized periods from a comma-separated string, or None for all."""
    if raw is None:
        return None
    periods: list[str] = []
    for item in str(raw).split(","):
        cleaned = item.strip()
        if not cleaned:
            continue
        norm = AcquisitionStateManager.normalize_period(cleaned)
        if not _QUARTER_PERIOD_PATTERN.fullmatch(norm):
            raise ValueError(
                f"Invalid period '{cleaned}'. Expected format YYYY-Q1 to YYYY-Q4."
            )
        periods.append(norm)
    return periods or None


def load_pending_provenance(
    database_url: str,
    periods: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Read, read-only, the provenance rows with missing archive pointers."""
    placeholder = "%s" if is_postgresql_url(database_url) else "?"
    columns = (
        "record_type",
        "record_id",
        "source",
        "source_reference",
        "retrieved_at",
        "checksum",
        "validation_status",
        "archive_object_key",
        "manifest_object_key",
        "file_size_bytes",
        "archive_format",
    )

    query = f"""
        SELECT {", ".join(columns)}
        FROM provenance
        WHERE record_type = {placeholder}
          AND source = {placeholder}
          AND (
              archive_object_key IS NULL
              OR manifest_object_key IS NULL
              OR file_size_bytes IS NULL
              OR archive_format IS NULL
          )
    """
    params: list[Any] = ["dataset_period", "SEC"]

    if periods:
        period_placeholders = ", ".join(placeholder for _ in periods)
        query += f" AND record_id IN ({period_placeholders})"
        params.extend(periods)

    query += " ORDER BY record_id"

    # Read-only access: only a SELECT statement is executed. The connection is
    # never used for an INSERT, UPDATE, DELETE or DDL statement.
    with connect(database_url) as connection:
        cursor = connection.execute(query, tuple(params))
        rows = cursor.fetchall()

    return [
        {
            column: _row_value(row, column, index)
            for index, column in enumerate(columns)
        }
        for row in rows
    ]


def _object_keys(archive_backend: Any, period: str) -> tuple[str, str]:
    """Derive the ZIP and manifest object keys from the archive conventions."""
    zip_getter = getattr(archive_backend, "zip_object_key", None)
    manifest_getter = getattr(archive_backend, "manifest_object_key", None)
    zip_key = zip_getter(period) if callable(zip_getter) else None
    manifest_key = manifest_getter(period) if callable(manifest_getter) else None
    return (
        str(zip_key) if zip_key else f"{_DEFAULT_ZIP_PREFIX}{period}.zip",
        str(manifest_key) if manifest_key else f"{_DEFAULT_ZIP_PREFIX}{period}.json",
    )


def reconcile_period(
    archive_backend: Any,
    period: str,
    provenance_checksum: Any,
) -> dict[str, Any]:
    """Check one period against the archive and report pointer readiness."""
    norm_period = AcquisitionStateManager.normalize_period(period)
    zip_key, manifest_key = _object_keys(archive_backend, norm_period)

    report: dict[str, Any] = {
        "period": norm_period,
        "zip_object_key": zip_key,
        "manifest_object_key": manifest_key,
        "provenance_checksum": provenance_checksum,
        "manifest_period": None,
        "manifest_source": None,
        "validation_status": None,
        "manifest_sha256": None,
        "declared_file_size_bytes": None,
        "actual_zip_bytes": None,
        "zip_entry_count": None,
        "crc_valid": None,
        "checksum_matches": None,
        "size_matches": None,
        "can_populate": False,
        "status": _STATUS_UNABLE,
        "detail": "",
    }

    try:
        if not archive_backend.exists(norm_period):
            report["status"] = _STATUS_MISSING
            report["detail"] = "ZIP object and/or manifest object is missing."
            return report

        meta = archive_backend.metadata(norm_period)
        zip_bytes = archive_backend.get(norm_period)
    except ArchiveNotFoundError as exc:
        report["status"] = _STATUS_MISSING
        report["detail"] = f"Archive object not found: {exc}"
        return report
    except (ArchiveError, OSError, ValueError) as exc:
        report["status"] = _STATUS_UNABLE
        report["detail"] = f"Archive read failed: {exc}"
        return report

    report["manifest_period"] = str(getattr(meta, "period", "") or "")
    report["manifest_source"] = str(getattr(meta, "source", "") or "")
    report["validation_status"] = str(
        getattr(meta, "validation_status", "") or ""
    )
    report["manifest_sha256"] = str(getattr(meta, "sha256", "") or "").lower()
    report["declared_file_size_bytes"] = getattr(meta, "file_size_bytes", None)
    report["actual_zip_bytes"] = len(zip_bytes)

    problems: list[str] = []

    if report["manifest_period"].strip().upper() != norm_period:
        problems.append(
            f"manifest period '{report['manifest_period']}' does not match '{norm_period}'"
        )
    if report["manifest_source"].strip().upper() != "SEC":
        problems.append(f"manifest source is '{report['manifest_source']}'")
    if report["validation_status"].strip().lower() != "validated":
        problems.append(
            f"manifest validation_status is '{report['validation_status']}'"
        )
    if not _SHA256_PATTERN.fullmatch(report["manifest_sha256"]):
        problems.append("manifest sha256 is missing or malformed")

    actual_sha256 = hashlib.sha256(zip_bytes).hexdigest()
    stored_checksum = (
        str(provenance_checksum).strip().lower() if provenance_checksum else ""
    )
    report["checksum_matches"] = bool(
        stored_checksum and stored_checksum == actual_sha256
    )
    if not stored_checksum:
        problems.append("stored provenance checksum is missing")
    elif stored_checksum != actual_sha256:
        problems.append(
            f"provenance checksum {stored_checksum} does not match ZIP sha256 {actual_sha256}"
        )
    if report["manifest_sha256"] and report["manifest_sha256"] != actual_sha256:
        problems.append(
            f"manifest sha256 {report['manifest_sha256']} does not match ZIP sha256 {actual_sha256}"
        )

    declared = report["declared_file_size_bytes"]
    report["size_matches"] = bool(
        isinstance(declared, int)
        and not isinstance(declared, bool)
        and declared == len(zip_bytes)
    )
    if not report["size_matches"]:
        problems.append(
            f"declared file_size_bytes {declared!r} does not match actual size {len(zip_bytes)}"
        )

    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            names = zf.namelist()
            report["zip_entry_count"] = len(names)
            bad_entry = zf.testzip()
        report["crc_valid"] = bad_entry is None
        if not names:
            problems.append("ZIP contains no entries")
        elif bad_entry is not None:
            problems.append(f"ZIP entry CRC check failed at {bad_entry!r}")
    except (
        zipfile.BadZipFile,
        zipfile.LargeZipFile,
        zlib.error,
        EOFError,
        OSError,
        ValueError,
        RuntimeError,
        NotImplementedError,
    ) as exc:
        report["crc_valid"] = False
        problems.append(f"ZIP is not structurally valid ({exc})")

    if problems:
        report["status"] = _STATUS_MISMATCHED
        report["detail"] = "; ".join(problems)
        return report

    report["status"] = _STATUS_VERIFIED
    report["can_populate"] = True
    report["detail"] = "All pointer fields can be derived from the verified archive."
    return report


def build_report(
    database_url: str,
    archive_backend: Any,
    periods: list[str] | None = None,
    backend_label: str = "",
) -> dict[str, Any]:
    """Build the full dry-run report without changing any state."""
    pending = load_pending_provenance(database_url, periods)
    results = [
        reconcile_period(
            archive_backend,
            str(_normalize_period(row.get("record_id"))),
            row.get("checksum"),
        )
        for row in pending
    ]

    totals = {
        "pending": len(results),
        _STATUS_VERIFIED: sum(1 for r in results if r["status"] == _STATUS_VERIFIED),
        _STATUS_MISMATCHED: sum(
            1 for r in results if r["status"] == _STATUS_MISMATCHED
        ),
        _STATUS_MISSING: sum(1 for r in results if r["status"] == _STATUS_MISSING),
        _STATUS_UNABLE: sum(1 for r in results if r["status"] == _STATUS_UNABLE),
    }

    return {
        "mode": "dry-run",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "archive_backend": backend_label,
        "totals": totals,
        "periods": results,
    }


def _normalize_period(value: Any) -> str:
    return AcquisitionStateManager.normalize_period(str(value or ""))


def main(args: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Dry-run report: can the missing Neon SEC archive pointers be "
            "populated from the verified archive? This tool never writes."
        )
    )
    parser.add_argument(
        "--database-url",
        default="",
        help="Database URL override (default: DATABASE_URL).",
    )
    parser.add_argument(
        "--periods",
        default="",
        help="Comma-separated periods to inspect (default: every pending period).",
    )
    parser.add_argument(
        "--json-output",
        default="reports/archive-pointer-reconciliation.json",
        help="Path for the machine-readable report.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Dry-run only. This flag is always on.",
    )
    parsed = parser.parse_args(args)

    database_url = parsed.database_url.strip() or os.environ.get(
        "DATABASE_URL", ""
    ).strip()
    if not database_url:
        print("ERROR: DATABASE_URL is required.", file=sys.stderr)
        return 1

    try:
        periods = _parse_periods(parsed.periods)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    from scripts.verify_ingestion import build_archive_backend

    try:
        archive_backend = build_archive_backend()
    except Exception as exc:
        print(f"ERROR: Archive backend configuration failed: {exc}", file=sys.stderr)
        return 1

    backend_label = type(archive_backend).__name__
    try:
        report = build_report(
            database_url, archive_backend, periods, backend_label=backend_label
        )
    except Exception as exc:
        print(f"ERROR: Reconciliation failed: {exc}", file=sys.stderr)
        return 1

    output_path = Path(parsed.json_output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)

    totals = report["totals"]
    print("ARCHIVE POINTER RECONCILIATION (DRY RUN)\n")
    print(f"Archive backend:      {backend_label}")
    print(f"Pending provenance:   {totals['pending']}")
    print(f"Verified:             {totals[_STATUS_VERIFIED]}")
    print(f"Mismatched:           {totals[_STATUS_MISMATCHED]}")
    print(f"Missing:              {totals[_STATUS_MISSING]}")
    print(f"Unable to verify:     {totals[_STATUS_UNABLE]}")
    print(f"\nMachine-readable report: {output_path}")
    print("No database row and no archive object was changed.")

    for item in report["periods"]:
        if item["status"] != _STATUS_VERIFIED:
            print(f"  {item['period']}: {item['status']} - {item['detail']}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
