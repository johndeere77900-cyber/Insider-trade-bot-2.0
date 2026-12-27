"""Read-only verification of the production R2 SEC archive.

This script is used by the manually triggered workflow
``.github/workflows/r2-readonly-verification.yml``.

Safety properties:

- The archive backend is wrapped in ``ReadOnlyArchive``. Only read operations
  (exists, metadata, get, checksum, list, zip_object_key, manifest_object_key)
  are exposed. Every other attribute, including put and delete, raises
  ``ArchiveWriteBlockedError``.
- The database is used with SELECT statements only. No schema is created and no
  row is changed.
- No secret value is printed. Only period, object key, manifest identity,
  checksum result, ZIP result and outcome are reported.
- Any manifest, checksum, size, ZIP or provenance mismatch fails closed.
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

_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")
_DEFAULT_PERIODS = "2006-Q1,2026-Q1"

_READ_OPERATIONS = (
    "exists",
    "metadata",
    "get",
    "checksum",
    "list",
    "zip_object_key",
    "manifest_object_key",
)

_BLOCKED_OPERATIONS = (
    "put",
    "delete_incomplete_archive",
    "delete_object",
    "_get_client",
    "_client",
    "bucket",
)


class ArchiveWriteBlockedError(Exception):
    """Raised when code tries to reach a write-capable archive operation."""


class ReadOnlyArchive:
    """Expose only read operations of an archive backend.

    Any other attribute access raises ``ArchiveWriteBlockedError``, so a
    write-capable function cannot be reached through this object.
    """

    def __init__(self, backend: Any) -> None:
        object.__setattr__(self, "_backend", backend)

    def exists(self, period: str) -> bool:
        return self._backend.exists(period)

    def metadata(self, period: str) -> Any:
        return self._backend.metadata(period)

    def get(self, period: str) -> bytes:
        return self._backend.get(period)

    def checksum(self, period: str) -> str:
        return self._backend.checksum(period)

    def list(self) -> list[str]:
        return self._backend.list()

    def zip_object_key(self, period: str) -> str | None:
        getter = getattr(self._backend, "zip_object_key", None)
        if callable(getter):
            return getter(period)
        return f"sec-archives/{str(period).strip().upper()}.zip"

    def manifest_object_key(self, period: str) -> str | None:
        getter = getattr(self._backend, "manifest_object_key", None)
        if callable(getter):
            return getter(period)
        return f"sec-archives/{str(period).strip().upper()}.json"

    def __getattr__(self, name: str) -> Any:
        raise ArchiveWriteBlockedError(
            f"Operation '{name}' is not allowed: this run is read-only."
        )


def _parse_periods(raw: str) -> list[str]:
    periods: list[str] = []
    for item in str(raw or "").split(","):
        cleaned = item.strip().upper()
        if not cleaned:
            continue
        if not _QUARTER_PERIOD_PATTERN.fullmatch(cleaned):
            raise ValueError(
                f"Invalid period '{item}'. Expected format YYYY-Q1 to YYYY-Q4."
            )
        if cleaned not in periods:
            periods.append(cleaned)
    if not periods:
        raise ValueError("At least one period is required.")
    return periods


def _quarter_window(period: str) -> tuple[str, str]:
    year = int(period[:4])
    quarter = int(period[-1])
    if quarter == 1:
        return f"{year}-01-01", f"{year}-03-31"
    if quarter == 2:
        return f"{year}-04-01", f"{year}-06-30"
    if quarter == 3:
        return f"{year}-07-01", f"{year}-09-30"
    return f"{year}-10-01", f"{year}-12-31"


def self_check() -> int:
    """Prove that the read-only wrapper blocks every write-capable operation."""

    class _DummyBackend:
        def put(self, *args, **kwargs):
            raise AssertionError("put must never be reachable")

        def delete_incomplete_archive(self, *args, **kwargs):
            raise AssertionError("delete must never be reachable")

    guard = ReadOnlyArchive(_DummyBackend())
    for name in _BLOCKED_OPERATIONS:
        try:
            getattr(guard, name)
        except ArchiveWriteBlockedError:
            continue
        print(f"FAIL: read-only guard did not block '{name}'.", file=sys.stderr)
        return 1

    for name in _READ_OPERATIONS:
        if not callable(getattr(guard, name, None)):
            print(f"FAIL: read operation '{name}' is missing.", file=sys.stderr)
            return 1

    print("PASS: read-only archive guard blocks every write-capable operation.")
    return 0


def verify_period(guard: ReadOnlyArchive, period: str) -> dict[str, Any]:
    """Verify one archived period through the existing verification function."""
    from scripts.verify_ingestion import ArchiveVerificationError, verify_archive_period

    entry: dict[str, Any] = {
        "period": period,
        "zip_object_key": guard.zip_object_key(period),
        "manifest_object_key": guard.manifest_object_key(period),
        "manifest_period": None,
        "manifest_source": None,
        "validation_status": None,
        "manifest_sha256": None,
        "declared_file_size_bytes": None,
        "actual_zip_bytes": None,
        "zip_entry_count": None,
        "crc_valid": None,
        "checksum_verified": False,
        "size_verified": False,
        "result": "failed",
        "error": "",
    }

    try:
        meta = verify_archive_period(period, guard)
    except ArchiveVerificationError as exc:
        entry["error"] = str(exc)
        return entry
    except Exception as exc:  # storage, network or auth failure: fail closed
        entry["error"] = f"{type(exc).__name__}: {exc}"
        return entry

    entry["manifest_period"] = str(getattr(meta, "period", "") or "")
    entry["manifest_source"] = str(getattr(meta, "source", "") or "")
    entry["validation_status"] = str(getattr(meta, "validation_status", "") or "")
    entry["manifest_sha256"] = str(getattr(meta, "sha256", "") or "").lower()
    entry["declared_file_size_bytes"] = getattr(meta, "file_size_bytes", None)

    try:
        zip_bytes = guard.get(period)
    except Exception as exc:
        entry["error"] = f"ZIP retrieval failed: {type(exc).__name__}: {exc}"
        return entry

    entry["actual_zip_bytes"] = len(zip_bytes)
    entry["checksum_verified"] = (
        hashlib.sha256(zip_bytes).hexdigest() == entry["manifest_sha256"]
    )
    entry["size_verified"] = entry["declared_file_size_bytes"] == len(zip_bytes)

    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            entry["zip_entry_count"] = len(zf.namelist())
            entry["crc_valid"] = zf.testzip() is None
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
        entry["crc_valid"] = False
        entry["error"] = f"ZIP validation failed: {exc}"
        return entry

    if not (
        entry["checksum_verified"]
        and entry["size_verified"]
        and entry["crc_valid"]
        and entry["zip_entry_count"]
    ):
        entry["error"] = "Checksum, size or ZIP validation did not pass."
        return entry

    entry["result"] = "verified"
    return entry


def verify_ticker_universe(
    guard: ReadOnlyArchive,
    period: str,
    database_url: str,
    retention_years: int,
) -> dict[str, Any]:
    """Exercise the R2-backed ticker-universe path for one archived quarter."""
    from data.acquisition_state import get_latest_authoritative_sec_period
    from research.ticker_universe import get_ticker_universe

    start_date, end_date = _quarter_window(period)
    result: dict[str, Any] = {
        "period": period,
        "date_window": {"start_date": start_date, "end_date": end_date},
        "reference_period": None,
        "retention_years": retention_years,
        "unique_ticker_count": None,
        "source_transaction_count": None,
        "sample_tickers": [],
        "result": "failed",
        "error": "",
    }

    try:
        reference_period = get_latest_authoritative_sec_period(database_url, guard)
        result["reference_period"] = reference_period
        universe = get_ticker_universe(
            database_url=database_url,
            start_date=start_date,
            end_date=end_date,
            archive_backend=guard,
            reference_period=reference_period,
            retention_years=retention_years,
        )
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        return result

    result["unique_ticker_count"] = universe.unique_ticker_count
    result["source_transaction_count"] = universe.source_transaction_count
    result["sample_tickers"] = list(universe.tickers[:10])
    result["result"] = "verified"
    return result


def main(args: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only verification of the production R2 SEC archive."
    )
    parser.add_argument(
        "--periods",
        default=os.environ.get("R2_VERIFY_PERIODS", _DEFAULT_PERIODS),
        help="Comma-separated periods to verify.",
    )
    parser.add_argument(
        "--skip-ticker-universe",
        action="store_true",
        help="Skip the archive-backed ticker universe check.",
    )
    parser.add_argument(
        "--self-check",
        action="store_true",
        help="Only prove that the read-only guard blocks write operations.",
    )
    parser.add_argument(
        "--json-output",
        default="r2-readonly-verification-report.json",
        help="Path for the machine-readable report.",
    )
    parsed = parser.parse_args(args)

    if parsed.self_check:
        return self_check()

    try:
        periods = _parse_periods(parsed.periods)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    from config.environment import load_environment
    from scripts.verify_ingestion import build_archive_backend

    try:
        settings = load_environment()
        backend = build_archive_backend()
    except Exception as exc:
        print(f"ERROR: Archive configuration failed: {exc}", file=sys.stderr)
        return 1

    guard = ReadOnlyArchive(backend)
    report: dict[str, Any] = {
        "mode": "read-only",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "archive_backend": type(backend).__name__,
        "periods": [],
        "ticker_universe": None,
    }

    failures = 0
    for period in periods:
        entry = verify_period(guard, period)
        report["periods"].append(entry)
        if entry["result"] != "verified":
            failures += 1

    database_url = os.environ.get("DATABASE_URL", "").strip()
    if parsed.skip_ticker_universe:
        report["ticker_universe"] = {"result": "skipped", "error": ""}
    elif not database_url:
        report["ticker_universe"] = {
            "result": "failed",
            "error": "DATABASE_URL is not configured.",
        }
        failures += 1
    else:
        retention_years = int(
            getattr(settings, "sec_operational_retention_years", 3) or 3
        )
        universe_entry = verify_ticker_universe(
            guard, periods[0], database_url, retention_years
        )
        report["ticker_universe"] = universe_entry
        if universe_entry["result"] != "verified":
            failures += 1

    output_path = Path(parsed.json_output)
    with open(output_path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)

    print("R2 READ-ONLY ARCHIVE VERIFICATION\n")
    for entry in report["periods"]:
        print(f"Period:            {entry['period']}")
        print(f"  ZIP object key:  {entry['zip_object_key']}")
        print(f"  Manifest key:    {entry['manifest_object_key']}")
        print(f"  Manifest period: {entry['manifest_period']}")
        print(f"  Manifest source: {entry['manifest_source']}")
        print(f"  Validation:      {entry['validation_status']}")
        print(f"  Manifest SHA-256:{entry['manifest_sha256']}")
        print(f"  Declared size:   {entry['declared_file_size_bytes']}")
        print(f"  Actual ZIP size: {entry['actual_zip_bytes']}")
        print(f"  ZIP entries:     {entry['zip_entry_count']}")
        print(f"  CRC valid:       {entry['crc_valid']}")
        print(f"  Result:          {entry['result']}")
        if entry["error"]:
            print(f"  Error:           {entry['error']}")
        print()

    universe = report["ticker_universe"]
    print(f"Ticker universe check: {universe.get('result')}")
    if universe.get("error"):
        print(f"  Error: {universe['error']}")
    if universe.get("result") == "verified":
        print(f"  Period: {universe['period']}")
        print(f"  Reference period: {universe['reference_period']}")
        print(f"  Retention years: {universe['retention_years']}")
        print(f"  Unique tickers: {universe['unique_ticker_count']}")
        print(f"  Sample tickers: {universe['sample_tickers']}")

    print(f"\nMachine-readable report: {output_path}")
    print("No archive object and no database row was changed.")

    if failures:
        print(f"\nOVERALL: FAIL ({failures} check(s) failed)", file=sys.stderr)
        return 1
    print("\nOVERALL: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
