"""Guarded recovery of the approved Neon 24-month SEC retention window.

Dry-run mode uses read-only credentials and performs no mutation. Execute mode
uses the write-capable Neon credential and deletes only transaction rows for the
four approved historical quarters. R2, provenance and ingestion_state are never
modified.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from data.sec_dataset_pipeline import (
    NormalizedBulkTransaction,
    normalize_bulk_record,
    parse_dataset_zip,
    validate_bulk_record,
)
from database.connection import connect, is_postgresql_url
from research.r2_historical_access import HistoricalAccessError, verify_and_load_archive
from scripts.verify_r2_readonly import (
    ReadOnlyArchive,
    _is_postgresql,
    ensure_readonly_session,
    fetch_neon_provenance,
    preflight_check,
    verify_period,
    verify_write_database_identity,
)

TARGET_PERIODS = ("2023-Q4", "2024-Q1", "2024-Q2", "2024-Q3")
RETAINED_FROM = "2024-Q4"


def _safe_int(value: Any) -> int:
    try:
        if value is None or isinstance(value, bool):
            return 0
        return int(value)
    except (TypeError, ValueError):
        return 0


def _env(name: str, default: str = "") -> str:
    return str(os.environ.get(name, default) or "").strip()


def _make_archive_backend() -> ReadOnlyArchive:
    from archive.s3 import S3SECArchive

    bucket = _env("R2_BUCKET_NAME") or _env("SEC_ARCHIVE_BUCKET")
    endpoint = _env("R2_ENDPOINT") or _env("SEC_ARCHIVE_ENDPOINT_URL")
    ro_key = _env("R2_READ_ONLY_ACCESS_KEY_ID")
    ro_secret = _env("R2_READ_ONLY_SECRET_ACCESS_KEY")
    prefix = _env("SOURCE_PREFIX", "sec-archives/")
    if not prefix.endswith("/"):
        prefix += "/"

    if not bucket or not endpoint or not ro_key or not ro_secret:
        raise RuntimeError("R2 read-only credentials or target are missing.")
    if bucket != "insider-trade-sec-archive":
        raise RuntimeError(f"Unexpected R2 bucket: {bucket}")
    if endpoint != "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com":
        raise RuntimeError(f"Unexpected R2 endpoint: {endpoint}")

    backend = S3SECArchive(
        bucket=bucket,
        prefix=prefix,
        endpoint_url=endpoint,
        aws_access_key_id=ro_key,
        aws_secret_access_key=ro_secret,
    )
    return ReadOnlyArchive(backend)


def _db_url(mode: str) -> str:
    preflight_mode = "readonly" if mode == "dry-run" else "write"
    preflight_check(mode=preflight_mode)
    if mode == "execute":
        url = _env("DATABASE_URL")
        if not url:
            raise RuntimeError("DATABASE_URL is required for execute mode.")
        return url
    url = _env("DATABASE_READ_ONLY_URL") or _env("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_READ_ONLY_URL is required for dry-run mode.")
    return url


def _measure(conn: Any, url: str, periods: tuple[str, ...]) -> dict[str, Any]:
    is_pg = is_postgresql_url(url)
    if is_pg:
        db_size = _safe_int(conn.execute("SELECT pg_database_size(current_database())").fetchone()[0])
    else:
        db_size = 0

    tables: dict[str, int] = {}
    for table in (
        "insider_transactions",
        "provenance",
        "ingestion_state",
        "market_prices",
        "corporate_actions",
        "research_events",
        "signals",
        "trade_runs",
    ):
        try:
            row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
            tables[table] = _safe_int(row[0] if row else 0)
        except Exception:
            tables[table] = 0

    period_counts: dict[str, int] = {}
    try:
        rows = conn.execute(
            "SELECT source_period, COUNT(*) FROM insider_transactions GROUP BY source_period"
        ).fetchall()
        for row in rows:
            period_counts[str(row[0])] = _safe_int(row[1])
    except Exception:
        pass

    target_counts = {p: _safe_int(period_counts.get(p, 0)) for p in periods}
    retained_counts = {
        p: _safe_int(period_counts.get(p, 0))
        for p in period_counts
        if p >= RETAINED_FROM
    }

    constraints: list[str] = []
    if is_pg:
        try:
            rows = conn.execute(
                "SELECT conname FROM pg_constraint "
                "WHERE conrelid = 'insider_transactions'::regclass "
                "AND contype IN ('u','p')"
            ).fetchall()
            constraints = [str(r[0]) for r in rows]
        except Exception:
            constraints = []

    ingestion_rows: list[dict[str, Any]] = []
    try:
        rows = conn.execute(
            "SELECT period, status, records_inserted, records_parsed "
            "FROM ingestion_state ORDER BY period"
        ).fetchall()
        for row in rows:
            ingestion_rows.append(
                {
                    "period": str(row[0]),
                    "status": str(row[1]),
                    "records_inserted": _safe_int(row[2]),
                    "records_parsed": _safe_int(row[3]),
                }
            )
    except Exception:
        ingestion_rows = []

    return {
        "measured_at": datetime.now(timezone.utc).isoformat(),
        "database_size_bytes": db_size,
        "table_counts": tables,
        "transaction_rows_by_period": period_counts,
        "target_period_counts": target_counts,
        "retained_period_counts": retained_counts,
        "target_total_rows": sum(target_counts.values()),
        "provenance_count": tables.get("provenance", 0),
        "ingestion_state_count": tables.get("ingestion_state", 0),
        "unique_constraints": constraints,
        "ingestion_state": ingestion_rows,
    }


def _verify_archives(
    guard: ReadOnlyArchive, periods: tuple[str, ...], db_url: str
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for period in periods:
        entry = verify_period(guard, period, db_url)
        results.append(entry)
        if entry.get("result") != "verified":
            raise RuntimeError(
                f"Archive/provenance verification failed for {period}: "
                f"{entry.get('error') or entry.get('provenance_error')}"
            )
    return results


def _reconstruct(
    guard: ReadOnlyArchive, periods: tuple[str, ...]
) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for period in periods:
        va = verify_and_load_archive(guard, period)
        raw_records = list(parse_dataset_zip(va.zip_bytes))
        normalized = [normalize_bulk_record(record) for record in raw_records]
        valid_normalized = [
            item for item in normalized if validate_bulk_record(item).is_valid
        ]
        invalid_count = len(normalized) - len(valid_normalized)
        hashes = {
            str(item.record_hash)
            for item in normalized
            if item.record_hash
        }
        valid_hashes = {
            str(item.record_hash)
            for item in valid_normalized
            if item.record_hash
        }
        if len(hashes) != len(normalized):
            raise RuntimeError(
                f"Archive reconstruction for {period} produced records without stable hashes."
            )
        result[period] = {
            "period": period,
            "archive_sha256": va.sha256,
            "archive_size_bytes": va.file_size_bytes,
            "zip_entry_count": va.zip_entry_count,
            "raw_record_count": len(raw_records),
            "reconstructed_record_count": len(normalized),
            "valid_record_count": len(valid_normalized),
            "invalid_record_count": invalid_count,
            "unique_record_hash_count": len(hashes),
            "valid_record_hash_count": len(valid_hashes),
            "record_hashes": sorted(hashes),
            "valid_record_hashes": sorted(valid_hashes),
        }
    return result


def _reconcile(
    conn: Any,
    url: str,
    periods: tuple[str, ...],
    reconstructed: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    is_pg = is_postgresql_url(url)
    placeholder = "%s" if is_pg else "?"
    report: dict[str, Any] = {"periods": {}, "all_target_neon_records_in_r2": True}
    for period in periods:
        rows = conn.execute(
            f"SELECT record_hash FROM insider_transactions "
            f"WHERE source_period = {placeholder}",
            (period,),
        ).fetchall()
        neon_hashes = {str(row[0]) for row in rows if row[0]}
        all_archive_hashes = set(reconstructed[period]["record_hashes"])
        valid_archive_hashes = set(
            reconstructed[period].get("valid_record_hashes", reconstructed[period]["record_hashes"])
        )
        missing = sorted(neon_hashes - valid_archive_hashes)
        if missing:
            report["all_target_neon_records_in_r2"] = False
        report["periods"][period] = {
            "neon_record_count": len(neon_hashes),
            "raw_archive_record_count": reconstructed[period].get(
                "raw_record_count", reconstructed[period]["reconstructed_record_count"]
            ),
            "archive_record_count": reconstructed[period]["reconstructed_record_count"],
            "valid_archive_record_count": reconstructed[period].get(
                "valid_record_count", len(valid_archive_hashes)
            ),
            "invalid_archive_record_count": reconstructed[period].get(
                "invalid_record_count", 0
            ),
            "archive_unique_hash_count": len(all_archive_hashes),
            "valid_archive_unique_hash_count": len(valid_archive_hashes),
            "missing_neon_record_hashes": missing[:20],
            "missing_count": len(missing),
            "extra_valid_archive_record_count": len(valid_archive_hashes - neon_hashes),
            "extra_archive_record_count": len(all_archive_hashes - neon_hashes),
        }
    return report


def _historical_access_check(guard: ReadOnlyArchive, periods: tuple[str, ...]) -> dict[str, Any]:
    from research.research_data_access import resolve_period_storage_location

    results: dict[str, Any] = {}
    for period in periods:
        try:
            location = resolve_period_storage_location(
                "postgresql://placeholder/placeholder",
                guard,
                period,
                r2_only=True,
            )
            results[period] = {"location": location, "ok": location == "R2"}
        except Exception as exc:
            results[period] = {"location": None, "ok": False, "error": str(exc)}
    return results


def _dependency_check(periods: tuple[str, ...]) -> dict[str, Any]:
    root = Path(__file__).resolve().parent.parent
    findings: list[str] = []
    workflow_dir = root / ".github" / "workflows"
    if workflow_dir.exists():
        for path in workflow_dir.glob("*.yml"):
            text = path.read_text(encoding="utf-8", errors="replace")
            if "insider_transactions" in text:
                for period in periods:
                    if period in text:
                        findings.append(f"{path.name}: references {period}")
    return {
        "workflow_dependency_findings": findings,
        "dependent_workflow_requires_historical_rows": bool(findings),
    }


def _run_dry_run(periods: tuple[str, ...], db_url: str, guard: ReadOnlyArchive) -> dict[str, Any]:
    conn = connect(db_url)
    try:
        ensure_readonly_session(conn, db_url)
        before = _measure(conn, db_url, periods)
        archives = _verify_archives(guard, periods, db_url)
        reconstructed = _reconstruct(guard, periods)
        reconciliation = _reconcile(conn, db_url, periods, reconstructed)
        historical = _historical_access_check(guard, periods)
        dependencies = _dependency_check(periods)
    finally:
        try:
            conn.close()
        except Exception:
            pass

    gates = {
        "archive_verification": all(a.get("result") == "verified" for a in archives),
        "reconstruction": all(
            r["reconstructed_record_count"] > 0 for r in reconstructed.values()
        ),
        "record_reconciliation": reconciliation["all_target_neon_records_in_r2"],
        "historical_access": all(v.get("ok") for v in historical.values()),
        "dependency_check": not dependencies["dependent_workflow_requires_historical_rows"],
    }
    return {
        "mode": "dry-run",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "periods": list(periods),
        "database_url_mode": "read_only",
        "before": before,
        "archives": archives,
        "reconstructed": {
            k: {kk: vv for kk, vv in v.items() if kk != "record_hashes"}
            for k, v in reconstructed.items()
        },
        "reconciliation": reconciliation,
        "historical_access": historical,
        "dependencies": dependencies,
        "gates": gates,
        "ready_for_execute": all(gates.values()),
    }


def _execute(
    periods: tuple[str, ...],
    db_url: str,
    guard: ReadOnlyArchive,
    batch_size: int,
    vacuum: bool,
    report: dict[str, Any],
) -> dict[str, Any]:
    ro_url = _env("DATABASE_READ_ONLY_URL") or db_url
    gate_report = _run_dry_run(periods, ro_url, guard)
    if not gate_report["ready_for_execute"]:
        raise RuntimeError(f"Safety gates failed: {gate_report['gates']}")
    identity = verify_write_database_identity(db_url)
    if not identity.get("identity_verified"):
        raise RuntimeError("Database identity verification failed.")

    conn = connect(db_url)
    try:
        before = _measure(conn, db_url, periods)
        retained_before = dict(before["retained_period_counts"])
        provenance_before = before["provenance_count"]
        ingestion_before = before["ingestion_state_count"]

        execution_details: dict[str, Any] = {
            "identity": identity,
            "batches": [],
            "periods": {},
        }

        for period in periods:
            period_detail = {"deleted_rows": 0, "batches": 0}
            while True:
                verify_write_database_identity(db_url)
                row = conn.execute(
                    "SELECT COUNT(*) FROM insider_transactions WHERE source_period = %s",
                    (period,),
                ).fetchone()
                remaining = _safe_int(row[0] if row else 0)
                if remaining == 0:
                    break
                cursor = conn.execute(
                    "DELETE FROM insider_transactions WHERE id IN ("
                    "SELECT id FROM insider_transactions "
                    "WHERE source_period = %s ORDER BY id LIMIT %s"
                    ")",
                    (period, batch_size),
                )
                deleted = _safe_int(getattr(cursor, "rowcount", 0))
                conn.commit()
                if deleted <= 0:
                    raise RuntimeError(
                        f"Batch deletion for {period} deleted zero rows unexpectedly."
                    )
                period_detail["deleted_rows"] += deleted
                period_detail["batches"] += 1
                execution_details["batches"].append(
                    {
                        "period": period,
                        "deleted": deleted,
                        "remaining_before_batch": remaining,
                    }
                )
            execution_details["periods"][period] = period_detail

        if vacuum:
            try:
                conn.commit()
                conn.autocommit = True
                conn.execute("VACUUM (ANALYZE)")
                conn.commit()
            except Exception as exc:
                execution_details["vacuum_error"] = str(exc)
            finally:
                try:
                    conn.autocommit = False
                except Exception:
                    pass
                try:
                    conn.commit()
                except Exception:
                    pass

        after = _measure(conn, db_url, periods)
    finally:
        try:
            conn.close()
        except Exception:
            pass

    target_zero = all(after["target_period_counts"].get(p, 0) == 0 for p in periods)
    retained_intact = all(
        after["retained_period_counts"].get(p, 0) == retained_before.get(p, 0)
        for p in retained_before
    )
    provenance_intact = after["provenance_count"] == provenance_before
    ingestion_intact = after["ingestion_state_count"] == ingestion_before
    constraint_present = bool(after["unique_constraints"])

    archives = _verify_archives(guard, periods, ro_url)
    reconstructed = _reconstruct(guard, periods)
    historical = _historical_access_check(guard, periods)

    result = {
        "mode": "execute",
        "started_at": report.get("started_at"),
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "periods": list(periods),
        "before": before,
        "after": after,
        "actual_space_reclaimed_bytes": before["database_size_bytes"]
        - after["database_size_bytes"],
        "vacuum_performed": vacuum,
        "execution": execution_details,
        "post_checks": {
            "target_periods_zero_rows": target_zero,
            "retained_periods_intact": retained_intact,
            "provenance_intact": provenance_intact,
            "ingestion_state_intact": ingestion_intact,
            "unique_constraint_present": constraint_present,
            "r2_retrieval_verified": all(
                a.get("result") == "verified" for a in archives
            ),
            "historical_access_verified": all(v.get("ok") for v in historical.values()),
        },
        "archives": archives,
        "reconstructed": {
            k: {kk: vv for kk, vv in v.items() if kk != "record_hashes"}
            for k, v in reconstructed.items()
        },
        "historical_access": historical,
    }
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Guarded Neon 24-month retention recovery."
    )
    parser.add_argument("--mode", choices=("dry-run", "execute"), default="dry-run")
    parser.add_argument("--periods", default=",".join(TARGET_PERIODS))
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument("--json-output", default="reports/neon-retention-recovery.json")
    parser.add_argument("--vacuum", action="store_true")
    parser.add_argument("--confirm-execute", default="")
    args = parser.parse_args(argv)

    periods = tuple(
        p.strip().upper()
        for p in str(args.periods).split(",")
        if p.strip()
    )
    if not periods:
        periods = TARGET_PERIODS
    for period in periods:
        if period not in TARGET_PERIODS:
            print(f"ERROR: period {period} is not in the approved recovery set.", file=sys.stderr)
            return 1

    mode = "execute" if args.mode == "execute" else "dry-run"
    if mode == "execute":
        if args.confirm_execute != "RECOVER_NEON_RETENTION_2023Q4_2024Q3":
            print(
                "ERROR: --confirm-execute must equal RECOVER_NEON_RETENTION_2023Q4_2024Q3.",
                file=sys.stderr,
            )
            return 1

    preflight_mode = "readonly" if mode == "dry-run" else "write"
    try:
        preflight_check(mode=preflight_mode)
    except Exception as exc:
        print(f"ERROR: preflight failed: {exc}", file=sys.stderr)
        return 1

    db_url = _db_url(mode)
    guard = _make_archive_backend()

    try:
        if mode == "dry-run":
            report = _run_dry_run(periods, db_url, guard)
        else:
            ro_url = _env("DATABASE_READ_ONLY_URL") or db_url
            gate_report = _run_dry_run(periods, ro_url, guard)
            if not gate_report["ready_for_execute"]:
                print(f"ERROR: safety gates failed: {gate_report['gates']}", file=sys.stderr)
                return 1
            report = {
                "started_at": datetime.now(timezone.utc).isoformat(),
                "gates": gate_report["gates"],
            }
            report = _execute(periods, db_url, guard, args.batch_size, args.vacuum, report)
    except Exception as exc:
        print(f"ERROR: recovery failed: {exc}", file=sys.stderr)
        return 1

    output = Path(args.json_output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)

    if mode == "dry-run":
        print("NEON RETENTION RECOVERY (DRY-RUN)")
        print(f"Target rows: {report['before']['target_total_rows']}")
        print(f"Gates: {report['gates']}")
        print(f"Ready for execute: {report['ready_for_execute']}")
    else:
        print("NEON RETENTION RECOVERY (EXECUTE)")
        print(f"Actual space reclaimed: {report['actual_space_reclaimed_bytes']} bytes")
        print(f"Post checks: {report['post_checks']}")
    print(f"Report: {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
