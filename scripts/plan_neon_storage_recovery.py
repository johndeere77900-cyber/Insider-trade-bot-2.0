"""Read-only Neon storage audit and staged recovery plan (dry-run only).

This tool measures the current database state and produces a staged storage
recovery plan with exact SQL for review. It never executes any mutation.

Stages follow the programme contract:

    A. Safe, non-destructive savings.
    B. Redundant or rebuildable derived data.
    C. Data that can be reconstructed from verified R2 objects.
    D. Exact before/after storage estimates, plus lock, compute, WAL and
       downtime implications.

The plan never assumes VACUUM FULL is the answer, never drops the unique
integrity constraint, and never deletes historical transaction rows.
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

from scripts.reconcile_archive_pointers import (  # noqa: E402
    ReadOnlyDatabase,
    _sanitize_error,
    run_self_check,
)

MIB = 1024 * 1024

# Tables the operational store is expected to contain. Missing tables are
# reported, never created.
KNOWN_TABLES = (
    "insider_transactions",
    "provenance",
    "ingestion_state",
    "market_prices",
    "corporate_actions",
    "research_events",
    "signals",
    "trade_runs",
)

STORAGE_PLAN_SQL = {
    "stage_a": [
        "-- A1. Confirm the duplicate index candidate from live catalog evidence (read-only).",
        "SELECT indexname, indexdef, pg_size_pretty(pg_relation_size(indexname::regclass)) AS size "
        "FROM pg_indexes WHERE tablename = 'insider_transactions' ORDER BY pg_relation_size(indexname::regclass) DESC;",
        "-- A2. Only if the audit proves two indexes with identical definitions, remove the redundant one.",
        "-- DROP INDEX CONCURRENTLY IF EXISTS idx_insider_tx_uniq;",
        "-- A3. Verify remaining unique integrity constraint is intact.",
        "SELECT conname, pg_size_pretty(pg_relation_size(conindid)) AS size "
        "FROM pg_constraint WHERE conrelid = 'insider_transactions'::regclass AND contype IN ('u','p');",
    ],
    "stage_b": [
        "-- B1. Measure dead tuples and vacuum status (read-only).",
        "SELECT relname, n_live_tup, n_dead_tup, last_autovacuum FROM pg_stat_user_tables ORDER BY n_dead_tup DESC;",
        "-- B2. Rebuildable derived tables (signals, trade_runs, research artefacts) may be regenerated.",
        "-- Only after approval: TRUNCATE TABLE <derived_table>;",
    ],
    "stage_c": [
        "-- C1. Rows whose archive pointer is complete and whose period is outside operational retention",
        "-- can be reconstructed from verified R2 objects. No transaction rows are deleted by this plan.",
        "SELECT record_id, archive_object_key, manifest_object_key, file_size_bytes "
        "FROM provenance WHERE record_type = 'dataset_period' AND source = 'SEC' "
        "AND archive_object_key IS NOT NULL AND manifest_object_key IS NOT NULL "
        "AND file_size_bytes IS NOT NULL;",
        "-- C2. If the owner later approves removing reconstructed data, use a bounded, period-scoped",
        "-- DELETE with a dry-run count first. No DELETE is proposed or authorised here.",
    ],
    "stage_d_notes": [
        "No VACUUM FULL is proposed. Any reclaim of dead tuple space relies on ordinary autovacuum.",
        "DDL runs use CONCURRENTLY where supported to avoid long ACCESS EXCLUSIVE locks.",
        "All Neon mutations require separate explicit owner approval before execution.",
    ],
}


def _safe_int(value: Any) -> int:
    try:
        if value is None or isinstance(value, bool):
            return 0
        return int(value)
    except (TypeError, ValueError):
        return 0


def build_storage_recovery_plan(measurements: dict[str, Any]) -> dict[str, Any]:
    """Build the staged recovery plan from measured evidence only."""
    tables = measurements.get("tables") or {}
    transaction = tables.get("insider_transactions") or {}
    total_bytes = _safe_int(measurements.get("database_size_bytes"))
    tx_total = _safe_int(transaction.get("total_bytes"))
    tx_index = _safe_int(transaction.get("index_bytes"))
    provenance = measurements.get("provenance") or {}
    tx_counts = measurements.get("transaction_counts") or {}

    transaction_rows = _safe_int(tx_counts.get("row_count"))
    raw_payload_non_null = _safe_int(tx_counts.get("raw_payload_non_null_count"))
    non_nullable_overflow_bytes = _safe_int(tx_counts.get("raw_payload_physical_bytes"))

    duplicate_indexes = list(measurements.get("duplicate_index_candidates") or [])
    redundant_index_bytes = sum(
        _safe_int(item.get("bytes")) for item in duplicate_indexes
    )

    # Stage A: only evidence-backed non-destructive savings.
    stage_a_savings = 0
    stage_a_actions: list[str] = []
    if duplicate_indexes:
        stage_a_savings += redundant_index_bytes
        stage_a_actions.append(
            f"Drop {len(duplicate_indexes)} duplicate index(es) proven redundant by identical definitions."
        )
    if raw_payload_non_null == 0:
        stage_a_actions.append(
            "raw_payload is already NULL for every row; no column-drop saving is available."
        )
    else:
        stage_a_actions.append(
            f"{raw_payload_non_null} rows still hold raw_payload "
            f"({non_nullable_overflow_bytes} bytes physical); review before any change."
        )
    if transaction_rows and tx_total and raw_payload_non_null == 0:
        stage_a_actions.append(
            "No table heap shrink is possible without removing rows; keep the unique constraint."
        )

    # Stage B: derived/rebuildable tables.
    derived_tables = ("signals", "trade_runs", "research_events")
    stage_b_bytes = sum(
        _safe_int((tables.get(name) or {}).get("total_bytes"))
        for name in derived_tables
    )
    stage_b_rows = {
        name: _safe_int((tables.get(name) or {}).get("row_count"))
        for name in derived_tables
    }

    # Stage C: R2-reconstructable evidence.
    stage_c = {
        "complete_pointer_records": _safe_int(provenance.get("complete_pointer_records")),
        "incomplete_pointer_records": _safe_int(provenance.get("incomplete_pointer_records")),
        "dataset_period_rows": _safe_int(provenance.get("dataset_period_rows")),
        "reconstructable_from_r2": _safe_int(provenance.get("complete_pointer_records")),
        "note": "No transaction row deletion is proposed. R2 remains the historical source of truth.",
    }

    estimated_before = total_bytes
    estimated_after = max(0, total_bytes - stage_a_savings)

    constraints_preserved = list(measurements.get("unique_constraints") or [])
    blocking: list[str] = []
    if not total_bytes:
        blocking.append("database size could not be measured")
    if not transaction_rows and not tx_total:
        blocking.append("insider_transactions could not be measured")

    return {
        "mode": "dry-run",
        "read_only": True,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "blocking_reasons": blocking,
        "measured": {
            "database_size_bytes": total_bytes,
            "insider_transactions_total_bytes": tx_total,
            "insider_transactions_table_bytes": _safe_int(transaction.get("table_bytes")),
            "insider_transactions_index_bytes": tx_index,
            "dead_tuple_count": _safe_int(
                (measurements.get("vacuum_stats") or {}).get("insider_transactions", {}).get("n_dead_tup")
            ),
            "row_count": transaction_rows,
            "raw_payload_non_null_count": raw_payload_non_null,
        },
        "preserved_constraints": constraints_preserved,
        "stages": {
            "A_safe_non_destructive": {
                "actions": stage_a_actions,
                "duplicate_index_candidates": duplicate_indexes,
                "estimated_savings_bytes": stage_a_savings,
                "sql_for_review": STORAGE_PLAN_SQL["stage_a"],
            },
            "B_redundant_or_rebuildable": {
                "derived_tables": list(derived_tables),
                "derived_row_counts": stage_b_rows,
                "estimated_bytes": stage_b_bytes,
                "sql_for_review": STORAGE_PLAN_SQL["stage_b"],
            },
            "C_reconstructable_from_r2": {
                **stage_c,
                "sql_for_review": STORAGE_PLAN_SQL["stage_c"],
            },
            "D_estimates_and_impact": {
                "estimated_before_bytes": estimated_before,
                "estimated_after_stage_a_bytes": estimated_after,
                "estimated_savings_bytes": stage_a_savings,
                "estimated_savings_mib": round(stage_a_savings / MIB, 3),
                "lock_implications": [
                    "CREATE/DROP INDEX CONCURRENTLY avoids long table locks but takes longer.",
                    "No VACUUM FULL is proposed; ordinary autovacuum reclaims dead tuples over time.",
                    "No table rewrite or long ACCESS EXCLUSIVE DDL is proposed.",
                ],
                "wal_and_compute_implications": [
                    "Index maintenance produces WAL proportional to index size.",
                    "Measure Neon compute suspension and WAL growth during any approved run.",
                ],
                "downtime_implications": "Expected none for CONCURRENTLY operations.",
                "sql_for_review": STORAGE_PLAN_SQL["stage_d_notes"],
            },
        },
        "approval": {
            "production_mutation_executed": False,
            "requires_owner_approval": True,
            "approval_boundary": (
                "This plan is read-only. Any DROP INDEX, TRUNCATE, DELETE or DDL "
                "on production Neon requires separate explicit owner approval."
            ),
        },
    }


def _read_measurements(connection: Any, database_url: str) -> dict[str, Any]:
    """Collect measurements using read-only SELECT statements only."""
    from database.connection import is_postgresql_url

    is_pg = is_postgresql_url(database_url)
    measurements: dict[str, Any] = {
        "tables": {},
        "transaction_counts": {},
        "provenance": {},
        "vacuum_stats": {},
        "unique_constraints": [],
        "duplicate_index_candidates": [],
        "index_usage": [],
        "database_size_bytes": 0,
    }
    if not is_pg:
        # SQLite path is for local dry-run tests only.
        for name in KNOWN_TABLES:
            try:
                row = connection.execute(f"SELECT COUNT(*) FROM {name}").fetchone()
                count = _safe_int(row[0] if row else 0)
                measurements["tables"][name] = {
                    "total_bytes": 0,
                    "table_bytes": 0,
                    "index_bytes": 0,
                    "row_count": count,
                }
                if name == "insider_transactions":
                    measurements["transaction_counts"]["row_count"] = count
            except Exception:
                continue
        return measurements

    row = connection.execute("SELECT pg_database_size(current_database())").fetchone()
    measurements["database_size_bytes"] = _safe_int(row[0] if row else 0)

    for table in KNOWN_TABLES:
        try:
            r = connection.execute(
                """
                SELECT
                    pg_total_relation_size(%s::regclass),
                    pg_table_size(%s::regclass),
                    pg_indexes_size(%s::regclass)
                """,
                (table, table, table),
            ).fetchone()
            count_row = connection.execute(
                f"SELECT COUNT(*) FROM {table}"
            ).fetchone()
            measurements["tables"][table] = {
                "total_bytes": _safe_int(r[0] if r else 0),
                "table_bytes": _safe_int(r[1] if r else 0),
                "index_bytes": _safe_int(r[2] if r else 0),
                "row_count": _safe_int(count_row[0] if count_row else 0),
            }
        except Exception:
            continue

    try:
        r = connection.execute(
            """
            SELECT COUNT(*),
                   COUNT(*) FILTER (WHERE raw_payload IS NOT NULL),
                   COALESCE(SUM(octet_length(raw_payload)), 0)
            FROM insider_transactions
            """
        ).fetchone()
        measurements["transaction_counts"].update(
            {
                "row_count": _safe_int(r[0] if r else 0),
                "raw_payload_non_null_count": _safe_int(r[1] if r else 0),
                "raw_payload_physical_bytes": _safe_int(r[2] if r else 0),
            }
        )
    except Exception:
        pass

    try:
        r = connection.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE record_type = 'dataset_period' AND source = 'SEC'),
                COUNT(*) FILTER (
                    WHERE record_type = 'dataset_period' AND source = 'SEC'
                      AND archive_object_key IS NOT NULL
                      AND manifest_object_key IS NOT NULL
                      AND file_size_bytes IS NOT NULL
                      AND archive_format IS NOT NULL
                )
            FROM provenance
            """
        ).fetchone()
        total = _safe_int(r[0] if r else 0)
        complete = _safe_int(r[1] if r else 0)
        measurements["provenance"] = {
            "dataset_period_rows": total,
            "complete_pointer_records": complete,
            "incomplete_pointer_records": max(0, total - complete),
        }
    except Exception:
        pass

    try:
        rows = connection.execute(
            "SELECT relname, n_live_tup, n_dead_tup, last_autovacuum "
            "FROM pg_stat_user_tables"
        ).fetchall()
        for r in rows:
            measurements["vacuum_stats"][str(r[0])] = {
                "n_live_tup": _safe_int(r[1]),
                "n_dead_tup": _safe_int(r[2]),
                "last_autovacuum": str(r[3]) if r[3] is not None else None,
            }
    except Exception:
        pass

    try:
        rows = connection.execute(
            """
            SELECT conname, pg_get_constraintdef(oid),
                   COALESCE(pg_relation_size(conindid), 0)
            FROM pg_constraint
            WHERE conrelid = 'insider_transactions'::regclass
              AND contype IN ('u', 'p')
            """
        ).fetchall()
        for r in rows:
            measurements["unique_constraints"].append(
                {
                    "name": str(r[0]),
                    "definition": str(r[1]),
                    "bytes": _safe_int(r[2]),
                }
            )
    except Exception:
        pass

    try:
        rows = connection.execute(
            """
            SELECT i.indexrelid::regclass::text,
                   pg_get_indexdef(i.indexrelid),
                   pg_relation_size(i.indexrelid),
                   s.idx_scan
            FROM pg_index i
            JOIN pg_stat_user_indexes s ON s.indexrelid = i.indexrelid
            WHERE i.indrelid = 'insider_transactions'::regclass
            """
        ).fetchall()
        by_definition: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            entry = {
                "name": str(r[0]),
                "definition": str(r[1]),
                "bytes": _safe_int(r[2]),
                "idx_scan": _safe_int(r[3]),
            }
            measurements["index_usage"].append(entry)
            by_definition.setdefault(entry["definition"], []).append(entry)
        for definition, entries in by_definition.items():
            if len(entries) > 1:
                entries_sorted = sorted(entries, key=lambda e: (e["idx_scan"], e["name"]))
                for extra in entries_sorted[:-1]:
                    measurements["duplicate_index_candidates"].append(
                        {
                            "name": extra["name"],
                            "definition": definition,
                            "bytes": extra["bytes"],
                            "idx_scan": extra["idx_scan"],
                            "reason": "identical definition to another index",
                        }
                    )
    except Exception:
        pass

    return measurements


def measure_database(database_url: str) -> dict[str, Any]:
    """Read-only measurement entry point for PostgreSQL or SQLite."""
    from database.connection import connect, is_postgresql_url
    from scripts.verify_r2_readonly import ensure_readonly_session

    raw = connect(database_url)
    try:
        if is_postgresql_url(database_url):
            ensure_readonly_session(raw, database_url)
        else:
            raw.execute("PRAGMA query_only = ON")
        guard = ReadOnlyDatabase(raw)
        return _read_measurements(guard, database_url)
    finally:
        try:
            raw.close()
        except Exception:
            pass


def main(args: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only Neon storage audit and staged recovery plan."
    )
    parser.add_argument("--database-url", default="")
    parser.add_argument(
        "--json-output",
        default="reports/neon-storage-recovery-plan.json",
    )
    parser.add_argument("--self-check", action="store_true")
    parsed = parser.parse_args(args)

    if parsed.self_check:
        if run_self_check()["result"] != "PASS":
            print("FAIL: read-only self-check failed.", file=sys.stderr)
            return 1
        print("PASS: read-only database and archive guards block writes.")
        return 0

    self_check = run_self_check()
    if self_check["result"] != "PASS":
        print("ERROR: read-only self-check failed. Stopping.", file=sys.stderr)
        return 1

    database_url = (
        parsed.database_url.strip()
        or os.environ.get("DATABASE_READ_ONLY_URL", "").strip()
        or os.environ.get("DATABASE_URL", "").strip()
    )
    if not database_url:
        print("ERROR: no read-only database URL configured.", file=sys.stderr)
        return 1

    try:
        measurements = measure_database(database_url)
        plan = build_storage_recovery_plan(measurements)
    except Exception as exc:
        print(f"ERROR: storage plan failed: {_sanitize_error(exc)}", file=sys.stderr)
        return 1

    plan["measurements_raw"] = measurements
    output = Path(parsed.json_output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "w", encoding="utf-8") as handle:
        json.dump(plan, handle, indent=2)

    measured = plan["measured"]
    print("NEON STORAGE RECOVERY PLAN (DRY-RUN, READ-ONLY)\n")
    print(f"Database size:                 {measured['database_size_bytes']} bytes")
    print(f"insider_transactions total:    {measured['insider_transactions_total_bytes']} bytes")
    print(f"insider_transactions rows:     {measured['row_count']}")
    print(f"Estimated stage A savings:     {plan['stages']['A_safe_non_destructive']['estimated_savings_bytes']} bytes")
    print(f"Machine-readable report: {output}")
    print("No mutation was performed. Production actions require separate owner approval.")
    return 0 if not plan["blocking_reasons"] else 1


if __name__ == "__main__":
    sys.exit(main())
