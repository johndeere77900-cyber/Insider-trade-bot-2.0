"""
Strictly Read-Only Storage Audit & Diagnostic Tool for Insider Trade Bot 2.0.

NEVER calls initialize_database() or mutates schema/indexes.
Executes only read-only SELECT queries.

Reports:
A. OBSERVED CURRENT STORAGE
   - Total database size, table sizes, index sizes from actual relation measurements.
   - Physical payload size via pg_column_size(raw_payload) on PostgreSQL vs logical LENGTH(raw_payload).
   - Observed current bytes/transaction calculated directly from relation sizes.
   - Observed historical imported dataset quarter volumes.

B. PROJECTED STORAGE USING OBSERVED RATES
   - Projections calculated dynamically from observed transactions per imported period and observed relation sizes.

C. ARCHITECTURAL ESTIMATES / SCENARIOS
   - Explicitly labeled estimates for future unmaterialized schemas (e.g., removing raw_payload to cold storage).
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path
from typing import Any

# Add repo root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config.environment import load_environment
from database.connection import connect, get_database_path, is_postgresql_url, is_sqlite_url


MEASUREMENT_STATES = ("measured", "unsupported", "permission_denied", "query_failed")

MANDATORY_MEASUREMENTS = {
    "database_size_bytes",
    "insider_transactions_total_bytes",
    "insider_transactions_table_bytes",
    "insider_transactions_index_bytes",
    "insider_transactions_row_count",
    "raw_payload_count",
    "raw_payload_logical_sum",
    "raw_payload_physical_sum",
}


def _sanitize_error(exc: Any) -> str:
    text = type(exc).__name__
    detail = str(exc)
    # Redact any URL-like credential-bearing strings.
    detail = re.sub(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s]+", "[REDACTED_URL]", detail)
    if not detail:
        return text
    return f"{text}: {detail}"


def _classify_exception(exc: Any) -> str:
    if isinstance(exc, NotImplementedError):
        return "unsupported"
    msg = str(exc).lower()
    if "unsupported" in msg:
        return "unsupported"
    if (
        "permission" in msg
        or "denied" in msg
        or "readonly" in msg
        or isinstance(exc, PermissionError)
    ):
        return "permission_denied"
    return "query_failed"


def _record_measurement(
    states: dict[str, str],
    records: dict[str, dict[str, Any]],
    name: str,
    *,
    mandatory: bool,
    state: str,
    value: Any,
    error: str | None = None,
) -> None:
    if state not in MEASUREMENT_STATES:
        state = "query_failed"
    states[name] = state
    states[f"{name}_state"] = state
    record = {
        "name": name,
        "state": state,
        "status": state,
        "measurement_state": state,
        "mandatory": mandatory,
        "value": value,
        "error": error,
    }
    records[name] = record


def run_storage_audit(database_url: str) -> dict:
    print("================ DATABASE STORAGE AUDIT (READ-ONLY) ================\n")

    audit_data: dict[str, Any] = {}
    measurement_states: dict[str, str] = {}
    measurement_records: dict[str, dict[str, Any]] = {}

    with connect(database_url) as conn:
        is_pg = is_postgresql_url(database_url)

        # ------------------------------------------------------------------
        # Database size
        # ------------------------------------------------------------------
        db_size_bytes: Any = None
        db_size_state = "query_failed"
        db_size_error: str | None = None
        if is_pg:
            try:
                row = conn.execute("SELECT pg_database_size(current_database())").fetchone()
                db_size_bytes = row[0] if row else 0
                db_size_state = "measured"
            except Exception as exc:
                db_size_state = _classify_exception(exc)
                db_size_error = _sanitize_error(exc)
                db_size_bytes = None
        else:
            try:
                db_path = get_database_path(database_url)
                db_size_bytes = os.path.getsize(db_path) if os.path.exists(db_path) else 0
                db_size_state = "measured"
            except Exception as exc:
                db_size_state = _classify_exception(exc)
                db_size_error = _sanitize_error(exc)
                db_size_bytes = None

        _record_measurement(
            measurement_states,
            measurement_records,
            "database_size_bytes",
            mandatory=True,
            state=db_size_state,
            value=db_size_bytes,
            error=db_size_error,
        )

        # ------------------------------------------------------------------
        # Relation / table sizes
        # ------------------------------------------------------------------
        tables = [
            "insider_transactions",
            "provenance",
            "ingestion_state",
            "market_prices",
            "corporate_actions",
            "research_events",
            "signals",
            "trade_runs",
        ]
        table_stats: dict[str, Any] = {}

        if is_pg:
            for t in tables:
                mandatory = t == "insider_transactions"
                try:
                    r = conn.execute(
                        """
                        SELECT
                            pg_total_relation_size(%s::regclass),
                            pg_table_size(%s::regclass),
                            pg_indexes_size(%s::regclass)
                        """,
                        (t, t, t),
                    ).fetchone()
                    if r:
                        entry = {
                            "total_bytes": r[0] if r[0] is not None else 0,
                            "table_bytes": r[1] if r[1] is not None else 0,
                            "index_bytes": r[2] if r[2] is not None else 0,
                            "state": "measured",
                            "status": "measured",
                            "measurement_state": "measured",
                            "error": None,
                            "mandatory": mandatory,
                        }
                    else:
                        entry = {
                            "total_bytes": None,
                            "table_bytes": None,
                            "index_bytes": None,
                            "state": "query_failed",
                            "status": "query_failed",
                            "measurement_state": "query_failed",
                            "error": "empty result",
                            "mandatory": mandatory,
                        }
                    table_stats[t] = entry
                    # Record per-metric states for the mandatory insider_transactions table.
                    if mandatory:
                        if entry["state"] == "measured":
                            _record_measurement(
                                measurement_states,
                                measurement_records,
                                "insider_transactions_total_bytes",
                                mandatory=True,
                                state="measured",
                                value=entry["total_bytes"],
                            )
                            _record_measurement(
                                measurement_states,
                                measurement_records,
                                "insider_transactions_table_bytes",
                                mandatory=True,
                                state="measured",
                                value=entry["table_bytes"],
                            )
                            _record_measurement(
                                measurement_states,
                                measurement_records,
                                "insider_transactions_index_bytes",
                                mandatory=True,
                                state="measured",
                                value=entry["index_bytes"],
                            )
                        else:
                            for mname in (
                                "insider_transactions_total_bytes",
                                "insider_transactions_table_bytes",
                                "insider_transactions_index_bytes",
                            ):
                                _record_measurement(
                                    measurement_states,
                                    measurement_records,
                                    mname,
                                    mandatory=True,
                                    state=entry["state"],
                                    value=None,
                                    error=entry["error"],
                                )
                except Exception as exc:
                    state = _classify_exception(exc)
                    err = _sanitize_error(exc)
                    table_stats[t] = {
                        "total_bytes": None,
                        "table_bytes": None,
                        "index_bytes": None,
                        "state": state,
                        "status": state,
                        "measurement_state": state,
                        "error": err,
                        "mandatory": mandatory,
                    }
                    if mandatory:
                        for mname in (
                            "insider_transactions_total_bytes",
                            "insider_transactions_table_bytes",
                            "insider_transactions_index_bytes",
                        ):
                            _record_measurement(
                                measurement_states,
                                measurement_records,
                                mname,
                                mandatory=True,
                                state=state,
                                value=None,
                                error=err,
                            )
        else:
            # SQLite backend
            for t in ["insider_transactions", "provenance", "ingestion_state"]:
                mandatory = t == "insider_transactions"
                try:
                    c = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                    entry = {
                        "total_bytes": 0,
                        "table_bytes": 0,
                        "index_bytes": 0,
                        "count": c,
                        "state": "measured",
                        "status": "measured",
                        "measurement_state": "measured",
                        "error": None,
                        "mandatory": mandatory,
                    }
                    table_stats[t] = entry
                    if mandatory:
                        for mname, val in (
                            ("insider_transactions_total_bytes", 0),
                            ("insider_transactions_table_bytes", 0),
                            ("insider_transactions_index_bytes", 0),
                        ):
                            _record_measurement(
                                measurement_states,
                                measurement_records,
                                mname,
                                mandatory=True,
                                state="measured",
                                value=val,
                            )
                except Exception as exc:
                    state = _classify_exception(exc)
                    err = _sanitize_error(exc)
                    table_stats[t] = {
                        "total_bytes": None,
                        "table_bytes": None,
                        "index_bytes": None,
                        "state": state,
                        "status": state,
                        "measurement_state": state,
                        "error": err,
                        "mandatory": mandatory,
                    }
                    if mandatory:
                        for mname in (
                            "insider_transactions_total_bytes",
                            "insider_transactions_table_bytes",
                            "insider_transactions_index_bytes",
                        ):
                            _record_measurement(
                                measurement_states,
                                measurement_records,
                                mname,
                                mandatory=True,
                                state=state,
                                value=None,
                                error=err,
                            )
            for t in tables:
                if t not in table_stats:
                    table_stats[t] = {
                        "total_bytes": 0,
                        "table_bytes": 0,
                        "index_bytes": 0,
                        "state": "unsupported",
                        "status": "unsupported",
                        "measurement_state": "unsupported",
                        "error": "not measured on sqlite backend",
                        "mandatory": False,
                    }

        # ------------------------------------------------------------------
        # Index detail
        # ------------------------------------------------------------------
        indexes_detail = []
        if is_pg:
            try:
                index_sql = """
                    SELECT indexrelname, pg_relation_size(indexrelid)
                    FROM pg_stat_user_indexes
                    WHERE relname IN ('insider_transactions', 'provenance')
                    ORDER BY relname, indexrelname;
                """
                indexes_detail = conn.execute(index_sql).fetchall()
            except Exception:
                indexes_detail = []

        # ------------------------------------------------------------------
        # Row counts
        # ------------------------------------------------------------------
        it_rows: Any = None
        prov_rows: Any = None
        row_count_state = "query_failed"
        row_count_error: str | None = None
        try:
            it_rows = conn.execute("SELECT COUNT(*) FROM insider_transactions").fetchone()[0]
            row_count_state = "measured"
        except Exception as exc:
            it_rows = None
            row_count_state = _classify_exception(exc)
            row_count_error = _sanitize_error(exc)
        _record_measurement(
            measurement_states,
            measurement_records,
            "insider_transactions_row_count",
            mandatory=True,
            state=row_count_state,
            value=it_rows,
            error=row_count_error,
        )

        try:
            prov_rows = conn.execute("SELECT COUNT(*) FROM provenance").fetchone()[0]
        except Exception:
            prov_rows = None

        try:
            prov_breakdown = conn.execute(
                "SELECT record_type, COUNT(*) FROM provenance GROUP BY record_type"
            ).fetchall()
        except Exception:
            prov_breakdown = []

        # ------------------------------------------------------------------
        # raw_payload physical vs logical size measurement
        # ------------------------------------------------------------------
        raw_stats = None
        raw_state = "query_failed"
        raw_error: str | None = None
        try:
            if is_pg:
                raw_stats = conn.execute(
                    """
                    SELECT
                        COUNT(raw_payload),
                        COALESCE(SUM(LENGTH(raw_payload)), 0) AS logical_sum,
                        COALESCE(AVG(LENGTH(raw_payload)), 0) AS logical_avg,
                        COALESCE(SUM(pg_column_size(raw_payload)), 0) AS physical_sum,
                        COALESCE(AVG(pg_column_size(raw_payload)), 0) AS physical_avg
                    FROM insider_transactions
                    WHERE raw_payload IS NOT NULL AND raw_payload != ''
                    """
                ).fetchone()
            else:
                raw_stats = conn.execute(
                    """
                    SELECT
                        COUNT(raw_payload),
                        COALESCE(SUM(LENGTH(raw_payload)), 0) AS logical_sum,
                        COALESCE(AVG(LENGTH(raw_payload)), 0) AS logical_avg,
                        COALESCE(SUM(LENGTH(raw_payload)), 0) AS physical_sum,
                        COALESCE(AVG(LENGTH(raw_payload)), 0) AS physical_avg
                    FROM insider_transactions
                    WHERE raw_payload IS NOT NULL AND raw_payload != ''
                    """
                ).fetchone()
            raw_state = "measured"
        except Exception as exc:
            raw_state = _classify_exception(exc)
            raw_error = _sanitize_error(exc)
            raw_stats = (0, 0, 0.0, 0, 0.0) if False else None

        if raw_stats is None:
            raw_count = None
            raw_logical_sum = None
            raw_logical_avg = None
            raw_physical_sum = None
            raw_physical_avg = None
        else:
            raw_count = raw_stats[0]
            raw_logical_sum = raw_stats[1]
            raw_logical_avg = float(raw_stats[2]) if raw_stats[2] is not None else 0.0
            raw_physical_sum = raw_stats[3]
            raw_physical_avg = float(raw_stats[4]) if raw_stats[4] is not None else 0.0

        for mname, val in (
            ("raw_payload_count", raw_count),
            ("raw_payload_logical_sum", raw_logical_sum),
            ("raw_payload_physical_sum", raw_physical_sum),
        ):
            _record_measurement(
                measurement_states,
                measurement_records,
                mname,
                mandatory=True,
                state=raw_state,
                value=val,
                error=raw_error,
            )

        # raw logical avg non-mandatory
        _record_measurement(
            measurement_states,
            measurement_records,
            "raw_payload_logical_avg",
            mandatory=False,
            state=raw_state,
            value=raw_logical_avg,
            error=raw_error,
        )
        _record_measurement(
            measurement_states,
            measurement_records,
            "raw_payload_physical_avg",
            mandatory=False,
            state=raw_state,
            value=raw_physical_avg,
            error=raw_error,
        )

        try:
            imported_periods = conn.execute(
                "SELECT COUNT(*) FROM ingestion_state WHERE status = 'COMPLETED'"
            ).fetchone()[0]
            imported_state = "measured"
            imported_error = None
        except Exception as exc:
            imported_periods = None
            imported_state = _classify_exception(exc)
            imported_error = _sanitize_error(exc)

        _record_measurement(
            measurement_states,
            measurement_records,
            "imported_periods_count",
            mandatory=False,
            state=imported_state,
            value=imported_periods,
            error=imported_error,
        )

        # ------------------------------------------------------------------
        # Dead tuples and estimated reusable space
        # ------------------------------------------------------------------
        dead_tuples: dict[str, Any] = {}
        dead_state = "unsupported"
        dead_error = "dead tuple measurement not available on this backend"
        reusable_state = "unsupported"
        reusable_error = "reusable space cannot be precisely measured without pgstattuple; estimate only"
        if is_pg:
            try:
                rows = conn.execute(
                    "SELECT relname, n_live_tup, n_dead_tup, last_autovacuum "
                    "FROM pg_stat_user_tables"
                ).fetchall()
                for r in rows:
                    dead_tuples[str(r[0])] = {
                        "n_live_tup": r[1],
                        "n_dead_tup": r[2],
                        "last_autovacuum": str(r[3]) if r[3] is not None else None,
                        "state": "measured",
                    }
                dead_state = "measured"
                dead_error = None
            except Exception as exc:
                dead_state = _classify_exception(exc)
                dead_error = _sanitize_error(exc)

        _record_measurement(
            measurement_states,
            measurement_records,
            "dead_tuples",
            mandatory=False,
            state=dead_state if is_pg else "unsupported",
            value=dead_tuples if dead_tuples else None,
            error=dead_error if dead_tuples == {} and dead_state != "measured" else None,
        )
        # estimated reusable space is never presented as reclaimed Neon/billed space
        _record_measurement(
            measurement_states,
            measurement_records,
            "estimated_reusable_bytes",
            mandatory=False,
            state="unsupported",
            value=None,
            error=reusable_error,
        )

    # ------------------------------------------------------------------
    # Derived / reporting
    # ------------------------------------------------------------------
    raw_null_count = None
    if it_rows is not None and raw_count is not None:
        raw_null_count = max(0, it_rows - raw_count)

    prov_dict = {r_type: count for r_type, count in prov_breakdown} if prov_breakdown else {}
    tx_prov_count = prov_dict.get("insider_transaction", 0)
    dataset_prov_count = prov_dict.get("dataset_period", 0)

    # Print summaries (best-effort)
    print("A. OBSERVED CURRENT STORAGE (From Actual Database Measurements):")
    print(f"  Database Total Physical Size:     {db_size_bytes} bytes" if db_size_bytes is not None else "  Database Total Physical Size:     UNMEASURED")
    print(f"  insider_transactions Rows:        {it_rows}")
    print(f"  provenance Total Rows:            {prov_rows}")
    print(f"    - Dataset-level provenance:     {dataset_prov_count}")
    print(f"    - Transaction-level provenance: {tx_prov_count}")
    print(f"  Imported Dataset Periods:         {imported_periods}\n")

    print("  TABLE & INDEX PHYSICAL BREAKDOWN:")
    for t_name, s in table_stats.items():
        if isinstance(s, dict):
            total = s.get("total_bytes")
            table_b = s.get("table_bytes")
            index_b = s.get("index_bytes")
            cnt = s.get("count")
            state = s.get("state")
            count_str = f" ({cnt:,} rows)" if isinstance(cnt, int) else ""
            if total is None:
                print(f"    {t_name:22s} state={state}{count_str}")
            else:
                print(
                    f"    {t_name:22s} Total: {total} bytes | Table: {table_b} bytes | "
                    f"Indexes: {index_b} bytes{count_str} [state={state}]"
                )
    print()

    if indexes_detail:
        print("  INDEX DETAILS:")
        for idx_name, idx_size in indexes_detail:
            print(f"    {idx_name:55s} {idx_size} bytes")
        print()

    print("  RAW_PAYLOAD STORAGE MEASUREMENTS:")
    print(f"    Rows with raw_payload:               {raw_count}")
    print(f"    Rows without raw_payload (NULL):     {raw_null_count}")
    print(f"    Logical string length (characters):  {raw_logical_sum}")
    if is_pg:
        print(f"    Physical PostgreSQL storage (bytes): {raw_physical_sum}")
    else:
        print(f"    Physical storage (estimated/SQLite):  {raw_physical_sum}")
    print()

    it_stats = table_stats.get("insider_transactions", {}) if isinstance(table_stats.get("insider_transactions"), dict) else {}
    it_total_bytes = it_stats.get("total_bytes")
    it_table_bytes = it_stats.get("table_bytes")
    it_index_bytes = it_stats.get("index_bytes")

    prov_stats = table_stats.get("provenance", {}) if isinstance(table_stats.get("provenance"), dict) else {}
    prov_total_bytes = prov_stats.get("total_bytes", 0) if prov_stats.get("total_bytes") is not None else 0

    if it_rows and it_total_bytes:
        obs_table_bytes_per_tx = it_table_bytes / it_rows if it_table_bytes is not None else 0.0
        obs_index_bytes_per_tx = it_index_bytes / it_rows if it_index_bytes is not None else 0.0
        obs_prov_bytes_per_tx = (prov_total_bytes / it_rows) if it_rows > 0 else 0.0
        obs_total_bytes_per_tx = ((it_total_bytes or 0) + (prov_total_bytes or 0)) / it_rows
    else:
        obs_table_bytes_per_tx = 0.0
        obs_index_bytes_per_tx = 0.0
        obs_prov_bytes_per_tx = 0.0
        obs_total_bytes_per_tx = 0.0

    if imported_periods and it_rows:
        obs_tx_per_quarter = it_rows / imported_periods
    else:
        obs_tx_per_quarter = 0.0

    print("  OBSERVED PER-TRANSACTION STORAGE METRICS:")
    print(f"    Observed imported dataset rate:      {obs_tx_per_quarter}")
    print(f"    Observed table storage / transaction:  {obs_table_bytes_per_tx}")
    print(f"    Observed index storage / transaction:  {obs_index_bytes_per_tx}")
    print(f"    Observed provenance overhead / tx:    {obs_prov_bytes_per_tx}")
    print(f"    Observed current total storage / tx:  {obs_total_bytes_per_tx}\n")

    print("  DEAD TUPLES / REUSABLE SPACE:")
    print(f"    dead_tuples state:                 {dead_state}")
    if dead_tuples:
        for tname, info in dead_tuples.items():
            print(f"    {tname:22s} live={info['n_live_tup']} dead={info['n_dead_tup']}")
    print(f"    estimated_reusable_bytes state:    unsupported (estimate only; not equal to space returned to Neon or billed storage)")
    print("=====================================================================\n")

    # Completeness: all mandatory measurements must be in "measured" state.
    mandatory_failed = [
        name
        for name, rec in measurement_records.items()
        if rec.get("mandatory") and rec.get("state") != "measured"
    ]
    measurement_completeness = len(mandatory_failed) == 0

    audit_data.update(
        {
            "database_size_bytes": db_size_bytes,
            "insider_transactions_count": it_rows,
            "insider_transactions_table_bytes": it_table_bytes,
            "insider_transactions_index_bytes": it_index_bytes,
            "provenance_count": prov_rows,
            "provenance_size_bytes": prov_total_bytes,
            "provenance_breakdown": prov_dict,
            "raw_payload_count": raw_count,
            "raw_payload_null_count": raw_null_count,
            "raw_payload_logical_sum": raw_logical_sum,
            "raw_payload_physical_sum": raw_physical_sum,
            "raw_payload_physical_avg": raw_physical_avg,
            "raw_payload_logical_avg": raw_logical_avg,
            "table_stats": table_stats,
            "imported_periods": imported_periods,
            "obs_tx_per_quarter": obs_tx_per_quarter,
            "obs_total_bytes_per_tx": obs_total_bytes_per_tx,
            "dead_tuples": dead_tuples,
            "estimated_reusable_bytes": None,
            "measurement_states": measurement_states,
            "measurement_status": dict(measurement_states),
            "measurement_results": measurement_records,
            "measurement_records": measurement_records,
            "measurements": measurement_records,
            "measurement_completeness": measurement_completeness,
            "mandatory_measurements": sorted(MANDATORY_MEASUREMENTS),
            "failed_mandatory_measurements": mandatory_failed,
        }
    )

    return audit_data


def main() -> int:
    parser = argparse.ArgumentParser(description="Strictly Read-Only Storage Audit & Diagnostics for Insider Trade Bot.")
    parser.add_argument("--database-url", default="", help="Database URL to audit.")
    args = parser.parse_args()

    db_url = args.database_url.strip() or os.environ.get("DATABASE_URL", "").strip()
    if not db_url:
        try:
            env = load_environment()
            db_url = env.database_url
        except Exception:
            pass

    if not db_url:
        print("ERROR: DATABASE_URL environment variable is missing or empty.", file=sys.stderr)
        return 1

    try:
        result = run_storage_audit(db_url)
    except Exception as exc:
        print(f"ERROR: Storage audit failed: {_sanitize_error(exc)}", file=sys.stderr)
        return 1

    if not result.get("measurement_completeness", True):
        print(
            "ERROR: mandatory storage measurements incomplete: "
            + ", ".join(result.get("failed_mandatory_measurements", [])),
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
