"""
Lean Storage Validation Script for Insider Trade Bot 2.0.

Validates that ingestion under lean storage mode (SEC_STORE_RAW_PAYLOAD=false):
- Persists normalized transactions without storing raw_payload (raw_payload is strictly NULL).
- Populates record_hash for all transactions.
- Prevents duplicate transaction identities (source, accession_number, record_hash).
- Tracks dataset-level provenance while creating ZERO transaction-level provenance records.
- Records valid ingestion_state.
- Maintains database idempotency on re-processing without increasing transaction counts.
- Runs read-only storage audit and outputs a GitHub Actions step summary.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Tuple

# Add repository root to sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config.environment import load_environment
from database.connection import connect as _imported_connect
from database.connection import is_postgresql_url
from scripts.storage_audit import run_storage_audit

# Preserve the originally imported connector so monkeypatches can be detected.
_ORIGINAL_CONNECT = _imported_connect
connect = _imported_connect


def _resolve_connect():
    current = globals().get("connect")
    if callable(current) and current is not _ORIGINAL_CONNECT:
        return current
    try:
        from database.connection import connect as fresh
        return fresh
    except Exception:
        return current if callable(current) else None



class IsolationError(Exception):
    """Raised when the validation environment is not isolated from production."""


def validate_isolated_environment(env: Mapping[str, str]) -> Dict[str, str]:
    """
    Fail closed unless dedicated test resources are configured.

    This workflow must never initialize, ingest into or reprocess production
    resources. The dedicated test database and the isolated archive bucket are
    required, and they must differ from the production configuration.
    """
    test_database_url = str(env.get("LEAN_TEST_DATABASE_URL", "") or "").strip()
    if not test_database_url:
        raise IsolationError(
            "LEAN_TEST_DATABASE_URL is required. The validation workflow must use a "
            "dedicated test database, never the production DATABASE_URL."
        )

    for production_key in ("DATABASE_URL", "PRODUCTION_DATABASE_URL"):
        production_url = str(env.get(production_key, "") or "").strip()
        if production_url and production_url == test_database_url:
            raise IsolationError(
                f"The production database in {production_key} must not be used as the "
                "validation database. Configure a dedicated LEAN_TEST_DATABASE_URL."
            )

    test_bucket = str(env.get("LEAN_TEST_R2_BUCKET", "") or "").strip()
    if not test_bucket:
        raise IsolationError(
            "LEAN_TEST_R2_BUCKET is required. The validation workflow must use an "
            "isolated archive bucket, never the production archive bucket."
        )

    for production_key in ("SEC_ARCHIVE_BUCKET", "PRODUCTION_R2_BUCKET"):
        production_bucket = str(env.get(production_key, "") or "").strip()
        if production_bucket and production_bucket == test_bucket:
            raise IsolationError(
                f"The production archive bucket in {production_key} must not be used "
                "for validation. Configure a dedicated LEAN_TEST_R2_BUCKET."
            )

    raw_setting = str(env.get("SEC_STORE_RAW_PAYLOAD", "") or "").strip().lower()
    if raw_setting != "false":
        raise IsolationError(
            "SEC_STORE_RAW_PAYLOAD must be 'false' for lean storage validation. "
            f"Got: {raw_setting!r}"
        )

    return {"database_url": test_database_url, "bucket": test_bucket}


def _row_count(row: Any) -> int:
    """Extract a scalar count from a database row.

    Fail closed on an inconclusive value instead of treating it as zero rows.
    """
    if row is None:
        raise IsolationError("Inconclusive row count: query returned no row.")
    if isinstance(row, dict):
        values = list(row.values())
        if not values:
            raise IsolationError("Inconclusive row count: row has no values.")
        value = values[0]
    else:
        try:
            value = row[0]
        except (IndexError, TypeError):
            value = row
    if isinstance(value, bool) or value is None:
        raise IsolationError("Inconclusive row count: value is not a count.")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise IsolationError(f"Inconclusive row count: {exc}") from exc


_APPLICATION_TABLES = (
    "insider_transactions",
    "ingestion_state",
    "provenance",
    "market_prices",
    "corporate_actions",
    "research_events",
    "signals",
    "trade_runs",
)


def _application_tables(conn: Any, database_url: str) -> list:
    """Discover the tables that actually exist in the database.

    Schema introspection must succeed; any failure propagates so the isolation
    check fails closed. A genuinely absent table is handled by the caller, not
    by falling back to a guessed list.
    """
    if is_postgresql_url(database_url):
        cursor = conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
        )
    else:
        cursor = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
    rows = cursor.fetchall()
    if rows is None:
        raise IsolationError("Schema introspection returned no result.")

    tables: list = []
    for row in rows:
        if isinstance(row, dict):
            values = list(row.values())
            name = values[0] if values else None
        else:
            try:
                name = row[0]
            except (IndexError, TypeError):
                name = row
        if name is None:
            raise IsolationError("Schema introspection returned an unnamed table.")
        tables.append(str(name))
    return tables


def check_database_is_empty(database_url: str) -> None:
    """Fail closed when the dedicated test database already holds rows in any relevant application table.

    A connection failure, an unavailable database, a failed schema inspection or an
    inconclusive row count never passes this check. A table is tolerated as absent
    only after a successful connection and a successful schema inspection that shows
    it is not present.
    """
    from pathlib import Path

    from database.connection import is_postgresql_url, is_sqlite_url

    # Never let a SQLite connection silently create a database file.
    if is_sqlite_url(database_url):
        db_path = Path(database_url[len("sqlite:///"):])
        if not db_path.exists() or not db_path.is_file():
            raise IsolationError(
                f"The dedicated test database does not exist: {db_path}"
            )

    _connect = _resolve_connect()
    if _connect is None:
        raise IsolationError("Database connection is unavailable.")
    try:
        with _connect(database_url) as conn:
            present_tables = set(_application_tables(conn, database_url))
            relevant_tables = present_tables | set(_APPLICATION_TABLES)
            for table in sorted(relevant_tables):
                if table not in present_tables:
                    # Genuinely absent after successful introspection: tolerate.
                    continue
                try:
                    row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
                except Exception as exc:
                    raise IsolationError(
                        f"Row-count query failed for table '{table}': {exc}"
                    ) from exc
                count = _row_count(row)
                if count != 0:
                    raise IsolationError(
                        f"The dedicated test database is not clean: {table} already "
                        f"contains {count} row(s). Use a fresh isolated test database."
                    )
    except IsolationError:
        raise
    except Exception as exc:
        raise IsolationError(f"Database isolation check failed: {exc}") from exc


def get_db_url() -> str:
    """Load DATABASE_URL from environment."""
    db_url = os.environ.get("DATABASE_URL", "").strip()
    if not db_url:
        try:
            env = load_environment()
            db_url = env.database_url
        except Exception:
            pass
    if not db_url:
        print("ERROR: DATABASE_URL environment variable is missing or empty.", file=sys.stderr)
        sys.exit(1)
    return db_url


def query_one(conn: Any, db_url: str, sql: str, params: tuple = ()) -> Any:
    """Execute query and fetch single row normalized to dict."""
    cursor = conn.execute(sql, params)
    row = cursor.fetchone()
    if row is None:
        return None
    if isinstance(row, dict):
        return row
    if getattr(cursor, "description", None):
        cols = [desc[0] for desc in cursor.description]
        if hasattr(row, "keys"):
            return {c: row[c] for c in cols}
        if isinstance(row, (tuple, list)):
            return dict(zip(cols, row))
    return row


def query_all(conn: Any, db_url: str, sql: str, params: tuple = ()) -> list:
    """Execute query and fetch all rows normalized to dict."""
    cursor = conn.execute(sql, params)
    rows = cursor.fetchall()
    if not rows:
        return []
    if getattr(cursor, "description", None):
        cols = [desc[0] for desc in cursor.description]
        normalized = []
        for r in rows:
            if isinstance(r, dict):
                normalized.append(r)
            elif hasattr(r, "keys"):
                normalized.append({c: r[c] for c in cols})
            elif isinstance(r, (tuple, list)):
                normalized.append(dict(zip(cols, r)))
            else:
                normalized.append(r)
        return normalized
    return rows


def get_field(row: Any, key: str) -> Any:
    """Safely retrieve a field value from dict or row."""
    if row is None:
        return None
    if isinstance(row, dict):
        return row.get(key)
    if hasattr(row, "keys"):
        try:
            return row[key]
        except (IndexError, KeyError, TypeError):
            pass
    return None


def format_bytes(num_bytes: int | float) -> str:
    """Format bytes as readable MB and exact byte count."""
    mb = num_bytes / (1024 * 1024)
    return f"{mb:.2f} MB ({int(num_bytes):,} bytes)"


def check_lean_env_var() -> None:
    """Strictly enforce that SEC_STORE_RAW_PAYLOAD is set to 'false'."""
    raw_setting = os.environ.get("SEC_STORE_RAW_PAYLOAD", "").strip().lower()
    if raw_setting != "false":
        print(
            f"ERROR: SEC_STORE_RAW_PAYLOAD must be explicitly set to 'false' in workflow environment. Got: {raw_setting!r}",
            file=sys.stderr,
        )
        sys.exit(1)


def verify_lean_archive(period: str, archive_backend: Any = None) -> str:
    """
    Independently verify the archive for the period. Read-only.

    Neon ingestion state is not evidence that the R2 archive exists. Verification
    requires the ZIP and manifest, matching SHA-256, matching size, the correct
    period, a valid ZIP structure and valid entry CRCs. Any failure exits non-zero.
    """
    from scripts.verify_ingestion import (
        ArchiveVerificationError,
        build_archive_backend,
        verify_archive_period,
    )

    if archive_backend is None:
        if not os.environ.get("SEC_ARCHIVE_BACKEND", "").strip():
            print(
                "ERROR: SEC_ARCHIVE_BACKEND is not configured. Lean storage "
                "verification requires an independent R2 archive check.",
                file=sys.stderr,
            )
            sys.exit(1)
        archive_backend = build_archive_backend()

    try:
        meta = verify_archive_period(period, archive_backend)
    except ArchiveVerificationError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)

    sha256 = str(getattr(meta, "sha256", ""))
    print(
        f"Lean archive verification PASSED for {period} "
        f"(sha256 {sha256}, size {getattr(meta, 'file_size_bytes', 0)} bytes)."
    )
    return sha256


def verify_lean_run1(
    period: str, state_file: str, archive_backend: Any = None
) -> Dict[str, Any]:
    """Perform post-ingestion verification after Run 1 in lean storage mode."""
    check_lean_env_var()
    db_url = get_db_url()
    print(f"Executing Run 1 Lean Storage Verification for period {period}...")

    # Verify the archive first: a COMPLETED Neon row must never yield a PASS when
    # the R2 archive is missing or invalid.
    archive_sha256 = verify_lean_archive(period, archive_backend)

    with connect(db_url) as conn:
        # A. Transactions
        row = query_one(conn, db_url, "SELECT COUNT(*) AS c FROM insider_transactions")
        total_tx_count = int(get_field(row, "c") or 0)

        if total_tx_count == 0:
            print("ERROR: insider_transactions table is empty (0 transactions).", file=sys.stderr)
            sys.exit(1)

        # Record hash checks
        row = query_one(
            conn,
            db_url,
            "SELECT COUNT(*) AS c FROM insider_transactions WHERE record_hash IS NULL OR record_hash = ''",
        )
        missing_record_hash_count = int(get_field(row, "c") or 0)

        row = query_one(
            conn,
            db_url,
            "SELECT COUNT(*) AS c FROM insider_transactions WHERE record_hash IS NOT NULL AND record_hash != ''",
        )
        populated_record_hash_count = int(get_field(row, "c") or 0)

        if missing_record_hash_count > 0:
            print(f"ERROR: {missing_record_hash_count} transactions have missing or empty record_hash.", file=sys.stderr)
            sys.exit(1)

        # Check required normalized fields are populated
        row = query_one(
            conn,
            db_url,
            """
            SELECT COUNT(*) AS c FROM insider_transactions
            WHERE accession_number IS NULL OR accession_number = ''
               OR issuer_cik IS NULL OR issuer_cik = ''
               OR source IS NULL OR source = ''
               OR created_at IS NULL OR created_at = ''
            """,
        )
        unpopulated_normalized_count = int(get_field(row, "c") or 0)
        if unpopulated_normalized_count > 0:
            print(f"ERROR: {unpopulated_normalized_count} transactions have unpopulated required normalized fields.", file=sys.stderr)
            sys.exit(1)

        # B. Raw Payload
        row = query_one(
            conn,
            db_url,
            "SELECT COUNT(*) AS c FROM insider_transactions WHERE raw_payload IS NULL OR raw_payload = ''",
        )
        raw_null_count = int(get_field(row, "c") or 0)

        row = query_one(
            conn,
            db_url,
            "SELECT COUNT(*) AS c FROM insider_transactions WHERE raw_payload IS NOT NULL AND raw_payload != ''",
        )
        raw_non_null_count = int(get_field(row, "c") or 0)

        if raw_non_null_count > 0:
            print(
                f"ERROR: Lean storage violation! Found {raw_non_null_count} transaction(s) with raw_payload populated.",
                file=sys.stderr,
            )
            sys.exit(1)

        if raw_null_count != total_tx_count:
            print(
                f"ERROR: Mismatch in raw_payload NULL count ({raw_null_count}) vs total transaction count ({total_tx_count}).",
                file=sys.stderr,
            )
            sys.exit(1)

        # C. Uniqueness
        dup_query = """
            SELECT source, accession_number, record_hash, COUNT(*) AS c
            FROM insider_transactions
            GROUP BY source, accession_number, record_hash
            HAVING COUNT(*) > 1
        """
        duplicates = query_all(conn, db_url, dup_query)
        duplicate_identities_count = len(duplicates)

        if duplicate_identities_count > 0:
            print(f"ERROR: Found {duplicate_identities_count} duplicate transaction identity groups.", file=sys.stderr)
            sys.exit(1)

        # D. Provenance
        prov_ds_sql = (
            "SELECT COUNT(*) AS c FROM provenance WHERE record_type = %s AND record_id = %s AND source = %s"
            if is_postgresql_url(db_url)
            else "SELECT COUNT(*) AS c FROM provenance WHERE record_type = ? AND record_id = ? AND source = ?"
        )
        row = query_one(conn, db_url, prov_ds_sql, ("dataset_period", period, "SEC"))
        ds_prov_count = int(get_field(row, "c") or 0)

        if ds_prov_count == 0:
            print(f"ERROR: Missing dataset-period provenance record for {period}.", file=sys.stderr)
            sys.exit(1)

        prov_tx_sql = "SELECT COUNT(*) AS c FROM provenance WHERE record_type = 'insider_transaction'"
        row = query_one(conn, db_url, prov_tx_sql)
        tx_prov_count = int(get_field(row, "c") or 0)

        if tx_prov_count > 0:
            print(
                f"ERROR: Ingestion created {tx_prov_count} transaction-level provenance rows! "
                "Expected ZERO transaction-level provenance in lean storage mode.",
                file=sys.stderr,
            )
            sys.exit(1)

        # E. Ingestion State
        ingest_sql = (
            "SELECT period, status, records_parsed, records_inserted, duplicates_count, invalid_count, failures_count "
            "FROM ingestion_state WHERE period = %s"
            if is_postgresql_url(db_url)
            else "SELECT period, status, records_parsed, records_inserted, duplicates_count, invalid_count, failures_count "
            "FROM ingestion_state WHERE period = ?"
        )
        ingest_row = query_one(conn, db_url, ingest_sql, (period,))

        if not ingest_row:
            print(f"ERROR: Missing ingestion_state record for period {period}.", file=sys.stderr)
            sys.exit(1)

        status = str(get_field(ingest_row, "status") or "").upper()
        records_parsed = int(get_field(ingest_row, "records_parsed") or 0)
        records_inserted = int(get_field(ingest_row, "records_inserted") or 0)
        failures_count = int(get_field(ingest_row, "failures_count") or 0)

        if status != "COMPLETED":
            print(f"ERROR: ingestion_state status is '{status}', expected 'COMPLETED'.", file=sys.stderr)
            sys.exit(1)

        if records_parsed <= 0:
            print(f"ERROR: ingestion_state records_parsed is {records_parsed}, expected > 0.", file=sys.stderr)
            sys.exit(1)

        if records_inserted <= 0:
            print(f"ERROR: ingestion_state records_inserted is {records_inserted}, expected > 0.", file=sys.stderr)
            sys.exit(1)

        if failures_count != 0:
            print(f"ERROR: ingestion_state failures_count is {failures_count}, expected 0.", file=sys.stderr)
            sys.exit(1)

    run1_data = {
        "period": period,
        "total_tx_count": total_tx_count,
        "populated_record_hash_count": populated_record_hash_count,
        "missing_record_hash_count": missing_record_hash_count,
        "raw_null_count": raw_null_count,
        "raw_non_null_count": raw_non_null_count,
        "ds_prov_count": ds_prov_count,
        "tx_prov_count": tx_prov_count,
        "status": status,
        "records_parsed": records_parsed,
        "records_inserted": records_inserted,
        "failures_count": failures_count,
        "archive_sha256": archive_sha256,
        "archive_verification": "PASS",
    }

    with open(state_file, "w", encoding="utf-8") as f:
        json.dump(run1_data, f, indent=2)

    print(f"Run 1 Lean Storage Verification PASSED for {period}. Stats saved to {state_file}.")
    return run1_data


def verify_lean_run2_and_summary(
    period: str, state_file: str, archive_backend: Any = None
) -> None:
    """Perform Run 2 idempotency verification, run storage audit, and write GitHub Actions summary."""
    check_lean_env_var()
    db_url = get_db_url()
    print(f"Executing Run 2 Lean Storage & Idempotency Verification for period {period}...")

    if not os.path.exists(state_file):
        print(f"ERROR: State file {state_file} from Run 1 not found.", file=sys.stderr)
        sys.exit(1)

    with open(state_file, "r", encoding="utf-8") as f:
        run1 = json.load(f)

    # Re-run full check on current database state, including archive verification
    run2_check = verify_lean_run1(
        period, state_file + ".run2.tmp", archive_backend=archive_backend
    )

    first_count = run1["total_tx_count"]
    second_count = run2_check["total_tx_count"]
    count_diff = second_count - first_count

    if count_diff != 0:
        print(
            f"ERROR: Idempotency failure! First run count = {first_count}, Second run count = {second_count}, difference = {count_diff}.",
            file=sys.stderr,
        )
        sys.exit(1)

    # Run Storage Audit
    print("Executing Read-Only Storage Audit...")
    audit_data = run_storage_audit(db_url)

    db_size_bytes = audit_data.get("database_size_bytes", 0)
    it_table_bytes = audit_data.get("insider_transactions_table_bytes", 0)
    it_index_bytes = audit_data.get("insider_transactions_index_bytes", 0)
    prov_size_bytes = audit_data.get("provenance_size_bytes", 0)

    table_stats = audit_data.get("table_stats", {})
    prov_stats = table_stats.get("provenance", {})
    prov_table_bytes = prov_stats.get("table_bytes", prov_size_bytes)
    prov_index_bytes = prov_stats.get("index_bytes", 0)

    obs_bytes_per_tx = audit_data.get("obs_total_bytes_per_tx", 0.0)

    tx_count = run2_check["total_tx_count"]
    raw_null_count = run2_check["raw_null_count"]
    raw_non_null_count = run2_check["raw_non_null_count"]
    populated_hash_count = run2_check["populated_record_hash_count"]
    missing_hash_count = run2_check["missing_record_hash_count"]
    ds_prov_count = run2_check["ds_prov_count"]
    tx_prov_count = run2_check["tx_prov_count"]
    ingest_status = run2_check["status"].lower()
    parsed_count = run2_check["records_parsed"]
    inserted_count = run2_check["records_inserted"]
    failures_count = run2_check["failures_count"]

    summary_content = f"""LEAN STORAGE VALIDATION
=======================

Database:
fresh Neon database

SEC period:
{period}

SEC_STORE_RAW_PAYLOAD:
false

Transactions:
{tx_count:,}

Raw payload:
NULL rows: {raw_null_count:,}
Non-NULL rows: {raw_non_null_count:,}

Record hash:
populated: {populated_hash_count:,}
missing: {missing_hash_count:,}

Provenance:
dataset-period rows: {ds_prov_count:,}
transaction-level rows created by this run: {tx_prov_count:,}

Ingestion:
status: {ingest_status}
records parsed: {parsed_count:,}
records inserted: {inserted_count:,}
failures: {failures_count:,}

Storage:
database size: {format_bytes(db_size_bytes)}
transactions table: {format_bytes(it_table_bytes)}
transaction indexes: {format_bytes(it_index_bytes)}
provenance: {format_bytes(prov_table_bytes)}
provenance indexes: {format_bytes(prov_index_bytes)}
bytes/transaction: {obs_bytes_per_tx:.1f} bytes/tx

Archive:
verification: PASS
sha256: {run2_check["archive_sha256"]}

Idempotency:
first count: {first_count:,}
second count: {second_count:,}
difference: {count_diff:,}

FINAL RESULT:
PASS
"""

    print("\n" + summary_content)

    github_summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if github_summary_path:
        try:
            with open(github_summary_path, "a", encoding="utf-8") as f:
                f.write("```\n" + summary_content + "```\n")
            print(f"Successfully wrote summary to $GITHUB_STEP_SUMMARY ({github_summary_path}).")
        except Exception as exc:
            print(f"WARNING: Failed to write to GITHUB_STEP_SUMMARY: {exc}", file=sys.stderr)

    # Clean up temp run2 state file
    tmp_run2 = state_file + ".run2.tmp"
    if os.path.exists(tmp_run2):
        os.remove(tmp_run2)

    print("Lean storage validation completed successfully with FINAL RESULT: PASS.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Lean Storage Validation for SEC Historical Ingestion.")
    parser.add_argument("--run", type=int, choices=[1, 2], help="Run number to verify (1 or 2)")
    parser.add_argument("--period", default="2006-Q1", help="Target SEC dataset period (default: 2006-Q1)")
    parser.add_argument("--state-file", default="/tmp/lean_storage_run1.json", help="Path to JSON state file")
    parser.add_argument(
        "--check-isolation",
        action="store_true",
        help=(
            "Only check that dedicated test resources are configured and empty. "
            "Run this before any database initialization or ingestion."
        ),
    )

    args = parser.parse_args()

    if args.check_isolation:
        try:
            config = validate_isolated_environment(os.environ)
            check_database_is_empty(config["database_url"])
        except Exception as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1
        print(
            "Isolated validation environment verified: dedicated test database "
            f"and isolated archive bucket '{config['bucket']}'."
        )
        return 0

    if args.run is None:
        parser.error("--run is required unless --check-isolation is used")

    if args.period != "2006-Q1":
        print(f"WARNING: Lean storage validation is configured for 2006-Q1. Running period: {args.period}")

    if args.run == 1:
        verify_lean_run1(args.period, args.state_file)
        return 0
    elif args.run == 2:
        verify_lean_run2_and_summary(args.period, args.state_file)
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
