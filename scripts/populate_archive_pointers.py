"""Guarded archive-pointer population for SEC dataset-period provenance.

This tool builds on the read-only reconciliation report in
``scripts/reconcile_archive_pointers.py``.

Safety contract:

- Dry-run is the default. No row is changed unless ``--execute`` and the exact
  confirmation token are supplied together with a write-capable DATABASE_URL.
- Candidate selection is deterministic: a period is eligible only when the
  reconciliation status is ``verified`` and ``can_populate`` is true.
- Only an incomplete pointer row is updated. The UPDATE statement itself
  requires all four pointer columns to be NULL, so a valid existing pointer can
  never be overwritten, even if state changes after candidate selection.
- Every period update runs inside the transaction of the run. On any failure
  the whole transaction is rolled back.
- Re-running the tool is idempotent: already populated rows are no longer
  candidates and the guarded UPDATE matches zero rows.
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
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.reconcile_archive_pointers import (  # noqa: E402
    DEFAULT_EXPECTED_PERIOD_COUNT,
    DEFAULT_EXPECTED_PERIOD_END,
    DEFAULT_EXPECTED_PERIOD_START,
    OVERALL_PASS,
    POINTER_FIELDS,
    DatabaseWriteBlockedError,
    ReadOnlyDatabase,
    _sanitize_error,
    build_report_from_rows,
    load_provenance_rows,
    run_self_check,
    validate_expected_period_range,
)

CONFIRMATION_TOKEN = "POPULATE_ARCHIVE_POINTERS"

_STATUS_VERIFIED = "verified"

# Only one statement shape may ever be sent to the write connection.
# It updates one incomplete dataset_period row and never touches any other
# column or table. The NULL guards make overwrite impossible.
UPDATE_POINTER_SQL_POSTGRES = (
    "UPDATE provenance "
    "SET archive_object_key = %s, manifest_object_key = %s, "
    "file_size_bytes = %s, archive_format = %s "
    "WHERE record_type = 'dataset_period' AND source = 'SEC' "
    "AND record_id = %s "
    "AND archive_object_key IS NULL "
    "AND manifest_object_key IS NULL "
    "AND file_size_bytes IS NULL "
    "AND archive_format IS NULL"
)
UPDATE_POINTER_SQL_SQLITE = UPDATE_POINTER_SQL_POSTGRES.replace("%s", "?")

_ALLOWED_EXECUTE_STATEMENTS = frozenset(
    {UPDATE_POINTER_SQL_POSTGRES, UPDATE_POINTER_SQL_SQLITE}
)


class PointerPopulationBlockedError(RuntimeError):
    """Raised when population is requested but the safety contract fails."""


class GuardedWriteConnection:
    """Allow only the exact guarded pointer UPDATE on a write connection."""

    def __init__(self, connection: Any, dialect: str) -> None:
        if dialect not in {"postgresql", "sqlite"}:
            raise PointerPopulationBlockedError(
                f"Unsupported database dialect '{dialect}'."
            )
        self._connection = connection
        self.dialect = dialect

    def execute(self, sql: str, params: Any = ()) -> Any:
        normalized = re.sub(r"\s+", " ", str(sql or "")).strip()
        if normalized not in _ALLOWED_EXECUTE_STATEMENTS:
            raise DatabaseWriteBlockedError(
                "Only the single guarded pointer UPDATE statement is allowed."
            )
        return self._connection.execute(normalized, params)

    def commit(self) -> None:
        if not callable(getattr(self._connection, "commit", None)):
            raise PointerPopulationBlockedError(
                "The write connection cannot commit a transaction."
            )
        self._connection.commit()

    def rollback(self) -> None:
        rollback = getattr(self._connection, "rollback", None)
        if callable(rollback):
            rollback()


def select_population_candidates(
    report: dict[str, Any],
    *,
    only_periods: list[str] | None = None,
) -> dict[str, Any]:
    """Deterministically select eligible periods from a reconciliation report.

    The report must prove complete expected-period coverage. Any coverage
    problem or any mismatch blocks the entire run.
    """
    blocking: list[str] = []

    if report.get("overall_status") != OVERALL_PASS:
        blocking.append(
            f"reconciliation overall_status is {report.get('overall_status')}"
        )

    accounting = report.get("accounting") or {}
    if not accounting.get("all_accounted_for"):
        blocking.append("expected-period accounting is not complete")
    for key in (
        "missing_periods",
        "unexpected_periods",
        "invalid_period_ids",
        "duplicate_normalized_period_ids",
    ):
        if accounting.get(key):
            blocking.append(f"{key}: {accounting.get(key)}")

    totals = report.get("totals") or {}
    for key in (
        "mismatched_records",
        "missing_records",
        "unable_to_verify_records",
        "ineligible_neon_validation_status_count",
        "duplicate_record_id_count",
        "unexpected_provenance_row_count",
        "missing_checksum_count",
        "existing_complete_failed",
    ):
        if totals.get(key):
            blocking.append(f"totals.{key} is {totals.get(key)}")

    periods = list(report.get("periods") or [])
    expected_records = int(report.get("expected_period_count") or 0)
    if expected_records and len(periods) != expected_records:
        blocking.append(
            f"report contains {len(periods)} period entries, expected {expected_records}"
        )

    requested = set(only_periods) if only_periods else None

    candidates: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for item in periods:
        period = str(item.get("period") or "")
        if requested is not None and period not in requested:
            skipped.append({"period": period, "reason": "not_requested"})
            continue
        if item.get("status") == _STATUS_VERIFIED and item.get("can_populate") is True:
            # Every pointer value must be present and valid before selection.
            zip_key = str(item.get("archive_object_key") or "").strip()
            manifest_key = str(item.get("manifest_object_key") or "").strip()
            size = item.get("file_size_bytes")
            archive_format = str(item.get("archive_format") or "").strip()
            if (
                not zip_key
                or not manifest_key
                or isinstance(size, bool)
                or not isinstance(size, int)
                or size <= 0
                or archive_format != "zip"
                or item.get("pointer_complete") is True
            ):
                skipped.append({"period": period, "reason": "invalid_candidate"})
                continue
            candidates.append(
                {
                    "period": period,
                    "archive_object_key": zip_key,
                    "manifest_object_key": manifest_key,
                    "file_size_bytes": size,
                    "archive_format": archive_format,
                    # Verified evidence captured at candidate construction time.
                    "sha256": str(item.get("actual_zip_sha256") or item.get("manifest_sha256") or item.get("provenance_checksum") or "").strip().lower(),
                    "manifest_period": str(item.get("manifest_period") or "").strip().upper(),
                    "manifest_source": str(item.get("manifest_source") or "").strip().upper(),
                    "manifest_validation_status": str(item.get("validation_status") or "").strip().lower(),
                    "neon_validation_status": str(item.get("neon_validation_status") or item.get("neon_validation_status_normalized") or "").strip().lower(),
                    "neon_checksum": str(item.get("provenance_checksum") or "").strip().lower(),
                }
            )
        else:
            skipped.append(
                {
                    "period": period,
                    "reason": str(item.get("status") or "unknown"),
                }
            )

    if requested is not None:
        missing_requested = sorted(requested - {c["period"] for c in candidates} - {s["period"] for s in skipped})
        if missing_requested:
            blocking.append(
                f"requested periods not present in report: {missing_requested}"
            )

    candidates.sort(key=lambda c: c["period"])
    return {
        "ready": not blocking,
        "blocking_reasons": blocking,
        "candidates": candidates,
        "skipped": skipped,
    }


def _revalidate_candidate(
    raw: Any,
    candidate: dict[str, Any],
    archive_backend: Any,
    is_pg: bool,
) -> None:
    """Re-read and verify R2 + Neon evidence immediately before UPDATE.

    Fails closed on any mismatch or eligibility change. Uses row-level locking
    on PostgreSQL (SELECT ... FOR UPDATE).
    """
    period = str(candidate["period"])

    # --- R2 revalidation ---
    try:
        meta = archive_backend.metadata(period)
    except Exception as exc:
        raise PointerPopulationBlockedError(
            f"R2 manifest re-read failed for {period}: {exc}"
        ) from exc
    try:
        zip_bytes = archive_backend.get(period)
    except Exception as exc:
        raise PointerPopulationBlockedError(
            f"R2 object re-read failed for {period}: {exc}"
        ) from exc

    manifest_period = str(getattr(meta, "period", "") or "").strip().upper()
    manifest_source = str(getattr(meta, "source", "") or "").strip().upper()
    manifest_status = str(getattr(meta, "validation_status", "") or "").strip().lower()
    manifest_sha = str(getattr(meta, "sha256", "") or "").strip().lower()
    declared_size = getattr(meta, "file_size_bytes", None)

    if manifest_period != period:
        raise PointerPopulationBlockedError(
            f"R2 manifest period changed for {period}: {manifest_period!r}."
        )
    if manifest_source != "SEC":
        raise PointerPopulationBlockedError(
            f"R2 manifest source changed for {period}: {manifest_source!r}."
        )
    if manifest_status != "validated":
        raise PointerPopulationBlockedError(
            f"R2 manifest validation status changed for {period}: {manifest_status!r}."
        )
    actual_sha = hashlib.sha256(zip_bytes).hexdigest()
    if manifest_sha != actual_sha:
        raise PointerPopulationBlockedError(
            f"R2 manifest SHA-256 no longer matches ZIP for {period}."
        )
    if declared_size != len(zip_bytes):
        raise PointerPopulationBlockedError(
            f"R2 declared size no longer matches ZIP for {period}."
        )
    if declared_size != int(candidate.get("file_size_bytes") or 0):
        raise PointerPopulationBlockedError(
            f"R2 size changed from candidate for {period}."
        )
    if actual_sha != str(candidate.get("sha256") or "").strip().lower():
        raise PointerPopulationBlockedError(
            f"R2 SHA-256 changed from candidate for {period}."
        )
    if manifest_period != str(candidate.get("manifest_period") or "").strip().upper():
        raise PointerPopulationBlockedError(
            f"R2 manifest period changed from candidate for {period}."
        )
    if manifest_source != str(candidate.get("manifest_source") or "").strip().upper():
        raise PointerPopulationBlockedError(
            f"R2 manifest source changed from candidate for {period}."
        )
    if manifest_status != str(candidate.get("manifest_validation_status") or "").strip().lower():
        raise PointerPopulationBlockedError(
            f"R2 manifest status changed from candidate for {period}."
        )
    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            if zf.testzip() is not None:
                raise PointerPopulationBlockedError(
                    f"R2 ZIP CRC check failed for {period}."
                )
    except zipfile.BadZipFile as exc:
        raise PointerPopulationBlockedError(
            f"R2 ZIP is corrupt for {period}: {exc}"
        ) from exc

    # --- Neon revalidation ---
    placeholder = "%s" if is_pg else "?"
    lock_clause = " FOR UPDATE" if is_pg else ""
    query = (
        f"SELECT checksum, validation_status, archive_object_key, "
        f"manifest_object_key, file_size_bytes, archive_format "
        f"FROM provenance WHERE record_type = {placeholder} "
        f"AND record_id = {placeholder} AND source = {placeholder}{lock_clause}"
    )
    try:
        row = raw.execute(query, ("dataset_period", period, "SEC")).fetchone()
    except Exception as exc:
        raise PointerPopulationBlockedError(
            f"Neon re-read failed for {period}: {exc}"
        ) from exc
    if row is None:
        raise PointerPopulationBlockedError(
            f"Neon provenance row missing for {period}."
        )

    def _get(row: Any, key: str, index: int) -> Any:
        try:
            return row[key]
        except Exception:
            try:
                return row[index]
            except Exception:
                return None

    neon_checksum = str(_get(row, "checksum", 0) or "").strip().lower()
    neon_status = str(_get(row, "validation_status", 1) or "").strip().lower()
    existing_zip = _get(row, "archive_object_key", 2)
    existing_manifest = _get(row, "manifest_object_key", 3)
    existing_size = _get(row, "file_size_bytes", 4)
    existing_format = _get(row, "archive_format", 5)

    # Pointer fields must remain NULL (eligibility contract).
    if existing_zip is not None or existing_manifest is not None or existing_size is not None or existing_format is not None:
        raise PointerPopulationBlockedError(
            f"Pointer fields no longer NULL for {period}; another process may have populated it."
        )
    if neon_status != "validated":
        raise PointerPopulationBlockedError(
            f"Neon validation status changed for {period}: {neon_status!r}."
        )
    if neon_status != str(candidate.get("neon_validation_status") or "").strip().lower():
        raise PointerPopulationBlockedError(
            f"Neon validation status changed from candidate for {period}."
        )
    if not neon_checksum or neon_checksum != actual_sha:
        raise PointerPopulationBlockedError(
            f"Neon checksum no longer matches R2 for {period}."
        )
    if neon_checksum != str(candidate.get("neon_checksum") or "").strip().lower():
        raise PointerPopulationBlockedError(
            f"Neon checksum changed from candidate for {period}."
        )


def apply_population(
    *,
    database_url: str,
    candidates: list[dict[str, Any]],
    connection_factory: Callable[[str], Any],
    archive_backend: Any = None,
    revalidate: bool = True,
) -> dict[str, Any]:
    """Apply candidate pointer updates in one transaction.

    Returns counts of updated and zero-row matches. Raises on any error after
    rolling back the transaction.
    """
    from database.connection import is_postgresql_url

    is_pg = is_postgresql_url(database_url)
    sql = UPDATE_POINTER_SQL_POSTGRES if is_pg else UPDATE_POINTER_SQL_SQLITE
    dialect = "postgresql" if is_pg else "sqlite"

    updated: list[str] = []
    unchanged: list[str] = []

    raw = connection_factory(database_url)
    writer = GuardedWriteConnection(raw, dialect)
    try:
        for candidate in candidates:
            if revalidate and archive_backend is not None:
                _revalidate_candidate(raw, candidate, archive_backend, is_pg)
            params = (
                candidate["archive_object_key"],
                candidate["manifest_object_key"],
                int(candidate["file_size_bytes"]),
                candidate["archive_format"],
                candidate["period"],
            )
            cursor = writer.execute(sql, params)
            rowcount = getattr(cursor, "rowcount", None)
            if rowcount == 1:
                updated.append(candidate["period"])
            elif rowcount == 0:
                # Idempotent: row was already complete or no longer eligible.
                unchanged.append(candidate["period"])
            else:
                raise PointerPopulationBlockedError(
                    f"Guarded UPDATE affected {rowcount!r} rows for "
                    f"{candidate['period']}; expected 1. Transaction rolled back."
                )
        writer.commit()
    except Exception:
        writer.rollback()
        raise

    return {
        "updated_count": len(updated),
        "updated_periods": updated,
        "unchanged_count": len(unchanged),
        "unchanged_periods": unchanged,
    }


def run_population(
    *,
    database_url: str,
    archive_backend: Any,
    execute: bool,
    confirmation: str,
    periods: list[str] | None = None,
    expected_count: int = DEFAULT_EXPECTED_PERIOD_COUNT,
    expected_start: str = DEFAULT_EXPECTED_PERIOD_START,
    expected_end: str = DEFAULT_EXPECTED_PERIOD_END,
    connection_factory: Callable[[str], Any] | None = None,
    row_loader: Callable[..., list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Plan or apply pointer population and return a structured result."""
    if execute and confirmation != CONFIRMATION_TOKEN:
        raise PointerPopulationBlockedError(
            "Execution requires the exact confirmation token."
        )

    range_result = validate_expected_period_range(
        expected_start, expected_end, expected_count
    )
    if range_result["result"] != "verified":
        return {
            "mode": "execute" if execute else "dry-run",
            "status": "BLOCKED",
            "blocking_reasons": [range_result["error"]],
            "candidates": [],
            "updated_periods": [],
        }

    loader = row_loader or load_provenance_rows
    rows = loader(database_url, periods)
    report = build_report_from_rows(
        rows,
        archive_backend,
        expected_count=expected_count,
        expected_period_start=expected_start,
        expected_period_end=expected_end,
    )
    selection = select_population_candidates(report, only_periods=periods)

    result: dict[str, Any] = {
        "mode": "execute" if execute else "dry-run",
        "status": "BLOCKED",
        "read_only_reconciliation": {
            "overall_status": report.get("overall_status"),
            "totals": report.get("totals"),
            "accounting": report.get("accounting"),
        },
        "blocking_reasons": list(selection["blocking_reasons"]),
        "candidates": selection["candidates"],
        "skipped": selection["skipped"],
        "updated_count": 0,
        "updated_periods": [],
        "unchanged_count": 0,
        "unchanged_periods": [],
    }

    if not selection["ready"]:
        return result

    if not execute:
        result["status"] = "DRY_RUN_READY" if selection["candidates"] else "DRY_RUN_NO_CHANGES"
        return result

    if not selection["candidates"]:
        result["status"] = "NO_CHANGES"
        return result

    if connection_factory is None:
        from database.connection import connect as connection_factory

    applied = apply_population(
        database_url=database_url,
        candidates=selection["candidates"],
        connection_factory=connection_factory,
        archive_backend=archive_backend,
        revalidate=True,
    )
    result.update(applied)
    result["status"] = "APPLIED"
    return result


def main(args: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Guarded SEC archive-pointer population. Default is dry-run. "
            "Execution requires --execute and the confirmation token."
        )
    )
    parser.add_argument("--database-url", default="")
    parser.add_argument("--periods", default="")
    parser.add_argument("--expected-count", type=int, default=DEFAULT_EXPECTED_PERIOD_COUNT)
    parser.add_argument("--expected-start", default=DEFAULT_EXPECTED_PERIOD_START)
    parser.add_argument("--expected-end", default=DEFAULT_EXPECTED_PERIOD_END)
    parser.add_argument("--json-output", default="reports/archive-pointer-population.json")
    parser.add_argument("--execute", action="store_true", default=False)
    parser.add_argument("--confirm-execute", default="")
    parser.add_argument("--self-check", action="store_true")
    parsed = parser.parse_args(args)

    if parsed.self_check:
        self_check = run_self_check()
        if self_check["result"] != "PASS":
            print("FAIL: read-only guard self-check failed.", file=sys.stderr)
            return 1
        # Prove the write wrapper blocks every statement except the guarded UPDATE.
        _assert_write_guard()
        print("PASS: read-only and guarded-write self-checks passed.")
        return 0

    self_check = run_self_check()
    if self_check["result"] != "PASS":
        print("ERROR: read-only self-check failed. Stopping.", file=sys.stderr)
        return 1

    periods = None
    if parsed.periods.strip():
        periods = [p.strip() for p in parsed.periods.split(",") if p.strip()]

    from scripts.reconcile_archive_pointers import (
        load_provenance_rows as _load_rows,
        validate_r2_target,
    )
    from scripts.verify_ingestion import build_archive_backend
    from scripts.verify_r2_readonly import (
        ReadOnlyArchive,
        ReadOnlyDatabaseRoleError,
        preflight_check,
        verify_read_only_database_role,
    )

    r2_target_result = validate_r2_target()
    if r2_target_result["result"] != "verified":
        print("ERROR: R2 bucket or endpoint does not match the approved target.", file=sys.stderr)
        return 1

    if parsed.execute:
        # Execution uses a write-capable connection. This branch is intended for
        # a separately approved manual run only; the default remains dry-run.
        database_url = parsed.database_url.strip() or os.environ.get("DATABASE_URL", "").strip()
        if not database_url:
            print("ERROR: execute mode requires DATABASE_URL.", file=sys.stderr)
            return 1
        if parsed.confirm_execute != CONFIRMATION_TOKEN:
            print("ERROR: execute mode requires the exact confirmation token.", file=sys.stderr)
            return 1
        # Write-capable preflight (separate from read-only).
        try:
            from scripts.verify_r2_readonly import preflight_check as _preflight

            _preflight(mode="write")
        except Exception as exc:
            print(f"ERROR: write preflight failed: {_sanitize_error(exc)}", file=sys.stderr)
            return 1
        # Verify target database identity before any potential write.
        try:
            from scripts.verify_r2_readonly import verify_write_database_identity

            role_result = dict(verify_write_database_identity(database_url))
            role_result["result"] = "verified"
        except Exception as exc:
            print(f"ERROR: database identity verification failed: {_sanitize_error(exc)}", file=sys.stderr)
            return 1
        row_loader = _load_rows
    else:
        database_url = os.environ.get("DATABASE_READ_ONLY_URL", "").strip()
        override = parsed.database_url.strip()
        if override and override != database_url:
            print("ERROR: database URL override must equal DATABASE_READ_ONLY_URL in dry-run mode.", file=sys.stderr)
            return 1
        if not database_url:
            print("ERROR: DATABASE_READ_ONLY_URL is required for dry-run mode.", file=sys.stderr)
            return 1
        try:
            from scripts.verify_r2_readonly import preflight_check as _preflight

            _preflight(mode="readonly")
        except Exception as exc:
            print(f"ERROR: read-only preflight failed: {_sanitize_error(exc)}", file=sys.stderr)
            return 1
        try:
            role_result = dict(verify_read_only_database_role(database_url))
            role_result["result"] = "verified"
        except ReadOnlyDatabaseRoleError as exc:
            print(f"ERROR: read-only role verification failed: {_sanitize_error(exc)}", file=sys.stderr)
            return 1
        row_loader = _load_rows

    ro_key = os.environ.get("R2_READ_ONLY_ACCESS_KEY_ID", "").strip()
    ro_secret = os.environ.get("R2_READ_ONLY_SECRET_ACCESS_KEY", "").strip()
    saved_env = {
        key: os.environ.get(key)
        for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "DATABASE_URL")
    }
    try:
        if ro_key and ro_secret:
            os.environ["AWS_ACCESS_KEY_ID"] = ro_key
            os.environ["AWS_SECRET_ACCESS_KEY"] = ro_secret
        if not parsed.execute:
            os.environ["DATABASE_URL"] = database_url
        backend = build_archive_backend()
    except Exception as exc:
        print(f"ERROR: archive backend configuration failed: {_sanitize_error(exc)}", file=sys.stderr)
        return 1
    finally:
        for key, value in saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    try:
        result = run_population(
            database_url=database_url,
            archive_backend=ReadOnlyArchive(backend),
            execute=bool(parsed.execute),
            confirmation=parsed.confirm_execute,
            periods=periods,
            expected_count=parsed.expected_count,
            expected_start=parsed.expected_start,
            expected_end=parsed.expected_end,
            row_loader=row_loader,
        )
    except Exception as exc:
        print(f"ERROR: {_sanitize_error(exc)}", file=sys.stderr)
        return 1

    result["database_role_verification"] = role_result
    result["r2_target_verification"] = r2_target_result
    output = Path(parsed.json_output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with open(output, "w", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2)

    print(f"Mode: {result['mode']}")
    print(f"Status: {result['status']}")
    print(f"Candidates: {len(result.get('candidates', []))}")
    if result.get("blocking_reasons"):
        for reason in result["blocking_reasons"]:
            print(f"  BLOCK: {reason}")
    print(f"Machine-readable report: {output}")
    return 0 if result["status"] in {"DRY_RUN_READY", "DRY_RUN_NO_CHANGES", "NO_CHANGES", "APPLIED"} else 1


def _assert_write_guard() -> None:
    class _DummyConnection:
        def execute(self, sql: str, params: Any = ()) -> Any:
            return None

        def commit(self) -> None:
            pass

        def rollback(self) -> None:
            pass

    guard = GuardedWriteConnection(_DummyConnection(), "postgresql")
    guard.execute(UPDATE_POINTER_SQL_POSTGRES, ("a", "b", 1, "zip", "2006-Q1"))
    blocked = (
        "UPDATE provenance SET checksum = 'x'",
        "DELETE FROM provenance",
        "DROP TABLE provenance",
        "INSERT INTO provenance (record_id) VALUES ('x')",
        UPDATE_POINTER_SQL_POSTGRES + " OR 1 = 1",
    )
    for sql in blocked:
        try:
            guard.execute(sql)
        except DatabaseWriteBlockedError:
            continue
        raise PointerPopulationBlockedError("Write guard did not block a statement.")


if __name__ == "__main__":
    sys.exit(main())
