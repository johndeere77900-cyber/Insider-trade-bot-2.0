"""Read-only reconciliation report for SEC archive pointers in provenance.

The tool is strictly read-only. It runs SELECT queries against the database and
read operations against the archive backend. It never writes, updates or deletes
a Neon row and never uploads, rewrites or deletes an R2 object.

The report covers the complete SEC dataset-period provenance population:

- Incomplete pointer rows are checked against the archive manifest and ZIP. A
  row is marked ``verified`` and ``can_populate=true`` only when every check
  passes.
- Complete pointer rows are checked against the archive and their existing
  pointer values. Their status is ``already_complete_verified`` only when both
  the archive and the existing pointers match. Existing values are never
  modified.

Checks per period: manifest period, source, validation status, manifest SHA-256
against the stored provenance checksum and the actual ZIP, declared size against
the actual ZIP byte length, ZIP structure with every entry CRC, and for complete
rows the existing pointer metadata.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import sys
import weakref
import zipfile
import zlib
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from archive import ArchiveError, ArchiveNotFoundError  # noqa: E402
from data.acquisition_state import AcquisitionStateManager  # noqa: E402
from database.connection import (  # noqa: E402
    connect,
    is_postgresql_url,
    is_sqlite_url,
)
from scripts.verify_r2_readonly import (  # noqa: E402
    ArchiveWriteBlockedError,
    ReadOnlyArchive,
    ReadOnlyDatabaseRoleError,
    ReadOnlyPreflightError,
    ensure_readonly_session,
    preflight_check,
    verify_read_only_database_role,
)
from storage.repository import _row_value  # noqa: E402

_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_DEFAULT_ZIP_PREFIX = "sec-archives/"

# Fixed production expected-period range. The expected set is generated from
# these boundaries and is never inferred from the number of returned rows.
DEFAULT_EXPECTED_PERIOD_START = "2006-Q1"
DEFAULT_EXPECTED_PERIOD_END = "2026-Q3"
DEFAULT_EXPECTED_PERIOD_COUNT = 83

# Contract established by the ingestion code and verification tools:
# provenance.validation_status must be the exact value "validated".
ELIGIBLE_PROVENANCE_VALIDATION_STATUS = "validated"
_ELIGIBLE_PROVENANCE_VALIDATION_STATUSES = frozenset(
    {ELIGIBLE_PROVENANCE_VALIDATION_STATUS}
)
_FAILED_PROVENANCE_VALIDATION_STATUSES = frozenset(
    {"failed", "invalid", "error", "rejected"}
)
_INELIGIBLE_PROVENANCE_VALIDATION_STATUSES = frozenset(
    {"unvalidated", "pending", "not_validated", "not-validated"}
)

EXPECTED_R2_BUCKET = "insider-trade-sec-archive"
EXPECTED_R2_ENDPOINT = (
    "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com"
)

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
_STATUS_ALREADY_COMPLETE = "already_complete_verified"

OVERALL_PASS = "PASS"
OVERALL_PARTIAL = "PARTIAL"
OVERALL_BLOCKED = "BLOCKED"
OVERALL_FAIL = "FAIL"

_SECRET_ENV_NAMES = (
    "DATABASE_READ_ONLY_URL",
    "DATABASE_URL",
    "R2_READ_ONLY_ACCESS_KEY_ID",
    "R2_READ_ONLY_SECRET_ACCESS_KEY",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
)
_URL_PATTERN = re.compile(
    r"(?:postgresql|postgres|sqlite)://[^\s\"']+", re.IGNORECASE
)


class DatabaseWriteBlockedError(RuntimeError):
    """Raised when code tries to run a non-SELECT database operation."""


class DatabaseReadAccessError(RuntimeError):
    """Raised when the database role cannot SELECT the provenance table."""


_FORBIDDEN_SQL_KEYWORDS = re.compile(
    r"\b("
    r"INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT|REVOKE|"
    r"MERGE|COPY|CALL|DO|VACUUM|REINDEX|CLUSTER|COMMENT|ATTACH|DETACH|"
    r"PRAGMA|REPLACE"
    r")\b",
    re.IGNORECASE,
)
_FORBIDDEN_SELECT_CLAUSES = re.compile(
    r"\b(INTO|FOR\s+(?:UPDATE|SHARE|NO\s+KEY\s+UPDATE|KEY\s+SHARE)|"
    r"LOCK\s+TABLE)\b",
    re.IGNORECASE,
)


def _validate_select_sql(sql: str) -> str:
    """Allow one plain SELECT statement and reject every other statement."""
    text = str(sql or "").strip()
    if not text:
        raise DatabaseWriteBlockedError("Empty SQL statement is not allowed.")
    if "--" in text or "/*" in text or "*/" in text:
        raise DatabaseWriteBlockedError("SQL comments are not allowed.")
    body = text[:-1].strip() if text.endswith(";") else text
    if not body or ";" in body:
        raise DatabaseWriteBlockedError(
            "Multiple SQL statements are not allowed."
        )
    if not re.match(r"^SELECT\b", body, flags=re.IGNORECASE):
        raise DatabaseWriteBlockedError(
            "Only SELECT statements are allowed in read-only mode."
        )
    if _FORBIDDEN_SQL_KEYWORDS.search(body):
        raise DatabaseWriteBlockedError(
            "SQL contains a statement or keyword that can write or change data."
        )
    if _FORBIDDEN_SELECT_CLAUSES.search(body):
        raise DatabaseWriteBlockedError(
            "SELECT locking or INTO clauses are not allowed in read-only mode."
        )
    return body


# The underlying connection is kept in a weak-key registry, not as an ordinary
# instance attribute. The wrapper exposes only execute() and close().
_DB_REGISTRY: "weakref.WeakKeyDictionary[Any, Any]" = weakref.WeakKeyDictionary()


def _db_connection_of(guard: Any) -> Any:
    return _DB_REGISTRY[guard]


class ReadOnlyDatabase:
    """Expose only a validated SELECT execute() call and close().

    Python encapsulation is defense in depth only. The workflow also verifies
    the PostgreSQL role and uses transaction_read_only=on.
    """

    __slots__ = ("__weakref__", "__dict__")

    def __init__(self, connection: Any) -> None:
        _DB_REGISTRY[self] = connection

    def __setattr__(self, name: str, value: Any) -> None:
        raise DatabaseWriteBlockedError(
            f"Cannot set attribute '{name}': this database wrapper is read-only."
        )

    def execute(self, sql: str, params: Any = ()) -> Any:
        statement = _validate_select_sql(sql)
        return _db_connection_of(self).execute(statement, params)

    def close(self) -> None:
        _db_connection_of(self).close()

    def __getattr__(self, name: str) -> Any:
        raise DatabaseWriteBlockedError(
            f"Operation '{name}' is not allowed: this database run is read-only."
        )


def _sanitize_error(exc: BaseException) -> str:
    """Return a safe error string without URLs or credential values."""
    message = f"{type(exc).__name__}: {exc}"
    for name in _SECRET_ENV_NAMES:
        value = os.environ.get(name, "").strip()
        if value:
            message = message.replace(value, "[REDACTED]")
    message = _URL_PATTERN.sub("[REDACTED_URL]", message)
    return message


def _valid_quarter_id(norm_period: str) -> bool:
    if not _QUARTER_PERIOD_PATTERN.fullmatch(norm_period):
        return False
    year = int(norm_period[:4])
    return 1900 <= year <= 9999


def generate_expected_periods(start: str, end: str) -> list[str]:
    """Generate the exact quarter sequence from start through end inclusive."""
    norm_start = _normalize_period(start)
    norm_end = _normalize_period(end)
    if not _valid_quarter_id(norm_start):
        raise ValueError(
            f"Invalid expected period start '{start}'. Expected format YYYY-Q1 to YYYY-Q4."
        )
    if not _valid_quarter_id(norm_end):
        raise ValueError(
            f"Invalid expected period end '{end}'. Expected format YYYY-Q1 to YYYY-Q4."
        )
    start_year = int(norm_start[:4])
    start_quarter = int(norm_start[-1])
    end_year = int(norm_end[:4])
    end_quarter = int(norm_end[-1])
    if (start_year, start_quarter) > (end_year, end_quarter):
        raise ValueError(
            f"Expected period start '{norm_start}' is after end '{norm_end}'."
        )
    periods: list[str] = []
    year, quarter = start_year, start_quarter
    while (year, quarter) <= (end_year, end_quarter):
        periods.append(f"{year}-Q{quarter}")
        quarter += 1
        if quarter > 4:
            quarter = 1
            year += 1
    return periods


def validate_expected_period_range(
    start: str,
    end: str,
    expected_count: int | None = None,
) -> dict[str, Any]:
    """Validate the configured expected-period range and count."""
    result: dict[str, Any] = {
        "result": "failed",
        "start": str(start),
        "end": str(end),
        "expected_count": expected_count,
        "computed_count": 0,
        "periods": [],
        "error": "",
    }
    try:
        periods = generate_expected_periods(start, end)
    except ValueError as exc:
        result["error"] = str(exc)
        return result
    result["computed_count"] = len(periods)
    result["periods"] = periods
    if expected_count is not None:
        if isinstance(expected_count, bool) or not isinstance(expected_count, int):
            result["error"] = "Expected period count must be an integer."
            return result
        if expected_count != len(periods):
            result["error"] = (
                f"Expected period count {expected_count} does not match the "
                f"generated range count {len(periods)}."
            )
            return result
    result["result"] = "verified"
    return result


def classify_provenance_validation_status(value: Any) -> dict[str, Any]:
    """Classify the Neon provenance validation_status without guessing."""
    if value is None:
        return {
            "raw": None,
            "normalized": "",
            "category": "missing",
            "eligible": False,
            "problem": "provenance validation_status is missing",
        }
    if not isinstance(value, str):
        return {
            "raw": value,
            "normalized": "",
            "category": "malformed",
            "eligible": False,
            "problem": "provenance validation_status is not a string",
        }
    raw = value
    if any(ord(char) < 32 or ord(char) == 127 for char in raw):
        return {
            "raw": raw,
            "normalized": "",
            "category": "malformed",
            "eligible": False,
            "problem": "provenance validation_status contains control characters",
        }
    stripped = raw.strip()
    if not stripped:
        return {
            "raw": raw,
            "normalized": "",
            "category": "empty",
            "eligible": False,
            "problem": "provenance validation_status is empty",
        }
    if len(stripped) > 64:
        return {
            "raw": raw,
            "normalized": stripped.lower(),
            "category": "malformed",
            "eligible": False,
            "problem": "provenance validation_status is malformed (too long)",
        }
    normalized = stripped.lower()
    if raw != stripped:
        return {
            "raw": raw,
            "normalized": normalized,
            "category": "malformed",
            "eligible": False,
            "problem": (
                "provenance validation_status has surrounding whitespace; "
                f"expected exact '{ELIGIBLE_PROVENANCE_VALIDATION_STATUS}'"
            ),
        }
    if raw in _ELIGIBLE_PROVENANCE_VALIDATION_STATUSES:
        return {
            "raw": raw,
            "normalized": normalized,
            "category": "eligible",
            "eligible": True,
            "problem": "",
        }
    if normalized in _FAILED_PROVENANCE_VALIDATION_STATUSES:
        category = "failed"
    elif normalized in _INELIGIBLE_PROVENANCE_VALIDATION_STATUSES:
        category = "ineligible"
    elif normalized in _ELIGIBLE_PROVENANCE_VALIDATION_STATUSES:
        category = "ineligible"
    else:
        category = "unknown"
    return {
        "raw": raw,
        "normalized": normalized,
        "category": category,
        "eligible": False,
        "problem": (
            f"provenance validation_status is {category} "
            f"({raw!r}); expected exact '{ELIGIBLE_PROVENANCE_VALIDATION_STATUS}'"
        ),
    }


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
        if not _valid_quarter_id(norm):
            raise ValueError(
                f"Invalid period '{cleaned}'. Expected format YYYY-Q1 to YYYY-Q4."
            )
        periods.append(norm)
    return periods or None


def validate_r2_target(env: Any = None) -> dict[str, Any]:
    """Verify the configured R2 bucket and endpoint are the exact targets."""
    source = os.environ if env is None else env

    def _get(name: str) -> str:
        return str(source.get(name, "") or "").strip()

    bucket_matches = _get("R2_BUCKET_NAME") == EXPECTED_R2_BUCKET
    endpoint_matches = _get("R2_ENDPOINT") == EXPECTED_R2_ENDPOINT
    sec_bucket = _get("SEC_ARCHIVE_BUCKET")
    sec_endpoint = _get("SEC_ARCHIVE_ENDPOINT_URL")
    if sec_bucket and sec_bucket != EXPECTED_R2_BUCKET:
        bucket_matches = False
    if sec_endpoint and sec_endpoint != EXPECTED_R2_ENDPOINT:
        endpoint_matches = False

    verified = bucket_matches and endpoint_matches
    return {
        "result": "verified" if verified else "failed",
        "bucket_matches": bucket_matches,
        "endpoint_matches": endpoint_matches,
        "expected_bucket": EXPECTED_R2_BUCKET,
        "expected_endpoint": EXPECTED_R2_ENDPOINT,
    }


def _run_archive_guard_self_check() -> dict[str, Any]:
    class _DummyBackend:
        def put(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("put must never be reachable")

        def delete_incomplete_archive(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("delete must never be reachable")

        def delete_object(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("delete must never be reachable")

    guard = ReadOnlyArchive(_DummyBackend())
    blocked = ("put", "delete_incomplete_archive", "delete_object")
    read_operations = (
        "exists",
        "metadata",
        "get",
        "get_incomplete_zip",
        "checksum",
        "list",
        "zip_object_key",
        "manifest_object_key",
    )
    for name in read_operations:
        if not callable(getattr(guard, name, None)):
            raise RuntimeError(f"Read operation '{name}' is missing.")
    for name in blocked:
        try:
            getattr(guard, name)
        except ArchiveWriteBlockedError:
            continue
        raise RuntimeError(f"Read-only archive guard did not block '{name}'.")
    for name in ("_backend", "backend", "_client", "bucket"):
        try:
            getattr(guard, name)
        except ArchiveWriteBlockedError:
            continue
        raise RuntimeError(f"Read-only archive guard exposed '{name}'.")
    return {
        "verified": True,
        "blocked_operations": list(blocked),
        "allowed_operations": list(read_operations),
    }


def _run_database_guard_self_check() -> dict[str, Any]:
    class _DummyConnection:
        def __init__(self) -> None:
            self.statements: list[str] = []

        def execute(self, sql: str, params: Any = ()) -> Any:
            self.statements.append(sql)
            return object()

        def close(self) -> None:
            pass

    connection = _DummyConnection()
    guard = ReadOnlyDatabase(connection)
    guard.execute("SELECT 1")
    blocked_statements = (
        "UPDATE provenance SET checksum = 'x'",
        "INSERT INTO provenance (record_id) VALUES ('x')",
        "DELETE FROM provenance",
        "CREATE TABLE forbidden (id integer)",
        "ALTER TABLE provenance ADD COLUMN forbidden text",
        "DROP TABLE provenance",
        "TRUNCATE TABLE provenance",
        "GRANT ALL ON provenance TO public",
        "REVOKE SELECT ON provenance FROM public",
        "VACUUM provenance",
        "SELECT * INTO forbidden FROM provenance",
        "SELECT * FROM provenance FOR UPDATE",
        "SELECT 1; UPDATE provenance SET checksum = 'x'",
    )
    for sql in blocked_statements:
        try:
            guard.execute(sql)
        except DatabaseWriteBlockedError:
            continue
        raise RuntimeError(
            f"Read-only database guard did not block: {sql.splitlines()[0]}"
        )
    for name in ("commit", "rollback", "cursor"):
        try:
            getattr(guard, name)
        except DatabaseWriteBlockedError:
            continue
        raise RuntimeError(f"Read-only database guard exposed '{name}'.")
    if connection.statements != ["SELECT 1"]:
        raise RuntimeError("Read-only database guard passed a blocked statement.")
    return {
        "verified": True,
        "blocked_operations": [
            "UPDATE",
            "INSERT",
            "DELETE",
            "CREATE",
            "ALTER",
            "DROP",
            "TRUNCATE",
            "GRANT",
            "REVOKE",
            "VACUUM",
            "SELECT INTO",
            "FOR UPDATE",
            "multiple statements",
        ],
        "allowed_operations": ["SELECT"],
    }


def run_self_check() -> dict[str, Any]:
    """Run local negative tests that prove the read-only guards fail closed."""
    try:
        archive_guard = _run_archive_guard_self_check()
        database_guard = _run_database_guard_self_check()
    except Exception as exc:
        return {
            "result": "FAIL",
            "archive_guard_verified": False,
            "database_guard_verified": False,
            "error": _sanitize_error(exc),
        }
    return {
        "result": "PASS",
        "archive_guard_verified": bool(archive_guard["verified"]),
        "database_guard_verified": bool(database_guard["verified"]),
        "archive_guard": archive_guard,
        "database_guard": database_guard,
    }


def _connection_factory_default(database_url: str) -> Any:
    return connect(database_url)


def load_provenance_rows(
    database_url: str,
    periods: list[str] | None = None,
    connection_factory: Any = None,
) -> list[dict[str, Any]]:
    """Read provenance rows relevant to SEC dataset-period reconciliation.

    The query includes target rows (record_type='dataset_period' AND
    source='SEC') and rows that have only one of those two attributes, so the
    report can detect unexpected record types or sources. Only one SELECT runs
    through the read-only database guard.
    """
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
        WHERE (record_type = {placeholder} OR source = {placeholder})
    """
    params: list[Any] = ["dataset_period", "SEC"]

    if periods:
        period_placeholders = ", ".join(placeholder for _ in periods)
        query += f" AND record_id IN ({period_placeholders})"
        params.extend(periods)

    query += " ORDER BY record_type, record_id, source"

    factory = connection_factory or _connection_factory_default
    raw_connection = factory(database_url)
    try:
        if is_postgresql_url(database_url):
            ensure_readonly_session(raw_connection, database_url)
        elif is_sqlite_url(database_url):
            raw_connection.execute("PRAGMA query_only = ON")

        guard = ReadOnlyDatabase(raw_connection)
        if is_postgresql_url(database_url):
            row = guard.execute(
                "SELECT has_table_privilege(current_user, 'provenance', 'SELECT')"
            ).fetchone()
            can_select = _row_value(row, "has_table_privilege", 0)
            if not bool(can_select):
                raise DatabaseReadAccessError(
                    "The read-only role cannot SELECT the provenance table."
                )

        cursor = guard.execute(query, tuple(params))
        rows = cursor.fetchall()
    finally:
        try:
            raw_connection.close()
        except Exception:
            pass

    return [
        {
            column: _row_value(row, column, index)
            for index, column in enumerate(columns)
        }
        for row in rows
    ]


def load_pending_provenance(
    database_url: str,
    periods: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Backward-compatible helper: return incomplete target rows only."""
    rows = load_provenance_rows(database_url, periods)
    return [
        row
        for row in rows
        if _is_target_row(row) and not _pointer_fields_complete(row)
    ]


def _is_target_row(row: dict[str, Any]) -> bool:
    return (
        str(row.get("record_type") or "") == "dataset_period"
        and str(row.get("source") or "") == "SEC"
    )


def _pointer_fields_complete(row: dict[str, Any]) -> bool:
    for field in POINTER_FIELDS:
        value = row.get(field)
        if value is None:
            return False
        if field == "file_size_bytes":
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                return False
        elif not str(value).strip():
            return False
    return True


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


def _base_period_result(
    record: dict[str, Any],
    norm_period: str,
    zip_key: str,
    manifest_key: str,
) -> dict[str, Any]:
    raw_record_id = record.get("record_id")
    neon_status = classify_provenance_validation_status(
        record.get("validation_status")
    )
    return {
        "record_type": str(record.get("record_type") or "dataset_period"),
        "record_id": (
            str(raw_record_id) if raw_record_id is not None else norm_period
        ),
        "source": str(record.get("source") or "SEC"),
        "period": norm_period,
        "period_valid": bool(_valid_quarter_id(norm_period)),
        "provenance_validation_status": neon_status["raw"],
        "neon_validation_status": neon_status["raw"],
        "neon_validation_status_normalized": neon_status["normalized"],
        "neon_validation_status_category": neon_status["category"],
        "neon_validation_status_eligible": bool(neon_status["eligible"]),
        "neon_validation_status_problem": neon_status["problem"],
        "provenance_checksum": record.get("checksum"),
        "archive_object_key": zip_key,
        "manifest_object_key": manifest_key,
        "file_size_bytes": None,
        "archive_format": "zip",
        "existing_archive_object_key": record.get("archive_object_key"),
        "existing_manifest_object_key": record.get("manifest_object_key"),
        "existing_file_size_bytes": record.get("file_size_bytes"),
        "existing_archive_format": record.get("archive_format"),
        "pointer_complete": _pointer_fields_complete(record),
        "pointer_matches": None,
        "zip_object_key": zip_key,
        "manifest_period": None,
        "manifest_source": None,
        "validation_status": None,
        "manifest_sha256": None,
        "declared_file_size_bytes": None,
        "actual_zip_bytes": None,
        "actual_zip_sha256": None,
        "zip_entry_count": None,
        "crc_valid": None,
        "provenance_checksum_matches": None,
        "manifest_checksum_matches": None,
        "checksum_matches": None,
        "size_matches": None,
        "can_populate": False,
        "status": _STATUS_UNABLE,
        "detail": "",
    }


def _mark_archive_unavailable(
    result: dict[str, Any], exc: BaseException
) -> dict[str, Any]:
    neon_problem = result.get("neon_validation_status_problem") or ""
    result["status"] = _STATUS_MISMATCHED if neon_problem else _STATUS_UNABLE
    result["can_populate"] = False
    detail = f"Archive read failed: {_sanitize_error(exc)}"
    if neon_problem:
        detail = f"{neon_problem}; {detail}"
    result["detail"] = detail
    return result


def _invalid_period_result(
    record: dict[str, Any], raw_period: str
) -> dict[str, Any]:
    zip_key, manifest_key = _object_keys(None, raw_period)
    result = _base_period_result(record, raw_period, zip_key, manifest_key)
    result["period_valid"] = False
    result["archive_object_key"] = ""
    result["manifest_object_key"] = ""
    result["zip_object_key"] = ""
    result["status"] = _STATUS_MISMATCHED
    result["can_populate"] = False
    detail = (
        f"Invalid period identifier {record.get('record_id')!r}; "
        "expected format YYYY-Q1 to YYYY-Q4."
    )
    neon_problem = result.get("neon_validation_status_problem") or ""
    if neon_problem:
        detail = f"{neon_problem}; {detail}"
    result["detail"] = detail
    return result


def reconcile_period(
    archive_backend: Any,
    period: str,
    provenance_checksum: Any,
    record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Check one SEC dataset-period row against the archive and report readiness."""
    norm_period = AcquisitionStateManager.normalize_period(str(period or ""))
    if record is None:
        record = {
            "record_type": "dataset_period",
            "record_id": norm_period,
            "source": "SEC",
            "checksum": provenance_checksum,
        }
    zip_key, manifest_key = _object_keys(archive_backend, norm_period)
    result = _base_period_result(record, norm_period, zip_key, manifest_key)

    neon_problem = result.get("neon_validation_status_problem") or ""

    def _early(status: str, detail: str) -> dict[str, Any]:
        result["status"] = _STATUS_MISMATCHED if neon_problem else status
        result["can_populate"] = False
        result["detail"] = f"{neon_problem}; {detail}" if neon_problem else detail
        return result

    try:
        archive_exists = archive_backend.exists(norm_period)
    except ArchiveNotFoundError as exc:
        return _early(
            _STATUS_MISSING,
            f"Archive object not found: {_sanitize_error(exc)}",
        )
    except Exception as exc:
        return _mark_archive_unavailable(result, exc)

    if not archive_exists:
        manifest_present = False
        zip_present = False
        try:
            archive_backend.metadata(norm_period)
            manifest_present = True
        except ArchiveNotFoundError:
            pass
        except Exception as exc:
            return _mark_archive_unavailable(result, exc)
        try:
            archive_backend.get_incomplete_zip(norm_period)
            zip_present = True
        except ArchiveNotFoundError:
            pass
        except Exception as exc:
            return _mark_archive_unavailable(result, exc)

        if not manifest_present and not zip_present:
            detail = "ZIP object and manifest object are missing."
        elif not zip_present:
            detail = "ZIP object is missing."
        else:
            detail = "Archive manifest object is missing."
        return _early(_STATUS_MISSING, detail)

    try:
        meta = archive_backend.metadata(norm_period)
    except ArchiveNotFoundError as exc:
        return _early(
            _STATUS_MISSING,
            f"Archive manifest object is missing: {_sanitize_error(exc)}",
        )
    except Exception as exc:
        return _mark_archive_unavailable(result, exc)

    try:
        zip_bytes = archive_backend.get(norm_period)
    except ArchiveNotFoundError as exc:
        return _early(
            _STATUS_MISSING,
            f"ZIP object is missing: {_sanitize_error(exc)}",
        )
    except Exception as exc:
        return _mark_archive_unavailable(result, exc)

    result["manifest_period"] = str(getattr(meta, "period", "") or "")
    result["manifest_source"] = str(getattr(meta, "source", "") or "")
    result["validation_status"] = str(
        getattr(meta, "validation_status", "") or ""
    )
    result["manifest_sha256"] = str(getattr(meta, "sha256", "") or "").lower()
    result["declared_file_size_bytes"] = getattr(meta, "file_size_bytes", None)
    result["actual_zip_bytes"] = len(zip_bytes)
    result["file_size_bytes"] = len(zip_bytes)

    actual_sha256 = hashlib.sha256(zip_bytes).hexdigest()
    result["actual_zip_sha256"] = actual_sha256
    problems: list[str] = []

    if result["manifest_period"].strip().upper() != norm_period:
        problems.append(
            f"manifest period '{result['manifest_period']}' does not match '{norm_period}'"
        )
    if result["manifest_source"].strip().upper() != "SEC":
        problems.append(f"manifest source is '{result['manifest_source']}'")
    if result["validation_status"].strip().lower() != "validated":
        problems.append(
            f"manifest validation_status is '{result['validation_status']}'"
        )
    if neon_problem:
        problems.append(neon_problem)

    manifest_sha_matches = bool(
        _SHA256_PATTERN.fullmatch(result["manifest_sha256"])
        and result["manifest_sha256"] == actual_sha256
    )
    result["manifest_checksum_matches"] = manifest_sha_matches
    if not _SHA256_PATTERN.fullmatch(result["manifest_sha256"]):
        problems.append("manifest sha256 is missing or malformed")
    elif result["manifest_sha256"] != actual_sha256:
        problems.append(
            f"manifest sha256 {result['manifest_sha256']} does not match ZIP sha256 {actual_sha256}"
        )

    stored_checksum = (
        str(provenance_checksum).strip().lower()
        if provenance_checksum is not None
        else ""
    )
    provenance_sha_matches = bool(
        _SHA256_PATTERN.fullmatch(stored_checksum)
        and stored_checksum == actual_sha256
    )
    result["provenance_checksum_matches"] = provenance_sha_matches
    if not stored_checksum:
        problems.append("stored provenance checksum is missing")
    elif not _SHA256_PATTERN.fullmatch(stored_checksum):
        problems.append("stored provenance checksum is malformed")
    elif stored_checksum != actual_sha256:
        problems.append(
            f"provenance checksum {stored_checksum} does not match ZIP sha256 {actual_sha256}"
        )
    result["checksum_matches"] = bool(
        provenance_sha_matches and manifest_sha_matches
    )

    declared = result["declared_file_size_bytes"]
    result["size_matches"] = bool(
        isinstance(declared, int)
        and not isinstance(declared, bool)
        and declared == len(zip_bytes)
    )
    if not result["size_matches"]:
        problems.append(
            f"declared file_size_bytes {declared!r} does not match actual size {len(zip_bytes)}"
        )

    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            names = zf.namelist()
            result["zip_entry_count"] = len(names)
            try:
                bad_entry = zf.testzip()
            except (
                zipfile.BadZipFile,
                zlib.error,
                EOFError,
                OSError,
                ValueError,
                RuntimeError,
                NotImplementedError,
            ) as exc:
                result["crc_valid"] = False
                problems.append(f"ZIP entry CRC check failed ({exc})")
                bad_entry = None
            else:
                result["crc_valid"] = bad_entry is None
                if bad_entry is not None:
                    problems.append(f"ZIP entry CRC check failed at {bad_entry!r}")
            if not names:
                problems.append("ZIP contains no entries")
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
        result["crc_valid"] = False
        problems.append(f"ZIP is not structurally valid ({exc})")

    pointer_complete = bool(result["pointer_complete"])
    if pointer_complete:
        pointer_problems: list[str] = []
        existing_zip_key = str(
            result.get("existing_archive_object_key") or ""
        ).strip()
        existing_manifest_key = str(
            result.get("existing_manifest_object_key") or ""
        ).strip()
        existing_size = result.get("existing_file_size_bytes")
        existing_format = str(result.get("existing_archive_format") or "").strip()
        if existing_zip_key != zip_key:
            pointer_problems.append(
                f"existing archive_object_key '{existing_zip_key}' does not match '{zip_key}'"
            )
        if existing_manifest_key != manifest_key:
            pointer_problems.append(
                f"existing manifest_object_key '{existing_manifest_key}' does not match '{manifest_key}'"
            )
        if (
            isinstance(existing_size, bool)
            or not isinstance(existing_size, int)
            or existing_size != len(zip_bytes)
        ):
            pointer_problems.append(
                f"existing file_size_bytes {existing_size!r} does not match actual size {len(zip_bytes)}"
            )
        if existing_format.lower() != "zip":
            pointer_problems.append(
                f"existing archive_format '{existing_format}' is not 'zip'"
            )
        result["pointer_matches"] = not pointer_problems
        problems.extend(pointer_problems)

    if problems:
        result["status"] = _STATUS_MISMATCHED
        result["can_populate"] = False
        result["detail"] = "; ".join(problems)
        return result

    if pointer_complete:
        result["status"] = _STATUS_ALREADY_COMPLETE
        result["can_populate"] = False
        result["detail"] = (
            "Existing complete pointer metadata matches the verified archive."
        )
        return result

    result["status"] = _STATUS_VERIFIED
    result["can_populate"] = True
    result["detail"] = "All pointer fields can be derived from the verified archive."
    return result


def _normalize_period(value: Any) -> str:
    return AcquisitionStateManager.normalize_period(str(value or ""))


def _empty_totals() -> dict[str, int]:
    return {
        "total_sec_dataset_period_records": 0,
        "observed_record_count": 0,
        "unique_normalized_period_count": 0,
        "expected_period_count": 0,
        "missing_period_count": 0,
        "unexpected_period_count": 0,
        "invalid_period_id_count": 0,
        "duplicate_normalized_period_id_count": 0,
        "ineligible_neon_validation_status_count": 0,
        "eligible_neon_validation_status_count": 0,
        "complete_pointer_records": 0,
        "incomplete_pointer_records": 0,
        "verified_incomplete_records": 0,
        "mismatched_records": 0,
        "missing_records": 0,
        "unable_to_verify_records": 0,
        "already_complete_verified": 0,
        "existing_complete_failed": 0,
        "existing_complete_preserved": 0,
        "duplicate_record_id_count": 0,
        "unexpected_provenance_row_count": 0,
        "missing_checksum_count": 0,
        # Backward-compatible keys from the earlier dry-run report.
        "pending": 0,
        "verified": 0,
        "mismatched": 0,
        "missing": 0,
        "unable_to_verify": 0,
    }


def _role_verified(role_result: dict[str, Any] | None) -> bool:
    if role_result is None:
        return True
    if role_result.get("result") in {"failed", "blocked"}:
        return False
    return bool(role_result.get("database_role_verified"))


def _r2_target_verified(r2_target_result: dict[str, Any] | None) -> bool:
    if r2_target_result is None:
        return True
    return r2_target_result.get("result") == "verified"


def _self_check_verified(self_check_result: dict[str, Any] | None) -> bool:
    if self_check_result is None:
        return True
    return self_check_result.get("result") == "PASS"


def _report_common(
    *,
    expected_count: int,
    backend_label: str,
    role_result: dict[str, Any] | None,
    r2_target_result: dict[str, Any] | None,
    self_check_result: dict[str, Any] | None,
    commit_sha: str,
    run_id: str,
    expected_period_start: str = DEFAULT_EXPECTED_PERIOD_START,
    expected_period_end: str = DEFAULT_EXPECTED_PERIOD_END,
) -> dict[str, Any]:
    range_result = validate_expected_period_range(
        expected_period_start, expected_period_end, expected_count
    )
    expected_total = (
        range_result["computed_count"]
        if range_result["result"] == "verified"
        else expected_count
    )
    return {
        "mode": "dry-run",
        "read_only": True,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "repository_commit_sha": commit_sha or "unknown",
        "workflow_run_id": run_id or "local",
        "archive_backend": backend_label,
        "self_check": self_check_result or {"result": "not_run"},
        "read_only_self_check": self_check_result or {"result": "not_run"},
        "overall_read_only_self_check": self_check_result or {"result": "not_run"},
        "database_role_verification": role_result or {"result": "not_run"},
        "r2_target_verification": r2_target_result or {"result": "not_run"},
        "expected_period_start": range_result["start"],
        "expected_period_end": range_result["end"],
        "expected_period_count": expected_total,
        "expected_period_range": range_result,
        "expected_provenance_count": expected_total,
        "observed_provenance_count": 0,
        "observed_record_count": 0,
        "unique_normalized_period_count": 0,
        "total_expected": expected_total,
        "total_observed": 0,
        "missing_periods": [],
        "unexpected_periods": [],
        "invalid_period_ids": [],
        "duplicate_normalized_period_ids": [],
        "unexpected_period_records": [],
        "invalid_period_records": [],
        "duplicate_normalized_period_records": [],
        "period_coverage": {
            "observed_record_count": 0,
            "unique_normalized_period_count": 0,
            "expected_period_count": expected_total,
            "missing_periods": [],
            "unexpected_periods": [],
            "invalid_period_ids": [],
            "duplicate_normalized_period_ids": [],
            "unexpected_period_records": [],
            "invalid_period_records": [],
            "duplicate_normalized_period_records": [],
        },
        "accounting": {
            "all_accounted_for": False,
            "missing_expected_count": expected_total,
            "unexpected_excess_count": 0,
            "duplicate_record_ids": [],
            "unexpected_record_ids": [],
            "missing_checksum_record_ids": [],
            "missing_periods": [],
            "unexpected_periods": [],
            "invalid_period_ids": [],
            "duplicate_normalized_period_ids": [],
        },
        "unexpected_provenance_rows": [],
        "totals": _empty_totals(),
        "overall_status": OVERALL_BLOCKED,
        "blocking_reason": "",
        "periods": [],
    }


def build_blocked_report(
    reason: str,
    *,
    expected_count: int = DEFAULT_EXPECTED_PERIOD_COUNT,
    backend_label: str = "",
    role_result: dict[str, Any] | None = None,
    r2_target_result: dict[str, Any] | None = None,
    self_check_result: dict[str, Any] | None = None,
    commit_sha: str = "",
    run_id: str = "",
    expected_period_start: str = DEFAULT_EXPECTED_PERIOD_START,
    expected_period_end: str = DEFAULT_EXPECTED_PERIOD_END,
) -> dict[str, Any]:
    report = _report_common(
        expected_count=expected_count,
        backend_label=backend_label,
        role_result=role_result,
        r2_target_result=r2_target_result,
        self_check_result=self_check_result,
        commit_sha=commit_sha,
        run_id=run_id,
        expected_period_start=expected_period_start,
        expected_period_end=expected_period_end,
    )
    report["overall_status"] = OVERALL_BLOCKED
    report["blocking_reason"] = reason
    return report


def _record_identity(row: dict[str, Any]) -> dict[str, str]:
    return {
        "record_type": str(row.get("record_type") or ""),
        "record_id": str(row.get("record_id") or ""),
        "source": str(row.get("source") or ""),
    }


def build_report_from_rows(
    rows: list[dict[str, Any]],
    archive_backend: Any,
    *,
    backend_label: str = "",
    expected_count: int = DEFAULT_EXPECTED_PERIOD_COUNT,
    expected_period_start: str = DEFAULT_EXPECTED_PERIOD_START,
    expected_period_end: str = DEFAULT_EXPECTED_PERIOD_END,
    role_result: dict[str, Any] | None = None,
    r2_target_result: dict[str, Any] | None = None,
    self_check_result: dict[str, Any] | None = None,
    commit_sha: str = "",
    run_id: str = "",
) -> dict[str, Any]:
    """Build the complete report from provenance rows without changing state."""
    guard = (
        archive_backend
        if isinstance(archive_backend, ReadOnlyArchive)
        else ReadOnlyArchive(archive_backend)
    )
    range_result = validate_expected_period_range(
        expected_period_start, expected_period_end, expected_count
    )
    range_valid = range_result["result"] == "verified"
    expected_periods: list[str] = (
        list(range_result["periods"]) if range_valid else []
    )
    expected_set = set(expected_periods)
    expected_total = (
        len(expected_periods) if range_valid else expected_count
    )

    target_rows = [row for row in rows if _is_target_row(row)]
    unexpected_rows = [row for row in rows if not _is_target_row(row)]

    results: list[dict[str, Any]] = []
    normalized_groups: dict[str, list[dict[str, str]]] = {}
    invalid_records: list[dict[str, Any]] = []
    for row in target_rows:
        period = _normalize_period(row.get("record_id"))
        identity = _record_identity(row)
        if not _valid_quarter_id(period):
            results.append(_invalid_period_result(row, period))
            invalid_records.append(
                {
                    **identity,
                    "normalized_period": period,
                }
            )
            continue
        normalized_groups.setdefault(period, []).append(identity)
        results.append(
            reconcile_period(
                guard,
                period,
                row.get("checksum"),
                record=row,
            )
        )

    record_ids = [str(row.get("record_id") or "") for row in target_rows]
    duplicate_record_ids = sorted(
        record_id for record_id, count in Counter(record_ids).items() if count > 1
    )
    unexpected_record_ids = [
        _record_identity(row) for row in unexpected_rows
    ]
    missing_checksum_record_ids = sorted(
        str(row.get("record_id") or "")
        for row in target_rows
        if row.get("checksum") is None or not str(row.get("checksum")).strip()
    )

    observed_set = set(normalized_groups)
    missing_periods = [
        period for period in expected_periods if period not in observed_set
    ]
    unexpected_periods = sorted(observed_set - expected_set)
    unexpected_period_records = [
        {"period": period, **identity}
        for period in unexpected_periods
        for identity in normalized_groups[period]
    ]
    duplicate_normalized_period_ids = sorted(
        period
        for period, identities in normalized_groups.items()
        if len(identities) > 1
    )
    duplicate_normalized_period_records = [
        {
            "period": period,
            "records": normalized_groups[period],
        }
        for period in duplicate_normalized_period_ids
    ]
    invalid_period_ids = sorted(
        str(record.get("record_id") or "") for record in invalid_records
    )
    unique_normalized_period_count = len(observed_set)

    complete_results = [r for r in results if r.get("pointer_complete")]
    incomplete_results = [r for r in results if not r.get("pointer_complete")]
    verified_incomplete = sum(
        1 for r in incomplete_results if r.get("status") == _STATUS_VERIFIED
    )
    already_complete_verified = sum(
        1 for r in results if r.get("status") == _STATUS_ALREADY_COMPLETE
    )
    existing_complete_failed = len(complete_results) - already_complete_verified
    ineligible_neon_count = sum(
        1 for r in results if not r.get("neon_validation_status_eligible")
    )
    eligible_neon_count = len(results) - ineligible_neon_count

    totals = _empty_totals()
    totals.update(
        {
            "total_sec_dataset_period_records": len(results),
            "observed_record_count": len(results),
            "unique_normalized_period_count": unique_normalized_period_count,
            "expected_period_count": expected_total,
            "missing_period_count": len(missing_periods),
            "unexpected_period_count": len(unexpected_periods),
            "invalid_period_id_count": len(invalid_records),
            "duplicate_normalized_period_id_count": len(
                duplicate_normalized_period_ids
            ),
            "ineligible_neon_validation_status_count": ineligible_neon_count,
            "eligible_neon_validation_status_count": eligible_neon_count,
            "complete_pointer_records": len(complete_results),
            "incomplete_pointer_records": len(incomplete_results),
            "verified_incomplete_records": verified_incomplete,
            "mismatched_records": sum(
                1
                for r in incomplete_results
                if r.get("status") == _STATUS_MISMATCHED
            ),
            "missing_records": sum(
                1
                for r in incomplete_results
                if r.get("status") == _STATUS_MISSING
            ),
            "unable_to_verify_records": sum(
                1
                for r in incomplete_results
                if r.get("status") == _STATUS_UNABLE
            ),
            "already_complete_verified": already_complete_verified,
            "existing_complete_failed": existing_complete_failed,
            "existing_complete_preserved": len(complete_results),
            "duplicate_record_id_count": len(duplicate_record_ids),
            "unexpected_provenance_row_count": len(unexpected_rows),
            "missing_checksum_count": len(missing_checksum_record_ids),
            "pending": len(incomplete_results),
            "verified": verified_incomplete,
            "mismatched": sum(
                1
                for r in incomplete_results
                if r.get("status") == _STATUS_MISMATCHED
            ),
            "missing": sum(
                1
                for r in incomplete_results
                if r.get("status") == _STATUS_MISSING
            ),
            "unable_to_verify": sum(
                1
                for r in incomplete_results
                if r.get("status") == _STATUS_UNABLE
            ),
        }
    )

    observed = len(results)
    missing_expected_count = max(expected_total - observed, 0)
    unexpected_excess_count = max(observed - expected_total, 0)
    structural_fail = bool(
        not range_valid
        or observed != expected_total
        or unique_normalized_period_count != expected_total
        or missing_periods
        or unexpected_periods
        or invalid_records
        or duplicate_normalized_period_ids
        or duplicate_record_ids
        or unexpected_rows
        or missing_checksum_record_ids
    )
    all_accounted_for = not structural_fail

    safety_ok = (
        _self_check_verified(self_check_result)
        and _role_verified(role_result)
        and _r2_target_verified(r2_target_result)
    )

    if not safety_ok:
        overall_status = OVERALL_BLOCKED
        blocking_reason = "Read-only safety verification did not pass."
    elif not range_valid:
        overall_status = OVERALL_BLOCKED
        blocking_reason = (
            "Expected period range configuration is invalid: "
            f"{range_result['error']}"
        )
    elif structural_fail or existing_complete_failed:
        overall_status = OVERALL_FAIL
        blocking_reason = ""
    elif verified_incomplete != len(incomplete_results):
        overall_status = OVERALL_PARTIAL
        blocking_reason = ""
    elif already_complete_verified != len(complete_results):
        overall_status = OVERALL_FAIL
        blocking_reason = ""
    else:
        overall_status = OVERALL_PASS
        blocking_reason = ""

    period_coverage = {
        "result": "pass" if not structural_fail else "fail",
        "observed_record_count": observed,
        "unique_normalized_period_count": unique_normalized_period_count,
        "expected_period_count": expected_total,
        "missing_periods": missing_periods,
        "unexpected_periods": unexpected_periods,
        "invalid_period_ids": invalid_period_ids,
        "duplicate_normalized_period_ids": duplicate_normalized_period_ids,
        "unexpected_period_records": unexpected_period_records,
        "invalid_period_records": invalid_records,
        "duplicate_normalized_period_records": duplicate_normalized_period_records,
    }

    report = _report_common(
        expected_count=expected_count,
        backend_label=backend_label,
        role_result=role_result,
        r2_target_result=r2_target_result,
        self_check_result=self_check_result,
        commit_sha=commit_sha,
        run_id=run_id,
        expected_period_start=expected_period_start,
        expected_period_end=expected_period_end,
    )
    report.update(
        {
            "expected_period_count": expected_total,
            "expected_provenance_count": expected_total,
            "total_expected": expected_total,
            "observed_provenance_count": observed,
            "observed_record_count": observed,
            "total_observed": observed,
            "unique_normalized_period_count": unique_normalized_period_count,
            "missing_periods": missing_periods,
            "unexpected_periods": unexpected_periods,
            "invalid_period_ids": invalid_period_ids,
            "duplicate_normalized_period_ids": duplicate_normalized_period_ids,
            "unexpected_period_records": unexpected_period_records,
            "invalid_period_records": invalid_records,
            "duplicate_normalized_period_records": duplicate_normalized_period_records,
            "period_coverage": period_coverage,
            "accounting": {
                "all_accounted_for": all_accounted_for,
                "missing_expected_count": missing_expected_count,
                "unexpected_excess_count": unexpected_excess_count,
                "duplicate_record_ids": duplicate_record_ids,
                "unexpected_record_ids": unexpected_record_ids,
                "missing_checksum_record_ids": missing_checksum_record_ids,
                "missing_periods": missing_periods,
                "unexpected_periods": unexpected_periods,
                "invalid_period_ids": invalid_period_ids,
                "duplicate_normalized_period_ids": duplicate_normalized_period_ids,
            },
            "unexpected_provenance_rows": unexpected_record_ids,
            "totals": totals,
            "overall_status": overall_status,
            "blocking_reason": blocking_reason,
            "periods": results,
        }
    )
    return report


def build_report(
    database_url: str,
    archive_backend: Any,
    periods: list[str] | None = None,
    backend_label: str = "",
    expected_count: int = DEFAULT_EXPECTED_PERIOD_COUNT,
    expected_period_start: str = DEFAULT_EXPECTED_PERIOD_START,
    expected_period_end: str = DEFAULT_EXPECTED_PERIOD_END,
    role_result: dict[str, Any] | None = None,
    r2_target_result: dict[str, Any] | None = None,
    self_check_result: dict[str, Any] | None = None,
    commit_sha: str = "",
    run_id: str = "",
) -> dict[str, Any]:
    """Build the full read-only report without changing any state."""
    rows = load_provenance_rows(database_url, periods)
    prepared_role = dict(role_result) if role_result is not None else None
    if prepared_role is not None:
        prepared_role["select_access_verified"] = True

    return build_report_from_rows(
        rows,
        archive_backend,
        backend_label=backend_label,
        expected_count=expected_count,
        expected_period_start=expected_period_start,
        expected_period_end=expected_period_end,
        role_result=prepared_role,
        r2_target_result=r2_target_result,
        self_check_result=self_check_result,
        commit_sha=commit_sha,
        run_id=run_id,
    )


def _write_report(path: Path, report: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)


def main(args: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Read-only reconciliation report for SEC dataset-period provenance "
            "pointers. This tool never writes to the database or archive."
        )
    )
    parser.add_argument(
        "--database-url",
        default="",
        help="Optional database URL override. Must equal DATABASE_READ_ONLY_URL.",
    )
    parser.add_argument(
        "--periods",
        default="",
        help="Comma-separated periods to inspect (default: all SEC dataset periods).",
    )
    parser.add_argument(
        "--expected-count",
        type=int,
        default=DEFAULT_EXPECTED_PERIOD_COUNT,
        help="Expected number of SEC dataset-period provenance records.",
    )
    parser.add_argument(
        "--expected-start",
        default=DEFAULT_EXPECTED_PERIOD_START,
        help=(
            "First expected SEC dataset period (production default: 2006-Q1). "
            "Must form a valid quarter range with --expected-end."
        ),
    )
    parser.add_argument(
        "--expected-end",
        default=DEFAULT_EXPECTED_PERIOD_END,
        help=(
            "Last expected SEC dataset period (production default: 2026-Q3). "
            "Must form a valid quarter range with --expected-start."
        ),
    )
    parser.add_argument(
        "--commit-sha",
        default="",
        help="Repository commit SHA for the report.",
    )
    parser.add_argument(
        "--run-id",
        default="",
        help="Workflow run ID for the report.",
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
    parser.add_argument(
        "--self-check",
        action="store_true",
        help="Only prove the read-only database and archive guards block writes.",
    )
    parsed = parser.parse_args(args)

    if parsed.self_check:
        result = run_self_check()
        if result["result"] != "PASS":
            print("FAIL: read-only self-check failed.", file=sys.stderr)
            return 1
        print("PASS: read-only archive and database guards block write operations.")
        return 0

    self_check_result = run_self_check()
    if self_check_result["result"] != "PASS":
        print("ERROR: Read-only self-check failed. Stopping before any access.", file=sys.stderr)
        return 1

    commit_sha = (
        parsed.commit_sha.strip()
        or os.environ.get("REPOSITORY_COMMIT_SHA", "").strip()
        or os.environ.get("GITHUB_SHA", "").strip()
        or "unknown"
    )
    run_id = (
        parsed.run_id.strip()
        or os.environ.get("WORKFLOW_RUN_ID", "").strip()
        or os.environ.get("GITHUB_RUN_ID", "").strip()
        or "local"
    )
    output_path = Path(parsed.json_output)
    expected_start = parsed.expected_start
    expected_end = parsed.expected_end
    expected_count = parsed.expected_count

    range_result = validate_expected_period_range(
        expected_start, expected_end, expected_count
    )
    if range_result["result"] != "verified":
        report = build_blocked_report(
            "Expected period range configuration is invalid: "
            f"{range_result['error']}",
            expected_count=expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print(
            "ERROR: Expected period range configuration is invalid: "
            f"{range_result['error']}",
            file=sys.stderr,
        )
        return 1

    try:
        periods = _parse_periods(parsed.periods)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    try:
        preflight_check()
    except ReadOnlyPreflightError as exc:
        report = build_blocked_report(
            _sanitize_error(exc),
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            r2_target_result=validate_r2_target(),
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print(f"ERROR: Read-only preflight failed: {_sanitize_error(exc)}", file=sys.stderr)
        return 1

    r2_target_result = validate_r2_target()
    if r2_target_result["result"] != "verified":
        report = build_blocked_report(
            "R2 bucket or endpoint does not match the approved production target.",
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print("ERROR: R2 target verification failed.", file=sys.stderr)
        return 1

    database_url = os.environ.get("DATABASE_READ_ONLY_URL", "").strip()
    override = parsed.database_url.strip()
    if override and override != database_url:
        report = build_blocked_report(
            "Database URL override does not match DATABASE_READ_ONLY_URL.",
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print(
            "ERROR: Database URL override does not match DATABASE_READ_ONLY_URL.",
            file=sys.stderr,
        )
        return 1
    if not database_url:
        report = build_blocked_report(
            "DATABASE_READ_ONLY_URL is required.",
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print("ERROR: DATABASE_READ_ONLY_URL is required.", file=sys.stderr)
        return 1

    try:
        role_result = verify_read_only_database_role(database_url)
    except ReadOnlyDatabaseRoleError as exc:
        safe_error = _sanitize_error(exc)
        report = build_blocked_report(
            f"Read-only database role verification failed: {safe_error}",
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            role_result={"result": "failed", "error": safe_error},
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print(
            f"ERROR: Read-only database role verification failed: {safe_error}",
            file=sys.stderr,
        )
        return 1

    role_result = dict(role_result)
    role_result["result"] = "verified"

    ro_key = os.environ.get("R2_READ_ONLY_ACCESS_KEY_ID", "").strip()
    ro_secret = os.environ.get("R2_READ_ONLY_SECRET_ACCESS_KEY", "").strip()
    if not ro_key or not ro_secret:
        report = build_blocked_report(
            "Read-only R2 credential pair is missing.",
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            role_result=role_result,
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print("ERROR: Read-only R2 credential pair is missing.", file=sys.stderr)
        return 1

    from scripts.verify_ingestion import build_archive_backend

    # Map the validated read-only credentials into the environment only while
    # the backend is built, then restore the original environment.
    temporary_env_keys = (
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "DATABASE_URL",
    )
    saved_env = {key: os.environ.get(key) for key in temporary_env_keys}
    archive_backend = None
    backend_error: Exception | None = None
    try:
        os.environ["AWS_ACCESS_KEY_ID"] = ro_key
        os.environ["AWS_SECRET_ACCESS_KEY"] = ro_secret
        os.environ["DATABASE_URL"] = database_url
        archive_backend = build_archive_backend()
    except Exception as exc:
        backend_error = exc
    finally:
        for key, value in saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    if backend_error is not None or archive_backend is None:
        safe_error = _sanitize_error(backend_error or RuntimeError("Unknown archive error"))
        report = build_blocked_report(
            f"Archive backend configuration failed: {safe_error}",
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            role_result=role_result,
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print(f"ERROR: Archive backend configuration failed: {safe_error}", file=sys.stderr)
        return 1

    backend_label = type(archive_backend).__name__
    try:
        report = build_report(
            database_url,
            archive_backend,
            periods,
            backend_label=backend_label,
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            role_result=role_result,
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
    except Exception as exc:
        safe_error = _sanitize_error(exc)
        failed_role = dict(role_result)
        failed_role["select_access_verified"] = False
        report = build_blocked_report(
            f"Reconciliation could not read provenance: {safe_error}",
            expected_count=parsed.expected_count,
            expected_period_start=expected_start,
            expected_period_end=expected_end,
            backend_label=backend_label,
            role_result=failed_role,
            r2_target_result=r2_target_result,
            self_check_result=self_check_result,
            commit_sha=commit_sha,
            run_id=run_id,
        )
        _write_report(output_path, report)
        print(f"ERROR: Reconciliation could not read provenance: {safe_error}", file=sys.stderr)
        return 1

    _write_report(output_path, report)

    totals = report["totals"]
    print("ARCHIVE POINTER RECONCILIATION (READ-ONLY)\n")
    print(f"Overall status:                 {report['overall_status']}")
    print(f"Archive backend:                {backend_label}")
    print(f"Expected provenance records:    {report['expected_provenance_count']}")
    print(f"Observed provenance records:    {report['observed_provenance_count']}")
    print(f"Complete pointer records:       {totals['complete_pointer_records']}")
    print(f"Incomplete pointer records:     {totals['incomplete_pointer_records']}")
    print(f"Verified incomplete records:    {totals['verified_incomplete_records']}")
    print(f"Mismatched records:             {totals['mismatched_records']}")
    print(f"Missing records:                {totals['missing_records']}")
    print(f"Unable to verify:               {totals['unable_to_verify_records']}")
    print(f"Already complete verified:      {totals['already_complete_verified']}")
    print(f"Existing complete failed:       {totals['existing_complete_failed']}")
    print(f"Existing complete preserved:    {totals['existing_complete_preserved']}")
    print(f"Duplicate record IDs:           {totals['duplicate_record_id_count']}")
    print(f"Unexpected provenance rows:     {totals['unexpected_provenance_row_count']}")
    print(f"Missing checksums:              {totals['missing_checksum_count']}")
    print(f"\nMachine-readable report: {output_path}")
    print("No database row and no archive object was changed.")

    for item in report["periods"]:
        if item["status"] not in {_STATUS_VERIFIED, _STATUS_ALREADY_COMPLETE}:
            print(
                f"  {item['record_id']}: {item['status']} - {item['detail']}"
            )

    return 0 if report["overall_status"] == OVERALL_PASS else 1


if __name__ == "__main__":
    sys.exit(main())
