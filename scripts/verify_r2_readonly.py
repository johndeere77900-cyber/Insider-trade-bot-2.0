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
import weakref
import zipfile
import zlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

_QUARTER_PERIOD_PATTERN = re.compile(r"^\d{4}-Q[1-4]$")
_SHA256_HEX_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_DEFAULT_PERIODS = "2006-Q1,2026-Q1"

_READ_OPERATIONS = (
    "exists",
    "metadata",
    "get",
    "get_incomplete_zip",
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
    "_backend",
    "backend",
    "_archive",
    "archive",
    "archive_backend",
    "_archive_backend",
    "_backends",
)


class ArchiveWriteBlockedError(Exception):
    """Raised when code tries to reach a write-capable archive operation."""


# The underlying backend is kept in a module-level weak-key registry keyed by
# the wrapper instance. It is deliberately NOT stored as an ordinary public or
# private instance attribute, so it cannot be reached through ``guard._backend``
# or any other normal attribute lookup. Python object encapsulation is not a
# security boundary against arbitrary introspection; this is defense in depth
# only and the workflow must also use read-only credentials or permissions.
_BACKEND_REGISTRY: "weakref.WeakKeyDictionary[Any, Any]" = weakref.WeakKeyDictionary()


def _backend_of(guard: Any) -> Any:
    return _BACKEND_REGISTRY[guard]


class ReadOnlyArchive:
    """Expose only the approved read operations of an archive backend.

    Composition is explicit: each approved operation is a method that delegates
    to the underlying backend. There is no generic forwarding of arbitrary
    attributes, and the backend itself is not an instance attribute.
    """

    __slots__ = ("__weakref__", "__dict__")

    def __init__(self, backend: Any) -> None:
        _BACKEND_REGISTRY[self] = backend

    def __setattr__(self, name: str, value: Any) -> None:
        raise ArchiveWriteBlockedError(
            f"Cannot set attribute '{name}': this wrapper is read-only."
        )

    def exists(self, period: str) -> bool:
        return _backend_of(self).exists(period)

    def is_incomplete(self, period: str) -> bool:
        backend = _backend_of(self)
        checker = getattr(backend, "is_incomplete", None)
        if callable(checker):
            return bool(checker(period))
        return False

    def metadata(self, period: str) -> Any:
        return _backend_of(self).metadata(period)

    def get(self, period: str) -> bytes:
        return _backend_of(self).get(period)

    def get_incomplete_zip(self, period: str) -> bytes:
        return _backend_of(self).get_incomplete_zip(period)

    def checksum(self, period: str) -> str:
        return _backend_of(self).checksum(period)

    def list(self) -> list[str]:
        return _backend_of(self).list()

    def zip_object_key(self, period: str) -> str | None:
        backend = _backend_of(self)
        getter = getattr(backend, "zip_object_key", None)
        if callable(getter):
            return getter(period)
        return f"sec-archives/{str(period).strip().upper()}.zip"

    def manifest_object_key(self, period: str) -> str | None:
        backend = _backend_of(self)
        getter = getattr(backend, "manifest_object_key", None)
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


def verify_period(
    guard: ReadOnlyArchive, period: str, database_url: str | None = None
) -> dict[str, Any]:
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
        "manifest_verified": False,
        "zip_verified": False,
        "provenance_result": "not_run",
        "provenance_verified": False,
        "provenance_record_count": 0,
        "provenance_checksum": None,
        "neon_checksum": None,
        "provenance_error": "",
        "result": "failed",
        "error": "",
    }

    try:
        meta = verify_archive_period(period, guard)
        entry["manifest_verified"] = True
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

    entry["zip_verified"] = bool(
        entry["checksum_verified"]
        and entry["size_verified"]
        and entry["crc_valid"]
        and entry["zip_entry_count"]
    )

    if not entry["zip_verified"]:
        entry["error"] = "Checksum, size or ZIP validation did not pass."
        return entry

    norm_db_url = database_url.strip() if isinstance(database_url, str) else database_url
    if not norm_db_url:
        message = "database_url is required for Neon provenance verification."
        entry["provenance_result"] = "failed"
        entry["provenance_verified"] = False
        entry["provenance_error"] = message
        entry["error"] = message
        entry["result"] = "failed"
        return entry

    manifest_sha = entry["manifest_sha256"]
    actual_sha = hashlib.sha256(zip_bytes).hexdigest()
    try:
        prov = _verify_neon_provenance(
            norm_db_url, period, actual_sha, manifest_sha, guard
        )
    except Exception as exc:  # fail closed on any unexpected error
        prov = {
            "provenance_result": "failed",
            "provenance_verified": False,
            "provenance_record_count": entry.get("provenance_record_count", 0),
            "provenance_checksum": None,
            "neon_checksum": None,
            "provenance_error": f"{type(exc).__name__}: {exc}",
        }
    entry.update(prov)
    if prov.get("provenance_result") != "verified" or not prov.get("provenance_verified"):
        entry["error"] = prov.get("provenance_error") or entry["error"]
        entry["result"] = "failed"
        return entry

    entry["result"] = "verified"
    return entry


def _database_connection(database_url: str) -> Any:
    from database import connection as _dc

    return _dc.connect(database_url)


def _is_postgresql(database_url: str) -> bool:
    try:
        from database.connection import is_postgresql_url

        return bool(is_postgresql_url(database_url))
    except Exception:
        return "postgres" in str(database_url).lower()


def ensure_readonly_session(connection: Any, database_url: str = "") -> bool:
    """Enforce and verify a read-only database session."""

    if _is_postgresql(database_url):
        connection.execute("SET default_transaction_read_only = on")
        try:
            connection.commit()
        except Exception:
            pass
        row = connection.execute(
            "SHOW default_transaction_read_only"
        ).fetchone()
        value = row[0] if row is not None else None
        if str(value).strip().lower() != "on":
            raise RuntimeError("Database session is not read-only")
    return True


def is_session_readonly(connection: Any, database_url: str = "") -> bool:
    try:
        ensure_readonly_session(connection, database_url)
        return True
    except Exception:
        return False


class ReadOnlyDatabaseRoleError(RuntimeError):
    """Raised when the database role is not provably read-only.

    This error is fatal. A caller must abort, not continue with a warning.
    """


# The only database role allowed to run this verification.
EXPECTED_READ_ONLY_ROLE = "sec_archive_verify_ro"

# Privileges that would let the role change production data or schema.
_BLOCKED_PRIVILEGES = ("INSERT", "UPDATE", "DELETE", "TRUNCATE")

_NON_SYSTEM_SCHEMA_SQL = (
    "n.nspname NOT IN ('pg_catalog', 'information_schema') "
    "AND n.nspname NOT LIKE 'pg\\_%'"
)

_TABLE_PRIVILEGE_QUERY = f"""
SELECT n.nspname, c.relname,
       has_table_privilege(c.oid, 'INSERT') AS can_insert,
       has_table_privilege(c.oid, 'UPDATE') AS can_update,
       has_table_privilege(c.oid, 'DELETE') AS can_delete,
       has_table_privilege(c.oid, 'TRUNCATE') AS can_truncate
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f')
  AND {_NON_SYSTEM_SCHEMA_SQL}
ORDER BY 1, 2
"""

_COLUMN_PRIVILEGE_QUERY = f"""
SELECT n.nspname, c.relname, a.attname, p.priv
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN (VALUES ('INSERT'), ('UPDATE')) AS p(priv)
WHERE a.attnum > 0
  AND NOT a.attisdropped
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
  AND {_NON_SYSTEM_SCHEMA_SQL}
  AND has_column_privilege(c.oid, a.attnum, p.priv)
ORDER BY 1, 2, 3, 4
"""

_SCHEMA_CREATE_QUERY = f"""
SELECT n.nspname
FROM pg_namespace n
WHERE {_NON_SYSTEM_SCHEMA_SQL}
  AND has_schema_privilege(n.oid, 'CREATE')
ORDER BY 1
"""

_DATABASE_CREATE_QUERY = (
    "SELECT has_database_privilege(current_user, current_database(), 'CREATE')"
)

# Column names of the blocked table privileges, in query order.
_TABLE_PRIVILEGE_COLUMNS = (
    ("can_insert", "INSERT"),
    ("can_update", "UPDATE"),
    ("can_delete", "DELETE"),
    ("can_truncate", "TRUNCATE"),
)

# Every membership of current_user is rejected: a member role can inherit the
# granted role's privileges and can switch to it with SET ROLE.
_ROLE_MEMBERSHIP_QUERY = """
SELECT granted.rolname, membership.admin_option
FROM pg_auth_members AS membership
JOIN pg_roles AS granted ON granted.oid = membership.roleid
JOIN pg_roles AS member ON member.oid = membership.member
WHERE member.rolname = current_user
ORDER BY 1
"""


def _fetch_scalar(connection: Any, sql: str) -> Any:
    row = connection.execute(sql).fetchone()
    if row is None:
        return None
    return _row_value(row, "", 0)


def _fetch_current_user(connection: Any) -> str:
    value = _fetch_scalar(connection, "SELECT current_user")
    return str(value or "").strip()


def _fetch_role_attributes(connection: Any) -> tuple[bool, bool, bool, bool]:
    row = connection.execute(
        "SELECT rolsuper, rolcreaterole, rolcreatedb, rolbypassrls "
        "FROM pg_roles WHERE rolname = current_user"
    ).fetchone()
    if row is None:
        raise ReadOnlyDatabaseRoleError(
            "The current database role is not present in pg_roles."
        )
    return tuple(  # type: ignore[return-value]
        bool(_row_value(row, name, index))
        for index, name in enumerate(
            ("rolsuper", "rolcreaterole", "rolcreatedb", "rolbypassrls")
        )
    )


def _apply_and_verify_transaction_read_only(connection: Any) -> bool:
    connection.execute("SET default_transaction_read_only = on")
    connection.commit()
    value = _fetch_scalar(connection, "SHOW transaction_read_only")
    if str(value or "").strip().lower() != "on":
        raise ReadOnlyDatabaseRoleError(
            "transaction_read_only is not ON. The session is not read-only."
        )
    return True


def _fetch_write_privileges(connection: Any) -> list[str]:
    """Return every table or column write privilege held by the role."""

    found: list[str] = []
    for row in connection.execute(_TABLE_PRIVILEGE_QUERY).fetchall():
        schema = str(_row_value(row, "nspname", 0) or "")
        table = str(_row_value(row, "relname", 1) or "")
        for index, (column, privilege) in enumerate(_TABLE_PRIVILEGE_COLUMNS, start=2):
            if _row_value(row, column, index):
                found.append(f"{schema}.{table}:{privilege}")
    for row in connection.execute(_COLUMN_PRIVILEGE_QUERY).fetchall():
        schema = str(_row_value(row, "nspname", 0) or "")
        table = str(_row_value(row, "relname", 1) or "")
        column = str(_row_value(row, "attname", 2) or "")
        privilege = str(_row_value(row, "priv", 3) or "")
        found.append(f"{schema}.{table}.{column}:{privilege}")
    return sorted(set(found))


def _fetch_create_privileges(connection: Any) -> list[str]:
    """Return schema and database CREATE privileges held by the role."""

    found: list[str] = []
    for row in connection.execute(_SCHEMA_CREATE_QUERY).fetchall():
        schema = str(_row_value(row, "nspname", 0) or "")
        found.append(f"schema {schema}:CREATE")
    if _fetch_scalar(connection, _DATABASE_CREATE_QUERY):
        found.append("database:CREATE")
    return found


def _fetch_role_memberships(connection: Any) -> list[str]:
    """Return memberships of the role that allow inheritance or SET ROLE."""

    try:
        rows = connection.execute(_ROLE_MEMBERSHIP_QUERY).fetchall()
    except Exception as exc:
        raise ReadOnlyDatabaseRoleError(
            "Could not read role memberships from pg_auth_members: "
            f"{type(exc).__name__}."
        ) from None
    found: list[str] = []
    for row in rows:
        granted = str(_row_value(row, "rolname", 0) or "unknown")
        admin = bool(_row_value(row, "admin_option", 1))
        suffix = ":ADMIN" if admin else ""
        found.append(f"{granted}{suffix}")
    return sorted(set(found))


def _count_checked_objects(connection: Any) -> int:
    row = connection.execute(
        "SELECT count(*) FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') "
        f"AND {_NON_SYSTEM_SCHEMA_SQL}"
    ).fetchone()
    try:
        return int(_row_value(row, "count", 0) or 0)
    except (TypeError, ValueError):
        return 0


def verify_read_only_database_role(
    database_url: str, connection: Any = None
) -> dict[str, Any]:
    """Verify the database role is the expected restricted read-only role.

    The connection is opened from ``database_url``, which the caller must take
    from ``DATABASE_READ_ONLY_URL``. Any failed check raises
    ``ReadOnlyDatabaseRoleError``: callers must abort. The returned mapping
    holds non-secret verification metadata only.
    """

    url = str(database_url or "").strip()
    if not url:
        raise ReadOnlyDatabaseRoleError(
            "DATABASE_READ_ONLY_URL is required for role verification."
        )
    if not _is_postgresql(url):
        raise ReadOnlyDatabaseRoleError(
            "Database role verification requires a PostgreSQL read-only URL."
        )

    owns_connection = connection is None
    if owns_connection:
        try:
            connection = _database_connection(url)
        except Exception as exc:
            raise ReadOnlyDatabaseRoleError(
                f"Could not connect to the read-only database: {type(exc).__name__}."
            ) from None

    try:
        current_user = _fetch_current_user(connection)
        if current_user != EXPECTED_READ_ONLY_ROLE:
            raise ReadOnlyDatabaseRoleError(
                f"current_user is '{current_user or 'unknown'}', not "
                f"'{EXPECTED_READ_ONLY_ROLE}'."
            )

        superuser, create_role, create_db, bypass_rls = _fetch_role_attributes(
            connection
        )
        blocked_attributes = [
            name
            for name, value in (
                ("rolsuper", superuser),
                ("rolcreaterole", create_role),
                ("rolcreatedb", create_db),
                ("rolbypassrls", bypass_rls),
            )
            if value
        ]
        if blocked_attributes:
            raise ReadOnlyDatabaseRoleError(
                "Role has forbidden attributes: "
                + ", ".join(blocked_attributes)
                + "."
            )

        memberships = _fetch_role_memberships(connection)
        if memberships:
            raise ReadOnlyDatabaseRoleError(
                "Role is a member of another role, which permits inherited "
                "privileges or SET ROLE: "
                + ", ".join(memberships[:10])
                + "."
            )

        write_privileges = _fetch_write_privileges(connection)
        if write_privileges:
            raise ReadOnlyDatabaseRoleError(
                "Role holds write privileges: "
                + ", ".join(write_privileges[:10])
                + "."
            )

        create_privileges = _fetch_create_privileges(connection)
        if create_privileges:
            raise ReadOnlyDatabaseRoleError(
                "Role can create schema objects: "
                + ", ".join(create_privileges[:10])
                + "."
            )

        _apply_and_verify_transaction_read_only(connection)
        objects_checked = _count_checked_objects(connection)
    finally:
        if owns_connection:
            try:
                connection.close()
            except Exception:
                pass

    return {
        "database_role": EXPECTED_READ_ONLY_ROLE,
        "database_role_verified": True,
        "database_role_restricted_permissions": True,
        "database_role_objects_checked": objects_checked,
        "database_role_privileges_checked": list(_BLOCKED_PRIVILEGES),
        "database_role_memberships_verified": True,
        "postgres_transaction_read_only_verified": True,
    }


def verify_write_database_identity(
    database_url: str,
    connection: Any = None,
    *,
    expected_database: str | None = None,
    expected_role: str | None = None,
    required_tables: Sequence[str] = (
        "provenance",
        "insider_transactions",
        "ingestion_state",
    ),
) -> dict[str, Any]:
    """Verify the target database identity before a potential write.

    Confirms the database name, role, schema and expected tables. Rejects
    unexpected identities. Returns non-secret metadata only.
    """
    from database.connection import is_postgresql_url

    url = str(database_url or "").strip()
    if not url:
        raise ReadOnlyDatabaseRoleError("database_url is required for identity verification.")

    owns_connection = connection is None
    if owns_connection:
        try:
            connection = _database_connection(url)
        except Exception as exc:
            raise ReadOnlyDatabaseRoleError(
                f"Could not connect to the database: {type(exc).__name__}."
            ) from None

    try:
        is_pg = is_postgresql_url(url)
        if is_pg:
            db_name = str(_fetch_scalar(connection, "SELECT current_database()") or "")
            current_user = _fetch_current_user(connection)
            schema = "public"
            # Expected tables check.
            table_rows = connection.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = %s",
                (schema,),
            ).fetchall()
            present = {str(_row_value(r, "table_name", 0) or "") for r in table_rows}
        else:
            db_name = url
            current_user = "sqlite"
            schema = "main"
            table_rows = connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            present = {str(_row_value(r, "name", 0) or "") for r in table_rows}

        if expected_database and is_pg and db_name != expected_database:
            raise ReadOnlyDatabaseRoleError(
                f"Unexpected database '{db_name}'; expected '{expected_database}'."
            )
        if expected_role and current_user != expected_role:
            raise ReadOnlyDatabaseRoleError(
                f"Unexpected database role '{current_user}'; expected '{expected_role}'."
            )
        # Reject the read-only role in write mode.
        if current_user == EXPECTED_READ_ONLY_ROLE:
            raise ReadOnlyDatabaseRoleError(
                "The write path is using the read-only role; refusing."
            )
        missing = [t for t in required_tables if t not in present]
        if missing:
            raise ReadOnlyDatabaseRoleError(
                "Required tables are missing: " + ", ".join(missing) + "."
            )
    finally:
        if owns_connection:
            try:
                connection.close()
            except Exception:
                pass

    return {
        "database_name": db_name,
        "database_role": current_user,
        "database_schema": schema,
        "required_tables_present": [t for t in required_tables if t in present],
        "identity_verified": True,
    }


def _row_value(row: Any, column: str, index: int) -> Any:
    try:
        from storage.repository import _row_value as _rv

        return _rv(row, column, index)
    except Exception:
        try:
            return row[column]
        except Exception:
            try:
                return row[index]
            except Exception:
                return None


def fetch_neon_provenance(
    database_url: str, period: str
) -> list[dict[str, Any]]:
    """Read the dataset_period provenance rows for a period (read-only)."""

    norm_period = str(period).strip().upper()
    if not str(database_url or "").strip():
        raise ValueError("database_url is required")
    placeholder = "%s" if _is_postgresql(database_url) else "?"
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
    query = (
        f"SELECT {', '.join(columns)} FROM provenance "
        f"WHERE record_type = {placeholder} "
        f"AND record_id = {placeholder} "
        f"AND source = {placeholder}"
    )

    conn = _database_connection(database_url)
    try:
        ensure_readonly_session(conn, database_url)
        cursor = conn.execute(
            query, ("dataset_period", norm_period, "SEC")
        )
        rows = cursor.fetchall()
        return [
            {
                column: _row_value(row, column, index)
                for index, column in enumerate(columns)
            }
            for row in rows
        ]
    finally:
        try:
            conn.close()
        except Exception:
            pass


# Compatibility aliases for tests and callers.
fetch_provenance_records = fetch_neon_provenance
get_neon_provenance = fetch_neon_provenance
get_provenance_records = fetch_neon_provenance


def _verify_neon_provenance(
    database_url: str,
    period: str,
    actual_sha256: str,
    manifest_sha256: str,
    guard: Any = None,
) -> dict[str, Any]:
    """Verify Neon provenance for one period against the actual ZIP."""

    result = {
        "provenance_result": "failed",
        "provenance_verified": False,
        "provenance_record_count": 0,
        "provenance_checksum": None,
        "neon_checksum": None,
        "provenance_error": "",
    }

    norm_url = database_url.strip() if isinstance(database_url, str) else database_url
    if not norm_url:
        result["provenance_error"] = "database_url is required for Neon provenance verification."
        return result
    database_url = norm_url

    try:
        rows = fetch_neon_provenance(database_url, period)
    except Exception as exc:
        result["provenance_error"] = f"{type(exc).__name__}: {exc}"
        return result

    result["provenance_record_count"] = len(rows)

    if len(rows) == 0:
        result["provenance_error"] = "Missing Neon provenance record."
        return result
    if len(rows) > 1:
        result["provenance_error"] = "Duplicate Neon provenance records."
        return result

    checksum = rows[0].get("checksum")
    if checksum is None or not str(checksum).strip():
        result["provenance_error"] = "Neon provenance checksum is missing or empty."
        return result

    neon_checksum = str(checksum).strip().lower()
    if not _SHA256_HEX_PATTERN.fullmatch(neon_checksum):
        result["provenance_error"] = "Neon provenance checksum is invalid."
        return result

    result["provenance_checksum"] = neon_checksum
    result["neon_checksum"] = neon_checksum

    norm_manifest = str(manifest_sha256 or "").strip().lower()
    if norm_manifest and norm_manifest != actual_sha256:
        result["provenance_error"] = (
            "Manifest SHA-256 does not match actual ZIP SHA-256."
        )
        return result
    if neon_checksum != actual_sha256:
        result["provenance_error"] = (
            "Neon provenance checksum does not match actual ZIP SHA-256."
        )
        return result

    result["provenance_result"] = "verified"
    result["provenance_verified"] = True
    return result


def verify_neon_provenance(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Flexible wrapper for Neon provenance verification."""

    database_url = kwargs.get("database_url", kwargs.get("db_url"))
    period = kwargs.get("period")
    guard = kwargs.get(
        "guard", kwargs.get("archive", kwargs.get("archive_backend"))
    )

    for arg in args:
        if isinstance(arg, str):
            if database_url is None and (
                "://" in arg
                or arg.startswith("sqlite")
                or arg.startswith("postgres")
            ):
                database_url = arg
            elif period is None:
                period = arg
        else:
            if guard is None and hasattr(arg, "exists") and hasattr(arg, "get"):
                guard = arg
            elif database_url is None and isinstance(arg, str):
                database_url = arg

    norm_period = str(period).strip().upper() if period is not None else ""
    result = {
        "period": norm_period,
        "result": "failed",
        "verified": False,
        "record_count": 0,
        "checksum": None,
        "neon_checksum": None,
        "error": "",
    }

    if isinstance(database_url, str):
        database_url = database_url.strip()
    if not database_url or not norm_period:
        result["error"] = "database_url and period are required"
        return result

    try:
        rows = fetch_neon_provenance(database_url, norm_period)
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        return result

    result["record_count"] = len(rows)

    if len(rows) == 0:
        result["error"] = "Missing Neon provenance record."
        return result
    if len(rows) > 1:
        result["error"] = "Duplicate Neon provenance records."
        return result

    checksum = rows[0].get("checksum")
    if checksum is None or not str(checksum).strip():
        result["error"] = "Neon provenance checksum is missing or empty."
        return result

    neon_checksum = str(checksum).strip().lower()
    if not _SHA256_HEX_PATTERN.fullmatch(neon_checksum):
        result["error"] = "Neon provenance checksum is invalid."
        return result

    result["checksum"] = neon_checksum
    result["neon_checksum"] = neon_checksum

    if guard is not None:
        try:
            meta = guard.metadata(norm_period)
            zip_bytes = guard.get(norm_period)
        except Exception as exc:
            result["error"] = f"Archive read failed: {type(exc).__name__}: {exc}"
            return result
        actual_sha = hashlib.sha256(zip_bytes).hexdigest()
        manifest_sha = str(getattr(meta, "sha256", "") or "").strip().lower()
        if manifest_sha != actual_sha:
            result["error"] = "Manifest SHA-256 does not match actual ZIP SHA-256."
            return result
        if neon_checksum != actual_sha:
            result["error"] = "Neon provenance checksum does not match actual ZIP SHA-256."
            return result
        declared = getattr(meta, "file_size_bytes", None)
        if declared != len(zip_bytes):
            result["error"] = "Declared ZIP size does not match actual ZIP size."
            return result
        try:
            with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
                if zf.testzip() is not None:
                    result["error"] = "ZIP CRC check failed."
                    return result
        except Exception as exc:
            result["error"] = f"ZIP validation failed: {exc}"
            return result

    result["result"] = "verified"
    result["verified"] = True
    return result


verify_provenance = verify_neon_provenance
check_neon_provenance = verify_neon_provenance
check_provenance = verify_neon_provenance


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
        reference_period = get_latest_authoritative_sec_period(
            database_url, guard, initialize_schema=False
        )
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


def _source(env=None, source=None):
    if source is not None:
        return source
    if env is not None:
        return env
    return os.environ


def _norm_key(value):
    return str(value or "").strip()


class ReadOnlyPreflightError(RuntimeError):
    """Raised when fail-closed read-only preflight validation fails."""


def resolve_r2_credential_mode(env=None, source=None):
    """Resolve the R2 credential mode from actual credential presence.

    Environment labels such as ``R2_CREDENTIAL_MODE`` or ``R2_READ_ONLY_PAIR``
    are never trusted as proof of credential availability or permissions.
    Only the exact read-only credential pair is accepted. A complete legacy
    write-capable pair is reported so callers can reject it; it is never
    selected for a run.

    Returns one of: configured_read_only_credential_pair,
    write_capable_fallback, unavailable.
    """
    s = _source(env, source)
    # Read-only credentials (never trust labels; require both halves).
    ro_key = _norm_key(s.get("R2_READ_ONLY_ACCESS_KEY_ID", "") if hasattr(s, "get") else "")
    ro_secret = _norm_key(s.get("R2_READ_ONLY_SECRET_ACCESS_KEY", "") if hasattr(s, "get") else "")
    if ro_key and ro_secret:
        return "configured_read_only_credential_pair"
    if ro_key or ro_secret:
        return "unavailable"

    # Legacy write-capable credentials. Detected only so preflight can reject
    # them; they are never used as a fallback.
    fb_key = _norm_key(s.get("R2_ACCESS_KEY_ID", "") if hasattr(s, "get") else "")
    fb_secret = _norm_key(s.get("R2_SECRET_ACCESS_KEY", "") if hasattr(s, "get") else "")
    if not fb_key:
        fb_key = _norm_key(s.get("AWS_ACCESS_KEY_ID", "") if hasattr(s, "get") else "")
    if not fb_secret:
        fb_secret = _norm_key(s.get("AWS_SECRET_ACCESS_KEY", "") if hasattr(s, "get") else "")
    if fb_key and fb_secret:
        return "write_capable_fallback"
    return "unavailable"


def preflight_check(env=None, source=None, mode: str = "readonly") -> dict[str, str]:
    """Fail-closed validation of read-only R2 and database configuration.

    Returns only non-secret metadata. Secret values are never included in the
    returned mapping or in any error message.
    """
    s = _source(env, source)

    def _get(name: str) -> str:
        return _norm_key(s.get(name, "") if hasattr(s, "get") else "")

    ro_key = _get("R2_READ_ONLY_ACCESS_KEY_ID")
    ro_secret = _get("R2_READ_ONLY_SECRET_ACCESS_KEY")
    if not ro_key and not ro_secret:
        raise ReadOnlyPreflightError(
            "R2_READ_ONLY_ACCESS_KEY_ID and R2_READ_ONLY_SECRET_ACCESS_KEY "
            "are required. Write-capable fallback credentials are not allowed."
        )
    if not ro_key:
        raise ReadOnlyPreflightError("R2_READ_ONLY_ACCESS_KEY_ID is required.")
    if not ro_secret:
        raise ReadOnlyPreflightError(
            "R2_READ_ONLY_SECRET_ACCESS_KEY is required."
        )

    # Reject legacy or AWS SDK credentials that do not match the read-only
    # pair. A matching AWS SDK pair is allowed because the workflow maps the
    # validated read-only pair into it.
    for name in ("R2_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"):
        value = _get(name)
        if value and value != ro_key:
            raise ReadOnlyPreflightError(
                f"{name} does not match the read-only R2 credential. "
                "Write-capable fallback credentials are not allowed."
            )
    for name in ("R2_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"):
        value = _get(name)
        if value and value != ro_secret:
            raise ReadOnlyPreflightError(
                f"{name} does not match the read-only R2 credential. "
                "Write-capable fallback credentials are not allowed."
            )

    norm_mode = str(mode or "readonly").strip().lower()
    if norm_mode not in {"readonly", "write"}:
        raise ReadOnlyPreflightError(f"Unsupported preflight mode '{mode}'.")

    db_ro = _get("DATABASE_READ_ONLY_URL")
    db_selected = _get("DATABASE_URL")
    db_source = _get("DATABASE_URL_SOURCE")

    if norm_mode == "readonly":
        if not db_ro:
            raise ReadOnlyPreflightError("DATABASE_READ_ONLY_URL is required.")
        if db_selected and db_selected != db_ro:
            raise ReadOnlyPreflightError(
                "DATABASE_URL does not match DATABASE_READ_ONLY_URL. "
                "Fallback database URLs are not allowed."
            )
        if db_source and db_source != "DATABASE_READ_ONLY_URL":
            raise ReadOnlyPreflightError(
                "DATABASE_URL_SOURCE must be DATABASE_READ_ONLY_URL."
            )
        return {
            "r2_credential_mode": "configured_read_only_credential_pair",
            "database_url_mode": "read_only_url",
            "database_url_source": "DATABASE_READ_ONLY_URL",
            "preflight_mode": "readonly",
        }

    # Write mode: a write-capable DATABASE_URL is required and must not be
    # silently substituted with the read-only URL.
    if not db_selected:
        raise ReadOnlyPreflightError("DATABASE_URL (write-capable) is required for execute mode.")
    if db_ro and db_selected == db_ro:
        raise ReadOnlyPreflightError(
            "DATABASE_URL is identical to DATABASE_READ_ONLY_URL. "
            "A write-capable credential is required; read-only substitution is not allowed."
        )
    if db_source and db_source not in {"DATABASE_URL", ""}:
        raise ReadOnlyPreflightError(
            "DATABASE_URL_SOURCE must be DATABASE_URL in execute mode."
        )
    return {
        "r2_credential_mode": "configured_read_only_credential_pair",
        "database_url_mode": "write_url",
        "database_url_source": "DATABASE_URL",
        "preflight_mode": "write",
    }


# Compatibility aliases.
preflight = preflight_check
validate_preflight = preflight_check
validate_readonly_preflight = preflight_check
preflight_validate = preflight_check
preflight_readonly = preflight_check
preflight_write = lambda env=None, source=None: preflight_check(env, source, mode="write")
verify_database_identity = verify_write_database_identity


def resolve_database_url_mode(env=None, source=None):
    """Resolve the database URL mode from the selected source.

    ``DATABASE_URL_MODE`` is never trusted as proof of the selected URL
    source. The workflow exports ``DATABASE_URL_SOURCE`` after transferring
    the selected value into ``DATABASE_URL``, so the selected source is
    honored when it is one of the two valid sources and a URL is present.
    Otherwise the mode is derived from URL presence. Returns one of:
    read_only_url, fallback_url, unavailable.
    """
    s = _source(env, source)
    explicit = _norm_key(
        s.get("DATABASE_URL_SOURCE", "") if hasattr(s, "get") else ""
    )
    db_url = _norm_key(s.get("DATABASE_URL", "") if hasattr(s, "get") else "")
    ro_url = _norm_key(
        s.get("DATABASE_READ_ONLY_URL", "") if hasattr(s, "get") else ""
    )
    fb_url = _norm_key(s.get("DATABASE_URL", "") if hasattr(s, "get") else "")
    if explicit == "DATABASE_READ_ONLY_URL" and db_url:
        return "read_only_url"
    if explicit == "DATABASE_URL" and db_url:
        return "fallback_url"
    if ro_url:
        return "read_only_url"
    if fb_url:
        return "fallback_url"
    return "unavailable"


def resolve_database_url_source(env=None, source=None):
    """Resolve the actual selected database URL source.

    The workflow transfers the selected URL into ``DATABASE_URL`` and exports
    ``DATABASE_URL_SOURCE`` to identify it. That exported source is honored
    when it is one of the two valid sources and ``DATABASE_URL`` is present.
    Otherwise the source is derived from URL presence. ``DATABASE_URL_MODE``
    is never trusted.
    """
    s = _source(env, source)
    explicit = _norm_key(
        s.get("DATABASE_URL_SOURCE", "") if hasattr(s, "get") else ""
    )
    db_url = _norm_key(s.get("DATABASE_URL", "") if hasattr(s, "get") else "")
    ro_url = _norm_key(
        s.get("DATABASE_READ_ONLY_URL", "") if hasattr(s, "get") else ""
    )
    fb_url = _norm_key(s.get("DATABASE_URL", "") if hasattr(s, "get") else "")
    if explicit == "DATABASE_READ_ONLY_URL" and db_url:
        return "DATABASE_READ_ONLY_URL"
    if explicit == "DATABASE_URL" and db_url:
        return "DATABASE_URL"
    if ro_url:
        return "DATABASE_READ_ONLY_URL"
    if fb_url:
        return "DATABASE_URL"
    return "unavailable"


# Compatibility aliases.
resolve_r2_access_mode = resolve_r2_credential_mode
get_r2_credential_mode = resolve_r2_credential_mode
r2_credential_mode = resolve_r2_credential_mode
resolve_db_url_mode = resolve_database_url_mode
get_database_url_mode = resolve_database_url_mode
database_url_mode = resolve_database_url_mode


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

    try:
        preflight_result = preflight_check()
    except ReadOnlyPreflightError as exc:
        print(f"ERROR: Read-only preflight failed: {exc}", file=sys.stderr)
        return 1

    # Map the validated read-only pair into the AWS SDK environment and use
    # the read-only database URL exclusively. No fallback is accepted.
    ro_key = os.environ.get("R2_READ_ONLY_ACCESS_KEY_ID", "").strip()
    ro_secret = os.environ.get("R2_READ_ONLY_SECRET_ACCESS_KEY", "").strip()
    db_ro = os.environ.get("DATABASE_READ_ONLY_URL", "").strip()
    os.environ["AWS_ACCESS_KEY_ID"] = ro_key
    os.environ["AWS_SECRET_ACCESS_KEY"] = ro_secret
    os.environ["DATABASE_URL"] = db_ro

    # Verify the database role before any archive or database read. A failed
    # check aborts the run; it is never downgraded to a warning.
    try:
        role_result = verify_read_only_database_role(db_ro)
    except ReadOnlyDatabaseRoleError as exc:
        print(
            f"ERROR: Read-only database role verification failed: {exc}",
            file=sys.stderr,
        )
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

    r2_mode = preflight_result["r2_credential_mode"]
    db_mode = preflight_result["database_url_mode"]
    db_source = preflight_result["database_url_source"]

    _configured_pair = r2_mode == "configured_read_only_credential_pair"

    report: dict[str, Any] = {
        "mode": "verification",
        "python_read_only_wrapper": True,
        "infrastructure_permissions_verified": False,
        "infrastructure_enforced_read_only": None if _configured_pair else False,
        "r2_credential_mode": r2_mode,
        "r2_read_only_pair": _configured_pair,
        # R2 permissions are never claimed here. No write test is performed.
        "r2_permissions_verified": False,
        "database_url_mode": db_mode,
        "database_url_source": db_source,
        # Database-role checks are verified against the live PostgreSQL role
        # and are reported separately from the configured URL presence.
        "database_role": role_result["database_role"],
        "database_role_permissions_verified": role_result[
            "database_role_verified"
        ],
        "database_role_restricted_permissions": role_result[
            "database_role_restricted_permissions"
        ],
        "database_role_objects_checked": role_result[
            "database_role_objects_checked"
        ],
        "postgres_transaction_read_only_verified": role_result[
            "postgres_transaction_read_only_verified"
        ],
        "database_role_memberships_verified": role_result[
            "database_role_memberships_verified"
        ],
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "archive_backend": type(backend).__name__,
        "periods": [],
        "provenance": [],
        "ticker_universe": None,
    }

    database_url = os.environ.get("DATABASE_URL", "").strip()

    failures = 0
    report["provenance"] = []
    for period in periods:
        entry = verify_period(guard, period, database_url=database_url)
        report["periods"].append(entry)
        report["provenance"].append(
            {
                "period": period,
                "result": entry.get("provenance_result"),
                "record_count": entry.get("provenance_record_count"),
                "checksum": entry.get("provenance_checksum"),
                "error": entry.get("provenance_error"),
            }
        )
        if entry["result"] != "verified":
            failures += 1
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
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)

    print("R2 READ-ONLY ARCHIVE VERIFICATION\n")
    print(f"R2 credential mode:           {r2_mode}")
    print(f"Infrastructure perms verified:{report['infrastructure_permissions_verified']}")
    print(f"Database URL mode:            {db_mode}")
    print(f"Database URL source:          {db_source}")
    print(f"R2 permissions verified:      {report['r2_permissions_verified']}")
    print(
        "Database role verified:       "
        f"{report['database_role_permissions_verified']} "
        f"(role={report['database_role']}, "
        f"objects checked={report['database_role_objects_checked']})"
    )
    print(
        "Role restricted permissions:  "
        f"{report['database_role_restricted_permissions']} "
        f"(denied: {', '.join(_BLOCKED_PRIVILEGES)}, schema CREATE)"
    )
    print(
        "PostgreSQL transaction RO:    "
        f"{report['postgres_transaction_read_only_verified']}"
    )
    if r2_mode != "configured_read_only_credential_pair":
        print(
            "WARNING: No complete read-only R2 credential pair is configured; "
            "R2 access is not infrastructure-enforced read-only. "
            "The Python read-only wrapper still blocks write operations."
        )
    print()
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
        print(f"  Provenance:      {entry.get('provenance_result')}")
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
