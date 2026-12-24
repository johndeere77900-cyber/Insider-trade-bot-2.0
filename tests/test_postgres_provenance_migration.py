"""Focused PostgreSQL integration test for PR #30 provenance migration.

This test exercises the real PostgreSQL migration and ``store_provenance()``
upsert behavior against the dedicated disposable PostgreSQL test database
``pr30_test``. It is skipped when ``POSTGRES_TEST_URL`` is missing or does
not target PostgreSQL, and it fails closed unless the live PostgreSQL
connection reports ``current_database() == 'pr30_test'``.
"""

from __future__ import annotations

import os

import pytest

from database.connection import connect, initialize_database, is_postgresql_url
from storage.repository import (
    get_dataset_period_provenance,
    store_provenance,
)

DESIGNATED_TEST_DATABASE = "pr30_test"


def _pg_url() -> str:
    # Require the dedicated disposable PostgreSQL test database URL.
    # Never fall back to DATABASE_URL, which may target production.
    return (os.getenv("POSTGRES_TEST_URL") or "").strip()


def _verify_designated_test_database(pg_url: str) -> None:
    """Fail closed unless the live PostgreSQL connection is ``pr30_test``.

    This check runs before any destructive SQL and verifies the database
    identity against PostgreSQL itself rather than trusting the URL.
    """
    with connect(pg_url) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            row = cur.fetchone()

    if isinstance(row, dict):
        actual_database = row.get("current_database")
    elif hasattr(row, "keys"):
        try:
            actual_database = row["current_database"]
        except (KeyError, IndexError, TypeError):
            actual_database = row[0] if len(row) else None
    else:
        actual_database = row[0] if row is not None and len(row) else None

    if actual_database != DESIGNATED_TEST_DATABASE:
        raise RuntimeError(
            "Refusing to run destructive provenance migration test: connected "
            f"database is {actual_database!r}, expected "
            f"{DESIGNATED_TEST_DATABASE!r}."
        )


def _column_info(pg_url: str) -> dict[str, tuple[str, str]]:
    with connect(pg_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name, data_type, is_nullable
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'provenance'
                """
            )
            return {
                row[0]: (row[1], row[2]) for row in cur.fetchall()
            }


def test_postgres_provenance_migration_contract() -> None:
    pg_url = _pg_url()
    if not pg_url or not is_postgresql_url(pg_url):
        pytest.skip("PostgreSQL test database not available.")

    # Fail closed unless the live connection is the designated disposable
    # test database. This runs before any destructive SQL.
    _verify_designated_test_database(pg_url)

    # 1. Recreate the original pre-PR provenance schema (no archive columns).
    with connect(pg_url) as conn:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS provenance CASCADE;")
            cur.execute(
                """
                CREATE TABLE provenance (
                    id BIGSERIAL PRIMARY KEY,
                    record_type TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    source TEXT NOT NULL,
                    source_reference TEXT,
                    retrieved_at TEXT NOT NULL,
                    checksum TEXT,
                    validation_status TEXT NOT NULL,
                    UNIQUE (record_type, record_id, source)
                );
                """
            )
            # 2. Insert legacy provenance rows before migration.
            cur.execute(
                """
                INSERT INTO provenance (
                    record_type, record_id, source, source_reference,
                    retrieved_at, checksum, validation_status
                ) VALUES (
                    'dataset_period', 'LEGACY-ROW', 'SEC', 'legacy-url',
                    '2026-01-01T00:00:00+00:00', 'legacy-checksum', 'validated'
                );
                """
            )
        conn.commit()

    legacy_before = None
    with connect(pg_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT record_type, record_id, source, source_reference,
                       retrieved_at, checksum, validation_status
                FROM provenance
                WHERE record_id = 'LEGACY-ROW'
                """
            )
            legacy_before = cur.fetchone()

    # 3. Run the actual PostgreSQL migration.
    initialize_database(pg_url)

    # 4. Verify legacy rows and their original values survive.
    with connect(pg_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT record_type, record_id, source, source_reference,
                       retrieved_at, checksum, validation_status,
                       archive_object_key, manifest_object_key,
                       file_size_bytes, archive_format
                FROM provenance
                WHERE record_id = 'LEGACY-ROW'
                """
            )
            legacy_after = cur.fetchone()

    assert legacy_after is not None
    assert legacy_after == legacy_before + (None, None, None, None)

    # 5. Verify the four new nullable columns and their types.
    columns = _column_info(pg_url)
    assert columns["archive_object_key"] == ("text", "YES")
    assert columns["manifest_object_key"] == ("text", "YES")
    assert columns["file_size_bytes"] == ("bigint", "YES")
    assert columns["archive_format"] == ("text", "YES")

    # 6. Call the actual store_provenance() against PostgreSQL.
    store_provenance(
        pg_url,
        record_type="dataset_period",
        record_id="NEW-ROW",
        source="SEC",
        source_reference="http://example.com/new.zip",
        checksum="new-checksum",
        validation_status="validated",
        archive_object_key="sec-archives/NEW-ROW.zip",
        manifest_object_key="sec-archives/NEW-ROW.json",
        file_size_bytes=12345,
        archive_format="zip",
    )

    record = get_dataset_period_provenance(pg_url, "NEW-ROW")
    assert record is not None
    assert record["archive_object_key"] == "sec-archives/NEW-ROW.zip"
    assert record["manifest_object_key"] == "sec-archives/NEW-ROW.json"
    assert record["file_size_bytes"] == 12345
    assert record["archive_format"] == "zip"
    assert record["source_reference"] == "http://example.com/new.zip"
    assert record["checksum"] == "new-checksum"
    assert record["validation_status"] == "validated"

    # 7. Verify archive pointers persist when later upserts omit them.
    store_provenance(
        pg_url,
        record_type="dataset_period",
        record_id="NEW-ROW",
        source="SEC",
        source_reference="http://example.com/updated.zip",
        checksum="updated-checksum",
        validation_status="validated",
    )
    persisted = get_dataset_period_provenance(pg_url, "NEW-ROW")
    assert persisted is not None
    assert persisted["archive_object_key"] == "sec-archives/NEW-ROW.zip"
    assert persisted["manifest_object_key"] == "sec-archives/NEW-ROW.json"
    assert persisted["file_size_bytes"] == 12345
    assert persisted["archive_format"] == "zip"

    # 9. Verify checksum, source_reference and validation_status update behavior.
    assert persisted["source_reference"] == "http://example.com/updated.zip"
    assert persisted["checksum"] == "updated-checksum"
    assert persisted["validation_status"] == "validated"

    # 8. Verify explicitly supplied new pointer values are persisted.
    store_provenance(
        pg_url,
        record_type="dataset_period",
        record_id="NEW-ROW",
        source="SEC",
        source_reference="http://example.com/final.zip",
        checksum="final-checksum",
        validation_status="validated",
        archive_object_key="sec-archives/FINAL.zip",
        manifest_object_key="sec-archives/FINAL.json",
        file_size_bytes=999,
        archive_format="tar",
    )
    final = get_dataset_period_provenance(pg_url, "NEW-ROW")
    assert final is not None
    assert final["archive_object_key"] == "sec-archives/FINAL.zip"
    assert final["manifest_object_key"] == "sec-archives/FINAL.json"
    assert final["file_size_bytes"] == 999
    assert final["archive_format"] == "tar"

    # 10. Run migration a second time and verify idempotency.
    columns_before = _column_info(pg_url)
    initialize_database(pg_url)
    columns_after = _column_info(pg_url)
    assert columns_before == columns_after
    assert "archive_object_key" in columns_after

    # Legacy row still present after second migration.
    with connect(pg_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM provenance WHERE record_id = 'LEGACY-ROW'"
            )
            assert cur.fetchone()[0] == 1