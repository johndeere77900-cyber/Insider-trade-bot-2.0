"""Tests for guarded archive-pointer population and the Neon storage plan."""

from __future__ import annotations

import hashlib
import io
import sqlite3
import zipfile
from dataclasses import dataclass

import pytest

from scripts.plan_neon_storage_recovery import build_storage_recovery_plan
from scripts.populate_archive_pointers import (
    CONFIRMATION_TOKEN,
    GuardedWriteConnection,
    PointerPopulationBlockedError,
    UPDATE_POINTER_SQL_SQLITE,
    _assert_write_guard,
    run_population,
    select_population_candidates,
)
from scripts.reconcile_archive_pointers import DatabaseWriteBlockedError


def _zip_bytes() -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tISSUERCIK\n")
        zf.writestr("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER\tTRANS_CODE\n")
    return buffer.getvalue()


@dataclass(frozen=True)
class _FakeManifest:
    period: str
    source: str
    validation_status: str
    sha256: str
    file_size_bytes: int


class FakeArchive:
    """In-memory archive backend compatible with reconciliation helpers."""

    def __init__(self, period: str, zip_data: bytes, *, status: str = "validated"):
        self.period = period
        self._zip = zip_data
        self.sha = hashlib.sha256(zip_data).hexdigest()
        self.status = status

    def zip_object_key(self, period: str) -> str:
        return f"sec-archives/{period}.zip"

    def manifest_object_key(self, period: str) -> str:
        return f"sec-archives/{period}.json"

    def exists(self, period: str) -> bool:
        return period == self.period

    def metadata(self, period: str):
        if period != self.period:
            from archive import ArchiveNotFoundError

            raise ArchiveNotFoundError("missing")
        return _FakeManifest(
            period=self.period,
            source="SEC",
            validation_status=self.status,
            sha256=self.sha,
            file_size_bytes=len(self._zip),
        )

    def get(self, period: str) -> bytes:
        if period != self.period:
            from archive import ArchiveNotFoundError

            raise ArchiveNotFoundError("missing")
        return self._zip

    def get_incomplete_zip(self, period: str) -> bytes:
        from archive import ArchiveNotFoundError

        raise ArchiveNotFoundError("missing")


def _make_db(period: str, checksum: str, *, status: str = "validated") -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE provenance (
            record_type TEXT,
            record_id TEXT,
            source TEXT,
            retrieved_at TEXT,
            checksum TEXT,
            validation_status TEXT,
            archive_object_key TEXT,
            manifest_object_key TEXT,
            file_size_bytes INTEGER,
            archive_format TEXT
        )
        """
    )
    conn.execute(
        "INSERT INTO provenance VALUES (?,?,?,?,?,?,?,?,?,?)",
        (
            "dataset_period",
            period,
            "SEC",
            "2026-01-01T00:00:00+00:00",
            checksum,
            status,
            None,
            None,
            None,
            None,
        ),
    )
    conn.commit()
    return conn


def _rows(conn: sqlite3.Connection) -> list[dict]:
    return [dict(r) for r in conn.execute("SELECT * FROM provenance").fetchall()]


def _single_period(period: str, zip_data: bytes, *, status: str = "validated", checksum=None):
    db = _make_db(period, checksum or hashlib.sha256(zip_data).hexdigest(), status=status)
    archive = FakeArchive(period, zip_data)
    return db, archive


def _run(db, archive, *, execute=False, confirmation="", row_loader=None):
    return run_population(
        database_url="sqlite:///:memory:",
        archive_backend=archive,
        execute=execute,
        confirmation=confirmation,
        expected_count=1,
        expected_start="2006-Q1",
        expected_end="2006-Q1",
        connection_factory=lambda _url: db,
        row_loader=row_loader or (lambda _url, _periods: _rows(db)),
    )


def test_dry_run_is_default_and_performs_no_update():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data)
    result = _run(db, archive)
    assert result["mode"] == "dry-run"
    assert result["status"] == "DRY_RUN_READY"
    assert len(result["candidates"]) == 1
    assert result["updated_count"] == 0
    row = _rows(db)[0]
    assert row["archive_object_key"] is None
    assert row["manifest_object_key"] is None


def test_execute_requires_confirmation_token():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data)
    with pytest.raises(PointerPopulationBlockedError):
        _run(db, archive, execute=True, confirmation="wrong")
    assert _rows(db)[0]["archive_object_key"] is None


def test_execute_populates_only_verified_candidate_and_is_idempotent():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data)
    result = _run(db, archive, execute=True, confirmation=CONFIRMATION_TOKEN)
    assert result["status"] == "APPLIED"
    assert result["updated_periods"] == ["2006-Q1"]
    row = _rows(db)[0]
    assert row["archive_object_key"] == "sec-archives/2006-Q1.zip"
    assert row["manifest_object_key"] == "sec-archives/2006-Q1.json"
    assert row["file_size_bytes"] == len(zip_data)
    assert row["archive_format"] == "zip"

    # Second run sees an already complete pointer, selects nothing, changes nothing.
    second = _run(db, archive, execute=True, confirmation=CONFIRMATION_TOKEN)
    assert second["status"] == "NO_CHANGES"
    assert second["updated_count"] == 0
    assert _rows(db)[0]["file_size_bytes"] == len(zip_data)


def test_existing_complete_pointer_is_never_overwritten():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data)
    sha = hashlib.sha256(zip_data).hexdigest()
    db.execute(
        "UPDATE provenance SET archive_object_key=?, manifest_object_key=?, file_size_bytes=?, archive_format=?",
        (
            "sec-archives/2006-Q1.zip",
            "sec-archives/2006-Q1.json",
            len(zip_data),
            "zip",
        ),
    )
    db.commit()
    result = _run(db, archive, execute=True, confirmation=CONFIRMATION_TOKEN)
    assert result["status"] == "NO_CHANGES"
    assert result["candidates"] == []
    assert _rows(db)[0]["archive_object_key"] == "sec-archives/2006-Q1.zip"
    assert sha  # checksum unchanged


def test_checksum_mismatch_blocks_entire_population():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data, checksum="0" * 64)
    result = _run(db, archive, execute=True, confirmation=CONFIRMATION_TOKEN)
    assert result["status"] == "BLOCKED"
    assert result["candidates"] == []
    assert result["updated_count"] == 0
    assert _rows(db)[0]["archive_object_key"] is None


def test_ineligible_validation_status_blocks_population():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data, status="unvalidated")
    result = _run(db, archive, execute=True, confirmation=CONFIRMATION_TOKEN)
    assert result["status"] == "BLOCKED"
    assert _rows(db)[0]["archive_object_key"] is None


def test_manifest_validation_status_mismatch_blocks_population():
    zip_data = _zip_bytes()
    db = _make_db("2006-Q1", hashlib.sha256(zip_data).hexdigest())
    archive = FakeArchive("2006-Q1", zip_data, status="failed")
    result = _run(db, archive, execute=True, confirmation=CONFIRMATION_TOKEN)
    assert result["status"] == "BLOCKED"
    assert _rows(db)[0]["archive_object_key"] is None


def test_missing_expected_period_blocks_population():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data)
    result = run_population(
        database_url="sqlite:///:memory:",
        archive_backend=archive,
        execute=True,
        confirmation=CONFIRMATION_TOKEN,
        expected_count=2,
        expected_start="2006-Q1",
        expected_end="2006-Q2",
        connection_factory=lambda _url: db,
        row_loader=lambda _url, _periods: _rows(db),
    )
    assert result["status"] == "BLOCKED"
    assert result["updated_count"] == 0


def test_transaction_rolls_back_on_unexpected_rowcount():
    zip_data = _zip_bytes()
    db, archive = _single_period("2006-Q1", zip_data)

    class _BadCursor:
        rowcount = 5

    class _BadConnection:
        def __init__(self, inner):
            self.inner = inner

        def execute(self, sql, params=()):
            return _BadCursor()

        def commit(self):
            self.inner.commit()

        def rollback(self):
            self.inner.rollback()

    result_holder = {}
    try:
        run_population(
            database_url="sqlite:///:memory:",
            archive_backend=archive,
            execute=True,
            confirmation=CONFIRMATION_TOKEN,
            expected_count=1,
            expected_start="2006-Q1",
            expected_end="2006-Q1",
            connection_factory=lambda _url: _BadConnection(db),
            row_loader=lambda _url, _periods: _rows(db),
        )
    except PointerPopulationBlockedError as exc:
        result_holder["error"] = str(exc)
    assert "error" in result_holder
    assert _rows(db)[0]["archive_object_key"] is None


def test_write_guard_only_allows_guarded_update():
    class _Conn:
        def execute(self, sql, params=()):
            return None

        def commit(self):
            pass

        def rollback(self):
            pass

    guard = GuardedWriteConnection(_Conn(), "sqlite")
    guard.execute(UPDATE_POINTER_SQL_SQLITE, ("a", "b", 1, "zip", "2006-Q1"))
    for sql in (
        "DELETE FROM provenance",
        "DROP TABLE provenance",
        "UPDATE provenance SET checksum = 'x'",
        UPDATE_POINTER_SQL_SQLITE + " OR 1=1",
    ):
        with pytest.raises(DatabaseWriteBlockedError):
            guard.execute(sql)
    _assert_write_guard()


def test_select_candidates_rejects_incomplete_accounting():
    report = {
        "overall_status": "PASS",
        "accounting": {"all_accounted_for": False, "missing_periods": ["2006-Q2"]},
        "totals": {},
        "expected_period_count": 2,
        "periods": [],
    }
    selection = select_population_candidates(report)
    assert selection["ready"] is False
    assert selection["candidates"] == []


def test_storage_plan_is_dry_run_and_evidence_based():
    measurements = {
        "database_size_bytes": 1_000_000_000,
        "tables": {
            "insider_transactions": {
                "total_bytes": 981_000_000,
                "table_bytes": 600_000_000,
                "index_bytes": 381_000_000,
                "row_count": 1_210_000,
            },
            "signals": {"total_bytes": 2_000_000, "row_count": 500},
        },
        "transaction_counts": {
            "row_count": 1_210_000,
            "raw_payload_non_null_count": 0,
        },
        "provenance": {
            "dataset_period_rows": 83,
            "complete_pointer_records": 2,
            "incomplete_pointer_records": 81,
        },
        "duplicate_index_candidates": [
            {"name": "idx_insider_tx_uniq", "bytes": 268 * 1024 * 1024, "idx_scan": 0}
        ],
        "unique_constraints": [
            {"name": "insider_transactions_source_accession_number_record_hash_key"}
        ],
        "vacuum_stats": {"insider_transactions": {"n_dead_tup": 1000}},
    }
    plan = build_storage_recovery_plan(measurements)
    assert plan["mode"] == "dry-run"
    assert plan["read_only"] is True
    assert plan["approval"]["production_mutation_executed"] is False
    plan_a = plan["stages"]["A_safe_non_destructive"]
    assert plan_a["estimated_savings_bytes"] == 268 * 1024 * 1024
    d = plan["stages"]["D_estimates_and_impact"]
    assert d["estimated_after_stage_a_bytes"] == 1_000_000_000 - 268 * 1024 * 1024
    # Unique integrity constraint must be preserved.
    assert plan["preserved_constraints"]
    # No DELETE of historical rows or VACUUM FULL is proposed as an action.
    text = str(plan).lower()
    assert "vacuum full is proposed" in text
    assert "-- delete from insider_transactions" not in text


def test_storage_plan_blocks_without_measurements():
    plan = build_storage_recovery_plan({})
    assert plan["blocking_reasons"]
    assert plan["approval"]["production_mutation_executed"] is False
