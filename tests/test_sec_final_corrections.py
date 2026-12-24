"""Regression tests for the final SEC production-safety corrections."""

from __future__ import annotations

import sqlite3
import zipfile
from pathlib import Path

import pytest

from archive import FilesystemSECArchive
from data.acquisition_state import (
    AcquisitionStateManager,
    get_latest_available_sec_period,
    resolve_retention_reference_period,
)
from database.connection import connect, initialize_database
from scripts.verify_lean_storage import (
    IsolationError,
    check_database_is_empty,
)


def test_check_database_empty_connection_failure_raises(monkeypatch) -> None:
    def _boom(*a, **k):
        raise RuntimeError("connection refused")

    monkeypatch.setattr("database.connection.connect", _boom)
    monkeypatch.setattr("scripts.verify_lean_storage.connect", _boom, raising=False)

    with pytest.raises(IsolationError, match="Database isolation check failed|connection"):
        check_database_is_empty("postgresql://user:pass@127.0.0.1:1/nope")


def test_check_database_empty_unreachable_postgres_raises() -> None:
    with pytest.raises(IsolationError):
        check_database_is_empty("postgresql://user:pass@127.0.0.1:1/nope")


def test_check_database_empty_nonexistent_sqlite_raises(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.db"
    with pytest.raises(IsolationError, match="does not exist"):
        check_database_is_empty(f"sqlite:///{missing}")


def test_check_database_empty_schema_introspection_failure_raises(tmp_path: Path, monkeypatch) -> None:
    db_url = f"sqlite:///{tmp_path / 'intro.db'}"
    initialize_database(db_url)

    def _fail_introspection(conn, database_url):
        raise RuntimeError("introspection boom")

    monkeypatch.setattr("scripts.verify_lean_storage._application_tables", _fail_introspection)
    with pytest.raises(IsolationError, match="Database isolation check failed|Schema introspection"):
        check_database_is_empty(db_url)


def test_check_database_empty_missing_individual_table_tolerated(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'missing_table.db'}"
    sqlite3.connect(str(tmp_path / "missing_table.db")).close()
    check_database_is_empty(db_url)


def test_check_database_empty_nonempty_table_raises(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'nonempty.db'}"
    initialize_database(db_url)
    with connect(db_url) as conn:
        conn.execute(
            "INSERT INTO insider_transactions (source, accession_number, issuer_cik, record_hash, created_at) "
            "VALUES ('SEC', 'a', 'c', 'h', '2026-01-01')"
        )
        conn.commit()

    with pytest.raises(IsolationError, match="insider_transactions"):
        check_database_is_empty(db_url)


def test_check_database_empty_genuinely_empty_passes(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'empty.db'}"
    initialize_database(db_url)
    check_database_is_empty(db_url)


def test_latest_available_sec_period_invalid_reference_raises() -> None:
    with pytest.raises(ValueError, match="Invalid SEC coverage reference"):
        get_latest_available_sec_period(sec_coverage_reference="not-a-period")


def test_latest_available_sec_period_discovery_failure_rejects_env_value(monkeypatch) -> None:
    """A legacy environment value must not replace a failed discovery."""
    monkeypatch.setenv("SEC_LATEST_AVAILABLE_PERIOD", "2026-Q1")
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    with pytest.raises(RuntimeError, match="could not be discovered"):
        get_latest_available_sec_period()


def test_latest_available_sec_period_matching_env_returns_discovery(monkeypatch) -> None:
    monkeypatch.setenv("SEC_LATEST_AVAILABLE_PERIOD", "2026-Q1")
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: _fake_index("2026-Q1"),
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)
    assert get_latest_available_sec_period() == "2026-Q1"


def test_latest_available_sec_period_mismatched_env_fails_closed(monkeypatch) -> None:
    for key in (
        "SEC_LATEST_AVAILABLE_PERIOD",
        "SEC_COVERAGE_REFERENCE_PERIOD",
        "SEC_COVERAGE_REFERENCE",
        "SEC_LATEST_SEC_PERIOD",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: _fake_index("2026-Q2"),
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)
    for key in (
        "SEC_LATEST_AVAILABLE_PERIOD",
        "SEC_COVERAGE_REFERENCE_PERIOD",
        "SEC_COVERAGE_REFERENCE",
        "SEC_LATEST_SEC_PERIOD",
    ):
        monkeypatch.setenv(key, "2026-Q1")
        with pytest.raises(RuntimeError, match="does not match"):
            get_latest_available_sec_period()
        monkeypatch.delenv(key, raising=False)


def test_auto_fails_closed_when_independent_verification_unavailable(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("SEC_LATEST_AVAILABLE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE", raising=False)
    monkeypatch.setattr("data.acquisition_state._fetch_sec_dataset_index", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    db_url = f"sqlite:///{tmp_path / 'auto_fail.db'}"
    initialize_database(db_url)
    with pytest.raises(ValueError, match="cannot be resolved"):
        resolve_retention_reference_period("auto", database_url=db_url)


def test_local_coverage_newer_or_older_than_independent_reference(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: _fake_index("2025-Q1"),
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)

    db_url = f"sqlite:///{tmp_path / 'stale.db'}"
    initialize_database(db_url)
    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion("2025-Q1", 5, 5, 0, 0, 0, status="COMPLETED")

    archive_dir = tmp_path / "archive"
    archive = FilesystemSECArchive(base_path=str(archive_dir))
    z = tmp_path / "2025-Q1.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
    archive.put("2025-Q1", str(z))

    with pytest.raises(ValueError, match="Stale reference_period"):
        resolve_retention_reference_period(
            "2024-Q1", end_period="2006-Q1", database_url=db_url, archive_backend=archive
        )

    assert (
        resolve_retention_reference_period(
            "2025-Q1", end_period="2006-Q1", database_url=db_url, archive_backend=archive
        )
        == "2025-Q1"
    )


# ---------------------------------------------------------------------------
# SEC coverage authority: genuine latest-period discovery
# ---------------------------------------------------------------------------



def _fake_index(*periods):
    lines = []
    for p in periods:
        y = p[:4]
        q = p[-1]
        lines.append(
            f'<a href="/files/structureddata/data/insider-transactions-data-sets/{y}q{q}_form345.zip">{p}</a>'
        )
    return "\n".join(lines)


def _fake_index_snapshot(*periods):
    """Return a SecDatasetIndex snapshot publishing the given periods."""
    from data.acquisition_state import SecDatasetIndex

    published = {}
    for p in periods:
        y = p[:4]
        q = p[-1]
        published[p] = (
            "https://www.sec.gov/files/structureddata/data/"
            f"insider-transactions-data-sets/{y}q{q}_form345.zip"
        )
    latest = max(published, key=lambda p: (int(p[:4]), int(p[-1])))
    return SecDatasetIndex(published_urls=published, latest_period=latest)


def test_discover_latest_rejects_older_reachable_quarter(monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: _fake_index("2025-Q1", "2026-Q3"),
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)
    from data.acquisition_state import discover_latest_available_sec_period

    assert discover_latest_available_sec_period() == "2026-Q3"


def test_discover_missing_fails_closed(monkeypatch) -> None:
    monkeypatch.setattr("data.acquisition_state._fetch_sec_dataset_index", lambda *a, **k: "")
    from data.acquisition_state import discover_latest_available_sec_period

    with pytest.raises((RuntimeError, ValueError)):
        discover_latest_available_sec_period()


def test_discover_timeout_fails_closed(monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: (_ for _ in ()).throw(TimeoutError("timed out")),
    )
    from data.acquisition_state import discover_latest_available_sec_period

    with pytest.raises((RuntimeError, ValueError, TimeoutError)):
        discover_latest_available_sec_period()


def test_discover_http_failure_fails_closed(monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("HTTP 500")),
    )
    from data.acquisition_state import discover_latest_available_sec_period

    with pytest.raises((RuntimeError, ValueError)):
        discover_latest_available_sec_period()


def test_discover_malformed_fails_closed(monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: "<html>no links here</html>",
    )
    from data.acquisition_state import discover_latest_available_sec_period

    with pytest.raises((RuntimeError, ValueError)):
        discover_latest_available_sec_period()


def test_discover_newer_published_quarter(monkeypatch) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: _fake_index("2026-Q2", "2026-Q3"),
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)
    from data.acquisition_state import discover_latest_available_sec_period

    assert discover_latest_available_sec_period() == "2026-Q3"


def test_local_periods_cannot_override_global_authority(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.delenv("SEC_LATEST_AVAILABLE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE_PERIOD", raising=False)
    monkeypatch.delenv("SEC_COVERAGE_REFERENCE", raising=False)
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: _fake_index("2026-Q3"),
    )
    monkeypatch.setattr("data.acquisition_state._verify_sec_url_available", lambda *a, **k: True)

    from data.acquisition_state import resolve_retention_reference_period

    db_url = f"sqlite:///{tmp_path / 'local_override.db'}"
    from database.connection import initialize_database

    initialize_database(db_url)
    from data.acquisition_state import AcquisitionStateManager

    state_mgr = AcquisitionStateManager(db_url)
    state_mgr.record_period_completion("2024-Q4", 5, 5, 0, 0, 0, status="COMPLETED")

    assert resolve_retention_reference_period("auto", database_url=db_url) == "2026-Q3"


def test_isolated_historical_period_not_global_authority(monkeypatch, tmp_path: Path) -> None:
    # This test asserts isolated-context behavior, which is only valid when no
    # concrete database/R2/production resource is configured. When the suite is
    # run with PostgreSQL enabled (DATABASE_URL set), unset those variables so
    # the resource-free unit context is preserved without weakening safety.
    for key in (
        "DATABASE_URL",
        "POSTGRES_TEST_URL",
        "PRODUCTION_DATABASE_URL",
        "PRODUCTION_R2_BUCKET",
        "SEC_ARCHIVE_BUCKET",
        "LEAN_TEST_DATABASE_URL",
        "LEAN_TEST_R2_BUCKET",
    ):
        monkeypatch.delenv(key, raising=False)

    from data.acquisition_state import resolve_retention_reference_period

    assert (
        resolve_retention_reference_period("2024-Q1", end_period="2006-Q1") == "2024-Q1"
    )


def test_production_auto_requires_independent_coverage(monkeypatch) -> None:
    for k in ("SEC_LATEST_AVAILABLE_PERIOD", "SEC_COVERAGE_REFERENCE_PERIOD", "SEC_COVERAGE_REFERENCE", "SEC_LATEST_SEC_PERIOD"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    from data.acquisition_state import resolve_retention_reference_period

    with pytest.raises(ValueError, match="cannot be resolved"):
        resolve_retention_reference_period("auto")


# ---------------------------------------------------------------------------
# Explicit production quarter must equal discovered latest quarter
# ---------------------------------------------------------------------------


def _discover(monkeypatch, index_text: str, reachable: bool = True) -> None:
    monkeypatch.setattr(
        "data.acquisition_state._fetch_sec_dataset_index",
        lambda *a, **k: index_text,
    )
    monkeypatch.setattr(
        "data.acquisition_state._verify_sec_url_available",
        lambda *a, **k: reachable,
    )
    for key in (
        "SEC_LATEST_AVAILABLE_PERIOD",
        "SEC_COVERAGE_REFERENCE_PERIOD",
        "SEC_COVERAGE_REFERENCE",
        "SEC_LATEST_SEC_PERIOD",
        "LEAN_TEST_DATABASE_URL",
        "LEAN_TEST_R2_BUCKET",
        "PRODUCTION_DATABASE_URL",
        "PRODUCTION_R2_BUCKET",
        "DATABASE_URL",
        "SEC_ARCHIVE_BUCKET",
    ):
        monkeypatch.delenv(key, raising=False)
    # A concrete database URL marks a production context: no isolated bypass.
    monkeypatch.setenv("DATABASE_URL", "postgresql://ci.example.neon.tech/authority")



def test_explicit_quarter_older_than_discovered_fails(monkeypatch) -> None:
    _discover(monkeypatch, _fake_index("2026-Q2"))
    from data.acquisition_state import resolve_retention_reference_period

    with pytest.raises(ValueError, match="Stale reference_period"):
        resolve_retention_reference_period("2026-Q1")


def test_explicit_quarter_equal_to_discovered_accepted(monkeypatch) -> None:
    _discover(monkeypatch, _fake_index("2026-Q2"))
    from data.acquisition_state import resolve_retention_reference_period

    assert resolve_retention_reference_period("2026-Q2") == "2026-Q2"


def test_explicit_future_quarter_fails(monkeypatch) -> None:
    _discover(monkeypatch, _fake_index("2026-Q2"))
    from data.acquisition_state import resolve_retention_reference_period

    with pytest.raises(ValueError, match="Unpublished reference_period"):
        resolve_retention_reference_period("2026-Q4")


def test_future_quarter_rejected_even_when_zip_url_exists(monkeypatch) -> None:
    """A reachable ZIP URL alone must never make a future quarter acceptable."""
    _discover(monkeypatch, _fake_index("2026-Q2"), reachable=True)
    from data.acquisition_state import resolve_retention_reference_period

    with pytest.raises(ValueError, match="Unpublished reference_period"):
        resolve_retention_reference_period("2027-Q1")


def test_unreachable_discovered_zip_fails_closed(monkeypatch) -> None:
    _discover(monkeypatch, _fake_index("2026-Q2"), reachable=False)
    from data.acquisition_state import resolve_retention_reference_period

    with pytest.raises(ValueError, match="discovery failed|could not be verified"):
        resolve_retention_reference_period("auto")

    with pytest.raises(ValueError, match="discovery failed|could not be verified"):
        resolve_retention_reference_period("2026-Q2")


def test_environment_cannot_override_discovery_for_explicit(monkeypatch) -> None:
    _discover(monkeypatch, _fake_index("2026-Q2"))
    for key in (
        "SEC_LATEST_AVAILABLE_PERIOD",
        "SEC_COVERAGE_REFERENCE_PERIOD",
        "SEC_COVERAGE_REFERENCE",
        "SEC_LATEST_SEC_PERIOD",
    ):
        monkeypatch.setenv(key, "2026-Q4")
    from data.acquisition_state import resolve_retention_reference_period

    with pytest.raises(ValueError, match="Unpublished reference_period"):
        resolve_retention_reference_period("2026-Q4")
    assert resolve_retention_reference_period("auto") == "2026-Q2"


def test_both_auto_and_explicit_use_discovery(monkeypatch) -> None:
    calls = []

    def _fetch(*a, **k):
        calls.append(1)
        return _fake_index("2026-Q2")

    _discover(monkeypatch, _fake_index("2026-Q2"))
    monkeypatch.setattr("data.acquisition_state._fetch_sec_dataset_index", _fetch)
    from data.acquisition_state import resolve_retention_reference_period

    assert resolve_retention_reference_period("auto") == "2026-Q2"
    assert resolve_retention_reference_period("2026-Q2") == "2026-Q2"
    assert len(calls) == 2


def test_discovery_failure_stops_before_ingestion(monkeypatch, tmp_path: Path) -> None:
    """Discovery failure must fail closed before any database or archive write."""
    _discover(monkeypatch, "")
    db_url = f"sqlite:///{tmp_path / 'no_write.db'}"
    initialize_database(db_url)
    archive = FilesystemSECArchive(base_path=str(tmp_path / "no_write_archive"))
    from data.acquisition_state import resolve_retention_reference_period

    with pytest.raises(ValueError, match="could not be verified|could not be discovered"):
        resolve_retention_reference_period(
            "2026-Q2", database_url=db_url, archive_backend=archive
        )

    manager = AcquisitionStateManager(db_url)
    assert manager.get_completed_periods() == []
    assert archive.list() == []


# ---------------------------------------------------------------------------
# Isolated execution detection is fail closed
# ---------------------------------------------------------------------------

_TEST_DB = "postgresql://test.example.neon.tech/lean_test"
_TEST_BUCKET = "lean-test-bucket"
_PROD_DB = "postgresql://prod.example.neon.tech/neondb"
_PROD_BUCKET = "prod-bucket"


def _clear_isolation_env(monkeypatch) -> None:
    for key in (
        "PRODUCTION_DATABASE_URL",
        "PRODUCTION_R2_BUCKET",
        "DATABASE_URL",
        "SEC_ARCHIVE_BUCKET",
        "LEAN_TEST_DATABASE_URL",
        "LEAN_TEST_R2_BUCKET",
    ):
        monkeypatch.delenv(key, raising=False)


def test_isolated_requires_both_test_resources(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)
    assert _is_isolated_execution() is False

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)
    assert _is_isolated_execution() is False


def test_isolated_requires_matching_actual_resources(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)

    assert _is_isolated_execution(database_url=_PROD_DB, archive_backend=None) is False

    class _Archive:
        bucket = _PROD_BUCKET

    assert _is_isolated_execution(database_url=_TEST_DB, archive_backend=_Archive()) is False

    class _TestArchive:
        bucket = _TEST_BUCKET

    assert _is_isolated_execution(database_url=_TEST_DB, archive_backend=_TestArchive()) is True


def test_isolated_missing_actual_identity_fails_closed(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)

    assert _is_isolated_execution(database_url=None, archive_backend=None) is False


def test_production_indicators_beat_test_variables(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)
    monkeypatch.setenv("PRODUCTION_DATABASE_URL", _PROD_DB)
    monkeypatch.setenv("PRODUCTION_R2_BUCKET", _PROD_BUCKET)

    class _TestArchive:
        bucket = _TEST_BUCKET

    assert _is_isolated_execution(database_url=_TEST_DB, archive_backend=_TestArchive()) is False


def test_production_resources_take_precedence_over_lean_vars(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    # Production resources are identified by the production env names. The same
    # values must never be accepted as test resources.
    monkeypatch.setenv("PRODUCTION_DATABASE_URL", _PROD_DB)
    monkeypatch.setenv("PRODUCTION_R2_BUCKET", _PROD_BUCKET)
    monkeypatch.setenv("DATABASE_URL", _PROD_DB)
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", _PROD_BUCKET)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _PROD_DB)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _PROD_BUCKET)

    class _ProdArchive:
        bucket = _PROD_BUCKET

    assert _is_isolated_execution(archive_backend=_ProdArchive()) is False
    assert _is_isolated_execution(database_url=_PROD_DB, archive_backend=_ProdArchive()) is False


def test_workflow_style_test_resources_are_isolated(monkeypatch) -> None:
    """DATABASE_URL set to the dedicated test database is a valid isolated setup."""
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("DATABASE_URL", _TEST_DB)
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", _TEST_BUCKET)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)

    class _TestArchive:
        bucket = _TEST_BUCKET

    assert _is_isolated_execution(database_url=_TEST_DB, archive_backend=_TestArchive()) is True


def test_bare_flag_does_not_authorize_isolation_with_production(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("PRODUCTION_DATABASE_URL", _PROD_DB)
    assert _is_isolated_execution(isolated_test=True) is False


def test_production_context_cannot_use_historical_quarter(monkeypatch) -> None:
    """Production resources must never enter the isolated bypass."""
    _discover(monkeypatch, _fake_index("2026-Q2"))
    monkeypatch.setenv("DATABASE_URL", _PROD_DB)
    monkeypatch.setenv("SEC_ARCHIVE_BUCKET", _PROD_BUCKET)
    from data.acquisition_state import resolve_retention_reference_period

    class _ProdArchive:
        bucket = _PROD_BUCKET

    with pytest.raises(ValueError, match="Stale reference_period"):
        resolve_retention_reference_period(
            "2024-Q1",
            end_period="2006-Q1",
            database_url=_PROD_DB,
            archive_backend=_ProdArchive(),
        )


# ---------------------------------------------------------------------------
# Explicit test flags never bypass resource verification
# ---------------------------------------------------------------------------


def test_explicit_flags_reject_concrete_production_resources(monkeypatch) -> None:
    """Flags alone must not authorize isolation while real resources are supplied."""
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)

    class _ProdArchive:
        bucket = _PROD_BUCKET

    assert (
        _is_isolated_execution(
            database_url=_PROD_DB, archive_backend=_ProdArchive(), isolated=True
        )
        is False
    )
    assert (
        _is_isolated_execution(
            database_url=_PROD_DB, archive_backend=_ProdArchive(), isolated_test=True
        )
        is False
    )
    # A database alone, or an archive alone, is also a concrete resource.
    assert _is_isolated_execution(database_url=_PROD_DB, isolated=True) is False
    assert _is_isolated_execution(archive_backend=_ProdArchive(), isolated_test=True) is False


def test_flags_and_resolve_reject_production_resources_without_indicators(
    monkeypatch,
) -> None:
    """Production resources are denied even when PRODUCTION_* is not set."""
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    _discover(monkeypatch, _fake_index("2026-Q2"))

    class _ProdArchive:
        bucket = _PROD_BUCKET

    assert (
        _is_isolated_execution(database_url=_PROD_DB, archive_backend=_ProdArchive())
        is False
    )

    # The production path must be taken: an older explicit quarter is stale.
    with pytest.raises(ValueError, match="Stale reference_period"):
        resolve_retention_reference_period(
            "2024-Q1",
            database_url=_PROD_DB,
            archive_backend=_ProdArchive(),
            isolated=True,
            isolated_test=True,
        )


def test_flags_reject_partial_or_missing_test_identity(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)

    class _TestArchive:
        bucket = _TEST_BUCKET

    # Partial test configuration: the bucket identity is missing.
    assert (
        _is_isolated_execution(
            database_url=_TEST_DB, archive_backend=_TestArchive(), isolated=True
        )
        is False
    )

    # Both test identities configured, but the actual identity is missing.
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)
    assert _is_isolated_execution(isolated=True) is False

    # Both configured and both matching: isolation is verified.
    assert (
        _is_isolated_execution(
            database_url=_TEST_DB, archive_backend=_TestArchive(), isolated=True
        )
        is True
    )


def test_flags_reject_mismatched_test_identity(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)

    class _WrongArchive:
        bucket = "some-other-bucket"

    assert (
        _is_isolated_execution(
            database_url=_TEST_DB, archive_backend=_WrongArchive(), isolated_test=True
        )
        is False
    )
    assert (
        _is_isolated_execution(
            database_url=_PROD_DB,
            archive_backend=None,
            isolated=True,
            isolated_test=True,
        )
        is False
    )


def test_flags_allow_resource_free_unit_context_only(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    assert _is_isolated_execution(isolated=True) is True
    assert _is_isolated_execution(isolated_test=True) is True


def test_production_indicators_beat_flags_and_resources(monkeypatch) -> None:
    from data.acquisition_state import _is_isolated_execution

    _clear_isolation_env(monkeypatch)
    monkeypatch.setenv("PRODUCTION_DATABASE_URL", _PROD_DB)
    monkeypatch.setenv("PRODUCTION_R2_BUCKET", _PROD_BUCKET)
    monkeypatch.setenv("LEAN_TEST_DATABASE_URL", _TEST_DB)
    monkeypatch.setenv("LEAN_TEST_R2_BUCKET", _TEST_BUCKET)

    class _TestArchive:
        bucket = _TEST_BUCKET

    assert (
        _is_isolated_execution(
            database_url=_TEST_DB, archive_backend=_TestArchive(), isolated=True
        )
        is False
    )


# ---------------------------------------------------------------------------
# SEC discovery runs before database initialization
# ---------------------------------------------------------------------------


def _prepare_env(monkeypatch, tmp_path: Path, name: str):
    db_file = tmp_path / f"{name}.db"
    archive_dir = tmp_path / f"{name}_archive"
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{db_file}")
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))
    return db_file, archive_dir


def test_discovery_failure_prevents_database_and_archive_initialization(
    monkeypatch, tmp_path: Path
) -> None:
    """The real entry point must stop before schema, archive or ingestion work."""
    import main
    import data.acquisition_state as acq

    db_file, archive_dir = _prepare_env(monkeypatch, tmp_path, "fail_closed")

    manager = AcquisitionStateManager(f"sqlite:///{db_file}")
    manager.record_period_completion("2025-Q1", 1, 1, 0, 0, 0)
    rows_before = len(manager.get_completed_periods())

    events: list[str] = []

    def fail_discovery(*args, **kwargs):
        events.append("discovery")
        raise RuntimeError("SEC index page is unreachable")

    monkeypatch.setattr(acq, "discover_sec_dataset_index", fail_discovery)

    def fail_init(*args, **kwargs):
        events.append("initialize_database")
        raise AssertionError("database initialization must not run before discovery")

    monkeypatch.setattr(acq, "initialize_database", fail_init)

    def fail_archive(*args, **kwargs):
        events.append("archive")
        raise AssertionError("the archive backend must not be created before discovery")

    monkeypatch.setattr("archive.get_archive_backend", fail_archive)

    def fail_download(*args, **kwargs):
        events.append("download")
        raise AssertionError("no ingestion may start before discovery succeeds")

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", fail_download
    )

    with pytest.raises(
        ValueError, match="could not be verified|SEC index discovery failed"
    ):
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q1"
        )

    assert events == ["discovery"]
    assert len(manager.get_completed_periods()) == rows_before
    assert manager.get_completed_periods() == ["2025-Q1"]
    assert not archive_dir.exists() or list(archive_dir.rglob("*")) == []


def test_successful_discovery_initializes_database_and_ingests(
    monkeypatch, tmp_path: Path
) -> None:
    """A verified SEC index proceeds through the intended initialization path."""
    import main
    import data.acquisition_state as acq

    db_file, archive_dir = _prepare_env(monkeypatch, tmp_path, "success")

    calls: list[str] = []

    monkeypatch.setattr(
        acq, "discover_sec_dataset_index", lambda *a, **k: _fake_index_snapshot("2006-Q1")
    )

    original_init = acq.initialize_database

    def tracking_init(url):
        calls.append("initialize_database")
        return original_init(url)

    monkeypatch.setattr(acq, "initialize_database", tracking_init)

    def mock_download(year, qtr, user_agent, target_path, *, url=""):
        calls.append("download")
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("test.txt", "data")
        return target_path

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download
    )
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    ret = main.run_historical_acquisition(
        "2006-Q1", "2006-Q1", reference_period="2006-Q1", force=True
    )

    assert ret == 0
    assert "initialize_database" in calls
    assert "download" in calls
    assert db_file.exists()
    assert AcquisitionStateManager(f"sqlite:///{db_file}").get_completed_periods() == [
        "2006-Q1"
    ]
    assert list(archive_dir.rglob("*"))


# ---------------------------------------------------------------------------
# Acquisition period input is validated before any infrastructure
# ---------------------------------------------------------------------------


def _db_state(db_file: Path):
    with sqlite3.connect(str(db_file)) as conn:
        return conn.execute(
            "SELECT period, status FROM ingestion_state ORDER BY period"
        ).fetchall()


def _guard_infrastructure(monkeypatch, acq, events):
    """Fail the test if any infrastructure, network or ingestion call is reached."""

    def guard(name):
        def _fail(*args, **kwargs):
            events.append(name)
            raise AssertionError(f"{name} must not run for invalid period input")

        return _fail

    monkeypatch.setattr(acq, "discover_sec_dataset_index", guard("discovery"))
    monkeypatch.setattr(acq, "initialize_database", guard("initialize_database"))
    monkeypatch.setattr("archive.get_archive_backend", guard("archive_backend"))
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", guard("download")
    )
    monkeypatch.setattr(
        "storage.repository.store_bulk_insider_transactions", guard("ingestion")
    )
    monkeypatch.setattr("storage.repository.store_provenance", guard("provenance"))


@pytest.mark.parametrize(
    "start_period,end_period,expected",
    [
        ("not-a-period", "2006-Q2", "Invalid start_period"),
        ("2006", "2006-Q2", "Invalid start_period"),
        ("2006-Q", "2006-Q2", "Invalid start_period"),
        ("2006-Q0", "2006-Q2", "Invalid start_period"),
        ("2006-Q5", "2006-Q6", "Invalid start_period"),
        ("2006-Q1", "2006-Q", "Invalid end_period"),
        ("2006-Q1", "abcd-Q2", "Invalid end_period"),
        ("2006-Q1", "2006-Q9", "Invalid end_period"),
        ("2006-Q1", "2006-Q0", "Invalid end_period"),
        ("2006-Q3", "2006-Q2", "later than end_period"),
        ("2026-Q2", "2006-Q1", "later than end_period"),
        ("", "2006-Q1", "start_period is required"),
        ("2006-Q1", "   ", "end_period is required"),
    ],
)
def test_invalid_period_inputs_stop_before_infrastructure(
    monkeypatch, tmp_path: Path, start_period, end_period, expected
) -> None:
    """The real entry point rejects bad periods before any side effect."""
    import main
    import data.acquisition_state as acq

    db_file, archive_dir = _prepare_env(monkeypatch, tmp_path, "invalid_input")
    db_url = f"sqlite:///{db_file}"
    manager = AcquisitionStateManager(db_url)
    manager.record_period_completion("2025-Q1", 1, 1, 0, 0, 0)
    rows_before = _db_state(db_file)

    events: list[str] = []
    _guard_infrastructure(monkeypatch, acq, events)

    with pytest.raises(ValueError, match=expected):
        main.run_historical_acquisition(
            start_period, end_period, reference_period="2026-Q2"
        )

    assert events == []
    assert _db_state(db_file) == rows_before
    assert not archive_dir.exists() or list(archive_dir.rglob("*")) == []


@pytest.mark.parametrize(
    "start_period,end_period",
    [("not-a-period", "2006-Q2"), ("2006-Q3", "2006-Q2")],
)
def test_invalid_period_inputs_rejected_before_reference_validation(
    monkeypatch, tmp_path: Path, start_period, end_period
) -> None:
    """Period validation does not depend on a valid reference or SEC discovery."""
    import main

    events: list[str] = []
    import data.acquisition_state as acq

    _prepare_env(monkeypatch, tmp_path, "invalid_before_ref")
    _guard_infrastructure(monkeypatch, acq, events)

    with pytest.raises(ValueError, match="Invalid|later than end_period"):
        main.run_historical_acquisition(
            start_period, end_period, reference_period=None
        )

    assert events == []


def test_valid_period_range_still_acquires_every_quarter(
    monkeypatch, tmp_path: Path
) -> None:
    """A valid inclusive range keeps working through the real entry point."""
    import main
    import data.acquisition_state as acq

    db_file, archive_dir = _prepare_env(monkeypatch, tmp_path, "valid_range")
    db_url = f"sqlite:///{db_file}"

    calls: list[str] = []

    monkeypatch.setattr(
        acq,
        "discover_sec_dataset_index",
        lambda *a, **k: _fake_index_snapshot("2006-Q1", "2006-Q2", "2006-Q3", "2026-Q2"),
    )
    original_init = acq.initialize_database

    def tracking_init(url):
        calls.append("initialize_database")
        return original_init(url)

    monkeypatch.setattr(acq, "initialize_database", tracking_init)

    def mock_download(year, qtr, user_agent, target_path, *, url=""):
        calls.append(f"download-{year}-Q{qtr}")
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("test.txt", "data")
        return target_path

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download
    )
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    ret = main.run_historical_acquisition(
        "2006-Q1", "2006-Q3", reference_period="2026-Q2", force=True
    )

    assert ret == 0
    assert "initialize_database" in calls
    assert [c for c in calls if c.startswith("download-")] == [
        "download-2006-Q1",
        "download-2006-Q2",
        "download-2006-Q3",
    ]
    assert AcquisitionStateManager(db_url).get_completed_periods() == [
        "2006-Q1",
        "2006-Q2",
        "2006-Q3",
    ]
    assert list(archive_dir.rglob("*"))
