"""Focused PostgreSQL integration test for PR #30 provenance migration.

This test exercises the real PostgreSQL migration and ``store_provenance()``
upsert behavior against a dedicated, disposable PostgreSQL instance.

Safety model
------------
The test is destructive: it drops and recreates the ``provenance`` table.
It therefore fails closed unless the whole environment is provably disposable:

1. ``POSTGRES_TEST_URL`` must be set. ``DATABASE_URL`` is never used.
2. The URL must name the designated database ``pr30_test``.
3. The URL host must be a loopback address, ``localhost`` or ``127.0.0.1``,
   or an explicitly approved local Unix socket directory.
4. Every connection used by the test - including connections opened inside
   application helpers - is wrapped by a guard that inspects the live server
   with ``current_database()``, ``inet_server_addr()`` and
   ``inet_server_port()`` before it is handed to the caller.
5. Any missing, ambiguous or failed check raises ``RuntimeError`` before any
   destructive SQL runs.

A local port forward or proxy can still route a loopback connection to another
server. These checks therefore do not give absolute protection. The disposable
CI service and its isolated credentials are the primary safety boundary.
"""

from __future__ import annotations

import ipaddress
import os
import socket

import pytest

import database.connection as db_connection
import storage.repository as storage_repository
from database.connection import initialize_database, is_postgresql_url
from storage.repository import (
    get_dataset_period_provenance,
    store_provenance,
)

# The real connection factory, captured before any guard is installed.
_real_connect = db_connection.connect

DESIGNATED_TEST_DATABASE = "pr30_test"

# Explicitly approved local Unix socket directories.
APPROVED_SOCKET_DIRECTORIES = (
    "/var/run/postgresql",
    "/tmp",
)

# Loopback host names that are always accepted.
APPROVED_LOOPBACK_HOSTNAMES = (
    "localhost",
    "localhost.localdomain",
    "ip6-localhost",
)

DEFAULT_POSTGRES_PORT = 5432


# ---------------------------------------------------------------------------
# URL policy
# ---------------------------------------------------------------------------


def _pg_url() -> str:
    # Require the dedicated disposable PostgreSQL test database URL.
    # Never fall back to DATABASE_URL, which may target production.
    return (os.getenv("POSTGRES_TEST_URL") or "").strip()


def _resolve_pg_url() -> str:
    """Return the test URL, or skip before any connection is opened."""
    pg_url = _pg_url()
    if not pg_url or not is_postgresql_url(pg_url):
        pytest.skip(
            "PostgreSQL test database not available: POSTGRES_TEST_URL must "
            "be set to a postgresql:// URL."
        )
    return pg_url


def _parse_pg_url(pg_url: str) -> tuple[str, int]:
    """Parse the URL and enforce the database name and local-host policy."""
    if not pg_url or not is_postgresql_url(pg_url):
        raise RuntimeError(
            "Safety policy: POSTGRES_TEST_URL must be a postgresql:// URL."
        )

    try:
        import psycopg.conninfo
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise RuntimeError(
            "Safety policy: psycopg is required to inspect the test URL."
        ) from exc

    try:
        params = psycopg.conninfo.conninfo_to_dict(pg_url)
    except Exception as exc:
        raise RuntimeError(
            "Safety policy: could not parse POSTGRES_TEST_URL."
        ) from exc

    database = params.get("dbname")
    if database != DESIGNATED_TEST_DATABASE:
        raise RuntimeError(
            "Refusing to run the destructive provenance migration test: URL "
            f"database is {database!r}, expected {DESIGNATED_TEST_DATABASE!r}."
        )

    host = (params.get("host") or "").strip()
    if not host:
        raise RuntimeError(
            "Safety policy: POSTGRES_TEST_URL must name an explicit loopback "
            "host or an approved local Unix socket directory."
        )

    try:
        port = int(params.get("port") or DEFAULT_POSTGRES_PORT)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            "Safety policy: POSTGRES_TEST_URL has an invalid port."
        ) from exc

    if host.startswith("/"):
        _assert_approved_socket_directory(host)
    else:
        _assert_loopback_host(host)

    return host, port


def _assert_approved_socket_directory(socket_directory: str) -> None:
    """Fail closed unless the socket directory is an approved local path."""
    if not os.path.isabs(socket_directory):
        raise RuntimeError(
            "Safety policy: Unix socket directory must be an absolute path, "
            f"got {socket_directory!r}."
        )

    resolved = os.path.realpath(socket_directory)
    for approved in APPROVED_SOCKET_DIRECTORIES:
        if resolved == approved or resolved.startswith(approved + os.sep):
            return

    raise RuntimeError(
        "Safety policy: Unix socket directory is not approved for the "
        f"destructive test: {socket_directory!r}."
    )


def _assert_loopback_host(host: str) -> None:
    """Fail closed unless the URL host is loopback, checked before connect."""
    candidate = host.strip("[]")

    try:
        address = ipaddress.ip_address(candidate)
    except ValueError:
        address = None

    if address is not None:
        if not address.is_loopback:
            raise RuntimeError(
                "Refusing to run the destructive provenance migration test: "
                f"URL host {host!r} is not a loopback address."
            )
        return

    if candidate.lower() in APPROVED_LOOPBACK_HOSTNAMES:
        return

    # Resolve other names and require every result to be loopback. This runs
    # before any database connection is opened.
    try:
        infos = socket.getaddrinfo(candidate, None, proto=socket.IPPROTO_TCP)
    except OSError as exc:
        raise RuntimeError(
            "Safety policy: could not resolve the test host "
            f"{host!r}; refusing to connect."
        ) from exc

    addresses = {info[4][0] for info in infos}
    if not addresses:
        raise RuntimeError(
            "Safety policy: the test host "
            f"{host!r} did not resolve to any address; refusing to connect."
        )

    for value in addresses:
        try:
            parsed = ipaddress.ip_address(value.split("%", 1)[0])
        except ValueError as exc:
            raise RuntimeError(
                "Safety policy: the test host "
                f"{host!r} resolved to an unreadable address {value!r}."
            ) from exc
        if not parsed.is_loopback:
            raise RuntimeError(
                "Refusing to run the destructive provenance migration test: "
                f"URL host {host!r} resolves to non-loopback address "
                f"{value!r}."
            )


# ---------------------------------------------------------------------------
# Live server policy
# ---------------------------------------------------------------------------


def _assert_isolated_server(
    database: object,
    server_address: object,
    server_port: object,
    url_host: str,
    url_port: int,
) -> None:
    """Fail closed unless the live server reports a disposable local target."""
    if database != DESIGNATED_TEST_DATABASE:
        raise RuntimeError(
            "Refusing to run the destructive provenance migration test: "
            f"connected database is {database!r}, expected "
            f"{DESIGNATED_TEST_DATABASE!r}."
        )

    url_uses_socket = url_host.startswith("/")

    if server_address is None:
        # A NULL inet_server_addr() means a Unix socket connection.
        if not url_uses_socket:
            raise RuntimeError(
                "Safety policy: the URL uses TCP but the server connection is "
                "a Unix socket; refusing to continue."
            )
        if server_port is not None:
            raise RuntimeError(
                "Safety policy: the server reported a TCP port "
                f"{server_port!r} for a Unix socket connection; refusing to "
                "continue."
            )
        return

    if url_uses_socket:
        raise RuntimeError(
            "Safety policy: the URL uses a Unix socket but the server "
            "connection is TCP; refusing to continue."
        )

    if server_port is None:
        raise RuntimeError(
            "Safety policy: the server did not report inet_server_port()."
        )

    if int(server_port) != url_port:
        raise RuntimeError(
            "Safety policy: the server port "
            f"{server_port!r} does not match the URL port {url_port!r}."
        )

    try:
        address = ipaddress.ip_address(str(server_address).split("%", 1)[0])
    except ValueError as exc:
        raise RuntimeError(
            "Safety policy: could not read the server address "
            f"{server_address!r}."
        ) from exc

    if not address.is_loopback:
        raise RuntimeError(
            "Refusing to run the destructive provenance migration test: the "
            f"server address {server_address!r} is not loopback."
        )


def _assert_isolated_connection(conn: object, pg_url: str) -> None:
    """Validate one live connection against the isolation policy."""
    url_host, url_port = _parse_pg_url(pg_url)

    with conn.cursor() as cur:  # type: ignore[attr-defined]
        cur.execute(
            """
            SELECT
                current_database()::text,
                host(inet_server_addr()),
                inet_server_port()::int
            """
        )
        row = cur.fetchone()

    if row is None:
        raise RuntimeError(
            "Safety policy: the server did not answer the isolation query."
        )

    _assert_isolated_server(row[0], row[1], row[2], url_host, url_port)


# ---------------------------------------------------------------------------
# Guarded connection factory
# ---------------------------------------------------------------------------


def _build_guarded_connect(verified: list[str], connect_factory=None):
    """Return a connect() wrapper that applies the policy to every call."""

    real_connect = connect_factory or _real_connect

    def guarded_connect(database_url: str):
        if not database_url or not is_postgresql_url(database_url):
            raise RuntimeError(
                "Safety policy: this test may open PostgreSQL connections "
                "only."
            )

        # URL checks run before the connection is opened.
        _parse_pg_url(database_url)

        connection = real_connect(database_url)
        try:
            _assert_isolated_connection(connection, database_url)
        except BaseException:
            connection.close()
            raise

        verified.append(database_url)
        return connection

    return guarded_connect


def _open(pg_url: str):
    """Open a connection, requiring that the isolation guard is active."""
    if db_connection.connect is _real_connect:
        raise RuntimeError(
            "Safety policy: the isolation guard is not installed; refusing to "
            "open a connection."
        )
    return db_connection.connect(pg_url)


@pytest.fixture()
def isolated_pg(monkeypatch):
    """Provide the designated URL with the isolation guard installed."""
    pg_url = _resolve_pg_url()

    # Reject a non-designated database or remote host before connecting.
    _parse_pg_url(pg_url)

    verified: list[str] = []
    guard = _build_guarded_connect(verified)

    # Guard both the module-level factory and the name imported into the
    # storage repository, so connections opened by application helpers are
    # also checked.
    monkeypatch.setattr(db_connection, "connect", guard)
    monkeypatch.setattr(storage_repository, "connect", guard)

    yield pg_url, verified

    if not verified:
        pytest.fail(
            "Safety policy: no connection was verified; the guard did not run."
        )


# ---------------------------------------------------------------------------
# Negative safety tests
# ---------------------------------------------------------------------------


class _ConnectRecorder:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def __call__(self, database_url: str):
        self.calls.append(database_url)
        raise AssertionError(
            "Safety policy violated: a connection was opened when it must not "
            f"be opened: {database_url!r}"
        )


def test_missing_postgres_test_url_skips_without_connecting(monkeypatch):
    monkeypatch.delenv("POSTGRES_TEST_URL", raising=False)
    # A production-looking fallback must never be used.
    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql://postgres:postgres@127.0.0.1:5432/pr30_test",
    )

    recorder = _ConnectRecorder()
    monkeypatch.setattr(db_connection, "connect", recorder)
    monkeypatch.setattr(storage_repository, "connect", recorder)

    assert _pg_url() == ""

    with pytest.raises(pytest.skip.Exception):
        _resolve_pg_url()

    assert recorder.calls == []


@pytest.mark.parametrize(
    "value",
    [
        "sqlite:///data/insider_trade_bot.db",
        "not-a-url",
        "mysql://user:password@127.0.0.1:3306/pr30_test",
        "",
    ],
)
def test_non_postgres_url_skips_without_connecting(monkeypatch, value):
    monkeypatch.setenv("POSTGRES_TEST_URL", value)

    recorder = _ConnectRecorder()
    monkeypatch.setattr(db_connection, "connect", recorder)

    with pytest.raises(pytest.skip.Exception):
        _resolve_pg_url()

    assert recorder.calls == []


@pytest.mark.parametrize(
    "pg_url",
    [
        "postgresql://postgres:postgres@127.0.0.1:5432/other_test",
        "postgresql://postgres:postgres@127.0.0.1:5432/postgres",
        "postgresql://postgres:postgres@127.0.0.1:5432/pr30_test_backup",
        "postgresql://postgres:postgres@127.0.0.1:5432/",
        "postgresql://",
    ],
)
def test_non_designated_database_rejected_before_connecting(
    monkeypatch, pg_url
):
    recorder = _ConnectRecorder()
    monkeypatch.setattr(db_connection, "connect", recorder)
    monkeypatch.setattr(storage_repository, "connect", recorder)

    with pytest.raises(RuntimeError):
        _parse_pg_url(pg_url)

    assert recorder.calls == []


@pytest.mark.parametrize(
    "pg_url",
    [
        "postgresql://postgres:postgres@db.example.com:5432/pr30_test",
        "postgresql://postgres:postgres@10.0.0.5:5432/pr30_test",
        "postgresql://postgres:postgres@203.0.113.9:5432/pr30_test",
        "postgresql://postgres:postgres@[2001:db8::1]:5432/pr30_test",
        "postgresql://postgres:postgres@/pr30_test",
        "postgresql://postgres:postgres@example.invalid:5432/pr30_test",
    ],
)
def test_remote_host_rejected_before_connecting(monkeypatch, pg_url):
    recorder = _ConnectRecorder()
    monkeypatch.setattr(db_connection, "connect", recorder)
    monkeypatch.setattr(storage_repository, "connect", recorder)

    with pytest.raises(RuntimeError):
        _parse_pg_url(pg_url)

    assert recorder.calls == []


@pytest.mark.parametrize(
    "socket_directory",
    [
        "/home/runner/pgsocket",
        "/var/lib/postgresql/socket",
        "relative/socket",
    ],
)
def test_unapproved_socket_directory_rejected(socket_directory):
    pg_url = (
        "postgresql://postgres:postgres@"
        f"{socket_directory}:5432/pr30_test"
    )

    with pytest.raises(RuntimeError):
        _parse_pg_url(pg_url)


def test_remote_server_address_rejected():
    with pytest.raises(RuntimeError):
        _assert_isolated_server(
            "pr30_test", "10.0.0.5", 5432, "127.0.0.1", 5432
        )


def test_remote_server_address_rejected_for_hostname_url():
    with pytest.raises(RuntimeError):
        _assert_isolated_server(
            "pr30_test", "198.51.100.7", 5432, "localhost", 5432
        )


def test_other_database_server_identity_rejected():
    with pytest.raises(RuntimeError):
        _assert_isolated_server(
            "other_test", "127.0.0.1", 5432, "127.0.0.1", 5432
        )


def test_server_port_mismatch_rejected():
    with pytest.raises(RuntimeError):
        _assert_isolated_server("pr30_test", "127.0.0.1", 6432, "127.0.0.1", 5432)


def test_missing_server_port_rejected():
    with pytest.raises(RuntimeError):
        _assert_isolated_server("pr30_test", "127.0.0.1", None, "127.0.0.1", 5432)


def test_missing_server_address_rejected_for_tcp_url():
    with pytest.raises(RuntimeError):
        _assert_isolated_server("pr30_test", None, 5432, "127.0.0.1", 5432)


def test_socket_server_address_rejected_for_socket_url():
    with pytest.raises(RuntimeError):
        _assert_isolated_server("pr30_test", "127.0.0.1", 5432, "/tmp", 5432)


def test_socket_connection_with_tcp_port_rejected():
    with pytest.raises(RuntimeError):
        _assert_isolated_server("pr30_test", None, 5432, "/tmp", 5432)


def test_socket_connection_accepted():
    _assert_isolated_server("pr30_test", None, None, "/tmp", 5432)


@pytest.mark.parametrize(
    "pg_url",
    [
        "postgresql://postgres:postgres@127.0.0.1:5432/pr30_test",
        "postgresql://postgres:postgres@localhost:5432/pr30_test",
        "postgresql://postgres:postgres@[::1]:5432/pr30_test",
        "postgresql://postgres:postgres@/pr30_test?host=/tmp",
    ],
)
def test_approved_local_url_accepted(pg_url):
    _parse_pg_url(pg_url)


def test_guarded_connect_rejects_non_postgres_url():
    guard = _build_guarded_connect([])

    with pytest.raises(RuntimeError):
        guard("sqlite:///data/insider_trade_bot.db")


def test_guarded_connect_rejects_remote_url_before_connecting():
    verified: list[str] = []
    recorder = _ConnectRecorder()

    def fail_connect(database_url: str):
        recorder(database_url)
        raise AssertionError("unreachable")

    guard = _build_guarded_connect(verified, connect_factory=fail_connect)

    with pytest.raises(RuntimeError):
        guard(
            "postgresql://postgres:postgres@db.example.com:5432/pr30_test"
        )

    assert recorder.calls == []
    assert verified == []


def test_open_refuses_connection_without_guard(monkeypatch):
    monkeypatch.setattr(db_connection, "connect", _real_connect)

    with pytest.raises(RuntimeError):
        _open("postgresql://postgres:postgres@127.0.0.1:5432/pr30_test")


# ---------------------------------------------------------------------------
# Migration contract
# ---------------------------------------------------------------------------


def _column_info(pg_url: str) -> dict[str, tuple[str, str]]:
    with _open(pg_url) as conn:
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


def test_postgres_provenance_migration_contract(isolated_pg) -> None:
    pg_url, verified = isolated_pg

    # 1. Recreate the original pre-PR provenance schema (no archive columns).
    with _open(pg_url) as conn:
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
    with _open(pg_url) as conn:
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
    with _open(pg_url) as conn:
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
    with _open(pg_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM provenance WHERE record_id = 'LEGACY-ROW'"
            )
            assert cur.fetchone()[0] == 1

    # Every connection opened by this test must have passed the guard.
    assert verified, "no connection was verified against the isolation policy"
    assert len(verified) >= 10

    # The guard also covered connections opened inside application helpers.
    assert db_connection.connect is not _real_connect
    assert storage_repository.connect is not _real_connect
