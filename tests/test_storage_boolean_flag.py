"""Regression tests for the is_amendment boolean insertion path."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import database.connection as db_conn
import storage.repository as repo
from database.connection import connect, initialize_database
from research.research_data_access import query_insider_transactions

_PG_URL = "postgresql://user:pass@localhost:5432/testdb"
_IS_AMENDMENT_INDEX = 19


def _record(*, is_amendment, accession: str = "0001", record_hash: str = "hash1"):
    return SimpleNamespace(
        source="SEC",
        accession_number=accession,
        issuer_cik="100",
        issuer_name="Test Inc.",
        ticker="TST",
        reporting_owner_name="Owner",
        reporting_owner_cik="200",
        transaction_date="2026-01-01",
        filing_date="2026-01-02",
        form_type="4",
        transaction_code="P",
        security_title="Common Stock",
        shares=100.0,
        price_per_share=10.0,
        transaction_type="non_derivative",
        acquired_disposed="A",
        ownership_type="D",
        ownership_nature=None,
        source_url="http://example.com",
        is_amendment=is_amendment,
        date_of_orig_submission=None,
        raw_payload={"test": 1},
        record_hash=record_hash,
    )


def _mock_postgres(monkeypatch):
    mock_conn = MagicMock()
    mock_cursor = MagicMock()

    conn_cm = MagicMock()
    conn_cm.__enter__.return_value = mock_conn

    cursor_cm = MagicMock()
    cursor_cm.__enter__.return_value = mock_cursor
    mock_conn.cursor.return_value = cursor_cm

    monkeypatch.setattr(repo, "connect", lambda url: conn_cm)
    monkeypatch.setattr(db_conn, "connect", lambda url: conn_cm)
    monkeypatch.setattr(repo, "is_postgresql_url", lambda url: True)
    monkeypatch.setattr(repo, "initialize_database", lambda url: None)
    monkeypatch.setattr(repo, "count_records", lambda url, tbl: 1)
    return mock_conn, mock_cursor


@pytest.mark.parametrize("flag", [True, False])
def test_postgresql_bulk_insert_sends_genuine_boolean(monkeypatch, flag) -> None:
    _, mock_cursor = _mock_postgres(monkeypatch)

    repo.store_bulk_insider_transactions(_PG_URL, [_record(is_amendment=flag)])

    assert mock_cursor.executemany.call_count == 1
    rows = mock_cursor.executemany.call_args[0][1]
    value = rows[0][_IS_AMENDMENT_INDEX]
    assert value is flag
    assert type(value) is bool


@pytest.mark.parametrize(
    "raw,expected",
    [(True, True), (False, False), (None, False), (1, True), (0, False), ("", False)],
)
def test_amendment_normalization_stays_correct(monkeypatch, raw, expected) -> None:
    _, mock_cursor = _mock_postgres(monkeypatch)

    repo.store_bulk_insider_transactions(_PG_URL, [_record(is_amendment=raw)])

    rows = mock_cursor.executemany.call_args[0][1]
    value = rows[0][_IS_AMENDMENT_INDEX]
    assert value is expected
    assert type(value) is bool


def test_postgresql_single_insert_sends_genuine_boolean(monkeypatch) -> None:
    mock_conn, _ = _mock_postgres(monkeypatch)

    repo.store_insider_transaction(
        _PG_URL,
        source="SEC",
        accession_number="0001",
        issuer_cik="100",
        issuer_name="Test Inc.",
        raw_payload={"test": 1},
    )

    assert mock_conn.execute.called
    values = mock_conn.execute.call_args[0][1]
    value = values[_IS_AMENDMENT_INDEX]
    assert value is False
    assert type(value) is bool


def test_sqlite_bulk_insert_preserves_amendment_flags(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'sqlite_flag.db'}"
    initialize_database(db_url)

    inserted, duplicates = repo.store_bulk_insider_transactions(
        db_url,
        [
            _record(is_amendment=True, accession="acc-true", record_hash="hash-true"),
            _record(is_amendment=False, accession="acc-false", record_hash="hash-false"),
        ],
    )
    assert (inserted, duplicates) == (2, 0)

    with connect(db_url) as connection:
        rows = connection.execute(
            "SELECT accession_number, is_amendment FROM insider_transactions "
            "ORDER BY accession_number"
        ).fetchall()
    stored = {row["accession_number"]: row["is_amendment"] for row in rows}
    assert stored == {"acc-false": 0, "acc-true": 1}

    records = query_insider_transactions(db_url)
    flags = {r.accession_number: r.is_amendment for r in records}
    assert flags == {"acc-false": False, "acc-true": True}
    assert all(type(v) is bool for v in flags.values())


def test_sqlite_duplicate_detection_is_unchanged(tmp_path) -> None:
    db_url = f"sqlite:///{tmp_path / 'sqlite_dup.db'}"
    initialize_database(db_url)
    batch = [
        _record(is_amendment=True, accession="acc-true", record_hash="hash-true"),
        _record(is_amendment=False, accession="acc-false", record_hash="hash-false"),
    ]

    assert repo.store_bulk_insider_transactions(db_url, batch) == (2, 0)
    assert repo.store_bulk_insider_transactions(db_url, batch) == (0, 2)
    assert repo.count_records(db_url, "insider_transactions") == 2
