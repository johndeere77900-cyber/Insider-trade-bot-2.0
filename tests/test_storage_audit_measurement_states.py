"""Regression tests for explicit storage audit measurement states."""

from __future__ import annotations

import sqlite3
import tempfile
import os
from unittest.mock import patch

from database.connection import initialize_database
from scripts.storage_audit import run_storage_audit


def _db_url() -> str:
    d = tempfile.mkdtemp()
    return "sqlite:///" + os.path.join(d, "t.db")


def test_legitimate_zero_is_measured() -> None:
    url = _db_url()
    initialize_database(url)
    result = run_storage_audit(url)
    assert result["measurement_states"]["insider_transactions_row_count"] == "measured"
    assert result["measurement_records"]["insider_transactions_row_count"]["value"] == 0
    assert result["measurement_records"]["insider_transactions_row_count"]["state"] == "measured"


class _FailingConn:
    def execute(self, *a, **k):
        raise PermissionError("permission denied for relation")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass


def test_permission_failure_state() -> None:
    url = _db_url()
    initialize_database(url)
    with patch("scripts.storage_audit.connect", return_value=_FailingConn()):
        result = run_storage_audit(url)
    assert result["measurement_states"]["insider_transactions_row_count"] == "permission_denied"


class _QueryFailingConn:
    def execute(self, *a, **k):
        raise RuntimeError("syntax error in query")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass


def test_query_failure_state() -> None:
    url = _db_url()
    initialize_database(url)
    with patch("scripts.storage_audit.connect", return_value=_QueryFailingConn()):
        result = run_storage_audit(url)
    assert result["measurement_states"]["insider_transactions_row_count"] == "query_failed"


def test_unsupported_measurement_state() -> None:
    url = _db_url()
    initialize_database(url)
    result = run_storage_audit(url)
    # Dead tuples are unsupported on SQLite backend.
    assert result["measurement_states"]["dead_tuples"] == "unsupported"
    # Estimated reusable space is never claimed as measured.
    assert result["measurement_states"]["estimated_reusable_bytes"] == "unsupported"
