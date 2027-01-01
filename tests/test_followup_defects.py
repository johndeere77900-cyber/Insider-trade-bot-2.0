"""Regression tests for ordinary defects discovered in the follow-up pass."""

from __future__ import annotations

import os
import tempfile
import typing

from database.connection import initialize_database
from scripts.storage_maintenance import verify_maintenance
from scripts.verify_r2_readonly import verify_write_database_identity
from data.acquisition_state import SecDatasetIndex


def test_acquisition_state_type_hints_resolve() -> None:
    hints = typing.get_type_hints(SecDatasetIndex)
    assert "published_urls" in hints


def test_storage_maintenance_sqlite_verify_runs() -> None:
    db_dir = tempfile.mkdtemp()
    db_path = os.path.join(db_dir, "maintenance.db")
    db_url = f"sqlite:///{db_path}"
    initialize_database(db_url)
    result = verify_maintenance(db_url)
    assert result["unique_constraint_exists"] is True


def test_verify_write_database_identity_sqlite() -> None:
    db_dir = tempfile.mkdtemp()
    db_path = os.path.join(db_dir, "identity.db")
    db_url = f"sqlite:///{db_path}"
    initialize_database(db_url)
    result = verify_write_database_identity(db_url)
    assert result["identity_verified"] is True
