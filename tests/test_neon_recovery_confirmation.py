"""Regression tests for Neon retention recovery confirmation handling."""

from __future__ import annotations

from pathlib import Path

from scripts.neon_recovery_confirmation import (
    CONFIRM_TOKEN,
    RecoveryConfirmationError,
    validate_recovery_confirmation,
)

WORKFLOW = Path(".github/workflows/neon-retention-recovery.yml")


def test_blank_confirmation_rejected() -> None:
    try:
        validate_recovery_confirmation("EXECUTE", "")
    except RecoveryConfirmationError:
        return
    raise AssertionError("blank confirmation must be rejected")


def test_incorrect_confirmation_rejected() -> None:
    try:
        validate_recovery_confirmation("EXECUTE", "WRONG")
    except RecoveryConfirmationError:
        return
    raise AssertionError("incorrect confirmation must be rejected")


def test_whitespace_confirmation_rejected() -> None:
    try:
        validate_recovery_confirmation("EXECUTE", "   ")
    except RecoveryConfirmationError:
        return
    raise AssertionError("whitespace confirmation must be rejected")


def test_exact_token_accepted() -> None:
    assert validate_recovery_confirmation("EXECUTE", CONFIRM_TOKEN) == "execute"


def test_dry_run_does_not_require_confirmation() -> None:
    assert validate_recovery_confirmation("DRY_RUN", "") == "dry-run"


def test_workflow_has_no_default_token_substitution() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "RECOVERY_CONFIRM: RECOVER_NEON_RETENTION" not in text
    assert "confirm_execute ||" not in text


def test_workflow_dry_run_does_not_use_write_credential() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "Run recovery (dry-run)" in text
    # The dry-run step must not reference the write-capable DATABASE_URL secret.
    dry_idx = text.index("Run recovery (dry-run)")
    exec_idx = text.index("Run recovery (execute)")
    dry_block = text[dry_idx:exec_idx]
    assert "secrets.DATABASE_URL" not in dry_block
    assert "DATABASE_READ_ONLY_URL" in dry_block


def test_workflow_execute_requires_validation() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "needs: validate" in text
    assert "needs.validate.result == 'success'" in text
