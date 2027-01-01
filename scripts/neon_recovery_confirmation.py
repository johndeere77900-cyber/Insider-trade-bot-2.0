"""Validation helpers for the guarded Neon retention recovery workflow.

The confirmation token must be supplied explicitly by the caller. This module
never substitutes a default token and never prints the token.
"""

from __future__ import annotations

import argparse
import sys
from typing import Any

CONFIRM_TOKEN = "RECOVER_NEON_RETENTION_2023Q4_2024Q3"
VALID_MODES = ("DRY_RUN", "EXECUTE")


class RecoveryConfirmationError(ValueError):
    """Raised when recovery mode or confirmation is invalid."""


def validate_recovery_confirmation(mode: Any, confirm_execute: Any) -> str:
    """Validate mode and confirmation and return the normalized mode string.

    Returns ``"dry-run"`` or ``"execute"``. Raises ``RecoveryConfirmationError``
    for blank/incorrect/whitespace-only/malformed confirmations in EXECUTE mode.
    """

    normalized_mode = str(mode or "").strip().upper()
    if not normalized_mode:
        normalized_mode = "DRY_RUN"
    if normalized_mode not in VALID_MODES:
        raise RecoveryConfirmationError(f"Unsupported recovery mode: {normalized_mode!r}")

    normalized_confirm = "" if confirm_execute is None else str(confirm_execute)

    if normalized_mode == "EXECUTE":
        # Exact match only: no trimming, no default substitution, no fallback.
        if normalized_confirm != CONFIRM_TOKEN:
            raise RecoveryConfirmationError(
                "confirm_execute must exactly equal the required recovery token."
            )

    return "execute" if normalized_mode == "EXECUTE" else "dry-run"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate Neon recovery confirmation.")
    parser.add_argument("--mode", default="")
    parser.add_argument("--confirm-execute", default="")
    parser.add_argument("--output", default="")
    args = parser.parse_args(argv)

    try:
        value = validate_recovery_confirmation(args.mode, args.confirm_execute)
    except RecoveryConfirmationError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    line = f"value={value}"
    if args.output:
        with open(args.output, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")
    else:
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
