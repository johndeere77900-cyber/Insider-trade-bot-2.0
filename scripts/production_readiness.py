#!/usr/bin/env python3
"""Evaluate and print the authoritative SEC production-readiness gate."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from monitoring.health import evaluate_production_readiness


def main() -> int:
    # Fail-closed default: no evidence supplied means not verified.
    result = evaluate_production_readiness({})
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result.get("ready") else 1


if __name__ == "__main__":
    raise SystemExit(main())
PY