#!/usr/bin/env python3
"""Evaluate and print the authoritative SEC production-readiness gate."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Mapping
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from monitoring.health import evaluate_production_readiness, load_production_readiness_evidence


def _default_evidence_paths() -> list[Path]:
    reports_dir = Path("reports")
    if not reports_dir.is_dir():
        return []
    return [
        path
        for path in sorted(reports_dir.glob("*.json"))
        if "readiness" in path.name.lower() or "evidence" in path.name.lower()
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Evaluate the SEC production-readiness gate.")
    parser.add_argument(
        "--evidence",
        action="append",
        default=[],
        help="Path to a JSON evidence report or directory. May be repeated.",
    )
    parser.add_argument(
        "--evidence-dir",
        default=None,
        help="Directory containing JSON evidence reports.",
    )
    parser.add_argument(
        "--no-default-evidence",
        action="store_true",
        help="Do not load reports from the default reports/ directory.",
    )
    args = parser.parse_args(argv)

    sources: list[Any] = list(args.evidence)
    if args.evidence_dir:
        sources.append(args.evidence_dir)
    if not args.no_default_evidence and not sources:
        sources.extend(str(path) for path in _default_evidence_paths())

    evidence = {}
    if sources:
        loaded = load_production_readiness_evidence(sources)
        if isinstance(loaded, Mapping):
            evidence = dict(loaded)
        else:
            evidence = {"_items": list(loaded)}

    result = evaluate_production_readiness(evidence)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result.get("ready") else 1


if __name__ == "__main__":
    raise SystemExit(main())
PY