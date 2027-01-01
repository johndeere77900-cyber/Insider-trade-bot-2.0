#!/usr/bin/env python3
"""Read-only verification of FMP corporate-actions authentication and response shape."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def _commit_sha() -> str:
    sha = os.getenv("GITHUB_SHA", "").strip()
    if sha:
        return sha
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL
        ).strip()
    except Exception:
        return "unknown"


def main() -> int:
    report_path = Path(os.getenv("CA_REPORT_PATH", "reports/corporate-actions-readonly-verification.json"))
    report_path.parent.mkdir(parents=True, exist_ok=True)

    started_at = datetime.now(timezone.utc).isoformat()
    api_key_present = bool(os.getenv("FMP_API_KEY", "").strip())
    base_url = os.getenv("FMP_BASE_URL", "https://financialmodelingprep.com/stable").strip()

    result: dict[str, object] = {
        "started_at": started_at,
        "commit_sha": _commit_sha(),
        "secret_present": api_key_present,
        "base_url": base_url,
        "symbol": "AAPL",
        "splits_count": 0,
        "dividends_count": 0,
        "request_success": False,
        "validation_passed": False,
        "error": None,
    }

    if not api_key_present:
        result["error"] = "FMP_API_KEY is not present in the environment."
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        report_path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        print("Corporate actions verification FAILED: API key not present.")
        return 1

    try:
        from data.providers.fmp_corporate_actions import FMPCorporateActionsProvider

        provider = FMPCorporateActionsProvider(api_key=os.environ["FMP_API_KEY"].strip(), base_url=base_url, timeout=30)
        splits = provider.get_splits(symbol="AAPL")
        dividends = provider.get_dividends(symbol="AAPL")
        result["splits_count"] = len(splits)
        result["dividends_count"] = len(dividends)

        # Basic shape validation
        for item in splits:
            if not isinstance(item, dict):
                raise ValueError("Split record is not a dict.")
            if "action_type" not in item or item.get("action_type") != "split":
                raise ValueError(f"Unexpected split record: {item}")
        for item in dividends:
            if not isinstance(item, dict):
                raise ValueError("Dividend record is not a dict.")
            if "action_type" not in item or item.get("action_type") != "dividend":
                raise ValueError(f"Unexpected dividend record: {item}")

        # At least one of splits/dividends should be non-empty for AAPL
        if len(splits) == 0 and len(dividends) == 0:
            raise ValueError("No corporate actions returned for AAPL.")

        result["request_success"] = True
        result["validation_passed"] = True
        result["error"] = None
        print(f"Corporate actions verification PASSED: {len(splits)} splits, {len(dividends)} dividends.")
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)
        key = os.getenv("FMP_API_KEY", "").strip()
        if key:
            msg = msg.replace(key, "***REDACTED***")
        result["error"] = msg
        result["request_success"] = False
        result["validation_passed"] = False
        print(f"Corporate actions verification FAILED: {msg}")

    result["finished_at"] = datetime.now(timezone.utc).isoformat()
    report_path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return 0 if result["validation_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
PY