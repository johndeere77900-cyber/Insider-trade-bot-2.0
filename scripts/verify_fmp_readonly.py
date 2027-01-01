#!/usr/bin/env python3
"""Read-only verification of FMP market-data authentication and response shape.

This script performs a single bounded historical-price request for a well-known
symbol and writes a machine-readable report. It never prints or persists the API
key. It exits with a non-zero status on any verification failure.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

# Ensure the repository root is importable when invoked as scripts/verify_fmp_readonly.py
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
    report_path = Path(os.getenv("FMP_REPORT_PATH", "reports/fmp-readonly-verification.json"))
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
        "start_date": "2024-01-02",
        "end_date": "2024-01-05",
        "http_status": None,
        "record_count": 0,
        "request_success": False,
        "validation_passed": False,
        "error": None,
    }

    if not api_key_present:
        result["error"] = "FMP_API_KEY is not present in the environment."
        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        report_path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        print("FMP verification FAILED: API key not present.")
        return 1

    try:
        from data.providers.fmp_market_data import FMPMarketDataProvider

        provider = FMPMarketDataProvider(api_key=os.environ["FMP_API_KEY"].strip(), base_url=base_url, timeout=30)
        records = provider.get_historical_prices(
            symbol="AAPL", start_date="2024-01-02", end_date="2024-01-05"
        )
        result["http_status"] = 200
        result["record_count"] = len(records)
        if records and isinstance(records[0], dict):
            result["sample_record_keys"] = sorted(records[0].keys())
            result["sample_first_record"] = {
                k: ("<redacted>" if k.lower() in {"symbol"} else records[0].get(k))
                for k in records[0].keys()
            }
        else:
            result["sample_record_keys"] = []

        # Validation
        if not isinstance(records, list) or len(records) == 0:
            raise ValueError("Expected a non-empty list of price records.")

        for rec in records:
            if not isinstance(rec, dict):
                raise ValueError("Price record is not a dict.")
            if str(rec.get("symbol", "")).upper() != "AAPL":
                raise ValueError(f"Unexpected symbol in record: {rec.get('symbol')}")
            if not rec.get("price_date"):
                raise ValueError("Price record missing price_date.")
            # Accept close under common FMP field names
            close_val = rec.get("close")
            if close_val is None:
                close_val = rec.get("closePrice") or rec.get("closingPrice")
            if close_val is None:
                raise ValueError("Price record missing close price.")

        result["request_success"] = True
        result["validation_passed"] = True
        result["error"] = None
        print(f"FMP verification PASSED: {len(records)} records returned.")
    except Exception as exc:  # noqa: BLE001 - report any failure verbatim (masked)
        msg = str(exc)
        # Best-effort masking in case the key leaked into the message
        key = os.getenv("FMP_API_KEY", "").strip()
        if key:
            msg = msg.replace(key, "***REDACTED***")
        result["error"] = msg
        result["request_success"] = False
        result["validation_passed"] = False
        print(f"FMP verification FAILED: {msg}")

    result["finished_at"] = datetime.now(timezone.utc).isoformat()
    report_path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return 0 if result["validation_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
