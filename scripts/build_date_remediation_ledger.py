"""Build a reversible, source-linked SEC date-remediation ledger.

Consumes a read-only SEC date-diagnostics JSON report produced by
scripts/diagnose_sec_date_validation.py and emits a remediation ledger that
accounts for every affected record. No dates are invented or changed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

_REQUIRED_INPUT_FIELDS = ("affected_records",)


def _safe_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value)
    return text if text != "" else None


def _classify_record(rec: Dict[str, Any]) -> Dict[str, Any]:
    period = str(rec.get("period") or "")
    issues = rec.get("issues") or []
    categories = {str(i.get("category") or "") for i in issues}
    fields = {str(i.get("field") or "") for i in issues}

    # Classification is descriptive only; no date is proposed.
    if "temporal_inconsistency" in categories:
        classification = "temporal_inconsistency_unresolved"
        rationale = "Transaction date is more than 365 days after filing date; source value preserved pending policy decision."
    elif "transaction_date" in fields and any(
        i.get("category") == "invalid_format" and i.get("rule") == "iso_date" for i in issues
    ):
        classification = "transaction_date_unrecognized_format"
        rationale = "Source date string is not in a recognized parseable format; original value preserved."
    elif "date_of_orig_submission" in fields and any(
        i.get("category") == "invalid_format" and i.get("rule") == "iso_date" for i in issues
    ):
        classification = "submission_date_unrecognized_format"
        rationale = "Source submission date string is not in a recognized parseable format; original value preserved."
    else:
        classification = "other_validation_issue"
        rationale = "Validation issue not in a known date class; original value preserved."

    amendment = bool(rec.get("amendment_indicator"))
    derivative = str(rec.get("transaction_type") or "").lower() == "derivative"

    return {
        "period": period,
        "row_ordinal": rec.get("row_ordinal"),
        "transaction_type": rec.get("transaction_type"),
        "derivative": derivative,
        "amendment": amendment,
        "original_transaction_date": rec.get("original_transaction_date"),
        "parsed_transaction_date": rec.get("parsed_transaction_date"),
        "original_filing_date": rec.get("original_filing_date"),
        "parsed_filing_date": rec.get("parsed_filing_date"),
        "original_submission_date": rec.get("original_original_submission_date"),
        "parsed_submission_date": rec.get("parsed_original_submission_date"),
        "validation_category": rec.get("validation_category"),
        "validation_field": rec.get("validation_field"),
        "validation_rule": rec.get("validation_rule"),
        "temporal_difference_days": rec.get("temporal_difference_days"),
        "classification": classification,
        "remediation_classification": {
            "temporal_inconsistency_unresolved": "QUARANTINED_TEMPORAL",
            "transaction_date_unrecognized_format": "QUARANTINED_AMBIGUOUS",
            "submission_date_unrecognized_format": "QUARANTINED_AMBIGUOUS",
        }.get(classification, "UNRESOLVED_SOURCE_UNAVAILABLE"),
        "rationale": rationale,
        # No proposed value: never invent dates.
        "proposed_normalized_value": None,
        "approval_state": "not_approved",
        "reversal": "No production change performed; source values unchanged.",
    }


def build_ledger(report: Dict[str, Any]) -> Dict[str, Any]:
    affected = report.get("affected_records") or report.get("records") or []
    if not isinstance(affected, list):
        raise ValueError("Diagnostic report must contain an affected_records list.")

    ledger_entries: List[Dict[str, Any]] = []
    for rec in affected:
        if not isinstance(rec, dict):
            continue
        ledger_entries.append(_classify_record(rec))

    # Counts by classification.
    counts: Dict[str, int] = {}
    remediation_counts: Dict[str, int] = {}
    for entry in ledger_entries:
        counts[entry["classification"]] = counts.get(entry["classification"], 0) + 1
        remediation_counts[entry["remediation_classification"]] = (
            remediation_counts.get(entry["remediation_classification"], 0) + 1
        )

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source_report_commit": report.get("commit_sha"),
        "total_affected_records": len(ledger_entries),
        "classifications": counts,
        "remediation_classifications": remediation_counts,
        "invented_dates": 0,
        "records": ledger_entries,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Build a date remediation ledger from a diagnostics report.")
    parser.add_argument("--input", required=True, help="Path to sec-date-diagnostics JSON report.")
    parser.add_argument("--output", required=True, help="Path for the remediation ledger JSON.")
    args = parser.parse_args(argv)

    in_path = Path(args.input)
    if not in_path.exists():
        print(f"ERROR: input not found: {in_path}", file=__import__("sys").stderr)
        return 1

    with open(in_path, encoding="utf-8") as handle:
        report = json.load(handle)

    if not isinstance(report, dict) or not (report.get("affected_records") or report.get("records")):
        print("ERROR: input is not a valid date-diagnostics report.", file=__import__("sys").stderr)
        return 1

    ledger = build_ledger(report)
    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as handle:
        json.dump(ledger, handle, indent=2)

    print(f"Ledger written: {out_path}")
    print(f"Total affected records: {ledger['total_affected_records']}")
    print(f"Classifications: {ledger['classifications']}")
    print(f"Invented dates: {ledger['invented_dates']}")
    return 0


if __name__ == "__main__":
    import sys

    raise SystemExit(main())
