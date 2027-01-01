from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from monitoring.health import (
    PRODUCTION_READINESS_CATEGORIES,
    evaluate_production_readiness,
    load_production_readiness_evidence,
)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _valid_evidence(category: str, **overrides) -> dict:
    now = _now()
    evidence = {
        "category": category,
        "source": "github-actions:read-only-verification",
        "verified_at": now.isoformat(),
        "git_commit": "0123456789abcdef0123456789abcdef01234567",
        "scope": "production-read-only",
        "environment": "production",
        "result": {"status": "PASS"},
        "measurements": {"checked": 1},
        "expires_at": (now + timedelta(days=1)).isoformat(),
    }
    if category in {"sec_acquisition", "historical_r2_archives", "provenance_and_integrity", "end_to_end_verification"}:
        evidence["checksum"] = "a" * 64
    evidence.update(overrides)
    return evidence


def test_empty_evidence_is_not_ready():
    result = evaluate_production_readiness({})
    assert result["ready"] is False
    assert result["overall_status"] == "NOT_VERIFIED"
    assert result["pass_count"] == 0
    assert len(result["not_verified_categories"]) == len(PRODUCTION_READINESS_CATEGORIES)


def test_boolean_true_is_not_sufficient():
    evidence = {category: True for category in PRODUCTION_READINESS_CATEGORIES}
    result = evaluate_production_readiness(evidence)
    assert result["ready"] is False
    assert result["pass_count"] == 0


def test_generic_ready_strings_are_not_sufficient():
    evidence = {category: "READY" for category in PRODUCTION_READINESS_CATEGORIES}
    result = evaluate_production_readiness(evidence)
    assert result["ready"] is False
    assert result["pass_count"] == 0

    evidence = {category: "OK" for category in PRODUCTION_READINESS_CATEGORIES}
    result = evaluate_production_readiness(evidence)
    assert result["ready"] is False


def test_incomplete_evidence_cannot_pass():
    evidence = {"sec_acquisition": _valid_evidence("sec_acquisition", source="")}
    result = evaluate_production_readiness(evidence)
    assert result["categories"]["sec_acquisition"]["status"] != "PASS"
    assert result["ready"] is False

    evidence = {"sec_acquisition": _valid_evidence("sec_acquisition", measurements={})}
    result = evaluate_production_readiness(evidence)
    assert result["categories"]["sec_acquisition"]["status"] != "PASS"


def test_stale_evidence_cannot_pass():
    stale = _valid_evidence(
        "sec_acquisition",
        verified_at=(_now() - timedelta(days=10)).isoformat(),
        expires_at=(_now() - timedelta(days=1)).isoformat(),
    )
    result = evaluate_production_readiness({"sec_acquisition": stale})
    assert result["categories"]["sec_acquisition"]["status"] != "PASS"


def test_conflicting_evidence_fails_closed():
    first = _valid_evidence("sec_acquisition")
    second = _valid_evidence("sec_acquisition", result={"status": "FAIL"})
    result = evaluate_production_readiness([first, second])
    assert result["categories"]["sec_acquisition"]["status"] == "FAIL"
    assert result["categories"]["sec_acquisition"].get("conflict") is True


def test_unknown_category_does_not_satisfy_mandatory_category():
    evidence = {"not_a_real_category": _valid_evidence("sec_acquisition")}
    result = evaluate_production_readiness(evidence)
    assert "sec_acquisition" in result["not_verified_categories"]
    assert result["ready"] is False


def test_malformed_input_does_not_crash():
    for value in (None, "PASS", 123, [1, 2, 3], {"a": {"b": "c"}}):
        result = evaluate_production_readiness(value)
        assert result["ready"] is False
        assert result["required_category_count"] == len(PRODUCTION_READINESS_CATEGORIES)


def test_valid_complete_evidence_can_pass_one_category():
    evidence = {"sec_acquisition": _valid_evidence("sec_acquisition")}
    result = evaluate_production_readiness(evidence)
    assert result["categories"]["sec_acquisition"]["status"] == "PASS"
    assert result["pass_count"] == 1


def test_all_valid_evidence_passes():
    evidence = {
        category: _valid_evidence(category)
        for category in PRODUCTION_READINESS_CATEGORIES
    }
    result = evaluate_production_readiness(evidence)
    assert result["ready"] is True
    assert result["pass_count"] == len(PRODUCTION_READINESS_CATEGORIES)


def test_load_production_readiness_evidence_from_file(tmp_path: Path):
    path = tmp_path / "evidence.json"
    payload = {"sec_acquisition": _valid_evidence("sec_acquisition")}
    path.write_text(json.dumps(payload), encoding="utf-8")
    loaded = load_production_readiness_evidence(path)
    assert "sec_acquisition" in loaded


def test_cli_consumes_evidence_file(tmp_path: Path):
    path = tmp_path / "evidence.json"
    payload = {
        category: _valid_evidence(category)
        for category in PRODUCTION_READINESS_CATEGORIES
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    proc = subprocess.run(
        [sys.executable, "scripts/production_readiness.py", "--evidence", str(path), "--no-default-evidence"],
        text=True,
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0
    result = json.loads(proc.stdout)
    assert result["ready"] is True
