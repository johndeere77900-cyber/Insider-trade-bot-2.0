"""Operational monitoring, actionable alerts and recovery procedures."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence


@dataclass(frozen=True)
class HealthCheck:
    name: str
    status: str  # OK, WARN, CRITICAL
    message: str
    metrics: Mapping[str, Any] = field(default_factory=dict)
    action: str = ""


def _check(name: str, status: str, message: str, metrics: Mapping[str, Any], action: str) -> HealthCheck:
    return HealthCheck(name=name, status=status, message=message, metrics=dict(metrics), action=action)


def check_ingestion_freshness(
    *,
    latest_completed_period: str | None,
    expected_latest_period: str,
    pointer_complete_count: int,
    expected_period_count: int,
) -> HealthCheck:
    metrics = {
        "latest_completed_period": latest_completed_period,
        "expected_latest_period": expected_latest_period,
        "pointer_complete_count": pointer_complete_count,
        "expected_period_count": expected_period_count,
    }
    if latest_completed_period != expected_latest_period:
        return _check(
            "ingestion_freshness", "CRITICAL",
            "Latest completed period is behind the expected period.",
            metrics, "Run the guarded historical acquisition for the missing period.",
        )
    if pointer_complete_count < expected_period_count:
        return _check(
            "ingestion_freshness", "WARN",
            "Some expected provenance archive pointers are incomplete.",
            metrics, "Run pointer reconciliation dry-run, then request approval to populate.",
        )
    return _check("ingestion_freshness", "OK", "Ingestion is current.", metrics, "")


def check_archive_integrity(
    *,
    missing_manifests: Sequence[str],
    checksum_failures: Sequence[str],
    pointer_mismatches: Sequence[str] = (),
) -> HealthCheck:
    metrics = {
        "missing_manifests": list(missing_manifests),
        "checksum_failures": list(checksum_failures),
        "pointer_mismatches": list(pointer_mismatches),
    }
    if checksum_failures or missing_manifests:
        return _check(
            "archive_integrity", "CRITICAL",
            "R2 archive integrity checks failed. Processing must fail closed.",
            metrics, "Follow docs/archive-manifest-only-recovery.md; do not overwrite immutable objects.",
        )
    if pointer_mismatches:
        return _check(
            "archive_integrity", "WARN",
            "Archive pointers do not match verified manifests.",
            metrics, "Run the read-only pointer reconciliation workflow.",
        )
    return _check("archive_integrity", "OK", "Archive integrity verified.", metrics, "")


def check_normalization_failures(
    *,
    failed_periods: Sequence[str],
    issue_counts: Mapping[str, int] | None = None,
) -> HealthCheck:
    metrics = {"failed_periods": list(failed_periods), "issue_counts": dict(issue_counts or {})}
    if failed_periods:
        return _check(
            "normalization", "CRITICAL",
            "Normalization has failing periods and must not be marked complete.",
            metrics, "Inspect diagnostics and reproduce with archived source data.",
        )
    return _check("normalization", "OK", "No failed normalization periods.", metrics, "")


def check_market_data_freshness(coverage: Any) -> HealthCheck:
    metrics = {
        "symbol": getattr(coverage, "symbol", ""),
        "coverage_pct": getattr(coverage, "coverage_pct", None),
        "missing_sessions": len(getattr(coverage, "missing_sessions", ())),
        "stale": bool(getattr(coverage, "stale", False)),
        "unavailable": bool(getattr(coverage, "unavailable", False)),
    }
    if metrics["unavailable"]:
        return _check(
            "market_data", "CRITICAL", "Market data is unavailable for the requested range.",
            metrics, "Backfill missing data with rate-limit-aware acquisition; do not invent prices.",
        )
    if metrics["stale"]:
        return _check(
            "market_data", "WARN", "Market data has a stale gap.",
            metrics, "Check trading calendar, ticker changes and provider coverage.",
        )
    if metrics["coverage_pct"] is not None and metrics["coverage_pct"] < 90.0:
        return _check(
            "market_data", "WARN", "Market-data coverage is below 90%.",
            metrics, "Review missing sessions and provider gaps.",
        )
    return _check("market_data", "OK", "Market data is fresh and covered.", metrics, "")


def check_model_drift(
    *,
    reference_mean: float,
    reference_std: float,
    current_mean: float,
    threshold_sigma: float = 3.0,
) -> HealthCheck:
    std = reference_std if reference_std > 0 else 1e-9
    z = abs(current_mean - reference_mean) / std
    metrics = {
        "reference_mean": reference_mean,
        "reference_std": reference_std,
        "current_mean": current_mean,
        "z_score": round(z, 4),
        "threshold_sigma": threshold_sigma,
    }
    if z > threshold_sigma:
        return _check(
            "model_drift", "CRITICAL", "Prediction distribution drifted beyond the threshold.",
            metrics, "Pause promotion; compare with holdout evidence and re-evaluate.",
        )
    if z > threshold_sigma / 2:
        return _check(
            "model_drift", "WARN", "Prediction distribution shows moderate drift.",
            metrics, "Monitor and review recent feature inputs.",
        )
    return _check("model_drift", "OK", "Prediction distribution is stable.", metrics, "")


def check_decision_distribution(
    *,
    total_decisions: int,
    no_trade_count: int,
    max_no_trade_fraction: float = 0.95,
    critical_no_trade_fraction: float = 0.99,
) -> HealthCheck:
    fraction = (no_trade_count / total_decisions) if total_decisions else 0.0
    metrics = {
        "total_decisions": total_decisions,
        "no_trade_count": no_trade_count,
        "no_trade_fraction": round(fraction, 6),
        "max_no_trade_fraction": max_no_trade_fraction,
        "critical_no_trade_fraction": critical_no_trade_fraction,
    }
    if total_decisions == 0:
        return _check(
            "decision_distribution", "WARN", "No decisions recorded yet.",
            metrics, "Check that the paper pipeline is running.",
        )
    if fraction >= critical_no_trade_fraction:
        return _check(
            "decision_distribution", "CRITICAL",
            "Decision distribution has collapsed into near-total NO_TRADE; halt paper execution.",
            metrics, "Halt paper execution, inspect risk limits, data freshness and model health.",
        )
    if fraction > max_no_trade_fraction:
        return _check(
            "decision_distribution", "WARN",
            "A very high share of decisions is NO_TRADE.",
            metrics, "Review risk limits, data freshness and model health rejections.",
        )
    return _check("decision_distribution", "OK", "Decision distribution is healthy.", metrics, "")


def check_paper_reconciliation(reconciliation: Mapping[str, Any]) -> HealthCheck:
    metrics = dict(reconciliation)
    if not reconciliation.get("reconciled"):
        return _check(
            "paper_reconciliation", "CRITICAL",
            "Paper trading simulation is not reconciled.",
            metrics, "Stop simulation, restore last valid state, and investigate order ledger.",
        )
    return _check("paper_reconciliation", "OK", "Paper orders and positions reconcile.", metrics, "")


def check_model_rejection(
    *,
    total_predictions: int,
    rejected_count: int,
    max_rejection_fraction: float = 0.5,
    critical_rejection_fraction: float = 0.8,
) -> HealthCheck:
    fraction = (rejected_count / total_predictions) if total_predictions else 0.0
    metrics = {
        "total_predictions": total_predictions,
        "rejected_count": rejected_count,
        "rejection_fraction": round(fraction, 6),
    }
    if total_predictions == 0:
        return _check(
            "model_rejection", "WARN", "No model predictions recorded yet.",
            metrics, "Check that the model pipeline is running.",
        )
    if fraction >= critical_rejection_fraction:
        return _check(
            "model_rejection", "CRITICAL",
            "Model rejection rate is critically high; halt paper execution.",
            metrics, "Halt paper execution and review model health and data quality.",
        )
    if fraction > max_rejection_fraction:
        return _check(
            "model_rejection", "WARN",
            "Model rejection rate is elevated.",
            metrics, "Review model health, confidence thresholds and data quality.",
        )
    return _check("model_rejection", "OK", "Model rejection rate is acceptable.", metrics, "")


def should_halt_paper_execution(checks: Sequence[HealthCheck]) -> bool:
    """Return True when any check is a condition that must halt paper execution."""
    halt_checks = {
        "archive_integrity",
        "paper_reconciliation",
        "decision_distribution",
        "model_rejection",
        "market_data",
    }
    for item in checks:
        if item.name in halt_checks and item.status == "CRITICAL":
            return True
    return False


def build_health_report(checks: Sequence[HealthCheck]) -> dict[str, Any]:
    counts = {"OK": 0, "WARN": 0, "CRITICAL": 0}
    alerts: list[dict[str, Any]] = []
    for item in checks:
        counts[item.status] = counts.get(item.status, 0) + 1
        if item.status != "OK":
            alerts.append(
                {
                    "severity": item.status,
                    "check": item.name,
                    "message": item.message,
                    "action": item.action,
                    "metrics": dict(item.metrics),
                }
            )
    overall = "CRITICAL" if counts.get("CRITICAL") else ("WARN" if counts.get("WARN") else "OK")
    return {
        "overall_status": overall,
        "counts": counts,
        "alerts": alerts,
        "checks": [asdict(c) for c in checks],
    }


RECOVERY_PROCEDURES: dict[str, tuple[str, ...]] = {
    "failed_sec_ingestion": (
        "Identify the failing period and confirm the SEC published URL.",
        "Re-run acquisition with idempotent retries; never overwrite an existing verified archive.",
        "If the ZIP is partial, discard only the incomplete staging file and retry.",
    ),
    "missing_r2_object": (
        "Verify the manifest and ZIP presence with the read-only R2 verification tool.",
        "Follow docs/archive-manifest-only-recovery.md; never delete or overwrite immutable objects.",
        "Re-acquire from the SEC source only after approval; preserve original checksums.",
    ),
    "neon_outage": (
        "Fail closed for writes; research reads fall back to verified R2 archives.",
        "After recovery, run the read-only storage audit to confirm integrity.",
    ),
    "partial_archive_recovery": (
        "Treat the period as incomplete until manifest, checksum, size and ZIP CRC all reconcile.",
        "Do not mark ingestion_state COMPLETED for a partially recovered period.",
    ),
    "market_data_gaps": (
        "Measure coverage with the point-in-time coverage report.",
        "Backfill with rate-limit-aware acquisition; leave gaps marked unavailable.",
    ),
    "failed_feature_generation": (
        "Re-run the deterministic feature builder for the affected event ids.",
        "Compare snapshot ids with the prior run; do not patch features in place.",
    ),
    "model_artifact_corruption": (
        "Verify the artifact hash against model metadata.",
        "Restore the last promoted artifact; keep the previous model version active until restored.",
    ),
    "paper_trading_restart": (
        "Reload the simulator from the last saved state JSON.",
        "Run reconciliation before accepting new decisions.",
        "Duplicate signal protection prevents re-filling prior signals.",
    ),
}


# ---------------------------------------------------------------------------
# Authoritative production-readiness gate
# ---------------------------------------------------------------------------

PRODUCTION_READINESS_CATEGORIES: tuple[str, ...] = (
    "sec_acquisition",
    "historical_r2_archives",
    "provenance_and_integrity",
    "normalization_and_data_quality",
    "neon_operational_storage",
    "market_data_integration",
    "corporate_action_handling",
    "point_in_time_correctness",
    "research_dataset",
    "model_evaluation",
    "risk_engine",
    "no_trade_behaviour",
    "paper_trading",
    "monitoring_and_recovery",
    "security_and_permissions",
    "ci_and_regression_tests",
    "end_to_end_verification",
)

_PRODUCTION_READINESS_STATES: frozenset[str] = frozenset(
    {"PASS", "FAIL", "BLOCKED", "NOT_VERIFIED"}
)

_PRODUCTION_READINESS_ALIASES: dict[str, str] = {
    "sec": "sec_acquisition",
    "sec_acquisition": "sec_acquisition",
    "sec_source_discovery": "sec_acquisition",
    "historical_r2": "historical_r2_archives",
    "historical_r2_archives": "historical_r2_archives",
    "r2_archives": "historical_r2_archives",
    "r2": "historical_r2_archives",
    "provenance": "provenance_and_integrity",
    "provenance_and_integrity": "provenance_and_integrity",
    "integrity": "provenance_and_integrity",
    "normalization": "normalization_and_data_quality",
    "normalization_and_data_quality": "normalization_and_data_quality",
    "data_quality": "normalization_and_data_quality",
    "neon": "neon_operational_storage",
    "neon_operational_storage": "neon_operational_storage",
    "operational_storage": "neon_operational_storage",
    "market_data": "market_data_integration",
    "market_data_integration": "market_data_integration",
    "corporate_actions": "corporate_action_handling",
    "corporate_action_handling": "corporate_action_handling",
    "point_in_time": "point_in_time_correctness",
    "point_in_time_correctness": "point_in_time_correctness",
    "pit": "point_in_time_correctness",
    "research": "research_dataset",
    "research_dataset": "research_dataset",
    "model": "model_evaluation",
    "model_evaluation": "model_evaluation",
    "evaluation": "model_evaluation",
    "risk": "risk_engine",
    "risk_engine": "risk_engine",
    "no_trade": "no_trade_behaviour",
    "no_trade_behaviour": "no_trade_behaviour",
    "notrade": "no_trade_behaviour",
    "paper": "paper_trading",
    "paper_trading": "paper_trading",
    "monitoring": "monitoring_and_recovery",
    "monitoring_and_recovery": "monitoring_and_recovery",
    "recovery": "monitoring_and_recovery",
    "security": "security_and_permissions",
    "security_and_permissions": "security_and_permissions",
    "permissions": "security_and_permissions",
    "ci": "ci_and_regression_tests",
    "ci_and_regression_tests": "ci_and_regression_tests",
    "regression_tests": "ci_and_regression_tests",
    "tests": "ci_and_regression_tests",
    "e2e": "end_to_end_verification",
    "end_to_end": "end_to_end_verification",
    "end_to_end_verification": "end_to_end_verification",
}


PRODUCTION_READINESS_DEFAULT_MAX_AGE_DAYS = 30
PRODUCTION_READINESS_INTEGRITY_CATEGORIES = frozenset(
    {
        "sec_acquisition",
        "historical_r2_archives",
        "provenance_and_integrity",
        "end_to_end_verification",
    }
)
_PRODUCTION_READINESS_INVALID_SOURCES = frozenset(
    {
        "",
        "unknown",
        "none",
        "n/a",
        "na",
        "manual",
        "mock",
        "synthetic",
        "fabricated",
        "test",
        "unit",
        "example",
    }
)
_PRODUCTION_READINESS_IDENTITY_KEYS = (
    "git_commit",
    "commit_sha",
    "head_sha",
    "workflow_run_id",
    "run_id",
    "run_number",
    "build_id",
)
_PRODUCTION_READINESS_TIMESTAMP_KEYS = (
    "verified_at",
    "verification_timestamp",
    "timestamp",
    "checked_at",
    "run_at",
)
_PRODUCTION_READINESS_EXPIRY_KEYS = (
    "expires_at",
    "valid_until",
    "expiration",
    "expiry",
)
_PRODUCTION_READINESS_FRESHNESS_KEYS = (
    "freshness_ttl_seconds",
    "max_age_days",
    "freshness_days",
    "ttl_seconds",
)
_PRODUCTION_READINESS_MEASUREMENT_KEYS = (
    "measurements",
    "metrics",
    "results",
)
_PRODUCTION_READINESS_RESULT_KEYS = (
    "result",
    "status",
    "state",
    "verdict",
    "outcome",
    "readiness",
)
_PRODUCTION_READINESS_SOURCE_KEYS = ("source", "evidence_source", "provider", "origin")
_PRODUCTION_READINESS_SCOPE_KEYS = ("scope", "dataset_scope", "coverage_scope")
_PRODUCTION_READINESS_ENVIRONMENT_KEYS = ("environment", "env", "runtime_environment")
_PRODUCTION_READINESS_INTEGRITY_FIELD_KEYS = (
    "checksum",
    "sha256",
    "manifest_checksum",
    "archive_checksum",
    "zip_checksum",
    "integrity_checksum",
    "checksums",
    "integrity",
)


def _first_present(mapping: Mapping[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in mapping and mapping.get(key) is not None:
            return mapping.get(key)
    return None


def _parse_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (int, float)):
        try:
            parsed = datetime.fromtimestamp(float(value), tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return None
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith("Z") or text.endswith("z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    return str(value).strip()


def _slug_readiness_key(value: Any) -> str:
    text = str(value or "").strip().lower()
    chars: list[str] = []
    for char in text:
        if char.isalnum():
            chars.append(char)
        else:
            chars.append("_")
    slug = "".join(chars).strip("_")
    while "__" in slug:
        slug = slug.replace("__", "_")
    return slug


def _canonical_readiness_category(value: Any) -> str | None:
    slug = _slug_readiness_key(value)
    if not slug:
        return None
    if slug in _PRODUCTION_READINESS_ALIASES:
        return _PRODUCTION_READINESS_ALIASES[slug]
    if slug in PRODUCTION_READINESS_CATEGORIES:
        return slug
    return None


def _readiness_status_from_value(value: Any) -> str:
    if value is None:
        return "NOT_VERIFIED"
    if isinstance(value, bool):
        # A bare boolean is not evidence. Validation rejects it unless it is
        # embedded in a complete evidence record, so never treat it as PASS here.
        return "FAIL" if not value else "NOT_VERIFIED"
    if isinstance(value, str):
        normalized = value.strip().upper().replace("-", "_").replace(" ", "_")
        if normalized in _PRODUCTION_READINESS_STATES:
            return normalized
        if normalized in {"NOT_READY", "FAILED"}:
            return "FAIL"
        if normalized in {"BLOCKED_DEPENDENCY", "DEPENDENCY_BLOCKED"}:
            return "BLOCKED"
        # Generic readiness words are intentionally not accepted as PASS.
        return "NOT_VERIFIED"
    if isinstance(value, Mapping):
        for key in ("status", "state", "result", "verdict", "outcome", "readiness"):
            if key in value:
                return _readiness_status_from_value(value.get(key))
        return "NOT_VERIFIED"
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        # A non-empty evidence collection is not by itself a pass.
        return "NOT_VERIFIED"
    return "NOT_VERIFIED"


def _result_status(value: Any) -> str | None:
    if isinstance(value, bool):
        return "PASS" if value else "FAIL"
    if isinstance(value, str):
        normalized = value.strip().upper().replace("-", "_").replace(" ", "_")
        if normalized in _PRODUCTION_READINESS_STATES:
            return normalized
        return None
    if isinstance(value, Mapping):
        for key in _PRODUCTION_READINESS_RESULT_KEYS:
            if key in value:
                return _result_status(value.get(key))
    return None


def _validate_production_readiness_evidence(
    category: str, evidence: Any, *, now: datetime | None = None
) -> list[str]:
    """Return validation errors for a PASS evidence record.

    An empty list means the evidence satisfies the fail-closed contract.
    """
    errors: list[str] = []
    current_time = now or datetime.now(timezone.utc)
    if not isinstance(evidence, Mapping):
        return ["evidence must be a mapping containing the required contract fields"]

    status = _readiness_status_from_value(evidence)
    # The caller only validates records that claim PASS; keep this defensive.
    if status != "PASS":
        errors.append(f"evidence status is {status!r}, not PASS")

    source = _clean_text(_first_present(evidence, _PRODUCTION_READINESS_SOURCE_KEYS))
    if not source or source.lower() in _PRODUCTION_READINESS_INVALID_SOURCES:
        errors.append("a verifiable evidence source is required")

    verified_at = _parse_timestamp(_first_present(evidence, _PRODUCTION_READINESS_TIMESTAMP_KEYS))
    if verified_at is None:
        errors.append("a verification timestamp is required")
    else:
        if verified_at > current_time + timedelta(minutes=5):
            errors.append("verification timestamp is in the future")

    identity = _first_present(evidence, _PRODUCTION_READINESS_IDENTITY_KEYS)
    if not _clean_text(identity):
        errors.append("a git commit or workflow run identity is required")

    scope = _clean_text(_first_present(evidence, _PRODUCTION_READINESS_SCOPE_KEYS))
    if not scope:
        errors.append("scope is required")

    environment = _clean_text(_first_present(evidence, _PRODUCTION_READINESS_ENVIRONMENT_KEYS))
    if not environment:
        errors.append("environment is required")

    result_value = _first_present(evidence, _PRODUCTION_READINESS_RESULT_KEYS)
    if result_value is None:
        errors.append("result is required")
    elif isinstance(result_value, Mapping):
        nested_status = _result_status(result_value)
        if nested_status is not None and nested_status != "PASS":
            errors.append(f"result status is {nested_status!r}, not PASS")
    elif isinstance(result_value, str):
        if _clean_text(result_value).upper() not in {"PASS", "PASSED", "SUCCESS", "OK"}:
            # A descriptive result string is allowed, but an explicit non-pass
            # result cannot support a PASS category.
            if _result_status(result_value) not in (None, "PASS"):
                errors.append("result does not indicate PASS")
    elif isinstance(result_value, bool) and not result_value:
        errors.append("result is false")

    measurements = None
    for key in _PRODUCTION_READINESS_MEASUREMENT_KEYS:
        if key in evidence and evidence.get(key) is not None:
            measurements = evidence.get(key)
            break
    if measurements is None:
        # Allow measurements to be supplied directly as a nested mapping under
        # "details", but require a non-empty mapping somewhere.
        measurements = evidence.get("details")
    if not isinstance(measurements, Mapping) or not measurements:
        errors.append("non-empty measurements are required")
    else:
        if any(value is None for value in measurements.values()):
            errors.append("measurements must not contain null values")

    if category in PRODUCTION_READINESS_INTEGRITY_CATEGORIES:
        integrity_value = _first_present(evidence, _PRODUCTION_READINESS_INTEGRITY_FIELD_KEYS)
        if isinstance(integrity_value, Mapping):
            if not integrity_value:
                errors.append("integrity/checksum information is required")
        elif not _clean_text(integrity_value):
            errors.append("integrity/checksum information is required")

    expiry_value = _first_present(evidence, _PRODUCTION_READINESS_EXPIRY_KEYS)
    freshness = evidence.get("freshness")
    if isinstance(freshness, Mapping):
        if expiry_value is None:
            expiry_value = _first_present(freshness, _PRODUCTION_READINESS_EXPIRY_KEYS)
    ttl_value = _first_present(evidence, _PRODUCTION_READINESS_FRESHNESS_KEYS)
    if isinstance(freshness, Mapping) and ttl_value is None:
        ttl_value = _first_present(freshness, _PRODUCTION_READINESS_FRESHNESS_KEYS)

    deadline: datetime | None = None
    if expiry_value is not None:
        deadline = _parse_timestamp(expiry_value)
        if deadline is None:
            errors.append("expiration timestamp is invalid")
    if ttl_value is not None:
        try:
            if any(key in ("max_age_days", "freshness_days") for key in _PRODUCTION_READINESS_FRESHNESS_KEYS if evidence.get(key) == ttl_value or (isinstance(freshness, Mapping) and freshness.get(key) == ttl_value)):
                days = float(ttl_value)
                ttl_deadline = verified_at + timedelta(days=days) if verified_at else None
            elif isinstance(ttl_value, (int, float, str)) and not isinstance(ttl_value, bool):
                seconds = float(ttl_value)
                ttl_deadline = verified_at + timedelta(seconds=seconds) if verified_at else None
            else:
                ttl_deadline = None
        except (TypeError, ValueError):
            errors.append("freshness duration is invalid")
            ttl_deadline = None
        if ttl_deadline is not None:
            deadline = ttl_deadline if deadline is None else min(deadline, ttl_deadline)

    if expiry_value is None and ttl_value is None:
        errors.append("an expiration or freshness rule is required")
    elif deadline is not None:
        if deadline <= current_time:
            errors.append("evidence is stale or expired")
        if verified_at is not None and deadline < verified_at:
            errors.append("expiration is before the verification timestamp")

    # Reject obviously cross-environment or scope contradictions when a second
    # evidence record is present in the same mapping. This is handled by the
    # caller; here we only validate the individual record.
    return errors


def load_production_readiness_evidence(source: Any = None) -> Any:
    """Load an evidence report from a mapping, list, file path or directory."""
    if source is None:
        return {}
    if isinstance(source, (list, tuple, set)):
        merged: dict[str, Any] = {}
        items: list[Any] = []
        for item in source:
            loaded = load_production_readiness_evidence(item)
            if isinstance(loaded, Mapping):
                merged.update(dict(loaded))
            elif isinstance(loaded, (list, tuple)):
                items.extend(list(loaded))
            else:
                items.append(loaded)
        if items:
            merged.setdefault("_items", []).extend(items)
        return merged
    if isinstance(source, Mapping):
        return dict(source)
    if isinstance(source, (str, Path)):
        path = Path(source)
        if path.is_dir():
            merged = {}
            item_list: list[Any] = []
            for candidate in sorted(path.glob("*.json")):
                loaded = load_production_readiness_evidence(candidate)
                if isinstance(loaded, Mapping):
                    # Common report envelopes are merged; category collections are
                    # preserved as items so conflicts can be detected.
                    for key in ("categories", "checks", "results", "category_results", "readiness_categories"):
                        if key in loaded and isinstance(loaded[key], (list, tuple)):
                            item_list.extend(list(loaded[key]))
                    direct = {
                        key: value
                        for key, value in loaded.items()
                        if key not in {"categories", "checks", "results", "category_results", "readiness_categories"}
                    }
                    merged.update(direct)
                elif isinstance(loaded, (list, tuple)):
                    item_list.extend(list(loaded))
            if item_list:
                merged.setdefault("_items", []).extend(item_list)
            return merged
        with path.open("r", encoding="utf-8") as handle:
            return json.load(handle)
    raise TypeError(f"Unsupported evidence source: {type(source)!r}")


def _make_readiness_entry(
    category_key: Any, value: Any, *, now: datetime | None = None
) -> dict[str, Any]:
    canonical = _canonical_readiness_category(category_key)
    slug = canonical or _slug_readiness_key(category_key)
    status = _readiness_status_from_value(value)
    errors: list[str] = []
    if status == "PASS" and isinstance(value, Mapping):
        errors = _validate_production_readiness_evidence(canonical or slug, value, now=now)
        if errors:
            status = "NOT_VERIFIED"
    if status == "PASS" and not isinstance(value, Mapping):
        errors = ["evidence must be a mapping containing the required contract fields"]
        status = "NOT_VERIFIED"
    if canonical is None:
        errors = [*errors, "unknown readiness category"]
    return {
        "category": category_key,
        "canonical_category": canonical,
        "slug": slug,
        "status": status,
        "evidence": value if not isinstance(value, Mapping) else dict(value),
        "details": dict(value) if isinstance(value, Mapping) else {},
        "validation_errors": errors,
        "conflict": False,
    }


def _merge_readiness_entry(
    target: dict[str, dict[str, Any]], slug: str, entry: dict[str, Any]
) -> None:
    existing = target.get(slug)
    if existing is None:
        target[slug] = entry
        return
    existing_status = str(existing.get("status", "NOT_VERIFIED"))
    new_status = str(entry.get("status", "NOT_VERIFIED"))
    if new_status == "PASS" and existing_status != "PASS":
        target[slug] = entry
        return
    if existing_status == "PASS" and new_status != "PASS":
        # A passing category contradicted by another source fails closed.
        target[slug] = {
            **existing,
            "status": "FAIL",
            "conflict": True,
            "validation_errors": [
                *list(existing.get("validation_errors", [])),
                f"conflicting evidence status: existing PASS vs new {new_status}",
            ],
        }
        return
    if existing_status != new_status:
        target[slug] = {
            **existing,
            "status": "FAIL",
            "conflict": True,
            "validation_errors": [
                *list(existing.get("validation_errors", [])),
                f"conflicting evidence statuses: {existing_status} vs {new_status}",
            ],
        }
        return
    # Same status: retain the first valid record, but accumulate validation errors.
    if existing.get("validation_errors") and not entry.get("validation_errors"):
        target[slug] = entry


def _ingest_readiness_mapping(
    target: dict[str, dict[str, Any]], source: Mapping[str, Any], *, now: datetime | None = None
) -> None:
    for key, value in source.items():
        if str(key).startswith("_"):
            continue
        canonical = _canonical_readiness_category(key)
        slug = canonical or _slug_readiness_key(key)
        if not slug:
            continue
        entry = _make_readiness_entry(key, value, now=now)
        entry["slug"] = slug
        _merge_readiness_entry(target, slug, entry)


def _ingest_readiness_item(
    target: dict[str, dict[str, Any]], item: Any, *, now: datetime | None = None
) -> None:
    if isinstance(item, Mapping):
        category = (
            item.get("category")
            or item.get("name")
            or item.get("id")
            or item.get("check")
        )
        if category is None:
            return
        canonical = _canonical_readiness_category(category)
        slug = canonical or _slug_readiness_key(category)
        if not slug:
            return
        status_value = None
        for key in ("status", "state", "result", "verdict", "outcome", "readiness"):
            if key in item:
                status_value = item.get(key)
                break
        if status_value is None:
            status_value = item
        entry = _make_readiness_entry(category, status_value, now=now)
        # Preserve the full item as evidence/details rather than only the status.
        entry.update(
            {
                "category": category,
                "evidence": item,
                "details": dict(item),
                "slug": slug,
            }
        )
        if isinstance(status_value, Mapping):
            entry["evidence"] = item
        _merge_readiness_entry(target, slug, entry)
        return
    if isinstance(item, (tuple, list)) and len(item) >= 2:
        _ingest_readiness_item(
            target,
            {"category": item[0], "status": item[1]},
            now=now,
        )


def _collect_readiness_input(evidence: Any, kwargs: Mapping[str, Any]) -> dict[str, Any]:
    collected: dict[str, Any] = {}
    if isinstance(evidence, Mapping):
        collected.update(dict(evidence))
    elif isinstance(evidence, (list, tuple)):
        collected["_items"] = list(evidence)
    elif evidence is not None:
        collected["_value"] = evidence

    if isinstance(kwargs, Mapping):
        collected.update(dict(kwargs))

    for key in ("evidence", "readiness", "gate", "report"):
        if key in collected and isinstance(collected[key], Mapping):
            nested = collected.pop(key)
            collected.update(nested)

    items = collected.pop("_items", None)
    if isinstance(items, (list, tuple)):
        collected["_items"] = items

    for key in ("categories", "checks", "results", "category_results", "readiness_categories"):
        if key in collected:
            value = collected.pop(key)
            if isinstance(value, Mapping):
                collected.update(dict(value))
            elif isinstance(value, (list, tuple)):
                collected.setdefault("_items", []).extend(list(value))

    items = collected.pop("_items", None)
    if isinstance(items, (list, tuple)):
        for item in items:
            # Items are handled later; stash them in a reserved key.
            collected.setdefault("_pending_items", []).append(item)

    return collected


def evaluate_production_readiness(
    evidence: Any = None,
    *,
    categories: Any = None,
    now: Any = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Evaluate the mandatory production-readiness categories.

    The gate is fail-closed: every mandatory category must be explicitly PASS.
    Missing categories are NOT_VERIFIED, and any FAIL, BLOCKED or NOT_VERIFIED
    category makes the system not production-ready.
    """
    merged_kwargs = dict(kwargs)
    if categories is not None:
        if isinstance(categories, Mapping):
            merged_kwargs.update(dict(categories))
        elif isinstance(categories, (list, tuple)):
            merged_kwargs["_items"] = list(categories)

    parsed_now = _parse_timestamp(now) if now is not None else None
    if now is not None and parsed_now is None:
        # Allow callers to pass a datetime or ISO string; fall back to current time
        # for unsupported values rather than crashing.
        parsed_now = datetime.now(timezone.utc)
    evaluation_time = parsed_now or datetime.now(timezone.utc)

    raw = _collect_readiness_input(evidence, merged_kwargs)

    pending_items = raw.pop("_pending_items", [])
    pending_items.extend(raw.pop("_items", []) or [])

    category_entries: dict[str, dict[str, Any]] = {}
    # Ingest direct key/value evidence.
    direct_mapping = {
        key: value for key, value in raw.items()
        if not str(key).startswith("_")
    }
    _ingest_readiness_mapping(category_entries, direct_mapping, now=evaluation_time)

    for item in pending_items:
        _ingest_readiness_item(category_entries, item, now=evaluation_time)

    # Ensure all mandatory categories exist, defaulting to NOT_VERIFIED.
    for category in PRODUCTION_READINESS_CATEGORIES:
        if category not in category_entries:
            category_entries[category] = {
                "category": category,
                "status": "NOT_VERIFIED",
                "evidence": None,
                "details": {},
                "validation_errors": [],
                "conflict": False,
            }
        else:
            entry = category_entries[category]
            if "validation_errors" not in entry:
                entry["validation_errors"] = []
            if "conflict" not in entry:
                entry["conflict"] = False

    category_statuses = {
        category: str(category_entries[category].get("status", "NOT_VERIFIED"))
        for category in category_entries
    }

    required_statuses = {
        category: category_statuses.get(category, "NOT_VERIFIED")
        for category in PRODUCTION_READINESS_CATEGORIES
    }

    missing_categories = [
        category for category in PRODUCTION_READINESS_CATEGORIES
        if category not in category_entries or category_entries[category].get("evidence") is None
    ]
    # Missing is determined by verification status, not only evidence presence.
    missing_categories = [
        category for category in PRODUCTION_READINESS_CATEGORIES
        if required_statuses.get(category) == "NOT_VERIFIED"
    ]
    failed_categories = [
        category for category in PRODUCTION_READINESS_CATEGORIES
        if required_statuses.get(category) == "FAIL"
    ]
    blocked_categories = [
        category for category in PRODUCTION_READINESS_CATEGORIES
        if required_statuses.get(category) == "BLOCKED"
    ]
    not_verified_categories = [
        category for category in PRODUCTION_READINESS_CATEGORIES
        if required_statuses.get(category) == "NOT_VERIFIED"
    ]
    non_pass_categories = [
        category for category in PRODUCTION_READINESS_CATEGORIES
        if required_statuses.get(category) != "PASS"
    ]

    pass_count = sum(1 for status in required_statuses.values() if status == "PASS")
    if failed_categories:
        overall_status = "FAIL"
    elif blocked_categories:
        overall_status = "BLOCKED"
    elif not_verified_categories:
        overall_status = "NOT_VERIFIED"
    else:
        overall_status = "PASS"

    ready = overall_status == "PASS" and pass_count == len(PRODUCTION_READINESS_CATEGORIES)

    validation_errors = {
        category: list(category_entries.get(category, {}).get("validation_errors", []))
        for category in PRODUCTION_READINESS_CATEGORIES
        if category_entries.get(category, {}).get("validation_errors")
    }
    conflicts = [
        category for category in PRODUCTION_READINESS_CATEGORIES
        if category_entries.get(category, {}).get("conflict")
    ]

    return {
        "overall_status": overall_status,
        "status": overall_status,
        "ready": ready,
        "production_ready": ready,
        "is_production_ready": ready,
        "pass_count": pass_count,
        "required_category_count": len(PRODUCTION_READINESS_CATEGORIES),
        "categories": category_entries,
        "category_statuses": category_statuses,
        "validation_errors": validation_errors,
        "conflicts": conflicts,
        "required_categories": list(PRODUCTION_READINESS_CATEGORIES),
        "missing_categories": missing_categories,
        "failed_categories": failed_categories,
        "blocked_categories": blocked_categories,
        "not_verified_categories": not_verified_categories,
        "non_pass_categories": non_pass_categories,
    }


def build_production_readiness_gate(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Compatibility alias for evaluate_production_readiness."""
    return evaluate_production_readiness(*args, **kwargs)


def build_readiness_gate(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return evaluate_production_readiness(*args, **kwargs)


def production_readiness_gate(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return evaluate_production_readiness(*args, **kwargs)


def check_production_readiness(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return evaluate_production_readiness(*args, **kwargs)


def get_production_readiness(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return evaluate_production_readiness(*args, **kwargs)


def assess_production_readiness(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return evaluate_production_readiness(*args, **kwargs)


class ProductionReadinessGate:
    """Small stateful wrapper around the fail-closed readiness evaluation."""

    def __init__(self, evidence: Any = None, **kwargs: Any) -> None:
        self.evidence = evidence
        self.kwargs = kwargs
        self.result: dict[str, Any] | None = None

    def evaluate(self) -> dict[str, Any]:
        self.result = evaluate_production_readiness(self.evidence, **self.kwargs)
        return self.result

    def is_ready(self) -> bool:
        if self.result is None:
            self.evaluate()
        return bool(self.result and self.result.get("ready"))

    @property
    def overall_status(self) -> str:
        if self.result is None:
            self.evaluate()
        return str(self.result.get("overall_status", "NOT_VERIFIED"))


class ProductionReadinessReport(ProductionReadinessGate):
    pass


class ReadinessGate(ProductionReadinessGate):
    pass


def validate_production_readiness_evidence(
    category: Any = None, evidence: Any = None, **kwargs: Any
) -> list[str]:
    """Compatibility wrapper for the evidence contract validator."""
    if evidence is None and isinstance(category, Mapping):
        evidence = category
        category = evidence.get("category") or evidence.get("name") or "unknown"
    if category is None:
        category = "unknown"
    return _validate_production_readiness_evidence(str(category), evidence, **kwargs)


def normalize_production_readiness_evidence(*args: Any, **kwargs: Any) -> Any:
    return load_production_readiness_evidence(*args, **kwargs)


def read_production_readiness_evidence(*args: Any, **kwargs: Any) -> Any:
    return load_production_readiness_evidence(*args, **kwargs)
