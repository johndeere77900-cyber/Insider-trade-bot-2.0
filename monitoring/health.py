"""Operational monitoring, actionable alerts and recovery procedures."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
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
