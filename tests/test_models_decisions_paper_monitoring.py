"""Tests for model evaluation, decision engine, paper simulation and monitoring."""

from __future__ import annotations

import random

import pytest

from decisions.engine import (
    Decision,
    DecisionLimits,
    PortfolioSnapshot,
    PositionView,
    decision_to_dict,
    evaluate_decision,
)
from models.evaluation import (
    InsiderHeuristicModel,
    LogisticModel,
    NoSignalModel,
    TrainingRow,
    build_training_rows,
    evaluate_predictions,
    evaluate_walk_forward,
    promotion_decision,
    split_holdout,
    walk_forward_folds,
)
from monitoring.health import (
    RECOVERY_PROCEDURES,
    build_health_report,
    check_archive_integrity,
    check_decision_distribution,
    check_ingestion_freshness,
    check_market_data_freshness,
    check_model_drift,
    check_normalization_failures,
    check_paper_reconciliation,
)
from features.dataset import build_feature_snapshot
from research.point_in_time import assess_market_data_coverage
from trading.paper_simulator import BrokerFreePaperSimulator


def _synthetic_rows(n: int = 300) -> list[TrainingRow]:
    rng = random.Random(42)
    rows: list[TrainingRow] = []
    for i in range(n):
        day = f"2023-{1 + (i * 11) // 30:02d}-{1 + (i * 11) % 28:02d}"
        day = f"202{1 + i // 120}-{1 + (i % 12):02d}-{1 + (i % 27):02d}"
        strength = rng.uniform(0.0, 1.0)
        signal = strength + rng.gauss(0, 0.8)
        ret = 0.05 * signal + rng.gauss(0, 0.01)
        rows.append(
            TrainingRow(
                event_id=f"evt-{i:04d}",
                symbol=f"S{i % 20:02d}",
                event_date=day,
                features={
                    "buy_value_ratio_90d": strength,
                    "clustered_buying": 1.0 if strength > 0.6 else 0.0,
                    "event_transaction_value": rng.uniform(0, 100),
                },
                forward_excess_return=ret,
            )
        )
    rows.sort(key=lambda r: (r.event_date, r.event_id))
    return rows


def test_build_training_rows_joins_snapshots_by_event_id():
    event = {
        "event_id": "evt-1", "symbol": "ABC", "filing_date": "2025-01-10",
        "transaction_code": "P", "acquired_disposed": "A", "shares": 10, "price": 5.0,
    }
    snapshot = build_feature_snapshot(event=event, history=[])
    rows = build_training_rows([snapshot], {"evt-1": 0.03, "other": 0.5})
    assert len(rows) == 1
    assert rows[0].event_id == "evt-1"
    assert rows[0].forward_excess_return == pytest.approx(0.03)
    assert rows[0].event_date == "2025-01-10"


def test_split_holdout_is_chronological():
    rows = _synthetic_rows(100)
    development, holdout = split_holdout(rows, holdout_fraction=0.2)
    assert development and holdout
    assert max(r.event_date for r in development) < min(r.event_date for r in holdout)


def test_walk_forward_folds_are_chronological_with_embargo():
    rows = _synthetic_rows(240)
    folds = walk_forward_folds(rows, n_folds=3, embargo_days=30)
    assert len(folds) == 3
    for fold in folds:
        assert max(r.event_date for r in fold.train) <= fold.train_end_date
        test_start = fold.test_start_date
        from datetime import date, timedelta
        purge = (date.fromisoformat(test_start) - timedelta(days=30)).isoformat()
        assert max(r.event_date for r in fold.train) <= purge
        # No test row leaks into training.
        train_ids = {r.event_id for r in fold.train}
        assert not (train_ids & {r.event_id for r in fold.test})


def test_no_signal_and_heuristic_baselines_predict():
    rows = _synthetic_rows(80)
    for model in (NoSignalModel(), InsiderHeuristicModel()):
        model.fit(rows[:60], ["buy_value_ratio_90d", "clustered_buying"])
        probs = model.predict_proba(rows[60:])
        assert len(probs) == 20
        assert all(0.0 <= p <= 1.0 for p in probs)


def test_logistic_model_learns_separable_signal():
    rows = _synthetic_rows(300)
    model = LogisticModel(epochs=500)
    model.fit(rows[:200], ["buy_value_ratio_90d", "clustered_buying", "event_transaction_value"])
    metrics = evaluate_predictions(rows[200:], model.predict_proba(rows[200:]))
    assert metrics["roc_auc"] is not None
    assert metrics["roc_auc"] > 0.6
    assert metrics["sample_size"] == 100
    assert metrics["calibration"]


def test_evaluate_predictions_handles_empty_and_metrics():
    empty = evaluate_predictions([], [])
    assert empty["sample_size"] == 0
    assert empty["roc_auc"] is None
    rows = _synthetic_rows(20)
    probs = [0.9 if r.forward_excess_return > 0 else 0.1 for r in rows]
    metrics = evaluate_predictions(rows, probs)
    assert metrics["roc_auc"] == pytest.approx(1.0)
    assert metrics["top_decile_mean_excess_return"] > metrics["bottom_decile_mean_excess_return"]


def test_walk_forward_evaluation_reports_folds_baselines_and_aggregate():
    rows = _synthetic_rows(300)
    result = evaluate_walk_forward(
        rows,
        feature_names=["buy_value_ratio_90d", "clustered_buying", "event_transaction_value"],
        n_folds=3,
        embargo_days=30,
    )
    assert len(result["folds"]) == 3
    assert result["aggregate"]["sample_size"] > 0
    assert "no_signal" in result["baselines"]
    assert "insider_heuristic" in result["baselines"]


def test_promotion_decision_requires_evidence():
    weak = {"sample_size": 10, "roc_auc": 0.5, "top_decile_mean_excess_return": -0.01,
            "brier_score": 0.3, "log_loss": 0.7, "calibration": []}
    assert promotion_decision(candidate=weak, baselines={"no_signal": {"brier_score": 0.25, "log_loss": 0.6, "top_decile_mean_excess_return": 0.0}})["promoted"] is False

    strong = {"sample_size": 500, "roc_auc": 0.65, "top_decile_mean_excess_return": 0.02,
              "brier_score": 0.18, "log_loss": 0.55, "calibration": [
                  {"bin_low": 0.0, "bin_high": 0.2, "mean_predicted": 0.1, "observed_rate": 0.15, "count": 50}
              ]}
    weak_base = {"no_signal": {"brier_score": 0.25, "log_loss": 0.69, "top_decile_mean_excess_return": 0.0},
                 "heuristic": {"brier_score": 0.24, "log_loss": 0.68, "top_decile_mean_excess_return": 0.005}}
    decision = promotion_decision(candidate=strong, baselines=weak_base)
    assert decision["promoted"] is True
    assert decision["decision"] == "PROMOTE"


# ----------------------------------------------------------------- decisions

def _good_signal(**overrides):
    signal = {
        "symbol": "ABC",
        "direction": "long",
        "confidence": 0.75,
        "expected_horizon_days": 10,
        "event_id": "evt-1",
        "signal_id": "sig-1",
        "prediction_timestamp": "2025-03-10T22:00:00Z",
    }
    signal.update(overrides)
    return signal


def _portfolio(**overrides):
    base = dict(equity=100_000.0, cash=100_000.0, peak_equity=100_000.0)
    base.update(overrides)
    return PortfolioSnapshot(**base)


def _evaluate(**overrides):
    kwargs = dict(
        signal=_good_signal(),
        portfolio=_portfolio(),
        market_price=10.0,
        market_price_date="2025-03-10",
        sector="Tech",
        model_healthy=True,
        model_version="sec-model-v1",
        feature_snapshot_version="sec-insider-features-v1",
        trusted_model=True,
    )
    kwargs.update(overrides)
    return evaluate_decision(**kwargs)


def test_decision_buy_when_all_controls_pass():
    record = _evaluate()
    assert record.decision == Decision.BUY
    assert record.quantity > 0
    assert record.order_value > 0
    assert record.rejection_reasons == ()
    payload = decision_to_dict(record)
    assert payload["decision"] == "BUY"
    assert payload["model_version"] == "sec-model-v1"
    assert payload["feature_snapshot_version"] == "sec-insider-features-v1"


def test_decision_no_trade_when_model_not_promoted():
    record = _evaluate(trusted_model=False)
    assert record.decision == Decision.NO_TRADE
    assert "model_not_independently_promoted" in record.rejection_reasons
    assert record.quantity == 0.0


def test_decision_no_trade_on_duplicate_stale_and_missing_data():
    duplicate = _evaluate(seen_signal_ids=["sig-1"])
    assert duplicate.decision == Decision.NO_TRADE
    assert "duplicate_signal" in duplicate.rejection_reasons

    stale = _evaluate(market_price_date="2025-03-01")
    assert stale.decision == Decision.NO_TRADE
    assert "stale_market_data" in stale.rejection_reasons

    missing = _evaluate(market_price=None)
    assert missing.decision == Decision.NO_TRADE
    assert "missing_market_price" in missing.rejection_reasons

    unhealthy = _evaluate(model_healthy=False)
    assert unhealthy.decision == Decision.NO_TRADE
    assert "model_health_failed" in unhealthy.rejection_reasons


def test_decision_no_trade_on_drawdown_and_exposure_limits():
    breached = _evaluate(portfolio=_portfolio(equity=70_000.0, peak_equity=100_000.0))
    assert breached.decision == Decision.NO_TRADE
    assert "max_drawdown_breached" in breached.rejection_reasons

    concentrated = _evaluate(
        portfolio=PortfolioSnapshot(
            equity=100_000.0, cash=0.0, peak_equity=100_000.0,
            positions=(PositionView("ABC", 5000, 10.0, "Tech"),),
        )
    )
    assert concentrated.decision == Decision.NO_TRADE


def test_decision_hold_and_sell_without_position():
    hold = _evaluate(signal=_good_signal(direction="neutral"))
    assert hold.decision == Decision.HOLD
    assert hold.quantity == 0.0

    sell = _evaluate(signal=_good_signal(direction="short"))
    assert sell.decision == Decision.NO_TRADE
    assert "short_selling_not_enabled" in sell.rejection_reasons


def test_decision_execution_before_publication_is_rejected():
    record = _evaluate(market_tradable_date="2025-03-09", prediction_timestamp="2025-03-10T22:00:00Z")
    assert record.decision == Decision.NO_TRADE
    assert "execution_before_publication" in record.rejection_reasons


# ------------------------------------------------------------ paper simulator

def _buy_record():
    return _evaluate()


def test_paper_simulator_fill_fees_slippage_and_restart():
    sim = BrokerFreePaperSimulator(initial_cash=100_000.0, fee_rate=0.001, slippage_bps=10.0)
    record = _buy_record()
    order = sim.process_decision(record, execution_date="2025-03-11", market_price=10.0)
    assert order.status == "FILLED"
    assert order.fill_price == pytest.approx(10.0 * (1 + 10 / 10_000))
    assert order.fees > 0
    assert sim.cash < 100_000.0
    assert sim.positions["ABC"]["quantity"] == pytest.approx(record.quantity)

    # Duplicate signal is rejected, not filled twice.
    duplicate = sim.process_decision(record, execution_date="2025-03-11", market_price=10.0)
    assert duplicate.status == "REJECTED"
    assert duplicate.reason == "duplicate_signal"
    assert sim.reconciliation()["reconciled"] is True

    snapshot = sim.mark_to_market({"ABC": 11.0}, "2025-03-12")
    assert snapshot["equity"] > 0
    assert snapshot["drawdown_pct"] >= 0.0

    # Restart recovery: state round-trips, including duplicate protection.
    restored = BrokerFreePaperSimulator.from_state(sim.to_state())
    assert restored.cash == pytest.approx(sim.cash)
    assert restored.positions == sim.positions
    again = restored.process_decision(record, execution_date="2025-03-12", market_price=11.0)
    assert again.status == "REJECTED"
    assert restored.reconciliation()["reconciled"] is True


def test_paper_simulator_no_trade_creates_no_order_but_audits():
    sim = BrokerFreePaperSimulator()
    record = _evaluate(trusted_model=False)
    assert record.decision == Decision.NO_TRADE
    order = sim.process_decision(record, execution_date="2025-03-11", market_price=10.0)
    assert order is None
    assert len(sim.decision_audit) == 1
    assert sim.decision_audit[0].decision == "NO_TRADE"
    assert sim.orders == []
    assert sim.cash == 100_000.0


def test_paper_simulator_sell_realizes_pnl():
    sim = BrokerFreePaperSimulator(fee_rate=0.0, slippage_bps=0.0)
    buy = _evaluate()
    sim.process_decision(buy, execution_date="2025-03-11", market_price=10.0)
    from decisions.engine import Decision as D

    sell_signal = _good_signal(signal_id="sig-2", event_id="evt-2", direction="short")
    sell_record = evaluate_decision(
        signal=sell_signal,
        portfolio=PortfolioSnapshot(
            equity=100_000.0, cash=sim.cash, peak_equity=100_000.0,
            positions=(PositionView("ABC", sim.positions["ABC"]["quantity"], 10.0, "Tech"),),
        ),
        market_price=10.0, market_price_date="2025-03-12", sector="Tech",
        model_healthy=True, model_version="sec-model-v1",
        feature_snapshot_version="sec-insider-features-v1", trusted_model=True,
    )
    assert sell_record.decision == D.SELL
    adjusted = sell_record.__class__(**{**sell_record.__dict__, "quantity": sim.positions["ABC"]["quantity"]})
    order = sim.process_decision(adjusted, execution_date="2025-03-12", market_price=12.0)
    assert order.status == "FILLED"
    assert sim.realized_pnl > 0
    assert "ABC" not in sim.positions
    assert sim.reconciliation()["reconciled"] is True


# ---------------------------------------------------------------- monitoring

def test_monitoring_checks_and_report():
    ok = check_ingestion_freshness(
        latest_completed_period="2026-Q2", expected_latest_period="2026-Q2",
        pointer_complete_count=83, expected_period_count=83,
    )
    assert ok.status == "OK"
    stale = check_ingestion_freshness(
        latest_completed_period="2026-Q1", expected_latest_period="2026-Q2",
        pointer_complete_count=83, expected_period_count=83,
    )
    assert stale.status == "CRITICAL"

    assert check_archive_integrity(missing_manifests=[], checksum_failures=[]).status == "OK"
    assert check_archive_integrity(missing_manifests=[], checksum_failures=["2006-Q1"]).status == "CRITICAL"
    assert check_normalization_failures(failed_periods=["2006-Q1"]).status == "CRITICAL"
    assert check_model_drift(reference_mean=0.5, reference_std=0.1, current_mean=0.9).status == "CRITICAL"
    assert check_decision_distribution(total_decisions=100, no_trade_count=99).status == "CRITICAL"
    assert check_paper_reconciliation({"reconciled": True}).status == "OK"
    assert check_paper_reconciliation({"reconciled": False}).status == "CRITICAL"

    coverage = assess_market_data_coverage(
        symbol="ABC", prices={"2025-03-10": 1.0}, start_date="2025-03-10",
        end_date="2025-03-14", max_stale_sessions=1,
    )
    assert check_market_data_freshness(coverage).status in {"WARN", "CRITICAL"}

    report = build_health_report([ok, stale])
    assert report["overall_status"] == "CRITICAL"
    assert any(a["check"] == "ingestion_freshness" for a in report["alerts"])

    for key in (
        "failed_sec_ingestion", "missing_r2_object", "neon_outage",
        "partial_archive_recovery", "market_data_gaps",
        "failed_feature_generation", "model_artifact_corruption",
        "paper_trading_restart",
    ):
        assert key in RECOVERY_PROCEDURES
        assert RECOVERY_PROCEDURES[key]
