"""Explicit decision engine for the SEC insider model.

NO TRADE is a first-class decision, not an error state. Every decision record
carries model version, feature snapshot version, prediction timestamp, event
identity, confidence, horizon, risk assessment and abstention reason.
"""

from __future__ import annotations

import datetime as _dt
import enum
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence


class Decision(str, enum.Enum):
    BUY = "BUY"
    SELL = "SELL"
    HOLD = "HOLD"
    NO_TRADE = "NO_TRADE"


@dataclass(frozen=True)
class DecisionLimits:
    max_position_value: float = 50_000.0
    max_issuer_exposure: float = 50_000.0
    max_sector_exposure: float = 150_000.0
    max_total_exposure: float = 300_000.0
    max_open_positions: int = 20
    min_confidence: float = 0.60
    risk_fraction_per_trade: float = 0.02
    max_drawdown_pct: float = 20.0
    max_price_age_days: int = 5
    min_position_value: float = 100.0


@dataclass(frozen=True)
class PositionView:
    symbol: str
    quantity: float
    reference_price: float
    sector: str = ""


@dataclass(frozen=True)
class PortfolioSnapshot:
    equity: float
    cash: float
    peak_equity: float
    positions: tuple[PositionView, ...] = ()
    as_of_date: str = ""


@dataclass(frozen=True)
class DecisionRecord:
    decision: Decision
    reason: str
    rejection_reasons: tuple[str, ...]
    model_version: str
    feature_snapshot_version: str
    prediction_timestamp: str
    issuer_cik: str
    event_id: str
    symbol: str
    confidence: float | None
    expected_horizon_days: int
    risk_assessment: Mapping[str, Any]
    quantity: float
    estimated_price: float
    order_value: float
    sector: str = ""
    signal_id: str = ""


def _days_between(earlier: str, later: str) -> int:
    try:
        a = _dt.date.fromisoformat(str(earlier)[:10])
        b = _dt.date.fromisoformat(str(later)[:10])
        return (b - a).days
    except ValueError:
        return 10**6


def evaluate_decision(
    *,
    signal: Mapping[str, Any],
    portfolio: PortfolioSnapshot,
    limits: DecisionLimits = DecisionLimits(),
    market_price: float | None = None,
    market_price_date: str | None = None,
    market_tradable_date: str | None = None,
    sector: str = "",
    model_healthy: bool = True,
    model_version: str | None = None,
    feature_snapshot_version: str | None = None,
    seen_signal_ids: Sequence[str] = (),
    prediction_timestamp: str | None = None,
    issuer_cik: str = "",
    trusted_model: bool = False,
) -> DecisionRecord:
    """Evaluate one model signal against data, model and risk controls.

    Abstention rules are evaluated in a fixed order and every rejection reason
    is preserved. When the model is not independently promoted, the engine
    returns NO_TRADE even if the score looks attractive.
    """
    symbol = str(signal.get("symbol") or "").strip().upper()
    direction = str(signal.get("direction") or "").strip().lower()
    probability = signal.get("confidence", signal.get("probability"))
    confidence = float(probability) if isinstance(probability, (int, float)) else None
    horizon = int(signal.get("expected_horizon_days") or signal.get("horizon_days") or 0)
    event_id = str(signal.get("event_id") or signal.get("signal_id") or "")
    signal_id = str(signal.get("signal_id") or event_id)
    model_version_value = str(model_version or signal.get("model_version") or "").strip()
    feature_version = str(
        feature_snapshot_version or signal.get("feature_snapshot_version") or ""
    ).strip()
    pred_ts = str(
        prediction_timestamp
        or signal.get("prediction_timestamp")
        or signal.get("signal_date")
        or ""
    ).strip()

    reasons: list[str] = []
    if not symbol:
        reasons.append("missing_symbol")
    if not model_version_value:
        reasons.append("missing_model_version")
    if not feature_version:
        reasons.append("missing_feature_snapshot_version")
    if not pred_ts:
        reasons.append("missing_prediction_timestamp")
    if not model_healthy:
        reasons.append("model_health_failed")
    if not trusted_model:
        reasons.append("model_not_independently_promoted")
    if signal_id and signal_id in set(seen_signal_ids):
        reasons.append("duplicate_signal")
    if confidence is None:
        reasons.append("missing_confidence")
    elif confidence < limits.min_confidence:
        reasons.append("confidence_below_threshold")
    if confidence is not None and (confidence < 0.0 or confidence > 1.0):
        reasons.append("invalid_confidence")

    if market_price is None or market_price <= 0:
        reasons.append("missing_market_price")

    price_age = None
    if market_price_date:
        price_age = _days_between(market_price_date, pred_ts) if pred_ts else None
        if price_age is not None and price_age > limits.max_price_age_days:
            reasons.append("stale_market_data")
    elif market_price is not None:
        reasons.append("missing_price_date")

    if market_tradable_date and pred_ts:
        # Execution can never occur before the first tradable session.
        if str(market_tradable_date)[:10] < str(pred_ts)[:10]:
            reasons.append("execution_before_publication")

    drawdown_pct = 0.0
    if portfolio.peak_equity > 0:
        drawdown_pct = (portfolio.peak_equity - portfolio.equity) / portfolio.peak_equity * 100.0
    if drawdown_pct >= limits.max_drawdown_pct:
        reasons.append("max_drawdown_breached")

    # Exposure and concentration.
    existing_total = sum(p.quantity * p.reference_price for p in portfolio.positions)
    existing_issuer = sum(
        p.quantity * p.reference_price for p in portfolio.positions if p.symbol == symbol
    )
    existing_sector = sum(
        p.quantity * p.reference_price
        for p in portfolio.positions
        if sector and p.sector == sector
    )
    open_symbols = {p.symbol for p in portfolio.positions}

    quantity = 0.0
    order_value = 0.0
    estimated_price = float(market_price) if market_price is not None else 0.0
    if not reasons and estimated_price > 0 and direction in {"long", "buy", "short", "sell"}:
        # Risk-based sizing: lose risk_fraction of equity if the price moves 20%.
        risk_budget = max(0.0, portfolio.equity * limits.risk_fraction_per_trade)
        raw_value = risk_budget / 0.20
        confidence_scale = 0.5 + (confidence - limits.min_confidence) if confidence is not None else 0.5
        raw_value *= max(0.25, min(1.5, confidence_scale))
        capped = min(
            raw_value,
            limits.max_position_value,
            limits.max_issuer_exposure - existing_issuer,
            limits.max_sector_exposure - existing_sector,
            limits.max_total_exposure - existing_total,
            portfolio.cash,
        )
        quantity = capped / estimated_price
        if symbol not in open_symbols and len(portfolio.positions) + 1 > limits.max_open_positions:
            reasons.append("max_open_positions_exceeded")
        if capped < limits.min_position_value:
            reasons.append("order_below_minimum_size")
        order_value = quantity * estimated_price
        if order_value > portfolio.cash:
            reasons.append("insufficient_cash")

    if direction in {"neutral", "hold"}:
        decision = Decision.HOLD
        reason = "model_holds_current_view"
        quantity = 0.0
        order_value = 0.0
    elif reasons:
        decision = Decision.NO_TRADE
        reason = "risk_or_data_rejection"
        quantity = 0.0
        order_value = 0.0
    elif direction in {"long", "buy"}:
        decision = Decision.BUY
        reason = "signal_approved"
    elif direction in {"short", "sell"}:
        # Short selling is not enabled in the paper model; sell only reduces a
        # held position, otherwise abstain.
        held = any(p.symbol == symbol for p in portfolio.positions)
        if not held:
            reasons.append("short_selling_not_enabled")
            decision = Decision.NO_TRADE
            reason = "risk_or_data_rejection"
            quantity = 0.0
            order_value = 0.0
        else:
            decision = Decision.SELL
            reason = "signal_approved"
    else:
        reasons.append("unsupported_direction")
        decision = Decision.NO_TRADE
        reason = "risk_or_data_rejection"
        quantity = 0.0
        order_value = 0.0

    risk_assessment = {
        "drawdown_pct": round(drawdown_pct, 4),
        "existing_total_exposure": round(existing_total, 2),
        "existing_issuer_exposure": round(existing_issuer, 2),
        "existing_sector_exposure": round(existing_sector, 2),
        "price_age_days": price_age,
        "model_healthy": bool(model_healthy),
        "trusted_model": bool(trusted_model),
        "limits": {
            "max_position_value": limits.max_position_value,
            "max_issuer_exposure": limits.max_issuer_exposure,
            "max_sector_exposure": limits.max_sector_exposure,
            "max_total_exposure": limits.max_total_exposure,
            "max_drawdown_pct": limits.max_drawdown_pct,
        },
    }

    return DecisionRecord(
        decision=decision,
        reason=reason,
        rejection_reasons=tuple(dict.fromkeys(reasons)),
        model_version=model_version_value,
        feature_snapshot_version=feature_version,
        prediction_timestamp=pred_ts,
        issuer_cik=str(issuer_cik or signal.get("issuer_cik") or ""),
        event_id=event_id,
        symbol=symbol,
        confidence=confidence,
        expected_horizon_days=horizon,
        risk_assessment=risk_assessment,
        quantity=round(quantity, 6),
        estimated_price=round(estimated_price, 6),
        order_value=round(order_value, 2),
        sector=sector,
        signal_id=signal_id,
    )


def decision_to_dict(record: DecisionRecord) -> dict[str, Any]:
    return {
        "decision": record.decision.value,
        "reason": record.reason,
        "rejection_reasons": list(record.rejection_reasons),
        "model_version": record.model_version,
        "feature_snapshot_version": record.feature_snapshot_version,
        "prediction_timestamp": record.prediction_timestamp,
        "issuer_cik": record.issuer_cik,
        "event_id": record.event_id,
        "symbol": record.symbol,
        "confidence": record.confidence,
        "expected_horizon_days": record.expected_horizon_days,
        "risk_assessment": dict(record.risk_assessment),
        "quantity": record.quantity,
        "estimated_price": record.estimated_price,
        "order_value": record.order_value,
        "sector": record.sector,
        "signal_id": record.signal_id,
    }
