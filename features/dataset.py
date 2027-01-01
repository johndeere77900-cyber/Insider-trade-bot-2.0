"""Versioned, reproducible SEC insider research feature dataset.

Every feature has a name, version, meaning, source, point-in-time availability
rule, missing-data policy and deterministic calculation. Feature snapshots are
immutable and carry a content hash so historical experiments can be reproduced.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence

from research.point_in_time import (
    build_point_in_time_prices,
    observation_available_at,
)

FEATURE_SET_VERSION = "sec-insider-features-v1"

# SEC Form 4 transaction codes.
DISCRETIONARY_BUY_CODES = frozenset({"P"})
DISCRETIONARY_SELL_CODES = frozenset({"S"})
NON_DISCRETIONARY_CODES = frozenset({"A", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "O", "U", "W", "X", "Z"})


@dataclass(frozen=True)
class FeatureDefinition:
    name: str
    version: str
    meaning: str
    source: str
    availability_rule: str
    missing_policy: str


FEATURE_DEFINITIONS: dict[str, FeatureDefinition] = {
    "is_discretionary_buy": FeatureDefinition(
        "is_discretionary_buy", "1", "Event is an open-market purchase (code P, acquired).",
        "insider_transactions.transaction_code,acquired_disposed",
        "Available at filing publication.", "0 when not applicable.",
    ),
    "is_discretionary_sell": FeatureDefinition(
        "is_discretionary_sell", "1", "Event is an open-market sale (code S, disposed).",
        "insider_transactions.transaction_code,acquired_disposed",
        "Available at filing publication.", "0 when not applicable.",
    ),
    "event_transaction_value": FeatureDefinition(
        "event_transaction_value", "1", "Shares times price for the event transaction.",
        "insider_transactions.shares,price",
        "Available at filing publication.", "0 when price or shares missing; missing flag set.",
    ),
    "event_shares": FeatureDefinition(
        "event_shares", "1", "Absolute shares in the event transaction.",
        "insider_transactions.shares",
        "Available at filing publication.", "0 when missing; missing flag set.",
    ),
    "filing_delay_days": FeatureDefinition(
        "filing_delay_days", "1", "Days between transaction date and filing date.",
        "insider_transactions.transaction_date,filing_date",
        "Available at filing publication.", "-1 when either date missing.",
    ),
    "direct_ownership": FeatureDefinition(
        "direct_ownership", "1", "1 when ownership type is direct (D).",
        "insider_transactions.ownership_type",
        "Available at filing publication.", "-1 when missing.",
    ),
    "insider_buy_count_90d": FeatureDefinition(
        "insider_buy_count_90d", "1", "Discretionary insider buys for the issuer in the prior 90 days.",
        "insider_transactions (filing_date <= event publication date)",
        "Only transactions with filing_date <= event filing_date.",
        "0 when no history.",
    ),
    "insider_sell_count_90d": FeatureDefinition(
        "insider_sell_count_90d", "1", "Discretionary insider sells for the issuer in the prior 90 days.",
        "insider_transactions (filing_date <= event publication date)",
        "Only transactions with filing_date <= event filing_date.",
        "0 when no history.",
    ),
    "distinct_buy_insiders_90d": FeatureDefinition(
        "distinct_buy_insiders_90d", "1", "Distinct insiders buying in the prior 90 days.",
        "insider_transactions (filing_date <= event publication date)",
        "Only transactions with filing_date <= event filing_date.",
        "0 when no history.",
    ),
    "clustered_buying": FeatureDefinition(
        "clustered_buying", "1", "1 when at least two distinct insiders bought in 90 days.",
        "insider_transactions (filing_date <= event publication date)",
        "Only transactions with filing_date <= event filing_date.",
        "0 when no history.",
    ),
    "net_discretionary_buy_value_90d": FeatureDefinition(
        "net_discretionary_buy_value_90d", "1", "Buy value minus sell value in prior 90 days.",
        "insider_transactions.shares,price",
        "Only transactions with filing_date <= event filing_date.",
        "0 when value unavailable; missing flag set.",
    ),
    "buy_value_ratio_90d": FeatureDefinition(
        "buy_value_ratio_90d", "1", "Buy value divided by total discretionary value.",
        "insider_transactions.shares,price",
        "Only transactions with filing_date <= event filing_date.",
        "0 when denominator is zero.",
    ),
    "recent_return_20d": FeatureDefinition(
        "recent_return_20d", "1", "Issuer return over the prior 20 sessions before prediction.",
        "market_prices (point-in-time, observation_date <= prediction date)",
        "Uses only observations available at the prediction timestamp.",
        "0 with market_context_missing=1 when unavailable.",
    ),
    "momentum_60d": FeatureDefinition(
        "momentum_60d", "1", "Issuer return over the prior 60 sessions before prediction.",
        "market_prices (point-in-time, observation_date <= prediction date)",
        "Uses only observations available at the prediction timestamp.",
        "0 with market_context_missing=1 when unavailable.",
    ),
    "volatility_20d": FeatureDefinition(
        "volatility_20d", "1", "Annualized standard deviation of daily returns, 20 sessions.",
        "market_prices (point-in-time, observation_date <= prediction date)",
        "Uses only observations available at the prediction timestamp.",
        "0 with market_context_missing=1 when unavailable.",
    ),
    "market_context_missing": FeatureDefinition(
        "market_context_missing", "1", "1 when point-in-time market context is unavailable.",
        "coverage of market_prices",
        "Available at prediction timestamp.",
        "1 when unavailable.",
    ),
}


def classify_transaction(transaction: Mapping[str, Any]) -> dict[str, Any]:
    """Classify a Form 4 row without treating every row as directional."""
    code = str(transaction.get("transaction_code") or "").strip().upper()
    acquired_disposed = str(
        transaction.get("acquired_disposed")
        or transaction.get("acquired_disposed_code")
        or ""
    ).strip().upper()
    is_buy = code in DISCRETIONARY_BUY_CODES and acquired_disposed in {"A", ""}
    is_sell = code in DISCRETIONARY_SELL_CODES and acquired_disposed in {"D", ""}
    if is_buy:
        category = "discretionary_buy"
    elif is_sell:
        category = "discretionary_sell"
    elif code in NON_DISCRETIONARY_CODES:
        category = "non_discretionary"
    else:
        category = "unknown"
    return {
        "category": category,
        "is_discretionary_buy": bool(is_buy),
        "is_discretionary_sell": bool(is_sell),
        "is_discretionary": bool(is_buy or is_sell),
    }


def _parse_day(value: Any) -> _dt.date | None:
    text = str(value or "").strip()[:10]
    if not text:
        return None
    try:
        return _dt.date.fromisoformat(text)
    except ValueError:
        return None


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


@dataclass(frozen=True)
class FeatureSnapshot:
    symbol: str
    event_id: str
    prediction_timestamp: str
    feature_set_version: str
    values: Mapping[str, float]
    missing: tuple[str, ...]
    snapshot_id: str


def _stable_hash(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def build_feature_snapshot(
    *,
    event: Mapping[str, Any],
    history: Sequence[Mapping[str, Any]] = (),
    raw_prices: Mapping[str, float] | None = None,
    corporate_actions: Sequence[Mapping[str, Any]] = (),
    market_holidays: Iterable[str] = (),
) -> FeatureSnapshot:
    """Build a point-in-time feature snapshot for one SEC event.

    ``prediction_timestamp`` is the SEC acceptance/publication time. History is
    filtered to rows whose filing/publication date is <= that date. Market data
    is adjusted only with actions known by that date.
    """
    symbol = str(event.get("symbol") or event.get("ticker") or "").strip().upper()
    if not symbol:
        raise ValueError("Event must contain a valid symbol.")
    event_id = str(
        event.get("event_id")
        or f"{event.get('accession_number', '')}|{symbol}|{event.get('filing_date', '')}"
    )
    prediction_timestamp = str(
        event.get("acceptance_timestamp")
        or event.get("publication_timestamp")
        or event.get("filing_date")
        or ""
    ).strip()
    if not prediction_timestamp:
        raise ValueError("Event must contain a filing or acceptance timestamp.")
    prediction_date = _parse_day(prediction_timestamp)
    if prediction_date is None:
        raise ValueError("Prediction timestamp must start with an ISO date.")

    event_day = _parse_day(event.get("filing_date") or event.get("transaction_date"))
    missing: list[str] = []

    classification = classify_transaction(event)
    shares = _number(event.get("shares"))
    price = _number(event.get("price") if event.get("price") is not None else event.get("price_per_share"))
    if shares is None or price is None:
        missing.append("event_transaction_value")
        event_value = 0.0
    else:
        event_value = abs(shares) * abs(price)
    if shares is None:
        missing.append("event_shares")

    filing_day = _parse_day(event.get("filing_date"))
    transaction_day = _parse_day(event.get("transaction_date"))
    if filing_day and transaction_day:
        delay = float((filing_day - transaction_day).days)
    else:
        delay = -1.0

    ownership = str(event.get("ownership_type") or "").strip().upper()
    direct = 1.0 if ownership == "D" else (-1.0 if not ownership else 0.0)
    if not ownership:
        missing.append("direct_ownership")

    window_start = prediction_date - _dt.timedelta(days=90)
    buy_count = 0
    sell_count = 0
    buy_insiders: set[str] = set()
    buy_value = 0.0
    sell_value = 0.0

    for row in history:
        if not isinstance(row, Mapping):
            continue
        row_symbol = str(row.get("symbol") or row.get("ticker") or "").strip().upper()
        if row_symbol and row_symbol != symbol:
            continue
        row_filing = str(row.get("acceptance_timestamp") or row.get("publication_timestamp") or row.get("filing_date") or "").strip()[:10]
        row_day = _parse_day(row_filing)
        if row_day is None:
            continue
        if row_day > prediction_date or row_day < window_start:
            continue
        row_class = classify_transaction(row)
        row_shares = _number(row.get("shares"))
        row_price = _number(row.get("price") if row.get("price") is not None else row.get("price_per_share"))
        row_value = (
            abs(row_shares) * abs(row_price)
            if row_shares is not None and row_price is not None
            else 0.0
        )
        if row_class["is_discretionary_buy"]:
            buy_count += 1
            buy_value += row_value
            insider = str(row.get("insider_name") or row.get("reporting_owner_name") or row.get("reporting_owner_cik") or "").strip().upper()
            if insider:
                buy_insiders.add(insider)
        elif row_class["is_discretionary_sell"]:
            sell_count += 1
            sell_value += row_value

    total_value = buy_value + sell_value
    buy_ratio = (buy_value / total_value) if total_value > 0 else 0.0
    net_value = buy_value - sell_value

    # Point-in-time market features. Future observations are dropped.
    as_of = prediction_date.isoformat()
    pit_prices = build_point_in_time_prices(
        raw_prices or {},
        symbol=symbol,
        as_of_date=as_of,
        corporate_actions=corporate_actions,
        mode="adjusted" if corporate_actions else "raw",
    )
    ordered = [(d, pit_prices[d]) for d in sorted(pit_prices)]
    # Exclude same-day price if the event was published after market open:
    # only observations strictly available before prediction date are used for
    # context features, which is conservative and leak-free.
    context_prices = [(d, p) for d, p in ordered if observation_available_at(d, prediction_timestamp) and d < as_of]

    market_missing = 1.0
    recent_return = 0.0
    momentum = 0.0
    volatility = 0.0
    if len(context_prices) >= 2:
        closes = [p for _, p in context_prices]
        if len(closes) >= 2:
            base20 = closes[-min(len(closes) - 1, 20) - 1] if len(closes) > 20 else closes[0]
            recent_return = (closes[-1] / base20 - 1.0) if base20 > 0 else 0.0
            base60 = closes[-min(len(closes) - 1, 60) - 1] if len(closes) > 60 else closes[0]
            momentum = (closes[-1] / base60 - 1.0) if base60 > 0 else 0.0
            window = closes[-21:]
            returns = [
                window[i] / window[i - 1] - 1.0
                for i in range(1, len(window))
                if window[i - 1] > 0
            ]
            if len(returns) >= 2:
                mean = sum(returns) / len(returns)
                variance = sum((r - mean) ** 2 for r in returns) / (len(returns) - 1)
                volatility = math.sqrt(variance) * math.sqrt(252.0)
            market_missing = 0.0
    if market_missing:
        missing.append("market_context_missing")

    values = {
        "is_discretionary_buy": 1.0 if classification["is_discretionary_buy"] else 0.0,
        "is_discretionary_sell": 1.0 if classification["is_discretionary_sell"] else 0.0,
        "event_transaction_value": float(event_value),
        "event_shares": float(abs(shares)) if shares is not None else 0.0,
        "filing_delay_days": float(delay),
        "direct_ownership": float(direct),
        "insider_buy_count_90d": float(buy_count),
        "insider_sell_count_90d": float(sell_count),
        "distinct_buy_insiders_90d": float(len(buy_insiders)),
        "clustered_buying": 1.0 if len(buy_insiders) >= 2 else 0.0,
        "net_discretionary_buy_value_90d": float(net_value),
        "buy_value_ratio_90d": float(buy_ratio),
        "recent_return_20d": float(recent_return),
        "momentum_60d": float(momentum),
        "volatility_20d": float(volatility),
        "market_context_missing": float(market_missing),
    }
    # Stable rounding keeps hashes reproducible across platforms.
    values = {k: round(float(v), 8) for k, v in values.items()}
    snapshot_payload = {
        "symbol": symbol,
        "event_id": event_id,
        "prediction_timestamp": prediction_timestamp,
        "feature_set_version": FEATURE_SET_VERSION,
        "values": values,
        "missing": sorted(missing),
        "event_day": event_day.isoformat() if event_day else None,
    }
    return FeatureSnapshot(
        symbol=symbol,
        event_id=event_id,
        prediction_timestamp=prediction_timestamp,
        feature_set_version=FEATURE_SET_VERSION,
        values=values,
        missing=tuple(sorted(missing)),
        snapshot_id=_stable_hash(snapshot_payload),
    )
