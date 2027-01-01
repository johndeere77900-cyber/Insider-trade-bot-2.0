"""Broker-free paper trading simulator.

Simulates order lifecycle, fills, fees, slippage, cash and position ledger,
P&L, drawdown and restart recovery. It never connects to a broker, exchange or
live execution adapter, and it never holds credentials.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any, Mapping

from decisions.engine import Decision, DecisionRecord

PAPER_SIMULATOR_VERSION = "paper-sim-v1"


@dataclass(frozen=True)
class SimOrder:
    order_id: str
    signal_id: str
    event_id: str
    symbol: str
    side: str
    quantity: float
    requested_price: float
    fill_price: float | None
    fees: float
    slippage_cost: float
    status: str
    reason: str
    model_version: str
    feature_snapshot_version: str
    prediction_timestamp: str
    execution_date: str


@dataclass(frozen=True)
class DecisionAuditEntry:
    decision: str
    reason: str
    rejection_reasons: tuple[str, ...]
    signal_id: str
    event_id: str
    symbol: str
    model_version: str
    feature_snapshot_version: str
    prediction_timestamp: str
    execution_date: str


class PaperSimulationError(Exception):
    """Raised when the paper simulator receives an invalid operation."""


class BrokerFreePaperSimulator:
    def __init__(
        self,
        *,
        initial_cash: float = 100_000.0,
        fee_rate: float = 0.0005,
        slippage_bps: float = 5.0,
        sector_map: Mapping[str, str] | None = None,
    ) -> None:
        if initial_cash <= 0:
            raise PaperSimulationError("initial_cash must be greater than zero.")
        if fee_rate < 0 or slippage_bps < 0:
            raise PaperSimulationError("fee_rate and slippage_bps cannot be negative.")
        self.initial_cash = float(initial_cash)
        self.cash = float(initial_cash)
        self.fee_rate = float(fee_rate)
        self.slippage_bps = float(slippage_bps)
        self.sector_map = dict(sector_map or {})
        self.positions: dict[str, dict[str, float]] = {}
        self.orders: list[SimOrder] = []
        self.decision_audit: list[DecisionAuditEntry] = []
        self.seen_signal_ids: set[str] = set()
        self.realized_pnl = 0.0
        self.peak_equity = float(initial_cash)
        self.equity_curve: list[dict[str, Any]] = []
        self._order_ids: set[str] = set()

    # ------------------------------------------------------------------ audit
    def _audit(self, record: DecisionRecord, execution_date: str) -> None:
        self.decision_audit.append(
            DecisionAuditEntry(
                decision=record.decision.value,
                reason=record.reason,
                rejection_reasons=record.rejection_reasons,
                signal_id=record.signal_id,
                event_id=record.event_id,
                symbol=record.symbol,
                model_version=record.model_version,
                feature_snapshot_version=record.feature_snapshot_version,
                prediction_timestamp=record.prediction_timestamp,
                execution_date=execution_date,
            )
        )

    # ------------------------------------------------------------------ orders
    def process_decision(
        self,
        record: DecisionRecord,
        *,
        execution_date: str,
        market_price: float,
    ) -> SimOrder | None:
        """Process one decision record. HOLD and NO_TRADE create no order.

        Rejected orders permanently consume their order_id so that a retry of the
        same signal cannot produce a duplicate fill or double-accounting. Only
        explicitly filled orders add the signal to seen_signal_ids; rejected
        orders are still recorded in the ledger with their rejection reason.
        Retry of a rejected order requires a new signal_id/order_id (controlled
        lifecycle), which is not implemented in this broker-free simulator.
        """
        if not isinstance(record, DecisionRecord):
            raise TypeError("record must be a DecisionRecord.")
        if market_price is None or market_price <= 0:
            raise PaperSimulationError("market_price must be greater than zero.")
        if record.decision in {Decision.HOLD, Decision.NO_TRADE}:
            self._audit(record, execution_date)
            return None

        side = "buy" if record.decision == Decision.BUY else "sell"
        signal_key = record.signal_id or record.event_id or f"{record.symbol}:{record.prediction_timestamp}"
        order_id = f"PB-{signal_key}-{side}"
        if order_id in self._order_ids or signal_key in self.seen_signal_ids:
            order = SimOrder(
                order_id=order_id,
                signal_id=record.signal_id,
                event_id=record.event_id,
                symbol=record.symbol,
                side=side,
                quantity=record.quantity,
                requested_price=market_price,
                fill_price=None,
                fees=0.0,
                slippage_cost=0.0,
                status="REJECTED",
                reason="duplicate_signal",
                model_version=record.model_version,
                feature_snapshot_version=record.feature_snapshot_version,
                prediction_timestamp=record.prediction_timestamp,
                execution_date=execution_date,
            )
            self.orders.append(order)
            self._audit(record, execution_date)
            return order

        quantity = float(record.quantity)
        if quantity <= 0:
            raise PaperSimulationError("Approved decision has non-positive quantity.")

        slip = market_price * self.slippage_bps / 10_000.0
        fill_price = market_price + slip if side == "buy" else market_price - slip
        if fill_price <= 0:
            raise PaperSimulationError("Slippage produced a non-positive fill price.")
        gross_value = quantity * fill_price
        fees = gross_value * self.fee_rate
        slippage_cost = quantity * slip

        status = "FILLED"
        reason = "filled"
        if side == "buy":
            if gross_value + fees > self.cash + 1e-9:
                status = "REJECTED"
                reason = "insufficient_cash"
            else:
                self.cash -= gross_value + fees
                position = self.positions.get(record.symbol)
                if position is None:
                    self.positions[record.symbol] = {
                        "quantity": quantity,
                        "avg_cost": fill_price,
                        "sector": self.sector_map.get(record.symbol, record.sector),
                    }
                else:
                    new_qty = position["quantity"] + quantity
                    position["avg_cost"] = (
                        position["avg_cost"] * position["quantity"] + fill_price * quantity
                    ) / new_qty
                    position["quantity"] = new_qty
        else:
            position = self.positions.get(record.symbol)
            held = position["quantity"] if position else 0.0
            if position is None or held + 1e-9 < quantity:
                status = "REJECTED"
                reason = "insufficient_position"
            else:
                self.cash += gross_value - fees
                pnl = (fill_price - position["avg_cost"]) * quantity - fees
                self.realized_pnl += pnl
                remaining = held - quantity
                if remaining <= 1e-9:
                    del self.positions[record.symbol]
                else:
                    position["quantity"] = remaining

        order = SimOrder(
            order_id=order_id,
            signal_id=record.signal_id,
            event_id=record.event_id,
            symbol=record.symbol,
            side=side,
            quantity=quantity,
            requested_price=market_price,
            fill_price=fill_price if status == "FILLED" else None,
            fees=fees if status == "FILLED" else 0.0,
            slippage_cost=slippage_cost if status == "FILLED" else 0.0,
            status=status,
            reason=reason,
            model_version=record.model_version,
            feature_snapshot_version=record.feature_snapshot_version,
            prediction_timestamp=record.prediction_timestamp,
            execution_date=execution_date,
        )
        self.orders.append(order)
        self._order_ids.add(order_id)
        if status == "FILLED":
            self.seen_signal_ids.add(signal_key)
        self._audit(record, execution_date)
        return order

    # -------------------------------------------------------------- valuation
    def mark_to_market(self, prices: Mapping[str, float], date: str) -> dict[str, Any]:
        positions_value = 0.0
        missing: list[str] = []
        for symbol, position in self.positions.items():
            price = prices.get(symbol)
            if price is None:
                missing.append(symbol)
                price = position["avg_cost"]  # conservative carry, flagged
            positions_value += position["quantity"] * float(price)
        equity = self.cash + positions_value
        self.peak_equity = max(self.peak_equity, equity)
        drawdown_pct = (
            (self.peak_equity - equity) / self.peak_equity * 100.0
            if self.peak_equity > 0
            else 0.0
        )
        snapshot = {
            "date": date,
            "cash": round(self.cash, 6),
            "positions_value": round(positions_value, 6),
            "equity": round(equity, 6),
            "cumulative_pnl": round(equity - self.initial_cash, 6),
            "daily_pnl": (
                round(equity - self.equity_curve[-1]["equity"], 6)
                if self.equity_curve
                else round(equity - self.initial_cash, 6)
            ),
            "realized_pnl": round(self.realized_pnl, 6),
            "drawdown_pct": round(drawdown_pct, 6),
            "missing_prices": missing,
        }
        self.equity_curve.append(snapshot)
        return snapshot

    def reconciliation(self) -> dict[str, Any]:
        """Reconcile simulated orders, fills and positions."""
        problems: list[str] = []
        ordered_qty: dict[str, float] = {}
        for order in self.orders:
            if order.status != "FILLED":
                continue
            delta = order.quantity if order.side == "buy" else -order.quantity
            ordered_qty[order.symbol] = ordered_qty.get(order.symbol, 0.0) + delta
        for symbol, ledger_qty in ordered_qty.items():
            held = self.positions.get(symbol, {}).get("quantity", 0.0)
            if abs(ledger_qty - held) > 1e-6:
                problems.append(
                    f"position mismatch for {symbol}: orders={ledger_qty} ledger={held}"
                )
        for symbol in self.positions:
            if symbol not in ordered_qty:
                problems.append(f"held position {symbol} has no filled order")
        if self.cash < -1e-6:
            problems.append("cash balance is negative")
        return {
            "reconciled": not problems,
            "problems": problems,
            "filled_orders": sum(1 for o in self.orders if o.status == "FILLED"),
            "rejected_orders": sum(1 for o in self.orders if o.status == "REJECTED"),
            "positions": {k: dict(v) for k, v in self.positions.items()},
            "cash": round(self.cash, 6),
        }

    # ------------------------------------------------------ restart/recovery
    def to_state(self) -> str:
        return json.dumps(
            {
                "version": PAPER_SIMULATOR_VERSION,
                "initial_cash": self.initial_cash,
                "cash": self.cash,
                "fee_rate": self.fee_rate,
                "slippage_bps": self.slippage_bps,
                "sector_map": self.sector_map,
                "positions": self.positions,
                "orders": [asdict(o) for o in self.orders],
                "decision_audit": [asdict(e) for e in self.decision_audit],
                "seen_signal_ids": sorted(self.seen_signal_ids),
                "realized_pnl": self.realized_pnl,
                "peak_equity": self.peak_equity,
                "equity_curve": self.equity_curve,
            },
            sort_keys=True,
        )

    @classmethod
    def from_state(cls, state_json: str) -> "BrokerFreePaperSimulator":
        data = json.loads(state_json)
        if data.get("version") != PAPER_SIMULATOR_VERSION:
            raise PaperSimulationError("Unsupported paper simulator state version.")
        sim = cls(
            initial_cash=float(data["initial_cash"]),
            fee_rate=float(data["fee_rate"]),
            slippage_bps=float(data["slippage_bps"]),
            sector_map=data.get("sector_map") or {},
        )
        sim.cash = float(data["cash"])
        sim.positions = {}
        for key, value in (data.get("positions") or {}).items():
            if not isinstance(value, Mapping):
                continue
            sim.positions[str(key)] = {
                "quantity": float(value.get("quantity", 0.0)),
                "avg_cost": float(value.get("avg_cost", 0.0)),
                "sector": str(value.get("sector", "")),
            }
        sim.orders = [SimOrder(**o) for o in data.get("orders") or []]
        sim.decision_audit = [
            DecisionAuditEntry(
                **{**e, "rejection_reasons": tuple(e.get("rejection_reasons") or ())}
            )
            for e in data.get("decision_audit") or []
        ]
        sim.seen_signal_ids = set(data.get("seen_signal_ids") or [])
        sim.realized_pnl = float(data.get("realized_pnl") or 0.0)
        sim.peak_equity = float(data.get("peak_equity") or sim.initial_cash)
        sim.equity_curve = list(data.get("equity_curve") or [])
        sim._order_ids = {o.order_id for o in sim.orders}
        return sim
