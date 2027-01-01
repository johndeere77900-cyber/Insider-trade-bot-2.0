"""Point-in-time market-data rules for the SEC insider model.

Separates the temporal boundaries that must never be mixed:

    transaction date < filing date <= SEC acceptance/publication timestamp
        <= market session availability < feature observation <= prediction

No function in this module invents a missing price or session. Missing market
data is reported explicitly and marked unavailable.
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

from research.price_adjustment import (
    UnsupportedCorporateActionError,
    apply_point_in_time_adjustment,
)

# US equity market opens 09:30 ET. 13:30 UTC covers both EST and EDT within
# one hour. A filing accepted before this cutoff on a trading day may be acted
# on at that day's close; otherwise the first tradable session is the next one.
DEFAULT_MARKET_OPEN_UTC_MINUTES = 13 * 60 + 30


class PointInTimeError(Exception):
    """Raised when a point-in-time rule is violated."""


@dataclass(frozen=True)
class Publication:
    """SEC acceptance/publication time normalized to UTC."""

    published_at_utc: _dt.datetime
    raw: str


def parse_sec_acceptance_timestamp(value: str) -> Publication:
    """Parse an SEC acceptance timestamp into an aware UTC datetime.

    Accepts ISO-8601 with 'Z', explicit offset, space separator, or date-only
    (treated as 00:00 UTC, which is before the market open). Naive timestamps
    are treated as UTC. Anything unparseable fails closed.
    """
    raw = str(value or "").strip()
    if not raw:
        raise PointInTimeError("SEC acceptance timestamp is empty.")
    candidate = raw.replace("Z", "+00:00")
    if "T" not in candidate and " " not in candidate:
        candidate = candidate + "T00:00:00"
    elif " " in candidate and "T" not in candidate:
        candidate = candidate.replace(" ", "T", 1)
    try:
        parsed = _dt.datetime.fromisoformat(candidate)
    except ValueError as exc:
        raise PointInTimeError(
            f"SEC acceptance timestamp is not ISO-8601: {raw!r}"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_dt.timezone.utc)
    return Publication(published_at_utc=parsed.astimezone(_dt.timezone.utc), raw=raw)


def _as_date(value: str | _dt.date) -> _dt.date:
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    text = str(value or "").strip()
    if not text:
        raise PointInTimeError("Date value is empty.")
    try:
        return _dt.date.fromisoformat(text[:10])
    except ValueError as exc:
        raise PointInTimeError(f"Invalid ISO date: {text!r}") from exc


def is_trading_session(
    day: str | _dt.date,
    *,
    holidays: Iterable[str] = (),
) -> bool:
    """Return True when the date is a weekday that is not a listed holiday."""
    d = _as_date(day)
    if d.weekday() >= 5:
        return False
    holiday_dates = {_as_date(h) for h in holidays}
    return d not in holiday_dates


def next_session_on_or_after(
    day: str | _dt.date,
    *,
    holidays: Iterable[str] = (),
    max_lookahead_days: int = 15,
) -> str:
    """First trading session on or after ``day``. Fails closed if none exists."""
    d = _as_date(day)
    for offset in range(max_lookahead_days + 1):
        candidate = d + _dt.timedelta(days=offset)
        if is_trading_session(candidate, holidays=holidays):
            return candidate.isoformat()
    raise PointInTimeError(
        f"No trading session found within {max_lookahead_days} days of {d.isoformat()}."
    )


def first_tradable_session(
    published_at: str | _dt.datetime,
    *,
    holidays: Iterable[str] = (),
    open_utc_minutes: int = DEFAULT_MARKET_OPEN_UTC_MINUTES,
) -> str:
    """First market session in which a filing may be acted on.

    Rules:
    - A filing accepted on a trading day before the market open may be acted on
      in that same session.
    - A filing accepted at or after the open, after close, on a weekend or on a
      holiday may be acted on only in the next trading session.
    - The function never returns a date before the publication date.
    """
    if isinstance(published_at, _dt.datetime):
        pub = published_at
        if pub.tzinfo is None:
            pub = pub.replace(tzinfo=_dt.timezone.utc)
        pub = pub.astimezone(_dt.timezone.utc)
    else:
        pub = parse_sec_acceptance_timestamp(str(published_at)).published_at_utc

    holiday_set = {_as_date(h) for h in holidays}
    pub_date = pub.date()
    minutes = pub.hour * 60 + pub.minute
    if is_trading_session(pub_date, holidays=holiday_set) and minutes < open_utc_minutes:
        return pub_date.isoformat()
    next_day = pub_date + _dt.timedelta(days=1)
    return next_session_on_or_after(next_day, holidays=holiday_set)


def observation_available_at(
    observation_date: str,
    prediction_timestamp: str | _dt.datetime,
) -> bool:
    """True only when the observation date is not after the prediction date."""
    obs = _as_date(observation_date)
    if isinstance(prediction_timestamp, _dt.datetime):
        pred = prediction_timestamp
        if pred.tzinfo is None:
            pred = pred.replace(tzinfo=_dt.timezone.utc)
        pred_date = pred.astimezone(_dt.timezone.utc).date()
    else:
        pred_date = parse_sec_acceptance_timestamp(prediction_timestamp).published_at_utc.date()
    return obs <= pred_date


def build_point_in_time_prices(
    raw_prices: Mapping[str, float],
    *,
    symbol: str,
    as_of_date: str,
    corporate_actions: Sequence[Mapping[str, Any]] = (),
    mode: str = "adjusted",
) -> dict[str, float]:
    """Return a price series that is valid as of ``as_of_date``.

    - Observations dated after ``as_of_date`` are dropped (no look-ahead).
    - In ``raw`` mode prices are returned unchanged.
    - In ``adjusted`` mode only corporate actions with action_date <= as_of_date
      are applied. This keeps future splits and dividends invisible at the
      historical prediction date.
    """
    norm_mode = str(mode or "").strip().lower()
    if norm_mode not in {"raw", "adjusted"}:
        raise PointInTimeError("mode must be 'raw' or 'adjusted'.")

    cutoff = _as_date(as_of_date).isoformat()
    known_actions = [
        action
        for action in corporate_actions
        if str(action.get("action_date") or action.get("date") or "").strip()[:10] != ""
        and str(action.get("action_date") or action.get("date") or "").strip()[:10] <= cutoff
    ]

    series: dict[str, float] = {}
    for date, price in raw_prices.items():
        date_text = str(date or "").strip()[:10]
        if not date_text or date_text > cutoff:
            continue
        if price is None:
            continue
        value = float(price)
        if value <= 0:
            continue
        if norm_mode == "adjusted" and known_actions:
            try:
                value = apply_point_in_time_adjustment(
                    symbol=symbol,
                    price_date=date_text,
                    raw_price=value,
                    corporate_actions=known_actions,
                    as_of_date=cutoff,
                )
            except UnsupportedCorporateActionError:
                # Unsupported actions are never silently guessed. Mark the
                # observation unavailable instead of fabricating a price.
                continue
        series[date_text] = value
    return series


def resolve_symbol_at_date(
    symbol_history: Sequence[Mapping[str, Any]],
    *,
    issuer_cik: str,
    as_of_date: str,
) -> str | None:
    """Resolve the issuer's ticker valid on ``as_of_date``.

    ``symbol_history`` entries hold ``issuer_cik``, ``symbol``, optional
    ``valid_from`` and ``valid_to``. Unknown identity returns None; the caller
    must treat the observation as unavailable.
    """
    norm_cik = str(issuer_cik or "").strip().lstrip("0")
    cutoff = _as_date(as_of_date).isoformat()
    matches: list[tuple[str, str]] = []
    for entry in symbol_history:
        cik = str(entry.get("issuer_cik") or entry.get("cik") or "").strip().lstrip("0")
        if not norm_cik or cik != norm_cik:
            continue
        sym = str(entry.get("symbol") or entry.get("ticker") or "").strip().upper()
        if not sym:
            continue
        valid_from = str(entry.get("valid_from") or "").strip()[:10]
        valid_to = str(entry.get("valid_to") or "").strip()[:10]
        if valid_from and valid_from > cutoff:
            continue
        if valid_to and valid_to < cutoff:
            continue
        matches.append((valid_from, sym))
    if not matches:
        return None
    matches.sort(key=lambda item: (item[0], item[1]))
    return matches[-1][1]


@dataclass(frozen=True)
class MarketDataCoverage:
    symbol: str
    requested_start: str
    requested_end: str
    expected_sessions: tuple[str, ...]
    available_sessions: tuple[str, ...]
    missing_sessions: tuple[str, ...]
    coverage_pct: float
    stale_gap_sessions: int
    stale: bool
    unavailable: bool = False


def assess_market_data_coverage(
    *,
    symbol: str,
    prices: Mapping[str, float],
    start_date: str,
    end_date: str,
    holidays: Iterable[str] = (),
    max_stale_sessions: int = 5,
) -> MarketDataCoverage:
    """Measure coverage against trading sessions without inventing prices."""
    start = _as_date(start_date)
    end = _as_date(end_date)
    if end < start:
        raise PointInTimeError("end_date is before start_date.")

    holiday_set = {_as_date(h) for h in holidays}
    expected: list[str] = []
    cursor = start
    while cursor <= end:
        if is_trading_session(cursor, holidays=holiday_set):
            expected.append(cursor.isoformat())
        cursor += _dt.timedelta(days=1)

    available = sorted(
        d for d in (_as_date(str(k)[:10]) for k in prices.keys() if prices[k] is not None)
        if start <= d <= end
    )
    available_text = [d.isoformat() for d in available]
    available_set = set(available_text)
    missing = tuple(d for d in expected if d not in available_set)

    max_gap = 0
    gap = 0
    for d in expected:
        if d in available_set:
            gap = 0
        else:
            gap += 1
            max_gap = max(max_gap, gap)

    coverage = (len(available_text) / len(expected) * 100.0) if expected else 0.0
    return MarketDataCoverage(
        symbol=str(symbol).strip().upper(),
        requested_start=start.isoformat(),
        requested_end=end.isoformat(),
        expected_sessions=tuple(expected),
        available_sessions=tuple(available_text),
        missing_sessions=missing,
        coverage_pct=round(coverage, 4),
        stale_gap_sessions=max_gap,
        stale=max_gap > max_stale_sessions,
        unavailable=not available_text,
    )
