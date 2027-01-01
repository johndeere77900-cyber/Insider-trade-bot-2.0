"""Tests for point-in-time market rules and versioned feature snapshots."""

from __future__ import annotations

import pytest

from features.dataset import (
    FEATURE_DEFINITIONS,
    FEATURE_SET_VERSION,
    build_feature_snapshot,
    classify_transaction,
)
from research.point_in_time import (
    PointInTimeError,
    assess_market_data_coverage,
    build_point_in_time_prices,
    first_tradable_session,
    observation_available_at,
    parse_sec_acceptance_timestamp,
    resolve_symbol_at_date,
)


def test_acceptance_timestamp_normalizes_to_utc():
    pub = parse_sec_acceptance_timestamp("2025-03-10T09:31:00-04:00")
    assert pub.published_at_utc.hour == 13
    assert pub.published_at_utc.tzinfo is not None
    with pytest.raises(PointInTimeError):
        parse_sec_acceptance_timestamp("")
    with pytest.raises(PointInTimeError):
        parse_sec_acceptance_timestamp("not-a-date")


def test_first_tradable_session_before_open_same_day():
    # Monday 2025-03-10 12:00 UTC is before 13:30 UTC open.
    assert first_tradable_session("2025-03-10T12:00:00Z") == "2025-03-10"


def test_first_tradable_session_after_close_next_day():
    # Monday 22:00 UTC (after close) -> Tuesday.
    assert first_tradable_session("2025-03-10T22:00:00Z") == "2025-03-11"


def test_first_tradable_session_weekend_and_holiday():
    # Saturday -> Monday.
    assert first_tradable_session("2025-03-15T15:00:00Z") == "2025-03-17"
    # Monday holiday -> Tuesday.
    assert first_tradable_session(
        "2025-03-10T12:00:00Z", holidays=["2025-03-10"]
    ) == "2025-03-11"


def test_observation_availability_blocks_lookahead():
    assert observation_available_at("2025-03-10", "2025-03-10T22:00:00Z")
    assert not observation_available_at("2025-03-11", "2025-03-10T22:00:00Z")


def test_point_in_time_prices_drop_future_and_future_actions():
    raw = {
        "2025-01-02": 100.0,
        "2025-01-03": 100.0,
        "2025-06-02": 25.0,  # future observation after as_of
    }
    actions = [
        {"symbol": "ABC", "action_type": "split", "action_date": "2025-02-01", "ratio": "4:1"},
        {"symbol": "ABC", "action_type": "split", "action_date": "2025-07-01", "ratio": "1:2"},
    ]
    series = build_point_in_time_prices(
        raw, symbol="ABC", as_of_date="2025-03-01", corporate_actions=actions, mode="adjusted"
    )
    assert "2025-06-02" not in series
    # Known February 4:1 split applied to January prices.
    assert series["2025-01-02"] == pytest.approx(25.0)
    # Future July reverse split is not applied.
    assert series["2025-01-03"] == pytest.approx(25.0)

    raw_series = build_point_in_time_prices(
        raw, symbol="ABC", as_of_date="2025-03-01", corporate_actions=actions, mode="raw"
    )
    assert raw_series["2025-01-02"] == pytest.approx(100.0)


def test_symbol_resolution_at_date():
    history = [
        {"issuer_cik": "0000012345", "symbol": "OLD", "valid_from": "2010-01-01", "valid_to": "2024-12-31"},
        {"issuer_cik": "0000012345", "symbol": "NEW", "valid_from": "2025-01-01"},
    ]
    assert resolve_symbol_at_date(history, issuer_cik="12345", as_of_date="2020-05-01") == "OLD"
    assert resolve_symbol_at_date(history, issuer_cik="0000012345", as_of_date="2025-05-01") == "NEW"
    assert resolve_symbol_at_date(history, issuer_cik="99999", as_of_date="2025-05-01") is None


def test_market_data_coverage_reports_gaps_without_inventing():
    # Week of 2025-03-10 (Mon-Fri); data missing Wednesday.
    prices = {
        "2025-03-10": 10.0,
        "2025-03-11": 10.1,
        "2025-03-13": 10.2,
        "2025-03-14": 10.3,
    }
    coverage = assess_market_data_coverage(
        symbol="abc",
        prices=prices,
        start_date="2025-03-10",
        end_date="2025-03-14",
        max_stale_sessions=0,
    )
    assert coverage.expected_sessions == (
        "2025-03-10", "2025-03-11", "2025-03-12", "2025-03-13", "2025-03-14"
    )
    assert coverage.missing_sessions == ("2025-03-12",)
    assert coverage.coverage_pct == pytest.approx(80.0)
    assert coverage.stale is True
    assert coverage.unavailable is False


def test_classify_transaction_separates_discretionary_activity():
    assert classify_transaction({"transaction_code": "P", "acquired_disposed": "A"})["category"] == "discretionary_buy"
    assert classify_transaction({"transaction_code": "S", "acquired_disposed": "D"})["category"] == "discretionary_sell"
    for code in ("A", "M", "F", "G"):
        result = classify_transaction({"transaction_code": code, "acquired_disposed": "A"})
        assert result["category"] == "non_discretionary"
        assert result["is_discretionary_buy"] is False
    assert classify_transaction({"transaction_code": "?", "acquired_disposed": "A"})["category"] == "unknown"


def test_feature_definitions_are_complete():
    required = {"meaning", "source", "availability_rule", "missing_policy", "version"}
    for name, definition in FEATURE_DEFINITIONS.items():
        for field in required:
            assert getattr(definition, field), f"{name} missing {field}"
        assert definition.name == name


def test_feature_snapshot_is_point_in_time_and_deterministic():
    event = {
        "event_id": "evt-1",
        "symbol": "ABC",
        "filing_date": "2025-03-10",
        "acceptance_timestamp": "2025-03-10T22:00:00Z",
        "transaction_date": "2025-03-07",
        "transaction_code": "P",
        "acquired_disposed": "A",
        "shares": 1000,
        "price": 10.0,
        "ownership_type": "D",
        "insider_name": "ALICE",
    }
    history = [
        # Prior buy by a different insider, inside the window.
        {
            "symbol": "ABC", "filing_date": "2025-02-01", "transaction_code": "P",
            "acquired_disposed": "A", "shares": 500, "price": 9.0, "insider_name": "BOB",
        },
        # Future filing must not be visible.
        {
            "symbol": "ABC", "filing_date": "2025-03-11", "transaction_code": "P",
            "acquired_disposed": "A", "shares": 9999, "price": 9.0, "insider_name": "CAROL",
        },
        # Non-discretionary grant must not count as buy.
        {
            "symbol": "ABC", "filing_date": "2025-02-15", "transaction_code": "A",
            "acquired_disposed": "A", "shares": 100, "price": 0.0, "insider_name": "DAVE",
        },
    ]
    raw_prices = {
        "2025-01-02": 8.0,
        "2025-02-03": 9.0,
        "2025-03-07": 10.0,
        "2025-03-11": 50.0,  # future price must be excluded
    }
    snapshot = build_feature_snapshot(event=event, history=history, raw_prices=raw_prices)
    assert snapshot.feature_set_version == FEATURE_SET_VERSION
    assert snapshot.values["is_discretionary_buy"] == 1.0
    assert snapshot.values["insider_buy_count_90d"] == 1.0  # event itself is not in history
    assert snapshot.values["distinct_buy_insiders_90d"] == 1.0
    assert snapshot.values["clustered_buying"] == 0.0
    assert snapshot.values["market_context_missing"] == 0.0
    # Return based only on observations before the prediction date.
    assert snapshot.values["recent_return_20d"] == pytest.approx(10.0 / 8.0 - 1.0, rel=1e-6)

    second = build_feature_snapshot(event=event, history=list(reversed(history)), raw_prices=dict(reversed(list(raw_prices.items()))))
    assert second.snapshot_id == snapshot.snapshot_id


def test_feature_snapshot_marks_missing_market_context():
    event = {
        "symbol": "ABC", "filing_date": "2025-03-10", "transaction_code": "S",
        "acquired_disposed": "D", "shares": None, "price": None,
    }
    snapshot = build_feature_snapshot(event=event, history=[])
    assert snapshot.values["market_context_missing"] == 1.0
    assert "market_context_missing" in snapshot.missing
    assert "event_shares" in snapshot.missing
    assert snapshot.values["recent_return_20d"] == 0.0
