from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from copy import deepcopy

import pandas as pd
import pytest

from engines.trend_identifier.trend_identifier.runners.equity_trend_history_runner import CoherentHistoricalWindow, bars_content_hash
from engines.strategy_deterministic_engine.scripts.sync_trend_history_fo_universe_to_db import short_history_candidate, preparation_exclusion, build_strict_preparation_manifest
from engines.strategy_deterministic_engine.scripts.verify_strategy_backfill_inputs import validate_insufficient_history_exclusion, build_trend_date_patterns

TARGET = date(2026, 11, 25)


def result_for(days=("2026-11-20", "2026-11-23", "2026-11-25")):
    daily = pd.DataFrame([dict(timestamp=pd.Timestamp(day, tz="Asia/Kolkata"), open=100, high=102, low=99, close=100, volume=10) for day in days])
    hourly = daily.copy()
    hourly["timestamp"] += pd.Timedelta(hours=15, minutes=15)
    window = CoherentHistoricalWindow(
        symbol="NIFTYFPI", exchange="NFO", tradingsymbol="NIFTYFPI26DECFUT", instrument_token=123,
        target_session_date=TARGET, retrieved_at=datetime.fromisoformat("2026-11-26T08:00:00+05:30"),
        finality_status="FINALIZED", daily=daily, hourly=hourly,
        daily_content_hash=bars_content_hash(daily), hourly_content_hash=bars_content_hash(hourly),
        finality_source="NSE_FO_FUT_FINAL", finality_source_key="official-final.zip", finality_source_hash="a" * 64,
        finality_close=Decimal("100"),
    )
    history = pd.DataFrame(dict(date=list(days), aggregate_score=[None]*len(days), internal_state=["UNCLASSIFIABLE"]*len(days)))
    return SimpleNamespace(symbol=window.symbol, exchange=window.exchange, tradingsymbol=window.tradingsymbol,
                           instrument_token=window.instrument_token, source_window=window, history=history)


def test_scoped_short_history_retains_evidence_and_reconciles_universe():
    result = result_for()
    candidate = short_history_candidate(result, 5, TARGET)
    exclusion = preparation_exclusion(candidate)
    validate_insufficient_history_exclusion(exclusion, TARGET)
    assert exclusion["evidence"]["available_history_sessions"] == list(result.history["date"])
    assert exclusion["evidence"]["hourly_content_hash"] == result.source_window.hourly_content_hash
    manifest = build_strict_preparation_manifest(["ABC", "NIFTYFPI"], {"ABC"}, [candidate], end_date=TARGET)
    assert (manifest["requested_symbols_count"], manifest["prepared_symbols_count"]) == (2, 1)
    with pytest.raises(RuntimeError, match="prepared peer"):
        build_strict_preparation_manifest(["NIFTYFPI"], set(), [candidate], end_date=TARGET)


def test_complete_history_automatically_returns_to_normal_processing():
    result = result_for(("2026-11-17", "2026-11-18", "2026-11-20", "2026-11-23", "2026-11-25"))
    assert short_history_candidate(result, 5, TARGET) is None


def test_other_incomplete_symbols_remain_fatal():
    result = result_for()
    result.symbol = "OTHER"
    assert short_history_candidate(result, 5, TARGET) is None
    with pytest.raises(RuntimeError, match="incomplete"):
        build_trend_date_patterns([(result.symbol, date.fromisoformat(day)) for day in result.history["date"]], TARGET, 5)


@pytest.mark.parametrize("change", ["classifiable", "hash", "source_dates", "identity", "pending"])
def test_ambiguous_source_is_not_silently_excluded(change):
    result = result_for()
    if change == "classifiable":
        result.history["aggregate_score"] = 1
        result.history["internal_state"] = "CLASSIFIABLE"
    elif change == "hash": result.source_window = replace(result.source_window, hourly_content_hash="b"*64)
    elif change == "source_dates": result.history.loc[0,"date"] = "2026-11-19"
    elif change == "identity": result.instrument_token = 456
    else: result.source_window = replace(result.source_window, finality_status="PENDING_FINALITY")
    with pytest.raises(RuntimeError): short_history_candidate(result, 5, TARGET)


@pytest.mark.parametrize("change", ["symbol", "contract", "dates", "count", "hash", "current_date", "official", "classifiable"])
def test_persisted_exclusion_is_independently_validated(change):
    exclusion = deepcopy(preparation_exclusion(short_history_candidate(result_for(), 5, TARGET)))
    evidence = exclusion["evidence"]
    if change == "symbol": exclusion["symbol"] = "NIFTY"
    elif change == "contract": exclusion["selected_instrument"]["tradingsymbol"] = "NIFTY26DECFUT"
    elif change == "dates": evidence["available_history_sessions"][-1] = "2026-11-23"
    elif change == "count": evidence["required_history_sessions"] = 3
    elif change == "hash": evidence["hourly_content_hash"] = "invalid"
    elif change == "current_date": evidence["observed_at"] = "2026-11-25T18:00:00+05:30"
    elif change == "official": evidence["official_instrument_kind"] = "STF"
    else: evidence["all_history_unclassifiable"] = False
    with pytest.raises(RuntimeError): validate_insufficient_history_exclusion(exclusion, TARGET)


def test_strict_sync_retains_short_source_but_never_emits_its_trend_rows():
    from unittest.mock import patch, MagicMock
    import sys
    from engines.strategy_deterministic_engine.scripts import sync_trend_history_fo_universe_to_db as sync
    full = result_for(("2026-11-17", "2026-11-18", "2026-11-20", "2026-11-23", "2026-11-25"))
    full.symbol = full.tradingsymbol = "ABC"
    full.exchange = "NSE"
    full.source_window = replace(full.source_window, symbol="ABC", exchange="NSE", tradingsymbol="ABC")
    with patch.object(sync, "get_kite_credentials", return_value=("fixture", "fixture")), patch.object(sync, "KiteConnect"), patch.object(sync, "TrendIdentifierKiteAdapter") as adapter, patch.object(sync, "EquityTrendHistoryRunner") as runner, patch.object(sync, "NseFinalCloseProvider") as provider, patch.object(sync, "get_engine", return_value=object()), patch.object(sync, "persist_strict_trend_preparation") as persist, patch.object(sys, "argv", ["sync", "XJ1877", "--end-date", str(TARGET), "--strict"]):
        adapter.return_value.get_fo_universe_symbols.return_value = ["ABC", "NIFTYFPI"]
        catalog = provider.return_value.fetch.return_value
        catalog.filter_current_universe.side_effect = lambda symbols, cash: symbols
        catalog.nearest_index_future.return_value = None
        runner.return_value.build_history_for_symbol.side_effect = [full, result_for()]
        sync.main()
    args = persist.call_args
    assert args.kwargs["requested_symbols_count"] == 2
    assert args.kwargs["prepared_symbols_count"] == 1
    assert args.kwargs["exclusions"][0]["reason"] == "INSUFFICIENT_TREND_HISTORY"
    assert {row["symbol"] for row in args.args[1]} == {"ABC"}
    acquisition = args.kwargs["acquisition"]
    assert len([s for s in acquisition["snapshots"] if s["symbol"] == "NIFTYFPI"]) == 2
    assert {row["symbol"] for row in acquisition["trend_outputs"]} == {"ABC"}
