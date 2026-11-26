from __future__ import annotations

import argparse
import hashlib
import json
import math
from datetime import date, datetime
from zoneinfo import ZoneInfo
from types import SimpleNamespace
from typing import Any
import uuid

import pandas as pd
from kiteconnect import KiteConnect
from kiteconnect.exceptions import TokenException

from services.kite_credentials_service import get_kite_credentials
from services.nse_final_close import NseFinalCloseProvider, NseFinalCloseUnavailable
from engines.strategy_deterministic_engine.adapters.trend_identifier_adapter import (
    TrendIdentifierKiteAdapter,
)
from engines.trend_identifier.trend_identifier.runners.equity_trend_history_runner import (
    EquityTrendHistoryRunner,
    InsufficientTrendHistoryCandidate,
    InsufficientTrendHistoryEvidence,
    bars_content_hash,
    NoTradingActivityCandidate,
    TargetDateHistoryUnavailableCandidate,
    TargetIntradayHistoryUnavailableCandidate,
    ExpiredContractHistoryUnavailableCandidate,
    ExpiredContractHistoryUnavailableEvidence,
    GOVERNED_EXPIRED_INDEX_SYMBOLS,
    TargetSessionNotFinalized,
    canonical_bars,
)
from engines.strategy_deterministic_engine.db.postgres import get_engine
from engines.strategy_deterministic_engine.db.historical_windows import load_finalized_source_window
from engines.strategy_deterministic_engine.db.upserts import (
    historical_snapshot_manifest_hash,
    persist_strict_trend_preparation,
    persist_pending_historical_acquisition,
    upsert_trend_history_rows,
)


def clean_value(value):
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if pd.isna(value):
        return None
    return value


def to_date(value) -> date:
    return pd.Timestamp(value).date()


def json_value(value: Any) -> Any:
    value = clean_value(value)
    if value is None:
        return None
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    return value


def no_trading_exclusion(candidate: NoTradingActivityCandidate) -> dict:
    evidence = candidate.evidence
    return {
        "symbol": evidence.symbol,
        "reason": candidate.reason,
        "stage": "TREND_PREPARATION",
        "target_date": evidence.target_date.isoformat(),
        "selected_instrument": {
            "exchange": evidence.exchange,
            "tradingsymbol": evidence.tradingsymbol,
            "instrument_token": evidence.instrument_token,
        },
        "evidence": {
            "daily_timestamp": evidence.daily_timestamp,
            "daily_open": json_value(evidence.daily_open),
            "daily_high": json_value(evidence.daily_high),
            "daily_low": json_value(evidence.daily_low),
            "daily_close": json_value(evidence.daily_close),
            "daily_volume": json_value(evidence.daily_volume),
            "daily_oi": json_value(evidence.daily_oi),
            "required_interval": evidence.required_interval,
            "target_intraday_candle_count": evidence.intraday_candle_count,
            "market_session_confirmation": "PREPARED_PEER_TARGET_SESSION",
        },
    }


def target_date_unavailable_exclusion(
    candidate: TargetDateHistoryUnavailableCandidate,
) -> dict:
    evidence = candidate.evidence
    result = {
        "symbol": evidence.symbol,
        "reason": candidate.reason,
        "stage": "TREND_PREPARATION",
        "target_date": evidence.target_date.isoformat(),
        "selected_instrument": {
            "exchange": evidence.exchange,
            "tradingsymbol": evidence.tradingsymbol,
            "instrument_token": evidence.instrument_token,
        },
        "evidence": {
            "required_interval": evidence.required_interval,
            "target_daily_candle_count": evidence.target_daily_candle_count,
            "target_intraday_candle_count": evidence.target_intraday_candle_count,
            "latest_daily_timestamp": evidence.latest_daily_timestamp,
            "latest_intraday_timestamp": evidence.latest_intraday_timestamp,
            "market_session_confirmation": "PREPARED_PEER_TARGET_SESSION",
        },
    }

    if isinstance(candidate, TargetIntradayHistoryUnavailableCandidate):
        result["evidence"].update({
            "daily_close": json_value(evidence.daily_close),
            "daily_volume": json_value(evidence.daily_volume),
            "daily_content_hash": evidence.daily_content_hash,
            "hourly_content_hash": evidence.hourly_content_hash,
            "daily_series": evidence.daily_series,
        })
    return result


def expired_contract_exclusion(candidate) -> dict:
    evidence = candidate.evidence
    return {
        "symbol": evidence.symbol, "reason": candidate.reason, "stage": "TREND_PREPARATION",
        "target_date": evidence.target_date.isoformat(),
        "selected_instrument": {"exchange": evidence.exchange, "tradingsymbol": evidence.tradingsymbol},
        "evidence": {
            "expiry_date": evidence.expiry_date.isoformat(), "observed_at": evidence.observed_at.isoformat(),
            "official_source_name": evidence.official_source_name, "official_source_hash": evidence.official_source_hash,
            "official_instrument_kind": "IDF", "complete_retained_window_available": False,
            "broker_expired_history_contract": "CONTINUOUS_DAILY_ONLY",
            "market_session_confirmation": "PREPARED_PEER_TARGET_SESSION",
        },
    }


def insufficient_history_exclusion(candidate) -> dict:
    evidence = candidate.evidence
    window = evidence.source_window
    return {
        "symbol": evidence.symbol, "reason": candidate.reason,
        "stage": "TREND_PREPARATION", "target_date": evidence.target_date.isoformat(),
        "selected_instrument": {"exchange": window.exchange, "tradingsymbol": window.tradingsymbol,
                                "instrument_token": window.instrument_token},
        "evidence": {
            "required_history_sessions": evidence.required_sessions,
            "available_history_sessions": [day.isoformat() for day in evidence.available_sessions],
            "available_history_session_count": len(evidence.available_sessions),
            "all_history_unclassifiable": True, "all_aggregate_scores_null": True,
            "daily_bar_count": len(window.daily), "hourly_bar_count": len(window.hourly),
            "daily_content_hash": window.daily_content_hash, "hourly_content_hash": window.hourly_content_hash,
            "official_source_name": window.finality_source_key, "official_source_hash": window.finality_source_hash,
            "official_instrument_kind": window.finality_source, "official_close": str(window.finality_close),
            "finality_status": window.finality_status, "observed_at": window.retrieved_at.isoformat(),
            "market_session_confirmation": "PREPARED_PEER_TARGET_SESSION",
        },
    }


def short_history_candidate(result, history_days: int, end_date: date):
    """Do not turn arbitrary incomplete or classifiable histories into exclusions."""
    if result.symbol != "NIFTYFPI" or history_days != 5 or len(result.history) >= history_days:
        return None
    window = result.source_window
    if (result.history.empty or not result.history["aggregate_score"].isna().all()
            or not result.history["internal_state"].eq("UNCLASSIFIABLE").all()
            or window.symbol != result.symbol or window.target_session_date != end_date
            or window.exchange != result.exchange or window.tradingsymbol != result.tradingsymbol
            or window.instrument_token != result.instrument_token
            or bars_content_hash(window.daily) != window.daily_content_hash
            or bars_content_hash(window.hourly) != window.hourly_content_hash):
        raise RuntimeError("Short NIFTYFPI history is not a verified unclassifiable window.")
    dates = tuple(date.fromisoformat(str(value)) for value in result.history["date"])
    hourly_dates = tuple(sorted(set(pd.to_datetime(window.hourly["timestamp"], utc=True)
                                    .dt.tz_convert("Asia/Kolkata").dt.date)))
    if dates != hourly_dates:
        raise RuntimeError("Short history dates differ from the complete hourly source.")
    candidate = InsufficientTrendHistoryCandidate(InsufficientTrendHistoryEvidence(
        result.symbol, end_date, window, history_days, dates))
    from engines.strategy_deterministic_engine.scripts.verify_strategy_backfill_inputs import validate_insufficient_history_exclusion
    validate_insufficient_history_exclusion(insufficient_history_exclusion(candidate), end_date)
    return candidate


def preparation_exclusion(candidate) -> dict:
    if isinstance(candidate, InsufficientTrendHistoryCandidate):
        return insufficient_history_exclusion(candidate)
    if isinstance(candidate, ExpiredContractHistoryUnavailableCandidate):
        return expired_contract_exclusion(candidate)
    if isinstance(candidate, NoTradingActivityCandidate):
        return no_trading_exclusion(candidate)
    if isinstance(candidate, TargetDateHistoryUnavailableCandidate):
        return target_date_unavailable_exclusion(candidate)
    raise RuntimeError("Unsupported governed Trend preparation exclusion.")


def exception_detail(exc: Exception) -> tuple[str, str]:
    exception_type = type(exc).__name__
    message = " ".join(str(exc).split()) or "No exception message supplied."
    return exception_type, message[:500]


def build_strict_preparation_manifest(
    requested_symbols: list[str],
    prepared_symbols: set[str],
    candidates: list[
        NoTradingActivityCandidate | TargetDateHistoryUnavailableCandidate | ExpiredContractHistoryUnavailableCandidate
    ],
    *,
    end_date: date,
) -> dict:
    requested = [symbol.strip().upper() for symbol in requested_symbols]
    if len(requested) != len(set(requested)):
        raise RuntimeError("Requested Strategy universe contains duplicate symbols.")
    candidate_symbols = {candidate.evidence.symbol for candidate in candidates}
    if prepared_symbols & candidate_symbols:
        raise RuntimeError("A no-trading symbol was also prepared as a target session.")
    if set(requested) != prepared_symbols | candidate_symbols:
        raise RuntimeError("Strict Trend preparation did not explain every requested symbol.")
    if candidates and not prepared_symbols:
        raise RuntimeError(
            "No prepared peer established that the target exchange session existed."
        )
    for candidate in candidates:
        evidence = candidate.evidence
        if evidence.target_date != end_date:
            raise RuntimeError("No-trading evidence did not satisfy the strict contract.")
        if isinstance(candidate, NoTradingActivityCandidate) and (
            evidence.daily_volume != 0 or evidence.intraday_candle_count != 0
        ):
            raise RuntimeError("No-trading evidence did not satisfy the strict contract.")
        if isinstance(candidate, TargetDateHistoryUnavailableCandidate) and not isinstance(candidate, TargetIntradayHistoryUnavailableCandidate) and (
            evidence.target_daily_candle_count != 0
            or evidence.target_intraday_candle_count != 0
        ):
            raise RuntimeError(
                "Target-date-unavailable evidence did not satisfy the strict contract."
            )
    for candidate in candidates:
        if isinstance(candidate, InsufficientTrendHistoryCandidate):
            from engines.strategy_deterministic_engine.scripts.verify_strategy_backfill_inputs import validate_insufficient_history_exclusion
            validate_insufficient_history_exclusion(preparation_exclusion(candidate), end_date)
        if isinstance(candidate, ExpiredContractHistoryUnavailableCandidate):
            from engines.strategy_deterministic_engine.scripts.verify_strategy_backfill_inputs import validate_expired_contract_exclusion
            validate_expired_contract_exclusion(preparation_exclusion(candidate), end_date)
        if isinstance(candidate, TargetIntradayHistoryUnavailableCandidate):
            from engines.strategy_deterministic_engine.scripts.verify_strategy_backfill_inputs import validate_target_intraday_unavailable_exclusion
            validate_target_intraday_unavailable_exclusion(preparation_exclusion(candidate), end_date)
    exclusions = [
        preparation_exclusion(candidate)
        for candidate in sorted(candidates, key=lambda item: item.evidence.symbol)
    ]
    return {
        "run_date": end_date,
        "requested_symbols_count": len(requested),
        "prepared_symbols_count": len(prepared_symbols),
        "exclusions": exclusions,
    }


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync Trend Identifier history for all F&O symbols into ATMS PostgreSQL."
    )
    parser.add_argument("user_id", help="Zerodha user id used to fetch Kite credentials")
    parser.add_argument("--history-days", type=int, default=5)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--symbols", help="Optional comma-separated symbols for testing")
    parser.add_argument(
        "--end-date",
        help="Require history to end on this completed market session (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Return non-zero if any requested symbol cannot be reconstructed.",
    )
    parser.add_argument(
        "--restart-unverified-completed-run",
        action="store_true",
        help=(
            "Allow governed recovery to replace a completed run only when its "
            "exact-input provenance is entirely absent."
        ),
    )
    parser.add_argument(
        "--supersede-acquisition", type=lambda value: str(uuid.UUID(value)),
        help="Explicitly revise only this exact captured historical acquisition; retain prior immutable evidence.",
    )
    parser.add_argument("--dry-run", action="store_true")
    return parser


def build_symbol_rows(args, result) -> list[dict]:
    history_df = result.history.copy()
    symbol_rows: list[dict] = []

    for _, row in history_df.iterrows():
        symbol_rows.append(
            {
                "user_id": args.user_id,
                "symbol": result.symbol,
                "trade_date": to_date(row["date"]),
                "close": clean_value(row.get("close")),
                "label": clean_value(row.get("label")),
                "confidence": clean_value(row.get("confidence")),
                "aggregate_score": clean_value(row.get("aggregate_score")),
                "internal_state": clean_value(row.get("internal_state")),
                "exchange": result.exchange,
                "tradingsymbol": result.tradingsymbol,
                "instrument_token": result.instrument_token,
            }
        )

    return symbol_rows


def chunk_key_for_timestamp(interval: str, timestamp: object) -> str:
    observed_at = pd.Timestamp(timestamp)
    if observed_at.tzinfo is None:
        raise RuntimeError("Historical chunk timestamps must be timezone-aware.")
    local = observed_at.tz_convert("Asia/Kolkata")
    if interval == "day":
        return f"{local.year:04d}-{local.month:02d}"
    if interval == "60minute":
        iso_year, iso_week, _ = local.date().isocalendar()
        return f"{iso_year:04d}-W{iso_week:02d}"
    raise RuntimeError(f"Unsupported historical chunk interval: {interval}.")


def canonical_bar_content_hash(bars: list[dict]) -> str:
    return hashlib.sha256(
        json.dumps(
            bars,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


def chunk_identity_hash(
    *, result, interval: str, chunk_key: str, content_hash: str
) -> str:
    payload = {
        "source": "ZERODHA_HISTORICAL_DATA",
        "symbol": result.symbol,
        "exchange": result.exchange,
        "tradingsymbol": result.tradingsymbol,
        "instrument_token": int(result.instrument_token),
        "interval": interval,
        "chunk_key": chunk_key,
        "content_hash": content_hash,
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def partition_canonical_bars(interval: str, bars: list[dict]) -> list[dict]:
    if not bars:
        raise RuntimeError(f"Historical {interval} acquisition is empty.")
    chunks: list[dict] = []
    seen_keys: set[str] = set()
    previous_timestamp = None
    for bar in bars:
        observed_at = pd.Timestamp(bar["timestamp"])
        if previous_timestamp is not None and observed_at <= previous_timestamp:
            raise RuntimeError(
                "Historical source timestamps must be unique and strictly increasing."
            )
        previous_timestamp = observed_at
        chunk_key = chunk_key_for_timestamp(interval, observed_at)
        if not chunks or chunks[-1]["chunk_key"] != chunk_key:
            if chunk_key in seen_keys:
                raise RuntimeError("Historical chunk boundaries are not monotonic.")
            chunks.append({"chunk_key": chunk_key, "bars": []})
            seen_keys.add(chunk_key)
        chunks[-1]["bars"].append(bar)
    return chunks


def reconstruct_snapshot_bars(
    chunk_references: list[dict], *, expected_bars: list[dict] | None = None
) -> list[dict]:
    if not chunk_references:
        raise RuntimeError("Historical snapshot has no chunk references.")
    reconstructed: list[dict] = []
    previous_timestamp = None
    seen_keys: set[str] = set()
    for expected_ordinal, reference in enumerate(chunk_references):
        if reference["ordinal"] != expected_ordinal:
            raise RuntimeError("Historical snapshot chunk ordinals are incomplete.")
        chunk_key = reference["chunk_key"]
        if chunk_key in seen_keys:
            raise RuntimeError("Historical snapshot chunk keys overlap.")
        seen_keys.add(chunk_key)
        chunk_bars = reference.get("bars") or []
        if not chunk_bars:
            raise RuntimeError("Historical snapshot contains an empty chunk.")
        for bar in chunk_bars:
            observed_at = pd.Timestamp(bar["timestamp"])
            if chunk_key_for_timestamp(reference["interval"], observed_at) != chunk_key:
                raise RuntimeError("Historical bar falls outside its chunk boundary.")
            if previous_timestamp is not None and observed_at <= previous_timestamp:
                raise RuntimeError("Historical snapshot chunks overlap or are out of order.")
            reconstructed.append(bar)
            previous_timestamp = observed_at
    if expected_bars is not None and reconstructed != expected_bars:
        raise RuntimeError("Historical snapshot chunks do not reconstruct the source window.")
    return reconstructed


def build_window_evidence(acquisition_id: str, args, result) -> dict:
    """Serialize one coherent source window without publishing analytics."""
    window = result.source_window
    chunks = []
    snapshots = []
    snapshot_chunks = []
    bars = []
    daily_snapshot_id = None
    for interval, frame in (
        ("day", window.daily),
        ("60minute", window.hourly),
    ):
        snapshot_id = str(uuid.uuid4())
        if interval == "day":
            daily_snapshot_id = snapshot_id
        canonical = canonical_bars(frame)
        if not canonical:
            raise RuntimeError(f"{result.symbol} {interval} acquisition is empty.")
        references = []
        for ordinal, partition in enumerate(
            partition_canonical_bars(interval, canonical)
        ):
            chunk_bars = partition["bars"]
            chunk_key = partition["chunk_key"]
            content_hash = canonical_bar_content_hash(chunk_bars)
            chunk_id = chunk_identity_hash(
                result=result,
                interval=interval,
                chunk_key=chunk_key,
                content_hash=content_hash,
            )
            covered_from = pd.Timestamp(chunk_bars[0]["timestamp"]).to_pydatetime()
            covered_to = pd.Timestamp(chunk_bars[-1]["timestamp"]).to_pydatetime()
            chunks.append(
                {
                    "id": chunk_id,
                    "source": "ZERODHA_HISTORICAL_DATA",
                    "symbol": result.symbol,
                    "exchange": result.exchange,
                    "tradingsymbol": result.tradingsymbol,
                    "instrument_token": result.instrument_token,
                    "interval": interval,
                    "chunk_key": chunk_key,
                    "covered_from": covered_from,
                    "covered_to": covered_to,
                    "bar_count": len(chunk_bars),
                    "content_hash": content_hash,
                }
            )
            reference = {
                "snapshot_id": snapshot_id,
                "chunk_id": chunk_id,
                "ordinal": ordinal,
                "chunk_key": chunk_key,
                "interval": interval,
                "bars": chunk_bars,
            }
            references.append(reference)
            snapshot_chunks.append(
                {
                    "snapshot_id": snapshot_id,
                    "chunk_id": chunk_id,
                    "ordinal": ordinal,
                    "chunk_key": chunk_key,
                }
            )
            for item in chunk_bars:
                observed_at = pd.Timestamp(item["timestamp"])
                bars.append(
                    {
                        "chunk_id": chunk_id,
                        "observed_at": observed_at.to_pydatetime(),
                        "session_date": observed_at.tz_convert("Asia/Kolkata").date(),
                        "open": item["open"],
                        "high": item["high"],
                        "low": item["low"],
                        "close": item["close"],
                        "volume": item["volume"],
                        "oi": item["oi"],
                    }
                )
        reconstruct_snapshot_bars(references, expected_bars=canonical)
        manifest_hash = historical_snapshot_manifest_hash(references)
        snapshots.append(
            {
                "id": snapshot_id,
                "acquisition_id": acquisition_id,
                "source_account": args.user_id,
                "symbol": result.symbol,
                "exchange": result.exchange,
                "tradingsymbol": result.tradingsymbol,
                "instrument_token": result.instrument_token,
                "interval": interval,
                "target_session_date": window.target_session_date,
                "covered_from": pd.Timestamp(frame["timestamp"].min()).to_pydatetime(),
                "covered_to": pd.Timestamp(frame["timestamp"].max()).to_pydatetime(),
                "retrieved_at": window.retrieved_at,
                "bar_count": len(canonical),
                "content_hash": manifest_hash,
                "validation_status": window.finality_status,
                "finality_source": (
                    window.finality_source if interval == "day" else None
                ),
                "finality_source_key": (
                    window.finality_source_key if interval == "day" else None
                ),
                "finality_source_hash": (
                    window.finality_source_hash if interval == "day" else None
                ),
                "finality_close": (
                    window.finality_close if interval == "day" else None
                ),
                "finality_retrieved_at": (
                    window.finality_retrieved_at if interval == "day" else None
                ),
            }
        )
    if daily_snapshot_id is None:
        raise RuntimeError("A daily historical snapshot is required.")
    return {
        "chunks": chunks,
        "snapshots": snapshots,
        "snapshot_chunks": snapshot_chunks,
        "bars": bars,
        "daily_snapshot_id": daily_snapshot_id,
    }


def build_acquisition_evidence(acquisition_id: str, args, result) -> dict:
    """Serialize the coherent source window and its derived Trend rows."""
    evidence = build_window_evidence(acquisition_id, args, result)
    trend_outputs = []
    for row in build_symbol_rows(args, result):
        trend_outputs.append(
            {
                **row,
                "acquisition_id": acquisition_id,
                "daily_snapshot_id": evidence["daily_snapshot_id"],
            }
        )
    return {
        "chunks": evidence["chunks"],
        "snapshots": evidence["snapshots"],
        "snapshot_chunks": evidence["snapshot_chunks"],
        "bars": evidence["bars"],
        "trend_outputs": trend_outputs,
    }


def acquisition_content_hash(snapshots: list[dict]) -> str:
    members = [
        {
            "symbol": item["symbol"],
            "interval": item["interval"],
            "content_hash": item["content_hash"],
        }
        for item in sorted(
            snapshots, key=lambda item: (item["symbol"], item["interval"])
        )
    ]
    return hashlib.sha256(
        json.dumps(members, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def main() -> None:
    args = build_argument_parser().parse_args()
    end_date = date.fromisoformat(args.end_date) if args.end_date else None

    api_key, access_token = get_kite_credentials(args.user_id)
    kite = KiteConnect(api_key=api_key)
    kite.set_access_token(access_token)

    adapter = TrendIdentifierKiteAdapter(kite=kite)
    symbols = (
        [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
        if args.symbols
        else adapter.get_fo_universe_symbols()
    )

    history_runner = EquityTrendHistoryRunner(kite=kite, exchange="NSE")
    final_close_resolver = None
    catalog = None
    if end_date is not None:
        try:
            catalog = NseFinalCloseProvider().fetch(end_date)
            final_close_resolver = catalog.resolve
            if not args.symbols:
                symbols = catalog.filter_current_universe(symbols, adapter._get_nse_equity_symbols())
        except NseFinalCloseUnavailable as exc:
            unavailable_message = str(exc)

            def unavailable_final_close(_instrument, _target_date):
                raise NseFinalCloseUnavailable(unavailable_message)

            final_close_resolver = unavailable_final_close

    engine = None if args.dry_run else get_engine()
    cache_engine = engine
    total_rows = 0
    failures: list[dict] = []
    exclusion_candidates: list[
        NoTradingActivityCandidate | TargetDateHistoryUnavailableCandidate | ExpiredContractHistoryUnavailableCandidate
    ] = []
    strict_rows: list[dict] = []
    prepared_symbols: set[str] = set()
    acquisition_id = str(uuid.uuid4())
    acquisition_chunks: list[dict] = []
    acquisition_snapshots: list[dict] = []
    acquisition_snapshot_chunks: list[dict] = []
    acquisition_bars: list[dict] = []
    immutable_trend_outputs: list[dict] = []

    for index, symbol in enumerate(symbols, start=1):
        try:
            archived_window = None
            historical_contract = catalog.nearest_index_future(symbol) if catalog is not None else None
            if historical_contract is not None:
                expiry, contract = historical_contract
                observed = datetime.now(ZoneInfo("Asia/Kolkata"))
                if expiry < observed.date():
                    if symbol not in GOVERNED_EXPIRED_INDEX_SYMBOLS:
                        raise RuntimeError("Expired index recovery is outside the governed scope.")
                    cache_engine = cache_engine or get_engine()
                    archived_window = load_finalized_source_window(cache_engine, args.user_id, symbol, end_date, contract)
                    if archived_window is None:
                        raise ExpiredContractHistoryUnavailableCandidate(ExpiredContractHistoryUnavailableEvidence(
                            symbol=symbol, target_date=end_date, exchange="NFO", tradingsymbol=contract,
                            expiry_date=expiry, observed_at=observed,
                            official_source_name=catalog.source_name, official_source_hash=catalog.source_sha256,
                        ))
                    print(f"REUSED_FINALIZED_WINDOW symbol={symbol} run_date={end_date} contract={contract}", flush=True)
            result = history_runner.build_history_for_symbol(
                symbol=symbol,
                history_days=args.history_days,
                end_date=end_date,
                final_close_resolver=final_close_resolver,
                source_window=archived_window,
            )

            candidate = short_history_candidate(result, args.history_days, end_date) if args.strict and end_date is not None else None
            if candidate is not None:
                exclusion_candidates.append(candidate)
                if not args.dry_run:
                    evidence = build_window_evidence(acquisition_id, args, result)
                    acquisition_chunks.extend(evidence["chunks"])
                    acquisition_snapshots.extend(evidence["snapshots"])
                    acquisition_snapshot_chunks.extend(evidence["snapshot_chunks"])
                    acquisition_bars.extend(evidence["bars"])
                print(f"[{index}/{len(symbols)}] EXCLUDED {symbol}: {candidate.reason}", flush=True)
                continue
            symbol_rows = build_symbol_rows(args, result)
            prepared_symbols.add(symbol)

            if args.strict and not args.dry_run:
                evidence = build_acquisition_evidence(acquisition_id, args, result)
                acquisition_chunks.extend(evidence["chunks"])
                acquisition_snapshots.extend(evidence["snapshots"])
                acquisition_snapshot_chunks.extend(evidence["snapshot_chunks"])
                acquisition_bars.extend(evidence["bars"])
                immutable_trend_outputs.extend(evidence["trend_outputs"])

            if args.dry_run or args.strict:
                total_rows += len(symbol_rows)
                if args.strict and not args.dry_run:
                    strict_rows.extend(symbol_rows)
                    print(
                        f"[{index}/{len(symbols)}] PREPARED {symbol} rows={len(symbol_rows)}",
                        flush=True,
                    )
                else:
                    print(
                        f"[{index}/{len(symbols)}] DRY OK {symbol} rows={len(symbol_rows)}",
                        flush=True,
                    )
            else:
                written = upsert_trend_history_rows(
                    engine,
                    symbol_rows,
                    batch_size=args.batch_size,
                )
                total_rows += written
                print(f"[{index}/{len(symbols)}] OK {symbol} committed_rows={written}", flush=True)

        except TargetSessionNotFinalized as exc:
            exception_type, message = exception_detail(exc)
            failures.append(
                {
                    "symbol": symbol,
                    "type": exception_type,
                    "message": message,
                }
            )
            if args.strict and not args.dry_run and exc.source_window is not None:
                pending_result = SimpleNamespace(
                    symbol=exc.source_window.symbol,
                    exchange=exc.source_window.exchange,
                    tradingsymbol=exc.source_window.tradingsymbol,
                    instrument_token=exc.source_window.instrument_token,
                    source_window=exc.source_window,
                )
                evidence = build_window_evidence(
                    acquisition_id, args, pending_result
                )
                acquisition_chunks.extend(evidence["chunks"])
                acquisition_snapshots.extend(evidence["snapshots"])
                acquisition_snapshot_chunks.extend(evidence["snapshot_chunks"])
                acquisition_bars.extend(evidence["bars"])
            print(
                f"[{index}/{len(symbols)}] PENDING {symbol}: "
                f"{exception_type}: {message}",
                flush=True,
            )
        except ExpiredContractHistoryUnavailableCandidate as exc:
            if args.strict and end_date is not None:
                exclusion_candidates.append(exc)
                print(f"[{index}/{len(symbols)}] EXCLUDED {symbol}: {exc.reason}", flush=True)
            else:
                failures.append({"symbol": symbol, "type": type(exc).__name__, "message": str(exc)})
        except NoTradingActivityCandidate as exc:
            if args.strict and end_date is not None:
                exclusion_candidates.append(exc)
                print(
                    f"[{index}/{len(symbols)}] EXCLUDED {symbol}: {exc.reason}",
                    flush=True,
                )
            else:
                exception_type, message = exception_detail(exc)
                failures.append(
                    {"symbol": symbol, "type": exception_type, "message": message}
                )
                print(
                    f"[{index}/{len(symbols)}] FAIL {symbol}: "
                    f"{exception_type}: {message}",
                    flush=True,
                )
        except TargetDateHistoryUnavailableCandidate as exc:
            if args.strict and end_date is not None:
                exclusion_candidates.append(exc)
                print(
                    f"[{index}/{len(symbols)}] EXCLUDED {symbol}: {exc.reason}",
                    flush=True,
                )
            else:
                exception_type, message = exception_detail(exc)
                failures.append(
                    {"symbol": symbol, "type": exception_type, "message": message}
                )
                print(
                    f"[{index}/{len(symbols)}] FAIL {symbol}: "
                    f"{exception_type}: {message}",
                    flush=True,
                )
        except TokenException:
            failures.append(
                {
                    "symbol": symbol,
                    "type": "TokenException",
                    "message": "Kite authentication failed.",
                }
            )
            print(
                f"[{index}/{len(symbols)}] FAIL {symbol}: TokenException",
                flush=True,
            )
            print("AUTHENTICATION_FAILURE aborting_universe_sync=YES", flush=True)
            raise SystemExit(1) from None
        except Exception as exc:
            exception_type, message = exception_detail(exc)
            failures.append(
                {"symbol": symbol, "type": exception_type, "message": message}
            )
            print(
                f"[{index}/{len(symbols)}] FAIL {symbol}: "
                f"{exception_type}: {message}",
                flush=True,
            )

    if failures:
        for failure in failures[:20]:
            print(
                f"FAILURE {failure['symbol']}: {failure['type']}: "
                f"{failure['message']}"
            )
        if args.strict:
            retryable_finality = all(
                failure["type"] == "TargetSessionNotFinalized"
                for failure in failures
            )
            if (
                retryable_finality
                and not args.dry_run
                and acquisition_snapshots
            ):
                persist_pending_historical_acquisition(
                    engine,
                    acquisition={
                        "id": acquisition_id,
                        "source_account": args.user_id,
                        "target_session_date": end_date,
                        "retrieved_at": max(
                            item["retrieved_at"] for item in acquisition_snapshots
                        ),
                        "status": "PENDING",
                        "finality_status": "PENDING_FINALITY",
                        "content_hash": acquisition_content_hash(
                            acquisition_snapshots
                        ),
                        "chunks": acquisition_chunks,
                        "snapshots": acquisition_snapshots,
                        "snapshot_chunks": acquisition_snapshot_chunks,
                        "bars": acquisition_bars,
                    },
                    batch_size=args.batch_size,
                )
                print(
                    "FINALITY_PENDING acquisition_id=" + acquisition_id,
                    flush=True,
                )
                raise SystemExit(75)
            raise SystemExit(1)

    manifest = None
    if args.strict and end_date is not None:
        try:
            manifest = build_strict_preparation_manifest(
                symbols,
                prepared_symbols,
                exclusion_candidates,
                end_date=end_date,
            )
        except RuntimeError as exc:
            exception_type, message = exception_detail(exc)
            print(
                f"STRICT_PREPARATION_FAIL error={exception_type}: {message}"
            )
            raise SystemExit(1) from None

    if args.dry_run:
        print(f"DRY RUN: prepared_rows={total_rows} failures={len(failures)}")
    elif args.strict:
        if manifest is None:
            written = upsert_trend_history_rows(
                engine,
                strict_rows,
                batch_size=args.batch_size,
            )
        else:
            written = persist_strict_trend_preparation(
                engine,
                strict_rows,
                run_date=manifest["run_date"],
                generated_by_user_id=args.user_id,
                requested_symbols_count=manifest["requested_symbols_count"],
                prepared_symbols_count=manifest["prepared_symbols_count"],
                exclusions=manifest["exclusions"],
                batch_size=args.batch_size,
                allow_unverified_completed_restart=(
                    args.restart_unverified_completed_run
                ),
                supersede_acquisition_id=args.supersede_acquisition,
                acquisition={
                    "id": acquisition_id,
                    "source_account": args.user_id,
                    "target_session_date": manifest["run_date"],
                    "retrieved_at": max(
                        item["retrieved_at"] for item in acquisition_snapshots
                    ),
                    "status": "COMPLETE",
                    "finality_status": "FINALIZED",
                    "content_hash": acquisition_content_hash(
                        acquisition_snapshots
                    ),
                    "chunks": acquisition_chunks,
                    "snapshots": acquisition_snapshots,
                    "snapshot_chunks": acquisition_snapshot_chunks,
                    "bars": acquisition_bars,
                    "trend_outputs": immutable_trend_outputs,
                },
            )
        print(f"UPSERTED trend_history_fo_universe rows={written}")
        print(
            "STRICT_PREPARATION "
            f"requested={len(symbols)} prepared={len(prepared_symbols)} "
            f"governed_exclusions={len(exclusion_candidates)}"
        )
        print(
            "NO_TRADING_SYMBOLS="
            + (
                ",".join(
                    sorted(
                        item.evidence.symbol
                        for item in exclusion_candidates
                        if isinstance(item, NoTradingActivityCandidate)
                    )
                )
                or "NONE"
            )
        )
        print(
            "TARGET_DATE_HISTORY_UNAVAILABLE_SYMBOLS="
            + (
                ",".join(
                    sorted(
                        item.evidence.symbol
                        for item in exclusion_candidates
                        if isinstance(item, TargetDateHistoryUnavailableCandidate) and not isinstance(item, TargetIntradayHistoryUnavailableCandidate)
                    )
                )
                or "NONE"
            )
        )
        print("TARGET_INTRADAY_HISTORY_UNAVAILABLE_SYMBOLS=" + (
            ",".join(sorted(item.evidence.symbol for item in exclusion_candidates if isinstance(item, TargetIntradayHistoryUnavailableCandidate))) or "NONE"
        ))
        print("EXPIRED_CONTRACT_HISTORY_UNAVAILABLE_SYMBOLS=" + (
            ",".join(sorted(item.evidence.symbol for item in exclusion_candidates if isinstance(item, ExpiredContractHistoryUnavailableCandidate))) or "NONE"
        ))
        print("FAILURES count=0")
    else:
        print(f"UPSERTED trend_history_fo_universe rows={total_rows}")
        print(f"FAILURES count={len(failures)}")
        if total_rows == 0:
            print("USABLE_TARGET_DATA=NO")
            raise SystemExit(1)


if __name__ == "__main__":
    main()
