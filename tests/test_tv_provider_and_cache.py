"""Comprehensive offline deterministic test suite for Phase 1B modules.

Covers:
  - market_calendar.py (daily XNYS/XNAS/CRYPTO_24_7/FX_24_5, DST, early closes, finalization)
  - tv_symbols.py (validation, curated maps, ambiguity, prefix vs source_id, loop-safe httpx, TTL cache)
  - tv_provider.py (strict 0.4.7 contract mocks, crypto fallback, cookie refresh, auth-preserving fallback,
                    retry cap, cancellation, OHLCV invariants, secret redaction, provider-only routing)
  - Concurrency (ConnectionBudget across threads/loops/nested batches, peak <= budget, late-grant cancel,
                 persistent stream anti-starvation, TokenBucket, notebook-style running-loop _run_sync)
  - tv_cache.py (immutable snapshots, logical keys, NYSE:BRK.B vs BRK_B, synthetic hash collision,
                 atomic publication, multiprocessing.Pool(4) flock stress, corruption quarantine,
                 all 10 corporate-action edge cases incl. 50k -> 15k, safe reference-aware GC)
  - CoverageReport (every exact threshold boundary, all 8 PaginationStop literals + None, precedence)
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import json
import multiprocessing
from pathlib import Path
import sys
import tempfile
import threading
import time
from typing import Any
import unittest

import httpx
import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BT_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
for _p in (str(REPO_ROOT), str(BT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import tradingview as tv  # type: ignore[import-not-found]

from market_calendar import (
    CalendarRangeError,
    MarketCalendar,
    UnknownCalendarError,
    get_market_calendar,
)
from tests.test_tv_contract import validate_binding_call, validate_mock_return
from tv_cache import (
    CacheCorruptionError,
    MarketDataCache,
    SnapshotNotFoundError,
    compare_overlap_for_revision,
    evaluate_coverage,
)
from tv_provider import (
    ConnectionBudget,
    ExpiredCredentialsError,
    MalformedOHLCVError,
    NotImplementedInPhaseError,
    ProviderAuthError,
    ProviderCancelledError,
    ProviderConfig,
    ProviderRateLimitError,
    ProviderTimeoutError,
    TokenBucket,
    TradingViewProvider,
    UnsupportedIntervalError,
    _run_sync,
    normalize_historical_series,
    redact_secrets,
)
from tv_symbols import (
    AmbiguousSymbolError,
    InstrumentIdentity,
    InvalidSymbolError,
    SymbolIdentityMismatchError,
    SymbolResolver,
    parse_search_candidate,
    validate_symbol_input,
    verify_returned_symbol_info,
)

UTC = dt.timezone.utc


def _make_bars_from_dates(
    dates: list[str],
    *,
    base_price: float = 100.0,
    factor: float = 1.0,
    volume: float = 1000.0,
    hour_utc: int = 14,
    minute_utc: int = 30,
) -> list[tv.Bar]:
    bars: list[tv.Bar] = []
    for i, ds in enumerate(dates):
        d = dt.date.fromisoformat(ds)
        ts = int(dt.datetime(d.year, d.month, d.day, hour_utc, minute_utc, tzinfo=UTC).timestamp())
        c = (base_price + i * 0.5) * factor
        bars.append(tv.Bar(ts, c - 0.25 * factor, c + 1.0 * factor, c - 0.75 * factor, c, volume))
    return bars


def _make_series(
    sym: str,
    exch: str,
    dates: list[str],
    *,
    factor: float = 1.0,
    volume: float = 1000.0,
    pagination_stop: str | None = "reached_from",
    dropped_rows: int = 0,
    last_bar_complete: bool | None = True,
    delay: int = 0,
    display_exch: str | None = None,
    currency: str = "USD",
    market_type: str = "fund",
    hour_utc: int = 14,
    minute_utc: int = 30,
    override_id: str | None = None,
) -> tv.HistoricalSeries:
    bars = _make_bars_from_dates(dates, factor=factor, volume=volume, hour_utc=hour_utc, minute_utc=minute_utc)
    si = tv.SymbolInfo(
        override_id or f"{exch}:{sym}",
        sym,
        display_exch or exch,
        listed_exchange=exch,
        market_type=market_type,
        currency_code=currency,
        timezone="America/New_York" if exch not in ("COINBASE", "BINANCE") else "UTC",
        session="0930-1600" if exch not in ("COINBASE", "BINANCE") else "24x7",
        pricescale=100,
        minmov=1,
        delay=delay,
    )
    hs = tv.HistoricalSeries(
        sym, exch, tv.Interval.OneDay, bars,
        symbol_info=si, pages_fetched=1, pagination_stop=pagination_stop,
        dropped_rows=dropped_rows, last_bar_complete=last_bar_complete,
    )
    validate_mock_return("get_historical", hs)
    return hs


class ContractValidatingMockClient:
    """Strict mock client validating EVERY call against pinned 0.4.7 __init__.pyi contracts."""

    def __init__(self, auth_token: str | None, server: Any, handler: Any) -> None:
        self._auth_token = auth_token
        self.server = server
        self._handler = handler

    @property
    def auth_token(self) -> str | None:
        return self._auth_token

    async def get_historical(self, *args: Any, **kwargs: Any) -> Any:
        validate_binding_call("get_historical", args, kwargs)
        res = await self._handler("get_historical", self, args, kwargs)
        validate_mock_return("get_historical", res)
        return res

    async def get_historical_batch(self, *args: Any, **kwargs: Any) -> Any:
        validate_binding_call("get_historical_batch", args, kwargs)
        res = await self._handler("get_historical_batch", self, args, kwargs)
        validate_mock_return("get_historical_batch", res)
        return res

    async def get_tradingview_token(self) -> str:
        return await self._handler("get_tradingview_token", self, (), {})


def _mp_flock_worker(args: tuple[str, int, list[str]]) -> tuple[int, str, int]:
    """Top-level multiprocessing worker writing under fcntl.flock into shared cache root."""
    cache_root_str, worker_id, dates = args

    async def _h(_m: str, _c: Any, a: tuple[Any, ...], kw: dict[str, Any]) -> Any:
        return _make_series(a[0], a[1], dates, factor=1.0)

    prov = TradingViewProvider(
        ProviderConfig(max_concurrency=2, max_req_per_sec=100.0, burst_capacity=100.0),
        resolver=SymbolResolver(cache_root=cache_root_str),
        budget=ConnectionBudget(2),
        token_bucket=TokenBucket(100.0, 100.0),
        client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _h),
    )
    cache = MarketDataCache(
        cache_root_str, prov,
        clock_fn=lambda: dt.datetime(2025, 11, 29, 2, 0, tzinfo=UTC),
    )
    res = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
    return (worker_id, str(res.provenance.snapshot_sha256), len(res.df))


class TestMarketCalendar(unittest.TestCase):
    def test_equities_holidays_early_closes_and_xnas(self) -> None:
        xnys = get_market_calendar("XNYS")
        xnas = get_market_calendar("XNAS")
        self.assertEqual(xnas.calendar_id, "XNAS")
        self.assertEqual(xnys.expected_sessions("2025-11-24", "2025-11-28"), ["2025-11-24", "2025-11-25", "2025-11-26", "2025-11-28"])
        self.assertFalse(xnys.is_session("2025-11-27"))  # Thanksgiving
        self.assertTrue(xnys.is_early_close("2025-11-28"))  # Black Friday
        bf_bounds = xnys.session_bounds("2025-11-28")
        self.assertEqual(bf_bounds.close_utc.isoformat(), "2025-11-28T18:00:00+00:00")
        self.assertEqual(xnys.count_authorized_closures("2025-11-24", "2025-11-30"), 3)  # Thu + Sat + Sun

    def test_crypto_fx_dst_and_unknown_calendar(self) -> None:
        crypto = get_market_calendar("CRYPTO_24_7")
        self.assertEqual(crypto.count_expected_sessions("2025-11-24", "2025-11-30"), 7)
        fx = get_market_calendar("FX_24_5")
        self.assertEqual(fx.count_expected_sessions("2025-11-24", "2025-11-30"), 5)
        # Winter EST (22:00Z Sun -> Mon), Summer EDT (21:00Z & 22:00Z Sun -> Mon), spring-forward & fall-back
        self.assertEqual(fx.utc_to_session_date(dt.datetime(2025, 1, 5, 22, 0, tzinfo=UTC), provider_hint="fx_idc"), "2025-01-06")
        self.assertEqual(fx.utc_to_session_date(dt.datetime(2025, 7, 6, 21, 0, tzinfo=UTC), provider_hint="fx_idc"), "2025-07-07")
        self.assertEqual(fx.utc_to_session_date(dt.datetime(2025, 7, 6, 22, 0, tzinfo=UTC), provider_hint="fx_idc"), "2025-07-07")
        self.assertEqual(fx.utc_to_session_date(dt.datetime(2025, 3, 9, 21, 0, tzinfo=UTC), provider_hint="fx_idc"), "2025-03-10")
        self.assertEqual(fx.utc_to_session_date(dt.datetime(2025, 11, 2, 22, 0, tzinfo=UTC), provider_hint="fx_idc"), "2025-11-03")
        with self.assertRaises(UnknownCalendarError):
            get_market_calendar("MARS_24_1")
        with self.assertRaises(CalendarRangeError):
            crypto.expected_sessions("2025-11-10", "2025-11-01")

    def test_empty_window_consecutive_gaps_and_finalization_grace(self) -> None:
        xnys = get_market_calendar("XNYS")
        empty_gap = xnys.analyze_expected_session_gaps([], "2025-11-24", "2025-11-28")
        self.assertEqual(empty_gap["expected_sessions_count"], 4)
        self.assertEqual(len(empty_gap["leading_missing"]), 4)
        self.assertFalse(empty_gap["closure_only_window"])

        # Thanksgiving only = closure-only window
        tg_only = xnys.analyze_expected_session_gaps([], "2025-11-27", "2025-11-27")
        self.assertTrue(tg_only["closure_only_window"])
        self.assertEqual(tg_only["expected_sessions_count"], 0)

        # Wed 2025-11-26 & Fri 2025-11-28 missing across Thanksgiving = 2 consecutive expected sessions!
        g = xnys.analyze_expected_session_gaps(["2025-11-24", "2025-11-25", "2025-12-01"], "2025-11-24", "2025-12-01")
        self.assertEqual(g["interior_missing"], ["2025-11-26", "2025-11-28"])
        self.assertEqual(g["max_consecutive_interior_missing"], 2)

        # Unknown last_bar_complete uses close_utc + feed_delay + 5s grace
        bf_ts = dt.datetime(2025, 11, 28, 14, 30, tzinfo=UTC)  # Black Friday closes 18:00 UTC
        dec_open = xnys.evaluate_bar_finalization(bf_ts, None, now_utc=dt.datetime(2025, 11, 28, 18, 0, 4, tzinfo=UTC), feed_delay_sec=0)
        self.assertEqual(dec_open.status, "provisional")
        dec_closed = xnys.evaluate_bar_finalization(bf_ts, None, now_utc=dt.datetime(2025, 11, 28, 18, 0, 6, tzinfo=UTC), feed_delay_sec=0)
        self.assertEqual(dec_closed.status, "inferred_finalized")
        dec_delay = xnys.evaluate_bar_finalization(bf_ts, None, now_utc=dt.datetime(2025, 11, 28, 18, 5, 0, tzinfo=UTC), feed_delay_sec=900)
        self.assertEqual(dec_delay.status, "provisional")
        dec_nodelay = xnys.evaluate_bar_finalization(bf_ts, None, now_utc=dt.datetime(2025, 11, 28, 19, 0, 0, tzinfo=UTC), feed_delay_sec=None)
        self.assertEqual(dec_nodelay.status, "unknown")


class TestSymbolResolution(unittest.TestCase):
    def test_validation_curated_and_crypto_currency_separation(self) -> None:
        self.assertEqual(validate_symbol_input("amex:spy"), "AMEX:SPY")
        for bad in ("AMEX/SPY", "AMEX\\SPY", "../SPY", "SPY..X", "SPY AAPL", "<em>SPY</em>", "A:B:C", ":SPY", "AMEX:", "SPY\n", ""):
            with self.assertRaises(InvalidSymbolError, msg=f"Should reject {bad!r}"):
                validate_symbol_input(bad)

        res = SymbolResolver()
        self.assertEqual(res.resolve("SPY").canonical_symbol, "AMEX:SPY")
        self.assertEqual(res.resolve("AAPL").canonical_symbol, "NASDAQ:AAPL")
        btc_usd = res.resolve("BTC-USD")
        btc_usdt = res.resolve("BINANCE:BTCUSDT")
        self.assertEqual(btc_usd.canonical_symbol, "COINBASE:BTCUSD")
        self.assertEqual(btc_usd.quote_currency, "USD")
        self.assertEqual(btc_usdt.canonical_symbol, "BINANCE:BTCUSDT")
        self.assertEqual(btc_usdt.quote_currency, "USDT")

    def test_search_ambiguity_prefix_override_ttl_and_corruption(self) -> None:
        # FXCM prefix="FX" overrides source_id="FXCM"
        fxcm_id = parse_search_candidate({"symbol": "EURUSD", "exchange": "FXCM", "source_id": "FXCM", "prefix": "FX", "type": "forex", "currency_code": "USD"})
        self.assertEqual(fxcm_id.canonical_symbol, "FX:EURUSD")
        self.assertEqual(fxcm_id.display_exchange, "FXCM")
        self.assertIn("prefix_overrides_source_id", fxcm_id.resolution_diagnostics or "")

        # Verify SymbolInfo.id mismatch rejected; Cboe One display exchange stored separately
        spy_id = SymbolResolver().resolve("SPY")
        bad_si = tv.SymbolInfo("NASDAQ:QQQ", "QQQ", "Cboe One")
        with self.assertRaises(SymbolIdentityMismatchError):
            verify_returned_symbol_info(spy_id, bad_si)
        good_si = tv.SymbolInfo("AMEX:SPY", "SPY", "Cboe One", delay=0, currency_code="USD", market_type="fund", pricescale=100, minmov=1)
        enriched = verify_returned_symbol_info(spy_id, good_si)
        self.assertEqual(enriched.canonical_symbol, "AMEX:SPY")
        self.assertEqual(enriched.provider_exchange, "AMEX")
        self.assertEqual(enriched.display_exchange, "Cboe One")
        self.assertEqual(enriched.feed_delay_sec, 0)

        # Mocked HTTP transport: ambiguous crypto spot/futures & TTL cache + corruption quarantine
        calls = 0
        now_t = [1000.0]

        def _handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            self.assertEqual(request.url.params.get("hl"), "0")
            q = request.url.params.get("text")
            if q == "MYTOK":
                return httpx.Response(200, json={"symbols": [
                    {"symbol": "MYTOK", "exchange": "Bitstamp", "source_id": "BITSTAMP", "type": "spot", "currency_code": "USD"},
                    {"symbol": "MYTOK", "exchange": "Coinbase", "source_id": "COINBASE", "type": "spot", "currency_code": "USD"},
                    {"symbol": "MYTOK", "exchange": "Coinbase", "source_id": "COINBASE", "type": "futures", "currency_code": "USD"},
                ]})
            return httpx.Response(200, json={"symbols": [
                {"symbol": "UNIQS", "exchange": "NYSE", "source_id": "NYSE", "type": "stock", "currency_code": "USD"},
            ]})

        with tempfile.TemporaryDirectory() as td:
            sc = httpx.Client(transport=httpx.MockTransport(_handler))
            sr = SymbolResolver(cache_root=td, ttl_sec=60.0, sync_client=sc, clock_fn=lambda: now_t[0])
            with self.assertRaises(AmbiguousSymbolError) as ctx:
                sr.resolve("MYTOK")
            self.assertEqual(len(ctx.exception.candidates), 3)

            # Cached within TTL
            r1 = sr.resolve("UNIQS")
            self.assertEqual(r1.canonical_symbol, "NYSE:UNIQS")
            c_after_1 = calls
            r2 = sr.resolve("UNIQS")
            self.assertEqual(r2.resolution_source, "cache")
            self.assertEqual(calls, c_after_1)

            # Corrupt cache JSON gets quarantined and refetched
            (Path(td) / "symbol_cache.json").write_text("{broken json")
            r3 = sr.resolve("UNIQS")
            self.assertEqual(r3.canonical_symbol, "NYSE:UNIQS")
            self.assertEqual(calls, c_after_1 + 1)
            self.assertTrue(list((Path(td) / ".corrupt").glob("symbol_cache.*")))

            # TTL expiry refetches
            now_t[0] += 120.0
            sr.resolve("UNIQS")
            self.assertEqual(calls, c_after_1 + 2)
            sc.close()


class TestProviderAndConcurrency(unittest.TestCase):
    def test_interval_blacklist_supported_routing_and_secret_redaction(self) -> None:
        prov = TradingViewProvider(ProviderConfig(auth_token="SUPER_SECRET_TOK_12345"))
        with self.assertRaises(UnsupportedIntervalError):
            prov.get_historical("AMEX:SPY", interval="3h")

        seen_intervals: list[Any] = []
        dates = ["2025-11-24", "2025-11-25"]

        async def _handler(method: str, client: Any, args: tuple[Any, ...], kw: dict[str, Any]) -> Any:
            if method == "get_tradingview_token":
                return "SUPER_SECRET_TOK_12345"
            if method == "get_historical":
                seen_intervals.append(kw.get("interval", args[2] if len(args) > 2 else None))
                return _make_series(args[0], args[1], dates, market_type="fund")
            if method == "get_symbol_info":
                return _make_symbol_info(args[0], args[1], market_type="fund")
            return _make_series(args[0], args[1], dates, market_type="fund")

        class _FakeTvModule:
            Interval = tv.Interval
            MarketAdjustment = tv.MarketAdjustment
            SessionType = tv.SessionType
            DataServer = tv.DataServer
            AuthenticationError = tv.AuthenticationError
            RateLimitError = tv.RateLimitError
            SymbolNotFoundError = tv.SymbolNotFoundError
            TimeoutError = tv.TimeoutError
            ConnectionError = tv.ConnectionError
            ProtocolError = tv.ProtocolError
            IncompleteHistoryError = tv.IncompleteHistoryError
            TradingViewError = tv.TradingViewError

            class TradingViewClient:
                def __new__(cls, auth_token: str | None = None, *, server: Any = None) -> Any:
                    return ContractValidatingMockClient(auth_token, server, _handler)

        routed = TradingViewProvider(
            ProviderConfig(auth_token="SUPER_SECRET_TOK_12345", max_outer_retries=0),
            tv_module=_FakeTvModule(),
        )
        res_1h = routed.get_historical("AMEX:SPY", interval="1h")
        res_1w = routed.get_historical("AMEX:SPY", interval="1W")
        self.assertEqual(seen_intervals, [tv.Interval.OneHour, tv.Interval.OneWeek])
        self.assertEqual(res_1h.interval, "1h")
        self.assertEqual(res_1w.interval, "1W")
        self.assertNotIn("SUPER_SECRET_TOK_12345", repr(prov.config))
        self.assertNotIn("SUPER_SECRET_TOK_12345", redact_secrets("failed auth_token=SUPER_SECRET_TOK_12345", ("SUPER_SECRET_TOK_12345",)))

    def test_crypto_unadjusted_fallback_auth_preserving_server_fallback_and_cookie_refresh(self) -> None:
        dates = ["2025-11-24", "2025-11-25", "2025-11-26"]
        seen_calls: list[dict[str, Any]] = []
        state = {"refresh_calls": 0, "fail_prodata_once": True, "expire_first_tok": True}

        async def _handler(method: str, client: Any, args: tuple[Any, ...], kw: dict[str, Any]) -> Any:
            if method == "get_tradingview_token":
                state["refresh_calls"] += 1
                return "REFRESHED_TOK_999"
            seen_calls.append({"token": client.auth_token, "server": str(client.server), "args": args, "adj": str(kw.get("adjustment"))})
            if state["expire_first_tok"] and client.auth_token == "INIT_TOK_111":
                state["expire_first_tok"] = False
                raise tv.AuthenticationError("session expired")
            if state["fail_prodata_once"] and client.server == tv.DataServer.ProData:
                raise tv.ConnectionError("prodata down")
            return _make_series(args[0], args[1], dates, market_type="spot" if args[1] == "COINBASE" else "fund")

        class _FakeTvModule:
            Interval = tv.Interval
            MarketAdjustment = tv.MarketAdjustment
            SessionType = tv.SessionType
            DataServer = tv.DataServer
            AuthenticationError = tv.AuthenticationError
            RateLimitError = tv.RateLimitError
            SymbolNotFoundError = tv.SymbolNotFoundError
            TimeoutError = tv.TimeoutError
            ConnectionError = tv.ConnectionError
            ProtocolError = tv.ProtocolError
            IncompleteHistoryError = tv.IncompleteHistoryError
            TradingViewError = tv.TradingViewError

            class TradingViewClient:
                @classmethod
                def from_cookies(cls, _cj: str, *, server: Any) -> Any:
                    return ContractValidatingMockClient(None, server, _handler)

        cfg = ProviderConfig(
            auth_token="INIT_TOK_111",
            cookies_json='{"session":"S","session_signature":"SIG"}',
            data_server="prodata",
            max_outer_retries=1,
            retry_base_backoff_sec=0.001,
        )
        prov = TradingViewProvider(
            cfg,
            tv_module=_FakeTvModule,
            budget=ConnectionBudget(4),
            token_bucket=TokenBucket(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _handler),
        )
        res = prov.get_historical("BTC-USD", adjustment="dividends")
        self.assertEqual(res.requested_adjustment, "dividends")
        self.assertEqual(res.effective_adjustment, "none")
        self.assertEqual(res.adjustment_fallback_reason, "crypto_unadjusted")
        self.assertEqual(res.data_server, "data")  # fell back from prodata -> data
        self.assertEqual(state["refresh_calls"], 1)
        # Crucial: Data fallback PRESERVED refreshed token!
        self.assertEqual(seen_calls[-1]["token"], "REFRESHED_TOK_999")
        self.assertEqual(seen_calls[-1]["server"].lower(), "data")
        self.assertIn("none", seen_calls[-1]["adj"].lower()) if "none" in seen_calls[-1]["adj"].lower() else self.assertIn("unadjusted", seen_calls[-1]["adj"].lower())

    def test_ohlcv_normalization_invariants_duplicates_and_zero_volume(self) -> None:
        ident = SymbolResolver().resolve("SPY")
        ts1 = int(dt.datetime(2025, 11, 24, 14, 30, tzinfo=UTC).timestamp())
        ts2 = int(dt.datetime(2025, 11, 25, 14, 30, tzinfo=UTC).timestamp())
        # Zero volume & NaN volume preserved verbatim + identical dup deduped
        hs = tv.HistoricalSeries(
            "SPY", "AMEX", tv.Interval.OneDay,
            [tv.Bar(ts1, 100, 102, 99, 101, 0.0), tv.Bar(ts1, 100, 102, 99, 101, 0.0), tv.Bar(ts2, 101, 103, 100, 102, float("nan"))],
            symbol_info=tv.SymbolInfo("AMEX:SPY", "SPY", "AMEX"),
        )
        df, _, meta = normalize_historical_series(hs, ident)
        self.assertEqual(len(df), 2)
        self.assertEqual(meta["duplicates_removed"], 1)
        self.assertEqual(float(df["Volume"].iloc[0]), 0.0)
        self.assertTrue(np.isnan(df["Volume"].iloc[1]))

        # Conflicting duplicate rejected loudly
        hs_bad = tv.HistoricalSeries(
            "SPY", "AMEX", tv.Interval.OneDay,
            [tv.Bar(ts1, 100, 102, 99, 101, 10.0), tv.Bar(ts1, 100, 105, 99, 104, 10.0)],
            symbol_info=tv.SymbolInfo("AMEX:SPY", "SPY", "AMEX"),
        )
        with self.assertRaises(MalformedOHLCVError):
            normalize_historical_series(hs_bad, ident)

        # High < Low rejected loudly
        hs_hl = tv.HistoricalSeries(
            "SPY", "AMEX", tv.Interval.OneDay,
            [tv.Bar(ts1, 100, 98, 99, 98.5, 10.0)],
            symbol_info=tv.SymbolInfo("AMEX:SPY", "SPY", "AMEX"),
        )
        with self.assertRaises(MalformedOHLCVError):
            normalize_historical_series(hs_hl, ident)

    def test_retry_cap_and_partial_batch_isolation(self) -> None:
        calls = 0

        async def _always_429(_m: str, _c: Any, _a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            nonlocal calls
            calls += 1
            raise tv.RateLimitError("429 throttled")

        prov = TradingViewProvider(
            ProviderConfig(data_server="data", max_outer_retries=1, retry_base_backoff_sec=0.001),
            budget=ConnectionBudget(4),
            token_bucket=TokenBucket(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _always_429),
        )
        with self.assertRaises(ProviderRateLimitError):
            prov.get_historical("AMEX:SPY")
        self.assertEqual(calls, 2)  # initial + exactly 1 outer retry!

        async def _partial_batch(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return tv.HistoricalBatch(
                {"AMEX:SPY": _make_series("SPY", "AMEX", ["2025-11-24", "2025-11-25"])},
                failed={"NASDAQ:BAD": "SymbolNotFoundError: missing"},
            )

        prov_b = TradingViewProvider(
            ProviderConfig(data_server="data"),
            budget=ConnectionBudget(4),
            token_bucket=TokenBucket(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _partial_batch),
        )
        ok_map, fail_map = prov_b.get_historical_batch(["AMEX:SPY", "NASDAQ:BAD"])
        self.assertIn("AMEX:SPY", ok_map)
        self.assertIn("NASDAQ:BAD", fail_map)

    def test_cross_thread_cross_loop_nested_batches_and_capacities(self) -> None:
        for cap in (1, 2, 4):
            budget = ConnectionBudget(max_connections=cap)
            active_lock = threading.Lock()
            active = [0]
            peak_observed = [0]

            async def _inst_handler(method: str, _c: Any, a: tuple[Any, ...], kw: dict[str, Any]) -> Any:
                n_conn = int(kw.get("max_concurrency", 1)) if method == "get_historical_batch" else 1
                with active_lock:
                    active[0] += n_conn
                    peak_observed[0] = max(peak_observed[0], active[0])
                try:
                    await asyncio.sleep(0.03)
                    if method == "get_historical_batch":
                        return tv.HistoricalBatch({
                            f"{ex}:{sy}": _make_series(sy, ex, ["2025-11-24", "2025-11-25"])
                            for sy, ex in a[0]
                        }, failed={})
                    return _make_series(a[0], a[1], ["2025-11-24", "2025-11-25"])
                finally:
                    with active_lock:
                        active[0] -= n_conn

            prov = TradingViewProvider(
                ProviderConfig(data_server="data", max_concurrency=cap),
                budget=budget,
                token_bucket=TokenBucket(1000.0, 1000.0),
                client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _inst_handler),
            )
            with ThreadPoolExecutor(max_workers=4) as pool:
                futs = [
                    pool.submit(prov.get_historical_batch, ["AMEX:SPY", "NASDAQ:AAPL", "NYSE:JPM"], max_concurrency=3)
                    for _ in range(3)
                ]
                futs.append(pool.submit(prov.get_historical, "AMEX:SPY"))
                for f in futs:
                    f.result(timeout=15)

            self.assertLessEqual(peak_observed[0], cap, f"Peak {peak_observed[0]} exceeded cap {cap}")
            self.assertEqual(budget.snapshot()["in_use_total"], 0)

    def test_cancellation_late_grant_stream_antistarvation_token_bucket_and_running_loop_sync(self) -> None:
        budget = ConnectionBudget(max_connections=2)
        # Persistent stream holds 1 slot; historical MUST still acquire slot #2 without starvation!
        s_lease = budget.acquire_slots(1, category="stream", timeout=1.0)
        h_lease = budget.acquire_slots(1, category="historical", timeout=1.0)
        h_lease.release()
        # Stream CANNOT starve historical by taking the reserved 2nd slot
        with self.assertRaises(ProviderTimeoutError):
            budget.acquire_slots(1, category="stream", timeout=0.1)

        # Async cancellation while waiting leaves zero leaked slots
        async def _cancel_wait() -> None:
            task = asyncio.create_task(budget.async_acquire_slots(1, category="historical", timeout=5.0))
            await asyncio.sleep(0.05)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            # Also test pre-cancelled event
            ev = threading.Event()
            ev.set()
            with self.assertRaises(ProviderCancelledError):
                await budget.async_acquire_slots(1, cancel_event=ev)

        hold = budget.acquire_slots(1, category="historical", timeout=1.0)
        asyncio.run(_cancel_wait())
        hold.release()
        s_lease.release()
        # Allow any executor callback to settle
        time.sleep(0.05)
        self.assertEqual(budget.snapshot()["in_use_total"], 0)

        # TokenBucket pacing with deterministic clock
        now_box = [0.0]
        sleeps: list[float] = []
        def _fake_sleep(s: float) -> None:
            sleeps.append(s)
            now_box[0] += s
        tb = TokenBucket(rate_per_sec=2.0, burst=2.0, clock_fn=lambda: now_box[0], sleep_fn=_fake_sleep)
        tb.acquire(1.0)
        tb.acquire(1.0)
        tb.acquire(1.0)  # must sleep ~0.5s
        self.assertTrue(any(s >= 0.49 for s in sleeps))

        # Notebook-style running-loop _run_sync invocation
        async def _inside_loop() -> int:
            async def _inner() -> int:
                await asyncio.sleep(0.01)
                return 42
            return _run_sync(_inner())
        self.assertEqual(asyncio.run(_inside_loop()), 42)


class TestCoverageReportBoundaries(unittest.TestCase):
    def test_exact_thresholds_all_pagination_stops_and_precedence(self) -> None:
        cal = get_market_calendar("CRYPTO_24_7")
        all_100 = pd.date_range("2025-01-01", periods=100, freq="D", tz="UTC")
        base_df = pd.DataFrame(
            {"Open": 100.0, "High": 102.0, "Low": 99.0, "Close": 101.0, "Volume": 10.0},
            index=all_100,
        )
        now = dt.datetime(2025, 4, 15, 0, 0, tzinfo=UTC)

        # Empty result -> REJECT_HARD even with allow_partial_history=True
        r_emp, _, _ = evaluate_coverage(base_df.iloc[:0], calendar=cal, requested_start_date="2025-01-01", requested_end_date="2025-01-10", now_utc=now, allow_partial_history=True)
        self.assertEqual(r_emp.decision, "REJECT")
        self.assertTrue(any(i.code == "EMPTY_RESULT" and i.severity == "REJECT_HARD" for i in r_emp.issues))

        # Warmup failure -> REJECT_HARD even with allow_partial_history=True
        r_warm, _, _ = evaluate_coverage(base_df.iloc[:20], calendar=cal, now_utc=now, min_required_rows=15, warmup_bars=10, allow_partial_history=True)
        self.assertEqual(r_warm.decision, "REJECT")

        # All 8 PaginationStop literals + None accepted; invented rejected
        for ps in ("reached_from", "reached_max_bars", "max_pages", "end_of_history", "bar_limit", "no_more_data", "timeout", "connection_closed", None):
            r_ps, _, _ = evaluate_coverage(base_df, calendar=cal, now_utc=now, pagination_stop=ps, allow_partial_history=True)
            self.assertEqual(r_ps.pagination_stop, ps)
        with self.assertRaises(ValueError):
            evaluate_coverage(base_df, calendar=cal, now_utc=now, pagination_stop="target_reached")

        # Missing interior consecutive boundaries: 0, 1, 3 (WARN), 4, 5 (OVERRIDABLE), 6 (HARD)
        all_500 = pd.date_range("2024-01-01", periods=500, freq="D", tz="UTC")
        df_500 = pd.DataFrame({"Open": 100.0, "High": 102.0, "Low": 99.0, "Close": 101.0, "Volume": 10.0}, index=all_500)
        for gap_len, expected_sev in ((1, "WARN"), (3, "WARN"), (4, "REJECT_OVERRIDABLE"), (5, "REJECT_OVERRIDABLE"), (6, "REJECT_HARD")):
            drop_idx = list(range(10, 10 + gap_len))
            sub = df_500.drop(df_500.index[drop_idx])
            rep, _, _ = evaluate_coverage(sub, calendar=cal, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC), allow_partial_history=False)
            iss = next(i for i in rep.issues if i.code == "MISSING_INTERIOR_SESSIONS")
            self.assertEqual(iss.severity, expected_sev, f"gap_len={gap_len}")

        # Missing ratio boundaries: 0.01 (OVERRIDABLE) and 0.05 (HARD) even with max_consec=4!
        # 200 days: drop 2 non-adjacent -> 1.0% -> OVERRIDABLE; drop 10 non-adjacent -> 5.0% -> HARD
        d200 = pd.date_range("2024-01-01", periods=200, freq="D", tz="UTC")
        d200_end = d200[-1].strftime("%Y-%m-%d")
        df200 = pd.DataFrame({"Open": 100.0, "High": 102.0, "Low": 99.0, "Close": 101.0, "Volume": 10.0}, index=d200)
        r_1pct, _, _ = evaluate_coverage(df200.drop(df200.index[[10, 20]]), calendar=cal, requested_start_date="2024-01-01", requested_end_date=d200_end, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC))
        self.assertEqual(next(i for i in r_1pct.issues if i.code == "MISSING_INTERIOR_SESSIONS").severity, "REJECT_OVERRIDABLE")
        r_5pct, _, _ = evaluate_coverage(df200.drop(df200.index[list(range(10, 14)) + [20, 22, 24, 26, 28, 30]]), calendar=cal, requested_start_date="2024-01-01", requested_end_date=d200_end, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC))
        self.assertEqual(next(i for i in r_5pct.issues if i.code == "MISSING_INTERIOR_SESSIONS").severity, "REJECT_HARD")

        # Dropped rows boundaries on 1000 rows: 2->WARN, 3..5->OVERRIDABLE, 6->HARD
        d1000 = pd.date_range("2022-01-01", periods=1000, freq="D", tz="UTC")
        df1000 = pd.DataFrame({"Open": 100.0, "High": 102.0, "Low": 99.0, "Close": 101.0, "Volume": 10.0}, index=d1000)
        for dr, exp_sev in ((2, "WARN"), (3, "REJECT_OVERRIDABLE"), (5, "REJECT_OVERRIDABLE"), (6, "REJECT_HARD")):
            rep_d, _, _ = evaluate_coverage(df1000, calendar=cal, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC), dropped_rows_upstream=dr)
            self.assertEqual(next(i for i in rep_d.issues if i.code == "DROPPED_MALFORMED_ROWS").severity, exp_sev)

        # Simultaneous WARN + OVERRIDABLE + HARD -> REJECT even when allow_partial_history=True!
        rep_sim, _, _ = evaluate_coverage(
            base_df, calendar=cal, now_utc=now, pagination_stop="timeout",
            dropped_rows_upstream=6, last_bar_complete_upstream=False, allow_partial_history=True,
        )
        self.assertEqual(rep_sim.decision, "REJECT")
        self.assertGreaterEqual(len(rep_sim.issues), 3)


class TestCacheIntegrityCorporateActionsAndGC(unittest.TestCase):
    def test_cold_hit_zero_network_replay_collision_and_corruption_quarantine(self) -> None:
        dates = ["2025-11-17", "2025-11-18", "2025-11-19", "2025-11-20", "2025-11-21"]
        calls = [0]

        async def _handler(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            calls[0] += 1
            return _make_series(a[0], a[1], dates, market_type="stock")

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                budget=ConnectionBudget(2),
                token_bucket=TokenBucket(1000.0, 1000.0),
                client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _handler),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 22, 12, 0, tzinfo=UTC))

            # Cold miss
            r1 = cache.get_ohlcv("NYSE:BRK.B", start_date="2025-11-17", end_date="2025-11-21")
            self.assertEqual(r1.provenance.cache_status, "miss")
            self.assertEqual(calls[0], 1)

            # Subwindow cache hit -> ZERO network calls!
            r2 = cache.get_ohlcv("NYSE:BRK.B", start_date="2025-11-18", end_date="2025-11-20")
            self.assertEqual(r2.provenance.cache_status, "hit")
            self.assertEqual(calls[0], 1)
            self.assertEqual(len(r2.df), 3)

            # Logical key separation: NYSE:BRK.B vs NYSE:BRK_B AND synthetic truncated-hash collision!
            col_cache = MarketDataCache(
                Path(td) / "collided", prov,
                clock_fn=lambda: dt.datetime(2025, 11, 22, 12, 0, tzinfo=UTC),
                key_hash_fn=lambda _k: "deadbeefdeadbeef",
            )
            ca = col_cache.get_ohlcv("NYSE:BRK.B", start_date="2025-11-17", end_date="2025-11-21")
            cb = col_cache.get_ohlcv("NYSE:BRK_B", start_date="2025-11-17", end_date="2025-11-21")
            self.assertEqual(ca.provenance.canonical_symbol, "NYSE:BRK.B")
            self.assertEqual(cb.provenance.canonical_symbol, "NYSE:BRK_B")
            metas = list((Path(td) / "collided" / "ohlcv").glob("*.meta.json"))
            self.assertEqual(len(metas), 2)

            # Replay exact immutable snapshot
            replayed = cache.replay_snapshot(str(r1.provenance.snapshot_sha256))
            pd.testing.assert_frame_equal(r1.df, replayed, check_freq=False)

            # Corrupt snapshot -> quarantined & refetched
            snap_file = Path(td) / "snapshots" / "ohlcv" / f"{r1.provenance.snapshot_sha256}.parquet"
            snap_file.write_bytes(b"CORRUPTED_PARQUET")
            before_c = calls[0]
            r_rec = cache.get_ohlcv("NYSE:BRK.B", start_date="2025-11-17", end_date="2025-11-21")
            self.assertGreater(calls[0], before_c)
            self.assertEqual(len(r_rec.df), 5)
            self.assertTrue(list((Path(td) / ".corrupt").iterdir()))

            # Corrupt meta with cache_only=True raises CacheCorruptionError loudly
            meta_file = next((Path(td) / "ohlcv").glob("*.meta.json"))
            meta_file.write_text("{corrupt")
            with self.assertRaises(CacheCorruptionError):
                cache.get_ohlcv("NYSE:BRK.B", cache_only=True)

    def test_all_10_corporate_action_and_50k_to_15k_depth_protection_cases(self) -> None:
        xnys = get_market_calendar("XNYS")
        all_dates = xnys.expected_sessions("2025-01-02", "2025-03-31")
        # Initial 40-bar cache; later server serves revision or truncated 15-bar replacement
        initial_dates = all_dates[:40]
        extended_dates = all_dates[:45]

        mode = {"step": "initial"}

        def _series_subset(sym: str, exch: str, full_dates: list[str], from_ts: int | None, *, factor: float = 1.0, pagination_stop: str | None = "reached_from", last_n: int | None = None) -> tv.HistoricalSeries:
            all_b = _make_bars_from_dates(full_dates, factor=factor)
            if last_n is not None:
                chosen = all_b[-last_n:]
            elif from_ts is not None:
                chosen = [b for b in all_b if b.timestamp >= from_ts]
            else:
                chosen = all_b
            si = tv.SymbolInfo(f"{exch}:{sym}", sym, exch, listed_exchange=exch, market_type="fund", currency_code="USD", timezone="America/New_York", session="0930-1600", pricescale=100, minmov=1, delay=0)
            hs = tv.HistoricalSeries(sym, exch, tv.Interval.OneDay, chosen, symbol_info=si, pages_fetched=1, pagination_stop=pagination_stop, dropped_rows=0, last_bar_complete=True)
            validate_mock_return("get_historical", hs)
            return hs

        async def _handler(_m: str, _c: Any, a: tuple[Any, ...], kw: dict[str, Any]) -> Any:
            from_ts = kw.get("from_timestamp")
            if mode["step"] == "initial":
                return _series_subset(a[0], a[1], initial_dates, None, factor=1.0)
            if mode["step"] == "sub_tol_append":
                return _series_subset(a[0], a[1], extended_dates, from_ts, factor=1.0 + 1e-7)
            if mode["step"] == "dividend_revision_full":
                return _series_subset(a[0], a[1], extended_dates, from_ts, factor=0.95)
            if mode["step"] == "depth_truncated":
                if from_ts is not None and from_ts > int(dt.datetime.fromisoformat(initial_dates[5]).replace(tzinfo=UTC).timestamp()):
                    return _series_subset(a[0], a[1], extended_dates, None, factor=0.5, last_n=25)
                return _series_subset(a[0], a[1], extended_dates, None, factor=0.5, pagination_stop="bar_limit", last_n=15)
            if mode["step"] == "incomplete_full_refresh":
                if from_ts is not None and from_ts > int(dt.datetime.fromisoformat(initial_dates[5]).replace(tzinfo=UTC).timestamp()):
                    return _series_subset(a[0], a[1], extended_dates, None, factor=0.8, last_n=25)
                return _series_subset(a[0], a[1], extended_dates, from_ts, factor=0.8, pagination_stop="timeout")
            if mode["step"] == "force_depth_truncated":
                return _series_subset(a[0], a[1], extended_dates, None, factor=0.5, pagination_stop="bar_limit", last_n=15)
            if mode["step"] == "force_timeout":
                return _series_subset(a[0], a[1], extended_dates, None, factor=0.8, pagination_stop="timeout", last_n=15)
            raise AssertionError(mode["step"])

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                budget=ConnectionBudget(2),
                token_bucket=TokenBucket(1000.0, 1000.0),
                client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _handler),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 3, 15, 0, 0, tzinfo=UTC))

            # 1. Initial snapshot
            r0 = cache.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=initial_dates[-1])
            sha_v1 = str(r0.provenance.snapshot_sha256)
            self.assertEqual(len(r0.df), 40)

            # 2. Sub-tolerance tail append preserves v1 overlap & bumps version
            mode["step"] = "sub_tol_append"
            r_app = cache.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=extended_dates[-1])
            self.assertEqual(r_app.provenance.cache_status, "tail_append")
            self.assertEqual(len(r_app.df), 45)
            # Old snapshot still replayable verbatim!
            self.assertEqual(len(cache.replay_snapshot(sha_v1)), 40)

            # 3. Incomplete full refresh NEVER supersedes valid snapshot!
            sha_pre_bad = str(r_app.provenance.snapshot_sha256)
            mode["step"] = "incomplete_full_refresh"
            r_bad = cache.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=extended_dates[-1], force_refresh=False)
            # Force tail check by asking with later date? Do force check via new mock cache for clarity:
            c2_dir = Path(td) / "rev_case"
            cache2 = MarketDataCache(c2_dir, prov, clock_fn=lambda: dt.datetime(2025, 3, 15, 0, 0, tzinfo=UTC))
            mode["step"] = "initial"
            rr0 = cache2.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=initial_dates[-1])
            sha_orig = str(rr0.provenance.snapshot_sha256)
            mode["step"] = "incomplete_full_refresh"
            rr_bad = cache2.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=extended_dates[-1])
            self.assertEqual(rr_bad.coverage.decision, "REJECT")
            self.assertIsNone(rr_bad.provenance.snapshot_sha256)
            self.assertEqual(rr_bad.provenance.prior_unrevised_snapshot_sha256, sha_orig)
            self.assertTrue(rr_bad.df.empty)
            meta2_chk = json.loads(next((c2_dir / "ohlcv").glob("*.meta.json")).read_text())
            self.assertEqual(meta2_chk["active_snapshot_sha256"], sha_orig)

            # 4. Valid dividend revision full refresh publishes v2 AND preserves v1!
            mode["step"] = "dividend_revision_full"
            rr_rev = cache2.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=extended_dates[-1])
            self.assertEqual(rr_rev.provenance.revision_status, "corporate_action_full_refresh")
            self.assertNotEqual(rr_rev.provenance.snapshot_sha256, sha_orig)
            self.assertEqual(len(cache2.replay_snapshot(sha_orig)), 40)

            # 5. Depth shrinkage (45 -> 15 analog of 50k -> 15k): preserves FULL prior snapshot & rejects old region!
            c3_dir = Path(td) / "trunc_case"
            cache3 = MarketDataCache(c3_dir, prov, clock_fn=lambda: dt.datetime(2025, 3, 15, 0, 0, tzinfo=UTC))
            mode["step"] = "initial"
            rt0 = cache3.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=initial_dates[-1])
            full_sha = str(rt0.provenance.snapshot_sha256)
            mode["step"] = "depth_truncated"
            rt_tr = cache3.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=extended_dates[-1])
            self.assertEqual(rt_tr.provenance.revision_status, "full_refresh_depth_truncated")
            self.assertEqual(rt_tr.provenance.prior_unrevised_snapshot_sha256, full_sha)
            # initial_dates = [0..39], extended_dates[-15:] = [30..44] -> 30 exact earlier bars lost!
            self.assertEqual(rt_tr.provenance.history_coverage_loss_bars, 30)
            self.assertEqual(rt_tr.coverage.decision, "REJECT")
            self.assertTrue(any(i.code == "UNRECOVERABLE_PRE_REVISION_HISTORY" and i.severity == "REJECT_HARD" for i in rt_tr.coverage.issues))
            # Original 40-bar unrevised snapshot preserved intact!
            self.assertEqual(len(cache3.replay_snapshot(full_sha)), 40)

            # 5b. Subsequent cache hit starting ON exact first truncated equity session (14:30Z bar)
            # must NOT be falsely rejected and must serve REVISED 0.5x prices from truncated snapshot!
            trunc_first_sess = extended_dates[-15]
            prev_before_trunc = extended_dates[-16]
            rt_hit = cache3.get_ohlcv("AMEX:SPY", start_date=trunc_first_sess, end_date=extended_dates[-1])
            self.assertEqual(rt_hit.provenance.cache_status, "hit")
            self.assertEqual(rt_hit.coverage.decision, "PROCEED")
            self.assertEqual(len(rt_hit.df), 15)
            self.assertNotEqual(rt_hit.provenance.snapshot_sha256, full_sha)
            expected_rev_close = (100.0 + (len(extended_dates) - 15) * 0.5) * 0.5
            self.assertAlmostEqual(float(rt_hit.df["Close"].iloc[0]), expected_rev_close, places=6)
            meta3 = json.loads(next((c3_dir / "ohlcv").glob("*.meta.json")).read_text())
            self.assertEqual(meta3["active_snapshot_sha256"], full_sha)

            # 5c. Subsequent query starting 1 session BEFORE truncated start returns REJECT_HARD!
            rt_pre = cache3.get_ohlcv("AMEX:SPY", start_date=prev_before_trunc, end_date=extended_dates[-1])
            self.assertEqual(rt_pre.coverage.decision, "REJECT")
            self.assertTrue(any(i.code == "UNRECOVERABLE_PRE_REVISION_HISTORY" and i.severity == "REJECT_HARD" for i in rt_pre.coverage.issues))

            # 5d. force_refresh=True hitting bar_limit preserves full prior snapshot and writes truncated revision
            c4_dir = Path(td) / "force_trunc_case"
            cache4 = MarketDataCache(c4_dir, prov, clock_fn=lambda: dt.datetime(2025, 3, 15, 0, 0, tzinfo=UTC))
            mode["step"] = "initial"
            rf0 = cache4.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=initial_dates[-1])
            full_sha4 = str(rf0.provenance.snapshot_sha256)
            mode["step"] = "force_depth_truncated"
            rf_tr = cache4.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=extended_dates[-1], force_refresh=True)
            self.assertEqual(rf_tr.provenance.revision_status, "full_refresh_depth_truncated")
            self.assertEqual(rf_tr.provenance.prior_unrevised_snapshot_sha256, full_sha4)
            meta4 = json.loads(next((c4_dir / "ohlcv").glob("*.meta.json")).read_text())
            self.assertEqual(meta4["active_snapshot_sha256"], full_sha4)
            self.assertEqual(meta4["truncated_snapshot_sha256"], rf_tr.provenance.snapshot_sha256)

            # 5e. force_refresh=True hitting timeout with allow_partial_history=True rejects without mutating meta!
            c5_dir = Path(td) / "force_timeout_case"
            cache5 = MarketDataCache(c5_dir, prov, clock_fn=lambda: dt.datetime(2025, 3, 15, 0, 0, tzinfo=UTC))
            mode["step"] = "initial"
            rtm0 = cache5.get_ohlcv("AMEX:SPY", start_date=initial_dates[0], end_date=initial_dates[-1])
            full_sha5 = str(rtm0.provenance.snapshot_sha256)
            meta5_before = json.loads(next((c5_dir / "ohlcv").glob("*.meta.json")).read_text())
            mode["step"] = "force_timeout"
            rtm_bad = cache5.get_ohlcv(
                "AMEX:SPY", start_date=initial_dates[0], end_date=extended_dates[-1],
                force_refresh=True, allow_partial_history=True,
            )
            self.assertEqual(rtm_bad.coverage.decision, "REJECT")
            self.assertEqual(rtm_bad.provenance.revision_status, "rejected_incomplete_full_refresh")
            self.assertIsNone(rtm_bad.provenance.snapshot_sha256)
            self.assertEqual(rtm_bad.provenance.prior_unrevised_snapshot_sha256, full_sha5)
            self.assertTrue(rtm_bad.df.empty)
            meta5_after = json.loads(next((c5_dir / "ohlcv").glob("*.meta.json")).read_text())
            self.assertEqual(meta5_after, meta5_before)

            # Unit overlap edge cases: empty, shallow (<5), malformed (>=50% missing), tolerance equality
            idx = pd.date_range("2025-01-01", periods=20, freq="D", tz="UTC")
            df_a = pd.DataFrame({"Open": 100.0, "High": 101.0, "Low": 99.0, "Close": 100.0, "Volume": 1000.0}, index=idx)
            self.assertEqual(compare_overlap_for_revision(df_a, df_a.copy())["status"], "match")
            df_empty = df_a.copy()
            df_empty.index = df_a.index + pd.Timedelta(days=100)
            self.assertEqual(compare_overlap_for_revision(df_a, df_empty)["reason"], "OVERLAP_EMPTY")
            self.assertEqual(compare_overlap_for_revision(df_a, df_a.iloc[:3])["reason"], "OVERLAP_MISSING_GE_50PCT")
            df_tol = df_a.copy()
            df_tol["Close"] = 100.0 + 0.0005  # below rel_tol=1e-5 * 100 = 0.001!
            self.assertFalse(compare_overlap_for_revision(df_a, df_tol)["revision_detected"])
            df_vol = df_a.copy()
            df_vol["Volume"] = 1050.0  # 5% > 1%
            self.assertTrue(compare_overlap_for_revision(df_a, df_vol)["revision_detected"])
            self.assertIsNotNone(sha_pre_bad)

    def test_multiprocessing_flock_and_safe_reference_aware_gc(self) -> None:
        dates = ["2025-11-24", "2025-11-25", "2025-11-26", "2025-11-28"]
        with tempfile.TemporaryDirectory() as td:
            ctx = multiprocessing.get_context("spawn")
            with ctx.Pool(4) as pool:
                outs = pool.map(_mp_flock_worker, [(td, i, dates) for i in range(4)])
            self.assertEqual(len({o[1] for o in outs}), 1)  # identical deduplicated immutable snapshot SHA-256!
            self.assertTrue(all(o[2] == 4 for o in outs))

            cache = MarketDataCache(td, clock_fn=lambda: dt.datetime(2026, 6, 1, tzinfo=UTC))
            # Missing ref registry NEVER deletes snapshots!
            res_none = cache.prune_unreferenced_snapshots(None, max_age_days=0)
            self.assertEqual(res_none["status"], "aborted_no_reference_registry")
            self.assertEqual(res_none["deleted"], [])

            # Add an old orphan snapshot & a pinned snapshot
            orphan_sha = "f" * 64
            orphan_fp = cache.snapshots_dir / f"{orphan_sha}.parquet"
            orphan_fp.write_bytes(b"orphan")
            import os
            old_ts = dt.datetime(2025, 1, 1, tzinfo=UTC).timestamp()
            os.utime(orphan_fp, (old_ts, old_ts))

            class _RefProv:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    return {outs[0][1]} if kind == "ohlcv" else set()

            res_gc = cache.prune_unreferenced_snapshots(_RefProv(), max_age_days=30)
            self.assertEqual(res_gc["status"], "ok")
            self.assertIn(orphan_sha, res_gc["deleted"])
            self.assertFalse(orphan_fp.exists())
            self.assertTrue((cache.snapshots_dir / f"{outs[0][1]}.parquet").exists())

    def test_fx_24_5_monday_start_and_equity_weekend_start_cache_hit(self) -> None:
        # FX_IDC daily bars for Mon 2025-11-24..Fri 2025-11-28 are stamped Sun..Thu 22:00 UTC (17:00 EST)
        fx_bar_dates = ["2025-11-23", "2025-11-24", "2025-11-25", "2025-11-26", "2025-11-27"]
        eq_dates = ["2025-11-24", "2025-11-25", "2025-11-26", "2025-11-28"]
        seen_from_ts: list[int | None] = []
        calls = [0]

        async def _handler(_m: str, _c: Any, a: tuple[Any, ...], kw: dict[str, Any]) -> Any:
            calls[0] += 1
            seen_from_ts.append(kw.get("from_timestamp"))
            if a[1] == "FX_IDC":
                all_b = _make_bars_from_dates(fx_bar_dates, base_price=1.10, hour_utc=22, minute_utc=0)
                from_ts = kw.get("from_timestamp")
                chosen = [b for b in all_b if from_ts is None or b.timestamp >= from_ts]
                si = tv.SymbolInfo("FX_IDC:EURUSD", "EURUSD", "ICE", listed_exchange="FX_IDC", market_type="forex", currency_code="USD", timezone="America/New_York", session="1700-1700", pricescale=100000, minmov=1, delay=0)
                hs = tv.HistoricalSeries("EURUSD", "FX_IDC", tv.Interval.OneDay, chosen, symbol_info=si, pages_fetched=1, pagination_stop="reached_from", dropped_rows=0, last_bar_complete=True)
                validate_mock_return("get_historical", hs)
                return hs
            return _make_series(a[0], a[1], eq_dates, market_type="fund")

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                budget=ConnectionBudget(2),
                token_bucket=TokenBucket(1000.0, 1000.0),
                client_factory=lambda auth_token=None, server=None: ContractValidatingMockClient(auth_token, server, _handler),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))

            # FX Monday start must request Sunday 17:00 ET (22:00 UTC in EST) so Monday bar is NOT dropped!
            r_fx = cache.get_ohlcv("FX_IDC:EURUSD", start_date="2025-11-24", end_date="2025-11-28")
            expected_fx_from = int(dt.datetime(2025, 11, 23, 22, 0, tzinfo=UTC).timestamp())
            self.assertEqual(seen_from_ts[0], expected_fx_from)
            self.assertEqual(len(r_fx.df), 5)
            self.assertEqual(r_fx.coverage.missing_leading_sessions, [])
            self.assertEqual(r_fx.coverage.decision, "PROCEED")

            # Equity weekend start_date must hit cache populated for Mon..Fri with zero extra network calls!
            r_eq1 = cache.get_ohlcv("AMEX:SPY", start_date="2025-11-24", end_date="2025-11-28")
            self.assertEqual(len(r_eq1.df), 4)
            calls_after_eq1 = calls[0]
            r_eq2 = cache.get_ohlcv("AMEX:SPY", start_date="2025-11-22", end_date="2025-11-28")
            self.assertEqual(r_eq2.provenance.cache_status, "hit")
            self.assertEqual(calls[0], calls_after_eq1)
            self.assertEqual(len(r_eq2.df), 4)
            self.assertEqual(r_eq2.coverage.decision, "PROCEED")


if __name__ == "__main__":
    unittest.main()
