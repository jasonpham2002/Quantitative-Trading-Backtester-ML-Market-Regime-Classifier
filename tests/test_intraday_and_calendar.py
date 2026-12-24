#!/usr/bin/env python3
"""Phase 3 deterministic unit & integration test suite.

Covers:
  - All 7 intervals (1m, 5m, 15m, 1h, 4h, 1D, 1W), 4 calendars (XNYS, XNAS,
    CRYPTO_24_7, FX_24_5), and 4 session modes (regular, extended, premarket, postmarket).
  - Live-verified tradingview-rs 0.4.7 bar-open stamps (SPY 1W incl. Tuesday after
    Monday holidays, regular 1h/4h, extended 1h, FX_IDC:EURUSD 4h & Sun 17 ET–Fri 17 ET,
    CRYPTO_24_7 Monday UTC weekly close).
  - Holidays (MLK Day, Good Friday), DST transitions (spring-forward, fall-back),
    early closes (13:00 ET), partial closing bars, overnight/extended boundaries.
  - Section 9.3 nominal annualization factors & independence from realized bar count.
  - Inclusive exchange-local date-only end_date expansion vs exact ISO-8601 UTC instants.
  - tv_cache intraday/weekly coverage, MISSING_INTRADAY_BARS_WITHIN_SESSION severity rules,
    bar-level finalization (never silently serving incomplete bars), freshness, manifest
    replay, and zero daily collapse.
  - Backtest next_bar_open execution, overnight gap fill, final pending signal unfilled,
    non-positive open rejection, holding_bars/hours/days, elapsed-year CAGR vs A/N.
  - End-to-end engine, sweep, walk-forward (ML purge_gap >= horizon), regimes, stress
    (bar_block_bootstrap + legacy alias + friction next_bar_open), mixed-calendar portfolio
    reconciliation (daily_resample 365.0 + closed-day policy, exact intersection < 5 -> 422).
  - FastAPI routes across all 7 intervals, history replay preserving interval/timestamps,
    legacy CSV non-1D -> 422, blacklisted 3h -> 422.
  - CLI scripts/fetch_data.py --intervals 1h 1D 1W + Phase 4/invalid flags exiting 2.

Zero live network calls. All state written strictly inside disposable temp directories.
"""

from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from typing import Any
from zoneinfo import ZoneInfo

# Ensure disposable temp dirs BEFORE importing project modules that touch SQLite/MPL/cache.
_BOOT_TMP = tempfile.mkdtemp(prefix="qb_p3_test_boot_")
os.environ.setdefault("QUANT_RUNS_DB_PATH", str(Path(_BOOT_TMP) / "runs.db"))
os.environ.setdefault("QUANT_TV_CACHE_ROOT", str(Path(_BOOT_TMP) / "tv_cache"))
os.environ.setdefault("MPLCONFIGDIR", str(Path(_BOOT_TMP) / "mpl"))

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
BACKEND_DIR = REPO_ROOT / "web" / "backend"
SCRIPTS_DIR = REPO_ROOT / "scripts"
for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(BACKEND_DIR), str(SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import numpy as np
import pandas as pd
from fastapi.testclient import TestClient

from backtester import Backtest
import engine as bt_engine
import fetch_data as cli_fetch
from market_calendar import (
    UTC,
    annualize_return,
    ET,
    format_series_timestamp,
    get_annualization_factor,
    get_market_calendar,
    is_datetime_bound,
    is_intraday_interval,
)
from pipeline import DataPipeline, _coerce_date_str, normalize_daily_interval, normalize_supported_interval, to_interval_frame
from portfolio import align_portfolio_sleeves, run_portfolio_simulation
from regimes import compute_regime_breakdown
from strategy import MACrossover, Strategy
from stress import run_friction_stress, run_monte_carlo
from sweep import run_parameter_sweep
from tv_cache import MarketDataCache, evaluate_coverage
from tv_provider import HistoricalFetchResult
from tv_symbols import InstrumentIdentity
from walk_forward import run_walk_forward_analysis
import app as web_app


def _make_ident(symbol: str) -> InstrumentIdentity:
    sym = symbol.upper()
    if sym.startswith("COINBASE:") or sym.startswith("BINANCE:"):
        ex, raw = sym.split(":", 1)
        return InstrumentIdentity(
            canonical_symbol=sym,
            provider_symbol=raw,
            provider_exchange=ex,
            display_exchange=ex,
            asset_class="crypto",
            instrument_type="spot",
            quote_currency="USD",
            calendar_id="CRYPTO_24_7",
        )
    if sym.startswith("FX_IDC:") or sym.startswith("OANDA:"):
        ex, raw = sym.split(":", 1)
        return InstrumentIdentity(
            canonical_symbol=sym,
            provider_symbol=raw,
            provider_exchange=ex,
            display_exchange="FX",
            asset_class="forex",
            instrument_type="forex",
            quote_currency="USD",
            calendar_id="FX_24_5",
        )
    if sym.startswith("NASDAQ:"):
        ex, raw = sym.split(":", 1)
        return InstrumentIdentity(
            canonical_symbol=sym,
            provider_symbol=raw,
            provider_exchange=ex,
            display_exchange="NASDAQ",
            asset_class="equity",
            instrument_type="stock",
            quote_currency="USD",
            calendar_id="XNAS",
        )
    ex, raw = sym.split(":", 1) if ":" in sym else ("AMEX", sym)
    return InstrumentIdentity(
        canonical_symbol=f"{ex}:{raw}",
        provider_symbol=raw,
        provider_exchange=ex,
        display_exchange="NYSE Arca",
        asset_class="etf",
        instrument_type="fund",
        quote_currency="USD",
        calendar_id="XNYS",
    )


def _synthetic_ohlcv(timestamps: list[dt.datetime], *, base: float = 100.0, amp: float = 6.0, drift: float = 0.08, seed: int = 7) -> pd.DataFrame:
    n = len(timestamps)
    rng = np.random.default_rng(seed)
    t = np.linspace(0, 6 * np.pi, max(n, 1))
    close = base + drift * np.arange(n) + amp * np.sin(t) + rng.normal(0, 0.15, n)
    close = np.maximum(close, 1.0)
    opn = np.roll(close, 1)
    opn[0] = close[0] * 0.999
    high = np.maximum(opn, close) * 1.004
    low = np.minimum(opn, close) * 0.996
    vol = np.full(n, 100_000.0)
    idx = pd.DatetimeIndex([pd.Timestamp(x).tz_convert("UTC") if getattr(x, "tzinfo", None) else pd.Timestamp(x, tz="UTC") for x in timestamps], tz="UTC", name="timestamp_utc")
    return pd.DataFrame({"Open": opn, "High": high, "Low": low, "Close": close, "Volume": vol}, index=idx)


def _build_bars_for_spec(
    cal_id: str,
    interval: str,
    start: str,
    end: str,
    *,
    session_type: str = "regular",
    base: float = 400.0,
    amp: float = 10.0,
    drift: float = 0.05,
    seed: int = 11,
) -> pd.DataFrame:
    cal = get_market_calendar(cal_id)
    if interval == "1D":
        sessions = cal.expected_sessions(start, end)
        if cal_id == "CRYPTO_24_7":
            ts = [dt.datetime.fromisoformat(f"{s}T00:00:00+00:00") for s in sessions]
        elif cal_id == "FX_24_5":
            ts = [cal.session_bounds(s).open_utc for s in sessions]
        else:
            ts = [cal.session_bounds(s).close_utc for s in sessions]
    elif interval == "1W":
        wks = cal.expected_weeks(start, end)
        ts = [w[0] for w in wks]
    else:
        ts = [b[0] for b in cal.expected_bars(start, end, interval=interval, session_type=session_type)]
    return _synthetic_ohlcv(ts, base=base, amp=amp, drift=drift, seed=seed)


class _MultiIntervalFakeResolver:
    def resolve(self, raw: str, **kwargs: Any) -> InstrumentIdentity:
        return _make_ident(raw)

    def resolve_offline(self, raw: str, **kwargs: Any) -> InstrumentIdentity:
        return _make_ident(raw)

    def search(self, query: str, limit: int = 15, **kwargs: Any) -> list[InstrumentIdentity]:
        return [_make_ident("AMEX:SPY"), _make_ident("COINBASE:BTCUSD"), _make_ident("FX_IDC:EURUSD")][:limit]


class _MultiIntervalFakeProvider:
    def __init__(self, resolver: _MultiIntervalFakeResolver, *, now_utc: str = "2025-07-10T00:00:00+00:00") -> None:
        self.resolver = resolver
        self.now_utc = now_utc
        self.fetch_count = 0
        self.last_calls: list[dict[str, Any]] = []
        self.override_fn: Any = None

    def _resolve_effective_adjustment(self, ident: InstrumentIdentity, req_adj: str) -> tuple[str, str | None]:
        if ident.asset_class in {"crypto", "forex"} and req_adj != "none":
            return "none", f"{ident.asset_class}_unadjusted_only"
        return req_adj, None

    def get_historical(
        self,
        symbol_or_ident: Any,
        *,
        interval: str = "1D",
        start_date: str | None = None,
        end_date: str | None = None,
        start_utc: dt.datetime | None = None,
        end_utc: dt.datetime | None = None,
        adjustment: str = "dividends",
        session_type: str = "regular",
        drop_incomplete_last_bar: bool = True,
        **kwargs: Any,
    ) -> HistoricalFetchResult:
        self.fetch_count += 1
        raw_sym = symbol_or_ident.canonical_symbol if hasattr(symbol_or_ident, "canonical_symbol") else str(symbol_or_ident)
        ident = self.resolver.resolve(raw_sym)
        if start_date is None and start_utc is not None:
            start_date = start_utc.astimezone(ET if ident.calendar_id in {"XNYS", "XNAS", "FX_24_5"} else UTC).date().isoformat()
        if end_date is None and end_utc is not None:
            end_date = end_utc.astimezone(ET if ident.calendar_id in {"XNYS", "XNAS", "FX_24_5"} else UTC).date().isoformat()
        self.last_calls.append({"symbol": ident.canonical_symbol, "interval": interval, "start": start_date, "end": end_date, "session": session_type})
        if self.override_fn is not None:
            return self.override_fn(ident, interval, start_date, end_date, adjustment, session_type, drop_incomplete_last_bar)

        s = (start_date or "2025-01-02")[:10]
        e = (end_date or "2025-03-31")[:10]
        if interval == "1m":
            s, e = (start_date or "2025-03-03")[:10], (end_date or "2025-03-05")[:10]
        elif interval == "5m":
            s, e = (start_date or "2025-02-24")[:10], (end_date or "2025-03-07")[:10]
        elif interval == "15m":
            s, e = (start_date or "2025-02-10")[:10], (end_date or "2025-03-14")[:10]
        elif interval == "1W":
            s, e = (start_date or "2024-01-01")[:10], (end_date or "2025-06-30")[:10]
        seed = 101 if ident.calendar_id == "XNYS" else (202 if ident.calendar_id == "CRYPTO_24_7" else 303)
        base = 400.0 if ident.calendar_id == "XNYS" else (90000.0 if ident.calendar_id == "CRYPTO_24_7" else 1.08)
        amp = 10.0 if ident.calendar_id == "XNYS" else (2500.0 if ident.calendar_id == "CRYPTO_24_7" else 0.02)
        df = _build_bars_for_spec(
            ident.calendar_id,
            interval,
            s,
            e,
            session_type=session_type,
            base=base,
            amp=amp,
            drift=0.05 if ident.calendar_id != "FX_24_5" else 0.0001,
            seed=seed,
        )
        eff_adj, adj_reason = self._resolve_effective_adjustment(ident, adjustment)
        return HistoricalFetchResult(
            df=df,
            identity=ident,
            interval=interval,
            requested_adjustment=adjustment,
            effective_adjustment=eff_adj,
            adjustment_fallback_reason=adj_reason,
            requested_session_type=session_type,
            effective_session_type=session_type,
            data_server="prodata",
            pagination_stop="reached_from",
            pages_fetched=1,
            dropped_rows_upstream=0,
            dropped_rows_local=0,
            duplicates_removed=0,
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            feed_delay_sec=0,
            fetched_at_utc=self.now_utc,
            retry_attempts=0,
            raw_symbol_info={"id": ident.canonical_symbol, "exchange": ident.provider_exchange},
        )


class _CrossingStrategy(Strategy):
    def __init__(self, df: pd.DataFrame, signals: list[int], *, bar_interval: str = "1h", session_type: str = "regular", calendar_id: str = "XNYS") -> None:
        super().__init__(df, bar_interval=bar_interval, session_type=session_type, calendar_id=calendar_id)
        self._signals = np.asarray(signals, dtype=int)

    def generate_signal(self):
        self.data["signal"] = self._signals
        return self._signals


class TestMarketCalendarAndAnnualization(unittest.TestCase):
    def test_daily_session_cutoffs_and_typed_pipeline_bounds(self):
        ny = get_market_calendar("XNYS")
        now = dt.datetime.fromisoformat("2025-04-08T21:30:00Z")
        for session in ("extended", "postmarket"):
            opened, closed = ny.latest_expected_finalized_bar("1D", session, now_utc=now)
            self.assertEqual(closed, dt.datetime.fromisoformat("2025-04-08T00:00Z"))
            self.assertTrue(ny.is_cache_fresh(opened, interval="1D", session_type=session, now_utc=now))
        pre_now = dt.datetime.fromisoformat("2025-04-08T13:30:05Z")
        self.assertEqual(ny.latest_expected_finalized_bar("1D", "premarket", now_utc=pre_now)[1],
                         pre_now - dt.timedelta(seconds=5))
        self.assertLess(ny.latest_expected_finalized_bar("1D", "premarket", now_utc=pre_now, feed_delay_sec=1)[1].day, 8)
        start = pd.Timestamp("2025-04-07 10:30", tz="America/New_York")
        self.assertEqual(_coerce_date_str(start), "2025-04-07T14:30:00Z")
        self.assertEqual(_coerce_date_str(start.to_pydatetime()), "2025-04-07T14:30:00Z")
        self.assertEqual(DataPipeline(start, now, interval="1h").interval, "1h")
        with self.assertRaises(ValueError):
            DataPipeline(start, now, "1D", interval="1h")

    def test_short_window_overflow_and_stress_factor(self):
        from schemas import MonteCarloRequest, FrictionStressRequest

        self.assertIsNone(annualize_return(0.05, 525600))
        self.assertAlmostEqual(annualize_return(0.1, 2), 0.21)
        points = [dict(date=f"2025-01-0{i}", close=100, signal=0) for i in range(1, 7)]
        for model, kw in [(MonteCarloRequest, {}), (FrictionStressRequest, {"price_series": points})]:
            with self.assertRaisesRegex(ValueError, "annualization_factor"):
                model(interval="1h", **kw)
            self.assertEqual(model(interval="1h", annualization_factor=8760, **kw).annualization_factor, 8760)

    def test_exact_mixed_cadence_preserves_each_instant(self):
        def sleeve(step):
            times = pd.date_range("2025-01-01", periods=48 // step, freq=f"{step}h", tz="UTC")
            return dict(run_id=str(step), interval=f"{step}h", calendar_id="CRYPTO_24_7",
                        equity_series=[dict(date=x.isoformat(), timestamp=int(x.timestamp()), equity=100+i/100)
                                       for i, x in enumerate(times)])
        for sleeves in ([sleeve(1), sleeve(4)], [sleeve(4), sleeve(1)]):
            result = run_portfolio_simulation(sleeves, {"calendar_reconciliation": "exact_timestamp_intersection"})
            self.assertEqual(result["metadata"]["effective_interval"], "4h")
            self.assertEqual(result["metadata"]["annualization_factor"], 2190)
            self.assertEqual(len({p["date"] for p in result["series"]}), 12)
            self.assertTrue(all("T" in p["date"] for p in result["series"]))

    def test_nominal_annualization_table_and_count_independence(self) -> None:
        # US Equities regular & extended (§9.3)
        expected_us_reg = {
            "1m": 98280.0,
            "5m": 19656.0,
            "15m": 6552.0,
            "1h": 1764.0,
            "4h": 504.0,
            "1D": 252.0,
            "1W": 52.0,
        }
        for iv, exp in expected_us_reg.items():
            f_xnys, b_xnys = get_annualization_factor("XNYS", iv, "regular")
            f_xnas, _ = get_annualization_factor("XNAS", iv, "regular")
            self.assertEqual(f_xnys, exp, f"XNYS regular {iv}")
            self.assertEqual(f_xnas, exp, f"XNAS regular {iv}")
            self.assertIn("independent of actual bar count", b_xnys)

        expected_us_ext = {"1m": 241920.0, "5m": 48384.0, "15m": 16128.0, "1h": 4032.0, "4h": 1008.0, "1D": 252.0, "1W": 52.0}
        for iv, exp in expected_us_ext.items():
            f, _ = get_annualization_factor("XNYS", iv, "extended")
            self.assertEqual(f, exp, f"XNYS extended {iv}")

        expected_crypto = {"1m": 525600.0, "5m": 105120.0, "15m": 35040.0, "1h": 8760.0, "4h": 2190.0, "1D": 365.0, "1W": 52.0}
        for iv, exp in expected_crypto.items():
            f, _ = get_annualization_factor("CRYPTO_24_7", iv, "regular")
            self.assertEqual(f, exp, f"CRYPTO_24_7 {iv}")

        expected_fx = {"1m": 374400.0, "5m": 74880.0, "15m": 24960.0, "1h": 6240.0, "4h": 1560.0, "1D": 260.0, "1W": 52.0}
        for iv, exp in expected_fx.items():
            f, b = get_annualization_factor("FX_24_5", iv, "regular")
            self.assertEqual(f, exp, f"FX_24_5 {iv}")
            self.assertIn("nominal", b.lower())

        # Independence from realized session count in 2024/2025/2026 (FX has 261/262 weekdays depending on year).
        fx_cal = get_market_calendar("FX_24_5")
        realized_2025 = fx_cal.count_expected_sessions("2025-01-01", "2025-12-31")
        f_fx_1d, _ = get_annualization_factor("FX_24_5", "1D", "regular")
        self.assertEqual(f_fx_1d, 260.0)
        self.assertNotEqual(float(realized_2025), f_fx_1d)

    def test_live_verified_stamps_holidays_dst_and_early_closes(self) -> None:
        ny = get_market_calendar("XNYS")

        # SPY 1W stamps at first trading day 09:30 ET — MLK Day (Mon 2025-01-20) -> Tue 2025-01-21 09:30 ET
        wks = ny.expected_weeks("2025-01-13", "2025-01-26")
        mlk_week = [w for w in wks if w[0].astimezone(ET).date() == dt.date(2025, 1, 21)]
        self.assertEqual(len(mlk_week), 1)
        self.assertEqual(mlk_week[0][0].astimezone(ET).strftime("%Y-%m-%d %H:%M"), "2025-01-21 09:30")

        # Good Friday 2025-04-18 closed -> week closes Thursday 2025-04-17 16:00 ET
        gf_wks = ny.expected_weeks("2025-04-14", "2025-04-20")
        self.assertEqual(len(gf_wks), 1)
        self.assertEqual(gf_wks[0][1].astimezone(ET).strftime("%Y-%m-%d %H:%M"), "2025-04-17 16:00")

        # Regular 1h starts 09:30..15:30 ET (7 bars, bar 7 is 30m closing bar)
        b_1h = ny.expected_bars_in_session("2025-03-07", "1h", "regular")
        self.assertEqual([x[0].astimezone(ET).strftime("%H:%M") for x in b_1h], ["09:30", "10:30", "11:30", "12:30", "13:30", "14:30", "15:30"])
        self.assertEqual((ny.bar_close_utc(b_1h[-1][0], "1h", "regular") - b_1h[-1][0]).total_seconds(), 1800.0)

        # Regular 4h starts 09:30 and 13:30 ET (2 bars, bar 2 is 150m closing bar)
        b_4h = ny.expected_bars_in_session("2025-03-07", "4h", "regular")
        self.assertEqual([x[0].astimezone(ET).strftime("%H:%M") for x in b_4h], ["09:30", "13:30"])
        self.assertEqual((ny.bar_close_utc(b_4h[-1][0], "4h", "regular") - b_4h[-1][0]).total_seconds(), 9000.0)

        # Extended 1h starts 04:00..19:00 ET (16 bars)
        b_ext = ny.expected_bars_in_session("2025-03-07", "1h", "extended")
        self.assertEqual(len(b_ext), 16)
        self.assertEqual(b_ext[0][0].astimezone(ET).strftime("%H:%M"), "04:00")
        self.assertEqual(b_ext[-1][0].astimezone(ET).strftime("%H:%M"), "19:00")

        # Premarket 1h (04:00..09:00, 6 bars, last 30m) and Postmarket 1h (16:00..19:00, 4 bars)
        b_pre = ny.expected_bars_in_session("2025-03-07", "1h", "premarket")
        self.assertEqual([x[0].astimezone(ET).strftime("%H:%M") for x in b_pre], ["04:00", "05:00", "06:00", "07:00", "08:00", "09:00"])
        self.assertEqual((ny.bar_close_utc(b_pre[-1][0], "1h", "premarket") - b_pre[-1][0]).total_seconds(), 1800.0)
        b_post = ny.expected_bars_in_session("2025-03-07", "1h", "postmarket")
        self.assertEqual([x[0].astimezone(ET).strftime("%H:%M") for x in b_post], ["16:00", "17:00", "18:00", "19:00"])

        # Early close 2025-07-03 (13:00 ET): 1h = 4 bars, 4h = 1 bar (3.5h), 1m = 210, 5m = 42, 15m = 14
        self.assertTrue(ny.is_early_close("2025-07-03"))
        self.assertEqual([x[0].astimezone(ET).strftime("%H:%M") for x in ny.expected_bars_in_session("2025-07-03", "1h", "regular")], ["09:30", "10:30", "11:30", "12:30"])
        self.assertEqual([x[0].astimezone(ET).strftime("%H:%M") for x in ny.expected_bars_in_session("2025-07-03", "4h", "regular")], ["09:30"])
        self.assertEqual(len(ny.expected_bars_in_session("2025-07-03", "1m", "regular")), 210)
        self.assertEqual(len(ny.expected_bars_in_session("2025-07-03", "5m", "regular")), 42)
        self.assertEqual(len(ny.expected_bars_in_session("2025-07-03", "15m", "regular")), 14)

        # DST transitions: 2025-03-07 (EST, UTC-5) -> 2025-03-10 (EDT, UTC-4), and 2025-10-31 (EDT) -> 2025-11-03 (EST)
        est_open = ny.expected_bars_in_session("2025-03-07", "1h", "regular")[0][0]
        edt_open = ny.expected_bars_in_session("2025-03-10", "1h", "regular")[0][0]
        self.assertEqual(est_open.strftime("%H:%M"), "14:30")
        self.assertEqual(edt_open.strftime("%H:%M"), "13:30")
        oct_open = ny.expected_bars_in_session("2025-10-31", "1h", "regular")[0][0]
        nov_open = ny.expected_bars_in_session("2025-11-03", "1h", "regular")[0][0]
        self.assertEqual(oct_open.strftime("%H:%M"), "13:30")
        self.assertEqual(nov_open.strftime("%H:%M"), "14:30")

        # FX_24_5: 4h starts at 17, 21, 01, 05, 09, 13 ET; Sun 17 ET open – Fri 17 ET close
        fx = get_market_calendar("FX_24_5")
        fx_4h = fx.expected_bars_in_session("2025-03-10", "4h", "regular")
        self.assertEqual([x[0].astimezone(ET).strftime("%H:%M") for x in fx_4h], ["17:00", "21:00", "01:00", "05:00", "09:00", "13:00"])
        fx_wk = fx.expected_weeks("2025-03-09", "2025-03-15")
        self.assertEqual(len(fx_wk), 1)
        self.assertEqual(fx_wk[0][0].astimezone(ET).strftime("%a %H:%M"), "Sun 17:00")
        self.assertEqual(fx_wk[0][1].astimezone(ET).strftime("%a %H:%M"), "Fri 17:00")

        # CRYPTO_24_7: continuous UTC + Monday 00:00 UTC weekly boundary
        crypto = get_market_calendar("CRYPTO_24_7")
        cr_wk = crypto.expected_weeks("2025-03-03", "2025-03-09")
        self.assertEqual(len(cr_wk), 1)
        self.assertEqual(cr_wk[0][0].strftime("%Y-%m-%dT%H:%M:%SZ"), "2025-03-03T00:00:00Z")

    def test_inclusive_date_only_end_and_exact_iso_instant_slicing(self) -> None:
        ny = get_market_calendar("XNYS")
        df = _build_bars_for_spec("XNYS", "1h", "2025-03-06", "2025-03-07", session_type="regular")
        self.assertFalse(is_datetime_bound("2025-03-07"))
        self.assertTrue(is_datetime_bound("2025-03-07T16:30:00Z"))

        # Date-only end_date="2025-03-07" MUST include all 7 bars on 2025-03-07 (incl. 15:30 ET = 20:30 UTC).
        sl_day = ny.filter_df_by_session_dates(df, "2025-03-06", "2025-03-07")
        self.assertEqual(len(sl_day), 14)
        self.assertEqual(sl_day.index[-1].astimezone(ET).strftime("%Y-%m-%d %H:%M"), "2025-03-07 15:30")

        # Exact ISO-8601 instant end_date="2025-03-07T16:30:00Z" (11:30 ET) stops cleanly at 16:30 UTC.
        sl_inst = ny.filter_df_by_session_dates(df, "2025-03-07T14:30:00Z", "2025-03-07T16:30:00Z")
        self.assertEqual([t.strftime("%H:%M") for t in sl_inst.index], ["14:30", "15:30", "16:30"])

        # Daily compatibility check: normalize_daily_interval remains daily-only; normalize_supported_interval handles all 7.
        self.assertEqual(normalize_daily_interval("1D"), "1D")
        with self.assertRaises(ValueError):
            normalize_daily_interval("1h")
        for iv in ("1m", "5m", "15m", "1h", "4h", "1D", "1W"):
            self.assertEqual(normalize_supported_interval(iv), iv)

        # Dual-field formatting preserves YYYY-MM-DD for 1D/1W and UTC ISO Z for intraday.
        ts_1d = format_series_timestamp(pd.Timestamp("2025-03-07T21:00:00Z"), interval="1D", calendar=ny)
        ts_1h = format_series_timestamp(pd.Timestamp("2025-03-07T14:30:00Z"), interval="1h", calendar=ny)
        self.assertEqual(ts_1d["date"], "2025-03-07")
        self.assertEqual(ts_1d["exchange_date"], "2025-03-07")
        self.assertIsInstance(ts_1d["timestamp"], int)
        self.assertEqual(ts_1h["date"], "2025-03-07T14:30:00Z")
        self.assertEqual(ts_1h["exchange_date"], "2025-03-07")
        self.assertEqual(ts_1h["timestamp"], int(dt.datetime(2025, 3, 7, 14, 30, tzinfo=UTC).timestamp()))


class TestCacheCoverageAndFinalization(unittest.TestCase):
    def test_intraday_missing_bar_severity_and_finalization_no_daily_collapse(self) -> None:
        ny = get_market_calendar("XNYS")
        full = _build_bars_for_spec("XNYS", "1h", "2025-03-03", "2025-03-07", session_type="regular")
        self.assertEqual(len(full), 35)

        # Regular session: 2/35 missing (~5.7% <= 15%) -> WARN (PROCEED/WARN)
        df_warn = full.drop(full.index[[3, 10]])
        rep_warn, _, _ = evaluate_coverage(
            df_warn,
            calendar=ny,
            interval="1h",
            session_type="regular",
            requested_start_date="2025-03-03",
            requested_end_date="2025-03-07",
            pagination_stop="reached_from",
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            now_utc=dt.datetime(2025, 3, 8, 12, 0, tzinfo=UTC),
        )
        self.assertEqual((rep_warn.expected_sessions_count, rep_warn.actual_sessions_count), (5, 5))
        codes_warn = {i.code: i.severity for i in rep_warn.issues}
        self.assertEqual(codes_warn.get("MISSING_INTRADAY_BARS_WITHIN_SESSION"), "WARN")

        # Regular session: 8/35 missing (~22.9% > 15%) -> REJECT_OVERRIDABLE
        df_rej = full.drop(full.index[[1, 2, 3, 8, 9, 10, 15, 16]])
        rep_rej, _, _ = evaluate_coverage(
            df_rej,
            calendar=ny,
            interval="1h",
            session_type="regular",
            requested_start_date="2025-03-03",
            requested_end_date="2025-03-07",
            pagination_stop="reached_from",
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            now_utc=dt.datetime(2025, 3, 8, 12, 0, tzinfo=UTC),
        )
        codes_rej = {i.code: i.severity for i in rep_rej.issues}
        self.assertEqual(codes_rej.get("MISSING_INTRADAY_BARS_WITHIN_SESSION"), "REJECT_OVERRIDABLE")
        self.assertEqual(rep_rej.decision, "REJECT")

        # Extended session: >15% missing bars stays WARN (sparse extended liquidity is normal)
        ext_full = _build_bars_for_spec("XNYS", "1h", "2025-03-03", "2025-03-04", session_type="extended")
        ext_sparse = ext_full.drop(ext_full.index[[1, 2, 3, 4, 5, 6, 7, 8]])
        rep_ext, _, _ = evaluate_coverage(
            ext_sparse,
            calendar=ny,
            interval="1h",
            session_type="extended",
            requested_start_date="2025-03-03",
            requested_end_date="2025-03-04",
            pagination_stop="reached_from",
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            now_utc=dt.datetime(2025, 3, 8, 12, 0, tzinfo=UTC),
        )
        self.assertEqual(
            {i.code: i.severity for i in rep_ext.issues}.get("MISSING_INTRADAY_BARS_WITHIN_SESSION"),
            "WARN",
        )

        # Incomplete last bar dropped when drop_incomplete_last_bar=True, never silently served in finalized df.
        rep_inc, fin_df, prov_df = evaluate_coverage(
            full,
            calendar=ny,
            interval="1h",
            session_type="regular",
            requested_start_date="2025-03-03",
            requested_end_date="2025-03-07",
            pagination_stop="reached_from",
            is_complete_upstream=True,
            last_bar_complete_upstream=False,
            drop_incomplete_last_bar=True,
            now_utc=dt.datetime(2025, 3, 7, 20, 45, tzinfo=UTC),
        )
        self.assertEqual(len(fin_df), len(full) - 1)
        self.assertIsNotNone(prov_df)
        self.assertEqual(len(prov_df), 1)
        self.assertNotIn(full.index[-1], fin_df.index)

        # Weekly coverage check preserves weekly UTC stamps (no daily collapse).
        wk_df = _build_bars_for_spec("XNYS", "1W", "2025-01-01", "2025-03-31")
        out_wk = to_interval_frame(wk_df, interval="1W", calendar_id="XNYS")
        self.assertIsInstance(out_wk.index, pd.DatetimeIndex)
        self.assertEqual(str(out_wk.index.tz), "UTC")
        self.assertEqual(len(out_wk), len(wk_df))

        # Intraday cache round-trip + manifest replay preserves UTC index and exact timestamps.
        with tempfile.TemporaryDirectory(prefix="qb_p3_cache_") as td:
            res = _MultiIntervalFakeResolver()
            prov = _MultiIntervalFakeProvider(res)
            cache = MarketDataCache(cache_root=Path(td), provider=prov, clock_fn=lambda: dt.datetime.fromisoformat(prov.now_utc))
            c1 = cache.get_ohlcv("AMEX:SPY", interval="1h", start_date="2025-03-03", end_date="2025-03-07", session_type="regular")
            self.assertEqual(len(c1.df), 35)
            self.assertEqual(c1.df.index[-1].astimezone(ET).strftime("%Y-%m-%d %H:%M"), "2025-03-07 15:30")
            c2 = cache.get_ohlcv(
                "AMEX:SPY",
                interval="1h",
                start_date="2025-03-03",
                end_date="2025-03-07",
                session_type="regular",
                replay_manifest_id=c1.provenance.replay_manifest_id,
                snapshot_sha256=c1.provenance.snapshot_sha256,
            )
            self.assertEqual(c2.provenance.served_from, "manifest_replay")
            self.assertEqual(len(c2.df), 35)
            self.assertEqual(list(c2.df.index), list(c1.df.index))


class TestBacktesterAnalyticsAndPortfolio(unittest.TestCase):
    def test_next_bar_open_gap_fill_pending_signal_and_holding_durations(self) -> None:
        ts = [
            dt.datetime(2025, 3, 3, 14, 30, tzinfo=UTC),
            dt.datetime(2025, 3, 3, 15, 30, tzinfo=UTC),
            dt.datetime(2025, 3, 3, 16, 30, tzinfo=UTC),
            dt.datetime(2025, 3, 3, 17, 30, tzinfo=UTC),
            dt.datetime(2025, 3, 3, 18, 30, tzinfo=UTC),
        ]
        # Signal fires buy at bar 0 close (100), executes at bar 1 open (105 gap up);
        # sell signal at bar 2 close (108), executes at bar 3 open (110); buy signal at final bar 4 -> pending unfilled.
        df = pd.DataFrame(
            {
                "Open": [100.0, 105.0, 106.0, 110.0, 109.0],
                "High": [101.0, 107.0, 109.0, 111.0, 110.0],
                "Low": [99.0, 104.0, 105.0, 108.0, 108.0],
                "Close": [100.0, 106.0, 108.0, 109.0, 109.5],
                "Volume": [1000.0] * 5,
            },
            index=pd.DatetimeIndex(ts, tz="UTC", name="timestamp_utc"),
        )
        bt = Backtest(
            df,
            _CrossingStrategy(df, [1, 1, 0, 0, 1]),
            starting_cash=10_000.0,
            annualization_factor=1764.0,
            annualization_basis="XNYS 1h regular nominal",
            execution_mode="next_bar_open",
        )
        bt.run()
        self.assertTrue(bt.pending_unfilled_final_signal)
        self.assertEqual(len(bt.trades_list), 1)
        tr = bt.trades_list[0]
        self.assertAlmostEqual(tr["entry_price"], 105.0, places=6)
        self.assertAlmostEqual(tr["exit_price"], 110.0, places=6)
        self.assertEqual(tr["holding_bars"], 2)
        self.assertAlmostEqual(tr["holding_hours"], 2.0, places=4)
        self.assertEqual(tr["holding_days"], 0)

        # Non-positive Open rejected under next_bar_open
        bad_df = df.copy()
        bad_df.iloc[1, bad_df.columns.get_loc("Open")] = 0.0
        with self.assertRaises(ValueError):
            Backtest(bad_df, _CrossingStrategy(bad_df, [1, 1, 0, 0, 0]), execution_mode="next_bar_open").run()

    def test_engine_sweep_wfa_regimes_stress_and_mixed_portfolio(self) -> None:
        with tempfile.TemporaryDirectory(prefix="qb_p3_eng_") as td:
            res = _MultiIntervalFakeResolver()
            prov = _MultiIntervalFakeProvider(res)
            cache = MarketDataCache(cache_root=Path(td) / "cache", provider=prov, clock_fn=lambda: dt.datetime.fromisoformat(prov.now_utc))

            # 1h equity backtest via engine
            r1h = bt_engine.run_backtest(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MACrossover",
                    "interval": "1h",
                    "session_type": "regular",
                    "execution_mode": "next_bar_open",
                    "start_date": "2025-01-02",
                    "end_date": "2025-03-31",
                    "params": {"short_window": 10, "long_window": 30},
                },
                cache=cache,
            ).to_dict()
            for field in ("annualization_factor", "annualization_basis", "calendar_id"):
                self.assertEqual(r1h["metadata"]["data_provenance"][field], r1h["metadata"][field])
            self.assertEqual(r1h["metadata"]["interval"], "1h")
            self.assertEqual(r1h["metadata"]["annualization_factor"], 1764.0)
            self.assertEqual(r1h["metadata"]["execution_mode"], "next_bar_open")
            self.assertIn("T", r1h["equity_curve"][0]["date"])
            self.assertIsInstance(r1h["equity_curve"][0]["timestamp"], int)
            self.assertEqual(len(r1h["equity_curve"][0]["exchange_date"]), 10)
            self.assertIsNotNone(r1h["regime_breakdown"])
            self.assertEqual(r1h["regime_breakdown"]["annualization_factor"], 1764.0)
            self.assertEqual(r1h["regime_breakdown"]["unit_label"], "bars")

            # Parameter sweep on 1h
            sw = run_parameter_sweep(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MACrossover",
                    "interval": "1h",
                    "execution_mode": "next_bar_open",
                    "start_date": "2025-01-02",
                    "end_date": "2025-03-31",
                    "x_axis": {"name": "short_window", "label": "Short", "type": "integer", "min": 5, "max": 15, "steps": 2},
                    "y_axis": {"name": "long_window", "label": "Long", "type": "integer", "min": 20, "max": 40, "steps": 2},
                },
                cache=cache,
            )
            self.assertEqual(sw["metadata"]["interval"], "1h")
            self.assertEqual(sw["metadata"]["annualization_factor"], 1764.0)

            # Walk-Forward Analysis on 1h + ML purge_gap < 5 rejected
            wfa = run_walk_forward_analysis(
                {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "MACrossover",
                    "interval": "1h",
                    "execution_mode": "next_bar_open",
                    "start_date": "2025-01-02",
                    "end_date": "2025-03-31",
                    "mode": "rolling",
                    "n_folds": 3,
                    "train_ratio": 0.55,
                    "purge_gap": 5,
                },
                cache=cache,
            )
            self.assertEqual(wfa["metadata"]["interval"], "1h")
            self.assertEqual(wfa["metadata"]["annualization_factor"], 1764.0)
            self.assertIn("T", wfa["stitched_curve"][0]["date"])
            self.assertIsInstance(wfa["stitched_curve"][0]["timestamp"], int)
            with self.assertRaises(ValueError):
                run_walk_forward_analysis(
                    {
                        "dataset_id": "AMEX:SPY",
                        "strategy": "MLHybridStrategy",
                        "interval": "1h",
                        "start_date": "2025-01-02",
                        "end_date": "2025-03-31",
                        "n_folds": 3,
                        "purge_gap": 2,
                        "params": {"model_type": "logistic_regression", "feature_set": "basic", "base_strategy": "MACrossover"},
                    },
                    cache=cache,
                )

            # Stress: bar_block_bootstrap & legacy daily_block_bootstrap alias
            eq_vals = [float(p["equity"]) for p in r1h["equity_curve"]]
            rets = [(eq_vals[i] / eq_vals[i - 1]) - 1.0 for i in range(1, len(eq_vals))]
            mc_bar = run_monte_carlo(
                {
                    "method": "bar_block_bootstrap",
                    "n_simulations": 500,
                    "block_size": 5,
                    "seed": 42,
                    "starting_capital": 100_000.0,
                    "trade_returns": [],
                    "bar_returns": rets,
                    "actual_equity": eq_vals,
                    "interval": "1h",
                    "annualization_factor": 1764.0,
                }
            )
            self.assertEqual(mc_bar["metadata"]["method_canonical"], "bar_block_bootstrap")
            self.assertEqual(mc_bar["metadata"]["block_unit"], "bars")
            self.assertEqual(mc_bar["metadata"]["interval"], "1h")

            mc_leg = run_monte_carlo(
                {
                    "method": "daily_block_bootstrap",
                    "n_simulations": 500,
                    "block_size": 5,
                    "seed": 42,
                    "starting_capital": 100_000.0,
                    "trade_returns": [],
                    "daily_returns": rets,
                    "actual_equity": eq_vals,
                }
            )
            self.assertEqual(mc_leg["metadata"]["recommended_method"], "daily_block_bootstrap")
            self.assertEqual(mc_leg["metadata"]["recommended_method_canonical"], "bar_block_bootstrap")

            # Friction stress next_bar_open requires positive finite open & preserves UTC timestamps
            f_pts = [
                {
                    "date": p["date"],
                    "timestamp": p["timestamp"],
                    "exchange_date": p["exchange_date"],
                    "open": p["open"],
                    "close": p["close"],
                    "signal": p["signal"],
                }
                for p in r1h["equity_curve"][:40]
            ]
            fr_ok = run_friction_stress(
                {
                    "price_series": f_pts,
                    "starting_capital": 100_000.0,
                    "max_bps": 50.0,
                    "steps": 5,
                    "interval": "1h",
                    "execution_mode": "next_bar_open",
                    "annualization_factor": 1764.0,
                }
            )
            self.assertEqual(fr_ok["metadata"]["execution_mode"], "next_bar_open")
            self.assertEqual(fr_ok["metadata"]["annualization_factor"], 1764.0)
            bad_pts = [dict(x) for x in f_pts]
            bad_pts[1]["open"] = -5.0
            with self.assertRaises(ValueError):
                run_friction_stress({"price_series": bad_pts, "execution_mode": "next_bar_open", "max_bps": 50.0, "steps": 5})

            # Mixed-calendar portfolio: AMEX:SPY 1D + COINBASE:BTCUSD 1h
            r_spy = bt_engine.run_backtest(
                {"dataset_id": "AMEX:SPY", "strategy": "MACrossover", "interval": "1D", "start_date": "2025-01-02", "end_date": "2025-03-31", "params": {"short_window": 5, "long_window": 15}},
                cache=cache,
            ).to_dict()
            r_btc = bt_engine.run_backtest(
                {"dataset_id": "COINBASE:BTCUSD", "strategy": "MACrossover", "interval": "1h", "start_date": "2025-01-02", "end_date": "2025-03-31", "params": {"short_window": 10, "long_window": 30}},
                cache=cache,
            ).to_dict()
            sleeves = [
                {"run_id": "s1", "label": "SPY 1D", "ticker": "SPY", "strategy_label": "MA", "interval": "1D", "calendar_id": "XNYS", "equity_series": r_spy["equity_curve"]},
                {"run_id": "s2", "label": "BTC 1h", "ticker": "BTCUSD", "strategy_label": "MA", "interval": "1h", "calendar_id": "CRYPTO_24_7", "equity_series": r_btc["equity_curve"]},
            ]
            port = run_portfolio_simulation(sleeves, {"alignment": "union", "calendar_reconciliation": "daily_resample", "weighting": "equal"})
            self.assertTrue(port["metadata"]["mixed_calendar_detected"])
            self.assertEqual(port["metadata"]["annualization_factor"], 365.0)
            self.assertEqual(port["metadata"]["closed_day_policy"], "closed_market_zero_return_ffill_nav")
            self.assertGreater(len(port["series"]), 50)

            exact, meta = align_portfolio_sleeves(sleeves, {"calendar_reconciliation": "exact_timestamp_intersection"})
            shared = set(pt["timestamp"] for pt in sleeves[0]["equity_series"]) & set(pt["timestamp"] for pt in sleeves[1]["equity_series"])
            self.assertEqual([int(x.timestamp()) for x in exact.index], sorted(shared))
            self.assertEqual(meta["annualization_factor"], 252.0)

            # Homogeneous intraday with offset bar anchors (SPY 1h :30 vs BTC 1h :00 -> 0 shared timestamps)
            sleeves_1h = [
                {"run_id": "s1h", "label": "SPY 1h", "ticker": "SPY", "strategy_label": "MA", "interval": "1h", "calendar_id": "XNYS", "equity_series": r1h["equity_curve"]},
                {"run_id": "s2", "label": "BTC 1h", "ticker": "BTCUSD", "strategy_label": "MA", "interval": "1h", "calendar_id": "CRYPTO_24_7", "equity_series": r_btc["equity_curve"]},
            ]
            with self.assertRaises(ValueError):
                align_portfolio_sleeves(sleeves_1h, {"alignment": "intersection", "calendar_reconciliation": "exact_timestamp_intersection"})


class TestApiAllIntervalsAndCli(unittest.TestCase):
    @staticmethod
    def _wait_job(client: TestClient, run_id: str, timeout_s: float = 15.0) -> dict[str, Any]:
        import time
        deadline = time.monotonic() + timeout_s
        last: dict[str, Any] = {}
        while time.monotonic() < deadline:
            r = client.get(f"/api/jobs/{run_id}")
            if r.status_code == 200:
                last = r.json()
                if last.get("status") in ("completed", "failed", "cancelled"):
                    return last
            time.sleep(0.05)
        raise AssertionError(f"Timed out waiting for job {run_id}: {last}")

    def test_api_all_seven_intervals_portfolio_422_and_cli_intervals(self) -> None:
        with tempfile.TemporaryDirectory(prefix="qb_p3_api_") as td:
            td_path = Path(td)
            res = _MultiIntervalFakeResolver()
            prov = _MultiIntervalFakeProvider(res)
            cache = MarketDataCache(cache_root=td_path / "cache", provider=prov, clock_fn=lambda: dt.datetime.fromisoformat(prov.now_utc))
            app = web_app.create_app(db_path=td_path / "runs.db", cache_root=td_path / "cache", cache=cache, resolver=res)
            try:
                client = TestClient(app)
                for iv in ("1m", "5m", "15m", "1h", "4h", "1D", "1W"):
                    payload: dict[str, Any] = {
                        "dataset_id": "AMEX:SPY",
                        "strategy": "MACrossover",
                        "interval": iv,
                        "params": {"short_window": 3, "long_window": 8},
                    }
                    if iv == "1m":
                        payload.update({"start_date": "2025-03-03", "end_date": "2025-03-05"})
                    elif iv == "5m":
                        payload.update({"start_date": "2025-02-24", "end_date": "2025-03-07"})
                    elif iv == "15m":
                        payload.update({"start_date": "2025-02-10", "end_date": "2025-03-14"})
                    elif iv == "1W":
                        payload.update({"start_date": "2024-01-01", "end_date": "2025-06-30"})
                    else:
                        payload.update({"start_date": "2025-01-02", "end_date": "2025-03-31"})

                    resp = client.post("/api/backtest", json=payload)
                    self.assertEqual(resp.status_code, 200, f"interval={iv} failed: {resp.text}")
                    data = resp.json()
                    self.assertEqual(data["metadata"]["interval"], iv)
                    if is_intraday_interval(iv):
                        self.assertIn("T", data["equity_curve"][0]["date"])
                        self.assertIsInstance(data["equity_curve"][0]["timestamp"], int)
                        self.assertEqual(len(data["equity_curve"][0]["exchange_date"]), 10)

                # Persist 1h SPY, 1D SPY, and 1h BTCUSD runs via POST /api/runs and poll to completion
                saved_ids: dict[str, str] = {}
                for tag, body in (
                    ("spy_1d", {"dataset_id": "AMEX:SPY", "strategy": "MACrossover", "interval": "1D", "start_date": "2025-01-02", "end_date": "2025-03-31", "params": {"short_window": 3, "long_window": 8}}),
                    ("spy_1h", {"dataset_id": "AMEX:SPY", "strategy": "MACrossover", "interval": "1h", "start_date": "2025-01-02", "end_date": "2025-03-31", "execution_mode": "next_bar_open", "params": {"short_window": 5, "long_window": 15}}),
                    ("btc_1h", {"dataset_id": "COINBASE:BTCUSD", "strategy": "MACrossover", "interval": "1h", "start_date": "2025-01-02", "end_date": "2025-03-31", "params": {"short_window": 5, "long_window": 15}}),
                ):
                    r_sub = client.post("/api/runs", json=body)
                    self.assertEqual(r_sub.status_code, 200, r_sub.text)
                    rid = r_sub.json()["run_id"]
                    job = self._wait_job(client, rid)
                    self.assertEqual(job["status"], "completed", f"{tag} job failed: {job}")
                    saved_ids[tag] = rid

                # History detail preserves interval, timestamps, snapshot_sha256, replay_manifest_id
                h_1h = client.get(f"/api/history/{saved_ids['spy_1h']}")
                self.assertEqual(h_1h.status_code, 200, h_1h.text)
                h_item = h_1h.json()
                self.assertEqual(h_item["interval"], "1h")
                self.assertIsNotNone(h_item["snapshot_sha256"])
                self.assertIsNotNone(h_item["replay_manifest_id"])
                self.assertIn("timestamp", h_item["equity_series"][0])
                self.assertIn("exchange_date", h_item["equity_series"][0])

                # Replay pinned 1h snapshot via POST /api/backtest (cache_only=True)
                rep = client.post(
                    "/api/backtest",
                    json={
                        "dataset_id": "AMEX:SPY",
                        "strategy": "MACrossover",
                        "interval": "1h",
                        "start_date": "2025-01-02",
                        "end_date": "2025-03-31",
                        "execution_mode": "next_bar_open",
                        "cache_only": True,
                        "snapshot_sha256": h_item["snapshot_sha256"],
                        "replay_manifest_id": h_item["replay_manifest_id"],
                        "params": {"short_window": 5, "long_window": 15},
                    },
                )
                self.assertEqual(rep.status_code, 200, rep.text)
                self.assertEqual(rep.json()["metadata"]["data_provenance"]["served_from"], "manifest_replay")

                # Valid /api/sweeps, /api/wfa, /api/stress/monte-carlo, /api/stress/friction on 1h
                r_sw = client.post(
                    "/api/sweeps",
                    json={
                        "dataset_id": "AMEX:SPY",
                        "strategy": "MACrossover",
                        "interval": "1h",
                        "execution_mode": "next_bar_open",
                        "start_date": "2025-01-02",
                        "end_date": "2025-03-31",
                        "x_axis": {"name": "short_window", "label": "Short", "type": "integer", "min": 3, "max": 8, "steps": 2},
                        "y_axis": {"name": "long_window", "label": "Long", "type": "integer", "min": 12, "max": 24, "steps": 2},
                    },
                )
                self.assertEqual(r_sw.status_code, 200, r_sw.text)
                sw_job = self._wait_job(client, r_sw.json()["run_id"])
                self.assertEqual(sw_job["status"], "completed", sw_job)
                self.assertEqual(sw_job["result"]["metadata"]["interval"], "1h")

                r_wfa = client.post(
                    "/api/wfa",
                    json={
                        "dataset_id": "AMEX:SPY",
                        "strategy": "MACrossover",
                        "interval": "1h",
                        "execution_mode": "next_bar_open",
                        "start_date": "2025-01-02",
                        "end_date": "2025-03-31",
                        "mode": "rolling",
                        "n_folds": 3,
                        "train_ratio": 0.55,
                        "purge_gap": 5,
                    },
                )
                self.assertEqual(r_wfa.status_code, 200, r_wfa.text)
                wfa_job = self._wait_job(client, r_wfa.json()["run_id"])
                self.assertEqual(wfa_job["status"], "completed", wfa_job)
                self.assertEqual(wfa_job["result"]["metadata"]["interval"], "1h")

                eq_1h = h_item["equity_series"]
                eq_vals = [float(p["equity"]) for p in eq_1h]
                bar_rets = [(eq_vals[i] / eq_vals[i - 1]) - 1.0 for i in range(1, len(eq_vals))]
                r_mc = client.post(
                    "/api/stress/monte-carlo",
                    json={
                        "method": "bar_block_bootstrap",
                        "n_simulations": 500,
                        "block_size": 5,
                        "seed": 42,
                        "starting_capital": 100000.0,
                        "trade_returns": [],
                        "bar_returns": bar_rets,
                        "daily_returns": bar_rets,
                        "actual_equity": eq_vals,
                        "interval": "1h",
                        "annualization_factor": 1764.0,
                    },
                )
                self.assertEqual(r_mc.status_code, 200, r_mc.text)
                mc_job = self._wait_job(client, r_mc.json()["run_id"])
                self.assertEqual(mc_job["status"], "completed", mc_job)
                self.assertEqual(mc_job["result"]["metadata"]["method_canonical"], "bar_block_bootstrap")

                r_fr = client.post(
                    "/api/stress/friction",
                    json={
                        "execution_mode": "next_bar_open",
                        "interval": "1h",
                        "annualization_factor": 1764.0,
                        "max_bps": 50.0,
                        "steps": 5,
                        "price_series": [
                            {"date": p["date"], "timestamp": p["timestamp"], "exchange_date": p["exchange_date"], "open": p["open"], "close": p["close"], "signal": p["signal"]}
                            for p in eq_1h[:30]
                        ],
                    },
                )
                self.assertEqual(r_fr.status_code, 200, r_fr.text)
                fr_job = self._wait_job(client, r_fr.json()["run_id"])
                self.assertEqual(fr_job["status"], "completed", fr_job)
                self.assertEqual(fr_job["result"]["metadata"]["execution_mode"], "next_bar_open")

                # Blacklisted 3h and legacy CSV non-1D rejected with 422
                self.assertEqual(client.post("/api/backtest", json={"dataset_id": "AMEX:SPY", "interval": "3h"}).status_code, 422)
                self.assertEqual(client.post("/api/backtest", json={"dataset_id": "LEGACY:SPY_5Y", "interval": "1h"}).status_code, 422)
                # ML WFA purge_gap < 5 rejected with 422
                self.assertEqual(
                    client.post(
                        "/api/wfa",
                        json={"dataset_id": "AMEX:SPY", "strategy": "MLHybridStrategy", "interval": "1h", "purge_gap": 2, "params": {"model_type": "logistic_regression"}},
                    ).status_code,
                    422,
                )
                # Friction stress next_bar_open without positive open -> 422
                self.assertEqual(
                    client.post(
                        "/api/stress/friction",
                        json={
                            "execution_mode": "next_bar_open",
                            "price_series": [{"date": f"2025-03-03T{14+i}:30:00Z", "close": 100.0 + i, "signal": 1} for i in range(6)],
                        },
                    ).status_code,
                    422,
                )

                # Mixed-calendar portfolio HTTP 200 (poll to completed) vs exact intersection HTTP 422
                p_exact = client.post(
                    "/api/portfolio/build",
                    json={"run_ids": [saved_ids["spy_1d"], saved_ids["btc_1h"]], "alignment": "intersection", "calendar_reconciliation": "exact_timestamp_intersection"},
                )
                self.assertEqual(p_exact.status_code, 200, p_exact.text)
                self.assertEqual(self._wait_job(client, p_exact.json()["run_id"])["status"], "completed")

                p_bad_1h = client.post(
                    "/api/portfolio/build",
                    json={"run_ids": [saved_ids["spy_1h"], saved_ids["btc_1h"]], "alignment": "intersection", "calendar_reconciliation": "exact_timestamp_intersection"},
                )
                self.assertEqual(p_bad_1h.status_code, 422, p_bad_1h.text)

                p_ok = client.post(
                    "/api/portfolio/build",
                    json={"run_ids": [saved_ids["spy_1d"], saved_ids["btc_1h"]], "alignment": "union", "calendar_reconciliation": "daily_resample"},
                )
                self.assertEqual(p_ok.status_code, 200, p_ok.text)
                p_job = self._wait_job(client, p_ok.json()["run_id"])
                self.assertEqual(p_job["status"], "completed", p_job)
                self.assertTrue(p_job["result"]["metadata"]["mixed_calendar_detected"])
                self.assertEqual(p_job["result"]["metadata"]["annualization_factor"], 365.0)

                # History compare POST preserves interval, timestamp, exchange_date
                cmp_resp = client.post("/api/history/compare", json={"run_ids": [saved_ids["spy_1h"], saved_ids["spy_1d"]]})
                self.assertEqual(cmp_resp.status_code, 200, cmp_resp.text)
                cmp_runs = {r["run_id"]: r for r in cmp_resp.json()["runs"]}
                self.assertEqual(cmp_runs[saved_ids["spy_1h"]]["interval"], "1h")
                self.assertIn("timestamp", cmp_runs[saved_ids["spy_1h"]]["normalized_series"][0])
                self.assertIn("exchange_date", cmp_runs[saved_ids["spy_1h"]]["normalized_series"][0])

                # CLI scripts/fetch_data.py --intervals 1h 1D 1W exports UTC timestamps without daily collapse
                out_dir = td_path / "cli_out"
                rc = cli_fetch.main(
                    ["--tickers", "AMEX:SPY", "--intervals", "1h", "1D", "1W", "--start", "2025-01-02", "--end", "2025-03-31", "--format", "parquet", "--out-dir", str(out_dir)],
                    cache=cache,
                )
                self.assertEqual(rc, 0)
                pq_1h = list(out_dir.glob("*1h*.parquet"))
                self.assertEqual(len(pq_1h), 1)
                df_1h = pd.read_parquet(pq_1h[0])
                self.assertEqual(str(df_1h.index.tz), "UTC")
                self.assertGreater(len(df_1h), 200)

                # Phase 4 / blacklisted CLI flags still exit 2
                for bad_args in (
                    ["--tickers", "AMEX:SPY", "--intervals", "3h", "--start", "2025-01-02", "--end", "2025-03-31"],
                    ["--tickers", "AMEX:SPY", "--with-fundamentals", "--start", "2025-01-02", "--end", "2025-03-31"],
                    ["--tickers", "AMEX:SPY", "--with-calendar", "--start", "2025-01-02", "--end", "2025-03-31"],
                ):
                    self.assertEqual(cli_fetch.main(bad_args, cache=cache), 2)
            finally:
                app.state.job_manager.shutdown(wait=True)
                app.state.history_store.close()


if __name__ == "__main__":
    unittest.main()
