"""Opt-in live TradingView integration tests (Probes 3, 4, 5A, 5B).

Strictly excluded from deterministic offline CI unless `LIVE_TV_TESTS=1` is set.
Never recursively invokes `scripts/run_all_tests.py`.
Uses bounded requests, explicit pacing, timeouts, and failure-safe teardown.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
from pathlib import Path
import sys
import unittest
from zoneinfo import ZoneInfo

REPO_ROOT = Path(__file__).resolve().parent.parent
BT_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
for _p in (str(REPO_ROOT / "scripts"), str(BT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import phase0_probes  # noqa: E402

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

TV_IMPORT_STATUS: str
TV_IMPORT_ERROR: str | None = None
try:
    import tradingview as tv  # type: ignore[import-not-found]
except ModuleNotFoundError as _exc:
    if getattr(_exc, "name", None) == "tradingview":
        tv = None  # type: ignore[assignment]
        TV_IMPORT_STATUS = "missing_module"
        TV_IMPORT_ERROR = f"{type(_exc).__name__}: {_exc}"
    else:
        tv = None  # type: ignore[assignment]
        TV_IMPORT_STATUS = "broken_native_binding"
        TV_IMPORT_ERROR = f"{type(_exc).__name__}: {_exc}"
except (ImportError, OSError) as _exc:
    tv = None  # type: ignore[assignment]
    TV_IMPORT_STATUS = "broken_native_binding"
    TV_IMPORT_ERROR = f"{type(_exc).__name__}: {_exc}"
else:
    TV_IMPORT_STATUS = "installed_ok"

LIVE_ENABLED = os.environ.get("LIVE_TV_TESTS") == "1"
ET = ZoneInfo("America/New_York")
UTC = dt.timezone.utc

REQUIRED_FUND_IDS = (
    "total_revenue",
    "earnings_per_share_diluted",
    "net_margin",
    "return_on_equity",
    "free_cash_flow",
    "total_debt",
    "total_equity",
)


@unittest.skipUnless(LIVE_ENABLED, "Set LIVE_TV_TESTS=1 to run live TradingView integration tests.")
class TestLiveSymbolSearchV3(unittest.TestCase):
    """Probe 5A (HTTP): Compares hl=0 (clean primary) vs hl=1 (HTML markup) across assets."""

    @unittest.skipUnless(httpx is not None, "httpx required")
    def test_symbol_search_v3_hl0_clean_vs_hl1_markup(self) -> None:
        if TV_IMPORT_STATUS == "broken_native_binding":
            self.fail(f"Broken native tradingview binding: {TV_IMPORT_ERROR}")
        if TV_IMPORT_STATUS != "installed_ok":
            self.skipTest(f"BLOCKED: tradingview-rs 0.4.7 not installed ({TV_IMPORT_ERROR})")

        url = "https://symbol-search.tradingview.com/symbol_search/v3/"
        headers = {"Origin": "https://www.tradingview.com", "User-Agent": "Mozilla/5.0"}
        queries = [
            ("SPY", "AMEX", "fund"),
            ("AAPL", "NASDAQ", "stock"),
            ("BTCUSD", "COINBASE", "spot"),
            ("BTCUSDT", "BINANCE", "spot"),
            ("EURUSD", "FX_IDC", "forex"),
        ]

        async def _run_roundtrips() -> None:
            tv_client = tv.TradingViewClient(server=tv.DataServer.ProData)
            with httpx.Client(timeout=15.0, headers=headers) as client:
                for text, expected_source_id, expected_type in queries:
                    r0 = client.get(url, params={"text": text, "hl": 0, "exchange": "", "lang": "en"})
                    self.assertEqual(r0.status_code, 200, f"hl=0 HTTP {r0.status_code} for {text}")
                    hits0 = r0.json().get("symbols", [])
                    self.assertGreater(len(hits0), 0, f"No hl=0 hits for {text}")
                    for h in hits0[:5]:
                        self.assertNotIn("<em>", str(h.get("symbol", "")), f"Unexpected HTML tag with hl=0 for {text}")
                        self.assertNotIn("<em>", str(h.get("description", "")), f"Unexpected HTML tag in desc with hl=0 for {text}")

                    # C-11: Select exact candidate object & derive historical request strictly from it.
                    sel = phase0_probes.select_exact_candidate(
                        hits0, expected_symbol=text, expected_exchange_id=expected_source_id, expected_type=expected_type
                    )
                    self.assertEqual(sel["status"], "ok", f"Candidate selection failed for {text}: {sel}")
                    ident = sel["selected"]
                    hs = await asyncio.wait_for(
                        tv_client.get_historical(
                            ident["request_symbol"],
                            ident["request_exchange"],
                            interval=tv.Interval.OneDay,
                            n_bars=5,
                            as_dataframe=False,
                        ),
                        timeout=25.0,
                    )
                    ver = phase0_probes.verify_historical_response_identity(
                        ident, hs.symbol_info.to_dict() if hs.symbol_info else None, len(hs.bars)
                    )
                    self.assertEqual(ver["status"], "ok", f"Round-trip identity mismatch for {text}: {ver}")

                    r1 = client.get(url, params={"text": text, "hl": 1, "exchange": "", "lang": "en"})
                    self.assertEqual(r1.status_code, 200, f"hl=1 HTTP {r1.status_code} for {text}")
                    hits1 = r1.json().get("symbols", [])
                    self.assertTrue(
                        any("<em>" in str(h.get("symbol", "")) for h in hits1[:5]),
                        f"Expected hl=1 to include <em> highlighting for {text}",
                    )
                    await asyncio.sleep(0.25)

        asyncio.run(_run_roundtrips())


@unittest.skipUnless(LIVE_ENABLED, "Set LIVE_TV_TESTS=1 to run live TradingView integration tests.")
class TestLiveTradingViewBindings(unittest.TestCase):
    """Probes 3, 4, 5A, 5B: Bounded live tradingview-rs 0.4.7 integration tests."""

    def setUp(self) -> None:
        if TV_IMPORT_STATUS == "broken_native_binding":
            self.fail(f"Broken native tradingview binding: {TV_IMPORT_ERROR}")
        if TV_IMPORT_STATUS != "installed_ok":
            self.skipTest(f"BLOCKED: tradingview-rs 0.4.7 not installed ({TV_IMPORT_ERROR})")

    def test_probe_5a_historical_tiers_adjustments_sessions_and_polling(self) -> None:
        async def _run() -> None:
            for srv in (tv.DataServer.ProData, tv.DataServer.Data):
                c = tv.TradingViewClient(server=srv)
                s_spy = await asyncio.wait_for(
                    c.get_historical("SPY", "AMEX", interval=tv.Interval.OneDay, n_bars=10, adjustment=tv.MarketAdjustment.Dividends, session_type=tv.SessionType.Regular, drop_incomplete_last_bar=True, as_dataframe=False),
                    timeout=30.0,
                )
                self.assertGreater(len(s_spy.bars), 0)
                s_btc = await asyncio.wait_for(
                    c.get_historical("BTCUSD", "COINBASE", interval=tv.Interval.OneHour, n_bars=10, adjustment=tv.MarketAdjustment.Unadjusted, as_dataframe=False),
                    timeout=30.0,
                )
                self.assertGreater(len(s_btc.bars), 0)
                await asyncio.sleep(0.4)

            pc = tv.TradingViewClient(server=tv.DataServer.ProData)
            # Validate canonical FX symbol
            fx = await asyncio.wait_for(
                pc.get_historical("EURUSD", "FX_IDC", interval=tv.Interval.OneDay, n_bars=5, as_dataframe=False),
                timeout=25.0,
            )
            self.assertGreater(len(fx.bars), 0)

            # Extended-hours polling feasibility
            ext = await asyncio.wait_for(
                pc.get_historical("SPY", "AMEX", interval=tv.Interval.FiveMinutes, n_bars=10, session_type=tv.SessionType.Extended, adjustment=tv.MarketAdjustment.Dividends, drop_incomplete_last_bar=True, as_dataframe=False),
                timeout=25.0,
            )
            self.assertGreater(len(ext.bars), 0)

        asyncio.run(_run())

    def test_probe_3_fundamentals_all_7_ids_aapl_and_jpm(self) -> None:
        async def _run() -> None:
            client = tv.TradingViewClient(server=tv.DataServer.ProData)
            for sym, exch in (("AAPL", "NASDAQ"), ("JPM", "NYSE")):
                for fid in REQUIRED_FUND_IDS:
                    fs = await asyncio.wait_for(
                        client.get_fundamental(sym, exch, fid, period=tv.FinancialPeriod.FiscalQuarter, n_bars=2000, as_dataframe=False),
                        timeout=30.0,
                    )
                    self.assertGreater(len(fs.points), 0, f"Empty fundamental series for {exch}:{sym} {fid}")
                    await asyncio.sleep(0.3)

        asyncio.run(_run())

    def test_probe_4_economic_calendar_us_non_empty_1y(self) -> None:
        async def _run() -> None:
            client = tv.TradingViewClient(server=tv.DataServer.ProData)
            t0 = int(dt.datetime(2025, 1, 1, tzinfo=UTC).timestamp())
            t1 = int(dt.datetime(2025, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())
            events = await asyncio.wait_for(
                client.get_economic_calendar(
                    countries=["US"],
                    from_timestamp=t0,
                    to_timestamp=t1,
                    min_importance=tv.EconomicImportance.Medium,
                    as_dataframe=False,
                ),
                timeout=35.0,
            )
            self.assertIsInstance(events, list)
            # Empty list MUST NOT pass as viable calendar verification
            self.assertGreater(len(events), 50, f"Expected substantial 2025 US events, got {len(events)}")
            self.assertTrue(any("CPI" in (e.title or "") for e in events), "Expected at least one CPI event in 2025")

        asyncio.run(_run())

    def test_probe_5b_subscribe_quotes_and_bars_with_companion_iterators(self) -> None:
        async def _run() -> None:
            client = tv.TradingViewClient(server=tv.DataServer.ProData)
            sess = await phase0_probes.run_streaming_probe_session(
                subscribe_quotes_fn=client.subscribe_quotes,
                subscribe_bars_fn=client.subscribe_bars,
                symbol="BINANCE:BTCUSDT",
                interval=tv.Interval.OneMinute,
                duration_sec=10.0,
            )
            rep = sess["report"]
            self.assertIsNone(rep["setup_error"], f"Streaming setup error: {rep}")
            self.assertEqual(rep["stop_errors"], {}, f"Streaming stop errors: {rep}")
            # Zero quotes MUST fail quote-stream verification
            self.assertGreater(len(sess["q_cb"]), 0, "Expected non-zero quote callback events on BINANCE:BTCUSDT")
            self.assertGreater(len(sess["q_iter"]), 0, "Expected non-zero quote iterator events on BINANCE:BTCUSDT")
            self.assertGreater(len(sess["b_cb"]), 0, "Expected non-zero bar callback events on BINANCE:BTCUSDT")
            self.assertGreater(len(sess["b_iter"]), 0, "Expected non-zero bar iterator events on BINANCE:BTCUSDT")
            self.assertEqual(rep["leaked_python_tasks"], 0, f"Leaked Python tasks after teardown: {rep}")

        asyncio.run(_run())


@unittest.skipUnless(LIVE_ENABLED, "Set LIVE_TV_TESTS=1 to run live TradingView integration tests.")
class TestLivePhase1ProviderAndCache(unittest.TestCase):
    """Phase 1B bounded live integration against disposable temporary cache root (never touches data/)."""

    def setUp(self) -> None:
        if TV_IMPORT_STATUS == "broken_native_binding":
            self.fail(f"Broken native tradingview binding: {TV_IMPORT_ERROR}")
        if TV_IMPORT_STATUS != "installed_ok":
            self.skipTest(f"BLOCKED: tradingview-rs 0.4.7 not installed ({TV_IMPORT_ERROR})")

    def test_live_phase1_spy_5y_and_representative_assets(self) -> None:
        import tempfile
        import pandas as pd
        from tv_cache import MarketDataCache
        from tv_provider import ProviderConfig, TradingViewProvider
        from tv_symbols import SymbolResolver

        with tempfile.TemporaryDirectory(prefix="qb_phase1_live_cache_") as td:
            resolver = SymbolResolver(cache_root=td)
            provider = TradingViewProvider(ProviderConfig(data_server="prodata"), resolver=resolver)
            cache = MarketDataCache(td, provider)

            # 18-step AMEX:SPY 5-year daily integration
            end_d = dt.datetime.now(UTC).date().isoformat()
            start_d = (dt.datetime.now(UTC).date() - dt.timedelta(days=5 * 365)).isoformat()
            r1 = cache.get_ohlcv("SPY", interval="1D", start_date=start_d, end_date=end_d, adjustment="dividends", session_type="regular")
            self.assertEqual(r1.provenance.canonical_symbol, "AMEX:SPY")
            self.assertGreater(len(r1.df), 1000)
            self.assertEqual(r1.provenance.cache_status, "miss")
            self.assertEqual(provider.request_count, 1)
            sha1 = str(r1.provenance.snapshot_sha256)
            self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{sha1}.parquet").is_file())

            # Subwindow cache hit -> ZERO additional network calls
            mid_start = (dt.datetime.now(UTC).date() - dt.timedelta(days=365)).isoformat()
            r2 = cache.get_ohlcv("SPY", interval="1D", start_date=mid_start, end_date=end_d, adjustment="dividends", session_type="regular")
            self.assertEqual(r2.provenance.cache_status, "hit")
            self.assertEqual(provider.request_count, 1)
            self.assertGreater(len(r2.df), 200)

            # Replay exact immutable snapshot & reject incompatible identity (H-04, §18.1 step 19)
            replayed = cache.replay_snapshot(sha1, start_date=start_d, end_date=end_d)
            pd.testing.assert_frame_equal(r1.df, replayed, check_freq=False)
            from tv_cache import SnapshotIdentityMismatchError
            with self.assertRaises(SnapshotIdentityMismatchError):
                cache.get_ohlcv("NASDAQ:AAPL", snapshot_sha256=sha1)
            with self.assertRaises(SnapshotIdentityMismatchError):
                cache.get_ohlcv("AMEX:SPY", adjustment="none", snapshot_sha256=sha1)
            with self.assertRaises(SnapshotIdentityMismatchError):
                cache.get_ohlcv("AMEX:SPY", session_type="extended", snapshot_sha256=sha1)

            # Representative additional instruments
            for raw, exp_canon, exp_adj in (
                ("AAPL", "NASDAQ:AAPL", "dividends"),
                ("BTC-USD", "COINBASE:BTCUSD", "none"),
                ("BINANCE:BTCUSDT", "BINANCE:BTCUSDT", "none"),
                ("FX_IDC:EURUSD", "FX_IDC:EURUSD", "dividends"),
            ):
                rr = cache.get_ohlcv(raw, interval="1D", start_date=(dt.datetime.now(UTC).date() - dt.timedelta(days=90)).isoformat(), end_date=end_d, adjustment="dividends", allow_partial_history=True)
                self.assertEqual(rr.provenance.canonical_symbol, exp_canon)
                self.assertEqual(rr.provenance.effective_adjustment, exp_adj)
                self.assertGreater(len(rr.df), 20)


    def test_live_fx_completed_week_boundaries(self) -> None:
        """§18.3: Completed winter (EST 22:00Z) & summer (EDT 21:00Z) FX weeks logical session filtering."""
        import tempfile
        import pandas as pd
        from tv_cache import MarketDataCache
        from tv_provider import ProviderConfig, TradingViewProvider
        from tv_symbols import SymbolResolver

        with tempfile.TemporaryDirectory(prefix="qb_phase1_fx_live_") as td:
            resolver = SymbolResolver(cache_root=td)
            provider = TradingViewProvider(ProviderConfig(data_server="prodata"), resolver=resolver)
            cache = MarketDataCache(td, provider)
            for label, mon, tue, thu, fri in (
                ("winter_2025_01", "2025-01-06", "2025-01-07", "2025-01-09", "2025-01-10"),
                ("summer_2025_07", "2025-07-07", "2025-07-08", "2025-07-10", "2025-07-11"),
            ):
                full_r = cache.get_ohlcv("FX_IDC:EURUSD", start_date=mon, end_date=fri, adjustment="dividends")
                self.assertEqual(len(full_r.df), 5, f"{label} full week expected 5 bars")
                self.assertEqual(full_r.coverage.decision, "PROCEED", f"{label} full week decision")
                reqs_before = provider.request_count
                mon_r = cache.get_ohlcv("FX_IDC:EURUSD", start_date=mon, end_date=mon)
                tue_r = cache.get_ohlcv("FX_IDC:EURUSD", start_date=tue, end_date=tue)
                fri_r = cache.get_ohlcv("FX_IDC:EURUSD", start_date=fri, end_date=fri)
                mth_r = cache.get_ohlcv("FX_IDC:EURUSD", start_date=mon, end_date=thu)
                self.assertEqual(provider.request_count, reqs_before, f"{label} subwindows must hit cache")
                self.assertEqual(len(mon_r.df), 1, f"{label} Monday-only must return 1 bar")
                self.assertEqual(len(tue_r.df), 1, f"{label} Tuesday-only must return 1 bar")
                self.assertEqual(len(fri_r.df), 1, f"{label} Friday-only must return 1 bar")
                self.assertEqual(len(mth_r.df), 4, f"{label} Mon-Thu must return 4 bars")
                rep_mon = cache.replay_snapshot(full_r.provenance.snapshot_sha256, start_date=mon, end_date=mon)
                rep_fri = cache.replay_snapshot(full_r.provenance.snapshot_sha256, start_date=fri, end_date=fri)
                pd.testing.assert_frame_equal(mon_r.df, rep_mon, check_freq=False)
                pd.testing.assert_frame_equal(fri_r.df, rep_fri, check_freq=False)


@unittest.skipUnless(LIVE_ENABLED, "Set LIVE_TV_TESTS=1 to run live TradingView integration tests.")
class TestLivePhase5StreamingHub(unittest.TestCase):
    """Phase 5 opt-in 5-second live quote & bar smoke through LiveMarketHub."""

    def setUp(self) -> None:
        if TV_IMPORT_STATUS == "broken_native_binding":
            self.fail(f"Broken native tradingview binding: {TV_IMPORT_ERROR}")
        if TV_IMPORT_STATUS != "installed_ok":
            self.skipTest(f"BLOCKED: tradingview-rs 0.4.7 not installed ({TV_IMPORT_ERROR})")

    def test_phase5_five_second_live_quote_and_bar_hub_smoke(self) -> None:
        import tempfile
        backend_dir = REPO_ROOT / "web" / "backend"
        if str(backend_dir) not in sys.path:
            sys.path.insert(0, str(backend_dir))

        from live_manager import LiveMarketHub
        from tv_provider import ProviderConfig, TradingViewProvider
        from tv_symbols import SymbolResolver

        async def _run() -> None:
            with tempfile.TemporaryDirectory(prefix="qb_phase5_live_") as td:
                resolver = SymbolResolver(cache_root=td)
                provider = TradingViewProvider(ProviderConfig(data_server="prodata"), resolver=resolver)
                hub = LiveMarketHub(
                    provider,
                    resolver=resolver,
                    lock_path=Path(td) / "locks" / "live_owner.lock",
                    idle_grace_sec=0.1,
                )
                await hub.start()
                sub = hub.register_subscriber(kind="ws")
                quotes_seen: list[dict] = []
                bars_seen: list[dict] = []
                try:
                    await hub.subscribe_quotes(sub.subscriber_id, ["BINANCE:BTCUSDT"])
                    await hub.subscribe_bars(sub.subscriber_id, "BINANCE:BTCUSDT", interval="1m", session_type="regular")
                    deadline = asyncio.get_running_loop().time() + 5.0
                    while asyncio.get_running_loop().time() < deadline:
                        rem = max(0.05, deadline - asyncio.get_running_loop().time())
                        try:
                            item = await asyncio.wait_for(sub.queue.get(), timeout=rem)
                        except asyncio.TimeoutError:
                            break
                        if item is None:
                            break
                        if item.get("type") == "quote":
                            quotes_seen.append(item)
                        elif item.get("type") == "bar":
                            bars_seen.append(item)
                    status_live = hub.get_status()
                    self.assertGreater(len(quotes_seen), 0, f"Expected live quotes, status={status_live}")
                    self.assertGreater(len(bars_seen), 0, f"Expected live bars, status={status_live}")
                    self.assertGreater(status_live["drained_events"], 0)
                finally:
                    await hub.shutdown()
                status_after = hub.get_status()
                self.assertEqual(status_after["active_upstream_subscriptions"], 0)
                self.assertEqual(status_after["pending_drain_tasks"], 0)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
