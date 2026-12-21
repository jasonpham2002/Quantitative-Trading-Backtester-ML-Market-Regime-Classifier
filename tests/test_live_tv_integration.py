"""Opt-in live TradingView integration tests (Probes 3, 4, 5A, 5B).

Strictly excluded from deterministic offline CI unless `LIVE_TV_TESTS=1` is set.
Never recursively invokes `scripts/run_all_tests.py`.
Uses bounded requests, explicit pacing, timeouts, and failure-safe teardown.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import unittest
from zoneinfo import ZoneInfo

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
        url = "https://symbol-search.tradingview.com/symbol_search/v3/"
        headers = {"Origin": "https://www.tradingview.com", "User-Agent": "Mozilla/5.0"}
        queries = [
            ("SPY", "AMEX"),
            ("AAPL", "NASDAQ"),
            ("BTCUSD", "COINBASE"),
            ("BTCUSDT", "BINANCE"),
            ("EURUSD", "FX_IDC"),
        ]
        with httpx.Client(timeout=15.0, headers=headers) as client:
            for text, expected_source_id in queries:
                r0 = client.get(url, params={"text": text, "hl": 0, "exchange": "", "lang": "en"})
                self.assertEqual(r0.status_code, 200, f"hl=0 HTTP {r0.status_code} for {text}")
                hits0 = r0.json().get("symbols", [])
                self.assertGreater(len(hits0), 0, f"No hl=0 hits for {text}")
                for h in hits0[:5]:
                    self.assertNotIn("<em>", str(h.get("symbol", "")), f"Unexpected HTML tag with hl=0 for {text}")
                    self.assertNotIn("<em>", str(h.get("description", "")), f"Unexpected HTML tag in desc with hl=0 for {text}")
                source_ids = {str(h.get("source_id", "")).upper() for h in hits0}
                self.assertIn(expected_source_id, source_ids, f"{expected_source_id} missing in {source_ids} for {text}")

                r1 = client.get(url, params={"text": text, "hl": 1, "exchange": "", "lang": "en"})
                self.assertEqual(r1.status_code, 200, f"hl=1 HTTP {r1.status_code} for {text}")
                hits1 = r1.json().get("symbols", [])
                self.assertTrue(
                    any("<em>" in str(h.get("symbol", "")) for h in hits1[:5]),
                    f"Expected hl=1 to include <em> highlighting for {text}",
                )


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
            quotes_cb: list[object] = []
            bars_cb: list[object] = []
            quotes_it: list[object] = []
            bars_it: list[object] = []
            tasks_before = len(asyncio.all_tasks())
            qsub = None
            bsub = None
            qt: asyncio.Task[None] | None = None
            bt: asyncio.Task[None] | None = None

            async def _drain(sub: object, out: list[object]) -> None:
                async for item in sub:  # type: ignore[attr-defined]
                    out.append(item)

            try:
                qsub = await asyncio.wait_for(
                    client.subscribe_quotes(["BINANCE:BTCUSDT"], callback=quotes_cb.append),
                    timeout=20.0,
                )
                bsub = await asyncio.wait_for(
                    client.subscribe_bars(["BINANCE:BTCUSDT"], interval=tv.Interval.OneMinute, callback=bars_cb.append),
                    timeout=20.0,
                )
                qt = asyncio.create_task(_drain(qsub, quotes_it))
                bt = asyncio.create_task(_drain(bsub, bars_it))
                await asyncio.sleep(10.0)
            finally:
                if qsub is not None:
                    await asyncio.wait_for(qsub.stop(), timeout=10.0)
                if bsub is not None:
                    await asyncio.wait_for(bsub.stop(), timeout=10.0)
                for task in (qt, bt):
                    if task is not None:
                        try:
                            await asyncio.wait_for(task, timeout=3.0)
                        except asyncio.TimeoutError:
                            task.cancel()
                            try:
                                await task
                            except asyncio.CancelledError:
                                pass

            # Zero quotes MUST fail quote-stream verification
            self.assertGreater(len(quotes_cb), 0, "Expected non-zero quote callback events on BINANCE:BTCUSDT")
            self.assertGreater(len(quotes_it), 0, "Expected non-zero quote iterator events on BINANCE:BTCUSDT")
            self.assertGreater(len(bars_cb), 0, "Expected non-zero bar callback events on BINANCE:BTCUSDT")
            self.assertGreater(len(bars_it), 0, "Expected non-zero bar iterator events on BINANCE:BTCUSDT")
            self.assertEqual(len(asyncio.all_tasks()), tasks_before, "Leaked Python task after teardown")

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
