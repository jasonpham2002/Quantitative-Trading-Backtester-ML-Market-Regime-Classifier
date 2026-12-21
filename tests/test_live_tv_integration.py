"""Opt-in live TradingView integration smoke tests (Probes 3, 4, 5A, 5B).

Strictly excluded from deterministic offline CI unless `LIVE_TV_TESTS=1` is set.
Never recursively invokes `scripts/run_all_tests.py`.
Uses bounded requests, explicit pacing, and timeouts.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import unittest

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

try:
    import tradingview as tv  # type: ignore[import-not-found]
    HAS_TRADINGVIEW = True
except ImportError:
    tv = None  # type: ignore[assignment]
    HAS_TRADINGVIEW = False

LIVE_ENABLED = os.environ.get("LIVE_TV_TESTS") == "1"


@unittest.skipUnless(LIVE_ENABLED, "Set LIVE_TV_TESTS=1 to run live TradingView integration tests.")
class TestLiveSymbolSearchV3(unittest.TestCase):
    """Probe 5A (HTTP portion): Live TradingView symbol_search/v3 metadata check."""

    @unittest.skipUnless(httpx is not None, "httpx required")
    def test_symbol_search_v3_equity_crypto_fx(self) -> None:
        url = "https://symbol-search.tradingview.com/symbol_search/v3/"
        headers = {"Origin": "https://www.tradingview.com", "User-Agent": "Mozilla/5.0"}
        queries = [
            ("SPY", "AMEX"),
            ("AAPL", "NASDAQ"),
            ("BTCUSD", "COINBASE"),
            ("BTCUSDT", "BINANCE"),
            ("EURUSD", None),
        ]
        with httpx.Client(timeout=15.0, headers=headers) as client:
            for text, expected_exch in queries:
                resp = client.get(url, params={"text": text, "hl": 1, "exchange": "", "lang": "en"})
                self.assertEqual(resp.status_code, 200, f"HTTP {resp.status_code} for {text}")
                data = resp.json()
                symbols = data.get("symbols", [])
                self.assertGreater(len(symbols), 0, f"No search hits for {text}")
                if expected_exch is not None:
                    exchanges = {str(s.get("exchange", "")).upper() for s in symbols}
                    self.assertIn(expected_exch, exchanges, f"{expected_exch} missing in {exchanges} for {text}")


@unittest.skipUnless(LIVE_ENABLED, "Set LIVE_TV_TESTS=1 to run live TradingView integration tests.")
@unittest.skipUnless(HAS_TRADINGVIEW, "BLOCKED: tradingview-rs 0.4.7 wheel is not installed in this environment")
class TestLiveTradingViewBindings(unittest.TestCase):
    """Probes 3, 4, 5A, 5B: Bounded live tradingview-rs WebSocket/REST smoke tests."""

    def test_probe_5a_historical_prodata_and_data(self) -> None:
        async def _run() -> None:
            for srv in (tv.DataServer.ProData, tv.DataServer.Data):
                client = tv.TradingViewClient(server=srv)
                series = await asyncio.wait_for(
                    client.get_historical(
                        "SPY",
                        "AMEX",
                        interval=tv.Interval.OneDay,
                        n_bars=10,
                        adjustment=tv.MarketAdjustment.Dividends,
                        session_type=tv.SessionType.Regular,
                        drop_incomplete_last_bar=True,
                        as_dataframe=False,
                    ),
                    timeout=30.0,
                )
                self.assertGreater(len(series), 0)
                await asyncio.sleep(0.5)

        asyncio.run(_run())

    def test_probe_3_fundamentals_aapl_revenue(self) -> None:
        async def _run() -> None:
            client = tv.TradingViewClient(server=tv.DataServer.ProData)
            res = await asyncio.wait_for(
                client.get_fundamental(
                    "AAPL",
                    "NASDAQ",
                    "total_revenue",
                    period=tv.FinancialPeriod.FiscalQuarter,
                    n_bars=2000,
                    as_dataframe=False,
                ),
                timeout=30.0,
            )
            self.assertGreater(len(res), 0)

        asyncio.run(_run())

    def test_probe_4_economic_calendar_us(self) -> None:
        async def _run() -> None:
            client = tv.TradingViewClient(server=tv.DataServer.ProData)
            now = int(dt.datetime.now(dt.timezone.utc).timestamp())
            events = await asyncio.wait_for(
                client.get_economic_calendar(
                    countries=["US"],
                    from_timestamp=now - 30 * 86400,
                    to_timestamp=now,
                    min_importance=tv.EconomicImportance.Medium,
                    as_dataframe=False,
                ),
                timeout=30.0,
            )
            self.assertIsInstance(events, list)

        asyncio.run(_run())

    def test_probe_5b_subscribe_quotes_and_bars_bounded(self) -> None:
        async def _run() -> None:
            client = tv.TradingViewClient(server=tv.DataServer.ProData)
            quotes: list[object] = []
            candles: list[object] = []
            qsub = await asyncio.wait_for(
                client.subscribe_quotes(["BINANCE:BTCUSDT"], callback=quotes.append),
                timeout=20.0,
            )
            bsub = await asyncio.wait_for(
                client.subscribe_bars(
                    ["BINANCE:BTCUSDT"],
                    interval=tv.Interval.OneMinute,
                    callback=candles.append,
                ),
                timeout=20.0,
            )
            await asyncio.sleep(5.0)
            await asyncio.wait_for(qsub.stop(), timeout=10.0)
            await asyncio.wait_for(bsub.stop(), timeout=10.0)
            self.assertGreater(len(candles), 0)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
