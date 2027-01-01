"""Offline regressions for paper creation, persisted accounting and sizing."""
from __future__ import annotations

import json
import unittest
from unittest.mock import AsyncMock

from tests import test_paper_trading_and_parity as fixtures

import httpx
import pandas as pd
from backtester import Backtest
from fastapi import HTTPException
from tests.test_phase6_execution import SignalStrategy


class PaperAccountingTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.PaperTests.asyncSetUp
    _warmup = fixtures.PaperTests._warmup
    _decide = fixtures.PaperTests._decide
    create = fixtures.PaperTests.create
    close_bar = fixtures.PaperTests.close_bar
    quote = fixtures.PaperTests.quote
    restart = fixtures.PaperTests.restart

    async def test_real_rest_crypto_adjustment_aliases_and_effective_identity(self):
        import app as web_app

        self.hub.start = AsyncMock()
        app = web_app.create_app(history_store=self.store, live_manager=self.hub,
                                 cache_root=self.path / "cache")
        app.state.paper_engine = self.engine
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            for adjustment in ("none", "unadjusted", "dividends"):
                with self.subTest(adjustment=adjustment):
                    response = await client.post("/api/paper/sessions", json={
                        "canonical_symbol": "BINANCE:BTCUSDT", "adjustment": adjustment,
                        "starting_capital": 100, "interval": "1m",
                    })
                    self.assertEqual(response.status_code, 200, response.text)
                    detail = response.json()
                    self.assertEqual(detail["status"], "RUNNING", detail)
                    self.assertEqual(detail["effective_adjustment"], "none")
                    self.assertEqual(self.hub.adjustment, "none")
                    config = detail["config"]
                    self.assertEqual(config["effective_adjustment"], "none")
                    self.assertEqual(config["adjustment"], "dividends" if adjustment == "dividends" else "none")
                    self.assertTrue(config["fractional_qty_allowed"])
                    self.assertEqual(config["qty_step"], 1e-6)
                    self.assertEqual(config["min_order_notional"], 10)
                    sid = detail["session_id"]
                    await self.close_bar(sid, symbol="BINANCE:BTCUSDT")
                    await self.quote(sid, price=30000)
                    self.assertAlmostEqual(self.engine.detail(sid)["fills"][0]["qty"], .003333)

    async def test_corrupt_required_state_fails_recovery_without_ledger_changes(self):
        corruptions = [
            lambda state, row: state.pop("entry_commission"),
            lambda state, row: state.update(bars=[]),
            lambda state, row: state.update(state_schema_version=2),
            lambda state, row: state.pop("state_schema_version"),
            lambda state, row: state.pop("strategy_last_ts"),
            lambda state, row: state.update(strategy_last_ts="bad"),
            lambda state, row: state.update(last_processed_bar_ts=0),
            lambda state, row: state.update(last_signal=0),
            lambda state, row: state.pop("pending_flatten"),
            lambda state, row: state.update(entry_commission=-1),
            lambda state, row: row.update(cash=-1),
            lambda state, row: row.update(avg_entry_price=None),
            lambda state, row: row.update(starting_capital=2000),
            lambda state, row: state["pending_decision"].pop("flatten"),
            lambda state, row: row.update(config_json=json.dumps({**json.loads(row["config_json"]), "commission_pct": -1})),
            lambda state, row: row.update(config_json=json.dumps({**json.loads(row["config_json"]), "effective_adjustment": "dividends"})),
            lambda state, row: row.update(config_json=json.dumps({**json.loads(row["config_json"]), "qty_step": 0})),
            lambda state, row: row.update(config_json=json.dumps({**json.loads(row["config_json"]), "min_order_notional": -1})),
        ]
        expected = []
        for corrupt in corruptions:
            sid = await self.create(commission_pct=1)
            await self.close_bar(sid)
            await self.quote(sid)
            before = self.engine.detail(sid)
            row = self.engine._row(sid)
            state = json.loads(row["mutable_state_json"])
            # Retain a valid no-op pending decision to exercise its required fields.
            state["pending_decision"] = dict(signal=1, decision_ts=self.clock,
                                             market_decision_ts=self.clock, bar_ts=row["last_processed_bar_ts"],
                                             close=100, flatten=False)
            corrupt(state, row)
            row["mutable_state_json"] = json.dumps(state)
            with self.store.paper_transaction() as conn:
                cols = [key for key in row if key != "session_id"]
                conn.execute("UPDATE paper_sessions SET " + ",".join(key + "=?" for key in cols) +
                             " WHERE session_id=?", tuple(row[key] for key in cols) + (sid,))
            expected.append((sid, before["fills"], row["cash"], row["position_qty"]))
        healthy = await self.create()
        await self.restart()
        for index, (sid, fills, cash, quantity) in enumerate(expected):
            with self.subTest(corruption=index):
                after = self.engine.detail(sid)
                self.assertEqual((after["status"], after["error_message"]), ("FAILED", "CORRUPT_MUTABLE_STATE"))
                self.assertEqual((after["fills"], after["cash"], after["position_qty"]), (fills, cash, quantity))
        self.assertEqual(self.engine.detail(healthy)["status"], "PAUSED")

    async def test_existing_config_without_sizing_fields_keeps_asset_defaults(self):
        for symbol in ("NASDAQ:AAPL", "BINANCE:BTCUSDT"):
            sid = await self.create(canonical_symbol=symbol)
            config = self.engine.detail(sid)["config"]
            for key in ("fractional_qty_allowed", "qty_step", "min_order_notional", "effective_adjustment"):
                config.pop(key)
            with self.store.paper_transaction() as conn:
                conn.execute("UPDATE paper_sessions SET config_json=? WHERE session_id=?", (json.dumps(config), sid))
            await self.close_bar(sid, symbol=symbol)
            await self.quote(sid, price=100)
            self.assertEqual(self.engine.detail(sid)["position_qty"], 10)

    async def test_entry_commission_survives_restart_and_exit(self):
        sid = await self.create(commission_pct=1)
        await self.close_bar(sid)
        await self.quote(sid)
        await self.restart()
        await self.engine.action(sid, "resume")
        await self.engine.action(sid, "flatten-and-stop")
        await self.quote(sid, price=110)
        detail = self.engine.detail(sid)
        self.assertAlmostEqual(detail["realized_pnl"], detail["cash"] - 1000)
        self.assertEqual(len(detail["fills"]), 2)

    async def test_exact_budget_affordability_matches_both_engines(self):
        for cash, price, commission, expected in (
            (440.44, 17.60, .001, 25),
            (100.50, 10.05, 0, 10),
            (1002, 100.20, 0, 10),
            (1000, 1.60, 0, 625),
            (440.44 - 1e-8, 17.60, .001, 24),
        ):
            with self.subTest(cash=cash, price=price, commission=commission):
                df = pd.DataFrame({"Open": [price, price], "Close": [price, price]},
                                  index=pd.date_range("2026-12-29 15:58", periods=2, freq="min", tz="UTC"))
                historical = Backtest(df, SignalStrategy(df, [1, 1]), starting_cash=cash,
                                      commission=commission, execution_mode="next_bar_open")
                historical.run()
                sid = await self.create(starting_capital=cash, commission_pct=commission * 100)
                await self.close_bar(sid)
                await self.quote(sid, price=price, bid=price, ask=price)
                detail = self.engine.detail(sid)
                self.assertEqual(historical.cur_own_stocks, expected)
                self.assertEqual(detail["position_qty"], expected)
                self.assertGreaterEqual(detail["cash"], 0)
                self.assertEqual(detail["cash"], historical.current_cash)
                self.assertEqual(detail["total_fees"], historical.total_fees)

    async def test_exact_minimum_notional_matches_both_engines(self):
        for minimum, expected in ((100.20, 10), (100.20000001, 0)):
            df = pd.DataFrame({"Open": [10.02]*2, "Close": [10.02]*2},
                              index=pd.date_range("2026-12-29", periods=2))
            historical = Backtest(df, SignalStrategy(df, [1, 1]), starting_cash=100.20,
                                  execution_mode="next_bar_open", min_order_notional=minimum)
            historical.run()
            sid = await self.create(starting_capital=100.20, min_order_notional=minimum)
            await self.close_bar(sid)
            await self.quote(sid, price=10.02)
            self.assertEqual(self.engine.detail(sid)["position_qty"], expected)
            self.assertEqual(historical.cur_own_stocks, expected)

    async def test_exact_budget_fee_fill_survives_restart(self):
        sid = await self.create(starting_capital=440.44, commission_pct=.1)
        await self.close_bar(sid)
        await self.quote(sid, price=17.60, bid=17.60, ask=17.60)
        before = self.engine.detail(sid)
        await self.restart()
        after = self.engine.detail(sid)
        self.assertEqual(after["status"], "PAUSED", after)
        self.assertEqual(after["cash"], 0)
        self.assertEqual(after["position_qty"], 25)
        self.assertEqual(after["fills"], before["fills"])
        self.assertEqual(after["total_fees"], before["total_fees"])
        await self.engine.action(sid, "resume")
        self.assertEqual(self.engine.detail(sid)["status"], "RUNNING")

    def test_legacy_exact_budget_sizing_is_preserved(self):
        for cash, price, expected in ((100.50, 10.05, 9), (1002, 100.20, 9), (1000, 1.60, 624)):
            with self.subTest(cash=cash, price=price):
                df = pd.DataFrame({"Close": [price, price]}, index=pd.date_range("2026-12-29", periods=2))
                historical = Backtest(df, SignalStrategy(df, [1, 1]), starting_cash=cash)
                historical.run()
                self.assertEqual(historical.cur_own_stocks, expected)

    async def test_requested_quantity_step_and_minimum_notional(self):
        for options, expected in (({"qty_step": 3}, 9),
                                  ({"qty_step": 3, "min_order_notional": 2000}, 0)):
            with self.subTest(options=options):
                sid = await self.create(**options)
                await self.close_bar(sid)
                await self.quote(sid)
                detail = self.engine.detail(sid)
                self.assertEqual(detail["position_qty"], expected)
                self.assertEqual(len(detail["fills"]), bool(expected))

    async def test_invalid_sizing_is_rejected_before_creating_a_session(self):
        for options in ({"max_quote_age_secs": 61}, {"qty_step": 0}, {"qty_step": float("nan")}, {"qty_step": 1.5},
                        {"min_order_notional": -1}, {"fractional_qty_allowed": True},
                        {"fractional_qty_allowed": "true"}):
            with self.subTest(options=options):
                with self.assertRaises(HTTPException) as error:
                    await self.engine.create({"canonical_symbol": "NASDAQ:AAPL", **options})
                self.assertEqual(error.exception.status_code, 422)
        self.assertEqual(self.engine.list_sessions(), [])

    async def test_actual_historical_and_paper_fills_match_controlled_prices(self):
        for options, symbol in (({"qty_step": 3}, "NASDAQ:AAPL"),
                                ({"fractional_qty_allowed": True, "qty_step": .003,
                                  "min_order_notional": 10}, "BINANCE:BTCUSDT"),
                                ({"qty_step": 3, "min_order_notional": 2000}, "NASDAQ:AAPL")):
            with self.subTest(options=options, symbol=symbol):
                spread, slip = .002, .001
                # The simulator adds spread and slip; paper applies slip to executable bid/ask.
                # Supply controlled executable quotes so both paths have identical fill prices.
                buy_quote = 100 * (1 + spread + slip) / (1 + slip)
                sell_quote = 110 * (1 - spread - slip) / (1 - slip)
                df = pd.DataFrame({"Open": [90, 100, 110], "Close": [90, 100, 110]},
                                  index=pd.date_range("2026-12-29 15:57", periods=3, freq="min", tz="UTC"))
                historical = Backtest(df, SignalStrategy(df, [1, 0, 0]), starting_cash=1000,
                                      commission=.01, slippage=slip, execution_mode="next_bar_open",
                                      fallback_half_spread_bps=20, **options)
                historical.run()
                sid = await self.create(canonical_symbol=symbol, commission_pct=1, slippage_bps=10,
                                        fallback_half_spread_bps=20, **options)
                await self.close_bar(sid, symbol=symbol)
                await self.quote(sid, price=100, bid=buy_quote - .1, ask=buy_quote)
                if self.engine.detail(sid)["position_qty"]:
                    await self.engine.action(sid, "flatten-and-stop")
                    await self.quote(sid, price=110, bid=sell_quote, ask=sell_quote + .1)
                detail = self.engine.detail(sid)
                self.assertAlmostEqual(detail["cash"], historical.current_cash)
                self.assertAlmostEqual(detail["total_fees"], historical.total_fees)
                self.assertAlmostEqual(detail["realized_pnl"], sum(historical.trade_profits))
                self.assertEqual(detail["position_qty"], historical.cur_own_stocks)
                if historical.trades_list:
                    trade = historical.trades_list[0]
                    self.assertAlmostEqual(detail["fills"][0]["qty"], trade["shares"])
                    self.assertAlmostEqual(detail["fills"][0]["fill_price"], trade["entry_price"])
                    self.assertAlmostEqual(detail["fills"][1]["fill_price"], trade["exit_price"])


if __name__ == "__main__":
    unittest.main()
