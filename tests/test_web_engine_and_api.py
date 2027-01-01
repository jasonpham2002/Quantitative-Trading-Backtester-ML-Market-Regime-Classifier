import datetime as dt
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
WEB_BACKEND_DIR = REPO_ROOT / "web" / "backend"

for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(ML_DIR), str(WEB_BACKEND_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from strategy import MACrossover, RSIMeanReversion
from backtester import Backtest
import engine
from fastapi.testclient import TestClient
import app as fastapi_app_mod
from market_calendar import get_market_calendar
from tv_cache import MarketDataCache
from tv_provider import HistoricalFetchResult, ProviderSymbolNotFoundError
from tv_symbols import CURATED_SYMBOLS, InstrumentIdentity, SymbolResolver

UTC = dt.timezone.utc


def _make_synthetic_ohlcv(n_days: int = 120, start: str = "2023-01-03") -> pd.DataFrame:
    cal = get_market_calendar("XNYS")
    sessions = cal.expected_sessions(start, "2026-12-31")[:n_days]
    dates = pd.DatetimeIndex([pd.Timestamp(s) for s in sessions])
    trend = np.linspace(100.0, 130.0, len(dates))
    wave = 8.0 * np.sin(np.linspace(0, 6 * np.pi, len(dates)))
    close = trend + wave
    return pd.DataFrame(
        {
            "Open": close * 0.998,
            "High": close * 1.006,
            "Low": close * 0.994,
            "Close": close,
            "Volume": np.full(len(dates), 1_000_000.0),
        },
        index=dates,
    )


class _FakeTVProvider:
    """Deterministic offline TradingViewProvider stub for engine/API caching tests."""

    def __init__(self, df_by_symbol: dict[str, pd.DataFrame] | None = None):
        self.calls: list[dict] = []
        self.df_by_symbol = df_by_symbol or {}
        self.resolver = SymbolResolver()

    def _resolve_effective_adjustment(self, ident, req_adj: str):
        if getattr(ident, "asset_class", None) == "crypto" and req_adj != "none":
            return "none", "crypto_unadjusted_only"
        return req_adj, None

    def get_historical(self, symbol: str, **kwargs) -> HistoricalFetchResult:
        self.calls.append({"symbol": symbol, **kwargs})
        key = symbol.strip().upper()
        if key not in self.df_by_symbol:
            raise ProviderSymbolNotFoundError(f"Unknown symbol '{symbol}'")
        raw = self.df_by_symbol[key].copy()
        idx_utc = pd.DatetimeIndex(
            [pd.Timestamp(d.strftime("%Y-%m-%d") + "T21:00:00Z") for d in raw.index],
            tz="UTC",
            name="timestamp_utc",
        )
        raw.index = idx_utc
        s_d = kwargs.get("start_date")
        e_d = kwargs.get("end_date")
        if s_d:
            raw = raw.loc[raw.index >= pd.Timestamp(f"{s_d}T00:00:00Z")]
        if e_d:
            raw = raw.loc[raw.index <= pd.Timestamp(f"{e_d}T23:59:59Z")]
        if ":" in key:
            exch, sym = key.split(":", 1)
            ident = InstrumentIdentity(
                canonical_symbol=key,
                provider_symbol=sym,
                provider_exchange=exch,
                display_exchange=exch,
                asset_class="equity" if sym != "SPY" else "etf",
                instrument_type="stock" if sym != "SPY" else "fund",
                quote_currency="USD",
                exchange_timezone="America/New_York",
                calendar_id="XNAS" if exch == "NASDAQ" else "XNYS",
                session="0930-1600",
                resolution_source="curated",
            )
        else:
            ident = CURATED_SYMBOLS.get(key) or InstrumentIdentity(
                canonical_symbol=f"NASDAQ:{key}",
                provider_symbol=key,
                provider_exchange="NASDAQ",
                asset_class="equity",
                instrument_type="stock",
                quote_currency="USD",
                exchange_timezone="America/New_York",
                calendar_id="XNAS",
                session="0930-1600",
                resolution_source="curated",
            )
        adj = kwargs.get("adjustment", "dividends")
        return HistoricalFetchResult(
            df=raw,
            identity=ident,
            interval=kwargs.get("interval", "1D"),
            requested_adjustment=adj,
            effective_adjustment=adj,
            adjustment_fallback_reason=None,
            requested_session_type=kwargs.get("session_type", "regular"),
            effective_session_type=None,
            data_server="prodata",
            pagination_stop="reached_from",
            pages_fetched=1,
            dropped_rows_upstream=0,
            dropped_rows_local=0,
            duplicates_removed=0,
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            feed_delay_sec=0,
            fetched_at_utc="2026-12-22T00:00:00+00:00",
            retry_attempts=0,
            raw_symbol_info={"id": ident.canonical_symbol},
            raw_provider_timestamps=[int(ts.timestamp()) for ts in raw.index],
            sent_session_type=kwargs.get("session_type", "regular"),
            session_verification_status="unverified_upstream_request_only",
        )


class TestBacktesterExtensions(unittest.TestCase):
    def test_zero_cost_parity_and_trades_dataframe(self):
        df = _make_synthetic_ohlcv(120)
        strat = MACrossover(df.copy(), short_window=5, long_window=15)
        bt = Backtest(df.copy(), strat, starting_cash=100_000.0)
        bt.run()

        trades_df = bt.get_trades_dataframe()
        eq_df = bt.get_equity_dataframe()

        self.assertGreater(len(trades_df), 0)
        self.assertAlmostEqual(bt.total_fees, 0.0, places=8)
        self.assertAlmostEqual(
            float(trades_df["net_pnl"].sum()),
            float(bt.tot_net_worth.iloc[-1]) - 100_000.0,
            places=5,
        )
        self.assertEqual(len(eq_df), len(df))
        self.assertIn("benchmark_equity", eq_df.columns)
        self.assertIn("drawdown", eq_df.columns)

    def test_commission_and_slippage_reconciliation(self):
        df = _make_synthetic_ohlcv(120)
        strat0 = MACrossover(df.copy(), short_window=5, long_window=15)
        bt0 = Backtest(df.copy(), strat0, starting_cash=100_000.0)
        bt0.run()

        strat_cost = MACrossover(df.copy(), short_window=5, long_window=15)
        bt_cost = Backtest(
            df.copy(),
            strat_cost,
            starting_cash=100_000.0,
            commission=0.001,
            slippage=0.0005,
        )
        bt_cost.run()

        trades_cost = bt_cost.get_trades_dataframe()
        self.assertGreater(bt_cost.total_fees, 0.0)
        self.assertAlmostEqual(float(trades_cost["fees"].sum()), bt_cost.total_fees, places=5)
        self.assertLess(float(bt_cost.tot_net_worth.iloc[-1]), float(bt0.tot_net_worth.iloc[-1]))
        self.assertAlmostEqual(
            float(trades_cost["net_pnl"].sum()),
            float(bt_cost.tot_net_worth.iloc[-1]) - 100_000.0,
            places=5,
        )

    def test_rsi_custom_thresholds(self):
        df = _make_synthetic_ohlcv(150)
        s_default = RSIMeanReversion(df.copy(), time_window=14)
        sig_default = s_default.generate_signal()

        s_custom = RSIMeanReversion(df.copy(), time_window=14, oversold=40, overbought=60)
        sig_custom = s_custom.generate_signal()

        self.assertEqual(s_default.oversold, 30)
        self.assertEqual(s_default.overbought, 70)
        self.assertFalse(sig_default.equals(sig_custom))


class TestEngineFacade(unittest.TestCase):
    def test_list_datasets_includes_legacy_and_tradingview_spy(self):
        ds = engine.list_datasets()
        ids = [d["id"] for d in ds]
        self.assertIn("LEGACY:SPY_5Y", ids)
        self.assertIn("AMEX:SPY", ids)

    def test_run_backtest_macrossover_legacy_spy_baseline(self):
        # Phase 2 contract: explicit LEGACY:SPY_5Y reproduces frozen SPY_5_years Baseline A
        res = engine.run_backtest({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MACrossover",
            "starting_capital": 100_000.0,
            "commission_pct": 0.0,
            "slippage_bps": 0.0,
            "params": {"short_window": 20, "long_window": 50},
        })
        payload = res.to_dict()
        serialized = json.dumps(payload, allow_nan=False)
        self.assertGreater(len(serialized), 100)
        self.assertAlmostEqual(payload["metrics"]["total_return"], 0.1854, places=3)
        self.assertAlmostEqual(payload["metrics"]["sharpe_ratio"], 0.3623, places=3)
        self.assertAlmostEqual(payload["metrics"]["max_drawdown"], -0.2880, places=3)
        self.assertEqual(payload["metadata"]["data_provenance"]["provider"], "legacy_csv")

    def test_bare_spy_routes_to_tradingview_amex_spy_no_shadowing(self):
        df_mock = _make_synthetic_ohlcv(90)
        fake_prov = _FakeTVProvider({"SPY": df_mock, "AMEX:SPY": df_mock})
        with tempfile.TemporaryDirectory() as tmpdir:
            cache = MarketDataCache(cache_root=Path(tmpdir) / "tv_cache", provider=fake_prov)
            res = engine.run_backtest(
                {
                    "dataset_id": "SPY",
                    "strategy": "MACrossover",
                    "start_date": df_mock.index.min().strftime("%Y-%m-%d"),
                    "end_date": df_mock.index.max().strftime("%Y-%m-%d"),
                    "params": {"short_window": 5, "long_window": 15},
                },
                cache=cache,
            )
            self.assertEqual(len(fake_prov.calls), 1)
            self.assertEqual(res.metadata["ticker"], "AMEX:SPY")
            self.assertEqual(res.metadata["data_provenance"]["provider"], "tradingview")
            self.assertEqual(res.metadata["data_provenance"]["canonical_symbol"], "AMEX:SPY")
            self.assertEqual(res.metadata["data_provenance"]["row_count"], 90)

    def test_run_backtest_rsi_with_costs(self):
        res = engine.run_backtest({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "RSIMeanReversion",
            "starting_capital": 100_000.0,
            "commission_pct": 0.05,
            "slippage_bps": 5.0,
            "params": {"time_window": 14, "oversold": 30, "overbought": 70},
        })
        payload = res.to_dict()
        json.dumps(payload, allow_nan=False)
        self.assertGreater(payload["metrics"]["total_fees"], 0.0)
        self.assertGreater(len(payload["trades"]), 0)

    def test_run_backtest_ml_hybrid_numpy_and_pytorch(self):
        res_np = engine.run_backtest({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MLHybridStrategy",
            "starting_capital": 100_000.0,
            "params": {
                "base_strategy": "MACrossover",
                "short_window": 20,
                "long_window": 50,
                "model_type": "logistic_regression",
                "feature_set": "basic",
                "n_epochs": 300,
            },
        })
        payload_np = res_np.to_dict()
        json.dumps(payload_np, allow_nan=False)
        self.assertIsNotNone(payload_np["ml_diagnostics"])
        self.assertEqual(payload_np["ml_diagnostics"]["model_type"], "logistic_regression")
        self.assertGreater(len(payload_np["ml_diagnostics"]["feature_weights"]), 0)

        res_lstm = engine.run_backtest({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MLHybridStrategy",
            "starting_capital": 100_000.0,
            "params": {
                "base_strategy": "MACrossover",
                "short_window": 20,
                "long_window": 50,
                "model_type": "lstm",
                "feature_set": "extended",
                "torch_epochs": 6,
                "seq_len": 20,
            },
        })
        payload_lstm = res_lstm.to_dict()
        json.dumps(payload_lstm, allow_nan=False)
        self.assertIsNotNone(payload_lstm["ml_diagnostics"])
        self.assertEqual(payload_lstm["ml_diagnostics"]["model_type"], "lstm")
        self.assertGreater(len(payload_lstm["ml_diagnostics"]["loss_history"]), 0)


class TestFastApiEndpoints(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmp = tempfile.TemporaryDirectory(prefix="qb_api_test_")
        cls.app = fastapi_app_mod.create_app(
            db_path=Path(cls._tmp.name) / "runs.db",
            cache_root=Path(cls._tmp.name) / "tv_cache",
        )
        cls.client = TestClient(cls.app)

    @classmethod
    def tearDownClass(cls):
        cls.app.state.job_manager.shutdown(wait=True)
        cls.app.state.history_store.close()
        cls._tmp.cleanup()

    def test_metadata_endpoints(self):
        r_ds = self.client.get("/api/datasets")
        self.assertEqual(r_ds.status_code, 200)
        ids = [d["id"] for d in r_ds.json()["datasets"]]
        self.assertIn("LEGACY:SPY_5Y", ids)
        self.assertIn("AMEX:SPY", ids)

        r_st = self.client.get("/api/strategies")
        self.assertEqual(r_st.status_code, 200)
        sids = [s["id"] for s in r_st.json()["strategies"]]
        self.assertEqual(sids, ["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"])

    def test_ambiguous_backtest_choices_survive_sync_stream_and_poll(self):
        from tv_symbols import AmbiguousSymbolError
        choices = [{"canonical_symbol": f"{exchange}:ABC"} for exchange in ("NYSE", "TSX")]
        error = AmbiguousSymbolError("ABC", choices)
        config = {"dataset_id": "ABC", "strategy": "MACrossover",
                  "params": {"short_window": 20, "long_window": 50}}
        with patch("jobs.run_backtest", side_effect=error):
            response = self.client.post("/api/runs", json=config)
            run = "/api/runs/" + response.json()["run_id"]
            events = self.client.get(run + "/events").text
            payload = [json.loads(line[6:]) for line in events.splitlines() if line.startswith("data: ")][-1]
            self.assertEqual(payload["candidates"], choices)
            self.assertEqual(self.client.get(run).json()["candidates"], choices)
        with patch.object(fastapi_app_mod, "run_backtest", side_effect=error):
            response = self.client.post("/api/backtest", json=config)
            self.assertEqual(response.status_code, 422)
            self.assertEqual(response.json()["detail"]["candidates"], choices)

    def test_sync_backtest_and_validation_error(self):
        r_ok = self.client.post("/api/backtest", json={
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MACrossover",
            "params": {"short_window": 20, "long_window": 50},
        })
        self.assertEqual(r_ok.status_code, 200)
        self.assertIn("metrics", r_ok.json())

        r_bad = self.client.post("/api/backtest", json={
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MACrossover",
            "params": {"short_window": 60, "long_window": 20},
        })
        self.assertEqual(r_bad.status_code, 422)

    def test_async_run_lifecycle(self):
        r_create = self.client.post("/api/runs", json={
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "RSIMeanReversion",
            "params": {"time_window": 14, "oversold": 30, "overbought": 70},
        })
        self.assertEqual(r_create.status_code, 200)
        run_id = r_create.json()["run_id"]

        import time
        job = None
        for _ in range(50):
            r_get = self.client.get(f"/api/runs/{run_id}")
            self.assertEqual(r_get.status_code, 200)
            job = r_get.json()
            if job["status"] in ("completed", "failed"):
                break
            time.sleep(0.05)

        self.assertIsNotNone(job)
        self.assertEqual(job["status"], "completed")
        self.assertIn("metrics", job["result"])
        self.assertEqual(job["result"]["metadata"]["data_provenance"]["provider"], "legacy_csv")


class TestOnDemandTradingViewCaching(unittest.TestCase):
    def test_datasets_endpoint_lists_distinct_legacy_and_tv_watchlist(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_app = fastapi_app_mod.create_app(
                db_path=Path(tmpdir) / "runs.db",
                cache_root=Path(tmpdir) / "tv_cache",
            )
            client = TestClient(tmp_app)
            try:
                r = client.get("/api/datasets")
                self.assertEqual(r.status_code, 200)
                by_id = {d["id"]: d for d in r.json()["datasets"]}
                self.assertIn("LEGACY:SPY_5Y", by_id)
                self.assertTrue(by_id["LEGACY:SPY_5Y"]["cached"])
                self.assertEqual(by_id["LEGACY:SPY_5Y"]["source"], "legacy_csv")
                self.assertIn("AMEX:SPY", by_id)
                self.assertEqual(by_id["AMEX:SPY"]["source"], "tradingview")
                for sym in ("NASDAQ:QQQ", "NASDAQ:AAPL", "NASDAQ:MSFT", "NASDAQ:NVDA", "AMEX:GLD"):
                    self.assertIn(sym, by_id)
            finally:
                tmp_app.state.history_store.close()

    def test_on_demand_fetch_caches_parquet_and_reuses_snapshot(self):
        df_mock = _make_synthetic_ohlcv(90)
        wider_df = _make_synthetic_ohlcv(180)
        wider_df.index = pd.date_range("2022-09-01", periods=180, freq="B")
        fake_prov = _FakeTVProvider({"TSLA": df_mock, "NASDAQ:TSLA": df_mock})

        with tempfile.TemporaryDirectory() as tmpdir:
            cache = MarketDataCache(cache_root=Path(tmpdir) / "tv_cache", provider=fake_prov)
            events = []
            res1 = engine.run_backtest(
                {
                    "dataset_id": "tsla",
                    "strategy": "MACrossover",
                    "start_date": df_mock.index.min().strftime("%Y-%m-%d"),
                    "end_date": df_mock.index.max().strftime("%Y-%m-%d"),
                    "params": {"short_window": 5, "long_window": 15},
                },
                progress_cb=events.append,
                cache=cache,
            )
            self.assertEqual(len(fake_prov.calls), 1)
            self.assertTrue(any(ev.get("stage") == "fetching" for ev in events))
            self.assertEqual(res1.metadata["ticker"], "NASDAQ:TSLA")
            self.assertEqual(res1.metadata["data_provenance"]["provider"], "tradingview")

            # Second run within cached dates serves from immutable Parquet cache with 0 extra provider calls
            res2 = engine.run_backtest(
                {
                    "dataset_id": "NASDAQ:TSLA",
                    "strategy": "MACrossover",
                    "start_date": df_mock.index.min().strftime("%Y-%m-%d"),
                    "end_date": df_mock.index.max().strftime("%Y-%m-%d"),
                    "params": {"short_window": 5, "long_window": 15},
                },
                cache=cache,
            )
            self.assertEqual(len(fake_prov.calls), 1)
            self.assertEqual(res2.metadata["data_provenance"]["cache_status"], "hit")
            self.assertAlmostEqual(res1.metrics["total_return"], res2.metrics["total_return"], places=6)

            # Catalog reflects NASDAQ:TSLA as cached TradingView Parquet
            catalog = {d["id"]: d for d in engine.list_datasets(cache=cache)}
            self.assertIn("NASDAQ:TSLA", catalog)
            self.assertTrue(catalog["NASDAQ:TSLA"]["cached"])
            self.assertEqual(catalog["NASDAQ:TSLA"]["source"], "tradingview")

            # Explicit refresh triggers new fetch
            wider_df = _make_synthetic_ohlcv(180, start="2022-09-01")
            fake_prov.df_by_symbol["NASDAQ:TSLA"] = wider_df
            engine.run_backtest(
                {
                    "dataset_id": "NASDAQ:TSLA",
                    "strategy": "MACrossover",
                    "start_date": "2022-09-01",
                    "end_date": wider_df.index.max().strftime("%Y-%m-%d"),
                    "force_refresh": True,
                    "params": {"short_window": 5, "long_window": 15},
                },
                cache=cache,
            )
            self.assertEqual(len(fake_prov.calls), 2)

    def test_invalid_or_empty_ticker_returns_422_or_502(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            fake_prov = _FakeTVProvider({})
            cache = MarketDataCache(cache_root=Path(tmpdir) / "tv_cache", provider=fake_prov)
            tmp_app = fastapi_app_mod.create_app(
                db_path=Path(tmpdir) / "runs.db",
                cache_root=Path(tmpdir) / "tv_cache",
                cache=cache,
            )
            client = TestClient(tmp_app)
            try:
                for bad in ("", "   ", "INVALID TICKER!!", "../etc/passwd"):
                    r_sync = client.post("/api/backtest", json={"dataset_id": bad, "strategy": "MACrossover"})
                    self.assertEqual(r_sync.status_code, 422)
                    r_async = client.post("/api/runs", json={"dataset_id": bad, "strategy": "MACrossover"})
                    self.assertEqual(r_async.status_code, 422)

                r_unknown = client.post("/api/backtest", json={
                    "dataset_id": "NASDAQ:BADSYMBOL99",
                    "strategy": "MACrossover",
                })
                self.assertEqual(r_unknown.status_code, 502)
                self.assertIn("BADSYMBOL99", r_unknown.json()["detail"])
            finally:
                tmp_app.state.history_store.close()


if __name__ == "__main__":
    unittest.main()
