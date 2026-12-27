"""Release-time session decay and raw response ownership regressions."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
import test_phase4_close_schema_inference as close_support
from macro_features import prepare_macro_raw_features, transform_macro_surprise_ewm
from preprocessing_pipeline import Pipeline, TRANSFORM_VERSION
from tv_provider import TradingViewProvider, ProviderConfig, ProviderError
import engine
import sweep
import walk_forward
import tv_cache


class TestReleaseTimeOwnership(unittest.TestCase):
    def setUp(self):
        self.helper = prior.TestDurableReplayDiagnostics()
        self.alpha = 1 - 2 ** (-1 / 5)
        self.scale = {"per_indicator_sigma": {"US|NFP": 1.}, "global_sigma": 1.}

    def calendar(self, events):
        return pd.DataFrame({"event_ts_utc": pd.to_datetime([t for t, _ in events]),
                             "country": "US", "indicator": "NFP", "importance": 1,
                             "actual": [v for _, v in events], "forecast": 0.})

    def values(self, index, events, interval="1D"):
        _, state = prepare_macro_raw_features(pd.to_datetime(index, utc=True), self.calendar(events),
                                              interval=interval, calendar_id="XNYS")
        timing = {k: state[k] for k in ("release_events", "decision_cutoffs") if k in state}
        # Older sources expose cutoffs but not timestamp-preserving releases.
        if "release_events" not in timing:
            timing = {}
        return transform_macro_surprise_ewm(state["aligned_events"], self.scale,
                    exchange_dates=state["exchange_dates"], pre_window_events=state["pre_window_events"],
                    calendar_id="XNYS", **timing)

    def test_weekly_releases_keep_timestamps_and_only_simultaneous_events_average(self):
        monday = "2024-04-01T12:30Z"; friday = "2024-04-05T12:30Z"
        cases = [([(monday, 1.)], self.alpha * 2 ** (-4 / 5)),
                 ([(friday, 1.)], self.alpha),
                 ([(monday, 1.), (friday, -1.)], self.alpha * (2 ** (-4 / 5) - 1)),
                 ([(monday, 1.), (monday, 3.)], 2 * self.alpha * 2 ** (-4 / 5)),
                 ([(monday, 1.), ("2024-04-01T13:30Z", 3.)], 4 * self.alpha * 2 ** (-4 / 5))]
        for events, expected in cases:
            with self.subTest(events=events):
                self.assertAlmostEqual(self.values(["2024-04-01"], events, "1W")[0], expected, 14)
        idx = pd.date_range("2022-01-03", "2024-12-30", freq="W-MON", tz="UTC")
        data = prior.prior.support._make_daily_ohlcv(len(idx), seed=19); data.index = idx
        for events, expected in cases[:3]:
            p = Pipeline(data, feature_set="macro", interval="1W", calendar_id="XNYS", calendar_df=self.calendar(events))
            p.clean_and_prepare(); train, _, _, _ = p.train_test_split_scale(.8)
            saved = json.loads(json.dumps(engine._summarize_fitted_transform(p.fitted_transform_state)))
            inferred, rows, _ = p.prepare_inference_features(fitted_state=saved)
            np.testing.assert_array_equal(train, inferred[rows.index.get_indexer(p.train_df.index)])
            self.assertAlmostEqual(rows.loc["2024-04-01", "macro_surprise_ewm"], expected, 14)

    def test_holiday_prewindow_weekly_and_strict_cutoff_use_actual_sessions(self):
        impulse = [("2024-03-28T12:30Z", 1.)]
        for index, interval in [(["2024-04-05"], "1D"), (["2024-04-01"], "1W"),
                                (["2024-03-28", "2024-04-01", "2024-04-02", "2024-04-03", "2024-04-04", "2024-04-05"], "1D")]:
            without = self.values(index, impulse, interval)
            with_zero = self.values(index, impulse + [("2024-03-29T12:30Z", 0.)], interval)
            np.testing.assert_allclose(without, with_zero, rtol=0, atol=1e-15)
            self.assertAlmostEqual(without[-1], .5 * self.alpha, 14)
        equal = self.values(["2024-04-01", "2024-04-08"], [("2024-04-05T20:00Z", 1.)], "1W")
        np.testing.assert_allclose(equal, [0., .5 * self.alpha], rtol=0, atol=1e-15)

    def test_v1_v2_saved_states_and_pinned_manifests_remain_replayable(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); cache = self.helper.cache(root / "cache")
            for version in ("train_only_zscore_winsor_v1", "train_only_zscore_winsor_v2"):
                with patch.object(engine, "TRANSFORM_VERSION", version):
                    original = engine.run_backtest(self.helper.cfg, cache=cache)
                manifest = original.metadata["data_provenance"]["input_manifest_id"]
                path = cache.input_manifests_dir / (manifest + ".json"); before = path.read_bytes()
                replay = engine.run_backtest({**self.helper.cfg, "input_manifest_id": manifest},
                         cache=tv_cache.MarketDataCache(cache_root=root / "cache", provider=None))
                self.assertEqual(original.metrics, replay.metrics)
                self.assertEqual(original.to_dict()["equity_curve"], replay.to_dict()["equity_curve"])
                self.assertEqual(replay.metadata["data_provenance"]["input_manifest_id"], manifest)
                self.assertEqual(before, path.read_bytes())
                data, _, calendar = prior.prior.TestAstraPhase4().inputs()
                p = Pipeline(data, feature_set="macro", calendar_df=calendar, transform_version=version)
                p.clean_and_prepare(); train, _, _, _ = p.train_test_split_scale(.7)
                state = json.loads(json.dumps(engine._summarize_fitted_transform(p.fitted_transform_state)))
                inferred, rows, _ = Pipeline(data, feature_set="macro", calendar_df=calendar).prepare_inference_features(fitted_state=state)
                np.testing.assert_array_equal(train, inferred[rows.index.get_indexer(p.train_df.index)])
            latest = engine.run_backtest(self.helper.cfg, cache=cache)
            self.assertEqual(latest.ml_diagnostics["transform_version"], TRANSFORM_VERSION)

    @staticmethod
    def payloads(root):
        return {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.suffix in {".json", ".parquet"}}

    def test_wrong_window_raw_calendar_never_replaces_healthy_data_and_overlap_is_valid(self):
        import tradingview as tv
        wrong_stamp = [1548240990]
        class Client:
            async def get_economic_calendar(inner, countries, from_timestamp, to_timestamp, **kwargs):
                if from_timestamp <= 1516704990 <= to_timestamp:
                    return [tv.EconomicEvent("wrong", "CPI", "US", "CPI", "USCPI", wrong_stamp[0],
                                            tv.EconomicImportance.High, 1., 2., None)]
                return []
        provider = TradingViewProvider(config=ProviderConfig(max_req_per_sec=300., burst_capacity=300.), client_factory=lambda **kw: Client())
        for refresh in (False, True):
            with tempfile.TemporaryDirectory() as td:
                root = Path(td); cache = self.helper.cache(root)
                call = lambda **kw: cache.get_or_fetch_economic_calendar(("US",), "2018-01-01", "2018-12-31T23:59:59Z", **kw)
                if refresh: call()
                before = self.payloads(root)
                with patch.object(cache.provider, "get_economic_calendar", side_effect=provider.get_economic_calendar):
                    for stamp in (1548240990, int(pd.Timestamp("2018-03-01T12:00Z").timestamp())):
                        wrong_stamp[0] = stamp
                        with self.assertRaises(ProviderError): call(refresh=refresh)
                self.assertEqual(before, self.payloads(root))
                if refresh: self.assertGreater(len(call(cache_only=True)[0]), 0)
        stamp = int(pd.Timestamp("2024-02-14T12:00Z").timestamp())
        class Overlap:
            async def get_economic_calendar(inner, countries, from_timestamp, to_timestamp, **kwargs):
                return [tv.EconomicEvent("overlap", "CPI", "US", "CPI", "USCPI", stamp,
                         tv.EconomicImportance.High, 1., 2., None)] if from_timestamp <= stamp <= to_timestamp else []
        provider = TradingViewProvider(config=ProviderConfig(max_req_per_sec=300., burst_capacity=300.), client_factory=lambda **kw: Overlap())
        result = provider.get_economic_calendar(("US",), "2024-01-01", "2024-04-30")
        self.assertEqual(len(result.df), 1); self.assertEqual(result.raw_event_count, 2)
        empty = provider.get_economic_calendar(("US",), "2024-06-01", "2024-06-30")
        self.assertTrue(empty.df.empty)

    def test_genuine_fundamental_identity_is_checked_before_normalization_and_empty_publication(self):
        import tradingview as tv
        current = [None]
        class Client:
            async def get_fundamental(inner, *args, **kwargs): return current[0]
        provider = TradingViewProvider(config=ProviderConfig(max_req_per_sec=300., burst_capacity=300.), client_factory=lambda **kw: Client())
        for refresh in (False, True):
            with tempfile.TemporaryDirectory() as td:
                root = Path(td); cache = self.helper.cache(root)
                identity = cache.provider.resolver.resolve("NASDAQ:AAPL")
                call = lambda **kw: cache.get_or_fetch_fundamental("NASDAQ:AAPL", "total_equity", period="FQ", **kw)
                if refresh: call()
                before = self.payloads(root)
                for symbol, exchange, metric, period in [("JPM", "NASDAQ", "total_equity", tv.FinancialPeriod.FiscalQuarter),
                        ("AAPL", "NYSE", "total_equity", tv.FinancialPeriod.FiscalQuarter),
                        ("AAPL", "NASDAQ", "total_revenue", tv.FinancialPeriod.FiscalQuarter),
                        ("AAPL", "NASDAQ", "total_equity", tv.FinancialPeriod.FiscalYear)]:
                    for points in ([], [tv.FundamentalPoint(1516704990, 1., 0)]):
                        current[0] = tv.FundamentalSeries(symbol, exchange, metric, period, points)
                        with self.subTest(symbol=symbol, exchange=exchange, metric=metric, period=period, refresh=refresh, empty=not points), \
                             patch.object(provider.resolver, "async_resolve", new=AsyncMock(return_value=identity)), \
                             patch.object(cache.provider, "get_fundamental", side_effect=provider.get_fundamental):
                            with self.assertRaises(ProviderError): call(refresh=refresh)
                        self.assertEqual(before, self.payloads(root))
                current[0] = tv.FundamentalSeries("AAPL", "NASDAQ", "total_equity", tv.FinancialPeriod.FiscalQuarter, [])
                with patch.object(provider.resolver, "async_resolve", new=AsyncMock(return_value=identity)), \
                     patch.object(cache.provider, "get_fundamental", side_effect=provider.get_fundamental):
                    self.assertTrue(call(refresh=refresh)[0].empty)
                from tv_provider import normalize_fundamental_series
                for period in (tv.FinancialPeriod.FiscalQuarter, tv.FinancialPeriod.FiscalYear,
                               tv.FinancialPeriod.FiscalHalfYear, tv.FinancialPeriod.TrailingTwelveMonths,
                               tv.FinancialPeriod.NoAggregation):
                    raw = tv.FundamentalSeries("AAPL", "NASDAQ", "total_equity", period, [])
                    self.assertTrue(normalize_fundamental_series(raw, identity, "total_equity", str(period))[0].empty)

    def test_http_error_uses_configured_horizon_and_units(self):
        from fastapi.testclient import TestClient
        from app import create_app
        data = close_support.TestCloseSchemaInference().bars("2022-01-03", "2022-02-01")
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); cache = prior.prior.support.make_stub_cache(root / "cache", {"NASDAQ:AAPL": data})
            with TestClient(create_app(db_path=root / "runs.db", cache=cache)) as client:
                for mode, unit in (("bar_native", "bars"), ("trading_day_scaled", "trading sessions"), ("calendar_time_scaled", "calendar days")):
                    config = {**self.helper.cfg, "interval": "1h", "lookback_mode": mode, "prediction_horizon_bars": 60,
                              "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 5}}
                    response = client.post("/api/backtest", json=config)
                    self.assertEqual(response.status_code, 422)
                    self.assertIn("60 " + unit, response.text)
                    self.assertNotIn("5-day", response.text); self.assertNotIn("50-day", response.text)
                    for run, extra in ((sweep.run_parameter_sweep, self.helper.axes),
                                       (walk_forward.run_walk_forward_analysis, {"n_folds": 3, "train_ratio": .5, "purge_gap": 60})):
                        with self.assertRaisesRegex(ValueError, "60 " + unit):
                            run({**config, **extra}, cache=cache)


if __name__ == "__main__": unittest.main()
