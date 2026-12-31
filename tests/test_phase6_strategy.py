"""Offline provider-backed warmup and immutable target-free paper inference."""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from web.backend import paper_strategy as strategy
from tests.tv_stub_support import make_stub_cache, to_session_frame


class TestPaperStrategy(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="quant-phase6-strategy-")
        self.addCleanup(self.temp.cleanup)
        self.env = patch.dict(os.environ, {
            "QUANT_RUNS_DB_PATH": self.temp.name + "/runs.db", "QUANT_TV_CACHE_ROOT": self.temp.name + "/cache",
            "MPLCONFIGDIR": self.temp.name + "/mpl", "XDG_CACHE_HOME": self.temp.name + "/xdg",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        rng = np.random.default_rng(617)
        prices = 100 * np.exp(np.cumsum(rng.normal(.0005, .015, 440)))
        self.frame = to_session_frame(pd.DataFrame({"Open": prices, "High": prices + 1,
            "Low": prices - 1, "Close": prices, "Volume": rng.integers(10000, 100000, 440).astype(float)}))
        self.cache = make_stub_cache(Path(self.temp.name) / "cache", {"NASDAQ:AAPL": self.frame.iloc[:400]})
        self.provider = self.cache.provider
        self.patch_cache = patch.object(strategy, "get_shared_cache", return_value=self.cache)
        self.patch_cache.start()
        self.addCleanup(self.patch_cache.stop)

    def config(self, name="MACrossover", **kwargs):
        return {"canonical_symbol": "NASDAQ:AAPL", "dataset_id": "NASDAQ:AAPL", "strategy": name,
                "adjustment": "dividends", "interval": "1D", "end_date": self.frame.index[399].isoformat(),
                "params": kwargs}

    def warm(self, config):
        return asyncio.run(strategy.warmup(config, self.provider))

    def test_frozen_inference_reaches_session_and_equity(self):
        from tests.test_paper_trading_and_parity import Hub
        from web.backend.history import RunHistoryStore
        from web.backend.paper_engine import PaperTradingEngine

        async def exercise():
            store = RunHistoryStore(Path(self.temp.name) / "paper.db")
            self.addCleanup(store.close)
            engine = PaperTradingEngine(store, Hub(), lambda _: None, cache=self.cache)
            try:
                config = self.config("PureMLStrategy", model_type="logistic_regression", n_epochs=5)
                created = await engine.create(config)
                self.assertEqual(created["status"], "RUNNING", created)
                sid = created["session_id"]
                bootstrap = strategy._records(self.frame.iloc[20:21])[0]
                await engine.process_event(sid, dict(bootstrap, type="bar", symbol="NASDAQ:AAPL",
                    interval="1D", event_kind="bootstrap", is_finalized=False))
                self.assertEqual(engine.detail(sid)["status"], "RUNNING")
                bar = strategy._records(self.frame.iloc[400:401])[0]
                await engine.process_event(sid, dict(bar, type="bar", symbol="NASDAQ:AAPL",
                    interval="1D", is_finalized=True, feed_delay_sec=0))
                detail = engine.detail(sid)
                self.assertIsNotNone(detail["last_ml_prob"])
                self.assertEqual(detail["equity_points"][-1]["ml_prob"], detail["last_ml_prob"])
                state = json.loads(engine._row(sid)["mutable_state_json"])
                self.assertEqual(detail["data_provenance"], state["data_provenance"])
                self.assertEqual(detail["pit_disclosures"], state["pit_disclosures"])
            finally:
                await engine.shutdown()
        asyncio.run(exercise())

    def test_technical_parity_and_missing_volume(self):
        for name in ("MACrossover", "RSIMeanReversion"):
            with self.subTest(name=name):
                config = self.config(name)
                state, artifacts, snapshots = self.warm(config)
                self.assertTrue(snapshots)
                self.assertEqual(list(artifacts), ["strategy_manifest.json"])
                for bar in strategy._records(self.frame.iloc[400:410]):
                    actual = strategy.decide(config, state, artifacts, bar)
                    frame = strategy._frame(state["bars"], config, state["calendar_id"])
                    expected, _ = strategy.engine._build_base_strategy(name, frame, frame, "NASDAQ:AAPL", {})
                    self.assertEqual(actual, expected.generate_signal().iloc[-1])
                bar = strategy._records(self.frame.iloc[410:411])[0]
                bar["volume"] = None
                strategy.decide(config, state, artifacts, bar)
                self.assertIsNone(state["bars"][-1]["volume"])

    def test_all_model_families_roundtrip_and_target_free_no_retraining(self):
        models = ["logistic_regression", "random_forest", "xgboost", "lightgbm", "mlp", "lstm", "gru", "cnn1d", "transformer", "voting_ensemble"]
        for model_type in models:
            with self.subTest(model=model_type):
                params = {"model_type": model_type, "n_epochs": 5, "tree_n_estimators": 4, "torch_epochs": 1,
                          "hidden_dim": 8, "seq_len": 3, "num_layers": 1, "filters": 8}
                if model_type == "voting_ensemble":
                    params["ensemble_members"] = ["logistic_regression", "gru"]
                config = self.config("PureMLStrategy", **params)
                with patch.object(strategy.engine, "_fit_regime_model_split", wraps=strategy.engine._fit_regime_model_split) as fit:
                    state, artifacts, _ = self.warm(config)
                    self.assertEqual(fit.call_count, 1)
                    manifest = json.loads(artifacts["strategy_manifest.json"])
                    model = strategy._load_model(manifest["model"], artifacts)
                    self.assertIsNotNone(model)
                    self.assertEqual(len(manifest["feature_names"]), 4 if model_type == "logistic_regression" else 14)
                    state = json.loads(json.dumps(state, allow_nan=False))
                    frozen = copy.deepcopy(artifacts)
                    with patch.object(strategy.Pipeline, "generate_target", side_effect=AssertionError("target during inference")):
                        bar = strategy._records(self.frame.iloc[400:401])[0]
                        signal = strategy.decide(config, state, artifacts, bar)
                        self.assertIn(signal, (0, 1))
                        self.assertTrue(np.isfinite(state["last_ml_prob"]))
                        before = copy.deepcopy(state)
                        self.assertEqual(strategy.decide(config, state, artifacts, bar), signal)
                        self.assertEqual(before, state)
                    self.assertEqual(fit.call_count, 1)
                    self.assertEqual(frozen, artifacts)

    def test_reconcile_gap_preserves_original_state_and_never_trains(self):
        config = self.config("PureMLStrategy", model_type="logistic_regression", n_epochs=5)
        state, artifacts, _ = self.warm(config)
        before = copy.deepcopy(state)
        self.provider.frames["NASDAQ:AAPL"] = self.frame.iloc[:410]
        self.cache._clock_fn = lambda: (self.frame.index[409] + pd.Timedelta(hours=2)).to_pydatetime()
        with patch.object(strategy.engine, "_fit_regime_model_split", side_effect=AssertionError("retrained")):
            recovered = asyncio.run(strategy.reconcile(config, state, self.provider))
            self.assertEqual(state, before)
            self.assertEqual(len(recovered["bars"]), 410)
            self.assertEqual(recovered["strategy_last_ts"], state["strategy_last_ts"])
            strategy.decide(config, recovered, artifacts, strategy._records(self.frame.iloc[410:411])[0])
        self.assertEqual(len(recovered["bars"]), 411)

    def test_future_reconciled_rows_do_not_change_current_decision(self):
        config = self.config("PureMLStrategy", model_type="logistic_regression", n_epochs=5)
        state, artifacts, _ = self.warm(config)
        contaminated = copy.deepcopy(state)
        future = strategy._records(self.frame.iloc[401:410])
        for item in future:
            for key in strategy._FIELDS[:4]:
                item[key] *= 1000
        contaminated["bars"].extend(future)
        bar = strategy._records(self.frame.iloc[400:401])[0]
        self.assertEqual(strategy.decide(config, state, artifacts, bar), strategy.decide(config, contaminated, artifacts, bar))
        self.assertEqual(state["last_ml_prob"], contaminated["last_ml_prob"])

    def test_bad_prices_corrupt_artifact_and_config_fail_without_state_changes(self):
        config = self.config("PureMLStrategy", model_type="logistic_regression", n_epochs=5)
        state, artifacts, _ = self.warm(config)
        bar = strategy._records(self.frame.iloc[400:401])[0]
        cases = [({**bar, "close": float("nan")}, config, artifacts),
                 ({**bar, "timestamp": True}, config, artifacts),
                 (bar, {**config, "params": {"model_type": "logistic_regression", "n_epochs": 6}}, artifacts),
                 (bar, config, {**artifacts, "weights.npz": b"corrupt"})]
        for current, changed_config, changed_artifacts in cases:
            before = copy.deepcopy(state)
            with self.assertRaises((ValueError, KeyError)):
                strategy.decide(changed_config, state, changed_artifacts, current)
            self.assertEqual(state, before)

    def test_short_warmup_cannot_be_overridden(self):
        self.provider.frames["NASDAQ:AAPL"] = self.frame.iloc[:5]
        self.cache._clock_fn = lambda: self.frame.index[5].to_pydatetime()
        with self.assertRaises(ValueError):
            self.warm({**self.config(), "allow_partial_history": True, "end_date": None})

    def test_corporate_action_revision_requires_authoritative_details(self):
        config = self.config()
        state, _, _ = self.warm(config)
        self.provider.frames["NASDAQ:AAPL"] = self.frame.iloc[:410].copy()
        self.provider.frames["NASDAQ:AAPL"].loc[:, ["Open", "High", "Low", "Close"]] /= 2
        self.cache._clock_fn = lambda: (self.frame.index[409] + pd.Timedelta(hours=2)).to_pydatetime()
        before = copy.deepcopy(state)
        with self.assertRaisesRegex(ValueError, "CORPORATE_ACTION_RECONCILIATION_REQUIRED"):
            asyncio.run(strategy.reconcile(config, state, self.provider))
        self.assertEqual(before, state)
        self.provider.get_corporate_actions = lambda *a, **kw: [{"id": "split-1", "timestamp": int(self.frame.index[400].timestamp()), "split_ratio": 2., "dividend_per_share": 0.}]
        recovered = asyncio.run(strategy.reconcile(config, state, self.provider))
        self.assertEqual(recovered["corporate_actions"][0]["split_ratio"], 2.)
        self.assertAlmostEqual(recovered["bars"][0]["close"], state["bars"][0]["close"] / 2)

    def test_injected_cache_never_uses_global_factory(self):
        config = self.config()
        with patch.object(strategy, "get_shared_cache", side_effect=AssertionError("global factory used")):
            state, _, _ = asyncio.run(strategy.warmup(config, self.cache))
            recovered = asyncio.run(strategy.reconcile({**config, "end_date": self.frame.index[399].isoformat()}, state, self.cache))
        self.assertTrue(recovered["bars"])

    def test_macro_and_full_quant_use_frozen_transforms_and_fresh_context(self):
        from tests.test_ml_leakage_and_quant_features import _make_calendar_df, _make_equity_fundamentals
        self.provider.calendar_df = _make_calendar_df("2021-11-01", 90)
        self.provider.fundamentals["NASDAQ:AAPL"] = _make_equity_fundamentals("2020-03-31", 20)
        self.provider.split_frames["NASDAQ:AAPL"] = self.frame.iloc[:400]
        for feature_set, count in (("macro", 18), ("full_quant", 24)):
            with self.subTest(feature_set=feature_set):
                config = {**self.config("PureMLStrategy", model_type="logistic_regression", n_epochs=5), "feature_set": feature_set}
                state, artifacts, snapshots = self.warm(config)
                manifest = json.loads(artifacts["strategy_manifest.json"])
                self.assertEqual(len(manifest["feature_names"]), count)
                self.assertGreater(len(snapshots), 1)
                state = json.loads(json.dumps(state, allow_nan=False))
                bar = strategy._records(self.frame.iloc[400:401])[0]
                with patch.object(strategy.Pipeline, "generate_target", side_effect=AssertionError("target during inference")):
                    self.assertIn(strategy.decide(config, state, artifacts, bar), (0, 1))
                stale = copy.deepcopy(state)
                stale["feature_context_asof_ts"] = 0
                with self.assertRaisesRegex(ValueError, "FEATURE_CONTEXT_REFRESH_REQUIRED"):
                    strategy.decide(config, stale, artifacts, strategy._records(self.frame.iloc[401:402])[0])
                wrong = {**config, "interval": "1h"}
                with self.assertRaisesRegex(ValueError, "identity mismatch"):
                    strategy.decide(wrong, state, artifacts, strategy._records(self.frame.iloc[401:402])[0])

    def test_reconcile_honors_cutoff_and_filters_future_corporate_actions(self):
        config = self.config()
        state, _, _ = self.warm(config)
        self.provider.frames["NASDAQ:AAPL"] = self.frame.iloc[:410]
        self.cache._clock_fn = lambda: (self.frame.index[409] + pd.Timedelta(hours=2)).to_pydatetime()
        self.provider.get_corporate_actions = lambda *a, **kw: [{"id": "cash-before", "timestamp": int(self.frame.index[401].timestamp()), "dividend_per_share": .1},
                                                             {"id": "cash-future", "timestamp": int(self.frame.index[409].timestamp()), "dividend_per_share": .2}]
        # The generic stub ignores end_utc. Mirror the pinned provider's bounded response.
        fetch = self.provider.get_historical

        def bounded_history(symbol, **kwargs):
            from dataclasses import replace
            result = fetch(symbol, **kwargs)
            return replace(result, df=result.df.loc[:kwargs["end_utc"]])

        with patch.object(self.provider, "get_historical", side_effect=bounded_history):
            recovered = asyncio.run(strategy.reconcile({**config, "end_date": self.frame.index[404].isoformat()}, state, self.cache))
        self.assertEqual(len(recovered["bars"]), 405)
        self.assertEqual([a["id"] for a in recovered["corporate_actions"]], ["cash-before"])


if __name__ == "__main__":
    unittest.main()
