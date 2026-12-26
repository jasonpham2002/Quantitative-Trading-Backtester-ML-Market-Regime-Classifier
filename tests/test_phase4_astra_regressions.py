"""Deterministic regressions for Astra's six Phase 4 blockers; synthetic inputs only."""
from __future__ import annotations
import copy
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import numpy as np
import pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_ml_leakage_and_quant_features as support
from preprocessing_pipeline import Pipeline
import engine
import sweep
import walk_forward
import tv_cache
from market_calendar import get_market_calendar


class EmptyReferences:
    def get_referenced_snapshot_shas(self, kind):
        return set()


class TestAstraPhase4(unittest.TestCase):
    def inputs(self, *, start="2018-01-02", fund_start="2017-03-31", quarters=14):
        df = support.to_session_frame(support._make_daily_ohlcv(900, seed=83), start=start)
        funds = support._make_equity_fundamentals(fund_start, quarters)
        for frame in funds.values():
            frame.attrs["statement_currency"] = "USD"  # Verified synthetic reporting metadata.
        cal = support._make_calendar_df(start, 65)
        return df, funds, cal

    def pipeline(self, df, funds, cal, currency="USD", **kwargs):
        p = Pipeline(df, ticker="NASDAQ:AAPL", feature_set="full_quant", asset_class="stock",
                     trading_currency="USD", statement_currency=currency, fundamental_series=funds,
                     split_adjusted_close=df.Close, calendar_df=cal, **kwargs)
        p.clean_and_prepare()
        return p

    def dense_future(self, funds, start, end):
        mutated = copy.deepcopy(funds)
        dates = pd.date_range(pd.Timestamp(start), periods=25, freq="D")
        self.assertLessEqual(dates[-1], pd.Timestamp(end))
        rows = pd.concat([funds["total_revenue"].iloc[:1]] * len(dates), ignore_index=True)
        rows["point_ts_utc"] = dates
        rows["timestamp"] = dates.as_unit("ns").asi8 // 10**9
        rows["value"] = 230.0
        mutated["total_revenue"] = pd.concat([funds["total_revenue"], rows], ignore_index=True)
        mutated["total_revenue"].attrs["statement_currency"] = "USD"
        self.assertEqual(len(mutated["total_revenue"]), len(funds["total_revenue"]) + 25)
        return mutated

    def capture_fits(self, action):
        captured = []
        models = []
        from LogisticRegression import LogisticRegression
        model_fit = LogisticRegression.fit
        def capture_model(obj, X, y, *args, **kwargs):
            result = model_fit(obj, X, y, *args, **kwargs)
            models.append({"X": X.copy(), "y": y.copy(), "weights": obj.w.copy()})
            return result
        fit = Pipeline._fit_transform_state
        def capture(obj, frame, positions, **kwargs):
            state = fit(obj, frame, positions, **kwargs)
            X, _ = obj._apply_transform_state(frame, positions, state, **kwargs)
            captured.append({"state": engine._sanitize_value(state), "X": X.copy(),
                             "y": frame.iloc[list(positions)].target.to_numpy(copy=True),
                             "end": pd.to_datetime(frame.iloc[list(positions)].index.max(), utc=True)})
            return state
        with patch.object(Pipeline, "_fit_transform_state", capture), patch.object(LogisticRegression, "fit", capture_model):
            result = action()
        self.assertTrue(captured)
        captured[-1]["trained_models"] = models
        return result, captured

    def assert_same_fits(self, first, second):
        self.assertEqual(len(first), len(second))
        for a, b in zip(first, second):
            self.assertEqual(a["state"], b["state"])
            np.testing.assert_array_equal(a["X"], b["X"])
            np.testing.assert_array_equal(a["y"], b["y"])
            models_a, models_b = a.get("trained_models", []), b.get("trained_models", [])
            self.assertEqual(len(models_a), len(models_b))
            for m1, m2 in zip(models_a, models_b):
                for key in ("X", "y", "weights"):
                    np.testing.assert_array_equal(m1[key], m2[key])

    def test_future_timestamp_density_cannot_change_training_features_or_fitted_values(self):
        df, funds, cal = self.inputs()
        p = self.pipeline(df, funds, cal)
        initial, states = self.capture_fits(lambda: p.train_test_split_scale(0.8))
        self.assertEqual(initial[0].shape[1], 24)
        changed = self.dense_future(funds, p.test_df.index[0], df.index[-1])
        p2 = self.pipeline(df, changed, cal)
        altered, states2 = self.capture_fits(lambda: p2.train_test_split_scale(0.8))
        self.assert_same_fits(states, states2)
        np.testing.assert_array_equal(initial[0], altered[0])

    def test_wfa_and_sweep_direct_train_state_invariance_to_sealed_timestamp_density(self):
        df, funds, cal = self.inputs()
        cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy",
               "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 40}}
        axes = {"x_axis": {"name": "entry_threshold", "type": "number", "min": .45, "max": .65, "steps": 2},
                "y_axis": {"name": "exit_threshold", "type": "number", "min": .20, "max": .40, "steps": 2}}
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            def cache(name, fs):
                return support.make_stub_cache(root/name, {"NASDAQ:AAPL": df}, split_frames={"NASDAQ:AAPL": df},
                                               fundamentals={"NASDAQ:AAPL": fs}, calendar_df=cal)
            c = cache("original", funds)
            wcfg = {**cfg, "n_folds": 3, "train_ratio": .5, "purge_gap": 5}
            w, fits = self.capture_fits(lambda: walk_forward.run_walk_forward_analysis(wcfg, cache=c))
            self.assertEqual(len(fits[-1]["trained_models"]), 3)
            self.assertTrue(all(f["X"].shape[1] == 24 for f in fits))
            start = pd.Timestamp(w["folds"][-1]["oos_start"], tz="UTC")
            self.assertTrue(all(f["end"] < start for f in fits))
            fs = self.dense_future(funds, start, df.index[-1])
            _, fits2 = self.capture_fits(lambda: walk_forward.run_walk_forward_analysis(wcfg, cache=cache("w_changed", fs)))
            self.assert_same_fits(fits, fits2)
            probe = self.pipeline(df, funds, cal)
            probe.train_val_tune_test_split_scale(.55, .12, .13)
            fs = self.dense_future(funds, probe.test_df.index[0], df.index[-1])
            _, fits = self.capture_fits(lambda: sweep.run_parameter_sweep({**cfg, **axes}, cache=c))
            self.assertEqual(len(fits[-1]["trained_models"]), 1)
            _, fits2 = self.capture_fits(lambda: sweep.run_parameter_sweep({**cfg, **axes}, cache=cache("s_changed", fs)))
            self.assertEqual(fits[0]["X"].shape[1], 24)
            self.assert_same_fits(fits, fits2)

    def test_split_primary_offline_replay_preserves_all_three_modes_and_provenance(self):
        df, funds, cal = self.inputs()
        cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits",
               "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 40}}
        axes = {"x_axis": {"name": "entry_threshold", "type": "number", "min": .45, "max": .65, "steps": 2},
                "y_axis": {"name": "exit_threshold", "type": "number", "min": .20, "max": .40, "steps": 2}}
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = support.make_stub_cache(root, {"NASDAQ:AAPL": df}, fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
            original = engine.run_backtest(cfg, cache=c)
            sw = sweep.run_parameter_sweep({**cfg, **axes}, cache=c)
            wf = walk_forward.run_walk_forward_analysis({**cfg, "n_folds": 3, "train_ratio": .5}, cache=c)
            changed = df.copy(); changed[["Open", "High", "Low", "Close"]] *= 2
            new = support.make_stub_cache(root, {"NASDAQ:AAPL": changed}, fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
            new.get_ohlcv("NASDAQ:AAPL", adjustment="splits", force_refresh=True)
            off = tv_cache.MarketDataCache(cache_root=root, provider=None)
            mid = original.metadata["data_provenance"]["input_manifest_id"]
            replay = engine.run_backtest({**cfg, "input_manifest_id": mid}, cache=off)
            self.assertEqual(original.ml_diagnostics["effective_feature_set"], "full_quant")
            self.assertEqual(replay.ml_diagnostics["effective_feature_set"], "full_quant")
            self.assertEqual(original.metrics, replay.metrics)
            self.assertEqual(original.to_dict()["equity_curve"], replay.to_dict()["equity_curve"])
            for key in ("snapshot_sha256", "feature_schema_version", "split_policy"):
                self.assertEqual(original.metadata["data_provenance"][key], replay.metadata["data_provenance"][key])
            rs = sweep.run_parameter_sweep({**cfg, **axes, "input_manifest_id": sw["metadata"]["input_manifest_id"]}, cache=off)
            rw = walk_forward.run_walk_forward_analysis({**cfg, "n_folds": 3, "train_ratio": .5, "input_manifest_id": wf["metadata"]["input_manifest_id"]}, cache=off)
            self.assertEqual(sw["cells"], rs["cells"])
            self.assertEqual(wf["stitched_metrics"], rw["stitched_metrics"])
            for metadata in (original.metadata, sw["metadata"], wf["metadata"]):
                body = c.read_input_manifest(metadata["data_provenance"]["input_manifest_id"])
                self.assertIn("fitted_transforms_summary", body)
                summaries = body["fitted_transforms_summary"].get("folds", [body["fitted_transforms_summary"]])
                for state in summaries:
                    self.assertEqual(state["effective_feature_set"], "full_quant")
                    self.assertEqual(len(state["feature_names"]), len(state["mean"]))
                    self.assertTrue(state["macro_scale_state"]["per_indicator_sigma"])
                    self.assertTrue(state["fund_transform_state"]["medians"])
                    self.assertTrue(state["fundamental_eligibility"]["eligible"])

    def test_hpo_wfa_reports_the_selected_inner_schema_and_actual_fitted_summary(self):
        df, funds, cal = self.inputs(start="2020-01-02", fund_start="2020-03-31", quarters=20)
        selected = []
        fit = walk_forward._fit_predict_fold_ml
        def capture(**kwargs):
            result = fit(**kwargs)
            selected.append(result.get("inner_transform_state") or kwargs["transform_state"])
            return result
        with tempfile.TemporaryDirectory() as td:
            c = support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df}, split_frames={"NASDAQ:AAPL": df},
                                       fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
            with patch.object(walk_forward, "_fit_predict_fold_ml", capture):
                result = walk_forward.run_walk_forward_analysis({"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy",
                    "n_folds": 3, "train_ratio": .5, "params": {"model_type": "xgboost", "feature_set": "full_quant", "enable_hpo": True}}, cache=c)
            self.assertEqual(selected[0]["effective_feature_set"], "macro")
            self.assertTrue(selected[0]["feature_fallback_reason"])
            for fold, state in zip(result["folds"], selected):
                self.assertEqual(fold["effective_feature_set"], state["effective_feature_set"])
                self.assertEqual(fold["feature_fallback_reason"], state["feature_fallback_reason"])
            self.assertTrue(result["metadata"]["feature_fallback_reason"])
            body = c.read_input_manifest(result["metadata"]["input_manifest_id"])
            for saved, actual in zip(body["fitted_transforms_summary"]["folds"], selected):
                self.assertEqual(saved["effective_feature_set"], actual["effective_feature_set"])
                np.testing.assert_array_equal(saved["mean"], actual["mean_"])
                np.testing.assert_array_equal(saved["std"], actual["std_"])
                self.assertEqual(saved["macro_scale_state"], actual["macro_scale_state"])

    def test_currency_unknown_or_mismatch_falls_back_and_strict_fails(self):
        df, funds, cal = self.inputs()
        for currency, reason in [(None, "unverified"), ("EUR", "mismatch")]:
            with self.subTest(currency=currency):
                p = self.pipeline(df, funds, cal, currency)
                X, *_ = p.train_test_split_scale()
                self.assertEqual(X.shape[1], 18)
                self.assertIn(reason, p.feature_fallback_reason)
                p = self.pipeline(df, funds, cal, currency, non_equity_fallback="error")
                with self.assertRaisesRegex(ValueError, reason):
                    p.train_test_split_scale()
        for frame in funds.values():
            frame.attrs.clear()
        with tempfile.TemporaryDirectory() as td:
            c = support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df}, split_frames={"NASDAQ:AAPL": df},
                                       fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
            r = engine.run_backtest({"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy",
                "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 20}}, cache=c)
            self.assertEqual(r.ml_diagnostics["effective_feature_set"], "macro")
            self.assertIn("unverified", r.ml_diagnostics["feature_fallback_reason"])

    def test_weekly_scaled_horizons_and_lookbacks_use_actual_sessions(self):
        dates = pd.date_range("2021-01-08", "2023-01-06", freq="W-FRI", tz="UTC")
        df = support._make_daily_ohlcv(len(dates)); df.index = dates
        cal = get_market_calendar("XNYS")
        for horizon in (4, 5, 6, 7, 10):
            p = Pipeline(df, feature_set="basic", interval="1W", calendar_id="XNYS", lookback_mode="trading_day_scaled", prediction_horizon_bars=horizon)
            p.generate_features(); p.generate_target(); p.clean_and_prepare()
            ref = p.get_target_ref_ts(df.index).loc[pd.Timestamp("2022-07-01", tz="UTC")]
            self.assertGreaterEqual(cal.count_expected_sessions("2022-07-02", ref.date()), horizon)
            self.assertEqual(ref.strftime("%Y-%m-%d"), "2022-07-08" if horizon == 4 else ("2022-07-15" if horizon <= 7 else "2022-07-22"))
        p = Pipeline(df, feature_set="basic", interval="1W", calendar_id="XNYS", lookback_mode="trading_day_scaled")
        p.generate_features()
        # July 8 is only four sessions after July 1; a 5-session lag must reach June 24.
        expected = df.Close.loc["2022-07-08"] / df.Close.loc["2022-06-24"] - 1
        self.assertEqual(p.df.ret_5d.loc["2022-07-08"], expected)
        native = Pipeline(df, feature_set="basic", interval="1W", lookback_mode="bar_native")
        native.generate_features(); native.generate_target()
        np.testing.assert_array_equal(native.df.ret_5d.to_numpy(), df.Close.pct_change(5).to_numpy())

    def test_gc_auxiliary_pointer_abort_is_non_destructive_for_every_family(self):
        df, funds, cal = self.inputs()
        with tempfile.TemporaryDirectory() as td:
            c = support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df}, fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
            engine.run_backtest({"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "params": {"model_type": "logistic_regression", "feature_set": "full_quant", "n_epochs": 30}}, cache=c)
            canary = c.snapshots_dir / ("a" * 64 + ".parquet"); canary.write_bytes(b"canary")
            os.utime(canary, (0, 0))
            for directory in (c.fundamentals_meta_dir, c.calendar_meta_dir):
                pointer = next(directory.glob("*.meta.json")); original = pointer.read_bytes()
                payload = json.loads(original)
                for invalid in (b"{broken", b"{}", json.dumps({**payload, "snapshot_sha256": "bad"}).encode(), json.dumps({**payload, "previous_snapshots": ["bad"]}).encode()):
                    pointer.write_bytes(invalid)
                    before = {str(p.relative_to(c.cache_root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in c.cache_root.rglob("*") if p.is_file()}
                    outcome = c.prune_unreferenced_snapshots(ref_provider=EmptyReferences(), max_age_days=0, keep_latest_per_key=0, dry_run=False)
                    self.assertTrue(outcome["status"].startswith("aborted"), outcome)
                    after = {str(p.relative_to(c.cache_root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in c.cache_root.rglob("*") if p.is_file()}
                    self.assertEqual(before, after)
                    self.assertTrue(canary.exists())
                pointer.write_bytes(original)
            outcome = c.prune_unreferenced_snapshots(ref_provider=EmptyReferences(), max_age_days=0, keep_latest_per_key=0, dry_run=False)
            self.assertEqual(outcome["status"], "ok", outcome)
            self.assertFalse(canary.exists())
