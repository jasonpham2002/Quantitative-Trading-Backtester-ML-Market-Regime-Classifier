"""Regressions for sealed Test boundaries, current-bar inference, sweep axes, manifest versions & persistence."""
from __future__ import annotations

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
import test_phase4_close_schema_inference as close_schema_mod
from test_intraday_and_calendar import _MultiIntervalFakeResolver, _build_bars_for_spec
from history import PersistenceInvariantError, RunHistoryStore
from jobs import BacktestJobManager
from preprocessing_pipeline import FEATURE_SCHEMA_VERSION, Pipeline
from tv_provider import TradingViewProvider
import engine
import sweep
import tv_cache
import walk_forward


def _write_raw_manifest(cache: tv_cache.MarketDataCache, body: dict) -> str:
    mid = tv_cache._sha256_json(body)
    cache.input_manifests_dir.mkdir(parents=True, exist_ok=True)
    fp = cache.input_manifests_dir / f"{mid}.json"
    fp.write_text(json.dumps({"input_manifest_id": mid, "body": body}, sort_keys=True), encoding="utf-8")
    return mid


class TestPhase4SealedInferenceAxesPersistence(unittest.TestCase):
    def setUp(self) -> None:
        self.h = prior.TestDurableReplayDiagnostics()

    def _make_cache_pair(self, root: Path, mutate_fn):
        df, funds, cal = prior.prior.TestAstraPhase4().inputs()
        mutated = mutate_fn(df.copy())
        c_clean = prior.prior.support.make_stub_cache(
            root / "clean", {"NASDAQ:AAPL": df}, calendar_df=cal, fundamentals={"NASDAQ:AAPL": funds}
        )
        c_mut = prior.prior.support.make_stub_cache(
            root / "mut", {"NASDAQ:AAPL": mutated}, calendar_df=cal, fundamentals={"NASDAQ:AAPL": funds}
        )
        return df, funds, cal, c_clean, c_mut

    def test_sealed_test_missingness_does_not_change_training_sweep_or_wfa(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            df, funds, cal, _, _ = self._make_cache_pair(root, lambda x: x)
            base_bt_cfg = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "PureMLStrategy",
                "adjustment": "splits",
                "params": {"feature_set": "extended", "model_type": "logistic_regression", "n_epochs": 20},
            }
            p_ref = Pipeline(df.copy(), ticker="NASDAQ:AAPL", feature_set="extended")
            p_ref.clean_and_prepare()
            p_ref.train_test_split_scale(0.80)
            first_test_ts = p_ref.test_df.index[0]
            later_test_ts = df.index[df.index.strftime("%Y-%m-%d") == "2021-05-26"][0]

            for label, target_ts in (("later_test_bar", later_test_ts), ("first_test_bar", first_test_ts)):
                with self.subTest(case=label):
                    def _drop_vol(frame: pd.DataFrame, ts=target_ts) -> pd.DataFrame:
                        frame.loc[ts, "Volume"] = np.nan
                        return frame

                    sub = root / label
                    _, _, _, c_clean, c_mut = self._make_cache_pair(sub, _drop_vol)

                    # 1. Direct Pipeline splits (bar_native and trading_day_scaled)
                    for mode in ("bar_native", "trading_day_scaled"):
                        kwargs = dict(
                            ticker="NASDAQ:AAPL",
                            feature_set="full_quant",
                            lookback_mode=mode,
                            calendar_id="XNYS",
                            calendar_df=cal,
                            fundamental_series=funds,
                            split_adjusted_close=df["Close"],
                            trading_currency="USD",
                            statement_currency="USD",
                        )
                        pa = Pipeline(df.copy(), **kwargs)
                        pa.clean_and_prepare()
                        pb = Pipeline(_drop_vol(df.copy()), **kwargs)
                        pb.clean_and_prepare()

                        Xa2, _, ya2, _ = pa.train_test_split_scale(0.80)
                        Xb2, _, yb2, _ = pb.train_test_split_scale(0.80)
                        np.testing.assert_array_equal(Xa2, Xb2)
                        np.testing.assert_array_equal(ya2, yb2)
                        np.testing.assert_array_equal(pa.mean_, pb.mean_)
                        np.testing.assert_array_equal(pa.std_, pb.std_)
                        self.assertEqual(pa.fitted_transform_state["macro_scale_state"], pb.fitted_transform_state["macro_scale_state"])
                        self.assertEqual(pa.fitted_transform_state["fund_transform_state"], pb.fitted_transform_state["fund_transform_state"])
                        self.assertEqual(pa.split_diagnostics["test_start_ts"], pb.split_diagnostics["test_start_ts"])

                        Xa3, Xva3, _, ya3, yva3, _ = pa.train_val_test_split_scale(0.65, 0.15)
                        Xb3, Xvb3, _, yb3, yvb3, _ = pb.train_val_test_split_scale(0.65, 0.15)
                        np.testing.assert_array_equal(Xa3, Xb3)
                        np.testing.assert_array_equal(Xva3, Xvb3)
                        np.testing.assert_array_equal(ya3, yb3)
                        np.testing.assert_array_equal(yva3, yvb3)

                        Xa4, Xva4, Xtu4, _, ya4, yva4, ytu4, _ = pa.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
                        Xb4, Xvb4, Xtu_b4, _, yb4, yvb4, ytu_b4, _ = pb.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
                        np.testing.assert_array_equal(Xa4, Xb4)
                        np.testing.assert_array_equal(Xva4, Xvb4)
                        np.testing.assert_array_equal(Xtu4, Xtu_b4)
                        np.testing.assert_array_equal(ya4, yb4)
                        np.testing.assert_array_equal(yva4, yvb4)
                        np.testing.assert_array_equal(ytu4, ytu_b4)

                        fa = pa.generate_walk_forward_splits(n_folds=3, mode="expanding", min_train_ratio=0.50, val_ratio=0.0)
                        fb = pb.generate_walk_forward_splits(n_folds=3, mode="expanding", min_train_ratio=0.50, val_ratio=0.0)
                        self.assertEqual(len(fa), len(fb))
                        for fold_a, fold_b in zip(fa, fb):
                            if fold_a["test_df"].index[0] <= target_ts:
                                np.testing.assert_array_equal(fold_a["X_train"], fold_b["X_train"])
                                np.testing.assert_array_equal(fold_a["y_train"], fold_b["y_train"])
                                np.testing.assert_array_equal(fold_a["transform_state"]["mean_"], fold_b["transform_state"]["mean_"])
                                np.testing.assert_array_equal(fold_a["transform_state"]["std_"], fold_b["transform_state"]["std_"])

                    # 2. run_backtest
                    ra = engine.run_backtest(base_bt_cfg, cache=c_clean)
                    rb = engine.run_backtest(base_bt_cfg, cache=c_mut)
                    self.assertEqual(ra.ml_diagnostics["split"]["train_days"], rb.ml_diagnostics["split"]["train_days"])
                    self.assertEqual(ra.ml_diagnostics["split"]["train_end"], rb.ml_diagnostics["split"]["train_end"])
                    self.assertEqual(ra.ml_diagnostics["feature_weights"], rb.ml_diagnostics["feature_weights"])
                    self.assertEqual(
                        ra.metadata["data_provenance"]["fitted_transforms_summary"],
                        rb.metadata["data_provenance"]["fitted_transforms_summary"],
                    )

                    # 3. run_parameter_sweep (val_tune keeps Test sealed)
                    sw_cfg = {**base_bt_cfg, **self.h.axes, "sweep_eval_split": "val_tune"}
                    sa = sweep.run_parameter_sweep(sw_cfg, cache=c_clean)
                    sb = sweep.run_parameter_sweep(sw_cfg, cache=c_mut)
                    self.assertTrue(sa["metadata"]["test_partition_sealed"])
                    self.assertTrue(sb["metadata"]["test_partition_sealed"])
                    self.assertEqual(sa["metadata"]["purge_summary"]["train_rows"], sb["metadata"]["purge_summary"]["train_rows"])
                    self.assertEqual(sa["metadata"]["purge_summary"]["tune_rows"], sb["metadata"]["purge_summary"]["tune_rows"])
                    self.assertEqual(sa["cells"], sb["cells"])
                    self.assertEqual(sa["top_combos"], sb["top_combos"])
                    self.assertEqual(
                        sa["metadata"]["data_provenance"]["fitted_transforms_summary"],
                        sb["metadata"]["data_provenance"]["fitted_transforms_summary"],
                    )

                    # 4. run_walk_forward_analysis (3 folds; assert every fold whose OOS starts <= target_ts)
                    wfa_cfg = {**base_bt_cfg, "n_folds": 3, "train_ratio": 0.50}
                    wa = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c_clean)
                    wb = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c_mut)
                    for fa_row, fb_row, fb_state_a, fb_state_b in zip(
                        wa["folds"],
                        wb["folds"],
                        wa["metadata"]["data_provenance"]["fitted_transforms_summary"]["folds"],
                        wb["metadata"]["data_provenance"]["fitted_transforms_summary"]["folds"],
                    ):
                        if pd.Timestamp(fa_row["oos_start"], tz="UTC") <= target_ts:
                            self.assertEqual(fa_row["is_bars"], fb_row["is_bars"])
                            self.assertEqual(fa_row["is_end"], fb_row["is_end"])
                            self.assertEqual(fa_row["is_return"], fb_row["is_return"])
                            self.assertEqual(fa_row["is_sharpe"], fb_row["is_sharpe"])
                            self.assertEqual(fb_state_a, fb_state_b)

    def test_current_bar_inference_rejects_missing_tail_and_allows_older_gap(self) -> None:
        df, funds, cal = prior.prior.TestAstraPhase4().inputs()
        final_ts = df.index[-1]
        for fs in ("basic", "extended", "macro", "full_quant"):
            pipe = Pipeline(
                df.copy(),
                ticker="NASDAQ:AAPL",
                feature_set=fs,
                calendar_df=cal,
                fundamental_series=funds,
                split_adjusted_close=df["Close"],
                trading_currency="USD",
                statement_currency="USD",
            )
            pipe.clean_and_prepare()
            pipe.train_test_split_scale(0.80)
            state = pipe.fitted_transform_state

            # Complete tail positive control
            _, inf_ok, info_ok = pipe.prepare_inference_features(fitted_state=state, df_override=df.copy())
            self.assertEqual(inf_ok.index[-1], final_ts)
            self.assertFalse(info_ok["tail_dropped"])

            # Missing Volume 30 bars before final bar -> current bar IS valid (outside 20-bar window)
            older_gap = df.copy()
            older_gap.iloc[-31, older_gap.columns.get_loc("Volume")] = np.nan
            _, inf_old, info_old = pipe.prepare_inference_features(fitted_state=state, df_override=older_gap)
            self.assertEqual(inf_old.index[-1], final_ts)
            self.assertFalse(info_old["tail_dropped"])

            # Missing Volume at lag 0 (final bar) and lag 19
            for lag in (0, 19):
                bad = df.copy()
                bad.iloc[-1 - lag, bad.columns.get_loc("Volume")] = np.nan
                with self.subTest(feature_set=fs, col="Volume", lag=lag):
                    if fs == "basic":
                        _, inf_b, info_b = pipe.prepare_inference_features(fitted_state=state, df_override=bad)
                        self.assertEqual(inf_b.index[-1], final_ts)
                        self.assertFalse(info_b["tail_dropped"])
                    else:
                        with self.assertRaisesRegex(ValueError, "Current-bar inference unavailable"):
                            pipe.prepare_inference_features(fitted_state=state, df_override=bad)

            # Missing final-bar Close -> rejected across ALL 4 tiers
            bad_close = df.copy()
            bad_close.iloc[-1, bad_close.columns.get_loc("Close")] = np.nan
            with self.subTest(feature_set=fs, col="Close", lag=0):
                with self.assertRaisesRegex(ValueError, "Current-bar inference unavailable"):
                    pipe.prepare_inference_features(fitted_state=state, df_override=bad_close)

    def test_sweep_axes_reject_unsupported_parameters_before_fitting(self) -> None:
        from fastapi.testclient import TestClient
        from app import create_app

        invalid_cases = [
            ("PureMLStrategy", {}, "prediction_horizon_bars", "exit_threshold"),
            ("PureMLStrategy", {}, "target_horizon", "exit_threshold"),
            ("PureMLStrategy", {}, "train_ratio", "exit_threshold"),
            ("PureMLStrategy", {}, "short_window", "exit_threshold"),
            ("MLHybridStrategy", {"base_strategy": "MACrossover"}, "prediction_horizon_bars", "smooth_window"),
            ("MLHybridStrategy", {"base_strategy": "RSIMeanReversion"}, "short_window", "smooth_window"),
        ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(history_store=store, cache=c)
            with TestClient(create_app(db_path=root / "api.db", cache=c)) as client:
                with patch.object(sweep, "_fit_regime_model_split") as fit_mock, patch.object(
                    sweep, "load_dataset_with_provenance"
                ) as load_mock:
                    for strat, extra_p, x_name, y_name in invalid_cases:
                        cfg = {
                            "dataset_id": "NASDAQ:AAPL",
                            "strategy": strat,
                            "adjustment": "splits",
                            "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10, **extra_p},
                            "x_axis": {"name": x_name, "type": "number", "min": 0.2, "max": 0.5, "steps": 2},
                            "y_axis": {"name": y_name, "type": "number", "min": 0.1, "max": 0.4, "steps": 2},
                        }
                        with self.subTest(strategy=strat, x=x_name):
                            with self.assertRaisesRegex(ValueError, "Unsupported sweep axis"):
                                sweep.run_parameter_sweep(cfg, cache=c)
                            with self.assertRaisesRegex(ValueError, "Unsupported sweep axis"):
                                jm.submit(cfg, kind="sweep")
                            resp = client.post("/api/sweeps", json=cfg)
                            self.assertEqual(resp.status_code, 422, resp.text)
                    fit_mock.assert_not_called()
                    load_mock.assert_not_called()
                self.assertEqual(client.get("/api/jobs").json()["jobs"], [])
            jm.shutdown(wait=True)
            store.close()

            # Positive controls across all 4 strategies + RSI hybrid base
            valid_cases = [
                ("PureMLStrategy", {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                 {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.55, "steps": 2},
                 {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
                ("MLHybridStrategy", {"base_strategy": "MACrossover", "model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                 {"name": "threshold", "type": "number", "min": 0.2, "max": 0.4, "steps": 2},
                 {"name": "short_window", "type": "integer", "min": 5, "max": 10, "steps": 2}),
                ("MLHybridStrategy", {"base_strategy": "RSIMeanReversion", "model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                 {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                 {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2}),
                ("MACrossover", {},
                 {"name": "short_window", "type": "integer", "min": 5, "max": 10, "steps": 2},
                 {"name": "long_window", "type": "integer", "min": 20, "max": 30, "steps": 2}),
                ("RSIMeanReversion", {},
                 {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                 {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2}),
            ]
            for strat, prm, x_ax, y_ax in valid_cases:
                with self.subTest(valid_strategy=strat, base=prm.get("base_strategy")):
                    res = sweep.run_parameter_sweep(
                        {"dataset_id": "NASDAQ:AAPL", "strategy": strat, "adjustment": "splits", "params": prm, "x_axis": x_ax, "y_axis": y_ax},
                        cache=c,
                    )
                    self.assertGreater(res["metadata"]["valid_cells"], 0)

    def test_persistence_rejects_contradictory_split_cv_wfa_execution_and_adjustment_configs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                bt_res = engine.run_backtest(self.h.cfg, cache=c).to_dict()
                def _reject(kind: str, cfg: dict, result: dict, mode: str) -> None:
                    before_db = tuple(store._conn.iterdump())
                    before_files = self.h.payloads(root / "cache")
                    with self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad", cfg, result, cache=c)
                        else:
                            store.upsert_job(
                                job_id="bad", kind=kind, label="bad", status="completed",
                                created_at=1, config=cfg, result=result, cache=c,
                            )
                    self.assertEqual(before_db, tuple(store._conn.iterdump()))
                    self.assertEqual(before_files, self.h.payloads(root / "cache"))

                bad_bt_cfgs = [
                    {**self.h.cfg, "params": {**self.h.cfg["params"], "train_ratio": 0.6}},
                    {**self.h.cfg, "params": {**self.h.cfg["params"], "enable_cv": True}},
                    {**self.h.cfg, "execution_mode": "next_bar_open"},
                    {**self.h.cfg, "starting_capital": 50_000.0},
                ]
                for idx, bad_cfg in enumerate(bad_bt_cfgs):
                    for mode in ("history", "job"):
                        with self.subTest(kind="backtest", idx=idx, mode=mode):
                            _reject("backtest", bad_cfg, bt_res, mode)

                # Positive control for backtest
                store.save_run("ok_bt", self.h.cfg, bt_res, cache=c)
                store.upsert_job(job_id="ok_bt", kind="backtest", label="ok", status="completed", created_at=1, config=self.h.cfg, result=bt_res, cache=c)

                # CV setting mismatches
                cv_cfg = {**self.h.cfg, "params": {**self.h.cfg["params"], "enable_cv": True, "cv_mode": "expanding", "cv_folds": 3, "cv_purge_gap": 5}}
                cv_res = engine.run_backtest(cv_cfg, cache=c).to_dict()
                for override in ({"cv_folds": 4}, {"cv_mode": "rolling"}, {"cv_purge_gap": 10}, {"enable_cv": False}):
                    bad_cv = {**cv_cfg, "params": {**cv_cfg["params"], **override}}
                    for mode in ("history", "job"):
                        with self.subTest(kind="cv", override=override, mode=mode):
                            _reject("backtest", bad_cv, cv_res, mode)
                store.save_run("ok_cv", cv_cfg, cv_res, cache=c)

                # WFA mismatches
                wfa_cfg = {**self.h.cfg, "mode": "rolling", "n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "optimize_metric": "sharpe_ratio"}
                wfa_res = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)
                for override in (
                    {"mode": "expanding"},
                    {"n_folds": 4},
                    {"train_ratio": 0.7},
                    {"purge_gap": 10},
                    {"optimize_metric": "total_return"},
                    {"execution_mode": "next_bar_open"},
                ):
                    with self.subTest(kind="wfa", override=override):
                        _reject("wfa", {**wfa_cfg, **override}, wfa_res, "job")
                store.upsert_job(job_id="ok_wfa", kind="wfa", label="ok", status="completed", created_at=2, config=wfa_cfg, result=wfa_res, cache=c)

                # Crypto requested adjustment contradictions
                symbol = "COINBASE:BTCUSD"
                bars = _build_bars_for_spec("CRYPTO_24_7", "1D", "2018-01-02", "2021-07-29")
                bars.index = bars.index.as_unit("ns")
                _, _, cal = prior.prior.TestAstraPhase4().inputs()
                crypto_cache = prior.prior.support.make_stub_cache(root / "crypto_cache", {symbol: bars}, calendar_df=cal)
                crypto_cache.provider.resolver = _MultiIntervalFakeResolver()
                crypto_cache.provider._resolve_effective_adjustment = TradingViewProvider._resolve_effective_adjustment.__get__(crypto_cache.provider)
                for adj in ("dividends", "none"):
                    other = "none" if adj == "dividends" else "dividends"
                    c_cfg = {**self.h.cfg, "dataset_id": symbol, "adjustment": adj}
                    c_res = engine.run_backtest(c_cfg, cache=crypto_cache).to_dict()
                    for mode in ("history", "job"):
                        before_db = tuple(store._conn.iterdump())
                        with self.subTest(crypto_adj=adj, wrong=other, mode=mode), self.assertRaises(PersistenceInvariantError):
                            if mode == "history":
                                store.save_run("bad_c", {**c_cfg, "adjustment": other}, c_res, cache=crypto_cache)
                            else:
                                store.upsert_job(job_id="bad_c", kind="backtest", label="bad", status="completed", created_at=3, config={**c_cfg, "adjustment": other}, result=c_res, cache=crypto_cache)
                        self.assertEqual(before_db, tuple(store._conn.iterdump()))
                    store.save_run(f"ok_c_{adj}", c_cfg, c_res, cache=crypto_cache)
                    if adj == "none":
                        store.save_run("ok_c_unadj_alias", {**c_cfg, "adjustment": "unadjusted"}, c_res, cache=crypto_cache)
            finally:
                store.close()

    def test_unsupported_manifest_schema_and_feature_schema_versions_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                base = engine.run_backtest(self.h.cfg, cache=c).to_dict()
                orig_mid = base["metadata"]["data_provenance"]["input_manifest_id"]
                orig_body = c.read_input_manifest(orig_mid)
                self.assertEqual(orig_body["schema_version"], "input_manifest_v1")
                self.assertEqual(orig_body["feature_schema_version"], FEATURE_SCHEMA_VERSION)

                for field in ("schema_version", "feature_schema_version"):
                    bad_body = copy.deepcopy(orig_body)
                    bad_body[field] = "future_v99"
                    with self.subTest(field=field):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.write_input_manifest(bad_body)

                        bad_mid = _write_raw_manifest(c, bad_body)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        for run, mode_cfg in self.h.modes():
                            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                                run({**mode_cfg, "input_manifest_id": bad_mid}, cache=c)

                        tampered = copy.deepcopy(base)
                        tampered["metadata"]["data_provenance"]["input_manifest_id"] = bad_mid
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run("bad_schema", self.h.cfg, tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id="bad_schema", kind="backtest", label="bad", status="completed", created_at=1, config=self.h.cfg, result=tampered, cache=c)

                # Positive control
                self.assertEqual(c.read_input_manifest(orig_mid)["feature_schema_version"], FEATURE_SCHEMA_VERSION)
                store.save_run("ok_schema", self.h.cfg, base, cache=c)
                self.assertIsNotNone(store.get_run("ok_schema"))
            finally:
                store.close()

    def test_hourly_scaled_cv_persistence_and_requested_purge_validation(self) -> None:
        bars = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
        cal = prior.prior.support._make_calendar_df("2022-01-03", 24)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = prior.prior.support.make_stub_cache(root / "cache", {"NASDAQ:AAPL": bars}, calendar_df=cal)
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(max_workers=1, history_store=store, cache=c)
            try:
                for mode in ("bar_native", "trading_day_scaled", "calendar_time_scaled"):
                    cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "interval": "1h",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "params": {
                            "feature_set": "basic",
                            "model_type": "logistic_regression",
                            "n_epochs": 5,
                            "enable_cv": True,
                            "cv_folds": 3,
                            "cv_purge_gap": 5,
                            "prediction_horizon_bars": 5,
                            "lookback_mode": mode,
                        },
                    }
                    with self.subTest(lookback_mode=mode):
                        res = engine.run_backtest(cfg, cache=c).to_dict()
                        self.assertEqual(res["metadata"]["params"]["cv_requested_purge_gap"], 5)
                        self.assertEqual(res["ml_diagnostics"]["cross_validation"]["requested_purge_gap"], 5)
                        realized = res["metadata"]["params"]["cv_purge_gap"]
                        self.assertGreaterEqual(realized, 5)
                        if mode != "bar_native":
                            self.assertGreater(realized, 5)

                        store.save_run(f"ok_{mode}", cfg, res, cache=c)
                        store.upsert_job(
                            job_id=f"ok_job_{mode}", kind="backtest", label=mode, status="completed",
                            created_at=1, config=cfg, result=res, cache=c,
                        )
                        jid = jm.submit({**cfg, "save_to_history": True}, kind="backtest")
                        # Wait cleanly on worker pool completion
                        for _ in range(200):
                            rec = store.get_job_record(jid)
                            if rec and rec["status"] in {"completed", "failed", "cancelled"}:
                                break
                            import time
                            time.sleep(0.02)
                        self.assertEqual(store.get_job_record(jid)["status"], "completed", store.get_job_record(jid).get("error"))

                        bad_cfg = copy.deepcopy(cfg)
                        bad_cfg["params"]["cv_purge_gap"] = 10
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_cfg_{mode}", bad_cfg, res, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(
                                job_id=f"bad_cfg_job_{mode}", kind="backtest", label=mode, status="completed",
                                created_at=2, config=bad_cfg, result=res, cache=c,
                            )

                        tampered = copy.deepcopy(res)
                        tampered["metadata"]["params"]["cv_purge_gap"] = 3
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_realized_{mode}", cfg, tampered, cache=c)
            finally:
                jm.shutdown(wait=True)
                store.close()

    def test_persistence_rejects_omitted_default_and_hyperparam_mismatches_and_normalizes_xgb_sweep(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                def _assert_rejected(kind: str, cfg: dict, result: dict, mode: str) -> None:
                    before_db = tuple(store._conn.iterdump())
                    with self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad", cfg, result, cache=c)
                        else:
                            store.upsert_job(
                                job_id="bad", kind=kind, label="bad", status="completed",
                                created_at=1, config=cfg, result=result, cache=c,
                            )
                    self.assertEqual(before_db, tuple(store._conn.iterdump()))

                # Backtest ML hyperparams
                bt_cfg = copy.deepcopy(self.h.cfg)
                bt_res = engine.run_backtest(bt_cfg, cache=c).to_dict()
                for override in ({"n_epochs": 150}, {"learning_rate": 0.01}):
                    bad = {**bt_cfg, "params": {**bt_cfg["params"], **override}}
                    for mode in ("history", "job"):
                        with self.subTest(kind="bt_ml", override=override, mode=mode):
                            _assert_rejected("backtest", bad, bt_res, mode)

                # Backtest MLHybridStrategy technical base param
                hyb_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "MLHybridStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 10, "base_strategy": "MACrossover", "short_window": 10, "long_window": 30},
                }
                hyb_res = engine.run_backtest(hyb_cfg, cache=c).to_dict()
                _assert_rejected("backtest", {**hyb_cfg, "params": {**hyb_cfg["params"], "short_window": 15}}, hyb_res, "history")
                store.save_run("ok_hyb", hyb_cfg, hyb_res, cache=c)

                # Backtest technical params (explicit {} rejected, omitted "params" preserved)
                ma_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 10, "long_window": 30}}
                ma_res = engine.run_backtest(ma_cfg, cache=c).to_dict()
                _assert_rejected("backtest", {**ma_cfg, "params": {"short_window": 12, "long_window": 30}}, ma_res, "history")
                _assert_rejected("backtest", {**ma_cfg, "params": {}}, ma_res, "history")
                store.save_run("ok_ma_omitted_params", {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits"}, ma_res, cache=c)

                # Sweep test-split defaults & partial axis omission
                sw_cfg = {**self.h.cfg, **self.h.axes, "sweep_eval_split": "test"}
                sw_res = sweep.run_parameter_sweep(sw_cfg, cache=c)
                bad_sw_cfgs = [
                    {**sw_cfg, "starting_capital": 50_000.0},
                    {**sw_cfg, "commission_pct": 0.25},
                    {**sw_cfg, "params": {**sw_cfg["params"], "model_type": "xgboost"}},
                    {**sw_cfg, "params": {**sw_cfg["params"], "train_ratio": 0.60}},
                    {**sw_cfg, "params": {**sw_cfg["params"], "smooth_window": 9}},
                    {k: v for k, v in sw_cfg.items() if k != "y_axis"},
                ]
                for idx, bad_sw in enumerate(bad_sw_cfgs):
                    with self.subTest(kind="sweep_bad", idx=idx):
                        _assert_rejected("sweep", bad_sw, sw_res, "job")
                store.upsert_job(job_id="ok_sw", kind="sweep", label="ok", status="completed", created_at=2, config=sw_cfg, result=sw_res, cache=c)

                # XGBoost test sweep normalizing train_ratio=0.80, val_ratio=0.15 -> 0.65
                xgb_sw_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "sweep_eval_split": "test",
                    "params": {
                        "feature_set": "basic",
                        "model_type": "xgboost",
                        "tree_n_estimators": 10,
                        "train_ratio": 0.80,
                        "val_ratio": 0.15,
                    },
                    **self.h.axes,
                }
                xgb_sw_res = sweep.run_parameter_sweep(xgb_sw_cfg, cache=c)
                self.assertAlmostEqual(xgb_sw_res["metadata"]["base_params"]["train_ratio"], 0.65)
                store.upsert_job(job_id="ok_xgb_norm", kind="sweep", label="xgb_norm", status="completed", created_at=3, config=xgb_sw_cfg, result=xgb_sw_res, cache=c)

                # WFA ML defaults
                wfa_cfg = {**self.h.cfg, "n_folds": 3, "train_ratio": 0.5}
                wfa_res = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)
                for override in (
                    {"model_type": "xgboost"},
                    {"enable_hpo": True, "model_type": "xgboost"},
                    {"smooth_window": 9},
                    {"entry_threshold": 0.65},
                ):
                    with self.subTest(kind="wfa_bad", override=override):
                        _assert_rejected("wfa", {**wfa_cfg, "params": {**wfa_cfg["params"], **override}}, wfa_res, "job")
                store.upsert_job(job_id="ok_wfa", kind="wfa", label="ok", status="completed", created_at=4, config=wfa_cfg, result=wfa_res, cache=c)
            finally:
                store.close()

    def test_non_manifest_basic_extended_reject_unsupported_versions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                for fs in ("basic", "extended"):
                    cfg = {**self.h.cfg, "params": {**self.h.cfg["params"], "feature_set": fs}}
                    res = engine.run_backtest(cfg, cache=c).to_dict()
                    self.assertIsNone(res["metadata"]["data_provenance"].get("input_manifest_id"))
                    for field in ("feature_schema_version", "transform_version"):
                        for loc in ("provenance", "provenance_empty_summary", "ml_diagnostics", "fitted_summary"):
                            tampered = copy.deepcopy(res)
                            if loc == "provenance":
                                tampered["metadata"]["data_provenance"][field] = "future_v99"
                            elif loc == "provenance_empty_summary":
                                tampered["metadata"]["data_provenance"][field] = "future_v99"
                                tampered["metadata"]["data_provenance"]["fitted_transforms_summary"] = {}
                            elif loc == "ml_diagnostics":
                                tampered["ml_diagnostics"][field] = "future_v99"
                            else:
                                tampered["metadata"]["data_provenance"]["fitted_transforms_summary"][field] = "future_v99"
                            for mode in ("history", "job"):
                                before_db = tuple(store._conn.iterdump())
                                with self.subTest(fs=fs, field=field, loc=loc, mode=mode), self.assertRaises(PersistenceInvariantError):
                                    if mode == "history":
                                        store.save_run("bad_ver", cfg, tampered, cache=c)
                                    else:
                                        store.upsert_job(
                                            job_id="bad_ver", kind="backtest", label="bad", status="completed",
                                            created_at=1, config=cfg, result=tampered, cache=c,
                                        )
                                self.assertEqual(before_db, tuple(store._conn.iterdump()))
                    store.save_run(f"ok_{fs}", cfg, res, cache=c)
                    store.upsert_job(job_id=f"ok_job_{fs}", kind="backtest", label=fs, status="completed", created_at=2, config=cfg, result=res, cache=c)
            finally:
                store.close()

    def test_sweep_axes_reject_invalid_types_and_fractional_integer_bounds(self) -> None:
        from fastapi.testclient import TestClient
        from app import create_app
        from schemas import ParameterSweepRequest

        invalid_axes = [
            ("PureMLStrategy", {},
             {"name": "smooth_window", "type": "number", "min": 1.1, "max": 1.9, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "smooth_window", "type": "integer", "min": 1.1, "max": 1.9, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "smooth_window", "type": "number", "min": 1, "max": 3, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("MLHybridStrategy", {"base_strategy": "MACrossover"},
             {"name": "short_window", "type": "number", "min": 5, "max": 10, "steps": 2},
             {"name": "long_window", "type": "integer", "min": 20, "max": 30, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "entry_threshold", "type": "integer", "min": 0, "max": 1, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "entry_threshold", "type": "number", "min": 0.45001, "max": 0.45002, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
        ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(history_store=store, cache=c)
            with TestClient(create_app(db_path=root / "api.db", cache=c)) as client:
                with patch.object(sweep, "_fit_regime_model_split") as fit_mock, patch.object(
                    sweep, "load_dataset_with_provenance"
                ) as load_mock:
                    for strat, extra_p, x_ax, y_ax in invalid_axes:
                        cfg = {
                            "dataset_id": "NASDAQ:AAPL",
                            "strategy": strat,
                            "adjustment": "splits",
                            "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10, **extra_p},
                            "x_axis": x_ax,
                            "y_axis": y_ax,
                        }
                        with self.subTest(strategy=strat, x=x_ax):
                            with self.assertRaises(ValueError):
                                sweep.run_parameter_sweep(cfg, cache=c)
                            with self.assertRaises(ValueError):
                                jm.submit(cfg, kind="sweep")
                            resp = client.post("/api/sweeps", json=cfg)
                            self.assertEqual(resp.status_code, 422, resp.text)
                    fit_mock.assert_not_called()
                    load_mock.assert_not_called()
                self.assertEqual(client.get("/api/jobs").json()["jobs"], [])
            jm.shutdown(wait=True)
            store.close()

            # Omitted type resolution & round-trip + float oversold/overbought positive control
            omitted = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "PureMLStrategy",
                "adjustment": "splits",
                "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                "x_axis": {"name": "entry_threshold", "min": 0.45, "max": 0.55, "steps": 2},
                "y_axis": {"name": "smooth_window", "min": 1, "max": 3, "steps": 2},
            }
            dumped = ParameterSweepRequest.model_validate(omitted).model_dump()
            self.assertEqual(dumped["x_axis"]["type"], "number")
            self.assertEqual(dumped["y_axis"]["type"], "integer")
            self.assertEqual(ParameterSweepRequest.model_validate(dumped).model_dump(), dumped)
            res_om = sweep.run_parameter_sweep(omitted, cache=c)
            self.assertEqual(res_om["x_axis"]["values"], [0.45, 0.55])
            self.assertEqual(res_om["y_axis"]["values"], [1, 3])

            rsi_float = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "RSIMeanReversion",
                "adjustment": "splits",
                "x_axis": {"name": "oversold", "type": "number", "min": 20.5, "max": 30.5, "steps": 2},
                "y_axis": {"name": "overbought", "type": "number", "min": 65.5, "max": 75.5, "steps": 2},
            }
            res_rsi = sweep.run_parameter_sweep(rsi_float, cache=c)
            self.assertEqual(res_rsi["x_axis"]["values"], [20.5, 30.5])
            self.assertGreater(res_rsi["metadata"]["valid_cells"], 0)


if __name__ == "__main__":
    unittest.main()
