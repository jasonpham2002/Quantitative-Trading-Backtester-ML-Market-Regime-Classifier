import atexit
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
WEB_BACKEND_DIR = REPO_ROOT / "web" / "backend"

# Isolate import-time FastAPI/SQLite DB and TV cache before importing backend modules.
_TEST_TMP_DIR = tempfile.mkdtemp(prefix="qb_v2_test_")
atexit.register(shutil.rmtree, _TEST_TMP_DIR, ignore_errors=True)
os.environ.setdefault("QUANT_RUNS_DB_PATH", str(Path(_TEST_TMP_DIR) / "runs.db"))
os.environ.setdefault("QUANT_TV_CACHE_ROOT", str(Path(_TEST_TMP_DIR) / "tv_cache"))

for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(ML_DIR), str(WEB_BACKEND_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from strategy import MACrossover
from backtester import Backtest
from preprocessing_pipeline import Pipeline
import hpo
import engine
import sweep
from history import RunHistoryStore
import app as fastapi_app_mod
from fastapi.testclient import TestClient


def _make_ohlcv(n_days: int = 260) -> pd.DataFrame:
    dates = pd.date_range("2022-01-03", periods=n_days, freq="B")
    rng = np.random.default_rng(7)
    drift = np.linspace(100.0, 145.0, n_days)
    noise = np.cumsum(rng.normal(0.0, 0.9, n_days))
    close = np.maximum(20.0, drift + noise)
    open_p = close * (1.0 + rng.normal(0.0, 0.003, n_days))
    high_p = np.maximum(open_p, close) * 1.006
    low_p = np.minimum(open_p, close) * 0.994
    vol = rng.integers(500_000, 2_000_000, size=n_days).astype(float)
    return pd.DataFrame(
        {"Open": open_p, "High": high_p, "Low": low_p, "Close": close, "Volume": vol},
        index=dates,
    )


class TestOhlcvAndPipelineSplits(unittest.TestCase):
    def test_equity_dataframe_includes_clamped_ohlcv_and_close_fallback(self):
        df = _make_ohlcv(90)
        strat = MACrossover(df.copy(), short_window=5, long_window=15)
        bt = Backtest(df.copy(), strat, starting_cash=100_000.0)
        bt.run()
        eq = bt.get_equity_dataframe()
        for col in ("open", "high", "low", "close", "volume"):
            self.assertIn(col, eq.columns)
        self.assertTrue((eq["high"] >= eq["open"]).all())
        self.assertTrue((eq["high"] >= eq["close"]).all())
        self.assertTrue((eq["low"] <= eq["open"]).all())
        self.assertTrue((eq["low"] <= eq["close"]).all())

        # Close-only fallback should never fail
        close_only = df[["Close"]].copy()
        strat2 = MACrossover(close_only.copy(), short_window=5, long_window=15)
        bt2 = Backtest(close_only.copy(), strat2, starting_cash=100_000.0)
        bt2.run()
        eq2 = bt2.get_equity_dataframe()
        self.assertTrue((eq2["open"] == eq2["close"]).all())
        self.assertTrue((eq2["volume"] == 0.0).all())

    def test_four_way_hpo_split_enforces_purge_gap_and_zero_leakage(self):
        df = _make_ohlcv(260)
        pipe = Pipeline(df, feature_set="extended")
        pipe.generate_features()
        pipe.generate_target(horizon=5)
        clean = pipe.clean_and_prepare()

        X_tr, X_val, X_tune, X_te, y_tr, y_val, y_tune, y_te = pipe.train_val_tune_test_split_scale(
            train_ratio=0.55, val_ratio=0.12, tune_ratio=0.13, purge_gap=5
        )
        self.assertEqual(len(X_tr) + len(X_val) + len(X_tune) + len(X_te) + 5, len(clean))
        self.assertLess(pipe.train_df.index.max(), pipe.val_df.index.min())
        self.assertLess(pipe.val_df.index.max(), pipe.get_tune_dataframe().index.min())
        self.assertLess(pipe.get_tune_dataframe().index.max(), pipe.get_test_dataframe().index.min())
        # Train scaled mean ~0
        np.testing.assert_allclose(np.mean(X_tr, axis=0), 0.0, atol=1e-8)

        # Too-short dataset raises clean ValueError
        tiny_pipe = Pipeline(_make_ohlcv(75), feature_set="basic")
        tiny_pipe.clean_and_prepare()
        with self.assertRaises(ValueError):
            tiny_pipe.train_val_tune_test_split_scale()

    def test_walk_forward_cv_expanding_and_rolling(self):
        df = _make_ohlcv(260)
        pipe = Pipeline(df, feature_set="basic")
        pipe.generate_features()
        pipe.generate_target(horizon=5)
        pipe.clean_and_prepare()

        exp_folds = pipe.generate_walk_forward_splits(n_folds=4, mode="expanding", purge_gap=5)
        self.assertEqual(len(exp_folds), 4)
        for i, f in enumerate(exp_folds):
            self.assertEqual(f["fold"], i + 1)
            self.assertLess(f["train_df"].index.max(), f["test_df"].index.min())
            np.testing.assert_allclose(np.mean(f["X_train"], axis=0), 0.0, atol=1e-8)
        self.assertGreater(len(exp_folds[-1]["train_df"]), len(exp_folds[0]["train_df"]))

        roll_folds = pipe.generate_walk_forward_splits(n_folds=4, mode="rolling", purge_gap=5, val_ratio=0.15)
        self.assertEqual(len(roll_folds), 4)
        self.assertIsNotNone(roll_folds[0]["val_df"])
        # Rolling training widths remain bounded
        w0 = len(roll_folds[0]["train_df"]) + len(roll_folds[0]["val_df"])
        w3 = len(roll_folds[-1]["train_df"]) + len(roll_folds[-1]["val_df"])
        self.assertEqual(w0, w3)


class TestPyTorchHpoAndEngineV2(unittest.TestCase):
    def test_hpo_tune_pytorch_mlp_and_lstm_on_separated_set(self):
        df = _make_ohlcv(260)
        pipe = Pipeline(df, feature_set="extended")
        pipe.clean_and_prepare()
        X_tr, X_val, X_tune, _, y_tr, y_val, y_tune, _ = pipe.train_val_tune_test_split_scale(
            train_ratio=0.55, val_ratio=0.12, tune_ratio=0.13, purge_gap=5
        )

        res_mlp = hpo.tune_pytorch_model(
            "mlp", X_tr, y_tr, X_val, y_val, X_tune, y_tune,
            n_trials=3, metric="roc_auc", n_epochs=4, patience=3
        )
        self.assertEqual(len(res_mlp["trials"]), 3)
        self.assertTrue(any(t["is_best"] for t in res_mlp["trials"]))

        res_lstm = hpo.tune_pytorch_model(
            "lstm", X_tr, y_tr, X_val, y_val, X_tune, y_tune,
            n_trials=2, metric="log_loss", n_epochs=4, patience=3
        )
        self.assertEqual(len(res_lstm["trials"]), 2)
        self.assertLessEqual(res_lstm["trials"][0]["score"], res_lstm["trials"][1]["score"])

    def test_engine_cv_and_pytorch_hpo_json_safe(self):
        # NumPy Logistic Regression + Walk-Forward CV on explicit LEGACY:SPY_5Y
        res_cv = engine.run_backtest({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MLHybridStrategy",
            "params": {
                "base_strategy": "MACrossover",
                "model_type": "logistic_regression",
                "feature_set": "basic",
                "n_epochs": 200,
                "enable_cv": True,
                "cv_mode": "expanding",
                "cv_folds": 3,
                "cv_purge_gap": 5,
            },
        })
        d_cv = res_cv.to_dict()
        json.dumps(d_cv, allow_nan=False)
        cv_diag = d_cv["ml_diagnostics"]["cross_validation"]
        self.assertIsNotNone(cv_diag)
        self.assertEqual(len(cv_diag["folds"]), 3)
        self.assertIn("sharpe_ratio", cv_diag["summary"])

        # PyTorch MLP with HPO enabled on separated set
        res_hpo = engine.run_backtest({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MLHybridStrategy",
            "params": {
                "base_strategy": "MACrossover",
                "model_type": "mlp",
                "feature_set": "extended",
                "enable_hpo": True,
                "hpo_budget": "quick",
                "hpo_metric": "roc_auc",
                "torch_epochs": 4,
                "patience": 3,
            },
        })
        d_hpo = res_hpo.to_dict()
        json.dumps(d_hpo, allow_nan=False)
        self.assertGreater(d_hpo["ml_diagnostics"]["split"]["tune_days"], 0)
        self.assertEqual(d_hpo["ml_diagnostics"]["split"]["purge_gap"], 5)
        self.assertEqual(len(d_hpo["ml_diagnostics"]["hpo"]["trials"]), 6)


class TestParameterSweep(unittest.TestCase):
    def test_macrossover_and_mlhybrid_sweeps(self):
        res_ma = sweep.run_parameter_sweep({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MACrossover",
            "x_axis": {"name": "short_window", "label": "Short SMA", "type": "integer", "min": 10, "max": 40, "steps": 3},
            "y_axis": {"name": "long_window", "label": "Long SMA", "type": "integer", "min": 25, "max": 55, "steps": 3},
        })
        json.dumps(res_ma, allow_nan=False)
        self.assertEqual(res_ma["metadata"]["total_cells"], 9)
        invalid = [c for c in res_ma["cells"] if not c["valid"]]
        self.assertGreater(len(invalid), 0)
        self.assertGreater(len(res_ma["top_combos"]), 0)

        res_ml = sweep.run_parameter_sweep({
            "dataset_id": "LEGACY:SPY_5Y",
            "strategy": "MLHybridStrategy",
            "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 150},
            "x_axis": {"name": "threshold", "label": "Threshold", "type": "number", "min": 0.2, "max": 0.5, "steps": 3},
            "y_axis": {"name": "smooth_window", "label": "Smoothing", "type": "integer", "min": 1, "max": 5, "steps": 3},
        })
        json.dumps(res_ml, allow_nan=False)
        self.assertEqual(res_ml["metadata"]["valid_cells"], 9)


class TestHistoryAndV2Api(unittest.TestCase):
    def test_sqlite_history_store_and_endpoints(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            temp_store = RunHistoryStore(Path(tmpdir) / "test_runs.db")
            with patch.object(fastapi_app_mod, "history_store", temp_store), patch.object(
                fastapi_app_mod.job_manager, "history_store", temp_store
            ):
                client = TestClient(fastapi_app_mod.app)

                # Launch 2 runs that auto-save to temp_store
                run_ids = []
                for sw in (10, 20):
                    r = client.post("/api/runs", json={
                        "dataset_id": "LEGACY:SPY_5Y",
                        "strategy": "MACrossover",
                        "params": {"short_window": sw, "long_window": 50},
                        "save_to_history": True,
                        "run_label": f"SPY SMA {sw}/50",
                    })
                    self.assertEqual(r.status_code, 200)
                    rid = r.json()["run_id"]
                    for _ in range(60):
                        st = client.get(f"/api/runs/{rid}").json()
                        if st["status"] in ("completed", "failed"):
                            self.assertEqual(st["status"], "completed")
                            break
                        time.sleep(0.05)
                    run_ids.append(rid)

                hist = client.get("/api/history").json()["runs"]
                self.assertEqual(len(hist), 2)

                cmp_res = client.post("/api/history/compare", json={"run_ids": run_ids})
                self.assertEqual(cmp_res.status_code, 200)
                cmp_data = cmp_res.json()
                self.assertEqual(len(cmp_data["runs"]), 2)
                sw_diff = next(p for p in cmp_data["param_diff"] if p["key"] == "short_window")
                self.assertTrue(sw_diff["differs"])

                # Rename & delete
                r_patch = client.patch(f"/api/history/{run_ids[0]}", json={"label": "Renamed Run"})
                self.assertEqual(r_patch.status_code, 200)
                r_del = client.delete(f"/api/history/{run_ids[0]}")
                self.assertEqual(r_del.status_code, 200)
                self.assertEqual(len(client.get("/api/history").json()["runs"]), 1)

                # Sweep schemas & validation 422
                r_sch = client.get("/api/sweeps/schemas")
                self.assertEqual(r_sch.status_code, 200)
                r_bad_sw = client.post("/api/sweeps", json={
                    "dataset_id": "LEGACY:SPY_5Y",
                    "strategy": "MACrossover",
                    "x_axis": {"name": "short_window", "type": "integer", "min": 10, "max": 20, "steps": 3},
                    "y_axis": {"name": "short_window", "type": "integer", "min": 30, "max": 40, "steps": 3},
                })
                self.assertEqual(r_bad_sw.status_code, 422)


if __name__ == "__main__":
    unittest.main()
