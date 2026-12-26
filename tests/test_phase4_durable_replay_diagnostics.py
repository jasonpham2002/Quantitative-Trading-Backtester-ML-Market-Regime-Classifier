"""Calendar publication, durable multi-input replay and saved diagnostic contracts."""
from __future__ import annotations
import copy
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import numpy as np
import pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_astra_regressions as prior
from fundamental_features import prepare_raw_fundamental_features
from preprocessing_pipeline import FEATURE_SCHEMA_VERSION
from history import PersistenceInvariantError, RunHistoryStore
from jobs import BacktestJobManager
import engine
import sweep
import walk_forward
import tv_cache


class TestDurableReplayDiagnostics(unittest.TestCase):
    cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits",
           "params": {"feature_set": "macro", "model_type": "logistic_regression", "n_epochs": 20}}
    axes = {"x_axis": {"name": "entry_threshold", "min": .45, "max": .55, "steps": 2},
            "y_axis": {"name": "exit_threshold", "min": .25, "max": .35, "steps": 2}}

    def cache(self, root, funds=None):
        df, original_funds, cal = prior.TestAstraPhase4().inputs()
        return prior.support.make_stub_cache(root, {"NASDAQ:AAPL": df}, calendar_df=cal,
            fundamentals={"NASDAQ:AAPL": original_funds if funds is None else funds})

    def payloads(self, root):
        return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in root.rglob("*") if p.suffix in {".json", ".parquet"}}

    def modes(self):
        return [(engine.run_backtest, self.cfg), (sweep.run_parameter_sweep, {**self.cfg, **self.axes}),
                (walk_forward.run_walk_forward_analysis, {**self.cfg, "n_folds": 3, "train_ratio": .5})]

    def test_calendar_scalar_types_reject_before_publication_and_preserve_good_cache(self):
        cases = [("event_id", lambda n: [["id", str(i)] for i in range(n)]),
                 ("event_id", lambda n: ["   "] * n),
                 ("indicator", lambda n: [None] * n), ("indicator", lambda n: [" "] * n),
                 ("country", lambda n: [["US"]] * n), ("title", lambda n: [None] * n),
                 ("ticker", lambda n: [{"id": "x"}] * n)]
        for column in ("actual", "forecast", "previous", "timestamp", "importance"):
            cases.append((column, lambda n: [True] * n))
            cases.append((column, lambda n: ["1"] * n))
        for refresh in (False, True):
            with tempfile.TemporaryDirectory() as td:
                root = Path(td); c = self.cache(root)
                fetch = lambda **kw: c.get_or_fetch_economic_calendar(("US",), "2018-01-01", "2018-12-31T23:59:59Z", **kw)
                original = fetch() if refresh else None
                before = self.payloads(root)
                good = c.provider.get_economic_calendar(("US",), pd.Timestamp("2018-01-01", tz="UTC"), pd.Timestamp("2018-12-31T23:59:59Z"))
                for column, values in cases:
                    with self.subTest(refresh=refresh, column=column, value=repr(values(1))):
                        broken = replace(good, df=good.df.assign(**{column: values(len(good.df))}))
                        with patch.object(c.provider, "get_economic_calendar", return_value=broken):
                            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                                fetch(refresh=refresh)
                        self.assertEqual(before, self.payloads(root))
                        if original is not None:
                            pd.testing.assert_frame_equal(original[0], fetch(cache_only=True)[0])
                nullable = good.df.copy()
                for column in ("actual", "forecast", "previous"):
                    nullable[column] = pd.Series([None, pd.NA, np.nan] * (len(nullable) // 3 + 1), dtype="Float64").iloc[:len(nullable)].to_numpy()
                with patch.object(c.provider, "get_economic_calendar", return_value=replace(good, df=nullable)):
                    loaded, _ = fetch(refresh=refresh)
                self.assertTrue(loaded[["actual", "forecast", "previous"]].isna().all().all())
                pd.testing.assert_frame_equal(loaded, fetch(cache_only=True)[0])

    def test_failed_manifest_write_returns_no_result_and_jobs_save_no_history(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.cache(root / "cache")
            with patch.object(c, "write_input_manifest", side_effect=OSError("injected manifest disk failure")):
                for run, cfg in self.modes():
                    with self.subTest(run=run.__name__), self.assertRaisesRegex(tv_cache.CacheCorruptionError, "persist.*input_manifest"):
                        run(cfg, cache=c)
                store = RunHistoryStore(root / "runs.db")
                manager = BacktestJobManager(history_store=store, cache=c)
                ids = [manager.submit(cfg, kind=kind) for (_, cfg), kind in zip(self.modes(), ("backtest", "sweep", "wfa"))]
                manager.shutdown(wait=True)
                for run_id in ids:
                    job = store.get_job_record(run_id)
                    self.assertEqual(job["status"], "failed")
                    self.assertIn("injected manifest disk failure", job["error"])
                    self.assertIsNone(job.get("result"))
                self.assertEqual(store.list_runs(), [])
                store.close()

    def test_primary_only_rich_replays_rejected_synchronously_on_all_entrypoints(self):
        from fastapi.testclient import TestClient
        from app import create_app
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.cache(root / "cache")
            result = engine.run_backtest(self.cfg, cache=c)
            prov = result.metadata["data_provenance"]
            pins = {"snapshot_sha256": prov["snapshot_sha256"], "replay_manifest_id": prov["replay_manifest_id"],
                    "expected_dataset_version": prov["dataset_version"], "cache_only": True}
            with TestClient(create_app(db_path=root / "runs.db", cache=c)) as client:
                for fs in ("macro", "full_quant"):
                    for run, cfg in self.modes():
                        for nested in (False, True):
                            posted = {**cfg, "params": {**cfg["params"], "feature_set": fs}}
                            if nested:
                                posted["params"].update(pins)
                            else:
                                posted.update(pins)
                            with self.subTest(run=run.__name__, fs=fs, nested=nested):
                                with self.assertRaisesRegex(tv_cache.SnapshotIdentityMismatchError, "requires input_manifest_id"):
                                    run(posted, cache=c)
                                endpoint = "/api/runs" if run == engine.run_backtest else "/api/sweeps" if run == sweep.run_parameter_sweep else "/api/wfa"
                                response = client.post(endpoint, json=posted)
                                self.assertEqual(response.status_code, 409, response.text)
                self.assertEqual(client.get("/api/jobs").json()["jobs"], [])
                self.assertEqual(client.get("/api/history").json()["runs"], [])

    def test_calendar_advance_preserves_exact_replay_and_blocks_incomplete_history(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.cache(root / "cache")
            originals = [(run, cfg, run(cfg, cache=c)) for run, cfg in self.modes()]
            single = originals[0][2]
            store = RunHistoryStore(root / "runs.db")
            store.save_run("complete", self.cfg, single.to_dict(), cache=c)
            broken = single.to_dict()
            broken["metadata"] = copy.deepcopy(broken["metadata"])
            broken["metadata"]["data_provenance"].pop("input_manifest_id")
            with self.assertRaisesRegex(PersistenceInvariantError, "durable input_manifest_id"):
                store.save_run("incomplete", self.cfg, broken, cache=c)
            self.assertIsNone(store.get_run("incomplete"))
            c.provider.calendar_df["actual"] = np.random.default_rng(7).normal(10, 1, len(c.provider.calendar_df))
            c.get_or_fetch_economic_calendar(("US",), "2017-01-01", "2021-12-31T23:59:59Z", refresh=True)
            off = tv_cache.MarketDataCache(cache_root=root / "cache", provider=None)
            latest = engine.run_backtest({**self.cfg, "cache_only": True}, cache=off)
            self.assertNotEqual(single.metadata["data_provenance"]["calendar_snapshot_sha256"], latest.metadata["data_provenance"]["calendar_snapshot_sha256"])
            self.assertNotEqual(single.metrics, latest.metrics)
            for run, cfg, original in originals:
                meta = original.metadata if run == engine.run_backtest else original["metadata"]
                replayed = run({**cfg, "input_manifest_id": meta["data_provenance"]["input_manifest_id"]}, cache=off)
                if run == engine.run_backtest:
                    self.assertEqual(original.metrics, replayed.metrics)
                    self.assertEqual(original.to_dict()["equity_curve"], replayed.to_dict()["equity_curve"])
                else:
                    for key in (("cells",) if run == sweep.run_parameter_sweep else ("folds", "stitched_metrics")):
                        self.assertEqual(original[key], replayed[key])
            item = store.get_run("complete")
            pins = {k: item[k] for k in ("snapshot_sha256", "replay_manifest_id", "input_manifest_id")}
            self.assertEqual(single.metrics, engine.run_backtest({**item["config"], **pins, "cache_only": True}, cache=off).metrics)
            store.close()

    def test_equity_diagnostics_distinguish_nonpositive_from_missing_and_survive_history(self):
        df, funds, _ = prior.TestAstraPhase4().inputs()
        for equity in (0., -10., np.nan):
            modified = copy.deepcopy(funds); modified["total_equity"].loc[6, "value"] = equity
            raw, meta = prepare_raw_fundamental_features(df.index, modified, split_adjusted_close=df.Close,
                ticker="NASDAQ:AAPL", trading_currency="USD", statement_currency="USD")
            diag = meta.get("equity_diagnostics", {})
            self.assertEqual(diag.get("nonpositive_equity_masked"), bool(np.isfinite(equity)))
            self.assertEqual(diag.get("nonpositive_equity_bars", 0) > 0, bool(np.isfinite(equity)))
            self.assertEqual(diag["missing_equity_bars"] > 0, not np.isfinite(equity))
            self.assertFalse(np.isinf(raw.to_numpy()).any())
        modified["total_equity"].loc[6, "value"] = -10.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.cache(root / "cache", modified)
            store = RunHistoryStore(root / "runs.db")
            for fs in ("basic", "extended", "macro", "full_quant"):
                cfg = {**self.cfg, "params": {**self.cfg["params"], "feature_set": fs}}
                result = engine.run_backtest(cfg, cache=c)
                store.save_run(fs, cfg, result.to_dict(), cache=c)
                item = store.get_run(fs); prov = item["data_provenance"]
                self.assertEqual(item["feature_schema_version"], FEATURE_SCHEMA_VERSION)
                self.assertEqual(item["split_policy"], "purged_v2")
                self.assertEqual(prov["pit_disclosures"], result.ml_diagnostics["pit_disclosures"])
                self.assertEqual(prov["missingness_diagnostics"], result.ml_diagnostics["missingness_diagnostics"])
                if fs in {"basic", "extended"}:
                    pins = {k: item[k] for k in ("snapshot_sha256", "replay_manifest_id")}
                    self.assertEqual(result.metrics, engine.run_backtest({**cfg, **pins, "cache_only": True}, cache=c).metrics)
                else:
                    self.assertGreaterEqual(len(prov["pit_disclosures"]), 2)
                if fs == "full_quant":
                    self.assertTrue(prov["missingness_diagnostics"]["fundamental_equity"]["nonpositive_equity_masked"])
            for run, cfg in self.modes()[1:]:
                cfg = {**cfg, "params": {**cfg["params"], "feature_set": "full_quant"}}
                manager = BacktestJobManager(history_store=store, cache=c)
                run_id = manager.submit(cfg, kind="sweep" if run == sweep.run_parameter_sweep else "wfa")
                manager.shutdown(wait=True)
                job = store.get_job_record(run_id)
                self.assertEqual(job["status"], "completed", job["error"])
                saved = job["result"]["metadata"]["data_provenance"]
                self.assertEqual(saved["feature_schema_version"], FEATURE_SCHEMA_VERSION)
                self.assertEqual(saved["split_policy"], "purged_v2")
                self.assertGreaterEqual(len(saved["pit_disclosures"]), 2)
                ds = saved["missingness_diagnostics"]
                for fold in ds.get("folds", [ds]):
                    self.assertTrue(fold["fundamental_equity"]["nonpositive_equity_masked"])
            store.close()


if __name__ == "__main__":
    unittest.main()
