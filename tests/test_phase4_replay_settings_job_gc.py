"""Replay setting inheritance, retained-job GC roots and strict provider observations."""
from __future__ import annotations
import copy
from dataclasses import replace
import datetime as dt
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import numpy as np
import pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
from history import PersistenceInvariantError, RunHistoryStore
from jobs import BacktestJobManager
from schemas import BacktestConfigRequest, ParameterSweepRequest, WalkForwardRequest
from tv_provider import ProviderError, _event_to_record, normalize_fundamental_series
import engine
import sweep
import walk_forward
import tv_cache


class TestReplaySettingsJobGC(unittest.TestCase):
    def setUp(self):
        self.helper = prior.TestDurableReplayDiagnostics()
        self.cfg = {**self.helper.cfg, "params": {**self.helper.cfg["params"], "n_epochs": 30,
            "prediction_horizon_bars": 10, "include_missing_flags": True, "fundamental_lag_days": 30,
            "lookback_mode": "trading_day_scaled", "non_equity_fallback": "fixed_width_imputed"}}

    def test_omitted_api_and_direct_settings_inherit_and_persist_exactly(self):
        from fastapi.testclient import TestClient
        from app import create_app
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.helper.cache(root / "cache")
            original = engine.run_backtest(self.cfg, cache=c)
            mid = original.metadata["data_provenance"]["input_manifest_id"]
            for params in ({"model_type": "logistic_regression", "n_epochs": 30},
                           {"model_type": "logistic_regression", "n_epochs": 30, "feature_set": "macro"}):
                cfg = {"strategy": "PureMLStrategy", "input_manifest_id": mid, "params": params}
                for cls, extra in ((BacktestConfigRequest, {}), (ParameterSweepRequest, self.helper.axes), (WalkForwardRequest, {"purge_gap": 10})):
                    dumped = cls.model_validate({**cfg, **extra}).model_dump()
                    self.assertIsNone(dumped["prediction_horizon_bars"])
                    self.assertIsNone(dumped["include_missing_flags"])
                    self.assertEqual(cls.model_validate(dumped).model_dump(), dumped)
                replay = engine.run_backtest(cfg, cache=c)
                self.assertEqual(original.metrics, replay.metrics)
                self.assertEqual(mid, replay.metadata["data_provenance"]["input_manifest_id"])
                with TestClient(create_app(db_path=root / "runs.db", cache=c)) as client:
                    response = client.post("/api/backtest", json=cfg)
                    self.assertEqual(response.status_code, 200, response.text)
                    self.assertEqual(original.to_dict()["metrics"], response.json()["metrics"])
                    invalid_wfa = client.post("/api/wfa", json={**cfg, "purge_gap": 5})
                    self.assertEqual(invalid_wfa.status_code, 422, invalid_wfa.text)
                    rid = client.post("/api/runs", json=cfg).json()["run_id"]
                    with client.stream("GET", f"/api/runs/{rid}/events") as stream:
                        stream.read()
                    saved = client.get(f"/api/history/{rid}").json()
                    self.assertEqual(saved["input_manifest_id"], mid, saved)
                    self.assertEqual(saved["config"]["prediction_horizon_bars"], 10)
                    self.assertTrue(saved["config"]["include_missing_flags"])
                    self.assertEqual(saved["config"]["lookback_mode"], "trading_day_scaled")
                    self.assertEqual(saved["config"]["non_equity_fallback"], "fixed_width_imputed")
                    self.assertEqual(saved["data_provenance"]["fitted_transforms_summary"], c.read_input_manifest(mid)["fitted_transforms_summary"])

    def test_derived_and_cross_mode_manifests_match_actual_transforms_without_mutation(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.helper.cache(root / "cache")
            original = engine.run_backtest(self.cfg, cache=c)
            mid = original.metadata["data_provenance"]["input_manifest_id"]
            fp = c.input_manifests_dir / f"{mid}.json"; before = fp.read_bytes()
            store = RunHistoryStore(root / "runs.db")
            for run, base in self.helper.modes():
                for fs in ("macro", "basic"):
                    cfg = {**base, "input_manifest_id": mid, "params": {**base["params"], "feature_set": fs,
                        "prediction_horizon_bars": 5, "include_missing_flags": False, "fundamental_lag_days": 30}}
                    result = run(cfg, cache=c)
                    prov = result.metadata["data_provenance"] if run == engine.run_backtest else result["metadata"]["data_provenance"]
                    body = c.read_input_manifest(prov["input_manifest_id"])
                    self.assertNotEqual(mid, prov["input_manifest_id"])
                    self.assertEqual(body["fitted_transforms_summary"], prov["fitted_transforms_summary"])
                    self.assertEqual(body["requested_feature_set"], fs)
                    self.assertEqual(body["prediction_horizon_bars"], 5)
                    self.assertFalse(body["include_missing_flags"])
                    self.assertEqual(body["primary_ohlcv"]["snapshot_sha256"], original.metadata["data_provenance"]["snapshot_sha256"])
                    self.assertEqual(before, fp.read_bytes())
                    if run == engine.run_backtest:
                        store.save_run(fs, cfg, result.to_dict(), cache=c)
                        self.assertEqual(store.get_run(fs)["input_manifest_id"], prov["input_manifest_id"])
                        stale = result.to_dict(); stale["metadata"]["data_provenance"]["input_manifest_id"] = mid
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run("contradictory", cfg, stale, cache=c)
                    if run == walk_forward.run_walk_forward_analysis:
                        self.assertEqual(len(body["fitted_transforms_summary"]["folds"]), 3)
            store.close()

    def test_retained_new_and_existing_jobs_protect_dependencies_then_release_on_expiry(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.helper.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            entries = []
            for i, (run, cfg) in enumerate(self.helper.modes()[1:]):
                cfg = {**cfg, "params": {**cfg["params"], "feature_set": "full_quant"}}
                result = run(cfg, cache=c); rid = f"old-job-{i}"
                # Simulate completed records written before job GC protection existed.
                store.upsert_job(job_id=rid, kind="sweep" if i == 0 else "wfa", label=rid,
                    status="running", created_at=1+i, config=cfg, result=result)
                store._conn.execute("UPDATE jobs SET status='completed' WHERE job_id=?", (rid,)); store._conn.commit()
                entries.append((run, cfg, rid, result["metadata"]["data_provenance"]["input_manifest_id"]))
            manager = BacktestJobManager(history_store=store, cache=c)
            rid = manager.submit({**self.helper.cfg, "save_to_history": False})
            manager.shutdown(wait=True)
            self.assertEqual(store.get_job_record(rid)["status"], "completed")
            for _, _, _, mid in entries:
                self.assertIn(mid, store.get_referenced_snapshot_shas("input_manifest"))
            payloads = {p: p.read_bytes() for p in c.cache_root.rglob("*.parquet")}
            # Only retained jobs, rather than active-pointer retention, protect these inputs.
            for p in c.cache_root.rglob("*.meta.json"):
                p.unlink()
            with patch.object(c, "_now_utc", return_value=dt.datetime.now(dt.UTC)+dt.timedelta(days=91)):
                self.assertEqual(c.prune_unreferenced_snapshots(store)["status"], "ok")
            self.assertTrue(payloads)
            self.assertTrue(all(p.exists() and p.read_bytes() == b for p,b in payloads.items()))
            for run, cfg, job_id, mid in entries:
                replay = run({**cfg, "input_manifest_id": mid}, cache=c)
                self.assertEqual(replay["metadata"]["data_provenance"]["input_manifest_id"], mid)
                self.assertIsNotNone(store.get_job_record(job_id))
            for i in range(51):
                store.upsert_job(job_id=f"new-{i}", kind="backtest", label="expiry", status="completed", created_at=dt.datetime.now(dt.UTC).timestamp()+i)
            for _, _, job_id, mid in entries:
                self.assertIsNone(store.get_job_record(job_id))
                self.assertNotIn(mid, store.get_referenced_snapshot_shas("input_manifest"))
            with patch.object(c, "_now_utc", return_value=dt.datetime.now(dt.UTC)+dt.timedelta(days=91)):
                pruned = c.prune_unreferenced_snapshots(store)
            self.assertEqual(pruned["status"], "ok")
            self.assertTrue(pruned["deleted_fundamentals"])
            self.assertTrue(pruned["deleted_calendar"])
            for _, _, _, mid in entries:
                self.assertIn(mid, pruned["deleted_input_manifests"])
            store.close()

    def test_job_persistence_holds_gc_lock_through_atomic_commit(self):
        import fcntl
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); c=self.helper.cache(root / "cache")
            result=sweep.run_parameter_sweep({**self.helper.cfg, **self.helper.axes},cache=c)
            store=RunHistoryStore(root / "runs.db"); insert=store._upsert_job_record
            def checked(**kwargs):
                lock=c._open_gc_lock(fcntl.LOCK_SH)
                try:
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    insert(**kwargs)
                finally:
                    fcntl.flock(lock.fileno(),fcntl.LOCK_UN);lock.close()
            with patch.object(store,"_upsert_job_record",side_effect=checked):
                store.upsert_job(job_id="locked",kind="sweep",label="locked",status="completed",created_at=1,
                    config=self.helper.cfg,result=result,cache=c)
            self.assertEqual(store.get_job_record("locked")["status"],"completed")
            stale=copy.deepcopy(result);stale["metadata"]["data_provenance"]["fitted_transforms_summary"]["mean"][0]+=1
            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                store.upsert_job(job_id="stale",kind="sweep",label="stale",status="completed",created_at=2,result=stale,cache=c)
            self.assertIsNone(store.get_job_record("stale"));store.close()

    def test_fundamental_nullable_real_validation_precedes_publication_and_stored_reads(self):
        for refresh in (False,True):
            for value in (True,"2",[2],np.inf):
                with self.subTest(refresh=refresh,value=value),tempfile.TemporaryDirectory() as td:
                    c=self.helper.cache(Path(td)); fetch=lambda **kw:c.get_or_fetch_fundamental("NASDAQ:AAPL","total_equity",period="FQ",**kw)
                    if refresh:fetch()
                    before=self.helper.payloads(Path(td));good=c.provider.get_fundamental("NASDAQ:AAPL","total_equity",period="FQ")
                    bad=replace(good,df=good.df.assign(value=[value]*len(good.df)))
                    with patch.object(c.provider,"get_fundamental",return_value=bad):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):fetch(refresh=refresh)
                    self.assertEqual(before,self.helper.payloads(Path(td)))
        with tempfile.TemporaryDirectory() as td:
            c=self.helper.cache(Path(td));good=c.provider.get_fundamental("NASDAQ:AAPL","total_equity",period="FQ")
            nullable=good.df.copy();nullable["value"]=pd.Series([None,pd.NA,np.nan]* (len(nullable)//3+1),dtype="Float64").iloc[:len(nullable)].to_numpy()
            with patch.object(c.provider,"get_fundamental",return_value=replace(good,df=nullable)):
                loaded,meta=c.get_or_fetch_fundamental("NASDAQ:AAPL","total_equity",period="FQ")
            self.assertTrue(loaded.value.isna().all())
            loaded2,_=c.get_or_fetch_fundamental("NASDAQ:AAPL","total_equity",period="FQ",cache_only=True)
            pd.testing.assert_frame_equal(loaded,loaded2)
            identity=c._fundamental_logical_key("NASDAQ:AAPL","total_equity","FQ",45)
            forged=loaded.assign(value=True)
            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                c._validate_aux_frame(identity,forged,meta["snapshot_sha256"],expected_count=len(forged))

    def test_raw_client_types_rejected_without_coercion_and_typed_controls_supported(self):
        event={"id":"test","country":"US","indicator":"CPI","ticker":"USCPI","title":"CPI",
               "date":1700000000,"importance":1,"actual":1.,"forecast":None,"previous":np.nan}
        for field,value in (("id",["id"]),("actual",True),("forecast","1"),("indicator",["CPI"])):
            with self.subTest(field=field),self.assertRaises(ProviderError):_event_to_record({**event,field:value})
        rec=_event_to_record(SimpleNamespace(**event))
        self.assertEqual(rec["actual"],1.);self.assertTrue(np.isnan(rec["forecast"]))
        import tradingview as tv
        typed=tv.EconomicEvent("typed","CPI","US","CPI","USCPI",1700000000,tv.EconomicImportance.High,1.,None,None)
        self.assertEqual(_event_to_record(typed)["event_id"],"typed")
        normalized,_,_,_=normalize_fundamental_series(SimpleNamespace(points=[tv.FundamentalPoint(1700000000,2.,0)]),None,"total_equity","FQ")
        self.assertEqual(normalized.value.iloc[0],2.)
        for value in (True,"3",[3]):
            with self.subTest(value=value),self.assertRaises(ProviderError):
                normalize_fundamental_series(SimpleNamespace(points=[SimpleNamespace(timestamp=1700000000,value=value,index=0)]),None,"total_equity","FQ")


if __name__=="__main__":unittest.main()
