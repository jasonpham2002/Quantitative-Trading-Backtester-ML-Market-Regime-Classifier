"""Raw auxiliary coordinates and source/result lifetime regressions (disposable inputs)."""
from __future__ import annotations
import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
import numpy as np
import pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
from tv_provider import TradingViewProvider, ProviderConfig, ProviderError, _event_to_record, normalize_fundamental_series
from history import RunHistoryStore
import engine
import tv_cache


class TestRawTimesDerivedGC(unittest.TestCase):
    bad_times = (None, True, False, np.bool_(True), 1516704990.25, 1516704990., "1516704990", [1516704990], {"date":1516704990}, np.nan, np.inf, pd.NA, -(2**70), 2**70)

    def setUp(self):
        self.helper = prior.TestDurableReplayDiagnostics()

    def frame(self, timestamp):
        return pd.DataFrame({"timestamp":pd.Series([timestamp],dtype="object"),"value":[1.],"index":[0]})

    def raw_series(self, timestamp, fallback):
        if fallback:
            return SimpleNamespace(to_pandas=lambda:self.frame(timestamp),statement_currency="USD")
        point=SimpleNamespace(timestamp=timestamp,value=1.,index=0)
        return SimpleNamespace(points=[point],statement_currency="USD")

    def payloads(self, root):
        return {str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob("*") if p.suffix in {".json",".parquet"}}

    def test_raw_fundamental_times_reject_before_normalization_and_refresh_publication(self):
        for fallback in (False,True):
            for refresh in (False,True):
                with tempfile.TemporaryDirectory() as td:
                    root=Path(td);c=self.helper.cache(root)
                    fetch=lambda **kw:c.get_or_fetch_fundamental("NASDAQ:AAPL","total_equity",period="FQ",**kw)
                    healthy=fetch()[0] if refresh else None;before=self.payloads(root)
                    current=[None]
                    class Client:
                        async def get_fundamental(self,*args,**kwargs):return current[0]
                    provider=TradingViewProvider(config=ProviderConfig(max_req_per_sec=300.,burst_capacity=300.),client_factory=lambda **kw:Client())
                    ident=c.provider.resolver.resolve("NASDAQ:AAPL")
                    for timestamp in self.bad_times:
                        with self.subTest(fallback=fallback,refresh=refresh,timestamp=repr(timestamp)):
                            current[0]=self.raw_series(timestamp,fallback)
                            with self.assertRaises(ProviderError):normalize_fundamental_series(current[0],ident,"total_equity","FQ")
                            with patch.object(provider.resolver,"async_resolve",new=AsyncMock(return_value=ident)),patch.object(c.provider,"get_fundamental",side_effect=provider.get_fundamental):
                                with self.assertRaises(ProviderError):fetch(refresh=refresh)
                            self.assertEqual(before,self.payloads(root))

                            if healthy is not None:pd.testing.assert_frame_equal(healthy,fetch(cache_only=True)[0])

    def event(self, **overrides):
        return {"id":"event","date":1516704990,"country":"US","indicator":"NFP","ticker":"USNFP","title":"Payrolls","importance":1,"actual":3.5,"forecast":None,"previous":np.nan,**overrides}

    def test_raw_calendar_coordinates_reject_before_filter_dedup_subdivision_or_publication(self):
        importance=(None,True,False,np.bool_(False),.2,1.,2,-2,"bad",["bad"],{},pd.NA,np.nan,np.inf,SimpleNamespace(value=True,name="High"))
        faults=[self.event(date=v) for v in self.bad_times]+[self.event(importance=v) for v in importance]
        missing=self.event();missing.pop("importance");faults.append(missing)
        for refresh in (False,True):
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);c=self.helper.cache(root)
                fetch=lambda **kw:c.get_or_fetch_economic_calendar(("US",),"2018-01-01","2018-12-31T23:59:59Z",**kw)
                healthy=fetch()[0] if refresh else None
                before=self.payloads(root);current=[None]
                class Client:
                    async def get_economic_calendar(self,*args,**kwargs):return [current[0]]
                provider=TradingViewProvider(config=ProviderConfig(max_req_per_sec=300.,burst_capacity=300.),client_factory=lambda **kw:Client())
                for event in faults:
                    with self.subTest(refresh=refresh,event=repr(event)):
                        current[0]=event
                        with self.assertRaises(ProviderError):_event_to_record(event)
                        with patch.object(c.provider,"get_economic_calendar",side_effect=provider.get_economic_calendar):
                            with self.assertRaises(ProviderError):fetch(refresh=refresh)
                        self.assertEqual(before,self.payloads(root))
                        if healthy is not None:pd.testing.assert_frame_equal(healthy,fetch(cache_only=True)[0])
                # Even a saturated chunk that will be subdivided must validate before discarding rows.
                with patch.object(provider,"_fetch_calendar_chunk",new=AsyncMock(return_value=[self.event(importance=["bad"])]*11)):
                    with self.assertRaises(ProviderError):
                        provider.get_economic_calendar(("US",),"2018-01-01","2018-12-31",subdivide_threshold=10)
                self.assertEqual(before,self.payloads(root))

    def test_typed_inputs_nullable_observations_and_genuine_empty_results_remain_valid(self):
        import tradingview as tv
        for imp,expected in ((tv.EconomicImportance.Low,-1),(tv.EconomicImportance.Medium,0),(tv.EconomicImportance.High,1)):
            typed=tv.EconomicEvent("typed","CPI","US","CPI","USCPI",1516704990,imp,None,float("nan"),1.)
            self.assertEqual(_event_to_record(typed)["importance"],expected)
            self.assertTrue(np.isnan(_event_to_record(typed)["actual"]))
        for timestamp in (0,np.int64(1516704990),1735689600):
            self.assertEqual(_event_to_record(self.event(date=timestamp))["timestamp"],int(timestamp))
        frame=pd.DataFrame({"timestamp":[1516704990,1516791390],"value":[1.,np.nan],"index":[0,1]})
        # iterrows upcasts this integer timestamp column; validation must consult the raw column.
        self.assertIsInstance(next(frame.iterrows())[1]["timestamp"],float)
        for raw in (SimpleNamespace(to_pandas=lambda:frame),SimpleNamespace(points=[tv.FundamentalPoint(1516704990,1.,0)]),SimpleNamespace(points=[SimpleNamespace(timestamp=1516704990,value=None,index=0)])):
            normalized,_,_,_=normalize_fundamental_series(raw,None,"total_equity","FQ")
            self.assertEqual(int(normalized.timestamp.iloc[0]),1516704990)
        for raw in (SimpleNamespace(points=[]),SimpleNamespace(to_pandas=lambda:pd.DataFrame())):
            self.assertTrue(normalize_fundamental_series(raw,None,"total_equity","FQ")[0].empty)
        with tempfile.TemporaryDirectory() as td:
            c=self.helper.cache(Path(td))
            class Client:
                async def get_fundamental(self,*args,**kwargs):return SimpleNamespace(points=[])
                async def get_economic_calendar(self,*args,**kwargs):return []
            provider=TradingViewProvider(config=ProviderConfig(max_req_per_sec=300.,burst_capacity=300.),client_factory=lambda **kw:Client())
            ident=c.provider.resolver.resolve("NASDAQ:AAPL")
            with patch.object(provider.resolver,"async_resolve",new=AsyncMock(return_value=ident)),patch.object(c.provider,"get_fundamental",side_effect=provider.get_fundamental):
                self.assertTrue(c.get_or_fetch_fundamental("NASDAQ:AAPL","total_equity",period="FQ")[0].empty)
            with patch.object(c.provider,"get_economic_calendar",side_effect=provider.get_economic_calendar):
                self.assertTrue(c.get_or_fetch_economic_calendar(("US",),"2018-01-01","2018-12-31")[0].empty)
            self.assertTrue(c.get_or_fetch_fundamental("NASDAQ:AAPL","total_equity",period="FQ",cache_only=True)[0].empty)
            self.assertTrue(c.get_or_fetch_economic_calendar(("US",),"2018-01-01","2018-12-31",cache_only=True)[0].empty)

    def test_saved_derived_api_configs_replay_after_gc_and_source_result_roots_expire_together(self):
        from fastapi.testclient import TestClient
        from app import create_app
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=self.helper.cache(root/"cache");app=create_app(db_path=root/"runs.db",cache=c)
            with TestClient(app) as client:
                original=client.post("/api/backtest",json=self.helper.cfg).json()
                source=original["metadata"]["data_provenance"]["input_manifest_id"]
                source_bytes=(c.input_manifests_dir/f"{source}.json").read_bytes();records=[]
                axes={k:{**v,"type":"number"} for k,v in self.helper.axes.items()}
                for path,extra in (("runs",{"include_missing_flags":True}),("sweeps",axes),("wfa",{"n_folds":3,"train_ratio":.5})):
                    cfg={"strategy":"PureMLStrategy","input_manifest_id":source,"params":{"model_type":"logistic_regression","n_epochs":20},**extra}
                    response=client.post('/api/'+path,json=cfg);self.assertEqual(response.status_code,200,response.text)
                    rid=response.json()["run_id"]
                    with client.stream("GET",f"/api/runs/{rid}/events") as stream:stream.read()
                    job=client.get(f"/api/jobs/{rid}").json();self.assertEqual(job["status"],"completed",job)
                    result_mid=job["result"]["metadata"]["data_provenance"]["input_manifest_id"]
                    self.assertNotEqual(source,result_mid)
                    records.append((path,rid,result_mid))
                store=app.state.history_store
                # Existing stored configs can contain nested pins. No rewrite/backfill is needed.
                job=store.get_job_record(records[1][1]);cfg=copy.deepcopy(job["config"])
                cfg.pop("input_manifest_id");cfg["params"]["input_manifest_id"]=source
                store.upsert_job(job_id="old-nested",kind="sweep",label="old",status="running",created_at=1,config=cfg,result=job["result"])
                store._conn.execute("UPDATE jobs SET status='completed' WHERE job_id='old-nested'");store._conn.commit()
                records.append(("sweeps","old-nested",records[1][2]))
                with patch.object(c,"_now_utc",return_value=dt.datetime.now(dt.UTC)+dt.timedelta(days=91)):
                    pruned=c.prune_unreferenced_snapshots(store)
                self.assertEqual(pruned["status"],"ok")
                self.assertNotIn(source,pruned["deleted_input_manifests"])
                self.assertEqual((c.input_manifests_dir/f"{source}.json").read_bytes(),source_bytes)
                for path,rid,result_mid in records:
                    saved=client.get(f"/api/jobs/{rid}").json()
                    self.assertIn(source,store.get_referenced_snapshot_shas("input_manifest"))
                    self.assertIn(result_mid,store.get_referenced_snapshot_shas("input_manifest"))
                    response=client.post('/api/'+path,json=saved["config"])
                    self.assertEqual(response.status_code,200,response.text)
                    replay_id=response.json()["run_id"]
                    with client.stream("GET",f"/api/runs/{replay_id}/events") as stream:stream.read()
                    replay=client.get(f"/api/jobs/{replay_id}").json();self.assertEqual(replay["status"],"completed",replay)
                    self.assertEqual(replay["result"]["metadata"]["data_provenance"]["input_manifest_id"],result_mid)
                    for key in (("metrics","equity_curve") if path=="runs" else ("cells",) if path=="sweeps" else ("folds","stitched_metrics")):
                        self.assertEqual(replay["result"][key],saved["result"][key])
                    if path=="runs":
                        history=client.get(f"/api/history/{rid}").json()
                        response=client.post("/api/backtest",json=history["config"])
                        self.assertEqual(response.status_code,200,response.text)
                        self.assertEqual(response.json()["metrics"],history["metrics"])
                        self.assertEqual(response.json()["metadata"]["data_provenance"]["input_manifest_id"],result_mid)
                for item in store.list_runs():store.delete_run(item["run_id"])
                self.assertIn(source,store.get_referenced_snapshot_shas("input_manifest"))
                for i in range(51):
                    store.upsert_job(job_id=f"expire-{i}",kind="backtest",label="expiry",status="completed",created_at=dt.datetime.now(dt.UTC).timestamp()+100+i)
                self.assertNotIn(source,store.get_referenced_snapshot_shas("input_manifest"))
                with patch.object(c,"_now_utc",return_value=dt.datetime.now(dt.UTC)+dt.timedelta(days=91)):
                    deleted=c.prune_unreferenced_snapshots(store)["deleted_input_manifests"]
                self.assertIn(source,deleted)
                for _,_,mid in records:self.assertIn(mid,deleted)

    def test_missing_source_manifest_cannot_be_committed_as_replayable_job(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=self.helper.cache(root/"cache");store=RunHistoryStore(root/"runs.db")
            base=engine.run_backtest(self.helper.cfg,cache=c);source=base.metadata["data_provenance"]["input_manifest_id"]
            cfg={**self.helper.cfg,"input_manifest_id":source,"include_missing_flags":True}
            result=engine.run_backtest(cfg,cache=c)
            (c.input_manifests_dir/f"{source}.json").unlink()
            with self.assertRaises(tv_cache.SnapshotNotFoundError):
                store.upsert_job(job_id="missing-source",kind="backtest",label="invalid",status="completed",created_at=1,config=cfg,result=result.to_dict(),cache=c)
            self.assertIsNone(store.get_job_record("missing-source"));store.close()


if __name__=="__main__":unittest.main()
