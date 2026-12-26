"""Expected session closes, normalized calendar schema and saved inference contracts."""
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
from preprocessing_pipeline import Pipeline
from market_calendar import get_market_calendar
import engine
import sweep
import walk_forward
import tv_cache

class TestCloseSchemaInference(unittest.TestCase):
    def bars(self, start, end, calendar="XNYS", session="regular", interval="1h"):
        cal = get_market_calendar(calendar)
        dates = [a for d in cal.expected_sessions(start,end) for a,_ in cal.expected_bars_in_session(d,interval,session)]
        prices = 100 + np.random.default_rng(19).normal(size=len(dates))
        return pd.DataFrame({"Open":prices,"High":prices+1,"Low":prices-1,"Close":prices,"Volume":100000.},index=pd.DatetimeIndex(dates))

    def pipe(self, df, calendar="XNYS", session="regular", horizon=5, policy="purged_v2"):
        p=Pipeline(df, interval="1h", calendar_id=calendar, session_type=session, feature_set="extended", lookback_mode="trading_day_scaled", prediction_horizon_bars=horizon, split_policy=policy)
        p.generate_features();p.generate_target();return p

    def test_partial_session_cannot_supply_targets_or_prior_close_features(self):
        df=self.bars("2022-01-03","2022-08-31")
        day=df.index.strftime("%Y-%m-%d")=="2022-07-11"
        df.loc[day,"Close"]=97.;df.loc[df.index[day][-1],"Close"]=103.
        df["Open"]=df["Close"];df["High"]=df["Close"]+1;df["Low"]=df["Close"]-1
        full=self.pipe(df)
        short=df[~day | (df.index<=pd.Timestamp("2022-07-11T15:30:00Z"))]
        partial=self.pipe(short)
        july1=full.df.index.strftime("%Y-%m-%d")=="2022-07-01"
        self.assertTrue((full.df.loc[july1,"target"]==1).all())
        self.assertTrue(partial.df.loc[partial.df.index.strftime("%Y-%m-%d")=="2022-07-01","target"].isna().all())
        self.assertTrue(partial._raw_target_ref_ts.loc[partial.df.index.strftime("%Y-%m-%d")=="2022-07-01"].isna().all())
        missing=self.pipe(df[~day])
        future=partial.df.index[partial.df.index>pd.Timestamp("2022-07-12T00:00Z")]
        np.testing.assert_array_equal(partial.df.loc[future,partial.feature_names],missing.df.loc[future,missing.feature_names])
        legacy=self.pipe(short,policy="legacy_v1")
        self.assertTrue(legacy.df.loc[legacy.df.index.strftime("%Y-%m-%d")=="2022-07-01","target"].notna().all())
        self.assertEqual(list(partial.df.index),list(short.index))
        # The actual backtest must not learn fabricated zero labels from a finalized partial window.
        cal=prior.support._make_calendar_df("2022-02-03",12)
        captured=[];original=Pipeline.clean_and_prepare
        def capture(owner,*a,**kw):
            result=original(owner,*a,**kw);captured.append(owner);return result
        with tempfile.TemporaryDirectory() as td:
            c=prior.support.make_stub_cache(Path(td),{"NASDAQ:AAPL":df},calendar_df=cal)
            c.get_ohlcv("NASDAQ:AAPL",interval="1h",start_date="2022-01-03",end_date="2022-08-31")
            with patch.object(Pipeline,"clean_and_prepare",capture):
                result=engine.run_backtest({"dataset_id":"NASDAQ:AAPL","strategy":"PureMLStrategy","interval":"1h","lookback_mode":"trading_day_scaled","start_date":"2022-01-03","end_date":"2022-07-11T15:30:00Z","params":{"feature_set":"macro","model_type":"logistic_regression","n_epochs":5}},cache=c)
            self.assertTrue(captured[-1].df.loc["2022-07-01","target"].isna().all())
            body=c.read_input_manifest(result.metadata["data_provenance"]["input_manifest_id"])
            self.assertFalse(body["primary_ohlcv"]["provisional_bar_included"])

    def test_expected_close_handles_early_close_dst_and_session_modes(self):
        for calendar,session,end in [("XNYS","regular","2022-11-30"),("XNYS","extended","2022-11-30"),("XNYS","premarket","2022-11-30"),("XNYS","postmarket","2022-11-30"),("FX_24_5","regular","2022-03-18"),("CRYPTO_24_7","regular","2022-03-18")]:
            with self.subTest(calendar=calendar,session=session):
                target="2022-11-25" if calendar=="XNYS" else "2022-03-14"
                start="2022-08-01" if calendar=="XNYS" else "2021-11-01"
                df=self.bars(start,end,calendar,session)
                cal=get_market_calendar(calendar);sessions=cal.expected_sessions(start,end)
                prior_day=sessions[sessions.index(target)-1]
                closing=pd.Timestamp(cal.expected_bars_in_session(target,"1h",session)[-1][0])
                p=self.pipe(df,calendar,session,horizon=1)
                source=pd.Timestamp(cal.expected_bars_in_session(prior_day,"1h",session)[0][0])
                self.assertEqual(p._raw_target_ref_ts.loc[source],closing)
                partial=self.pipe(df.drop(index=closing),calendar,session,horizon=1)
                self.assertTrue(pd.isna(partial._raw_target_ref_ts.loc[source]))

    def payloads(self,root):
        return {str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob("*") if p.is_file() and (p.suffix==".parquet" or p.name.endswith(".meta.json"))}

    def test_calendar_schema_and_counts_fail_before_initial_or_refresh_publication(self):
        df,_,calendar=prior.TestAstraPhase4().inputs()
        for empty in (False,True):
            for refresh in (False,True):
                with self.subTest(empty=empty,refresh=refresh),tempfile.TemporaryDirectory() as td:
                    c=prior.support.make_stub_cache(Path(td),{"NASDAQ:AAPL":df},calendar_df=calendar.iloc[:0] if empty else calendar)
                    fetch=lambda **kw:c.get_or_fetch_economic_calendar(("US",),"2018-01-01","2018-12-31T23:59:59Z",**kw)
                    if refresh: fetch()
                    good=c.provider.get_economic_calendar(("US",),pd.Timestamp("2018-01-01",tz="UTC"),pd.Timestamp("2018-12-31T23:59:59Z"))
                    faults=[replace(good,df=good.df.drop(columns=column)) for column in ("actual","forecast","previous","indicator","ticker","title")]
                    faults += [replace(good,**{k:-1}) for k in ("chunk_count","subdivisions","raw_event_count","deduplicated_count")]
                    faults += [replace(good,raw_event_count=None), replace(good,chunk_count=True),replace(good,subdivisions=good.chunk_count+1),replace(good,raw_event_count=max(-1,len(good.df)-1))]
                    for fault in faults:
                        with self.subTest(fault_count=fault.raw_event_count,columns=list(fault.df)):
                            before=self.payloads(c.cache_root)
                            with patch.object(c.provider,"get_economic_calendar",return_value=fault):
                                with self.assertRaises((tv_cache.SnapshotIdentityMismatchError,tv_cache.CacheCorruptionError)):
                                    fetch(refresh=refresh)
                            self.assertEqual(before,self.payloads(c.cache_root))
                    # Missing surprise values are valid normalized data, rather than a missing column.
                    missing=replace(good,df=good.df.assign(actual=np.nan,forecast=np.nan,previous=np.nan))
                    with patch.object(c.provider,"get_economic_calendar",return_value=missing): fetch(refresh=refresh)
                    _,metadata=fetch(cache_only=True)
                    pointer=c._calendar_meta_path(("US",),2018,"medium")
                    body=json.loads(pointer.read_text());body["chunk_count"]=-1;pointer.write_text(json.dumps(body))
                    with self.assertRaises(tv_cache.CacheCorruptionError):fetch(cache_only=True)
                    # Pinned reads independently require the full normalized schema.
                    identity=c._calendar_identity(("US",),2018,"medium")
                    content=c._df_to_parquet_bytes(good.df.drop(columns="actual"),identity=identity)
                    sha=hashlib.sha256(content).hexdigest();(c.calendar_snapshots_dir/(sha+".parquet")).write_bytes(content)
                    with self.assertRaises((tv_cache.SnapshotIdentityMismatchError,tv_cache.CacheCorruptionError)):
                        fetch(cache_only=True,pinned_year_snapshots={2018:sha})

    def test_json_saved_single_sweep_cv_wfa_states_drive_inference_without_remapping(self):
        df,funds,calendar=prior.TestAstraPhase4().inputs()
        captured=[];fit=Pipeline._fit_transform_state
        def record(owner,*a,**kw):
            state=fit(owner,*a,**kw);captured.append((owner,state));return state
        cfg={"dataset_id":"NASDAQ:AAPL","strategy":"PureMLStrategy","adjustment":"splits","include_missing_flags":True,"params":{"feature_set":"full_quant","model_type":"logistic_regression","n_epochs":5}}
        with tempfile.TemporaryDirectory() as td:
            c=prior.support.make_stub_cache(Path(td),{"NASDAQ:AAPL":df},fundamentals={"NASDAQ:AAPL":funds},calendar_df=calendar)
            with patch.object(Pipeline,"_fit_transform_state",record):
                plain=engine.run_backtest({**cfg,"include_missing_flags":False},cache=c)
                single=engine.run_backtest({**cfg,"params":{**cfg["params"],"enable_cv":True,"cv_folds":3}},cache=c)
                sw=sweep.run_parameter_sweep({**cfg,"x_axis":{"name":"entry_threshold","min":.45,"max":.55,"steps":2},"y_axis":{"name":"exit_threshold","min":.25,"max":.35,"steps":2}},cache=c)
                wf=walk_forward.run_walk_forward_analysis({**cfg,"n_folds":3,"train_ratio":.5},cache=c)
            bodies=[c.read_input_manifest(single.metadata["data_provenance"]["input_manifest_id"]),c.read_input_manifest(sw["metadata"]["input_manifest_id"]),c.read_input_manifest(wf["metadata"]["input_manifest_id"])]
            saved=[bodies[0]["fitted_transforms_summary"],bodies[1]["fitted_transforms_summary"],*bodies[2]["fitted_transforms_summary"]["folds"]]
            saved.append(c.read_input_manifest(plain.metadata["data_provenance"]["input_manifest_id"])["fitted_transforms_summary"])
            saved += [f["fitted_transforms_summary"] for f in bodies[0]["fitted_transforms_summary"]["cross_validation"]["folds"]]
            for summary in saved:
                summary=json.loads(json.dumps(summary))
                owner,state=next((p,s) for p,s in captured if engine._summarize_fitted_transform(s)==summary or all(engine._summarize_fitted_transform(s).get(k)==v for k,v in summary.items() if k!="cross_validation"))
                expected,rows,_=owner.prepare_inference_features(fitted_state=state)
                try:
                    actual,restored,_=owner.prepare_inference_features(fitted_state=summary)
                except KeyError as exc:
                    self.fail(f"Actual persisted transform summary cannot drive inference: {exc}")
                np.testing.assert_array_equal(actual,expected);self.assertTrue(rows.index.equals(restored.index))
                legacy_summary={k:v for k,v in summary.items() if k not in {"include_missing_flags","non_equity_fallback"}}
                np.testing.assert_array_equal(owner.prepare_inference_features(fitted_state=legacy_summary)[0],expected)
            summary=json.loads(json.dumps(saved[0]));owner=captured[0][0]
            for change in ({"mean":[0.]},{"std":[0.]*len(summary["std"])},{"std":[float("inf")]*len(summary["std"])},{"feature_names":list(reversed(summary["feature_names"]))},{"feature_schema_version":"unknown"},{"macro_scale_state":None},{"fund_transform_state":None},{"mean_":np.ones(len(summary["mean"])).tolist()},{"include_missing_flags":None},{"non_equity_fallback":[]}):
                with self.subTest(change=list(change)),self.assertRaises(ValueError):
                    owner.prepare_inference_features(fitted_state={**summary,**change})
