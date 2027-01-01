"""Versioned elapsed-session macro decay, raw response shapes and horizon units."""
from __future__ import annotations
import json
import math
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch
import numpy as np
import pandas as pd
sys.path.insert(0,str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
import test_phase4_close_schema_inference as close_support
from macro_features import transform_macro_surprise_ewm, prepare_macro_raw_features
from preprocessing_pipeline import Pipeline
from tv_provider import TradingViewProvider,ProviderConfig,ProviderError,normalize_fundamental_series
import engine
import sweep
import walk_forward
import tv_cache

class TestDecayContainersHorizon(unittest.TestCase):
    def setUp(self):
        self.helper=prior.TestDurableReplayDiagnostics()
        self.dates=['2024-04-01','2024-04-02','2024-04-03','2024-04-04','2024-04-05','2024-04-08']
        self.scale={'per_indicator_sigma':{'US|NFP':1.},'global_sigma':1.}

    def test_elapsed_session_decay_once_for_zero_releases_intraday_and_prewindow(self):
        impulse=[[('US','NFP',1.)]]+[[]]*5
        zeros=[[('US','NFP',1.)]]+[[('US','NFP',0.)]]*5
        none=transform_macro_surprise_ewm(impulse,self.scale,exchange_dates=self.dates,calendar_id='XNYS')
        zero=transform_macro_surprise_ewm(zeros,self.scale,exchange_dates=self.dates,calendar_id='XNYS')
        np.testing.assert_allclose(none,zero,rtol=0,atol=1e-15)
        self.assertAlmostEqual(none[-1]/none[0],.5,14)
        alpha=1-math.exp(-math.log(2)/5)
        same=transform_macro_surprise_ewm([[('US','NFP',1.)],[('US','NFP',0.)],[('US','NFP',1.),('US','NFP',3.)]],self.scale,exchange_dates=[self.dates[0]]*3,calendar_id='XNYS')
        np.testing.assert_allclose(same,[alpha,alpha,3*alpha],rtol=0,atol=1e-15)
        for events in ([('2024-04-01','US','NFP',1.)],[(d,'US','NFP',1. if i==0 else 0.) for i,d in enumerate(self.dates[:-1])]):
            value=transform_macro_surprise_ewm([[]],self.scale,exchange_dates=[self.dates[-1]],pre_window_events=events,calendar_id='XNYS')
            self.assertAlmostEqual(value[0],.5*alpha,14)

    def test_strict_cutoffs_and_simultaneous_release_average_still_hold(self):
        idx=pd.to_datetime(['2024-04-01T13:30Z','2024-04-01T14:30Z','2024-04-01T15:30Z'])
        cutoffs=pd.to_datetime(['2024-04-01T14:00Z','2024-04-01T15:00Z','2024-04-01T16:00Z'])
        times=pd.to_datetime(['2024-04-01T13:59Z','2024-04-01T13:59Z','2024-04-01T14:00Z','2024-04-01T14:30Z'])
        calendar=pd.DataFrame({'event_ts_utc':times,'country':'US','indicator':'NFP','importance':1,'actual':[1.,3.,0.,np.nan],'forecast':0.,'event_id':['a','b','c','missing']})
        _,state=prepare_macro_raw_features(idx,calendar,interval='1h',calendar_id='XNYS',explicit_cutoffs=cutoffs)
        self.assertEqual(len(state['aligned_events'][0]),2)
        self.assertEqual(len(state['aligned_events'][1]),1)
        values=transform_macro_surprise_ewm(state['aligned_events'],self.scale,exchange_dates=state['exchange_dates'],calendar_id='XNYS')
        np.testing.assert_allclose(values,np.repeat(2*(1-math.exp(-math.log(2)/5)),3),rtol=0,atol=1e-15)

    def test_legacy_saved_transforms_replay_and_infer_while_new_runs_use_v2(self):
        from preprocessing_pipeline import LEGACY_TRANSFORM_VERSION,TRANSFORM_VERSION
        # The shared synthetic cache supplies enough genuine sessions and calendar events.
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=self.helper.cache(root/'cache')
            with patch.object(engine,'TRANSFORM_VERSION',LEGACY_TRANSFORM_VERSION):
                legacy=engine.run_backtest(self.helper.cfg,cache=c)
            old=legacy.metadata['data_provenance'];before=(c.input_manifests_dir/f"{old['input_manifest_id']}.json").read_bytes()
            replay=engine.run_backtest({**self.helper.cfg,'input_manifest_id':old['input_manifest_id']},cache=tv_cache.MarketDataCache(cache_root=root/'cache',provider=None))
            self.assertEqual(legacy.metrics,replay.metrics)
            self.assertEqual(legacy.to_dict()['equity_curve'],replay.to_dict()['equity_curve'])
            self.assertEqual(replay.metadata['data_provenance']['input_manifest_id'],old['input_manifest_id'])
            self.assertEqual(replay.ml_diagnostics['transform_version'],LEGACY_TRANSFORM_VERSION)
            self.assertTrue(any('Legacy v1 macro decay' in d for d in replay.ml_diagnostics['pit_disclosures']))
            current=engine.run_backtest(self.helper.cfg,cache=c)
            self.assertEqual(current.ml_diagnostics['transform_version'],TRANSFORM_VERSION)
            self.assertNotEqual(current.metadata['data_provenance']['input_manifest_id'],old['input_manifest_id'])
            self.assertEqual(before,(c.input_manifests_dir/f"{old['input_manifest_id']}.json").read_bytes())
            bad_body={**c.read_input_manifest(old['input_manifest_id']),'transform_version':'unsupported'}
            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                c.write_input_manifest(bad_body)
            bad=tv_cache._sha256_json(bad_body)
            (c.input_manifests_dir/f'{bad}.json').write_text(json.dumps({'input_manifest_id':bad,'body':bad_body}),encoding='utf-8')
            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                engine.run_backtest({**self.helper.cfg,'input_manifest_id':bad},cache=c)
            data,_,cal=prior.prior.TestAstraPhase4().inputs()
            for version in (LEGACY_TRANSFORM_VERSION,TRANSFORM_VERSION):
                p=Pipeline(data,feature_set='macro',ticker='NASDAQ:AAPL',calendar_df=cal,transform_version=version)
                p.clean_and_prepare();X,_,_,_=p.train_test_split_scale(.7)
                saved=json.loads(json.dumps(engine._summarize_fitted_transform(p.fitted_transform_state)))
                xi,rows,_=p.prepare_inference_features(fitted_state=saved)
                np.testing.assert_array_equal(X,xi[rows.index.get_indexer(p.train_df.index)])

    def payloads(self,root):return {str(p.relative_to(root)):p.read_bytes() for p in root.rglob('*') if p.suffix in {'.json','.parquet'}}

    def test_nat_and_malformed_response_containers_never_replace_healthy_auxiliary_data(self):
        import tradingview as tv
        fund_faults=[None,False,{},[],SimpleNamespace(points=None),SimpleNamespace(points={}),SimpleNamespace(to_pandas=lambda:None),SimpleNamespace(to_pandas=lambda:[]),tv.FundamentalSeries('AAPL','NASDAQ','total_equity',tv.FinancialPeriod.FiscalQuarter,[tv.FundamentalPoint(-(2**63),1.,0)]),SimpleNamespace(to_pandas=lambda:pd.DataFrame({'timestamp':[-(2**63)],'value':[1.]}))]
        calendar_faults=[None,False,{},'bad',np.array([]),[tv.EconomicEvent('bad','CPI','US','CPI','USCPI',-(2**63),tv.EconomicImportance.High,1.,None,None)]]
        for refresh in (False,True):
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);c=self.helper.cache(root);current=[None]
                class Client:
                    async def get_fundamental(self,*a,**kw):return current[0]
                    async def get_economic_calendar(self,*a,**kw):return current[0]
                provider=TradingViewProvider(config=ProviderConfig(max_req_per_sec=300.,burst_capacity=300.,max_outer_retries=0),client_factory=lambda **kw:Client())
                ident=c.provider.resolver.resolve('NASDAQ:AAPL')
                fund=lambda **kw:c.get_or_fetch_fundamental('NASDAQ:AAPL','total_equity',period='FQ',**kw)
                calendar=lambda **kw:c.get_or_fetch_economic_calendar(('US',),'2018-01-01','2018-12-31',**kw)
                if refresh:fund();calendar()
                before=self.payloads(root)
                for raw in fund_faults:
                    current[0]=raw
                    with self.subTest(kind='fundamental',refresh=refresh,raw=repr(raw)),patch.object(provider.resolver,'async_resolve',new=AsyncMock(return_value=ident)),patch.object(c.provider,'get_fundamental',side_effect=provider.get_fundamental):
                        with self.assertRaises(ProviderError):fund(refresh=refresh)
                    self.assertEqual(before,self.payloads(root))
                for raw in calendar_faults:
                    current[0]=raw
                    with self.subTest(kind='calendar',refresh=refresh,raw=repr(raw)),patch.object(c.provider,'get_economic_calendar',side_effect=provider.get_economic_calendar):
                        with self.assertRaises(ProviderError):calendar(refresh=refresh)
                    self.assertEqual(before,self.payloads(root))
                current[0]=tv.FundamentalSeries('AAPL','NASDAQ','total_equity',tv.FinancialPeriod.FiscalQuarter,[])
                with patch.object(provider.resolver,'async_resolve',new=AsyncMock(return_value=ident)),patch.object(c.provider,'get_fundamental',side_effect=provider.get_fundamental):self.assertTrue(fund(refresh=refresh)[0].empty)
                current[0]=[]
                with patch.object(c.provider,'get_economic_calendar',side_effect=provider.get_economic_calendar):self.assertTrue(calendar(refresh=refresh)[0].empty)

    def test_horizon_units_and_durations_match_hourly_targets_and_all_mode_metadata(self):
        from fastapi.testclient import TestClient
        from app import create_app
        df=close_support.TestCloseSchemaInference().bars('2022-01-03','2022-10-31')
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=prior.prior.support.make_stub_cache(root/'cache',{'NASDAQ:AAPL':df})
            with TestClient(create_app(db_path=root/'runs.db',cache=c)) as client:
                spans=[]
                for mode,unit,duration in (('bar_native','bars',18000),('trading_day_scaled','trading sessions',None),('calendar_time_scaled','calendar days',432000)):
                    p=Pipeline(df,feature_set='basic',interval='1h',calendar_id='XNYS',lookback_mode=mode,prediction_horizon_bars=5)
                    p.generate_features();p.generate_target()
                    src=pd.Timestamp('2022-06-01T14:30Z');ref=p._raw_target_ref_ts.loc[src]
                    spans.append(df.index.get_loc(ref)-df.index.get_loc(src))
                    cfg={**self.helper.cfg,'interval':'1h','lookback_mode':mode,'params':{'model_type':'logistic_regression','feature_set':'basic','n_epochs':5}}
                    response=client.post('/api/backtest',json=cfg);self.assertEqual(response.status_code,200,response.text)
                    result=response.json()
                    for meta in (result['metadata'],result['ml_diagnostics']):
                        self.assertEqual(meta.get('prediction_horizon_unit'),unit)
                        self.assertEqual(meta.get('prediction_horizon_duration_seconds'),duration)
                        self.assertIn(unit,meta['prediction_horizon_description'])
                    for run,extra in ((sweep.run_parameter_sweep,self.helper.axes),(walk_forward.run_walk_forward_analysis,{'n_folds':3,'train_ratio':.5})):
                        meta=run({**cfg,**extra},cache=c)['metadata']
                        self.assertEqual(meta['prediction_horizon_unit'],unit)
                        self.assertEqual(meta['prediction_horizon_duration_seconds'],duration)
                self.assertEqual(spans[0],5)
                self.assertGreater(spans[1],spans[0]);self.assertGreater(spans[2],spans[0]);self.assertNotEqual(spans[1],spans[2])

if __name__=='__main__':unittest.main()
