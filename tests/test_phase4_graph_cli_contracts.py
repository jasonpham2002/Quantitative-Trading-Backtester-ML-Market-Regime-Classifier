"""Composite ownership, CLI acquisition and auxiliary trust-boundary regressions."""
from __future__ import annotations
import contextlib
import copy
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import numpy as np
import pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
from tv_provider import ProviderError, ProviderConfig, TradingViewProvider
from fundamental_features import prepare_raw_fundamental_features
import engine, tv_cache, fetch_data

class TestGraphCliContracts(unittest.TestCase):
    def setUp(self): self.helper = prior.TestDurableReplayDiagnostics()
    @staticmethod
    def payloads(root): return {str(p.relative_to(root)):p.read_bytes() for p in root.rglob('*') if p.suffix in {'.json','.parquet'}}
    @staticmethod
    def forge(cache, body):
        mid = tv_cache._sha256_json(body)
        (cache.input_manifests_dir/(mid+'.json')).write_text(json.dumps({'input_manifest_id':mid,'body':body}))
        return mid

    def test_composite_graph_creation_and_replay_reject_foreign_roles_lag_hashes_and_refs(self):
        data, funds, calendar = prior.prior.TestAstraPhase4().inputs()
        foreign = copy.deepcopy(funds); foreign['total_equity']['value'] *= 100
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); cache=prior.prior.support.make_stub_cache(root,{'NASDAQ:AAPL':data,'NYSE:JPM':data},fundamentals={'NASDAQ:AAPL':funds,'NYSE:JPM':foreign},calendar_df=calendar)
            cfg={**self.helper.cfg,'params':{**self.helper.cfg['params'],'feature_set':'full_quant'}}
            original=engine.run_backtest(cfg,cache=cache); prov=original.metadata['data_provenance']
            good=cache.read_input_manifest(prov['input_manifest_id'])
            _, jpm=cache.get_or_fetch_fundamental('NYSE:JPM','total_equity',period='FQ')
            bad=[]
            def changed(fn):
                body=copy.deepcopy(good);fn(body);bad.append(body)
            changed(lambda b:b['fundamentals'].__setitem__('total_equity:FQ',jpm))
            changed(lambda b:b['fundamentals']['total_equity:FQ'].__setitem__('fund_id','total_debt'))
            changed(lambda b:b['fundamentals']['total_equity:FQ'].__setitem__('fundamental_lag_days',46))
            changed(lambda b:b['fundamentals']['total_equity:FQ'].__setitem__('role','fundamentals:total_debt:FQ'))
            changed(lambda b:b.__setitem__('fundamentals_snapshot_sha256','a'*64))
            changed(lambda b:b.__setitem__('calendar_snapshot_sha256','a'*64))
            changed(lambda b:b['snapshot_refs'].pop())
            changed(lambda b:b['snapshot_refs'].append(copy.deepcopy(b['snapshot_refs'][0])))
            changed(lambda b:b['calendar'][0].__setitem__('year',2026))
            for body in bad:
                with self.subTest(body=body.get('fundamentals_snapshot_sha256')):
                    before=self.payloads(root)
                    with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):cache.write_input_manifest(body)
                    self.assertEqual(before,self.payloads(root))
                    mid=self.forge(cache,body)
                    with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):engine.run_backtest({**cfg,'input_manifest_id':mid},cache=cache)
            replay=engine.run_backtest({**cfg,'input_manifest_id':prov['input_manifest_id']},cache=tv_cache.MarketDataCache(cache_root=root,provider=None))
            self.assertEqual(original.metrics,replay.metrics)

    def test_persistence_and_gc_validate_graph_and_external_reference_consistency(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);cache=self.helper.cache(root);result=engine.run_backtest(self.helper.cfg,cache=cache)
            prov=result.metadata['data_provenance'];body=cache.read_input_manifest(prov['input_manifest_id']);called=[]
            args=dict(snapshot_sha256=prov['snapshot_sha256'],replay_manifest_id=prov['replay_manifest_id'],register_fn=lambda *a:called.append(a))
            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                cache.register_snapshot_reference(**args,input_manifest_id=prov['input_manifest_id'],extra_refs=body['snapshot_refs'][:-1])
            self.assertEqual(called,[])
            body['calendar'][0]['role']='calendar:wrong';mid=self.forge(cache,body)
            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):cache.register_snapshot_reference(**args,input_manifest_id=mid,extra_refs=body['snapshot_refs'])
            class References:
                def get_referenced_snapshot_shas(self,kind):return {mid} if kind=='input_manifest' else set()
                def get_referenced_manifest_ids(self):return set()
            before=self.payloads(root)
            gc=cache.prune_unreferenced_snapshots(References(),max_age_days=0)
            self.assertTrue(gc['status'].startswith('aborted'),gc)
            self.assertEqual(before,self.payloads(root))
            self.assertEqual(called,[])

    def test_cli_prefetch_covers_engine_calendar_window_but_exports_requested_slice(self):
        support=prior.prior.support;data=support.to_session_frame(support._make_daily_ohlcv(250),start='2023-01-03')
        calendar=support._make_calendar_df(start_date='2023-01-05',n_events=20)
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);cache=support.make_stub_cache(root/'cache',{'NASDAQ:AAPL':data},calendar_df=calendar)
            start=data.index.min().strftime('%Y-%m-%d');end=data.index.max().strftime('%Y-%m-%d')
            with contextlib.redirect_stdout(io.StringIO()) as output:
                rc=fetch_data.main(['--tickers','NASDAQ:AAPL','--start',start,'--end',end,'--with-calendar','--out-dir',str(root/'exports'),'--json'],cache=cache)
            self.assertEqual(rc,0);report=json.loads(output.getvalue())
            exported=pd.read_parquet(report['calendar']['export_path'])
            self.assertEqual(len(exported),18)
            self.assertTrue(pd.to_datetime(exported.event_ts_utc,utc=True).between(pd.Timestamp(start,tz='UTC'),pd.Timestamp(end,tz='UTC')+pd.Timedelta(days=1)).all())
            cfg={**self.helper.cfg,'adjustment':'dividends','start_date':start,'end_date':end}
            offline=engine.run_backtest({**cfg,'cache_only':True},cache=tv_cache.MarketDataCache(cache_root=root/'cache',provider=None))
            online=engine.run_backtest(cfg,cache=cache)
            self.assertEqual(offline.metrics,online.metrics)
            self.assertEqual(offline.ml_diagnostics['missingness_diagnostics']['macro_event_count'],20)
            self.assertFalse(offline.ml_diagnostics.get('input_warnings'))

    def test_blank_native_calendar_ids_cannot_publish_or_replace_healthy_payloads(self):
        import tradingview as tv
        class Client:
            async def get_economic_calendar(self,countries,from_timestamp,to_timestamp,**kw):
                return [tv.EconomicEvent('  ','CPI','US','CPI','USCPI',1516704990,tv.EconomicImportance.High,a,2.,None) for a in (1.,3.)] if from_timestamp<=1516704990<=to_timestamp else []
        provider=TradingViewProvider(config=ProviderConfig(max_req_per_sec=300.,burst_capacity=300.),client_factory=lambda **kw:Client())
        for refresh in (False,True):
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);cache=self.helper.cache(root)
                call=lambda **kw:cache.get_or_fetch_economic_calendar(('US',),'2018-01-01','2018-12-31',**kw)
                if refresh:call()
                before=self.payloads(root)
                with patch.object(cache.provider,'get_economic_calendar',side_effect=provider.get_economic_calendar):
                    with self.assertRaises(ProviderError):call(refresh=refresh)
                self.assertEqual(before,self.payloads(root))

    def test_dataframe_fundamentals_reject_conflicts_and_missing_value_but_allow_nulls(self):
        current=[None]
        class Client:
            async def get_fundamental(self,*a,**kw):return SimpleNamespace(to_pandas=lambda:current[0]) if isinstance(current[0],pd.DataFrame) else current[0]
        provider=TradingViewProvider(config=ProviderConfig(max_req_per_sec=300.,burst_capacity=300.),client_factory=lambda **kw:Client())
        for refresh in (False,True):
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);cache=self.helper.cache(root);identity=cache.provider.resolver.resolve('NASDAQ:AAPL')
                call=lambda **kw:cache.get_or_fetch_fundamental('NASDAQ:AAPL','total_equity',period='FQ',**kw)
                if refresh:call()
                before=self.payloads(root)
                faults=[{'timestamp':[1516704990]}, {'timestamp':[1516704990],'value':[1.],'fund_id':['total_debt']},
                        {'timestamp':[1516704990],'value':[1.],'symbol':['JPM']},{'timestamp':[1516704990],'value':[1.],'exchange':['NYSE']},
                        {'timestamp':[1516704990],'value':[1.],'period':['FY']},{'timestamp':[1516704990],'value':[1.],'canonical_symbol':['NYSE:JPM']}]
                for fields in faults:
                    current[0]=pd.DataFrame(fields)
                    with patch.object(provider.resolver,'async_resolve',new=AsyncMock(return_value=identity)),patch.object(cache.provider,'get_fundamental',side_effect=provider.get_fundamental):
                        with self.assertRaises(ProviderError):call(refresh=refresh)
                    self.assertEqual(before,self.payloads(root))
                current[0]=SimpleNamespace(points=[SimpleNamespace(timestamp=1516704990)])
                with patch.object(provider.resolver,'async_resolve',new=AsyncMock(return_value=identity)),patch.object(cache.provider,'get_fundamental',side_effect=provider.get_fundamental):
                    with self.assertRaises(ProviderError):call(refresh=refresh)
                self.assertEqual(before,self.payloads(root))
                current[0]=pd.DataFrame({'timestamp':[1516704990],'value':[None],'symbol':['AAPL'],'exchange':['NASDAQ'],'fund_id':['total_equity'],'period':['FQ']})
                with patch.object(provider.resolver,'async_resolve',new=AsyncMock(return_value=identity)),patch.object(cache.provider,'get_fundamental',side_effect=provider.get_fundamental):
                    self.assertTrue(pd.isna(call(refresh=refresh)[0].value.iloc[0]))

    def test_revenue_yoy_needs_five_observed_quarters_on_each_causal_prefix(self):
        data,funds,calendar=prior.prior.TestAstraPhase4().inputs()
        for key in funds:funds[key]=funds[key].drop(index=3)
        pipe=prior.prior.TestAstraPhase4().pipeline(data,funds,calendar);pipe.train_test_split_scale()
        early=pipe.clean_df.loc['2018-05-16':'2018-05-18']
        self.assertTrue(early.fund_rev_yoy.isna().all());self.assertTrue((early.fund_missing_any==1).all())
        median=pipe.fitted_transform_state['fund_transform_state']['medians']['fund_rev_yoy']
        np.testing.assert_array_equal(pipe.train_df.loc[early.index,'fund_rev_yoy'],np.repeat(median,len(early)))
        after=pipe.clean_df.loc['2018-08-15':];self.assertTrue(after.fund_rev_yoy.notna().any())

    def test_cli_reports_partial_and_total_auxiliary_failures_preserving_successful_exports(self):
        support=prior.prior.support;data=support.to_session_frame(support._make_daily_ohlcv(250),start='2023-01-03')
        for partial in (False,True):
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);cache=support.make_stub_cache(root/'cache',{'NASDAQ:AAPL':data},fundamentals={'NASDAQ:AAPL':support._make_equity_fundamentals(start_date='2022-03-31',n_quarters=8)});real=cache.provider.get_fundamental
                def fetch(symbol,fund_id,*args,**kwargs):
                    if partial and fund_id=='total_equity':return real(symbol,fund_id,*args,**kwargs)
                    raise ProviderError('injected acquisition failure')
                with patch.object(cache.provider,'get_fundamental',side_effect=fetch),contextlib.redirect_stdout(io.StringIO()) as output:
                    rc=fetch_data.main(['--tickers','NASDAQ:AAPL','--start','2023-01-03','--end','2023-12-29','--with-fundamentals','--out-dir',str(root/'exports'),'--json'],cache=cache)
                report=json.loads(output.getvalue());self.assertEqual(rc,1);self.assertTrue(report['failed'])
                self.assertEqual(report['fundamentals']['NASDAQ:AAPL']['status'],'partial' if partial else 'error')
                self.assertTrue(all(Path(v['export_path']).is_file() for v in report['succeeded'].values()))
                if partial:self.assertTrue(report['fundamentals']['NASDAQ:AAPL']['exports'])
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);cache=support.make_stub_cache(root/'cache',{'NASDAQ:AAPL':data})
            with patch.object(cache.provider,'get_economic_calendar',side_effect=ProviderError('injected calendar failure')),contextlib.redirect_stdout(io.StringIO()) as output:
                rc=fetch_data.main(['--tickers','NASDAQ:AAPL','--start','2023-01-03','--end','2023-12-29','--with-calendar','--out-dir',str(root/'exports'),'--json'],cache=cache)
            report=json.loads(output.getvalue());self.assertEqual(rc,1);self.assertEqual(report['calendar']['status'],'error')
            self.assertTrue(all(Path(v['export_path']).is_file() for v in report['succeeded'].values()))

    def test_calendar_overlap_must_be_smaller_than_chunk_before_any_dispatch(self):
        provider=TradingViewProvider(config=ProviderConfig(),client_factory=lambda **kw:None)
        with patch.object(provider,'_fetch_calendar_chunk',new=AsyncMock(return_value=[])) as fetch:
            for chunk,overlap in ((1,1),(1,2),(60,60),(90,60)):
                with self.assertRaises(ValueError):provider.get_economic_calendar(('US',),'2024-01-01','2024-01-02T00:00:05Z',max_chunk_days=chunk,overlap_days=overlap)
            fetch.assert_not_called()
            result=provider.get_economic_calendar(('US',),'2024-01-01','2024-01-02T00:00:05Z',max_chunk_days=1,overlap_days=0)
            self.assertEqual(result.chunk_count,2)

if __name__=='__main__':unittest.main()
