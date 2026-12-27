"""Versioned fundamental semantics, complete graph lifecycle and auxiliary write contracts."""
from __future__ import annotations
import contextlib,copy,io,json,tempfile,sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock,patch
import unittest
import numpy as np
import pandas as pd
sys.path.insert(0,str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
from preprocessing_pipeline import Pipeline,TRANSFORM_VERSION
from tv_provider import ProviderError,ProviderConfig,TradingViewProvider
from history import RunHistoryStore
import engine,tv_cache,fetch_data

class TestVersionedContracts(unittest.TestCase):
    def setUp(self):self.helper=prior.TestDurableReplayDiagnostics()
    @staticmethod
    def payloads(root):return {str(p.relative_to(root)):p.read_bytes() for p in root.rglob('*') if p.suffix in {'.json','.parquet'}}
    def cache(self,root):
        data,funds,cal=prior.prior.TestAstraPhase4().inputs()
        return prior.prior.support.make_stub_cache(root,{'NASDAQ:AAPL':data,'NYSE:JPM':data},fundamentals={'NASDAQ:AAPL':funds,'NYSE:JPM':funds},calendar_df=cal)
    @staticmethod
    def forge(cache,body):
        mid=tv_cache._sha256_json(body);(cache.input_manifests_dir/(mid+'.json')).write_text(json.dumps({'input_manifest_id':mid,'body':body}));return mid

    def test_missing_quarter_semantics_are_versioned_in_training_and_saved_inference(self):
        data,funds,cal=prior.prior.TestAstraPhase4().inputs()
        for key in funds:funds[key]=funds[key].drop(index=3)
        for version in ('train_only_zscore_winsor_v1','train_only_zscore_winsor_v2','train_only_zscore_winsor_v3'):
            p=prior.prior.TestAstraPhase4().pipeline(data,funds,cal,transform_version=version,include_missing_flags=False)
            train,*_=p.train_test_split_scale()
            self.assertTrue(p.clean_df.loc['2018-05-16':'2018-05-18','fund_rev_yoy'].notna().all())
            saved=json.loads(json.dumps(engine._summarize_fitted_transform(p.fitted_transform_state)))
            inf,rows,_=prior.prior.TestAstraPhase4().pipeline(data,funds,cal,include_missing_flags=False).prepare_inference_features(fitted_state=saved)
            np.testing.assert_array_equal(train,inf[rows.index.get_indexer(p.train_df.index)])
            self.assertTrue(rows.loc['2018-05-16':'2018-05-18','fund_rev_yoy'].notna().all())
        latest=prior.prior.TestAstraPhase4().pipeline(data,funds,cal);latest.clean_and_prepare()
        self.assertEqual(TRANSFORM_VERSION,'train_only_zscore_winsor_v4')
        self.assertTrue(latest.clean_df.loc['2018-05-16':'2018-05-18','fund_rev_yoy'].isna().all())

    def test_manifest_windows_and_adjustments_validate_at_every_boundary(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=self.cache(root);cfg={**self.helper.cfg,'adjustment':'dividends','params':{**self.helper.cfg['params'],'feature_set':'full_quant'}}
            r=engine.run_backtest(cfg,cache=c);p=r.metadata['data_provenance'];good=c.read_input_manifest(p['input_manifest_id'])
            for mutation in ('calendar','split','requested','effective'):
                bad=copy.deepcopy(good)
                if mutation=='calendar':bad['calendar_window_start_utc']='2022-01-01T00:00:00Z'
                if mutation=='split':bad['split_adjusted_ohlcv']['start_date']='2021-05-03'
                if mutation=='requested':bad['primary_ohlcv']['requested_adjustment']='splits'
                if mutation=='effective':bad['primary_ohlcv']['adjustment']='splits'
                with self.subTest(mutation=mutation):
                    with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):c.write_input_manifest(bad)
                    mid=self.forge(c,bad)
                    with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):c.replay_input_manifest(mid)
                    with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):c.register_snapshot_reference(snapshot_sha256=p['snapshot_sha256'],replay_manifest_id=p['replay_manifest_id'],input_manifest_id=mid,extra_refs=bad['snapshot_refs'],register_fn=lambda *args:self.fail('invalid callback'))
            derived=copy.deepcopy(good);derived['primary_ohlcv']['start_date']='2019-01-02'
            mid,_=c.write_input_manifest(derived);self.assertIsNotNone(c.replay_input_manifest(mid)['primary_result'])
            self.assertEqual(r.metrics,engine.run_backtest({**cfg,'input_manifest_id':p['input_manifest_id']},cache=c).metrics)

    def test_history_and_jobs_reject_foreign_source_and_external_composite_hashes(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=self.cache(root/'cache');store=RunHistoryStore(root/'runs.db')
            a=engine.run_backtest(self.helper.cfg,cache=c).to_dict();b=engine.run_backtest({**self.helper.cfg,'dataset_id':'NYSE:JPM'},cache=c).to_dict()
            for fault in ('source','calendar','fundamentals','dataset'):
                cfg=copy.deepcopy(self.helper.cfg);result=copy.deepcopy(a)
                if fault=='source':cfg['input_manifest_id']=b['metadata']['data_provenance']['input_manifest_id']
                elif fault=='dataset':cfg['dataset_id']='NYSE:JPM'
                else:result['metadata']['data_provenance'][fault+'_snapshot_sha256']='a'*64
                with self.subTest(fault=fault):
                    with self.assertRaises((tv_cache.SnapshotIdentityMismatchError,prior.PersistenceInvariantError)):store.save_run('run-'+fault,cfg,result,cache=c)
                    with self.assertRaises((tv_cache.SnapshotIdentityMismatchError,prior.PersistenceInvariantError)):store.upsert_job(job_id='job-'+fault,kind='backtest',label='bad',status='completed',created_at=1,config=cfg,result=result,cache=c)
                self.assertIsNone(store.get_run('run-'+fault));self.assertIsNone(store.get_job_record('job-'+fault))
            store.save_run('valid',self.helper.cfg,a,cache=c);self.assertIsNotNone(store.get_run('valid'));store.close()

    def test_cli_split_denominator_failure_is_partial_and_keeps_exports(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=self.cache(root/'cache');real=c.get_ohlcv
            def fetch(*args,**kwargs):
                if kwargs.get('adjustment')=='splits':raise ProviderError('split acquisition failed')
                return real(*args,**kwargs)
            with patch.object(c,'get_ohlcv',side_effect=fetch),contextlib.redirect_stdout(io.StringIO()) as output:
                rc=fetch_data.main(['--tickers','NASDAQ:AAPL','--start','2018-01-02','--end','2021-07-29','--with-fundamentals','--with-calendar','--out-dir',str(root/'exports'),'--json'],cache=c)
            report=json.loads(output.getvalue());self.assertEqual(rc,1);self.assertTrue(report['failed'])
            self.assertEqual(report['fundamentals']['NASDAQ:AAPL']['status'],'partial')
            self.assertTrue(all(Path(v['export_path']).is_file() for v in report['succeeded'].values()))

    def test_all_raw_ownership_and_nonfinite_fields_validate_before_deduplication(self):
        import tradingview as tv
        current=[None]
        class Client:
            async def get_fundamental(self,*a,**kw):return current[0]
        provider=TradingViewProvider(config=ProviderConfig(max_req_per_sec=300.,burst_capacity=300.),client_factory=lambda **kw:Client())
        faults=[SimpleNamespace(canonical_symbol='NYSE:JPM',points=[SimpleNamespace(timestamp=1516704990,value=1.)]),
            SimpleNamespace(points=[SimpleNamespace(timestamp=1516704990,value=1.,symbol='JPM',exchange='NYSE',fund_id='total_debt',period='FY')]),
            SimpleNamespace(to_pandas=lambda:pd.DataFrame({'timestamp':[],'value2':[]})),
            SimpleNamespace(points=[SimpleNamespace(timestamp=1516704990,value=1.,index=True)]),
            SimpleNamespace(to_pandas=lambda:pd.DataFrame({'timestamp':[1516704990],'value':[1.],'index':[0.25]})),
            tv.FundamentalSeries('AAPL','NASDAQ','total_equity',tv.FinancialPeriod.FiscalQuarter,[tv.FundamentalPoint(1516704990,float('inf'),0),tv.FundamentalPoint(1516704990,3.,1)])]
        for refresh in (False,True):
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);c=self.cache(root);identity=c.provider.resolver.resolve('NASDAQ:AAPL')
                call=lambda **kw:c.get_or_fetch_fundamental('NASDAQ:AAPL','total_equity',period='FQ',**kw)
                if refresh:call()
                before=self.payloads(root)
                for raw in faults:
                    current[0]=raw
                    with patch.object(provider.resolver,'async_resolve',new=AsyncMock(return_value=identity)),patch.object(c.provider,'get_fundamental',side_effect=provider.get_fundamental):
                        with self.assertRaises(ProviderError):call(refresh=refresh)
                    self.assertEqual(before,self.payloads(root))
                current[0]=tv.FundamentalSeries('AAPL','NASDAQ','total_equity',tv.FinancialPeriod.FiscalQuarter,[tv.FundamentalPoint(1516704990,float('nan'),0)])
                with patch.object(provider.resolver,'async_resolve',new=AsyncMock(return_value=identity)),patch.object(c.provider,'get_fundamental',side_effect=provider.get_fundamental):self.assertTrue(pd.isna(call(refresh=refresh)[0].value.iloc[0]))

    def test_new_auxiliary_writes_meet_schema_without_inventing_fiscal_ids(self):
        with tempfile.TemporaryDirectory() as td:
            c=self.cache(Path(td));f,m=c.get_or_fetch_fundamental('NASDAQ:AAPL','total_equity',period='FQ',n_bars=17)
            self.assertTrue({'point_index','fiscal_period_id','point_ts_utc','assumed_available_ts_utc','value'}<=set(f))
            self.assertEqual(str(f.point_index.dtype),'int32');self.assertTrue(f.fiscal_period_id.isna().all())
            required={'cache_schema_version','logical_key','active_snapshot_sha256','statement_currency','instrument_currency','n_bars_requested','output_density','period_reconstruction_status','availability_lag_days','pit_disclaimer','fetched_at_utc'}
            self.assertTrue(required<=set(m));self.assertEqual(m['n_bars_requested'],17);self.assertEqual(m['active_snapshot_sha256'],m['snapshot_sha256'])
            cal,meta=c.get_or_fetch_economic_calendar(('US',),'2018-01-01','2018-12-31')
            self.assertIn('scheduled_release_ts_utc',cal);self.assertEqual(str(cal.importance.dtype),'int8')
            for p in meta['partitions']:self.assertTrue({'cache_schema_version','logical_key','active_snapshot_sha256','fetched_at_utc','revision_caveat'}<=set(p))
            legacy=f.drop(columns=['point_index','fiscal_period_id']).copy();legacy.attrs.clear()
            raw=c._df_to_parquet_bytes(legacy,identity=m['logical_key']);sha=__import__('hashlib').sha256(raw).hexdigest();path=c.fundamentals_snapshots_dir/(sha+'.parquet');path.write_bytes(raw)
            old,_=c.get_or_fetch_fundamental('NASDAQ:AAPL','total_equity',period='FQ',cache_only=True,pinned_snapshot_sha256=sha)
            self.assertEqual(len(old),len(f));self.assertEqual(path.read_bytes(),raw)
            from dataclasses import replace
            response=c.provider.get_fundamental('NASDAQ:AAPL','total_equity',period='FQ')
            empty=replace(response,df=response.df.iloc[:0].copy(),point_count=0)
            with patch.object(c.provider,'get_fundamental',return_value=empty):
                frame,meta=c.get_or_fetch_fundamental('NASDAQ:AAPL','total_equity',period='FQ',refresh=True)
                self.assertTrue(frame.empty);self.assertEqual(meta['cache_schema_version'],2)

    def test_fiscal_offset_disclosure_distinguishes_filing_lag(self):
        data,funds,cal=prior.prior.TestAstraPhase4().inputs();p=prior.prior.TestAstraPhase4().pipeline(data,funds,cal);p.clean_and_prepare()
        text=' '.join(p.pit_disclosures)
        self.assertNotIn('vs actual SEC 10-Q/10-K filing dates',text)
        self.assertIn('34',text);self.assertIn('38',text);self.assertIn('fiscal',text)

    def test_wfa_error_describes_scaled_horizon_units(self):
        from fastapi.testclient import TestClient
        from app import create_app
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=self.cache(root/'cache')
            with TestClient(create_app(db_path=root/'runs.db',cache=c)) as client:
                for mode,unit in (('trading_day_scaled','trading sessions'),('calendar_time_scaled','calendar days')):
                    cfg={**self.helper.cfg,'lookback_mode':mode,'prediction_horizon_bars':60,'purge_gap':5,'n_folds':3,'train_ratio':.5}
                    r=client.post('/api/wfa',json=cfg);self.assertEqual(r.status_code,422);self.assertIn('60 '+unit,r.text)

if __name__=='__main__':unittest.main()
