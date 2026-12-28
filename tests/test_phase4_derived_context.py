"""Pinned context coverage, resolved asset eligibility and per-request provenance."""
import contextlib,io,json,sys,tempfile
from pathlib import Path
from unittest.mock import patch
import unittest
import pandas as pd
sys.path.insert(0,str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
from test_intraday_and_calendar import _build_bars_for_spec,_MultiIntervalFakeResolver
from tv_provider import TradingViewProvider,ProviderError
from tv_symbols import SymbolResolver
import fetch_data

class TestDerivedContext(unittest.TestCase):
    def test_narrowing_selects_partitions_before_duplicate_resolution_and_preserves_source_identity(self):
        h=prior.TestDurableReplayDiagnostics()
        with tempfile.TemporaryDirectory() as td:
            c=h.cache(Path(td));cal=c.provider.calendar_df
            events=[prior.prior.support._make_calendar_df(date,1) for date in ('2020-11-17','2021-01-04')]
            for event in events:event['event_id']='rescheduled-release'
            c.provider.calendar_df=pd.concat([cal[cal.event_ts_utc<pd.Timestamp('2020-10-01',tz='UTC')],*events],ignore_index=True)
            source=prior.engine.run_backtest(h.cfg,cache=c);mid=source.metadata['data_provenance']['input_manifest_id']
            direct=c.replay_input_manifest(mid,calendar_window=('2017-11-03','2020-12-28'))
            self.assertEqual(prior.tv_cache._sha256_json(direct['manifest']),direct['input_manifest_id'])
            self.assertIn('rescheduled-release',set(direct['calendar_df'].event_id))
            cfg={**h.cfg,'end_date':'2020-11-13'}
            a=prior.engine.run_backtest({**cfg,'input_manifest_id':mid},cache=c)
            b=prior.engine.run_backtest({**cfg,'cache_only':True},cache=c)
            self.assertEqual(a.to_dict()['equity_curve'],b.to_dict()['equity_curve'])
            self.assertEqual(a.metadata['data_provenance']['calendar_snapshot_sha256'],b.metadata['data_provenance']['calendar_snapshot_sha256'])
    def test_derived_calendar_context_expands_offline_or_rejects_missing_partitions(self):
        h=prior.TestDurableReplayDiagnostics()
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);c=h.cache(root/'cache')
            cal=c.provider.calendar_df;c.provider.calendar_df=pd.concat([cal,prior.prior.support._make_calendar_df('2021-07-14',1)],ignore_index=True)
            c.get_ohlcv('NASDAQ:AAPL',adjustment='splits',start_date='2018-01-02',end_date='2021-07-29')
            off=prior.tv_cache.MarketDataCache(cache_root=root/'cache',provider=None)
            for run,base in h.modes():
                cfg={**base,'start_date':'2019-09-03','end_date':'2021-05-28'}
                result=run(cfg,cache=c);p=result.metadata if hasattr(result,'metadata') else result['metadata'];mid=p['data_provenance']['input_manifest_id']
                original=(c.input_manifests_dir/(mid+'.json')).read_bytes()
                for start,end in (('2019-08-01','2021-07-09'),('2020-01-02','2021-04-30')):
                    altered={**cfg,'start_date':start,'end_date':end}
                    a=run({**altered,'input_manifest_id':mid},cache=off);b=run({**altered,'cache_only':True},cache=off)
                    a=a.to_dict() if hasattr(a,'to_dict') else a;b=b.to_dict() if hasattr(b,'to_dict') else b
                    for key in ('metrics','equity_curve','cells','folds','stitched_metrics'):
                        if key in a:self.assertEqual(a[key],b[key],(run.__name__,start,end,key))
                    ap=a['metadata']['data_provenance'];bp=b['metadata']['data_provenance']
                    self.assertEqual(ap['input_manifest']['calendar_window_start_utc'],bp['input_manifest']['calendar_window_start_utc'])
                    self.assertEqual(ap['input_manifest']['calendar_window_end_utc'],bp['input_manifest']['calendar_window_end_utc'])
                    replay=run({**altered,'input_manifest_id':ap['input_manifest_id']},cache=off)
                    replay=replay.to_dict() if hasattr(replay,'to_dict') else replay
                    for key in ('metrics','equity_curve','cells','folds','stitched_metrics'):
                        if key in a:self.assertEqual(a[key],replay[key])
                with self.assertRaises(prior.tv_cache.SnapshotIdentityMismatchError):
                    run({**cfg,'start_date':'2018-01-02','input_manifest_id':mid},cache=off)
                self.assertEqual(original,(c.input_manifests_dir/(mid+'.json')).read_bytes())

    def test_cli_uses_resolved_crypto_type_for_unlisted_symbol(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);symbol='BITFINEX:SOLUSD';bars=_build_bars_for_spec('CRYPTO_24_7','1D','2018-01-02','2021-07-29');bars.index=bars.index.as_unit('ns')
            c=prior.prior.support.make_stub_cache(root/'cache',{symbol:bars});c.provider.resolver=SymbolResolver()
            c.provider._resolve_effective_adjustment=TradingViewProvider._resolve_effective_adjustment.__get__(c.provider)
            real=c.get_ohlcv
            def fetch(*args,**kwargs):
                if kwargs.get('adjustment')=='splits':raise ProviderError('unused split requested')
                return real(*args,**kwargs)
            with patch.object(c,'get_ohlcv',side_effect=fetch),contextlib.redirect_stdout(io.StringIO()) as output:
                rc=fetch_data.main(['--tickers',symbol,'--start','2018-01-02','--end','2021-07-29','--with-fundamentals','--json'],cache=c)
            report=json.loads(output.getvalue());self.assertEqual(rc,0);self.assertEqual(report['fundamentals'][symbol]['status'],'skipped_non_equity');self.assertFalse(c.provider.fundamental_calls)

    def test_crypto_request_provenance_matches_hits_pins_and_saved_configs(self):
        h=prior.TestDurableReplayDiagnostics()
        for order in (('dividends','none'),('none','dividends')):
            with tempfile.TemporaryDirectory() as td:
                root=Path(td);symbol='COINBASE:BTCUSD';bars=_build_bars_for_spec('CRYPTO_24_7','1D','2018-01-02','2021-07-29');bars.index=bars.index.as_unit('ns')
                _,_,cal=prior.prior.TestAstraPhase4().inputs();c=prior.prior.support.make_stub_cache(root/'cache',{symbol:bars},calendar_df=cal)
                c.provider.resolver=_MultiIntervalFakeResolver();c.provider._resolve_effective_adjustment=TradingViewProvider._resolve_effective_adjustment.__get__(c.provider)
                store=prior.RunHistoryStore(root/'runs.db')
                for adj in order:
                    cfg={**h.cfg,'dataset_id':symbol,'adjustment':adj};r=prior.engine.run_backtest(cfg,cache=c);p=r.metadata['data_provenance']
                    for prov in (p,prior.engine.run_backtest({'strategy':cfg['strategy'],'params':cfg['params'],'input_manifest_id':p['input_manifest_id']},cache=c).metadata['data_provenance']):
                        self.assertEqual(prov['requested_adjustment'],adj);self.assertEqual(prov['adjustment_fallback_reason'],'crypto_unadjusted' if adj=='dividends' else None)
                    raw=c.replay_input_manifest(p['input_manifest_id'])['primary_result'].provenance
                    self.assertEqual(raw.requested_adjustment,adj)
                    self.assertEqual(raw.adjustment_fallback_reason,'crypto_unadjusted' if adj=='dividends' else None)
                    store.save_run(adj,cfg,r.to_dict(),cache=c)
                    saved=store.get_run(adj);self.assertEqual(saved['data_provenance']['requested_adjustment'],adj)
                    other='none' if adj=='dividends' else 'dividends'
                    override=prior.engine.run_backtest({**cfg,'input_manifest_id':p['input_manifest_id'],'adjustment':other},cache=c)
                    op=override.metadata['data_provenance']
                    self.assertEqual(op['input_manifest']['primary_ohlcv']['requested_adjustment'],other)
                    inherited=prior.engine.run_backtest({'strategy':cfg['strategy'],'params':cfg['params'],'input_manifest_id':op['input_manifest_id']},cache=c)
                    self.assertEqual(inherited.metadata['data_provenance']['requested_adjustment'],other)
                self.assertEqual(c.provider.calls,1);store.close()

if __name__=='__main__':unittest.main()
