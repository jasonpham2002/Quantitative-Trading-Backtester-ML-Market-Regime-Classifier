"""Counterexamples from the da2cbaf independent review; disposable synthetic data only."""
from __future__ import annotations

import contextlib
import copy
import datetime as dt
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_versioned_contracts as prior
from preprocessing_pipeline import Pipeline
from tv_provider import TradingViewProvider, ProviderConfig


class TestReviewBoundaries(unittest.TestCase):
    def setUp(self):
        self.h = prior.prior.TestDurableReplayDiagnostics()

    def test_v3_rejects_ambiguous_training_and_saved_inference_but_keeps_unambiguous_inputs(self):
        data, funds, cal = prior.prior.prior.TestAstraPhase4().inputs()
        kwargs = dict(ticker='NASDAQ:AAPL', feature_set='full_quant', trading_currency='USD',
                      statement_currency='USD', fundamental_series=funds, split_adjusted_close=data.Close,
                      calendar_df=cal, transform_version='train_only_zscore_winsor_v3')
        complete = Pipeline(data, **kwargs)
        train, *_ = complete.train_test_split_scale()
        saved = json.loads(json.dumps(prior.engine._summarize_fitted_transform(complete.fitted_transform_state)))
        inferred, rows, _ = Pipeline(data, **kwargs).prepare_inference_features(fitted_state=saved)
        prior.np.testing.assert_array_equal(train, inferred[rows.index.get_indexer(complete.train_df.index)])
        incomplete = {key: frame.drop(index=3) for key, frame in funds.items()}
        kwargs['fundamental_series'] = incomplete
        for operation in ('training', 'saved_inference'):
            with self.subTest(operation=operation), self.assertRaisesRegex(ValueError, '(?i)ambiguous.*v3'):
                p = Pipeline(data, **kwargs)
                if operation == 'training':
                    p.clean_and_prepare()
                else:
                    p.prepare_inference_features(fitted_state=saved)
        kwargs['feature_set'] = 'macro'
        Pipeline(data, **kwargs).train_test_split_scale()

    def test_ambiguous_v3_replay_fails_explicitly_for_single_sweep_and_wfa(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _, funds, _ = prior.prior.prior.TestAstraPhase4().inputs()
            c = self.h.cache(root, {key: frame.drop(index=3) for key, frame in funds.items()})
            cfg = {**self.h.cfg, 'params': {**self.h.cfg['params'], 'feature_set': 'full_quant'}}
            result = prior.engine.run_backtest(cfg, cache=c)
            body = c.read_input_manifest(result.metadata['data_provenance']['input_manifest_id'])
            body['transform_version'] = 'train_only_zscore_winsor_v3'
            if isinstance(body.get('fitted_transforms_summary'), dict):
                body['fitted_transforms_summary']['transform_version'] = 'train_only_zscore_winsor_v3'
            mid, _ = c.write_input_manifest(body)
            for run, mode_cfg in self.h.modes():
                with self.subTest(mode=run.__name__), self.assertRaisesRegex(ValueError, '(?i)ambiguous.*v3'):
                    run({**mode_cfg, **cfg, 'input_manifest_id': mid}, cache=c)

    def test_source_calendar_generations_cannot_be_substituted_in_history_or_jobs(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.h.cache(root/'cache'); store = prior.RunHistoryStore(root/'runs.db')
            base_cfg = {**self.h.cfg, 'start_date': '2018-01-02', 'end_date': '2021-07-29'}
            a = prior.engine.run_backtest(base_cfg, cache=c).to_dict()
            amid = a['metadata']['data_provenance']['input_manifest_id']
            derived_cfg = {**base_cfg, 'input_manifest_id': amid, 'start_date': '2019-01-02',
                           'params': {**base_cfg['params'], 'n_epochs': 10}}
            derived = prior.engine.run_backtest(derived_cfg, cache=c).to_dict()
            store.save_run('derived', derived_cfg, derived, cache=c)
            c.provider.calendar_df = c.provider.calendar_df.iloc[::2].copy()
            c.get_or_fetch_economic_calendar(('US',), '2017-11-03', '2021-09-12', refresh=True)
            b = prior.engine.run_backtest(base_cfg, cache=c).to_dict()
            self.assertNotEqual(a['metrics'], b['metrics'])
            bad_cfg = {**base_cfg, 'input_manifest_id': b['metadata']['data_provenance']['input_manifest_id']}
            for mode in ('history', 'jobs'):
                with self.subTest(mode=mode), self.assertRaises(prior.tv_cache.SnapshotIdentityMismatchError):
                    if mode == 'history':
                        store.save_run('bad', bad_cfg, a, cache=c)
                    else:
                        store.upsert_job(job_id='bad', kind='backtest', label='bad', status='completed',
                                         created_at=1, config=bad_cfg, result=a, cache=c)
            self.assertIsNone(store.get_run('bad')); self.assertIsNone(store.get_job_record('bad'))
            store.close()

    def test_crypto_adjustment_cache_hits_and_offline_replays_use_the_production_fallback(self):
        from test_intraday_and_calendar import _build_bars_for_spec, _MultiIntervalFakeResolver
        for first, second in (('dividends', 'none'), ('none', 'dividends')):
            with self.subTest(first=first), tempfile.TemporaryDirectory() as td:
                root = Path(td); symbol = 'COINBASE:BTCUSD'
                bars = _build_bars_for_spec('CRYPTO_24_7', '1D', '2018-01-02', '2021-07-29')
                bars.index = bars.index.as_unit('ns')
                _, _, cal = prior.prior.prior.TestAstraPhase4().inputs()
                c = prior.prior.prior.support.make_stub_cache(root, {symbol: bars}, calendar_df=cal)
                c.provider.resolver = _MultiIntervalFakeResolver()
                c.provider._resolve_effective_adjustment = TradingViewProvider._resolve_effective_adjustment.__get__(c.provider)
                results = [prior.engine.run_backtest({**self.h.cfg, 'dataset_id': symbol, 'adjustment': adj}, cache=c)
                           for adj in (first, second)]
                self.assertEqual(c.provider.calls, 1)
                self.assertEqual(results[0].metrics, results[1].metrics)
                off = prior.tv_cache.MarketDataCache(cache_root=root, provider=None)
                for result in results:
                    mid = result.metadata['data_provenance']['input_manifest_id']
                    for adj in ('none', 'dividends'):
                        self.assertEqual(result.metrics, prior.engine.run_backtest(
                            {**self.h.cfg, 'dataset_id': symbol, 'adjustment': adj, 'input_manifest_id': mid}, cache=off).metrics)

    def test_gc_aborts_before_deletion_for_any_unverifiable_protected_graph(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.h.cache(root)
            p = prior.engine.run_backtest(self.h.cfg, cache=c).metadata['data_provenance']
            mid = p['input_manifest_id']; path = c.input_manifests_dir/(mid+'.json'); original = path.read_bytes()
            class Refs:
                def get_referenced_snapshot_shas(self, kind):
                    return {mid} if kind == 'input_manifest' else set()
            c.provider.calendar_df = c.provider.calendar_df.iloc[::2].copy()
            c.get_or_fetch_economic_calendar(('US',), '2017-11-03', '2021-09-12', refresh=True)
            for fault in ('missing', 'envelope', 'body', 'missing_auxiliary'):
                env = json.loads(original); removed = None
                if fault == 'missing': path.unlink()
                elif fault == 'envelope': env['input_manifest_id'] = 'a'*64; path.write_text(json.dumps(env))
                elif fault == 'body': env['body']['calendar'] = []; path.write_text(json.dumps(env))
                else:
                    sha = env['body']['calendar'][0]['snapshot_sha256']
                    removed_path = c.calendar_snapshots_dir/(sha+'.parquet')
                    removed = removed_path.read_bytes(); removed_path.unlink()
                before = self.h.payloads(root)
                with self.subTest(fault=fault), patch.object(c, '_now_utc', return_value=dt.datetime.now(dt.UTC)+dt.timedelta(days=100)):
                    for dry_run in (True, False):
                        report = c.prune_unreferenced_snapshots(Refs(), max_age_days=0, keep_latest_per_key=0, dry_run=dry_run)
                        self.assertTrue(report['status'].startswith('aborted'), report)
                        self.assertEqual(before, self.h.payloads(root))
                path.write_bytes(original)
                if removed is not None: removed_path.write_bytes(removed)

    def test_empty_calendar_partitions_have_compatible_physical_string_types(self):
        class Client:
            async def get_economic_calendar(self, *args, **kwargs): return []
            async def get_fundamental(self, *args, **kwargs): return type('EmptyFundamental', (), {'points': []})()
        provider = TradingViewProvider(config=ProviderConfig(max_req_per_sec=300., burst_capacity=300.), client_factory=lambda **kw: Client())
        with tempfile.TemporaryDirectory() as td:
            c = self.h.cache(Path(td))
            _, full = c.get_or_fetch_economic_calendar(('US',), '2018-01-01', '2018-12-31')
            with patch.object(c.provider, 'get_economic_calendar', side_effect=provider.get_economic_calendar):
                _, empty = c.get_or_fetch_economic_calendar(('US',), '2018-01-01', '2018-12-31', refresh=True)
            paths = [c.calendar_snapshots_dir/(m['partitions'][0]['snapshot_sha256']+'.parquet') for m in (empty, full)]
            for column in ('event_id', 'country', 'indicator', 'ticker', 'title'):
                kind = pq.read_schema(paths[0]).field(column).type
                self.assertTrue(pa.types.is_string(kind) or pa.types.is_large_string(kind), (column, kind))
                self.assertEqual(kind, pq.read_schema(paths[1]).field(column).type)
            for order in (paths, paths[::-1]):
                self.assertGreater(pq.read_table([str(p) for p in order]).num_rows, 0)
            from unittest.mock import AsyncMock
            _, full_fund = c.get_or_fetch_fundamental('NASDAQ:AAPL', 'total_equity', period='FQ')
            identity = c.provider.resolver.resolve('NASDAQ:AAPL')
            with patch.object(provider.resolver, 'async_resolve', new=AsyncMock(return_value=identity)), \
                 patch.object(c.provider, 'get_fundamental', side_effect=provider.get_fundamental):
                _, empty_fund = c.get_or_fetch_fundamental('NASDAQ:AAPL', 'total_equity', period='FQ', refresh=True)
            paths = [c.fundamentals_snapshots_dir/(m['snapshot_sha256']+'.parquet') for m in (empty_fund, full_fund)]
            for column in ('fund_id', 'period'):
                self.assertFalse(pa.types.is_null(pq.read_schema(paths[0]).field(column).type))
            for order in (paths, paths[::-1]):
                self.assertGreater(pq.read_table([str(p) for p in order]).num_rows, 0)

    def test_v2_pointer_cannot_downgrade_immutable_schema_or_mutate_acquisition_fields(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.h.cache(root)
            for family, call in (('fundamentals', lambda **kw: c.get_or_fetch_fundamental('NASDAQ:AAPL', 'total_equity', period='FQ', **kw)),
                                 ('calendar', lambda **kw: c.get_or_fetch_economic_calendar(('US',), '2018-01-01', '2018-12-31', **kw))):
                call(); path = next((root/family).glob('*.meta.json')); original = path.read_bytes()
                for fault in ('missing_version', 'legacy_version', 'active_sha', 'fetched', 'logical_key', 'lag'):
                    meta = json.loads(original)
                    if fault == 'missing_version': meta.pop('cache_schema_version')
                    elif fault == 'legacy_version': meta['cache_schema_version'] = 1
                    elif fault == 'active_sha': meta.pop('cache_schema_version'); meta['active_snapshot_sha256'] = 'a'*64
                    elif fault == 'fetched': meta.pop('cache_schema_version'); meta['fetched_at_utc'] = '2099-01-01T00:00:00+00:00'
                    elif fault == 'logical_key': meta.pop('cache_schema_version'); meta['logical_key']['provider'] = 'other'
                    elif family == 'fundamentals': meta.pop('cache_schema_version'); meta['availability_lag_days'] = 0
                    else: continue
                    path.write_text(json.dumps(meta)); before = self.h.payloads(root)
                    with self.subTest(family=family, fault=fault), self.assertRaises(prior.tv_cache.CacheCorruptionError): call(cache_only=True)
                    self.assertEqual(before, self.h.payloads(root))
                path.write_bytes(original); call(cache_only=True)

    def test_pinned_wfa_inherits_mode_before_formatting_explicit_horizon_validation(self):
        from fastapi.testclient import TestClient
        from app import create_app
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.h.cache(root/'cache')
            with TestClient(create_app(db_path=root/'runs.db', cache=c)) as client:
                for mode, unit in (('trading_day_scaled', 'trading sessions'), ('calendar_time_scaled', 'calendar days')):
                    result = prior.engine.run_backtest({**self.h.cfg, 'lookback_mode': mode, 'prediction_horizon_bars': 60}, cache=c)
                    cfg = {**self.h.cfg, 'input_manifest_id': result.metadata['data_provenance']['input_manifest_id'],
                           'prediction_horizon_bars': 60, 'purge_gap': 5, 'n_folds': 3, 'train_ratio': .5}
                    response = client.post('/api/wfa', json=cfg)
                    self.assertEqual(response.status_code, 422); self.assertIn('60 '+unit, response.text)
                self.assertEqual(client.get('/api/jobs').json()['jobs'], [])

    def test_public_provenance_fields_match_execution_and_requested_settings_in_all_modes(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); c = self.h.cache(root/'cache'); store = prior.RunHistoryStore(root/'runs.db')
            for run, cfg in self.h.modes():
                result = run(cfg, cache=c)
                result = result.to_dict() if run == prior.engine.run_backtest else result
                prov = result['metadata']['data_provenance']
                self.assertEqual(prov.get('adjustment'), cfg['adjustment'])
                self.assertEqual(prov.get('session_type'), 'regular')
                self.assertEqual(prov.get('execution_mode'), result['metadata']['execution_mode'])
                self.assertIn('session_verification_status', prov)
                if run == prior.engine.run_backtest:
                    store.save_run('valid', cfg, result, cache=c)
                    self.assertEqual(store.get_run('valid')['data_provenance'], prov)
            store.close()

    def test_cli_ineligible_assets_do_not_require_unused_split_denominators(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); data, _, cal = prior.prior.prior.TestAstraPhase4().inputs()
            c = prior.prior.prior.support.make_stub_cache(root/'cache', {'AMEX:SPY': data}, calendar_df=cal)
            original = c.get_ohlcv
            def fetch(*args, **kwargs):
                if kwargs.get('adjustment') == 'splits': self.fail('ineligible ETF requested an EPS denominator')
                return original(*args, **kwargs)
            with patch.object(c, 'get_ohlcv', side_effect=fetch), contextlib.redirect_stdout(io.StringIO()) as output:
                rc = prior.fetch_data.main(['--tickers', 'AMEX:SPY', '--start', '2018-01-02', '--end', '2021-07-29',
                    '--with-fundamentals', '--with-calendar', '--out-dir', str(root/'exports'), '--json'], cache=c)
            report = json.loads(output.getvalue())
            self.assertEqual(rc, 0); self.assertEqual(report['failed'], {})
            self.assertEqual(report['fundamentals']['AMEX:SPY']['status'], 'skipped_non_equity')


if __name__ == '__main__': unittest.main()
