"""Effective replay settings at direct persistence boundaries; synthetic disposable stores."""
import copy
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
from history import PersistenceInvariantError, RunHistoryStore


class TestPersistenceSettings(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.h = prior.TestDurableReplayDiagnostics()
        self.cache = self.h.cache(self.root/'cache')
        self.store = RunHistoryStore(self.root/'runs.db')
        self.addCleanup(self.store.close)
        self.result = prior.engine.run_backtest(self.h.cfg, cache=self.cache).to_dict()
        self.source = prior.engine.run_backtest({**self.h.cfg, 'prediction_horizon_bars': 20}, cache=self.cache)
        self.mid = self.source.metadata['data_provenance']['input_manifest_id']

    def write(self, mode, cfg, result=None):
        result = self.result if result is None else result
        if mode == 'history':
            self.store.save_run('target', cfg, result, cache=self.cache)
        else:
            self.store.upsert_job(job_id='target', kind='backtest', label='target', status='completed',
                                 created_at=1, config=cfg, result=result, cache=self.cache)

    def reject_unchanged(self, mode, cfg):
        before = tuple(self.store._conn.iterdump())
        payloads = self.h.payloads(self.root/'cache')
        with self.assertRaises((ValueError, prior.tv_cache.CacheError)): self.write(mode, cfg)
        self.assertEqual(before, tuple(self.store._conn.iterdump()))
        self.assertEqual(payloads, self.h.payloads(self.root/'cache'))

    def test_omitted_inherited_and_explicit_wrong_horizons_reject_without_storage_changes(self):
        self.store.upsert_job(job_id='target', kind='backtest', label='target', status='running', created_at=1, config={})
        self.store.save_run('target', self.h.cfg, self.result, cache=self.cache)
        for controls in ({}, {'prediction_horizon_bars': None}, {'prediction_horizon_bars': 20}):
            for mode in ('history', 'job'):
                with self.subTest(mode=mode, controls=controls):
                    self.reject_unchanged(mode, {**self.h.cfg, 'input_manifest_id': self.mid, **controls})

    def test_explicit_nested_and_alias_overrides_preserve_valid_derived_results(self):
        for slot, key in (('top', 'prediction_horizon_bars'), ('nested', 'prediction_horizon_bars'),
                          ('top', 'target_horizon'), ('nested', 'target_horizon')):
            cfg = {**self.h.cfg, 'input_manifest_id': self.mid, 'params': dict(self.h.cfg['params'])}
            (cfg if slot == 'top' else cfg['params'])[key] = 5
            for mode in ('history', 'job'):
                with self.subTest(mode=mode, slot=slot, key=key): self.write(mode, cfg)
            replay = prior.engine.run_backtest(cfg, cache=self.cache)
            self.assertEqual(replay.to_dict()['metrics'], self.result['metrics'])
        for conflict in ({'prediction_horizon_bars': 20}, {'target_horizon': 20}):
            cfg = {**self.h.cfg, 'input_manifest_id': self.mid, 'prediction_horizon_bars': 5,
                   'params': {**self.h.cfg['params'], **conflict}}
            for mode in ('history', 'job'):
                with self.subTest(mode=mode, conflict=conflict): self.reject_unchanged(mode, cfg)

    def test_adjacent_inherited_settings_match_result_and_allow_explicit_changes(self):
        variants = {'lookback_mode': 'calendar_time_scaled', 'include_missing_flags': True,
                    'non_equity_fallback': 'fixed_width_imputed', 'fundamental_lag_days': 30,
                    'feature_set': 'full_quant', 'split_policy': 'legacy_v1'}
        defaults = {'lookback_mode': 'bar_native', 'include_missing_flags': False,
                    'non_equity_fallback': 'macro', 'fundamental_lag_days': 45,
                    'feature_set': 'macro', 'split_policy': 'purged_v2'}
        result_mid = self.result['metadata']['data_provenance']['input_manifest_id']
        for key, value in variants.items():
            source_cfg = copy.deepcopy(self.h.cfg)
            if key == 'feature_set': source_cfg['params'][key] = value
            else: source_cfg[key] = value
            if key == 'split_policy': source_cfg['input_manifest_id'] = result_mid
            source = prior.engine.run_backtest(source_cfg, cache=self.cache)
            cfg = {'dataset_id': 'NASDAQ:AAPL', 'strategy': 'PureMLStrategy',
                   'input_manifest_id': source.metadata['data_provenance']['input_manifest_id'],
                   'params': {'model_type': 'logistic_regression', 'n_epochs': 20}}
            for mode in ('history', 'job'):
                with self.subTest(mode=mode, key=key): self.reject_unchanged(mode, cfg)
            cfg[key] = defaults[key]
            for mode in ('history', 'job'):
                with self.subTest(mode=mode, key=key, explicit=True):
                    if key == 'fundamental_lag_days': self.reject_unchanged(mode, cfg)
                    else: self.write(mode, cfg)

    def test_incomplete_job_lifecycle_does_not_require_completed_result_validation(self):
        cfg = {**self.h.cfg, 'input_manifest_id': self.mid}
        for status in ('queued', 'running', 'failed', 'cancelled'):
            self.store.upsert_job(job_id='incomplete', kind='backtest', label='incomplete', status=status,
                                 created_at=1, config=cfg, result=self.result)
            self.assertEqual(self.store.get_job_record('incomplete')['status'], status)

    def test_source_required_calendar_cannot_be_omitted_from_result(self):
        from unittest.mock import patch
        from tv_provider import ProviderError
        with patch.object(self.cache, 'get_or_fetch_economic_calendar', side_effect=ProviderError('unavailable')):
            missing = prior.engine.run_backtest(self.h.cfg, cache=self.cache).to_dict()
        cfg = {**self.h.cfg, 'input_manifest_id': self.result['metadata']['data_provenance']['input_manifest_id']}
        for mode in ('history', 'job'):
            before = tuple(self.store._conn.iterdump())
            with self.subTest(mode=mode), self.assertRaises((ValueError, prior.tv_cache.CacheError)):
                self.write(mode, cfg, missing)
            self.assertEqual(before, tuple(self.store._conn.iterdump()))
        full = {**self.h.cfg, 'params': {**self.h.cfg['params'], 'feature_set': 'full_quant'}}
        source = prior.engine.run_backtest(full, cache=self.cache)
        with patch.object(self.cache, 'get_or_fetch_fundamental_bundle', side_effect=ProviderError('unavailable')):
            missing = prior.engine.run_backtest(full, cache=self.cache).to_dict()
        cfg = {**full, 'input_manifest_id': source.metadata['data_provenance']['input_manifest_id']}
        for mode in ('history', 'job'):
            before = tuple(self.store._conn.iterdump())
            with self.subTest(mode=mode, missing='fundamentals'), self.assertRaises((ValueError, prior.tv_cache.CacheError)):
                self.write(mode, cfg, missing)
            self.assertEqual(before, tuple(self.store._conn.iterdump()))


if __name__ == '__main__': unittest.main()
