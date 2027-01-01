"""Observable feature history, retained auxiliary ownership and provider publication regressions."""
from __future__ import annotations
import copy
from dataclasses import replace
import hashlib
import json
import os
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
import tv_cache


class TestObservableAndPublication(unittest.TestCase):
    def payloads(self, root):
        return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in root.rglob("*") if p.is_file() and (p.suffix == ".parquet" or p.name.endswith(".meta.json"))}

    def gap_pipeline(self, interval):
        calendar = get_market_calendar("XNYS")
        sessions = calendar.expected_sessions("2022-01-03", "2023-12-31")[:300]
        dates = [ts for d in sessions for ts, _ in calendar.expected_bars_in_session(d, interval)]
        rng = np.random.default_rng(19)
        close = 100 * np.exp(np.cumsum(rng.normal(.0002, .003, len(dates))))
        df = pd.DataFrame({"Open": close, "High": close*1.002, "Low": close*.998, "Close": close, "Volume": 100000.}, index=pd.DatetimeIndex(dates))
        cal = prior.support._make_calendar_df("2022-04-07", 11)
        cal["actual"] = [4, 2]*5 + [5]; cal["forecast"] = 3.
        df = df[df.index.strftime("%Y-%m-%d") != "2022-11-10"]
        p = Pipeline(df, feature_set="macro", interval=interval, calendar_id="XNYS", lookback_mode="trading_day_scaled", prediction_horizon_bars=5, calendar_df=cal)
        p.clean_and_prepare(); p.train_test_split_scale(.65)
        return p

    def test_macro_inference_parity_across_missing_target_sessions_and_splits(self):
        for interval in ("1D", "1h"):
            with self.subTest(interval=interval):
                p = self.gap_pipeline(interval)
                def verify(state, positions):
                    actual, rows = p._apply_transform_state(p.clean_df, positions, state, macro_events=p._clean_macro_aligned_events, exchange_dates=p._clean_exchange_dates)
                    expected, infer, _ = p.prepare_inference_features(fitted_state=state)
                    np.testing.assert_array_equal(actual, expected[infer.index.get_indexer(rows.index)])
                verify(p.fitted_transform_state, range(len(p.clean_df)))
                for fold in p.generate_walk_forward_splits(n_folds=3, val_ratio=.15):
                    verify(fold["transform_state"], fold["test_clean_positions"])
                p.train_val_tune_test_split_scale()
                verify(p.fitted_transform_state, range(len(p.clean_df)))

    def test_sequences_and_prior_context_include_unlabelled_observable_rows(self):
        p = self.gap_pipeline("1D")
        state = p.fitted_transform_state
        expected, infer, _ = p.prepare_inference_features(fitted_state=state)
        missing_label = p.df.index[p.df.index.strftime("%Y-%m-%d") == "2022-11-03"][0]
        self.assertNotIn(missing_label, p.clean_df.index)
        self.assertIn(missing_label, infer.index)
        clean_pos = next(i for i, ts in enumerate(p.clean_df.index) if ts > missing_label)
        boundary = infer.index.get_loc(p.clean_df.index[clean_pos])
        context = p.get_prior_scaled_context(clean_pos, 4, state)
        np.testing.assert_array_equal(context, expected[boundary-3:boundary])
        end = infer.index.get_loc(p.clean_df.index[-1]) + 1
        np.testing.assert_array_equal(p.get_prior_scaled_context(len(p.clean_df), 4, state), expected[end-3:end])
        positions = list(range(clean_pos-8, min(clean_pos+7, len(p.clean_df))))
        features, rows = p._apply_transform_state(p.clean_df, positions, state, macro_events=p._clean_macro_aligned_events, exchange_dates=p._clean_exchange_dates)
        y = rows.target.to_numpy()
        sequences, labels = Pipeline.create_sequences(features, y, seq_len=4)
        reference = np.stack([expected[j-3:j+1] for j in infer.index.get_indexer(rows.index)[3:]])
        np.testing.assert_array_equal(sequences, reference)
        np.testing.assert_array_equal(labels, y[3:])
        # Slicing for HPO and conversion in soft-voting members preserve observable coordinates.
        from ensemble_models import _create_member_sequences
        train, *_ = p.train_test_split_scale(.65)
        padded = _create_member_sequences(train, None, 4, None)
        np.testing.assert_array_equal(padded[0], np.repeat(expected[:1], 4, axis=0))
        stale_context = np.full((3, train.shape[1]), 999.)
        np.testing.assert_array_equal(_create_member_sequences(train, None, 4, stale_context), padded)
        permuted = train.copy()
        permuted[:, 0] = permuted[::-1, 0]
        expected_history = expected.copy()
        expected_history[infer.index.get_indexer(p.train_df.index), 0] = np.asarray(permuted)[:, 0]
        perm_windows = _create_member_sequences(permuted, None, 4, None)
        np.testing.assert_array_equal(perm_windows[-1], expected_history[len(train)-4:len(train)])
        np.testing.assert_array_equal(train.history, expected)
        member, _ = _create_member_sequences(features[2:], y[2:], 4, context)
        reference = np.stack([expected[j-3:j+1] for j in infer.index.get_indexer(rows.index)[2:]])
        np.testing.assert_array_equal(member, reference)

    def test_real_model_hpo_and_ensemble_fold_windows_match_observable_inference(self):
        import engine
        original_fit = Pipeline._fit_transform_state
        original_sequences = Pipeline.create_sequences
        states = []
        checked = []
        in_permutation = False
        original_importance = engine.compute_permutation_importance
        def importance(*args, **kwargs):
            nonlocal in_permutation
            in_permutation = True
            try:
                return original_importance(*args, **kwargs)
            finally:
                in_permutation = False
        def record(owner, *args, **kwargs):
            state = original_fit(owner, *args, **kwargs)
            states.append((owner, state))
            return state
        def check(features, targets_1d=None, seq_len=20, prev_features_2d=None):
            self.assertIsNotNone(getattr(features, "history", None))
            actual = original_sequences(features, targets_1d, seq_len, prev_features_2d)
            if in_permutation:
                checked.append(len(features))
                return actual
            for owner, state in reversed(states):
                expected, infer, _ = owner.prepare_inference_features(fitted_state=state)
                if expected.shape == features.history.shape and np.array_equal(expected, features.history):
                    break
            else:
                self.fail("Model sequence coordinates do not match any actual fitted-state inference history")
            selected = np.arange(len(features)) if prev_features_2d is not None else np.arange(seq_len-1, len(features))
            indices = infer.index.get_indexer(owner._observable_df.index[features.positions[selected]])
            windows = []
            for j in indices:
                window = expected[max(0,j-seq_len+1):j+1]
                if len(window) < seq_len:
                    window = np.vstack([np.repeat(expected[:1], seq_len-len(window), axis=0), window])
                windows.append(window)
            np.testing.assert_array_equal(actual[0] if targets_1d is not None else actual, np.stack(windows))
            checked.append(len(windows))
            return actual
        params = {"seq_len":4, "torch_epochs":1, "hidden_dim":4, "n_epochs":5,
                  "ensemble_members":["lstm", "logistic_regression"], "ensemble_weighting":"equal"}
        with patch.object(Pipeline, "_fit_transform_state", record), patch.object(Pipeline, "create_sequences", side_effect=check), patch.object(engine, "compute_permutation_importance", side_effect=importance):
            for model, hpo in (("lstm",False), ("lstm",True), ("voting_ensemble",False)):
                with self.subTest(model=model, hpo=hpo):
                    p = self.gap_pipeline("1D")
                    engine._fit_regime_model_split(ml_pipe=p, strategy_id="PureMLStrategy", model_type=model,
                        feature_set="macro", params=params, eval_threshold=.5, smooth_window=1,
                        train_ratio=.65, val_ratio=.15, enable_hpo=hpo, hpo_budget="quick",
                        hpo_metric="roc_auc", compute_diagnostics=False)
            p = self.gap_pipeline("1D")
            fold = p.generate_walk_forward_splits(n_folds=3, val_ratio=.15)[-1]
            # WFA and CV call this same production fold fitter and ensemble prediction path.
            engine._fit_predict_fold_ml(ml_pipe=p, model_type="voting_ensemble", params=params,
                threshold=.5, smooth_window=1, X_tr=fold["X_train"], y_tr=fold["y_train"],
                X_val=fold["X_val"], y_val=fold["y_val"], X_te=fold["X_test"], y_te=fold["y_test"],
                f_train_df=fold["train_df"], f_test_df=fold["test_df"],
                transform_state=fold["transform_state"], prior_val_context=fold["prior_val_context"],
                prior_test_context=fold["prior_test_context"])
            import walk_forward
            with tempfile.TemporaryDirectory() as td:
                c = prior.support.make_stub_cache(Path(td), {"NASDAQ:AAPL":p.raw_data}, calendar_df=p.calendar_df)
                cfg = {"dataset_id":"NASDAQ:AAPL", "strategy":"PureMLStrategy", "lookback_mode":"trading_day_scaled",
                    "params":{**params, "feature_set":"macro", "model_type":"voting_ensemble"}}
                engine.run_backtest({**cfg, "params":{**cfg["params"], "enable_cv":True, "cv_folds":3}}, cache=c)
                walk_forward.run_walk_forward_analysis({**cfg, "n_folds":3, "train_ratio":.5}, cache=c)
        self.assertGreater(len(checked), 25)

    def test_gc_checks_present_auxiliary_history_and_allows_already_pruned_generations(self):
        df, funds, cal = prior.TestAstraPhase4().inputs()
        for family in ("fundamentals", "calendar"):
            with self.subTest(family=family), tempfile.TemporaryDirectory() as td:
                c = prior.support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df}, fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
                if family == "fundamentals":
                    _, first = c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue")
                    c.provider.fundamentals["NASDAQ:AAPL"]["total_revenue"]["value"] *= 1.1
                    _, latest = c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue", refresh=True)
                    _, wrong = c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_debt")
                    pointer = c._fundamental_meta_path(latest["logical_key"]); directory = c.fundamentals_snapshots_dir
                else:
                    def fetch(y, **kw): return c.get_or_fetch_economic_calendar(("US",), f"{y}-01-01", f"{y}-12-31T23:59:59Z", **kw)[1]["partitions"][0]
                    first = fetch(2018); c.provider.calendar_df["actual"] += 1
                    latest = fetch(2018, refresh=True); wrong = fetch(2019)
                    pointer = c._calendar_meta_path(("US",), 2018, "medium"); directory = c.calendar_snapshots_dir
                prior_path = directory/(first["snapshot_sha256"]+".parquet")
                os.utime(prior_path, (0,0)); original = pointer.read_bytes()
                canary = directory/("d"*64+".parquet");canary.write_bytes(b"aged orphan");os.utime(canary,(0,0))
                bad = json.loads(original); bad["previous_snapshots"][0] = wrong["snapshot_sha256"]; pointer.write_text(json.dumps(bad))
                before = self.payloads(c.cache_root)
                result = c.prune_unreferenced_snapshots(prior.EmptyReferences(), keep_latest_per_key=1, max_age_days=0, dry_run=False)
                self.assertTrue(result["status"].startswith("aborted"), result)
                self.assertEqual(before, self.payloads(c.cache_root))
                pointer.write_bytes(original)
                result = c.prune_unreferenced_snapshots(prior.EmptyReferences(), keep_latest_per_key=1, max_age_days=0, dry_run=False)
                self.assertEqual(result["status"], "ok", result); self.assertTrue(prior_path.exists())
                prior_path.unlink()  # Simulates a generation pruned by an earlier retention policy.
                result = c.prune_unreferenced_snapshots(prior.EmptyReferences(), keep_latest_per_key=1, max_age_days=0, dry_run=False)
                self.assertEqual(result["status"], "ok", result)

    def test_faulted_provider_never_publishes_wrong_identity_or_contents(self):
        for family in ("fundamentals", "calendar"):
            for refresh in (False, True):
                with self.subTest(family=family, refresh=refresh), tempfile.TemporaryDirectory() as td:
                    df, funds, cal = prior.TestAstraPhase4().inputs()
                    foreign = copy.deepcopy(funds)
                    foreign["total_revenue"]["value"] *= 10
                    c = prior.support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df, "NYSE:JPM": df}, fundamentals={"NASDAQ:AAPL": funds,"NYSE:JPM":foreign}, calendar_df=cal)
                    if family == "fundamentals":
                        fetch = lambda **kw: c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue", **kw)
                        method = "get_fundamental"
                        good = c.provider.get_fundamental("NASDAQ:AAPL", "total_revenue")
                        wrong = c.provider.get_fundamental("NYSE:JPM", "total_revenue")
                        rows = good.df.copy();rows["fund_id"] = "total_debt"
                        bad_time = good.df.copy(); bad_time["point_ts_utc"] = "invalid"
                        faults = [wrong, replace(good, fund_id="total_debt"), replace(good, df=rows), replace(good, point_count=len(rows)+1), replace(good, df=bad_time), replace(good, fetched_at_utc="invalid")]
                    else:
                        fetch = lambda **kw: c.get_or_fetch_economic_calendar(("US",), "2018-01-01", "2018-12-31T23:59:59Z", **kw)
                        method = "get_economic_calendar"
                        good = c.provider.get_economic_calendar(("US",), pd.Timestamp("2018-01-01",tz="UTC"), pd.Timestamp("2018-12-31T23:59:59Z"))
                        wrong = c.provider.get_economic_calendar(("US",), pd.Timestamp("2019-01-01",tz="UTC"), pd.Timestamp("2019-12-31T23:59:59Z"))
                        rows = good.df.copy();rows["country"] = "CA"
                        bad_time = good.df.copy(); bad_time["timestamp"] += 1
                        faults = [wrong, replace(good, countries=("CA",)), replace(good, df=rows), replace(good, deduplicated_count=len(rows)+1), replace(good, df=bad_time), replace(good, from_utc="invalid")]
                    if refresh:
                        fetch()
                        if family == "fundamentals": c.provider.fundamentals["NASDAQ:AAPL"]["total_revenue"]["value"] *= 1.01
                        else: c.provider.calendar_df["actual"] += 1
                        fetch(refresh=True)
                    for fault in faults:
                        before = self.payloads(c.cache_root)
                        with patch.object(c.provider, method, return_value=fault):
                            with self.assertRaises((tv_cache.CacheCorruptionError, tv_cache.SnapshotIdentityMismatchError)):
                                fetch(refresh=refresh)
                        self.assertEqual(before, self.payloads(c.cache_root))
                    if refresh:
                        fetch(cache_only=True)
