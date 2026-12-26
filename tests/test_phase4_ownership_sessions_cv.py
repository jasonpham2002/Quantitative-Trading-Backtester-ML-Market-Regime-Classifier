"""Phase 4 ownership, calendar-gap, quarter-identity and CV provenance regressions."""
from __future__ import annotations
import copy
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
import pyarrow as pa
import pyarrow.parquet as pq
sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_astra_regressions as prior
from fundamental_features import reconstruct_quarterly_periods
from preprocessing_pipeline import Pipeline
import engine
import tv_cache


class TestPhase4OwnershipSessionsCv(unittest.TestCase):
    def forged_snapshot(self, directory, frame, identity, currency=None):
        table = pa.Table.from_pandas(frame, preserve_index=False)
        table = table.replace_schema_metadata({**(table.schema.metadata or {}),
            b"quant_aux_identity": json.dumps(identity).encode(),
            b"quant_statement_currency": json.dumps(currency).encode()})
        sink = pa.BufferOutputStream(); pq.write_table(table, sink, compression="zstd")
        content = sink.getvalue().to_pybytes(); sha = hashlib.sha256(content).hexdigest()
        (directory / (sha + ".parquet")).write_bytes(content)
        return sha

    def fingerprints(self, root):
        return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in root.rglob("*") if p.is_file()}

    def test_fundamental_misbound_pointers_reads_replay_and_gc_fail_closed(self):
        df, funds, cal = prior.TestAstraPhase4().inputs()
        with tempfile.TemporaryDirectory() as td:
            c = prior.support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df, "NYSE:JPM": df},
                fundamentals={"NASDAQ:AAPL": funds, "NYSE:JPM": funds}, calendar_df=cal)
            _, revenue = c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue")
            _, debt = c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_debt")
            _, foreign = c.get_or_fetch_fundamental("NYSE:JPM", "total_revenue")
            pointer = c._fundamental_meta_path(revenue["logical_key"])
            original = pointer.read_bytes()
            original_snapshot = c.fundamentals_snapshots_dir / (revenue["snapshot_sha256"] + ".parquet")
            snapshot_bytes = original_snapshot.read_bytes()
            os.utime(original_snapshot, (0, 0))
            canary = c.snapshots_dir / ("b" * 64 + ".parquet"); canary.parent.mkdir(parents=True, exist_ok=True)
            canary.write_bytes(b"aged orphan"); os.utime(canary, (0, 0))
            wrong_rows = pd.read_parquet(c.fundamentals_snapshots_dir / (debt["snapshot_sha256"] + ".parquet"))
            forged_sha = self.forged_snapshot(c.fundamentals_snapshots_dir, wrong_rows, revenue["logical_key"], "USD")
            forged = {**revenue, "snapshot_sha256": forged_sha}
            legacy = pa.BufferOutputStream()
            pq.write_table(pa.Table.from_pandas(wrong_rows, preserve_index=False), legacy)
            legacy_bytes = legacy.getvalue().to_pybytes(); legacy_sha = hashlib.sha256(legacy_bytes).hexdigest()
            (c.fundamentals_snapshots_dir / (legacy_sha + ".parquet")).write_bytes(legacy_bytes)
            unbound = {**debt, "snapshot_sha256": legacy_sha}
            for target in (debt, foreign, forged, unbound):
                for plausible in (False, True):
                    original_snapshot.write_bytes(snapshot_bytes); os.utime(original_snapshot, (0, 0))
                    canary.write_bytes(b"aged orphan"); os.utime(canary, (0, 0))
                    wrong = {**revenue, "snapshot_sha256": target["snapshot_sha256"]}
                    if plausible:
                        wrong.update({k: v for k, v in target.items() if k not in {"logical_key", "canonical_symbol", "fund_id", "role", "period"}})
                    pointer.write_text(json.dumps(wrong))
                    with self.subTest(target=target["role"], plausible=plausible, path="cache"):
                        with self.assertRaises((tv_cache.SnapshotIdentityMismatchError, tv_cache.CacheCorruptionError)):
                            c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue", cache_only=True)
                    with self.subTest(target=target["role"], plausible=plausible, path="pin"):
                        with self.assertRaises((tv_cache.SnapshotIdentityMismatchError, tv_cache.CacheCorruptionError)):
                            c.get_or_fetch_fundamental("NASDAQ:AAPL", "total_revenue", pinned_snapshot_sha256=target["snapshot_sha256"], cache_only=True)
                    with self.subTest(target=target["role"], plausible=plausible, path="gc"):
                        before = self.fingerprints(c.cache_root)
                        result = c.prune_unreferenced_snapshots(ref_provider=prior.EmptyReferences(), max_age_days=0, keep_latest_per_key=0, dry_run=False)
                        self.assertTrue(result["status"].startswith("aborted"), result)
                        self.assertEqual(before, self.fingerprints(c.cache_root))
                        self.assertTrue(original_snapshot.exists() and canary.exists())
            pointer.write_bytes(original)
            valid = c.prune_unreferenced_snapshots(ref_provider=prior.EmptyReferences(), max_age_days=0, keep_latest_per_key=0, dry_run=False)
            self.assertEqual(valid["status"], "ok", valid)
            self.assertFalse(canary.exists())

    def test_calendar_misbound_year_country_importance_and_counts_fail_closed(self):
        df, _, cal = prior.TestAstraPhase4().inputs()
        with tempfile.TemporaryDirectory() as td:
            c = prior.support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df}, calendar_df=cal)
            def fetch(year, countries=("US",), importance="medium", **kwargs):
                return c.get_or_fetch_economic_calendar(countries, f"{year}-01-01", f"{year}-12-31T23:59:59Z", min_importance=importance, **kwargs)
            _, initial = fetch(2018); original_meta = initial["partitions"][0]
            _, other = fetch(2019); other_meta = other["partitions"][0]
            _, high = fetch(2018, importance="high"); high_meta = high["partitions"][0]
            c.provider.calendar_df = cal.assign(country="CA")
            _, country = fetch(2018, countries=("CA",)); country_meta = country["partitions"][0]
            c.provider.calendar_df = cal
            pointer = c._calendar_meta_path(("US",), 2018, "medium"); original = pointer.read_bytes()
            original_snapshot = c.calendar_snapshots_dir / (original_meta["snapshot_sha256"] + ".parquet")
            snapshot_bytes = original_snapshot.read_bytes()
            os.utime(original_snapshot, (0, 0))
            canary = c.snapshots_dir / ("c" * 64 + ".parquet"); canary.parent.mkdir(parents=True, exist_ok=True)
            canary.write_bytes(b"aged orphan"); os.utime(canary, (0, 0))
            wrong_rows = pd.read_parquet(c.calendar_snapshots_dir / (other_meta["snapshot_sha256"] + ".parquet"))
            identity = {"kind": "calendar", "provider": "tradingview", "countries": ["US"], "year": 2018, "min_importance": "medium"}
            forged_sha = self.forged_snapshot(c.calendar_snapshots_dir, wrong_rows, identity)
            forged = {**original_meta, "snapshot_sha256": forged_sha, "event_count": len(wrong_rows)}
            for alternate in (other_meta, high_meta, country_meta, forged):
                for plausible in (False, True):
                    original_snapshot.write_bytes(snapshot_bytes); os.utime(original_snapshot, (0, 0))
                    canary.write_bytes(b"aged orphan"); os.utime(canary, (0, 0))
                    wrong = {**original_meta, "snapshot_sha256": alternate["snapshot_sha256"]}
                    if plausible:
                        wrong["event_count"] = alternate["event_count"]
                    pointer.write_text(json.dumps(wrong))
                    with self.subTest(year=alternate["year"], importance=alternate["min_importance"], plausible=plausible, path="cache"):
                        with self.assertRaises((tv_cache.SnapshotIdentityMismatchError, tv_cache.CacheCorruptionError)):
                            fetch(2018, cache_only=True)
                    with self.subTest(path="pinned", sha=alternate["snapshot_sha256"]):
                        with self.assertRaises((tv_cache.SnapshotIdentityMismatchError, tv_cache.CacheCorruptionError)):
                            fetch(2018, cache_only=True, pinned_year_snapshots={2018: alternate["snapshot_sha256"]})
                    with self.subTest(path="gc", sha=alternate["snapshot_sha256"]):
                        before = self.fingerprints(c.cache_root)
                        result = c.prune_unreferenced_snapshots(ref_provider=prior.EmptyReferences(), max_age_days=0, keep_latest_per_key=0, dry_run=False)
                        self.assertTrue(result["status"].startswith("aborted"), result)
                        self.assertEqual(before, self.fingerprints(c.cache_root))
                        self.assertTrue(original_snapshot.exists() and canary.exists())
            pointer.write_bytes(original)
            original_snapshot.write_bytes(snapshot_bytes)
            # Plausible metadata alone cannot override the actual row count/content.
            wrong = {**original_meta, "event_count": original_meta["event_count"] + 1}
            pointer.write_text(json.dumps(wrong))
            with self.assertRaises((tv_cache.SnapshotIdentityMismatchError, tv_cache.CacheCorruptionError)):
                fetch(2018, cache_only=True)

    def session_data(self, interval):
        df = prior.support.to_session_frame(prior.support._make_daily_ohlcv(220, seed=19), start="2022-01-03")
        if interval == "1h":
            from market_calendar import get_market_calendar
            cal = get_market_calendar("XNYS")
            df.index = pd.DatetimeIndex([cal.expected_bars_in_session(d, "1h")[-1][0] for d in df.index.strftime("%Y-%m-%d")])
        return df

    def pipe(self, df, interval, horizon=5, policy="purged_v2"):
        p = Pipeline(df, ticker="NASDAQ:AAPL", feature_set="extended", interval=interval,
                     calendar_id="XNYS", lookback_mode="trading_day_scaled", prediction_horizon_bars=horizon, split_policy=policy)
        p.generate_features(); p.generate_target()
        return p

    def test_missing_session_does_not_shift_expected_targets_or_lags(self):
        for interval in ("1D", "1h"):
            with self.subTest(interval=interval):
                df = self.session_data(interval)
                base = self.pipe(df, interval)
                missing = df[df.index.strftime("%Y-%m-%d") != "2022-07-06"]
                changed = self.pipe(missing, interval)
                july1 = df.index[df.index.strftime("%Y-%m-%d") == "2022-07-01"][0]
                july11 = df.index[df.index.strftime("%Y-%m-%d") == "2022-07-11"][0]
                self.assertEqual(base._raw_target_ref_ts.loc[july1].strftime("%Y-%m-%d"), "2022-07-11")
                self.assertEqual(base._raw_target_ref_ts.loc[july1], changed._raw_target_ref_ts.loc[july1])
                self.assertEqual(base.df.loc[july11, "ret_5d"], changed.df.loc[july11, "ret_5d"])
                # Daily calculations never generate an OHLCV row or price for the missing session.
                self.assertEqual(list(changed.df.index), list(missing.index))

    def test_missing_target_session_is_unknown_instead_of_borrowing_a_later_price(self):
        for interval in ("1D", "1h"):
            with self.subTest(interval=interval):
                df = self.session_data(interval)
                base = self.pipe(df, interval, horizon=2)
                missing = df[df.index.strftime("%Y-%m-%d") != "2022-07-06"]
                changed = self.pipe(missing, interval, horizon=2)
                july1 = df.index[df.index.strftime("%Y-%m-%d") == "2022-07-01"][0]
                self.assertTrue(np.isfinite(base.df.loc[july1, "target"]))
                self.assertTrue(pd.isna(changed.df.loc[july1, "target"]))
                self.assertTrue(pd.isna(changed._raw_target_ref_ts.loc[july1]))
                legacy = self.pipe(missing, interval, horizon=2, policy="legacy_v1")
                self.assertTrue(np.isfinite(legacy.df.loc[july1, "target"]))
                holiday = df.iloc[[0]].copy(); holiday.index = pd.DatetimeIndex([july1 + pd.Timedelta(days=3)])
                invalid = self.pipe(pd.concat([missing, holiday]).sort_index(), interval, horizon=2)
                self.assertTrue(pd.isna(invalid.df.loc[holiday.index[0], "target"]))

    def test_one_day_sparse_observation_cannot_manufacture_a_fifth_quarter(self):
        df, funds, cal = prior.TestAstraPhase4().inputs(start="2018-01-02")
        dates = pd.to_datetime(["2017-03-31", "2017-06-30", "2017-09-30", "2018-03-31"], utc=True)
        for frame in funds.values():
            frame.drop(frame.index[4:], inplace=True)
            frame["point_ts_utc"] = dates; frame["timestamp"] = dates.as_unit("ns").asi8 // 10**9
        p = prior.TestAstraPhase4().pipeline(df, funds, cal); p.train_test_split_scale()
        self.assertEqual(p.effective_feature_set, "macro")
        forged = copy.deepcopy(funds)
        row = forged["total_revenue"].iloc[[-1]].copy()
        row["point_ts_utc"] = pd.Timestamp("2018-04-01", tz="UTC"); row["timestamp"] = int(pd.Timestamp("2018-04-01", tz="UTC").timestamp())
        forged["total_revenue"] = pd.concat([forged["total_revenue"], row], ignore_index=True)
        p = prior.TestAstraPhase4().pipeline(df, forged, cal); X, *_ = p.train_test_split_scale()
        self.assertEqual(p.effective_feature_set, "macro")
        self.assertEqual(X.shape[1], 18)

    def test_dense_seven_metric_period_markers_are_causal_and_value_independent(self):
        df, sparse, cal = prior.TestAstraPhase4().inputs(start="2018-01-02", fund_start="2017-03-31", quarters=14)
        dense = {}
        for fid, frame in sparse.items():
            start, end = frame.point_ts_utc.iloc[0], frame.point_ts_utc.iloc[-1] + pd.Timedelta(days=60)
            days = pd.date_range(start, end, freq="D")
            source = frame.copy(); source["fiscal_period_id"] = np.arange(len(frame))
            values = pd.merge_asof(pd.DataFrame({"point_ts_utc": days}), source.drop(columns="timestamp"), on="point_ts_utc", direction="backward")
            values["timestamp"] = days.as_unit("ns").asi8 // 10**9
            values.attrs["statement_currency"] = "USD"; dense[fid] = values
        # Revenue intentionally has equal Q2/Q3 values in the source fixture.
        p = prior.TestAstraPhase4().pipeline(df, dense, cal); X, *_ = p.train_test_split_scale()
        self.assertEqual(p.effective_feature_set, "full_quant")
        self.assertEqual(X.shape[1], 24)
        self.assertEqual(p._fund_meta["period_branch"], "dense_step_joint_verified")
        cutoff = p.test_df.index[0]
        mutated = copy.deepcopy(dense)
        for frame in mutated.values():
            frame.loc[frame.point_ts_utc >= cutoff, "fiscal_period_id"] = -77
        p2 = prior.TestAstraPhase4().pipeline(df, mutated, cal); X2, *_ = p2.train_test_split_scale()
        np.testing.assert_array_equal(X, X2)
        self.assertEqual(p.fitted_transform_state["fundamental_eligibility"], p2.fitted_transform_state["fundamental_eligibility"])
        # Actual normalized provider columns have daily raw indices, not invented fiscal markers.
        provider = {k: v.drop(columns="fiscal_period_id").assign(raw_index=np.arange(len(v))) for k, v in dense.items()}
        p3 = prior.TestAstraPhase4().pipeline(df, provider, cal); X3, *_ = p3.train_test_split_scale()
        self.assertEqual(p3.effective_feature_set, "full_quant")
        np.testing.assert_array_equal(X, X3)
        noisy = copy.deepcopy(provider)
        noisy["net_margin"]["value"] = np.arange(len(noisy["net_margin"]), dtype=float)
        p4 = prior.TestAstraPhase4().pipeline(df, noisy, cal); p4.train_test_split_scale()
        self.assertEqual(p4.effective_feature_set, "macro")
        flat = {k: v.assign(value=v.value.iloc[0]) for k, v in provider.items()}
        p5 = prior.TestAstraPhase4().pipeline(df, flat, cal); p5.train_test_split_scale()
        self.assertEqual(p5.effective_feature_set, "macro")

    def test_cv_hpo_diagnostics_manifest_and_offline_replay_record_actual_fold_states(self):
        df, funds, cal = prior.TestAstraPhase4().inputs(start="2020-01-02", fund_start="2020-03-31", quarters=20)
        selected = []; fit = engine._fit_predict_fold_ml
        def capture(**kwargs):
            result = fit(**kwargs); selected.append(result.get("inner_transform_state") or kwargs["transform_state"]); return result
        config = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "params": {
            "model_type": "xgboost", "feature_set": "full_quant", "enable_hpo": True,
            "enable_cv": True, "cv_folds": 3, "hpo_budget": "quick"}}
        with tempfile.TemporaryDirectory() as td:
            c = prior.support.make_stub_cache(Path(td), {"NASDAQ:AAPL": df}, split_frames={"NASDAQ:AAPL": df}, fundamentals={"NASDAQ:AAPL": funds}, calendar_df=cal)
            with patch.object(engine, "_fit_predict_fold_ml", capture):
                result = engine.run_backtest(config, cache=c)
            self.assertEqual([len(s["feature_names"]) for s in selected], [18, 24, 24])
            cv = result.ml_diagnostics["cross_validation"]
            mid = result.metadata["data_provenance"]["input_manifest_id"]
            body = c.read_input_manifest(mid)
            self.assertIn("cross_validation", body["fitted_transforms_summary"])
            saved = body["fitted_transforms_summary"]["cross_validation"]["folds"]
            for fold, state, stored in zip(cv["folds"], selected, saved):
                self.assertEqual(fold["effective_feature_set"], state["effective_feature_set"])
                self.assertEqual(fold["feature_fallback_reason"], state["feature_fallback_reason"])
                self.assertEqual(fold["fitted_transforms_summary"], stored["fitted_transforms_summary"])
                np.testing.assert_array_equal(stored["fitted_transforms_summary"]["mean"], state["mean_"])
                np.testing.assert_array_equal(stored["fitted_transforms_summary"]["std"], state["std_"])
                self.assertEqual(stored["fitted_transforms_summary"]["fundamental_eligibility"], state["fundamental_eligibility"])
            off = tv_cache.MarketDataCache(cache_root=Path(td), provider=None)
            replay = engine.run_backtest({**config, "input_manifest_id": mid}, cache=off)
            self.assertEqual(result.ml_diagnostics["cross_validation"], replay.ml_diagnostics["cross_validation"])
            self.assertEqual(result.metrics, replay.metrics)
