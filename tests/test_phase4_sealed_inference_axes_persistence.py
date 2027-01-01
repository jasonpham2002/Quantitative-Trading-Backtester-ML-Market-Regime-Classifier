"""Regressions for sealed Test boundaries, current-bar inference, sweep axes, manifest versions & persistence."""
from __future__ import annotations

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_phase4_durable_replay_diagnostics as prior
import test_phase4_close_schema_inference as close_schema_mod
from test_intraday_and_calendar import _MultiIntervalFakeResolver, _build_bars_for_spec
from history import PersistenceInvariantError, RunHistoryStore
from jobs import BacktestJobManager
from preprocessing_pipeline import FEATURE_SCHEMA_VERSION, Pipeline
from tv_provider import TradingViewProvider
import engine
import sweep
import tv_cache
import walk_forward


def _write_raw_manifest(cache: tv_cache.MarketDataCache, body: dict) -> str:
    mid = tv_cache._sha256_json(body)
    cache.input_manifests_dir.mkdir(parents=True, exist_ok=True)
    fp = cache.input_manifests_dir / f"{mid}.json"
    fp.write_text(json.dumps({"input_manifest_id": mid, "body": body}, sort_keys=True), encoding="utf-8")
    return mid


class TestPhase4SealedInferenceAxesPersistence(unittest.TestCase):
    def test_rejected_submissions_never_publish_queued_jobs(self):
        from app import create_app
        from fastapi.testclient import TestClient

        with tempfile.TemporaryDirectory() as td:
            store = RunHistoryStore(Path(td) / "jobs.db")
            self.addCleanup(store.close)
            app = create_app(history_store=store, cache_root=Path(td) / "cache")
            manager = app.state.job_manager
            config = {"dataset_id": "LEGACY:SPY_5Y", "strategy": "PureMLStrategy"}
            with TestClient(app, raise_server_exceptions=False) as client, patch.object(manager._executor, "submit") as submit:
                for path, payload in [
                    *((path, {**self.h.cfg, **self.h.axes, "params": {"entry_threshold": 10**400}})
                      for path in ("/api/backtest", "/api/runs", "/api/sweeps", "/api/wfa")),
                    ("/api/runs", {**config, "params": {"cv_folds": 2**63}}),
                    ("/api/stress/monte-carlo", {"seed": 2**63}),
                    ("/api/stress/friction", {"price_series": [
                        {"date": f"2025-01-0{i}", "close": 12, "signal": -(2**63)-1} for i in range(1, 6)
                    ]}),
                ]:
                    with self.subTest(path=path):
                        self.assertEqual(client.post(path, json=payload).status_code, 422)
                        self.assertFalse(manager._jobs)
                with patch.object(store, "upsert_job", side_effect=PersistenceInvariantError("rejected")):
                    with self.assertRaisesRegex(PersistenceInvariantError, "rejected"):
                        manager.submit(config)
                self.assertFalse(manager._jobs)
                self.assertFalse(store.list_jobs())
                submit.assert_not_called()

    def test_r42_executor_rejection_is_terminal(self):
        from app import create_app
        from fastapi.testclient import TestClient

        with tempfile.TemporaryDirectory() as td:
            store = RunHistoryStore(Path(td) / "jobs.db")
            self.addCleanup(store.close)
            app = create_app(history_store=store, cache_root=Path(td) / "cache")
            manager = app.state.job_manager
            with TestClient(app) as client:
                manager.shutdown()
                path = "/api/stress/monte-carlo"
                self.assertEqual(client.post(path, json={"seed": -1}).status_code, 422)
                run_id = client.post(path, json={}).json()["run_id"]
                self.assertEqual(store.get_job_record(run_id)["status"], "failed")
                job = manager._jobs[run_id]
                self.assertEqual(job.status, "failed")
                self.assertEqual(job.events[-1]["type"], "error")

    def test_r42_hybrid_sweep_validity_and_zero_ranking(self):
        with self.assertRaises(ValueError):
            sweep._build_axis_values({"min": -(10**400), "max": 1, "steps": 2}, "x")
        cfg = {**self.h.cfg, "strategy": "MLHybridStrategy",
               "params": {**self.h.cfg["params"], "seq_len": None, "train_ratio": None},
               "x_axis": {"name": "threshold", "min": -0.5, "max": 1.5, "steps": 5},
               "y_axis": {"name": "smooth_window", "min": 0, "max": 2, "steps": 3}}
        scores = iter([(-1, -1)] * 4 + [(0, -1), (0, 0)])
        original = sweep.Backtest.cal_metrics

        def metrics(bt):
            result = original(bt)
            result["Sharpe Ratio"], result["Total returns"] = next(scores)
            return result

        with tempfile.TemporaryDirectory() as td, patch.object(sweep.Backtest, "cal_metrics", metrics):
            result = sweep.run_parameter_sweep(cfg, cache=self.h.cache(Path(td)))
        for cell in result["cells"]:
            self.assertEqual(cell["valid"], 0 <= cell["x_val"] <= 1 and cell["y_val"] >= 1)
        self.assertEqual([(c["sharpe_ratio"], c["total_return"]) for c in result["top_combos"][:2]],
                         [(0, 0), (0, -1)])

    def test_r42_disabled_cv_ignores_inactive_settings(self):
        params = {**self.h.cfg["params"], "enable_cv": False, "cv_folds": None, "cv_purge_gap": []}
        with tempfile.TemporaryDirectory() as td:
            engine.run_backtest({**self.h.cfg, "params": params}, cache=self.h.cache(Path(td)))
        with self.assertRaises(ValueError):
            engine.validate_strategy_params("PureMLStrategy", {**params, "enable_cv": True})

    def test_r43_sequence_defaults_backtest_and_cv(self):
        with self.assertRaises(ValueError):
            engine.validate_strategy_params("PureMLStrategy", {"model_type": "lstm", "seq_len": 0})
        with tempfile.TemporaryDirectory() as td:
            cache = self.h.cache(Path(td))
            for model in ("mlp", "lstm", "voting_ensemble"):
                with self.subTest(model=model):
                    params = {**self.h.cfg["params"], "model_type": model, "seq_len": None,
                              "torch_epochs": 1, "hidden_dim": 4, "tree_n_estimators": 5,
                              "ensemble_members": ["random_forest", "logistic_regression"],
                              "enable_cv": model == "voting_ensemble", "cv_folds": 2}
                    engine.run_backtest({**self.h.cfg, "params": params}, cache=cache)

    def test_r43_pure_sweep_ignores_hybrid_threshold_and_rejects_unsafe_axes(self):
        from schemas import ParameterSweepRequest

        cfg = {**self.h.cfg, **self.h.axes, "params": {**self.h.cfg["params"], "threshold": []}}
        with tempfile.TemporaryDirectory() as td:
            result = sweep.run_parameter_sweep(cfg, cache=self.h.cache(Path(td)))
            self.assertTrue(result["top_combos"])
        for bound in (2**53 + 1, 2**63 - 1, 10**400):
            axis = {"name": "smooth_window", "min": 1, "max": bound, "steps": 2}
            with self.subTest(bound=bound), self.assertRaises(ValueError):
                ParameterSweepRequest(**{**cfg, "x_axis": axis})
            with self.assertRaises(ValueError):
                sweep._build_axis_values(axis, "x")

    def test_r44_list_limits_and_failed_completion(self):
        from app import create_app
        from fastapi.testclient import TestClient

        with tempfile.TemporaryDirectory() as td:
            store = RunHistoryStore(Path(td) / "jobs.db")
            self.addCleanup(store.close)
            app = create_app(history_store=store, cache_root=Path(td) / "cache")
            manager = app.state.job_manager
            with TestClient(app) as client:
                for path in ("/api/jobs", "/api/history"):
                    for limit in (0, 2**63, 10**400):
                        self.assertEqual(client.get(path, params={"limit": limit}).status_code, 422)
                with patch.object(manager._executor, "submit"):
                    rid = manager.submit({}, kind="monte_carlo")
                with patch("jobs.run_monte_carlo", return_value={"bad": 2**63}):
                    manager._execute(rid)
                self.assertEqual(manager.get_job(rid)["status"], "failed")
                self.assertIsNone(manager.get_job(rid)["result"])
                self.assertFalse(manager._jobs[rid].committed)
                self.assertIsNone(store.get_job_record(rid)["result"])

                def cancel_then_reject(fn, job_id):
                    manager.cancel(job_id)
                    raise RuntimeError("shutdown")

                with patch.object(manager._executor, "submit", side_effect=cancel_then_reject):
                    cancelled = manager.submit({}, kind="monte_carlo")
                self.assertEqual(store.get_job_record(cancelled)["status"], "cancelled")

    def test_r44_one_bar_and_tuned_sequences(self):
        with tempfile.TemporaryDirectory() as td:
            cache = self.h.cache(Path(td))
            params = {**self.h.cfg["params"], "seq_len": 1, "torch_epochs": 1, "hidden_dim": 4,
                      "ensemble_members": ["lstm", "logistic_regression"]}
            for model in ("lstm", "voting_ensemble"):
                engine.run_backtest({**self.h.cfg, "params": {**params, "model_type": model}}, cache=cache)
            tuned = {**params, "model_type": "lstm", "enable_hpo": True, "seq_len": 999}
            result = walk_forward.run_walk_forward_analysis(
                {**self.h.cfg, "params": tuned, "n_folds": 3, "train_ratio": 0.5}, cache=cache)
            self.assertTrue(all(f["hpo_applied"] for f in result["folds"]))

    def test_r44_inactive_ratios_and_number_axes(self):
        from schemas import ParameterSweepRequest

        tuned = {"model_type": "xgboost", "enable_hpo": True, "train_ratio": None, "val_ratio": None}
        effective = engine.resolve_effective_ml_params("PureMLStrategy", tuned)
        self.assertEqual((effective["train_ratio"], effective["val_ratio"]), (0.55, 0.12))
        for kind in ("backtest", "sweep"):
            engine.validate_strategy_params("PureMLStrategy", {**self.h.cfg["params"], "val_ratio": None},
                                            kind=kind, sweep_eval_split="test")
        with self.assertRaises(ValueError):
            ParameterSweepRequest(**{**self.h.cfg, **self.h.axes, "x_axis": {**self.h.axes["x_axis"], "max": 2**63}})
        with self.assertRaises(ValueError):
            sweep._build_axis_values({"name": "smooth_window", "min": -(2**52), "max": 2**52, "steps": 3}, "x")

    def test_r45_running_cancel_race_preserves_terminal_status(self) -> None:
        import threading
        import time

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cache = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "jobs.db")
            self.addCleanup(store.close)

            # 1. Direct upsert monotonicity: stale queued/running never overwrite failed/cancelled;
            # completed -> non-completed still raises PersistenceInvariantError.
            store.upsert_job(job_id="term_c", kind="monte_carlo", label="c", status="cancelled",
                             created_at=1.0, finished_at=2.0, error="Cancelled by user.")
            for stale_st in ("queued", "running"):
                store.upsert_job(job_id="term_c", kind="monte_carlo", label="c", status=stale_st,
                                 created_at=1.0, message="Cancelling...")
                rec = store.get_job_record("term_c")
                self.assertEqual(rec["status"], "cancelled")
                self.assertEqual(rec["finished_at"], 2.0)
                self.assertEqual(rec["error"], "Cancelled by user.")

            store.upsert_job(job_id="term_f", kind="monte_carlo", label="f", status="failed",
                             created_at=1.0, finished_at=3.0, error="boom")
            for stale_st in ("queued", "running"):
                store.upsert_job(job_id="term_f", kind="monte_carlo", label="f", status=stale_st,
                                 created_at=1.0, message="late")
                rec = store.get_job_record("term_f")
                self.assertEqual(rec["status"], "failed")
                self.assertEqual(rec["finished_at"], 3.0)
                self.assertEqual(rec["error"], "boom")

            store.upsert_job(job_id="term_done", kind="monte_carlo", label="d", status="completed",
                             created_at=1.0, finished_at=4.0)
            for bad_st in ("running", "cancelled", "failed"):
                with self.subTest(bad_completed_downgrade=bad_st), self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="term_done", kind="monte_carlo", label="d", status=bad_st, created_at=1.0)
                self.assertEqual(store.get_job_record("term_done")["status"], "completed")

            # 2. Deterministic running-job cancel() vs worker cancellation race for BOTH monte_carlo and PureMLStrategy
            orig_upsert = store.upsert_job
            for kind, cfg in (
                ("monte_carlo", {"seed": 7}),
                ("backtest", {**self.h.cfg, "save_to_history": False}),
            ):
                with self.subTest(race_kind=kind):
                    started_ev = threading.Event()
                    delay_entered = threading.Event()
                    release_cancel_write = threading.Event()
                    delayed_once = {"flag": False}

                    def delayed_upsert(**kwargs):
                        if (
                            not delayed_once["flag"]
                            and kwargs.get("status") == "running"
                            and kwargs.get("message") == "Cancelling..."
                        ):
                            delayed_once["flag"] = True
                            delay_entered.set()
                            release_cancel_write.wait(timeout=10.0)
                        return orig_upsert(**kwargs)

                    def fake_runner(_cfg, progress_cb=None, cancel_event=None, cache=None):
                        started_ev.set()
                        assert cancel_event is not None and cancel_event.wait(timeout=10.0)
                        raise engine.JobCancelledError("Cancelled by user.")

                    jm = BacktestJobManager(max_workers=2, history_store=store, cache=cache)
                    global_events: list[dict] = []

                    class _SyncLoop:
                        def call_soon_threadsafe(self, fn, *args):
                            return fn(*args)

                    class _ListQueue:
                        def put_nowait(self, item):
                            global_events.append(item)

                    jm._global_subscribers.append((_SyncLoop(), _ListQueue()))
                    try:
                        with (
                            patch.object(store, "upsert_job", side_effect=delayed_upsert),
                            patch("jobs.run_monte_carlo", side_effect=fake_runner),
                            patch("jobs.run_backtest", side_effect=fake_runner),
                        ):
                            rid = jm.submit(cfg, kind=kind)
                            self.assertTrue(started_ev.wait(timeout=10.0))
                            cancel_out: dict = {}

                            def do_cancel():
                                cancel_out["res"] = jm.cancel(rid)

                            t = threading.Thread(target=do_cancel)
                            t.start()
                            self.assertTrue(delay_entered.wait(timeout=10.0))
                            deadline = time.monotonic() + 10.0
                            while time.monotonic() < deadline:
                                db_rec = store.get_job_record(rid)
                                if db_rec and db_rec["status"] == "cancelled":
                                    break
                                threading.Event().wait(0.01)
                            self.assertEqual(store.get_job_record(rid)["status"], "cancelled")
                            release_cancel_write.set()
                            t.join(timeout=10.0)
                            self.assertFalse(t.is_alive())
                            self.assertTrue(cancel_out["res"]["cancel_accepted"])
                            self.assertEqual(cancel_out["res"]["status"], "cancelled")
                            self.assertEqual(cancel_out["res"]["message"], "Cancelled by user.")
                            self.assertEqual(jm.get_job(rid)["status"], "cancelled")
                            final_db = store.get_job_record(rid)
                            self.assertEqual(final_db["status"], "cancelled")
                            self.assertIsNotNone(final_db["finished_at"])
                            self.assertEqual(final_db["error"], "Cancelled by user.")
                            job_ev_statuses = [
                                ev["job"]["status"]
                                for ev in global_events
                                if ev.get("type") == "job_update" and ev.get("job", {}).get("job_id") == rid
                            ]
                            self.assertIn("cancelled", job_ev_statuses)
                            self.assertEqual(job_ev_statuses[-1], "cancelled")
                            first_cancel_idx = job_ev_statuses.index("cancelled")
                            self.assertTrue(
                                all(st == "cancelled" for st in job_ev_statuses[first_cancel_idx:]),
                                f"Unexpected post-cancel global SSE events: {job_ev_statuses}",
                            )
                    finally:
                        jm.shutdown(wait=True)

    def test_r45_ml_diagnostics_classification_and_disclosures_validation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                base_res = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                bad_mutations = (
                    ("cls_none", lambda r: r["ml_diagnostics"].__setitem__("classification", None)),
                    ("pit_str", lambda r: r["ml_diagnostics"].__setitem__("pit_disclosures", "bad")),
                    ("f1_str", lambda r: r["ml_diagnostics"]["classification"].__setitem__("f1_score", "bad")),
                    ("acc_none", lambda r: r["ml_diagnostics"]["classification"].__setitem__("accuracy", None)),
                    ("cm_none", lambda r: r["ml_diagnostics"].__setitem__("confusion_matrix", None)),
                    ("pit_int_item", lambda r: r["ml_diagnostics"].__setitem__("pit_disclosures", [123])),
                )
                for label, mut in bad_mutations:
                    bad = copy.deepcopy(base_res)
                    mut(bad)
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_r45_{label}", self.h.cfg, bad, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(
                                job_id=f"bad_r45_{label}", kind="backtest", label=label, status="completed",
                                created_at=1.0, config=self.h.cfg, result=bad, cache=c,
                            )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # Positive control: nullable / omitted pit_disclosures remains valid (pre-Phase 4 format)
                pit_none = copy.deepcopy(base_res)
                pit_none["ml_diagnostics"]["pit_disclosures"] = None
                store.save_run("ok_r45_pit_none", self.h.cfg, pit_none, cache=c)
                store.upsert_job(
                    job_id="ok_r45_pit_none", kind="backtest", label="pit_none", status="completed",
                    created_at=2.0, config=self.h.cfg, result=pit_none, cache=c,
                )
                pit_pop = copy.deepcopy(base_res)
                pit_pop["ml_diagnostics"].pop("pit_disclosures", None)
                store.save_run("ok_r45_pit_pop", self.h.cfg, pit_pop, cache=c)
                store.upsert_job(
                    job_id="ok_r45_pit_pop", kind="backtest", label="pit_pop", status="completed",
                    created_at=3.0, config=self.h.cfg, result=pit_pop, cache=c,
                )
            finally:
                store.close()

    def test_r45_long_seq_val_ctx_active_ratios_and_wfa_hpo_fallback(self) -> None:
        from app import create_app
        from fastapi.testclient import TestClient

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            df_full, funds_full, cal_full = prior.prior.TestAstraPhase4().inputs()
            cache = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. purged_v2 WFA with seq_len=65 (> 60-row precomputed prior_val_context cap)
                # must use contiguous prior rows across the purge gap, never X_tr.
                orig_create_seq = Pipeline.create_sequences
                for model in ("lstm", "voting_ensemble"):
                    with self.subTest(long_seq_model=model):
                        captured_val_ctxs: list[tuple[np.ndarray, np.ndarray | None]] = []

                        def spy_create_seq(X_arr, y_arr, seq_len=20, prev_features_2d=None):
                            if prev_features_2d is not None and seq_len == 65:
                                captured_val_ctxs.append((np.asarray(X_arr), np.asarray(prev_features_2d)))
                            return orig_create_seq(X_arr, y_arr, seq_len=seq_len, prev_features_2d=prev_features_2d)

                        wfa_cfg = {
                            **self.h.cfg,
                            "mode": "expanding",
                            "n_folds": 3,
                            "train_ratio": 0.5,
                            "split_policy": "purged_v2",
                            "params": {
                                **self.h.cfg["params"],
                                "model_type": model,
                                "seq_len": 65,
                                "torch_epochs": 1,
                                "hidden_dim": 4,
                                "ensemble_members": ["lstm", "logistic_regression"],
                            },
                        }
                        # Build reference Pipeline splits to verify exact contiguous prior rows
                        ref_pipe = Pipeline(
                            df_full.copy(),
                            ticker="NASDAQ:AAPL",
                            feature_set=self.h.cfg["params"]["feature_set"],
                            calendar_id="XNYS",
                            calendar_df=cal_full,
                            fundamental_series=funds_full,
                            split_adjusted_close=df_full["Close"],
                            trading_currency="USD",
                            statement_currency="USD",
                        )
                        ref_pipe.generate_features()
                        ref_pipe.generate_target(horizon=5)
                        ref_pipe.clean_and_prepare()
                        ref_folds = ref_pipe.generate_walk_forward_splits(
                            n_folds=3, mode="expanding", min_train_ratio=0.5, val_ratio=0.15, split_policy="purged_v2"
                        )
                        with patch.object(Pipeline, "create_sequences", side_effect=spy_create_seq):
                            walk_forward.run_walk_forward_analysis(wfa_cfg, cache=cache)
                        # Verify at least one validation call (matching fold X_val) used true 64-row contiguous context
                        val_matches = 0
                        for x_arr, prev_ctx in captured_val_ctxs:
                            for rf in ref_folds:
                                if rf["X_val"] is not None and x_arr.shape == rf["X_val"].shape and np.allclose(x_arr, rf["X_val"]):
                                    true_ctx = ref_pipe.get_prior_scaled_context(rf["val_start_pos"], 65, rf["transform_state"])
                                    self.assertGreaterEqual(len(prev_ctx), 64)
                                    self.assertNotEqual(len(prev_ctx), len(rf["X_train"]))
                                    np.testing.assert_allclose(prev_ctx[-64:], true_ctx[-64:])
                                    val_matches += 1
                                    break
                        self.assertGreaterEqual(val_matches, len(ref_folds))

                # 2. Active split ratio validation parity across engine & HTTP enqueue endpoints
                app = create_app(history_store=store, cache=cache)
                jm = app.state.job_manager
                with TestClient(app) as client, patch.object(jm._executor, "submit") as submit_mock:
                    for bad_ratio_params in (
                        {"model_type": "xgboost", "train_ratio": 0.80, "val_ratio": 0.40},
                        {"model_type": "logistic_regression", "train_ratio": 0.0},
                        {"model_type": "logistic_regression", "train_ratio": 1.0},
                        {"model_type": "xgboost", "train_ratio": 0.65, "val_ratio": 0.0},
                    ):
                        with self.subTest(bad_ratio=bad_ratio_params):
                            with self.assertRaises(ValueError):
                                engine.resolve_effective_ml_params("PureMLStrategy", bad_ratio_params, kind="backtest")
                            with self.assertRaises(ValueError):
                                engine.validate_strategy_params("PureMLStrategy", bad_ratio_params, kind="backtest")
                            run_cfg = {**self.h.cfg, "params": {**self.h.cfg["params"], **bad_ratio_params}}
                            self.assertEqual(client.post("/api/runs", json=run_cfg).status_code, 422)
                            sw_cfg = {**run_cfg, **self.h.axes, "sweep_eval_split": "test"}
                            self.assertEqual(client.post("/api/sweeps", json=sw_cfg).status_code, 422)
                    submit_mock.assert_not_called()
                    self.assertFalse(jm._jobs)
                    ok_eff = engine.resolve_effective_ml_params(
                        "PureMLStrategy", {"model_type": "xgboost", "train_ratio": 0.80, "val_ratio": 0.15}
                    )
                    self.assertEqual((ok_eff["train_ratio"], ok_eff["val_ratio"]), (0.65, 0.15))

                # 3. Short-fold WFA HPO fallback accepts None optional non-HPO params cleanly (no TypeError)
                df_180 = df_full.iloc[:180].copy()
                c_180 = prior.prior.support.make_stub_cache(
                    root / "cache_180",
                    {"NASDAQ:AAPL": df_180},
                    calendar_df=cal_full,
                    fundamentals={"NASDAQ:AAPL": funds_full},
                )
                for idx, fb_params in enumerate((
                    {"model_type": "mlp", "enable_hpo": True, "hidden_dim": None, "torch_epochs": 1},
                    {"model_type": "xgboost", "enable_hpo": True, "tree_max_depth": None},
                )):
                    with self.subTest(wfa_hpo_fallback=fb_params["model_type"]):
                        fb_cfg = {
                            "dataset_id": "NASDAQ:AAPL",
                            "strategy": "PureMLStrategy",
                            "adjustment": "splits",
                            "n_folds": 3,
                            "train_ratio": 0.45,
                            "params": {"feature_set": "basic", **fb_params},
                        }
                        fb_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(fb_cfg, cache=c_180)))
                        self.assertTrue(all(f["hpo_applied"] is False for f in fb_res["folds"]))
                        store.upsert_job(
                            job_id=f"ok_r45_fb_{idx}", kind="wfa", label=fb_params["model_type"],
                            status="completed", created_at=10.0 + idx, config=fb_cfg, result=fb_res, cache=c_180,
                        )
                        self.assertEqual(store.get_job_record(f"ok_r45_fb_{idx}")["status"], "completed")

                # 4. DB integrity reference accepts documented absent idle WAL sidecars only (disposable fake_repo)
                import hashlib
                repo_root = Path(__file__).resolve().parent.parent
                sys.path.insert(0, str(repo_root / "scripts"))
                import phase0_readiness
                fake_repo = root / "fake_repo"
                (fake_repo / "docs" / "tradingview-rs").mkdir(parents=True, exist_ok=True)
                p0_path = repo_root / "docs" / "tradingview-rs" / "phase-0-evidence.json"
                real_ref = json.loads(
                    (repo_root / "docs" / "tradingview-rs" / "phase-2-db-integrity-reference.json").read_text(encoding="utf-8")
                )
                fake_ref = copy.deepcopy(real_ref)
                fake_prot = copy.deepcopy(json.loads(p0_path.read_text(encoding="utf-8"))["protected_files_pre_phase0"])

                def _write_syn(rel_path: str, payload: bytes) -> dict:
                    fp = fake_repo / rel_path
                    fp.parent.mkdir(parents=True, exist_ok=True)
                    fp.write_bytes(payload)
                    return {"bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}

                for rel in sorted(fake_ref["untouched_protected_files_8"]):
                    meta = _write_syn(rel, f"untouched:{rel}".encode("utf-8"))
                    fake_ref["untouched_protected_files_8"][rel] = meta
                    fake_prot[rel] = {"size_bytes": meta["bytes"], "sha256": meta["sha256"]}
                for rel in sorted(fake_ref["retained_backup_identities"]):
                    fake_ref["retained_backup_identities"][rel] = _write_syn(rel, f"bak:{rel}".encode("utf-8"))
                db_meta = _write_syn("data/runs.db", b"sqlite-accepted-db")
                fake_ref["accepted_post_migration_identities"]["data/runs.db"] = db_meta
                wal_empty_sha = hashlib.sha256(b"").hexdigest()
                shm_bytes = b"shm" * 8
                shm_meta = {"bytes": len(shm_bytes), "sha256": hashlib.sha256(shm_bytes).hexdigest()}
                fake_ref["accepted_post_migration_identities"]["data/runs.db-wal"] = {"bytes": 0, "sha256": wal_empty_sha}
                fake_ref["accepted_post_migration_identities"]["data/runs.db-shm"] = shm_meta
                fake_ref_p = fake_repo / "docs" / "tradingview-rs" / "phase-2-db-integrity-reference.json"

                # (a) Valid clean-close note with absent idle sidecars -> PASS
                fake_ref_p.write_text(json.dumps(fake_ref), encoding="utf-8")
                ok_a, probs_a, _ = phase0_readiness.validate_accepted_db_integrity_reference(
                    fake_ref_p, fake_prot, fake_repo
                )
                self.assertTrue(ok_a, probs_a)

                # (b) Broadened allowed_absent_sidecar_paths -> FAIL
                ref_b = copy.deepcopy(fake_ref)
                ref_b["wal_sidecar_clean_close_note"]["allowed_absent_sidecar_paths"] = ["data/runs.db"]
                fake_ref_p.write_text(json.dumps(ref_b), encoding="utf-8")
                ok_b, probs_b, _ = phase0_readiness.validate_accepted_db_integrity_reference(
                    fake_ref_p, fake_prot, fake_repo
                )
                self.assertFalse(ok_b)
                self.assertTrue(any("allowed_absent_sidecar_paths" in m for m in probs_b), probs_b)

                # (c) allow_absent_idle_wal_sidecars=False with absent sidecars -> FAIL
                ref_c = copy.deepcopy(fake_ref)
                ref_c["wal_sidecar_clean_close_note"]["allow_absent_idle_wal_sidecars"] = False
                fake_ref_p.write_text(json.dumps(ref_c), encoding="utf-8")
                ok_c, probs_c, _ = phase0_readiness.validate_accepted_db_integrity_reference(
                    fake_ref_p, fake_prot, fake_repo
                )
                self.assertFalse(ok_c)
                self.assertTrue(any("data/runs.db-wal" in m for m in probs_c), probs_c)

                # (d) Dirty/modified data/runs.db-wal present on disk -> FAIL
                fake_ref_p.write_text(json.dumps(fake_ref), encoding="utf-8")
                (fake_repo / "data" / "runs.db-wal").write_bytes(b"dirty-wal")
                ok_d, probs_d, _ = phase0_readiness.validate_accepted_db_integrity_reference(
                    fake_ref_p, fake_prot, fake_repo
                )
                self.assertFalse(ok_d)
                self.assertTrue(any("data/runs.db-wal" in m for m in probs_d), probs_d)
                (fake_repo / "data" / "runs.db-wal").unlink()

                # (e) Missing data/runs.db even when allow_absent_idle_wal_sidecars=True -> FAIL
                (fake_repo / "data" / "runs.db").unlink()
                ok_e, probs_e, _ = phase0_readiness.validate_accepted_db_integrity_reference(
                    fake_ref_p, fake_prot, fake_repo
                )
                self.assertFalse(ok_e)
                self.assertTrue(any("data/runs.db" in m for m in probs_e), probs_e)
            finally:
                store.close()

    def test_r46_hpo_and_cv_diagnostics_persistence_validation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                cv_cfg = {
                    **self.h.cfg,
                    "params": {**self.h.cfg["params"], "enable_cv": True, "cv_folds": 2},
                }
                cv_res = json.loads(json.dumps(engine.run_backtest(cv_cfg, cache=c).to_dict()))
                hpo_cfg = {
                    **self.h.cfg,
                    "params": {**self.h.cfg["params"], "model_type": "xgboost", "enable_hpo": True},
                }
                hpo_res = json.loads(json.dumps(engine.run_backtest(hpo_cfg, cache=c).to_dict()))

                # Positive controls: unmodified genuine CV and HPO results persist cleanly on both paths
                store.save_run("ok_r46_cv", cv_cfg, cv_res, cache=c)
                store.upsert_job(
                    job_id="ok_r46_cv", kind="backtest", label="cv", status="completed",
                    created_at=1.0, config=cv_cfg, result=cv_res, cache=c,
                )
                store.save_run("ok_r46_hpo", hpo_cfg, hpo_res, cache=c)
                store.upsert_job(
                    job_id="ok_r46_hpo", kind="backtest", label="hpo", status="completed",
                    created_at=2.0, config=hpo_cfg, result=hpo_res, cache=c,
                )

                cv_mutations = (
                    ("cv_summary_none", lambda r: r["ml_diagnostics"]["cross_validation"].__setitem__("summary", None)),
                    ("cv_summary_incomplete", lambda r: r["ml_diagnostics"]["cross_validation"].__setitem__(
                        "summary", {"accuracy": {"mean": 0.5, "std": 0.1}}
                    )),
                    ("cv_summary_std_str", lambda r: r["ml_diagnostics"]["cross_validation"]["summary"]["sharpe_ratio"].__setitem__("std", "bad")),
                    ("cv_folds_none", lambda r: r["ml_diagnostics"]["cross_validation"].__setitem__("folds", None)),
                    ("cv_fold_train_start_none", lambda r: r["ml_diagnostics"]["cross_validation"]["folds"][0].__setitem__("train_start", None)),
                    ("cv_fold_sharpe_str", lambda r: r["ml_diagnostics"]["cross_validation"]["folds"][0].__setitem__("sharpe_ratio", "bad")),
                )
                for label, mut in cv_mutations:
                    bad = copy.deepcopy(cv_res)
                    mut(bad)
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_r46_{label}", cv_cfg, bad, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(
                                job_id=f"bad_r46_{label}", kind="backtest", label=label, status="completed",
                                created_at=3.0, config=cv_cfg, result=bad, cache=c,
                            )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                hpo_mutations = (
                    ("hpo_best_score_none", lambda r: r["ml_diagnostics"]["hpo"].__setitem__("best_score", None)),
                    ("hpo_trials_none", lambda r: r["ml_diagnostics"]["hpo"].__setitem__("trials", None)),
                    ("hpo_both_none", lambda r: r["ml_diagnostics"]["hpo"].update({"best_score": None, "trials": None})),
                    ("hpo_trials_empty", lambda r: r["ml_diagnostics"]["hpo"].__setitem__("trials", [])),
                    ("hpo_trial_auc_str", lambda r: r["ml_diagnostics"]["hpo"]["trials"][0].__setitem__("tune_roc_auc", "bad")),
                )
                for label, mut in hpo_mutations:
                    bad = copy.deepcopy(hpo_res)
                    mut(bad)
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_r46_{label}", hpo_cfg, bad, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(
                                job_id=f"bad_r46_{label}", kind="backtest", label=label, status="completed",
                                created_at=4.0, config=hpo_cfg, result=bad, cache=c,
                            )
                    self.assertEqual(before, tuple(store._conn.iterdump()))
            finally:
                store.close()

    def test_r47_cancel_atomic_return_and_eviction_fallback(self) -> None:
        import threading
        import time

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cache = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "jobs.db")
            self.addCleanup(store.close)

            for evict_after_cancel in (False, True):
                with self.subTest(evict_after_cancel=evict_after_cancel):
                    started_ev = threading.Event()
                    post_persist_entered = threading.Event()
                    release_after_finish = threading.Event()
                    paused_once = {"flag": False}

                    jm = BacktestJobManager(max_workers=2, history_store=store, cache=cache)
                    orig_persist = jm._persist_job
                    orig_broadcast_locked = jm._broadcast_global_locked
                    broadcasts: list[tuple[str, str, str]] = []
                    cancelled_broadcast_ev = threading.Event()

                    def spy_broadcast_locked(event_type, summary):
                        st = summary.get("status", "")
                        broadcasts.append((event_type, st, summary.get("message", "")))
                        res = orig_broadcast_locked(event_type, summary)
                        if st == "cancelled":
                            cancelled_broadcast_ev.set()
                        return res

                    def pause_after_persist(job, include_result=False):
                        res = orig_persist(job, include_result=include_result)
                        if not paused_once["flag"] and job.status == "running" and job.message == "Cancelling...":
                            paused_once["flag"] = True
                            post_persist_entered.set()
                            release_after_finish.wait(timeout=10.0)
                        return res

                    def fake_runner(_cfg, progress_cb=None, cancel_event=None, cache=None):
                        started_ev.set()
                        assert cancel_event is not None and cancel_event.wait(timeout=10.0)
                        raise engine.JobCancelledError("Cancelled by user.")

                    try:
                        with (
                            patch.object(jm, "_persist_job", side_effect=pause_after_persist),
                            patch.object(jm, "_broadcast_global_locked", side_effect=spy_broadcast_locked),
                            patch("jobs.run_monte_carlo", side_effect=fake_runner),
                        ):
                            rid = jm.submit({"seed": 11}, kind="monte_carlo")
                            self.assertTrue(started_ev.wait(timeout=10.0))
                            cancel_out: dict = {}

                            def do_cancel():
                                cancel_out["res"] = jm.cancel(rid)

                            t = threading.Thread(target=do_cancel)
                            t.start()
                            self.assertTrue(post_persist_entered.wait(timeout=10.0))
                            deadline = time.monotonic() + 10.0
                            while time.monotonic() < deadline:
                                db_rec = store.get_job_record(rid)
                                if db_rec and db_rec["status"] == "cancelled":
                                    break
                                threading.Event().wait(0.01)
                            self.assertEqual(store.get_job_record(rid)["status"], "cancelled")
                            self.assertTrue(cancelled_broadcast_ev.wait(timeout=10.0))
                            if evict_after_cancel:
                                with jm._lock:
                                    jm._jobs.pop(rid, None)
                            release_after_finish.set()
                            t.join(timeout=10.0)
                            self.assertFalse(t.is_alive())
                            self.assertTrue(cancel_out["res"]["cancel_accepted"])
                            self.assertEqual(cancel_out["res"]["status"], "cancelled")
                            self.assertEqual(cancel_out["res"]["message"], "Cancelled by user.")
                            statuses = [b[1] for b in broadcasts]
                            self.assertIn("cancelled", statuses)
                            first_cancel = statuses.index("cancelled")
                            self.assertTrue(
                                all(st == "cancelled" for st in statuses[first_cancel:]),
                                f"Unexpected post-cancel broadcasts: {broadcasts}",
                            )
                    finally:
                        jm.shutdown(wait=True)

    def test_r48_frontend_job_state_merge_and_app_wiring(self) -> None:
        import subprocess

        repo_root = Path(__file__).resolve().parent.parent
        util_path = repo_root / "web" / "frontend" / "src" / "utils" / "jobState.ts"
        app_text = (repo_root / "web" / "frontend" / "src" / "App.tsx").read_text(encoding="utf-8")
        self.assertIn("setJobs((prev) => mergeJobList(prev, snap))", app_text)
        self.assertIn("setJobs((prev) => mergeJobList(prev, jobList))", app_text)
        self.assertNotIn("setJobs(snap)", app_text)
        self.assertNotIn("setJobs(jobList)", app_text)

        script = f"""
import assert from "node:assert/strict";
import {{ mergeJobList, mergeJobSummary, mergeJobUpdate }} from {json.dumps(util_path.as_uri())};

const mk = (id, status, created_at, msg = "") => ({{
  job_id: id, run_id: id, kind: "backtest", label: id, status, created_at,
  started_at: created_at, finished_at: null, progress_pct: 50, message: msg, error: null,
}});

// mergeJobSummary: block terminal -> non-terminal, allow non-terminal -> terminal
for (const term of ["cancelled", "completed", "failed"]) {{
  const kept = mergeJobSummary(mk("j1", term, 10, "done"), mk("j1", "running", 10, "Cancelling..."));
  assert.equal(kept.status, term);
  assert.equal(kept.message, "done");
  const upgraded = mergeJobSummary(mk("j1", "running", 10, "run"), mk("j1", term, 10, "term"));
  assert.equal(upgraded.status, term);
}}

// mergeJobUpdate: stale individual event cannot revert terminal job
const updOut = mergeJobUpdate([mk("a", "cancelled", 20, "Cancelled by user.")], mk("a", "running", 20, "Cancelling..."));
assert.equal(updOut[0].status, "cancelled");
assert.equal(updOut[0].message, "Cancelled by user.");

// Delayed SSE jobs_snapshot preserves terminal statuses
const prev = [
  mk("c", "cancelled", 30, "Cancelled by user."),
  mk("d", "completed", 20, "Complete"),
  mk("f", "failed", 10, "boom"),
];
const staleSnap = [
  mk("c", "running", 30, "Cancelling..."),
  mk("d", "queued", 20, "Queued"),
  mk("f", "running", 10, "Running"),
];
const snapOut = mergeJobList(prev, staleSnap);
assert.deepEqual(snapOut.map((j) => [j.job_id, j.status]), [["c", "cancelled"], ["d", "completed"], ["f", "failed"]]);

// Delayed init getJobs(40) preserves already-cancelled job AND newer SSE job missing from init, sorted desc & bounded
const prevInit = [mk("new", "running", 50, "Running"), mk("c", "cancelled", 30, "Cancelled by user.")];
const staleInit = [mk("c", "running", 30, "Running"), mk("old", "completed", 10, "Complete")];
const initOut = mergeJobList(prevInit, staleInit, 2);
assert.deepEqual(initOut.map((j) => [j.job_id, j.status]), [["new", "running"], ["c", "cancelled"]]);
console.log("R48_JOB_STATE_OK");
"""
        proc = subprocess.run(["node", "--input-type=module", "-e", script], capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 0, proc.stderr or proc.stdout)
        self.assertIn("R48_JOB_STATE_OK", proc.stdout)

    def setUp(self) -> None:
        self.h = prior.TestDurableReplayDiagnostics()

    def _make_cache_pair(self, root: Path, mutate_fn):
        df, funds, cal = prior.prior.TestAstraPhase4().inputs()
        mutated = mutate_fn(df.copy())
        c_clean = prior.prior.support.make_stub_cache(
            root / "clean", {"NASDAQ:AAPL": df}, calendar_df=cal, fundamentals={"NASDAQ:AAPL": funds}
        )
        c_mut = prior.prior.support.make_stub_cache(
            root / "mut", {"NASDAQ:AAPL": mutated}, calendar_df=cal, fundamentals={"NASDAQ:AAPL": funds}
        )
        return df, funds, cal, c_clean, c_mut

    def test_sealed_test_missingness_does_not_change_training_sweep_or_wfa(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            df, funds, cal, _, _ = self._make_cache_pair(root, lambda x: x)
            base_bt_cfg = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "PureMLStrategy",
                "adjustment": "splits",
                "params": {"feature_set": "extended", "model_type": "logistic_regression", "n_epochs": 20},
            }
            p_ref = Pipeline(df.copy(), ticker="NASDAQ:AAPL", feature_set="extended")
            p_ref.clean_and_prepare()
            p_ref.train_test_split_scale(0.80)
            first_test_ts = p_ref.test_df.index[0]
            later_test_ts = df.index[df.index.strftime("%Y-%m-%d") == "2021-05-26"][0]

            for label, target_ts in (("later_test_bar", later_test_ts), ("first_test_bar", first_test_ts)):
                with self.subTest(case=label):
                    def _drop_vol(frame: pd.DataFrame, ts=target_ts) -> pd.DataFrame:
                        frame.loc[ts, "Volume"] = np.nan
                        return frame

                    sub = root / label
                    _, _, _, c_clean, c_mut = self._make_cache_pair(sub, _drop_vol)

                    # 1. Direct Pipeline splits (bar_native and trading_day_scaled)
                    for mode in ("bar_native", "trading_day_scaled"):
                        kwargs = dict(
                            ticker="NASDAQ:AAPL",
                            feature_set="full_quant",
                            lookback_mode=mode,
                            calendar_id="XNYS",
                            calendar_df=cal,
                            fundamental_series=funds,
                            split_adjusted_close=df["Close"],
                            trading_currency="USD",
                            statement_currency="USD",
                        )
                        pa = Pipeline(df.copy(), **kwargs)
                        pa.clean_and_prepare()
                        pb = Pipeline(_drop_vol(df.copy()), **kwargs)
                        pb.clean_and_prepare()

                        Xa2, _, ya2, _ = pa.train_test_split_scale(0.80)
                        Xb2, _, yb2, _ = pb.train_test_split_scale(0.80)
                        np.testing.assert_array_equal(Xa2, Xb2)
                        np.testing.assert_array_equal(ya2, yb2)
                        np.testing.assert_array_equal(pa.mean_, pb.mean_)
                        np.testing.assert_array_equal(pa.std_, pb.std_)
                        self.assertEqual(pa.fitted_transform_state["macro_scale_state"], pb.fitted_transform_state["macro_scale_state"])
                        self.assertEqual(pa.fitted_transform_state["fund_transform_state"], pb.fitted_transform_state["fund_transform_state"])
                        self.assertEqual(pa.split_diagnostics["test_start_ts"], pb.split_diagnostics["test_start_ts"])

                        Xa3, Xva3, _, ya3, yva3, _ = pa.train_val_test_split_scale(0.65, 0.15)
                        Xb3, Xvb3, _, yb3, yvb3, _ = pb.train_val_test_split_scale(0.65, 0.15)
                        np.testing.assert_array_equal(Xa3, Xb3)
                        np.testing.assert_array_equal(Xva3, Xvb3)
                        np.testing.assert_array_equal(ya3, yb3)
                        np.testing.assert_array_equal(yva3, yvb3)

                        Xa4, Xva4, Xtu4, _, ya4, yva4, ytu4, _ = pa.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
                        Xb4, Xvb4, Xtu_b4, _, yb4, yvb4, ytu_b4, _ = pb.train_val_tune_test_split_scale(0.55, 0.12, 0.13)
                        np.testing.assert_array_equal(Xa4, Xb4)
                        np.testing.assert_array_equal(Xva4, Xvb4)
                        np.testing.assert_array_equal(Xtu4, Xtu_b4)
                        np.testing.assert_array_equal(ya4, yb4)
                        np.testing.assert_array_equal(yva4, yvb4)
                        np.testing.assert_array_equal(ytu4, ytu_b4)

                        fa = pa.generate_walk_forward_splits(n_folds=3, mode="expanding", min_train_ratio=0.50, val_ratio=0.0)
                        fb = pb.generate_walk_forward_splits(n_folds=3, mode="expanding", min_train_ratio=0.50, val_ratio=0.0)
                        self.assertEqual(len(fa), len(fb))
                        for fold_a, fold_b in zip(fa, fb):
                            if fold_a["test_df"].index[0] <= target_ts:
                                np.testing.assert_array_equal(fold_a["X_train"], fold_b["X_train"])
                                np.testing.assert_array_equal(fold_a["y_train"], fold_b["y_train"])
                                np.testing.assert_array_equal(fold_a["transform_state"]["mean_"], fold_b["transform_state"]["mean_"])
                                np.testing.assert_array_equal(fold_a["transform_state"]["std_"], fold_b["transform_state"]["std_"])

                    # 2. run_backtest
                    ra = engine.run_backtest(base_bt_cfg, cache=c_clean)
                    rb = engine.run_backtest(base_bt_cfg, cache=c_mut)
                    self.assertEqual(ra.ml_diagnostics["split"]["train_days"], rb.ml_diagnostics["split"]["train_days"])
                    self.assertEqual(ra.ml_diagnostics["split"]["train_end"], rb.ml_diagnostics["split"]["train_end"])
                    self.assertEqual(ra.ml_diagnostics["feature_weights"], rb.ml_diagnostics["feature_weights"])
                    self.assertEqual(
                        ra.metadata["data_provenance"]["fitted_transforms_summary"],
                        rb.metadata["data_provenance"]["fitted_transforms_summary"],
                    )

                    # 3. run_parameter_sweep (val_tune keeps Test sealed)
                    sw_cfg = {**base_bt_cfg, **self.h.axes, "sweep_eval_split": "val_tune"}
                    sa = sweep.run_parameter_sweep(sw_cfg, cache=c_clean)
                    sb = sweep.run_parameter_sweep(sw_cfg, cache=c_mut)
                    self.assertTrue(sa["metadata"]["test_partition_sealed"])
                    self.assertTrue(sb["metadata"]["test_partition_sealed"])
                    self.assertEqual(sa["metadata"]["purge_summary"]["train_rows"], sb["metadata"]["purge_summary"]["train_rows"])
                    self.assertEqual(sa["metadata"]["purge_summary"]["tune_rows"], sb["metadata"]["purge_summary"]["tune_rows"])
                    self.assertEqual(sa["cells"], sb["cells"])
                    self.assertEqual(sa["top_combos"], sb["top_combos"])
                    self.assertEqual(
                        sa["metadata"]["data_provenance"]["fitted_transforms_summary"],
                        sb["metadata"]["data_provenance"]["fitted_transforms_summary"],
                    )

                    # 4. run_walk_forward_analysis (3 folds; assert every fold whose OOS starts <= target_ts)
                    wfa_cfg = {**base_bt_cfg, "n_folds": 3, "train_ratio": 0.50}
                    wa = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c_clean)
                    wb = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c_mut)
                    for fa_row, fb_row, fb_state_a, fb_state_b in zip(
                        wa["folds"],
                        wb["folds"],
                        wa["metadata"]["data_provenance"]["fitted_transforms_summary"]["folds"],
                        wb["metadata"]["data_provenance"]["fitted_transforms_summary"]["folds"],
                    ):
                        if pd.Timestamp(fa_row["oos_start"], tz="UTC") <= target_ts:
                            self.assertEqual(fa_row["is_bars"], fb_row["is_bars"])
                            self.assertEqual(fa_row["is_end"], fb_row["is_end"])
                            self.assertEqual(fa_row["is_return"], fb_row["is_return"])
                            self.assertEqual(fa_row["is_sharpe"], fb_row["is_sharpe"])
                            self.assertEqual(fb_state_a, fb_state_b)

    def test_current_bar_inference_rejects_missing_tail_and_allows_older_gap(self) -> None:
        df, funds, cal = prior.prior.TestAstraPhase4().inputs()
        final_ts = df.index[-1]
        for fs in ("basic", "extended", "macro", "full_quant"):
            pipe = Pipeline(
                df.copy(),
                ticker="NASDAQ:AAPL",
                feature_set=fs,
                calendar_df=cal,
                fundamental_series=funds,
                split_adjusted_close=df["Close"],
                trading_currency="USD",
                statement_currency="USD",
            )
            pipe.clean_and_prepare()
            pipe.train_test_split_scale(0.80)
            state = pipe.fitted_transform_state

            # Complete tail positive control
            _, inf_ok, info_ok = pipe.prepare_inference_features(fitted_state=state, df_override=df.copy())
            self.assertEqual(inf_ok.index[-1], final_ts)
            self.assertFalse(info_ok["tail_dropped"])

            # Missing Volume 30 bars before final bar -> current bar IS valid (outside 20-bar window)
            older_gap = df.copy()
            older_gap.iloc[-31, older_gap.columns.get_loc("Volume")] = np.nan
            _, inf_old, info_old = pipe.prepare_inference_features(fitted_state=state, df_override=older_gap)
            self.assertEqual(inf_old.index[-1], final_ts)
            self.assertFalse(info_old["tail_dropped"])

            # Missing Volume at lag 0 (final bar) and lag 19
            for lag in (0, 19):
                bad = df.copy()
                bad.iloc[-1 - lag, bad.columns.get_loc("Volume")] = np.nan
                with self.subTest(feature_set=fs, col="Volume", lag=lag):
                    if fs == "basic":
                        _, inf_b, info_b = pipe.prepare_inference_features(fitted_state=state, df_override=bad)
                        self.assertEqual(inf_b.index[-1], final_ts)
                        self.assertFalse(info_b["tail_dropped"])
                    else:
                        with self.assertRaisesRegex(ValueError, "Current-bar inference unavailable"):
                            pipe.prepare_inference_features(fitted_state=state, df_override=bad)

            # Missing final-bar Close -> rejected across ALL 4 tiers
            bad_close = df.copy()
            bad_close.iloc[-1, bad_close.columns.get_loc("Close")] = np.nan
            with self.subTest(feature_set=fs, col="Close", lag=0):
                with self.assertRaisesRegex(ValueError, "Current-bar inference unavailable"):
                    pipe.prepare_inference_features(fitted_state=state, df_override=bad_close)

    def test_sweep_axes_reject_unsupported_parameters_before_fitting(self) -> None:
        from fastapi.testclient import TestClient
        from app import create_app

        invalid_cases = [
            ("PureMLStrategy", {}, "prediction_horizon_bars", "exit_threshold"),
            ("PureMLStrategy", {}, "target_horizon", "exit_threshold"),
            ("PureMLStrategy", {}, "train_ratio", "exit_threshold"),
            ("PureMLStrategy", {}, "short_window", "exit_threshold"),
            ("MLHybridStrategy", {"base_strategy": "MACrossover"}, "prediction_horizon_bars", "smooth_window"),
            ("MLHybridStrategy", {"base_strategy": "RSIMeanReversion"}, "short_window", "smooth_window"),
        ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(history_store=store, cache=c)
            with TestClient(create_app(db_path=root / "api.db", cache=c)) as client:
                with patch.object(sweep, "_fit_regime_model_split") as fit_mock, patch.object(
                    sweep, "load_dataset_with_provenance"
                ) as load_mock:
                    for strat, extra_p, x_name, y_name in invalid_cases:
                        cfg = {
                            "dataset_id": "NASDAQ:AAPL",
                            "strategy": strat,
                            "adjustment": "splits",
                            "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10, **extra_p},
                            "x_axis": {"name": x_name, "type": "number", "min": 0.2, "max": 0.5, "steps": 2},
                            "y_axis": {"name": y_name, "type": "number", "min": 0.1, "max": 0.4, "steps": 2},
                        }
                        with self.subTest(strategy=strat, x=x_name):
                            with self.assertRaisesRegex(ValueError, "Unsupported sweep axis"):
                                sweep.run_parameter_sweep(cfg, cache=c)
                            with self.assertRaisesRegex(ValueError, "Unsupported sweep axis"):
                                jm.submit(cfg, kind="sweep")
                            resp = client.post("/api/sweeps", json=cfg)
                            self.assertEqual(resp.status_code, 422, resp.text)
                    fit_mock.assert_not_called()
                    load_mock.assert_not_called()
                self.assertEqual(client.get("/api/jobs").json()["jobs"], [])
            jm.shutdown(wait=True)
            store.close()

            # Positive controls across all 4 strategies + RSI hybrid base
            valid_cases = [
                ("PureMLStrategy", {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                 {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.55, "steps": 2},
                 {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
                ("MLHybridStrategy", {"base_strategy": "MACrossover", "model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                 {"name": "threshold", "type": "number", "min": 0.2, "max": 0.4, "steps": 2},
                 {"name": "short_window", "type": "integer", "min": 5, "max": 10, "steps": 2}),
                ("MLHybridStrategy", {"base_strategy": "RSIMeanReversion", "model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                 {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                 {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2}),
                ("MACrossover", {},
                 {"name": "short_window", "type": "integer", "min": 5, "max": 10, "steps": 2},
                 {"name": "long_window", "type": "integer", "min": 20, "max": 30, "steps": 2}),
                ("RSIMeanReversion", {},
                 {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                 {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2}),
            ]
            for strat, prm, x_ax, y_ax in valid_cases:
                with self.subTest(valid_strategy=strat, base=prm.get("base_strategy")):
                    res = sweep.run_parameter_sweep(
                        {"dataset_id": "NASDAQ:AAPL", "strategy": strat, "adjustment": "splits", "params": prm, "x_axis": x_ax, "y_axis": y_ax},
                        cache=c,
                    )
                    self.assertGreater(res["metadata"]["valid_cells"], 0)

    def test_persistence_rejects_contradictory_split_cv_wfa_execution_and_adjustment_configs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                bt_res = engine.run_backtest(self.h.cfg, cache=c).to_dict()
                def _reject(kind: str, cfg: dict, result: dict, mode: str) -> None:
                    before_db = tuple(store._conn.iterdump())
                    before_files = self.h.payloads(root / "cache")
                    with self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad", cfg, result, cache=c)
                        else:
                            store.upsert_job(
                                job_id="bad", kind=kind, label="bad", status="completed",
                                created_at=1, config=cfg, result=result, cache=c,
                            )
                    self.assertEqual(before_db, tuple(store._conn.iterdump()))
                    self.assertEqual(before_files, self.h.payloads(root / "cache"))

                bad_bt_cfgs = [
                    {**self.h.cfg, "params": {**self.h.cfg["params"], "train_ratio": 0.6}},
                    {**self.h.cfg, "params": {**self.h.cfg["params"], "enable_cv": True}},
                    {**self.h.cfg, "execution_mode": "next_bar_open"},
                    {**self.h.cfg, "starting_capital": 50_000.0},
                ]
                for idx, bad_cfg in enumerate(bad_bt_cfgs):
                    for mode in ("history", "job"):
                        with self.subTest(kind="backtest", idx=idx, mode=mode):
                            _reject("backtest", bad_cfg, bt_res, mode)

                # Positive control for backtest
                store.save_run("ok_bt", self.h.cfg, bt_res, cache=c)
                store.upsert_job(job_id="ok_bt", kind="backtest", label="ok", status="completed", created_at=1, config=self.h.cfg, result=bt_res, cache=c)

                # CV setting mismatches
                cv_cfg = {**self.h.cfg, "params": {**self.h.cfg["params"], "enable_cv": True, "cv_mode": "expanding", "cv_folds": 3, "cv_purge_gap": 5}}
                cv_res = engine.run_backtest(cv_cfg, cache=c).to_dict()
                for override in ({"cv_folds": 4}, {"cv_mode": "rolling"}, {"cv_purge_gap": 10}, {"enable_cv": False}):
                    bad_cv = {**cv_cfg, "params": {**cv_cfg["params"], **override}}
                    for mode in ("history", "job"):
                        with self.subTest(kind="cv", override=override, mode=mode):
                            _reject("backtest", bad_cv, cv_res, mode)
                store.save_run("ok_cv", cv_cfg, cv_res, cache=c)

                # WFA mismatches
                wfa_cfg = {**self.h.cfg, "mode": "rolling", "n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "optimize_metric": "sharpe_ratio"}
                wfa_res = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)
                for override in (
                    {"mode": "expanding"},
                    {"n_folds": 4},
                    {"train_ratio": 0.7},
                    {"purge_gap": 10},
                    {"optimize_metric": "total_return"},
                    {"execution_mode": "next_bar_open"},
                ):
                    with self.subTest(kind="wfa", override=override):
                        _reject("wfa", {**wfa_cfg, **override}, wfa_res, "job")
                store.upsert_job(job_id="ok_wfa", kind="wfa", label="ok", status="completed", created_at=2, config=wfa_cfg, result=wfa_res, cache=c)

                # Crypto requested adjustment contradictions
                symbol = "COINBASE:BTCUSD"
                bars = _build_bars_for_spec("CRYPTO_24_7", "1D", "2018-01-02", "2021-07-29")
                bars.index = bars.index.as_unit("ns")
                _, _, cal = prior.prior.TestAstraPhase4().inputs()
                crypto_cache = prior.prior.support.make_stub_cache(root / "crypto_cache", {symbol: bars}, calendar_df=cal)
                crypto_cache.provider.resolver = _MultiIntervalFakeResolver()
                crypto_cache.provider._resolve_effective_adjustment = TradingViewProvider._resolve_effective_adjustment.__get__(crypto_cache.provider)
                for adj in ("dividends", "none"):
                    other = "none" if adj == "dividends" else "dividends"
                    c_cfg = {**self.h.cfg, "dataset_id": symbol, "adjustment": adj}
                    c_res = engine.run_backtest(c_cfg, cache=crypto_cache).to_dict()
                    for mode in ("history", "job"):
                        before_db = tuple(store._conn.iterdump())
                        with self.subTest(crypto_adj=adj, wrong=other, mode=mode), self.assertRaises(PersistenceInvariantError):
                            if mode == "history":
                                store.save_run("bad_c", {**c_cfg, "adjustment": other}, c_res, cache=crypto_cache)
                            else:
                                store.upsert_job(job_id="bad_c", kind="backtest", label="bad", status="completed", created_at=3, config={**c_cfg, "adjustment": other}, result=c_res, cache=crypto_cache)
                        self.assertEqual(before_db, tuple(store._conn.iterdump()))
                    store.save_run(f"ok_c_{adj}", c_cfg, c_res, cache=crypto_cache)
                    if adj == "none":
                        store.save_run("ok_c_unadj_alias", {**c_cfg, "adjustment": "unadjusted"}, c_res, cache=crypto_cache)
            finally:
                store.close()

    def test_unsupported_manifest_schema_and_feature_schema_versions_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                base = engine.run_backtest(self.h.cfg, cache=c).to_dict()
                orig_mid = base["metadata"]["data_provenance"]["input_manifest_id"]
                orig_body = c.read_input_manifest(orig_mid)
                self.assertEqual(orig_body["schema_version"], "input_manifest_v1")
                self.assertEqual(orig_body["feature_schema_version"], FEATURE_SCHEMA_VERSION)

                for field in ("schema_version", "feature_schema_version"):
                    bad_body = copy.deepcopy(orig_body)
                    bad_body[field] = "future_v99"
                    with self.subTest(field=field):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.write_input_manifest(bad_body)

                        bad_mid = _write_raw_manifest(c, bad_body)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        for run, mode_cfg in self.h.modes():
                            with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                                run({**mode_cfg, "input_manifest_id": bad_mid}, cache=c)

                        tampered = copy.deepcopy(base)
                        tampered["metadata"]["data_provenance"]["input_manifest_id"] = bad_mid
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run("bad_schema", self.h.cfg, tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id="bad_schema", kind="backtest", label="bad", status="completed", created_at=1, config=self.h.cfg, result=tampered, cache=c)

                # Positive control
                self.assertEqual(c.read_input_manifest(orig_mid)["feature_schema_version"], FEATURE_SCHEMA_VERSION)
                store.save_run("ok_schema", self.h.cfg, base, cache=c)
                self.assertIsNotNone(store.get_run("ok_schema"))
            finally:
                store.close()

    def test_hourly_scaled_cv_persistence_and_requested_purge_validation(self) -> None:
        bars = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
        cal = prior.prior.support._make_calendar_df("2022-01-03", 24)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = prior.prior.support.make_stub_cache(root / "cache", {"NASDAQ:AAPL": bars}, calendar_df=cal)
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(max_workers=1, history_store=store, cache=c)
            try:
                for mode in ("bar_native", "trading_day_scaled", "calendar_time_scaled"):
                    cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "interval": "1h",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "params": {
                            "feature_set": "basic",
                            "model_type": "logistic_regression",
                            "n_epochs": 5,
                            "enable_cv": True,
                            "cv_folds": 3,
                            "cv_purge_gap": 5,
                            "prediction_horizon_bars": 5,
                            "lookback_mode": mode,
                        },
                    }
                    with self.subTest(lookback_mode=mode):
                        res = engine.run_backtest(cfg, cache=c).to_dict()
                        self.assertEqual(res["metadata"]["params"]["cv_requested_purge_gap"], 5)
                        self.assertEqual(res["ml_diagnostics"]["cross_validation"]["requested_purge_gap"], 5)
                        realized = res["metadata"]["params"]["cv_purge_gap"]
                        self.assertGreaterEqual(realized, 5)
                        if mode != "bar_native":
                            self.assertGreater(realized, 5)

                        store.save_run(f"ok_{mode}", cfg, res, cache=c)
                        store.upsert_job(
                            job_id=f"ok_job_{mode}", kind="backtest", label=mode, status="completed",
                            created_at=1, config=cfg, result=res, cache=c,
                        )
                        jid = jm.submit({**cfg, "save_to_history": True}, kind="backtest")
                        # Wait cleanly on worker pool completion
                        for _ in range(200):
                            rec = store.get_job_record(jid)
                            if rec and rec["status"] in {"completed", "failed", "cancelled"}:
                                break
                            import time
                            time.sleep(0.02)
                        self.assertEqual(store.get_job_record(jid)["status"], "completed", store.get_job_record(jid).get("error"))

                        bad_cfg = copy.deepcopy(cfg)
                        bad_cfg["params"]["cv_purge_gap"] = 10
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_cfg_{mode}", bad_cfg, res, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(
                                job_id=f"bad_cfg_job_{mode}", kind="backtest", label=mode, status="completed",
                                created_at=2, config=bad_cfg, result=res, cache=c,
                            )

                        tampered = copy.deepcopy(res)
                        tampered["metadata"]["params"]["cv_purge_gap"] = 3
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_realized_{mode}", cfg, tampered, cache=c)
            finally:
                jm.shutdown(wait=True)
                store.close()

    def test_persistence_rejects_omitted_default_and_hyperparam_mismatches_and_normalizes_xgb_sweep(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                def _assert_rejected(kind: str, cfg: dict, result: dict, mode: str) -> None:
                    before_db = tuple(store._conn.iterdump())
                    with self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad", cfg, result, cache=c)
                        else:
                            store.upsert_job(
                                job_id="bad", kind=kind, label="bad", status="completed",
                                created_at=1, config=cfg, result=result, cache=c,
                            )
                    self.assertEqual(before_db, tuple(store._conn.iterdump()))

                # Backtest ML hyperparams
                bt_cfg = copy.deepcopy(self.h.cfg)
                bt_res = engine.run_backtest(bt_cfg, cache=c).to_dict()
                for override in ({"n_epochs": 150}, {"learning_rate": 0.01}):
                    bad = {**bt_cfg, "params": {**bt_cfg["params"], **override}}
                    for mode in ("history", "job"):
                        with self.subTest(kind="bt_ml", override=override, mode=mode):
                            _assert_rejected("backtest", bad, bt_res, mode)

                # Backtest MLHybridStrategy technical base param
                hyb_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "MLHybridStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 10, "base_strategy": "MACrossover", "short_window": 10, "long_window": 30},
                }
                hyb_res = engine.run_backtest(hyb_cfg, cache=c).to_dict()
                _assert_rejected("backtest", {**hyb_cfg, "params": {**hyb_cfg["params"], "short_window": 15}}, hyb_res, "history")
                store.save_run("ok_hyb", hyb_cfg, hyb_res, cache=c)

                # Backtest technical params (explicit {} rejected, omitted "params" preserved)
                ma_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 10, "long_window": 30}}
                ma_res = engine.run_backtest(ma_cfg, cache=c).to_dict()
                _assert_rejected("backtest", {**ma_cfg, "params": {"short_window": 12, "long_window": 30}}, ma_res, "history")
                _assert_rejected("backtest", {**ma_cfg, "params": {}}, ma_res, "history")
                store.save_run("ok_ma_omitted_params", {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits"}, ma_res, cache=c)

                # Sweep test-split defaults & partial axis omission
                sw_cfg = {**self.h.cfg, **self.h.axes, "sweep_eval_split": "test"}
                sw_res = sweep.run_parameter_sweep(sw_cfg, cache=c)
                bad_sw_cfgs = [
                    {**sw_cfg, "starting_capital": 50_000.0},
                    {**sw_cfg, "commission_pct": 0.25},
                    {**sw_cfg, "params": {**sw_cfg["params"], "model_type": "xgboost"}},
                    {**sw_cfg, "params": {**sw_cfg["params"], "train_ratio": 0.60}},
                    {**sw_cfg, "params": {**sw_cfg["params"], "smooth_window": 9}},
                    {k: v for k, v in sw_cfg.items() if k != "y_axis"},
                ]
                for idx, bad_sw in enumerate(bad_sw_cfgs):
                    with self.subTest(kind="sweep_bad", idx=idx):
                        _assert_rejected("sweep", bad_sw, sw_res, "job")
                store.upsert_job(job_id="ok_sw", kind="sweep", label="ok", status="completed", created_at=2, config=sw_cfg, result=sw_res, cache=c)

                # XGBoost test sweep normalizing train_ratio=0.80, val_ratio=0.15 -> 0.65
                xgb_sw_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "sweep_eval_split": "test",
                    "params": {
                        "feature_set": "basic",
                        "model_type": "xgboost",
                        "tree_n_estimators": 10,
                        "train_ratio": 0.80,
                        "val_ratio": 0.15,
                    },
                    **self.h.axes,
                }
                xgb_sw_res = sweep.run_parameter_sweep(xgb_sw_cfg, cache=c)
                self.assertAlmostEqual(xgb_sw_res["metadata"]["base_params"]["train_ratio"], 0.65)
                store.upsert_job(job_id="ok_xgb_norm", kind="sweep", label="xgb_norm", status="completed", created_at=3, config=xgb_sw_cfg, result=xgb_sw_res, cache=c)

                # WFA ML defaults
                wfa_cfg = {**self.h.cfg, "n_folds": 3, "train_ratio": 0.5}
                wfa_res = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)
                for override in (
                    {"model_type": "xgboost"},
                    {"enable_hpo": True, "model_type": "xgboost"},
                    {"smooth_window": 9},
                    {"entry_threshold": 0.65},
                ):
                    with self.subTest(kind="wfa_bad", override=override):
                        _assert_rejected("wfa", {**wfa_cfg, "params": {**wfa_cfg["params"], **override}}, wfa_res, "job")
                store.upsert_job(job_id="ok_wfa", kind="wfa", label="ok", status="completed", created_at=4, config=wfa_cfg, result=wfa_res, cache=c)
            finally:
                store.close()

    def test_non_manifest_basic_extended_reject_unsupported_versions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                for fs in ("basic", "extended"):
                    cfg = {**self.h.cfg, "params": {**self.h.cfg["params"], "feature_set": fs}}
                    res = engine.run_backtest(cfg, cache=c).to_dict()
                    self.assertIsNone(res["metadata"]["data_provenance"].get("input_manifest_id"))
                    for field in ("feature_schema_version", "transform_version"):
                        for loc in ("provenance", "provenance_empty_summary", "ml_diagnostics", "fitted_summary"):
                            tampered = copy.deepcopy(res)
                            if loc == "provenance":
                                tampered["metadata"]["data_provenance"][field] = "future_v99"
                            elif loc == "provenance_empty_summary":
                                tampered["metadata"]["data_provenance"][field] = "future_v99"
                                tampered["metadata"]["data_provenance"]["fitted_transforms_summary"] = {}
                            elif loc == "ml_diagnostics":
                                tampered["ml_diagnostics"][field] = "future_v99"
                            else:
                                tampered["metadata"]["data_provenance"]["fitted_transforms_summary"][field] = "future_v99"
                            for mode in ("history", "job"):
                                before_db = tuple(store._conn.iterdump())
                                with self.subTest(fs=fs, field=field, loc=loc, mode=mode), self.assertRaises(PersistenceInvariantError):
                                    if mode == "history":
                                        store.save_run("bad_ver", cfg, tampered, cache=c)
                                    else:
                                        store.upsert_job(
                                            job_id="bad_ver", kind="backtest", label="bad", status="completed",
                                            created_at=1, config=cfg, result=tampered, cache=c,
                                        )
                                self.assertEqual(before_db, tuple(store._conn.iterdump()))
                    store.save_run(f"ok_{fs}", cfg, res, cache=c)
                    store.upsert_job(job_id=f"ok_job_{fs}", kind="backtest", label=fs, status="completed", created_at=2, config=cfg, result=res, cache=c)
            finally:
                store.close()

    def test_sweep_axes_reject_invalid_types_and_fractional_integer_bounds(self) -> None:
        from fastapi.testclient import TestClient
        from app import create_app
        from schemas import ParameterSweepRequest

        invalid_axes = [
            ("PureMLStrategy", {},
             {"name": "smooth_window", "type": "number", "min": 1.1, "max": 1.9, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "smooth_window", "type": "integer", "min": 1.1, "max": 1.9, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "smooth_window", "type": "number", "min": 1, "max": 3, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("MLHybridStrategy", {"base_strategy": "MACrossover"},
             {"name": "short_window", "type": "number", "min": 5, "max": 10, "steps": 2},
             {"name": "long_window", "type": "integer", "min": 20, "max": 30, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "entry_threshold", "type": "integer", "min": 0, "max": 1, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
            ("PureMLStrategy", {},
             {"name": "entry_threshold", "type": "number", "min": 0.45001, "max": 0.45002, "steps": 2},
             {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2}),
        ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(history_store=store, cache=c)
            with TestClient(create_app(db_path=root / "api.db", cache=c)) as client:
                with patch.object(sweep, "_fit_regime_model_split") as fit_mock, patch.object(
                    sweep, "load_dataset_with_provenance"
                ) as load_mock:
                    for strat, extra_p, x_ax, y_ax in invalid_axes:
                        cfg = {
                            "dataset_id": "NASDAQ:AAPL",
                            "strategy": strat,
                            "adjustment": "splits",
                            "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10, **extra_p},
                            "x_axis": x_ax,
                            "y_axis": y_ax,
                        }
                        with self.subTest(strategy=strat, x=x_ax):
                            with self.assertRaises(ValueError):
                                sweep.run_parameter_sweep(cfg, cache=c)
                            with self.assertRaises(ValueError):
                                jm.submit(cfg, kind="sweep")
                            resp = client.post("/api/sweeps", json=cfg)
                            self.assertEqual(resp.status_code, 422, resp.text)
                    fit_mock.assert_not_called()
                    load_mock.assert_not_called()
                self.assertEqual(client.get("/api/jobs").json()["jobs"], [])
            jm.shutdown(wait=True)
            store.close()

            # Omitted type resolution & round-trip + float oversold/overbought positive control
            omitted = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "PureMLStrategy",
                "adjustment": "splits",
                "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                "x_axis": {"name": "entry_threshold", "min": 0.45, "max": 0.55, "steps": 2},
                "y_axis": {"name": "smooth_window", "min": 1, "max": 3, "steps": 2},
            }
            dumped = ParameterSweepRequest.model_validate(omitted).model_dump()
            self.assertEqual(dumped["x_axis"]["type"], "number")
            self.assertEqual(dumped["y_axis"]["type"], "integer")
            self.assertEqual(ParameterSweepRequest.model_validate(dumped).model_dump(), dumped)
            res_om = sweep.run_parameter_sweep(omitted, cache=c)
            self.assertEqual(res_om["x_axis"]["values"], [0.45, 0.55])
            self.assertEqual(res_om["y_axis"]["values"], [1, 3])

            rsi_float = {
                "dataset_id": "NASDAQ:AAPL",
                "strategy": "RSIMeanReversion",
                "adjustment": "splits",
                "x_axis": {"name": "oversold", "type": "number", "min": 20.5, "max": 30.5, "steps": 2},
                "y_axis": {"name": "overbought", "type": "number", "min": 65.5, "max": 75.5, "steps": 2},
            }
            res_rsi = sweep.run_parameter_sweep(rsi_float, cache=c)
            self.assertEqual(res_rsi["x_axis"]["values"], [20.5, 30.5])
            self.assertGreater(res_rsi["metadata"]["valid_cells"], 0)

    def test_pureml_sweep_preserves_non_swept_inverted_thresholds(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. Sweeping entry_threshold with fixed exit_threshold=0.50 (omitted base entry_threshold=0.45 < 0.50)
                cfg_entry = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 10, "exit_threshold": 0.50},
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.55, "max": 0.65, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                }
                res_entry = sweep.run_parameter_sweep(cfg_entry, cache=c)
                self.assertAlmostEqual(res_entry["metadata"]["base_params"]["exit_threshold"], 0.50)
                store.upsert_job(job_id="ok_entry", kind="sweep", label="ok", status="completed", created_at=1, config=cfg_entry, result=res_entry, cache=c)
                bad_entry = copy.deepcopy(cfg_entry)
                bad_entry["params"]["exit_threshold"] = 0.35
                before = tuple(store._conn.iterdump())
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_entry", kind="sweep", label="bad", status="completed", created_at=2, config=bad_entry, result=res_entry, cache=c)
                self.assertEqual(before, tuple(store._conn.iterdump()))

                # 2. Inverted base (entry=0.30, exit=0.49), sweeping entry [0.45, 0.55] -> 2/4 valid cells preserved
                cfg_inv = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 10, "entry_threshold": 0.30, "exit_threshold": 0.49},
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.55, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                }
                res_inv = sweep.run_parameter_sweep(cfg_inv, cache=c)
                self.assertEqual(res_inv["metadata"]["valid_cells"], 2)
                self.assertAlmostEqual(res_inv["metadata"]["base_params"]["exit_threshold"], 0.49)
                store.upsert_job(job_id="ok_inv", kind="sweep", label="ok_inv", status="completed", created_at=3, config=cfg_inv, result=res_inv, cache=c)
                bad_inv = copy.deepcopy(cfg_inv)
                bad_inv["params"]["exit_threshold"] = 0.35
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_inv", kind="sweep", label="bad_inv", status="completed", created_at=4, config=bad_inv, result=res_inv, cache=c)

                # 3. Symmetric case: sweeping exit_threshold with fixed entry_threshold=0.30 (omitted exit=0.35 > 0.30)
                cfg_exit = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 10, "entry_threshold": 0.30},
                    "x_axis": {"name": "exit_threshold", "type": "number", "min": 0.10, "max": 0.25, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                }
                res_exit = sweep.run_parameter_sweep(cfg_exit, cache=c)
                self.assertAlmostEqual(res_exit["metadata"]["base_params"]["entry_threshold"], 0.30)
                store.upsert_job(job_id="ok_exit", kind="sweep", label="ok_exit", status="completed", created_at=5, config=cfg_exit, result=res_exit, cache=c)
            finally:
                store.close()

    def test_ensemble_member_hyperparams_and_tree_random_state_validated(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                ens_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {
                        "feature_set": "basic",
                        "model_type": "voting_ensemble",
                        "ensemble_members": ["logistic_regression", "xgboost"],
                        "n_epochs": 10,
                        "tree_n_estimators": 10,
                    },
                }
                ens_res = engine.run_backtest(ens_cfg, cache=c).to_dict()
                bad_ens = copy.deepcopy(ens_cfg)
                bad_ens["params"]["n_epochs"] = 150
                for mode in ("history", "job"):
                    before = tuple(store._conn.iterdump())
                    with self.subTest(kind="ens_bt", mode=mode), self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad_ens", bad_ens, ens_res, cache=c)
                        else:
                            store.upsert_job(job_id="bad_ens", kind="backtest", label="bad", status="completed", created_at=1, config=bad_ens, result=ens_res, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))
                store.save_run("ok_ens", ens_cfg, ens_res, cache=c)
                store.upsert_job(job_id="ok_ens", kind="backtest", label="ok", status="completed", created_at=1, config=ens_cfg, result=ens_res, cache=c)

                wfa_ens_cfg = {**ens_cfg, "n_folds": 3, "train_ratio": 0.5}
                wfa_ens_res = walk_forward.run_walk_forward_analysis(wfa_ens_cfg, cache=c)
                bad_wfa_ens = copy.deepcopy(wfa_ens_cfg)
                bad_wfa_ens["params"]["n_epochs"] = 150
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_wfa_ens", kind="wfa", label="bad", status="completed", created_at=2, config=bad_wfa_ens, result=wfa_ens_res, cache=c)
                store.upsert_job(job_id="ok_wfa_ens", kind="wfa", label="ok", status="completed", created_at=2, config=wfa_ens_cfg, result=wfa_ens_res, cache=c)

                rf_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "random_forest", "tree_n_estimators": 10},
                }
                rf_res = engine.run_backtest(rf_cfg, cache=c).to_dict()
                bad_rf = copy.deepcopy(rf_cfg)
                bad_rf["params"]["random_state"] = 99
                for mode in ("history", "job"):
                    before = tuple(store._conn.iterdump())
                    with self.subTest(kind="rf_seed", mode=mode), self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad_rf", bad_rf, rf_res, cache=c)
                        else:
                            store.upsert_job(job_id="bad_rf", kind="backtest", label="bad", status="completed", created_at=3, config=bad_rf, result=rf_res, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))
                store.save_run("ok_rf", rf_cfg, rf_res, cache=c)
            finally:
                store.close()

    def test_cv_raw_min_and_cross_field_purge_consistency(self) -> None:
        bars = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
        cal = prior.prior.support._make_calendar_df("2022-01-03", 24)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = prior.prior.support.make_stub_cache(root / "cache", {"NASDAQ:AAPL": bars}, calendar_df=cal)
            store = RunHistoryStore(root / "runs.db")
            try:
                for mode in ("bar_native", "trading_day_scaled", "calendar_time_scaled"):
                    cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "interval": "1h",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "params": {
                            "feature_set": "basic",
                            "model_type": "logistic_regression",
                            "n_epochs": 5,
                            "enable_cv": True,
                            "cv_folds": 3,
                            "cv_purge_gap": 2,
                            "prediction_horizon_bars": 5,
                            "lookback_mode": mode,
                        },
                    }
                    res = engine.run_backtest(cfg, cache=c).to_dict()
                    with self.subTest(mode=mode):
                        self.assertEqual(res["metadata"]["params"]["cv_requested_purge_gap"], 2)
                        self.assertEqual(res["metadata"]["params"]["cv_min_purge_gap"], 5)
                        self.assertEqual(res["ml_diagnostics"]["cross_validation"]["requested_purge_gap"], 2)
                        self.assertEqual(res["ml_diagnostics"]["cross_validation"]["min_purge_gap"], 5)
                        store.save_run(f"ok_raw_{mode}", cfg, res, cache=c)
                        store.upsert_job(job_id=f"ok_raw_{mode}", kind="backtest", label="ok", status="completed", created_at=1, config=cfg, result=res, cache=c)

                        # Mutated raw requested gap 2 -> 4 (still below horizon 5) must reject
                        bad_cfg = copy.deepcopy(cfg)
                        bad_cfg["params"]["cv_purge_gap"] = 4
                        for kind_mode in ("history", "job"):
                            with self.assertRaises(PersistenceInvariantError):
                                if kind_mode == "history":
                                    store.save_run(f"bad_raw_{mode}", bad_cfg, res, cache=c)
                                else:
                                    store.upsert_job(job_id=f"bad_raw_{mode}", kind="backtest", label="bad", status="completed", created_at=2, config=bad_cfg, result=res, cache=c)

                        # Cross-field contradictions
                        m1 = copy.deepcopy(res)
                        m1["ml_diagnostics"]["cross_validation"]["purge_gap"] = 999
                        m2 = copy.deepcopy(res)
                        m2["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["requested_purge_gap"] = 999
                        m3 = copy.deepcopy(res)
                        m3["metadata"]["params"]["cv_purge_gap"] = 999
                        m4 = copy.deepcopy(res)
                        m4["ml_diagnostics"]["cross_validation"]["folds"][0]["purge_gap"] = 999
                        for label, bad_res in (("ml_purge", m1), ("sum_req", m2), ("param_purge", m3), ("fold_gap", m4)):
                            before = tuple(store._conn.iterdump())
                            with self.assertRaises(PersistenceInvariantError, msg=f"{mode}:{label}"):
                                store.save_run(f"bad_{label}_{mode}", cfg, bad_res, cache=c)
                            with self.assertRaises(PersistenceInvariantError, msg=f"{mode}:{label}:job"):
                                store.upsert_job(job_id=f"bad_{label}_{mode}", kind="backtest", label="bad", status="completed", created_at=3, config=cfg, result=bad_res, cache=c)
                            self.assertEqual(before, tuple(store._conn.iterdump()))
            finally:
                store.close()

    def test_nested_and_conflicting_fitted_versions_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                cv_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, "enable_cv": True, "cv_folds": 3, "cv_purge_gap": 5},
                }
                cv_res = engine.run_backtest(cv_cfg, cache=c).to_dict()
                wfa_cfg = {**cv_cfg, "n_folds": 3, "train_ratio": 0.5, "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}}
                wfa_res = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)

                # 1. Nested CV fold transform_version
                t1 = copy.deepcopy(cv_res)
                t1["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["folds"][0]["fitted_transforms_summary"]["transform_version"] = "future_v99"
                # 2. Conflicting schema_version alias alongside valid feature_schema_version
                t2 = copy.deepcopy(cv_res)
                t2["metadata"]["data_provenance"]["fitted_transforms_summary"]["schema_version"] = "future_v99"
                # 3. Stripped provenance.transform_version with conflicting ml_diagnostics vs fitted_transforms_summary
                t3 = copy.deepcopy(cv_res)
                t3["metadata"]["data_provenance"].pop("transform_version", None)
                t3["ml_diagnostics"]["transform_version"] = "train_only_zscore_winsor_v1"
                t3["metadata"]["data_provenance"]["fitted_transforms_summary"]["transform_version"] = "train_only_zscore_winsor_v3"
                # 4. WFA container top-level future_v99 alongside valid folds
                t4 = copy.deepcopy(wfa_res)
                t4["metadata"]["data_provenance"]["fitted_transforms_summary"]["transform_version"] = "future_v99"

                for label, bad_res, cfg, kind in (
                    ("cv_nested_tv", t1, cv_cfg, "backtest"),
                    ("schema_alias", t2, cv_cfg, "backtest"),
                    ("stripped_prov_conflict", t3, cv_cfg, "backtest"),
                    ("wfa_container_tv", t4, wfa_cfg, "wfa"),
                ):
                    with self.subTest(case=label):
                        before = tuple(store._conn.iterdump())
                        if kind == "backtest":
                            with self.assertRaises(PersistenceInvariantError):
                                store.save_run(f"bad_{label}", cfg, bad_res, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_{label}", kind=kind, label="bad", status="completed", created_at=1, config=cfg, result=bad_res, cache=c)
                        self.assertEqual(before, tuple(store._conn.iterdump()))
            finally:
                store.close()

    def test_completed_job_rejects_missing_or_wrong_provider_and_preserves_placeholders(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                bt_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 10, "long_window": 30}}
                bt_res = engine.run_backtest(bt_cfg, cache=c).to_dict()

                missing_prov = copy.deepcopy(bt_res)
                missing_prov["metadata"]["data_provenance"].pop("provider", None)
                wrong_prov = copy.deepcopy(bt_res)
                wrong_prov["metadata"]["data_provenance"]["provider"] = "legacy_csv"

                for label, bad_res in (("missing_provider", missing_prov), ("wrong_provider", wrong_prov), ("none_result", None)):
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_{label}", kind="backtest", label="bad", status="completed", created_at=1, config=bt_cfg, result=bad_res, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # Placeholder expiry and non-completed lifecycle controls remain allowed
                store.upsert_job(job_id="placeholder", kind="backtest", label="expiry", status="completed", created_at=2)
                self.assertEqual(store.get_job_record("placeholder")["status"], "completed")
                store.upsert_job(job_id="running_ok", kind="backtest", label="running", status="running", created_at=3, config=bt_cfg, result=missing_prov)
                self.assertEqual(store.get_job_record("running_ok")["status"], "running")
            finally:
                store.close()

    def test_wfa_validates_all_folds_and_reports_hpo_effective_caps(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                wfa_cfg = {**self.h.cfg, "n_folds": 3, "train_ratio": 0.5}
                wfa_res = walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)
                bad_fold2 = copy.deepcopy(wfa_res)
                bad_fold2["folds"][1]["best_params"]["model_type"] = "xgboost"
                before = tuple(store._conn.iterdump())
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_f2", kind="wfa", label="bad", status="completed", created_at=1, config=wfa_cfg, result=bad_fold2, cache=c)
                self.assertEqual(before, tuple(store._conn.iterdump()))

                xgb_wfa_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True},
                }
                xgb_wfa_res = walk_forward.run_walk_forward_analysis(xgb_wfa_cfg, cache=c)
                bp_x = xgb_wfa_res["metadata"]["base_params"]
                self.assertEqual(bp_x["tree_patience"], 15)
                self.assertEqual(bp_x["requested_tree_patience"], 20)
                store.upsert_job(job_id="ok_xgb_hpo", kind="wfa", label="ok", status="completed", created_at=2, config=xgb_wfa_cfg, result=xgb_wfa_res, cache=c)
                bad_x = copy.deepcopy(xgb_wfa_cfg)
                bad_x["params"]["tree_patience"] = 18
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_xgb_hpo", kind="wfa", label="bad", status="completed", created_at=3, config=bad_x, result=xgb_wfa_res, cache=c)

                mlp_wfa_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "mlp", "enable_hpo": True, "patience": 11},
                }
                mlp_wfa_res = walk_forward.run_walk_forward_analysis(mlp_wfa_cfg, cache=c)
                bp_m = mlp_wfa_res["metadata"]["base_params"]
                self.assertEqual(bp_m["patience"], 8)
                self.assertEqual(bp_m["requested_patience"], 11)
                self.assertEqual(bp_m["torch_epochs"], 40)
                self.assertEqual(bp_m["requested_torch_epochs"], 50)
                store.upsert_job(job_id="ok_mlp_hpo", kind="wfa", label="ok", status="completed", created_at=4, config=mlp_wfa_cfg, result=mlp_wfa_res, cache=c)
                bad_m = copy.deepcopy(mlp_wfa_cfg)
                bad_m["params"].pop("patience")
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_mlp_hpo", kind="wfa", label="bad", status="completed", created_at=5, config=bad_m, result=mlp_wfa_res, cache=c)
            finally:
                store.close()

    def test_api_sweep_rejects_coerced_scalars_duplicates_and_non_dict_axes(self) -> None:
        from fastapi.testclient import TestClient
        from app import create_app

        bad_payloads = [
            {"name": "smooth_window", "type": "integer", "min": True, "max": 3, "steps": 2},
            {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2.0},
            {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": "2"},
            {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.4501, "steps": 4},
        ]
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                with TestClient(create_app(db_path=root / "api.db", cache=c)) as client:
                    for x_ax in bad_payloads:
                        cfg = {
                            "dataset_id": "NASDAQ:AAPL",
                            "strategy": "PureMLStrategy",
                            "adjustment": "splits",
                            "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 10},
                            "x_axis": x_ax,
                            "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.25, "max": 0.35, "steps": 2},
                        }
                        with self.subTest(x_axis=x_ax):
                            resp = client.post("/api/sweeps", json=cfg)
                            self.assertEqual(resp.status_code, 422, resp.text)
                            with self.assertRaises(ValueError):
                                sweep.run_parameter_sweep(cfg, cache=c)
                    self.assertEqual(client.get("/api/jobs").json()["jobs"], [])

                sw_cfg = {**self.h.cfg, **self.h.axes}
                sw_res = sweep.run_parameter_sweep(sw_cfg, cache=c)
                bad_non_dict = {**sw_cfg, "x_axis": "not_a_dict"}
                with self.assertRaises(ValueError):
                    sweep.validate_sweep_axes("PureMLStrategy", "not_a_dict", sw_cfg["y_axis"], sw_cfg["params"])
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_nd", kind="sweep", label="bad", status="completed", created_at=1, config=bad_non_dict, result=sw_res, cache=c)
            finally:
                store.close()

    def test_technical_backtest_rejects_contradictory_date_window(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                cfg_full = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits"}
                res_full = engine.run_backtest(cfg_full, cache=c).to_dict()
                bad_win = {**cfg_full, "start_date": "2020-01-02"}
                for mode in ("history", "job"):
                    before = tuple(store._conn.iterdump())
                    with self.subTest(mode=mode), self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad_win", bad_win, res_full, cache=c)
                        else:
                            store.upsert_job(job_id="bad_win", kind="backtest", label="bad", status="completed", created_at=1, config=bad_win, result=res_full, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))
                # Positive control: omitted params and matching full window remain accepted
                store.save_run("ok_win", cfg_full, res_full, cache=c)
                store.upsert_job(job_id="ok_win", kind="backtest", label="ok", status="completed", created_at=2, config=cfg_full, result=res_full, cache=c)
            finally:
                store.close()

    def test_upsert_job_identity_provider_parity_and_empty_canonical(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                bt_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 10, "long_window": 30}}
                bt_res = json.loads(json.dumps(engine.run_backtest(bt_cfg, cache=c).to_dict()))

                def _reject_job(label: str, cfg, res) -> None:
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_{label}", kind="backtest", label=label, status="completed", created_at=1, config=cfg, result=res, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # Legacy missing providers, empty result, and TV pin/manifest contradictions
                _reject_job("legacy_spy_no_prov", {"dataset_id": "LEGACY:SPY_5Y"}, {"metadata": {"dataset_id": "LEGACY:SPY_5Y", "data_provenance": {}}})
                _reject_job("legacy_csv_no_prov", {"dataset_id": "LEGACY_CSV:FOO"}, {"metadata": {"dataset_id": "LEGACY_CSV:FOO", "data_provenance": {"dataset_id": "LEGACY_CSV:FOO"}}})
                _reject_job("legacy_empty_result", {"dataset_id": "LEGACY:SPY_5Y"}, {})
                _reject_job(
                    "legacy_tv_manifest",
                    {"dataset_id": "LEGACY:SPY_5Y", "input_manifest_id": "a" * 64},
                    {"metadata": {"dataset_id": "LEGACY:SPY_5Y", "data_provenance": {"provider": "legacy_csv", "dataset_id": "LEGACY:SPY_5Y"}}},
                )

                # Contradictory result.metadata.dataset_id across two TV symbols
                bad_meta_ds = json.loads(json.dumps(bt_res))
                bad_meta_ds["metadata"]["dataset_id"] = "AMEX:SPY"
                _reject_job("aapl_vs_spy_meta_ds", bt_cfg, bad_meta_ds)
                bad_meta_msft = json.loads(json.dumps(bt_res))
                bad_meta_msft["metadata"]["dataset_id"] = "NASDAQ:MSFT"
                _reject_job("aapl_vs_msft_meta_ds", bt_cfg, bad_meta_msft)

                # Omitted dataset_id with mocked_loader (with config and with config=None)
                _reject_job("omitted_ds_mocked_cfg", {"strategy": "MACrossover"}, {"metadata": {"strategy": "MACrossover", "data_provenance": {"provider": "mocked_loader"}}})
                _reject_job("omitted_ds_mocked_none_cfg", None, {"metadata": {"data_provenance": {"provider": "mocked_loader"}}})
                _reject_job("omitted_ds_manifest_mocked", None, {"metadata": {"data_provenance": {"provider": "mocked_loader", "input_manifest_id": "a" * 64}}})

                # Empty canonical_symbol must raise PersistenceInvariantError (never IndexError)
                empty_canon = json.loads(json.dumps(bt_res))
                empty_canon["metadata"]["data_provenance"]["canonical_symbol"] = ""
                _reject_job("empty_canonical_symbol", {"dataset_id": "AAPL", "strategy": "MACrossover"}, empty_canon)

                # Positive controls: empty expiry placeholder, non-completed lifecycle, and valid TV job
                store.upsert_job(job_id="exp_ok", kind="backtest", label="expiry", status="completed", created_at=2)
                self.assertEqual(store.get_job_record("exp_ok")["status"], "completed")
                store.upsert_job(job_id="run_ok", kind="backtest", label="running", status="running", created_at=3, config={"dataset_id": "LEGACY:SPY_5Y"}, result={})
                self.assertEqual(store.get_job_record("run_ok")["status"], "running")
                store.upsert_job(job_id="tv_ok", kind="backtest", label="tv", status="completed", created_at=4, config=bt_cfg, result=bt_res, cache=c)
                self.assertEqual(store.get_job_record("tv_ok")["status"], "completed")
            finally:
                store.close()

    def test_cv_fold_completeness_and_cross_container_sequences(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                cv_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, "enable_cv": True, "cv_folds": 3, "cv_purge_gap": 2, "prediction_horizon_bars": 5},
                }
                base = json.loads(json.dumps(engine.run_backtest(cv_cfg, cache=c).to_dict()))

                # 1. None on fold 0 with 999 on fold 1
                m_none = json.loads(json.dumps(base))
                m_none["ml_diagnostics"]["cross_validation"]["folds"][0]["purge_gap"] = None
                m_none["ml_diagnostics"]["cross_validation"]["folds"][1]["purge_gap"] = 999

                # 2. Missing purge_gap key on fold 0 with 999 on fold 1
                m_drop = json.loads(json.dumps(base))
                m_drop["ml_diagnostics"]["cross_validation"]["folds"][0].pop("purge_gap", None)
                m_drop["ml_diagnostics"]["cross_validation"]["folds"][1]["purge_gap"] = 999

                # 3. Different per-fold sequences with identical max (8) across containers
                m_seq = json.loads(json.dumps(base))
                m_seq["metadata"]["params"]["cv_purge_gap"] = 8
                m_seq["ml_diagnostics"]["cross_validation"]["purge_gap"] = 8
                m_seq["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["purge_gap"] = 8
                for idx, val in enumerate((5, 8, 5)):
                    m_seq["ml_diagnostics"]["cross_validation"]["folds"][idx]["purge_gap"] = val
                for idx, val in enumerate((8, 5, 5)):
                    m_seq["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["folds"][idx]["purge_gap"] = val

                for label, bad_res in (("none_gap", m_none), ("missing_gap", m_drop), ("diff_seq", m_seq)):
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cv_cfg, bad_res, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_{label}", kind="backtest", label=label, status="completed", created_at=1, config=cv_cfg, result=bad_res, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                store.save_run("ok_cv_seq", cv_cfg, base, cache=c)
                store.upsert_job(job_id="ok_cv_seq", kind="backtest", label="ok", status="completed", created_at=2, config=cv_cfg, result=base, cache=c)
            finally:
                store.close()

    def test_required_ml_params_and_cross_container_phase4_reconciliation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. Stripped random_state on RF & voting ensemble must reject
                for m_type, extra in (
                    ("random_forest", {"tree_n_estimators": 10, "random_state": 19}),
                    ("voting_ensemble", {"ensemble_members": ["logistic_regression", "xgboost"], "n_epochs": 5, "tree_n_estimators": 10, "random_state": 19}),
                ):
                    cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "params": {"feature_set": "basic", "model_type": m_type, **extra}}
                    res = json.loads(json.dumps(engine.run_backtest(cfg, cache=c).to_dict()))
                    stripped = json.loads(json.dumps(res))
                    stripped["metadata"]["params"].pop("random_state", None)
                    bad_seed_cfg = copy.deepcopy(cfg)
                    bad_seed_cfg["params"]["random_state"] = 27
                    for mode in ("history", "job"):
                        before = tuple(store._conn.iterdump())
                        with self.subTest(model=m_type, mode=mode), self.assertRaises(PersistenceInvariantError):
                            if mode == "history":
                                store.save_run(f"bad_rs_{m_type}", bad_seed_cfg, stripped, cache=c)
                            else:
                                store.upsert_job(job_id=f"bad_rs_{m_type}", kind="backtest", label="bad", status="completed", created_at=1, config=bad_seed_cfg, result=stripped, cache=c)
                        self.assertEqual(before, tuple(store._conn.iterdump()))

                # 2. Basic backtest cross-container mutations
                b_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}}
                b_res = json.loads(json.dumps(engine.run_backtest(b_cfg, cache=c).to_dict()))
                for field, bad_val in (("prediction_horizon_bars", 11), ("lookback_mode", "calendar_time_scaled"), ("feature_set", "extended")):
                    for loc in ("metadata", "metadata_params", "ml_diagnostics"):
                        tampered = json.loads(json.dumps(b_res))
                        if loc == "metadata":
                            tampered["metadata"][field] = bad_val
                        elif loc == "metadata_params":
                            tampered["metadata"]["params"][field] = bad_val
                        else:
                            tampered["ml_diagnostics"][field] = bad_val
                        for mode in ("history", "job"):
                            before = tuple(store._conn.iterdump())
                            with self.subTest(field=field, loc=loc, mode=mode), self.assertRaises(PersistenceInvariantError):
                                if mode == "history":
                                    store.save_run("bad_p4", b_cfg, tampered, cache=c)
                                else:
                                    store.upsert_job(job_id="bad_p4", kind="backtest", label="bad", status="completed", created_at=1, config=b_cfg, result=tampered, cache=c)
                            self.assertEqual(before, tuple(store._conn.iterdump()))

                # 3. Mutated ml_diagnostics.input_manifest_id on macro backtest
                m_res = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                bad_mid = json.loads(json.dumps(m_res))
                bad_mid["ml_diagnostics"]["input_manifest_id"] = "b" * 64
                for mode in ("history", "job"):
                    with self.subTest(case="ml_diag_mid", mode=mode), self.assertRaises(PersistenceInvariantError):
                        if mode == "history":
                            store.save_run("bad_mid", self.h.cfg, bad_mid, cache=c)
                        else:
                            store.upsert_job(job_id="bad_mid", kind="backtest", label="bad", status="completed", created_at=1, config=self.h.cfg, result=bad_mid, cache=c)

                # 4. Positive control: SPY ETF full_quant -> macro fallback persists cleanly
                df, funds, cal = prior.prior.TestAstraPhase4().inputs()
                spy_cache = prior.prior.support.make_stub_cache(root / "spy_cache", {"AMEX:SPY": df}, calendar_df=cal, fundamentals={"AMEX:SPY": funds})
                spy_cfg = {"dataset_id": "AMEX:SPY", "strategy": "PureMLStrategy", "adjustment": "splits", "params": {"feature_set": "full_quant", "model_type": "logistic_regression", "n_epochs": 5}}
                spy_res = json.loads(json.dumps(engine.run_backtest(spy_cfg, cache=spy_cache).to_dict()))
                self.assertEqual(spy_res["ml_diagnostics"]["effective_feature_set"], "macro")
                self.assertIsNotNone(spy_res["ml_diagnostics"]["feature_fallback_reason"])
                store.save_run("ok_spy_fb", spy_cfg, spy_res, cache=spy_cache)
                store.upsert_job(job_id="ok_spy_fb", kind="backtest", label="ok", status="completed", created_at=2, config=spy_cfg, result=spy_res, cache=spy_cache)
            finally:
                store.close()

    def test_top_level_schema_version_alias_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                b_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}}
                b_res = json.loads(json.dumps(engine.run_backtest(b_cfg, cache=c).to_dict()))
                for loc in ("data_provenance", "ml_diagnostics"):
                    tampered = json.loads(json.dumps(b_res))
                    if loc == "data_provenance":
                        tampered["metadata"]["data_provenance"]["schema_version"] = "future_v99"
                    else:
                        tampered["ml_diagnostics"]["schema_version"] = "future_v99"
                    for mode in ("history", "job"):
                        before = tuple(store._conn.iterdump())
                        with self.subTest(loc=loc, mode=mode), self.assertRaises(PersistenceInvariantError):
                            if mode == "history":
                                store.save_run("bad_alias", b_cfg, tampered, cache=c)
                            else:
                                store.upsert_job(job_id="bad_alias", kind="backtest", label="bad", status="completed", created_at=1, config=b_cfg, result=tampered, cache=c)
                        self.assertEqual(before, tuple(store._conn.iterdump()))
            finally:
                store.close()

    def test_direct_sweep_and_job_manager_reject_raw_non_dict_axes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(history_store=store, cache=c)
            try:
                base_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 5},
                    **self.h.axes,
                }
                pair_list_x = [["name", "entry_threshold"], ["min", 0.45], ["max", 0.55], ["steps", 2]]
                pair_list_y = [["name", "exit_threshold"], ["min", 0.25], ["max", 0.35], ["steps", 2]]
                for label, override in (
                    ("x_int", {"x_axis": 123}),
                    ("y_int", {"y_axis": 123}),
                    ("x_pairs", {"x_axis": pair_list_x}),
                    ("y_pairs", {"y_axis": pair_list_y}),
                ):
                    bad = {**base_cfg, **override}
                    with self.subTest(case=label):
                        with self.assertRaises(ValueError):
                            sweep.run_parameter_sweep(bad, cache=c)
                        with self.assertRaises(ValueError):
                            jm.submit(bad, kind="sweep")
                self.assertEqual(store.list_jobs(), [])
            finally:
                jm.shutdown(wait=True)
                store.close()

    def test_wfa_ml_folds_require_model_type_and_fixed_thresholds(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                wfa_cfg = {**self.h.cfg, "n_folds": 3, "train_ratio": 0.5}
                wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)))

                bad_null = json.loads(json.dumps(wfa_res))
                bad_null["folds"][2]["best_params"]["model_type"] = None
                bad_thr = json.loads(json.dumps(wfa_res))
                bad_thr["folds"][2]["best_params"]["entry_threshold"] = 0.88
                bad_missing_thr = json.loads(json.dumps(wfa_res))
                bad_missing_thr["folds"][2]["best_params"].pop("exit_threshold", None)

                for label, bad_res in (("null_model", bad_null), ("bad_thr", bad_thr), ("missing_thr", bad_missing_thr)):
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_{label}", kind="wfa", label="bad", status="completed", created_at=1, config=wfa_cfg, result=bad_res, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                store.upsert_job(job_id="ok_wfa_r21", kind="wfa", label="ok", status="completed", created_at=2, config=wfa_cfg, result=wfa_res, cache=c)
            finally:
                store.close()

    def test_legacy_save_run_rejects_tv_pins_and_protects_gc(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                base_cfg = {"dataset_id": "LEGACY:SPY_5Y", "strategy": "MACrossover"}
                base_res = {
                    "metadata": {
                        "dataset_id": "LEGACY:SPY_5Y",
                        "strategy": "MACrossover",
                        "data_provenance": {
                            "provider": "legacy_csv",
                            "dataset_id": "LEGACY:SPY_5Y",
                            "snapshot_sha256": "c" * 64,
                        },
                    }
                }
                bad_cases = [
                    ("top_input_manifest", {**base_cfg, "input_manifest_id": "a" * 64}, base_res),
                    ("prm_input_manifest", {**base_cfg, "params": {"input_manifest_id": "a" * 64}}, base_res),
                    ("prm_snap_sha", {**base_cfg, "params": {"snapshot_sha256": "a" * 64}}, base_res),
                    ("prm_replay_mid", {**base_cfg, "params": {"replay_manifest_id": "a" * 64}}, base_res),
                    ("prm_exp_ver", {**base_cfg, "params": {"expected_dataset_version": 1}}, base_res),
                    (
                        "prov_input_manifest",
                        base_cfg,
                        {"metadata": {**base_res["metadata"], "data_provenance": {**base_res["metadata"]["data_provenance"], "input_manifest_id": "a" * 64}}},
                    ),
                    (
                        "prov_replay_mid",
                        base_cfg,
                        {"metadata": {**base_res["metadata"], "data_provenance": {**base_res["metadata"]["data_provenance"], "replay_manifest_id": "a" * 64}}},
                    ),
                    (
                        "prov_ds_ver",
                        base_cfg,
                        {"metadata": {**base_res["metadata"], "data_provenance": {**base_res["metadata"]["data_provenance"], "dataset_version": 1}}},
                    ),
                    (
                        "prov_cal_sha",
                        base_cfg,
                        {"metadata": {**base_res["metadata"], "data_provenance": {**base_res["metadata"]["data_provenance"], "calendar_snapshot_sha256": "a" * 64}}},
                    ),
                    (
                        "prov_fund_sha",
                        base_cfg,
                        {"metadata": {**base_res["metadata"], "data_provenance": {**base_res["metadata"]["data_provenance"], "fundamentals_snapshot_sha256": "a" * 64}}},
                    ),
                    (
                        "prov_snap_refs",
                        base_cfg,
                        {"metadata": {**base_res["metadata"], "data_provenance": {**base_res["metadata"]["data_provenance"], "snapshot_refs": [{"kind": "calendar", "snapshot_sha256": "a" * 64}]}}},
                    ),
                    (
                        "meta_input_manifest",
                        base_cfg,
                        {"metadata": {**base_res["metadata"], "input_manifest_id": "a" * 64}},
                    ),
                    (
                        "ml_diag_input_manifest",
                        base_cfg,
                        {**base_res, "ml_diagnostics": {"input_manifest_id": "a" * 64}},
                    ),
                ]
                for label, cfg_b, res_b in bad_cases:
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"leg_{label}", cfg_b, json.loads(json.dumps(res_b)), cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(
                                job_id=f"leg_{label}",
                                kind="backtest",
                                label=label,
                                status="completed",
                                created_at=1,
                                config=cfg_b,
                                result=json.loads(json.dumps(res_b)),
                                cache=c,
                            )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # Positive control: genuine legacy CSV provenance (real disposable file) persists and GC stays ok
                leg_dir = root / "leg_csv"
                leg_dir.mkdir()
                idx_d = pd.date_range("2022-01-03", periods=60, freq="B", name="Date")
                cl_d = 100.0 + np.sin(np.arange(len(idx_d)))
                pd.DataFrame({"Open": cl_d, "High": cl_d + 1.0, "Low": cl_d - 1.0, "Close": cl_d, "Volume": 100_000.0}, index=idx_d).to_csv(leg_dir / "DISP.csv")
                with patch.object(engine, "DATA_DIR", leg_dir):
                    ok_leg_cfg = {"dataset_id": "LEGACY_CSV:DISP", "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}}
                    ok_leg_res = json.loads(json.dumps(engine.run_backtest(ok_leg_cfg).to_dict()))
                    store.save_run("leg_ok", ok_leg_cfg, ok_leg_res, cache=c)
                    store.upsert_job(
                        job_id="leg_job_ok", kind="backtest", label="leg_ok", status="completed",
                        created_at=2, config=ok_leg_cfg, result=ok_leg_res, cache=c,
                    )
                self.assertEqual(c.prune_unreferenced_snapshots(store, dry_run=True)["status"], "ok")
            finally:
                store.close()

    def test_upsert_job_verifies_logical_key_version_and_effective_symbol(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                bt_cfg = {
                    "dataset_id": "AAPL",
                    "strategy": "MACrossover",
                    "adjustment": "splits",
                    "params": {"short_window": 10, "long_window": 30},
                }
                bt_res = json.loads(json.dumps(engine.run_backtest(bt_cfg, cache=c).to_dict()))
                mutations = [
                    ("canonical_nyse", lambda r: r["metadata"]["data_provenance"].__setitem__("canonical_symbol", "NYSE:AAPL")),
                    ("effective_symbol_nyse", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_symbol", "NYSE:AAPL")),
                    ("instrument_canonical_nyse", lambda r: r["metadata"]["data_provenance"].__setitem__("instrument", {"canonical_symbol": "NYSE:AAPL"})),
                    ("effective_adjustment_none", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_adjustment", "none")),
                    ("effective_session_extended", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_session_type", "extended")),
                    ("dataset_version_none", lambda r: r["metadata"]["data_provenance"].__setitem__("dataset_version", None)),
                ]
                for label, mutate in mutations:
                    tampered = json.loads(json.dumps(bt_res))
                    mutate(tampered)
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run(f"bad_{label}", bt_cfg, tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(
                                job_id=f"bad_{label}", kind="backtest", label=label, status="completed",
                                created_at=1, config=bt_cfg, result=tampered, cache=c,
                            )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                store.save_run("ok_lk", bt_cfg, bt_res, cache=c)
                store.upsert_job(
                    job_id="ok_lk", kind="backtest", label="ok", status="completed",
                    created_at=2, config=bt_cfg, result=bt_res, cache=c,
                )
            finally:
                store.close()

    def test_stripped_summary_fake_fallback_and_cross_container_reconciliation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                def _reject_both(label: str, cfg: dict, res: dict) -> None:
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg, res, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(
                                job_id=f"bad_{label}", kind="backtest", label=label, status="completed",
                                created_at=1, config=cfg, result=res, cache=c,
                            )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 1. Stripped fitted_transforms_summary on basic/extended ML runs
                for fs in ("basic", "extended"):
                    cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "params": {"feature_set": fs, "model_type": "logistic_regression", "n_epochs": 5},
                    }
                    res = json.loads(json.dumps(engine.run_backtest(cfg, cache=c).to_dict()))
                    stripped = json.loads(json.dumps(res))
                    stripped["metadata"]["data_provenance"].pop("fitted_transforms_summary", None)
                    stripped["metadata"]["params"]["prediction_horizon_bars"] = 11
                    stripped["ml_diagnostics"]["lookback_mode"] = "calendar_time_scaled"
                    stripped["ml_diagnostics"]["input_manifest_id"] = "b" * 64
                    _reject_both(f"stripped_summary_{fs}", cfg, stripped)

                    # 2. Fake feature_fallback_reason on basic/extended run
                    fake_fb = json.loads(json.dumps(res))
                    other_fs = "extended" if fs == "basic" else "basic"
                    fake_fb["ml_diagnostics"]["feature_set"] = other_fs
                    fake_fb["ml_diagnostics"]["effective_feature_set"] = other_fs
                    fake_fb["ml_diagnostics"]["feature_fallback_reason"] = "fake_reason"
                    _reject_both(f"fake_fallback_{fs}", cfg, fake_fb)

                    # 3. Unhashable version fields must raise PersistenceInvariantError (never TypeError)
                    for target, field, val in (
                        ("prov_schema_list", "schema_version", ["phase4_quant_v1"]),
                        ("prov_fsv_list", "feature_schema_version", ["phase4_quant_v1"]),
                        ("diag_tv_dict", "transform_version", {"v": 1}),
                    ):
                        bad_ver = json.loads(json.dumps(res))
                        if target.startswith("prov_"):
                            bad_ver["metadata"]["data_provenance"][field] = val
                        else:
                            bad_ver["ml_diagnostics"][field] = val
                        _reject_both(f"unhashable_{fs}_{target}", cfg, bad_ver)

                # 4. Macro cross-container reference & Phase 4 setting reconciliation
                m_res = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                macro_mutations = [
                    ("params_input_manifest", lambda r: r["metadata"]["params"].__setitem__("input_manifest_id", "b" * 64)),
                    ("params_cal_sha", lambda r: r["metadata"]["params"].__setitem__("calendar_snapshot_sha256", "b" * 64)),
                    ("params_eff_fs_basic", lambda r: r["metadata"]["params"].__setitem__("effective_feature_set", "basic")),
                    ("prov_fund_lag_999", lambda r: r["metadata"]["data_provenance"].__setitem__("fundamental_lag_days", 999)),
                    ("diag_snap_sha", lambda r: r["ml_diagnostics"].__setitem__("snapshot_sha256", "b" * 64)),
                ]
                for label, mutate in macro_mutations:
                    bad_m = json.loads(json.dumps(m_res))
                    mutate(bad_m)
                    _reject_both(label, self.h.cfg, bad_m)

                # 5. Positive control: SPY ETF full_quant -> macro fallback persists cleanly
                df, funds, cal = prior.prior.TestAstraPhase4().inputs()
                spy_cache = prior.prior.support.make_stub_cache(
                    root / "spy_cache", {"AMEX:SPY": df}, calendar_df=cal, fundamentals={"AMEX:SPY": funds}
                )
                spy_cfg = {
                    "dataset_id": "AMEX:SPY",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "full_quant", "model_type": "logistic_regression", "n_epochs": 5},
                }
                spy_res = json.loads(json.dumps(engine.run_backtest(spy_cfg, cache=spy_cache).to_dict()))
                self.assertEqual(spy_res["ml_diagnostics"]["effective_feature_set"], "macro")
                self.assertIsNotNone(spy_res["ml_diagnostics"]["feature_fallback_reason"])
                store.save_run("ok_spy_fb_r22", spy_cfg, spy_res, cache=spy_cache)
                store.upsert_job(
                    job_id="ok_spy_fb_r22", kind="backtest", label="ok", status="completed",
                    created_at=2, config=spy_cfg, result=spy_res, cache=spy_cache,
                )
            finally:
                store.close()

    def test_cv_missing_folds_missing_ml_diag_and_fabricated_purge_rejected(self) -> None:
        bars = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
        cal = prior.prior.support._make_calendar_df("2022-01-03", 24)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = prior.prior.support.make_stub_cache(root / "cache", {"NASDAQ:AAPL": bars}, calendar_df=cal)
            store = RunHistoryStore(root / "runs.db")
            try:
                for mode in ("bar_native", "trading_day_scaled", "calendar_time_scaled"):
                    cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "interval": "1h",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "params": {
                            "feature_set": "basic",
                            "model_type": "logistic_regression",
                            "n_epochs": 5,
                            "enable_cv": True,
                            "cv_folds": 3,
                            "cv_purge_gap": 2,
                            "prediction_horizon_bars": 5,
                            "lookback_mode": mode,
                        },
                    }
                    base = json.loads(json.dumps(engine.run_backtest(cfg, cache=c).to_dict()))
                    store.save_run(f"ok_cv_r22_{mode}", cfg, base, cache=c)
                    store.upsert_job(
                        job_id=f"ok_cv_r22_{mode}", kind="backtest", label=mode, status="completed",
                        created_at=1, config=cfg, result=base, cache=c,
                    )

                    def _fab_none_999(r: dict) -> None:
                        r["ml_diagnostics"]["cross_validation"]["folds"] = None
                        r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["folds"] = None
                        r["ml_diagnostics"]["cross_validation"]["purge_gap"] = 999
                        r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["purge_gap"] = 999
                        r["metadata"]["params"]["cv_purge_gap"] = 999

                    mutations = [
                        ("folds_none_fab_999", _fab_none_999),
                        ("ml_folds_popped", lambda r: r["ml_diagnostics"]["cross_validation"].pop("folds", None)),
                        ("both_folds_popped", lambda r: (r["ml_diagnostics"]["cross_validation"].pop("folds", None), r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"].pop("folds", None))),
                        ("ml_diag_popped", lambda r: r.pop("ml_diagnostics", None)),
                        ("strip_req_gap", lambda r: (r["metadata"]["params"].pop("cv_requested_purge_gap", None), r["ml_diagnostics"]["cross_validation"].pop("requested_purge_gap", None), r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"].pop("requested_purge_gap", None))),
                        ("strip_min_gap", lambda r: (r["metadata"]["params"].pop("cv_min_purge_gap", None), r["ml_diagnostics"]["cross_validation"].pop("min_purge_gap", None), r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"].pop("min_purge_gap", None))),
                    ]
                    if mode == "bar_native":
                        def _fab_bn_999(r: dict) -> None:
                            for cv_obj in (r["ml_diagnostics"]["cross_validation"], r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]):
                                cv_obj["purge_gap"] = 999
                                for f_obj in cv_obj["folds"]:
                                    f_obj["purge_gap"] = 999
                            r["metadata"]["params"]["cv_purge_gap"] = 999
                        mutations.append(("bar_native_all_folds_999", _fab_bn_999))
                    else:
                        def _diff_seq(r: dict) -> None:
                            ml_f = r["ml_diagnostics"]["cross_validation"]["folds"]
                            ml_f[0]["purge_gap"], ml_f[1]["purge_gap"] = ml_f[1]["purge_gap"], ml_f[0]["purge_gap"]
                            if ml_f[0]["purge_gap"] == ml_f[1]["purge_gap"]:
                                ml_f[0]["purge_gap"] += 1
                                r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["folds"][2]["purge_gap"] = ml_f[0]["purge_gap"]
                                top = max(f["purge_gap"] for f in ml_f)
                                r["ml_diagnostics"]["cross_validation"]["purge_gap"] = top
                                r["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["purge_gap"] = top
                                r["metadata"]["params"]["cv_purge_gap"] = top
                        mutations.append(("diff_scaled_seq", _diff_seq))

                    for label, mutate in mutations:
                        bad_r = json.loads(json.dumps(base))
                        mutate(bad_r)
                        before = tuple(store._conn.iterdump())
                        with self.subTest(mode=mode, case=label):
                            with self.assertRaises(PersistenceInvariantError):
                                store.save_run(f"bad_{mode}_{label}", cfg, bad_r, cache=c)
                            with self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(
                                    job_id=f"bad_{mode}_{label}", kind="backtest", label=label, status="completed",
                                    created_at=2, config=cfg, result=bad_r, cache=c,
                                )
                        self.assertEqual(before, tuple(store._conn.iterdump()))
            finally:
                store.close()

    def test_wfa_model_specific_fold_params_and_metadata_aliases(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                def _reject_wfa(label: str, cfg: dict, res: dict) -> None:
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=f"bad_{label}", kind="wfa", label=label, status="completed",
                            created_at=1, config=cfg, result=res, cache=c,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 1. XGBoost WFA HPO OFF
                xgb_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "tree_max_depth": 3, "tree_n_estimators": 10},
                }
                xgb_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(xgb_cfg, cache=c)))
                for label, fn in (
                    ("drop_md", lambda r: r["folds"][1]["best_params"].pop("max_depth")),
                    ("drop_trees", lambda r: r["folds"][1]["best_params"].pop("trees")),
                    ("md_999", lambda r: r["folds"][1]["best_params"].__setitem__("max_depth", 999)),
                    ("trees_999", lambda r: r["folds"][1]["best_params"].__setitem__("trees", 999)),
                    ("purge_alias", lambda r: r["metadata"].__setitem__("purge_gap_bars", 99)),
                    ("horizon_alias", lambda r: r["metadata"].__setitem__("target_horizon_bars", 99)),
                ):
                    bad = json.loads(json.dumps(xgb_res))
                    fn(bad)
                    _reject_wfa(f"xgb_{label}", xgb_cfg, bad)
                store.upsert_job(job_id="ok_xgb_wfa", kind="wfa", label="ok", status="completed", created_at=2, config=xgb_cfg, result=xgb_res, cache=c)

                # 2. XGBoost WFA HPO ON
                hpo_cfg = {
                    **xgb_cfg,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True},
                }
                hpo_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(hpo_cfg, cache=c)))
                for label, fn in (
                    ("hpo_drop_md", lambda r: r["folds"][1]["best_params"].pop("max_depth")),
                    ("hpo_drop_trees", lambda r: r["folds"][1]["best_params"].pop("trees")),
                    ("hpo_null_lr", lambda r: r["folds"][1]["best_params"].__setitem__("tree_lr", None)),
                ):
                    bad = json.loads(json.dumps(hpo_res))
                    fn(bad)
                    _reject_wfa(label, hpo_cfg, bad)
                store.upsert_job(job_id="ok_hpo_wfa", kind="wfa", label="ok", status="completed", created_at=3, config=hpo_cfg, result=hpo_res, cache=c)

                # 3. Voting ensemble WFA
                ens_cfg = {
                    **xgb_cfg,
                    "params": {
                        "feature_set": "basic",
                        "model_type": "voting_ensemble",
                        "ensemble_members": ["logistic_regression", "xgboost"],
                        "n_epochs": 5,
                        "tree_n_estimators": 10,
                    },
                }
                ens_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(ens_cfg, cache=c)))
                for label, fn in (
                    ("ens_members", lambda r: r["folds"][1]["best_params"].__setitem__("members", "logistic_regression+random_forest")),
                    ("ens_weight", lambda r: r["folds"][1]["best_params"].__setitem__("weighting", "equal")),
                ):
                    bad = json.loads(json.dumps(ens_res))
                    fn(bad)
                    _reject_wfa(label, ens_cfg, bad)
                store.upsert_job(job_id="ok_ens_wfa", kind="wfa", label="ok", status="completed", created_at=4, config=ens_cfg, result=ens_res, cache=c)

                # 4. PyTorch MLP WFA HPO OFF
                mlp_cfg = {
                    **xgb_cfg,
                    "params": {"feature_set": "basic", "model_type": "mlp", "torch_epochs": 2, "hidden_dim": 16},
                }
                mlp_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(mlp_cfg, cache=c)))
                for label, fn in (
                    ("mlp_drop_hd", lambda r: r["folds"][1]["best_params"].pop("hidden_dim")),
                    ("mlp_hd_99", lambda r: r["folds"][1]["best_params"].__setitem__("hidden_dim", 99)),
                    ("mlp_bad_sl", lambda r: r["folds"][1]["best_params"].__setitem__("seq_len", 10)),
                ):
                    bad = json.loads(json.dumps(mlp_res))
                    fn(bad)
                    _reject_wfa(label, mlp_cfg, bad)
                store.upsert_job(job_id="ok_mlp_wfa", kind="wfa", label="ok", status="completed", created_at=5, config=mlp_cfg, result=mlp_res, cache=c)
            finally:
                store.close()

    def test_strict_fixed_params_and_malformed_sweep_axes_across_entrypoints(self) -> None:
        from fastapi.testclient import TestClient
        from app import create_app

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(history_store=store, cache=c)
            app = create_app(db_path=root / "api.db", cache=c)
            try:
                rsi_axes = {
                    "x_axis": {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                    "y_axis": {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2},
                }
                valid_rsi_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "RSIMeanReversion",
                    "adjustment": "splits",
                    "params": {"time_window": 14},
                    **rsi_axes,
                }
                valid_rsi_res = json.loads(json.dumps(sweep.run_parameter_sweep(valid_rsi_cfg, cache=c)))

                with TestClient(app) as client:
                    # 1. Invalid fixed time_window ("14", 14.5, True) rejected across API, jobs, sweep, and persistence
                    for bad_tw in ("14", 14.5, True):
                        bad_cfg = {**valid_rsi_cfg, "params": {"time_window": bad_tw}}
                        with self.subTest(bad_tw=bad_tw):
                            resp = client.post("/api/sweeps", json=bad_cfg)
                            self.assertEqual(resp.status_code, 422, resp.text)
                            with self.assertRaises(ValueError):
                                jm.submit(bad_cfg, kind="sweep")
                            with self.assertRaises(ValueError):
                                sweep.run_parameter_sweep(bad_cfg, cache=c)
                            with self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(
                                    job_id=f"bad_tw_{type(bad_tw).__name__}",
                                    kind="sweep",
                                    label="bad",
                                    status="completed",
                                    created_at=1,
                                    config=bad_cfg,
                                    result=valid_rsi_res,
                                    cache=c,
                                )
                    self.assertEqual(app.state.history_store.list_jobs(), [])

                # 2. Non-dict params (int & pair-list) rejected cleanly without AttributeError/TypeError
                hyb_axes = {
                    "x_axis": {"name": "threshold", "type": "number", "min": 0.2, "max": 0.4, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                }
                for label, bad_prm in (("int", 123), ("pairs", [["base_strategy", "MACrossover"]])):
                    with self.subTest(bad_params=label):
                        with self.assertRaises(ValueError):
                            jm.submit({"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "adjustment": "splits", "params": bad_prm, **hyb_axes}, kind="sweep")
                        with self.assertRaises(ValueError):
                            engine.run_backtest({"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "adjustment": "splits", "params": bad_prm}, cache=c)
                        with self.assertRaises(ValueError):
                            sweep.run_parameter_sweep({"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "adjustment": "splits", "params": bad_prm, **hyb_axes}, cache=c)
                        with self.assertRaises(ValueError):
                            walk_forward.run_walk_forward_analysis({"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "adjustment": "splits", "n_folds": 3, "train_ratio": 0.5, "params": bad_prm}, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_prm_{label}", {"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "params": bad_prm}, valid_rsi_res, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_prm_{label}", kind="sweep", label="bad", status="completed", created_at=1, config={"dataset_id": "NASDAQ:AAPL", "strategy": "MLHybridStrategy", "params": bad_prm, **hyb_axes}, result=valid_rsi_res, cache=c)

                # 3. Unhashable axis type=[] raises ValueError (never TypeError)
                bad_type_cfg = {
                    **valid_rsi_cfg,
                    "x_axis": {"name": "oversold", "type": [], "min": 20, "max": 30, "steps": 2},
                }
                with self.assertRaises(ValueError):
                    sweep.run_parameter_sweep(bad_type_cfg, cache=c)
                with self.assertRaises(ValueError):
                    jm.submit(bad_type_cfg, kind="sweep")

                # 4. Persistence rejects result.x_axis=[] and explicit None axes, preserves omitted axes
                bad_res_ax = json.loads(json.dumps(valid_rsi_res))
                bad_res_ax["x_axis"] = []
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_res_ax", kind="sweep", label="bad", status="completed", created_at=1, config=valid_rsi_cfg, result=bad_res_ax, cache=c)
                explicit_none_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "RSIMeanReversion",
                    "adjustment": "splits",
                    "params": {"time_window": 14},
                    "x_axis": None,
                    "y_axis": None,
                }
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_none_ax", kind="sweep", label="bad", status="completed", created_at=1, config=explicit_none_cfg, result=valid_rsi_res, cache=c)
                omitted_ax_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "RSIMeanReversion",
                    "adjustment": "splits",
                    "params": {"time_window": 14},
                }
                store.upsert_job(job_id="ok_omitted_ax", kind="sweep", label="ok", status="completed", created_at=2, config=omitted_ax_cfg, result=valid_rsi_res, cache=c)
                self.assertEqual(store.get_job_record("ok_omitted_ax")["status"], "completed")
                self.assertEqual([j["job_id"] for j in store.list_jobs()], ["ok_omitted_ax"])
            finally:
                if app.state.job_manager is not None:
                    app.state.job_manager.shutdown(wait=True)
                if app.state.history_store is not None:
                    app.state.history_store.close()
                jm.shutdown(wait=True)
                store.close()

    def test_upsert_job_transition_and_portfolio_cannot_poison_gc(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                bt_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 10, "long_window": 30}}
                bt_res = json.loads(json.dumps(engine.run_backtest(bt_cfg, cache=c).to_dict()))
                tampered_nyse = json.loads(json.dumps(bt_res))
                tampered_nyse["metadata"]["data_provenance"]["canonical_symbol"] = "NYSE:AAPL"

                # (A) Legacy queued job with bad input_manifest_id cannot be promoted via empty placeholder
                store.upsert_job(
                    job_id="q_leg", kind="backtest", label="q_leg", status="queued", created_at=1,
                    config={"dataset_id": "LEGACY:SPY_5Y", "input_manifest_id": "a" * 64}, result=None, cache=c,
                )
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="q_leg", kind="backtest", label="q_leg", status="completed", created_at=1, config=None, result=None, cache=c)
                self.assertEqual(store.get_job_record("q_leg")["status"], "queued")

                # (B) Tampered TV running job cannot be promoted via empty placeholder
                store.upsert_job(
                    job_id="q_tv", kind="backtest", label="q_tv", status="running", created_at=2,
                    config=bt_cfg, result=tampered_nyse, cache=c,
                )
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="q_tv", kind="backtest", label="q_tv", status="completed", created_at=2, config=None, result=None, cache=c)
                self.assertEqual(store.get_job_record("q_tv")["status"], "running")

                # (C) Completing queued legacy job with clean legacy config overwrites stale config_json
                leg_dir = root / "leg_csv_q"
                leg_dir.mkdir()
                idx_q = pd.date_range("2022-01-03", periods=60, freq="B", name="Date")
                cl_q = 100.0 + np.sin(np.arange(len(idx_q)))
                pd.DataFrame({"Open": cl_q, "High": cl_q + 1.0, "Low": cl_q - 1.0, "Close": cl_q, "Volume": 100_000.0}, index=idx_q).to_csv(leg_dir / "DISP.csv")
                with patch.object(engine, "DATA_DIR", leg_dir):
                    clean_leg_cfg = {"dataset_id": "LEGACY_CSV:DISP", "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}}
                    clean_leg_res = json.loads(json.dumps(engine.run_backtest(clean_leg_cfg).to_dict()))
                    store.upsert_job(
                        job_id="q_leg", kind="backtest", label="q_leg", status="completed", created_at=1,
                        config=clean_leg_cfg, result=clean_leg_res, cache=c,
                    )
                rec_leg = store.get_job_record("q_leg")
                self.assertEqual(rec_leg["status"], "completed")
                self.assertNotIn("input_manifest_id", rec_leg["config"])

                # (D) Completed portfolio job with arbitrary manifest id does not poison GC
                store.upsert_job(
                    job_id="port_1", kind="portfolio", label="port", status="completed", created_at=3,
                    config={"input_manifest_id": "b" * 64}, result={"metadata": {"data_provenance": {"input_manifest_id": "b" * 64}}}, cache=c,
                )
                self.assertEqual(c.prune_unreferenced_snapshots(store, dry_run=True)["status"], "ok")

                # Positive control: fresh empty expiry placeholder still succeeds
                store.upsert_job(job_id="exp_fresh", kind="backtest", label="expiry", status="completed", created_at=4)
                self.assertEqual(store.get_job_record("exp_fresh")["status"], "completed")
            finally:
                store.close()

    def test_unhashable_manifest_versions_and_provider_raise_domain_errors(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                base = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                orig_mid = base["metadata"]["data_provenance"]["input_manifest_id"]
                orig_body = c.read_input_manifest(orig_mid)

                for field, bad_val in (("schema_version", ["input_manifest_v1"]), ("feature_schema_version", ["phase4_quant_v1"])):
                    bad_body = copy.deepcopy(orig_body)
                    bad_body[field] = bad_val
                    bad_mid = _write_raw_manifest(c, bad_body)
                    with self.subTest(manifest_field=field):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            engine.run_backtest({**self.h.cfg, "input_manifest_id": bad_mid}, cache=c)
                        tampered = json.loads(json.dumps(base))
                        tampered["metadata"]["data_provenance"]["input_manifest_id"] = bad_mid
                        tampered["ml_diagnostics"]["input_manifest_id"] = bad_mid
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run("bad_um_res", self.h.cfg, tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id="bad_um_res", kind="backtest", label="bad", status="completed", created_at=1, config=self.h.cfg, result=tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run("bad_um_src", {**self.h.cfg, "input_manifest_id": bad_mid}, base, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id="bad_um_src", kind="backtest", label="bad", status="completed", created_at=1, config={**self.h.cfg, "input_manifest_id": bad_mid}, result=base, cache=c)

                malformed_cases = [
                    ("prov_provider_list", self.h.cfg, lambda r: r["metadata"]["data_provenance"].__setitem__("provider", ["tradingview"])),
                    ("cfg_fs_list", {**self.h.cfg, "feature_set": ["macro"]}, lambda r: None),
                    ("prov_req_fs_list", self.h.cfg, lambda r: r["metadata"]["data_provenance"].__setitem__("requested_feature_set", ["macro"])),
                    ("cfg_mid_list", {**self.h.cfg, "input_manifest_id": ["a" * 64]}, lambda r: None),
                    ("cfg_mid_empty", {**self.h.cfg, "input_manifest_id": ""}, lambda r: None),
                    ("diag_hpo_list", self.h.cfg, lambda r: r["ml_diagnostics"].__setitem__("hpo", ["bad"])),
                    ("diag_cv_list", self.h.cfg, lambda r: r["ml_diagnostics"].__setitem__("cross_validation", [1])),
                ]
                for label, cfg_m, mutate in malformed_cases:
                    tampered = json.loads(json.dumps(base))
                    mutate(tampered)
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg_m, tampered, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_{label}", kind="backtest", label=label, status="completed", created_at=1, config=cfg_m, result=tampered, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))
            finally:
                store.close()

    def test_explicit_none_hpo_cv_params_rejected_across_entrypoints(self) -> None:
        from fastapi.testclient import TestClient
        from app import create_app

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            jm = BacktestJobManager(history_store=store, cache=c)
            app = create_app(db_path=root / "api.db", cache=c)
            try:
                good_hpo_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True},
                }
                good_hpo_res = json.loads(json.dumps(engine.run_backtest(good_hpo_cfg, cache=c).to_dict()))
                good_cv_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, "enable_cv": True, "cv_folds": 3},
                }
                good_cv_res = json.loads(json.dumps(engine.run_backtest(good_cv_cfg, cache=c).to_dict()))

                bad_cases = [
                    ("hpo_budget_none", {**good_hpo_cfg, "params": {**good_hpo_cfg["params"], "hpo_budget": None}}, good_hpo_res, "backtest"),
                    ("hpo_metric_none", {**good_hpo_cfg, "params": {**good_hpo_cfg["params"], "hpo_metric": None}}, good_hpo_res, "backtest"),
                    ("cv_mode_none", {**good_cv_cfg, "params": {**good_cv_cfg["params"], "cv_mode": None}}, good_cv_res, "backtest"),
                ]
                with TestClient(app) as client:
                    for label, bad_cfg, ctrl_res, kind in bad_cases:
                        with self.subTest(case=label):
                            self.assertEqual(client.post("/api/backtest", json=bad_cfg).status_code, 422)
                            self.assertEqual(client.post("/api/runs", json=bad_cfg).status_code, 422)
                            if label != "cv_mode_none":
                                wfa_bad = {**bad_cfg, "n_folds": 3, "train_ratio": 0.5}
                                self.assertEqual(client.post("/api/wfa", json=wfa_bad).status_code, 422)
                            with self.assertRaises(ValueError):
                                engine.run_backtest(bad_cfg, cache=c)
                            with self.assertRaises(ValueError):
                                jm.submit(bad_cfg, kind=kind)
                            with self.assertRaises(PersistenceInvariantError):
                                store.save_run(f"bad_{label}", bad_cfg, ctrl_res, cache=c)
                            with self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(job_id=f"bad_{label}", kind=kind, label=label, status="completed", created_at=1, config=bad_cfg, result=ctrl_res, cache=c)
                    self.assertEqual(app.state.history_store.list_jobs(), [])
            finally:
                if app.state.job_manager is not None:
                    app.state.job_manager.shutdown(wait=True)
                if app.state.history_store is not None:
                    app.state.history_store.close()
                jm.shutdown(wait=True)
                store.close()

    def test_fabricated_folds_falsy_prov_strict_types_and_full_cross_container_reconciliation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                def _reject_both(label: str, cfg: dict, res: dict, *, kind: str = "backtest") -> None:
                    before = tuple(store._conn.iterdump())
                    with self.subTest(case=label):
                        if kind == "backtest":
                            with self.assertRaises(PersistenceInvariantError):
                                store.save_run(f"bad_{label}", cfg, res, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_{label}", kind=kind, label=label, status="completed", created_at=1, config=cfg, result=res, cache=c)
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                b_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5},
                }
                b_res = json.loads(json.dumps(engine.run_backtest(b_cfg, cache=c).to_dict()))

                mutations = [
                    ("fab_folds_fb", lambda r: (r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("folds", []), r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("feature_fallback_reason", "invented"), r["ml_diagnostics"].__setitem__("feature_fallback_reason", "invented"))),
                    ("only_folds_empty", lambda r: r["metadata"]["data_provenance"].__setitem__("fitted_transforms_summary", {"folds": []})),
                    ("prov_empty_eff_adj", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_adjustment", "")),
                    ("prov_empty_eff_sess", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_session_type", "")),
                    ("prov_empty_interval", lambda r: r["metadata"]["data_provenance"].__setitem__("interval", "")),
                    ("params_strip_p4", lambda r: [r["metadata"]["params"].pop(k, None) for k in ("split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days", "include_missing_flags", "non_equity_fallback")]),
                    ("diag_null_p4_and_mt", lambda r: r["ml_diagnostics"].update({"model_type": None, "split_policy": None, "lookback_mode": None, "prediction_horizon_bars": None, "fundamental_lag_days": None, "include_missing_flags": None, "non_equity_fallback": None})),
                    ("diag_missing_flags_int", lambda r: r["ml_diagnostics"].__setitem__("include_missing_flags", 0)),
                    ("meta_ds_ver_bool", lambda r: r["metadata"].__setitem__("dataset_version", True)),
                    ("params_ds_ver_bool", lambda r: r["metadata"]["params"].__setitem__("dataset_version", True)),
                    ("diag_ds_ver_bool", lambda r: r["ml_diagnostics"].__setitem__("dataset_version", True)),
                    ("sum_snap_sha", lambda r: r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("snapshot_sha256", "d" * 64)),
                    ("sum_canon_sym", lambda r: r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("canonical_symbol", "NYSE:X")),
                    ("sum_interval", lambda r: r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("interval", "1h")),
                    ("sum_horizon", lambda r: r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("prediction_horizon_bars", 77)),
                    ("sum_lookback", lambda r: r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("lookback_mode", "calendar_time_scaled")),
                    ("sum_policy", lambda r: r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("split_policy", "legacy_v1")),
                    ("sum_lag", lambda r: r["metadata"]["data_provenance"]["fitted_transforms_summary"].__setitem__("fundamental_lag_days", 111)),
                    ("meta_eff_fs_macro", lambda r: r["metadata"].__setitem__("effective_feature_set", "macro")),
                    ("prov_eff_fs_macro", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_feature_set", "macro")),
                    ("meta_fb_invented", lambda r: r["metadata"].__setitem__("feature_fallback_reason", "invented")),
                    ("params_fb_invented", lambda r: r["metadata"]["params"].__setitem__("feature_fallback_reason", "invented")),
                    ("prov_fb_invented", lambda r: r["metadata"]["data_provenance"].__setitem__("feature_fallback_reason", "invented")),
                ]
                for label, mutate in mutations:
                    bad = json.loads(json.dumps(b_res))
                    mutate(bad)
                    _reject_both(label, b_cfg, bad)

                # WFA metadata.purge_gap=True aliasing vs config purge_gap=1
                wfa_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "n_folds": 3, "train_ratio": 0.5, "purge_gap": 1}
                wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)))
                wfa_bool = json.loads(json.dumps(wfa_res))
                wfa_bool["metadata"]["purge_gap"] = True
                _reject_both("wfa_purge_bool", wfa_cfg, wfa_bool, kind="wfa")

                # CV fold sibling effective_feature_set mismatch
                cv_cfg = {**b_cfg, "params": {**b_cfg["params"], "enable_cv": True, "cv_folds": 3, "cv_purge_gap": 5}}
                cv_res = json.loads(json.dumps(engine.run_backtest(cv_cfg, cache=c).to_dict()))
                cv_bad = json.loads(json.dumps(cv_res))
                cv_bad["ml_diagnostics"]["cross_validation"]["folds"][0]["effective_feature_set"] = "extended"
                _reject_both("cv_fold_sibling_eff_fs", cv_cfg, cv_bad)

                # Positive control: SPY ETF full_quant -> macro fallback still persists cleanly
                df, funds, cal = prior.prior.TestAstraPhase4().inputs()
                spy_cache = prior.prior.support.make_stub_cache(
                    root / "spy_cache", {"AMEX:SPY": df}, calendar_df=cal, fundamentals={"AMEX:SPY": funds}
                )
                spy_cfg = {"dataset_id": "AMEX:SPY", "strategy": "PureMLStrategy", "adjustment": "splits", "params": {"feature_set": "full_quant", "model_type": "logistic_regression", "n_epochs": 5}}
                spy_res = json.loads(json.dumps(engine.run_backtest(spy_cfg, cache=spy_cache).to_dict()))
                store.save_run("ok_spy_r23", spy_cfg, spy_res, cache=spy_cache)
                store.upsert_job(job_id="ok_spy_r23", kind="backtest", label="ok", status="completed", created_at=2, config=spy_cfg, result=spy_res, cache=spy_cache)
            finally:
                store.close()

    def test_legacy_persistence_validates_strategy_sweep_and_prohibits_tv_fields(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            leg_dir = root / "legacy_data"
            leg_dir.mkdir()
            idx = pd.date_range("2021-01-04", periods=120, freq="B")
            closes = np.linspace(100.0, 120.0, len(idx)) + np.sin(np.arange(len(idx)) / 4.0) * 3.0
            pd.DataFrame(
                {"Date": idx.strftime("%Y-%m-%d"), "Open": closes, "High": closes + 1.0, "Low": closes - 1.0, "Close": closes, "Volume": 1_000_000}
            ).to_csv(leg_dir / "DISP.csv", index=False)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                with patch.object(engine, "DATA_DIR", leg_dir):
                    rsi_axes = {
                        "x_axis": {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                        "y_axis": {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2},
                    }
                    sw_cfg = {"dataset_id": "LEGACY_CSV:DISP", "strategy": "RSIMeanReversion", "params": {"time_window": 14}, **rsi_axes}
                    sw_res = json.loads(json.dumps(sweep.run_parameter_sweep(sw_cfg, cache=c)))
                    bt_cfg = {"dataset_id": "LEGACY_CSV:DISP", "strategy": "MACrossover", "params": {"short_window": 10, "long_window": 30}}
                    bt_res = json.loads(json.dumps(engine.run_backtest(bt_cfg, cache=c).to_dict()))

                    for bad_tw in ("14", 14.5, True):
                        with self.subTest(legacy_tw=bad_tw), self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id="bad_leg_tw", kind="sweep", label="bad", status="completed", created_at=1, config={**sw_cfg, "params": {"time_window": bad_tw}}, result=sw_res, cache=c)
                    bad_ax = json.loads(json.dumps(sw_res))
                    bad_ax["x_axis"] = []
                    with self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id="bad_leg_ax", kind="sweep", label="bad", status="completed", created_at=1, config=sw_cfg, result=bad_ax, cache=c)

                    bad_ma_cfg = {**bt_cfg, "params": {"short_window": "20", "long_window": 30}}
                    with self.assertRaises(PersistenceInvariantError):
                        store.save_run("bad_leg_ma", bad_ma_cfg, bt_res, cache=c)
                    with self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id="bad_leg_ma", kind="backtest", label="bad", status="completed", created_at=1, config=bad_ma_cfg, result=bt_res, cache=c)

                    for tv_k, tv_v in (
                        ("dataset_version", 1),
                        ("calendar_snapshot_sha256", "a" * 64),
                        ("fundamentals_snapshot_sha256", "a" * 64),
                        ("snapshot_refs", [{"kind": "calendar", "snapshot_sha256": "a" * 64}]),
                    ):
                        for owner in ("top", "params"):
                            cfg_tv = {**bt_cfg, tv_k: tv_v} if owner == "top" else {**bt_cfg, "params": {**bt_cfg["params"], tv_k: tv_v}}
                            with self.subTest(tv_k=tv_k, owner=owner):
                                with self.assertRaises(PersistenceInvariantError):
                                    store.save_run("bad_leg_tv", cfg_tv, bt_res, cache=c)
                                with self.assertRaises(PersistenceInvariantError):
                                    store.upsert_job(job_id="bad_leg_tv", kind="backtest", label="bad", status="completed", created_at=1, config=cfg_tv, result=bt_res, cache=c)

                    # Positive controls: valid legacy sweep & backtest (including omitted params)
                    store.save_run("ok_leg_bt", {"dataset_id": "LEGACY_CSV:DISP", "strategy": "MACrossover"}, bt_res, cache=c)
                    store.upsert_job(job_id="ok_leg_sw", kind="sweep", label="ok", status="completed", created_at=2, config=sw_cfg, result=sw_res, cache=c)
            finally:
                store.close()

    def test_wfa_hpo_applied_and_omitted_sweep_axis_grid_validation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. XGBoost HPO WFA with defaults matching tuned dims
                xgb_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True, "tree_max_depth": 4, "tree_n_estimators": 250},
                }
                xgb_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(xgb_cfg, cache=c)))
                tuned_idx = next(i for i, f in enumerate(xgb_res["folds"]) if f.get("hpo_applied") is True)
                self.assertIn("tree_lr", xgb_res["folds"][tuned_idx]["best_params"])
                drop_lr = json.loads(json.dumps(xgb_res))
                drop_lr["folds"][tuned_idx]["best_params"].pop("tree_lr")
                drop_flag = json.loads(json.dumps(xgb_res))
                drop_flag["folds"][tuned_idx].pop("hpo_applied")
                fake_fb = json.loads(json.dumps(xgb_res))
                fake_fb["folds"][tuned_idx]["hpo_applied"] = False
                for label, bad in (("xgb_drop_lr", drop_lr), ("xgb_drop_flag", drop_flag), ("xgb_fake_fb", fake_fb)):
                    with self.subTest(case=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_{label}", kind="wfa", label=label, status="completed", created_at=1, config=xgb_cfg, result=bad, cache=c)
                store.upsert_job(job_id="ok_xgb_hpo_r23", kind="wfa", label="ok", status="completed", created_at=2, config=xgb_cfg, result=xgb_res, cache=c)

                # 2. MLP HPO WFA with hidden_dim=32 matching tuned default
                mlp_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "mlp", "enable_hpo": True, "hidden_dim": 32, "torch_epochs": 2},
                }
                mlp_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(mlp_cfg, cache=c)))
                mt_idx = next(i for i, f in enumerate(mlp_res["folds"]) if f.get("hpo_applied") is True)
                mlp_drop_lr = json.loads(json.dumps(mlp_res))
                mlp_drop_lr["folds"][mt_idx]["best_params"].pop("lr")
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_mlp_lr", kind="wfa", label="bad", status="completed", created_at=3, config=mlp_cfg, result=mlp_drop_lr, cache=c)
                store.upsert_job(job_id="ok_mlp_hpo_r23", kind="wfa", label="ok", status="completed", created_at=4, config=mlp_cfg, result=mlp_res, cache=c)

                # 3. Omitted sweep config axes reject malformed recorded grids & missing base_params
                rsi_cfg_full = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "RSIMeanReversion",
                    "adjustment": "splits",
                    "params": {"time_window": 14},
                    "x_axis": {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                    "y_axis": {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2},
                }
                rsi_res = json.loads(json.dumps(sweep.run_parameter_sweep(rsi_cfg_full, cache=c)))
                omitted_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "RSIMeanReversion", "adjustment": "splits", "params": {"time_window": 14}}
                for label, vals in (
                    ("dicts_none", [{}, None]),
                    ("bools", [False, True]),
                    ("dup", [10, 10]),
                    ("wrong_len", [1, 2, 3]),
                ):
                    bad_sw = json.loads(json.dumps(rsi_res))
                    bad_sw["x_axis"]["values"] = vals
                    with self.subTest(grid=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_grid_{label}", kind="sweep", label=label, status="completed", created_at=5, config=omitted_cfg, result=bad_sw, cache=c)
                no_bp = json.loads(json.dumps(rsi_res))
                no_bp["metadata"].pop("base_params", None)
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_no_bp", kind="sweep", label="bad", status="completed", created_at=6, config={**omitted_cfg, "params": {"time_window": 18}}, result=no_bp, cache=c)
                store.upsert_job(job_id="ok_omitted_r23", kind="sweep", label="ok", status="completed", created_at=7, config=omitted_cfg, result=rsi_res, cache=c)
            finally:
                store.close()

    def test_r24_cross_kind_job_gc_manifest_fields_and_snapshot_refs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. Cross-kind upsert_job conflict attacks + unhashable kind + malformed GC snapshot_refs
                store.upsert_job(
                    job_id="ck_promote",
                    kind="backtest",
                    label="bt",
                    status="running",
                    created_at=1,
                    config={"dataset_id": "LEGACY:SPY_5Y", "input_manifest_id": "f" * 64},
                    result={"junk": 1},
                    cache=c,
                )
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(
                        job_id="ck_promote",
                        kind="portfolio",
                        label="bt",
                        status="completed",
                        created_at=1,
                        config=None,
                        result=None,
                        cache=c,
                    )
                self.assertEqual(store.get_job_record("ck_promote")["status"], "running")

                tech_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 5, "long_window": 15}}
                tech_res = json.loads(json.dumps(engine.run_backtest(tech_cfg, cache=c).to_dict()))
                store.upsert_job(job_id="ck_overwrite", kind="backtest", label="ok", status="completed", created_at=2, config=tech_cfg, result=tech_res, cache=c)
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(
                        job_id="ck_overwrite",
                        kind="portfolio",
                        label="bad",
                        status="completed",
                        created_at=3,
                        config={"dataset_id": "LEGACY:SPY_5Y", "input_manifest_id": "e" * 64},
                        result={"metadata": {"data_provenance": {"snapshot_sha256": "e" * 64, "replay_manifest_id": "e" * 64, "input_manifest_id": "e" * 64}}},
                        cache=c,
                    )
                self.assertEqual(store.get_job_record("ck_overwrite")["kind"], "backtest")
                self.assertEqual(store.get_job_record("ck_overwrite")["config"]["dataset_id"], "NASDAQ:AAPL")

                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="unhash_kind", kind=["backtest"], label="u", status="completed", created_at=4, config=tech_cfg, result=tech_res, cache=c)

                # Malformed snapshot_refs in a raw DB completed job does not crash GC
                store._conn.execute(
                    "INSERT INTO jobs (job_id, kind, label, status, created_at, progress_pct, message, config_json, result_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    ("raw_bad_sref", "backtest", "raw", "completed", 5.0, 100, "", "{}", json.dumps({"metadata": {"data_provenance": {"snapshot_refs": 1}}})),
                )
                store._conn.commit()
                self.assertEqual(c.prune_unreferenced_snapshots(store, dry_run=True)["status"], "ok")

                # 2. Malformed/unhashable manifest fields rejected at cache, engine, and persistence boundaries
                ml_res = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                orig_mid = ml_res["metadata"]["data_provenance"]["input_manifest_id"]
                orig_body = c.read_input_manifest(orig_mid)
                for field, bad_val in (
                    ("requested_feature_set", []),
                    ("requested_feature_set", ["macro"]),
                    ("transform_version", []),
                    ("effective_feature_set", []),
                    ("split_policy", ["purged_v2"]),
                    ("lookback_mode", ["bar_native"]),
                    ("prediction_horizon_bars", True),
                    ("include_missing_flags", 1),
                    ("non_equity_fallback", ["macro"]),
                    ("feature_fallback_reason", ""),
                ):
                    bad_body = copy.deepcopy(orig_body)
                    bad_body[field] = bad_val
                    bad_mid = _write_raw_manifest(c, bad_body)
                    with self.subTest(manifest_field=field, bad_val=bad_val):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            engine.run_backtest({**self.h.cfg, "input_manifest_id": bad_mid}, cache=c)
                        tampered = json.loads(json.dumps(ml_res))
                        tampered["metadata"]["data_provenance"]["input_manifest_id"] = bad_mid
                        tampered["ml_diagnostics"]["input_manifest_id"] = bad_mid
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run("bad_mf_res", self.h.cfg, tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id="bad_mf_res", kind="backtest", label="bad", status="completed", created_at=6, config=self.h.cfg, result=tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run("bad_mf_src", {**self.h.cfg, "input_manifest_id": bad_mid}, ml_res, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id="bad_mf_src", kind="backtest", label="bad", status="completed", created_at=6, config={**self.h.cfg, "input_manifest_id": bad_mid}, result=ml_res, cache=c)

                # 3. TradingView runs/jobs without input_manifest_id reject forged/malformed snapshot_refs
                bad_srefs_cases = [
                    ("non_list", 123),
                    ("foreign_ohlcv", [{"kind": "ohlcv", "snapshot_sha256": "1" * 64, "replay_manifest_id": "1" * 64}]),
                    ("forged_manifest", [{"kind": "input_manifest", "snapshot_sha256": orig_mid, "replay_manifest_id": orig_mid}]),
                    ("forged_calendar", [{"kind": "calendar", "snapshot_sha256": "2" * 64}]),
                ]
                for label, bad_srefs in bad_srefs_cases:
                    bad_t = json.loads(json.dumps(tech_res))
                    bad_t["metadata"]["data_provenance"]["snapshot_refs"] = bad_srefs
                    with self.subTest(snapshot_refs=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_sr_{label}", tech_cfg, bad_t, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_sr_{label}", kind="backtest", label=label, status="completed", created_at=7, config=tech_cfg, result=bad_t, cache=c)
                tp = tech_res["metadata"]["data_provenance"]
                with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                    c.register_snapshot_reference(
                        snapshot_sha256=tp["snapshot_sha256"],
                        replay_manifest_id=tp["replay_manifest_id"],
                        extra_refs=[{"kind": "input_manifest", "snapshot_sha256": orig_mid}],
                        register_fn=lambda *a: self.fail("should not register"),
                    )
                with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                    c.register_snapshot_reference(
                        snapshot_sha256=tp["snapshot_sha256"],
                        replay_manifest_id=tp["replay_manifest_id"],
                        extra_refs=123,
                        register_fn=lambda *a: self.fail("should not register"),
                    )
                with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                    c.register_snapshot_reference(
                        snapshot_sha256=tp["snapshot_sha256"],
                        replay_manifest_id=tp["replay_manifest_id"],
                        extra_refs=[{"kind": "ohlcv", "snapshot_sha256": "1" * 64, "replay_manifest_id": "1" * 64}],
                        register_fn=lambda *a: self.fail("should not register"),
                    )
            finally:
                store.close()

    def test_r24_wfa_hpo_eligibility_fitted_state_required_keys_and_sweep_cells(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 4. Fabricated WFA HPO fallback rejected; genuine short-fold fallback succeeds
                xgb_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True, "tree_max_depth": 4, "tree_n_estimators": 250},
                }
                xgb_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(xgb_cfg, cache=c)))
                tuned_idx = next(i for i, f in enumerate(xgb_res["folds"]) if f.get("hpo_applied") is True)
                fake_fb = json.loads(json.dumps(xgb_res))
                fake_fb["folds"][tuned_idx]["best_params"].pop("tree_lr", None)
                fake_fb["folds"][tuned_idx]["hpo_applied"] = False
                fake_fb["folds"][tuned_idx]["hpo_fallback_reason"] = "fake"
                forged_vb = json.loads(json.dumps(xgb_res))
                forged_vb["folds"][tuned_idx]["best_params"].pop("tree_lr", None)
                forged_vb["folds"][tuned_idx]["val_bars"] = 5
                forged_vb["folds"][tuned_idx]["hpo_applied"] = False
                forged_vb["folds"][tuned_idx]["hpo_fallback_reason"] = f"Insufficient fold rows for HPO (train={forged_vb['folds'][tuned_idx]['is_bars']}, val=5)"
                for label, bad_w in (("fake_fb", fake_fb), ("forged_val_bars", forged_vb)):
                    with self.subTest(wfa_case=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_{label}", kind="wfa", label=label, status="completed", created_at=1, config=xgb_cfg, result=bad_w, cache=c)

                nohpo_cfg = {**xgb_cfg, "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}}
                nohpo_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(nohpo_cfg, cache=c)))
                bad_nohpo = json.loads(json.dumps(nohpo_res))
                bad_nohpo["folds"][0]["hpo_applied"] = "true"
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_nohpo_str", kind="wfa", label="bad", status="completed", created_at=2, config=nohpo_cfg, result=bad_nohpo, cache=c)

                # Short-fold legitimate HPO fallback control
                short_df, short_funds, short_cal = prior.prior.TestAstraPhase4().inputs()
                short_df = short_df.iloc[:190].copy()
                short_c = prior.prior.support.make_stub_cache(
                    root / "short_cache", {"NASDAQ:AAPL": short_df}, calendar_df=short_cal, fundamentals={"NASDAQ:AAPL": short_funds}
                )
                short_wfa_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.45,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True},
                }
                short_wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(short_wfa_cfg, cache=short_c)))
                self.assertTrue(any(f.get("hpo_applied") is False for f in short_wfa_res["folds"]))
                store.upsert_job(job_id="ok_short_fb", kind="wfa", label="ok", status="completed", created_at=3, config=short_wfa_cfg, result=short_wfa_res, cache=short_c)

                mlp_cfg = {**short_wfa_cfg, "params": {**short_wfa_cfg["params"], "model_type": "mlp",
                                                        "seq_len": [], "torch_epochs": 1}}
                mlp_res = walk_forward.run_walk_forward_analysis(mlp_cfg, cache=short_c)
                self.assertTrue(all(not fold["hpo_applied"] for fold in mlp_res["folds"]))
                store.upsert_job(job_id="mlp_fb", kind="wfa", label="ok", status="completed", created_at=4,
                                 config=mlp_cfg, result=mlp_res, cache=short_c)

                # 5. Current-version fitted states require all 7 Phase 4 settings; archived v1 stays compatible
                b_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}}
                b_res = json.loads(json.dumps(engine.run_backtest(b_cfg, cache=c).to_dict()))
                for req_k in ("requested_feature_set", "split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days", "include_missing_flags", "non_equity_fallback"):
                    bad_b = json.loads(json.dumps(b_res))
                    bad_b["metadata"]["data_provenance"]["fitted_transforms_summary"].pop(req_k)
                    with self.subTest(bt_missing_ft=req_k):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_ft_{req_k}", b_cfg, bad_b, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_ft_{req_k}", kind="backtest", label="bad", status="completed", created_at=4, config=b_cfg, result=bad_b, cache=c)
                cv_cfg = {**b_cfg, "params": {**b_cfg["params"], "enable_cv": True, "cv_folds": 3}}
                cv_res = json.loads(json.dumps(engine.run_backtest(cv_cfg, cache=c).to_dict()))
                for req_k in ("include_missing_flags", "non_equity_fallback", "split_policy"):
                    bad_cv = json.loads(json.dumps(cv_res))
                    bad_cv["metadata"]["data_provenance"]["fitted_transforms_summary"]["cross_validation"]["folds"][0]["fitted_transforms_summary"].pop(req_k)
                    with self.subTest(cv_missing_ft=req_k), self.assertRaises(PersistenceInvariantError):
                        store.save_run(f"bad_cv_{req_k}", cv_cfg, bad_cv, cache=c)

                bad_wfa_ft = json.loads(json.dumps(nohpo_res))
                bad_wfa_ft["metadata"]["data_provenance"]["fitted_transforms_summary"]["folds"][0].pop("include_missing_flags")
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_wfa_ft", kind="wfa", label="bad", status="completed", created_at=5, config=nohpo_cfg, result=bad_wfa_ft, cache=c)

                # Archived v1 compatibility
                with patch.object(engine, "TRANSFORM_VERSION", "train_only_zscore_winsor_v1"):
                    v1_res = json.loads(json.dumps(engine.run_backtest(b_cfg, cache=c).to_dict()))
                v1_res["metadata"]["data_provenance"]["fitted_transforms_summary"].pop("include_missing_flags", None)
                v1_res["metadata"]["data_provenance"]["fitted_transforms_summary"].pop("split_policy", None)
                store.save_run("ok_v1_compat", b_cfg, v1_res, cache=c)

                # 6. Sweep missing total_cells/cells & explicit axis bool/int aliasing
                rsi_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "RSIMeanReversion",
                    "adjustment": "splits",
                    "params": {"time_window": 14},
                    "x_axis": {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                    "y_axis": {"name": "overbought", "type": "integer", "min": 65, "max": 75, "steps": 2},
                }
                rsi_res = json.loads(json.dumps(sweep.run_parameter_sweep(rsi_cfg, cache=c)))
                omitted_rsi_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "RSIMeanReversion", "adjustment": "splits", "params": {"time_window": 14}}
                for label, mut in (
                    ("drop_total_cells", lambda r: r["metadata"].pop("total_cells", None)),
                    ("drop_cells", lambda r: r.pop("cells", None)),
                    ("drop_both", lambda r: (r["metadata"].pop("total_cells", None), r.pop("cells", None))),
                ):
                    bad_sw = json.loads(json.dumps(rsi_res))
                    mut(bad_sw)
                    with self.subTest(sweep_case=label), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_sw_{label}", kind="sweep", label=label, status="completed", created_at=6, config=omitted_rsi_cfg, result=bad_sw, cache=c)
                ml_sw_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5},
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.55, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                }
                ml_sw_res = json.loads(json.dumps(sweep.run_parameter_sweep(ml_sw_cfg, cache=c)))
                bad_bool_ax = json.loads(json.dumps(ml_sw_res))
                bad_bool_ax["y_axis"]["values"] = [True, 3]
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_bool_ax", kind="sweep", label="bad", status="completed", created_at=7, config=ml_sw_cfg, result=bad_bool_ax, cache=c)
                bad_ml_sw_ft = json.loads(json.dumps(ml_sw_res))
                bad_ml_sw_ft["metadata"]["data_provenance"]["fitted_transforms_summary"].pop("include_missing_flags")
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_ml_sw_ft", kind="sweep", label="bad", status="completed", created_at=8, config=ml_sw_cfg, result=bad_ml_sw_ft, cache=c)
            finally:
                store.close()

    def test_r24_diag_shapes_strict_types_unconditional_nones_legacy_and_tv_nulls(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 7. Shared ml_diagnostics shapes, strict hpo.enabled, fractional_qty_allowed, dataset_version float alias
                cv_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, "enable_cv": True, "cv_folds": 3},
                }
                cv_res = json.loads(json.dumps(engine.run_backtest(cv_cfg, cache=c).to_dict()))
                for label, mut in (
                    ("cls_list", lambda r: r["ml_diagnostics"].__setitem__("classification", [])),
                    ("cv_sum_list", lambda r: r["ml_diagnostics"]["cross_validation"].__setitem__("summary", [])),
                    ("cv_sr_list", lambda r: r["ml_diagnostics"]["cross_validation"]["summary"].__setitem__("sharpe_ratio", [])),
                    ("hpo_enabled_list", lambda r: r["ml_diagnostics"].__setitem__("hpo", {"enabled": []})),
                    ("hpo_false_dict", lambda r: r["ml_diagnostics"].__setitem__("hpo", {"enabled": False, "best_score": 0.99})),
                    ("ds_ver_float", lambda r: r["metadata"].__setitem__("dataset_version", 1.0)),
                ):
                    bad = json.loads(json.dumps(cv_res))
                    mut(bad)
                    with self.subTest(diag_case=label):
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cv_cfg, bad, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_{label}", kind="backtest", label=label, status="completed", created_at=1, config=cv_cfg, result=bad, cache=c)

                hpo_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True}}
                hpo_res = json.loads(json.dumps(engine.run_backtest(hpo_cfg, cache=c).to_dict()))
                for bad_en in ("false", 1, []):
                    bad_h = json.loads(json.dumps(hpo_res))
                    bad_h["ml_diagnostics"]["hpo"]["enabled"] = bad_en
                    with self.subTest(hpo_enabled=bad_en), self.assertRaises(PersistenceInvariantError):
                        store.save_run("bad_hpo_en", hpo_cfg, bad_h, cache=c)

                fqa_cfg = {**cv_cfg, "fractional_qty_allowed": True}
                bad_fqa = json.loads(json.dumps(cv_res))
                bad_fqa["metadata"]["fractional_qty_allowed"] = "false"
                with self.assertRaises(PersistenceInvariantError):
                    store.save_run("bad_fqa", fqa_cfg, bad_fqa, cache=c)

                # 8. Unconditional explicit None rejection for all 6 ML settings
                for key in ("enable_hpo", "enable_cv", "hpo_budget", "hpo_metric", "cv_mode", "ensemble_weighting"):
                    prm = {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, key: None}
                    with self.subTest(none_key=key):
                        with self.assertRaises(ValueError):
                            engine.resolve_effective_ml_params("PureMLStrategy", prm, kind="backtest")
                        with self.assertRaises(ValueError):
                            engine.validate_strategy_params("PureMLStrategy", prm, kind="backtest")
                        with self.assertRaises(ValueError):
                            engine.run_backtest({"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "params": prm}, cache=c)
                        with self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_none_{key}", {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "params": prm}, cv_res, cache=c)

                # 9. Legacy omitted-params validation & prohibited TV fields (self-contained disposable CSV)
                leg_dir = root / "legacy_data"
                leg_dir.mkdir(exist_ok=True)
                leg_idx = pd.date_range("2021-01-04", periods=120, freq="B")
                leg_closes = np.linspace(100.0, 120.0, len(leg_idx)) + np.sin(np.arange(len(leg_idx)) / 4.0) * 3.0
                pd.DataFrame(
                    {"Date": leg_idx.strftime("%Y-%m-%d"), "Open": leg_closes, "High": leg_closes + 1.0, "Low": leg_closes - 1.0, "Close": leg_closes, "Volume": 1_000_000}
                ).to_csv(leg_dir / "FOO.csv", index=False)
                with patch.object(engine, "DATA_DIR", leg_dir):
                    leg_local = json.loads(json.dumps(engine.run_backtest({"dataset_id": "LEGACY_CSV:FOO", "strategy": "MACrossover"}).to_dict()))
                    leg_unk = json.loads(json.dumps(leg_local))
                    leg_unk["metadata"]["strategy"] = "Unknown"
                    with self.assertRaises(PersistenceInvariantError):
                        store.save_run("bad_leg_unk", {"dataset_id": "LEGACY_CSV:FOO", "strategy": "Unknown"}, leg_unk, cache=c)
                    leg_bad_mp = json.loads(json.dumps(leg_local))
                    leg_bad_mp["metadata"]["params"] = {"short_window": "x", "long_window": False}
                    with self.assertRaises(PersistenceInvariantError):
                        store.save_run("bad_leg_mp", {"dataset_id": "LEGACY_CSV:FOO", "strategy": "MACrossover"}, leg_bad_mp, cache=c)
                    for label, cfg_mut, res_mut in (
                        ("meta_edv", lambda g: g, lambda r: r["metadata"].__setitem__("expected_dataset_version", 1)),
                        ("prov_edv", lambda g: g, lambda r: r["metadata"]["data_provenance"].__setitem__("expected_dataset_version", 1)),
                        ("prov_empty_canon", lambda g: g, lambda r: r["metadata"]["data_provenance"].__setitem__("canonical_symbol", "")),
                        ("cfg_canon", lambda g: {**g, "canonical_symbol": "NASDAQ:AAPL"}, lambda r: r),
                        ("prm_canon", lambda g: {**g, "params": {"canonical_symbol": "NASDAQ:AAPL"}}, lambda r: r),
                    ):
                        with self.subTest(leg_tv=label), self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_ltv_{label}", cfg_mut({"dataset_id": "LEGACY_CSV:FOO", "strategy": "MACrossover"}), res_mut(json.loads(json.dumps(leg_local))), cache=c)
                    store.save_run("ok_leg_local_r24", {"dataset_id": "LEGACY_CSV:FOO", "strategy": "MACrossover"}, leg_local, cache=c)

                # 10. Explicit None TradingView provenance rejected; manifest effective_session_type=None remains allowed
                tech_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 5, "long_window": 15}}
                tech_res = json.loads(json.dumps(engine.run_backtest(tech_cfg, cache=c).to_dict()))
                for pk in ("effective_adjustment", "requested_adjustment", "requested_session_type", "effective_session_type", "interval"):
                    bad_p = json.loads(json.dumps(tech_res))
                    bad_p["metadata"]["data_provenance"][pk] = None
                    with self.subTest(tv_null_prov=pk):
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run(f"bad_tp_{pk}", tech_cfg, bad_p, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id=f"bad_tp_{pk}", kind="backtest", label=pk, status="completed", created_at=9, config=tech_cfg, result=bad_p, cache=c)
            finally:
                store.close()

    def test_r25_wfa_hpo_schedule_job_status_manifest_bounds_and_direct_refs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            leg_dir = root / "legacy_data"
            leg_dir.mkdir()
            idx = pd.date_range("2019-01-02", periods=650, freq="B")
            closes = np.linspace(100.0, 140.0, len(idx)) + np.sin(np.arange(len(idx)) / 7.0) * 4.0
            pd.DataFrame(
                {"Date": idx.strftime("%Y-%m-%d"), "Open": closes, "High": closes + 1.0, "Low": closes - 1.0, "Close": closes, "Volume": 1_000_000}
            ).to_csv(leg_dir / "LONG.csv", index=False)
            try:
                # 1. TV WFA HPO schedule bypasses (shift val_bars->purged_val_to_test & fold date shrink)
                xgb_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True, "tree_max_depth": 4, "tree_n_estimators": 250},
                }
                xgb_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(xgb_cfg, cache=c)))
                t_idx = next(i for i, f in enumerate(xgb_res["folds"]) if f.get("hpo_applied") is True)
                t_fold = xgb_res["folds"][t_idx]

                # Vector 1: shift val_bars -> purged_val_to_test
                shifted = json.loads(json.dumps(xgb_res))
                sf = shifted["folds"][t_idx]
                total_va = sf["val_bars"] + sf["purged_val_to_test"]
                sf["val_bars"] = 5
                sf["purged_val_to_test"] = total_va - 5
                sf["hpo_applied"] = False
                sf["hpo_fallback_reason"] = f"Insufficient fold rows for HPO (train={sf['is_bars']}, val=5)"
                sf["best_params"].pop("tree_lr", None)
                sf["best_params"]["max_depth"] = 4
                sf["best_params"]["trees"] = 250
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r25_shift", kind="wfa", label="bad", status="completed", created_at=1, config=xgb_cfg, result=shifted, cache=c)

                # Vector 3: fold date shrink to 20 bars
                obs_df = c.get_ohlcv("NASDAQ:AAPL", adjustment="splits", cache_only=True).df
                d_strs = [ts.strftime("%Y-%m-%d") for ts in obs_df.index]
                d_ts = [int(ts.timestamp()) for ts in obs_df.index]
                shrunk = json.loads(json.dumps(xgb_res))
                kf = shrunk["folds"][t_idx]
                kf["is_start"], kf["is_start_timestamp"] = d_strs[0], d_ts[0]
                kf["is_end"], kf["is_end_timestamp"] = d_strs[19], d_ts[19]
                kf["oos_start"], kf["oos_start_timestamp"] = d_strs[25], d_ts[25]
                kf["is_bars"] = kf["is_days"] = 20
                kf["val_bars"] = 0
                kf["purged_train_to_val"] = 0
                kf["purged_val_to_test"] = 5
                kf["hpo_applied"] = False
                kf["hpo_fallback_reason"] = "Insufficient fold rows for HPO (train=20, val=0)"
                kf["best_params"].pop("tree_lr", None)
                kf["best_params"]["max_depth"] = 4
                kf["best_params"]["trees"] = 250
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r25_shrink", kind="wfa", label="bad", status="completed", created_at=2, config=xgb_cfg, result=shrunk, cache=c)

                # Positive control: genuine tuned TV WFA passes
                store.upsert_job(job_id="ok_r25_tv_wfa", kind="wfa", label="ok", status="completed", created_at=3, config=xgb_cfg, result=xgb_res, cache=c)

                # Vector 2: legacy CSV WFA HPO bypasses rejected; genuine legacy passes
                with patch.object(engine, "DATA_DIR", leg_dir):
                    leg_wfa_cfg = {
                        "dataset_id": "LEGACY_CSV:LONG",
                        "strategy": "PureMLStrategy",
                        "n_folds": 3,
                        "train_ratio": 0.5,
                        "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True, "tree_max_depth": 4, "tree_n_estimators": 250},
                    }
                    leg_wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(leg_wfa_cfg, cache=c)))
                lt_idx = next(i for i, f in enumerate(leg_wfa_res["folds"]) if f.get("hpo_applied") is True)
                leg_bad_val = json.loads(json.dumps(leg_wfa_res))
                lf = leg_bad_val["folds"][lt_idx]
                lf["val_bars"] = 5
                lf["hpo_applied"] = False
                lf["hpo_fallback_reason"] = f"Insufficient fold rows for HPO (train={lf['is_bars']}, val=5)"
                lf["best_params"].pop("tree_lr", None)
                lf["best_params"]["max_depth"] = 4
                lf["best_params"]["trees"] = 250
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r25_leg_val", kind="wfa", label="bad", status="completed", created_at=4, config=leg_wfa_cfg, result=leg_bad_val, cache=c)
                leg_bad_shift = json.loads(json.dumps(leg_wfa_res))
                lsf = leg_bad_shift["folds"][lt_idx]
                ltot = lsf["val_bars"] + lsf["purged_val_to_test"]
                lsf["val_bars"] = 5
                lsf["purged_val_to_test"] = ltot - 5
                lsf["hpo_applied"] = False
                lsf["hpo_fallback_reason"] = f"Insufficient fold rows for HPO (train={lsf['is_bars']}, val=5)"
                lsf["best_params"].pop("tree_lr", None)
                lsf["best_params"]["max_depth"] = 4
                lsf["best_params"]["trees"] = 250
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r25_leg_shift", kind="wfa", label="bad", status="completed", created_at=5, config=leg_wfa_cfg, result=leg_bad_shift, cache=c)
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r25_leg_absent", kind="wfa", label="bad", status="completed", created_at=6, config=leg_wfa_cfg, result=leg_wfa_res, cache=c)
                with patch.object(engine, "DATA_DIR", leg_dir):
                    store.upsert_job(job_id="ok_r25_leg_wfa", kind="wfa", label="ok", status="completed", created_at=6, config=leg_wfa_cfg, result=leg_wfa_res, cache=c)

                # 2. Invalid job status & completed-job downgrade protection preserve GC reference
                macro_res = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                orig_mid = macro_res["metadata"]["data_provenance"]["input_manifest_id"]
                store.upsert_job(job_id="gc_keep", kind="backtest", label="gc", status="completed", created_at=7, config=self.h.cfg, result=macro_res, cache=c)
                self.assertIn(orig_mid, store.get_referenced_snapshot_shas("input_manifest"))
                for bad_st in ("completeed", "running", "failed", "cancelled", "queued"):
                    with self.subTest(bad_status=bad_st), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id="gc_keep", kind="backtest", label="gc", status=bad_st, created_at=7, config=None, result=None, cache=c)
                    self.assertEqual(store.get_job_record("gc_keep")["status"], "completed")
                    self.assertIn(orig_mid, store.get_referenced_snapshot_shas("input_manifest"))

                # 3. Manifest boundary validation: [], [None, None], horizon=999, fundamental_lag_days=999
                orig_body = c.read_input_manifest(orig_mid)
                for label, mut, cfg_over in (
                    ("empty_fbr_list", lambda b: b.__setitem__("feature_fallback_reason", []), {}),
                    ("fbr_list_on_scalar", lambda b: b.__setitem__("feature_fallback_reason", [None, None]), {}),
                    ("horizon_999", lambda b: b.__setitem__("prediction_horizon_bars", 999), {"prediction_horizon_bars": 5}),
                    ("lag_999", lambda b: b.__setitem__("fundamental_lag_days", 999), {}),
                ):
                    bad_body = copy.deepcopy(orig_body)
                    mut(bad_body)
                    with self.subTest(manifest_case=label):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.write_input_manifest(bad_body)
                        bad_mid = _write_raw_manifest(c, bad_body)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            engine.run_backtest({**self.h.cfg, **cfg_over, "input_manifest_id": bad_mid}, cache=c)
                        tampered = json.loads(json.dumps(macro_res))
                        tampered["metadata"]["data_provenance"]["input_manifest_id"] = bad_mid
                        tampered["ml_diagnostics"]["input_manifest_id"] = bad_mid
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.save_run(f"bad_r25_{label}", {**self.h.cfg, **cfg_over}, tampered, cache=c)
                        with self.assertRaises((PersistenceInvariantError, tv_cache.SnapshotIdentityMismatchError)):
                            store.upsert_job(job_id=f"bad_r25_{label}", kind="backtest", label=label, status="completed", created_at=8, config={**self.h.cfg, **cfg_over}, result=tampered, cache=c)

                # 4. Direct register_snapshot_reference rejects extraneous refs without input_manifest_id
                mp = macro_res["metadata"]["data_provenance"]
                cal_ref = next(r for r in orig_body["snapshot_refs"] if r["kind"] == "calendar")
                primary_ref = next(r for r in orig_body["snapshot_refs"] if r["kind"] == "ohlcv")
                for label, extra in (
                    ("calendar_ref", [cal_ref]),
                    ("primary_ref", [primary_ref]),
                    ("full_refs", orig_body["snapshot_refs"]),
                ):
                    with self.subTest(direct_ref=label), self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                        c.register_snapshot_reference(
                            snapshot_sha256=mp["snapshot_sha256"],
                            replay_manifest_id=mp["replay_manifest_id"],
                            input_manifest_id=None,
                            extra_refs=extra,
                            register_fn=lambda *a: self.fail("should not invoke register_fn"),
                        )
            finally:
                store.close()

    def test_r26_legacy_wfa_scaled_shrink_tv_legacy_v1_nan_and_manifest_fts_shape(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            leg_dir = root / "legacy_data"
            leg_dir.mkdir()
            idx = pd.date_range("2019-01-02", periods=650, freq="B")
            closes = np.linspace(100.0, 140.0, len(idx)) + np.sin(np.arange(len(idx)) / 7.0) * 4.0
            pd.DataFrame(
                {"Date": idx.strftime("%Y-%m-%d"), "Open": closes, "High": closes + 1.0, "Low": closes - 1.0, "Close": closes, "Volume": 1_000_000}
            ).to_csv(leg_dir / "LONG.csv", index=False)
            try:
                # 1. Scaled legacy CSV WFA HPO shift rejection (rolling & expanding, fallback & exact CSV paths)
                seq = 1
                for mode in ("rolling", "expanding"):
                    for lb_mode in ("trading_day_scaled", "calendar_time_scaled"):
                        cfg = {
                            "dataset_id": "LEGACY_CSV:LONG",
                            "strategy": "PureMLStrategy",
                            "mode": mode,
                            "n_folds": 3,
                            "train_ratio": 0.5,
                            "purge_gap": 5,
                            "lookback_mode": lb_mode,
                            "params": {
                                "feature_set": "basic",
                                "model_type": "xgboost",
                                "enable_hpo": True,
                                "tree_max_depth": 4,
                                "tree_n_estimators": 250,
                                "lookback_mode": lb_mode,
                            },
                        }
                        with patch.object(engine, "DATA_DIR", leg_dir):
                            res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg, cache=c)))
                        t_idx = next(i for i, f in enumerate(res["folds"]) if f.get("hpo_applied") is True)
                        shifted = json.loads(json.dumps(res))
                        sf = shifted["folds"][t_idx]
                        tot = sf["val_bars"] + sf["purged_val_to_test"]
                        sf["val_bars"] = 5
                        sf["purged_val_to_test"] = tot - 5
                        sf["hpo_applied"] = False
                        sf["hpo_fallback_reason"] = f"Insufficient fold rows for HPO (train={sf['is_bars']}, val=5)"
                        sf["best_params"].pop("tree_lr", None)
                        sf["best_params"]["max_depth"] = 4
                        sf["best_params"]["trees"] = 250
                        with self.subTest(leg_shift=(mode, lb_mode)):
                            with self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(job_id=f"bad_r26_absent_{seq}", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg, result=res, cache=c)
                            seq += 1
                            with patch.object(engine, "DATA_DIR", leg_dir):
                                store.upsert_job(job_id=f"ok_r26_{seq}", kind="wfa", label="ok", status="completed", created_at=seq, config=cfg, result=res, cache=c)
                            seq += 1
                            with self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(job_id=f"bad_r26_fb_{seq}", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg, result=shifted, cache=c)
                            seq += 1
                            with patch.object(engine, "DATA_DIR", leg_dir), self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(job_id=f"bad_r26_ex_{seq}", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg, result=shifted, cache=c)
                            seq += 1

                # 2. Legacy CSV WFA HPO coordinated all-fold shrink & date/timestamp forgery
                for pol in ("purged_v2", "legacy_v1"):
                    cfg_p = {
                        "dataset_id": "LEGACY_CSV:LONG",
                        "strategy": "PureMLStrategy",
                        "mode": "expanding",
                        "n_folds": 3,
                        "train_ratio": 0.5,
                        "purge_gap": 5,
                        "split_policy": pol,
                        "params": {
                            "feature_set": "basic",
                            "model_type": "xgboost",
                            "enable_hpo": True,
                            "tree_max_depth": 4,
                            "tree_n_estimators": 250,
                            "split_policy": pol,
                        },
                    }
                    with patch.object(engine, "DATA_DIR", leg_dir):
                        res_p = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_p, cache=c)))
                    shrunk = json.loads(json.dumps(res_p))
                    if pol == "purged_v2":
                        n_syn, min_te, oos_list = 150, 75, [25, 25, 25]
                        for fi, f_obj in enumerate(shrunk["folds"]):
                            span = min_te + fi * 25
                            va_span = max(10, int(span * 0.15))
                            val_b = va_span - 5
                            is_b = span - va_span - 5
                            f_obj["is_bars"] = f_obj["is_days"] = is_b
                            f_obj["val_bars"] = val_b
                            f_obj["purged_train_to_val"] = 5
                            f_obj["purged_val_to_test"] = 5
                            f_obj["oos_bars"] = f_obj["oos_days"] = oos_list[fi]
                            if val_b < 12:
                                f_obj["hpo_applied"] = False
                                f_obj["hpo_fallback_reason"] = f"Insufficient fold rows for HPO (train={is_b}, val={val_b})"
                                f_obj["best_params"].pop("tree_lr", None)
                                f_obj["best_params"]["max_depth"] = 4
                                f_obj["best_params"]["trees"] = 250
                    else:
                        n_syn, min_te, oos_list = 140, 70, [23, 23, 24]
                        for fi, f_obj in enumerate(shrunk["folds"]):
                            span = min_te + fi * 23 - 5
                            val_b = max(10, int(span * 0.15))
                            is_b = span - val_b
                            f_obj["is_bars"] = f_obj["is_days"] = is_b
                            f_obj["val_bars"] = val_b
                            f_obj["purged_train_to_val"] = 0
                            f_obj["purged_val_to_test"] = 5
                            f_obj["oos_bars"] = f_obj["oos_days"] = oos_list[fi]
                            if val_b < 12:
                                f_obj["hpo_applied"] = False
                                f_obj["hpo_fallback_reason"] = f"Insufficient fold rows for HPO (train={is_b}, val={val_b})"
                                f_obj["best_params"].pop("tree_lr", None)
                                f_obj["best_params"]["max_depth"] = 4
                                f_obj["best_params"]["trees"] = 250
                    with self.subTest(leg_shrink=pol), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_r26_shr_{pol}", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg_p, result=shrunk, cache=c)
                    seq += 1

                    # Full-payload coordinated truncation (also shrinking stitched_curve/simulated_oos_bars/fold_boundaries)
                    if pol == "purged_v2":
                        trunc = json.loads(json.dumps(shrunk))
                        curve_new = trunc["stitched_curve"][: sum(oos_list)]
                        trunc["stitched_curve"] = curve_new
                        trunc["metadata"]["simulated_oos_bars"] = len(curve_new)
                        trunc["metadata"]["simulated_oos_days"] = len(curve_new)
                        trunc["metadata"]["start_date"] = curve_new[0]["date"]
                        trunc["metadata"]["end_date"] = curve_new[-1]["date"]
                        off = 0
                        for fi, f_obj in enumerate(trunc["folds"]):
                            sl = curve_new[off : off + oos_list[fi]]
                            off += oos_list[fi]
                            f_obj["oos_start"], f_obj["oos_start_timestamp"] = sl[0]["date"], sl[0]["timestamp"]
                            f_obj["oos_end"], f_obj["oos_end_timestamp"] = sl[-1]["date"], sl[-1]["timestamp"]
                            trunc["fold_boundaries"][fi]["start_date"] = sl[0]["date"]
                            trunc["fold_boundaries"][fi]["start_timestamp"] = sl[0]["timestamp"]
                            trunc["fold_boundaries"][fi]["end_date"] = sl[-1]["date"]
                            trunc["fold_boundaries"][fi]["end_timestamp"] = sl[-1]["timestamp"]
                        with patch.object(engine, "DATA_DIR", leg_dir), self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id="bad_r26_full_trunc", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg_p, result=trunc, cache=c)
                        seq += 1

                # Identical is_start_timestamp == is_end_timestamp and mismatched is_end="2099-12-31"
                same_ts = json.loads(json.dumps(res_p))
                same_ts["folds"][0]["is_end"] = same_ts["folds"][0]["is_start"]
                same_ts["folds"][0]["is_end_timestamp"] = same_ts["folds"][0]["is_start_timestamp"]
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r26_same_ts", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg_p, result=same_ts, cache=c)
                seq += 1
                bad_date = json.loads(json.dumps(res_p))
                bad_date["folds"][0]["is_end"] = "2099-12-31"
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r26_bad_date", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg_p, result=bad_date, cache=c)
                seq += 1

                # 3. Genuine TradingView pinned legacy_v1 WFA HPO with interior Volume=NaN rows
                nan_df = c.get_ohlcv("NASDAQ:AAPL", adjustment="splits").df.copy()
                nan_df.iloc[410:415, nan_df.columns.get_loc("Volume")] = np.nan
                c_nan = prior.prior.support.make_stub_cache(root / "nan_cache", {"NASDAQ:AAPL": nan_df})
                warm = c_nan.get_ohlcv("NASDAQ:AAPL", adjustment="splits")
                tv_lv_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "split_policy": "legacy_v1",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "cache_only": True,
                    "snapshot_sha256": warm.provenance.snapshot_sha256,
                    "replay_manifest_id": warm.provenance.replay_manifest_id,
                    "params": {
                        "feature_set": "extended",
                        "model_type": "xgboost",
                        "enable_hpo": True,
                        "split_policy": "legacy_v1",
                    },
                }
                tv_lv_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(tv_lv_cfg, cache=c_nan)))
                f0 = tv_lv_res["folds"][0]
                self.assertNotEqual(f0["val_bars"], max(10, int((f0["is_bars"] + f0["val_bars"]) * 0.15)))
                store.upsert_job(job_id="ok_r26_tv_lv_nan", kind="wfa", label="ok", status="completed", created_at=seq, config=tv_lv_cfg, result=tv_lv_res, cache=c_nan)
                seq += 1

                # 4. Malformed fitted_transforms_summary & orphan list feature_fallback_reason across all 4 manifest boundaries
                macro_res = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                mp = macro_res["metadata"]["data_provenance"]
                scalar_body = c.read_input_manifest(mp["input_manifest_id"])

                wfa_macro_cfg = {**self.h.cfg, "n_folds": 3, "train_ratio": 0.5, "params": {**self.h.cfg["params"], "n_epochs": 10}}
                wfa_macro_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_macro_cfg, cache=c)))
                wp = wfa_macro_res["metadata"]["data_provenance"]
                wfa_body = c.read_input_manifest(wp["input_manifest_id"])

                cases: list[tuple[str, dict[str, Any], dict[str, Any], Any]] = [
                    ("scalar_fts_list", scalar_body, mp, lambda b: b.__setitem__("fitted_transforms_summary", [])),
                    ("scalar_fts_none", scalar_body, mp, lambda b: b.__setitem__("fitted_transforms_summary", None)),
                    ("scalar_fts_empty", scalar_body, mp, lambda b: b.__setitem__("fitted_transforms_summary", {})),
                    ("scalar_fts_junk", scalar_body, mp, lambda b: b.__setitem__("fitted_transforms_summary", {"junk": 1})),
                    ("wfa_fts_list", wfa_body, wp, lambda b: b.__setitem__("fitted_transforms_summary", [])),
                    ("wfa_fts_nones", wfa_body, wp, lambda b: b.__setitem__("fitted_transforms_summary", {"folds": [None, None, None]})),
                    ("wfa_fts_empties", wfa_body, wp, lambda b: b.__setitem__("fitted_transforms_summary", {"folds": [{}, {}, {}]})),
                    (
                        "scalar_fts_list_mismatch_fbr",
                        scalar_body,
                        mp,
                        lambda b: b.update({"fitted_transforms_summary": [], "effective_feature_set": ["macro", "macro"], "feature_fallback_reason": [None, None]}),
                    ),
                    (
                        "orphan_fbr_list_no_anchors",
                        scalar_body,
                        mp,
                        lambda b: (b.pop("fitted_transforms_summary", None), b.pop("effective_feature_set", None), b.__setitem__("feature_fallback_reason", [None, None])),
                    ),
                ]
                for label, base_body, prov_obj, mut in cases:
                    bad_body = copy.deepcopy(base_body)
                    mut(bad_body)
                    with self.subTest(fts_case=label):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.write_input_manifest(bad_body)
                        bad_mid = _write_raw_manifest(c, bad_body)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.register_snapshot_reference(
                                snapshot_sha256=prov_obj["snapshot_sha256"],
                                replay_manifest_id=prov_obj["replay_manifest_id"],
                                input_manifest_id=bad_mid,
                                extra_refs=bad_body["snapshot_refs"],
                                register_fn=lambda *a: self.fail("should not invoke register_fn"),
                            )
            finally:
                store.close()

    def test_r27_fail_closed_legacy_wfa_interior_curve_session_status_and_manifest_cv_parity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            leg_dir = root / "legacy_data"
            leg_dir.mkdir()
            idx = pd.date_range("2019-01-02", periods=650, freq="B")
            closes = np.linspace(100.0, 140.0, len(idx)) + np.sin(np.arange(len(idx)) / 7.0) * 4.0
            long_df = pd.DataFrame(
                {"Date": idx.strftime("%Y-%m-%d"), "Open": closes, "High": closes + 1.0, "Low": closes - 1.0, "Close": closes, "Volume": 1_000_000}
            )
            long_df.to_csv(leg_dir / "LONG.csv", index=False)
            short_df = long_df.iloc[:350].copy()
            short_df.to_csv(leg_dir / "SHORT.csv", index=False)
            nan_leg_df = long_df.copy()
            nan_leg_df.loc[410:414, "Volume"] = np.nan
            nan_leg_df.to_csv(leg_dir / "NANVOL.csv", index=False)
            try:
                seq = 1
                # 1. Legacy WFA (HPO & non-HPO) fails closed on absent CSV, bad SHA, forged provenance, NaT bounds, and non-HPO truncation
                for enable_hpo in (True, False):
                    cfg_l = {
                        "dataset_id": "LEGACY_CSV:LONG",
                        "strategy": "PureMLStrategy",
                        "mode": "expanding",
                        "n_folds": 3,
                        "train_ratio": 0.5,
                        "purge_gap": 5,
                        "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": enable_hpo, "tree_max_depth": 4, "tree_n_estimators": 250},
                    }
                    cfg_s = {**cfg_l, "dataset_id": "LEGACY_CSV:SHORT"}
                    with patch.object(engine, "DATA_DIR", leg_dir):
                        res_l = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_l, cache=c)))
                        res_s = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_s, cache=c)))
                        store.upsert_job(job_id=f"ok_r27_leg_{seq}", kind="wfa", label="ok", status="completed", created_at=seq, config=cfg_l, result=res_l, cache=c)
                        seq += 1
                    # Absent CSV fails closed
                    with self.subTest(hpo=enable_hpo, case="absent"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_r27_abs_{seq}", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg_l, result=res_l, cache=c)
                    seq += 1
                    # Missing/fake SHA, forged row_count/bounds, NaT/nan bounds, and coordinated truncation fail closed even with CSV on disk
                    bad_cases = [
                        ("fake_sha", lambda r: r["metadata"]["data_provenance"].__setitem__("snapshot_sha256", "0" * 64)),
                        ("none_sha", lambda r: r["metadata"]["data_provenance"].__setitem__("snapshot_sha256", None)),
                        ("forged_row_count", lambda r: r["metadata"]["data_provenance"].__setitem__("row_count", 350)),
                        ("forged_first", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_first_utc", "2020-01-02")),
                        ("forged_last", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_last_utc", "2020-12-31")),
                        ("nat_bound", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_last_utc", "NaT")),
                        ("nan_bound", lambda r: r["metadata"]["data_provenance"].__setitem__("effective_first_utc", float("nan"))),
                    ]
                    for label, mut in bad_cases:
                        bad_r = json.loads(json.dumps(res_l))
                        mut(bad_r)
                        with self.subTest(hpo=enable_hpo, case=label), patch.object(engine, "DATA_DIR", leg_dir), self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_r27_{seq}", kind="wfa", label=label, status="completed", created_at=seq, config=cfg_l, result=bad_r, cache=c)
                        seq += 1
                    # Coordinated truncation using genuine 350-row result under original 650-row provenance
                    trunc = json.loads(json.dumps(res_s))
                    trunc["metadata"]["dataset_id"] = "LEGACY_CSV:LONG"
                    trunc["metadata"]["data_provenance"] = json.loads(json.dumps(res_l["metadata"]["data_provenance"]))
                    with self.subTest(hpo=enable_hpo, case="coord_trunc"), patch.object(engine, "DATA_DIR", leg_dir), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_r27_tr_{seq}", kind="wfa", label="tr", status="completed", created_at=seq, config=cfg_l, result=trunc, cache=c)
                    seq += 1

                    # Interior stitched_curve date forgery (Fri -> Sat with matching formatted timestamp)
                    from market_calendar import format_series_timestamp
                    from walk_forward import _safe_calendar

                    leg_cal = _safe_calendar("XNYS")
                    sat_fmt = format_series_timestamp(pd.Timestamp("2020-05-09"), interval="1D", calendar=leg_cal)
                    bad_int = json.loads(json.dumps(res_l))
                    bad_int["stitched_curve"][1]["date"] = sat_fmt["date"]
                    bad_int["stitched_curve"][1]["timestamp"] = sat_fmt["timestamp"]
                    with self.subTest(hpo=enable_hpo, case="leg_interior"), patch.object(engine, "DATA_DIR", leg_dir), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id=f"bad_r27_li_{seq}", kind="wfa", label="li", status="completed", created_at=seq, config=cfg_l, result=bad_int, cache=c)
                    seq += 1

                # 2. Genuine legacy CSV with interior Volume=NaN rows persists with verified CSV on disk, fails closed when absent
                for mode in ("rolling", "expanding"):
                    for pol in ("purged_v2", "legacy_v1"):
                        cfg_nv = {
                            "dataset_id": "LEGACY_CSV:NANVOL",
                            "strategy": "PureMLStrategy",
                            "mode": mode,
                            "split_policy": pol,
                            "n_folds": 3,
                            "train_ratio": 0.5,
                            "purge_gap": 5,
                            "params": {"feature_set": "extended", "model_type": "xgboost", "enable_hpo": True, "split_policy": pol},
                        }
                        with patch.object(engine, "DATA_DIR", leg_dir):
                            res_nv = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_nv, cache=c)))
                            store.upsert_job(job_id=f"ok_r27_nv_{seq}", kind="wfa", label="ok", status="completed", created_at=seq, config=cfg_nv, result=res_nv, cache=c)
                            seq += 1
                        with self.subTest(nanvol=(mode, pol)), self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_r27_nv_abs_{seq}", kind="wfa", label="bad", status="completed", created_at=seq, config=cfg_nv, result=res_nv, cache=c)
                        seq += 1

                # 3. Pinned TradingView interior stitched_curve date forgery rejected across 1D & 1h, legacy_v1 & purged_v2
                bars_1h = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
                c_1h = prior.prior.support.make_stub_cache(root / "cache_1h", {"NASDAQ:AAPL": bars_1h})
                for iv, target_cache in (("1D", c), ("1h", c_1h)):
                    warm = target_cache.get_ohlcv("NASDAQ:AAPL", interval=iv, adjustment="splits")
                    for pol in ("legacy_v1", "purged_v2"):
                        tv_cfg = {
                            "dataset_id": "NASDAQ:AAPL",
                            "strategy": "PureMLStrategy",
                            "interval": iv,
                            "adjustment": "splits",
                            "split_policy": pol,
                            "mode": "expanding",
                            "n_folds": 3,
                            "train_ratio": 0.5,
                            "cache_only": True,
                            "snapshot_sha256": warm.provenance.snapshot_sha256,
                            "replay_manifest_id": warm.provenance.replay_manifest_id,
                            "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": True, "split_policy": pol},
                        }
                        tv_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(tv_cfg, cache=target_cache)))
                        store.upsert_job(job_id=f"ok_r27_tv_{seq}", kind="wfa", label="ok", status="completed", created_at=seq, config=tv_cfg, result=tv_res, cache=target_cache)
                        seq += 1
                        tv_bad_int = json.loads(json.dumps(tv_res))
                        tv_bad_int["stitched_curve"][1]["date"] = "2099-12-31"
                        with self.subTest(tv_interior=(iv, pol)), self.assertRaises(PersistenceInvariantError):
                            store.upsert_job(job_id=f"bad_r27_tvi_{seq}", kind="wfa", label="bad", status="completed", created_at=seq, config=tv_cfg, result=tv_bad_int, cache=target_cache)
                        seq += 1

                # 4. TradingView session_verification_status spoofing rejected on both save_run and upsert_job
                tech_cfg = {"dataset_id": "NASDAQ:AAPL", "strategy": "MACrossover", "adjustment": "splits", "params": {"short_window": 5, "long_window": 15}}
                tech_res = json.loads(json.dumps(engine.run_backtest(tech_cfg, cache=c).to_dict()))
                self.assertEqual(tech_res["metadata"]["data_provenance"]["session_verification_status"], "unverified_upstream_request_only")
                spoof_sess = json.loads(json.dumps(tech_res))
                spoof_sess["metadata"]["data_provenance"]["session_verification_status"] = "verified"
                with self.assertRaises(PersistenceInvariantError):
                    store.save_run("bad_r27_sess_sr", tech_cfg, spoof_sess, cache=c)
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r27_sess_jb", kind="backtest", label="bad", status="completed", created_at=seq, config=tech_cfg, result=spoof_sess, cache=c)
                seq += 1

                # 5. Manifest graph validation rejects malformed CV, std<=0, aliases, feature_names, and body contradictions across all 4 boundaries
                cv_cfg = {**self.h.cfg, "params": {**self.h.cfg["params"], "model_type": "logistic_regression", "n_epochs": 5, "enable_cv": True, "cv_folds": 3, "feature_set": "macro"}}
                cv_res = json.loads(json.dumps(engine.run_backtest(cv_cfg, cache=c).to_dict()))
                cv_prov = cv_res["metadata"]["data_provenance"]
                cv_body = c.read_input_manifest(cv_prov["input_manifest_id"])

                fq_cfg = {**self.h.cfg, "params": {**self.h.cfg["params"], "feature_set": "full_quant", "n_epochs": 5}}
                fq_res = json.loads(json.dumps(engine.run_backtest(fq_cfg, cache=c).to_dict()))
                fq_prov = fq_res["metadata"]["data_provenance"]
                fq_body = c.read_input_manifest(fq_prov["input_manifest_id"])

                def _cv_mut(fn):
                    return lambda b: fn(b["fitted_transforms_summary"]["cross_validation"])

                mf_cases: list[tuple[str, dict[str, Any], dict[str, Any], Any]] = [
                    ("cv_junk", cv_body, cv_prov, lambda b: b["fitted_transforms_summary"].__setitem__("cross_validation", {"junk": 1})),
                    ("cv_missing_folds", cv_body, cv_prov, _cv_mut(lambda cv: cv.pop("folds"))),
                    ("cv_wrong_n", cv_body, cv_prov, _cv_mut(lambda cv: cv.__setitem__("n_folds", 4))),
                    ("cv_bad_mode", cv_body, cv_prov, _cv_mut(lambda cv: cv.__setitem__("mode", "bogus"))),
                    ("cv_missing_state", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][0].pop("fitted_transforms_summary"))),
                    ("cv_dup_fold", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][1].__setitem__("fold", 1))),
                    ("cv_wrong_name", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][0]["fitted_transforms_summary"]["feature_names"].__setitem__(0, "forged"))),
                    ("cv_std_zero", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][0]["fitted_transforms_summary"]["std"].__setitem__(0, 0.0))),
                    ("cv_std_neg", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][0]["fitted_transforms_summary"]["std"].__setitem__(0, -1.0))),
                    ("cv_std_alias", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][0]["fitted_transforms_summary"].__setitem__("std_", [x + 1.0 for x in cv["folds"][0]["fitted_transforms_summary"]["std"]]))),
                    ("cv_state_horizon", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][0]["fitted_transforms_summary"].__setitem__("prediction_horizon_bars", 9))),
                    ("cv_feature_set", cv_body, cv_prov, _cv_mut(lambda cv: cv["folds"][0].__setitem__("effective_feature_set", "basic"))),
                    ("fts_std_zero", cv_body, cv_prov, lambda b: b["fitted_transforms_summary"]["std"].__setitem__(0, 0.0)),
                    ("fts_std_neg", cv_body, cv_prov, lambda b: b["fitted_transforms_summary"]["std"].__setitem__(0, -1.0)),
                    ("fts_rfs_mismatch", cv_body, cv_prov, lambda b: b["fitted_transforms_summary"].__setitem__("requested_feature_set", "basic")),
                    ("fts_tv_mismatch", cv_body, cv_prov, lambda b: b["fitted_transforms_summary"].__setitem__("transform_version", "train_only_zscore_winsor_v3")),
                    ("fts_efs_differs_no_fbr", fq_body, fq_prov, lambda b: (b["fitted_transforms_summary"].__setitem__("effective_feature_set", "macro"), b["fitted_transforms_summary"].__setitem__("feature_fallback_reason", None), b.__setitem__("effective_feature_set", "macro"))),
                    ("fts_bad_macro_state", cv_body, cv_prov, lambda b: b["fitted_transforms_summary"].__setitem__("macro_scale_state", None)),
                    ("fts_bad_fund_state", fq_body, fq_prov, lambda b: b["fitted_transforms_summary"].__setitem__("fund_transform_state", None)),
                ]
                for label, base_b, prov_obj, mut in mf_cases:
                    bad_b = copy.deepcopy(base_b)
                    mut(bad_b)
                    with self.subTest(manifest_cv=label):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.write_input_manifest(bad_b)
                        bad_mid = _write_raw_manifest(c, bad_b)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.register_snapshot_reference(
                                snapshot_sha256=prov_obj["snapshot_sha256"],
                                replay_manifest_id=prov_obj["replay_manifest_id"],
                                input_manifest_id=bad_mid,
                                extra_refs=bad_b["snapshot_refs"],
                                register_fn=lambda *a: self.fail("should not invoke register_fn"),
                            )
            finally:
                store.close()

    def test_r28_cv_purge_inferred_flags_single_read_csv_and_wfa_fold_provenance_strictness(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            leg_dir = root / "legacy_data"
            leg_dir.mkdir()
            idx = pd.date_range("2019-01-02", periods=650, freq="B")
            closes = np.linspace(100.0, 140.0, len(idx)) + np.sin(np.arange(len(idx)) / 7.0) * 4.0
            long_df = pd.DataFrame(
                {"Date": idx.strftime("%Y-%m-%d"), "Open": closes, "High": closes + 1.0, "Low": closes - 1.0, "Close": closes, "Volume": 1_000_000}
            )
            csv_path = leg_dir / "LONG.csv"
            long_df.to_csv(csv_path, index=False)
            orig_bytes = csv_path.read_bytes()
            alt_df = long_df.copy()
            # Swap an interior Monday in the OOS window to Saturday while keeping row count & endpoints identical
            swap_pos = 400
            while pd.Timestamp(alt_df.loc[swap_pos, "Date"]).weekday() != 0:
                swap_pos += 1
            alt_df.loc[swap_pos, "Date"] = (pd.Timestamp(alt_df.loc[swap_pos, "Date"]) - pd.Timedelta(days=2)).strftime("%Y-%m-%d")
            alt_bytes = alt_df.to_csv(index=False).encode("utf-8")
            try:
                # 1. CV purge contradictions, inferred include_missing_flags mismatch, & omitted non_equity_fallback bad target
                cv_cfg = {
                    **self.h.cfg,
                    "params": {**self.h.cfg["params"], "model_type": "logistic_regression", "n_epochs": 5, "enable_cv": True, "cv_folds": 3, "feature_set": "macro"},
                }
                cv_res = json.loads(json.dumps(engine.run_backtest(cv_cfg, cache=c).to_dict()))
                cv_prov = cv_res["metadata"]["data_provenance"]
                cv_body = c.read_input_manifest(cv_prov["input_manifest_id"])

                def _cv_mut(fn):
                    return lambda b: fn(b["fitted_transforms_summary"]["cross_validation"])

                def _strip_imf_and_flip(b: dict[str, Any]) -> None:
                    b["fitted_transforms_summary"].pop("include_missing_flags", None)
                    for cf in b["fitted_transforms_summary"]["cross_validation"]["folds"]:
                        cf["fitted_transforms_summary"].pop("include_missing_flags", None)
                    b["include_missing_flags"] = True

                def _omit_nef_bad_target(b: dict[str, Any]) -> None:
                    b.pop("non_equity_fallback", None)
                    fts = b["fitted_transforms_summary"]
                    fts.pop("non_equity_fallback", None)
                    fts.pop("cross_validation", None)
                    b["requested_feature_set"] = "full_quant"
                    b["effective_feature_set"] = "basic"
                    b["feature_fallback_reason"] = "forged"
                    fts["requested_feature_set"] = "full_quant"
                    fts["effective_feature_set"] = "basic"
                    fts["feature_fallback_reason"] = "forged"
                    fts["feature_names"] = ["ret_5d", "vol_20d", "rsi_14", "sma50_ratio"]
                    fts["mean"] = [0.0, 0.0, 0.0, 0.0]
                    fts["std"] = [1.0, 1.0, 1.0, 1.0]

                r28_mf_cases = [
                    ("cv_fold_purge_0", _cv_mut(lambda cv: cv["folds"][0].__setitem__("purge_gap", 0))),
                    ("cv_req_purge_99", _cv_mut(lambda cv: cv.__setitem__("requested_purge_gap", 99))),
                    ("cv_min_purge_0", _cv_mut(lambda cv: cv.__setitem__("min_purge_gap", 0))),
                    ("cv_min_req_0_under_h5", _cv_mut(lambda cv: (cv.__setitem__("min_purge_gap", 0), cv.__setitem__("requested_purge_gap", 0)))),
                    ("inferred_imf_mismatch", _strip_imf_and_flip),
                    ("omitted_nef_bad_target", _omit_nef_bad_target),
                ]
                for label, mut in r28_mf_cases:
                    bad_b = copy.deepcopy(cv_body)
                    mut(bad_b)
                    with self.subTest(manifest_r28=label):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.write_input_manifest(bad_b)
                        bad_mid = _write_raw_manifest(c, bad_b)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.register_snapshot_reference(
                                snapshot_sha256=cv_prov["snapshot_sha256"],
                                replay_manifest_id=cv_prov["replay_manifest_id"],
                                input_manifest_id=bad_mid,
                                extra_refs=bad_b["snapshot_refs"],
                                register_fn=lambda *a: self.fail("should not invoke register_fn"),
                            )

                # Positive control: hourly trading_day_scaled CV manifest with fold_gaps > min_purge_gap passes all 4 boundaries
                bars_1h = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
                _, funds_1h, cal_1h = prior.prior.TestAstraPhase4().inputs()
                c_1h = prior.prior.support.make_stub_cache(
                    root / "cache_1h", {"NASDAQ:AAPL": bars_1h}, calendar_df=cal_1h, fundamentals={"NASDAQ:AAPL": funds_1h}
                )
                scaled_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "interval": "1h",
                    "adjustment": "splits",
                    "lookback_mode": "trading_day_scaled",
                    "prediction_horizon_bars": 5,
                    "params": {
                        "feature_set": "macro",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "cv_purge_gap": 5,
                        "lookback_mode": "trading_day_scaled",
                        "prediction_horizon_bars": 5,
                    },
                }
                scaled_res = json.loads(json.dumps(engine.run_backtest(scaled_cfg, cache=c_1h).to_dict()))
                sp = scaled_res["metadata"]["data_provenance"]
                s_mid = sp["input_manifest_id"]
                s_body = c_1h.read_input_manifest(s_mid)
                self.assertTrue(any(f["purge_gap"] > s_body["fitted_transforms_summary"]["cross_validation"]["min_purge_gap"] for f in s_body["fitted_transforms_summary"]["cross_validation"]["folds"]))
                c_1h.write_input_manifest(s_body)
                c_1h.replay_input_manifest(s_mid)
                called = []
                c_1h.register_snapshot_reference(
                    snapshot_sha256=sp["snapshot_sha256"],
                    replay_manifest_id=sp["replay_manifest_id"],
                    input_manifest_id=s_mid,
                    extra_refs=s_body["snapshot_refs"],
                    register_fn=lambda *a: called.append(True),
                )
                self.assertEqual(called, [True])

                # 2. TOCTOU single-read proof & corrupt CSV parse error normalization
                leg_cfg = {
                    "dataset_id": "LEGACY_CSV:LONG",
                    "strategy": "PureMLStrategy",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "purge_gap": 5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": False, "tree_max_depth": 4, "tree_n_estimators": 250},
                }
                with patch.object(engine, "DATA_DIR", leg_dir):
                    res_orig = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(leg_cfg, cache=c)))
                csv_path.write_bytes(alt_bytes)
                with patch.object(engine, "DATA_DIR", leg_dir):
                    res_alt = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(leg_cfg, cache=c)))
                res_alt_forged_sha = json.loads(json.dumps(res_alt))
                res_alt_forged_sha["metadata"]["data_provenance"]["snapshot_sha256"] = res_orig["metadata"]["data_provenance"]["snapshot_sha256"]

                real_read_bytes = Path.read_bytes

                def _swap_after_read(self_path: Path) -> bytes:
                    data = real_read_bytes(self_path)
                    if self_path.resolve() == csv_path.resolve():
                        self_path.write_bytes(alt_bytes)
                    return data

                csv_path.write_bytes(orig_bytes)
                with patch.object(engine, "DATA_DIR", leg_dir), patch.object(Path, "read_bytes", _swap_after_read):
                    store.upsert_job(job_id="ok_r28_toctou_orig", kind="wfa", label="ok", status="completed", created_at=1, config=leg_cfg, result=res_orig, cache=c)
                csv_path.write_bytes(orig_bytes)
                with patch.object(engine, "DATA_DIR", leg_dir), patch.object(Path, "read_bytes", _swap_after_read), self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r28_toctou_alt", kind="wfa", label="bad", status="completed", created_at=2, config=leg_cfg, result=res_alt_forged_sha, cache=c)

                # Corrupt CSV bytes matching snapshot_sha256 raise PersistenceInvariantError (not ParserError)
                corrupt_dir = root / "corrupt_leg"
                corrupt_dir.mkdir()
                corrupt_bytes = b"not,a,valid,csv\nonly_garbage"
                (corrupt_dir / "LONG.csv").write_bytes(corrupt_bytes)
                corrupt_res = json.loads(json.dumps(res_orig))
                corrupt_res["metadata"]["data_provenance"]["snapshot_sha256"] = tv_cache._sha256_bytes(corrupt_bytes) if hasattr(tv_cache, "_sha256_bytes") else __import__("hashlib").sha256(corrupt_bytes).hexdigest()
                with patch.object(engine, "DATA_DIR", corrupt_dir), self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(job_id="bad_r28_corrupt_csv", kind="wfa", label="bad", status="completed", created_at=3, config=leg_cfg, result=corrupt_res, cache=c)

                # 3. Sequential fold indices, non-HPO val_bars rejection, & strict legacy provenance bounds
                csv_path.write_bytes(orig_bytes)
                tv_wfa_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": False},
                }
                tv_wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(tv_wfa_cfg, cache=c)))
                for label, base_cfg, base_res, mut, use_leg in (
                    ("leg_dup_fold", leg_cfg, res_orig, lambda r: r["folds"][0].__setitem__("fold", 2), True),
                    ("tv_dup_fold", tv_wfa_cfg, tv_wfa_res, lambda r: r["folds"][0].__setitem__("fold", 2), False),
                    ("leg_nonhpo_val_bars", leg_cfg, res_orig, lambda r: r["folds"][0].__setitem__("val_bars", 999), True),
                    ("tv_nonhpo_val_bars_none", tv_wfa_cfg, tv_wfa_res, lambda r: r["folds"][0].__setitem__("val_bars", None), False),
                    ("leg_req_start_false", leg_cfg, res_orig, lambda r: r["metadata"]["data_provenance"].__setitem__("requested_start_utc", False), True),
                    ("leg_req_end_list", leg_cfg, res_orig, lambda r: r["metadata"]["data_provenance"].__setitem__("requested_end_utc", []), True),
                    ("leg_req_start_empty", leg_cfg, res_orig, lambda r: r["metadata"]["data_provenance"].__setitem__("requested_start_utc", ""), True),
                    ("leg_eff_last_ts", leg_cfg, res_orig, lambda r: r["metadata"]["data_provenance"].__setitem__("effective_last_utc", "2020-09-25T18:01:00Z"), True),
                    ("leg_eff_first_ts", leg_cfg, res_orig, lambda r: r["metadata"]["data_provenance"].__setitem__("effective_first_utc", "2019-01-02T00:00:00Z"), True),
                ):
                    bad_w = json.loads(json.dumps(base_res))
                    mut(bad_w)
                    with self.subTest(strict_wfa=label):
                        if use_leg:
                            with patch.object(engine, "DATA_DIR", leg_dir), self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(job_id=f"bad_r28_{label}", kind="wfa", label=label, status="completed", created_at=4, config=base_cfg, result=bad_w, cache=c)
                        else:
                            with self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(job_id=f"bad_r28_{label}", kind="wfa", label=label, status="completed", created_at=4, config=base_cfg, result=bad_w, cache=c)
            finally:
                store.close()

    def test_r29_parquet_parity_empty_dates_basic_flags_and_cv_omissions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                idx = pd.date_range("2019-01-02", periods=650, freq="B")
                closes = np.linspace(100.0, 140.0, len(idx)) + np.sin(np.arange(len(idx)) / 7.0) * 4.0
                base_frame = pd.DataFrame(
                    {"Date": idx.strftime("%Y-%m-%d"), "Open": closes, "High": closes + 1.0, "Low": closes - 1.0, "Close": closes, "Volume": 1_000_000}
                )

                # 1. Legacy Parquet WFA controls: "Date", lowercase "date", and interior NaN Close
                for pq_label, df_mut in (
                    ("upper_Date", lambda d: d),
                    ("lower_date", lambda d: d.rename(columns={"Date": "date"})),
                    ("nan_close", lambda d: d.assign(Close=d["Close"].mask(d.index.isin([10, 120, 420])))),
                ):
                    pq_dir = root / f"pq_{pq_label}"
                    pq_dir.mkdir()
                    pq_path = pq_dir / "SAMPLE.parquet"
                    df_mut(base_frame.copy()).to_parquet(pq_path, index=False)
                    pq_cfg = {
                        "dataset_id": "LEGACY_CSV:SAMPLE",
                        "strategy": "PureMLStrategy",
                        "mode": "expanding",
                        "n_folds": 3,
                        "train_ratio": 0.5,
                        "purge_gap": 5,
                        "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": False, "tree_max_depth": 4, "tree_n_estimators": 250},
                    }
                    with patch.object(engine, "DATA_DIR", pq_dir):
                        pq_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(pq_cfg, cache=c)))
                        with self.subTest(parquet_wfa=pq_label):
                            store.upsert_job(
                                job_id=f"ok_r29_pq_{pq_label}", kind="wfa", label=pq_label, status="completed",
                                created_at=1, config=pq_cfg, result=pq_res, cache=c,
                            )
                            tampered = json.loads(json.dumps(pq_res))
                            tampered["stitched_curve"][10]["date"] = "1999-01-01"
                            with self.assertRaises(PersistenceInvariantError):
                                store.upsert_job(
                                    job_id=f"bad_r29_pq_{pq_label}", kind="wfa", label=pq_label, status="completed",
                                    created_at=2, config=pq_cfg, result=tampered, cache=c,
                                )

                # 2. Legacy CSV WFA with start_date="" / end_date="" normalizes provenance to None; forged "" rejected
                csv_dir = root / "csv_empty"
                csv_dir.mkdir()
                base_frame.to_csv(csv_dir / "SAMPLE.csv", index=False)
                empty_cfg = {
                    "dataset_id": "LEGACY_CSV:SAMPLE",
                    "strategy": "PureMLStrategy",
                    "start_date": "",
                    "end_date": "",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "purge_gap": 5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": False},
                }
                with patch.object(engine, "DATA_DIR", csv_dir):
                    empty_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(empty_cfg, cache=c)))
                    self.assertIsNone(empty_res["metadata"]["data_provenance"]["requested_start_utc"])
                    self.assertIsNone(empty_res["metadata"]["data_provenance"]["requested_end_utc"])
                    store.upsert_job(
                        job_id="ok_r29_empty_dates", kind="wfa", label="empty", status="completed",
                        created_at=3, config=empty_cfg, result=empty_res, cache=c,
                    )
                    forged_empty = json.loads(json.dumps(empty_res))
                    forged_empty["metadata"]["data_provenance"]["requested_start_utc"] = ""
                    with self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id="bad_r29_forged_empty_start", kind="wfa", label="bad_empty", status="completed",
                            created_at=4, config=empty_cfg, result=forged_empty, cache=c,
                        )
                    forged_empty_end = json.loads(json.dumps(empty_res))
                    forged_empty_end["metadata"]["data_provenance"]["requested_end_utc"] = ""
                    with self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id="bad_r29_forged_empty_end", kind="wfa", label="bad_empty_end", status="completed",
                            created_at=5, config=empty_cfg, result=forged_empty_end, cache=c,
                        )

                def _assert_all_4_pass(body: dict[str, Any], prov: dict[str, Any], tag: str) -> None:
                    with self.subTest(manifest_pass=tag):
                        mid, _ = c.write_input_manifest(body)
                        c.read_input_manifest(mid)
                        c.replay_input_manifest(mid)
                        called: list[bool] = []
                        c.register_snapshot_reference(
                            snapshot_sha256=prov["snapshot_sha256"],
                            replay_manifest_id=prov["replay_manifest_id"],
                            input_manifest_id=mid,
                            extra_refs=body["snapshot_refs"],
                            register_fn=lambda *a: called.append(True),
                        )
                        self.assertEqual(called, [True])

                def _assert_all_4_reject(body: dict[str, Any], prov: dict[str, Any], tag: str) -> None:
                    with self.subTest(manifest_reject=tag):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.write_input_manifest(body)
                        bad_mid = _write_raw_manifest(c, body)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.replay_input_manifest(bad_mid)
                        called: list[bool] = []
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            c.register_snapshot_reference(
                                snapshot_sha256=prov["snapshot_sha256"],
                                replay_manifest_id=prov["replay_manifest_id"],
                                input_manifest_id=bad_mid,
                                extra_refs=body["snapshot_refs"],
                                register_fn=lambda *a: called.append(True),
                            )
                        self.assertEqual(called, [])

                # 4. purged_v2 bar_native CV manifest omitting min_purge_gap & requested_purge_gap with gap=7 > horizon=5
                cv7_cfg = {
                    **self.h.cfg,
                    "lookback_mode": "bar_native",
                    "prediction_horizon_bars": 5,
                    "params": {
                        **self.h.cfg["params"],
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "cv_purge_gap": 7,
                        "feature_set": "macro",
                        "lookback_mode": "bar_native",
                        "prediction_horizon_bars": 5,
                    },
                }
                cv7_res = json.loads(json.dumps(engine.run_backtest(cv7_cfg, cache=c).to_dict()))
                cv7_prov = cv7_res["metadata"]["data_provenance"]
                cv7_body = c.read_input_manifest(cv7_prov["input_manifest_id"])

                # Explicitly verify optional include_missing_flags omission on basic & extended when body flag is False
                from preprocessing_pipeline import feature_names_for_set

                for fs in ("basic", "extended"):
                    fnames_fs = feature_names_for_set(fs, include_missing_flags=False)
                    omitted_b = copy.deepcopy(cv7_body)
                    omitted_b["include_missing_flags"] = False
                    omitted_b["requested_feature_set"] = fs
                    omitted_b["effective_feature_set"] = fs
                    fts_fs = omitted_b["fitted_transforms_summary"]
                    fts_fs.pop("cross_validation", None)
                    fts_fs.pop("include_missing_flags", None)
                    fts_fs["requested_feature_set"] = fs
                    fts_fs["effective_feature_set"] = fs
                    fts_fs["feature_names"] = list(fnames_fs)
                    fts_fs["mean"] = [0.0] * len(fnames_fs)
                    fts_fs["std"] = [1.0] * len(fnames_fs)
                    fts_fs["macro_scale_state"] = None
                    fts_fs["fund_transform_state"] = None
                    _assert_all_4_pass(omitted_b, cv7_prov, f"{fs}_omit_imf_false")
                    explicit_bad = copy.deepcopy(omitted_b)
                    explicit_bad["fitted_transforms_summary"]["include_missing_flags"] = True
                    _assert_all_4_reject(explicit_bad, cv7_prov, f"{fs}_explicit_imf_true_vs_false")

                cv7_omit = copy.deepcopy(cv7_body)
                cv7_omit["fitted_transforms_summary"]["cross_validation"].pop("min_purge_gap", None)
                cv7_omit["fitted_transforms_summary"]["cross_validation"].pop("requested_purge_gap", None)
                _assert_all_4_pass(cv7_omit, cv7_prov, "purged_v2_bar_native_omit_gaps_7_gt_h5")

                cv7_nonunif = copy.deepcopy(cv7_omit)
                cv7_nonunif["fitted_transforms_summary"]["cross_validation"]["folds"][0]["purge_gap"] = 5
                _assert_all_4_reject(cv7_nonunif, cv7_prov, "purged_v2_bar_native_nonuniform_5_7_7")

                cv7_subh = copy.deepcopy(cv7_omit)
                cv7_subh["fitted_transforms_summary"]["cross_validation"]["purge_gap"] = 4
                for cf in cv7_subh["fitted_transforms_summary"]["cross_validation"]["folds"]:
                    cf["purge_gap"] = 4
                _assert_all_4_reject(cv7_subh, cv7_prov, "purged_v2_bar_native_sub_horizon_4")

                # 5. All 4 CV omission bypasses rejected across all 4 boundaries (+ legacy uniform positive control)
                leg_cv_omit_ok = copy.deepcopy(cv7_omit)
                leg_cv_omit_ok["split_policy"] = "legacy_v1"
                leg_cv_omit_ok["fitted_transforms_summary"]["split_policy"] = "legacy_v1"
                leg_cv_omit_ok["fitted_transforms_summary"]["cross_validation"]["purge_gap"] = 2
                for cf in leg_cv_omit_ok["fitted_transforms_summary"]["cross_validation"]["folds"]:
                    cf["purge_gap"] = 2
                    cf["fitted_transforms_summary"]["split_policy"] = "legacy_v1"
                _assert_all_4_pass(leg_cv_omit_ok, cv7_prov, "legacy_v1_omit_gaps_uniform_2")

                leg_cv_nonunif = copy.deepcopy(leg_cv_omit_ok)
                leg_cv_nonunif["fitted_transforms_summary"]["cross_validation"]["folds"][0]["purge_gap"] = 1
                _assert_all_4_reject(leg_cv_nonunif, cv7_prov, "legacy_v1_omit_gaps_nonuniform_1_2_2")

                # Forged horizon retained only in CV folds with gaps forged to 0
                h_only_folds = copy.deepcopy(cv7_omit)
                h_only_folds.pop("prediction_horizon_bars", None)
                h_only_folds["fitted_transforms_summary"].pop("prediction_horizon_bars", None)
                h_only_folds["fitted_transforms_summary"]["cross_validation"]["purge_gap"] = 0
                for cf in h_only_folds["fitted_transforms_summary"]["cross_validation"]["folds"]:
                    cf["purge_gap"] = 0
                    cf["fitted_transforms_summary"]["prediction_horizon_bars"] = 5
                _assert_all_4_reject(h_only_folds, cv7_prov, "horizon_only_in_cv_folds_gaps_0")

                # Body omits include_missing_flags; primary 18F macro vs 19F flagged CV fold
                flagged_cfg = {
                    **self.h.cfg,
                    "params": {
                        **self.h.cfg["params"],
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "feature_set": "macro",
                        "include_missing_flags": True,
                    },
                }
                flagged_res = json.loads(json.dumps(engine.run_backtest(flagged_cfg, cache=c).to_dict()))
                flagged_body = c.read_input_manifest(flagged_res["metadata"]["data_provenance"]["input_manifest_id"])
                flags_mismatch = copy.deepcopy(cv7_body)
                flags_mismatch.pop("include_missing_flags", None)
                flags_mismatch["fitted_transforms_summary"]["cross_validation"]["folds"][0]["fitted_transforms_summary"] = copy.deepcopy(
                    flagged_body["fitted_transforms_summary"]["cross_validation"]["folds"][0]["fitted_transforms_summary"]
                )
                _assert_all_4_reject(flags_mismatch, cv7_prov, "omitted_body_flags_primary_18f_vs_fold_19f")

                # Body omits split_policy; primary purged_v2 vs CV fold legacy_v1
                policy_mismatch = copy.deepcopy(cv7_body)
                policy_mismatch.pop("split_policy", None)
                policy_mismatch["fitted_transforms_summary"]["cross_validation"]["folds"][0]["fitted_transforms_summary"]["split_policy"] = "legacy_v1"
                _assert_all_4_reject(policy_mismatch, cv7_prov, "omitted_body_policy_primary_purged_vs_fold_legacy")

                # 6. Multi-fold WFA cross-state mismatch when body omits split_policy or include_missing_flags
                wfa_m_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "macro", "model_type": "xgboost", "enable_hpo": False},
                }
                wfa_m_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_m_cfg, cache=c)))
                wfa_m_prov = wfa_m_res["metadata"]["data_provenance"]
                wfa_m_body = c.read_input_manifest(wfa_m_prov["input_manifest_id"])
                wfa_pol_bad = copy.deepcopy(wfa_m_body)
                wfa_pol_bad.pop("split_policy", None)
                wfa_pol_bad["fitted_transforms_summary"]["folds"][0]["split_policy"] = "purged_v2"
                wfa_pol_bad["fitted_transforms_summary"]["folds"][1]["split_policy"] = "legacy_v1"
                _assert_all_4_reject(wfa_pol_bad, wfa_m_prov, "wfa_omitted_body_policy_cross_fold_mismatch")

                wfa_flag_bad = copy.deepcopy(wfa_m_body)
                wfa_flag_bad.pop("include_missing_flags", None)
                wfa_flag_bad["fitted_transforms_summary"]["folds"][0]["include_missing_flags"] = False
                wfa_flag_bad["fitted_transforms_summary"]["folds"][1] = copy.deepcopy(
                    flagged_body["fitted_transforms_summary"]["cross_validation"]["folds"][0]["fitted_transforms_summary"]
                )
                wfa_flag_bad["fitted_transforms_summary"]["folds"][1]["include_missing_flags"] = True
                _assert_all_4_reject(wfa_flag_bad, wfa_m_prov, "wfa_omitted_body_flags_cross_fold_mismatch")
            finally:
                store.close()

    def test_r30_lossless_timestamps_omitted_lag_and_unknown_policy_cv_gaps(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. Lossless fractional-second & non-ISO datetime normalization + whitespace-only dates
                idx = pd.date_range("2019-01-02", periods=650, freq="B")
                closes = np.linspace(100.0, 140.0, len(idx)) + np.sin(np.arange(len(idx)) / 7.0) * 4.0
                base_frame = pd.DataFrame(
                    {"Date": idx.strftime("%Y-%m-%d"), "Open": closes, "High": closes + 1.0, "Low": closes - 1.0, "Close": closes, "Volume": 1_000_000}
                )
                csv_dir = root / "csv_r30"
                csv_dir.mkdir()
                base_frame.to_csv(csv_dir / "SAMPLE.csv", index=False)
                base_leg = {
                    "dataset_id": "LEGACY_CSV:SAMPLE",
                    "strategy": "PureMLStrategy",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "purge_gap": 5,
                    "params": {"feature_set": "basic", "model_type": "xgboost", "enable_hpo": False},
                }
                with patch.object(engine, "DATA_DIR", csv_dir):
                    cfg_mid = {**base_leg, "start_date": "2019-02-01T00:00:00Z"}
                    cfg_frac = {**base_leg, "start_date": "2019-02-01T00:00:00.500Z"}
                    res_mid = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_mid, cache=c)))
                    res_frac = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_frac, cache=c)))
                    self.assertEqual(res_mid["metadata"]["data_provenance"]["requested_start_utc"], "2019-02-01T00:00:00Z")
                    self.assertEqual(res_frac["metadata"]["data_provenance"]["requested_start_utc"], "2019-02-01T00:00:00.5Z")
                    self.assertNotEqual(res_mid["folds"][0]["is_start"], res_frac["folds"][0]["is_start"])
                    store.upsert_job(job_id="ok_r30_mid", kind="wfa", label="mid", status="completed", created_at=1, config=cfg_mid, result=res_mid, cache=c)
                    store.upsert_job(job_id="ok_r30_frac", kind="wfa", label="frac", status="completed", created_at=2, config=cfg_frac, result=res_frac, cache=c)
                    with self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id="bad_r30_mid_under_frac", kind="wfa", label="bad", status="completed", created_at=3, config=cfg_frac, result=res_mid, cache=c)
                    forged_mid = json.loads(json.dumps(res_mid))
                    forged_mid["metadata"]["data_provenance"]["requested_start_utc"] = "2019-02-01T00:00:00.5Z"
                    with self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(job_id="bad_r30_forged_frac_prov", kind="wfa", label="bad", status="completed", created_at=4, config=cfg_frac, result=forged_mid, cache=c)

                    cfg_space = {**base_leg, "start_date": "2019-02-01 12:00:00", "end_date": "2021-05-03"}
                    res_space = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_space, cache=c)))
                    self.assertEqual(res_space["metadata"]["data_provenance"]["requested_start_utc"], "2019-02-01T12:00:00Z")
                    store.upsert_job(job_id="ok_r30_space", kind="wfa", label="space", status="completed", created_at=5, config=cfg_space, result=res_space, cache=c)
                    with self.assertRaises(ValueError):
                        walk_forward.run_walk_forward_analysis({**base_leg, "start_date": "2019/02/01 12:00:00", "end_date": "2021-05-03"}, cache=c)

                    cfg_ws = {**base_leg, "start_date": "   ", "end_date": "   "}
                    res_ws = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(cfg_ws, cache=c)))
                    self.assertIsNone(res_ws["metadata"]["data_provenance"]["requested_start_utc"])
                    self.assertIsNone(res_ws["metadata"]["data_provenance"]["requested_end_utc"])
                    store.upsert_job(job_id="ok_r30_ws", kind="wfa", label="ws", status="completed", created_at=6, config=cfg_ws, result=res_ws, cache=c)

                def _assert_all_4_pass(body: dict[str, Any], prov: dict[str, Any], tag: str, cache_obj: Any = c) -> str:
                    with self.subTest(manifest_pass=tag):
                        mid, _ = cache_obj.write_input_manifest(body)
                        cache_obj.read_input_manifest(mid)
                        cache_obj.replay_input_manifest(mid)
                        called: list[bool] = []
                        cache_obj.register_snapshot_reference(
                            snapshot_sha256=prov["snapshot_sha256"],
                            replay_manifest_id=prov["replay_manifest_id"],
                            input_manifest_id=mid,
                            extra_refs=body["snapshot_refs"],
                            register_fn=lambda *a: called.append(True),
                        )
                        self.assertEqual(called, [True])
                        return mid
                    raise AssertionError("unreachable")

                def _assert_all_4_reject(body: dict[str, Any], prov: dict[str, Any], tag: str, cache_obj: Any = c) -> None:
                    with self.subTest(manifest_reject=tag):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.write_input_manifest(body)
                        bad_mid = _write_raw_manifest(cache_obj, body)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.replay_input_manifest(bad_mid)
                        called: list[bool] = []
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.register_snapshot_reference(
                                snapshot_sha256=prov["snapshot_sha256"],
                                replay_manifest_id=prov["replay_manifest_id"],
                                input_manifest_id=bad_mid,
                                extra_refs=body["snapshot_refs"],
                                register_fn=lambda *a: called.append(True),
                            )
                        self.assertEqual(called, [])

                # 2. Omitted body["fundamental_lag_days"] vs body["fundamentals"] lag=45 & replay_input_manifest
                fq_cv_cfg = {
                    **self.h.cfg,
                    "params": {
                        **self.h.cfg["params"],
                        "feature_set": "full_quant",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "fundamental_lag_days": 45,
                    },
                }
                fq_cv_res = json.loads(json.dumps(engine.run_backtest(fq_cv_cfg, cache=c).to_dict()))
                fq_cv_prov = fq_cv_res["metadata"]["data_provenance"]
                fq_cv_body = c.read_input_manifest(fq_cv_prov["input_manifest_id"])
                self.assertTrue(fq_cv_body.get("fundamentals"))

                fq_cv_lag60 = copy.deepcopy(fq_cv_body)
                fq_cv_lag60.pop("fundamental_lag_days", None)
                fq_cv_lag60["fitted_transforms_summary"]["fundamental_lag_days"] = 60
                for cf in fq_cv_lag60["fitted_transforms_summary"]["cross_validation"]["folds"]:
                    cf["fitted_transforms_summary"]["fundamental_lag_days"] = 60
                _assert_all_4_reject(fq_cv_lag60, fq_cv_prov, "fq_cv_omit_body_lag_fts60_vs_funds45")

                fq_cv_omit_ok = copy.deepcopy(fq_cv_body)
                fq_cv_omit_ok.pop("fundamental_lag_days", None)
                omit_mid = _assert_all_4_pass(fq_cv_omit_ok, fq_cv_prov, "fq_cv_omit_body_lag_valid_45")
                c.replay_input_manifest(omit_mid, expected_fundamental_lag_days=45)
                with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                    c.replay_input_manifest(omit_mid, expected_fundamental_lag_days=60)
                with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                    engine.run_backtest(
                        {
                            **fq_cv_cfg,
                            "input_manifest_id": omit_mid,
                            "fundamental_lag_days": 60,
                            "params": {**fq_cv_cfg["params"], "input_manifest_id": omit_mid, "fundamental_lag_days": 60},
                        },
                        cache=c,
                    )

                fq_wfa_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "params": {"feature_set": "full_quant", "model_type": "xgboost", "enable_hpo": False, "fundamental_lag_days": 45},
                }
                fq_wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(fq_wfa_cfg, cache=c)))
                fq_wfa_prov = fq_wfa_res["metadata"]["data_provenance"]
                fq_wfa_body = c.read_input_manifest(fq_wfa_prov["input_manifest_id"])
                fq_wfa_lag60 = copy.deepcopy(fq_wfa_body)
                fq_wfa_lag60.pop("fundamental_lag_days", None)
                for sf in fq_wfa_lag60["fitted_transforms_summary"]["folds"]:
                    sf["fundamental_lag_days"] = 60
                _assert_all_4_reject(fq_wfa_lag60, fq_wfa_prov, "fq_wfa_omit_body_lag_folds60_vs_funds45")

                # 3. Unknown split_policy feasible CV purge gaps (bar_native & trading_day_scaled)
                bn_cfg = {
                    **self.h.cfg,
                    "lookback_mode": "bar_native",
                    "prediction_horizon_bars": 5,
                    "params": {
                        **self.h.cfg["params"],
                        "feature_set": "macro",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "cv_purge_gap": 2,
                        "lookback_mode": "bar_native",
                        "prediction_horizon_bars": 5,
                    },
                }
                bn_res = json.loads(json.dumps(engine.run_backtest(bn_cfg, cache=c).to_dict()))
                bn_prov = bn_res["metadata"]["data_provenance"]
                bn_body = c.read_input_manifest(bn_prov["input_manifest_id"])

                def _strip_policy_and_min(src: dict[str, Any], gap_vals: list[int]) -> dict[str, Any]:
                    b = copy.deepcopy(src)
                    b.pop("split_policy", None)
                    fts = b["fitted_transforms_summary"]
                    fts.pop("split_policy", None)
                    cv = fts["cross_validation"]
                    cv.pop("min_purge_gap", None)
                    cv["requested_purge_gap"] = 2
                    cv["purge_gap"] = max(gap_vals)
                    for ci, cf in enumerate(cv["folds"]):
                        cf["purge_gap"] = gap_vals[ci]
                        cf["fitted_transforms_summary"].pop("split_policy", None)
                    return b

                for ok_g in (2, 5):
                    _assert_all_4_pass(_strip_policy_and_min(bn_body, [ok_g, ok_g, ok_g]), bn_prov, f"bn_no_policy_gap_{ok_g}")
                for bad_g in (3, 6):
                    _assert_all_4_reject(_strip_policy_and_min(bn_body, [bad_g, bad_g, bad_g]), bn_prov, f"bn_no_policy_gap_{bad_g}")

                bars_1h = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
                _, funds_1h, cal_1h = prior.prior.TestAstraPhase4().inputs()
                c_1h = prior.prior.support.make_stub_cache(
                    root / "cache_1h_r30", {"NASDAQ:AAPL": bars_1h}, calendar_df=cal_1h, fundamentals={"NASDAQ:AAPL": funds_1h}
                )
                sc_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "interval": "1h",
                    "adjustment": "splits",
                    "lookback_mode": "trading_day_scaled",
                    "prediction_horizon_bars": 5,
                    "params": {
                        "feature_set": "macro",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "cv_purge_gap": 2,
                        "lookback_mode": "trading_day_scaled",
                        "prediction_horizon_bars": 5,
                    },
                }
                sc_res = json.loads(json.dumps(engine.run_backtest(sc_cfg, cache=c_1h).to_dict()))
                sc_prov = sc_res["metadata"]["data_provenance"]
                sc_body = c_1h.read_input_manifest(sc_prov["input_manifest_id"])
                for ok_vals in ([2, 2, 2], [37, 38, 39]):
                    _assert_all_4_pass(_strip_policy_and_min(sc_body, ok_vals), sc_prov, f"sc_no_policy_{ok_vals}", cache_obj=c_1h)
                for bad_vals in ([3, 3, 3], [2, 5, 6]):
                    _assert_all_4_reject(_strip_policy_and_min(sc_body, bad_vals), sc_prov, f"sc_no_policy_{bad_vals}", cache_obj=c_1h)
            finally:
                store.close()

    def test_r31_purged_zero_gap_null_lag_omit60_replay_tv_dates_and_nanosecond_bounds(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")
            store = RunHistoryStore(root / "runs.db")
            try:
                def _assert_all_4_pass(body: dict[str, Any], prov: dict[str, Any], tag: str, cache_obj: Any = c) -> str:
                    with self.subTest(manifest_pass=tag):
                        mid, _ = cache_obj.write_input_manifest(body)
                        cache_obj.read_input_manifest(mid)
                        cache_obj.replay_input_manifest(mid)
                        called: list[bool] = []
                        cache_obj.register_snapshot_reference(
                            snapshot_sha256=prov["snapshot_sha256"],
                            replay_manifest_id=prov["replay_manifest_id"],
                            input_manifest_id=mid,
                            extra_refs=body["snapshot_refs"],
                            register_fn=lambda *a: called.append(True),
                        )
                        self.assertEqual(called, [True])
                        return mid
                    raise AssertionError("unreachable")

                def _assert_all_4_reject(body: dict[str, Any], prov: dict[str, Any], tag: str, cache_obj: Any = c) -> None:
                    with self.subTest(manifest_reject=tag):
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.write_input_manifest(body)
                        bad_mid = _write_raw_manifest(cache_obj, body)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.read_input_manifest(bad_mid)
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.replay_input_manifest(bad_mid)
                        called: list[bool] = []
                        with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            cache_obj.register_snapshot_reference(
                                snapshot_sha256=prov["snapshot_sha256"],
                                replay_manifest_id=prov["replay_manifest_id"],
                                input_manifest_id=bad_mid,
                                extra_refs=body["snapshot_refs"],
                                register_fn=lambda *a: called.append(True),
                            )
                        self.assertEqual(called, [])

                # 1. Impossible zero-gap purged_v2 CV manifests (omitted horizon) rejected across all 4 boundaries
                bn_cfg = {
                    **self.h.cfg,
                    "lookback_mode": "bar_native",
                    "prediction_horizon_bars": 5,
                    "params": {
                        **self.h.cfg["params"],
                        "feature_set": "macro",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "cv_purge_gap": 2,
                        "lookback_mode": "bar_native",
                        "prediction_horizon_bars": 5,
                    },
                }
                bn_res = json.loads(json.dumps(engine.run_backtest(bn_cfg, cache=c).to_dict()))
                bn_prov = bn_res["metadata"]["data_provenance"]
                bn_body = c.read_input_manifest(bn_prov["input_manifest_id"])

                def _omit_h_cv(src: dict[str, Any], *, policy: str | None, req: int | None, min_g: int | None, gaps: list[int]) -> dict[str, Any]:
                    b = copy.deepcopy(src)
                    b.pop("prediction_horizon_bars", None)
                    fts = b["fitted_transforms_summary"]
                    fts.pop("prediction_horizon_bars", None)
                    if policy is None:
                        b.pop("split_policy", None)
                        fts.pop("split_policy", None)
                    else:
                        b["split_policy"] = policy
                        fts["split_policy"] = policy
                    cv = fts["cross_validation"]
                    if req is None:
                        cv.pop("requested_purge_gap", None)
                    else:
                        cv["requested_purge_gap"] = req
                    if min_g is None:
                        cv.pop("min_purge_gap", None)
                    else:
                        cv["min_purge_gap"] = min_g
                    cv["purge_gap"] = max(gaps)
                    for ci, cf in enumerate(cv["folds"]):
                        cf["purge_gap"] = gaps[ci]
                        cf["fitted_transforms_summary"].pop("prediction_horizon_bars", None)
                        if policy is None:
                            cf["fitted_transforms_summary"].pop("split_policy", None)
                        else:
                            cf["fitted_transforms_summary"]["split_policy"] = policy
                    return b

                _assert_all_4_reject(_omit_h_cv(bn_body, policy="purged_v2", req=0, min_g=None, gaps=[0, 0, 0]), bn_prov, "purged_omit_h_req0_gaps0")
                _assert_all_4_reject(_omit_h_cv(bn_body, policy="purged_v2", req=0, min_g=0, gaps=[0, 0, 0]), bn_prov, "purged_omit_h_req0_min0_gaps0")
                _assert_all_4_reject(_omit_h_cv(bn_body, policy="purged_v2", req=None, min_g=0, gaps=[0, 0, 0]), bn_prov, "purged_omit_h_omitreq_min0_gaps0")
                _assert_all_4_pass(_omit_h_cv(bn_body, policy="purged_v2", req=0, min_g=None, gaps=[1, 1, 1]), bn_prov, "purged_omit_h_req0_gaps1_ok")
                _assert_all_4_pass(_omit_h_cv(bn_body, policy="legacy_v1", req=0, min_g=None, gaps=[0, 0, 0]), bn_prov, "legacy_req0_gaps0_ok")

                bars_1h = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-10-31")
                _, funds_1h, cal_1h = prior.prior.TestAstraPhase4().inputs()
                c_1h = prior.prior.support.make_stub_cache(
                    root / "cache_1h_r31", {"NASDAQ:AAPL": bars_1h}, calendar_df=cal_1h, fundamentals={"NASDAQ:AAPL": funds_1h}
                )
                sc_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "interval": "1h",
                    "adjustment": "splits",
                    "lookback_mode": "trading_day_scaled",
                    "prediction_horizon_bars": 5,
                    "params": {
                        "feature_set": "macro",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "enable_cv": True,
                        "cv_folds": 3,
                        "cv_purge_gap": 2,
                        "lookback_mode": "trading_day_scaled",
                        "prediction_horizon_bars": 5,
                    },
                }
                sc_res = json.loads(json.dumps(engine.run_backtest(sc_cfg, cache=c_1h).to_dict()))
                sc_prov = sc_res["metadata"]["data_provenance"]
                sc_body = c_1h.read_input_manifest(sc_prov["input_manifest_id"])
                _assert_all_4_reject(
                    _omit_h_cv(sc_body, policy=None, req=0, min_g=None, gaps=[0, 1, 2]),
                    sc_prov,
                    "scaled_omit_policy_omit_h_req0_012",
                    cache_obj=c_1h,
                )

                # 2. Explicit body["fundamental_lag_days"] = None rejected across all 4 boundaries
                fq45_cfg = {
                    **self.h.cfg,
                    "params": {
                        **self.h.cfg["params"],
                        "feature_set": "full_quant",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "fundamental_lag_days": 45,
                    },
                }
                fq45_res = json.loads(json.dumps(engine.run_backtest(fq45_cfg, cache=c).to_dict()))
                fq45_prov = fq45_res["metadata"]["data_provenance"]
                fq45_body = c.read_input_manifest(fq45_prov["input_manifest_id"])
                null_lag_body = copy.deepcopy(fq45_body)
                null_lag_body["fundamental_lag_days"] = None
                null_lag_body["fitted_transforms_summary"].pop("fundamental_lag_days", None)
                _assert_all_4_reject(null_lag_body, fq45_prov, "explicit_null_body_fundamental_lag_days")

                # 3. Genuine lag=60 manifest with omitted top-level body["fundamental_lag_days"] replays cleanly without explicit lag
                fq60_cfg = {
                    **self.h.cfg,
                    "fundamental_lag_days": 60,
                    "params": {
                        **self.h.cfg["params"],
                        "feature_set": "full_quant",
                        "model_type": "logistic_regression",
                        "n_epochs": 5,
                        "fundamental_lag_days": 60,
                    },
                }
                fq60_res = json.loads(json.dumps(engine.run_backtest(fq60_cfg, cache=c).to_dict()))
                fq60_prov = fq60_res["metadata"]["data_provenance"]
                fq60_body = c.read_input_manifest(fq60_prov["input_manifest_id"])
                omit60_body = copy.deepcopy(fq60_body)
                omit60_body.pop("fundamental_lag_days", None)
                omit60_mid = _assert_all_4_pass(omit60_body, fq60_prov, "fq60_omit_top_level_lag_ok")

                rp_bt_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "input_manifest_id": omit60_mid,
                    "params": {"model_type": "logistic_regression", "n_epochs": 5, "input_manifest_id": omit60_mid},
                }
                rp_bt_res = json.loads(json.dumps(engine.run_backtest(rp_bt_cfg, cache=c).to_dict()))
                self.assertEqual(rp_bt_res["metadata"]["params"]["fundamental_lag_days"], 60)
                with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                    engine.run_backtest({**rp_bt_cfg, "fundamental_lag_days": 45, "params": {**rp_bt_cfg["params"], "fundamental_lag_days": 45}}, cache=c)

                rp_wfa_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "input_manifest_id": omit60_mid,
                    "params": {"model_type": "xgboost", "enable_hpo": False, "input_manifest_id": omit60_mid},
                }
                rp_wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(rp_wfa_cfg, cache=c)))
                self.assertEqual(rp_wfa_res["metadata"]["fundamental_lag_days"], 60)

                rp_sw_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "PureMLStrategy",
                    "adjustment": "splits",
                    "input_manifest_id": omit60_mid,
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.55, "steps": 2},
                    "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                    "params": {"model_type": "logistic_regression", "n_epochs": 5, "input_manifest_id": omit60_mid},
                }
                rp_sw_res = json.loads(json.dumps(sweep.run_parameter_sweep(rp_sw_cfg, cache=c)))
                self.assertEqual(rp_sw_res["metadata"]["base_params"]["fundamental_lag_days"], 60)

                # 4. TradingView 1D & 1h space-separated ISO-8601 datetime & whitespace bounds execute AND persist cleanly
                for tv_label, cache_obj, base_cfg in (
                    (
                        "tv_1d_space",
                        c,
                        {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "start_date": "2018-01-02 12:00:00", "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}},
                    ),
                    (
                        "tv_1d_ws",
                        c,
                        {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "adjustment": "splits", "start_date": "   ", "end_date": "   ", "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}},
                    ),
                    (
                        "tv_1h_space",
                        c_1h,
                        {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "interval": "1h", "adjustment": "splits", "start_date": "2022-02-01 15:30:00", "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}},
                    ),
                    (
                        "tv_1h_ws",
                        c_1h,
                        {"dataset_id": "NASDAQ:AAPL", "strategy": "PureMLStrategy", "interval": "1h", "adjustment": "splits", "start_date": "   ", "end_date": "   ", "params": {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5}},
                    ),
                ):
                    with self.subTest(tv_dates=tv_label):
                        r_bt = json.loads(json.dumps(engine.run_backtest(base_cfg, cache=cache_obj).to_dict()))
                        store.upsert_job(job_id=f"ok_r31_{tv_label}", kind="backtest", label=tv_label, status="completed", created_at=2, config=base_cfg, result=r_bt, cache=cache_obj)
                        w_cfg = {**base_cfg, "mode": "expanding", "n_folds": 3, "train_ratio": 0.5, "params": {**base_cfg["params"], "model_type": "xgboost", "enable_hpo": False}}
                        r_wfa = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(w_cfg, cache=cache_obj)))
                        store.upsert_job(job_id=f"ok_r31_wfa_{tv_label}", kind="wfa", label=tv_label, status="completed", created_at=3, config=w_cfg, result=r_wfa, cache=cache_obj)

                # 5. Intraday 1h nanosecond-precision lower bound strictly excludes the exact-second bar
                exact_bar_ts = bars_1h.index[100].tz_convert("UTC")
                exact_str = exact_bar_ts.strftime("%Y-%m-%dT%H:%M:%SZ")
                plus_1ns_str = exact_bar_ts.strftime("%Y-%m-%dT%H:%M:%S") + ".000000001Z"
                end_str = bars_1h.index[140].tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
                ns_cfg_exact = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "MACrossover",
                    "interval": "1h",
                    "adjustment": "splits",
                    "start_date": exact_str,
                    "end_date": end_str,
                    "params": {"short_window": 5, "long_window": 10},
                }
                ns_cfg_plus1 = {**ns_cfg_exact, "start_date": plus_1ns_str}
                ns_res_exact = json.loads(json.dumps(engine.run_backtest(ns_cfg_exact, cache=c_1h).to_dict()))
                ns_res_plus1 = json.loads(json.dumps(engine.run_backtest(ns_cfg_plus1, cache=c_1h).to_dict()))
                self.assertEqual(len(ns_res_exact["equity_curve"]), len(ns_res_plus1["equity_curve"]) + 1)
                self.assertNotEqual(ns_res_exact["equity_curve"][0]["date"], ns_res_plus1["equity_curve"][0]["date"])
                store.upsert_job(job_id="ok_r31_ns_plus1", kind="backtest", label="ns1", status="completed", created_at=4, config=ns_cfg_plus1, result=ns_res_plus1, cache=c_1h)
            finally:
                store.close()

    def test_r32_inferred_missing_flags_replay_and_calendar_nat_max_z_guards(self) -> None:
        from market_calendar import (
            CalendarRangeError,
            MarketCalendar,
            _parse_iso_datetime_to_utc,
            _parse_iso_timestamp_to_utc,
        )
        from preprocessing_pipeline import feature_names_for_set

        def _strip_all_flags(src_body: dict[str, Any]) -> dict[str, Any]:
            b = copy.deepcopy(src_body)
            b.pop("include_missing_flags", None)
            fts = b.get("fitted_transforms_summary")
            if isinstance(fts, dict):
                fts.pop("include_missing_flags", None)
                if isinstance(fts.get("folds"), list):
                    for sf in fts["folds"]:
                        if isinstance(sf, dict):
                            sf.pop("include_missing_flags", None)
                cv = fts.get("cross_validation")
                if isinstance(cv, dict) and isinstance(cv.get("folds"), list):
                    for cf in cv["folds"]:
                        if isinstance(cf, dict) and isinstance(cf.get("fitted_transforms_summary"), dict):
                            cf["fitted_transforms_summary"].pop("include_missing_flags", None)
            return b

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c = self.h.cache(root / "cache")

            # 1. Inferred include_missing_flags=True across backtest, WFA, and sweep for macro (19F) and full_quant (26F)
            for fs, exp_len in (("macro", 19), ("full_quant", 26)):
                with self.subTest(inferred_flags_fs=fs):
                    # Backtest
                    bt_cfg = {
                        **self.h.cfg,
                        "params": {
                            **self.h.cfg["params"],
                            "feature_set": fs,
                            "model_type": "logistic_regression",
                            "n_epochs": 5,
                            "include_missing_flags": True,
                        },
                    }
                    bt_orig = json.loads(json.dumps(engine.run_backtest(bt_cfg, cache=c).to_dict()))
                    bt_body = c.read_input_manifest(bt_orig["metadata"]["data_provenance"]["input_manifest_id"])
                    bt_stripped = _strip_all_flags(bt_body)
                    self.assertIs(tv_cache.resolve_manifest_effective_field(bt_stripped, "include_missing_flags"), True)
                    bt_mid, _ = c.write_input_manifest(bt_stripped)
                    bt_rp_cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "input_manifest_id": bt_mid,
                        "params": {"model_type": "logistic_regression", "n_epochs": 5, "input_manifest_id": bt_mid},
                    }
                    bt_rp = json.loads(json.dumps(engine.run_backtest(bt_rp_cfg, cache=c).to_dict()))
                    self.assertIs(bt_rp["ml_diagnostics"]["include_missing_flags"], True)
                    self.assertEqual(len(bt_rp["ml_diagnostics"]["feature_names"]), exp_len)
                    self.assertEqual(bt_rp["equity_curve"], bt_orig["equity_curve"])

                    # WFA
                    wfa_cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "mode": "expanding",
                        "n_folds": 3,
                        "train_ratio": 0.5,
                        "params": {"feature_set": fs, "model_type": "xgboost", "enable_hpo": False, "include_missing_flags": True},
                    }
                    wfa_orig = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)))
                    wfa_body = c.read_input_manifest(wfa_orig["metadata"]["data_provenance"]["input_manifest_id"])
                    wfa_stripped = _strip_all_flags(wfa_body)
                    self.assertIs(tv_cache.resolve_manifest_effective_field(wfa_stripped, "include_missing_flags"), True)
                    wfa_mid, _ = c.write_input_manifest(wfa_stripped)
                    wfa_rp_cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "mode": "expanding",
                        "n_folds": 3,
                        "train_ratio": 0.5,
                        "input_manifest_id": wfa_mid,
                        "params": {"model_type": "xgboost", "enable_hpo": False, "input_manifest_id": wfa_mid},
                    }
                    wfa_rp = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_rp_cfg, cache=c)))
                    self.assertIs(wfa_rp["metadata"]["base_params"]["include_missing_flags"], True)
                    for sf in wfa_rp["metadata"]["data_provenance"]["fitted_transforms_summary"]["folds"]:
                        self.assertEqual(len(sf["feature_names"]), exp_len)
                    self.assertEqual(wfa_rp["stitched_curve"], wfa_orig["stitched_curve"])

                    # Sweep
                    sw_cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.55, "steps": 2},
                        "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                        "params": {"feature_set": fs, "model_type": "logistic_regression", "n_epochs": 5, "include_missing_flags": True},
                    }
                    sw_orig = json.loads(json.dumps(sweep.run_parameter_sweep(sw_cfg, cache=c)))
                    sw_body = c.read_input_manifest(sw_orig["metadata"]["data_provenance"]["input_manifest_id"])
                    sw_stripped = _strip_all_flags(sw_body)
                    self.assertIs(tv_cache.resolve_manifest_effective_field(sw_stripped, "include_missing_flags"), True)
                    sw_mid, _ = c.write_input_manifest(sw_stripped)
                    sw_rp_cfg = {
                        "dataset_id": "NASDAQ:AAPL",
                        "strategy": "PureMLStrategy",
                        "adjustment": "splits",
                        "input_manifest_id": sw_mid,
                        "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.45, "max": 0.55, "steps": 2},
                        "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                        "params": {"model_type": "logistic_regression", "n_epochs": 5, "input_manifest_id": sw_mid},
                    }
                    sw_rp = json.loads(json.dumps(sweep.run_parameter_sweep(sw_rp_cfg, cache=c)))
                    self.assertIs(sw_rp["metadata"]["base_params"]["include_missing_flags"], True)
                    self.assertEqual(len(sw_rp["metadata"]["data_provenance"]["fitted_transforms_summary"]["feature_names"]), exp_len)

                    # False stripped control (18F macro / 24F full_quant)
                    bt_false_cfg = {**bt_cfg, "params": {**bt_cfg["params"], "include_missing_flags": False}}
                    bt_false = json.loads(json.dumps(engine.run_backtest(bt_false_cfg, cache=c).to_dict()))
                    bt_false_body = _strip_all_flags(c.read_input_manifest(bt_false["metadata"]["data_provenance"]["input_manifest_id"]))
                    self.assertIs(tv_cache.resolve_manifest_effective_field(bt_false_body, "include_missing_flags"), False)

            # Invariant basic/extended stripped manifests return None
            for fs in ("basic", "extended"):
                fnames_fs = feature_names_for_set(fs, include_missing_flags=False)
                inv_b = {
                    "fitted_transforms_summary": {
                        "effective_feature_set": fs,
                        "feature_names": list(fnames_fs),
                    }
                }
                self.assertIsNone(tv_cache.resolve_manifest_effective_field(inv_b, "include_missing_flags"))

            # 2. Calendar pd.NaT, pd.Timestamp.max, and lowercase 'z' UTC suffix guards
            bars_1h = close_schema_mod.TestCloseSchemaInference().bars("2022-01-03", "2022-02-15")
            cal = MarketCalendar("XNYS")
            with self.assertRaises(CalendarRangeError):
                _parse_iso_timestamp_to_utc(pd.NaT)
            with self.assertRaises(CalendarRangeError):
                _parse_iso_datetime_to_utc(pd.NaT)
            with self.assertRaises(CalendarRangeError):
                cal.filter_df_by_bounds(bars_1h, start=pd.NaT)
            with self.assertRaises(CalendarRangeError):
                cal.filter_df_by_bounds(bars_1h, end=pd.NaT)
            with self.assertRaises(CalendarRangeError):
                cal.filter_df_by_session_dates(bars_1h, start_date=pd.NaT)
            with self.assertRaises(CalendarRangeError):
                cal.filter_df_by_session_dates(bars_1h, end_date=pd.NaT)

            ts_max_utc = pd.Timestamp.max.tz_localize("UTC")
            self.assertEqual(len(cal.filter_df_by_bounds(bars_1h, end=ts_max_utc)), len(bars_1h))
            self.assertEqual(len(cal.filter_df_by_session_dates(bars_1h, end_date=ts_max_utc)), len(bars_1h))

            exact_ts = bars_1h.index[10].tz_convert("UTC")
            upper_ns = exact_ts.strftime("%Y-%m-%dT%H:%M:%S") + ".000000001Z"
            lower_ns = exact_ts.strftime("%Y-%m-%dT%H:%M:%S") + ".000000001z"
            self.assertEqual(_parse_iso_timestamp_to_utc(lower_ns), _parse_iso_timestamp_to_utc(upper_ns))
            pd.testing.assert_frame_equal(
                cal.filter_df_by_bounds(bars_1h, start=lower_ns),
                cal.filter_df_by_bounds(bars_1h, start=upper_ns),
            )
            pd.testing.assert_frame_equal(
                cal.filter_df_by_session_dates(bars_1h, start_date=lower_ns),
                cal.filter_df_by_session_dates(bars_1h, start_date=upper_ns),
            )
            self.assertEqual(len(cal.filter_df_by_bounds(bars_1h, start=exact_ts.strftime("%Y-%m-%dT%H:%M:%Sz"))), len(cal.filter_df_by_bounds(bars_1h, start=lower_ns)) + 1)

    def test_r33_mixed_instant_and_date_only_bounds_across_execution_modes(self) -> None:
        from market_calendar import CalendarRangeError, MarketCalendar

        def _session_1m_bars(day_str: str) -> pd.DataFrame:
            idx = pd.date_range(f"{day_str} 14:30:00+00:00", periods=390, freq="1min")
            n = len(idx)
            closes = np.linspace(150.0, 156.0, n) + np.sin(np.arange(n) / 12.0) * 1.2
            return pd.DataFrame(
                {"Open": closes - 0.1, "High": closes + 0.3, "Low": closes - 0.3, "Close": closes, "Volume": 100_000.0},
                index=idx,
            )

        bars_1m = pd.concat([_session_1m_bars("2022-02-11"), _session_1m_bars("2022-02-14")])
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            c_1m = prior.prior.support.make_stub_cache(root / "cache_1m", {"NASDAQ:AAPL": bars_1m})
            # Warm cache for 1m
            c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", session_type="regular", start_date="2022-02-11", end_date="2022-02-14")
            store = RunHistoryStore(root / "runs.db")
            try:
                base_bt = {
                    "dataset_id": "NASDAQ:AAPL",
                    "strategy": "MACrossover",
                    "interval": "1m",
                    "adjustment": "splits",
                    "start_date": "2022-02-14T14:30:00Z",
                    "params": {"short_window": 5, "long_window": 10},
                }
                bt_date_end = json.loads(json.dumps(engine.run_backtest({**base_bt, "end_date": "2022-02-14"}, cache=c_1m).to_dict()))
                bt_inst_end = json.loads(json.dumps(engine.run_backtest({**base_bt, "end_date": "2022-02-14T23:59:59Z"}, cache=c_1m).to_dict()))
                self.assertEqual(len(bt_date_end["equity_curve"]), 390)
                self.assertEqual(bt_date_end["equity_curve"], bt_inst_end["equity_curve"])
                store.save_run("ok_r33_bt_date", {**base_bt, "end_date": "2022-02-14"}, bt_date_end, cache=c_1m)
                store.upsert_job(job_id="ok_r33_bt_job", kind="backtest", label="mixed", status="completed", created_at=1, config={**base_bt, "end_date": "2022-02-14"}, result=bt_date_end, cache=c_1m)

                base_wfa = {
                    **base_bt,
                    "mode": "expanding",
                    "n_folds": 3,
                    "train_ratio": 0.5,
                    "purge_gap": 5,
                }
                wfa_date_end = json.loads(json.dumps(walk_forward.run_walk_forward_analysis({**base_wfa, "end_date": "2022-02-14"}, cache=c_1m)))
                wfa_inst_end = json.loads(json.dumps(walk_forward.run_walk_forward_analysis({**base_wfa, "end_date": "2022-02-14T23:59:59Z"}, cache=c_1m)))
                self.assertEqual(wfa_date_end["stitched_curve"], wfa_inst_end["stitched_curve"])
                store.upsert_job(job_id="ok_r33_wfa_job", kind="wfa", label="mixed", status="completed", created_at=2, config={**base_wfa, "end_date": "2022-02-14"}, result=wfa_date_end, cache=c_1m)

                base_sw = {
                    **base_bt,
                    "x_axis": {"name": "short_window", "type": "integer", "min": 3, "max": 5, "steps": 2},
                    "y_axis": {"name": "long_window", "type": "integer", "min": 10, "max": 12, "steps": 2},
                }
                sw_date_end = json.loads(json.dumps(sweep.run_parameter_sweep({**base_sw, "end_date": "2022-02-14"}, cache=c_1m)))
                sw_inst_end = json.loads(json.dumps(sweep.run_parameter_sweep({**base_sw, "end_date": "2022-02-14T23:59:59Z"}, cache=c_1m)))
                self.assertEqual(sw_date_end["cells"], sw_inst_end["cells"])
                store.upsert_job(job_id="ok_r33_sw_job", kind="sweep", label="mixed", status="completed", created_at=3, config={**base_sw, "end_date": "2022-02-14"}, result=sw_date_end, cache=c_1m)

                # Reverse-direction mixed control: date-only start + instant end on same exchange-local day
                rev_mixed_cfg = {**base_bt, "start_date": "2022-02-14", "end_date": "2022-02-14T20:59:00Z"}
                rev_mixed = json.loads(json.dumps(engine.run_backtest(rev_mixed_cfg, cache=c_1m).to_dict()))
                self.assertEqual(len(rev_mixed["equity_curve"]), 390)
                store.upsert_job(job_id="ok_r33_rev_mixed", kind="backtest", label="revmixed", status="completed", created_at=4, config=rev_mixed_cfg, result=rev_mixed, cache=c_1m)

                # Reversed mixed-bound & 1ns-reversed rejections across calendar, cache, and engine
                cal = MarketCalendar("XNYS")
                for bad_s, bad_e in (
                    ("2022-02-15T05:00:00Z", "2022-02-14"),
                    ("2022-02-14", "2022-02-14T04:59:59Z"),
                    ("2022-02-14T14:30:00.000000001Z", "2022-02-14T14:30:00Z"),
                ):
                    with self.subTest(reversed_bounds=(bad_s, bad_e)):
                        with self.assertRaises(CalendarRangeError):
                            cal.validate_bounds(bad_s, bad_e)
                        with self.assertRaises(CalendarRangeError):
                            c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", session_type="regular", start_date=bad_s, end_date=bad_e)
                        with self.assertRaises(ValueError):
                            engine.run_backtest({**base_bt, "start_date": bad_s, "end_date": bad_e}, cache=c_1m)

                # Legacy CSV mixed bounds: valid inclusive date-only end passes & persists; reversed raises ValueError
                leg_dir = root / "leg_r33"
                leg_dir.mkdir()
                idx_d = pd.date_range("2019-01-02", periods=650, freq="B")
                cl_d = np.linspace(100.0, 140.0, len(idx_d))
                pd.DataFrame({"Date": idx_d.strftime("%Y-%m-%d"), "Open": cl_d, "High": cl_d + 1.0, "Low": cl_d - 1.0, "Close": cl_d, "Volume": 1_000_000}).to_csv(leg_dir / "SAMPLE.csv", index=False)
                leg_cfg = {
                    "dataset_id": "LEGACY_CSV:SAMPLE",
                    "strategy": "MACrossover",
                    "start_date": "2019-02-01T14:30:00Z",
                    "end_date": "2021-05-03",
                    "params": {"short_window": 5, "long_window": 10},
                }
                with patch.object(engine, "DATA_DIR", leg_dir):
                    leg_res = json.loads(json.dumps(engine.run_backtest(leg_cfg, cache=c_1m).to_dict()))
                    store.upsert_job(job_id="ok_r33_leg_mixed", kind="backtest", label="leg", status="completed", created_at=5, config=leg_cfg, result=leg_res, cache=c_1m)
                    with self.assertRaises(ValueError):
                        engine.run_backtest({**leg_cfg, "start_date": "2021-05-04T00:00:00Z", "end_date": "2021-05-03"}, cache=c_1m)
            finally:
                store.close()

    def test_r34_strict_iso_bounds_and_requested_window_persistence_reconciliation(self) -> None:
        import datetime as dt
        from market_calendar import (
            CalendarRangeError,
            MarketCalendar,
            _parse_iso_date,
            _parse_iso_timestamp_to_utc,
            is_datetime_bound,
        )
        from tv_cache import _cal_bounds_half_open, _validate_utc_bounds

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            day = "2022-02-14"
            o = f"{day}T14:30:00Z"
            bars = close_schema_mod.TestCloseSchemaInference().bars("2022-02-11", day, interval="1m")
            c_1m = prior.prior.support.make_stub_cache(root / "cache_1m", {"NASDAQ:AAPL": bars})
            c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date="2022-02-11", end_date=day)
            cal = MarketCalendar("XNAS")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. Reversed non-canonical ISO timestamps rejected everywhere
                for bad_e in (f"{day}t13:00:00Z", f"{day}T13Z", f"{day}T13", f"{day}T130000Z"):
                    with self.subTest(reversed_iso=bad_e):
                        self.assertTrue(is_datetime_bound(bad_e))
                        with self.assertRaises(CalendarRangeError):
                            cal.validate_bounds(o, bad_e)
                        with self.assertRaises(CalendarRangeError):
                            cal.filter_df_by_bounds(bars, o, bad_e, interval="1m")
                        with self.assertRaises(CalendarRangeError):
                            c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date=o, end_date=bad_e)
                        with self.assertRaises(CalendarRangeError):
                            _validate_utc_bounds(o, bad_e)

                # 2. Malformed suffixes, NaT, and non-string scalars rejected strictly
                for bad in (f"{day}Tbad", f"{day}Z", f"{day}+00:00", f"{day}abc", f"{day}junk", pd.NaT, "   "):
                    with self.subTest(malformed=bad):
                        self.assertFalse(is_datetime_bound(bad))
                        with self.assertRaises(CalendarRangeError):
                            _parse_iso_date(bad)
                        with self.assertRaises(CalendarRangeError):
                            cal.validate_bounds(o, bad)
                        with self.assertRaises(CalendarRangeError):
                            c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date=o, end_date=bad)
                        with self.assertRaises(CalendarRangeError):
                            _validate_utc_bounds(o, bad)
                self.assertFalse(is_datetime_bound(""))
                with self.assertRaises(CalendarRangeError):
                    _parse_iso_date("")
                with self.assertRaises(CalendarRangeError):
                    cal.validate_bounds(o, "")
                with self.assertRaises(CalendarRangeError):
                    _validate_utc_bounds(pd.NaT, day)
                with self.assertRaises(CalendarRangeError):
                    _validate_utc_bounds(day, pd.NaT)
                with self.assertRaises(ValueError):
                    engine._parse_optional_date(2022, "start_date")
                with self.assertRaises(ValueError):
                    engine._parse_optional_date(True, "start_date")

                # 3. Valid lowercase t/z & compact ISO preserve ordering and nanosecond precision
                for ok_e in (f"{day}T14:31:00z", f"{day}t14:31:00Z", f"{day}T143100Z"):
                    with self.subTest(valid_iso=ok_e):
                        got = c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date=o, end_date=ok_e).df
                        self.assertEqual(len(got), 2)
                got_rev = c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date=f"{day}t15:00:00Z", end_date=day).df
                self.assertEqual(len(got_rev), 360)
                ns_low = f"{day}t14:30:00.123456789z"
                self.assertEqual(_parse_iso_timestamp_to_utc(ns_low).nanosecond, 789)
                self.assertEqual(engine._parse_optional_date(ns_low, "start_date"), f"{day}T14:30:00.123456789Z")

                # 4. Synthetic calendar double lacking validate_bounds still rejects reversed mixed bounds
                class _WideOnlyCal:
                    def date_range_to_utc_half_open_bounds(self, s: str, e: str) -> tuple[dt.datetime, dt.datetime]:
                        return (
                            dt.datetime.fromisoformat(str(s)[:10]).replace(tzinfo=dt.timezone.utc),
                            dt.datetime.fromisoformat(str(e)[:10]).replace(tzinfo=dt.timezone.utc) + dt.timedelta(days=1),
                        )

                with self.assertRaises(CalendarRangeError):
                    _cal_bounds_half_open(_WideOnlyCal(), "2022-02-25T00:00:00Z", "2022-02-20")
                with self.assertRaises(CalendarRangeError):
                    _cal_bounds_half_open(_WideOnlyCal(), "2022-02-25", "2022-02-20T12:00:00Z")
                ok_s, ok_e = _cal_bounds_half_open(_WideOnlyCal(), "2022-02-20T12:00:00Z", "2022-02-20")
                self.assertLess(ok_s, ok_e)

                def _assert_rejected(label: str, kind: str, cfg: dict[str, Any], res: dict[str, Any], *, cache_obj: Any) -> None:
                    before = tuple(store._conn.iterdump())
                    if kind == "backtest":
                        with self.subTest(case=label, path="save_run"), self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg, res, cache=cache_obj)
                    with self.subTest(case=label, path="upsert_job"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=f"bad_{label}", kind=kind, label=label, status="completed",
                            created_at=1.0, config=cfg, result=res, cache=cache_obj,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 5. Legacy CSV/Parquet requested-bound persistence reconciliation across backtest/sweep/wfa (technical + ML)
                leg_dir = root / "leg_r34"
                leg_dir.mkdir()
                seq = 0
                with patch.object(engine, "DATA_DIR", leg_dir):
                    for fmt, tz in (("csv", None), ("parquet", None), ("parquet", "America/New_York")):
                        idx = pd.date_range("2020-01-01 15:00", periods=650, freq="B", tz=tz, name="Date")
                        cl = 100.0 + np.sin(np.arange(len(idx)))
                        df_leg = pd.DataFrame({"Open": cl, "High": cl + 1.0, "Low": cl - 1.0, "Close": cl, "Volume": 100_000.0}, index=idx)
                        stem = f"L{seq}"
                        seq += 1
                        getattr(df_leg, f"to_{fmt}")(leg_dir / f"{stem}.{fmt}")
                        ds_id = f"LEGACY_CSV:{stem}"
                        for strat, extra_p in (
                            ("MACrossover", {"short_window": 2, "long_window": 4}),
                            ("PureMLStrategy", {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, "enable_hpo": False}),
                        ):
                            for kind, runner, opts in (
                                ("backtest", engine.run_backtest, {}),
                                ("wfa", walk_forward.run_walk_forward_analysis, {"n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}),
                                (
                                    "sweep",
                                    sweep.run_parameter_sweep,
                                    {
                                        "x_axis": {"name": "short_window", "type": "integer", "min": 2, "max": 3, "steps": 2},
                                        "y_axis": {"name": "long_window", "type": "integer", "min": 4, "max": 5, "steps": 2},
                                    }
                                    if strat == "MACrossover"
                                    else {
                                        "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.5, "max": 0.6, "steps": 2},
                                        "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.2, "max": 0.3, "steps": 2},
                                    },
                                ),
                            ):
                                cfg_l = {
                                    "dataset_id": ds_id,
                                    "strategy": strat,
                                    "params": extra_p,
                                    "start_date": "2020-03-02T14:30:00Z",
                                    "end_date": day,
                                    **opts,
                                }
                                raw_r = runner(cfg_l, cache=c_1m)
                                res_l = json.loads(json.dumps(raw_r.to_dict() if kind == "backtest" else raw_r))
                                tag = f"{fmt}_{tz}_{strat}_{kind}"
                                if kind == "backtest":
                                    store.save_run(f"ok_{tag}", cfg_l, res_l, cache=c_1m)
                                store.upsert_job(
                                    job_id=f"ok_{tag}", kind=kind, label=tag, status="completed",
                                    created_at=1.0, config=cfg_l, result=res_l, cache=c_1m,
                                )
                                _assert_rejected(f"{tag}_cfg", kind, {**cfg_l, "end_date": "2018-01-01"}, res_l, cache_obj=c_1m)
                                bad_prov = copy.deepcopy(res_l)
                                bad_prov["metadata"]["data_provenance"]["requested_end_utc"] = "2018-01-01"
                                _assert_rejected(f"{tag}_prov", kind, cfg_l, bad_prov, cache_obj=c_1m)
                                both_bad = copy.deepcopy(res_l)
                                both_bad["metadata"]["data_provenance"]["requested_end_utc"] = "2020-05-01"
                                _assert_rejected(f"{tag}_both", kind, {**cfg_l, "end_date": "2020-05-01"}, both_bad, cache_obj=c_1m)
                                omit_prov = copy.deepcopy(res_l)
                                omit_prov["metadata"]["data_provenance"].pop("requested_end_utc", None)
                                _assert_rejected(f"{tag}_omit", kind, cfg_l, omit_prov, cache_obj=c_1m)

                # 6. TradingView NASDAQ:AAPL 1m requested-bound persistence reconciliation across backtest/sweep/wfa
                tv_bt_cfg = {
                    "dataset_id": "NASDAQ:AAPL",
                    "interval": "1m",
                    "adjustment": "splits",
                    "strategy": "MACrossover",
                    "params": {"short_window": 2, "long_window": 4},
                    "start_date": o,
                    "end_date": day,
                }
                for kind, runner, opts in (
                    ("backtest", engine.run_backtest, {}),
                    ("wfa", walk_forward.run_walk_forward_analysis, {"n_folds": 3, "train_ratio": 0.5, "purge_gap": 1, "mode": "expanding"}),
                    (
                        "sweep",
                        sweep.run_parameter_sweep,
                        {
                            "x_axis": {"name": "short_window", "type": "integer", "min": 2, "max": 3, "steps": 2},
                            "y_axis": {"name": "long_window", "type": "integer", "min": 4, "max": 5, "steps": 2},
                        },
                    ),
                ):
                    cfg_tv = {**tv_bt_cfg, **opts}
                    raw_tv = runner(cfg_tv, cache=c_1m)
                    res_tv = json.loads(json.dumps(raw_tv.to_dict() if kind == "backtest" else raw_tv))
                    if kind == "backtest":
                        store.save_run(f"ok_tv_{kind}", cfg_tv, res_tv, cache=c_1m)
                    store.upsert_job(
                        job_id=f"ok_tv_{kind}", kind=kind, label=kind, status="completed",
                        created_at=1.0, config=cfg_tv, result=res_tv, cache=c_1m,
                    )
                    _assert_rejected(f"tv_{kind}_cfg", kind, {**cfg_tv, "end_date": "2018-01-01"}, res_tv, cache_obj=c_1m)
                    for bad_val in ("2018-01-01", "2099-01-01", None, "", f"{day}junk"):
                        tampered = copy.deepcopy(res_tv)
                        tampered["metadata"]["data_provenance"]["requested_end_utc"] = bad_val
                        _assert_rejected(f"tv_{kind}_prov_{bad_val!r}", kind, cfg_tv, tampered, cache_obj=c_1m)
            finally:
                store.close()

    def test_r35_exact_legacy_and_tv_window_endpoints_and_strict_iso_alignment(self) -> None:
        import datetime as dt
        from market_calendar import (
            CalendarRangeError,
            MarketCalendar,
            _parse_iso_date,
            _parse_iso_datetime_to_utc,
            _parse_iso_timestamp_to_utc,
            is_datetime_bound,
        )
        from tv_cache import _cal_bounds_half_open, _validate_utc_bounds

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            day = "2022-02-14"
            o = f"{day}T14:30:00Z"
            bars = close_schema_mod.TestCloseSchemaInference().bars("2022-02-11", day, interval="1m")
            c_1m = prior.prior.support.make_stub_cache(root / "cache_1m", {"NASDAQ:AAPL": bars})
            c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date="2022-02-11", end_date=day)
            cal = MarketCalendar("XNAS")
            store = RunHistoryStore(root / "runs.db")
            try:
                # 1. Invalid offsets, fractional hours/minutes, sub-ns, and non-ISO strings rejected identically across engine/calendar/cache
                invalid_iso = (
                    f"{day}T14:30:00+00:60",
                    f"{day}T14:30:00+01:99",
                    f"{day}T14:30:00+00:99",
                    f"{day}T14:30:00+12:85",
                    f"{day}T14:30:00-23:61",
                    f"{day}T14:30:00+24:00",
                    f"{day}T13.5Z",
                    f"{day}T13:00.5Z",
                    f"{day}T13:00,500Z",
                    f"{day}T14:30:00.0000000001Z",
                    "2022",
                    "20220214",
                    "2022/02/14",
                    "2019/02/01 12:00:00",
                    "Feb 14, 2022",
                    "today",
                    "now",
                )
                for bad in invalid_iso:
                    with self.subTest(strict_iso=bad):
                        self.assertFalse(is_datetime_bound(bad))
                        with self.assertRaises(CalendarRangeError):
                            _parse_iso_date(bad)
                        with self.assertRaises(CalendarRangeError):
                            _parse_iso_datetime_to_utc(bad)
                        with self.assertRaises(CalendarRangeError):
                            _parse_iso_timestamp_to_utc(bad)
                        with self.assertRaises(CalendarRangeError):
                            _validate_utc_bounds(o, bad)
                        with self.assertRaises(ValueError):
                            engine._parse_optional_date(bad, "start_date")

                # 2. One-sided empty string "" normalized consistently to None in _slice_df and get_ohlcv
                s_left = c_1m._slice_df(bars, cal, "", day, interval="1m")
                s_right = c_1m._slice_df(bars, cal, o, "", interval="1m")
                self.assertEqual(len(s_left), len(bars))
                self.assertEqual(len(s_right), 390)
                g_left = c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date="", end_date=day)
                g_right = c_1m.get_ohlcv("NASDAQ:AAPL", interval="1m", adjustment="splits", start_date=o, end_date="")
                self.assertIsNone(g_left.provenance.requested_start_utc)
                self.assertIsNone(g_right.provenance.requested_end_utc)
                self.assertEqual(len(g_left.df), len(bars))
                self.assertEqual(len(g_right.df), 390)

                # 3. Synthetic calendar double returning tz-naive datetimes works without TypeError
                class _NaiveWideCal:
                    def date_range_to_utc_half_open_bounds(self, s: str, e: str) -> tuple[dt.datetime, dt.datetime]:
                        return (
                            dt.datetime.fromisoformat(str(s)[:10]),
                            dt.datetime.fromisoformat(str(e)[:10]) + dt.timedelta(days=1),
                        )

                ns_s, ns_e = _cal_bounds_half_open(_NaiveWideCal(), "2022-02-20T12:00:00Z", "2022-02-20")
                self.assertLess(ns_s, ns_e)
                with self.assertRaises(CalendarRangeError):
                    _cal_bounds_half_open(_NaiveWideCal(), "2022-02-25T00:00:00Z", "2022-02-20")

                # 4. _slice_window_df validates bound ordering even on an empty DataFrame
                empty_tz = bars.iloc[:0]
                empty_naive = pd.DataFrame({"Close": []}, index=pd.DatetimeIndex([]))
                with self.assertRaises(CalendarRangeError):
                    engine._slice_window_df(empty_tz, "2022-02-15T05:00:00Z", "2022-02-14", calendar=cal, interval="1m")
                with self.assertRaises(ValueError):
                    engine._slice_window_df(empty_naive, "2022-02-15T00:00:00Z", "2022-02-14")

                def _assert_rejected(label: str, kind: str, cfg: dict[str, Any], res: dict[str, Any], *, cache_obj: Any) -> None:
                    before = tuple(store._conn.iterdump())
                    if kind == "backtest":
                        with self.subTest(case=label, path="save_run"), self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg, res, cache=cache_obj)
                    with self.subTest(case=label, path="upsert_job"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=f"bad_{label}", kind=kind, label=label, status="completed",
                            created_at=1.0, config=cfg, result=res, cache=cache_obj,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 5. Legacy CSV & Parquet simultaneous config+prov tampering and endpoint mismatches rejected atomically
                leg_dir = root / "leg_r35"
                leg_dir.mkdir()
                seq = 0
                with patch.object(engine, "DATA_DIR", leg_dir):
                    for fmt, tz in (("csv", None), ("parquet", "America/New_York")):
                        idx = pd.date_range("2020-01-01 15:00", periods=650, freq="B", tz=tz, name="Date")
                        cl = 100.0 + np.sin(np.arange(len(idx)))
                        df_leg = pd.DataFrame({"Open": cl, "High": cl + 1.0, "Low": cl - 1.0, "Close": cl, "Volume": 100_000.0}, index=idx)
                        stem = f"R{seq}"
                        seq += 1
                        getattr(df_leg, f"to_{fmt}")(leg_dir / f"{stem}.{fmt}")
                        ds_id = f"LEGACY_CSV:{stem}"
                        for strat, extra_p in (
                            ("MACrossover", {"short_window": 2, "long_window": 4}),
                            ("PureMLStrategy", {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, "enable_hpo": False}),
                            ("MLHybridStrategy", {"feature_set": "basic", "model_type": "logistic_regression", "n_epochs": 5, "enable_hpo": False, "base_strategy": "MACrossover", "short_window": 2, "long_window": 4}),
                        ):
                            for kind, runner, opts in (
                                ("backtest", engine.run_backtest, {}),
                                ("wfa", walk_forward.run_walk_forward_analysis, {"n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}),
                                (
                                    "sweep",
                                    sweep.run_parameter_sweep,
                                    {
                                        "x_axis": {"name": "short_window", "type": "integer", "min": 2, "max": 3, "steps": 2},
                                        "y_axis": {"name": "long_window", "type": "integer", "min": 4, "max": 5, "steps": 2},
                                    }
                                    if strat == "MACrossover"
                                    else {
                                        "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.5, "max": 0.6, "steps": 2},
                                        "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.2, "max": 0.3, "steps": 2},
                                    }
                                    if strat == "PureMLStrategy"
                                    else {
                                        "x_axis": {"name": "threshold", "type": "number", "min": 0.4, "max": 0.5, "steps": 2},
                                        "y_axis": {"name": "smooth_window", "type": "integer", "min": 1, "max": 3, "steps": 2},
                                    },
                                ),
                            ):
                                cfg_l = {
                                    "dataset_id": ds_id,
                                    "strategy": strat,
                                    "params": extra_p,
                                    "start_date": "2020-03-02T14:30:00Z",
                                    "end_date": day,
                                    **opts,
                                }
                                raw_r = runner(cfg_l, cache=c_1m)
                                res_l = json.loads(json.dumps(raw_r.to_dict() if kind == "backtest" else raw_r))
                                tag = f"{fmt}_{tz}_{strat}_{kind}"
                                if kind == "backtest":
                                    store.save_run(f"ok_{tag}", cfg_l, res_l, cache=c_1m)
                                store.upsert_job(job_id=f"ok_{tag}", kind=kind, label=tag, status="completed", created_at=1.0, config=cfg_l, result=res_l, cache=c_1m)
                                # Simultaneous config + provenance tampering (same-day instant, widened, narrowed)
                                for side, req_k, bad_v in (
                                    ("start_date", "requested_start_utc", "2020-03-02T23:59:00Z"),
                                    ("end_date", "requested_end_utc", "2022-02-14T00:00:00Z"),
                                    ("start_date", "requested_start_utc", "2018-01-01"),
                                    ("end_date", "requested_end_utc", "2099-01-01"),
                                    ("start_date", "requested_start_utc", "2021-01-01"),
                                    ("end_date", "requested_end_utc", "2021-06-01"),
                                ):
                                    both_bad = copy.deepcopy(res_l)
                                    both_bad["metadata"]["data_provenance"][req_k] = bad_v
                                    _assert_rejected(f"{tag}_both_{side}_{bad_v}", kind, {**cfg_l, side: bad_v}, both_bad, cache_obj=c_1m)
                                # Non-ISO string rejected through persistence too
                                _assert_rejected(f"{tag}_non_iso", kind, {**cfg_l, "start_date": "20200302"}, res_l, cache_obj=c_1m)
                                # Metadata / curve endpoint tampering & nulling
                                if kind == "backtest":
                                    for mk in ("requested_start_date", "effective_start_date", "effective_end_date"):
                                        m_bad = copy.deepcopy(res_l)
                                        m_bad["metadata"][mk] = "2021-01-05"
                                        _assert_rejected(f"{tag}_m_{mk}", kind, cfg_l, m_bad, cache_obj=c_1m)
                                        m_null = copy.deepcopy(res_l)
                                        m_null["metadata"][mk] = None
                                        _assert_rejected(f"{tag}_mn_{mk}", kind, cfg_l, m_null, cache_obj=c_1m)
                                    eq_bad = copy.deepcopy(res_l)
                                    eq_bad["equity_curve"][0]["date"] = "2021-01-05"
                                    _assert_rejected(f"{tag}_eq_d", kind, cfg_l, eq_bad, cache_obj=c_1m)
                                    eq_null = copy.deepcopy(res_l)
                                    eq_null["equity_curve"][0]["date"] = None
                                    _assert_rejected(f"{tag}_eq_n", kind, cfg_l, eq_null, cache_obj=c_1m)
                                    eq_empty = copy.deepcopy(res_l)
                                    eq_empty["equity_curve"] = []
                                    _assert_rejected(f"{tag}_eq_e", kind, cfg_l, eq_empty, cache_obj=c_1m)
                                elif kind == "sweep":
                                    sm_bad = copy.deepcopy(res_l)
                                    sm_bad["metadata"]["start_date"] = "2021-01-05"
                                    _assert_rejected(f"{tag}_sw_sd", kind, cfg_l, sm_bad, cache_obj=c_1m)
                                    sm_null = copy.deepcopy(res_l)
                                    sm_null["metadata"]["end_date"] = None
                                    _assert_rejected(f"{tag}_sw_en", kind, cfg_l, sm_null, cache_obj=c_1m)
                                else:
                                    wm_bad = copy.deepcopy(res_l)
                                    wm_bad["metadata"]["start_date"] = "2021-01-05"
                                    _assert_rejected(f"{tag}_wfa_sd", kind, cfg_l, wm_bad, cache_obj=c_1m)
                                    sc_bad = copy.deepcopy(res_l)
                                    sc_bad["stitched_curve"][0]["date"] = "2021-01-05"
                                    _assert_rejected(f"{tag}_wfa_sc", kind, cfg_l, sc_bad, cache_obj=c_1m)

                # 6. TradingView edge hardening: omitted-config intraday requested_start_utc, self-manifest null, and endpoint tampering
                tv_1m_cfg = {"dataset_id": "NASDAQ:AAPL", "interval": "1m", "adjustment": "splits", "strategy": "MACrossover", "params": {"short_window": 2, "long_window": 4}}
                tv_1m_res = json.loads(json.dumps(engine.run_backtest(tv_1m_cfg, cache=c_1m).to_dict()))
                store.save_run("ok_tv_1m_omit", tv_1m_cfg, tv_1m_res, cache=c_1m)
                tamper_1m_req = copy.deepcopy(tv_1m_res)
                tamper_1m_req["metadata"]["data_provenance"]["requested_start_utc"] = "2022-02-11"
                _assert_rejected("tv_1m_omit_req_start", "backtest", tv_1m_cfg, tamper_1m_req, cache_obj=c_1m)
                tamper_1m_eq = copy.deepcopy(tv_1m_res)
                tamper_1m_eq["equity_curve"][0]["date"] = "2022-02-14"
                _assert_rejected("tv_1m_eq_tamper", "backtest", tv_1m_cfg, tamper_1m_eq, cache_obj=c_1m)

                c_ml = self.h.cache(root / "cache_ml")
                ml_self_cfg = {**self.h.cfg, "start_date": "2018-01-02"}
                ml_self_res = json.loads(json.dumps(engine.run_backtest(ml_self_cfg, cache=c_ml).to_dict()))
                self_mid = ml_self_res["metadata"]["data_provenance"]["input_manifest_id"]
                ml_self_null = copy.deepcopy(ml_self_res)
                ml_self_null["metadata"]["data_provenance"]["requested_start_utc"] = None
                _assert_rejected("tv_self_im_null_start", "backtest", {**ml_self_cfg, "input_manifest_id": self_mid}, ml_self_null, cache_obj=c_ml)
            finally:
                store.close()

    def test_r36_legacy_strip_manifest_iso_self_null_bt_diag_wfa_fold_and_save_run_invariants(self) -> None:
        import datetime as dt

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            store = RunHistoryStore(root / "runs.db")
            try:
                def _assert_rejected(label: str, kind: str, cfg: dict, res: dict, *, cache_obj=None) -> None:
                    before = tuple(store._conn.iterdump())
                    if kind == "backtest":
                        with self.subTest(case=label, path="save_run"), self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg, res, cache=cache_obj)
                    with self.subTest(case=label, path="upsert_job"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=f"bad_{label}",
                            kind=kind,
                            label=label,
                            status="completed",
                            created_at=1.0,
                            config=cfg,
                            result=res,
                            cache=cache_obj,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 1. Legacy provenance stripping bypass closed across CSV/Parquet (naive & tz-aware) and all 3 modes
                leg_dir = root / "leg_r36"
                leg_dir.mkdir()
                with patch.object(engine, "DATA_DIR", leg_dir):
                    for fi, (fmt, tz) in enumerate((("csv", None), ("parquet", "America/New_York"))):
                        idx = pd.date_range("2020-01-01 15:00", periods=650, freq="B", tz=tz, name="Date")
                        cl = 100.0 + np.sin(np.arange(len(idx)))
                        df_leg = pd.DataFrame({"Open": cl, "High": cl + 1.0, "Low": cl - 1.0, "Close": cl, "Volume": 100_000.0}, index=idx)
                        stem = f"S{fi}"
                        getattr(df_leg, f"to_{fmt}")(leg_dir / f"{stem}.{fmt}")
                        ds_id = f"LEGACY_CSV:{stem}"
                        for strat, extra_p, axes in (
                            (
                                "MACrossover",
                                {"short_window": 2, "long_window": 4},
                                {
                                    "x_axis": {"name": "short_window", "type": "integer", "min": 2, "max": 3, "steps": 2},
                                    "y_axis": {"name": "long_window", "type": "integer", "min": 4, "max": 5, "steps": 2},
                                },
                            ),
                            (
                                "RSIMeanReversion",
                                {},
                                {
                                    "x_axis": {"name": "oversold", "type": "integer", "min": 20, "max": 30, "steps": 2},
                                    "y_axis": {"name": "overbought", "type": "integer", "min": 70, "max": 80, "steps": 2},
                                },
                            ),
                        ):
                            for kind, runner, opts in (
                                ("backtest", engine.run_backtest, {}),
                                ("sweep", sweep.run_parameter_sweep, axes),
                                ("wfa", walk_forward.run_walk_forward_analysis, {"n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}),
                            ):
                                cfg_l = {"dataset_id": ds_id, "strategy": strat, "params": extra_p, **opts}
                                raw_r = runner(cfg_l)
                                res_l = json.loads(json.dumps(raw_r.to_dict() if kind == "backtest" else raw_r))
                                stripped_6 = copy.deepcopy(res_l)
                                pr6 = stripped_6["metadata"]["data_provenance"]
                                for k in ("requested_start_utc", "requested_end_utc", "effective_first_utc", "effective_last_utc", "source_path", "row_count"):
                                    pr6.pop(k, None)
                                stripped_6["metadata"]["simulated_oos_days" if kind == "wfa" else "simulated_days"] = 1
                                _assert_rejected(f"strip6_{fmt}_{tz}_{strat}_{kind}", kind, cfg_l, stripped_6)

                                if kind == "backtest":
                                    stripped_min = copy.deepcopy(res_l)
                                    stripped_min["metadata"]["data_provenance"] = {
                                        "provider": "legacy_csv_local",
                                        "dataset_id": ds_id,
                                        "canonical_symbol": None,
                                        "snapshot_sha256": None,
                                        "replay_manifest_id": None,
                                    }
                                    stripped_min["metadata"]["simulated_days"] = 1
                                    _assert_rejected(f"strip_min_{fmt}_{tz}_{strat}", kind, cfg_l, stripped_min)

                                    # 5. Technical WFA numbering tested below; here test required timestamp/exchange_date & interior equity_curve
                                    miss_ts = copy.deepcopy(res_l)
                                    miss_ts["equity_curve"][0].pop("timestamp", None)
                                    _assert_rejected(f"eq_no_ts_{fmt}_{strat}", kind, cfg_l, miss_ts)
                                    miss_ex = copy.deepcopy(res_l)
                                    miss_ex["equity_curve"][-1].pop("exchange_date", None)
                                    _assert_rejected(f"eq_no_ex_{fmt}_{strat}", kind, cfg_l, miss_ex)
                                    bad_int = copy.deepcopy(res_l)
                                    bad_int["equity_curve"][1]["date"] = "1999-01-01"
                                    _assert_rejected(f"eq_int_{fmt}_{strat}", kind, cfg_l, bad_int)
                                elif kind == "wfa" and fi == 0 and strat == "MACrossover":
                                    # Technical WFA fold numbering + required boundary exchange_date
                                    bad_f = copy.deepcopy(res_l)
                                    bad_f["folds"][0]["fold"] = 99
                                    _assert_rejected("tech_wfa_fold_99", kind, cfg_l, bad_f)
                                    bad_fb = copy.deepcopy(res_l)
                                    bad_fb["fold_boundaries"][0]["fold"] = 99
                                    _assert_rejected("tech_wfa_fb_99", kind, cfg_l, bad_fb)
                                    no_fb_ex = copy.deepcopy(res_l)
                                    no_fb_ex["fold_boundaries"][0].pop("start_exchange_date", None)
                                    _assert_rejected("tech_wfa_fb_no_ex", kind, cfg_l, no_fb_ex)
                                    no_sc_ts = copy.deepcopy(res_l)
                                    no_sc_ts["stitched_curve"][0].pop("timestamp", None)
                                    _assert_rejected("tech_wfa_sc_no_ts", kind, cfg_l, no_sc_ts)

                # 2. Invalid ISO bounds rejected across all 4 manifest boundaries with callback never invoked
                c = self.h.cache(root / "cache_ml")
                base_cfg = {**self.h.cfg, "start_date": "2018-01-02"}
                bt_base = json.loads(json.dumps(engine.run_backtest(base_cfg, cache=c).to_dict()))
                bt_prov = bt_base["metadata"]["data_provenance"]
                base_body = c.read_input_manifest(bt_prov["input_manifest_id"])
                bad_manifest_bounds = (
                    "2020-01-01T12:00:00+00:60",
                    "2019/02/01 12:00:00",
                    "2020-01-01T13:00:00.0000000001Z",
                    "2020-01-01T13:00.5Z",
                    "2020",
                )
                for bad_b in bad_manifest_bounds:
                    for section, field in (("primary_ohlcv", "start_date"), (None, "calendar_window_start_utc")):
                        bad_body = copy.deepcopy(base_body)
                        if section is None:
                            bad_body[field] = bad_b
                        else:
                            bad_body[section][field] = bad_b
                        raw_mid = _write_raw_manifest(c, bad_body)
                        called = []
                        for step_i, fn in enumerate((
                            lambda bb=bad_body: c.write_input_manifest(bb),
                            lambda m=raw_mid: c.read_input_manifest(m),
                            lambda m=raw_mid: c.replay_input_manifest(m),
                            lambda m=raw_mid, bb=bad_body: c.register_snapshot_reference(
                                snapshot_sha256=bt_prov["snapshot_sha256"],
                                replay_manifest_id=bt_prov["replay_manifest_id"],
                                input_manifest_id=m,
                                extra_refs=bb["snapshot_refs"],
                                register_fn=lambda *a: called.append(1),
                            ),
                        )):
                            with self.subTest(bad_bound=bad_b, field=field, step=step_i):
                                with self.assertRaises((tv_cache.CacheCorruptionError, tv_cache.SnapshotIdentityMismatchError, ValueError)):
                                    fn()
                        self.assertEqual(called, [])

                # 3. Omitted-config self-manifest provenance tampering rejected across backtest/sweep/wfa
                sw_axes = {
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.5, "max": 0.6, "steps": 2},
                    "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.2, "max": 0.3, "steps": 2},
                }
                for kind, runner, opts in (
                    ("backtest", engine.run_backtest, {}),
                    ("sweep", sweep.run_parameter_sweep, sw_axes),
                    ("wfa", walk_forward.run_walk_forward_analysis, {"n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}),
                ):
                    cfg_s = {**base_cfg, **opts}
                    raw_s = runner(cfg_s, cache=c)
                    res_s = json.loads(json.dumps(raw_s.to_dict() if kind == "backtest" else raw_s))
                    s_mid = res_s["metadata"]["data_provenance"]["input_manifest_id"]
                    omitted_cfg = {k: v for k, v in cfg_s.items() if k != "start_date"}
                    omitted_cfg["input_manifest_id"] = s_mid
                    # Positive control: genuine omitted-config self-manifest replay persists cleanly
                    rp_raw = runner(omitted_cfg, cache=c)
                    rp_res = json.loads(json.dumps(rp_raw.to_dict() if kind == "backtest" else rp_raw))
                    store.upsert_job(
                        job_id=f"ok_self_omit_{kind}", kind=kind, label=kind, status="completed",
                        created_at=1.0, config=omitted_cfg, result=rp_res, cache=c,
                    )
                    # Negative: nulling requested_start_utc alone OR both requested_start_utc & requested_end_utc
                    bad_one = copy.deepcopy(rp_res)
                    bad_one["metadata"]["data_provenance"]["requested_start_utc"] = None
                    _assert_rejected(f"self_omit_null1_{kind}", kind, omitted_cfg, bad_one, cache_obj=c)
                    bad_both = copy.deepcopy(rp_res)
                    bad_both["metadata"]["data_provenance"]["requested_start_utc"] = None
                    bad_both["metadata"]["data_provenance"]["requested_end_utc"] = None
                    _assert_rejected(f"self_omit_null2_{kind}", kind, omitted_cfg, bad_both, cache_obj=c)
                    if kind == "wfa":
                        no_ex_w = copy.deepcopy(rp_res)
                        no_ex_w["stitched_curve"][0].pop("exchange_date", None)
                        _assert_rejected("ml_wfa_sc_no_ex", kind, omitted_cfg, no_ex_w, cache_obj=c)
                        no_fb_ex_w = copy.deepcopy(rp_res)
                        no_fb_ex_w["fold_boundaries"][0].pop("end_exchange_date", None)
                        _assert_rejected("ml_wfa_fb_no_ex", kind, omitted_cfg, no_fb_ex_w, cache_obj=c)

                # 4. ML backtest split diagnostics & interior equity_curve reconciliation (LogReg, val-split XGB, HPO XGB)
                ml_variants = (
                    ("logreg", {**self.h.cfg}),
                    ("xgb_val", {**self.h.cfg, "params": {**self.h.cfg["params"], "model_type": "xgboost", "tree_n_estimators": 10, "enable_hpo": False}}),
                    ("xgb_hpo", {**self.h.cfg, "params": {**self.h.cfg["params"], "model_type": "xgboost", "enable_hpo": True, "hpo_budget": "quick"}}),
                )
                for m_tag, m_cfg in ml_variants:
                    m_res = json.loads(json.dumps(engine.run_backtest(m_cfg, cache=c).to_dict()))
                    store.save_run(f"ok_bt_diag_{m_tag}", m_cfg, m_res, cache=c)
                    bad_p_none = copy.deepcopy(m_res)
                    bad_p_none["ml_diagnostics"]["purge_summary"] = None
                    _assert_rejected(f"bt_purge_none_{m_tag}", "backtest", m_cfg, bad_p_none, cache_obj=c)
                    bad_p_val = copy.deepcopy(m_res)
                    bad_p_val["ml_diagnostics"]["purge_summary"]["total_purged_rows"] = 999
                    _assert_rejected(f"bt_purge_999_{m_tag}", "backtest", m_cfg, bad_p_val, cache_obj=c)
                    bad_sp_ts = copy.deepcopy(m_res)
                    bad_sp_ts["ml_diagnostics"]["split"]["test_start"] = "1999-01-01"
                    _assert_rejected(f"bt_split_ts_{m_tag}", "backtest", m_cfg, bad_sp_ts, cache_obj=c)
                    bad_sp_days = copy.deepcopy(m_res)
                    bad_sp_days["ml_diagnostics"]["split"]["train_days"] = 1
                    _assert_rejected(f"bt_split_days_{m_tag}", "backtest", m_cfg, bad_sp_days, cache_obj=c)
                    bad_eq_int = copy.deepcopy(m_res)
                    bad_eq_int["equity_curve"][1]["date"] = "1999-01-01"
                    _assert_rejected(f"bt_eq_int_{m_tag}", "backtest", m_cfg, bad_eq_int, cache_obj=c)

                # 6. save_run raises PersistenceInvariantError (never raw KeyError/TypeError) on malformed equity points
                before_sr = tuple(store._conn.iterdump())
                for bad_tag, bad_eq in (
                    ("missing_date", [{"equity": 100.0, "drawdown": 0.0, "benchmark_equity": 100.0}]),
                    ("none_pt", [None]),
                    ("list_pt", [[]]),
                    ("non_list", {"bad": 1}),
                ):
                    bad_r = copy.deepcopy(bt_base)
                    bad_r["equity_curve"] = bad_eq
                    with self.subTest(save_run_eq=bad_tag), self.assertRaises(PersistenceInvariantError):
                        store.save_run(f"sr_bad_{bad_tag}", base_cfg, bad_r, cache=c)
                bad_sd = copy.deepcopy(bt_base)
                bad_sd["metadata"]["simulated_days"] = "not-an-int"
                with self.subTest(save_run_sim="str"), self.assertRaises(PersistenceInvariantError):
                    store.save_run("sr_bad_sd", base_cfg, bad_sd, cache=c)
                self.assertEqual(before_sr, tuple(store._conn.iterdump()))

                # 7. _cal_bounds_half_open returns UTC-aware datetimes even on a synthetic naive calendar
                class _NaiveCal:
                    def date_range_to_utc_half_open_bounds(self, s, e):
                        return dt.datetime(2022, 2, 14, 14, 30), dt.datetime(2022, 2, 15, 0, 0)

                s_out, e_out = tv_cache._cal_bounds_half_open(_NaiveCal(), "2022-02-14T14:30:00Z", "2022-02-14")
                self.assertIsNotNone(s_out.tzinfo)
                self.assertIsNotNone(e_out.tzinfo)
                self.assertEqual(s_out.utcoffset(), dt.timedelta(0))
                self.assertEqual(e_out.utcoffset(), dt.timedelta(0))
            finally:
                store.close()

    def test_r37_unconditional_legacy_sha_split_ohlcv_cal_window_v4_derived_null_and_numeric_curve_invariants(self) -> None:
        import datetime as dt

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            store = RunHistoryStore(root / "runs.db")
            try:
                def _reject(label: str, kind: str, cfg: dict, res: dict, *, cache_obj=None) -> None:
                    before = tuple(store._conn.iterdump())
                    if kind == "backtest":
                        with self.subTest(case=label, path="save_run"), self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg, res, cache=cache_obj)
                    with self.subTest(case=label, path="upsert_job"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=f"bad_{label}",
                            kind=kind,
                            label=label,
                            status="completed",
                            created_at=1.0,
                            config=cfg,
                            result=res,
                            cache=cache_obj,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 1 & 2. Unconditional legacy SHA verification: forged stub & stripped payload both rejected
                leg_dir = root / "leg_r37"
                leg_dir.mkdir()
                idx = pd.date_range("2020-01-01 15:00", periods=650, freq="B", name="Date")
                cl = 100.0 + np.sin(np.arange(len(idx)))
                pd.DataFrame({"Open": cl, "High": cl + 1.0, "Low": cl - 1.0, "Close": cl, "Volume": 100_000.0}, index=idx).to_csv(leg_dir / "REALDATA.csv")
                with patch.object(engine, "DATA_DIR", leg_dir):
                    real_cfg = {"dataset_id": "LEGACY_CSV:REALDATA", "strategy": "MACrossover", "params": {"short_window": 2, "long_window": 4}}
                    real_res = json.loads(json.dumps(engine.run_backtest(real_cfg).to_dict()))
                    # Genuine run persists and supports comparison
                    store.save_run("ok_real_r37", real_cfg, real_res)
                    store.save_run("ok_real_r37_b", real_cfg, real_res)
                    self.assertEqual(len(store.get_runs_for_comparison(["ok_real_r37", "ok_real_r37_b"])["runs"]), 2)

                    # (1a) Forged 5-key legacy_csv_local stub with internally consistent 160-bar truncated curve
                    stub_160 = copy.deepcopy(real_res)
                    stub_160["equity_curve"] = stub_160["equity_curve"][:159] + [stub_160["equity_curve"][-1]]
                    stub_160["metadata"]["simulated_days"] = 160
                    stub_160["metadata"]["simulated_bars"] = 160
                    stub_160["metadata"]["data_provenance"] = {
                        "provider": "legacy_csv_local",
                        "dataset_id": "LEGACY_CSV:REALDATA",
                        "canonical_symbol": None,
                        "snapshot_sha256": None,
                        "replay_manifest_id": None,
                    }
                    _reject("forged_stub_160", "backtest", real_cfg, stub_160)

                    # (1b) Forged 10-bar fabricated stub on existing file
                    stub_10 = copy.deepcopy(real_res)
                    stub_10["equity_curve"] = [
                        {
                            "date": f"2099-01-{d:02d}",
                            "timestamp": 4070908800 + d * 86400,
                            "exchange_date": f"2099-01-{d:02d}",
                            "equity": 100000.0,
                            "drawdown": 0.0,
                            "benchmark_equity": 100000.0,
                        }
                        for d in range(1, 11)
                    ]
                    stub_10["metadata"].update({
                        "simulated_days": 10,
                        "simulated_bars": 10,
                        "requested_start_date": "2099-01-01",
                        "requested_end_date": "2099-01-10",
                        "effective_start_date": "2099-01-01",
                        "effective_end_date": "2099-01-10",
                        "data_provenance": {
                            "provider": "legacy_csv_local",
                            "dataset_id": "LEGACY_CSV:REALDATA",
                            "canonical_symbol": None,
                            "snapshot_sha256": None,
                            "replay_manifest_id": None,
                        },
                    })
                    _reject("forged_stub_10", "backtest", real_cfg, stub_10)

                    # (1c) Non-existent LEGACY_CSV:NONEXISTENT minimal stub rejected
                    nonex = copy.deepcopy(stub_10)
                    nonex["metadata"]["dataset_id"] = "LEGACY_CSV:NONEXISTENT"
                    nonex["metadata"]["data_provenance"]["dataset_id"] = "LEGACY_CSV:NONEXISTENT"
                    _reject("nonexistent_stub", "backtest", {"dataset_id": "LEGACY_CSV:NONEXISTENT", "strategy": "MACrossover"}, nonex)

                    # (2) Stripping equity_curve + 6 prov fields + dates/counts while retaining metrics/trades & fake SHA
                    stripped_payload = copy.deepcopy(real_res)
                    stripped_payload.pop("equity_curve", None)
                    for mk in ("requested_start_date", "requested_end_date", "effective_start_date", "effective_end_date", "simulated_days", "simulated_bars"):
                        stripped_payload["metadata"].pop(mk, None)
                    sp_prov = stripped_payload["metadata"]["data_provenance"]
                    for pk in ("requested_start_utc", "requested_end_utc", "effective_first_utc", "effective_last_utc", "source_path", "row_count"):
                        sp_prov.pop(pk, None)
                    sp_prov["snapshot_sha256"] = "f" * 64
                    _reject("stripped_metrics_trades", "backtest", real_cfg, stripped_payload)

                    # (5) Malformed numeric curve values, metrics shape, starting_capital & WFA stitched_curve
                    for tag, mut_fn in (
                        ("eq_dict", lambda r: r["equity_curve"][0].__setitem__("equity", {})),
                        ("dd_str", lambda r: r["equity_curve"][0].__setitem__("drawdown", "oops")),
                        ("eq_none", lambda r: r["equity_curve"][0].__setitem__("equity", None)),
                        ("eq_nan", lambda r: r["equity_curve"][0].__setitem__("equity", float("nan"))),
                        ("eq_inf", lambda r: r["equity_curve"][0].__setitem__("equity", float("inf"))),
                        ("miss_eq", lambda r: r["equity_curve"][0].pop("equity")),
                        ("miss_dd", lambda r: r["equity_curve"][0].pop("drawdown")),
                        ("metrics_list", lambda r: r.__setitem__("metrics", [1])),
                        ("start_cap_str", lambda r: r["metrics"].__setitem__("starting_capital", "oops")),
                    ):
                        bad_num = copy.deepcopy(real_res)
                        mut_fn(bad_num)
                        _reject(f"num_{tag}", "backtest", real_cfg, bad_num)

                    wfa_cfg = {"dataset_id": "LEGACY_CSV:REALDATA", "strategy": "MACrossover", "params": {"short_window": 2, "long_window": 4}, "n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}
                    wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_cfg)))
                    wfa_bad_dd = copy.deepcopy(wfa_res)
                    wfa_bad_dd["stitched_curve"][0]["drawdown"] = "oops"
                    _reject("wfa_dd_str", "wfa", wfa_cfg, wfa_bad_dd)

                # 3. Missing start_date/end_date in split_adjusted_ohlcv raises SnapshotIdentityMismatchError (not KeyError)
                c = self.h.cache(root / "cache_ml")
                fq_cfg = {**self.h.cfg, "adjustment": "dividends", "params": {**self.h.cfg["params"], "feature_set": "full_quant"}}
                fq_res = json.loads(json.dumps(engine.run_backtest(fq_cfg, cache=c).to_dict()))
                fq_prov = fq_res["metadata"]["data_provenance"]
                fq_body = c.read_input_manifest(fq_prov["input_manifest_id"])
                self.assertIsInstance(fq_body.get("split_adjusted_ohlcv"), dict)
                for miss_k in ("start_date", "end_date"):
                    bad_fq = copy.deepcopy(fq_body)
                    bad_fq["split_adjusted_ohlcv"].pop(miss_k, None)
                    raw_mid = _write_raw_manifest(c, bad_fq)
                    called = []
                    for step_i, fn in enumerate((
                        lambda bb=bad_fq: c.write_input_manifest(bb),
                        lambda m=raw_mid: c.read_input_manifest(m),
                        lambda m=raw_mid: c.replay_input_manifest(m),
                        lambda m=raw_mid, bb=bad_fq: c.register_snapshot_reference(
                            snapshot_sha256=fq_prov["snapshot_sha256"],
                            replay_manifest_id=fq_prov["replay_manifest_id"],
                            input_manifest_id=m,
                            extra_refs=bb["snapshot_refs"],
                            register_fn=lambda *a: called.append(1),
                        ),
                    )):
                        with self.subTest(split_miss=miss_k, step=step_i), self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                            fn()
                    self.assertEqual(called, [])

                # 4. Two-sided requested_*_utc nulling rejected on current v4 derived backtest & sweep
                src_narrow = engine.run_backtest({**self.h.cfg, "start_date": "2018-01-03"}, cache=c)
                m1 = src_narrow.metadata["data_provenance"]["input_manifest_id"]
                drv_bt_cfg = {**self.h.cfg, "input_manifest_id": m1, "start_date": "2018-01-02"}
                drv_bt_res = json.loads(json.dumps(engine.run_backtest(drv_bt_cfg, cache=c).to_dict()))
                drv_bt_bad = copy.deepcopy(drv_bt_res)
                drv_bt_bad["metadata"]["data_provenance"]["requested_start_utc"] = None
                drv_bt_bad["metadata"]["data_provenance"]["requested_end_utc"] = None
                _reject("v4_derived_bt_null2", "backtest", drv_bt_cfg, drv_bt_bad, cache_obj=c)

                full_bt = engine.run_backtest(self.h.cfg, cache=c)
                m_full = full_bt.metadata["data_provenance"]["input_manifest_id"]
                drv_sw_cfg = {
                    **self.h.cfg,
                    "input_manifest_id": m_full,
                    "x_axis": {"name": "entry_threshold", "type": "number", "min": 0.5, "max": 0.6, "steps": 2},
                    "y_axis": {"name": "exit_threshold", "type": "number", "min": 0.2, "max": 0.3, "steps": 2},
                }
                drv_sw_res = json.loads(json.dumps(sweep.run_parameter_sweep(drv_sw_cfg, cache=c)))
                drv_sw_bad = copy.deepcopy(drv_sw_res)
                drv_sw_bad["metadata"]["data_provenance"]["requested_start_utc"] = None
                drv_sw_bad["metadata"]["data_provenance"]["requested_end_utc"] = None
                _reject("v4_derived_sw_null2", "sweep", drv_sw_cfg, drv_sw_bad, cache_obj=c)

                # 6. replay_input_manifest calendar_window strict ISO & ordering validation
                for bad_cw in (
                    ("2018-01-02T12:00:00+00:60", "2019-01-01"),
                    ("2018/02/01", "2019-01-01"),
                    ("2019-12-01", "2019-01-01"),
                    ("2020-01-01", "2019-01-01"),
                ):
                    with self.subTest(bad_cw=bad_cw), self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                        c.replay_input_manifest(m_full, calendar_window=bad_cw)
                for good_cw in (
                    ("2018-01-02T00:00:00Z", "2019-12-31T23:59:59Z"),
                    (pd.Timestamp("2018-01-02", tz="UTC"), pd.Timestamp("2019-12-31", tz="UTC")),
                ):
                    rp_cw = c.replay_input_manifest(m_full, calendar_window=good_cw)
                    self.assertIn("calendar_df", rp_cw)

                # 7. _cal_bounds_half_open normalizes naive datetimes from bounds_to_utc_half_open()
                class _NaiveBoundsCal:
                    def bounds_to_utc_half_open(self, s, e):
                        return dt.datetime(2022, 2, 14, 14, 30), dt.datetime(2022, 2, 15, 0, 0)

                sb, eb = tv_cache._cal_bounds_half_open(_NaiveBoundsCal(), "2022-02-14T14:30:00Z", "2022-02-14")
                self.assertEqual(sb.utcoffset(), dt.timedelta(0))
                self.assertEqual(eb.utcoffset(), dt.timedelta(0))
            finally:
                store.close()

    def test_r38_exact_calendar_ts_bounds_nat_capital_stitched_metrics_and_overflow_invariants(self) -> None:
        import datetime as dt

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            store = RunHistoryStore(root / "runs.db")
            try:
                def _reject(label: str, kind: str, cfg: dict, res: dict, *, cache_obj=None) -> None:
                    before = tuple(store._conn.iterdump())
                    if kind == "backtest":
                        with self.subTest(case=label, path="save_run"), self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg, res, cache=cache_obj)
                    with self.subTest(case=label, path="upsert_job"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=f"bad_{label}", kind=kind, label=label, status="completed",
                            created_at=1.0, config=cfg, result=res, cache=cache_obj,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 1. Exact UTC calendar timestamp bounds (no float64 +1s leak or sub-second truncation)
                c = self.h.cache(root / "cache_r38")
                cal_df = c.provider.calendar_df.copy()
                tpl = cal_df.iloc[0].to_dict()
                extra_rows = []
                for eid, ts_str in (
                    ("evt_jun30_1330", "2019-06-30T13:30:00Z"),
                    ("evt_jul01_0000", "2019-07-01T00:00:00Z"),
                ):
                    ts_val = pd.Timestamp(ts_str)
                    row = dict(tpl)
                    row["event_id"] = eid
                    row["event_ts_utc"] = ts_val
                    if "scheduled_release_ts_utc" in row:
                        row["scheduled_release_ts_utc"] = ts_val
                    if "timestamp" in row:
                        row["timestamp"] = int(ts_val.timestamp())
                    extra_rows.append(row)
                c.provider.calendar_df = pd.concat([cal_df, pd.DataFrame(extra_rows)], ignore_index=True)

                bt = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                mid = bt["metadata"]["data_provenance"]["input_manifest_id"]
                direct_df, _ = c.get_or_fetch_economic_calendar(
                    ("US",), "2019-01-01", "2019-06-30T23:59:59.999999999Z", cache_only=True
                )
                direct_ids = direct_df["event_id"].tolist()
                for cw in (("2019-01-01", "2019-06-30"), (dt.date(2019, 1, 1), dt.date(2019, 6, 30))):
                    rp_df = c.replay_input_manifest(mid, calendar_window=cw)["calendar_df"]
                    rp_ids = rp_df["event_id"].tolist()
                    self.assertIn("evt_jun30_1330", rp_ids)
                    self.assertNotIn("evt_jul01_0000", rp_ids)
                    self.assertEqual(rp_ids, direct_ids)
                rp_before = c.replay_input_manifest(
                    mid, calendar_window=("2019-06-30T00:00:00Z", "2019-06-30T13:29:59.999999999Z")
                )["calendar_df"]
                self.assertNotIn("evt_jun30_1330", rp_before["event_id"].tolist())
                rp_after = c.replay_input_manifest(
                    mid, calendar_window=("2019-06-30T13:30:00.500Z", "2019-07-02T00:00:00Z")
                )["calendar_df"]
                self.assertNotIn("evt_jun30_1330", rp_after["event_id"].tolist())
                self.assertIn("evt_jul01_0000", rp_after["event_id"].tolist())

                # 2. _parse_strict_iso_bound rejects pd.NaT even when allow_datetime_objs=True
                with self.assertRaises(tv_cache.SnapshotIdentityMismatchError):
                    tv_cache._parse_strict_iso_bound(pd.NaT, allow_datetime_objs=True)

                # 3. metrics.starting_capital reconciliation & 10**400 OverflowError protection
                store.save_run("ok_r38_a", self.h.cfg, bt, cache=c)
                store.save_run("ok_r38_b", self.h.cfg, bt, cache=c)
                cmp_res = store.get_runs_for_comparison(["ok_r38_a", "ok_r38_b"])
                self.assertEqual(cmp_res["runs"][0]["normalized_series"][0]["return_pct"], 0.0)
                for tag, mut_fn in (
                    ("cap_1", lambda r: r["metrics"].__setitem__("starting_capital", 1)),
                    ("cap_none", lambda r: r["metrics"].__setitem__("starting_capital", None)),
                    ("cap_del", lambda r: r["metrics"].pop("starting_capital", None)),
                    ("cap_huge", lambda r: r["metrics"].__setitem__("starting_capital", 10**400)),
                    ("eq_huge", lambda r: r["equity_curve"][0].__setitem__("equity", 10**400)),
                ):
                    bad = copy.deepcopy(bt)
                    mut_fn(bad)
                    _reject(tag, "backtest", self.h.cfg, bad, cache_obj=c)

                # 4. WFA stitched_metrics container & numeric overflow validation
                wfa_cfg = {**self.h.cfg, "n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}
                wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)))
                store.upsert_job(
                    job_id="ok_r38_wfa", kind="wfa", label="wfa", status="completed",
                    created_at=1.0, config=wfa_cfg, result=wfa_res, cache=c,
                )
                for tag, bad_sm in (
                    ("sm_list", ["bad"]),
                    ("sm_none", None),
                    ("sm_huge", {**wfa_res["stitched_metrics"], "sharpe_ratio": 10**400}),
                ):
                    bad_wfa = copy.deepcopy(wfa_res)
                    bad_wfa["stitched_metrics"] = bad_sm
                    _reject(tag, "wfa", wfa_cfg, bad_wfa, cache_obj=c)
            finally:
                store.close()

    def test_r39_calendar_replay_bounds_metrics_contracts_capital_and_bigint_invariants(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            store = RunHistoryStore(root / "runs.db")
            try:
                def _reject(label: str, kind: str, cfg: dict, res: dict, *, cache_obj=None, job_id: str | None = None) -> None:
                    before = tuple(store._conn.iterdump())
                    jid = job_id or f"bad_{label}"
                    if kind == "backtest" and job_id is None:
                        with self.subTest(case=label, path="save_run"), self.assertRaises(PersistenceInvariantError):
                            store.save_run(jid, cfg, res, cache=cache_obj)
                    with self.subTest(case=label, path="upsert_job"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=jid, kind=kind, label=label, status="completed",
                            created_at=1.0, config=cfg, result=res, cache=cache_obj,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 1. Default & fallback calendar slicing in replay_input_manifest expands date-only end bounds to EOD
                c_probe = self.h.cache(root / "cache_r39_probe")
                bt_probe = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c_probe).to_dict()))
                orig_body = c_probe.read_input_manifest(bt_probe["metadata"]["data_provenance"]["input_manifest_id"])
                p_start_d = str(orig_body["primary_ohlcv"]["start_date"])[:10]
                p_end_ts = pd.Timestamp(str(orig_body["primary_ohlcv"]["end_date"])[:10])
                p_end_d = p_end_ts.strftime("%Y-%m-%d")
                plus45_d = (p_end_ts + pd.Timedelta(days=45)).strftime("%Y-%m-%d")
                if (p_end_ts + pd.Timedelta(days=45)).year != p_end_ts.year:
                    plus45_d = p_end_d

                c = self.h.cache(root / "cache_r39")
                cal_df = c.provider.calendar_df.copy()
                tpl = cal_df.iloc[0].to_dict()
                extra_rows = []
                for eid, ts_str in (
                    ("evt_r39_end_1330", f"{p_end_d}T13:30:00Z"),
                    ("evt_r39_p45_1330", f"{plus45_d}T13:30:00Z"),
                ):
                    ts_val = pd.Timestamp(ts_str)
                    row = dict(tpl)
                    row["event_id"] = eid
                    row["event_ts_utc"] = ts_val
                    if "scheduled_release_ts_utc" in row:
                        row["scheduled_release_ts_utc"] = ts_val
                    if "timestamp" in row:
                        row["timestamp"] = int(ts_val.timestamp())
                    extra_rows.append(row)
                c.provider.calendar_df = pd.concat([cal_df, pd.DataFrame(extra_rows)], ignore_index=True)

                bt_ev = json.loads(json.dumps(engine.run_backtest(self.h.cfg, cache=c).to_dict()))
                ev_body = c.read_input_manifest(bt_ev["metadata"]["data_provenance"]["input_manifest_id"])

                body_date_only = copy.deepcopy(ev_body)
                body_date_only["calendar_window_start_utc"] = p_start_d
                body_date_only["calendar_window_end_utc"] = p_end_d
                mid_date_only, _ = c.write_input_manifest(body_date_only)
                rp_default = c.replay_input_manifest(mid_date_only)["calendar_df"]["event_id"].tolist()
                rp_explicit = c.replay_input_manifest(mid_date_only, calendar_window=(p_start_d, p_end_d))["calendar_df"]["event_id"].tolist()
                self.assertIn("evt_r39_end_1330", rp_default)
                self.assertEqual(rp_default, rp_explicit)

                body_omitted = copy.deepcopy(ev_body)
                body_omitted.pop("calendar_window_start_utc", None)
                body_omitted.pop("calendar_window_end_utc", None)
                mid_omitted, _ = c.write_input_manifest(body_omitted)
                rp_omitted = c.replay_input_manifest(mid_omitted)["calendar_df"]["event_id"].tolist()
                self.assertIn("evt_r39_end_1330", rp_omitted)
                self.assertIn("evt_r39_p45_1330", rp_omitted)

                # 2. Empty/null/omitted metrics & small starting_capital exact reconciliation
                for tag, mut_fn in (
                    ("metrics_empty", lambda r: r.__setitem__("metrics", {})),
                    ("metrics_none", lambda r: r.__setitem__("metrics", None)),
                    ("metrics_del", lambda r: r.pop("metrics", None)),
                    ("metrics_empty_eq1", lambda r: (r.__setitem__("metrics", {}), r["equity_curve"][0].__setitem__("equity", 1.0))),
                ):
                    bad = copy.deepcopy(bt_ev)
                    mut_fn(bad)
                    _reject(tag, "backtest", self.h.cfg, bad, cache_obj=c)

                small_cfg = {**self.h.cfg, "starting_capital": 5e-10}
                small_bt = json.loads(json.dumps(engine.run_backtest(small_cfg, cache=c).to_dict()))
                store.save_run("ok_r39_small_cap", small_cfg, small_bt, cache=c)
                cmp_small = store.get_runs_for_comparison(["ok_r39_small_cap"])
                self.assertAlmostEqual(cmp_small["runs"][0]["normalized_series"][0]["return_pct"], 0.0, places=9)
                for tag, mut_fn in (
                    ("small_m_cap_1e12", lambda r: r["metrics"].__setitem__("starting_capital", 1e-12)),
                    ("small_m_cap_neg", lambda r: r["metrics"].__setitem__("starting_capital", -1e-10)),
                    ("small_meta_cap_1e12", lambda r: r["metadata"].__setitem__("starting_capital", 1e-12)),
                    ("small_meta_cap_none", lambda r: r["metadata"].__setitem__("starting_capital", None)),
                ):
                    bad = copy.deepcopy(small_bt)
                    mut_fn(bad)
                    _reject(tag, "backtest", small_cfg, bad, cache_obj=c)

                # 3. Full backtest metrics contract
                for tag, mut_fn in (
                    ("m_final_eq_huge", lambda r: r["metrics"].__setitem__("final_equity", 10**400)),
                    ("m_sharpe_str", lambda r: r["metrics"].__setitem__("sharpe_ratio", "bogus")),
                    ("m_sharpe_nan", lambda r: r["metrics"].__setitem__("sharpe_ratio", float("nan"))),
                    ("m_sharpe_list", lambda r: r["metrics"].__setitem__("sharpe_ratio", [])),
                    ("m_trades_neg", lambda r: r["metrics"].__setitem__("total_trades", -1)),
                    ("m_trades_float", lambda r: r["metrics"].__setitem__("total_trades", 1.5)),
                    ("m_pfi_str", lambda r: r["metrics"].__setitem__("profit_factor_infinite", "yes")),
                    ("m_pf_val_when_inf", lambda r: r["metrics"].update({"profit_factor_infinite": True, "profit_factor": 1.5})),
                    ("m_pf_none_when_fin", lambda r: r["metrics"].update({"profit_factor_infinite": False, "profit_factor": None})),
                    ("m_missing_sharpe", lambda r: r["metrics"].pop("sharpe_ratio", None)),
                    ("m_extra_huge", lambda r: r["metrics"].__setitem__("extra", 10**400)),
                ):
                    bad = copy.deepcopy(bt_ev)
                    mut_fn(bad)
                    _reject(tag, "backtest", self.h.cfg, bad, cache_obj=c)

                ok_nullable_bt = copy.deepcopy(bt_ev)
                ok_nullable_bt["metrics"].update({"annualized_return": None, "profit_factor_infinite": True, "profit_factor": None})
                store.save_run("ok_r39_nullable_bt", self.h.cfg, ok_nullable_bt, cache=c)
                store.upsert_job(
                    job_id="ok_r39_nullable_bt", kind="backtest", label="nullable_bt", status="completed",
                    created_at=1.0, config=self.h.cfg, result=ok_nullable_bt, cache=c,
                )

                # 4. Full WFA stitched_metrics contract (fresh insert & overwriting valid completed job)
                wfa_cfg = {**self.h.cfg, "n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}
                wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)))
                store.upsert_job(
                    job_id="ok_r39_wfa", kind="wfa", label="wfa", status="completed",
                    created_at=1.0, config=wfa_cfg, result=wfa_res, cache=c,
                )
                for tag, mut_fn in (
                    ("sm_empty", lambda r: r.__setitem__("stitched_metrics", {})),
                    ("sm_miss_sharpe", lambda r: r["stitched_metrics"].pop("sharpe_ratio", None)),
                    ("sm_null_sharpe", lambda r: r["stitched_metrics"].__setitem__("sharpe_ratio", None)),
                    ("sm_str_sharpe", lambda r: r["stitched_metrics"].__setitem__("sharpe_ratio", "bogus")),
                    ("sm_huge_final_eq", lambda r: r["stitched_metrics"].__setitem__("final_equity", 10**400)),
                    ("sm_neg_trades", lambda r: r["stitched_metrics"].__setitem__("total_trades", -1)),
                    ("sm_miss_wfe_sharpe", lambda r: r["stitched_metrics"].pop("wfe_sharpe", None)),
                ):
                    bad_wfa = copy.deepcopy(wfa_res)
                    mut_fn(bad_wfa)
                    _reject(f"{tag}_new", "wfa", wfa_cfg, bad_wfa, cache_obj=c)
                    _reject(f"{tag}_overwrite", "wfa", wfa_cfg, bad_wfa, cache_obj=c, job_id="ok_r39_wfa")

                ok_nullable_wfa = copy.deepcopy(wfa_res)
                ok_nullable_wfa["stitched_metrics"].update({"wfe_sharpe": None, "wfe_return": None, "annualized_return": None})
                store.upsert_job(
                    job_id="ok_r39_nullable_wfa", kind="wfa", label="nullable_wfa", status="completed",
                    created_at=2.0, config=wfa_cfg, result=ok_nullable_wfa, cache=c,
                )

                # 5. Huge integer 10**4300 raises PersistenceInvariantError (never raw ValueError/OverflowError)
                huge_4300 = 10**4300
                for tag, mut_fn in (
                    ("h4300_eq", lambda r: r["equity_curve"][0].__setitem__("equity", huge_4300)),
                    ("h4300_m_cap", lambda r: r["metrics"].__setitem__("starting_capital", huge_4300)),
                    ("h4300_m_final", lambda r: r["metrics"].__setitem__("final_equity", huge_4300)),
                    ("h4300_m_trades", lambda r: r["metrics"].__setitem__("total_trades", huge_4300)),
                    ("h4300_m_sharpe_list", lambda r: r["metrics"].__setitem__("sharpe_ratio", [huge_4300])),
                ):
                    bad = copy.deepcopy(bt_ev)
                    mut_fn(bad)
                    _reject(tag, "backtest", self.h.cfg, bad, cache_obj=c)
                for tag, mut_fn in (
                    ("h4300_sm_sharpe", lambda r: r["stitched_metrics"].__setitem__("sharpe_ratio", huge_4300)),
                    ("h4300_sm_trades", lambda r: r["stitched_metrics"].__setitem__("total_trades", huge_4300)),
                ):
                    bad_wfa = copy.deepcopy(wfa_res)
                    mut_fn(bad_wfa)
                    _reject(tag, "wfa", wfa_cfg, bad_wfa, cache_obj=c)
            finally:
                store.close()

    def test_r40_calendar_year_filter_exact_int_capital_derived_pct_and_safe_serialization(self) -> None:
        import math
        from fastapi.testclient import TestClient
        import web.backend.app as app_mod

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            store = RunHistoryStore(root / "runs.db")
            try:
                def _reject(label: str, kind: str, cfg: dict, res: dict, *, cache_obj=None) -> None:
                    before = tuple(store._conn.iterdump())
                    if kind == "backtest":
                        with self.subTest(case=label, path="save_run"), self.assertRaises(PersistenceInvariantError):
                            store.save_run(f"bad_{label}", cfg, res, cache=cache_obj)
                    with self.subTest(case=label, path="upsert_job"), self.assertRaises(PersistenceInvariantError):
                        store.upsert_job(
                            job_id=f"bad_{label}", kind=kind, label=label, status="completed",
                            created_at=1.0, config=cfg, result=res, cache=cache_obj,
                        )
                    self.assertEqual(before, tuple(store._conn.iterdump()))

                # 1. Default & omitted-window replay selects applicable year partitions BEFORE deduplicating events
                df_full, funds_full, cal_full = prior.prior.TestAstraPhase4().inputs()
                df_2020 = df_full[df_full.index <= pd.Timestamp("2020-11-10T23:59:59Z")].copy()
                p_cfg = dict(self.h.cfg)
                p_start_d = df_2020.index.min().strftime("%Y-%m-%d")

                cal_df = cal_full.copy()
                tpl = cal_df.iloc[0].to_dict()
                resched = []
                for ts_str in ("2020-11-17T13:30:00Z", "2021-01-04T13:30:00Z"):
                    ts_val = pd.Timestamp(ts_str)
                    row = dict(tpl)
                    row["event_id"] = "evt_resched_r40"
                    row["event_ts_utc"] = ts_val
                    if "scheduled_release_ts_utc" in row:
                        row["scheduled_release_ts_utc"] = ts_val
                    if "timestamp" in row:
                        row["timestamp"] = int(ts_val.timestamp())
                    resched.append(row)
                cal_with_resched = pd.concat([cal_df, pd.DataFrame(resched)], ignore_index=True)
                c = prior.prior.support.make_stub_cache(
                    root / "cache_r40",
                    {"NASDAQ:AAPL": df_2020},
                    calendar_df=cal_with_resched,
                    fundamentals={"NASDAQ:AAPL": funds_full},
                )

                # Fetch full range including 2021 so both 2020 and 2021 calendar partitions exist in cache
                _, cal_meta_2021 = c.get_or_fetch_economic_calendar(("US",), f"{p_start_d}", "2021-01-15T23:59:59Z")
                bt_ev = json.loads(json.dumps(engine.run_backtest(p_cfg, cache=c).to_dict()))
                ev_body = c.read_input_manifest(bt_ev["metadata"]["data_provenance"]["input_manifest_id"])
                part_2021 = next(p for p in cal_meta_2021["partitions"] if int(p["year"]) == 2021)
                c_list = list(ev_body["calendar"])
                if not any(int(p["year"]) == 2021 for p in c_list):
                    c_list.append({
                        "kind": "calendar",
                        "role": f"calendar:{'-'.join(part_2021['countries'])}:2021",
                        "countries": part_2021["countries"],
                        "year": 2021,
                        "min_importance": part_2021["min_importance"],
                        "snapshot_sha256": part_2021["snapshot_sha256"],
                    })
                ref_list = list(ev_body["snapshot_refs"])
                role_2021 = f"calendar:{'-'.join(part_2021['countries'])}:2021"
                if not any(r.get("role") == role_2021 for r in ref_list):
                    ref_list.append({
                        "kind": "calendar",
                        "role": role_2021,
                        "snapshot_sha256": part_2021["snapshot_sha256"],
                        "replay_manifest_id": None,
                        "canonical_symbol": "-".join(part_2021["countries"]),
                        "interval": "2021",
                    })
                import tv_cache as _tvc
                cal_comp = _tvc._sha256_json({
                    "countries": c_list[0]["countries"],
                    "min_importance": c_list[0]["min_importance"],
                    "partitions": [(p["year"], p["snapshot_sha256"]) for p in sorted(c_list, key=lambda x: x["year"])],
                })
                body_rec = copy.deepcopy(ev_body)
                body_rec["calendar"] = c_list
                body_rec["snapshot_refs"] = ref_list
                body_rec["calendar_snapshot_sha256"] = cal_comp
                body_rec["calendar_window_start_utc"] = p_start_d
                body_rec["calendar_window_end_utc"] = "2020-12-28"
                mid_rec, _ = c.write_input_manifest(body_rec)
                rp_def_ids = c.replay_input_manifest(mid_rec)["calendar_df"]["event_id"].tolist()
                rp_exp_ids = c.replay_input_manifest(mid_rec, calendar_window=(p_start_d, "2020-12-28"))["calendar_df"]["event_id"].tolist()
                self.assertIn("evt_resched_r40", rp_def_ids)
                self.assertEqual(rp_def_ids, rp_exp_ids)

                body_omit = copy.deepcopy(body_rec)
                body_omit.pop("calendar_window_start_utc", None)
                body_omit.pop("calendar_window_end_utc", None)
                mid_omit, _ = c.write_input_manifest(body_omit)
                rp_omit_ids = c.replay_input_manifest(mid_omit)["calendar_df"]["event_id"].tolist()
                self.assertIn("evt_resched_r40", rp_omit_ids)

                # 2. Exact integer starting_capital precision (2**53 vs 2**53 + 1; int 100000 == float 100000.0)
                big_cap_cfg = {**p_cfg, "starting_capital": 2**53}
                big_cap_bt = json.loads(json.dumps(engine.run_backtest(big_cap_cfg, cache=c).to_dict()))
                for key in ("expected_dataset_version", "feature_set"):
                    _reject(key, "backtest", {**big_cap_cfg, key: 10**4300}, big_cap_bt, cache_obj=c)
                _reject("oversized_threshold", "backtest",
                        {**big_cap_cfg, "params": {**p_cfg["params"], "entry_threshold": 10**400}},
                        big_cap_bt, cache_obj=c)
                for tag, mut_fn in (
                    ("huge_ticker", lambda r: r["metadata"].__setitem__("ticker", 10**4300)),
                    ("huge_version", lambda r: r["metadata"]["data_provenance"].__setitem__("dataset_version", 10**4300)),
                    ("cap_2p53_metrics", lambda r: r["metrics"].__setitem__("starting_capital", 2**53 + 1)),
                    ("cap_2p53_meta", lambda r: r["metadata"].__setitem__("starting_capital", 2**53 + 1)),
                ):
                    bad = copy.deepcopy(big_cap_bt)
                    mut_fn(bad)
                    _reject(tag, "backtest", big_cap_cfg, bad, cache_obj=c)

                int_cap_cfg = {**p_cfg, "starting_capital": 100_000}
                int_cap_bt = json.loads(json.dumps(engine.run_backtest(int_cap_cfg, cache=c).to_dict()))
                int_cap_bt["metrics"]["starting_capital"] = 100_000.0
                int_cap_bt["metadata"]["starting_capital"] = 100_000.0
                store.save_run("ok_r40_int_cap", int_cap_cfg, int_cap_bt, cache=c)

                # 3. Non-finite derived percentages rejected pre-persistence & handled safely on pre-existing DB rows
                small_cfg = {**p_cfg, "starting_capital": 5e-10}
                small_bt = json.loads(json.dumps(engine.run_backtest(small_cfg, cache=c).to_dict()))
                for tag, mut_fn in (
                    ("pct_eq_1e308", lambda r: r["equity_curve"][0].__setitem__("equity", 1e308)),
                    ("pct_dd_neg_1e308", lambda r: r["equity_curve"][0].__setitem__("drawdown", -1e308)),
                ):
                    bad = copy.deepcopy(small_bt)
                    mut_fn(bad)
                    _reject(tag, "backtest", small_cfg, bad, cache_obj=c)

                wfa_cfg = {**p_cfg, "n_folds": 3, "train_ratio": 0.5, "purge_gap": 5, "mode": "expanding"}
                wfa_res = json.loads(json.dumps(walk_forward.run_walk_forward_analysis(wfa_cfg, cache=c)))
                bad_wfa_dd = copy.deepcopy(wfa_res)
                bad_wfa_dd["stitched_curve"][0]["drawdown"] = -1e308
                _reject("wfa_dd_neg_1e308", "wfa", wfa_cfg, bad_wfa_dd, cache_obj=c)

                # Direct insert simulating pre-existing legacy DB row with overflowing derived percentages
                with store._lock:
                    store._conn.execute(
                        "INSERT INTO runs (run_id, created_at, label, ticker, dataset_id, strategy, strategy_label, "
                        "effective_start, effective_end, simulated_days, config_json, metrics_json, metadata_json, "
                        "ml_summary_json, equity_series_json, provider) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            "legacy_overflow_row",
                            1.0,
                            "legacy overflow",
                            "AAPL",
                            "NASDAQ:AAPL",
                            "MACrossover",
                            "MA",
                            "2020-01-01",
                            "2020-01-02",
                            1,
                            json.dumps({"starting_capital": 5e-10}),
                            json.dumps({"starting_capital": 5e-10, "total_return": 0.0, "sharpe_ratio": 0.0, "max_drawdown": 0.0}),
                            json.dumps({"params": {}}),
                            None,
                            json.dumps([{"date": "2020-01-01", "equity": 1e308, "drawdown": -1e308, "benchmark_equity": 1.0}]),
                            "legacy_unknown",
                        ),
                    )
                    store._conn.commit()
                cmp_legacy = store.get_runs_for_comparison(["legacy_overflow_row"])
                pt0 = cmp_legacy["runs"][0]["normalized_series"][0]
                self.assertTrue(math.isfinite(pt0["return_pct"]))
                self.assertTrue(math.isfinite(pt0["drawdown_pct"]))
                test_app = app_mod.create_app(history_store=store, cache=c)
                with TestClient(test_app) as client:
                    resp = client.post("/api/history/compare", json={"run_ids": ["legacy_overflow_row", "ok_r40_int_cap"]})
                    self.assertEqual(resp.status_code, 200, resp.text)
                    body = resp.json()
                    self.assertTrue(math.isfinite(body["runs"][0]["normalized_series"][0]["return_pct"]))
                    self.assertTrue(math.isfinite(body["runs"][0]["normalized_series"][0]["drawdown_pct"]))

                # 4. Retained curve signal validation + bigint serialization error translation
                huge_4300 = 10**4300
                for tag, mut_cfg_fn, mut_res_fn in (
                    ("sig_str", lambda cf: None, lambda r: r["equity_curve"][0].__setitem__("signal", "buy")),
                    ("sig_4300", lambda cf: None, lambda r: r["equity_curve"][0].__setitem__("signal", huge_4300)),
                    ("sig_list_4300", lambda cf: None, lambda r: r["equity_curve"][0].__setitem__("signal", [huge_4300])),
                    ("sig_400", lambda cf: None, lambda r: r["equity_curve"][0].__setitem__("signal", 10**400)),
                    ("cfg_cv_4300", lambda cf: cf["params"].__setitem__("cv_folds", huge_4300), lambda r: None),
                    ("cfg_cv_list_4300", lambda cf: cf["params"].__setitem__("cv_folds", [huge_4300]), lambda r: None),
                    ("cfg_cv_400", lambda cf: cf["params"].__setitem__("cv_folds", 10**400), lambda r: None),
                    ("cfg_tree_4300", lambda cf: cf["params"].__setitem__("tree_n_estimators", huge_4300), lambda r: None),
                    ("cfg_tree_list_4300", lambda cf: cf["params"].__setitem__("tree_n_estimators", [huge_4300]), lambda r: None),
                    ("cfg_tree_400", lambda cf: cf["params"].__setitem__("tree_n_estimators", 10**400), lambda r: None),
                ):
                    bad_cf = copy.deepcopy(p_cfg)
                    bad_cf["params"] = dict(bad_cf.get("params") or {})
                    bad_r = copy.deepcopy(bt_ev)
                    mut_cfg_fn(bad_cf)
                    mut_res_fn(bad_r)
                    _reject(tag, "backtest", bad_cf, bad_r, cache_obj=c)

                bad_wfa_fold = copy.deepcopy(wfa_res)
                bad_wfa_fold["folds"][0]["oos_sharpe"] = huge_4300
                _reject("wfa_fold_4300", "wfa", wfa_cfg, bad_wfa_fold, cache_obj=c)

                before_run_job = tuple(store._conn.iterdump())
                with self.assertRaises(PersistenceInvariantError):
                    store.upsert_job(
                        job_id="bad_running_4300",
                        kind="backtest",
                        label="bad_running",
                        status="running",
                        created_at=1.0,
                        config={"params": {"cv_folds": huge_4300}},
                    )
                self.assertEqual(before_run_job, tuple(store._conn.iterdump()))
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
