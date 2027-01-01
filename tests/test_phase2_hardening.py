"""Comprehensive Phase 2 correction & hardening verification suite.

Covers:
  - P2-02: Import-time production DB isolation (9 fresh-subprocess scenarios)
  - P2-03: Durable & atomic TradingView snapshot persistence (17 scenarios)
  - P2-09: Deterministic cancellation (7) & first-registration vs GC races (7)
  - P2-10: Failure-safe offline SQLite restoration (15 scenarios)
  - P2-06: Hardened Phase 2 readiness evaluator positive control + 29 negative mutations

Strictly offline and isolated; never touches production data/runs.db*, backups, or CSVs.
"""

from __future__ import annotations

import copy
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
WEB_BACKEND_DIR = REPO_ROOT / "web" / "backend"
SCRIPTS_DIR = REPO_ROOT / "scripts"

for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(ML_DIR), str(WEB_BACKEND_DIR), str(SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import app as fastapi_app_mod  # noqa: E402
import engine  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from history import (  # noqa: E402
    PersistenceCancelledError,
    PersistenceInvariantError,
    RunHistoryStore,
    _compute_db_logical_digest,
    _inspect_sqlite_digest_ro,
    _restore_state_path,
    recover_interrupted_restore,
    restore_from_backup,
)
from jobs import BacktestJobManager  # noqa: E402
from market_calendar import get_market_calendar  # noqa: E402
import phase0_readiness  # noqa: E402
import phase2_readiness  # noqa: E402
import run_all_tests  # noqa: E402
from tv_cache import MarketDataCache, SnapshotIdentityMismatchError  # noqa: E402
from tv_provider import HistoricalFetchResult, ProviderConnectionError  # noqa: E402
from tv_symbols import CURATED_SYMBOLS  # noqa: E402

UTC = dt.timezone.utc


def _make_df(periods: int = 80, base: float = 100.0) -> pd.DataFrame:
    cal = get_market_calendar("XNYS")
    sessions = cal.expected_sessions("2024-01-02", "2026-12-31")[:periods]
    n = len(sessions)
    close = np.linspace(base, base + 20.0, n) + 4.0 * np.sin(np.linspace(0, 6 * np.pi, n))
    idx = pd.DatetimeIndex([pd.Timestamp(f"{s}T21:00:00Z") for s in sessions], tz="UTC", name="timestamp_utc")
    return pd.DataFrame(
        {"Open": close * 0.998, "High": close * 1.006, "Low": close * 0.994, "Close": close, "Volume": np.full(n, 1_000_000.0)},
        index=idx,
    )


def _date_bounds(df: pd.DataFrame) -> tuple[str, str]:
    return df.index.min().strftime("%Y-%m-%d"), df.index.max().strftime("%Y-%m-%d")


def _clock_for(df: pd.DataFrame):
    end_d = df.index.max().strftime("%Y-%m-%d")
    fixed = dt.datetime.fromisoformat(f"{end_d}T23:00:00+00:00")
    return lambda: fixed


class _StubResolver:
    def __init__(self, prov: "_StubProvider"):
        self._prov = prov

    def resolve(self, raw: str, **kwargs):
        key = str(raw).upper()
        return CURATED_SYMBOLS.get(key) or CURATED_SYMBOLS.get(key.split(":", 1)[-1]) or CURATED_SYMBOLS["SPY"]

    def resolve_offline(self, raw: str, **kwargs):
        return self.resolve(raw)


class _StubProvider:
    def __init__(self, frames: dict[str, pd.DataFrame]):
        self.frames = frames
        self.resolver = _StubResolver(self)
        self.calls: list[dict] = []

    def _resolve_effective_adjustment(self, ident, req_adj: str):
        return req_adj, None

    def get_historical(self, symbol: str, **kwargs):
        self.calls.append({"symbol": symbol, **kwargs})
        ident = self.resolver.resolve(symbol)
        df = self.frames[ident.canonical_symbol]
        return HistoricalFetchResult(
            df=df,
            identity=ident,
            interval=kwargs.get("interval", "1D"),
            requested_adjustment=kwargs.get("adjustment", "dividends"),
            effective_adjustment=kwargs.get("adjustment", "dividends"),
            adjustment_fallback_reason=None,
            requested_session_type=kwargs.get("session_type", "regular"),
            effective_session_type=kwargs.get("session_type", "regular"),
            data_server="prodata",
            pagination_stop="reached_from",
            pages_fetched=1,
            dropped_rows_upstream=0,
            dropped_rows_local=0,
            duplicates_removed=0,
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            feed_delay_sec=None,
            fetched_at_utc="2025-07-01T00:00:00+00:00",
            retry_attempts=0,
            raw_symbol_info={"id": ident.canonical_symbol},
        )


def _create_sample_db(db_path: Path, run_ids: list[str], *, leave_wal_open: bool = False):
    conn = sqlite3.connect(str(db_path), isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY, created_at REAL NOT NULL, label TEXT NOT NULL,
            ticker TEXT NOT NULL, dataset_id TEXT NOT NULL, strategy TEXT NOT NULL,
            strategy_label TEXT NOT NULL, effective_start TEXT NOT NULL, effective_end TEXT NOT NULL,
            simulated_days INTEGER NOT NULL, config_json TEXT NOT NULL, metrics_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL, ml_summary_json TEXT, equity_series_json TEXT NOT NULL
        )"""
    )
    conn.execute("BEGIN IMMEDIATE")
    for i, rid in enumerate(run_ids):
        conn.execute(
            "INSERT INTO runs VALUES (?, ?, ?, 'SPY', 'SPY', 'MACrossover', 'MA', '2024-01-02', '2024-03-01', 40, '{}', '{}', '{}', NULL, '[]')",
            (rid, float(1000 + i), f"Run {rid}"),
        )
    conn.execute("COMMIT")
    if not leave_wal_open:
        conn.close()
        return None
    return conn


def _run_ids_ro(db_path: Path) -> set[str]:
    c = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        return {r[0] for r in c.execute("SELECT run_id FROM runs").fetchall()}
    finally:
        c.close()


# ─────────────────────────────────────────────────────────────────────────────
# P2-02: Import-time resource isolation (9 mandatory fresh-subprocess scenarios)
# ─────────────────────────────────────────────────────────────────────────────


class TestP202ImportAndLifecycleIsolation(unittest.TestCase):
    def test_all_9_import_discovery_and_lifecycle_scenarios(self) -> None:
        py = sys.executable
        with tempfile.TemporaryDirectory(prefix="qb_p202_") as td:
            sentinel_db = Path(td) / "unsafe_sentinel.db"
            sentinel_cache = Path(td) / "unsafe_cache"
            env_clean = {k: v for k, v in os.environ.items() if k not in ("QUANT_RUNS_DB_PATH", "QUANT_TV_CACHE_ROOT")}
            env_unsafe = dict(env_clean, QUANT_RUNS_DB_PATH=str(sentinel_db), QUANT_TV_CACHE_ROOT=str(sentinel_cache))

            # 1-5: Direct app & module imports with no env and unsafe sentinel env
            checks = [
                ("import_app_no_env", env_clean, "import sys; sys.path.insert(0, 'web/backend'); import app; assert app.history_store is None and app.job_manager is None"),
                ("import_app_unsafe_env", env_unsafe, "import sys; sys.path.insert(0, 'web/backend'); import app; assert app.history_store is None and app.job_manager is None"),
                ("import_all_backend_tests_fwd", env_unsafe, "import tests.test_v2_features, tests.test_v3_features, tests.test_ml_ensembles_and_pure_ml, tests.test_web_engine_and_api, tests.test_phase2_daily_migration"),
                ("import_all_backend_tests_rev", env_unsafe, "import tests.test_phase2_daily_migration, tests.test_web_engine_and_api, tests.test_ml_ensembles_and_pure_ml, tests.test_v3_features, tests.test_v2_features"),
                ("discover_all_tests", env_unsafe, "import unittest; s = unittest.TestLoader().discover('tests', pattern='test_*.py'); assert s.countTestCases() > 100"),
                ("create_app_lifespan_and_dual_isolation", env_unsafe, "\n".join([
                    "import sys, tempfile",
                    "from pathlib import Path",
                    "sys.path.insert(0, 'web/backend')",
                    "import app as m",
                    "from fastapi.testclient import TestClient",
                    "td = tempfile.TemporaryDirectory()",
                    "d1 = Path(td.name)/'a.db'",
                    "d2 = Path(td.name)/'b.db'",
                    "a1 = m.create_app(db_path=d1, cache_root=Path(td.name)/'c1')",
                    "a2 = m.create_app(db_path=d2, cache_root=Path(td.name)/'c2')",
                    "assert a1.state.history_store.db_path == d1.resolve()",
                    "assert a2.state.history_store.db_path == d2.resolve()",
                    "with TestClient(a1) as c1, TestClient(a2) as c2:",
                    "    assert c1.get('/api/health').status_code == 200",
                    "    assert c2.get('/api/health').status_code == 200",
                    "td.cleanup()",
                ])),
            ]
            for name, env, code in checks:
                proc = subprocess.run([py, "-c", code], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=60)
                self.assertEqual(proc.returncode, 0, f"{name} failed: {proc.stderr[-600:]}")
                self.assertFalse(sentinel_db.exists(), f"{name} created unsafe sentinel DB")
                self.assertFalse(sentinel_cache.exists(), f"{name} created unsafe sentinel cache")


class TestP202AFactoryLifecycleAndOwnership(unittest.TestCase):
    """P2-02A: factory resource resolution, ownership, repeated lifespans, partial injection."""

    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory(prefix="qb_p202a_")
        self.root = Path(self._td.name)
        self.sentinel_db = self.root / "ambient" / "runs.db"
        self.sentinel_cache = self.root / "ambient" / "tv_cache"
        self._env = patch.dict(
            os.environ,
            {"QUANT_RUNS_DB_PATH": str(self.sentinel_db), "QUANT_TV_CACHE_ROOT": str(self.sentinel_cache)},
        )
        self._env.start()

    def tearDown(self) -> None:
        self._env.stop()
        self._td.cleanup()

    def _assert_no_ambient(self) -> None:
        self.assertFalse(self.sentinel_db.exists(), "ambient DB was created")
        self.assertFalse(self.sentinel_cache.exists(), "ambient cache was created")

    def _stub_cache(self, name: str = "c"):
        df = _make_df(40)
        return MarketDataCache(
            cache_root=self.root / name, provider=_StubProvider({"AMEX:SPY": df}), clock_fn=_clock_for(df)
        )

    def test_no_injected_resources_is_fully_lazy(self) -> None:
        app = fastapi_app_mod.create_app()
        self.assertIsNone(app.state.history_store)
        self.assertIsNone(app.state.job_manager)
        self._assert_no_ambient()

    def test_db_path_only_and_job_manager_cache_identity(self) -> None:
        app = fastapi_app_mod.create_app(db_path=self.root / "a.db")
        self.assertIsNotNone(app.state.history_store)
        self.assertIs(app.state.job_manager.cache, app.state.tv_cache)
        self.assertIs(app.state.job_manager.history_store, app.state.history_store)
        self.assertNotIn(str(self.sentinel_cache.parent), str(app.state.tv_cache.cache_root))
        with TestClient(app) as c:
            self.assertEqual(c.get("/api/health").status_code, 200)
        self.assertTrue((self.root / "a.db").exists())
        self._assert_no_ambient()

    def test_partial_injection_never_touches_ambient_and_owned_db_closes(self) -> None:
        cases = {
            "cache_root_only": dict(cache_root=self.root / "cr"),
            "cache_obj_only": dict(cache=self._stub_cache("co")),
            "resolver_only": dict(resolver=_StubResolver(_StubProvider({}))),
            "cache_and_resolver": dict(cache=self._stub_cache("cr2"), resolver=_StubResolver(_StubProvider({}))),
            "db_and_cache_root": dict(db_path=self.root / "d1.db", cache_root=self.root / "cr3"),
            "db_and_cache_obj": dict(db_path=self.root / "d2.db", cache=self._stub_cache("co2")),
        }
        for name, kw in cases.items():
            with self.subTest(name):
                app = fastapi_app_mod.create_app(**kw)
                if "db_path" not in kw:
                    self.assertIsNone(app.state.history_store, "no DB may exist at factory time")
                with TestClient(app) as c:
                    self.assertEqual(c.get("/api/health").status_code, 200)
                    store = app.state.history_store
                    jm = app.state.job_manager
                    self.assertIsNotNone(store)
                    self.assertIs(jm.cache, app.state.tv_cache)
                    if "cache" in kw:
                        self.assertIs(app.state.tv_cache, kw["cache"])
                    if "resolver" in kw:
                        self.assertIs(app.state.tv_resolver, kw["resolver"])
                self.assertTrue(store.is_closed, "owned store must be closed after lifespan")
                self.assertIsNone(app.state.history_store)
                self._assert_no_ambient()

    def test_fully_specified_and_external_resources_not_closed(self) -> None:
        store = RunHistoryStore(self.root / "ext.db")
        cache = self._stub_cache("ext_c")
        jm = BacktestJobManager(history_store=store, cache=cache)
        try:
            app = fastapi_app_mod.create_app(
                history_store=store, job_manager=jm, cache=cache, resolver=_StubResolver(_StubProvider({}))
            )
            self.assertIs(app.state.history_store, store)
            self.assertIs(app.state.job_manager, jm)
            for _ in range(2):
                with TestClient(app) as c:
                    self.assertEqual(c.get("/api/health").status_code, 200)
                self.assertFalse(store.is_closed, "externally owned store must stay open")
            self.assertEqual(store.list_runs(), [])
        finally:
            jm.shutdown(wait=True)
            store.close()
        self._assert_no_ambient()

    def test_repeated_lifespan_recreates_owned_resources(self) -> None:
        app = fastapi_app_mod.create_app(db_path=self.root / "rep.db", cache_root=self.root / "repc")
        seen_stores, seen_jms = [], []
        for _ in range(3):
            with TestClient(app) as c:
                self.assertEqual(c.get("/api/history").status_code, 200)
                seen_stores.append(app.state.history_store)
                seen_jms.append(app.state.job_manager)
                self.assertFalse(app.state.history_store.is_closed)
        self.assertTrue(all(s.is_closed for s in seen_stores))
        self.assertEqual(len({id(s) for s in seen_stores}), 3)
        self.assertEqual(len({id(j) for j in seen_jms}), 3)
        self._assert_no_ambient()

    def test_two_instances_distinct_resources(self) -> None:
        a1 = fastapi_app_mod.create_app(db_path=self.root / "i1.db", cache_root=self.root / "i1c")
        a2 = fastapi_app_mod.create_app(db_path=self.root / "i2.db", cache_root=self.root / "i2c")
        with TestClient(a1) as c1, TestClient(a2) as c2:
            self.assertEqual(c1.get("/api/health").status_code, 200)
            self.assertEqual(c2.get("/api/health").status_code, 200)
            self.assertIsNot(a1.state.history_store, a2.state.history_store)
            self.assertIsNot(a1.state.job_manager, a2.state.job_manager)
            self.assertNotEqual(a1.state.history_store.db_path, a2.state.history_store.db_path)
        self._assert_no_ambient()

    def test_failed_startup_cleans_up_and_recovers(self) -> None:
        app = fastapi_app_mod.create_app(cache_root=self.root / "fs")
        real_jm = fastapi_app_mod.BacktestJobManager
        created: list = []
        calls = {"n": 0}

        def flaky(*a, **kw):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("jm boom")
            jm = real_jm(*a, **kw)
            created.append(jm)
            return jm

        captured: dict = {}
        real_store = fastapi_app_mod.RunHistoryStore

        def spy_store(*a, **kw):
            s = real_store(*a, **kw)
            captured.setdefault("stores", []).append(s)
            return s

        with patch.object(fastapi_app_mod, "BacktestJobManager", side_effect=flaky), patch.object(
            fastapi_app_mod, "RunHistoryStore", side_effect=spy_store
        ):
            with self.assertRaises(RuntimeError):
                with TestClient(app):
                    pass
            self.assertTrue(captured["stores"][0].is_closed, "partially created store must be closed")
            self.assertIsNone(app.state.history_store)
            with TestClient(app) as c:
                self.assertEqual(c.get("/api/health").status_code, 200)
                self.assertFalse(app.state.history_store.is_closed)
        self._assert_no_ambient()

    def test_shutdown_with_recent_job_and_worker_pool(self) -> None:
        df = _make_df(70)
        s_d, e_d = _date_bounds(df)
        cache = MarketDataCache(
            cache_root=self.root / "jobc", provider=_StubProvider({"AMEX:SPY": df}), clock_fn=_clock_for(df)
        )
        app = fastapi_app_mod.create_app(db_path=self.root / "job.db", cache=cache)
        with TestClient(app) as c:
            rid = c.post(
                "/api/runs",
                json={"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover"},
            ).json()["run_id"]
            jm = app.state.job_manager
            for _ in range(100):
                if jm.get_job(rid)["status"] in ("completed", "failed", "cancelled"):
                    break
                time.sleep(0.05)
            store = app.state.history_store
        with self.assertRaises(RuntimeError):
            jm._executor.submit(lambda: None)  # worker pool shut down
        self.assertTrue(store.is_closed)
        with TestClient(app):
            self.assertIsNot(app.state.job_manager, jm)
            app.state.job_manager._executor.submit(lambda: None).result(timeout=5)
        self._assert_no_ambient()

    def test_job_manager_only_derives_deps_keeps_ownership_and_two_lifespans(self) -> None:
        df = _make_df(70)
        s_d, e_d = _date_bounds(df)
        cache = MarketDataCache(
            cache_root=self.root / "jm_only_c",
            provider=_StubProvider({"AMEX:SPY": df}),
            clock_fn=_clock_for(df),
        )
        store = RunHistoryStore(self.root / "jm_only.db")
        jm = BacktestJobManager(history_store=store, cache=cache)
        try:
            app = fastapi_app_mod.create_app(job_manager=jm)
            self.assertIs(app.state.job_manager, jm)
            self.assertIs(app.state.history_store, store)
            self.assertIs(app.state.tv_cache, cache)
            self.assertIs(app.state.tv_resolver, cache.provider.resolver)

            with TestClient(app) as c1:
                resp = c1.post(
                    "/api/runs",
                    json={"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover"},
                )
                self.assertEqual(resp.status_code, 200)
                rid = resp.json()["run_id"]
                st = {}
                for _ in range(120):
                    st = jm.get_job(rid) or {}
                    if st.get("status") in ("completed", "failed", "cancelled"):
                        break
                    time.sleep(0.05)
                self.assertEqual(st.get("status"), "completed", f"unexpected job state: {st}")
                h_resp = c1.get(f"/api/history/{rid}")
                self.assertEqual(h_resp.status_code, 200)
                self.assertEqual(h_resp.json()["provider"], "tradingview")

            self.assertFalse(store.is_closed, "store derived from external job_manager must stay open")
            self.assertIs(app.state.job_manager, jm)
            self.assertIs(app.state.history_store, store)
            self.assertIs(app.state.tv_cache, cache)

            with TestClient(app) as c2:
                self.assertIs(app.state.job_manager, jm)
                self.assertIs(app.state.history_store, store)
                self.assertIs(app.state.tv_cache, cache)
                list_resp = c2.get("/api/history")
                self.assertEqual(list_resp.status_code, 200)
                self.assertIn(rid, {r["run_id"] for r in list_resp.json()["runs"]})
                self.assertEqual(c2.get(f"/api/history/{rid}").status_code, 200)
                jm._executor.submit(lambda: None).result(timeout=5)

            self.assertFalse(store.is_closed, "store must remain open after second lifespan")
        finally:
            jm.shutdown(wait=True)
            store.close()
        self._assert_no_ambient()

    def test_incomplete_and_contradictory_dependencies_rejected(self) -> None:
        store = RunHistoryStore(self.root / "d_ok.db")
        other_store = RunHistoryStore(self.root / "d_other.db")
        cache = self._stub_cache("c_ok")
        other_cache = self._stub_cache("c_other")
        jm_full = BacktestJobManager(history_store=store, cache=cache)
        jm_empty = BacktestJobManager()
        jm_no_cache = BacktestJobManager(history_store=store)
        jm_no_store = BacktestJobManager(cache=cache)
        try:
            bad_cases = {
                "jm_empty": dict(job_manager=jm_empty),
                "jm_no_cache": dict(job_manager=jm_no_cache),
                "jm_no_store": dict(job_manager=jm_no_store),
                "jm_wrong_store": dict(job_manager=jm_full, history_store=other_store),
                "jm_wrong_cache": dict(job_manager=jm_full, cache=other_cache),
                "jm_wrong_db_path": dict(job_manager=jm_full, db_path=other_store.db_path),
                "jm_wrong_cache_root": dict(job_manager=jm_full, cache_root=other_cache.cache_root),
                "store_wrong_db_path": dict(history_store=store, db_path=other_store.db_path),
                "cache_wrong_cache_root": dict(cache=cache, cache_root=other_cache.cache_root),
            }
            for name, kw in bad_cases.items():
                with self.subTest(name):
                    with self.assertRaises(ValueError):
                        fastapi_app_mod.create_app(**kw)

            ok_app = fastapi_app_mod.create_app(
                job_manager=jm_full,
                db_path=store.db_path,
                cache_root=cache.cache_root,
            )
            self.assertIs(ok_app.state.job_manager, jm_full)
            self.assertIs(ok_app.state.history_store, store)
            self.assertIs(ok_app.state.tv_cache, cache)
            with TestClient(ok_app) as c:
                self.assertEqual(c.get("/api/health").status_code, 200)
            self.assertFalse(store.is_closed)
        finally:
            for j in (jm_full, jm_empty, jm_no_cache, jm_no_store):
                j.shutdown(wait=True)
            other_store.close()
            store.close()
        self._assert_no_ambient()


class TestP203AStrictProvenancePersistence(unittest.TestCase):
    """P2-03A: missing / empty / mislabeled / contradictory provenance never enters durable history."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.td = tempfile.TemporaryDirectory(prefix="qb_p203a_")
        root = Path(cls.td.name)
        cls.df = _make_df(70)
        cls.s_d, cls.e_d = _date_bounds(cls.df)
        other = _make_df(70, base=300.0)
        prov = _StubProvider({"AMEX:SPY": cls.df, "NASDAQ:QQQ": other})
        cls.cache = MarketDataCache(cache_root=root / "tv_cache", provider=prov, clock_fn=_clock_for(cls.df))
        cls.store = RunHistoryStore(root / "runs.db")
        cfg = {"dataset_id": "AMEX:SPY", "start_date": cls.s_d, "end_date": cls.e_d, "strategy": "MACrossover",
               "params": {"short_window": 5, "long_window": 15}}
        cls.cfg = cfg
        cls.payload = engine.run_backtest(dict(cfg), cache=cls.cache).to_dict()
        qcfg = dict(cfg, dataset_id="NASDAQ:QQQ")
        cls.qqq_payload = engine.run_backtest(qcfg, cache=cls.cache).to_dict()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.store.close()
        cls.td.cleanup()

    def _rejected(self, rid: str, mutate, *, config=None, cache="default") -> None:
        bad = copy.deepcopy(self.payload)
        mutate(bad)
        before_runs = len(self.store.list_runs())
        before_refs = len(self.store.list_snapshot_refs())
        with self.assertRaises((PersistenceInvariantError, SnapshotIdentityMismatchError)):
            self.store.save_run(rid, config or dict(self.cfg), bad,
                                cache=self.cache if cache == "default" else cache)
        self.assertIsNone(self.store.get_run(rid))
        self.assertEqual(len(self.store.list_runs()), before_runs)
        self.assertEqual(len(self.store.list_snapshot_refs()), before_refs)

    def test_negative_matrix(self) -> None:
        P = lambda p: p["metadata"]["data_provenance"]  # noqa: E731
        cases = {
            "missing_provenance": lambda p: p["metadata"].pop("data_provenance"),
            "empty_provenance": lambda p: p["metadata"].__setitem__("data_provenance", {}),
            "missing_provider": lambda p: P(p).pop("provider"),
            "unknown_provider": lambda p: P(p).__setitem__("provider", "mystery"),
            "typo_provider": lambda p: P(p).__setitem__("provider", "tradingview_typo"),
            "canonical_tv_with_legacy_provider": lambda p: P(p).__setitem__("provider", "legacy_csv"),
            "legacy_unknown_provider": lambda p: P(p).__setitem__("provider", "legacy_unknown"),
            "resolved_instrument_contradiction": lambda p: P(p).__setitem__("canonical_symbol", "NASDAQ:QQQ"),
            "unpinned_bypass": lambda p: P(p).__setitem__("cache_status", "bypass"),
        }
        for i, (name, fn) in enumerate(cases.items()):
            with self.subTest(name):
                self._rejected(f"neg_{i}", fn)
        with self.subTest("missing_cache"):
            self._rejected("neg_nocache", lambda p: None, cache=None)

    def test_bare_symbol_with_legacy_provider_rejected(self) -> None:
        self._rejected(
            "neg_bare",
            lambda p: P_set(p, "provider", "legacy_csv"),
            config=dict(self.cfg, dataset_id="SPY"),
        )

    def test_legacy_identity_with_tradingview_provenance_rejected(self) -> None:
        self._rejected("neg_legacy_tv", lambda p: None, config=dict(self.cfg, dataset_id="LEGACY:SPY_5Y"))

    def test_snapshot_of_another_instrument_and_incompatible_version_rejected(self) -> None:
        qprov = self.qqq_payload["metadata"]["data_provenance"]

        def other_snapshot(p):
            pv = p["metadata"]["data_provenance"]
            pv["snapshot_sha256"] = qprov["snapshot_sha256"]
            pv["replay_manifest_id"] = qprov["replay_manifest_id"]

        self._rejected("neg_other_inst", other_snapshot)
        self._rejected("neg_version", lambda p: p["metadata"]["data_provenance"].__setitem__("dataset_version", 99))

    def test_valid_canonical_bare_alias_and_legacy_persist(self) -> None:
        self.store.save_run("ok_canon", dict(self.cfg), copy.deepcopy(self.payload), cache=self.cache)
        self.assertEqual(len(self.store.list_snapshot_refs("ok_canon")), 1)
        # legitimate bare alias verified through the canonical resolver
        self.store.save_run("ok_bare", dict(self.cfg, dataset_id="SPY"), copy.deepcopy(self.payload), cache=self.cache)
        self.assertEqual(self.store.get_run("ok_bare")["provider"], "tradingview")
        leg = engine.run_backtest({"dataset_id": "LEGACY:SPY_5Y", "strategy": "MACrossover"}).to_dict()
        self.store.save_run("ok_legacy", {"dataset_id": "LEGACY:SPY_5Y"}, leg)
        row = self.store.get_run("ok_legacy")
        self.assertEqual(row["provider"], "legacy_csv")
        self.assertEqual(self.store.list_snapshot_refs("ok_legacy"), [])

    def test_historical_legacy_unknown_still_readable_and_comparable(self) -> None:
        con = sqlite3.connect(str(self.store.db_path))
        try:
            for rid in ("hist_a", "hist_b"):
                con.execute(
                    "INSERT INTO runs (run_id, created_at, label, ticker, dataset_id, strategy, strategy_label, "
                    "effective_start, effective_end, simulated_days, config_json, metrics_json, metadata_json, "
                    "ml_summary_json, equity_series_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (rid, time.time(), rid, "SPY", "SPY", "MACrossover", "MA", "2024-01-02", "2024-03-01", 2,
                     json.dumps({"dataset_id": "SPY"}), json.dumps({"total_return": 0.1, "starting_capital": 100.0}),
                     json.dumps({"params": {}}), None,
                     json.dumps([{"date": "2024-01-02", "equity": 100.0, "drawdown": 0.0, "benchmark_equity": 100.0}])),
                )
            con.commit()
        finally:
            con.close()
        self.assertEqual(self.store.get_run("hist_a")["provider"], "legacy_unknown")
        cmp = self.store.get_runs_for_comparison(["hist_a", "hist_b"])
        self.assertEqual(len(cmp["runs"]), 2)

    def test_persistence_rejection_marks_job_failed_without_success_event(self) -> None:
        jm = BacktestJobManager(max_workers=1, history_store=self.store, cache=self.cache)
        try:
            real = engine.run_backtest

            def stripped(config, **kw):
                res = real(config, **kw)
                res.metadata.pop("data_provenance", None)
                return res

            before = len(self.store.list_runs())
            with patch("jobs.run_backtest", side_effect=stripped):
                jid = jm.submit(dict(self.cfg, save_to_history=True))
                for _ in range(200):
                    st = jm.get_job(jid)
                    if st["status"] in ("completed", "failed", "cancelled"):
                        break
                    time.sleep(0.05)
            self.assertEqual(st["status"], "failed")
            self.assertIsNone(self.store.get_run(jid))
            self.assertEqual(len(self.store.list_runs()), before)
            self.assertEqual(self.store.list_snapshot_refs(jid), [])
            with jm._lock:
                types = [e.get("type") for e in jm._jobs[jid].events]
            self.assertNotIn("complete", types)
            self.assertIn("error", types)
        finally:
            jm.shutdown(wait=True)

    def test_explicit_pin_contradictions_and_divergent_legacy_local_rejected(self) -> None:
        prov = self.payload["metadata"]["data_provenance"]
        qprov = self.qqq_payload["metadata"]["data_provenance"]
        sha = prov["snapshot_sha256"]
        mid = prov["replay_manifest_id"]
        ver = int(prov["dataset_version"])

        pin_cases = {
            "sha_other_instrument": dict(snapshot_sha256=qprov["snapshot_sha256"]),
            "sha_fabricated": dict(snapshot_sha256="a" * 64),
            "sha_empty": dict(snapshot_sha256=""),
            "sha_invalid_hex": dict(snapshot_sha256="not-a-sha"),
            "mid_other_instrument": dict(replay_manifest_id=qprov["replay_manifest_id"]),
            "mid_fabricated": dict(replay_manifest_id="b" * 64),
            "mid_empty": dict(replay_manifest_id=""),
            "mid_invalid_hex": dict(replay_manifest_id="not-a-mid"),
            "ver_mismatch": dict(expected_dataset_version=ver + 1),
            "ver_zero": dict(expected_dataset_version=0),
            "ver_negative": dict(expected_dataset_version=-1),
            "ver_bool_true": dict(expected_dataset_version=True),
            "ver_bool_false": dict(expected_dataset_version=False),
            "ver_float": dict(expected_dataset_version=float(ver)),
            "ver_str": dict(expected_dataset_version=str(ver)),
        }
        for name, extra in pin_cases.items():
            with self.subTest(name):
                self._rejected(f"neg_pin_{name}", lambda p: None, config=dict(self.cfg, **extra))

        leg = engine.run_backtest({"dataset_id": "LEGACY:SPY_5Y", "strategy": "MACrossover"}).to_dict()
        leg_pin_cases = {
            "legacy_sha_pin": dict(snapshot_sha256=sha),
            "legacy_mid_pin": dict(replay_manifest_id=mid),
            "legacy_ver_pin": dict(expected_dataset_version=1),
        }
        for name, extra in leg_pin_cases.items():
            with self.subTest(name):
                before_runs = len(self.store.list_runs())
                before_refs = len(self.store.list_snapshot_refs())
                with self.assertRaises(PersistenceInvariantError):
                    self.store.save_run(
                        f"neg_{name}",
                        {"dataset_id": "LEGACY:SPY_5Y", **extra},
                        copy.deepcopy(leg),
                    )
                self.assertIsNone(self.store.get_run(f"neg_{name}"))
                self.assertEqual(len(self.store.list_runs()), before_runs)
                self.assertEqual(len(self.store.list_snapshot_refs()), before_refs)

        # Divergent explicit LEGACY_CSV:AAPL request vs LEGACY_CSV:SPY result/provenance (same provider)
        def _make_local_legacy_payload(ds_id: str, prov_ds_id: str):
            p = copy.deepcopy(leg)
            p["metadata"]["dataset_id"] = ds_id
            p["metadata"]["data_provenance"] = {
                "provider": "legacy_csv_local",
                "dataset_id": prov_ds_id,
                "canonical_symbol": None,
                "snapshot_sha256": None,
                "replay_manifest_id": None,
            }
            return p

        divergent_cases = {
            "legacy_csv_meta_and_prov_diverge": (
                {"dataset_id": "LEGACY_CSV:AAPL"},
                _make_local_legacy_payload("LEGACY_CSV:SPY", "LEGACY_CSV:SPY"),
            ),
            "legacy_csv_prov_only_diverges": (
                {"dataset_id": "LEGACY_CSV:AAPL"},
                _make_local_legacy_payload("LEGACY_CSV:AAPL", "LEGACY_CSV:SPY"),
            ),
        }
        for name, (cfg_l, payload_l) in divergent_cases.items():
            with self.subTest(name):
                before_runs = len(self.store.list_runs())
                before_refs = len(self.store.list_snapshot_refs())
                with self.assertRaises(PersistenceInvariantError):
                    self.store.save_run(f"neg_{name}", cfg_l, payload_l)
                self.assertIsNone(self.store.get_run(f"neg_{name}"))
                self.assertEqual(len(self.store.list_runs()), before_runs)
                self.assertEqual(len(self.store.list_snapshot_refs()), before_refs)

    def test_valid_explicit_pinned_tv_and_matching_legacy_local_persist(self) -> None:
        prov = self.payload["metadata"]["data_provenance"]
        pinned_cfg = dict(
            self.cfg,
            snapshot_sha256=prov["snapshot_sha256"],
            replay_manifest_id=prov["replay_manifest_id"],
            expected_dataset_version=int(prov["dataset_version"]),
        )
        self.store.save_run("ok_pinned_tv", pinned_cfg, copy.deepcopy(self.payload), cache=self.cache)
        row = self.store.get_run("ok_pinned_tv")
        self.assertIsNotNone(row)
        self.assertEqual(row["provider"], "tradingview")
        self.assertEqual(row["snapshot_sha256"], prov["snapshot_sha256"])
        self.assertEqual(len(self.store.list_snapshot_refs("ok_pinned_tv")), 1)

        with tempfile.TemporaryDirectory(prefix="qb_leg_local_") as _leg_td:
            leg_dir = Path(_leg_td)
            idx_l = pd.date_range("2022-01-03", periods=60, freq="B", name="Date")
            cl_l = 100.0 + np.sin(np.arange(len(idx_l)))
            pd.DataFrame({"Open": cl_l, "High": cl_l + 1.0, "Low": cl_l - 1.0, "Close": cl_l, "Volume": 100_000.0}, index=idx_l).to_csv(leg_dir / "AAPL.csv")
            with patch.object(engine, "DATA_DIR", leg_dir):
                leg = engine.run_backtest({"dataset_id": "LEGACY_CSV:AAPL", "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}}).to_dict()
                self.store.save_run("ok_legacy_local", {"dataset_id": "LEGACY_CSV:AAPL", "params": {"short_window": 5, "long_window": 15}}, leg)
        lrow = self.store.get_run("ok_legacy_local")
        self.assertIsNotNone(lrow)
        self.assertEqual(lrow["provider"], "legacy_csv_local")
        self.assertEqual(self.store.list_snapshot_refs("ok_legacy_local"), [])


def P_set(p, key, value):
    p["metadata"]["data_provenance"][key] = value


# ─────────────────────────────────────────────────────────────────────────────
# P2-03: Durable & atomic TradingView snapshot persistence (17 scenarios)
# ─────────────────────────────────────────────────────────────────────────────


class TestP203AtomicSnapshotPersistence(unittest.TestCase):
    def _sample_tv_run(self):
        df = _make_df(70)
        s_d, e_d = _date_bounds(df)
        prov = _StubProvider({"AMEX:SPY": df})
        td = tempfile.TemporaryDirectory(prefix="qb_p203_")
        cache = MarketDataCache(cache_root=Path(td.name) / "tv_cache", provider=prov, clock_fn=_clock_for(df))
        store = RunHistoryStore(Path(td.name) / "runs.db")
        res = engine.run_backtest(
            {"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}},
            cache=cache,
        )
        return td, cache, store, res.to_dict(), s_d, e_d

    def test_all_17_persistence_invariants_and_atomicity(self) -> None:
        td, cache, store, payload, s_d, e_d = self._sample_tv_run()
        try:
            sha = payload["metadata"]["data_provenance"]["snapshot_sha256"]
            mid = payload["metadata"]["data_provenance"]["replay_manifest_id"]

            def _assert_rejected(rid: str, mod_fn, *, pass_cache=True) -> None:
                bad = copy.deepcopy(payload)
                mod_fn(bad)
                with self.assertRaises((PersistenceInvariantError, SnapshotIdentityMismatchError, Exception)):
                    store.save_run(rid, {"dataset_id": "AMEX:SPY"}, bad, cache=(cache if pass_cache else None))
                self.assertIsNone(store.get_run(rid))
                self.assertEqual(store.list_snapshot_refs(rid), [])

            _assert_rejected("r_no_sha", lambda p: p["metadata"]["data_provenance"].__setitem__("snapshot_sha256", None))
            _assert_rejected("r_no_mid", lambda p: p["metadata"]["data_provenance"].__setitem__("replay_manifest_id", None))
            _assert_rejected("r_no_ver", lambda p: p["metadata"]["data_provenance"].__setitem__("dataset_version", None))
            _assert_rejected("r_bad_ver", lambda p: p["metadata"]["data_provenance"].__setitem__("dataset_version", 0))
            _assert_rejected("r_bypass", lambda p: p["metadata"]["data_provenance"].__setitem__("cache_status", "bypass"))
            _assert_rejected("r_no_cache", lambda p: None, pass_cache=False)
            _assert_rejected("r_bad_sha", lambda p: p["metadata"]["data_provenance"].__setitem__("snapshot_sha256", "a" * 64))
            _assert_rejected("r_bad_mid", lambda p: p["metadata"]["data_provenance"].__setitem__("replay_manifest_id", "b" * 64))
            _assert_rejected("r_bad_lk", lambda p: p["metadata"]["data_provenance"].__setitem__("effective_adjustment", "splits"))
            _assert_rejected("r_wrong_ver", lambda p: p["metadata"]["data_provenance"].__setitem__("dataset_version", 99))
            _assert_rejected("r_no_sym", lambda p: p["metadata"]["data_provenance"].__setitem__("canonical_symbol", "SPY"))

            # Valid SHA reused by different fabricated manifest -> rejected
            _assert_rejected("r_reused_sha", lambda p: p["metadata"]["data_provenance"].__setitem__("replay_manifest_id", "c" * 64))

            # Missing snapshot file -> rejected
            snap_fp = cache.snapshots_dir / f"{sha}.parquet"
            bak_bytes = snap_fp.read_bytes()
            snap_fp.unlink()
            try:
                _assert_rejected("r_miss_file", lambda p: None)
            finally:
                snap_fp.write_bytes(bak_bytes)

            # Injected failures during metadata prep, after run insert, and after ref insert -> zero partial commits
            with self.assertRaises(RuntimeError):
                store.save_run("r_fail_meta", {"dataset_id": "AMEX:SPY"}, payload, cache=cache, _on_before_metadata_prep=lambda: (_ for _ in ()).throw(RuntimeError("meta boom")))
            self.assertIsNone(store.get_run("r_fail_meta"))
            with self.assertRaises(RuntimeError):
                store.save_run("r_fail_run", {"dataset_id": "AMEX:SPY"}, payload, cache=cache, _on_after_run_insert=lambda: (_ for _ in ()).throw(RuntimeError("run boom")))
            self.assertIsNone(store.get_run("r_fail_run"))
            self.assertEqual(store.list_snapshot_refs("r_fail_run"), [])
            with self.assertRaises(RuntimeError):
                store.save_run("r_fail_ref", {"dataset_id": "AMEX:SPY"}, payload, cache=cache, _on_after_ref_insert=lambda: (_ for _ in ()).throw(RuntimeError("ref boom")))
            self.assertIsNone(store.get_run("r_fail_ref"))
            self.assertEqual(store.list_snapshot_refs("r_fail_ref"), [])

            # Successful atomic save populates logical_key_json & dataset_version in ONE transaction + replays offline
            store.save_run("r_good", {"dataset_id": "AMEX:SPY"}, payload, cache=cache)
            refs = store.list_snapshot_refs("r_good")
            self.assertEqual(len(refs), 1)
            self.assertIsNotNone(refs[0]["logical_key_json"])
            lk = json.loads(refs[0]["logical_key_json"])
            self.assertEqual(lk["canonical_symbol"], "AMEX:SPY")
            self.assertEqual(refs[0]["dataset_version"], 1)

            rep = engine.run_backtest(
                {"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "cache_only": True, "snapshot_sha256": sha, "replay_manifest_id": mid, "params": {"short_window": 5, "long_window": 15}},
                cache=cache,
            )
            self.assertEqual(rep.metadata["data_provenance"]["served_from"], "manifest_replay")
            self.assertEqual(rep.metadata["data_provenance"]["snapshot_sha256"], sha)

            # Job persistence failure MUST mark job status == 'failed', never 'completed'
            jm = BacktestJobManager(max_workers=1, history_store=store, cache=cache)
            try:
                with patch.object(store, "save_run", side_effect=PersistenceInvariantError("forced save failure")):
                    jid = jm.submit({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "save_to_history": True})
                    st = {}
                    for _ in range(80):
                        st = jm.get_job(jid) or {}
                        if st.get("status") in ("completed", "failed", "cancelled"):
                            break
                        time.sleep(0.05)
                self.assertEqual(st.get("status"), "failed")
                self.assertIsNone(store.get_run(jid))
            finally:
                jm.shutdown(wait=True)
        finally:
            store.close()
            td.cleanup()


# ─────────────────────────────────────────────────────────────────────────────
# P2-09: Deterministic cancellation (7) & first-registration vs GC races (7)
# ─────────────────────────────────────────────────────────────────────────────


class TestP209DeterministicConcurrency(unittest.TestCase):
    """P2-09A: deterministic barrier GC sync (4 interleavings x 5) & real BacktestJobManager commit-cancel boundaries."""

    def _wait_terminal(self, jm: BacktestJobManager, jid: str, max_loops: int = 120) -> dict:
        st = {}
        for _ in range(max_loops):
            st = jm.get_job(jid) or {}
            if st.get("status") in ("completed", "failed", "cancelled"):
                return st
            time.sleep(0.025)
        self.fail(f"Job {jid} did not reach terminal state; last={st}")

    def _assert_no_contradictory_events(self, jm: BacktestJobManager, jid: str) -> list[str]:
        with jm._lock:
            types = [e.get("type") for e in jm._jobs[jid].events]
        self.assertFalse("complete" in types and "error" in types, f"Contradictory complete+error events: {types}")
        return types

    def test_real_job_manager_cancellation_and_commit_boundaries(self) -> None:
        df = _make_df(70)
        s_d, e_d = _date_bounds(df)
        prov = _StubProvider({"AMEX:SPY": df})
        with tempfile.TemporaryDirectory(prefix="qb_p209a_cancel_") as td:
            cache = MarketDataCache(cache_root=Path(td) / "tv_cache", provider=prov, clock_fn=_clock_for(df))
            store = RunHistoryStore(Path(td) / "runs.db")
            jm = BacktestJobManager(max_workers=1, history_store=store, cache=cache)
            try:
                base_cfg = {"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}}

                # 1 & 2. Queued cancel + Running cancel during provider acquisition
                hold = threading.Event()
                started = threading.Event()
                orig_get = cache.get_ohlcv

                def _gate_get(*a, **kw):
                    started.set()
                    hold.wait(timeout=5.0)
                    return orig_get(*a, **kw)

                with patch.object(cache, "get_ohlcv", side_effect=_gate_get):
                    j_run = jm.submit(dict(base_cfg))
                    self.assertTrue(started.wait(timeout=5.0))
                    j_q = jm.submit(dict(base_cfg))
                    ack_q = jm.cancel(j_q)
                    self.assertTrue(ack_q["cancel_accepted"])
                    self.assertEqual(ack_q["status"], "cancelled")
                    ack_r = jm.cancel(j_run)
                    self.assertTrue(ack_r["cancel_accepted"])
                    hold.set()
                    for jid in (j_run, j_q):
                        st = self._wait_terminal(jm, jid)
                        self.assertEqual(st["status"], "cancelled")
                        self.assertIsNone(store.get_run(jid))
                        self.assertEqual(store.list_snapshot_refs(jid), [])
                        self._assert_no_contradictory_events(jm, jid)

                # 3. Cancel after computation, before persistence (via save_run hook)
                # 4. Cancel during metadata prep
                # 5. Cancel immediately before SQLite COMMIT (after ref insert!)
                for mode in ("after_compute_before_save", "during_meta_prep", "before_commit"):
                    with self.subTest(mode=mode):
                        entered = threading.Event()
                        proceed = threading.Event()
                        orig_save = store.save_run
                        cancel_ack: dict = {}

                        def _wrapped_save(run_id, *a, **kw):
                            if mode == "after_compute_before_save":
                                entered.set()
                                proceed.wait(timeout=5.0)
                            elif mode == "during_meta_prep":
                                kw["_on_before_metadata_prep"] = lambda: (entered.set(), proceed.wait(timeout=5.0))
                            elif mode == "before_commit":
                                kw["_on_after_ref_insert"] = lambda: (entered.set(), proceed.wait(timeout=5.0))
                            return orig_save(run_id, *a, **kw)

                        with patch.object(store, "save_run", side_effect=_wrapped_save):
                            jid = jm.submit(dict(base_cfg))
                            self.assertTrue(entered.wait(timeout=5.0))
                            cancel_ack.update(jm.cancel(jid))
                            proceed.set()
                            st = self._wait_terminal(jm, jid)
                        self.assertTrue(cancel_ack["cancel_accepted"])
                        self.assertEqual(st["status"], "cancelled")
                        self.assertIsNone(store.get_run(jid))
                        self.assertEqual(store.list_snapshot_refs(jid), [])
                        types = self._assert_no_contradictory_events(jm, jid)
                        self.assertIn("error", types)

                # 6. Cancel AFTER already committed result -> cancel_accepted=False, committed row & ref preserved!
                j_done = jm.submit(dict(base_cfg))
                st_done = self._wait_terminal(jm, j_done)
                self.assertEqual(st_done["status"], "completed")
                late_ack = jm.cancel(j_done)
                self.assertFalse(late_ack["cancel_accepted"])
                self.assertEqual(late_ack["status"], "completed")
                self.assertIsNotNone(store.get_run(j_done))
                self.assertEqual(len(store.list_snapshot_refs(j_done)), 1)
                types_done = self._assert_no_contradictory_events(jm, j_done)
                self.assertIn("complete", types_done)

                # 7. Cancel racing COMMIT (commit_lock held during COMMIT -> late cancel returns cancel_accepted=False!)
                committed_ev = threading.Event()
                orig_save2 = store.save_run
                race_ack: dict = {}

                def _save_notify_after_commit(run_id, *a, **kw):
                    orig_on_c = kw.get("on_committed")
                    def _on_c():
                        if orig_on_c is not None:
                            orig_on_c()
                        committed_ev.set()
                    kw["on_committed"] = _on_c
                    return orig_save2(run_id, *a, **kw)

                with patch.object(store, "save_run", side_effect=_save_notify_after_commit):
                    j_rc = jm.submit(dict(base_cfg))
                    self.assertTrue(committed_ev.wait(timeout=5.0))
                    race_ack.update(jm.cancel(j_rc))
                    st_rc = self._wait_terminal(jm, j_rc)
                self.assertFalse(race_ack["cancel_accepted"], "Cancel after COMMIT must NOT be accepted!")
                self.assertEqual(st_rc["status"], "completed")
                self.assertIsNotNone(store.get_run(j_rc))
                self.assertEqual(len(store.list_snapshot_refs(j_rc)), 1)
                self._assert_no_contradictory_events(jm, j_rc)

                # 8. Provider failure -> failed, 0 rows, 0 refs
                with patch.object(cache, "get_ohlcv", side_effect=ProviderConnectionError("net down")):
                    jf = jm.submit(dict(base_cfg))
                    stf = self._wait_terminal(jm, jf)
                self.assertEqual(stf["status"], "failed")
                self.assertIsNone(store.get_run(jf))
                self.assertEqual(store.list_snapshot_refs(jf), [])
                self._assert_no_contradictory_events(jm, jf)

                # 9. Persistence failure (PersistenceInvariantError) -> failed (never masked as cancelled!)
                with patch.object(store, "save_run", side_effect=PersistenceInvariantError("bad prov")):
                    jp = jm.submit(dict(base_cfg))
                    stp = self._wait_terminal(jm, jp)
                self.assertEqual(stp["status"], "failed")
                self.assertIsNone(store.get_run(jp))
                self.assertEqual(store.list_snapshot_refs(jp), [])
                self._assert_no_contradictory_events(jm, jp)
            finally:
                jm.shutdown(wait=True)
                store.close()

    def test_first_registration_vs_gc_interleavings(self) -> None:
        s_d, e_d = _date_bounds(_make_df(70, base=100.0))
        gc_lock_rel = Path("locks") / "_snapshots_gc.lock"

        def _make_eligible_snapshot(cache_root: Path, store: RunHistoryStore, base0: float):
            df0 = _make_df(70, base=base0)
            prov = _StubProvider({"AMEX:SPY": df0})
            cbox = [dt.datetime.fromisoformat(f"{e_d}T23:00:00+00:00")]
            cache = MarketDataCache(cache_root=cache_root, provider=prov, clock_fn=lambda: cbox[0])
            res = engine.run_backtest({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover"}, cache=cache)
            payload = res.to_dict()
            sha = payload["metadata"]["data_provenance"]["snapshot_sha256"]
            snap_fp = cache.snapshots_dir / f"{sha}.parquet"
            # Advance v1 -> v2 -> v3 so v1 leaves both active and prior_unrevised_snapshot_sha256
            prov.frames["AMEX:SPY"] = _make_df(70, base=base0 + 150.0)
            cbox[0] = cbox[0] + dt.timedelta(seconds=30)
            cache.get_ohlcv("AMEX:SPY", start_date=s_d, end_date=e_d, force_refresh=True)
            prov.frames["AMEX:SPY"] = _make_df(70, base=base0 + 230.0)
            cbox[0] = cbox[0] + dt.timedelta(seconds=30)
            cache.get_ohlcv("AMEX:SPY", start_date=s_d, end_date=e_d, force_refresh=True)
            cbox[0] = max(cbox[0], dt.datetime.fromtimestamp(snap_fp.stat().st_mtime + 3600.0, tz=UTC))
            self.assertEqual(store.list_snapshot_refs(), [])
            self.assertTrue(snap_fp.exists())
            return cache, payload, sha, snap_fp, cbox

        for it in range(5):
            with tempfile.TemporaryDirectory(prefix=f"qb_p209a_gc_{it}_") as td:
                root = Path(td)
                store = RunHistoryStore(root / "runs.db")
                try:
                    # Interleaving A: Reg holds LOCK_SH first; GC hits _on_before_gc_lock & PHYSICALLY BLOCKS
                    # until LOCK_SH is released (proven via non-blocking flock probe!).
                    cache, payload, sha, snap_fp, cbox = _make_eligible_snapshot(root / "cA", store, 100.0 + it)
                    reg_holding_sh = threading.Event()
                    gc_about_to_lock = threading.Event()
                    gc_acquired_ex = threading.Event()
                    allow_commit = threading.Event()
                    reg_err: list = []

                    def _reg_a():
                        try:
                            store.save_run(
                                "r_first",
                                {"dataset_id": "AMEX:SPY"},
                                payload,
                                cache=cache,
                                _on_after_run_insert=lambda: (reg_holding_sh.set(), allow_commit.wait(timeout=5.0)),
                            )
                        except Exception as exc:
                            reg_err.append(exc)

                    def _gc_a():
                        gc_out = cache.prune_unreferenced_snapshots(
                            store,
                            keep_latest_per_key=0,
                            max_age_days=0.0,
                            _on_before_gc_lock=gc_about_to_lock.set,
                            _on_after_gc_lock=gc_acquired_ex.set,
                        )
                        return gc_out

                    t1 = threading.Thread(target=_reg_a)
                    t1.start()
                    self.assertTrue(reg_holding_sh.wait(timeout=5.0))
                    # Physically prove _snapshots_gc.lock is held LOCK_SH (non-blocking LOCK_EX MUST raise BlockingIOError!)
                    probe_fh = (cache.cache_root / gc_lock_rel).open("a+")
                    try:
                        with self.assertRaises(BlockingIOError):
                            fcntl.flock(probe_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    finally:
                        probe_fh.close()
                    t2 = threading.Thread(target=_gc_a)
                    t2.start()
                    self.assertTrue(gc_about_to_lock.wait(timeout=5.0))
                    # While registration holds LOCK_SH, GC MUST NOT acquire LOCK_EX!
                    self.assertFalse(gc_acquired_ex.wait(timeout=0.08), "GC bypassed registration's LOCK_SH!")
                    allow_commit.set()
                    t1.join(timeout=10)
                    t2.join(timeout=10)
                    self.assertTrue(gc_acquired_ex.is_set())
                    self.assertEqual(reg_err, [])
                    self.assertFalse(t1.is_alive() or t2.is_alive())
                    self.assertTrue(snap_fp.exists(), "GC deleted newly registered first reference!")
                    self.assertEqual(len(store.list_snapshot_refs("r_first")), 1)

                    # Interleaving B: Final reference deleted -> GC collects v1; late reg fails cleanly
                    store.delete_run("r_first")
                    self.assertEqual(store.list_snapshot_refs(), [])
                    cache.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                    self.assertFalse(snap_fp.exists())
                    with self.assertRaises(Exception):
                        store.save_run("r_too_late", {"dataset_id": "AMEX:SPY"}, payload, cache=cache)
                    self.assertIsNone(store.get_run("r_too_late"))
                    self.assertEqual(store.list_snapshot_refs("r_too_late"), [])

                    # Interleaving C: GC acquires LOCK_EX FIRST -> reg blocks until GC finishes deleting -> reg fails cleanly
                    cache_c, payload_c, _sha_c, snap_c, _ = _make_eligible_snapshot(root / "cC", store, 500.0 + it)
                    gc_holding_ex = threading.Event()
                    allow_gc_finish = threading.Event()
                    reg_c_err: list = []

                    def _gc_first():
                        cache_c.prune_unreferenced_snapshots(
                            store,
                            keep_latest_per_key=0,
                            max_age_days=0.0,
                            _on_after_gc_lock=lambda: (gc_holding_ex.set(), allow_gc_finish.wait(timeout=5.0)),
                        )

                    def _reg_blocked():
                        try:
                            store.save_run("r_after_gc", {"dataset_id": "AMEX:SPY"}, payload_c, cache=cache_c)
                        except Exception as exc:
                            reg_c_err.append(exc)

                    tg = threading.Thread(target=_gc_first)
                    tg.start()
                    self.assertTrue(gc_holding_ex.wait(timeout=5.0))
                    # Physically prove LOCK_EX is held (non-blocking LOCK_SH MUST raise BlockingIOError!)
                    probe_sh = (cache_c.cache_root / gc_lock_rel).open("a+")
                    try:
                        with self.assertRaises(BlockingIOError):
                            fcntl.flock(probe_sh.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
                    finally:
                        probe_sh.close()
                    tr = threading.Thread(target=_reg_blocked)
                    tr.start()
                    allow_gc_finish.set()
                    tg.join(timeout=10)
                    tr.join(timeout=10)
                    self.assertFalse(tg.is_alive() or tr.is_alive())
                    self.assertFalse(snap_c.exists())
                    self.assertEqual(len(reg_c_err), 1)
                    self.assertIsNone(store.get_run("r_after_gc"))
                    self.assertEqual(store.list_snapshot_refs("r_after_gc"), [])

                    # Interleaving D: Failed first registration leaves 0 refs -> GC deletes unreferenced snapshot
                    cache_d, payload_d, _sha_d, snap_d, _ = _make_eligible_snapshot(root / "cD", store, 800.0 + it)
                    with self.assertRaises(RuntimeError):
                        store.save_run(
                            "r_fail_d",
                            {"dataset_id": "AMEX:SPY"},
                            payload_d,
                            cache=cache_d,
                            _on_after_ref_insert=lambda: (_ for _ in ()).throw(RuntimeError("abort before commit")),
                        )
                    self.assertEqual(store.list_snapshot_refs("r_fail_d"), [])
                    gc_d = cache_d.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                    self.assertFalse(snap_d.exists(), f"Failed reg snapshot should be pruned; gc={gc_d}")
                finally:
                    store.close()


# ─────────────────────────────────────────────────────────────────────────────
# P2-10: Failure-safe offline SQLite restoration (15 disposable-DB scenarios)
# ─────────────────────────────────────────────────────────────────────────────


class TestP210FailureSafeSQLiteRestore(unittest.TestCase):
    """P2-10A/B/C: continuous EXCLUSIVE locking, genuine uncheckpointed WAL, SIGKILL crash recovery (20 scenarios)."""

    @staticmethod
    def _create_genuine_uncheckpointed_wal_db(db_path: Path, base_ids: list[str], wal_only_id: str) -> None:
        """Creates an OFFLINE WAL database where ``wal_only_id`` exists ONLY in ``-wal``, NOT main DB."""
        staging = db_path.parent / f".stage_{db_path.name}"
        w = sqlite3.connect(str(staging), isolation_level=None)
        w.execute("PRAGMA journal_mode=WAL")
        w.execute("PRAGMA wal_autocheckpoint=0")
        w.execute(
            """CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY, created_at REAL NOT NULL, label TEXT NOT NULL,
                ticker TEXT NOT NULL, dataset_id TEXT NOT NULL, strategy TEXT NOT NULL,
                strategy_label TEXT NOT NULL, effective_start TEXT NOT NULL, effective_end TEXT NOT NULL,
                simulated_days INTEGER NOT NULL, config_json TEXT NOT NULL, metrics_json TEXT NOT NULL,
                metadata_json TEXT NOT NULL, ml_summary_json TEXT, equity_series_json TEXT NOT NULL
            )"""
        )
        w.execute("BEGIN IMMEDIATE")
        for i, rid in enumerate(base_ids):
            w.execute(
                "INSERT INTO runs VALUES (?, ?, ?, 'SPY', 'SPY', 'MACrossover', 'MA', '2024-01-02', '2024-03-01', 40, '{}', '{}', '{}', NULL, '[]')",
                (rid, float(1000 + i), f"Run {rid}"),
            )
        w.execute("COMMIT")
        w.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        w.execute("BEGIN IMMEDIATE")
        w.execute(
            "INSERT INTO runs VALUES (?, 2500.0, 'WAL-ONLY', 'SPY', 'SPY', 'MACrossover', 'MA', '2024-01-02', '2024-03-01', 40, '{}', '{}', '{}', NULL, '[]')",
            (wal_only_id,),
        )
        w.execute("COMMIT")
        # Copy main DB + non-empty -wal BEFORE closing writer (simulates offline uncheckpointed WAL!)
        db_path.write_bytes(staging.read_bytes())
        Path(f"{db_path}-wal").write_bytes(Path(f"{staging}-wal").read_bytes())
        w.close()
        for suf in ("", "-wal", "-shm"):
            p = Path(f"{staging}{suf}")
            if p.exists():
                p.unlink()

    def _prove_wal_precondition_on_copies(self, db_path: Path, expected_base: set[str], wal_only_id: str) -> None:
        wal_p = Path(f"{db_path}-wal")
        self.assertTrue(wal_p.exists() and wal_p.stat().st_size > 0, "Expected non-empty -wal file")
        with tempfile.TemporaryDirectory(prefix="qb_wal_chk_") as td:
            main_only = Path(td) / "main_only.db"
            main_only.write_bytes(db_path.read_bytes())
            c_m = sqlite3.connect(f"file:{main_only}?mode=ro", uri=True)
            try:
                m_rows = {r[0] for r in c_m.execute("SELECT run_id FROM runs").fetchall()}
            finally:
                c_m.close()
            self.assertEqual(m_rows, expected_base, "Main DB already contained WAL-only record!")
            self.assertNotIn(wal_only_id, m_rows)

            wal_copy = Path(td) / "wal_copy.db"
            wal_copy.write_bytes(db_path.read_bytes())
            Path(f"{wal_copy}-wal").write_bytes(wal_p.read_bytes())
            c_w = sqlite3.connect(str(wal_copy))
            try:
                w_rows = {r[0] for r in c_w.execute("SELECT run_id FROM runs").fetchall()}
            finally:
                c_w.close()
            self.assertEqual(w_rows, expected_base | {wal_only_id})

    def test_p210a_late_writer_after_rollback_capture_is_blocked_no_write_loss(self) -> None:
        """Permanent regression test for the auditor-reproduced committed-write-loss bug."""
        with tempfile.TemporaryDirectory(prefix="qb_p210a_") as td:
            root = Path(td)
            bak = root / "backup.bak"
            _create_sample_db(bak, ["bak_1"])
            tgt = root / "target.db"
            _create_sample_db(tgt, ["target"])
            late_writer_result: dict[str, str] = {}

            def _hook(stage: str, ctx: dict) -> None:
                if stage == "after_rollback_capture":
                    # External SQLite writer attempts to commit a late record during the critical interval
                    w = sqlite3.connect(str(tgt), isolation_level=None, timeout=0.05)
                    try:
                        w.execute("PRAGMA busy_timeout=50")
                        w.execute("BEGIN IMMEDIATE")
                        w.execute("INSERT INTO runs VALUES ('committed_late', 9999.0, 'Late', 'SPY', 'SPY', 'MA', 'MA', '2024-01-02', '2024-03-01', 40, '{}', '{}', '{}', NULL, '[]')")
                        w.execute("COMMIT")
                        late_writer_result["outcome"] = "COMMITTED"
                    except sqlite3.OperationalError as exc:
                        late_writer_result["outcome"] = f"BLOCKED:{exc}"
                    finally:
                        w.close()
                elif stage == "during_replace":
                    raise RuntimeError("Injected failure during replace")

            with self.assertRaises(RuntimeError):
                restore_from_backup(bak, tgt, _hook=_hook)
            self.assertTrue(
                late_writer_result.get("outcome", "").startswith("BLOCKED:"),
                f"External writer MUST be blocked by continuous EXCLUSIVE lock; got {late_writer_result}",
            )
            self.assertEqual(_run_ids_ro(tgt), {"target"})
            self.assertFalse(_restore_state_path(tgt).exists())

    def test_p210b_genuine_uncheckpointed_wal_preserved_across_all_failure_stages(self) -> None:
        with tempfile.TemporaryDirectory(prefix="qb_p210b_") as td:
            root = Path(td)
            bak = root / "good.bak"
            _create_sample_db(bak, ["bak_1", "bak_2"])
            stages = (
                "after_lock", "after_backup_read", "after_tmp_create", "after_backup_exec",
                "after_candidate_integrity", "before_rollback_capture", "after_rollback_capture",
                "before_replace", "during_replace", "after_sidecar_cleanup", "after_replace",
                "before_rollback_cleanup",
            )
            for stage in stages:
                with self.subTest(stage=stage):
                    tgt = root / f"wal_{stage}.db"
                    self._create_genuine_uncheckpointed_wal_db(tgt, ["orig_1"], "wal_only_2")
                    # Prove precondition BEFORE invoking restore!
                    self._prove_wal_precondition_on_copies(tgt, {"orig_1"}, "wal_only_2")

                    def _inject(st, ctx, target_st=stage):
                        if st == target_st:
                            raise RuntimeError(f"Injected failure at {st}")

                    with self.assertRaises(RuntimeError):
                        restore_from_backup(bak, tgt, _hook=_inject)
                    self.assertEqual(_run_ids_ro(tgt), {"orig_1", "wal_only_2"}, f"WAL record lost at {stage}")

    def test_p210c_real_sigkill_interruption_and_idempotent_recovery(self) -> None:
        kill_stages = (
            "before_rollback_capture",
            "after_rollback_capture",
            "after_candidate_integrity",
            "before_replace",
            "during_replace",
            "after_sidecar_cleanup",
            "after_replace",
            "before_rollback_cleanup",
        )
        with tempfile.TemporaryDirectory(prefix="qb_p210c_") as td:
            root = Path(td)
            bak = root / "good.bak"
            _create_sample_db(bak, ["bak_1", "bak_2"])
            child_code = (
                "import os, signal, sys; from pathlib import Path; "
                f"sys.path.insert(0, {str(WEB_BACKEND_DIR)!r}); "
                "from history import restore_from_backup; "
                "bp, tp, stg = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]; "
                "restore_from_backup(bp, tp, _hook=lambda s, c: os.kill(os.getpid(), signal.SIGKILL) if s == stg else None)"
            )
            for stage in kill_stages:
                with self.subTest(stage=stage):
                    tgt = root / f"kill_{stage}.db"
                    self._create_genuine_uncheckpointed_wal_db(tgt, ["orig_1"], "wal_only_2")
                    self._prove_wal_precondition_on_copies(tgt, {"orig_1"}, "wal_only_2")
                    proc = subprocess.run([sys.executable, "-c", child_code, str(bak), str(tgt), stage], capture_output=True, text=True, timeout=30)
                    self.assertNotEqual(proc.returncode, 0, f"Child should have died via SIGKILL at {stage}")

                    # Fresh process recovery
                    rec_out = recover_interrupted_restore(tgt)
                    self.assertFalse(_restore_state_path(tgt).exists())
                    # Idempotent repeat
                    rep_out = recover_interrupted_restore(tgt)
                    self.assertEqual(rep_out["status"], "clean")

                    got = _run_ids_ro(tgt)
                    if stage == "before_rollback_cleanup":
                        self.assertEqual(rec_out["status"], "recovered_forward")
                        self.assertEqual(got, {"bak_1", "bak_2"})
                    else:
                        self.assertIn(rec_out["status"], ("recovered_rollback", "recovered_pre_replace"))
                        self.assertEqual(got, {"orig_1", "wal_only_2"}, f"Original WAL record lost after SIGKILL at {stage}")
                    # Verify clean integrity & zero leftover sidecars/rollback files
                    chk_meta, _ = _inspect_sqlite_digest_ro(tgt, f"recovered_{stage}")
                    self.assertIn("runs", chk_meta["tables"])
                    self.assertEqual(list(root.glob(f".{tgt.name}.rollback.*.bak")), [])
                    self.assertEqual(list(root.glob(f".{tgt.name}.restore.*.tmp")), [])

    def test_all_remaining_restore_matrix_scenarios(self) -> None:
        with tempfile.TemporaryDirectory(prefix="qb_p210m_") as td:
            root = Path(td)
            bak = root / "good.bak"
            _create_sample_db(bak, ["bak_1", "bak_2"])

            # Empty destination & overwrite existing
            empty_dest = root / "empty.db"
            out = restore_from_backup(bak, empty_dest)
            self.assertEqual(out["status"], "restored")
            self.assertEqual(_run_ids_ro(empty_dest), {"bak_1", "bak_2"})
            over = root / "over.db"
            _create_sample_db(over, ["old_1"])
            restore_from_backup(bak, over)
            self.assertEqual(_run_ids_ro(over), {"bak_1", "bak_2"})

            # Corrupt backup & missing backup
            corrupt = root / "corrupt.bak"
            corrupt.write_bytes(b"NOT A SQLITE DB" * 20)
            tgt_c = root / "tgt_c.db"
            _create_sample_db(tgt_c, ["keep_me"])
            with self.assertRaises((RuntimeError, sqlite3.DatabaseError)):
                restore_from_backup(corrupt, tgt_c)
            self.assertEqual(_run_ids_ro(tgt_c), {"keep_me"})
            with self.assertRaises(FileNotFoundError):
                restore_from_backup(root / "missing.bak", tgt_c)

            # Incompatible source schema (missing required base column)
            bad_schema = root / "bad_schema.bak"
            c_bs = sqlite3.connect(str(bad_schema))
            c_bs.execute("CREATE TABLE runs (run_id TEXT PRIMARY KEY)")
            c_bs.execute("INSERT INTO runs VALUES ('x')")
            c_bs.commit()
            c_bs.close()
            with self.assertRaises(RuntimeError):
                restore_from_backup(bad_schema, tgt_c)
            self.assertEqual(_run_ids_ro(tgt_c), {"keep_me"})

            # Equal row count but different content produces different logical digest & fails parity check
            bak_same_cnt = root / "same_cnt_diff_content.bak"
            _create_sample_db(bak_same_cnt, ["bak_1", "bak_DIFFERENT"])
            _, dig_a = _inspect_sqlite_digest_ro(bak, "a")
            _, dig_b = _inspect_sqlite_digest_ro(bak_same_cnt, "b")
            self.assertNotEqual(dig_a, dig_b)

            # Active reader blocks restore
            rd = sqlite3.connect(str(tgt_c), isolation_level=None)
            rd.execute("BEGIN DEFERRED")
            rd.execute("SELECT * FROM runs").fetchall()
            try:
                with self.assertRaises(RuntimeError):
                    restore_from_backup(bak, tgt_c)
            finally:
                rd.execute("ROLLBACK")
                rd.close()
            self.assertEqual(_run_ids_ro(tgt_c), {"keep_me"})

            # Active writer blocks restore
            wr = sqlite3.connect(str(tgt_c), isolation_level=None)
            wr.execute("BEGIN EXCLUSIVE")
            try:
                with self.assertRaises(RuntimeError):
                    restore_from_backup(bak, tgt_c)
            finally:
                wr.execute("ROLLBACK")
                wr.close()
            self.assertEqual(_run_ids_ro(tgt_c), {"keep_me"})

            # Concurrent restore lock contention rejected
            locks_d = tgt_c.parent / "locks"
            locks_d.mkdir(parents=True, exist_ok=True)
            lf = (locks_d / "db_migration.lock").open("a+")
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                with self.assertRaises(RuntimeError):
                    restore_from_backup(bak, tgt_c)
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)
                lf.close()

            # Sidecar cleanup failure triggers automatic rollback preserving target!
            tgt_sc = root / "tgt_sc.db"
            self._create_genuine_uncheckpointed_wal_db(tgt_sc, ["orig_1"], "wal_only_2")
            def _fail_unlink(p: Path) -> None:
                raise OSError(13, "simulated sidecar unlink EACCES")
            # Force a fake sidecar file right before cleanup hook runs
            def _drop_sidecar(st, ctx):
                if st == "during_replace":
                    Path(f"{tgt_sc}-wal").write_bytes(b"stale-wal")
            with self.assertRaises(RuntimeError):
                restore_from_backup(bak, tgt_sc, _hook=_drop_sidecar, _unlink_sidecar_fn=_fail_unlink)
            self.assertEqual(_run_ids_ro(tgt_sc), {"orig_1", "wal_only_2"})

            # Refuses new restore while unresolved interrupted state exists
            st_p = _restore_state_path(tgt_c)
            st_p.write_text(json.dumps({"state": "rollback_captured"}), encoding="utf-8")
            try:
                with self.assertRaises(RuntimeError):
                    restore_from_backup(bak, tgt_c)
            finally:
                st_p.unlink()

    def test_p210d_late_writer_blocked_and_inode_preserved_across_all_critical_stages(self) -> None:
        """P2-10D: Connection.backup keeps inode unchanged and blocks late writers across replace/cleanup/verify/rollback."""
        critical_stages = (
            "after_rollback_capture",
            "before_replace",
            "during_replace",
            "after_sidecar_cleanup",
            "after_replace",
            "before_rollback_cleanup",
        )
        with tempfile.TemporaryDirectory(prefix="qb_p210d_lock_") as td:
            root = Path(td)
            bak = root / "backup.bak"
            _create_sample_db(bak, ["bak_1", "bak_2"])

            def _try_late_writer(db_p: Path) -> str:
                w = sqlite3.connect(str(db_p), isolation_level=None, timeout=0.05)
                try:
                    w.execute("PRAGMA busy_timeout=50")
                    w.execute("BEGIN IMMEDIATE")
                    w.execute(
                        "INSERT INTO runs VALUES ('late_row', 9999.0, 'Late', 'SPY', 'SPY', 'MA', 'MA', "
                        "'2024-01-02', '2024-03-01', 40, '{}', '{}', '{}', NULL, '[]')"
                    )
                    w.execute("COMMIT")
                    return "COMMITTED"
                except sqlite3.OperationalError as exc:
                    return f"BLOCKED:{exc}"
                finally:
                    w.close()

            def _try_independent_ro(db_p: Path) -> str:
                r = sqlite3.connect(f"file:{db_p}?mode=ro", uri=True, timeout=0.05)
                try:
                    r.execute("PRAGMA busy_timeout=50")
                    r.execute("SELECT run_id FROM runs").fetchall()
                    return "READ_OK"
                except sqlite3.OperationalError as exc:
                    return f"BLOCKED:{exc}"
                finally:
                    r.close()

            # Success path: verify inode unchanged and late writers + independent opens blocked at every critical stage
            tgt_ok = root / "ok.db"
            self._create_genuine_uncheckpointed_wal_db(tgt_ok, ["orig_1"], "wal_only_2")
            ino_before = tgt_ok.stat().st_ino
            writer_outcomes: dict[str, str] = {}
            ro_outcomes: dict[str, str] = {}
            inodes_seen: dict[str, int] = {}

            def _probe_ok(stage: str, ctx: dict) -> None:
                if stage in critical_stages:
                    inodes_seen[stage] = tgt_ok.stat().st_ino
                    # A same-process SQLite handle can see a lock that the kernel already dropped.
                    child = subprocess.run(
                        [sys.executable, "-c", "import sqlite3,sys; "
                         "db=sqlite3.connect(sys.argv[1],timeout=.05); "
                         "db.execute('BEGIN IMMEDIATE'); db.execute('CREATE TABLE late(id)'); db.commit()",
                         str(tgt_ok)], capture_output=True, text=True, timeout=5,
                    )
                    self.assertIn("database is locked", child.stderr, stage)
                    writer_outcomes[stage] = _try_late_writer(tgt_ok)
                    if stage in ("during_replace", "after_sidecar_cleanup"):
                        ro_outcomes[stage] = _try_independent_ro(tgt_ok)

            out = restore_from_backup(bak, tgt_ok, _hook=_probe_ok)
            self.assertEqual(out["status"], "restored")
            self.assertEqual(tgt_ok.stat().st_ino, ino_before, "Restore MUST preserve destination inode")
            for st in critical_stages:
                self.assertEqual(inodes_seen.get(st), ino_before, f"Inode changed at {st}")
                self.assertTrue(
                    writer_outcomes.get(st, "").startswith("BLOCKED:"),
                    f"Late writer was NOT blocked at {st}: {writer_outcomes.get(st)}",
                )
            for st in ("during_replace", "after_sidecar_cleanup"):
                self.assertTrue(
                    ro_outcomes.get(st, "").startswith("BLOCKED:"),
                    f"Independent RO open was NOT blocked under EXCLUSIVE lock at {st}: {ro_outcomes.get(st)}",
                )
            self.assertEqual(_run_ids_ro(tgt_ok), {"bak_1", "bak_2"})

            # Failure/rollback path: inject exception at each critical stage after late-writer attempt
            for fail_stage in critical_stages:
                with self.subTest(fail_stage=fail_stage):
                    tgt_f = root / f"fail_{fail_stage}.db"
                    self._create_genuine_uncheckpointed_wal_db(tgt_f, ["orig_1"], "wal_only_2")
                    ino_f = tgt_f.stat().st_ino
                    res: dict[str, str] = {}

                    def _fail_hook(stage: str, ctx: dict, target_st=fail_stage) -> None:
                        if stage == target_st:
                            res["writer"] = _try_late_writer(tgt_f)
                            raise RuntimeError(f"Injected failure at {stage}")

                    with self.assertRaises(RuntimeError):
                        restore_from_backup(bak, tgt_f, _hook=_fail_hook)
                    self.assertTrue(
                        res.get("writer", "").startswith("BLOCKED:"),
                        f"Late writer committed at {fail_stage}: {res}",
                    )
                    self.assertEqual(tgt_f.stat().st_ino, ino_f, f"Rollback changed inode at {fail_stage}")
                    self.assertEqual(_run_ids_ro(tgt_f), {"orig_1", "wal_only_2"})
                    self.assertFalse(_restore_state_path(tgt_f).exists())

    def test_p210d_recovery_blocks_late_writer_and_fails_closed_on_diverged_target_and_wal(self) -> None:
        """P2-10D: Recovery locks target first and never overwrites diverged data or unlinks live WAL."""
        with tempfile.TemporaryDirectory(prefix="qb_p210d_rec_") as td:
            root = Path(td)
            bak = root / "backup.bak"
            _create_sample_db(bak, ["bak_1", "bak_2"])
            _, bak_digest = _inspect_sqlite_digest_ro(bak, "bak")

            # 1) Diverged target with genuine uncheckpointed WAL committed between crash and recovery -> fail closed!
            tgt_div = root / "diverged.db"
            self._create_genuine_uncheckpointed_wal_db(tgt_div, ["orig_1"], "between_crash_and_recovery")
            self._prove_wal_precondition_on_copies(tgt_div, {"orig_1"}, "between_crash_and_recovery")
            rb_div = root / ".diverged.db.rollback.1.bak"
            _create_sample_db(rb_div, ["orig_1"])
            _, orig_digest = _inspect_sqlite_digest_ro(rb_div, "orig")
            st_div = _restore_state_path(tgt_div)
            st_div.write_text(
                json.dumps(
                    {
                        "state": "replacing",
                        "target_path": str(tgt_div),
                        "backup_path": str(bak),
                        "tmp_candidate": None,
                        "rollback_bundle": str(rb_div),
                        "backup_digest": bak_digest,
                        "rollback_digest": orig_digest,
                    }
                ),
                encoding="utf-8",
            )
            from unittest import mock as _mock
            with _mock.patch("history._strict_unlink_sidecars") as mock_unlink:
                with self.assertRaises(RuntimeError):
                    recover_interrupted_restore(tgt_div)
                mock_unlink.assert_not_called()
            self.assertTrue(st_div.exists(), "State journal MUST be preserved when target diverges")
            self.assertTrue(rb_div.exists(), "Rollback bundle MUST be preserved when target diverges")
            self.assertEqual(_run_ids_ro(tgt_div), {"orig_1", "between_crash_and_recovery"})

            # 2) Active writer holding lock during recovery -> fails closed without altering target/journal
            tgt_busy = root / "busy.db"
            _create_sample_db(tgt_busy, ["orig_1"])
            rb_busy = root / ".busy.db.rollback.1.bak"
            _create_sample_db(rb_busy, ["orig_1"])
            st_busy = _restore_state_path(tgt_busy)
            st_busy.write_text(
                json.dumps(
                    {
                        "state": "replacing",
                        "target_path": str(tgt_busy),
                        "backup_path": str(bak),
                        "tmp_candidate": None,
                        "rollback_bundle": str(rb_busy),
                        "backup_digest": bak_digest,
                        "rollback_digest": orig_digest,
                    }
                ),
                encoding="utf-8",
            )
            holder = sqlite3.connect(str(tgt_busy), isolation_level=None)
            holder.execute("BEGIN EXCLUSIVE")
            try:
                with self.assertRaises(RuntimeError):
                    recover_interrupted_restore(tgt_busy)
                self.assertTrue(st_busy.exists())
                self.assertTrue(rb_busy.exists())
            finally:
                holder.execute("ROLLBACK")
                holder.close()

            # 3) Verified journal with diverged target + live WAL -> fails closed, keeps WAL & artifacts
            tgt_ver = root / "ver_div.db"
            _create_sample_db(tgt_ver, ["bak_1", "bak_2", "post_verify_write"])
            rb_ver = root / ".ver_div.db.rollback.1.bak"
            _create_sample_db(rb_ver, ["orig_1"])
            wal_ver = Path(f"{tgt_ver}-wal")
            wal_ver.write_bytes(b"live-wal-sentinel")
            st_ver = _restore_state_path(tgt_ver)
            st_ver.write_text(
                json.dumps(
                    {
                        "state": "verified",
                        "target_path": str(tgt_ver),
                        "backup_path": str(bak),
                        "tmp_candidate": None,
                        "rollback_bundle": str(rb_ver),
                        "backup_digest": bak_digest,
                        "rollback_digest": orig_digest,
                    }
                ),
                encoding="utf-8",
            )
            with _mock.patch("history._strict_unlink_sidecars") as mock_unlink:
                with self.assertRaises(RuntimeError):
                    recover_interrupted_restore(tgt_ver)
                mock_unlink.assert_not_called()
            self.assertTrue(st_ver.exists())
            self.assertTrue(rb_ver.exists())
            self.assertIn("post_verify_write", _run_ids_ro(tgt_ver))

            # 4) Corrupt/ambiguous target with rollback bundle -> fails closed, preserves WAL & artifacts
            tgt_cor = root / "corrupt_rec.db"
            tgt_cor.write_bytes(b"CORRUPT" * 100)
            wal_cor = Path(f"{tgt_cor}-wal")
            wal_cor.write_bytes(b"ambiguous-wal")
            rb_cor = root / ".corrupt_rec.db.rollback.1.bak"
            _create_sample_db(rb_cor, ["orig_1"])
            st_cor = _restore_state_path(tgt_cor)
            st_cor.write_text(
                json.dumps(
                    {
                        "state": "replacing",
                        "target_path": str(tgt_cor),
                        "backup_path": str(bak),
                        "tmp_candidate": None,
                        "rollback_bundle": str(rb_cor),
                        "backup_digest": bak_digest,
                        "rollback_digest": orig_digest,
                    }
                ),
                encoding="utf-8",
            )
            with _mock.patch("history._strict_unlink_sidecars") as mock_unlink:
                with self.assertRaises(RuntimeError):
                    recover_interrupted_restore(tgt_cor)
                mock_unlink.assert_not_called()
            self.assertTrue(st_cor.exists())
            self.assertTrue(rb_cor.exists())

            # 5) Missing rollback bundle when rollback_digest is recorded -> fails closed
            tgt_mrb = root / "missing_rb.db"
            _create_sample_db(tgt_mrb, ["orig_1"])
            st_mrb = _restore_state_path(tgt_mrb)
            st_mrb.write_text(
                json.dumps(
                    {
                        "state": "replacing",
                        "target_path": str(tgt_mrb),
                        "backup_path": str(bak),
                        "tmp_candidate": None,
                        "rollback_bundle": str(root / "nonexistent.bak"),
                        "backup_digest": bak_digest,
                        "rollback_digest": orig_digest,
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(RuntimeError):
                recover_interrupted_restore(tgt_mrb)
            self.assertTrue(st_mrb.exists())

            # 6) Empty-dest replacing journal with newly written target diverging from candidate -> fails closed
            tgt_ed = root / "empty_dest_new.db"
            _create_sample_db(tgt_ed, ["new_user_data"])
            st_ed = _restore_state_path(tgt_ed)
            st_ed.write_text(
                json.dumps(
                    {
                        "state": "replacing",
                        "target_path": str(tgt_ed),
                        "backup_path": str(bak),
                        "tmp_candidate": None,
                        "rollback_bundle": None,
                        "backup_digest": bak_digest,
                        "rollback_digest": None,
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(RuntimeError):
                recover_interrupted_restore(tgt_ed)
            self.assertTrue(st_ed.exists())
            self.assertEqual(_run_ids_ro(tgt_ed), {"new_user_data"})

    def test_p210d_run_history_store_startup_blocked_by_unresolved_restore_journal(self) -> None:
        """P2-10D: RunHistoryStore refuses startup under migration lock when an unresolved restore journal exists."""
        with tempfile.TemporaryDirectory(prefix="qb_p210d_startup_") as td:
            root = Path(td)
            tgt = root / "runs.db"
            _create_sample_db(tgt, ["orig_1"])
            st_p = _restore_state_path(tgt)
            st_p.write_text(
                json.dumps({"state": "replacing", "target_path": str(tgt)}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(RuntimeError, "Unresolved interrupted restore state"):
                RunHistoryStore(tgt)
            # Journal and original DB untouched
            self.assertTrue(st_p.exists())
            self.assertEqual(_run_ids_ro(tgt), {"orig_1"})

            # Once resolved, RunHistoryStore starts cleanly
            st_p.unlink()
            store = RunHistoryStore(tgt)
            try:
                self.assertFalse(store.is_closed)
            finally:
                store.close()


# ─────────────────────────────────────────────────────────────────────────────
# P2-06: Hardened Phase 2 readiness positive control + 29 negative mutations
# ─────────────────────────────────────────────────────────────────────────────


class TestP206ReadinessHardeningAndMutations(unittest.TestCase):
    def _dist_artifacts(self) -> dict[str, str]:
        dist_root = REPO_ROOT / "web" / "frontend" / "dist"
        out: dict[str, str] = {}
        for fp in sorted(dist_root.rglob("*")):
            if fp.is_file():
                rel = fp.relative_to(dist_root).as_posix()
                if rel == "index.html" or rel.startswith("assets/"):
                    out[rel] = hashlib.sha256(fp.read_bytes()).hexdigest()
        return out

    def _build_valid_synthetic_evidence(self):
        cand_sha = subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True).strip()
        cand_tree = subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD^{tree}"], text=True).strip()
        ex_fp = phase2_readiness.compute_phase2_execution_fingerprint(REPO_ROOT, "HEAD")
        pr_fp = phase2_readiness.compute_phase2_production_fingerprint(REPO_ROOT)
        bb_path = REPO_ROOT / "tests/fixtures/tv_daily_baseline_b.json"
        bb_raw = bb_path.read_bytes()
        bb_obj = json.loads(bb_raw.decode("utf-8"))

        def _real_suite(files: tuple[str, ...]):
            pf = phase2_readiness._discover_candidate_test_ids(REPO_ROOT, files)
            ids = sorted(tid for flist in pf.values() for tid in flist)
            return {
                "status": "passed",
                "exit_code": 0,
                "summary": {
                    "discovered": len(ids),
                    "executed": len(ids),
                    "passed": len(ids),
                    "failed": 0,
                    "errors": 0,
                    "skipped": 0,
                    "missing_files": [],
                    "zero_test_files": [],
                    "loader_errors": [],
                    "per_file_discovered": {k: len(v) for k, v in pf.items()},
                    "per_file_discovered_ids": pf,
                    "discovered_test_ids": list(ids),
                    "executed_test_ids": list(ids),
                    "passed_test_ids": list(ids),
                    "failed_test_ids": [],
                    "failures_detail": [],
                    "errors_list": [],
                    "errors_detail": [],
                    "skipped_list": [],
                    "errored_test_ids": [],
                    "skipped_test_ids": [],
                    "expected_failure_test_ids": [],
                    "unexpected_success_test_ids": [],
                    "duplicate_discovered_test_ids": [],
                    "duplicate_executed_test_ids": [],
                },
            }

        def _ws_entry(unit_passed: int, unit_fail_ids: list[str]):
            return {
                "status": "executed",
                "existing_unit_and_api": {
                    "status": "passed" if not unit_fail_ids else "failed",
                    "exit_code": 0 if not unit_fail_ids else 1,
                    "summary": {
                        "discovered": unit_passed + len(unit_fail_ids),
                        "executed": unit_passed + len(unit_fail_ids),
                        "passed": unit_passed,
                        "failed": len(unit_fail_ids),
                        "errors": 0,
                        "skipped": 0,
                        "failures": list(unit_fail_ids),
                    },
                },
                "e2e_4tier": {"status": "passed", "exit_code": 0, "summary": {"discovered": 89, "executed": 89, "passed": 89, "failed": 0, "errors": 0, "skipped": 0}},
                "standalone_harnesses": {
                    "tests/challenge_m1_harness.py": {"status": "passed", "exit_code": 0, "stdout_tail": "ok", "stderr_tail": ""},
                    "tests/challenge_m2_harness.py": {
                        "status": "failed",
                        "exit_code": 1,
                        "stdout_tail": "",
                        "stderr_tail": '  File "tests/challenge_m2_harness.py", line 383\n    """predict must correctly handle threshold=0.0 (all 1s), threshold=1.0 (all 0s), and smoothing options."""\n                                                        ^\nSyntaxError: invalid decimal literal\n',
                    },
                    "tests/challenge_m3_harness.py": {
                        "status": "failed",
                        "exit_code": 1,
                        "stdout_tail": "",
                        "stderr_tail": "FAIL: test_16_spy_benchmark_metrics_thresholds\nAssertionError: 0.8482743164500225 not greater than or equal to 0.85 : GRU ROC-AUC 0.8483 < 0.85\n\n----------------------------------------------------------------------\nRan 19 tests in 2.694s\n\nFAILED (failures=1)\n",
                    },
                    "tests/challenge_m4_harness.py": {"status": "passed", "exit_code": 0, "stdout_tail": "ok", "stderr_tail": ""},
                    "tests/stress_test_challenger2.py": {"status": "passed", "exit_code": 0, "stdout_tail": "ok", "stderr_tail": ""},
                },
            }

        v3_ws = {
            "workspace_A": _ws_entry(135, [phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID]),
            "workspace_B": _ws_entry(136, []),
        }
        cand_ws = {
            "workspace_A": _ws_entry(137, []),
            "workspace_B": _ws_entry(137, []),
        }
        full_browser_scenarios = {
            "health_ok": {"passed": True, "provider": "tradingview-rs", "version": "0.4.7"},
            "cold_cache_tv_default": {"passed": True, "selected_dataset_id": "AMEX:SPY", "provider": "tradingview", "canonical_symbol": "AMEX:SPY"},
            "warm_cache_tv_default": {"passed": True, "served_from": "cache", "provider_fetches": 0},
            "provider_unavailable_no_legacy_fallback": {"passed": True, "status": "failed", "selected_dataset_id": "AMEX:SPY", "error": "Simulated outage"},
            "explicit_offline_cache_only_miss": {"passed": True, "status": "failed", "error": "No valid local cache"},
            "symbol_search_autocomplete": {"passed": True, "selected": "AMEX:SPY"},
            "backtest_and_provenance": {"passed": True, "run_id": "r1", "snapshot_sha256": "a" * 64, "canonical_symbol": "AMEX:SPY"},
            "history_replay_snapshot": {"passed": True, "served_from": "manifest_replay", "snapshot_sha256": "a" * 64},
            "history_rerun_latest": {"passed": True, "new_snapshot_sha256": "b" * 64, "differs": True},
            "missing_snapshot_error": {"passed": True, "status": "failed", "error": "Snapshot missing"},
            "legacy_unknown_explicit_dataset_prompt": {"passed": True, "runs_after": 9},
            "legacy_unknown_load_no_silent_execution": {"passed": True, "no_auto_exec": True, "cancel_stays_blocked": True},
            "legacy_unknown_blocks_sweep_and_wfa_views": {"passed": True, "sweep_disabled": True, "wfa_disabled": True, "sweep_dataset_value": "", "wfa_dataset_value": ""},
            "view_navigation_preserves_unknown_block_zero_posts": {"passed": True, "forbidden_post_count": 0, "block_persisted_across_views": True},
            "replay_pin_cleared_on_config_change": {"passed": True, "served_from_after_change": "provider", "effective_adjustment": "splits"},
            "explicit_legacy_spy_5y_and_csv_routing": {"passed": True, "spy_5y_provider": "legacy_csv", "csv_spy_provider": "legacy_csv_local"},
            "return_from_legacy_to_tradingview": {"passed": True, "provider": "tradingview"},
            "offline_cache_only_propagates_to_sweep_and_wfa_miss": {'passed': True, 'sweep_dataset_id': 'NASDAQ:AAPL', 'sweep_cache_only': True, 'sweep_status': 'failed', 'sweep_provider_fetch_delta': 0, 'wfa_dataset_id': 'NASDAQ:AAPL', 'wfa_cache_only': True, 'wfa_status': 'failed', 'wfa_provider_fetch_delta': 0},
            "replay_pin_cache_only_not_propagated_to_sweep_or_wfa": {'passed': True, 'sweep_cache_only_checked': False, 'wfa_cache_only_checked': False, 'backtest_replay_pin_preserved': True},
            "sweep_and_wfa_preserve_data_source_settings": {'passed': True, 'sweep_adjustment': 'splits', 'sweep_session_type': 'extended', 'cell_adjustment': 'splits', 'cell_session_type': 'extended', 'wfa_adjustment': 'splits', 'wfa_session_type': 'extended', 'fold_adjustment': 'splits', 'fold_session_type': 'extended', 'replay_pin_cleared': True},
            "offline_cache_only_hit_sweep_wfa_and_derived_launches": {'passed': True, 'sweep_cache_only': True, 'cell_cache_only': True, 'cell_served_from': 'cache', 'wfa_cache_only': True, 'fold_cache_only': True, 'fold_served_from': 'cache', 'provider_fetch_delta': 0},

        }

        ev = {
            "phase3_started": False,
            "accepted_db_integrity_verified": True,
            "db_integrity_reference_path": "docs/tradingview-rs/phase-2-db-integrity-reference.json",
            "evidence_metadata": {
                "candidate_execution_commit": cand_sha,
                "candidate_git_tree_sha": cand_tree,
                "execution_source_fingerprint": ex_fp["execution_source_fingerprint"],
                "execution_file_count": ex_fp["execution_file_count"],
                "execution_file_inventory": ex_fp["execution_file_inventory"],
                "production_module_fingerprint": pr_fp["production_module_fingerprint"],
                "production_module_hashes": pr_fp["production_module_hashes"],
                "pinned_upstream_commit": phase2_readiness.EXPECTED_TV_RS_COMMIT,
                "wheel_filename": phase2_readiness.EXPECTED_WHEEL_FILENAME,
                "wheel_sha256": phase2_readiness.EXPECTED_WHEEL_SHA256,
            },
            "environment_and_binding": {
                "tradingview_rs": phase2_readiness.EXPECTED_TV_RS_VERSION,
                "polars_installed": False,
            },
            "phase_2a_d01_gate": {
                "d01_commit_sha": phase2_readiness.EXPECTED_D01_COMMIT,
                "passed": True,
                "checks_passed": 27,
                "checks_total": 27,
                "exit_code": 0,
            },
            "offline_verification": {
                "phase0_offline_contracts": _real_suite(phase2_readiness.REQUIRED_PHASE0_FILES),
                "phase1_offline_contracts": _real_suite(phase2_readiness.REQUIRED_PHASE1_FILES),
                "phase2_offline_contracts": _real_suite(phase2_readiness.REQUIRED_PHASE2_FILES),
            },
            "baseline_a_dual_venv": {
                "legacy_venv": {"exit_code": 0, "total_checks": 313, "mismatches": 0, "roc_aucs": dict(phase2_readiness.EXPECTED_BASELINE_A_AUC)},
                "migration_venv": {"exit_code": 0, "total_checks": 313, "mismatches": 0, "roc_aucs": dict(phase2_readiness.EXPECTED_BASELINE_A_AUC)},
            },
            "baseline_b_tradingview_daily": {
                "fixture_file_sha256": hashlib.sha256(bb_raw).hexdigest(),
                "canonical_symbol": "AMEX:SPY",
                "split_policy": "legacy_v1_phase2_pre_purged_v2",
                "coverage_decision": "PROCEED",
                "row_count": 1254,
                "content_sha256": bb_obj["returned_summary"]["content_sha256"],
                "snapshot_sha256": bb_obj["returned_summary"]["snapshot_sha256"],
                "replay_manifest_id": bb_obj["returned_summary"]["replay_manifest_id"],
                "expected_strategies": bb_obj["expected_strategies"],
                "expected_ml_logreg": bb_obj["expected_ml_logreg"],
                "offline_reproduction_passed": True,
                "values_verified_count": 37,
            },
            "regression_comparison": {
                "frozen_v3_commit": phase2_readiness.EXPECTED_FROZEN_V3_COMMIT,
                "candidate_commit": cand_sha,
                "has_new_regression": False,
                "frozen_v3_isolated_workspaces": v3_ws,
                "candidate_isolated_workspaces": cand_ws,
                "candidate_regression_delta": run_all_tests.classify_regression_delta(cand_ws),
            },
            "frontend_build": {
                "command": "cd web/frontend && ./node_modules/.bin/tsc --noEmit && ./node_modules/.bin/vite build",
                "cwd": "web/frontend",
                "candidate_commit": cand_sha,
                "tsc_exit_code": 0,
                "vite_build_exit_code": 0,
                "dist_artifacts": self._dist_artifacts(),
            },
            "browser_smoke_test": {
                "passed": True,
                "command": "scripts/run_phase2_browser_smoke.py --json-out out.json",
                "exit_code": 0,
                "candidate_commit": cand_sha,
                "page_errors": [],
                "console_errors": [],
                "scenarios_count": len(full_browser_scenarios),
                "scenarios_passed": sorted(full_browser_scenarios.keys()),
                "scenarios": full_browser_scenarios,
            },
            "live_integration": {
                "live_verification_commit": cand_sha,
                "unittest_live_tv_integration": _real_suite(phase2_readiness.REQUIRED_LIVE_FILES),
                "bounded_live_engine_smoke": {
                    "command": "scripts/run_phase2_live_smoke.py --include-live --json-out out.json",
                    "commit": cand_sha,
                    "passed": True,
                    "assertions_passed": True,
                    "process_completed": True,
                    "cleanup_ok": True,
                    "cleanup_error": None,
                    "exit_code": 0,
                    "search_hits_count": 5,
                    "search_top_symbol": "AMEX:SPY",
                    "backtest_resolved_symbol": "AMEX:SPY",
                    "backtest_provider": "tradingview",
                    "backtest_snapshot_sha256": "1" * 64,
                    "backtest_replay_manifest_id": "2" * 64,
                    "backtest_dataset_version": 1,
                    "backtest_total_return": 0.067457,
                    "snapshot_refs_persisted": 1,
                    "persisted_ref_snapshot_sha256": "1" * 64,
                    "persisted_ref_replay_manifest_id": "2" * 64,
                    "persisted_ref_dataset_version": 1,
                    "offline_replay_served_from": "manifest_replay",
                    "offline_replay_snapshot_sha256": "1" * 64,
                    "offline_replay_replay_manifest_id": "2" * 64,
                    "offline_replay_provider_calls": 0,
                    "offline_replay_total_return": 0.067457,
                    "replay_total_return_diff": 0.0,
                    "offline_replay_matched": True,
                },
            },
            "upstream_repo_verification": {"branch": "main", "commit": phase2_readiness.EXPECTED_TV_RS_COMMIT, "clean": True},
        }
        return ev

    def test_positive_control_and_34_targeted_negative_mutations(self) -> None:
        db_ref = REPO_ROOT / "docs/tradingview-rs/phase-2-db-integrity-reference.json"
        base_ev = self._build_valid_synthetic_evidence()

        def _eval(ev_obj, ref_p=db_ref):
            with tempfile.TemporaryDirectory() as td:
                ep = Path(td) / "ev.json"
                ep.write_text(json.dumps(ev_obj), encoding="utf-8")
                return phase2_readiness.evaluate_phase2_readiness(phase2_evidence_path=ep, repo_root=REPO_ROOT, db_integrity_reference_path=ref_p)

        # P2-06B: Unmodified positive control MUST PASS 100% with ZERO blocking failures!
        pos = _eval(base_ev)
        self.assertTrue(pos["passed"], f"Positive control failed! blocking={pos['blocking_failures']}")
        self.assertEqual(pos["blocking_failures"], [])
        self.assertEqual(pos["checks_passed"], pos["checks_total"])

        def _mutate_live_fabricated_id(e):
            sm = e["live_integration"]["unittest_live_tv_integration"]["summary"]
            old_id = sm["discovered_test_ids"][0]
            fake_id = old_id + "_fabricated"
            for k in ("discovered_test_ids", "executed_test_ids", "passed_test_ids"):
                sm[k] = [fake_id if x == old_id else x for x in sm[k]]
            for fk, flist in sm["per_file_discovered_ids"].items():
                sm["per_file_discovered_ids"][fk] = [fake_id if x == old_id else x for x in flist]

        mutations: list[tuple[str, str, callable]] = [
            ("01_bad_tree", "candidate_commit_tree_and_ancestry", lambda e: e["evidence_metadata"].__setitem__("candidate_git_tree_sha", "0" * 40)),
            ("02_nonexistent_commit", "candidate_commit_tree_and_ancestry", lambda e: e["evidence_metadata"].__setitem__("candidate_execution_commit", "f" * 40)),
            ("03_bad_exec_fp", "execution_source_fingerprint_and_inventory", lambda e: e["evidence_metadata"].__setitem__("execution_source_fingerprint", "0" * 64)),
            ("04_missing_exec_inv_item", "execution_source_fingerprint_and_inventory", lambda e: e["evidence_metadata"]["execution_file_inventory"].pop()),
            ("05_extra_exec_inv_item", "execution_source_fingerprint_and_inventory", lambda e: e["evidence_metadata"]["execution_file_inventory"].append("fake.py")),
            ("06_bad_exec_count", "execution_source_fingerprint_and_inventory", lambda e: e["evidence_metadata"].__setitem__("execution_file_count", 999)),
            ("07_bad_prod_fp", "production_module_fingerprint_match", lambda e: e["evidence_metadata"].__setitem__("production_module_fingerprint", "1" * 64)),
            ("08_bad_prod_file_hash", "production_module_fingerprint_match", lambda e: e["evidence_metadata"]["production_module_hashes"].__setitem__("web/backend/app.py", "2" * 64)),
            ("09_bad_wheel_sha", "upstream_binding_and_wheel_pinned", lambda e: e["evidence_metadata"].__setitem__("wheel_sha256", "3" * 64)),
            ("10_polars_true", "upstream_binding_and_wheel_pinned", lambda e: e["environment_and_binding"].__setitem__("polars_installed", True)),
            ("11_bad_d01_sha", "phase_2a_d01_gate_passed", lambda e: e["phase_2a_d01_gate"].__setitem__("d01_commit_sha", "0" * 40)),
            ("12_p0_skipped_test", "phase0_offline_suite", lambda e: e["offline_verification"]["phase0_offline_contracts"]["summary"].__setitem__("skipped", 1)),
            ("13_p1_missing_id", "phase1_offline_suite", lambda e: e["offline_verification"]["phase1_offline_contracts"]["summary"]["passed_test_ids"].pop()),
            ("14_p2_dup_id", "phase2_offline_suite_and_anchors", lambda e: e["offline_verification"]["phase2_offline_contracts"]["summary"]["passed_test_ids"].__setitem__(-1, e["offline_verification"]["phase2_offline_contracts"]["summary"]["passed_test_ids"][0])),
            ("15_p2_zero_file", "phase2_offline_suite_and_anchors", lambda e: e["offline_verification"]["phase2_offline_contracts"]["summary"]["per_file_discovered"].__setitem__("test_phase2_hardening.py", 0)),
            ("16_p2_overlap_pass_fail", "phase2_offline_suite_and_anchors", lambda e: e["offline_verification"]["phase2_offline_contracts"]["summary"].__setitem__("failed_test_ids", [e["offline_verification"]["phase2_offline_contracts"]["summary"]["passed_test_ids"][0]])),
            ("17_p2_bad_exit", "phase2_offline_suite_and_anchors", lambda e: e["offline_verification"]["phase2_offline_contracts"].__setitem__("exit_code", 1)),
            ("18_ba_mismatch", "baseline_a_legacy_venv", lambda e: e["baseline_a_dual_venv"]["legacy_venv"].__setitem__("mismatches", 1)),
            ("19_bb_bad_content_sha", "baseline_b_tv_daily_verified", lambda e: e["baseline_b_tradingview_daily"].__setitem__("content_sha256", "0" * 64)),
            ("20_bb_bad_fixture_sha", "baseline_b_tv_daily_verified", lambda e: e["baseline_b_tradingview_daily"].__setitem__("fixture_file_sha256", "0" * 64)),
            ("21_bb_altered_value", "baseline_b_tv_daily_verified", lambda e: e["baseline_b_tradingview_daily"]["expected_strategies"]["MACrossover_20_50"].__setitem__("total_return", 0.99)),
            ("22_bb_incomplete_count", "baseline_b_tv_daily_verified", lambda e: e["baseline_b_tradingview_daily"].__setitem__("values_verified_count", 4)),
            ("23_reg_contradictory", "regression_no_new_regressions", lambda e: e["regression_comparison"]["candidate_isolated_workspaces"]["workspace_B"]["existing_unit_and_api"]["summary"].__setitem__("failures", ["tests.fake.test_boom"])),
            ("24_browser_page_err", "isolated_browser_smoke_test", lambda e: e["browser_smoke_test"].__setitem__("page_errors", ["ReferenceError: x"])),
            ("25_browser_missing_sc", "isolated_browser_smoke_test", lambda e: e["browser_smoke_test"]["scenarios_passed"].pop()),
            ("26_browser_fake_map", "isolated_browser_smoke_test", lambda e: e["browser_smoke_test"]["scenarios"]["health_ok"].__setitem__("passed", False)),
            ("27_live_dup_ids", "live_tv_integration_7_of_7", lambda e: e["live_integration"]["unittest_live_tv_integration"]["summary"]["passed_test_ids"].__setitem__(-1, e["live_integration"]["unittest_live_tv_integration"]["summary"]["passed_test_ids"][0])),
            ("28_live_bad_commit", "live_tv_integration_7_of_7", lambda e: e["live_integration"].__setitem__("live_verification_commit", "0" * 40)),
            ("29_upstream_dirty", "upstream_repo_read_only_clean", lambda e: e["upstream_repo_verification"].__setitem__("clean", False)),
            # 4 newly reproduced auditor mutations (P2-06A/B):
            ("30_browser_stub_and_console_err", "isolated_browser_smoke_test", lambda e: (e["browser_smoke_test"].__setitem__("scenarios", {k: {"passed": True} for k in e["browser_smoke_test"]["scenarios"]}), e["browser_smoke_test"].__setitem__("console_errors", ["Uncaught TypeError"]))),
            ("31_live_smoke_zero_refs_diff9_exit1", "live_tv_integration_7_of_7", lambda e: e["live_integration"]["bounded_live_engine_smoke"].update({"snapshot_refs_persisted": 0, "replay_total_return_diff": 9.0, "exit_code": 1})),
            ("32_fabricated_consistent_live_id", "live_tv_integration_7_of_7", _mutate_live_fabricated_id),
            ("33_frontend_echo_skipped", "frontend_tsc_and_vite_build", lambda e: e["frontend_build"].__setitem__("command", "echo skipped")),
            ("34_frontend_bool", "frontend_tsc_and_vite_build", lambda e: e["frontend_build"].update(tsc_exit_code=False)),
            ("35_frontend_path", "frontend_tsc_and_vite_build", lambda e: e["frontend_build"]["dist_artifacts"].update({
                "../package.json": hashlib.sha256((REPO_ROOT / "web/frontend/package.json").read_bytes()).hexdigest()
            })),
            ("36_browser_echo", "isolated_browser_smoke_test", lambda e: e["browser_smoke_test"].update(command="echo run_phase2_browser_smoke.py")),
        ]
        for key, value in {
            "command": "echo run_phase2_live_smoke.py", "exit_code": False,
            "search_hits_count": 0, "search_top_symbol": "NASDAQ:AAPL",
            "snapshot_refs_persisted": True, "offline_replay_provider_calls": False,
            "backtest_dataset_version": True, "persisted_ref_dataset_version": True,
            "replay_total_return_diff": -1e-14,
        }.items():
            mutations.append((f"live_{key}", "live_tv_integration_7_of_7",
                              lambda e, k=key, v=value: e["live_integration"]["bounded_live_engine_smoke"].update({k: v})))
        for m_name, expected_check, fn in mutations:
            mut_ev = copy.deepcopy(base_ev)
            fn(mut_ev)
            res = _eval(mut_ev)
            self.assertFalse(res["passed"], f"Mutation {m_name} unexpectedly passed overall!")
            failed_checks = {c["check"] for c in res["checks"] if not c["passed"]}
            self.assertIn(expected_check, failed_checks, f"Mutation {m_name} did NOT fail expected check {expected_check}; failed={failed_checks}")

        # 34. Missing accepted DB integrity reference
        no_ref_res = _eval(base_ev, ref_p=None)
        self.assertFalse(no_ref_res["passed"])
        self.assertIn("protected_files_11_unchanged", {c["check"] for c in no_ref_res["checks"] if not c["passed"]})

    def test_browser_smoke_semantic_negative_mutations(self) -> None:
        db_ref = REPO_ROOT / "docs/tradingview-rs/phase-2-db-integrity-reference.json"
        base_ev = self._build_valid_synthetic_evidence()

        def _eval(ev_obj):
            with tempfile.TemporaryDirectory() as td:
                ep = Path(td) / "ev.json"
                ep.write_text(json.dumps(ev_obj), encoding="utf-8")
                return phase2_readiness.evaluate_phase2_readiness(
                    phase2_evidence_path=ep,
                    repo_root=REPO_ROOT,
                    db_integrity_reference_path=db_ref,
                )

        def _sc(e, name: str) -> dict:
            return e["browser_smoke_test"]["scenarios"][name]

        mutations: list[tuple[str, callable]] = [
            # 5 reproduced auditor mutations (P2-06C):
            ("c01_wfa_disabled_false", lambda e: _sc(e, "legacy_unknown_blocks_sweep_and_wfa_views").__setitem__("wfa_disabled", False)),
            ("c02_replay_sha_zero", lambda e: _sc(e, "history_replay_snapshot").__setitem__("snapshot_sha256", "0" * 64)),
            ("c03_cold_cache_legacy_provider", lambda e: _sc(e, "cold_cache_tv_default").__setitem__("provider", "legacy_csv")),
            ("c04_legacy_unknown_no_auto_exec_false", lambda e: _sc(e, "legacy_unknown_load_no_silent_execution").__setitem__("no_auto_exec", False)),
            ("c05_provider_unavailable_legacy_dataset", lambda e: _sc(e, "provider_unavailable_no_legacy_fallback").__setitem__("selected_dataset_id", "LEGACY:SPY_5Y")),
            # Strict type, identity, relationship, failure status, count, offline & required-field checks across all 21 scenarios:
            ("c06_health_wrong_provider", lambda e: _sc(e, "health_ok").__setitem__("provider", "legacy_csv")),
            ("c07_health_wrong_version", lambda e: _sc(e, "health_ok").__setitem__("version", "0.4.6")),
            ("c08_cold_cache_wrong_canonical", lambda e: _sc(e, "cold_cache_tv_default").__setitem__("canonical_symbol", "NASDAQ:QQQ")),
            ("c09_warm_cache_not_cache", lambda e: _sc(e, "warm_cache_tv_default").__setitem__("served_from", "provider")),
            ("c10_warm_cache_fetches_bool_false", lambda e: _sc(e, "warm_cache_tv_default").__setitem__("provider_fetches", False)),
            ("c11_provider_unavailable_status_completed", lambda e: _sc(e, "provider_unavailable_no_legacy_fallback").__setitem__("status", "completed")),
            ("c12_provider_unavailable_empty_error", lambda e: _sc(e, "provider_unavailable_no_legacy_fallback").__setitem__("error", "   ")),
            ("c13_offline_miss_status_completed", lambda e: _sc(e, "explicit_offline_cache_only_miss").__setitem__("status", "completed")),
            ("c14_offline_miss_error_no_cache", lambda e: _sc(e, "explicit_offline_cache_only_miss").__setitem__("error", "network timeout")),
            ("c15_symbol_search_wrong_selected", lambda e: _sc(e, "symbol_search_autocomplete").__setitem__("selected", "LEGACY:SPY_5Y")),
            ("c16_backtest_empty_run_id", lambda e: _sc(e, "backtest_and_provenance").__setitem__("run_id", "")),
            ("c17_backtest_bad_sha", lambda e: _sc(e, "backtest_and_provenance").__setitem__("snapshot_sha256", "not-a-sha")),
            ("c18_backtest_wrong_canonical", lambda e: _sc(e, "backtest_and_provenance").__setitem__("canonical_symbol", "SPY")),
            ("c19_replay_mismatch_vs_original", lambda e: _sc(e, "history_replay_snapshot").__setitem__("snapshot_sha256", "c" * 64)),
            ("c20_rerun_same_sha_as_original", lambda e: _sc(e, "history_rerun_latest").__setitem__("new_snapshot_sha256", _sc(e, "backtest_and_provenance")["snapshot_sha256"])),
            ("c21_rerun_differs_false", lambda e: _sc(e, "history_rerun_latest").__setitem__("differs", False)),
            ("c22_missing_snapshot_status_completed", lambda e: _sc(e, "missing_snapshot_error").__setitem__("status", "completed")),
            ("c23_missing_snapshot_error_no_snapshot", lambda e: _sc(e, "missing_snapshot_error").__setitem__("error", "internal error")),
            ("c24_legacy_prompt_runs_after_bool", lambda e: _sc(e, "legacy_unknown_explicit_dataset_prompt").__setitem__("runs_after", True)),
            ("c25_legacy_prompt_runs_after_zero", lambda e: _sc(e, "legacy_unknown_explicit_dataset_prompt").__setitem__("runs_after", 0)),
            ("c26_legacy_load_cancel_unblocked", lambda e: _sc(e, "legacy_unknown_load_no_silent_execution").__setitem__("cancel_stays_blocked", False)),
            ("c27_legacy_blocks_sweep_dataset_nonempty", lambda e: _sc(e, "legacy_unknown_blocks_sweep_and_wfa_views").__setitem__("sweep_dataset_value", "SPY")),
            ("c28_legacy_blocks_wfa_dataset_nonempty", lambda e: _sc(e, "legacy_unknown_blocks_sweep_and_wfa_views").__setitem__("wfa_dataset_value", "SPY")),
            ("c29_legacy_blocks_missing_required_field", lambda e: _sc(e, "legacy_unknown_blocks_sweep_and_wfa_views").pop("wfa_disabled")),
            ("c30_nav_forbidden_posts_bool_false", lambda e: _sc(e, "view_navigation_preserves_unknown_block_zero_posts").__setitem__("forbidden_post_count", False)),
            ("c31_nav_block_lost", lambda e: _sc(e, "view_navigation_preserves_unknown_block_zero_posts").__setitem__("block_persisted_across_views", False)),
            ("c32_replay_pin_still_manifest_replay", lambda e: _sc(e, "replay_pin_cleared_on_config_change").__setitem__("served_from_after_change", "manifest_replay")),
            ("c33_replay_pin_wrong_adjustment", lambda e: _sc(e, "replay_pin_cleared_on_config_change").__setitem__("effective_adjustment", "dividends")),
            ("c34_legacy_routing_wrong_spy_5y_provider", lambda e: _sc(e, "explicit_legacy_spy_5y_and_csv_routing").__setitem__("spy_5y_provider", "tradingview")),
            ("c35_legacy_routing_wrong_csv_provider", lambda e: _sc(e, "explicit_legacy_spy_5y_and_csv_routing").__setitem__("csv_spy_provider", "legacy_csv")),
            ("c36_return_tv_wrong_provider", lambda e: _sc(e, "return_from_legacy_to_tradingview").__setitem__("provider", "legacy_csv")),
            ("c37_sweep_preserve_wrong_adjustment", lambda e: _sc(e, "sweep_and_wfa_preserve_data_source_settings").__setitem__("sweep_adjustment", "dividends")),
            ("c38_sweep_preserve_wrong_cell_session", lambda e: _sc(e, "sweep_and_wfa_preserve_data_source_settings").__setitem__("cell_session_type", "regular")),
            ("c39_sweep_preserve_pin_not_cleared", lambda e: _sc(e, "sweep_and_wfa_preserve_data_source_settings").__setitem__("replay_pin_cleared", False)),
            ("c40_browser_exit_code_bool_false", lambda e: e["browser_smoke_test"].__setitem__("exit_code", False)),
            ("c41_browser_scenarios_count_bool", lambda e: e["browser_smoke_test"].__setitem__("scenarios_count", True)),
            ("c42_browser_page_errors_not_list", lambda e: e["browser_smoke_test"].__setitem__("page_errors", None)),
            ("c43_browser_console_errors_not_list", lambda e: e["browser_smoke_test"].__setitem__("console_errors", "err")),
            ("c44_offline_wfa_fetch", lambda e: _sc(e, "offline_cache_only_propagates_to_sweep_and_wfa_miss").update(wfa_provider_fetch_delta=1)),
            ("c45_replay_leak", lambda e: _sc(e, "replay_pin_cache_only_not_propagated_to_sweep_or_wfa").update(sweep_cache_only_checked=True)),
            ("c46_fold_online", lambda e: _sc(e, "offline_cache_only_hit_sweep_wfa_and_derived_launches").update(fold_cache_only=False)),
            ("c47_fold_session", lambda e: _sc(e, "sweep_and_wfa_preserve_data_source_settings").update(fold_session_type="regular")),
        ]
        for m_name, fn in mutations:
            with self.subTest(m_name):
                mut_ev = copy.deepcopy(base_ev)
                fn(mut_ev)
                res = _eval(mut_ev)
                self.assertFalse(res["passed"], f"Mutation {m_name} unexpectedly passed overall!")
                failed_checks = {c["check"] for c in res["checks"] if not c["passed"]}
                self.assertIn(
                    "isolated_browser_smoke_test",
                    failed_checks,
                    f"Mutation {m_name} did NOT fail isolated_browser_smoke_test; failed={failed_checks}",
                )


if __name__ == "__main__":
    unittest.main()
