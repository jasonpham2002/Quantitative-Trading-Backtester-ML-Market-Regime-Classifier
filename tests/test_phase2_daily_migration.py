"""Comprehensive offline Phase 2 daily TradingView migration verification suite.

Covers all §9.4 (15 SQLite migration/backup/WAL/restore/concurrency/GC tests) and
§13 requirements (routing, DataPipeline compatibility, replay, FastAPI, SPA containment,
Baseline A & B reproduction, ML 4F/14F boundaries, CLI, and isolated notebook execution).

Strictly deterministic and zero-network; never touches production data/runs.db* or data/*.csv.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sqlite3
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
import fetch_data as fetch_data_cli  # noqa: E402
from history import RunHistoryStore, restore_from_backup  # noqa: E402
from LogisticRegression import LogisticRegression  # noqa: E402
from market_calendar import get_market_calendar  # noqa: E402
from pipeline import (  # noqa: E402
    DataPipeline,
    LEGACY_CSV_PREFIX,
    LEGACY_SPY_ID,
    assert_safe_export_path,
    normalize_daily_interval,
    to_daily_session_df,
)
from preprocessing_pipeline import Pipeline  # noqa: E402
import sweep  # noqa: E402
from tv_cache import (  # noqa: E402
    CacheCorruptionError,
    CacheMissError,
    MarketDataCache,
    SnapshotIdentityMismatchError,
    SnapshotNotFoundError,
)
from tv_provider import (  # noqa: E402
    HistoricalFetchResult,
    ProviderSymbolNotFoundError,
    UnsupportedIntervalError,
)
from tv_symbols import (  # noqa: E402
    CURATED_SYMBOLS,
    InstrumentIdentity,
    InvalidSymbolError,
    SymbolResolutionError,
)
import walk_forward  # noqa: E402

UTC = dt.timezone.utc
BASELINE_B_PATH = REPO_ROOT / "tests" / "fixtures" / "tv_daily_baseline_b.json"
PHASE0_EVIDENCE_PATH = REPO_ROOT / "docs" / "tradingview-rs" / "phase-0-evidence.json"


def _make_ohlcv_dates(start: str = "2024-01-02", periods: int = 120, freq: str = "B", base: float = 100.0) -> pd.DataFrame:
    if freq == "D":
        dates = pd.date_range(start, periods=periods, freq="D")
    else:
        cal = get_market_calendar("XNYS")
        sessions = cal.expected_sessions(start, "2026-12-31")[:periods]
        dates = pd.DatetimeIndex([pd.Timestamp(s) for s in sessions])
    n = len(dates)
    trend = np.linspace(base, base + 25.0, n)
    wave = 6.0 * np.sin(np.linspace(0, 6 * np.pi, n))
    close = trend + wave
    return pd.DataFrame(
        {
            "Open": close * 0.998,
            "High": close * 1.007,
            "Low": close * 0.993,
            "Close": close,
            "Volume": np.full(n, 1_500_000.0),
        },
        index=dates,
    )


def _date_bounds(df: pd.DataFrame) -> tuple[str, str]:
    return df.index.min().strftime("%Y-%m-%d"), df.index.max().strftime("%Y-%m-%d")


def _clock_for_df(df: pd.DataFrame):
    end_d = df.index.max().strftime("%Y-%m-%d")
    fixed = dt.datetime.fromisoformat(f"{end_d}T23:00:00+00:00")
    return lambda: fixed


def _to_utc_bars(df: pd.DataFrame, hour: int = 21) -> pd.DataFrame:
    work = df.copy()
    work.index = pd.DatetimeIndex(
        [pd.Timestamp(f"{d.strftime('%Y-%m-%d')}T{hour:02d}:00:00Z") for d in work.index],
        tz="UTC",
        name="timestamp_utc",
    )
    return work


class _StubResolver:
    def __init__(self, prov: "_StubProvider"):
        self._prov = prov

    def resolve(self, raw_symbol: str, **kwargs) -> InstrumentIdentity:
        return self._prov._identity_for(raw_symbol)

    def resolve_offline(self, raw_symbol: str, **kwargs) -> InstrumentIdentity:
        return self._prov._identity_for(raw_symbol)


class _StubProvider:
    def __init__(self, frames: dict[str, pd.DataFrame], *, identities: dict[str, InstrumentIdentity] | None = None):
        self.frames = frames
        self.identities = identities or {}
        self.calls: list[dict] = []
        self.fail_symbols: set[str] = set()
        self.resolver = _StubResolver(self)

    def _resolve_effective_adjustment(self, ident, req_adj: str):
        if getattr(ident, "asset_class", None) == "crypto" and req_adj != "none":
            return "none", "crypto_unadjusted_only"
        return req_adj, None

    def _identity_for(self, symbol: str) -> InstrumentIdentity:
        up = symbol.strip().upper()
        if up in self.identities:
            return self.identities[up]
        if up in CURATED_SYMBOLS:
            return CURATED_SYMBOLS[up]
        if up == "AMEX:SPY":
            return CURATED_SYMBOLS["SPY"]
        if ":" in up:
            exch, sym = up.split(":", 1)
            ac = "crypto" if exch in {"COINBASE", "BINANCE"} else ("fx" if exch in {"FX_IDC", "OANDA"} else "equity")
            cal = "CRYPTO_24_7" if ac == "crypto" else ("FX_24_5" if ac == "fx" else ("XNAS" if exch == "NASDAQ" else "XNYS"))
            tz = "UTC" if ac == "crypto" else "America/New_York"
            return InstrumentIdentity(
                canonical_symbol=up,
                provider_symbol=sym,
                provider_exchange=exch,
                display_exchange=exch,
                asset_class=ac,
                instrument_type="spot" if ac == "crypto" else ("forex" if ac == "fx" else "stock"),
                quote_currency="USD",
                exchange_timezone=tz,
                calendar_id=cal,
                session="24x7" if ac == "crypto" else ("1700-1700" if ac == "fx" else "0930-1600"),
                resolution_source="curated",
            )
        raise ProviderSymbolNotFoundError(f"Unknown symbol '{symbol}'")

    def get_historical(self, symbol: str, **kwargs) -> HistoricalFetchResult:
        self.calls.append({"symbol": symbol, **kwargs})
        up = symbol.strip().upper()
        if up in self.fail_symbols:
            raise ProviderSymbolNotFoundError(f"Simulated failure for {symbol}")
        ident = self._identity_for(up)
        src = self.frames.get(up)
        if src is None:
            src = self.frames.get(ident.canonical_symbol)
        if src is None:
            raise ProviderSymbolNotFoundError(f"No stub frame for {symbol}")
        work = src.copy()
        if work.index.tz is None:
            work = _to_utc_bars(work, hour=22 if ident.calendar_id == "FX_24_5" else (0 if ident.calendar_id == "CRYPTO_24_7" else 21))
        s_d = kwargs.get("start_date")
        e_d = kwargs.get("end_date")
        if s_d:
            work = work.loc[work.index >= pd.Timestamp(f"{s_d}T00:00:00Z")]
        if e_d:
            work = work.loc[work.index <= pd.Timestamp(f"{e_d}T23:59:59Z")]
        req_adj = kwargs.get("adjustment", "dividends")
        eff_adj = "none" if ident.asset_class == "crypto" else req_adj
        fb = "crypto_unadjusted_only" if ident.asset_class == "crypto" and req_adj != "none" else None
        return HistoricalFetchResult(
            df=work,
            identity=ident,
            interval=kwargs.get("interval", "1D"),
            requested_adjustment=req_adj,
            effective_adjustment=eff_adj,
            adjustment_fallback_reason=fb,
            requested_session_type=kwargs.get("session_type", "regular"),
            effective_session_type=None,
            data_server="prodata",
            pagination_stop="reached_from",
            pages_fetched=1,
            dropped_rows_upstream=0,
            dropped_rows_local=0,
            duplicates_removed=0,
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            feed_delay_sec=0,
            fetched_at_utc="2026-12-22T01:00:00+00:00",
            retry_attempts=0,
            raw_symbol_info={"id": ident.canonical_symbol},
            raw_provider_timestamps=[int(ts.timestamp()) for ts in work.index],
            sent_session_type=kwargs.get("session_type", "regular"),
            session_verification_status="unverified_upstream_request_only",
        )


def _create_prev1_db(db_path: Path, *, uncheckpointed_wal: bool = False) -> sqlite3.Connection | None:
    """Creates a pre-v1 runs.db matching original schema (before Phase 2 migration)."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA wal_autocheckpoint=0")
    conn.execute("BEGIN")
    conn.execute(
        """
        CREATE TABLE runs (
            run_id TEXT PRIMARY KEY,
            created_at REAL NOT NULL,
            label TEXT NOT NULL,
            ticker TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            strategy TEXT NOT NULL,
            strategy_label TEXT NOT NULL,
            effective_start TEXT NOT NULL,
            effective_end TEXT NOT NULL,
            simulated_days INTEGER NOT NULL,
            config_json TEXT NOT NULL,
            metrics_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            ml_summary_json TEXT,
            equity_series_json TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        INSERT INTO runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "legacy_run_001",
            1700000000.0,
            "Legacy SPY MA",
            "SPY",
            "SPY",
            "MACrossover",
            "Dual MA Crossover",
            "2021-09-02",
            "2026-09-01",
            1254,
            json.dumps({"dataset_id": "SPY", "strategy": "MACrossover", "params": {"short_window": 20, "long_window": 50}}),
            json.dumps({"total_return": 0.1854, "sharpe_ratio": 0.3623, "starting_capital": 100000.0}),
            json.dumps({"dataset_id": "SPY", "ticker": "SPY", "params": {"short_window": 20, "long_window": 50}}),
            None,
            json.dumps([{"date": "2021-09-02", "equity": 100000.0, "drawdown": 0.0, "benchmark_equity": 100000.0}]),
        ),
    )
    conn.execute("COMMIT")
    conn.execute("PRAGMA wal_checkpoint(FULL)")
    if uncheckpointed_wal:
        # Insert committed row held ONLY in WAL (wal_autocheckpoint=0, connection stays open)
        conn.execute("BEGIN")
        conn.execute(
            "INSERT INTO runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "wal_only_row_002",
                1700000100.0,
                "WAL Uncheckpointed Run",
                "AAPL",
                "AAPL",
                "RSIMeanReversion",
                "RSI Mean Reversion",
                "2022-01-03",
                "2025-12-31",
                500,
                json.dumps({"dataset_id": "AAPL", "strategy": "RSIMeanReversion"}),
                json.dumps({"total_return": 0.25, "starting_capital": 100000.0}),
                json.dumps({"dataset_id": "AAPL", "ticker": "AAPL"}),
                None,
                json.dumps([{"date": "2022-01-03", "equity": 100000.0, "drawdown": 0.0, "benchmark_equity": 100000.0}]),
            ),
        )
        conn.execute("COMMIT")
        return conn
    conn.close()
    return None


class TestPhase2DataRoutingAndCompatibility(unittest.TestCase):
    def test_distinct_legacy_and_tv_identities_no_shadowing(self):
        ds = engine.list_datasets()
        by_id = {d["id"]: d for d in ds}
        self.assertIn(LEGACY_SPY_ID, by_id)
        self.assertEqual(by_id[LEGACY_SPY_ID]["source"], "legacy_csv")
        self.assertEqual(by_id[LEGACY_SPY_ID]["rows"], 1254)
        self.assertIn("LEGACY_CSV:SPY", by_id)
        self.assertEqual(by_id["LEGACY_CSV:SPY"]["source"], "legacy_csv_local")
        self.assertEqual(by_id["LEGACY_CSV:SPY"]["rows"], 1325)
        for stem in ("SPY", "AAPL", "AMZN", "NVDA", "GOOGL", "TSLA"):
            self.assertIn(f"{LEGACY_CSV_PREFIX}{stem}", by_id)
        self.assertIn("AMEX:SPY", by_id)
        self.assertEqual(by_id["AMEX:SPY"]["source"], "tradingview")

        # Bare SPY routes to AMEX:SPY (never shadowed by SPY_5_years or data/SPY.csv)
        stub_df = _make_ohlcv_dates(periods=80, base=500.0)
        prov = _StubProvider({"AMEX:SPY": stub_df})
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(stub_df))
            with patch.dict(sys.modules, {"yfinance": None}):
                s_d, e_d = _date_bounds(stub_df)
                tkr, df, meta_prov = engine._load_dataset_impl("SPY", start_date=s_d, end_date=e_d, cache=cache)
            self.assertEqual(tkr, "AMEX:SPY")
            self.assertEqual(len(df), 80)
            self.assertEqual(meta_prov["provider"], "tradingview")
            self.assertEqual(meta_prov["canonical_symbol"], "AMEX:SPY")

    def test_datapipeline_aliases_conflicts_multi_ticker_and_no_volume_ffill(self):
        df_a = _make_ohlcv_dates(periods=40, base=100.0)
        df_a.iloc[5, df_a.columns.get_loc("Volume")] = np.nan
        df_b = _make_ohlcv_dates(periods=40, base=200.0)
        prov = _StubProvider({"AMEX:SPY": df_a, "NASDAQ:AAPL": df_b})
        s_a, e_a = _date_bounds(df_a)
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(df_a))
            # Single ticker with matching alias
            dp1 = DataPipeline(s_a, e_a, "1d", "AMEX:SPY", interval="1D", cache=cache)
            out1 = dp1.download_data(save_csv=False)
            self.assertTrue(pd.isna(out1["Volume"].iloc[5]))  # NEVER forward-filled!

            # Multi-ticker MultiIndex compatibility
            dp2 = DataPipeline(s_a, e_a, "1D", tickers=["AMEX:SPY", "NASDAQ:AAPL"], cache=cache)
            out2 = dp2.download_data(save_csv=False)
            self.assertIsInstance(out2.columns, pd.MultiIndex)
            p_multi = Pipeline(out2, ticker="AMEX:SPY", feature_set="basic")
            self.assertIn("Close", p_multi.df.columns)

            # Conflicting aliases raise ValueError
            with self.assertRaises(ValueError):
                DataPipeline("2024-01-02", "2024-03-01", "1d", "AMEX:SPY", interval="daily_bad_xyz", cache=cache)
            with self.assertRaises(ValueError):
                DataPipeline("2024-01-02", "2024-03-01", "1d", ticker="AAPL", tickers=["MSFT"], cache=cache)

            # Protected legacy overwrite refused
            with self.assertRaises(ValueError):
                assert_safe_export_path(REPO_ROOT / "data" / "SPY.csv")
            with self.assertRaises(ValueError):
                assert_safe_export_path(REPO_ROOT / "Trading Strategies Backtesting System" / "SPY_5_years")

    def test_daily_interval_normalization_and_unsupported_rejection(self):
        for ok in ("1d", "1D", "d", "D", "daily", "day"):
            self.assertEqual(normalize_daily_interval(ok), "1D")
        for bad in ("1m", "5m", "15m", "1h", "4h", "1W", "3h", "180m"):
            with self.assertRaises(UnsupportedIntervalError):
                normalize_daily_interval(bad)

    def test_crypto_unadjusted_fallback_and_fx_session_mapping(self):
        btc_df = _make_ohlcv_dates(start="2024-06-01", periods=30, freq="D", base=60000.0)
        fx_dates = pd.date_range("2025-01-05", periods=5, freq="D")  # Sun..Thu UTC 22:00 -> Mon..Fri session
        fx_df = pd.DataFrame(
            {"Open": 1.05, "High": 1.06, "Low": 1.04, "Close": 1.055, "Volume": 0.0},
            index=pd.DatetimeIndex([pd.Timestamp(f"{d.strftime('%Y-%m-%d')}T22:00:00Z") for d in fx_dates], tz="UTC"),
        )
        prov = _StubProvider({"COINBASE:BTCUSD": btc_df, "FX_IDC:EURUSD": fx_df})
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov)
            _, _, btc_prov = engine._load_dataset_impl(
                "COINBASE:BTCUSD", start_date="2024-06-01", end_date="2024-06-30", adjustment="dividends", cache=cache
            )
            self.assertEqual(btc_prov["effective_adjustment_public"], "unadjusted")
            self.assertIsNotNone(btc_prov["adjustment_fallback_reason"])

            # Verify FX session date mapping (Sunday 22:00 UTC -> Monday session date)
            mapped = to_daily_session_df(fx_df, calendar_id="FX_24_5")
            self.assertEqual(mapped.index[0].strftime("%Y-%m-%d"), "2025-01-06")

    def test_offline_cache_miss_and_replay_safety(self):
        df = _make_ohlcv_dates(periods=90, base=100.0)
        prov = _StubProvider({"AMEX:SPY": df})
        s_d, e_d = _date_bounds(df)
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(df))
            with self.assertRaises(CacheMissError):
                engine._load_dataset_impl("AMEX:SPY", start_date=s_d, end_date=e_d, cache_only=True, cache=cache)

            res1 = engine.run_backtest(
                {"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}},
                cache=cache,
            )
            p1 = res1.metadata["data_provenance"]
            sha = p1["snapshot_sha256"]
            mid = p1["replay_manifest_id"]

            # Replay succeeds identically with 0 extra provider calls
            calls_before = len(prov.calls)
            res_rep = engine.run_backtest(
                {
                    "dataset_id": "AMEX:SPY",
                    "start_date": s_d,
                    "end_date": e_d,
                    "strategy": "MACrossover",
                    "params": {"short_window": 5, "long_window": 15},
                    "snapshot_sha256": sha,
                    "replay_manifest_id": mid,
                    "expected_dataset_version": p1["dataset_version"],
                },
                cache=cache,
            )
            self.assertEqual(len(prov.calls), calls_before)
            self.assertEqual(res_rep.metadata["data_provenance"]["served_from"], "manifest_replay")
            self.assertEqual(res_rep.metrics["total_return"], res1.metrics["total_return"])

            # Invalid SHA (incl trailing newline) rejected
            with self.assertRaises(ValueError):
                engine._load_dataset_impl("AMEX:SPY", snapshot_sha256=sha + "\n", replay_manifest_id=mid, cache=cache)

            # Missing pinned snapshot fails explicitly (no silent refresh!)
            with self.assertRaises(SnapshotNotFoundError):
                engine._load_dataset_impl("AMEX:SPY", snapshot_sha256="a" * 64, replay_manifest_id="b" * 64, cache=cache)

            # Wrong version rejected
            with self.assertRaises(SnapshotIdentityMismatchError):
                engine._load_dataset_impl(
                    "AMEX:SPY",
                    snapshot_sha256=sha,
                    replay_manifest_id=mid,
                    expected_dataset_version=999,
                    cache=cache,
                )

    def test_single_pinned_snapshot_in_sweep_and_wfa(self):
        df = _make_ohlcv_dates(periods=140, base=100.0)
        prov = _StubProvider({"AMEX:SPY": df})
        s_d, e_d = _date_bounds(df)
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(df))
            sw = sweep.run_parameter_sweep(
                {
                    "dataset_id": "AMEX:SPY",
                    "start_date": s_d,
                    "end_date": e_d,
                    "strategy": "MACrossover",
                    "x_axis": {"name": "short_window", "type": "integer", "min": 5, "max": 10, "steps": 2},
                    "y_axis": {"name": "long_window", "type": "integer", "min": 20, "max": 30, "steps": 2},
                },
                cache=cache,
            )
            self.assertEqual(len(prov.calls), 1)
            self.assertEqual(sw["metadata"]["data_provenance"]["canonical_symbol"], "AMEX:SPY")

            wfa = walk_forward.run_walk_forward_analysis(
                {"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "n_folds": 3, "train_ratio": 0.55},
                cache=cache,
            )
            self.assertEqual(len(prov.calls), 1)  # served from cache; single acquisition for entire WFA
            self.assertEqual(wfa["metadata"]["data_provenance"]["canonical_symbol"], "AMEX:SPY")


class TestPhase2SQLiteMigrationAndRetention(unittest.TestCase):
    """Covers all 15 mandatory §9.4 SQLite migration, backup, WAL, rollback, restore, and GC tests."""

    def test_01_fresh_initialization(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = RunHistoryStore(Path(tmp) / "fresh.db")
            try:
                self.assertEqual(store.get_schema_version(), 1)
                self.assertIsNone(store.last_backup_path)
                self.assertEqual(store.list_runs(), [])
                self.assertEqual(store.get_referenced_snapshot_shas("ohlcv"), set())
            finally:
                store.close()

    def test_02_to_06_09_10_prev1_migration_wal_backup_integrity_restore_idempotency(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "runs.db"
            # Leave committed uncheckpointed WAL row open while migrating!
            wal_conn = _create_prev1_db(db_path, uncheckpointed_wal=True)
            try:
                store = RunHistoryStore(db_path)
                try:
                    # 02 & 03: migrated + backup created
                    self.assertEqual(store.get_schema_version(), 1)
                    self.assertIsNotNone(store.last_backup_path)
                    self.assertTrue(store.last_backup_path.name.startswith("runs.db.pre_v1."))
                    self.assertTrue(store.last_backup_path.name.endswith(".bak"))

                    # 05: backup integrity check
                    chk = sqlite3.connect(f"file:{store.last_backup_path}?mode=ro", uri=True)
                    self.assertEqual(chk.execute("PRAGMA integrity_check").fetchone()[0], "ok")
                    # 04: backup captured the committed uncheckpointed WAL row!
                    b_ids = {r[0] for r in chk.execute("SELECT run_id FROM runs").fetchall()}
                    chk.close()
                    self.assertEqual(b_ids, {"legacy_run_001", "wal_only_row_002"})

                    # 10: historical rows, metrics, curves preserved + provider='legacy_unknown'
                    runs = {r["run_id"]: r for r in store.list_runs()}
                    self.assertEqual(set(runs.keys()), {"legacy_run_001", "wal_only_row_002"})
                    self.assertEqual(runs["legacy_run_001"]["provider"], "legacy_unknown")
                    self.assertIsNone(runs["legacy_run_001"]["canonical_symbol"])
                    self.assertAlmostEqual(runs["legacy_run_001"]["metrics"]["total_return"], 0.1854, places=4)
                    full = store.get_run("legacy_run_001")
                    self.assertEqual(full["equity_series"][0]["equity"], 100000.0)

                    # 06: repeated startup is idempotent (zero duplicate backups)
                    store2 = RunHistoryStore(db_path)
                    self.assertIsNone(store2.last_backup_path)
                    store2.close()

                    # 09: actual SQLite backup restoration proof
                    restored = Path(tmp) / "restored.db"
                    restore_from_backup(store.last_backup_path, restored)
                    rc = sqlite3.connect(f"file:{restored}?mode=ro", uri=True)
                    self.assertEqual(rc.execute("PRAGMA integrity_check").fetchone()[0], "ok")
                    r_ids = {r[0] for r in rc.execute("SELECT run_id FROM runs").fetchall()}
                    rc.close()
                    self.assertEqual(r_ids, {"legacy_run_001", "wal_only_row_002"})
                finally:
                    store.close()
            finally:
                if wal_conn is not None:
                    wal_conn.close()

    def test_07_concurrent_startup_serialization(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "runs.db"
            _create_prev1_db(db_path)
            errors: list[Exception] = []
            backups_created: list[Path] = []
            lk = threading.Lock()

            def _boot():
                try:
                    s = RunHistoryStore(db_path)
                    with lk:
                        if s.last_backup_path is not None:
                            backups_created.append(s.last_backup_path)
                    s.close()
                except Exception as exc:
                    with lk:
                        errors.append(exc)

            threads = [threading.Thread(target=_boot) for _ in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15)

            self.assertEqual(errors, [])
            self.assertEqual(len(backups_created), 1)  # serialized: migrated exactly once!

    def test_08_rollback_after_injected_migration_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "runs.db"
            _create_prev1_db(db_path)

            def _boom(conn, stage):
                raise RuntimeError("Injected migration failure")

            with self.assertRaises(RuntimeError):
                RunHistoryStore(db_path, migration_hook=_boom)

            # Verify ledger was NOT stamped and provider column rolled back cleanly
            c = sqlite3.connect(str(db_path))
            cols = {r[1] for r in c.execute("PRAGMA table_info(runs)").fetchall()}
            has_ledger = c.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
            ).fetchone()
            c.close()
            self.assertNotIn("provider", cols)
            self.assertIsNone(has_ledger)

    def test_11_to_14_atomic_snapshot_refs_rollback_gc_race_and_delete(self):
        df = _make_ohlcv_dates(periods=80, base=100.0)
        prov = _StubProvider({"AMEX:SPY": df})
        s_d, e_d = _date_bounds(df)
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(df))
            store = RunHistoryStore(Path(tmp) / "runs.db")
            try:
                res = engine.run_backtest(
                    {"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}},
                    cache=cache,
                )
                payload = res.to_dict()
                sha = payload["metadata"]["data_provenance"]["snapshot_sha256"]
                mid = payload["metadata"]["data_provenance"]["replay_manifest_id"]

                # 12: Failed registration rolls back BOTH runs and snapshot_refs
                def _fail_insert():
                    raise RuntimeError("boom during save_run")

                with self.assertRaises(RuntimeError):
                    store.save_run("r_fail", {"dataset_id": "AMEX:SPY"}, payload, cache=cache, _on_after_run_insert=_fail_insert)
                self.assertIsNone(store.get_run("r_fail"))
                self.assertEqual(store.list_snapshot_refs("r_fail"), [])

                # 11: Atomic run + snapshot_refs registration
                store.save_run("r_ok", {"dataset_id": "AMEX:SPY"}, payload, cache=cache)
                refs = store.list_snapshot_refs("r_ok")
                self.assertEqual(len(refs), 1)
                self.assertEqual(refs[0]["snapshot_sha256"], sha)
                self.assertEqual(refs[0]["replay_manifest_id"], mid)
                self.assertIn(sha, store.get_referenced_snapshot_shas("ohlcv"))

                # 13: Concurrent registration vs GC (zero deadlock, zero deleted referenced snapshots)
                race_errors: list[Exception] = []

                def _gc_worker():
                    try:
                        for _ in range(5):
                            cache.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                    except Exception as exc:
                        race_errors.append(exc)

                def _reg_worker(idx: int):
                    try:
                        store.save_run(f"r_race_{idx}", {"dataset_id": "AMEX:SPY"}, payload, cache=cache)
                    except Exception as exc:
                        race_errors.append(exc)

                t_gc = threading.Thread(target=_gc_worker)
                t_regs = [threading.Thread(target=_reg_worker, args=(i,)) for i in range(4)]
                t_gc.start()
                for t in t_regs:
                    t.start()
                t_gc.join(timeout=15)
                for t in t_regs:
                    t.join(timeout=15)

                self.assertEqual(race_errors, [])
                self.assertTrue((cache.snapshots_dir / f"{sha}.parquet").exists())

                # 14: Deleting runs removes snapshot_refs and allows GC to prune unreferenced blob
                for rid in ["r_ok", "r_race_0", "r_race_1", "r_race_2", "r_race_3"]:
                    store.delete_run(rid)
                self.assertEqual(store.list_snapshot_refs(), [])
                gc_out = cache.prune_unreferenced_snapshots(store, keep_latest_per_key=0, max_age_days=0.0)
                self.assertIn(gc_out["status"], {"ok", "completed", "pruned"})
            finally:
                store.close()

    def test_15_production_protected_files_intact(self):
        import phase0_readiness

        p0 = json.loads(PHASE0_EVIDENCE_PATH.read_text(encoding="utf-8"))
        prot = p0["protected_files_pre_phase0"]
        self.assertEqual(len(prot), 11)
        db_ref_path = REPO_ROOT / "docs" / "tradingview-rs" / "phase-2-db-integrity-reference.json"
        ok, probs, ref_obj = phase0_readiness.validate_accepted_db_integrity_reference(db_ref_path, prot, REPO_ROOT)
        self.assertTrue(ok, f"Accepted DB integrity reference check failed: {probs}")
        # Historical Phase 0 comparison MUST still expose the 3 documented data/runs.db* diffs
        raw_diffs = [
            rel for rel, info in prot.items()
            if not (REPO_ROOT / rel).exists()
            or hashlib.sha256((REPO_ROOT / rel).read_bytes()).hexdigest() != info["sha256"]
        ]
        self.assertEqual(sorted(raw_diffs), sorted(ref_obj["approved_exception_paths"]))
        # Negative checks: broadened exception, missing ref, altered parity rejected
        with tempfile.TemporaryDirectory() as tmp:
            ok_miss, probs_miss, _ = phase0_readiness.validate_accepted_db_integrity_reference(Path(tmp) / "missing.json", prot, REPO_ROOT)
            self.assertFalse(ok_miss)
            self.assertTrue(probs_miss)
            bad_ref = json.loads(json.dumps(ref_obj))
            bad_ref["approved_exception_paths"].append("data/SPY.csv")
            bad_p = REPO_ROOT / "docs" / "tradingview-rs" / ".tmp_bad_ref_check.json"
            try:
                bad_p.write_text(json.dumps(bad_ref), encoding="utf-8")
                ok_broad, probs_broad, _ = phase0_readiness.validate_accepted_db_integrity_reference(bad_p, prot, REPO_ROOT)
                self.assertFalse(ok_broad)
                self.assertTrue(any("approved_exception_paths" in m for m in probs_broad))
            finally:
                if bad_p.exists():
                    bad_p.unlink()


class TestPhase2FastApiAndSpaContainment(unittest.TestCase):
    def test_health_symbol_search_validation_and_spa_containment(self):
        with tempfile.TemporaryDirectory() as tmp:
            dist = Path(tmp) / "dist"
            (dist / "assets").mkdir(parents=True)
            (dist / "index.html").write_text("<html><body>SPA</body></html>")
            (dist / "assets" / "app.js").write_text("console.log('ok');")
            outside_secret = Path(tmp) / "secret.db"
            outside_secret.write_text("TOP_SECRET")
            # Symlink escape attempt
            os.symlink(outside_secret, dist / "escape.txt")

            class _MockResolver:
                def search(self, query: str, *, limit: int = 15):
                    if query == "FAIL":
                        raise SymbolResolutionError("upstream down")
                    return [CURATED_SYMBOLS["SPY"]][:limit]

            df = _make_ohlcv_dates(periods=60)
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=_StubProvider({"AMEX:SPY": df}))
            app = fastapi_app_mod.create_app(
                db_path=Path(tmp) / "runs.db",
                cache=cache,
                resolver=_MockResolver(),
                frontend_dist=dist,
            )
            client = TestClient(app)
            try:
                # /api/health fields
                rh = client.get("/api/health")
                self.assertEqual(rh.status_code, 200)
                hb = rh.json()
                self.assertEqual(hb["provider"], "tradingview-rs")
                self.assertIn("tradingview_rs_version", hb)
                self.assertIn("auth_mode", hb)
                self.assertIn("data_server", hb)
                self.assertIn("feed_delay_note", hb)

                # /api/symbols/search
                rs = client.get("/api/symbols/search?q=SPY&limit=5")
                self.assertEqual(rs.status_code, 200)
                self.assertEqual(rs.json()["results"][0]["canonical_symbol"], "AMEX:SPY")
                self.assertEqual(client.get("/api/symbols/search?q=../etc&limit=5").status_code, 422)
                self.assertEqual(client.get("/api/symbols/search?q=FAIL&limit=5").status_code, 503)

                # FiniteFloat rejection including nested params
                bad_nan = '{"dataset_id":"AMEX:SPY","strategy":"MACrossover","starting_capital":NaN}'
                self.assertEqual(client.post("/api/backtest", content=bad_nan, headers={"Content-Type": "application/json"}).status_code, 422)
                bad_inf = '{"dataset_id":"AMEX:SPY","strategy":"MACrossover","params":{"short_window":Infinity}}'
                self.assertEqual(client.post("/api/backtest", content=bad_inf, headers={"Content-Type": "application/json"}).status_code, 422)

                # Duplicate portfolio run_ids -> 422
                rp = client.post("/api/portfolio/build", json={"run_ids": ["a", "a"], "weighting": "equal"})
                self.assertEqual(rp.status_code, 422)

                # Blacklisted interval and non-daily legacy CSV interval rejected with 422
                self.assertEqual(client.post("/api/backtest", json={"dataset_id": "AMEX:SPY", "interval": "3h"}).status_code, 422)
                self.assertEqual(client.post("/api/backtest", json={"dataset_id": "LEGACY:SPY_5Y", "interval": "1h"}).status_code, 422)

                # SPA containment (traversal, encoded traversal, symlink escape)
                self.assertEqual(client.get("/").status_code, 200)
                self.assertEqual(client.get("/history").status_code, 200)
                self.assertEqual(client.get("/assets/app.js").status_code, 200)
                for attack in ("/%2e%2e/data/runs.db", "/%2fetc%2fpasswd", "/escape.txt", "/../secret.db"):
                    resp = client.get(attack)
                    self.assertEqual(resp.status_code, 404, f"Expected 404 for {attack}, got {resp.status_code}")

                # Deterministic job cancellation produces zero saved runs & zero snapshot_refs (P2-09)
                gate = threading.Event()
                orig_rb = app.state.job_manager.cache.get_ohlcv

                def _slow_get(*args, **kwargs):
                    gate.wait(timeout=2.0)
                    return orig_rb(*args, **kwargs)

                with patch.object(app.state.job_manager.cache, "get_ohlcv", side_effect=_slow_get):
                    r_job = client.post("/api/runs", json={"dataset_id": "AMEX:SPY", "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}})
                    self.assertEqual(r_job.status_code, 200)
                    jid = r_job.json()["run_id"]
                    c_resp = client.post(f"/api/jobs/{jid}/cancel")
                    self.assertEqual(c_resp.status_code, 200)
                    gate.set()
                    job_info = {}
                    for _ in range(80):
                        job_info = client.get(f"/api/jobs/{jid}").json()
                        if job_info.get("status") in ("cancelled", "failed", "completed"):
                            break
                        time.sleep(0.05)
                self.assertEqual(job_info.get("status"), "cancelled", f"Expected cancelled, got {job_info}")
                self.assertIsNone(app.state.history_store.get_run(jid))
                self.assertEqual(app.state.history_store.list_snapshot_refs(jid), [])
            finally:
                app.state.job_manager.shutdown(wait=True)
                app.state.history_store.close()


class TestPhase2BaselinesCliAndNotebook(unittest.TestCase):
    def test_ml_feature_ordering_and_flat_zero_volume_boundaries(self):
        dates = pd.date_range("2023-01-02", periods=90, freq="B")
        flat_df = pd.DataFrame(
            {"Open": 100.0, "High": 100.0, "Low": 100.0, "Close": 100.0, "Volume": 0.0},
            index=dates,
        )
        p4 = Pipeline(flat_df, feature_set="basic")
        p4.generate_features()
        self.assertEqual(p4.feature_names, ["ret_5d", "vol_20d", "rsi_14", "sma50_ratio"])
        self.assertEqual(float(p4.df["rsi_14"].iloc[-1]), 0.0)

        p14 = Pipeline(flat_df, feature_set="extended")
        p14.generate_features()
        self.assertEqual(len(p14.feature_names), 14)
        self.assertEqual(float(p14.df["volume_ratio"].iloc[-1]), 0.0)
        self.assertEqual(float(p14.df["vol_regime"].iloc[-1]), 0.0)

    def test_baseline_b_offline_deterministic_reproduction(self):
        """P2-07: Verifies fixture integrity (1,254 bars + content_sha256) and ALL 37 frozen Baseline B values."""
        from ensemble_models import _roc_auc_np
        from sklearn.metrics import roc_auc_score

        self.assertTrue(BASELINE_B_PATH.exists(), "Baseline B fixture missing")
        fix = json.loads(BASELINE_B_PATH.read_text(encoding="utf-8"))
        self.assertEqual(fix["split_policy"], "legacy_v1_phase2_pre_purged_v2")
        self.assertEqual(fix["returned_summary"]["canonical_symbol"], "AMEX:SPY")
        bars = fix["bars_utc"]
        self.assertEqual(len(bars), 1254)
        self.assertEqual(len(bars), fix["returned_summary"]["row_count"])

        idx = pd.DatetimeIndex(
            [dt.datetime.fromtimestamp(b["timestamp"], tz=UTC) for b in bars],
            tz="UTC",
            name="timestamp_utc",
        )
        utc_df = pd.DataFrame(
            {
                "Open": [b["open"] for b in bars],
                "High": [b["high"] for b in bars],
                "Low": [b["low"] for b in bars],
                "Close": [b["close"] for b in bars],
                "Volume": [np.nan if b["volume"] is None else b["volume"] for b in bars],
            },
            index=idx,
        )
        session_df = to_daily_session_df(utc_df, calendar_id="XNYS")
        self.assertEqual(len(session_df), 1254)
        self.assertEqual(session_df.index.min().strftime("%Y-%m-%d"), fix["returned_summary"]["first_session_date"])
        self.assertEqual(session_df.index.max().strftime("%Y-%m-%d"), fix["returned_summary"]["last_session_date"])
        self.assertTrue(session_df.index.is_monotonic_increasing)
        self.assertFalse(session_df.index.has_duplicates)

        # Recompute content_sha256 independently from session_df (matching capture_tv_baseline_b.py)
        payload = [
            {
                "date": ts.strftime("%Y-%m-%d"),
                "Open": round(float(row["Open"]), 10),
                "High": round(float(row["High"]), 10),
                "Low": round(float(row["Low"]), 10),
                "Close": round(float(row["Close"]), 10),
                "Volume": None if pd.isna(row["Volume"]) else float(row["Volume"]),
            }
            for ts, row in session_df.iterrows()
        ]
        recomputed_sha = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        self.assertEqual(recomputed_sha, fix["returned_summary"]["content_sha256"])

        checked_count = 0
        prov = _StubProvider({"AMEX:SPY": utc_df})
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(
                cache_root=Path(tmp) / "tv_cache",
                provider=prov,
                clock_fn=lambda: dt.datetime(2026, 9, 2, 12, 0, 0, tzinfo=UTC),
            )
            # 1. MACrossover_20_50 (6 values)
            ma = engine.run_backtest(
                {
                    "dataset_id": "AMEX:SPY",
                    "start_date": fix["requested_params"]["start_date"],
                    "end_date": fix["requested_params"]["end_date"],
                    "strategy": "MACrossover",
                    "starting_capital": 100_000.0,
                    "commission_pct": 0.0,
                    "slippage_bps": 0.0,
                    "params": {"short_window": 20, "long_window": 50},
                },
                cache=cache,
            )
            exp_ma = fix["expected_strategies"]["MACrossover_20_50"]
            for k in ("total_return", "sharpe_ratio", "max_drawdown", "win_rate", "benchmark_return"):
                self.assertAlmostEqual(float(ma.metrics[k]), float(exp_ma[k]), places=8, msg=f"MA.{k}")
                checked_count += 1
            self.assertEqual(int(ma.metrics["total_trades"]), int(exp_ma["total_trades"]))
            checked_count += 1

            # 2. RSIMeanReversion_14_30_70 (6 values)
            rsi = engine.run_backtest(
                {
                    "dataset_id": "AMEX:SPY",
                    "start_date": fix["requested_params"]["start_date"],
                    "end_date": fix["requested_params"]["end_date"],
                    "strategy": "RSIMeanReversion",
                    "starting_capital": 100_000.0,
                    "commission_pct": 0.0,
                    "slippage_bps": 0.0,
                    "params": {"time_window": 14, "oversold": 30, "overbought": 70},
                },
                cache=cache,
            )
            exp_rsi = fix["expected_strategies"]["RSIMeanReversion_14_30_70"]
            for k in ("total_return", "sharpe_ratio", "max_drawdown", "win_rate", "benchmark_return"):
                self.assertAlmostEqual(float(rsi.metrics[k]), float(exp_rsi[k]), places=8, msg=f"RSI.{k}")
                checked_count += 1
            self.assertEqual(int(rsi.metrics["total_trades"]), int(exp_rsi["total_trades"]))
            checked_count += 1

            # 3. MLHybrid_LogReg_Basic (5 values — explicit pinned offline legacy_v1 replay)
            ma_prov = ma.metadata["data_provenance"]
            hyb = engine.run_backtest(
                {
                    "dataset_id": "AMEX:SPY",
                    "start_date": fix["requested_params"]["start_date"],
                    "end_date": fix["requested_params"]["end_date"],
                    "strategy": "MLHybridStrategy",
                    "starting_capital": 100_000.0,
                    "commission_pct": 0.0,
                    "slippage_bps": 0.0,
                    "cache_only": True,
                    "snapshot_sha256": ma_prov["snapshot_sha256"],
                    "replay_manifest_id": ma_prov["replay_manifest_id"],
                    "params": {
                        "base_strategy": "MACrossover",
                        "short_window": 20,
                        "long_window": 50,
                        "model_type": "logistic_regression",
                        "feature_set": "basic",
                        "split_policy": "legacy_v1",
                        "n_epochs": 1000,
                        "threshold": 0.22,
                        "smooth_window": 3,
                    },
                },
                cache=cache,
            )
            exp_hyb = fix["expected_strategies"]["MLHybrid_LogReg_Basic"]
            for k in ("total_return", "sharpe_ratio", "max_drawdown"):
                self.assertAlmostEqual(float(hyb.metrics[k]), float(exp_hyb[k]), places=8, msg=f"HYB.{k}")
                checked_count += 1
            self.assertEqual(int(hyb.metrics["total_trades"]), int(exp_hyb["total_trades"]))
            checked_count += 1
            self.assertAlmostEqual(float(hyb.ml_diagnostics["classification"]["roc_auc"]), float(exp_hyb["roc_auc"]), places=8)
            checked_count += 1

            # 4 & 5. basic_4f (10 values) and extended_14f (10 values)
            for fs_key, fs_name in (("basic_4f", "basic"), ("extended_14f", "extended")):
                exp_ml = fix["expected_ml_logreg"][fs_key]
                pipe = Pipeline(session_df.copy(), ticker="AMEX:SPY", feature_set=fs_name, split_policy="legacy_v1")
                pipe.generate_features()
                pipe.generate_target(horizon=5)
                pipe.clean_and_prepare()
                X_tr, X_te, y_tr, y_te = pipe.train_test_split_scale(train_ratio=0.8)
                clf = LogisticRegression(learning_rate=0.05, n_epochs=3000, class_weight="balanced")
                clf.fit(X_tr, y_tr)
                probs = clf.predict_proba(X_te)
                preds_raw = (probs >= 0.22).astype(int)
                preds_sm = clf.predict(X_te, threshold=0.22, smooth_window=3)
                ev_raw = clf.evaluate(y_te, preds_raw)
                ev_sm = clf.evaluate(y_te, preds_sm)
                p_sm = np.array([np.mean(probs[max(0, i - 2):i + 1]) for i in range(len(probs))])
                auc_raw_sk = float(roc_auc_score(y_te, probs))
                auc_sm_sk = float(roc_auc_score(y_te, p_sm))
                # Independent cross-check vs repo _roc_auc_np
                self.assertAlmostEqual(auc_raw_sk, _roc_auc_np(y_te, probs), places=12)
                self.assertAlmostEqual(auc_sm_sk, _roc_auc_np(y_te, p_sm), places=12)

                self.assertEqual(fs_name, exp_ml["feature_set"]); checked_count += 1
                self.assertEqual(len(pipe.feature_names), exp_ml["feature_count"]); checked_count += 1
                self.assertEqual(list(pipe.feature_names), exp_ml["feature_names"]); checked_count += 1
                self.assertEqual(int(len(X_tr)), exp_ml["train_rows"]); checked_count += 1
                self.assertEqual(int(len(X_te)), exp_ml["test_rows"]); checked_count += 1
                self.assertAlmostEqual(float(ev_raw["Accuracy"]), exp_ml["accuracy_raw"], places=8); checked_count += 1
                self.assertAlmostEqual(float(ev_sm["Accuracy"]), exp_ml["accuracy_smoothed"], places=8); checked_count += 1
                self.assertAlmostEqual(auc_raw_sk, exp_ml["roc_auc_raw"], places=8); checked_count += 1
                self.assertAlmostEqual(auc_sm_sk, exp_ml["roc_auc_smoothed"], places=8); checked_count += 1
                self.assertAlmostEqual(float(np.mean(y_te == 1)), exp_ml["baseline_accuracy"], places=8); checked_count += 1

        self.assertEqual(checked_count, 37, f"Expected all 37 frozen Baseline B values verified, got {checked_count}")

    def test_cli_success_partial_failure_alias_conflict_and_phase4_flags(self):
        df = _make_ohlcv_dates(periods=40)
        s_d, e_d = _date_bounds(df)
        prov = _StubProvider({"AMEX:SPY": df})
        prov.fail_symbols.add("NASDAQ:BAD")
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "exports"
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(df))

            # Partial failure preserves succeeded AMEX:SPY and reports NASDAQ:BAD
            rc = fetch_data_cli.main(
                [
                    "--tickers", "AMEX:SPY", "NASDAQ:BAD",
                    "--intervals", "1D", "--interval", "1d",
                    "--start", s_d, "--end", e_d,
                    "--format", "csv", "--out-dir", str(out_dir),
                ],
                cache=cache,
            )
            self.assertEqual(rc, 1)
            self.assertTrue((out_dir / "AMEX_SPY_1D.csv").exists())

            # Full success with parquet export
            rc_ok = fetch_data_cli.main(
                ["--tickers", "AMEX:SPY", "--start", s_d, "--end", e_d, "--format", "parquet", "--out-dir", str(out_dir)],
                cache=cache,
            )
            self.assertEqual(rc_ok, 0)
            self.assertTrue((out_dir / "AMEX_SPY_1D.parquet").exists())

            # Conflicting alias and path traversal exit 2 (Phase 4 implemented --with-fundamentals / --with-calendar)
            self.assertEqual(fetch_data_cli.main(["--tickers", "AMEX:SPY", "--intervals", "1D", "--interval", "1W", "--start", "2024-01-02", "--end", "2024-03-01"], cache=cache), 2)
            self.assertEqual(fetch_data_cli.main(["--tickers", "AMEX:SPY", "--start", "2024-01-02", "--end", "2024-03-01", "--out-dir", "../escape"], cache=cache), 2)
            # Phase 4: verify --with-fundamentals skips non-equity ETF cleanly without crashing
            self.assertEqual(fetch_data_cli.main(["--tickers", "AMEX:SPY", "--start", "2024-01-02", "--end", "2024-03-01", "--with-fundamentals"], cache=cache), 0)

    def test_notebook_chapter1_cells_execute_in_isolation(self):
        """P2-08: Executes actual migrated TV acquisition cell (offline populated cache) AND legacy Chapters 2-6."""
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import socket

        nb = json.loads((BACKTEST_DIR / "TradingNotebook.ipynb").read_text(encoding="utf-8"))
        fix = json.loads(BASELINE_B_PATH.read_text(encoding="utf-8"))
        bars = fix["bars_utc"]
        idx = pd.DatetimeIndex(
            [dt.datetime.fromtimestamp(b["timestamp"], tz=UTC) for b in bars],
            tz="UTC",
            name="timestamp_utc",
        )
        utc_df = pd.DataFrame(
            {
                "Open": [b["open"] for b in bars],
                "High": [b["high"] for b in bars],
                "Low": [b["low"] for b in bars],
                "Close": [b["close"] for b in bars],
                "Volume": [np.nan if b["volume"] is None else b["volume"] for b in bars],
            },
            index=idx,
        )

        with tempfile.TemporaryDirectory(prefix="qb_nb_iso_") as tmp:
            cache_root = Path(tmp) / "tv_cache"
            pop_prov = _StubProvider({"AMEX:SPY": utc_df})
            pop_cache = MarketDataCache(
                cache_root=cache_root,
                provider=pop_prov,
                clock_fn=lambda: dt.datetime(2026, 9, 2, 12, 0, 0, tzinfo=UTC),
            )
            pop_cache.get_ohlcv(
                "AMEX:SPY",
                interval="1D",
                start_date=fix["requested_params"]["start_date"],
                end_date=fix["requested_params"]["end_date"],
                adjustment="dividends",
                session_type="regular",
            )
            ns: dict = {}

            def _block_net(*args, **kwargs):
                raise RuntimeError("Network forbidden during offline notebook test")

            with (
                patch.dict(os.environ, {"RUN_NOTEBOOK_LIVE_TV": "0", "QUANT_TV_CACHE_ROOT": str(cache_root), "MPLBACKEND": "Agg"}),
                patch.object(socket, "create_connection", side_effect=_block_net),
                patch.object(plt, "show", return_value=None),
            ):
                old_cwd = os.getcwd()
                os.chdir(str(REPO_ROOT))
                try:
                    # Execute Chapter 1: imports (1), legacy SPY_5Y (3), migrated TV AMEX:SPY (4)
                    for idx_c in (1, 3, 4):
                        code = "".join(nb["cells"][idx_c]["source"]).replace("display(", "print(")
                        exec(compile(code, f"TradingNotebook.ipynb#cell{idx_c}", "exec"), ns)
                    # Execute legacy Chapters 2-4 downstream workflows on df_spy (cells 6, 7, 9, 10, 11, 13, 14, 15)
                    for idx_c in (6, 7, 9, 10, 11, 13, 14, 15):
                        code = "".join(nb["cells"][idx_c]["source"]).replace("display(", "print(")
                        exec(compile(code, f"TradingNotebook.ipynb#cell{idx_c}", "exec"), ns)
                finally:
                    os.chdir(old_cwd)
                    plt.close("all")

        # Verify legacy Chapter 1 & migrated TV Chapter 1 BOTH executed on real data
        self.assertEqual(len(ns["df_spy"]), 1254)
        self.assertIn("df_tv_spy", ns)
        self.assertEqual(len(ns["df_tv_spy"]), 1254)
        prov_tv = ns["tv_demo_pipeline"].last_provenance.get("AMEX:SPY")
        self.assertIsNotNone(prov_tv)
        self.assertEqual(prov_tv.provider, "tradingview")
        self.assertEqual(prov_tv.canonical_symbol, "AMEX:SPY")
        self.assertIsNotNone(prov_tv.snapshot_sha256)
        self.assertIsNotNone(prov_tv.replay_manifest_id)
        # Downstream calculations on migrated TradingView df_tv_spy
        tv_ma = ns["Backtest"](ns["df_tv_spy"].copy(), ns["MACrossover"](ns["df_tv_spy"].copy(), 20, 50), starting_cash=100_000.0)
        tv_ma.run()
        self.assertAlmostEqual(
            float(tv_ma.cal_metrics()["Total returns"]),
            float(fix["expected_strategies"]["MACrossover_20_50"]["total_return"]),
            places=6,
        )
        tv_pipe = Pipeline(ns["df_tv_spy"].copy(), ticker="AMEX:SPY", feature_set="basic")
        tv_pipe.generate_features()
        self.assertEqual(tv_pipe.feature_names, ["ret_5d", "vol_20d", "rsi_14", "sma50_ratio"])

    def test_notebook_chapter6_workflows_legacy_and_tradingview(self):
        """P2-08A: Executes real unmodified Chapter 6 cells (18, 20, 22, 24, 26, 28) on BOTH legacy & TV data."""
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import socket
        import torch

        nb_path = BACKTEST_DIR / "TradingNotebook.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        fix = json.loads(BASELINE_B_PATH.read_text(encoding="utf-8"))
        bars = fix["bars_utc"]
        idx = pd.DatetimeIndex(
            [dt.datetime.fromtimestamp(b["timestamp"], tz=UTC) for b in bars],
            tz="UTC",
            name="timestamp_utc",
        )
        tv_df = pd.DataFrame(
            {
                "Open": [b["open"] for b in bars],
                "High": [b["high"] for b in bars],
                "Low": [b["low"] for b in bars],
                "Close": [b["close"] for b in bars],
                "Volume": [np.nan if b["volume"] is None else b["volume"] for b in bars],
            },
            index=idx,
        )
        prov = _StubProvider({"AMEX:SPY": tv_df})

        def _exec_cells(ns_dict, cell_indices):
            for idx_c in cell_indices:
                code = "".join(nb["cells"][idx_c]["source"]).replace("display(", "print(")
                exec(compile(code, f"TradingNotebook.ipynb#cell{idx_c}", "exec"), ns_dict)

        def _block_net(*args, **kwargs):
            raise RuntimeError("Network forbidden during offline notebook Chapter 6 test")

        with tempfile.TemporaryDirectory(prefix="qb_nb_ch6_") as tmp:
            cache_root = Path(tmp) / "tv_cache"
            cache = MarketDataCache(
                cache_root=cache_root,
                provider=prov,
                clock_fn=lambda: dt.datetime(2026, 9, 2, 12, 0, 0, tzinfo=UTC),
            )
            cache.get_ohlcv(
                "AMEX:SPY",
                interval="1D",
                start_date=fix["requested_params"]["start_date"],
                end_date=fix["requested_params"]["end_date"],
                adjustment="dividends",
                session_type="regular",
            )
            with (
                patch.dict(os.environ, {"QUANT_TV_CACHE_ROOT": str(cache_root), "RUN_NOTEBOOK_LIVE_TV": "0", "MPLBACKEND": "Agg"}),
                patch.object(socket, "create_connection", side_effect=_block_net),
                patch.object(plt, "show", return_value=None),
            ):
                old_cwd = os.getcwd()
                os.chdir(str(REPO_ROOT))
                try:
                    # Path A: Full legacy Chapters 1-4 + Chapter 6 (18, 20, 22, 24, 26, 28)
                    np.random.seed(42)
                    torch.manual_seed(42)
                    ns_leg: dict = {"__name__": "__main__", "display": print}
                    _exec_cells(ns_leg, (1, 3, 4, 6, 7, 9, 10, 11, 13, 14, 15, 18, 20, 22, 24, 26, 28))

                    # Path B: Migrated TradingView Baseline B df_tv_spy through Chapters 2-4 + Chapter 6
                    np.random.seed(42)
                    torch.manual_seed(42)
                    ns_tv: dict = {"__name__": "__main__", "display": print}
                    _exec_cells(ns_tv, (1, 3, 4))
                    self.assertEqual(len(ns_tv["df_tv_spy"]), 1254)
                    tv_naive = ns_tv["df_tv_spy"].copy()
                    if tv_naive.index.tz is not None:
                        tv_naive.index = tv_naive.index.tz_convert("America/New_York").tz_localize(None).normalize()
                    ns_tv["df_spy"] = tv_naive
                    _exec_cells(ns_tv, (6, 7, 9, 10, 11, 13, 14, 15, 18, 20, 22, 24, 26, 28))
                finally:
                    os.chdir(old_cwd)
                    plt.close("all")

        expected_14f = fix["expected_ml_logreg"]["extended_14f"]["feature_names"]
        expected_models = {"LogisticRegression (14F)", "MLP", "LSTM", "GRU", "1D-CNN", "Transformer"}
        for label, ns in (("legacy", ns_leg), ("tradingview", ns_tv)):
            with self.subTest(data_source=label):
                self.assertEqual(ns["ext_pipe"].feature_names, expected_14f)
                self.assertEqual(ns["X_te_3d"].ndim, 3)
                self.assertEqual(ns["X_te_3d"].shape[1:], (20, 14))
                self.assertEqual(set(ns["trained_models"].keys()), expected_models)
                for m_name, mdl in ns["dl_only_models"].items():
                    self.assertTrue(len(mdl.train_loss_history) > 0, f"{label}/{m_name} empty train loss")
                    self.assertTrue(all(np.isfinite(mdl.train_loss_history)), f"{label}/{m_name} non-finite loss")
                cls_df = ns["cls_benchmark_df"]
                self.assertEqual(len(cls_df), 7)
                for col in ("Accuracy (%)", "ROC-AUC", "PR-AP"):
                    self.assertTrue(np.all(np.isfinite(cls_df[col].to_numpy(dtype=float))), f"{label} {col} non-finite")
                for m_name, p_arr in ns["models_probs_dict"].items():
                    self.assertTrue(np.all(np.isfinite(p_arr)), f"{label}/{m_name} non-finite probs")
                self.assertIsNotNone(ns.get("fig_perm_imp"))
                self.assertIsNotNone(ns.get("fig_attn"))
                self.assertIsNotNone(ns.get("fig_barcode"))
                self.assertIsNotNone(ns.get("fig_frontier"))
                mdt = ns["master_dl_table"]
                self.assertGreaterEqual(len(mdt), 9)
                for col in ("Final Portfolio ($)", "Total Return (%)", "Max Drawdown (%)"):
                    self.assertTrue(np.all(np.isfinite(mdt[col].to_numpy(dtype=float))), f"{label} {col} non-finite")

    def test_matched_input_numerical_parity(self):
        """P2-07: Complete matched-input parity across OHLCV, 4F/14F features, target, splits, RSI, LR, MLHybrid."""
        from sklearn.metrics import roc_auc_score

        _, leg_df, _ = engine._load_dataset_impl(LEGACY_SPY_ID)
        s_d, e_d = _date_bounds(leg_df)
        prov = _StubProvider({"AMEX:SPY": leg_df.copy()})
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(leg_df))
            _, tv_df, _ = engine._load_dataset_impl("AMEX:SPY", start_date=s_d, end_date=e_d, cache=cache)
            # OHLCV prep parity
            pd.testing.assert_index_equal(leg_df.index, tv_df.index)
            for col in ("Open", "High", "Low", "Close", "Volume"):
                np.testing.assert_allclose(leg_df[col].to_numpy(dtype=float), tv_df[col].to_numpy(dtype=float), rtol=0.0, atol=1e-10)

            # 4F & 14F features, ordering, target, train/test split & scaling parity
            for fs in ("basic", "extended"):
                p_l = Pipeline(leg_df.copy(), feature_set=fs, split_policy="legacy_v1")
                p_t = Pipeline(tv_df.copy(), feature_set=fs, split_policy="legacy_v1")
                p_l.generate_features(); p_t.generate_features()
                p_l.generate_target(horizon=5); p_t.generate_target(horizon=5)
                self.assertEqual(p_l.feature_names, p_t.feature_names)
                c_l = p_l.clean_and_prepare(); c_t = p_t.clean_and_prepare()
                pd.testing.assert_frame_equal(c_l[p_l.feature_names + ["target"]], c_t[p_t.feature_names + ["target"]], check_exact=False, atol=1e-10)
                Xl_tr, Xl_te, yl_tr, yl_te = p_l.train_test_split_scale(train_ratio=0.8)
                Xt_tr, Xt_te, yt_tr, yt_te = p_t.train_test_split_scale(train_ratio=0.8)
                np.testing.assert_allclose(Xl_tr, Xt_tr, atol=1e-10)
                np.testing.assert_allclose(Xl_te, Xt_te, atol=1e-10)
                np.testing.assert_array_equal(yl_tr, yt_tr)
                np.testing.assert_array_equal(yl_te, yt_te)
                # LR parity
                m_l = LogisticRegression(learning_rate=0.05, n_epochs=600, class_weight="balanced")
                m_t = LogisticRegression(learning_rate=0.05, n_epochs=600, class_weight="balanced")
                m_l.fit(Xl_tr, yl_tr); m_t.fit(Xt_tr, yt_tr)
                pl = m_l.predict_proba(Xl_te); pt = m_t.predict_proba(Xt_te)
                np.testing.assert_allclose(pl, pt, atol=1e-10)
                self.assertAlmostEqual(float(roc_auc_score(yl_te, pl)), float(roc_auc_score(yt_te, pt)), places=12)

            # Strategy parity: MA, RSI, MLHybrid (metrics + signals + equity)
            ma_leg = engine.run_backtest({"dataset_id": LEGACY_SPY_ID, "strategy": "MACrossover", "params": {"short_window": 20, "long_window": 50}})
            ma_tv = engine.run_backtest({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "params": {"short_window": 20, "long_window": 50}}, cache=cache)
            for k in ("total_return", "sharpe_ratio", "max_drawdown", "win_rate"):
                self.assertAlmostEqual(float(ma_leg.metrics[k]), float(ma_tv.metrics[k]), places=9)
            self.assertEqual(ma_leg.metrics["total_trades"], ma_tv.metrics["total_trades"])
            np.testing.assert_array_equal(ma_leg.equity_curve["signal"].to_numpy(), ma_tv.equity_curve["signal"].to_numpy())

            rsi_leg = engine.run_backtest({"dataset_id": LEGACY_SPY_ID, "strategy": "RSIMeanReversion"})
            rsi_tv = engine.run_backtest({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "RSIMeanReversion"}, cache=cache)
            for k in ("total_return", "sharpe_ratio", "max_drawdown", "win_rate"):
                self.assertAlmostEqual(float(rsi_leg.metrics[k]), float(rsi_tv.metrics[k]), places=9)

            hyb_leg = engine.run_backtest({"dataset_id": LEGACY_SPY_ID, "strategy": "MLHybridStrategy", "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 500}})
            hyb_tv = engine.run_backtest({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MLHybridStrategy", "params": {"model_type": "logistic_regression", "feature_set": "basic", "n_epochs": 500}}, cache=cache)
            for k in ("total_return", "sharpe_ratio", "max_drawdown"):
                self.assertAlmostEqual(float(hyb_leg.metrics[k]), float(hyb_tv.metrics[k]), places=9)
            self.assertAlmostEqual(
                float(hyb_leg.ml_diagnostics["classification"]["roc_auc"]),
                float(hyb_tv.ml_diagnostics["classification"]["roc_auc"]),
                places=12,
            )

    def test_concurrent_refresh_mid_execution_no_snapshot_mixing(self):
        df_v1 = _make_ohlcv_dates(periods=130, base=100.0)
        df_v2 = _make_ohlcv_dates(periods=130, base=250.0)
        s_d, e_d = _date_bounds(df_v1)
        prov = _StubProvider({"AMEX:SPY": df_v1})
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(df_v1))
            first_res = engine.run_backtest({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover"}, cache=cache)
            v1_sha = first_res.metadata["data_provenance"]["snapshot_sha256"]
            v1_mid = first_res.metadata["data_provenance"]["replay_manifest_id"]

            # Trigger refresh in background while running a sweep pinned to v1 snapshot
            prov.frames["AMEX:SPY"] = df_v2
            refreshed = {}
            def _bg_refresh():
                try:
                    refreshed["res"] = cache.get_ohlcv("AMEX:SPY", interval="1D", start_date=s_d, end_date=e_d, force_refresh=True)
                except Exception as exc:
                    refreshed["err"] = exc

            t = threading.Thread(target=_bg_refresh)
            t.start()
            sw = sweep.run_parameter_sweep(
                {
                    "dataset_id": "AMEX:SPY",
                    "start_date": s_d,
                    "end_date": e_d,
                    "strategy": "MACrossover",
                    "snapshot_sha256": v1_sha,
                    "replay_manifest_id": v1_mid,
                    "x_axis": {"name": "short_window", "type": "integer", "min": 5, "max": 15, "steps": 3},
                    "y_axis": {"name": "long_window", "type": "integer", "min": 20, "max": 40, "steps": 3},
                },
                cache=cache,
            )
            t.join(timeout=15)
            self.assertNotIn("err", refreshed)
            self.assertEqual(sw["metadata"]["data_provenance"]["snapshot_sha256"], v1_sha)
            self.assertEqual(sw["metadata"]["data_provenance"]["served_from"], "manifest_replay")

    def test_phase2_readiness_evaluator_fails_closed(self):
        import phase2_readiness as p2r

        with tempfile.TemporaryDirectory() as tmp:
            # Missing evidence -> FAIL
            miss = p2r.evaluate_phase2_readiness(phase2_evidence_path=Path(tmp) / "nope.json", repo_root=REPO_ROOT)
            self.assertFalse(miss["passed"])
            # Tampered fingerprint -> FAIL
            bad_ev = Path(tmp) / "bad.json"
            bad_ev.write_text(json.dumps({
                "evidence_metadata": {
                    "candidate_execution_commit": "0" * 40,
                    "candidate_git_tree_sha": "0" * 40,
                    "execution_source_fingerprint": "f" * 64,
                    "execution_file_count": 999,
                    "production_module_fingerprint": "e" * 64,
                },
                "protected_files_all_identical": False,
                "phase3_started": True,
            }))
            bad = p2r.evaluate_phase2_readiness(phase2_evidence_path=bad_ev, repo_root=REPO_ROOT)
            self.assertFalse(bad["passed"])
            self.assertGreaterEqual(len(bad["blocking_failures"]), 5)


if __name__ == "__main__":
    unittest.main()
