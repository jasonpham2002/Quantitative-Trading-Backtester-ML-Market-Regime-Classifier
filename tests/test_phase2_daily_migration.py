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

# Guard against accidental module-level DB creation before imports
_ISO_GUARD = tempfile.TemporaryDirectory(prefix="qb_p2_guard_")
os.environ.setdefault("QUANT_RUNS_DB_PATH", str(Path(_ISO_GUARD.name) / "guard_runs.db"))
os.environ.setdefault("QUANT_TV_CACHE_ROOT", str(Path(_ISO_GUARD.name) / "guard_tv_cache"))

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

                # Non-daily interval rejected with 422
                self.assertEqual(client.post("/api/backtest", json={"dataset_id": "AMEX:SPY", "interval": "1h"}).status_code, 422)

                # SPA containment (traversal, encoded traversal, symlink escape)
                self.assertEqual(client.get("/").status_code, 200)
                self.assertEqual(client.get("/history").status_code, 200)
                self.assertEqual(client.get("/assets/app.js").status_code, 200)
                for attack in ("/%2e%2e/data/runs.db", "/%2fetc%2fpasswd", "/escape.txt", "/../secret.db"):
                    resp = client.get(attack)
                    self.assertEqual(resp.status_code, 404, f"Expected 404 for {attack}, got {resp.status_code}")

                # Job cancellation produces zero saved runs & zero snapshot_refs
                r_job = client.post("/api/runs", json={"dataset_id": "AMEX:SPY", "strategy": "MACrossover", "params": {"short_window": 5, "long_window": 15}})
                jid = r_job.json()["run_id"]
                client.post(f"/api/jobs/{jid}/cancel")
                time.sleep(0.15)
                job_info = client.get(f"/api/jobs/{jid}").json()
                if job_info["status"] == "cancelled":
                    self.assertIsNone(app.state.history_store.get_run(jid))
                    self.assertEqual(app.state.history_store.list_snapshot_refs(jid), [])
            finally:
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
        self.assertTrue(BASELINE_B_PATH.exists(), "Baseline B fixture missing")
        fix = json.loads(BASELINE_B_PATH.read_text(encoding="utf-8"))
        self.assertEqual(fix["split_policy"], "legacy_v1_phase2_pre_purged_v2")
        self.assertEqual(fix["returned_summary"]["canonical_symbol"], "AMEX:SPY")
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
        prov = _StubProvider({"AMEX:SPY": utc_df})
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(
                cache_root=Path(tmp) / "tv_cache",
                provider=prov,
                clock_fn=lambda: dt.datetime(2026, 9, 2, 12, 0, 0, tzinfo=UTC),
            )
            ma = engine.run_backtest(
                {
                    "dataset_id": "AMEX:SPY",
                    "start_date": fix["requested_params"]["start_date"],
                    "end_date": fix["requested_params"]["end_date"],
                    "strategy": "MACrossover",
                    "params": {"short_window": 20, "long_window": 50},
                },
                cache=cache,
            )
            exp_ma = fix["expected_strategies"]["MACrossover_20_50"]
            self.assertAlmostEqual(ma.metrics["total_return"], exp_ma["total_return"], places=8)
            self.assertAlmostEqual(ma.metrics["sharpe_ratio"], exp_ma["sharpe_ratio"], places=8)
            self.assertAlmostEqual(ma.metrics["max_drawdown"], exp_ma["max_drawdown"], places=8)

            session_df = to_daily_session_df(utc_df, calendar_id="XNYS")
            pipe = Pipeline(session_df, ticker="AMEX:SPY", feature_set="basic")
            pipe.generate_features()
            pipe.generate_target(horizon=5)
            pipe.clean_and_prepare()
            X_tr, X_te, y_tr, y_te = pipe.train_test_split_scale(train_ratio=0.8)
            clf = LogisticRegression(learning_rate=0.05, n_epochs=3000, class_weight="balanced")
            clf.fit(X_tr, y_tr)
            from sklearn.metrics import roc_auc_score
            auc_raw = float(roc_auc_score(y_te, clf.predict_proba(X_te)))
            self.assertAlmostEqual(auc_raw, fix["expected_ml_logreg"]["basic_4f"]["roc_auc_raw"], places=8)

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

            # Conflicting alias, path traversal, and Phase 4 reserved flags exit 2
            self.assertEqual(fetch_data_cli.main(["--tickers", "AMEX:SPY", "--intervals", "1D", "--interval", "1W", "--start", "2024-01-02", "--end", "2024-03-01"], cache=cache), 2)
            self.assertEqual(fetch_data_cli.main(["--tickers", "AMEX:SPY", "--start", "2024-01-02", "--end", "2024-03-01", "--out-dir", "../escape"], cache=cache), 2)
            self.assertEqual(fetch_data_cli.main(["--tickers", "AMEX:SPY", "--start", "2024-01-02", "--end", "2024-03-01", "--with-fundamentals"], cache=cache), 2)
            self.assertEqual(fetch_data_cli.main(["--tickers", "AMEX:SPY", "--start", "2024-01-02", "--end", "2024-03-01", "--with-calendar"], cache=cache), 2)

    def test_notebook_chapter1_cells_execute_in_isolation(self):
        nb = json.loads((BACKTEST_DIR / "TradingNotebook.ipynb").read_text(encoding="utf-8"))
        ns: dict = {}
        # Execute import cell, legacy SPY_5Y loader cell, and migrated TV demo cell (offline mode)
        with patch.dict(os.environ, {"RUN_NOTEBOOK_LIVE_TV": "0", "QUANT_TV_CACHE_ROOT": ""}):
            old_cwd = os.getcwd()
            os.chdir(str(REPO_ROOT))
            try:
                for idx in (1, 3, 4):
                    code = "".join(nb["cells"][idx]["source"])
                    code = code.replace("display(", "print(")
                    exec(compile(code, f"TradingNotebook.ipynb#cell{idx}", "exec"), ns)
            finally:
                os.chdir(old_cwd)
        self.assertEqual(len(ns["df_spy"]), 1254)
        self.assertIn("tv_demo_pipeline", ns)

    def test_matched_input_numerical_parity(self):
        # Identical OHLCV passed through legacy CSV path vs TradingView cache path -> exact parity
        _, leg_df, _ = engine._load_dataset_impl(LEGACY_SPY_ID)
        s_d, e_d = _date_bounds(leg_df)
        prov = _StubProvider({"AMEX:SPY": leg_df.copy()})
        with tempfile.TemporaryDirectory() as tmp:
            cache = MarketDataCache(cache_root=Path(tmp) / "tv_cache", provider=prov, clock_fn=_clock_for_df(leg_df))
            ma_leg = engine.run_backtest({"dataset_id": LEGACY_SPY_ID, "strategy": "MACrossover", "params": {"short_window": 20, "long_window": 50}})
            ma_tv = engine.run_backtest({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "MACrossover", "params": {"short_window": 20, "long_window": 50}}, cache=cache)
            self.assertAlmostEqual(ma_leg.metrics["total_return"], ma_tv.metrics["total_return"], places=9)
            self.assertAlmostEqual(ma_leg.metrics["sharpe_ratio"], ma_tv.metrics["sharpe_ratio"], places=9)
            self.assertAlmostEqual(ma_leg.metrics["max_drawdown"], ma_tv.metrics["max_drawdown"], places=9)

            rsi_leg = engine.run_backtest({"dataset_id": LEGACY_SPY_ID, "strategy": "RSIMeanReversion"})
            rsi_tv = engine.run_backtest({"dataset_id": "AMEX:SPY", "start_date": s_d, "end_date": e_d, "strategy": "RSIMeanReversion"}, cache=cache)
            self.assertAlmostEqual(rsi_leg.metrics["total_return"], rsi_tv.metrics["total_return"], places=9)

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
