"""Comprehensive Phase 1 hardening acceptance suite (H-04 through H-13).

Covers every audited defect and boundary condition deterministically offline:
  - H-04: Immutable dataset-identity manifests & cross-symbol/adj/session/interval/version replay rejection
  - H-05: Centralized publication validation, rejected tail append, equal/greater-row-count depth loss,
          exact 50% overlap, volume 0.99%/1.00%/1.01% boundaries, TRUE synthetic 50,000 -> 15,000
          depth-truncation + tail persistence + full recovery, publication failure injection
  - H-06: FX & date-window half-open/logical-session filtering (Mon/Tue/Fri/Mon-Thu/Fri-Mon/weekend/
          start-only/end-only/DST), stale no-end-date detection, unexpected sessions, unknown calendar,
          inverted range & naive datetime rejection
  - H-07: Strict zero-network cache_only=True & contradictory flag rejections
  - H-08: Barrier-driven concurrent GC + publication + replay + 4-process stress + manifest protection
  - H-09: Batch recovery (fallback, auth renewal, single-flight cookie refresh, transient partial retry,
          permanent/uncertain non-retry, retry cap enforcement, unknown/missing/duplicate handling)
  - H-10: Elastic anti-starvation wave acquisition (stream=1 + batch=4 on cap=4), max_connections=1
          stream contention, process-wide shared TokenBucket across multiple providers, deterministic
          post-grant/late-grant cancellation lifetime, loop-safe httpx.AsyncClient binding
  - H-11: Honest session provenance, original fetched_at_utc/dataset_version preservation on hit/replay,
          full traceback + log + exception secret redaction
  - H-12: Symlink escapes, path traversal, non-shadowing corrupt collision probing, strict
          provider_version compatibility, malformed manifest/meta rejection
  - H-13: Complete CoverageReport exact gap/ratio/dropped/stop/precedence boundaries
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import io
import json
import logging
import multiprocessing
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import traceback
from typing import Any
import unittest

import httpx
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parent.parent
BT_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
for _p in (str(REPO_ROOT), str(BT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import tradingview as tv  # type: ignore[import-not-found]

from market_calendar import CalendarRangeError, get_market_calendar
from tests.test_tv_contract import validate_binding_call, validate_mock_return
from tv_cache import (
    AmbiguousSnapshotError,
    CacheCorruptionError,
    CacheMissError,
    InvalidCacheRequestError,
    MarketDataCache,
    SnapshotIdentityMismatchError,
    UnverifiedSnapshotProvenanceError,
    compare_overlap_for_revision,
    evaluate_coverage,
)
from tv_provider import (
    ConnectionBudget,
    ExpiredCredentialsError,
    InvalidCredentialsError,
    ProviderConfig,
    ProviderTimeoutError,
    TradingViewProvider,
    get_process_token_bucket,
    redact_secrets,
    reset_process_connection_budget_for_tests,
    reset_process_token_bucket_for_tests,
)
from tv_symbols import OfflineSymbolUnavailableError, SymbolResolver

UTC = dt.timezone.utc


def _make_bars(
    dates: list[str],
    *,
    base: float = 100.0,
    factor: float = 1.0,
    volume: float = 1000.0,
    hour: int = 14,
    minute: int = 30,
) -> list[tv.Bar]:
    out: list[tv.Bar] = []
    for i, ds in enumerate(dates):
        d = dt.date.fromisoformat(ds)
        ts = int(dt.datetime(d.year, d.month, d.day, hour, minute, tzinfo=UTC).timestamp())
        c = (base + i * 0.25) * factor
        out.append(tv.Bar(ts, c - 0.1 * factor, c + 0.5 * factor, c - 0.5 * factor, c, volume))
    return out


def _make_hs(
    sym: str,
    exch: str,
    dates: list[str],
    *,
    factor: float = 1.0,
    base: float = 100.0,
    volume: float = 1000.0,
    hour: int = 14,
    minute: int = 30,
    mtype: str = "fund",
    ccy: str = "USD",
    tz: str = "America/New_York",
    ps: str | None = "reached_from",
    dropped: int = 0,
    last_complete: bool | None = True,
) -> tv.HistoricalSeries:
    si = tv.SymbolInfo(
        f"{exch}:{sym}", sym, exch, listed_exchange=exch,
        market_type=mtype, currency_code=ccy, timezone=tz,
        pricescale=100, minmov=1, delay=0,
    )
    hs = tv.HistoricalSeries(
        sym, exch, tv.Interval.OneDay,
        _make_bars(dates, base=base, factor=factor, volume=volume, hour=hour, minute=minute),
        symbol_info=si, pages_fetched=1, pagination_stop=ps,
        dropped_rows=dropped, last_bar_complete=last_complete,
    )
    validate_mock_return("get_historical", hs)
    return hs


class _StrictMockClient:
    def __init__(self, auth_token: str | None, server: Any, handler: Any) -> None:
        self._auth_token = auth_token
        self.server = server
        self._handler = handler

    @property
    def auth_token(self) -> str | None:
        return self._auth_token

    async def get_historical(self, *args: Any, **kwargs: Any) -> Any:
        validate_binding_call("get_historical", args, kwargs)
        res = await self._handler("get_historical", self, args, kwargs)
        validate_mock_return("get_historical", res)
        return res

    async def get_historical_batch(self, *args: Any, **kwargs: Any) -> Any:
        validate_binding_call("get_historical_batch", args, kwargs)
        res = await self._handler("get_historical_batch", self, args, kwargs)
        validate_mock_return("get_historical_batch", res)
        return res

    async def get_tradingview_token(self) -> str:
        return await self._handler("get_tradingview_token", self, (), {})


class _FailFastNetworkClient:
    def __init__(self, *_a: Any, **_kw: Any) -> None:
        pass

    async def get_historical(self, *_a: Any, **_kw: Any) -> Any:
        raise AssertionError("NETWORK FORBIDDEN: get_historical called!")

    async def get_historical_batch(self, *_a: Any, **_kw: Any) -> Any:
        raise AssertionError("NETWORK FORBIDDEN: get_historical_batch called!")


def _fail_fast_http(_req: httpx.Request) -> httpx.Response:
    raise AssertionError(f"NETWORK FORBIDDEN: HTTP {_req.url}")


def _mp_h08_writer(td: str, symbol: str, factor: float, barrier: Any, out_q: Any) -> None:
    try:
        dates = ["2025-11-24", "2025-11-25", "2025-11-26", "2025-11-28"]
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates, factor=factor)
        prov = TradingViewProvider(
            ProviderConfig(data_server="data"),
            resolver=SymbolResolver(cache_root=td),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
        )
        cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))
        barrier.wait(timeout=10)
        res = cache.get_ohlcv(symbol, start_date=dates[0], end_date=dates[-1])
        out_q.put({
            "ok": True, "role": "writer", "symbol": symbol,
            "sha": str(res.provenance.snapshot_sha256),
            "mid": str(res.provenance.replay_manifest_id),
        })
    except BaseException as exc:
        out_q.put({"ok": False, "role": "writer", "error": f"{type(exc).__name__}: {exc}"})


class _MpEmptyRef:
    def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
        return set()


def _mp_h08_gc(td: str, barrier: Any, out_q: Any) -> None:
    try:
        cache = MarketDataCache(td, provider=None, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))
        barrier.wait(timeout=10)
        st = cache.prune_unreferenced_snapshots(_MpEmptyRef(), keep_latest_per_key=0, max_age_days=0)
        out_q.put({"ok": st.get("status") == "ok", "role": "gc", "status": st.get("status")})
    except BaseException as exc:
        out_q.put({"ok": False, "role": "gc", "error": f"{type(exc).__name__}: {exc}"})


class TestH04ImmutableSnapshotIdentity(unittest.TestCase):
    def test_cross_symbol_adj_session_interval_version_and_shared_bytes_replay(self) -> None:
        eq_dates = ["2025-11-17", "2025-11-18", "2025-11-19", "2025-11-20", "2025-11-21"]
        cr_dates = ["2025-11-17", "2025-11-18", "2025-11-19", "2025-11-20", "2025-11-21"]

        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            # Deliberately return IDENTICAL bar bytes for AMEX:SPY and NASDAQ:QQQ to prove
            # content SHA-256 alone cannot uniquely identify economic instruments!
            if a[1] in ("COINBASE", "BINANCE"):
                return _make_hs(a[0], a[1], cr_dates, hour=0, minute=0, mtype="spot", ccy="USDT" if a[0].endswith("USDT") else "USD", tz="UTC")
            return _make_hs(a[0], a[1], eq_dates, base=100.0, factor=1.0, volume=1000.0)

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 22, 12, 0, tzinfo=UTC))

            spy = cache.get_ohlcv("AMEX:SPY", start_date="2025-11-17", end_date="2025-11-21")
            spy_sha = str(spy.provenance.snapshot_sha256)
            spy_mid = str(spy.provenance.replay_manifest_id)
            self.assertEqual(spy.provenance.dataset_version, 1)

            # Fail-fast offline cache instance for ALL replay tests!
            http_fail = httpx.Client(transport=httpx.MockTransport(_fail_fast_http))
            offline_prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td, sync_client=http_fail),
                client_factory=_FailFastNetworkClient,
            )
            off_cache = MarketDataCache(td, offline_prov, clock_fn=lambda: dt.datetime(2026, 5, 1, 0, 0, tzinfo=UTC))
            try:
                # 1. SPY snapshot requested as AAPL -> REJECTED!
                with self.assertRaises(SnapshotIdentityMismatchError):
                    off_cache.get_ohlcv("NASDAQ:AAPL", snapshot_sha256=spy_sha)
                # 2. Wrong adjustment (dividends snapshot requested as none) -> REJECTED!
                with self.assertRaises(SnapshotIdentityMismatchError):
                    off_cache.get_ohlcv("AMEX:SPY", adjustment="none", snapshot_sha256=spy_sha)
                # 3. Wrong session (regular snapshot requested as extended) -> REJECTED!
                with self.assertRaises(SnapshotIdentityMismatchError):
                    off_cache.get_ohlcv("AMEX:SPY", session_type="extended", snapshot_sha256=spy_sha)
                # 4. Wrong interval -> REJECTED!
                with self.assertRaises(SnapshotIdentityMismatchError):
                    off_cache.get_ohlcv("AMEX:SPY", interval="1h", snapshot_sha256=spy_sha)
                # 5. Wrong dataset version -> REJECTED!
                with self.assertRaises(SnapshotIdentityMismatchError):
                    off_cache.get_ohlcv("AMEX:SPY", snapshot_sha256=spy_sha, expected_dataset_version=99)
                # 6. BTCUSD requested as BTCUSDT -> REJECTED!
                btc = cache.get_ohlcv("COINBASE:BTCUSD", start_date="2025-11-17", end_date="2025-11-21")
                with self.assertRaises(SnapshotIdentityMismatchError):
                    off_cache.get_ohlcv("BINANCE:BTCUSDT", snapshot_sha256=btc.provenance.snapshot_sha256)

                # 7. Two distinct logical keys sharing IDENTICAL Parquet bytes!
                qqq = cache.get_ohlcv("NASDAQ:QQQ", start_date="2025-11-17", end_date="2025-11-21")
                self.assertEqual(qqq.provenance.snapshot_sha256, spy_sha)
                self.assertNotEqual(qqq.provenance.replay_manifest_id, spy_mid)
                # Bare SHA without logical_key is AMBIGUOUS!
                with self.assertRaises(AmbiguousSnapshotError):
                    off_cache.replay_snapshot(spy_sha)
                # With canonical symbol or manifest_id, BOTH replay cleanly with zero network!
                r_spy = off_cache.get_ohlcv("AMEX:SPY", snapshot_sha256=spy_sha, start_date="2025-11-17", end_date="2025-11-21")
                r_qqq = off_cache.get_ohlcv("NASDAQ:QQQ", replay_manifest_id=qqq.provenance.replay_manifest_id, start_date="2025-11-17", end_date="2025-11-21")
                pd.testing.assert_frame_equal(spy.df, r_spy.df, check_freq=False)
                pd.testing.assert_frame_equal(qqq.df, r_qqq.df, check_freq=False)
                self.assertEqual(r_spy.provenance.canonical_symbol, "AMEX:SPY")
                self.assertEqual(r_qqq.provenance.canonical_symbol, "NASDAQ:QQQ")
                # H-11: ORIGINAL fetched_at_utc & dataset_version preserved on replay (distinct from accessed_at_utc!)
                self.assertEqual(r_spy.provenance.fetched_at_utc, spy.provenance.fetched_at_utc)
                self.assertNotEqual(r_spy.provenance.accessed_at_utc, spy.provenance.fetched_at_utc)
                self.assertEqual(r_spy.provenance.dataset_version, 1)
                self.assertEqual(r_spy.provenance.served_from, "manifest_replay")

                # 8. Raw Parquet without manifest -> UnverifiedSnapshotProvenanceError!
                fake_sha = "a" * 64
                (Path(td) / "snapshots" / "ohlcv" / f"{fake_sha}.parquet").write_bytes(b"raw")
                with self.assertRaises(UnverifiedSnapshotProvenanceError):
                    off_cache.replay_snapshot(fake_sha)

                # 9. Tampered immutable manifest self-hash -> CacheCorruptionError!
                mp = Path(td) / "snapshots" / "manifests" / f"{spy_mid}.json"
                orig_txt = mp.read_text()
                tampered = json.loads(orig_txt)
                tampered["body"]["row_count"] = 999
                mp.write_text(json.dumps(tampered))
                with self.assertRaises(CacheCorruptionError):
                    off_cache.replay_snapshot(replay_manifest_id=spy_mid)
                mp.write_text(orig_txt)

                # 10. Valid snapshot remains replayable even after active pointer is deleted!
                for meta_f in (Path(td) / "ohlcv").glob("*.meta.json"):
                    meta_f.unlink()
                replayed_after_ptr_gone = off_cache.get_ohlcv("AMEX:SPY", replay_manifest_id=spy_mid)
                pd.testing.assert_frame_equal(spy.df, replayed_after_ptr_gone.df, check_freq=False)
            finally:
                http_fail.close()


class TestH05PublicationDepthAndSynthetic50k(unittest.TestCase):
    def test_overlap_50pct_exact_and_volume_ratio_thresholds(self) -> None:
        idx = pd.date_range("2025-01-01", periods=20, freq="D", tz="UTC")
        base_df = pd.DataFrame({"Open": 100.0, "High": 101.0, "Low": 99.0, "Close": 100.0, "Volume": 1000.0}, index=idx)

        # Exact 50% missing (10 shared of 20 expected) MUST trigger OVERLAP_MISSING_GE_50PCT!
        self.assertEqual(compare_overlap_for_revision(base_df, base_df.iloc[:10])["reason"], "OVERLAP_MISSING_GE_50PCT")
        # 11 shared of 20 (45% missing) must NOT trigger OVERLAP_MISSING_GE_50PCT!
        self.assertEqual(compare_overlap_for_revision(base_df, base_df.iloc[:11])["status"], "match")

        # Volume denominator max(|v_c|, |v_f|): 0.99% pass, 1.00% pass, 1.01% triggers revision!
        for frac, exp_rev in ((0.0099, False), (0.01, False), (0.0101, True)):
            # Construct v_fresh so (v_fresh - 1000) / v_fresh == frac -> v_fresh = 1000 / (1 - frac)
            v_fresh = 1000.0 / (1.0 - frac)
            fv = base_df.copy()
            fv["Volume"] = v_fresh
            res = compare_overlap_for_revision(base_df, fv)
            self.assertEqual(res["revision_detected"], exp_rev, f"frac={frac} got {res}")

    def test_rejected_tail_append_equal_and_greater_row_depth_loss_and_failure_injection(self) -> None:
        xnys = get_market_calendar("XNYS")
        all_d = xnys.expected_sessions("2025-01-02", "2025-04-30")
        init_d = all_d[:25]
        # 6 missing interior sessions on tail append -> REJECT_HARD!
        bad_tail_d = init_d[5:] + all_d[31:36]
        # Equal-length shift losing earlier history while gaining newer rows!
        shifted_eq_d = all_d[5:30]  # 25 rows (same as init_d), loses 5 earlier bars!
        # Greater-row-count shift losing earlier history!
        shifted_gt_d = all_d[2:35]  # 33 rows (> 25), STILL loses 2 earlier bars!

        mode = {"step": "init"}

        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            if mode["step"] == "init":
                return _make_hs(a[0], a[1], init_d)
            if mode["step"] == "bad_tail":
                return _make_hs(a[0], a[1], bad_tail_d, ps="timeout")
            if mode["step"] == "shifted_eq":
                return _make_hs(a[0], a[1], shifted_eq_d)
            if mode["step"] == "shifted_gt":
                return _make_hs(a[0], a[1], shifted_gt_d)
            raise AssertionError(mode["step"])

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 5, 2, tzinfo=UTC))
            r0 = cache.get_ohlcv("AMEX:SPY", start_date=init_d[0], end_date=init_d[-1])
            sha0 = str(r0.provenance.snapshot_sha256)
            meta_fp = next((Path(td) / "ohlcv").glob("*.meta.json"))
            meta0 = json.loads(meta_fp.read_text())

            # 1. Rejected tail append leaves pointer untouched & returns empty df + snapshot_sha256=None
            mode["step"] = "bad_tail"
            r_bad = cache.get_ohlcv("AMEX:SPY", start_date=init_d[0], end_date=all_d[35], allow_partial_history=True)
            self.assertEqual(r_bad.coverage.decision, "REJECT")
            self.assertIsNone(r_bad.provenance.snapshot_sha256)
            self.assertTrue(r_bad.df.empty)
            self.assertEqual(json.loads(meta_fp.read_text()), meta0)

            # 2. Equal-length replacement losing earlier bars -> REJECTED!
            mode["step"] = "shifted_eq"
            r_eq = cache.get_ohlcv("AMEX:SPY", start_date=init_d[0], end_date=shifted_eq_d[-1], force_refresh=True, allow_partial_history=True)
            self.assertEqual(r_eq.coverage.decision, "REJECT")
            self.assertEqual(json.loads(meta_fp.read_text())["active_snapshot_sha256"], sha0)

            # 3. Greater-row-count replacement losing earlier bars -> REJECTED!
            mode["step"] = "shifted_gt"
            r_gt = cache.get_ohlcv("AMEX:SPY", start_date=init_d[0], end_date=shifted_gt_d[-1], force_refresh=True, allow_partial_history=True)
            self.assertEqual(r_gt.coverage.decision, "REJECT")
            self.assertEqual(json.loads(meta_fp.read_text())["active_snapshot_sha256"], sha0)

            # 4. Publication failure injection mid-meta-write preserves previous active pointer!
            orig_write = cache._write_meta_atomic
            def _boom_meta(*_a: Any, **_kw: Any) -> None:
                raise OSError("disk full during pointer replace")
            cache._write_meta_atomic = _boom_meta  # type: ignore[method-assign]
            mode["step"] = "init"
            with self.assertRaises(OSError):
                cache.get_ohlcv("AMEX:SPY", start_date=init_d[0], end_date=init_d[-1], force_refresh=True)
            cache._write_meta_atomic = orig_write  # type: ignore[method-assign]
            self.assertEqual(json.loads(meta_fp.read_text()), meta0)

    def test_true_synthetic_50000_to_15000_depth_protection_and_recovery(self) -> None:
        """H-05: True 50,000 -> 15,000 depth shrinkage using synthetic UTC daily calendar (no live fetch)."""
        crypto_cal = get_market_calendar("CRYPTO_24_7")
        # 50,000 consecutive UTC days anchored at 1970-01-01 .. ~2106 (within CRYPTO_24_7 range -> we use 1970..2099)!
        # Use 1900-based? Actually CRYPTO_24_7 starts 1970-01-01, 50,000 days ends 2106 -> use pandas timestamps
        # starting 1970-01-01 directly in cache storage & mocked provider with 1D calendar-free? Even better:
        # 50,000 bars fits strictly inside MarketDataCache._write_snapshot_atomic using synthetic CRYPTO_24_7?
        # Wait: CRYPTO_24_7.last_supported_date is 2100-12-31 (47,846 days). Use 50,000 consecutive 1D-shaped UTC bars
        # by injecting a lightweight 50,000-day calendar stub (calendar=None? No, full date-span!) so zero dates overflow!
        idx_50k = pd.date_range("1900-01-01", periods=50000, freq="D", tz="UTC", name="timestamp_utc").as_unit("ns")
        close_50k = np.linspace(100.0, 200.0, 50000, dtype="float64")
        df_50k = pd.DataFrame(
            {"Open": close_50k - 0.1, "High": close_50k + 0.5, "Low": close_50k - 0.5, "Close": close_50k, "Volume": 1000.0},
            index=idx_50k,
        )
        df_15k_rev = (df_50k.iloc[-15000:].copy())
        for col in ("Open", "High", "Low", "Close"):
            df_15k_rev[col] = df_15k_rev[col] * 0.5  # 2-for-1 split adjustment!

        df_50k_ext = pd.concat([
            df_50k * 0.5,
            pd.DataFrame(
                {"Open": [99.9], "High": [100.5], "Low": [99.5], "Close": [100.0], "Volume": [1000.0]},
                index=pd.DatetimeIndex([idx_50k[-1] + pd.Timedelta(days=1)], tz="UTC").as_unit("ns"),
            ),
        ])
        df_15k_tail = pd.concat([
            df_15k_rev,
            pd.DataFrame(
                {"Open": [99.9], "High": [100.5], "Low": [99.5], "Close": [100.0], "Volume": [1000.0]},
                index=pd.DatetimeIndex([idx_50k[-1] + pd.Timedelta(days=1)], tz="UTC").as_unit("ns"),
            ),
        ])

        class _Mock50kProvider:
            def __init__(self) -> None:
                self.resolver = SymbolResolver()
                self.step = "initial"
                self.ident = self.resolver.resolve("CRYPTO_TEST:BTC") if False else self.resolver.resolve("COINBASE:BTCUSD")

            def _resolve_effective_adjustment(self, _ident: Any, _req: str) -> tuple[str, str | None]:
                return "none", "crypto_unadjusted"

            def get_historical(self, *_a: Any, **kw: Any) -> Any:
                from tv_provider import HistoricalFetchResult
                if self.step == "initial":
                    d, ps = df_50k, "reached_from"
                elif self.step == "split_truncated":
                    from_dt = kw.get("start_utc")
                    if from_dt is not None and from_dt > df_50k.index[100].to_pydatetime():
                        d, ps = df_15k_tail.iloc[-25:], "reached_from"
                    else:
                        d, ps = df_15k_tail, "bar_limit"
                elif self.step == "tail_after_trunc":
                    d, ps = df_15k_tail.iloc[-25:], "reached_from"
                elif self.step == "full_recovery":
                    d, ps = df_50k_ext, "reached_from"
                else:
                    raise AssertionError(self.step)
                return HistoricalFetchResult(
                    df=d, identity=self.ident, interval="1D",
                    requested_adjustment="none", effective_adjustment="none", adjustment_fallback_reason=None,
                    requested_session_type="regular", effective_session_type=None,
                    sent_session_type="regular", session_verification_status="unverified_upstream_request_only",
                    data_server="data", pagination_stop=ps, pages_fetched=10,
                    dropped_rows_upstream=0, dropped_rows_local=0, duplicates_removed=0,
                    is_complete_upstream=(ps == "reached_from"), last_bar_complete_upstream=True,
                    feed_delay_sec=0, fetched_at_utc="2036-12-01T00:00:00+00:00", retry_attempts=1,
                    raw_symbol_info={"id": "COINBASE:BTCUSD"},
                )

        # Temporarily expand calendar bounds on returned instance cleanly via monkeypatch inside test
        import tv_cache as tvc_mod
        class _WideCal:
            calendar_id = "CRYPTO_24_7"
            def utc_to_session_date(self, ts: Any, provider_hint: Any = None) -> str:
                return pd.Timestamp(ts).tz_convert("UTC").strftime("%Y-%m-%d")
            def expected_sessions(self, s: str, e: str) -> list[str]:
                return [d.strftime("%Y-%m-%d") for d in pd.date_range(s[:10], e[:10], freq="D")]
            def latest_expected_finalized_session(self, **_kw: Any) -> str:
                return (idx_50k[-1] + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
            def is_cache_fresh(self, last_ts: Any, **_kw: Any) -> bool:
                return self.utc_to_session_date(last_ts) >= self.latest_expected_finalized_session()
            def evaluate_bar_finalization(self, *_a: Any, **_kw: Any) -> Any:
                from market_calendar import FinalizationDecision
                return FinalizationDecision("finalized", True, "synthetic")
            def date_range_to_utc_half_open_bounds(self, s: str, e: str) -> tuple[dt.datetime, dt.datetime]:
                return (
                    dt.datetime.fromisoformat(s[:10]).replace(tzinfo=UTC),
                    dt.datetime.fromisoformat(e[:10]).replace(tzinfo=UTC) + dt.timedelta(days=1),
                )
            def filter_df_by_session_dates(self, df: pd.DataFrame, s: str | None = None, e: str | None = None, **_kw: Any) -> pd.DataFrame:
                out = df
                if s:
                    out = out[out.index >= pd.Timestamp(s[:10], tz="UTC")]
                if e:
                    out = out[out.index < pd.Timestamp(e[:10], tz="UTC") + pd.Timedelta(days=1)]
                return out.copy()
            def analyze_expected_session_gaps(self, actual: list[str], s: str, e: str) -> dict[str, Any]:
                s_d, e_d = dt.date.fromisoformat(s[:10]), dt.date.fromisoformat(e[:10])
                total = (e_d - s_d).days + 1
                a_set = sorted(set(actual))
                present = len(a_set)
                lead = 0
                trail = 0
                if a_set:
                    lead = max(0, (dt.date.fromisoformat(a_set[0]) - s_d).days)
                    trail = max(0, (e_d - dt.date.fromisoformat(a_set[-1])).days)
                interior = max(0, total - present - lead - trail)
                return {
                    "calendar_id": "CRYPTO_24_7", "expected_sessions_count": total,
                    "authorized_closures_count": 0,
                    "leading_missing": [s[:10]] * lead, "trailing_missing": [e[:10]] * trail,
                    "interior_missing": ["x"] * interior, "unexpected_sessions": [],
                    "max_consecutive_interior_missing": interior,
                    "missing_interior_pct": (interior / total) if total else 0.0,
                    "missing_interior_denominator": total, "interior_missing_runs": [],
                }

        orig_get_cal = tvc_mod.get_market_calendar
        tvc_mod.get_market_calendar = lambda *_a, **_kw: _WideCal()  # type: ignore[assignment]
        try:
            with tempfile.TemporaryDirectory() as td:
                prov = _Mock50kProvider()
                cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2036, 12, 1, tzinfo=UTC))  # type: ignore[arg-type]
                s0 = idx_50k[0].strftime("%Y-%m-%d")
                e0 = idx_50k[-1].strftime("%Y-%m-%d")
                e1 = (idx_50k[-1] + pd.Timedelta(days=1)).strftime("%Y-%m-%d")

                r0 = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e0)
                self.assertEqual(len(r0.df), 50000)
                sha_50k = str(r0.provenance.snapshot_sha256)
                mid_50k = str(r0.provenance.replay_manifest_id)
                self.assertEqual(r0.provenance.dataset_version, 1)

                # Trigger split + truncation: 50,000 -> 15,001 bars (35,000 historical bars lost!)
                prov.step = "split_truncated"
                r_tr = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e1)
                self.assertEqual(r_tr.provenance.revision_status, "full_refresh_depth_truncated")
                self.assertEqual(r_tr.provenance.prior_unrevised_snapshot_sha256, sha_50k)
                self.assertEqual(r_tr.provenance.history_coverage_loss_bars, 35000)
                self.assertEqual(r_tr.coverage.decision, "REJECT")
                self.assertTrue(any(i.code == "UNRECOVERABLE_PRE_REVISION_HISTORY" and i.severity == "REJECT_HARD" for i in r_tr.coverage.issues))

                # Safe recent subwindow serves revised 0.5x prices cleanly!
                recent_s = df_15k_rev.index[0].strftime("%Y-%m-%d")
                r_rec = cache.get_ohlcv("COINBASE:BTCUSD", start_date=recent_s, end_date=e1)
                self.assertEqual(r_rec.provenance.cache_status, "hit")
                self.assertEqual(r_rec.coverage.decision, "PROCEED")
                self.assertAlmostEqual(float(r_rec.df["Close"].iloc[0]), float(df_15k_rev["Close"].iloc[0]), places=6)

                # Original 50,000-row snapshot still replays byte-for-byte intact!
                rep_50k = cache.replay_snapshot(replay_manifest_id=mid_50k)
                self.assertEqual(len(rep_50k), 50000)
                pd.testing.assert_frame_equal(r0.df, rep_50k, check_freq=False)

                # Ordinary tail refresh does NOT clear full_refresh_depth_truncated state!
                prov.step = "tail_after_trunc"
                r_tail = cache.get_ohlcv("COINBASE:BTCUSD", start_date=recent_s, end_date=e1)
                meta_mid = json.loads(next((Path(td) / "ohlcv").glob("*.meta.json")).read_text())
                self.assertEqual(meta_mid["revision_status"], "full_refresh_depth_truncated")
                self.assertEqual(meta_mid["active_snapshot_sha256"], sha_50k)
                self.assertEqual(r_tail.provenance.revision_status, "full_refresh_depth_truncated")

                # Full recovery clears truncated state cleanly with monotonic dataset_version=3 (v1=50k, v2=trunc, v3=full)!
                prov.step = "full_recovery"
                r_full = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e1, force_refresh=True)
                self.assertEqual(r_full.coverage.decision, "PROCEED")
                self.assertEqual(r_full.provenance.revision_status, "clean")
                self.assertEqual(len(r_full.df), 50001)
                self.assertEqual(r_full.provenance.dataset_version, 3)
        finally:
            tvc_mod.get_market_calendar = orig_get_cal
        _ = crypto_cal


class TestH06FXDateWindowsAndCoverage(unittest.TestCase):
    def test_fx_monday_tuesday_friday_dst_one_sided_weekend_and_naive(self) -> None:
        fx = get_market_calendar("FX_24_5")
        # Winter week Mon 2025-11-24..Fri 2025-11-28 (bars Sun..Thu 22:00Z)
        w_bars = ["2025-11-23", "2025-11-24", "2025-11-25", "2025-11-26", "2025-11-27"]
        # Summer week Mon 2025-07-07..Fri 2025-07-11 (bars Sun..Thu 21:00Z)
        s_bars = ["2025-07-06", "2025-07-07", "2025-07-08", "2025-07-09", "2025-07-10"]
        mode = {"bars": w_bars, "hour": 22}

        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], mode["bars"], base=1.10, hour=mode["hour"], minute=0, mtype="forex")

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))
            # Full winter week cached
            full_w = cache.get_ohlcv("FX_IDC:EURUSD", start_date="2025-11-24", end_date="2025-11-28")
            self.assertEqual(len(full_w.df), 5)
            # Monday-only returns strictly 1 bar (Sun 22:00Z), NOT Tuesday!
            mon = cache.get_ohlcv("FX_IDC:EURUSD", start_date="2025-11-24", end_date="2025-11-24")
            self.assertEqual([t.isoformat() for t in mon.df.index], ["2025-11-23T22:00:00+00:00"])
            # Tuesday-only returns strictly Mon 22:00Z
            tue = cache.get_ohlcv("FX_IDC:EURUSD", start_date="2025-11-25", end_date="2025-11-25")
            self.assertEqual([t.isoformat() for t in tue.df.index], ["2025-11-24T22:00:00+00:00"])
            # Mon-Thu returns strictly 4 bars
            m_th = cache.get_ohlcv("FX_IDC:EURUSD", start_date="2025-11-24", end_date="2025-11-27")
            self.assertEqual(len(m_th.df), 4)
            # Start-only and end-only one-sided windows
            so = cache.get_ohlcv("FX_IDC:EURUSD", start_date="2025-11-27")
            self.assertEqual(len(so.df), 2)  # Thu + Fri
            eo = cache.get_ohlcv("FX_IDC:EURUSD", end_date="2025-11-25", cache_only=True)
            self.assertEqual(len(eo.df), 2)  # Mon + Tue
            # Replay of Monday-only matches verbatim!
            rep_mon = cache.replay_snapshot(full_w.provenance.snapshot_sha256, start_date="2025-11-24", end_date="2025-11-24")
            pd.testing.assert_frame_equal(mon.df, rep_mon, check_freq=False)
            # Inverted range rejected
            with self.assertRaises(CalendarRangeError):
                cache.get_ohlcv("FX_IDC:EURUSD", start_date="2025-11-28", end_date="2025-11-24")

            # Summer EDT (21:00Z)
            idx_s = pd.DatetimeIndex([dt.datetime.fromisoformat(d).replace(hour=21, tzinfo=UTC) for d in s_bars])
            df_s = pd.DataFrame({"Open": 1.1, "High": 1.2, "Low": 1.0, "Close": 1.1, "Volume": 1.0}, index=idx_s)
            self.assertEqual(len(fx.filter_df_by_session_dates(df_s, "2025-07-07", "2025-07-07")), 1)
            self.assertEqual(len(fx.filter_df_by_session_dates(df_s, "2025-07-12", "2025-07-13")), 0)  # weekend-only

        # Naive datetime rejected loudly
        with self.assertRaises(ValueError):
            fx.utc_to_session_date(dt.datetime(2025, 11, 24, 22, 0))

        # Regression: extending an earlier cached FX week (Jan) to a later bounded week (Jul)
        # when open-ended tail refresh returns through `now` MUST NOT falsely reject post-end_date bars!
        now_fx = dt.datetime(2025, 7, 15, 12, 0, tzinfo=UTC)
        jan_sess = ["2025-01-06", "2025-01-07", "2025-01-08", "2025-01-09", "2025-01-10"]
        jul_sess = ["2025-07-07", "2025-07-08", "2025-07-09", "2025-07-10", "2025-07-11"]
        jan_bar_dates = [(dt.date.fromisoformat(d) - dt.timedelta(days=1)).isoformat() for d in jan_sess]
        all_fx_bar_dates = [
            (d.date() - dt.timedelta(days=1)).isoformat()
            for d in pd.bdate_range("2025-01-06", "2025-07-14")
        ]

        async def _fx_ext_h(_m: str, _c: Any, a: tuple[Any, ...], kw: dict[str, Any]) -> Any:
            end_arg = kw.get("to") if "to" in kw else (a[3] if len(a) > 3 else None)
            if end_arg is None:
                return _make_hs(a[0], a[1], all_fx_bar_dates, hour=22, minute=0)
            end_iso = end_arg.strftime("%Y-%m-%d") if isinstance(end_arg, dt.datetime) else str(end_arg)[:10]
            if end_iso <= jan_sess[-1]:
                return _make_hs(a[0], a[1], jan_bar_dates, hour=22, minute=0)
            return _make_hs(a[0], a[1], [d for d in all_fx_bar_dates if d <= end_iso], hour=22, minute=0)

        with tempfile.TemporaryDirectory() as td_fx2:
            prov_fx2 = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td_fx2),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _fx_ext_h),
            )
            cache_fx2 = MarketDataCache(td_fx2, prov_fx2, clock_fn=lambda: now_fx)
            w_jan = cache_fx2.get_ohlcv("FX_IDC:EURUSD", start_date=jan_sess[0], end_date=jan_sess[-1])
            self.assertEqual(len(w_jan.df), 5)
            self.assertEqual(w_jan.coverage.decision, "PROCEED")
            w_jul = cache_fx2.get_ohlcv("FX_IDC:EURUSD", start_date=jul_sess[0], end_date=jul_sess[-1])
            self.assertEqual(len(w_jul.df), 5)
            self.assertEqual(w_jul.coverage.decision, "PROCEED")
            self.assertEqual([fx.utc_to_session_date(pd.Timestamp(t)) for t in w_jul.df.index], jul_sess)

        # Regression: weekend/holiday end_date (Sunday 2026-12-20) resolves to prior finalized session (Fri 2026-12-18)
        # so repeated queries hit cache with 0 extra provider requests on both XNAS and FX_24_5!
        now_sun = dt.datetime(2026, 12, 22, 0, 45, tzinfo=UTC)
        wk_days = ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"]
        for sym, bar_dates, hr, mn in (
            ("NASDAQ:AAPL", wk_days, 14, 30),
            ("FX_IDC:EURUSD", [(dt.date.fromisoformat(d) - dt.timedelta(days=1)).isoformat() for d in wk_days], 22, 0),
        ):
            async def _wk_h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any], _bd: list[str] = bar_dates, _h: int = hr, _mn: int = mn) -> Any:
                return _make_hs(a[0], a[1], _bd, hour=_h, minute=_mn)
            with tempfile.TemporaryDirectory() as td_wk:
                prov_wk = TradingViewProvider(
                    ProviderConfig(data_server="data"),
                    resolver=SymbolResolver(cache_root=td_wk),
                    client_factory=lambda auth_token=None, server=None, _fn=_wk_h: _StrictMockClient(auth_token, server, _fn),
                )
                cache_wk = MarketDataCache(td_wk, prov_wk, clock_fn=lambda: now_sun)
                r1 = cache_wk.get_ohlcv(sym, start_date="2026-12-14", end_date="2026-12-20")
                self.assertEqual(prov_wk.request_count, 1)
                self.assertEqual(r1.coverage.decision, "PROCEED")
                self.assertEqual(len(r1.df), 5)
                r2 = cache_wk.get_ohlcv(sym, start_date="2026-12-14", end_date="2026-12-20")
                self.assertEqual(prov_wk.request_count, 1, f"{sym} Sunday-bounded repeat MUST hit cache!")
                self.assertEqual(r2.provenance.cache_status, "hit")
                self.assertEqual(len(r2.df), 5)

    def test_stale_no_end_unexpected_sessions_unknown_calendar_and_full_coverage_boundaries(self) -> None:
        cal = get_market_calendar("CRYPTO_24_7")
        d1000 = pd.date_range("2022-01-01", periods=1000, freq="D", tz="UTC")
        df1000 = pd.DataFrame({"Open": 100.0, "High": 102.0, "Low": 99.0, "Close": 101.0, "Volume": 10.0}, index=d1000)
        end_s = d1000[-1].strftime("%Y-%m-%d")

        # Stale no-end-date query MUST NOT return PROCEED!
        stale, _, _ = evaluate_coverage(df1000.iloc[:10], calendar=cal, requested_end_date=None, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC))
        self.assertEqual(stale.decision, "REJECT")
        self.assertTrue(any(i.code == "END_COVERAGE_SHORTFALL" for i in stale.issues))

        # Unknown calendar emits UNKNOWN_CALENDAR_COVERAGE WARN
        unk, _, _ = evaluate_coverage(df1000, calendar=None, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC))
        self.assertTrue(any(i.code == "UNKNOWN_CALENDAR_COVERAGE" and i.severity == "WARN" for i in unk.issues))

        # Unexpected weekend session on XNYS emits UNEXPECTED_SESSIONS (never silent PROCEED!)
        xnys = get_market_calendar("XNYS")
        wknd_df = pd.DataFrame(
            {"Open": 100.0, "High": 101.0, "Low": 99.0, "Close": 100.0, "Volume": 10.0},
            index=pd.DatetimeIndex(["2025-11-24T14:30:00Z", "2025-11-23T14:30:00Z"], tz="UTC"),
        ).sort_index()
        unexp, _, _ = evaluate_coverage(wknd_df, calendar=xnys, requested_start_date="2025-11-24", requested_end_date="2025-11-24", now_utc=dt.datetime(2025, 11, 29, tzinfo=UTC))
        self.assertTrue(any(i.code == "UNEXPECTED_SESSIONS" for i in unexp.issues))
        self.assertNotEqual(unexp.decision, "PROCEED")

        # Exact consecutive gaps: 0, 1, 2, 3 (WARN), 4, 5 (OVERRIDABLE), 6 (HARD)
        for gap_len, exp_sev in ((0, None), (1, "WARN"), (2, "WARN"), (3, "WARN"), (4, "REJECT_OVERRIDABLE"), (5, "REJECT_OVERRIDABLE"), (6, "REJECT_HARD")):
            sub = df1000.drop(df1000.index[list(range(10, 10 + gap_len))]) if gap_len else df1000
            rep, _, _ = evaluate_coverage(sub, calendar=cal, requested_start_date="2022-01-01", requested_end_date=end_s, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC))
            iss = [i for i in rep.issues if i.code == "MISSING_INTERIOR_SESSIONS"]
            if exp_sev is None:
                self.assertEqual(iss, [])
                self.assertEqual(rep.decision, "PROCEED")
            else:
                self.assertEqual(iss[0].severity, exp_sev, f"gap={gap_len}")

        # Exact missing-ratio boundaries around 0.01 and 0.05 (use 1000 rows, non-adjacent drops!)
        for n_drop, exp_sev in ((9, "WARN"), (10, "REJECT_OVERRIDABLE"), (11, "REJECT_OVERRIDABLE"), (49, "REJECT_OVERRIDABLE"), (50, "REJECT_HARD"), (51, "REJECT_HARD")):
            drops = [i * 10 + 1 for i in range(n_drop)]
            sub = df1000.drop(df1000.index[drops])
            rep, _, _ = evaluate_coverage(sub, calendar=cal, requested_start_date="2022-01-01", requested_end_date=end_s, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC))
            iss = next(i for i in rep.issues if i.code == "MISSING_INTERIOR_SESSIONS")
            self.assertEqual(iss.severity, exp_sev, f"n_drop={n_drop} ratio={iss.detail['missing_pct']}")

        # Exact dropped-row counts 0..6 and dropped-row ratios around 0.005 and 0.02!
        for dr, exp_sev in ((0, None), (1, "WARN"), (2, "WARN"), (3, "REJECT_OVERRIDABLE"), (4, "REJECT_OVERRIDABLE"), (5, "REJECT_OVERRIDABLE"), (6, "REJECT_HARD")):
            rep_d, _, _ = evaluate_coverage(df1000, calendar=cal, requested_start_date="2022-01-01", requested_end_date=end_s, now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC), dropped_rows_upstream=dr)
            iss = [i for i in rep_d.issues if i.code == "DROPPED_MALFORMED_ROWS"]
            if exp_sev is None:
                self.assertEqual(iss, [])
            else:
                self.assertEqual(iss[0].severity, exp_sev, f"dr={dr}")

        # Ratio boundaries: dropped_ratio = dropped / (row_count + dropped)
        # 2 dropped with row_count=399 -> 2/401=0.004987 (<0.005 -> WARN)
        # 2 dropped with row_count=398 -> 2/400=0.005000 (==0.005 -> OVERRIDABLE)
        # 2 dropped with row_count=397 -> 2/399=0.005013 (>0.005 -> OVERRIDABLE)
        # 2 dropped with row_count=99  -> 2/101=0.019802 (<0.02  -> OVERRIDABLE)
        # 2 dropped with row_count=98  -> 2/100=0.020000 (==0.02 -> HARD)
        # 2 dropped with row_count=97  -> 2/99 =0.020202 (>0.02  -> HARD)
        for rc, exp_sev in ((399, "WARN"), (398, "REJECT_OVERRIDABLE"), (397, "REJECT_OVERRIDABLE"), (99, "REJECT_OVERRIDABLE"), (98, "REJECT_HARD"), (97, "REJECT_HARD")):
            sub = df1000.iloc[:rc]
            rep_r, _, _ = evaluate_coverage(
                sub, calendar=cal,
                requested_start_date=sub.index[0].strftime("%Y-%m-%d"),
                requested_end_date=sub.index[-1].strftime("%Y-%m-%d"),
                now_utc=dt.datetime(2026, 1, 1, tzinfo=UTC), dropped_rows_upstream=2,
            )
            iss = next(i for i in rep_r.issues if i.code == "DROPPED_MALFORMED_ROWS")
            self.assertEqual(iss.severity, exp_sev, f"row_count={rc} ratio={iss.detail['ratio']}")


class TestH07CacheOnlyZeroNetwork(unittest.TestCase):
    def test_cache_only_never_touches_http_or_provider_and_rejects_contradictions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            hc = httpx.Client(transport=httpx.MockTransport(_fail_fast_http))
            res = SymbolResolver(cache_root=td, sync_client=hc)
            prov = TradingViewProvider(ProviderConfig(data_server="data"), resolver=res, client_factory=_FailFastNetworkClient)
            cache = MarketDataCache(td, prov)
            try:
                # Contradictory flags rejected before any I/O
                with self.assertRaises(InvalidCacheRequestError):
                    cache.get_ohlcv("AMEX:SPY", cache_only=True, force_refresh=True)
                with self.assertRaises(InvalidCacheRequestError):
                    cache.get_ohlcv("AMEX:SPY", snapshot_sha256="a" * 64, force_refresh=True)

                # Unresolved bare symbol raises OfflineSymbolUnavailableError with zero HTTP!
                with self.assertRaises(OfflineSymbolUnavailableError):
                    cache.get_ohlcv("UNRESOLVEDXYZ", cache_only=True)

                # Known canonical & curated miss raises CacheMissError with zero network!
                with self.assertRaises(CacheMissError):
                    cache.get_ohlcv("AMEX:SPY", cache_only=True)
                with self.assertRaises(CacheMissError):
                    cache.get_ohlcv("AAPL", cache_only=True)

                # Expired symbol cache raises OfflineSymbolUnavailableError with zero HTTP!
                (Path(td) / "symbol_cache.json").write_text(json.dumps({
                    "EXPSYM|type=": {"cached_at": 1.0, "identity": {"canonical_symbol": "NYSE:EXPSYM", "provider_symbol": "EXPSYM", "provider_exchange": "NYSE"}}
                }))
                with self.assertRaises(OfflineSymbolUnavailableError):
                    cache.get_ohlcv("EXPSYM", cache_only=True)
            finally:
                hc.close()


class TestH08ConcurrentGCAndPublication(unittest.TestCase):
    def test_writer_crash_before_meta_update_preserves_prior_pointer(self) -> None:
        dates = ["2025-11-24", "2025-11-25", "2025-11-26"]
        rev_flag = {"v": 1.0}

        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates, factor=rev_flag["v"])

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))
            r1 = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            sha1 = str(r1.provenance.snapshot_sha256)
            mid1 = str(r1.provenance.replay_manifest_id)
            meta_files = list((Path(td) / "ohlcv").glob("*.meta.json"))
            self.assertEqual(len(meta_files), 1)
            meta_before = meta_files[0].read_text(encoding="utf-8")

            # Simulate crash right after snapshot/manifest write, before meta pointer os.replace!
            rev_flag["v"] = 2.0
            orig_write_meta = cache._write_meta_atomic
            def _boom(*_a: Any, **_kw: Any) -> None:
                raise OSError("simulated crash before meta update")
            cache._write_meta_atomic = _boom  # type: ignore[method-assign]
            try:
                with self.assertRaises(OSError):
                    cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], force_refresh=True)
            finally:
                cache._write_meta_atomic = orig_write_meta  # type: ignore[method-assign]

            self.assertEqual(meta_files[0].read_text(encoding="utf-8"), meta_before)
            hit = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], cache_only=True)
            self.assertEqual(hit.provenance.snapshot_sha256, sha1)
            self.assertEqual(hit.provenance.replay_manifest_id, mid1)

    def test_multiprocess_4way_concurrent_publication_and_gc(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ctx = multiprocessing.get_context("spawn")
            barrier = ctx.Barrier(4)
            q: Any = ctx.Queue()
            procs = [
                ctx.Process(target=_mp_h08_writer, args=(td, "AMEX:SPY", 1.0, barrier, q)),
                ctx.Process(target=_mp_h08_writer, args=(td, "NASDAQ:AAPL", 1.5, barrier, q)),
                ctx.Process(target=_mp_h08_gc, args=(td, barrier, q)),
                ctx.Process(target=_mp_h08_gc, args=(td, barrier, q)),
            ]
            for p in procs:
                p.start()
            for p in procs:
                p.join(timeout=20)
                self.assertEqual(p.exitcode, 0, f"worker pid={p.pid} exited with {p.exitcode}")
            msgs = [q.get(timeout=5) for _ in range(4)]
            errors = [m for m in msgs if not m.get("ok")]
            self.assertEqual(errors, [], f"concurrent MP errors: {errors}")
            writers = [m for m in msgs if m.get("role") == "writer"]
            self.assertEqual(len(writers), 2)
            reader_cache = MarketDataCache(td, provider=None, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))
            for w in writers:
                self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{w['sha']}.parquet").is_file())
                self.assertTrue((Path(td) / "snapshots" / "manifests" / f"{w['mid']}.json").is_file())
                rep = reader_cache.replay_snapshot(replay_manifest_id=w["mid"])
                self.assertEqual(len(rep), 4)

    def test_concurrent_gc_publication_replay_and_abort_paths(self) -> None:
        dates = ["2025-11-24", "2025-11-25", "2025-11-26", "2025-11-28"]

        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))

            # 1. Registry error aborts GC safely
            class _ErrRef:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    raise RuntimeError("sqlite busy")
            self.assertEqual(cache.prune_unreferenced_snapshots(_ErrRef())["status"], "aborted_reference_registry_error")

            # 2. Barrier-driven concurrent writer publication + GC scan + replay reader!
            barrier = threading.Barrier(3)
            errors: list[BaseException] = []
            pub_info: dict[str, str] = {}

            def _writer() -> None:
                try:
                    barrier.wait(timeout=5)
                    r = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
                    pub_info["sha"] = str(r.provenance.snapshot_sha256)
                    pub_info["mid"] = str(r.provenance.replay_manifest_id)
                except BaseException as exc:
                    errors.append(exc)

            def _gc() -> None:
                try:
                    class _EmptyRef:
                        def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                            return set()
                    barrier.wait(timeout=5)
                    # max_age_days=0 ensures GC would aggressively delete anything NOT protected!
                    cache.prune_unreferenced_snapshots(_EmptyRef(), keep_latest_per_key=0, max_age_days=0)
                except BaseException as exc:
                    errors.append(exc)

            def _reader() -> None:
                try:
                    barrier.wait(timeout=5)
                    for _ in range(5):
                        if "mid" in pub_info:
                            df = cache.replay_snapshot(replay_manifest_id=pub_info["mid"])
                            assert len(df) == 4
                        time.sleep(0.01)
                except BaseException as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=fn) for fn in (_writer, _gc, _reader)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10)
            self.assertEqual(errors, [])
            # Published snapshot & manifest MUST survive aggressive GC!
            self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{pub_info['sha']}.parquet").is_file())
            self.assertTrue((Path(td) / "snapshots" / "manifests" / f"{pub_info['mid']}.json").is_file())

            # 3. Orphan manifest & snapshot deleted only when unreferenced and past age threshold
            # Pinned manifest protects its underlying content_sha256 Parquet!
            class _PinManifestOnly:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    return {pub_info["mid"]} if kind == "ohlcv" else set()
            res_pin = cache.prune_unreferenced_snapshots(_PinManifestOnly(), keep_latest_per_key=0, max_age_days=0)
            self.assertEqual(res_pin["status"], "ok")
            self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{pub_info['sha']}.parquet").is_file())

            # 4. Malformed meta aborts GC safely
            bad_m = Path(td) / "ohlcv" / "corrupt.meta.json"
            bad_m.write_text("{broken")
            self.assertEqual(cache.prune_unreferenced_snapshots(_PinManifestOnly())["status"], "aborted_unreadable_meta")
            bad_m.unlink()


class TestH09H10BatchAuthStarvationPacingAndCancel(unittest.TestCase):
    def test_batch_fallback_single_flight_auth_partial_retry_and_retry_cap(self) -> None:
        # Invalid max_outer_retries > 1 rejected!
        with self.assertRaises(ValueError):
            ProviderConfig(max_outer_retries=2)

        dates = ["2025-11-24", "2025-11-25"]
        state = {"refresh_calls": 0, "batch_calls": 0, "ind_calls": {}}

        async def _handler(method: str, client: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            if method == "get_tradingview_token":
                await asyncio.sleep(0.03)
                state["refresh_calls"] += 1
                return "NEW_TOK_1"
            if method == "get_historical_batch":
                state["batch_calls"] += 1
                if client.auth_token == "EXPIRED_TOK":
                    raise tv.AuthenticationError("session expired")
                if client.server == tv.DataServer.ProData:
                    raise tv.ConnectionError("prodata down")
                # Data fallback succeeds with 1 OK, 1 transient failure, 1 permanent failure, 1 uncertain failure + 1 unknown returned!
                return tv.HistoricalBatch(
                    {
                        "AMEX:SPY": _make_hs("SPY", "AMEX", dates),
                        "NYSE:UNKNOWN": _make_hs("UNKNOWN", "NYSE", dates),
                    },
                    failed={
                        "NASDAQ:AAPL": "ConnectionError: socket reset",
                        "NYSE:BADSYM": "SymbolNotFoundError: missing",
                        "NASDAQ:MYST": "WeirdProtocolAnomaly: maybe",
                    },
                )
            # Individual retry for transient NASDAQ:AAPL succeeds!
            k = f"{a[1]}:{a[0]}"
            state["ind_calls"][k] = state["ind_calls"].get(k, 0) + 1
            return _make_hs(a[0], a[1], dates)

        class _FakeTv:
            Interval = tv.Interval
            MarketAdjustment = tv.MarketAdjustment
            SessionType = tv.SessionType
            DataServer = tv.DataServer
            AuthenticationError = tv.AuthenticationError
            RateLimitError = tv.RateLimitError
            SymbolNotFoundError = tv.SymbolNotFoundError
            TimeoutError = tv.TimeoutError
            ConnectionError = tv.ConnectionError
            ProtocolError = tv.ProtocolError
            IncompleteHistoryError = tv.IncompleteHistoryError
            TradingViewError = tv.TradingViewError
            class TradingViewClient:
                @classmethod
                def from_cookies(cls, _cj: str, *, server: Any) -> Any:
                    return _StrictMockClient(None, server, _handler)

        cfg = ProviderConfig(
            auth_token="EXPIRED_TOK",
            cookies_json='{"session":"S","session_signature":"SIG"}',
            data_server="prodata", max_outer_retries=1, retry_base_backoff_sec=0.001,
        )
        prov = TradingViewProvider(
            cfg, tv_module=_FakeTv,
            budget=ConnectionBudget(4),
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _handler),
        )
        ok_map, fail_map = prov.get_historical_batch(
            ["AMEX:SPY", "AMEX:SPY", "NASDAQ:AAPL", "NYSE:BADSYM", "NASDAQ:MYST"]
        )
        self.assertEqual(state["refresh_calls"], 1)
        # C-05.1: Auth renewal is bounded & separate (1 expired + 1 post-auth prodata + 1 data fallback = 3 dispatches,
        # strictly 1 ordinary retry); NO 4th attempt for transient NASDAQ:AAPL!
        self.assertEqual(sorted(ok_map.keys()), ["AMEX:SPY"])
        self.assertIn("NASDAQ:AAPL", fail_map)
        self.assertIn("NYSE:BADSYM", fail_map)
        self.assertIn("NASDAQ:MYST", fail_map)
        self.assertNotIn("AMEX:SPY", state["ind_calls"])
        self.assertNotIn("NASDAQ:AAPL", state["ind_calls"])
        self.assertEqual(prov.last_batch_diagnostics["per_symbol_dispatches"]["NASDAQ:AAPL"], 3)
        self.assertEqual(prov.last_batch_diagnostics["per_symbol_ordinary_retries"]["NASDAQ:AAPL"], 1)
        self.assertEqual(prov.last_batch_diagnostics["auth_refreshes"], 1)
        self.assertEqual(prov.last_batch_diagnostics["symbol_retries"], 0)
        self.assertTrue(prov.last_batch_diagnostics["fallback_used"])
        self.assertEqual(prov.last_batch_diagnostics["duplicates_deduped"], 1)
        self.assertEqual(prov.last_batch_diagnostics["unknown_returned"], ["NYSE:UNKNOWN"])

        # Explicit non-auth C-05.1 regression: ProData ConnectionError -> Data fallback succeeds SPY, returns AAPL transient .failed
        # Total dispatches MUST be strictly 2 (NO 3rd ordinary attempt)!
        fb_calls: list[str] = []
        async def _fb_only_handler(method: str, client: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            if method == "get_historical_batch":
                fb_calls.append(f"batch:{str(client.server).lower()}")
                if client.server == tv.DataServer.ProData:
                    raise tv.ConnectionError("prodata down")
                return tv.HistoricalBatch(
                    {"AMEX:SPY": _make_hs("SPY", "AMEX", dates)},
                    failed={"NASDAQ:AAPL": "ConnectionError: transient on fallback"},
                )
            fb_calls.append(f"ind:{a[1]}:{a[0]}")
            return _make_hs(a[0], a[1], dates)
        prov_fb = TradingViewProvider(
            ProviderConfig(data_server="prodata", max_outer_retries=1, retry_base_backoff_sec=0.001),
            budget=ConnectionBudget(4),
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _fb_only_handler),
        )
        ok_fb, fail_fb = prov_fb.get_historical_batch(["AMEX:SPY", "NASDAQ:AAPL"])
        self.assertEqual(sorted(ok_fb.keys()), ["AMEX:SPY"])
        self.assertIn("NASDAQ:AAPL", fail_fb)
        self.assertEqual(len(fb_calls), 2, f"Expected strictly 2 dispatches, got {fb_calls}")
        self.assertEqual(prov_fb.last_batch_diagnostics["per_symbol_dispatches"]["NASDAQ:AAPL"], 2)
        self.assertEqual(prov_fb.last_batch_diagnostics["per_symbol_ordinary_retries"]["NASDAQ:AAPL"], 1)
        self.assertEqual(prov_fb.last_batch_diagnostics["symbol_retries"], 0)

        # Separate case: NO fallback on wave 1 -> partial transient failure gets 1 selective retry and succeeds!
        p2_calls: dict[str, int] = {}
        async def _partial_only_handler(method: str, _client: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            if method == "get_historical_batch":
                return tv.HistoricalBatch(
                    {"AMEX:SPY": _make_hs("SPY", "AMEX", dates)},
                    failed={"NASDAQ:AAPL": "ConnectionError: transient blip"},
                )
            k = f"{a[1]}:{a[0]}"
            p2_calls[k] = p2_calls.get(k, 0) + 1
            return _make_hs(a[0], a[1], dates)
        prov_p2 = TradingViewProvider(
            ProviderConfig(data_server="data", max_outer_retries=1, retry_base_backoff_sec=0.001),
            budget=ConnectionBudget(4),
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _partial_only_handler),
        )
        ok_p2, fail_p2 = prov_p2.get_historical_batch(["AMEX:SPY", "NASDAQ:AAPL"])
        self.assertEqual(sorted(ok_p2.keys()), ["AMEX:SPY", "NASDAQ:AAPL"])
        self.assertEqual(fail_p2, {})
        self.assertNotIn("AMEX:SPY", p2_calls)
        self.assertEqual(p2_calls["NASDAQ:AAPL"], 1)
        self.assertEqual(prov_p2.last_batch_diagnostics["per_symbol_dispatches"]["AMEX:SPY"], 1)
        self.assertEqual(prov_p2.last_batch_diagnostics["per_symbol_dispatches"]["NASDAQ:AAPL"], 2)

        # max_outer_retries=0 -> strictly 1 wave dispatch, zero selective retries
        prov_r0 = TradingViewProvider(
            ProviderConfig(data_server="data", max_outer_retries=0, retry_base_backoff_sec=0.001),
            budget=ConnectionBudget(4),
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _partial_only_handler),
        )
        ok_r0, fail_r0 = prov_r0.get_historical_batch(["AMEX:SPY", "NASDAQ:AAPL"])
        self.assertEqual(sorted(ok_r0.keys()), ["AMEX:SPY"])
        self.assertIn("NASDAQ:AAPL", fail_r0)
        self.assertEqual(prov_r0.last_batch_diagnostics["symbol_retries"], 0)
        self.assertEqual(prov_r0.last_batch_diagnostics["total_dispatches"], 1)

    def test_elastic_batch_progress_with_stream_max1_shared_pacing_and_cancellation(self) -> None:
        dates = ["2025-11-24", "2025-11-25"]

        # 1. Persistent stream holds 1 of 4 slots -> 4-wide batch MUST proceed at width 3 immediately!
        b4 = ConnectionBudget(max_connections=4)
        s_lease = b4.acquire_slots(1, category="stream", timeout=1.0)
        seen_widths: list[int] = []
        async def _w_handler(_m: str, _c: Any, a: tuple[Any, ...], kw: dict[str, Any]) -> Any:
            seen_widths.append(int(kw["max_concurrency"]))
            return tv.HistoricalBatch({f"{ex}:{sy}": _make_hs(sy, ex, dates) for sy, ex in a[0]}, failed={})
        prov_e = TradingViewProvider(
            ProviderConfig(data_server="data", max_concurrency=4),
            budget=b4,
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _w_handler),
        )
        ok_e, fail_e = prov_e.get_historical_batch(["AMEX:SPY", "NASDAQ:AAPL", "NYSE:JPM", "NASDAQ:MSFT"], max_concurrency=4)
        s_lease.release()
        self.assertEqual(len(ok_e), 4)
        self.assertEqual(fail_e, {})
        self.assertTrue(all(w <= 3 for w in seen_widths))
        self.assertEqual(b4.snapshot()["in_use_total"], 0)

        # 2. max_connections=1 held by stream gives explicit diagnostic timeout
        b1 = ConnectionBudget(max_connections=1)
        s1 = b1.acquire_slots(1, category="stream", timeout=1.0)
        with self.assertRaises(ProviderTimeoutError) as ctx1:
            b1.acquire_up_to(1, 1, category="historical", timeout=0.08)
        self.assertIn("max_connections=1", str(ctx1.exception))
        s1.release()

        # 3. Multiple providers WITHOUT manual limiter sharing share the process-wide TokenBucket!
        reset_process_token_bucket_for_tests(rate_per_sec=2.0, burst=2.0)
        p1 = TradingViewProvider(ProviderConfig(data_server="data"))
        p2 = TradingViewProvider(ProviderConfig(data_server="data"))
        self.assertIs(p1.token_bucket, p2.token_bucket)
        self.assertIs(p1.token_bucket, get_process_token_bucket())

        # 4. Post-grant cancellation: lease stays held until underlying coro actually terminates!
        b_c = ConnectionBudget(max_connections=2)
        started = asyncio.Event()
        release_evt = asyncio.Event()
        async def _slow_h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            started.set()
            try:
                await release_evt.wait()
            except asyncio.CancelledError:
                await asyncio.sleep(0.03)
                raise
            return _make_hs(a[0], a[1], dates)
        prov_c = TradingViewProvider(
            ProviderConfig(data_server="data"),
            budget=b_c,
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _slow_h),
        )
        async def _cancel_mid_op() -> None:
            t = asyncio.create_task(prov_c.async_get_historical("AMEX:SPY"))
            await asyncio.wait_for(started.wait(), timeout=2.0)
            self.assertEqual(b_c.snapshot()["in_use_total"], 1)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            await asyncio.sleep(0.08)
            self.assertEqual(b_c.snapshot()["in_use_total"], 0)
        asyncio.run(_cancel_mid_op())

        # 5. Loop-safe httpx.AsyncClient binding across TWO distinct event loops!
        used_loops: list[int] = []
        fallback_clients_created: list[int] = []
        orig_async_client = httpx.AsyncClient

        class _DummyAsyncClient:
            async def get(self, *_a: Any, **_kw: Any) -> httpx.Response:
                used_loops.append(id(asyncio.get_running_loop()))
                return httpx.Response(
                    200,
                    json={"symbols": [{"symbol": "UNIQX", "exchange": "NYSE", "source_id": "NYSE", "type": "stock"}]},
                    request=httpx.Request("GET", "https://symbol-search.tradingview.com/symbol_search/v3/"),
                )

        class _CallScopedAsyncClient:
            def __init__(self, **_kw: Any) -> None:
                fallback_clients_created.append(id(asyncio.get_running_loop()))
            async def __aenter__(self) -> "_CallScopedAsyncClient":
                return self
            async def __aexit__(self, *_a: Any) -> None:
                return None
            async def get(self, *_a: Any, **_kw: Any) -> httpx.Response:
                return httpx.Response(
                    200,
                    json={"symbols": [{"symbol": "UNIQY", "exchange": "NYSE", "source_id": "NYSE", "type": "stock"}]},
                    request=httpx.Request("GET", "https://symbol-search.tradingview.com/symbol_search/v3/"),
                )

        sr_loop = SymbolResolver(async_client=_DummyAsyncClient())  # type: ignore[arg-type]
        loop1 = asyncio.new_event_loop()
        loop2 = asyncio.new_event_loop()
        try:
            self.assertNotEqual(id(loop1), id(loop2))
            httpx.AsyncClient = _CallScopedAsyncClient  # type: ignore[misc]
            loop1.run_until_complete(sr_loop._search_async("UNIQX"))
            loop2.run_until_complete(sr_loop._search_async("UNIQY"))
        finally:
            httpx.AsyncClient = orig_async_client  # type: ignore[misc]
            loop1.close()
            loop2.close()
        self.assertEqual(used_loops, [id(loop1)])
        self.assertEqual(fallback_clients_created, [id(loop2)])
        self.assertEqual(sr_loop._injected_async_loop_id, id(loop1))

        # 6. Shared multi-provider aggregate pacing measurement (no manually shared limiter!)
        reset_process_token_bucket_for_tests(rate_per_sec=12.0, burst=2.0)
        async def _fast_h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)
        mp_p1 = TradingViewProvider(
            ProviderConfig(data_server="data"),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _fast_h),
        )
        mp_p2 = TradingViewProvider(
            ProviderConfig(data_server="data"),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _fast_h),
        )
        self.assertIs(mp_p1.token_bucket, mp_p2.token_bucket)
        async def _burst_5() -> float:
            t0 = time.monotonic()
            await asyncio.gather(
                mp_p1.async_get_historical("AMEX:SPY"),
                mp_p2.async_get_historical("NASDAQ:AAPL"),
                mp_p1.async_get_historical("NYSE:JPM"),
                mp_p2.async_get_historical("NASDAQ:MSFT"),
                mp_p1.async_get_historical("AMEX:SPY"),
            )
            return time.monotonic() - t0
        elapsed_pace = asyncio.run(_burst_5())
        # burst=2 immediate + 3 tokens at 12/s => >= 0.25s theoretical; assert >= 0.18s!
        self.assertGreaterEqual(elapsed_pace, 0.18, f"expected shared aggregate pacing >= 0.18s, got {elapsed_pace:.3f}s")

    def test_concurrent_single_flight_auth_and_unified_cross_server_retry_cap(self) -> None:
        dates = ["2025-11-24", "2025-11-25"]
        sf_state = {"refresh_calls": 0}

        async def _sf_handler(method: str, client: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            if method == "get_tradingview_token":
                await asyncio.sleep(0.04)
                sf_state["refresh_calls"] += 1
                return "REFRESHED_SINGLE_FLIGHT"
            if client.auth_token == "STALE_TOK":
                raise tv.AuthenticationError("expired")
            return _make_hs(a[0], a[1], dates)

        class _FakeTvSF:
            Interval = tv.Interval
            MarketAdjustment = tv.MarketAdjustment
            SessionType = tv.SessionType
            DataServer = tv.DataServer
            AuthenticationError = tv.AuthenticationError
            RateLimitError = tv.RateLimitError
            SymbolNotFoundError = tv.SymbolNotFoundError
            TimeoutError = tv.TimeoutError
            ConnectionError = tv.ConnectionError
            ProtocolError = tv.ProtocolError
            IncompleteHistoryError = tv.IncompleteHistoryError
            TradingViewError = tv.TradingViewError
            class TradingViewClient:
                @classmethod
                def from_cookies(cls, _cj: str, *, server: Any) -> Any:
                    return _StrictMockClient(None, server, _sf_handler)

        prov_sf = TradingViewProvider(
            ProviderConfig(
                auth_token="STALE_TOK",
                cookies_json='{"session":"S","session_signature":"SIG"}',
                data_server="data", max_outer_retries=1, retry_base_backoff_sec=0.001,
            ),
            tv_module=_FakeTvSF,
            budget=ConnectionBudget(4),
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _sf_handler),
        )
        async def _two_concurrent() -> tuple[Any, Any]:
            return await asyncio.gather(
                prov_sf.async_get_historical("AMEX:SPY"),
                prov_sf.async_get_historical("NASDAQ:AAPL"),
            )
        r_a, r_b = asyncio.run(_two_concurrent())
        self.assertEqual(sf_state["refresh_calls"], 1)
        self.assertEqual(len(r_a.df), 2)
        self.assertEqual(len(r_b.df), 2)

        # Unified cross-server retry cap: prodata fails ConnectionError -> data fallback fails ConnectionError
        # Total dispatches across BOTH servers MUST be strictly 2 (NOT 4!).
        dispatches: list[str] = []
        async def _fail_both(_m: str, client: Any, _a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            dispatches.append(str(client.server))
            raise tv.ConnectionError("socket down")
        prov_cap = TradingViewProvider(
            ProviderConfig(data_server="prodata", max_outer_retries=1, retry_base_backoff_sec=0.001),
            budget=ConnectionBudget(2),
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _fail_both),
        )
        with self.assertRaises(Exception):
            prov_cap.get_historical("AMEX:SPY")
        self.assertEqual(len(dispatches), 2, f"expected unified cross-server dispatch cap == 2, got {dispatches}")


class TestH11H12ProvenanceRedactionAndFilesystem(unittest.TestCase):
    def test_honest_session_provenance_and_full_traceback_redaction(self) -> None:
        secret = "SYNTH_SUPER_SECRET_COOKIE_XYZ_987"
        dates = ["2025-11-24", "2025-11-25"]
        async def _h_ext(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)
        prov_ok = TradingViewProvider(
            ProviderConfig(data_server="data"),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h_ext),
        )
        res_ext = prov_ok.get_historical("AMEX:SPY", session_type="extended")
        self.assertEqual(res_ext.sent_session_type, "extended")
        self.assertIsNone(res_ext.effective_session_type)
        self.assertEqual(res_ext.session_verification_status, "unverified_upstream_request_only")

        # Full traceback & logger.exception MUST NOT contain raw secret marker!
        async def _h_fail(_m: str, _c: Any, _a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            raise tv.AuthenticationError(f"upstream rejected credential {secret} Bearer {secret}")
        prov_s = TradingViewProvider(
            ProviderConfig(data_server="data", auth_token=secret),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h_fail),
        )
        tb_text = ""
        buf = io.StringIO()
        handler = logging.StreamHandler(buf)
        log = logging.getLogger("test_redaction")
        log.addHandler(handler)
        try:
            prov_s.get_historical("AMEX:SPY")
        except Exception as exc:
            tb_text = traceback.format_exc()
            log.exception("caught")
            self.assertNotIn(secret, str(exc))
            self.assertNotIn(secret, repr(exc))
        finally:
            log.removeHandler(handler)
        self.assertNotIn(secret, tb_text)
        self.assertNotIn(secret, buf.getvalue())
        self.assertNotIn(secret, redact_secrets(f"Cookie: {secret}; Bearer {secret}", (secret,)))

    def test_symlink_escape_corrupt_collision_and_provider_version_compat(self) -> None:
        dates = ["2025-11-24", "2025-11-25"]
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)
        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(
                td, prov,
                clock_fn=lambda: dt.datetime(2025, 11, 29, tzinfo=UTC),
                key_hash_fn=lambda _k: "1234567890abcdef",
            )
            r_a = cache.get_ohlcv("NYSE:BRK.B", start_date=dates[0], end_date=dates[-1])
            r_b = cache.get_ohlcv("NYSE:BRK_B", start_date=dates[0], end_date=dates[-1])
            # Corrupt slot 0 (BRK.B) -> sibling slot 1 (BRK_B) MUST remain accessible (non-shadowing)!
            meta_files = sorted((Path(td) / "ohlcv").glob("*.meta.json"))
            self.assertEqual(len(meta_files), 2)
            meta_files[0].write_text("{corrupt")
            r_b_hit = cache.get_ohlcv("NYSE:BRK_B", start_date=dates[0], end_date=dates[-1], cache_only=True)
            self.assertEqual(r_b_hit.provenance.canonical_symbol, "NYSE:BRK_B")

            # Incompatible provider_version (even starting with 'tradingview-rs') MUST fail validation!
            meta_b = json.loads(meta_files[1].read_text())
            meta_b["provider_version"] = "tradingview-rs@99999999"
            meta_files[1].write_text(json.dumps(meta_b))
            with self.assertRaises(CacheCorruptionError):
                cache.get_ohlcv("NYSE:BRK_B", cache_only=True)

            # Symlink escape inside snapshots/ohlcv MUST raise CacheCorruptionError!
            outside = Path(td) / "outside.parquet"
            outside.write_bytes(b"outside")
            sym_p = Path(td) / "snapshots" / "ohlcv" / f"{'b' * 64}.parquet"
            sym_p.symlink_to(outside)
            with self.assertRaises(CacheCorruptionError):
                cache._read_and_validate_snapshot("b" * 64)
            _ = r_a, r_b


class TestC02C03OwnershipDepthAndProvenance(unittest.TestCase):
    """C-02 (F-03, F-09) & C-03 (F-04, F-08): Ownership, schemas, multi-gen depth, truncated & session provenance."""

    def test_cross_symbol_pointer_swap_missing_manifest_and_foreign_snapshot_preserved(self) -> None:
        dates = ["2025-11-17", "2025-11-18", "2025-11-19", "2025-11-20", "2025-11-21"]
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates, base=(200.0 if a[0] == "AAPL" else 500.0))

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 22, 12, 0, tzinfo=UTC))
            spy = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            aapl = cache.get_ohlcv("NASDAQ:AAPL", start_date=dates[0], end_date=dates[-1])
            aapl_sha = str(aapl.provenance.snapshot_sha256)
            aapl_mid = str(aapl.provenance.replay_manifest_id)
            aapl_snap_fp = Path(td) / "snapshots" / "ohlcv" / f"{aapl_sha}.parquet"
            spy_meta_fp = next(p for p in (Path(td) / "ohlcv").glob("*SPY*.meta.json"))
            orig_spy_meta = json.loads(spy_meta_fp.read_text())

            # Case 1: SPY pointer swapped to AAPL SHA (keeping SPY manifest) -> REJECTED & AAPL snapshot preserved!
            swap_sha = dict(orig_spy_meta)
            swap_sha["active_snapshot_sha256"] = aapl_sha
            spy_meta_fp.write_text(json.dumps(swap_sha))
            with self.assertRaises(CacheCorruptionError):
                cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], cache_only=True)
            self.assertTrue(aapl_snap_fp.is_file())

            # Case 2: SPY pointer swapped to BOTH AAPL SHA and AAPL manifest_id -> REJECTED & AAPL snapshot preserved!
            swap_both = dict(orig_spy_meta)
            swap_both["active_snapshot_sha256"] = aapl_sha
            swap_both["active_manifest_id"] = aapl_mid
            spy_meta_fp.write_text(json.dumps(swap_both))
            with self.assertRaises(CacheCorruptionError):
                cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], cache_only=True)
            self.assertTrue(aapl_snap_fp.is_file())

            # Normal refresh recovers SPY safely by quarantining ONLY the corrupt pointer (AAPL untouched)!
            rec_spy = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            self.assertAlmostEqual(float(rec_spy.df["Close"].iloc[0]), float(spy.df["Close"].iloc[0]), places=6)
            self.assertTrue(aapl_snap_fp.is_file())
            self.assertEqual(len(cache.get_ohlcv("NASDAQ:AAPL", start_date=dates[0], end_date=dates[-1], cache_only=True).df), 5)

            # Case 3: Missing active manifest -> REJECTED under cache_only!
            spy_meta_cur = json.loads(next(p for p in (Path(td) / "ohlcv").glob("*SPY*.meta.json")).read_text())
            spy_mf = Path(td) / "snapshots" / "manifests" / f"{spy_meta_cur['active_manifest_id']}.json"
            saved_mf = spy_mf.read_text()
            spy_mf.unlink()
            with self.assertRaises(CacheCorruptionError):
                cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], cache_only=True)
            spy_mf.write_text(saved_mf)

    def test_exact_parquet_schema_and_strict_nested_metadata_validation(self) -> None:
        dates = ["2025-11-17", "2025-11-18", "2025-11-19"]
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 22, 12, 0, tzinfo=UTC))
            cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            meta_fp = next((Path(td) / "ohlcv").glob("*.meta.json"))
            orig_meta = json.loads(meta_fp.read_text())

            # Extra unexpected Parquet column MUST fail _read_and_validate_snapshot!
            idx = pd.date_range("2025-11-17", periods=3, freq="D", tz="UTC").as_unit("ns")
            tbl_extra = pa.table({
                "timestamp_utc": pa.array(idx.to_pydatetime(), type=pa.timestamp("ns", tz="UTC")),
                "Open": pa.array([100.0, 101.0, 102.0], type=pa.float64()),
                "High": pa.array([101.0, 102.0, 103.0], type=pa.float64()),
                "Low": pa.array([99.0, 100.0, 101.0], type=pa.float64()),
                "Close": pa.array([100.5, 101.5, 102.5], type=pa.float64()),
                "Volume": pa.array([1000.0, 1000.0, 1000.0], type=pa.float64()),
                "is_finalized": pa.array([True, True, True], type=pa.bool_()),
                "sneaky_extra": pa.array([1, 2, 3], type=pa.int64()),
            })
            tmp_pq = Path(td) / "extra.parquet"
            pq.write_table(tbl_extra, tmp_pq)
            extra_sha = hashlib.sha256(tmp_pq.read_bytes()).hexdigest()
            (Path(td) / "snapshots" / "ohlcv" / f"{extra_sha}.parquet").write_bytes(tmp_pq.read_bytes())
            with self.assertRaises(CacheCorruptionError):
                cache._read_and_validate_snapshot(extra_sha, quarantine_on_corrupt=False)

            # Malformed nested metadata cases MUST raise CacheCorruptionError (never TypeError/KeyError/ValueError)
            for mut_fn, label in (
                (lambda m: m.update({"pagination_stop": ["reached_from"]}), "list pagination_stop"),
                (lambda m: m.update({"provider_version": {"bad": 1}}), "dict provider_version"),
                (lambda m: m.update({"revision_status": "invented_status"}), "invalid revision_status"),
                (lambda m: m.update({"cache_schema_version": True}), "bool schema_version"),
                (lambda m: m.update({"first_bar_utc": "2025-11-20T00:00:00+00:00", "last_finalized_bar_utc": "2025-11-17T00:00:00+00:00"}), "chronological violation"),
                (lambda m: m.update({"dropped_rows_upstream": True}), "bool counter"),
                (lambda m: m.update({"previous_snapshots": [{"snapshot_sha256": "not_sha"}]}), "malformed prev snapshot"),
                (lambda m: m.pop("active_manifest_id"), "missing active_manifest_id"),
                (lambda m: m.update({"truncated_snapshot_sha256": "a" * 64}), "dangling truncated ref"),
            ):
                bad = dict(orig_meta)
                mut_fn(bad)
                meta_fp.write_text(json.dumps(bad))
                with self.assertRaises(CacheCorruptionError, msg=label):
                    cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], cache_only=True)

    def test_multi_generation_depth_truncation_tail_extension_and_bounded_force_refresh(self) -> None:
        """C-03.1 & C-03.2 rapid-diagnosis 100-session fixture (100 -> 30 trunc -> 40 ext -> 105 rejected -> 110 recovered).

        Note: the combined full-scale 50,000 -> 15,000 -> 15,010 -> 50,005 -> 50,010 fixture is
        ``TestR05CombinedFullScaleDepthRecovery.test_combined_full_scale_50000_multi_generation_depth_recovery``.
        """
        xnys = get_market_calendar("XNYS")
        all_d = xnys.expected_sessions("2024-01-02", "2024-06-28")
        d_100 = all_d[:100]
        d_105 = all_d[:105]
        d_110 = all_d[:110]
        mode = {"step": "init", "now": dt.datetime(2024, 5, 24, 22, 0, tzinfo=UTC)}

        async def _h(_m: str, _c: Any, a: tuple[Any, ...], kw: dict[str, Any]) -> Any:
            s = mode["step"]
            if s == "init":
                return _make_hs(a[0], a[1], d_100, base=100.0, factor=1.0, ps="reached_from")
            if s == "trunc":
                return _make_hs(a[0], a[1], d_100[-30:], base=100.0 + 70 * 0.25, factor=0.5, ps="bar_limit")
            if s == "ext_110":
                return _make_hs(a[0], a[1], d_110[-25:], base=100.0 + 85 * 0.25, factor=0.5, ps="reached_from")
            if s == "partial_rec_105":
                return _make_hs(a[0], a[1], d_105, base=100.0, factor=0.5, ps="reached_from")
            if s == "full_rec_110":
                return _make_hs(a[0], a[1], d_110, base=100.0, factor=0.5, ps="reached_from")
            if s == "bounded_sub":
                return _make_hs(a[0], a[1], d_110[-10:], base=100.0 + 100 * 0.25, factor=0.5, ps="reached_from")
            raise AssertionError(s)

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: mode["now"])
            r0 = cache.get_ohlcv("AMEX:SPY", start_date=d_100[0], end_date=d_100[-1])
            sha0 = str(r0.provenance.snapshot_sha256)
            self.assertEqual(r0.provenance.dataset_version, 1)

            # Truncated split revision on Day 1..100 (keeps Day 1..100 unrevised as active + last 30 revised as truncated!)
            mode["step"] = "trunc"
            r_tr = cache.get_ohlcv("AMEX:SPY", start_date=d_100[0], end_date=d_100[-1], force_refresh=True)
            self.assertEqual(r_tr.provenance.revision_status, "full_refresh_depth_truncated")
            self.assertEqual(r_tr.provenance.dataset_version, 2)
            t_fetched_orig = r_tr.provenance.fetched_at_utc

            # Advance clock and extend revised tail to Day 110
            mode["now"] = dt.datetime(2024, 6, 8, 12, 0, tzinfo=UTC)
            mode["step"] = "ext_110"
            r_ext = cache.get_ohlcv("AMEX:SPY", start_date=d_100[-15], end_date=d_110[-1])
            self.assertEqual(r_ext.provenance.revision_status, "full_refresh_depth_truncated")
            ext_sha = str(r_ext.provenance.snapshot_sha256)
            ext_mid = str(r_ext.provenance.replay_manifest_id)
            ext_ver = r_ext.provenance.dataset_version
            self.assertEqual(ext_ver, 3)

            # C-03.2: Truncated cache hit MUST return truncated manifest's provenance (NOT parent v1!)
            r_thit = cache.get_ohlcv("AMEX:SPY", start_date=d_100[-15], end_date=d_110[-1])
            self.assertEqual(r_thit.provenance.cache_status, "hit")
            self.assertEqual(r_thit.provenance.snapshot_sha256, ext_sha)
            self.assertEqual(r_thit.provenance.replay_manifest_id, ext_mid)
            self.assertEqual(r_thit.provenance.dataset_version, ext_ver)
            self.assertEqual(r_thit.provenance.fetched_at_utc, r_ext.provenance.fetched_at_utc)
            self.assertNotEqual(r_thit.provenance.fetched_at_utc, r0.provenance.fetched_at_utc)
            self.assertEqual(r_thit.provenance.original_row_count, 40)

            # C-03.1: Recovery Day 1..105 loses revised Day 106..110 -> MUST BE REJECTED!
            mode["step"] = "partial_rec_105"
            r_bad_rec = cache.get_ohlcv("AMEX:SPY", start_date=d_100[0], end_date=d_110[-1], force_refresh=True, allow_partial_history=True)
            self.assertEqual(r_bad_rec.coverage.decision, "REJECT")
            self.assertTrue(any(i.code == "HISTORY_DEPTH_LOSS" for i in r_bad_rec.coverage.issues))
            meta_after_bad = json.loads(next((Path(td) / "ohlcv").glob("*.meta.json")).read_text())
            self.assertEqual(meta_after_bad["active_snapshot_sha256"], sha0)
            self.assertEqual(meta_after_bad["truncated_snapshot_sha256"], ext_sha)
            self.assertEqual(meta_after_bad["revision_status"], "full_refresh_depth_truncated")

            # Valid full recovery Day 1..110 clears truncated state & preserves monotonic version 4!
            mode["step"] = "full_rec_110"
            r_ok_rec = cache.get_ohlcv("AMEX:SPY", start_date=d_100[0], end_date=d_110[-1], force_refresh=True)
            self.assertEqual(r_ok_rec.coverage.decision, "PROCEED")
            self.assertEqual(r_ok_rec.provenance.revision_status, "clean")
            self.assertEqual(len(r_ok_rec.df), 110)
            self.assertEqual(r_ok_rec.provenance.dataset_version, 4)
            full_sha = str(r_ok_rec.provenance.snapshot_sha256)

            # Bounded force_refresh returns requested 10-bar window WITHOUT shrinking durable 110-bar cache!
            mode["step"] = "bounded_sub"
            r_bnd = cache.get_ohlcv("AMEX:SPY", start_date=d_110[-10], end_date=d_110[-1], force_refresh=True)
            self.assertEqual(r_bnd.coverage.decision, "PROCEED")
            self.assertEqual(len(r_bnd.df), 10)
            self.assertEqual(r_bnd.provenance.cache_status, "bypass")
            self.assertIsNone(r_bnd.provenance.snapshot_sha256)
            self.assertEqual(r_bnd.provenance.revision_status, "bounded_refresh_not_cached")
            meta_final = json.loads(next((Path(td) / "ohlcv").glob("*.meta.json")).read_text())
            self.assertEqual(meta_final["active_snapshot_sha256"], full_sha)
            self.assertEqual(meta_final["row_count"], 110)
            _ = t_fetched_orig

    def test_honest_unverified_session_provenance_for_all_sessions(self) -> None:
        dates = ["2025-11-24", "2025-11-25"]
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)
        prov = TradingViewProvider(
            ProviderConfig(data_server="data"),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
        )
        for sess in ("regular", "extended", "premarket", "postmarket"):
            r = prov.get_historical("AMEX:SPY", session_type=sess)
            self.assertEqual(r.sent_session_type, sess)
            self.assertIsNone(r.effective_session_type)
            self.assertEqual(r.session_verification_status, "unverified_upstream_request_only")


def _read_file_registry(reg_path: Path) -> set[str]:
    if not reg_path.exists():
        return set()
    lock_p = reg_path.with_suffix(".lock")
    with lock_p.open("a+b") as lfh:
        import fcntl
        fcntl.flock(lfh.fileno(), fcntl.LOCK_SH)
        try:
            if not reg_path.exists():
                return set()
            return set(json.loads(reg_path.read_text(encoding="utf-8")))
        finally:
            fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)


def _append_file_registry(reg_path: Path, sha: str, mid: str) -> bool:
    lock_p = reg_path.with_suffix(".lock")
    with lock_p.open("a+b") as lfh:
        import fcntl
        fcntl.flock(lfh.fileno(), fcntl.LOCK_EX)
        try:
            cur = set(json.loads(reg_path.read_text(encoding="utf-8"))) if reg_path.exists() else set()
            cur.add(sha)
            cur.add(mid)
            tmp = reg_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(sorted(cur)), encoding="utf-8")
            os.replace(tmp, reg_path)
            return True
        finally:
            fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)


def _mp_c04_register(td: str, reg_file: str, sha: str, mid: str, barrier: Any, out_q: Any) -> None:
    try:
        reg_p = Path(reg_file)
        cache = MarketDataCache(td, provider=None, clock_fn=lambda: dt.datetime(2027, 1, 1, tzinfo=UTC))
        barrier.wait(timeout=10)
        res = cache.register_snapshot_reference(
            snapshot_sha256=sha,
            replay_manifest_id=mid,
            register_fn=lambda s, m: _append_file_registry(reg_p, s, m),
        )
        out_q.put({"ok": res["status"] == "registered", "role": "registrar"})
    except BaseException as exc:
        out_q.put({"ok": False, "role": "registrar", "error": f"{type(exc).__name__}: {exc}"})


class _MpFileRef:
    def __init__(self, reg_file: str) -> None:
        self._reg_p = Path(reg_file)

    def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
        return _read_file_registry(self._reg_p) if kind == "ohlcv" else set()


def _mp_c04_gc(td: str, reg_file: str, barrier: Any, out_q: Any) -> None:
    try:
        cache = MarketDataCache(td, provider=None, clock_fn=lambda: dt.datetime(2027, 1, 1, tzinfo=UTC))
        barrier.wait(timeout=10)
        st = cache.prune_unreferenced_snapshots(_MpFileRef(reg_file), keep_latest_per_key=0, max_age_days=0)
        out_q.put({"ok": st.get("status") == "ok", "role": "gc", "deleted": st.get("deleted", []), "deleted_manifests": st.get("deleted_manifests", [])})
    except BaseException as exc:
        out_q.put({"ok": False, "role": "gc", "error": f"{type(exc).__name__}: {exc}"})


class TestC04GCContainmentAndRefCoordination(unittest.TestCase):
    """C-04 (F-05): Zero-retention deletion, bidirectional closure, symlink containment, register_snapshot_reference."""

    def test_zero_retention_deletion_and_bidirectional_pinning(self) -> None:
        dates = ["2025-11-17", "2025-11-18", "2025-11-19"]
        state = {"factor": 1.0}
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates, factor=state["factor"])

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            now_box = [dt.datetime(2025, 11, 22, 12, 0, tzinfo=UTC)]
            cache = MarketDataCache(td, prov, clock_fn=lambda: now_box[0])

            # v1 -> v2 -> v3 so v1 is in previous_snapshots (not active, not prior_unrevised!)
            r1 = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            state["factor"] = 2.0
            r2 = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], force_refresh=True)
            state["factor"] = 3.0
            r3 = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], force_refresh=True)
            # Also create shared-bytes QQQ matching SPY v1 bytes -> test content-only conservative pinning
            state["factor"] = 1.0
            qqq = cache.get_ohlcv("NASDAQ:QQQ", start_date=dates[0], end_date=dates[-1])
            self.assertEqual(qqq.provenance.snapshot_sha256, r1.provenance.snapshot_sha256)
            self.assertNotEqual(qqq.provenance.replay_manifest_id, r1.provenance.replay_manifest_id)

            # Set old mtimes on v1 snapshot & manifest so age filter passes
            old_ts = dt.datetime(2020, 1, 1, tzinfo=UTC).timestamp()
            v1_snap = Path(td) / "snapshots" / "ohlcv" / f"{r1.provenance.snapshot_sha256}.parquet"
            v1_mf = Path(td) / "snapshots" / "manifests" / f"{r1.provenance.replay_manifest_id}.json"
            os.utime(v1_snap, (old_ts, old_ts))
            os.utime(v1_mf, (old_ts, old_ts))
            now_box[0] = dt.datetime(2027, 1, 1, tzinfo=UTC)

            class _EmptyRef:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    return set()

            # 1. Content-only pin on shared SHA retains BOTH SPY v1 manifest AND QQQ manifest conservatively!
            class _ContentOnlyPin:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    return {str(r1.provenance.snapshot_sha256)} if kind == "ohlcv" else set()
            res_cp = cache.prune_unreferenced_snapshots(_ContentOnlyPin(), keep_latest_per_key=0, max_age_days=0)
            self.assertEqual(res_cp["status"], "ok")
            self.assertTrue(v1_snap.is_file())
            self.assertTrue(v1_mf.is_file())
            self.assertTrue((Path(td) / "snapshots" / "manifests" / f"{qqq.provenance.replay_manifest_id}.json").is_file())

            # 2. Remove QQQ pointer so v1 becomes genuinely unreferenced; keep_latest=0, dry_run=True deletes NOTHING
            for p in (Path(td) / "ohlcv").glob("*QQQ*.meta.json"):
                p.unlink()
            res_dry = cache.prune_unreferenced_snapshots(_EmptyRef(), keep_latest_per_key=0, max_age_days=0, dry_run=True)
            self.assertEqual(res_dry["status"], "ok")
            self.assertIn(r1.provenance.snapshot_sha256, res_dry["deleted"])
            self.assertTrue(v1_snap.is_file())

            # 3. Real zero-retention GC (keep_latest_per_key=0, max_age_days=0) ACTUALLY deletes v1 snapshot + both manifests!
            res_del = cache.prune_unreferenced_snapshots(_EmptyRef(), keep_latest_per_key=0, max_age_days=0)
            self.assertEqual(res_del["status"], "ok")
            self.assertIn(r1.provenance.snapshot_sha256, res_del["deleted"])
            self.assertIn(r1.provenance.replay_manifest_id, res_del["deleted_manifests"])
            self.assertIn(qqq.provenance.replay_manifest_id, res_del["deleted_manifests"])
            self.assertFalse(v1_snap.exists())
            self.assertFalse(v1_mf.exists())
            # Active v3 and prior_unrevised v2 remain preserved!
            self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{r2.provenance.snapshot_sha256}.parquet").is_file())
            self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{r3.provenance.snapshot_sha256}.parquet").is_file())

            # 4. Negative keep_latest_per_key rejected loudly
            with self.assertRaises(ValueError):
                cache.prune_unreferenced_snapshots(_EmptyRef(), keep_latest_per_key=-1)

            # 5. Content-dedup reuse refreshes mtime on existing snapshot!
            old_ts2 = dt.datetime(2020, 1, 1, tzinfo=UTC).timestamp()
            v3_snap = Path(td) / "snapshots" / "ohlcv" / f"{r3.provenance.snapshot_sha256}.parquet"
            os.utime(v3_snap, (old_ts2, old_ts2))
            cache._write_snapshot_atomic(r3.df)
            self.assertGreater(v3_snap.stat().st_mtime, old_ts2 + 1000)

    def test_symlink_parent_containment_external_sentinels_untouched(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ext_dir = Path(td) / "external"
            ext_dir.mkdir()
            sentinel_sha = "e" * 64
            sentinel_pq = ext_dir / f"{sentinel_sha}.parquet"
            sentinel_pq.write_bytes(b"DO_NOT_DELETE_EXTERNAL")
            sentinel_mf = ext_dir / f"{sentinel_sha}.json"
            sentinel_mf.write_text('{"sentinel": true}')
            old_ts = dt.datetime(2020, 1, 1, tzinfo=UTC).timestamp()
            os.utime(sentinel_pq, (old_ts, old_ts))
            os.utime(sentinel_mf, (old_ts, old_ts))

            class _EmptyRef:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    return set()

            for link_rel in ("snapshots/ohlcv", "snapshots/manifests", "snapshots"):
                croot = Path(td) / f"cache_{link_rel.replace('/', '_')}"
                croot.mkdir()
                link_p = croot / link_rel
                link_p.parent.mkdir(parents=True, exist_ok=True)
                link_p.symlink_to(ext_dir)
                cache = MarketDataCache(croot, clock_fn=lambda: dt.datetime(2026, 12, 22, tzinfo=UTC))
                res = cache.prune_unreferenced_snapshots(_EmptyRef(), keep_latest_per_key=0, max_age_days=0)
                self.assertEqual(res["status"], "aborted_unsafe_cache_directory", f"{link_rel}: {res}")
                self.assertEqual(res["deleted"], [])
                self.assertEqual(res["deleted_manifests"], [])
                self.assertTrue(sentinel_pq.is_file(), f"External parquet deleted via {link_rel}!")
                self.assertTrue(sentinel_mf.is_file(), f"External manifest deleted via {link_rel}!")

    def test_concurrent_register_snapshot_reference_and_gc_multiprocess(self) -> None:
        dates = ["2025-11-17", "2025-11-18", "2025-11-19"]
        state = {"factor": 1.0}
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates, factor=state["factor"])

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2026, 12, 22, tzinfo=UTC))
            r1 = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            state["factor"] = 2.0
            cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], force_refresh=True)
            state["factor"] = 3.0
            cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1], force_refresh=True)
            # Also plant an old unreferenced orphan that GC MUST genuinely delete!
            orphan_sha = "9" * 64
            orphan_fp = Path(td) / "snapshots" / "ohlcv" / f"{orphan_sha}.parquet"
            orphan_fp.write_bytes(b"old_orphan")
            old_ts = dt.datetime(2020, 1, 1, tzinfo=UTC).timestamp()
            os.utime(orphan_fp, (old_ts, old_ts))

            # Registration error propagates cleanly without leaving lock held!
            def _boom(_s: str, _m: str) -> None:
                raise RuntimeError("sqlite busy during register")
            with self.assertRaises(RuntimeError):
                cache.register_snapshot_reference(
                    snapshot_sha256=str(r1.provenance.snapshot_sha256),
                    replay_manifest_id=str(r1.provenance.replay_manifest_id),
                    register_fn=_boom,
                )

            # Multiprocess spawn race: 1 registrar pins r1 while 2 GCs run aggressively with keep=0, age=0!
            # Use a file-backed flock registry mirroring Phase 2 SQLite snapshot_refs (sandbox-safe, no sockets).
            reg_file = str(Path(td) / "fake_refs.json")
            ctx = multiprocessing.get_context("spawn")
            barrier = ctx.Barrier(3)
            q: Any = ctx.Queue()
            procs = [
                ctx.Process(target=_mp_c04_register, args=(td, reg_file, str(r1.provenance.snapshot_sha256), str(r1.provenance.replay_manifest_id), barrier, q)),
                ctx.Process(target=_mp_c04_gc, args=(td, reg_file, barrier, q)),
                ctx.Process(target=_mp_c04_gc, args=(td, reg_file, barrier, q)),
            ]
            for p in procs:
                p.start()
            for p in procs:
                p.join(timeout=20)
                self.assertEqual(p.exitcode, 0)
            msgs = [q.get(timeout=5) for _ in range(3)]
            gc_msgs = [m for m in msgs if m.get("role") == "gc"]
            reg_msgs = [m for m in msgs if m.get("role") == "registrar"]
            self.assertEqual(len(gc_msgs), 2)
            self.assertEqual(len(reg_msgs), 1)
            self.assertTrue(all(m.get("ok") for m in gc_msgs), gc_msgs)
            gc_deleted = [d for m in gc_msgs for d in m.get("deleted", [])]
            self.assertIn(orphan_sha, gc_deleted, "Expected GC to genuinely delete orphan!")
            self.assertFalse(orphan_fp.exists())

            r1_sha = str(r1.provenance.snapshot_sha256)
            r1_mid = str(r1.provenance.replay_manifest_id)
            reg_res = reg_msgs[0]
            reg_refs = _read_file_registry(Path(reg_file))
            if reg_res.get("ok"):
                # Outcome A (registrar won LOCK_SH before GC LOCK_EX): r1 MUST be registered AND preserved intact!
                self.assertIn(r1_sha, reg_refs)
                self.assertIn(r1_mid, reg_refs)
                self.assertNotIn(r1_sha, gc_deleted)
                self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{r1_sha}.parquet").is_file())
                self.assertEqual(len(cache.replay_snapshot(replay_manifest_id=r1_mid)), 3)
            else:
                # Outcome B (GC won LOCK_EX before registrar LOCK_SH): GC deleted r1, AND registrar safely refused
                # with SnapshotNotFoundError without inserting a dangling reference into the registry!
                self.assertIn("SnapshotNotFoundError", str(reg_res.get("error", "")), reg_res)
                self.assertIn(r1_sha, gc_deleted)
                self.assertNotIn(r1_sha, reg_refs)
                self.assertNotIn(r1_mid, reg_refs)
                self.assertFalse((Path(td) / "snapshots" / "ohlcv" / f"{r1_sha}.parquet").exists())


    def test_c05_sync_dispatch_failure_and_deterministic_event_cancellation(self) -> None:
        """C-05.2 & C-05.3 (F-07): Zero leaked slots on sync failure & Event-gated cleanup ownership."""
        # 1. client_factory raises synchronously right after acquiring slot (single + batch)
        b_sync = ConnectionBudget(max_connections=1)
        def _boom_factory(auth_token: str | None = None, server: Any = None) -> Any:
            raise RuntimeError("sync boom inside client_factory")
        prov_boom = TradingViewProvider(
            ProviderConfig(data_server="data", max_outer_retries=0),
            budget=b_sync,
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=_boom_factory,
        )
        with self.assertRaises(Exception):
            prov_boom.get_historical("AMEX:SPY")
        self.assertEqual(b_sync.snapshot()["in_use_total"], 0)
        ok_b, fail_b = prov_boom.get_historical_batch(["AMEX:SPY"])
        self.assertEqual(ok_b, {})
        self.assertIn("AMEX:SPY", fail_b)
        self.assertEqual(b_sync.snapshot()["in_use_total"], 0)

        # 2. Method invocation raises synchronously (before coroutine returned)
        class _SyncMethodFailClient:
            def __init__(self, *_a: Any, **_kw: Any) -> None:
                pass
            def get_historical(self, *_a: Any, **_kw: Any) -> Any:
                raise ValueError("bad sync arg")
            def get_historical_batch(self, *_a: Any, **_kw: Any) -> Any:
                raise ValueError("bad sync batch arg")
        prov_m = TradingViewProvider(
            ProviderConfig(data_server="data", max_outer_retries=0),
            budget=b_sync,
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _SyncMethodFailClient(),
        )
        with self.assertRaises(Exception):
            prov_m.get_historical("AMEX:SPY")
        self.assertEqual(b_sync.snapshot()["in_use_total"], 0)
        prov_m.get_historical_batch(["AMEX:SPY"])
        self.assertEqual(b_sync.snapshot()["in_use_total"], 0)

        # 3. ensure_future raises synchronously -> unscheduled coro closed & lease released once!
        dates = ["2025-11-24", "2025-11-25"]
        async def _ok_h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)
        prov_ef = TradingViewProvider(
            ProviderConfig(data_server="data", max_outer_retries=0),
            budget=b_sync,
            token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _ok_h),
        )
        orig_ef = asyncio.ensure_future
        def _boom_ef(coro: Any, **_kw: Any) -> Any:
            raise RuntimeError("sync boom inside ensure_future")
        asyncio.ensure_future = _boom_ef  # type: ignore[assignment]
        try:
            with self.assertRaises(Exception):
                prov_ef.get_historical("AMEX:SPY")
        finally:
            asyncio.ensure_future = orig_ef  # type: ignore[assignment]
        self.assertEqual(b_sync.snapshot()["in_use_total"], 0)
        # Full budget reacquirable immediately (zero leaks, zero negative counters!)
        l_re = b_sync.acquire_slots(1, category="historical", timeout=0.1)
        l_re.release()
        self.assertEqual(b_sync.snapshot()["in_use_total"], 0)

        # 4. Deterministic asyncio.Event-gated cancellation lifetime (no blind sleeps!)
        async def _event_gated_cancel() -> None:
            b_ev = ConnectionBudget(max_connections=1)
            started = asyncio.Event()
            in_cleanup = asyncio.Event()
            cleanup_gate = asyncio.Event()
            async def _gated_h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
                started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    in_cleanup.set()
                    await cleanup_gate.wait()
                    raise
                return _make_hs(a[0], a[1], dates)
            prov_g = TradingViewProvider(
                ProviderConfig(data_server="data", max_outer_retries=0),
                budget=b_ev,
                token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _gated_h),
            )
            t = asyncio.create_task(prov_g.async_get_historical("AMEX:SPY"))
            await asyncio.wait_for(started.wait(), timeout=2.0)
            self.assertEqual(b_ev.snapshot()["in_use_total"], 1)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            await asyncio.wait_for(in_cleanup.wait(), timeout=2.0)
            # Slot MUST remain occupied while cleanup is held behind cleanup_gate!
            self.assertEqual(b_ev.snapshot()["in_use_total"], 1)
            with self.assertRaises(ProviderTimeoutError):
                b_ev.acquire_slots(1, category="historical", timeout=0.05)
            cleanup_gate.set()
            # Releasing gate completes cleanup and returns slot immediately!
            l_after = await asyncio.wait_for(b_ev.async_acquire_slots(1, category="historical", timeout=2.0), timeout=2.0)
            l_after.release()
            self.assertEqual(b_ev.snapshot()["in_use_total"], 0)
        asyncio.run(_event_gated_cancel())


class TestC06PaginationMatrixAndRecovery(unittest.TestCase):
    """C-06.1 & C-06.2 (#15, #18): Full 9-value PaginationStop behavioral matrix & recovery after failures."""

    def test_all_9_pagination_stops_behavioral_outcome_matrix(self) -> None:
        xnys = get_market_calendar("XNYS")
        all_d = xnys.expected_sessions("2025-11-03", "2025-11-28")
        # Build DataFrames for: complete, missing leading (3 bars), missing trailing (3 bars)
        def _df_for(dates: list[str]) -> pd.DataFrame:
            idx = pd.DatetimeIndex(
                [dt.datetime.fromisoformat(d).replace(hour=14, minute=30, tzinfo=UTC) for d in dates],
                name="timestamp_utc",
            ).as_unit("ns")
            c = np.linspace(100.0, 100.0 + len(dates) - 1, len(dates), dtype="float64")
            return pd.DataFrame({"Open": c - 0.1, "High": c + 0.5, "Low": c - 0.5, "Close": c, "Volume": 1000.0}, index=idx)

        df_full = _df_for(all_d)
        df_no_lead = _df_for(all_d[3:])
        df_no_trail = _df_for(all_d[:-3])
        now = dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC)
        stops = (
            "reached_from",
            "reached_max_bars",
            "max_pages",
            "end_of_history",
            "bar_limit",
            "no_more_data",
            "timeout",
            "connection_closed",
            None,
        )
        transport_stops = {"timeout", "connection_closed"}
        depth_stops = {"bar_limit", "max_pages", "no_more_data"}
        complete_stops = {"reached_from", "reached_max_bars", "end_of_history"}

        for ps in stops:
            is_comp = (ps in complete_stops) if ps is not None else None

            # 1. Complete coverage on known calendar
            for allow_p in (False, True):
                rep, _, _ = evaluate_coverage(
                    df_full, calendar=xnys, requested_start_date=all_d[0], requested_end_date=all_d[-1],
                    pagination_stop=ps, is_complete_upstream=is_comp, now_utc=now, allow_partial_history=allow_p,
                )
                codes = {i.code: i.severity for i in rep.issues}
                if ps in transport_stops:
                    self.assertEqual(codes.get("PAGINATION_TRANSPORT_INCOMPLETE"), "REJECT_OVERRIDABLE", f"ps={ps}")
                    self.assertEqual(rep.decision, "WARN" if allow_p else "REJECT", f"ps={ps} allow={allow_p}")
                else:
                    self.assertNotIn("PAGINATION_TRANSPORT_INCOMPLETE", codes)
                    self.assertNotIn("PAGINATION_DEPTH_TRUNCATED", codes)
                    self.assertEqual(rep.decision, "PROCEED", f"complete coverage ps={ps} should PROCEED, got {rep.issues}")

            # 2. Missing leading sessions (shortened start coverage)
            for allow_p in (False, True):
                rep, _, _ = evaluate_coverage(
                    df_no_lead, calendar=xnys, requested_start_date=all_d[0], requested_end_date=all_d[-1],
                    pagination_stop=ps, is_complete_upstream=is_comp, now_utc=now, allow_partial_history=allow_p,
                )
                codes = {i.code: i.severity for i in rep.issues}
                self.assertEqual(codes.get("START_COVERAGE_SHORTFALL"), "REJECT_OVERRIDABLE", f"ps={ps}")
                if ps in depth_stops:
                    self.assertEqual(codes.get("PAGINATION_DEPTH_TRUNCATED"), "REJECT_OVERRIDABLE", f"ps={ps}")
                else:
                    self.assertNotIn("PAGINATION_DEPTH_TRUNCATED", codes, f"ps={ps}")
                if ps in transport_stops:
                    self.assertEqual(codes.get("PAGINATION_TRANSPORT_INCOMPLETE"), "REJECT_OVERRIDABLE", f"ps={ps}")
                self.assertEqual(rep.decision, "WARN" if allow_p else "REJECT", f"no_lead ps={ps} allow={allow_p}")

            # 3. Missing trailing sessions
            for allow_p in (False, True):
                rep, _, _ = evaluate_coverage(
                    df_no_trail, calendar=xnys, requested_start_date=all_d[0], requested_end_date=all_d[-1],
                    pagination_stop=ps, is_complete_upstream=is_comp, now_utc=now, allow_partial_history=allow_p,
                )
                codes = {i.code: i.severity for i in rep.issues}
                self.assertEqual(codes.get("END_COVERAGE_SHORTFALL"), "REJECT_OVERRIDABLE", f"ps={ps}")
                self.assertEqual(rep.decision, "WARN" if allow_p else "REJECT", f"no_trail ps={ps} allow={allow_p}")

            # 4. Unknown calendar (calendar=None)
            for allow_p in (False, True):
                rep, _, _ = evaluate_coverage(
                    df_full, calendar=None, requested_start_date=all_d[0], requested_end_date=all_d[-1],
                    pagination_stop=ps, is_complete_upstream=is_comp, now_utc=now, allow_partial_history=allow_p,
                )
                codes = {i.code: i.severity for i in rep.issues}
                self.assertEqual(codes.get("UNKNOWN_CALENDAR_COVERAGE"), "WARN", f"ps={ps}")
                if ps in depth_stops:
                    self.assertEqual(codes.get("PAGINATION_DEPTH_TRUNCATED"), "REJECT_OVERRIDABLE", f"ps={ps}")
                if ps in transport_stops:
                    self.assertEqual(codes.get("PAGINATION_TRANSPORT_INCOMPLETE"), "REJECT_OVERRIDABLE", f"ps={ps}")
                expected_dec = ("WARN" if allow_p else "REJECT") if (ps in depth_stops or ps in transport_stops) else "WARN"
                self.assertEqual(rep.decision, expected_dec, f"unk_cal ps={ps} allow={allow_p}")

        # 5. Durable publication eligibility & prior pointer preservation across transport/depth stops!
        mode = {"dates": all_d, "ps": "reached_from"}
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], mode["dates"], ps=mode["ps"])

        with tempfile.TemporaryDirectory() as td:
            prov = TradingViewProvider(
                ProviderConfig(data_server="data"),
                resolver=SymbolResolver(cache_root=td),
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: now)
            r_init = cache.get_ohlcv("AMEX:SPY", start_date=all_d[0], end_date=all_d[-1])
            orig_sha = str(r_init.provenance.snapshot_sha256)
            meta_fp = next((Path(td) / "ohlcv").glob("*.meta.json"))
            meta_orig = json.loads(meta_fp.read_text())

            # timeout & connection_closed MUST reject durable publication even with allow_partial_history=True
            for bad_ps in ("timeout", "connection_closed"):
                mode["dates"] = all_d
                mode["ps"] = bad_ps
                r_bad = cache.get_ohlcv("AMEX:SPY", start_date=all_d[0], end_date=all_d[-1], force_refresh=True, allow_partial_history=True)
                self.assertEqual(r_bad.coverage.decision, "REJECT", f"durable reject failed for {bad_ps}")
                self.assertIsNone(r_bad.provenance.snapshot_sha256)
                self.assertEqual(json.loads(meta_fp.read_text()), meta_orig)

            # Successful recovery after controlled failure restores clean durable state!
            mode["dates"] = all_d
            mode["ps"] = "reached_from"
            r_rec = cache.get_ohlcv("AMEX:SPY", start_date=all_d[0], end_date=all_d[-1], force_refresh=True)
            self.assertEqual(r_rec.coverage.decision, "PROCEED")
            self.assertEqual(r_rec.provenance.snapshot_sha256, orig_sha)

    def test_recovery_after_controlled_gc_and_dispatch_failures(self) -> None:
        dates = ["2025-11-24", "2025-11-25", "2025-11-26"]
        fail_once = {"boom": True}
        async def _h(_m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
            return _make_hs(a[0], a[1], dates)
        def _factory(auth_token: str | None = None, server: Any = None) -> Any:
            if fail_once["boom"]:
                fail_once["boom"] = False
                raise RuntimeError("transient sync factory failure")
            return _StrictMockClient(auth_token, server, _h)

        with tempfile.TemporaryDirectory() as td:
            b = ConnectionBudget(max_connections=1)
            prov = TradingViewProvider(
                ProviderConfig(data_server="data", max_outer_retries=0),
                resolver=SymbolResolver(cache_root=td),
                budget=b,
                token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
                client_factory=_factory,
            )
            cache = MarketDataCache(td, prov, clock_fn=lambda: dt.datetime(2025, 11, 29, 12, 0, tzinfo=UTC))
            # 1. Fail synchronously on first fetch -> zero leaked slots, immediate retry recovers cleanly!
            with self.assertRaises(Exception):
                cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            self.assertEqual(b.snapshot()["in_use_total"], 0)
            r_ok = cache.get_ohlcv("AMEX:SPY", start_date=dates[0], end_date=dates[-1])
            self.assertEqual(r_ok.coverage.decision, "PROCEED")
            self.assertEqual(len(r_ok.df), 3)

            # 2. GC fails on registry error -> next GC run after registry recovers completes ok!
            class _BoomReg:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    raise RuntimeError("transient registry outage")
            class _OkReg:
                def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
                    return set()
            self.assertEqual(cache.prune_unreferenced_snapshots(_BoomReg())["status"], "aborted_reference_registry_error")
            self.assertEqual(cache.prune_unreferenced_snapshots(_OkReg(), keep_latest_per_key=0, max_age_days=0)["status"], "ok")
            self.assertTrue((Path(td) / "snapshots" / "ohlcv" / f"{r_ok.provenance.snapshot_sha256}.parquet").is_file())


class TestR03GCAndInstrumentSafety(unittest.TestCase):
    """R-03.4: All 18 deterministic fail-closed GC, metadata relationship, and InstrumentIdentity fixtures."""

    def _build_fixture(self, td: str) -> tuple[MarketDataCache, dict[str, Any]]:
        import tv_cache as tvc_mod
        now_box = [dt.datetime(2027, 1, 1, 0, 0, tzinfo=UTC)]
        cache = MarketDataCache(td, clock_fn=lambda: now_box[0])
        xnys = get_market_calendar("XNYS")
        d1 = xnys.expected_sessions("2025-01-02", "2025-01-17")
        d2 = xnys.expected_sessions("2025-01-02", "2025-01-24")
        idx1 = pd.DatetimeIndex([pd.Timestamp(f"{d}T14:30:00Z") for d in d1], name="timestamp_utc").as_unit("ns")
        idx2 = pd.DatetimeIndex([pd.Timestamp(f"{d}T14:30:00Z") for d in d2], name="timestamp_utc").as_unit("ns")
        df_v1 = pd.DataFrame({"Open": 100.0, "High": 101.0, "Low": 99.0, "Close": 100.5, "Volume": 1000.0}, index=idx1)
        df_v2 = pd.DataFrame({"Open": 200.0, "High": 201.0, "Low": 199.0, "Close": 200.5, "Volume": 2000.0}, index=idx2)
        df_orphan = pd.DataFrame({"Open": 300.0, "High": 301.0, "Low": 299.0, "Close": 300.5, "Volume": 3000.0}, index=idx1)
        lkey = cache._build_logical_key("AMEX:SPY", "1D", "dividends", "regular")
        ident = SymbolResolver().resolve_offline("AMEX:SPY")
        sha_v1 = cache._write_snapshot_atomic(df_v1)
        sha_v2 = cache._write_snapshot_atomic(df_v2)
        sha_orphan = cache._write_snapshot_atomic(df_orphan)

        def _mk_manifest(sha: str, df: pd.DataFrame, ver: int, rev: str = "clean", prior: str | None = None) -> str:
            return cache._write_manifest_atomic({
                "logical_key": lkey, "content_sha256": sha, "dataset_version": ver, "instrument": ident.to_dict(),
                "provider": "tradingview", "provider_version": tvc_mod.PROVIDER_REVISION,
                "fetched_at_utc": "2025-02-01T00:00:00+00:00",
                "row_count": len(df), "first_bar_utc": df.index[0].isoformat(), "last_finalized_bar_utc": df.index[-1].isoformat(),
                "data_server": "prodata", "requested_adjustment": "dividends", "effective_adjustment": "dividends",
                "adjustment_fallback_reason": None, "requested_session_type": "regular", "sent_session_type": "regular",
                "effective_session_type": None, "session_verification_status": "unverified_upstream_request_only",
                "pagination_stop": "reached_from", "pages_fetched": 1, "is_complete_upstream": True,
                "dropped_rows_upstream": 0, "dropped_rows_local": 0, "duplicates_removed": 0, "last_bar_complete_at_fetch": True,
                "revision_status": rev, "history_coverage_loss_bars": 0, "prior_unrevised_snapshot_sha256": prior,
            })

        mid_v1 = _mk_manifest(sha_v1, df_v1, 1)
        mid_v2 = _mk_manifest(sha_v2, df_v2, 2)
        mid_orphan = _mk_manifest(sha_orphan, df_orphan, 1)
        meta_path = cache.meta_dir / f"{cache._base_stem(lkey)}.meta.json"
        meta = {
            "cache_schema_version": tvc_mod.CACHE_SCHEMA_VERSION,
            "logical_key": lkey,
            "provider_version": tvc_mod.PROVIDER_REVISION,
            "data_server": "prodata",
            "instrument": ident.to_dict(),
            "dataset_version": 2,
            "active_snapshot_sha256": sha_v2,
            "active_manifest_id": mid_v2,
            "previous_snapshots": [
                {
                    "dataset_version": 1,
                    "snapshot_sha256": sha_v1,
                    "manifest_id": mid_v1,
                    "row_count": len(df_v1),
                    "first_bar_utc": df_v1.index[0].isoformat(),
                    "last_finalized_bar_utc": df_v1.index[-1].isoformat(),
                }
            ],
            "row_count": len(df_v2),
            "first_bar_utc": df_v2.index[0].isoformat(),
            "last_finalized_bar_utc": df_v2.index[-1].isoformat(),
            "fetched_at_utc": "2025-02-01T00:00:00+00:00",
            "revision_status": "clean",
        }
        cache._write_meta_atomic(meta_path, meta)
        return cache, {
            "lkey": lkey, "ident": ident, "meta_path": meta_path, "meta": meta,
            "sha_v1": sha_v1, "mid_v1": mid_v1, "sha_v2": sha_v2, "mid_v2": mid_v2,
            "sha_orphan": sha_orphan, "mid_orphan": mid_orphan, "df_v1": df_v1, "df_v2": df_v2,
            "mk_manifest": _mk_manifest,
        }

    def _inv(self, cache: MarketDataCache) -> tuple[dict[str, str], dict[str, str]]:
        snaps = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(cache.snapshots_dir.glob("*.parquet"))}
        mans = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(cache.manifests_dir.glob("*.json"))}
        return snaps, mans

    def test_r03_all_11_gc_abort_and_recovery_fixtures(self) -> None:
        import copy
        class _StaticReg:
            def __init__(self, val: Any) -> None:
                self._val = val
            def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> Any:
                return self._val if kind == "ohlcv" else set()

        class _IterBoom:
            def __iter__(self) -> Any:
                yield "a" * 64
                raise RuntimeError("mid-iteration failure")

        # Cases 2–5: Malformed registry responses MUST abort with ZERO deletions & untouched artifacts
        with tempfile.TemporaryDirectory() as td:
            cache, fx = self._build_fixture(td)
            snaps0, mans0 = self._inv(cache)
            meta0 = fx["meta_path"].read_text(encoding="utf-8")
            bad_regs: list[tuple[str, Any, str]] = [
                ("mixed_valid_invalid", [fx["sha_v1"], "not-a-sha"], "aborted_reference_registry_invalid"),
                ("bare_string", fx["sha_v1"], "aborted_reference_registry_invalid"),
                ("nested_value", [[fx["sha_v1"]]], "aborted_reference_registry_invalid"),
                ("dict_value", {fx["sha_v1"]: True}, "aborted_reference_registry_invalid"),
                ("iter_failure", _IterBoom(), "aborted_reference_registry_error"),
            ]
            for label, val, exp_status in bad_regs:
                res = cache.prune_unreferenced_snapshots(_StaticReg(val), keep_latest_per_key=0, max_age_days=0)
                self.assertEqual(res["status"], exp_status, f"{label}: {res}")
                self.assertEqual(res["deleted"], [], label)
                self.assertEqual(res["deleted_manifests"], [], label)
                self.assertEqual(self._inv(cache), (snaps0, mans0), label)
                self.assertEqual(fx["meta_path"].read_text(encoding="utf-8"), meta0, label)
                self.assertFalse((cache.corrupt_dir).exists() and any(cache.corrupt_dir.iterdir()), label)

            # Cases 6–11: Invalid mutable metadata & relationship failures MUST abort with ZERO deletions
            other_lkey = cache._build_logical_key("NASDAQ:AAPL", "1D", "dividends", "regular")
            other_ident = SymbolResolver().resolve_offline("NASDAQ:AAPL")
            import tv_cache as tvc_mod
            foreign_mid = cache._write_manifest_atomic({
                "logical_key": other_lkey, "content_sha256": fx["sha_v2"], "dataset_version": 2,
                "instrument": other_ident.to_dict(), "provider": "tradingview", "provider_version": tvc_mod.PROVIDER_REVISION,
                "fetched_at_utc": "2025-02-01T00:00:00+00:00",
                "row_count": len(fx["df_v2"]), "first_bar_utc": fx["df_v2"].index[0].isoformat(),
                "last_finalized_bar_utc": fx["df_v2"].index[-1].isoformat(),
                "data_server": "prodata", "requested_adjustment": "dividends", "effective_adjustment": "dividends",
                "adjustment_fallback_reason": None, "requested_session_type": "regular", "sent_session_type": "regular",
                "effective_session_type": None, "session_verification_status": "unverified_upstream_request_only",
                "pagination_stop": "reached_from", "pages_fetched": 1, "is_complete_upstream": True,
                "dropped_rows_upstream": 0, "dropped_rows_local": 0, "duplicates_removed": 0, "last_bar_complete_at_fetch": True,
                "revision_status": "clean", "history_coverage_loss_bars": 0, "prior_unrevised_snapshot_sha256": None,
            })
            snaps1, mans1 = self._inv(cache)
            bad_metas: list[tuple[str, dict[str, Any]]] = []
            m_no_mid = copy.deepcopy(fx["meta"]); m_no_mid.pop("active_manifest_id")
            bad_metas.append(("missing_active_manifest_id", m_no_mid))
            m_bad_sha = copy.deepcopy(fx["meta"]); m_bad_sha["active_snapshot_sha256"] = "not-a-sha"
            bad_metas.append(("invalid_active_snapshot_sha", m_bad_sha))
            m_swap = copy.deepcopy(fx["meta"]); m_swap["active_manifest_id"] = foreign_mid
            bad_metas.append(("active_manifest_ownership_mismatch", m_swap))
            m_bad_trunc = copy.deepcopy(fx["meta"])
            m_bad_trunc.update({
                "revision_status": "full_refresh_depth_truncated",
                "prior_unrevised_snapshot_sha256": fx["sha_v2"],
                "truncated_snapshot_sha256": fx["sha_v1"],
                "truncated_manifest_id": foreign_mid,
                "truncated_first_bar_utc": fx["df_v1"].index[0].isoformat(),
                "truncated_dataset_version": 3,
            })
            bad_metas.append(("invalid_truncated_manifest_rel", m_bad_trunc))
            m_bad_prev = copy.deepcopy(fx["meta"]); m_bad_prev["previous_snapshots"] = [{"snapshot_sha256": "bad"}]
            bad_metas.append(("malformed_previous_snapshot", m_bad_prev))
            bad_metas.append(("missing_required_pointer_fields", {"logical_key": fx["lkey"]}))

            for label, bm in bad_metas:
                cache._write_meta_atomic(fx["meta_path"], bm)
                bm_text = fx["meta_path"].read_text(encoding="utf-8")
                res = cache.prune_unreferenced_snapshots(_StaticReg(set()), keep_latest_per_key=0, max_age_days=0)
                self.assertTrue(res["status"].startswith("aborted_invalid_meta"), f"{label}: {res}")
                self.assertEqual(res["deleted"], [], label)
                self.assertEqual(res["deleted_manifests"], [], label)
                self.assertEqual(self._inv(cache), (snaps1, mans1), label)
                self.assertEqual(fx["meta_path"].read_text(encoding="utf-8"), bm_text, label)
                self.assertFalse(cache.corrupt_dir.exists() and any(cache.corrupt_dir.iterdir()), label)

            # Case 1: Restore valid meta + genuinely valid empty registry -> eligible orphan & v1 deleted cleanly!
            cache._write_meta_atomic(fx["meta_path"], fx["meta"])
            res_ok = cache.prune_unreferenced_snapshots(_StaticReg(set()), keep_latest_per_key=0, max_age_days=0)
            self.assertEqual(res_ok["status"], "ok", res_ok)
            self.assertIn(fx["sha_orphan"], res_ok["deleted"])
            self.assertIn(fx["sha_v1"], res_ok["deleted"])
            self.assertNotIn(fx["sha_v2"], res_ok["deleted"])
            self.assertIn(fx["mid_orphan"], res_ok["deleted_manifests"])
            self.assertIn(fx["mid_v1"], res_ok["deleted_manifests"])
            # Bidirectional closure protects foreign_mid because it binds protected active content sha_v2!
            self.assertNotIn(foreign_mid, res_ok["deleted_manifests"])

    def test_r03_nested_instrument_and_symbol_cache_validation_fixtures(self) -> None:
        from tv_symbols import InstrumentIdentity, InvalidSymbolError
        base = SymbolResolver().resolve_offline("AMEX:SPY").to_dict()
        # Cases 12–17: All malformed/contradictory InstrumentIdentity fields rejected at runtime
        bad_cases: list[tuple[str, dict[str, Any]]] = [
            ("exchange_contradiction", {**base, "provider_exchange": "NASDAQ"}),
            ("symbol_contradiction", {**base, "provider_symbol": "AAPL"}),
            ("invalid_asset_class_type", {**base, "asset_class": 123}),
            ("unsupported_asset_class", {**base, "asset_class": "magic_asset"}),
            ("list_feed_delay", {**base, "feed_delay_sec": [0]}),
            ("bool_feed_delay", {**base, "feed_delay_sec": True}),
            ("negative_feed_delay", {**base, "feed_delay_sec": -5}),
            ("nan_tick_size", {**base, "tick_size": float("nan")}),
            ("inf_tick_size", {**base, "tick_size": float("inf")}),
            ("negative_tick_size", {**base, "tick_size": -0.01}),
            ("zero_tick_size", {**base, "tick_size": 0.0}),
            ("bool_tick_size", {**base, "tick_size": True}),
        ]
        for label, bad_d in bad_cases:
            with self.assertRaises(InvalidSymbolError, msg=label):
                InstrumentIdentity.from_dict(bad_d)

        # Case 18: Invalid persisted symbol_cache.json entry is rejected BEFORE provider dispatch!
        with tempfile.TemporaryDirectory() as td:
            cpath = Path(td) / "symbol_cache.json"
            cpath.write_text(json.dumps({
                "CUSTOM|type=": {
                    "cached_at": time.time(),
                    "identity": {**base, "provider_exchange": "WRONG"},
                }
            }), encoding="utf-8")
            resolver = SymbolResolver(cache_root=td)
            ident, status = resolver._read_cache_entry_with_status("CUSTOM|type=")
            self.assertIsNone(ident)
            self.assertEqual(status, "corrupt")


class TestR04BatchLeaseOwnership(unittest.TestCase):
    """R-04.3: All 8 post-acquisition batch lease ownership regressions."""

    def test_r04_all_8_post_acquisition_lease_ownership_scenarios(self) -> None:
        from types import SimpleNamespace
        import tv_provider as tvp_mod

        # 1. Injected exception immediately inside wave prep after initial async_acquire_up_to
        async def _run_1_and_5_6_7_8() -> None:
            b = ConnectionBudget(max_connections=4)
            bucket = reset_process_token_bucket_for_tests(1000.0, 1000.0)
            stream_lease = b.acquire_slots(1, category="stream")
            call_n = {"n": 0}
            async def _h(m: str, _c: Any, a: tuple[Any, ...], _kw: dict[str, Any]) -> Any:
                if m == "get_historical_batch":
                    import tradingview as tv
                    succ = {f"{ex}:{sym}": _make_hs(sym, ex, ["2025-11-24", "2025-11-25"]) for sym, ex in a[0]}
                    return tv.HistoricalBatch(succ, failed={})
                return _make_hs(a[0], a[1], ["2025-11-24", "2025-11-25"])

            prov = TradingViewProvider(
                ProviderConfig(max_concurrency=4, data_server="data"),
                resolver=SymbolResolver(),
                budget=b,
                token_bucket=bucket,
                client_factory=lambda auth_token=None, server=None: _StrictMockClient(auth_token, server, _h),
            )
            orig_prep = prov._prepare_batch_wave
            def _boom_prep(rem: Any, slots: int) -> Any:
                call_n["n"] += 1
                raise RuntimeError("INJECTED_POST_ACQUIRE_PREP_BOOM")
            prov._prepare_batch_wave = _boom_prep  # type: ignore[method-assign]
            try:
                # Repeated failures MUST accumulate zero leaked slots while keeping stream_lease intact!
                for _ in range(3):
                    with self.assertRaisesRegex(RuntimeError, "INJECTED_POST_ACQUIRE_PREP_BOOM"):
                        await prov.async_get_historical_batch(["AMEX:SPY", "NASDAQ:AAPL"])
                    snap = b.snapshot()
                    self.assertEqual(snap["in_use_total"], 1)
                    self.assertEqual(snap["in_use_by_category"].get("stream", 0), 1)
                    self.assertEqual(snap["in_use_by_category"].get("historical", 0), 0)
            finally:
                prov._prepare_batch_wave = orig_prep  # type: ignore[method-assign]

            # 8. Recovery through a subsequent valid batch succeeds cleanly!
            ok_map, err_map = await prov.async_get_historical_batch(["AMEX:SPY", "NASDAQ:AAPL"])
            self.assertEqual(err_map, {})
            self.assertEqual(set(ok_map.keys()), {"AMEX:SPY", "NASDAQ:AAPL"})
            self.assertEqual(b.snapshot()["in_use_total"], 1)
            stream_lease.release()
            # 5. Full-budget acquisition (all 4 slots) succeeds afterward!
            full_lease = b.acquire_slots(4, category="historical")
            self.assertEqual(full_lease.slots, 4)
            full_lease.release()
            self.assertEqual(b.snapshot()["in_use_total"], 0)

        asyncio.run(_run_1_and_5_6_7_8())

        # 2. Independent split_canonical_symbol failure (does NOT rely on InstrumentIdentity validation!)
        async def _run_2_split_boom() -> None:
            b = ConnectionBudget(max_connections=2)
            prov = TradingViewProvider(
                ProviderConfig(max_concurrency=2, data_server="data"),
                resolver=SymbolResolver(),
                budget=b,
                token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            )
            orig_split = tvp_mod.split_canonical_symbol
            tvp_mod.split_canonical_symbol = lambda _c: (_ for _ in ()).throw(RuntimeError("SPLIT_BOOM"))
            try:
                with self.assertRaisesRegex(RuntimeError, "SPLIT_BOOM"):
                    await prov.async_get_historical_batch(["AMEX:SPY"])
                self.assertEqual(b.snapshot()["in_use_total"], 0)
            finally:
                tvp_mod.split_canonical_symbol = orig_split
            fl = b.acquire_slots(2, category="historical")
            fl.release()

        asyncio.run(_run_2_split_boom())

        # 3. Malformed resolved identity returned from mock resolver -> zero leaked slots
        class _BadResolver:
            async def async_resolve(self, _raw: str) -> Any:
                return SimpleNamespace(canonical_symbol="BAD_NO_COLON", asset_class="equity", instrument_type="stock", provider_exchange="X")

        async def _run_3_malformed_ident() -> None:
            b = ConnectionBudget(max_connections=2)
            prov = TradingViewProvider(
                ProviderConfig(max_concurrency=2, data_server="data"),
                resolver=_BadResolver(),  # type: ignore[arg-type]
                budget=b,
                token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
            )
            with self.assertRaises(Exception):
                await prov.async_get_historical_batch(["BAD"])
            self.assertEqual(b.snapshot()["in_use_total"], 0)

        asyncio.run(_run_3_malformed_ident())

        # 4. Failure during reacquired-wave path (after auth refresh releases initial lease and reacquires!)
        async def _run_4_reacquire_boom() -> None:
            b = ConnectionBudget(max_connections=2)
            import tradingview as _real_tv
            _fake_attrs = {k: getattr(_real_tv, k) for k in dir(_real_tv) if not k.startswith("__")}
            _fake_attrs["TradingViewClient"] = SimpleNamespace(
                from_cookies=classmethod(
                    lambda _cls, _c, server=None: SimpleNamespace(get_tradingview_token=lambda: asyncio.sleep(0, result="fresh-tok"))
                )
            )
            _FakeMod = SimpleNamespace(**_fake_attrs)
            _FakeMod.TradingViewClient = type(
                "_FakeClient",
                (),
                {
                    "from_cookies": classmethod(
                        lambda _cls, _c, server=None: SimpleNamespace(get_tradingview_token=lambda: asyncio.sleep(0, result="fresh-tok"))
                    )
                },
            )

            prov = TradingViewProvider(
                ProviderConfig(max_concurrency=2, data_server="data", cookies_json='{"sessionid":"s"}'),
                resolver=SymbolResolver(),
                budget=b,
                token_bucket=reset_process_token_bucket_for_tests(1000.0, 1000.0),
                tv_module=_FakeMod,
                client_factory=lambda auth_token=None, server=None: (_ for _ in ()).throw(RuntimeError("POST_REACQUIRE_BOOM")),
            )
            ok_m, err_m = await prov.async_get_historical_batch(["AMEX:SPY"])
            self.assertEqual(ok_m, {})
            self.assertIn("AMEX:SPY", err_m)
            self.assertEqual(b.snapshot()["in_use_total"], 0)

        asyncio.run(_run_4_reacquire_boom())


class TestR05CombinedFullScaleDepthRecovery(unittest.TestCase):
    """R-05: Single continuous synthetic 50,000 -> 15,000 -> 15,010 -> 50,005 rejected -> 50,010 recovered fixture."""

    def test_combined_full_scale_50000_multi_generation_depth_recovery(self) -> None:
        t0 = time.perf_counter()
        idx_50010 = pd.date_range("1900-01-01", periods=50010, freq="D", tz="UTC", name="timestamp_utc").as_unit("ns")
        close_all = np.linspace(100.0, 200.0, 50010, dtype="float64")
        df_orig_50k = pd.DataFrame(
            {"Open": close_all[:50000] - 0.1, "High": close_all[:50000] + 0.5, "Low": close_all[:50000] - 0.5, "Close": close_all[:50000], "Volume": 1000.0},
            index=idx_50010[:50000],
        )
        df_rev_all = pd.DataFrame(
            {"Open": (close_all - 0.1) * 0.5, "High": (close_all + 0.5) * 0.5, "Low": (close_all - 0.5) * 0.5, "Close": close_all * 0.5, "Volume": 2000.0},
            index=idx_50010,
        )
        df_gen2_15k = df_rev_all.iloc[35000:50000].copy()  # Exactly 15,000 revised bars through Day 100
        df_gen3_tail = df_rev_all.iloc[49985:50010].copy()  # Overlap 15 + 10 new sessions through Day 110 -> 15,010
        df_gen4_50005 = df_rev_all.iloc[:50005].copy()      # Incomplete full recovery through Day 105
        df_gen5_50010 = df_rev_all.copy()                   # Complete full recovery through Day 110

        cal_state = {"latest": idx_50010[49999].strftime("%Y-%m-%d")}
        now_box = [dt.datetime(2036, 12, 1, 0, 0, tzinfo=UTC)]

        class _MockR05Provider:
            def __init__(self) -> None:
                self.resolver = SymbolResolver()
                self.ident = self.resolver.resolve_offline("COINBASE:BTCUSD")
                self.step = "gen1"
                self.calls = 0

            def _resolve_effective_adjustment(self, _ident: Any, _req: str) -> tuple[str, str | None]:
                return "none", "crypto_unadjusted"

            def get_historical(self, *_a: Any, **_kw: Any) -> Any:
                from tv_provider import HistoricalFetchResult
                self.calls += 1
                s = self.step
                if s == "gen1":
                    d, ps = df_orig_50k, "reached_from"
                elif s == "gen2_trunc":
                    d, ps = df_gen2_15k, "bar_limit"
                elif s == "gen3_ext":
                    d, ps = df_gen3_tail, "reached_from"
                elif s == "gen4_50005":
                    d, ps = df_gen4_50005, "reached_from"
                elif s == "gen4_bounded":
                    d, ps = df_rev_all.iloc[50004:50010].copy(), "reached_from"
                elif s == "gen5_50010":
                    d, ps = df_gen5_50010, "reached_from"
                else:
                    raise AssertionError(s)
                return HistoricalFetchResult(
                    df=d, identity=self.ident, interval="1D",
                    requested_adjustment="none", effective_adjustment="none", adjustment_fallback_reason=None,
                    requested_session_type="regular", effective_session_type=None,
                    sent_session_type="regular", session_verification_status="unverified_upstream_request_only",
                    data_server="data", pagination_stop=ps, pages_fetched=10,
                    dropped_rows_upstream=0, dropped_rows_local=0, duplicates_removed=0,
                    is_complete_upstream=(ps == "reached_from"), last_bar_complete_upstream=True,
                    feed_delay_sec=0, fetched_at_utc=now_box[0].isoformat(), retry_attempts=1,
                    raw_symbol_info={"id": "COINBASE:BTCUSD"},
                )

        class _WideCalR05:
            calendar_id = "CRYPTO_24_7"
            def utc_to_session_date(self, ts: Any, provider_hint: Any = None) -> str:
                return pd.Timestamp(ts).tz_convert("UTC").strftime("%Y-%m-%d")
            def expected_sessions(self, s: str, e: str) -> list[str]:
                return [d.strftime("%Y-%m-%d") for d in pd.date_range(s[:10], e[:10], freq="D")]
            def latest_expected_finalized_session(self, **_kw: Any) -> str:
                return cal_state["latest"]
            def is_cache_fresh(self, last_ts: Any, **_kw: Any) -> bool:
                return self.utc_to_session_date(last_ts) >= cal_state["latest"]
            def evaluate_bar_finalization(self, *_a: Any, **_kw: Any) -> Any:
                from market_calendar import FinalizationDecision
                return FinalizationDecision("finalized", True, "synthetic")
            def date_range_to_utc_half_open_bounds(self, s: str, e: str) -> tuple[dt.datetime, dt.datetime]:
                return (
                    dt.datetime.fromisoformat(s[:10]).replace(tzinfo=UTC),
                    dt.datetime.fromisoformat(e[:10]).replace(tzinfo=UTC) + dt.timedelta(days=1),
                )
            def filter_df_by_session_dates(self, df: pd.DataFrame, s: str | None = None, e: str | None = None, **_kw: Any) -> pd.DataFrame:
                out = df
                if s:
                    out = out[out.index >= pd.Timestamp(s[:10], tz="UTC")]
                if e:
                    out = out[out.index < pd.Timestamp(e[:10], tz="UTC") + pd.Timedelta(days=1)]
                return out.copy()
            def analyze_expected_session_gaps(self, actual: list[str], s: str, e: str) -> dict[str, Any]:
                s_d, e_d = dt.date.fromisoformat(s[:10]), dt.date.fromisoformat(e[:10])
                total = (e_d - s_d).days + 1
                a_set = sorted(set(actual))
                lead = max(0, (dt.date.fromisoformat(a_set[0]) - s_d).days) if a_set else total
                trail = max(0, (e_d - dt.date.fromisoformat(a_set[-1])).days) if a_set else 0
                interior = max(0, total - len(a_set) - lead - trail)
                return {
                    "calendar_id": "CRYPTO_24_7", "expected_sessions_count": total, "authorized_closures_count": 0,
                    "leading_missing": [s[:10]] * lead, "trailing_missing": [e[:10]] * trail,
                    "interior_missing": ["x"] * interior, "unexpected_sessions": [],
                    "max_consecutive_interior_missing": interior,
                    "missing_interior_pct": (interior / total) if total else 0.0,
                    "missing_interior_denominator": total, "interior_missing_runs": [],
                }

        import tv_cache as tvc_mod
        orig_get_cal = tvc_mod.get_market_calendar
        tvc_mod.get_market_calendar = lambda *_a, **_kw: _WideCalR05()  # type: ignore[assignment]
        try:
            with tempfile.TemporaryDirectory() as td:
                prov = _MockR05Provider()
                cache = MarketDataCache(td, prov, clock_fn=lambda: now_box[0])  # type: ignore[arg-type]
                s0 = idx_50010[0].strftime("%Y-%m-%d")
                s_15k = idx_50010[35000].strftime("%Y-%m-%d")
                s_105 = idx_50010[50004].strftime("%Y-%m-%d")
                e_100 = idx_50010[49999].strftime("%Y-%m-%d")
                e_110 = idx_50010[50009].strftime("%Y-%m-%d")

                # Generation 1: 50,000 original bars through Day 100
                r1 = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e_100)
                self.assertEqual(len(r1.df), 50000)
                self.assertEqual(r1.coverage.decision, "PROCEED")
                self.assertEqual(r1.provenance.revision_status, "clean")
                self.assertEqual(r1.provenance.dataset_version, 1)
                sha1, mid1 = str(r1.provenance.snapshot_sha256), str(r1.provenance.replay_manifest_id)

                # Generation 2: 15,000 revised bars through same Day 100 -> truncated state, 35,000 lost
                now_box[0] = dt.datetime(2036, 12, 2, 0, 0, tzinfo=UTC)
                prov.step = "gen2_trunc"
                r2 = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e_100, force_refresh=True)
                self.assertEqual(r2.provenance.revision_status, "full_refresh_depth_truncated")
                self.assertEqual(r2.provenance.history_coverage_loss_bars, 35000)
                self.assertEqual(r2.provenance.prior_unrevised_snapshot_sha256, sha1)
                self.assertEqual(r2.provenance.dataset_version, 2)
                self.assertEqual(r2.coverage.decision, "REJECT")
                self.assertTrue(any(i.code == "UNRECOVERABLE_PRE_REVISION_HISTORY" for i in r2.coverage.issues))
                sha2, mid2 = str(r2.provenance.snapshot_sha256), str(r2.provenance.replay_manifest_id)
                pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=mid1), r1.df, check_freq=False)

                # Generation 3: +10 revised sessions through Day 110 -> EXACTLY 15,010 revised bars!
                now_box[0] = dt.datetime(2036, 12, 12, 0, 0, tzinfo=UTC)
                cal_state["latest"] = e_110
                prov.step = "gen3_ext"
                r3 = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s_15k, end_date=e_110)
                self.assertEqual(r3.coverage.decision, "PROCEED")
                self.assertEqual(r3.provenance.revision_status, "full_refresh_depth_truncated")
                self.assertEqual(len(r3.df), 15010)
                self.assertEqual(r3.provenance.dataset_version, 3)
                sha3, mid3 = str(r3.provenance.snapshot_sha256), str(r3.provenance.replay_manifest_id)
                calls_before_hit = prov.calls
                r3_hit = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s_15k, end_date=e_110)
                self.assertEqual(prov.calls, calls_before_hit)
                self.assertEqual(r3_hit.provenance.cache_status, "hit")
                self.assertEqual(r3_hit.provenance.original_row_count, 15010)
                self.assertEqual(r3_hit.provenance.replay_manifest_id, mid3)
                pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=mid1), r1.df, check_freq=False)

                # Generation 4: Incomplete full recovery (50,005 bars through Day 105) -> REJECTED!
                now_box[0] = dt.datetime(2036, 12, 13, 0, 0, tzinfo=UTC)
                prov.step = "gen4_50005"
                r4 = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e_110, force_refresh=True, allow_partial_history=True)
                self.assertEqual(r4.coverage.decision, "REJECT")
                self.assertTrue(any(i.code == "HISTORY_DEPTH_LOSS" for i in r4.coverage.issues))
                meta_p = next((Path(td) / "ohlcv").glob("*.meta.json"))
                m4 = json.loads(meta_p.read_text(encoding="utf-8"))
                self.assertEqual(m4["active_snapshot_sha256"], sha1)
                self.assertEqual(m4["truncated_snapshot_sha256"], sha3)
                self.assertEqual(m4["revision_status"], "full_refresh_depth_truncated")
                pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=mid3), r3.df, check_freq=False)

                # Bounded force_refresh does not shrink durable history
                prov.step = "gen4_bounded"
                r4b = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s_105, end_date=e_110, force_refresh=True)
                self.assertEqual(r4b.provenance.cache_status, "bypass")
                self.assertEqual(r4b.provenance.revision_status, "bounded_refresh_not_cached")
                self.assertEqual(len(r4b.df), 6)
                m4b = json.loads(meta_p.read_text(encoding="utf-8"))
                self.assertEqual(m4b["active_snapshot_sha256"], sha1)
                self.assertEqual(m4b["truncated_snapshot_sha256"], sha3)

                # Generation 5: Complete full recovery (50,010 revised bars through Day 110) -> clean v4!
                now_box[0] = dt.datetime(2036, 12, 14, 0, 0, tzinfo=UTC)
                prov.step = "gen5_50010"
                r5 = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e_110, force_refresh=True)
                self.assertEqual(r5.coverage.decision, "PROCEED")
                self.assertEqual(r5.provenance.revision_status, "clean")
                self.assertEqual(len(r5.df), 50010)
                self.assertEqual(r5.provenance.dataset_version, 4)
                pd.testing.assert_frame_equal(r5.df, df_gen5_50010, check_freq=False)
                # Verify prior generations remain replayable intact!
                pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=mid1), r1.df, check_freq=False)
                pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=mid3), r3.df, check_freq=False)
                # Verify cache hit preserves Gen 5 original fetched_at_utc with 0 extra requests!
                calls_g5 = prov.calls
                r5_hit = cache.get_ohlcv("COINBASE:BTCUSD", start_date=s0, end_date=e_110)
                self.assertEqual(prov.calls, calls_g5)
                self.assertEqual(r5_hit.provenance.cache_status, "hit")
                self.assertEqual(r5_hit.provenance.fetched_at_utc, r5.provenance.fetched_at_utc)
                self.assertEqual(r5_hit.provenance.replay_manifest_id, r5.provenance.replay_manifest_id)
                _ = (sha2, mid2, t0)
        finally:
            tvc_mod.get_market_calendar = orig_get_cal


class TestR03AStrictSHA256AndDestructiveGCSafety(unittest.TestCase):
    """R-03A: Exact full-string SHA-256 validation (22-case matrix) & 13 GC/replay/registration fixtures."""

    def _build_fixture(self, td: str) -> tuple[MarketDataCache, dict[str, Any]]:
        import tv_cache as tvc_mod
        now_box = [dt.datetime(2027, 1, 1, 0, 0, tzinfo=UTC)]
        cache = MarketDataCache(td, clock_fn=lambda: now_box[0])
        xnys = get_market_calendar("XNYS")
        d1 = xnys.expected_sessions("2025-01-02", "2025-01-17")
        d2 = xnys.expected_sessions("2025-01-02", "2025-01-24")
        idx1 = pd.DatetimeIndex([pd.Timestamp(f"{d}T14:30:00Z") for d in d1], name="timestamp_utc").as_unit("ns")
        idx2 = pd.DatetimeIndex([pd.Timestamp(f"{d}T14:30:00Z") for d in d2], name="timestamp_utc").as_unit("ns")
        df_v1 = pd.DataFrame({"Open": 100.0, "High": 101.0, "Low": 99.0, "Close": 100.5, "Volume": 1000.0}, index=idx1)
        df_v2 = pd.DataFrame({"Open": 200.0, "High": 201.0, "Low": 199.0, "Close": 200.5, "Volume": 2000.0}, index=idx2)
        df_orphan = pd.DataFrame({"Open": 300.0, "High": 301.0, "Low": 299.0, "Close": 300.5, "Volume": 3000.0}, index=idx1)
        lkey = cache._build_logical_key("AMEX:SPY", "1D", "dividends", "regular")
        ident = SymbolResolver().resolve_offline("AMEX:SPY")
        sha_v1 = cache._write_snapshot_atomic(df_v1)
        sha_v2 = cache._write_snapshot_atomic(df_v2)
        sha_orphan = cache._write_snapshot_atomic(df_orphan)

        def _mk_manifest(sha: str, df: pd.DataFrame, ver: int) -> str:
            return cache._write_manifest_atomic({
                "logical_key": lkey, "content_sha256": sha, "dataset_version": ver, "instrument": ident.to_dict(),
                "provider": "tradingview", "provider_version": tvc_mod.PROVIDER_REVISION,
                "fetched_at_utc": "2025-02-01T00:00:00+00:00",
                "row_count": len(df), "first_bar_utc": df.index[0].isoformat(), "last_finalized_bar_utc": df.index[-1].isoformat(),
                "data_server": "prodata", "requested_adjustment": "dividends", "effective_adjustment": "dividends",
                "adjustment_fallback_reason": None, "requested_session_type": "regular", "sent_session_type": "regular",
                "effective_session_type": None, "session_verification_status": "unverified_upstream_request_only",
                "pagination_stop": "reached_from", "pages_fetched": 1, "is_complete_upstream": True,
                "dropped_rows_upstream": 0, "dropped_rows_local": 0, "duplicates_removed": 0, "last_bar_complete_at_fetch": True,
                "revision_status": "clean", "history_coverage_loss_bars": 0, "prior_unrevised_snapshot_sha256": None,
            })

        mid_v1 = _mk_manifest(sha_v1, df_v1, 1)
        mid_v2 = _mk_manifest(sha_v2, df_v2, 2)
        mid_orphan = _mk_manifest(sha_orphan, df_orphan, 1)
        meta_path = cache.meta_dir / f"{cache._base_stem(lkey)}.meta.json"
        meta = {
            "cache_schema_version": tvc_mod.CACHE_SCHEMA_VERSION,
            "logical_key": lkey, "provider_version": tvc_mod.PROVIDER_REVISION, "data_server": "prodata",
            "instrument": ident.to_dict(), "dataset_version": 2,
            "active_snapshot_sha256": sha_v2, "active_manifest_id": mid_v2,
            "previous_snapshots": [{
                "dataset_version": 1, "snapshot_sha256": sha_v1, "manifest_id": mid_v1,
                "row_count": len(df_v1), "first_bar_utc": df_v1.index[0].isoformat(),
                "last_finalized_bar_utc": df_v1.index[-1].isoformat(),
            }],
            "row_count": len(df_v2), "first_bar_utc": df_v2.index[0].isoformat(),
            "last_finalized_bar_utc": df_v2.index[-1].isoformat(), "fetched_at_utc": "2025-02-01T00:00:00+00:00",
            "revision_status": "clean",
        }
        cache._write_meta_atomic(meta_path, meta)
        return cache, {
            "lkey": lkey, "meta_path": meta_path, "meta": meta,
            "sha_v1": sha_v1, "mid_v1": mid_v1, "sha_v2": sha_v2, "mid_v2": mid_v2,
            "sha_orphan": sha_orphan, "mid_orphan": mid_orphan, "df_v1": df_v1, "df_v2": df_v2,
        }

    def _inv(self, cache: MarketDataCache) -> tuple[dict[str, str], dict[str, str]]:
        snaps = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(cache.snapshots_dir.glob("*.parquet"))}
        mans = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(cache.manifests_dir.glob("*.json"))}
        return snaps, mans

    def test_r03a_sha256_22_case_validation_matrix(self) -> None:
        import tv_cache as tvc_mod
        valid = "a1b2c3d4e5f60718" * 4  # Contains alphabetic hex chars a-f
        self.assertEqual(len(valid), 64)
        self.assertTrue(tvc_mod._is_sha64(valid))
        self.assertEqual(tvc_mod._validate_reference_registry_response([valid]), {valid})

        reject_cases: list[tuple[str, Any]] = [
            ("trailing_lf", valid + "\n"),
            ("trailing_crlf", valid + "\r\n"),
            ("trailing_cr", valid + "\r"),
            ("trailing_space", valid + " "),
            ("leading_space", " " + valid),
            ("leading_tab", "\t" + valid),
            ("trailing_tab", valid + "\t"),
            ("embedded_space", valid[:32] + " " + valid[33:]),
            ("embedded_lf", valid[:32] + "\n" + valid[33:]),
            ("embedded_null", valid[:32] + "\x00" + valid[33:]),
            ("len_63", valid[:63]),
            ("len_65", valid + "0"),
            ("uppercase_hex", valid.upper()),
            ("non_hex_g", valid[:-1] + "g"),
            ("unicode_lookalike_cyrillic_a", "\u0430" + valid[1:]),
            ("unicode_fullwidth_zero", "\uff10" + valid[1:]),
            ("empty_str", ""),
            ("none", None),
            ("bool_true", True),
            ("bool_false", False),
            ("int_val", 123456),
            ("list_val", [valid]),
            ("dict_val", {valid: True}),
            ("bytes_val", valid.encode("ascii")),
        ]
        for label, val in reject_cases:
            self.assertFalse(tvc_mod._is_sha64(val), f"_is_sha64 accepted invalid case: {label}")
            with self.assertRaises(tvc_mod._InvalidReferenceRegistryError, msg=label):
                tvc_mod._validate_reference_registry_response([val])

    def test_r03a_all_13_gc_replay_and_registration_integration_fixtures(self) -> None:
        import copy
        import tv_cache as tvc_mod

        class _StaticReg:
            def __init__(self, val: Any) -> None:
                self._val = val
            def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> Any:
                return self._val if kind == "ohlcv" else set()

        with tempfile.TemporaryDirectory(prefix="qb_r03a_gc_") as td:
            cache, fx = self._build_fixture(td)
            snaps0, mans0 = self._inv(cache)
            meta0 = fx["meta_path"].read_text(encoding="utf-8")

            # Cases 1–3: Malformed registry entries (content SHA\n, manifest ID\n, 99 valid + 1 malformed)
            ninety_nine_valid = [f"{i:064x}" for i in range(1, 100)]
            for label, val in (
                ("1_trailing_nl_content_sha", {fx["sha_v1"] + "\n"}),
                ("2_trailing_nl_manifest_id", {fx["mid_v1"] + "\n"}),
                ("3_99_valid_plus_1_malformed", ninety_nine_valid + [fx["sha_v1"] + "\n"]),
            ):
                res = cache.prune_unreferenced_snapshots(_StaticReg(val), keep_latest_per_key=0, max_age_days=0)
                self.assertEqual(res["status"], "aborted_reference_registry_invalid", f"{label}: {res}")
                self.assertEqual(res["deleted"], [], label)
                self.assertEqual(res["deleted_manifests"], [], label)
                self.assertEqual(self._inv(cache), (snaps0, mans0), label)
                self.assertEqual(fx["meta_path"].read_text(encoding="utf-8"), meta0, label)
                self.assertFalse(cache.corrupt_dir.exists() and any(cache.corrupt_dir.iterdir()), label)
                pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=fx["mid_v1"]), fx["df_v1"], check_freq=False)

            # Cases 4–7: Malformed active SHA, active manifest, truncated ref, previous_snapshots ref
            bad_metas: list[tuple[str, dict[str, Any]]] = []
            m4 = copy.deepcopy(fx["meta"]); m4["active_snapshot_sha256"] = fx["sha_v2"] + "\n"
            bad_metas.append(("4_active_sha_nl", m4))
            m5 = copy.deepcopy(fx["meta"]); m5["active_manifest_id"] = fx["mid_v2"] + "\n"
            bad_metas.append(("5_active_mid_nl", m5))
            m6 = copy.deepcopy(fx["meta"]); m6.update({
                "revision_status": "full_refresh_depth_truncated",
                "prior_unrevised_snapshot_sha256": fx["sha_v2"],
                "truncated_snapshot_sha256": fx["sha_v1"] + "\n",
                "truncated_manifest_id": fx["mid_v1"],
                "truncated_first_bar_utc": fx["df_v1"].index[0].isoformat(),
                "truncated_dataset_version": 3,
            })
            bad_metas.append(("6_truncated_sha_nl", m6))
            m7 = copy.deepcopy(fx["meta"]); m7["previous_snapshots"][0]["snapshot_sha256"] = fx["sha_v1"] + "\n"
            bad_metas.append(("7_prev_snapshot_sha_nl", m7))
            for label, bm in bad_metas:
                cache._write_meta_atomic(fx["meta_path"], bm)
                bm_raw = fx["meta_path"].read_text(encoding="utf-8")
                res = cache.prune_unreferenced_snapshots(_StaticReg(set()), keep_latest_per_key=0, max_age_days=0)
                self.assertEqual(res["status"], "aborted_invalid_meta", f"{label}: {res}")
                self.assertEqual(res["deleted"], [], label)
                self.assertEqual(res["deleted_manifests"], [], label)
                self.assertEqual(self._inv(cache), (snaps0, mans0), label)
                self.assertEqual(fx["meta_path"].read_text(encoding="utf-8"), bm_raw, label)
                self.assertFalse(cache.corrupt_dir.exists() and any(cache.corrupt_dir.iterdir()), label)
                pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=fx["mid_v2"]), fx["df_v2"], check_freq=False)
            cache._write_meta_atomic(fx["meta_path"], fx["meta"])

            # Case 8: Malformed replay identifiers rejected BEFORE lock or data access
            lock_calls = {"n": 0}
            orig_lock = cache._open_gc_lock
            def _counting_lock(mode: int) -> Any:
                lock_calls["n"] += 1
                return orig_lock(mode)
            cache._open_gc_lock = _counting_lock  # type: ignore[method-assign]
            try:
                for bad_sha in (fx["sha_v2"] + "\n", fx["sha_v2"].upper()):
                    with self.assertRaises(tvc_mod.CacheCorruptionError):
                        cache.replay_snapshot(bad_sha)
                    with self.assertRaises(tvc_mod.CacheCorruptionError):
                        cache.get_ohlcv("AMEX:SPY", snapshot_sha256=bad_sha)
                for bad_mid in (fx["mid_v2"] + "\n", fx["mid_v2"].upper()):
                    with self.assertRaises(tvc_mod.CacheCorruptionError):
                        cache.replay_snapshot(replay_manifest_id=bad_mid)
                    with self.assertRaises(tvc_mod.CacheCorruptionError):
                        cache.get_ohlcv("AMEX:SPY", replay_manifest_id=bad_mid)
                self.assertEqual(lock_calls["n"], 0, "Malformed replay ID accessed GC lock / cache data!")
            finally:
                cache._open_gc_lock = orig_lock  # type: ignore[method-assign]

            # Case 9: Malformed register_snapshot_reference rejected BEFORE invoking register_fn
            cb_calls = {"n": 0}
            def _cb(_sha: str, _mid: str) -> None:
                cb_calls["n"] += 1
            for bad_s, bad_m in ((fx["sha_v1"] + "\n", fx["mid_v1"]), (fx["sha_v1"], fx["mid_v1"] + "\n"), (fx["sha_v1"].upper(), fx["mid_v1"])):
                with self.assertRaises(tvc_mod.CacheCorruptionError):
                    cache.register_snapshot_reference(snapshot_sha256=bad_s, replay_manifest_id=bad_m, register_fn=_cb)
            self.assertEqual(cb_calls["n"], 0)

            # Case 10: Valid SHA-only reference protects content AND manifest while pruning unrelated orphan
            with tempfile.TemporaryDirectory(prefix="qb_r03a_shaonly_") as td10:
                c10, f10 = self._build_fixture(td10)
                r10 = c10.prune_unreferenced_snapshots(_StaticReg({f10["sha_v1"]}), keep_latest_per_key=0, max_age_days=0)
                self.assertEqual(r10["status"], "ok", r10)
                self.assertEqual(r10["deleted"], [f10["sha_orphan"]])
                self.assertEqual(r10["deleted_manifests"], [f10["mid_orphan"]])
                pd.testing.assert_frame_equal(c10.replay_snapshot(replay_manifest_id=f10["mid_v1"]), f10["df_v1"], check_freq=False)

            # Case 11: Valid manifest-only reference protects manifest AND content while pruning unrelated orphan
            with tempfile.TemporaryDirectory(prefix="qb_r03a_midonly_") as td11:
                c11, f11 = self._build_fixture(td11)
                r11 = c11.prune_unreferenced_snapshots(_StaticReg({f11["mid_v1"]}), keep_latest_per_key=0, max_age_days=0)
                self.assertEqual(r11["status"], "ok", r11)
                self.assertEqual(r11["deleted"], [f11["sha_orphan"]])
                self.assertEqual(r11["deleted_manifests"], [f11["mid_orphan"]])
                pd.testing.assert_frame_equal(c11.replay_snapshot(replay_manifest_id=f11["mid_v1"]), f11["df_v1"], check_freq=False)

            # Case 12: Corrected valid registry restores normal GC operation
            r12 = cache.prune_unreferenced_snapshots(_StaticReg({fx["sha_v1"]}), keep_latest_per_key=0, max_age_days=0)
            self.assertEqual(r12["status"], "ok", r12)
            self.assertEqual(r12["deleted"], [fx["sha_orphan"]])
            self.assertEqual(r12["deleted_manifests"], [fx["mid_orphan"]])
            pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=fx["mid_v1"]), fx["df_v1"], check_freq=False)

            # Case 13: Valid empty registry deletes superseded v1 while preserving active v2
            r13 = cache.prune_unreferenced_snapshots(_StaticReg(set()), keep_latest_per_key=0, max_age_days=0)
            self.assertEqual(r13["status"], "ok", r13)
            self.assertEqual(r13["deleted"], [fx["sha_v1"]])
            self.assertEqual(r13["deleted_manifests"], [fx["mid_v1"]])
            pd.testing.assert_frame_equal(cache.replay_snapshot(replay_manifest_id=fx["mid_v2"]), fx["df_v2"], check_freq=False)


if __name__ == "__main__":
    unittest.main()
