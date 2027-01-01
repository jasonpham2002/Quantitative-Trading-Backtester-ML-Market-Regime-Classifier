"""Deterministic offline tests for Phase 5 live streaming (tests/test_live_streaming.py).

Covers all Phase 5 requirements from AGENTS.md & Revision 3 §§10.1, 12.2, 13.1-13.2:
  1. Single uninterrupted >1,024-event (1,500) channel-drain test (bars AND quotes).
  2. Separate 5,000-event / 5-reconnect sustained-load test.
  3. Bootstrap bursts of 37, 100, and 140 bars (zero false closed-bar events).
  4. Multi-symbol 1-sub-per-symbol isolation, canonical sharing & cross-symbol filtering.
  5. Callback-at-creation (no post-connect add_callback) & exception isolation.
  6. Quote double-dispatch dedup, invalid-price filtering & open-market vs closed-market staleness.
  7. 3-tier non-timeout-only bar confirmation (Tier 1, Tier 3, UNCONFIRMED_BAR_SKIPPED, retry recovery).
  8. Late-correction classification & duplicate suppression.
  9. Extended / PreMarket / PostMarket calendar-aligned historical polling transport.
  10. Reconnect buffered backfill + RECONCILE_OVERFLOW full gap recovery (zero lost closed bars).
  11. Forming-update coalescing without losing closed bars.
  12. 15-second idle grace period & rapid resubscribe reuse.
  13. Slow subscriber isolation.
  14. Single-worker live_owner.lock fail-fast (in-process + subprocess) & QUANT_DISABLE_LIVE*.
  15. FastAPI WS /api/live/ws, SSE /api/live/quotes/events, GET /api/live/status,
      subscribe_paper PAPER_NOT_FOUND, invalid/ambiguous errors, ConnectionBudget
      anti-starvation & lifespan shutdown zero leaked tasks.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from typing import Any

import pandas as pd
from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parent.parent
BT_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
BACKEND_DIR = REPO_ROOT / "web" / "backend"
_IMPORT_ISO_DIR = tempfile.TemporaryDirectory(prefix="qb_p5_import_iso_")
os.environ.setdefault("QUANT_RUNS_DB_PATH", str(Path(_IMPORT_ISO_DIR.name) / "runs.db"))
os.environ.setdefault("QUANT_TV_CACHE_ROOT", str(Path(_IMPORT_ISO_DIR.name) / "tv_cache"))
os.environ.setdefault("MPLCONFIGDIR", str(Path(_IMPORT_ISO_DIR.name) / "mpl"))
os.environ.setdefault("XDG_CACHE_HOME", str(Path(_IMPORT_ISO_DIR.name) / "xdg"))

for _p in (str(BT_DIR), str(BACKEND_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import app as web_app  # noqa: E402
from live_manager import (  # noqa: E402
    LiveCapacityExceededError,
    LiveMarketHub,
    LiveOwnerLock,
    LiveSubscriber,
    LiveWorkerLockConflictError,
    is_live_disabled,
)
from schemas import LiveBarEvent, LiveQuoteEvent  # noqa: E402
from tv_provider import (  # noqa: E402
    ConnectionBudget,
    ExpiredCredentialsError,
    HistoricalFetchResult,
    ProviderConfig,
    ProviderConnectionError,
    TradingViewProvider,
    UnsupportedIntervalError,
)
from tv_symbols import CURATED_SYMBOLS, InstrumentIdentity, SymbolResolver  # noqa: E402

UTC = dt.timezone.utc


@dataclass
class _FakeQuoteTick:
    symbol: str
    timestamp: int
    price: float
    volume: float = 100.0
    bid: float | None = None
    ask: float | None = None
    change: float | None = None
    change_percent: float | None = None


@dataclass
class _FakeCandle:
    symbol: str
    timestamp: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 1000.0


class _FakeChannelSub:
    """Mimics Rust BarSubscription/QuoteSubscription with 1,024-slot backpressured queue."""

    def __init__(
        self,
        callback: Any,
        *,
        channel_maxsize: int = 1024,
        double_dispatch: bool = False,
        stop_delay: float = 0.0,
        stop_error: BaseException | None = None,
    ) -> None:
        self._callback = callback
        self._q: asyncio.Queue[Any] = asyncio.Queue(maxsize=channel_maxsize)
        self._double_dispatch = double_dispatch
        self._stop_delay = stop_delay
        self._stop_error = stop_error
        self.add_callback_calls = 0
        self.stop_calls = 0
        self._closed = False
        self._eof = object()

    def add_callback(self, _cb: Any) -> None:
        self.add_callback_calls += 1

    async def push(self, item: Any, *, allow_block: bool = True) -> None:
        # Matches upstream: callback executes, then item enters 1,024-slot channel.
        copies = (item, item) if self._double_dispatch else (item,)
        for cp in copies:
            if callable(self._callback):
                self._callback(cp)
            if allow_block:
                await self._q.put(cp)
            else:
                try:
                    self._q.put_nowait(cp)
                except asyncio.QueueFull:
                    pass

    def push_sync_callback_only(self, item: Any) -> None:
        if callable(self._callback):
            self._callback(item)
        try:
            self._q.put_nowait(item)
        except asyncio.QueueFull:
            pass

    def trigger_eof(self) -> None:
        if not self._closed:
            self._closed = True
            try:
                self._q.put_nowait(self._eof)
            except asyncio.QueueFull:
                pass

    def __aiter__(self) -> "_FakeChannelSub":
        return self

    async def __anext__(self) -> Any:
        item = await self._q.get()
        if item is self._eof:
            raise StopAsyncIteration
        return item

    async def stop(self) -> None:
        self.stop_calls += 1
        if self._stop_delay > 0:
            await asyncio.sleep(self._stop_delay)
        self.trigger_eof()
        if self._stop_error is not None:
            raise self._stop_error


class _FakeLiveResolver:
    def __init__(self, extra: dict[str, InstrumentIdentity] | None = None) -> None:
        self._extra = extra or {}

    def _lookup(self, raw: str) -> InstrumentIdentity:
        from tv_symbols import AmbiguousSymbolError, validate_symbol_input
        cleaned = validate_symbol_input(raw)
        if cleaned == "AMBIG":
            raise AmbiguousSymbolError(
                "AMBIG",
                [
                    CURATED_SYMBOLS["SPY"].to_dict(),
                    CURATED_SYMBOLS["AAPL"].to_dict(),
                ],
            )
        if cleaned in self._extra:
            return self._extra[cleaned]
        if cleaned in CURATED_SYMBOLS:
            return CURATED_SYMBOLS[cleaned]
        for ident in CURATED_SYMBOLS.values():
            if ident.canonical_symbol == cleaned:
                return ident
        if ":" in cleaned:
            exch, sym = cleaned.split(":", 1)
            return InstrumentIdentity(
                canonical_symbol=cleaned,
                provider_symbol=sym,
                provider_exchange=exch,
                display_exchange=exch,
                asset_class="crypto" if exch in ("BINANCE", "COINBASE") else "equity",
                instrument_type="spot" if exch in ("BINANCE", "COINBASE") else "stock",
                quote_currency="USD",
                exchange_timezone="UTC" if exch in ("BINANCE", "COINBASE") else "America/New_York",
                calendar_id="CRYPTO_24_7" if exch in ("BINANCE", "COINBASE") else "XNYS",
                feed_delay_sec=0,
            )
        raise ValueError(f"Unknown symbol '{raw}'")

    def resolve(self, raw: str, **_kw: Any) -> InstrumentIdentity:
        return self._lookup(raw)

    async def async_resolve(self, raw: str, **_kw: Any) -> InstrumentIdentity:
        return self._lookup(raw)


def _make_hist_result(
    identity: InstrumentIdentity,
    rows: list[tuple[int, float, float, float, float, float]],
    *,
    interval: str = "1m",
    session_type: str = "regular",
    last_bar_complete: bool | None = True,
    feed_delay_sec: int | None = 0,
) -> HistoricalFetchResult:
    if rows:
        idx = pd.DatetimeIndex([pd.Timestamp(r[0], unit="s", tz="UTC") for r in rows], tz="UTC", name="timestamp_utc")
        df = pd.DataFrame(
            {
                "Open": [r[1] for r in rows],
                "High": [r[2] for r in rows],
                "Low": [r[3] for r in rows],
                "Close": [r[4] for r in rows],
                "Volume": [r[5] for r in rows],
            },
            index=idx,
        )
    else:
        df = pd.DataFrame(
            {
                "Open": pd.Series(dtype="float64"),
                "High": pd.Series(dtype="float64"),
                "Low": pd.Series(dtype="float64"),
                "Close": pd.Series(dtype="float64"),
                "Volume": pd.Series(dtype="float64"),
            },
            index=pd.DatetimeIndex([], tz="UTC", name="timestamp_utc"),
        )
    return HistoricalFetchResult(
        df=df,
        identity=identity,
        interval=interval,
        requested_adjustment="dividends",
        effective_adjustment="dividends",
        adjustment_fallback_reason=None,
        requested_session_type=session_type,
        effective_session_type=session_type,
        data_server="prodata",
        pagination_stop="reached_from",
        pages_fetched=1,
        dropped_rows_upstream=0,
        dropped_rows_local=0,
        duplicates_removed=0,
        is_complete_upstream=True,
        last_bar_complete_upstream=last_bar_complete,
        feed_delay_sec=feed_delay_sec,
        fetched_at_utc="2025-07-01T15:00:00+00:00",
        retry_attempts=1,
        raw_symbol_info={"id": identity.canonical_symbol, "delay": feed_delay_sec or 0},
    )


class _FakeLiveProvider:
    """Scriptable async provider matching TradingViewProvider's Phase 5 contract."""

    def __init__(
        self,
        *,
        max_connections: int = 4,
        double_dispatch_quotes: bool = False,
        hist_fn: Any = None,
        on_quote_sub: Any = None,
        on_bar_sub: Any = None,
    ) -> None:
        self.resolver = _FakeLiveResolver()
        self.budget = ConnectionBudget(max_connections=max_connections)
        self.config = ProviderConfig(data_server="prodata", max_concurrency=max_connections)
        self.double_dispatch_quotes = double_dispatch_quotes
        self.hist_fn = hist_fn
        self.on_quote_sub = on_quote_sub
        self.on_bar_sub = on_bar_sub
        self.quote_subs: list[tuple[str, _FakeChannelSub]] = []
        self.bar_subs: list[tuple[str, str, _FakeChannelSub]] = []
        self.hist_calls: list[dict[str, Any]] = []
        self.bar_sub_symbol_lists: list[list[str]] = []

    async def async_subscribe_quotes(self, symbol: str, *, callback: Any, **_kw: Any):
        ident = await self.resolver.async_resolve(symbol)
        lease = await self.budget.async_acquire_slots(1, category="stream", timeout=5.0)
        sub = _FakeChannelSub(callback, double_dispatch=self.double_dispatch_quotes)
        if self.on_quote_sub is not None:
            res = self.on_quote_sub(ident.canonical_symbol, sub, callback)
            if asyncio.iscoroutine(res):
                await res
        self.quote_subs.append((ident.canonical_symbol, sub))
        return sub, lease, "prodata", ident

    async def async_subscribe_bars(self, symbol: str, *, interval: str = "1m", callback: Any, **_kw: Any):
        ident = await self.resolver.async_resolve(symbol)
        self.bar_sub_symbol_lists.append([ident.canonical_symbol])
        lease = await self.budget.async_acquire_slots(1, category="stream", timeout=5.0)
        sub = _FakeChannelSub(callback)
        if self.on_bar_sub is not None:
            res = self.on_bar_sub(ident.canonical_symbol, interval, sub, callback)
            if asyncio.iscoroutine(res):
                await res
        self.bar_subs.append((ident.canonical_symbol, interval, sub))
        return sub, lease, "prodata", ident

    async def async_get_historical(self, symbol: str, **kwargs: Any) -> HistoricalFetchResult:
        ident = await self.resolver.async_resolve(symbol)
        self.hist_calls.append({"symbol": ident.canonical_symbol, **kwargs})
        if self.hist_fn is not None:
            res = self.hist_fn(ident, kwargs)
            if asyncio.iscoroutine(res):
                return await res
            return res
        return _make_hist_result(ident, [], interval=kwargs.get("interval", "1m"), session_type=kwargs.get("session_type", "regular"))


async def _drain_events(sub: Any, predicate: Any, timeout: float = 5.0) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate(collected):
            return collected
        rem = max(0.01, deadline - loop.time())
        try:
            item = await asyncio.wait_for(sub.queue.get(), timeout=rem)
        except asyncio.TimeoutError:
            break
        if item is None:
            break
        collected.append(item)
    return collected


class TestLiveStreamingHub(unittest.TestCase):
    def _tmp_lock(self, td: str) -> Path:
        return Path(td) / "locks" / "live_owner.lock"

    def test_01_uninterrupted_1500_events_bar_and_quote_channel_drain(self) -> None:
        """Single uninterrupted subscription >1,024 events never stalls Rust-sized channel."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(base_ts, 100, 101, 99, 100.5, 10.0)], last_bar_complete=True
                    )
                )
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    idle_grace_sec=0.05,
                    pending_queue_maxlen=2048,
                    subscriber_queue_maxlen=2048,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                sub = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(sub.subscriber_id, ["BINANCE:BTCUSDT"])
                    await hub.subscribe_bars(sub.subscriber_id, "BINANCE:BTCUSDT", interval="1m")
                    q_chan = prov.quote_subs[0][1]
                    b_chan = prov.bar_subs[0][2]

                    for i in range(1, 1501):
                        await asyncio.wait_for(
                            q_chan.push(_FakeQuoteTick("BINANCE:BTCUSDT", base_ts + i, 100.0 + i * 0.01)),
                            timeout=2.0,
                        )
                        await asyncio.wait_for(
                            b_chan.push(_FakeCandle("BINANCE:BTCUSDT", base_ts + i * 60, 100.0, 101.0, 99.0, 100.5 + (i % 5) * 0.1)),
                            timeout=2.0,
                        )

                    events = await _drain_events(
                        sub,
                        lambda evs: sum(1 for e in evs if e.get("type") == "quote") >= 1500
                        and sum(1 for e in evs if e.get("type") == "bar" and e.get("is_finalized")) >= 1499,
                        timeout=6.0,
                    )
                    q_count = sum(1 for e in events if e.get("type") == "quote")
                    b_final = sum(1 for e in events if e.get("type") == "bar" and e.get("is_finalized"))
                    self.assertEqual(q_count, 1500, "Quote events must arrive exactly once (no iterator double-dispatch)")
                    self.assertEqual(b_final, 1499, "1,500 sequential bars must finalize 1,499 prior bars")
                    st = hub.get_status()
                    self.assertGreaterEqual(st["drained_events"], 3000)
                    self.assertEqual(st["reconnect_count"], 0)
                    self.assertEqual(q_chan.add_callback_calls, 0)
                    self.assertEqual(b_chan.add_callback_calls, 0)
                finally:
                    await hub.shutdown()
                self.assertEqual(hub.get_status()["active_upstream_subscriptions"], 0)
                self.assertEqual(hub.get_status()["pending_drain_tasks"], 0)

        asyncio.run(_run())

    def test_02_sustained_5000_events_five_reconnects(self) -> None:
        """Separate 5,000-event run across 5 EOF disconnects with monotonic gap backfill."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                state = {"max_final_ts": base_ts}

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    start_utc = kw.get("start_utc")
                    if start_utc is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100.5, 10)], last_bar_complete=True)
                    start_s = int(start_utc.timestamp())
                    rows = [
                        (ts, 100.0, 101.0, 99.0, 100.5, 10.0)
                        for ts in range(start_s, state["max_final_ts"] + 1, 60)
                    ]
                    return _make_hist_result(ident, rows, last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    idle_grace_sec=0.05,
                    backoff_base_sec=0.005,
                    backoff_max_sec=0.02,
                    backoff_jitter_sec=0.0,
                    pending_queue_maxlen=1024,
                    subscriber_queue_maxlen=6000,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                sub = hub.register_subscriber(kind="ws")
                seen_final: list[int] = []
                try:
                    await hub.subscribe_bars(sub.subscriber_id, "BINANCE:BTCUSDT", interval="1m")
                    sent = 0
                    bar_idx = 1
                    for round_idx in range(6):
                        while len(prov.bar_subs) <= round_idx:
                            await asyncio.sleep(0.01)
                        chan = prov.bar_subs[round_idx][2]
                        chunk = 834 if round_idx < 5 else 830  # total 5,000 events
                        for _ in range(chunk):
                            ts = base_ts + bar_idx * 60
                            state["max_final_ts"] = max(state["max_final_ts"], ts - 60)
                            await chan.push(_FakeCandle("BINANCE:BTCUSDT", ts, 100, 101, 99, 100.5))
                            bar_idx += 1
                            sent += 1
                        if round_idx < 5:
                            chan.trigger_eof()
                            # Wait for reconnect subscription to open
                            for _ in range(200):
                                if len(prov.bar_subs) > round_idx + 1:
                                    break
                                await asyncio.sleep(0.01)

                    events = await _drain_events(
                        sub,
                        lambda evs: sum(1 for e in evs if e.get("type") == "bar" and e.get("is_finalized")) >= 4999,
                        timeout=8.0,
                    )
                    seen_final = [e["timestamp"] for e in events if e.get("type") == "bar" and e.get("is_finalized")]
                    self.assertEqual(sent, 5000)
                    self.assertEqual(seen_final, sorted(seen_final))
                    self.assertEqual(len(seen_final), len(set(seen_final)), "No duplicate finalized bars allowed")
                    self.assertGreaterEqual(len(seen_final), 4999)
                    self.assertEqual(hub.get_status()["reconnect_count"], 5)
                finally:
                    await hub.shutdown()
                self.assertEqual(hub.get_status()["pending_drain_tasks"], 0)
                self.assertEqual(prov.budget.snapshot()["in_use_total"], 0)

        asyncio.run(_run())

    def test_03_bootstrap_bursts_37_100_140_zero_false_finalized(self) -> None:
        cutoff = 1_750_000_000

        async def _run() -> None:
            for burst in (37, 100, 140):
                with self.subTest(burst=burst), tempfile.TemporaryDirectory() as td:
                    prov = _FakeLiveProvider(
                        hist_fn=lambda ident, kw: _make_hist_result(
                            ident, [(cutoff, 100, 101, 99, 100, 10)], last_bar_complete=True
                        )
                    )
                    hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=0.05, stale_check_interval_sec=10.0)
                    await hub.start()
                    sub = hub.register_subscriber(kind="ws")
                    try:
                        await hub.subscribe_bars(sub.subscriber_id, "BINANCE:BTCUSDT", interval="1m")
                        chan = prov.bar_subs[0][2]
                        for i in range(burst):
                            ts = cutoff - (burst - 1 - i) * 60
                            await chan.push(_FakeCandle("BINANCE:BTCUSDT", ts, 100, 101, 99, 100))
                        # Now emit two live bars past cutoff -> only the first live bar finalizes.
                        await chan.push(_FakeCandle("BINANCE:BTCUSDT", cutoff + 60, 100, 102, 99, 101))
                        await chan.push(_FakeCandle("BINANCE:BTCUSDT", cutoff + 120, 101, 103, 100, 102))

                        events = await _drain_events(
                            sub,
                            lambda evs: any(e.get("is_finalized") for e in evs),
                            timeout=3.0,
                        )
                        boots = [e for e in events if e.get("event_kind") == "bootstrap"]
                        finals = [e for e in events if e.get("is_finalized")]
                        self.assertEqual(len(boots), burst)
                        self.assertTrue(all(not e["is_finalized"] for e in boots))
                        self.assertEqual([e["timestamp"] for e in finals], [cutoff + 60])
                    finally:
                        await hub.shutdown()

        asyncio.run(_run())

    def test_04_multi_symbol_isolation_and_shared_subscriptions(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True
                    )
                )
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=0.05, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m")
                    await hub.subscribe_bars(s2.subscriber_id, "SPY", interval="1m")
                    await hub.subscribe_bars(s1.subscriber_id, "NASDAQ:AAPL", interval="1m")
                    # Strictly 1 symbol per subscribe_bars call; s1+s2 share 1 AMEX:SPY upstream sub.
                    self.assertEqual(prov.bar_sub_symbol_lists, [["AMEX:SPY"], ["NASDAQ:AAPL"]])
                    spy_chan = prov.bar_subs[0][2]
                    # Inject misattributed AAPL bar into SPY channel -> MUST be rejected.
                    await spy_chan.push(_FakeCandle("NASDAQ:AAPL", base_ts + 60, 200, 201, 199, 200.5))
                    await spy_chan.push(_FakeCandle("AMEX:SPY", base_ts + 60, 500, 501, 499, 500.5))
                    e1 = await _drain_events(s1, lambda evs: any(e.get("timestamp") == base_ts + 60 for e in evs), timeout=2.0)
                    e2 = await _drain_events(s2, lambda evs: any(e.get("timestamp") == base_ts + 60 for e in evs), timeout=2.0)
                    self.assertEqual([e["symbol"] for e in e1 if e.get("type") == "bar"], ["AMEX:SPY"])
                    self.assertEqual([e["symbol"] for e in e2 if e.get("type") == "bar"], ["AMEX:SPY"])
                    self.assertEqual(hub.get_status()["invalid_bar_events"], 1)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_05_callback_at_creation_and_exception_isolation(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                def _on_q(_sym: str, sub: _FakeChannelSub, _cb: Any) -> None:
                    # Emit during setup BEFORE subscribe_quotes returns (proves zero registration race).
                    sub.push_sync_callback_only(_FakeQuoteTick("AMEX:SPY", base_ts, 512.34, 1000.0))

                prov = _FakeLiveProvider(on_quote_sub=_on_q)
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=0.05, stale_check_interval_sec=10.0)
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(s.subscriber_id, ["AMEX:SPY"])
                    evs = await _drain_events(s, lambda e: any(x.get("type") == "quote" for x in e), timeout=2.0)
                    self.assertEqual(evs[0]["price"], 512.34)
                    self.assertEqual(prov.quote_subs[0][1].add_callback_calls, 0)
                    # Bad callback input must not crash or kill subsequent ticks.
                    prov.quote_subs[0][1]._callback(object())
                    await prov.quote_subs[0][1].push(_FakeQuoteTick("AMEX:SPY", base_ts + 1, 513.0, 500.0))
                    evs2 = await _drain_events(s, lambda e: any(x.get("price") == 513.0 for x in e), timeout=2.0)
                    self.assertTrue(any(x.get("price") == 513.0 for x in evs2))
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_06_quote_dedup_invalid_filtering_and_open_vs_closed_staleness(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                mono = {"t": 100.0}
                # 2025-07-02T15:00:00Z is Wed 11:00 ET (market OPEN).
                clock = {"now": dt.datetime(2025, 7, 2, 15, 0, 0, tzinfo=UTC)}
                prov = _FakeLiveProvider(double_dispatch_quotes=True)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    idle_grace_sec=0.05,
                    stale_threshold_sec=0.2,
                    stale_check_interval_sec=0.04,
                    backoff_base_sec=0.01,
                    backoff_jitter_sec=0.0,
                    clock_fn=lambda: clock["now"],
                    mono_fn=lambda: mono["t"],
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(s.subscriber_id, ["AMEX:SPY"])
                    chan = prov.quote_subs[0][1]
                    # Invalid prices must be dropped; invalid bid/ask mapped to None.
                    for bad in (
                        _FakeQuoteTick("AMEX:SPY", base_ts, 0.0),
                        _FakeQuoteTick("AMEX:SPY", base_ts, -5.0),
                        _FakeQuoteTick("AMEX:SPY", base_ts, float("nan")),
                        _FakeQuoteTick("AMEX:SPY", base_ts, float("inf")),
                        _FakeQuoteTick("NASDAQ:AAPL", base_ts, 200.0),
                    ):
                        await chan.push(bad)
                    # Valid tick double-dispatched -> emitted ONCE.
                    await chan.push(_FakeQuoteTick("AMEX:SPY", base_ts + 1, 510.0, 100.0, bid=-1.0, ask=0.0))
                    evs = await _drain_events(s, lambda e: any(x.get("type") == "quote" for x in e), timeout=2.0)
                    q_evs = [e for e in evs if e.get("type") == "quote"]
                    self.assertEqual(len(q_evs), 1)
                    validated_q = LiveQuoteEvent.model_validate(q_evs[0])
                    self.assertEqual(validated_q.price, 510.0)
                    self.assertIsNone(q_evs[0]["bid"])
                    self.assertIsNone(q_evs[0]["ask"])
                    self.assertGreaterEqual(hub.get_status()["duplicate_quote_events"], 1)
                    self.assertGreaterEqual(hub.get_status()["invalid_quote_events"], 5)

                    # Advance monotonic clock while market is CLOSED (Saturday) -> NO stale reconnect.
                    clock["now"] = dt.datetime(2025, 7, 5, 15, 0, 0, tzinfo=UTC)
                    mono["t"] += 10.0
                    await asyncio.sleep(0.12)
                    self.assertEqual(hub.get_status()["reconnect_count"], 0)

                    # Now open market -> stale watchdog flags stale & reconnects.
                    clock["now"] = dt.datetime(2025, 7, 2, 15, 5, 0, tzinfo=UTC)
                    evs_stale = await _drain_events(
                        s,
                        lambda e: any(x.get("type") == "stream_status" and x.get("state") == "stale" for x in e),
                        timeout=2.0,
                    )
                    self.assertTrue(any(x.get("is_stale") for x in evs_stale))
                    for _ in range(20):
                        if hub.get_status()["reconnect_count"] >= 1:
                            break
                        await asyncio.sleep(0.02)
                    self.assertGreaterEqual(hub.get_status()["reconnect_count"], 1)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_07_three_tier_non_timeout_bar_confirmation(self) -> None:
        # 2025-07-02T15:00:00Z bar closes at 15:01:00Z.
        bar_ts = int(dt.datetime(2025, 7, 2, 15, 0, 0, tzinfo=UTC).timestamp())
        prev_ts = bar_ts - 60

        async def _run() -> None:
            # Case A: last_bar_complete=None across all retries -> UNCONFIRMED_BAR_SKIPPED (never blind-finalized!).
            with tempfile.TemporaryDirectory() as td:
                clock_now = dt.datetime(2025, 7, 2, 15, 2, 0, tzinfo=UTC)
                prov = _FakeLiveProvider(
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident,
                        [(prev_ts, 100, 101, 99, 100, 10)]
                        if len(prov.hist_calls) == 1
                        else [(bar_ts, 100, 102, 99, 101, 20)],
                        last_bar_complete=True if len(prov.hist_calls) == 1 else None,
                    )
                )
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    confirm_grace_sec=0.0,
                    verify_retry_delays=(0.01, 0.01),
                    clock_fn=lambda: clock_now,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    await prov.bar_subs[0][2].push(_FakeCandle("AMEX:SPY", bar_ts, 100, 102, 99, 101))
                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("code") == "UNCONFIRMED_BAR_SKIPPED" for x in e),
                        timeout=3.0,
                    )
                    self.assertTrue(any(x.get("code") == "UNCONFIRMED_BAR_SKIPPED" for x in evs))
                    self.assertFalse(any(x.get("is_finalized") for x in evs))
                    self.assertEqual(hub.get_status()["unconfirmed_bars_skipped"], 1)
                finally:
                    await hub.shutdown()

            # Case B: retry #2 returns last_bar_complete=True -> finalized via tier3_historical_verified.
            with tempfile.TemporaryDirectory() as td:
                clock_now = dt.datetime(2025, 7, 2, 15, 2, 0, tzinfo=UTC)
                prov2 = _FakeLiveProvider(
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident,
                        [(prev_ts, 100, 101, 99, 100, 10)]
                        if len(prov2.hist_calls) == 1
                        else [(bar_ts, 100, 102, 99, 101.5, 25)],
                        last_bar_complete=(True if len(prov2.hist_calls) in (1, 3) else None),
                    )
                )
                hub2 = LiveMarketHub(
                    prov2,
                    lock_path=self._tmp_lock(td),
                    confirm_grace_sec=0.0,
                    verify_retry_delays=(0.01, 0.01),
                    clock_fn=lambda: clock_now,
                    stale_check_interval_sec=10.0,
                )
                await hub2.start()
                s2 = hub2.register_subscriber(kind="ws")
                try:
                    await hub2.subscribe_bars(s2.subscriber_id, "AMEX:SPY", interval="1m")
                    await prov2.bar_subs[0][2].push(_FakeCandle("AMEX:SPY", bar_ts, 100, 102, 99, 101))
                    evs2 = await _drain_events(s2, lambda e: any(x.get("is_finalized") for x in e), timeout=3.0)
                    finals = [x for x in evs2 if x.get("is_finalized")]
                    self.assertEqual(len(finals), 1)
                    validated_b = LiveBarEvent.model_validate(finals[0])
                    self.assertEqual(validated_b.confirmation_tier, "tier3_historical_verified")
                    self.assertEqual(finals[0]["confirmation_tier"], "tier3_historical_verified")
                    self.assertEqual(finals[0]["close"], 101.5)
                finally:
                    await hub2.shutdown()

        asyncio.run(_run())

    def test_08_late_correction_and_duplicate_bar_suppression(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True
                    )
                )
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), stale_check_interval_sec=10.0)
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan = prov.bar_subs[0][2]
                    await chan.push(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 101, 99, 100.5, 50))
                    await chan.push(_FakeCandle("AMEX:SPY", base_ts + 120, 100.5, 102, 100, 101, 60))
                    # Exact duplicate of finalized bar -> suppressed (yield so coalescer doesn't merge with next push).
                    await chan.push(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 101, 99, 100.5, 50))
                    await asyncio.sleep(0.02)
                    # Modified OHLCV at already finalized timestamp -> late_correction (NOT finalized).
                    await chan.push(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 101.5, 99, 100.9, 55))

                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("event_kind") == "late_correction" for x in e),
                        timeout=3.0,
                    )
                    lates = [x for x in evs if x.get("event_kind") == "late_correction"]
                    self.assertEqual(len(lates), 1)
                    self.assertFalse(lates[0]["is_finalized"])
                    self.assertEqual(hub.get_status()["duplicate_bar_events"], 1)
                    self.assertEqual(hub.get_status()["late_correction_events"], 1)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_09_extended_session_calendar_aligned_polling(self) -> None:
        from live_manager import _next_poll_target_utc
        from market_calendar import get_market_calendar

        # Verify next poll target respects Black Friday early close & premarket boundaries.
        cal = get_market_calendar("XNYS")
        early_pre_end = dt.datetime(2025, 11, 28, 12, 0, 0, tzinfo=UTC)  # 07:00 ET (2s grace -> 12:00:02Z)
        nxt = _next_poll_target_utc(cal, early_pre_end, "1h", "extended")
        self.assertGreater(nxt, early_pre_end)
        self.assertEqual(nxt, dt.datetime(2025, 11, 28, 12, 0, 2, tzinfo=UTC))
        nxt_after = _next_poll_target_utc(cal, dt.datetime(2025, 11, 28, 12, 0, 3, tzinfo=UTC), "1h", "extended")
        self.assertEqual(nxt_after, dt.datetime(2025, 11, 28, 13, 0, 2, tzinfo=UTC))

        base_ts = int(dt.datetime(2025, 7, 2, 12, 0, 0, tzinfo=UTC).timestamp())

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                calls = {"n": 0}

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    calls["n"] += 1
                    self.assertEqual(kw["session_type"], "extended")
                    self.assertTrue(kw["drop_incomplete_last_bar"])
                    if calls["n"] == 1:
                        return _make_hist_result(ident, [(base_ts, 500, 501, 499, 500, 10)], session_type="extended", last_bar_complete=True)
                    if calls["n"] <= 3:
                        return _make_hist_result(ident, [(base_ts + 60, 500, 502, 499, 501, 20)], session_type="extended", last_bar_complete=None)
                    return _make_hist_result(ident, [(base_ts + 60, 500, 502, 499, 501.2, 22)], session_type="extended", last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    poll_interval_override_sec=0.01,
                    verify_retry_delays=(0.01, 0.01, 0.01),
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    info = await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m", session_type="extended")
                    self.assertEqual(info["live_transport"], "poll_historical")
                    self.assertEqual(len(prov.bar_subs), 0, "Extended session must NEVER open subscribe_bars")
                    evs = await _drain_events(s, lambda e: any(x.get("is_finalized") for x in e), timeout=3.0)
                    finals = [x for x in evs if x.get("is_finalized")]
                    self.assertEqual(len(finals), 1)
                    self.assertEqual(finals[0]["confirmation_tier"], "poll_historical_verified")
                    self.assertEqual(finals[0]["close"], 501.2)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_10_reconnect_buffered_replay_and_reconcile_overflow_recovery(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                bf_gate = asyncio.Event()
                bf_started = asyncio.Event()
                mode = {"overflow": False}

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    if mode["overflow"]:
                        if not bf_started.is_set():
                            bf_started.set()
                            await bf_gate.wait()
                            return _make_hist_result(
                                ident,
                                [(base_ts + 60, 100, 101, 99, 100.5, 10), (base_ts + 120, 100, 101, 99, 101.0, 10)],
                                last_bar_complete=True,
                            )
                        # Overflow follow-up full gap recovery returns bars 3..6 so zero finalized bars are lost.
                        return _make_hist_result(
                            ident,
                            [(base_ts + k * 60, 100, 120, 99, 100.0 + k, 10) for k in range(2, 7)],
                            last_bar_complete=True,
                        )
                    # Normal reconnect backfill returns up to base_ts + 120.
                    return _make_hist_result(
                        ident,
                        [(base_ts + 60, 100, 101, 99, 100.5, 10), (base_ts + 120, 100, 101, 99, 101.0, 10)],
                        last_bar_complete=True,
                    )

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    reconcile_buffer_maxlen=3,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 101, 99, 100.5))
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 120, 100, 101, 99, 101.0))

                    # Trigger overflow reconnect!
                    mode["overflow"] = True
                    chan0.trigger_eof()
                    await asyncio.wait_for(bf_started.wait(), timeout=3.0)
                    chan1 = prov.bar_subs[1][2]
                    # Flood 6 distinct valid bars into maxlen=3 reconcile_buffer during BACKFILLING.
                    for k in range(3, 9):
                        chan1.push_sync_callback_only(_FakeCandle("AMEX:SPY", base_ts + k * 60, 100, 120, 99, 100.0 + k))
                    bf_gate.set()

                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("code") == "RECONCILE_OVERFLOW" for x in e)
                        and any(x.get("timestamp") == base_ts + 7 * 60 and x.get("is_finalized") for x in e),
                        timeout=4.0,
                    )
                    self.assertTrue(any(x.get("code") == "RECONCILE_OVERFLOW" for x in evs))
                    finals = sorted({x["timestamp"] for x in evs if x.get("is_finalized")})
                    # Bars 1..7 must ALL be recovered with zero gaps!
                    for k in range(1, 8):
                        self.assertIn(base_ts + k * 60, finals)
                    self.assertTrue(any(x.get("timestamp") == base_ts + 60 and x.get("is_finalized") for x in evs))
                    self.assertEqual(sum(1 for x in evs if x.get("code") == "RECONCILE_OVERFLOW"), 1)
                    self.assertGreaterEqual(hub.get_status()["reconcile_overflow_count"], 1)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_11_forming_update_coalescing_preserves_closed_bars(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True
                    )
                )
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    pending_queue_maxlen=8,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan = prov.bar_subs[0][2]
                    # Flood 50 forming updates for same timestamp (far above pending_queue_maxlen=8).
                    for i in range(50):
                        chan.push_sync_callback_only(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 105, 99, 100.0 + i * 0.05))
                    # Next bar closes base_ts + 60 with latest close 102.45.
                    chan.push_sync_callback_only(_FakeCandle("AMEX:SPY", base_ts + 120, 102.45, 103, 102, 102.5))
                    evs = await _drain_events(s, lambda e: any(x.get("is_finalized") for x in e), timeout=3.0)
                    finals = [x for x in evs if x.get("is_finalized")]
                    self.assertEqual(len(finals), 1)
                    self.assertEqual(finals[0]["timestamp"], base_ts + 60)
                    self.assertAlmostEqual(finals[0]["close"], 100.0 + 49 * 0.05, places=6)
                    self.assertEqual(hub.get_status()["reconcile_overflow_count"], 0)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_12_idle_grace_reuse_and_expiry(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider()
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=0.18, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    self.assertEqual(len(prov.quote_subs), 1)
                    await hub.unsubscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    # Within grace window -> still alive!
                    await asyncio.sleep(0.06)
                    self.assertEqual(prov.quote_subs[0][1].stop_calls, 0)
                    # Resubscribe within grace -> reuses exact same upstream socket.
                    await hub.subscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    self.assertEqual(len(prov.quote_subs), 1)
                    # Unsubscribe and let grace expire -> stopped & released.
                    await hub.unsubscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    await asyncio.sleep(0.32)
                    self.assertEqual(prov.quote_subs[0][1].stop_calls, 1)
                    self.assertEqual(hub.get_status()["active_upstream_subscriptions"], 0)
                    self.assertEqual(prov.budget.snapshot()["in_use_total"], 0)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_13_slow_subscriber_isolation(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider()
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), subscriber_queue_maxlen=3, stale_check_interval_sec=10.0)
                await hub.start()
                slow = hub.register_subscriber(kind="ws")
                fast = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(slow.subscriber_id, ["AMEX:SPY"])
                    await hub.subscribe_quotes(fast.subscriber_id, ["AMEX:SPY"])
                    chan = prov.quote_subs[0][1]
                    for i in range(1, 21):
                        await chan.push(_FakeQuoteTick("AMEX:SPY", base_ts + i, 500.0 + i))
                        await asyncio.sleep(0)
                    evs = await _drain_events(fast, lambda e: any(x.get("price") == 520.0 for x in e), timeout=2.0)
                    self.assertTrue(any(x.get("price") == 520.0 for x in evs))
                    self.assertGreater(slow.dropped_slow_events, 0)
                    self.assertLessEqual(slow.queue.qsize(), 3)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_14_single_worker_lock_disable_flags_and_zero_sockets_before_demand(self) -> None:
        self.assertEqual(is_live_disabled({})[0], False)
        self.assertEqual(is_live_disabled({"QUANT_DISABLE_LIVE": "1"})[0], True)
        self.assertEqual(is_live_disabled({"QUANT_DISABLE_LIVE_TRADING": "true"})[0], True)

        with tempfile.TemporaryDirectory() as td:
            lock_p = Path(td) / "locks" / "live_owner.lock"
            l1 = LiveOwnerLock(lock_p)
            l2 = LiveOwnerLock(lock_p)
            l1.acquire()
            try:
                with self.assertRaises(LiveWorkerLockConflictError):
                    l2.acquire()
                # Subprocess check verifies cross-process flock conflict.
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-c",
                        (
                            f"import sys; sys.path.insert(0, {str(BACKEND_DIR)!r}); "
                            f"from live_manager import LiveOwnerLock, LiveWorkerLockConflictError; "
                            f"lk = LiveOwnerLock({str(lock_p)!r}); "
                            "lk.acquire()"
                        ),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("LiveWorkerLockConflictError", proc.stderr)
            finally:
                l1.release()
            l2.acquire()
            l2.release()

        # Zero upstream sockets opened on start() before demand.
        async def _run_zero() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider()
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td))
                await hub.start()
                self.assertEqual(len(prov.quote_subs), 0)
                self.assertEqual(len(prov.bar_subs), 0)
                self.assertEqual(hub.get_status()["active_upstream_subscriptions"], 0)
                await hub.shutdown()

        asyncio.run(_run_zero())

    def test_15_fastapi_ws_sse_status_phase6_reservation_and_budget_isolation(self) -> None:
        base_ts = 1_750_000_000
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            prov = _FakeLiveProvider(
                max_connections=4,
                hist_fn=lambda ident, kw: _make_hist_result(
                    ident, [(base_ts, 500, 501, 499, 500, 100)], last_bar_complete=True
                ),
            )
            fastapi_app = web_app.create_app(
                db_path=tdp / "runs.db",
                cache_root=tdp / "tv_cache",
                live_provider=prov,
                live_lock_path=tdp / "locks" / "live_owner.lock",
                live_kwargs={"idle_grace_sec": 0.05, "stale_check_interval_sec": 10.0},
            )
            with TestClient(fastapi_app) as client:
                # Zero upstream sockets before demand + /api/health flag.
                self.assertTrue(client.get("/api/health").json()["live_enabled"])
                st0 = client.get("/api/live/status").json()
                self.assertEqual(st0["active_upstream_subscriptions"], 0)
                self.assertTrue(st0["worker_lock"]["acquired"])

                # WebSocket multiplexing, errors, unknown paper session, quote & bar delivery.
                with client.websocket_connect("/api/live/ws") as ws:
                    ws.send_text("{bad json")
                    self.assertEqual(ws.receive_json()["code"], "INVALID_JSON")

                    ws.send_json({"action": "subscribe_paper", "session_id": "p1"})
                    self.assertEqual(ws.receive_json()["code"], "PAPER_NOT_FOUND")

                    ws.send_json({"action": "subscribe_bars", "symbol": "AMEX:SPY", "interval": "3h"})
                    self.assertEqual(ws.receive_json()["code"], "VALIDATION_ERROR")

                    ws.send_json({"action": "subscribe_quotes", "symbols": ["AMBIG"]})
                    amb = ws.receive_json()
                    self.assertEqual(amb["code"], "AMBIGUOUS_SYMBOL")
                    self.assertGreaterEqual(len(amb["candidates"]), 2)

                    ws.send_json({"action": "subscribe_quotes", "symbols": ["AMEX:SPY"]})
                    self.assertEqual(ws.receive_json()["symbols"], ["AMEX:SPY"])
                    ws.send_json({"action": "subscribe_bars", "symbol": "AMEX:SPY", "interval": "1m"})
                    sub_b = ws.receive_json()
                    self.assertEqual(sub_b["live_transport"], "ws_stream")

                    # Check ConnectionBudget reserved 2 stream slots out of max_stream_slots=3 (1 reserved for historical!).
                    bsnap = prov.budget.snapshot()
                    self.assertEqual(bsnap["in_use_by_category"]["stream"], 2)

                    # Push a quote and ping.
                    prov.quote_subs[0][1].push_sync_callback_only(_FakeQuoteTick("AMEX:SPY", base_ts + 5, 515.25))
                    got_q = ws.receive_json()
                    self.assertEqual(got_q["type"], "quote")
                    self.assertEqual(got_q["price"], 515.25)

                    ws.send_json({"action": "ping"})
                    self.assertEqual(ws.receive_json()["type"], "pong")

                    ws.send_json({"action": "unsubscribe_quotes", "symbols": ["AMEX:SPY"]})
                    self.assertEqual(ws.receive_json()["symbols"], ["AMEX:SPY"])

                # Verify SSE invalid symbol returns 422 cleanly.
                self.assertEqual(client.get("/api/live/quotes/events?symbols=../etc").status_code, 422)
                self.assertEqual(client.get("/api/live/quotes/events?symbols=AMBIG").status_code, 422)

                # Verify SSE streams real quotes over GET /api/live/quotes/events.
                async def _test_sse() -> None:
                    lm = fastapi_app.state.live_manager
                    sub_sse = lm.register_subscriber(kind="sse")
                    try:
                        await lm.subscribe_quotes(sub_sse.subscriber_id, ["NASDAQ:AAPL"])
                        prov.quote_subs[-1][1].push_sync_callback_only(_FakeQuoteTick("NASDAQ:AAPL", base_ts + 9, 211.5))
                        evs = await _drain_events(sub_sse, lambda e: any(x.get("price") == 211.5 for x in e), timeout=2.0)
                        self.assertTrue(any(x.get("price") == 211.5 for x in evs))
                    finally:
                        await lm.unsubscribe_all(sub_sse.subscriber_id)

                asyncio.run(_test_sse())

            # After lifespan exit, zero stream slots held.
            self.assertEqual(prov.budget.snapshot()["in_use_total"], 0)

    def test_16_provider_stream_bridge_lease_release_on_failure(self) -> None:
        """TradingViewProvider.async_subscribe_* releases ConnectionBudget lease on setup error."""
        class _FailMod:
            class DataServer:
                ProData = "prodata"
                Data = "data"
                WidgetData = "widgetdata"
                MobileData = "mobile-data"
            class Interval:
                OneMinute = "1"
                FiveMinutes = "5"
                FifteenMinutes = "15"
                OneHour = "60"
                FourHours = "240"
                OneDay = "1D"
                OneWeek = "1W"
            class AuthenticationError(Exception): pass
            class RateLimitError(Exception): pass
            class SymbolNotFoundError(Exception): pass
            class TimeoutError(Exception): pass
            class ConnectionError(Exception): pass
            class ProtocolError(Exception): pass
            class IncompleteHistoryError(Exception): pass
            class TradingViewError(Exception): pass

        class _FailClient:
            def __init__(self, **_kw: Any) -> None: pass
            async def subscribe_bars(self, syms: Any, **_kw: Any) -> Any:
                assert len(syms) == 1
                raise _FailMod.ConnectionError("boom")

        async def _run() -> None:
            budget = ConnectionBudget(max_connections=2)
            prov = TradingViewProvider(
                ProviderConfig(data_server="prodata", max_outer_retries=1),
                resolver=_FakeLiveResolver(),
                budget=budget,
                tv_module=_FailMod,
                client_factory=_FailClient,
            )
            with self.assertRaises(ProviderConnectionError):
                await prov.async_subscribe_bars("AMEX:SPY", interval="1m", callback=lambda _c: None)
            self.assertEqual(budget.snapshot()["in_use_total"], 0)

        asyncio.run(_run())

    def test_17_sse_http_endpoint_streams_and_cleans_up(self) -> None:
        """Full HTTP streaming check for GET /api/live/quotes/events over live local Uvicorn."""
        import socket
        import threading
        import time
        import urllib.request
        import uvicorn

        base_ts = 1_750_000_000
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)

            def _on_q(_sym: str, sub: _FakeChannelSub, _cb: Any) -> None:
                sub.push_sync_callback_only(_FakeQuoteTick("AMEX:SPY", base_ts, 505.75))

            prov = _FakeLiveProvider(on_quote_sub=_on_q)
            fastapi_app = web_app.create_app(
                db_path=tdp / "runs.db",
                cache_root=tdp / "tv_cache",
                live_provider=prov,
                live_lock_path=tdp / "locks" / "live_owner.lock",
                live_kwargs={"idle_grace_sec": 0.05, "stale_check_interval_sec": 10.0},
            )
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind(("127.0.0.1", 0))
                port = int(s.getsockname()[1])
            server = uvicorn.Server(uvicorn.Config(fastapi_app, host="127.0.0.1", port=port, log_level="warning"))
            th = threading.Thread(target=server.run, daemon=True)
            th.start()
            try:
                for _ in range(50):
                    if server.started:
                        break
                    time.sleep(0.05)
                lines: list[str] = []
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/live/quotes/events?symbols=AMEX:SPY", timeout=5.0) as resp:
                    self.assertEqual(resp.status, 200)
                    for raw_line in resp:
                        line = raw_line.decode("utf-8", errors="replace").strip()
                        lines.append(line)
                        if "505.75" in line:
                            break
                joined = "\n".join(lines)
                self.assertIn("event: subscribed", joined)
                self.assertIn("event: quote", joined)
                self.assertIn("505.75", joined)
                for _ in range(30):
                    st = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/api/live/status", timeout=3.0).read().decode("utf-8"))
                    if st["active_sse_clients"] == 0 and st["active_upstream_subscriptions"] == 0:
                        break
                    time.sleep(0.05)
                self.assertEqual(st["active_sse_clients"], 0)
                self.assertEqual(st["active_upstream_subscriptions"], 0)
            finally:
                server.should_exit = True
                th.join(timeout=5)

    def test_18_disable_env_returns_503_sse_and_1008_ws(self) -> None:
        from starlette.websockets import WebSocketDisconnect
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            prov = _FakeLiveProvider()
            fastapi_app = web_app.create_app(
                db_path=tdp / "runs.db",
                cache_root=tdp / "tv_cache",
                live_provider=prov,
                live_lock_path=tdp / "locks" / "live_owner.lock",
                live_kwargs={"live_disabled": True},
            )
            with TestClient(fastapi_app) as client:
                self.assertEqual(client.get("/api/live/quotes/events?symbols=AMEX:SPY").status_code, 503)
                with client.websocket_connect("/api/live/ws") as ws:
                    err = ws.receive_json()
                    self.assertEqual(err["code"], "LIVE_DISABLED")
                    with self.assertRaises(WebSocketDisconnect):
                        ws.receive_text()

    def test_19_sync_bootstrap_callback_during_subscribe_bars_setup(self) -> None:
        cutoff = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                def _on_bar(_sym: str, _iv: str, sub: _FakeChannelSub, _cb: Any) -> None:
                    # Emit 5 snapshot bars synchronously before async_subscribe_bars returns.
                    for k in range(5):
                        ts = cutoff - (4 - k) * 60
                        sub.push_sync_callback_only(_FakeCandle("AMEX:SPY", ts, 500, 501, 499, 500.5))

                prov = _FakeLiveProvider(
                    on_bar_sub=_on_bar,
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(cutoff, 500, 501, 499, 500.5, 10)], last_bar_complete=True
                    ),
                )
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), stale_check_interval_sec=10.0)
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    evs = await _drain_events(s, lambda e: len(e) >= 5, timeout=2.0)
                    self.assertEqual(len(evs), 5)
                    self.assertTrue(all(e.get("event_kind") == "bootstrap" and not e.get("is_finalized") for e in evs))
                    self.assertEqual(hub.get_status()["late_correction_events"], 0)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_20_initial_bootstrap_prefetch_failure_retries_without_false_finalized(self) -> None:
        cutoff = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                calls = {"n": 0}

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    calls["n"] += 1
                    if calls["n"] == 1:
                        raise ProviderConnectionError("transient bootstrap failure")
                    rows = [(cutoff - (4 - k) * 60, 500, 501, 499, 500 + k * 0.1, 10) for k in range(5)]
                    return _make_hist_result(ident, rows, last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    backoff_base_sec=0.01,
                    backoff_jitter_sec=0.0,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    for _ in range(50):
                        if prov.bar_subs:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(len(prov.bar_subs), 1)
                    chan = prov.bar_subs[0][2]
                    # Push the historical cutoff bar; it must classify as bootstrap, not finalized/late_correction.
                    await chan.push(_FakeCandle("AMEX:SPY", cutoff, 500, 501, 499, 500.4))
                    evs = await _drain_events(s, lambda e: any(x.get("type") == "bar" for x in e), timeout=2.0)
                    bar_evs = [x for x in evs if x.get("type") == "bar"]
                    self.assertEqual(len(bar_evs), 1)
                    self.assertEqual(bar_evs[0]["event_kind"], "bootstrap")
                    self.assertFalse(bar_evs[0]["is_finalized"])
                    self.assertFalse(any(x.get("is_finalized") for x in bar_evs))
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_21_reconnect_snapshot_burst_no_false_overflow_or_late_correction(self) -> None:
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                bf_gate = asyncio.Event()
                bf_started = asyncio.Event()
                mode = {"reconnect": False}

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    if mode["reconnect"] and not bf_started.is_set():
                        bf_started.set()
                        await bf_gate.wait()
                    return _make_hist_result(
                        ident,
                        [(base_ts + 60, 100, 101, 99, 100.5, 10)],
                        last_bar_complete=True,
                    )

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    reconcile_buffer_maxlen=3,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 101, 99, 100.5))
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 120, 100, 101, 99, 101.0))

                    mode["reconnect"] = True
                    chan0.trigger_eof()
                    await asyncio.wait_for(bf_started.wait(), timeout=3.0)
                    chan1 = prov.bar_subs[1][2]
                    # 100 snapshot bars <= last_finalized_bar_ts (base_ts + 60) during BACKFILLING.
                    for k in range(100):
                        ts = base_ts + 60 - (99 - k) * 60
                        chan1.push_sync_callback_only(_FakeCandle("AMEX:SPY", ts, 100, 101, 99, 100.5))
                    bf_gate.set()
                    await asyncio.sleep(0.05)

                    # Late snapshot bar <= cutoff after backfill must classify as bootstrap (not late_correction).
                    await chan1.push(_FakeCandle("AMEX:SPY", base_ts - 60, 100, 101, 99, 100.0))
                    # Next two live bars transition BOOTSTRAPPING -> STREAMING and finalize cleanly.
                    await chan1.push(_FakeCandle("AMEX:SPY", base_ts + 120, 100, 102, 99, 101.2))
                    await chan1.push(_FakeCandle("AMEX:SPY", base_ts + 180, 101, 103, 100, 102.0))

                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("timestamp") == base_ts + 120 and x.get("is_finalized") for x in e),
                        timeout=3.0,
                    )
                    st = hub.get_status()
                    self.assertEqual(st["reconcile_overflow_count"], 0)
                    self.assertEqual(st["late_correction_events"], 0)
                    self.assertTrue(any(x.get("timestamp") == base_ts - 60 and x.get("event_kind") == "bootstrap" for x in evs))
                    self.assertTrue(any(x.get("timestamp") == base_ts + 120 and x.get("is_finalized") for x in evs))
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_22_extended_poll_survives_idle_grace_and_reports_grace_state(self) -> None:
        base_ts = int(dt.datetime(2025, 7, 2, 12, 0, 0, tzinfo=UTC).timestamp())

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                state = {"new_bar": False}

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if not state["new_bar"]:
                        return _make_hist_result(ident, [(base_ts, 500, 501, 499, 500, 10)], session_type="extended", last_bar_complete=True)
                    return _make_hist_result(ident, [(base_ts + 60, 500, 502, 499, 501.5, 20)], session_type="extended", last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    idle_grace_sec=0.5,
                    poll_interval_override_sec=0.04,
                )
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m", session_type="extended")
                    calls_after_boot = len(prov.hist_calls)
                    await hub.unsubscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m", session_type="extended")
                    st_grace = hub.get_status()["bar_streams"][0]
                    self.assertEqual(st_grace["state"], "GRACE_IDLE")
                    self.assertTrue(st_grace["idle_grace_active"])

                    # Wait past >2 poll cycles while idle: task stays alive and does not poll or re-bootstrap.
                    await asyncio.sleep(0.14)
                    self.assertEqual(len(prov.hist_calls), calls_after_boot)

                    # Re-attach within grace window: restores POLL_STREAMING without re-bootstrapping.
                    info = await hub.subscribe_bars(s2.subscriber_id, "AMEX:SPY", interval="1m", session_type="extended")
                    self.assertEqual(info["state"], "POLL_STREAMING")
                    self.assertEqual(len(prov.hist_calls), calls_after_boot)

                    state["new_bar"] = True
                    evs = await _drain_events(s2, lambda e: any(x.get("is_finalized") for x in e), timeout=3.0)
                    finals = [x for x in evs if x.get("is_finalized")]
                    self.assertEqual(len(finals), 1)
                    self.assertEqual(finals[0]["timestamp"], base_ts + 60)
                    self.assertEqual(finals[0]["close"], 501.5)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_23_lock_path_symlink_rejected_in_env_and_factory(self) -> None:
        """Both QUANT_LIVE_LOCK_PATH and create_app(live_lock_path=...) reject symlink targets intact."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            sentinel = tdp / "important.txt"
            sentinel.write_text("DO_NOT_TRUNCATE", encoding="utf-8")
            link_env = tdp / "env_live.lock"
            link_arg = tdp / "arg_live.lock"
            os.symlink(sentinel, link_env)
            os.symlink(sentinel, link_arg)

            # A. create_app(live_lock_path=symlink)
            prov = _FakeLiveProvider()
            app_arg = web_app.create_app(
                db_path=tdp / "arg.db",
                cache_root=tdp / "arg_cache",
                live_provider=prov,
                live_lock_path=link_arg,
            )
            with self.assertRaises(LiveWorkerLockConflictError):
                with TestClient(app_arg):
                    pass
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "DO_NOT_TRUNCATE")

            # B. _resolve_default_live_lock_path() with QUANT_LIVE_LOCK_PATH=symlink
            old_val = os.environ.get("QUANT_LIVE_LOCK_PATH")
            os.environ["QUANT_LIVE_LOCK_PATH"] = str(link_env)
            try:
                resolved = web_app._resolve_default_live_lock_path()
                self.assertTrue(resolved.is_symlink(), f"Expected symlink preserved, got {resolved}")
                with self.assertRaises(LiveWorkerLockConflictError):
                    LiveOwnerLock(resolved).acquire()
            finally:
                if old_val is None:
                    os.environ.pop("QUANT_LIVE_LOCK_PATH", None)
                else:
                    os.environ["QUANT_LIVE_LOCK_PATH"] = old_val
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "DO_NOT_TRUNCATE")

    def test_24_verify_retry_superseded_by_tier1_restores_watchdog(self) -> None:
        """Tier 1 arrival cancelling VERIFY_RETRY restores STREAMING so stall watchdog still fires."""
        bar_ts = int(dt.datetime(2025, 7, 2, 15, 0, 0, tzinfo=UTC).timestamp())
        prev_ts = bar_ts - 60

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                mono = {"t": 100.0}
                clock = {"now": dt.datetime(2025, 7, 2, 15, 2, 0, tzinfo=UTC)}
                verify_started = asyncio.Event()
                verify_gate = asyncio.Event()

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if len(prov.hist_calls) == 1:
                        return _make_hist_result(ident, [(prev_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    verify_started.set()
                    await verify_gate.wait()
                    return _make_hist_result(ident, [(bar_ts, 100, 102, 99, 101, 20)], last_bar_complete=None)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    confirm_grace_sec=0.0,
                    verify_retry_delays=(0.5, 0.5),
                    stale_threshold_sec=0.2,
                    stale_check_interval_sec=0.03,
                    backoff_base_sec=0.01,
                    backoff_jitter_sec=0.0,
                    clock_fn=lambda: clock["now"],
                    mono_fn=lambda: mono["t"],
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan = prov.bar_subs[0][2]
                    await chan.push(_FakeCandle("AMEX:SPY", bar_ts, 100, 102, 99, 101))
                    await asyncio.wait_for(verify_started.wait(), timeout=2.0)
                    self.assertEqual(hub.get_status()["bar_streams"][0]["state"], "VERIFY_RETRY")

                    # Next bar (15:02:00Z, still forming at clock=15:02:00Z) arrives while verification is paused in VERIFY_RETRY.
                    await chan.push(_FakeCandle("AMEX:SPY", bar_ts + 120, 101, 103, 100, 102))
                    evs = await _drain_events(s, lambda e: any(x.get("is_finalized") for x in e), timeout=2.0)
                    self.assertTrue(any(x.get("timestamp") == bar_ts and x.get("is_finalized") for x in evs))
                    self.assertEqual(hub.get_status()["bar_streams"][0]["state"], "STREAMING")

                    # Advance monotonic clock past stale_threshold -> watchdog must reconnect.
                    mono["t"] += 100.0
                    for _ in range(40):
                        if hub.get_status()["reconnect_count"] >= 1:
                            break
                        await asyncio.sleep(0.02)
                    self.assertGreaterEqual(hub.get_status()["reconnect_count"], 1)
                finally:
                    verify_gate.set()
                    await hub.shutdown()

        asyncio.run(_run())

    def test_25_eof_during_idle_grace_cleans_handle_and_resubscribe_reconnects(self) -> None:
        """EOF during 15s grace immediately releases lease so resubscribers get a fresh socket."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(base_ts, 500, 501, 499, 500, 10)], last_bar_complete=True
                    )
                )
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=5.0, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    # Quote EOF during grace
                    await hub.subscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    await hub.unsubscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    prov.quote_subs[0][1].trigger_eof()
                    for _ in range(40):
                        if prov.budget.snapshot()["in_use_total"] == 0:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(prov.budget.snapshot()["in_use_total"], 0)
                    await hub.subscribe_quotes(s2.subscriber_id, ["AMEX:SPY"])
                    self.assertEqual(len(prov.quote_subs), 2)
                    await prov.quote_subs[1][1].push(_FakeQuoteTick("AMEX:SPY", base_ts + 1, 515.0))
                    evs_q = await _drain_events(s2, lambda e: any(x.get("price") == 515.0 for x in e), timeout=2.0)
                    self.assertTrue(any(x.get("price") == 515.0 for x in evs_q))

                    # Bar EOF during grace
                    await hub.subscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m")
                    await hub.unsubscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m")
                    prov.bar_subs[0][2].trigger_eof()
                    for _ in range(40):
                        if hub.get_status()["active_upstream_subscriptions"] == 1:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(hub.get_status()["active_upstream_subscriptions"], 1)
                    await hub.subscribe_bars(s2.subscriber_id, "AMEX:SPY", interval="1m")
                    self.assertEqual(len(prov.bar_subs), 2)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_26_extended_poll_bootstrap_failure_bounded_retries_and_gap_recovery(self) -> None:
        """Extended poll guards bootstrap failure, retries on verify_retry_delays, and recovers 7 missed 1m bars."""
        # A. Bootstrap failure must NOT emit stale historical bars as finalized.
        base_ts = int(dt.datetime(2025, 7, 2, 12, 0, 0, tzinfo=UTC).timestamp())

        async def _run_boot_fail() -> None:
            with tempfile.TemporaryDirectory() as td:
                calls = {"n": 0}

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    calls["n"] += 1
                    if calls["n"] == 1:
                        raise ProviderConnectionError("boot failed")
                    if calls["n"] == 2:
                        rows = [(base_ts - (4 - k) * 60, 500, 501, 499, 500 + k * 0.1, 10) for k in range(5)]
                        return _make_hist_result(ident, rows, session_type="extended", last_bar_complete=True)
                    # Subsequent poll after 7 missed 1m boundaries must request start_utc from last finalized bar.
                    self.assertIn("start_utc", kw)
                    self.assertEqual(int(kw["start_utc"].timestamp()), base_ts)
                    rows = [(base_ts + k * 60, 500, 502, 499, 501 + k * 0.1, 15) for k in range(0, 8)]
                    return _make_hist_result(ident, rows, session_type="extended", last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    poll_interval_override_sec=0.02,
                    verify_retry_delays=(0.01, 0.01),
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m", session_type="extended")
                    evs = await _drain_events(
                        s,
                        lambda e: sum(1 for x in e if x.get("is_finalized")) >= 7,
                        timeout=3.0,
                    )
                    finals = [x["timestamp"] for x in evs if x.get("is_finalized")]
                    self.assertEqual(finals, [base_ts + k * 60 for k in range(1, 8)])
                finally:
                    await hub.shutdown()

        # B. Real calendar postmarket 19:00 ET bar retries via verify_retry_delays (not overnight).
        async def _run_real_calendar_retries() -> None:
            with tempfile.TemporaryDirectory() as td:
                recorded_sleeps: list[float] = []
                # 2025-07-02 23:00:00Z = 19:00 ET (1h postmarket boundary).
                pm_ts = int(dt.datetime(2025, 7, 2, 23, 0, 0, tzinfo=UTC).timestamp())
                clock_now = dt.datetime(2025, 7, 2, 23, 59, 59, tzinfo=UTC)
                calls = {"n": 0}

                async def _fake_sleep(secs: float) -> None:
                    recorded_sleeps.append(secs)
                    await asyncio.sleep(0.001)

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    calls["n"] += 1
                    if calls["n"] == 1:
                        return _make_hist_result(ident, [(pm_ts - 3600, 500, 501, 499, 500, 10)], interval="1h", session_type="postmarket", last_bar_complete=True)
                    # Return BOTH an older confirmed bar (pm_ts - 1800) AND newest pm_ts with last_bar_complete=None.
                    # Advancing last_finalized_bar_ts to pm_ts - 1800 must NOT suppress bounded retries on pm_ts.
                    return _make_hist_result(
                        ident,
                        [
                            (pm_ts - 1800, 500, 501.5, 499.5, 500.5, 12),
                            (pm_ts, 500, 502, 499, 501, 15),
                        ],
                        interval="1h",
                        session_type="postmarket",
                        last_bar_complete=None,
                    )

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    verify_retry_delays=(5.0, 15.0, 30.0),
                    clock_fn=lambda: clock_now,
                    sleep_async=_fake_sleep,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1h", session_type="postmarket")
                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("code") == "UNCONFIRMED_BAR_SKIPPED" for x in e),
                        timeout=3.0,
                    )
                    self.assertTrue(any(x.get("is_finalized") and x.get("timestamp") == pm_ts - 1800 for x in evs))
                    self.assertTrue(any(x.get("code") == "UNCONFIRMED_BAR_SKIPPED" and x.get("timestamp") == pm_ts for x in evs))
                    self.assertIn(5.0, recorded_sleeps)
                    self.assertIn(15.0, recorded_sleeps)
                    self.assertIn(30.0, recorded_sleeps)
                finally:
                    await hub.shutdown()

        asyncio.run(_run_boot_fail())
        asyncio.run(_run_real_calendar_retries())

    def test_27_surviving_forming_bar_timer_restored_after_reconnect(self) -> None:
        """Unchanged reconnect snapshot with no later candle still verifies surviving forming bar."""
        bar_ts = int(dt.datetime(2025, 7, 2, 19, 59, 0, tzinfo=UTC).timestamp())
        prev_ts = bar_ts - 60

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                clock = {"now": dt.datetime(2025, 7, 2, 19, 59, 10, tzinfo=UTC)}
                state = {"after_reconnect": False}

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if not state["after_reconnect"]:
                        return _make_hist_result(ident, [(prev_ts, 500, 501, 499, 500, 10)], last_bar_complete=True)
                    # First reconnect backfill only knows prev_ts; subsequent Tier 3 verify confirms bar_ts!
                    if kw.get("n_bars") == 5:
                        return _make_hist_result(ident, [(bar_ts, 500, 502, 499, 501.25, 20)], last_bar_complete=True)
                    return _make_hist_result(ident, [(prev_ts, 500, 501, 499, 500, 10)], last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    confirm_grace_sec=0.0,
                    verify_retry_delays=(0.01, 0.01),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    clock_fn=lambda: clock["now"],
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    await chan0.push(_FakeCandle("AMEX:SPY", bar_ts, 500, 502, 499, 501.0))
                    # Wait for forming event so current_forming_bar is set.
                    await _drain_events(s, lambda e: any(x.get("event_kind") == "forming" for x in e), timeout=2.0)

                    # Disconnect and reconnect past bar close with unchanged snapshot.
                    state["after_reconnect"] = True
                    clock["now"] = dt.datetime(2025, 7, 2, 20, 0, 5, tzinfo=UTC)
                    chan0.trigger_eof()
                    for _ in range(50):
                        if len(prov.bar_subs) >= 2:
                            break
                        await asyncio.sleep(0.01)
                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("is_finalized") and x.get("timestamp") == bar_ts for x in e),
                        timeout=3.0,
                    )
                    finals = [x for x in evs if x.get("is_finalized") and x.get("timestamp") == bar_ts]
                    self.assertEqual(len(finals), 1)
                    self.assertEqual(finals[0]["confirmation_tier"], "tier3_historical_verified")
                    self.assertEqual(finals[0]["close"], 501.25)
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_28_repeated_overflow_exhaustion_and_reconcile_buffer_coalescing(self) -> None:
        """Repeated >3 overflowing backfill passes keep recovering; single-bar burst coalesces."""
        base_ts = 1_750_000_000

        async def _run_repeated_overflow() -> None:
            with tempfile.TemporaryDirectory() as td:
                bf_calls = {"n": 0}
                bf_events = [asyncio.Event() for _ in range(4)]
                bf_gates = [asyncio.Event() for _ in range(4)]

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    idx = bf_calls["n"]
                    bf_calls["n"] += 1
                    if idx < 4:
                        bf_events[idx].set()
                        await bf_gates[idx].wait()
                        if idx < 3:
                            return _make_hist_result(ident, [(base_ts + 60, 100, 101, 99, 100.5, 10)], last_bar_complete=True)
                    # 4th pass (on follow-up reconnect) recovers bars 1..5 cleanly!
                    return _make_hist_result(
                        ident,
                        [(base_ts + k * 60, 100, 120, 99, 100.0 + k, 10) for k in range(1, 6)],
                        last_bar_complete=True,
                    )

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    reconcile_buffer_maxlen=2,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 101, 99, 100.5))
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 120, 100, 101, 99, 101.0))

                    # Trigger reconnect; overflow all 3 passes on chan1.
                    chan0.trigger_eof()
                    for pass_idx in range(3):
                        await asyncio.wait_for(bf_events[pass_idx].wait(), timeout=3.0)
                        chan_cur = prov.bar_subs[-1][2]
                        for k in range(2, 6):
                            chan_cur.push_sync_callback_only(_FakeCandle("AMEX:SPY", base_ts + k * 60, 100, 120, 99, 100.0 + k))
                        bf_gates[pass_idx].set()

                    # Hub must NOT resume normal replay after 3rd overflow; it must open chan2 and run pass 4.
                    await asyncio.wait_for(bf_events[3].wait(), timeout=3.0)
                    self.assertGreaterEqual(len(prov.bar_subs), 3)
                    bf_gates[3].set()

                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("timestamp") == base_ts + 5 * 60 and x.get("is_finalized") for x in e),
                        timeout=3.0,
                    )
                    finals = sorted({x["timestamp"] for x in evs if x.get("is_finalized")})
                    for k in range(1, 6):
                        self.assertIn(base_ts + k * 60, finals)
                finally:
                    for g in bf_gates:
                        g.set()
                    await hub.shutdown()

        async def _run_reconcile_coalesce() -> None:
            with tempfile.TemporaryDirectory() as td:
                bf_started = asyncio.Event()
                bf_gate = asyncio.Event()
                mode = {"reconnect": False}

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    if mode["reconnect"] and not bf_started.is_set():
                        bf_started.set()
                        await bf_gate.wait()
                    return _make_hist_result(ident, [(base_ts + 60, 100, 101, 99, 100.5, 10)], last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    reconcile_buffer_maxlen=2,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 60, 100, 101, 99, 100.5))
                    await chan0.push(_FakeCandle("AMEX:SPY", base_ts + 120, 100, 101, 99, 101.0))

                    mode["reconnect"] = True
                    chan0.trigger_eof()
                    await asyncio.wait_for(bf_started.wait(), timeout=3.0)
                    chan1 = prov.bar_subs[1][2]
                    # 20 forming ticks on ONE timestamp into maxlen=2 must coalesce -> zero overflow!
                    for i in range(20):
                        chan1.push_sync_callback_only(_FakeCandle("AMEX:SPY", base_ts + 120, 100, 105, 99, 100.0 + i * 0.1))
                    bf_gate.set()
                    await asyncio.sleep(0.05)
                    self.assertEqual(hub.get_status()["reconcile_overflow_count"], 0)
                finally:
                    bf_gate.set()
                    await hub.shutdown()

        asyncio.run(_run_repeated_overflow())
        asyncio.run(_run_reconcile_coalesce())

    def test_29_out_of_order_quote_rejected_without_clearing_staleness(self) -> None:
        """Older quote timestamp T-60 cannot replace newer T or clear is_stale; same-ts updates allowed."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                mono = {"t": 100.0}
                clock = {"now": dt.datetime(2025, 7, 2, 15, 0, 0, tzinfo=UTC)}
                prov = _FakeLiveProvider()
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    stale_threshold_sec=0.2,
                    stale_check_interval_sec=0.04,
                    backoff_base_sec=10.0,
                    clock_fn=lambda: clock["now"],
                    mono_fn=lambda: mono["t"],
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(s.subscriber_id, ["AMEX:SPY"])
                    chan = prov.quote_subs[0][1]
                    await chan.push(_FakeQuoteTick("AMEX:SPY", base_ts, 510.0))
                    # Distinct update at SAME timestamp T is accepted.
                    await chan.push(_FakeQuoteTick("AMEX:SPY", base_ts, 510.5))
                    evs = await _drain_events(s, lambda e: any(x.get("price") == 510.5 for x in e), timeout=2.0)
                    self.assertTrue(any(x.get("price") == 510.5 for x in evs))

                    # Become stale during open market.
                    mono["t"] += 10.0
                    await _drain_events(
                        s,
                        lambda e: any(x.get("type") == "stream_status" and x.get("state") == "stale" for x in e),
                        timeout=2.0,
                    )
                    # Deliver older quote T-60 directly into entry -> must be rejected without clearing stale!
                    entry = hub._quote_entries["AMEX:SPY"]
                    before_invalid = entry.invalid_events
                    hub._process_quote_raw(
                        entry,
                        {"symbol": "AMEX:SPY", "timestamp": base_ts - 60, "price": 499.0},
                    )
                    self.assertEqual(entry.invalid_events, before_invalid + 1)
                    self.assertTrue(entry.is_stale)
                    self.assertEqual(entry.last_quote_event["price"], 510.5)
                    self.assertTrue(entry.last_quote_event["is_stale"])
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_30_provider_orphan_cleanup_future_stop_fallback_and_refresh(self) -> None:
        """Covers already-done cancel race, PyO3 Future stop(), ProData->Data fallback, cookie refresh, 3h reject."""
        class _FakeMod:
            class DataServer:
                ProData = "prodata"
                Data = "data"
                WidgetData = "widgetdata"
                MobileData = "mobile-data"
            class Interval:
                OneMinute = "1"
                FiveMinutes = "5"
                FifteenMinutes = "15"
                OneHour = "60"
                FourHours = "240"
                OneDay = "1D"
                OneWeek = "1W"
            class AuthenticationError(Exception): pass
            class RateLimitError(Exception): pass
            class SymbolNotFoundError(Exception): pass
            class TimeoutError(Exception): pass
            class ConnectionError(Exception): pass
            class ProtocolError(Exception): pass
            class IncompleteHistoryError(Exception): pass
            class TradingViewError(Exception): pass

        # A. Already-completed op_task on cancel still stops subscription before releasing lease.
        async def _run_already_done_cancel() -> None:
            from tv_provider import _attach_orphan_stream_cleanup
            budget = ConnectionBudget(max_connections=2)
            lease = await budget.async_acquire_slots(1, category="stream", timeout=2.0)
            stopped = {"ok": False}

            class _Sub:
                def stop(self):
                    fut = asyncio.get_running_loop().create_future()
                    async def _finish():
                        await asyncio.sleep(0.01)
                        stopped["ok"] = True
                        fut.set_result(None)
                    asyncio.create_task(_finish())
                    return fut

            done_fut = asyncio.get_running_loop().create_future()
            done_fut.set_result(_Sub())
            _attach_orphan_stream_cleanup(done_fut, lease)
            self.assertEqual(budget.snapshot()["in_use_total"], 1, "Lease must stay held until Future stop finishes")
            await asyncio.sleep(0.05)
            self.assertTrue(stopped["ok"])
            self.assertEqual(budget.snapshot()["in_use_total"], 0)

        # B. Late-completing op_task whose Future stop() raises releases lease cleanly without unretrieved error.
        async def _run_late_future_error() -> None:
            from tv_provider import _attach_orphan_stream_cleanup
            budget = ConnectionBudget(max_connections=2)
            lease = await budget.async_acquire_slots(1, category="stream", timeout=2.0)

            class _ErrSub:
                def stop(self):
                    fut = asyncio.get_running_loop().create_future()
                    fut.set_exception(RuntimeError("stop boom"))
                    return fut

            pending = asyncio.get_running_loop().create_future()
            _attach_orphan_stream_cleanup(pending, lease)
            pending.set_result(_ErrSub())
            await asyncio.sleep(0.03)
            self.assertEqual(budget.snapshot()["in_use_total"], 0)

        # C. Exact cancel-after-completion race inside _async_subscribe_stream stops subscription!
        async def _run_provider_cancel_race() -> None:
            stopped = {"calls": 0}
            class _RaceSub:
                async def stop(self):
                    stopped["calls"] += 1
            class _RaceClient:
                def __init__(self, **_kw: Any) -> None: pass
                async def subscribe_quotes(self, syms: Any, **_kw: Any):
                    return _RaceSub()
            budget = ConnectionBudget(max_connections=2)
            prov = TradingViewProvider(
                ProviderConfig(data_server="prodata", max_outer_retries=0),
                resolver=_FakeLiveResolver(),
                budget=budget,
                tv_module=_FakeMod,
                client_factory=_RaceClient,
            )
            orig_wait_for = asyncio.wait_for
            async def _cancel_after_done(awaitable, timeout):
                await awaitable
                raise asyncio.CancelledError()
            asyncio.wait_for = _cancel_after_done  # type: ignore[assignment]
            try:
                with self.assertRaises(asyncio.CancelledError):
                    await prov.async_subscribe_quotes("AMEX:SPY", callback=lambda _q: None)
            finally:
                asyncio.wait_for = orig_wait_for  # type: ignore[assignment]
            await asyncio.sleep(0.03)
            self.assertEqual(stopped["calls"], 1)
            self.assertEqual(budget.snapshot()["in_use_total"], 0)

        # D. ProData -> Data fallback retains auth token; 3h rejected; cookie refresh retries ExpiredCredentialsError.
        async def _run_fallback_and_refresh() -> None:
            seen_clients: list[dict[str, Any]] = []
            class _FallbackClient:
                def __init__(self, **kw: Any) -> None:
                    seen_clients.append(kw)
                async def subscribe_quotes(self, syms: Any, *, server: Any, **_kw: Any):
                    assert syms == ["AMEX:SPY"]
                    if server == "prodata":
                        raise _FakeMod.ConnectionError("prodata down")
                    return _FakeChannelSub(None)

            budget = ConnectionBudget(max_connections=2)
            prov = TradingViewProvider(
                ProviderConfig(data_server="prodata", max_outer_retries=1, auth_token="secret-tok"),
                resolver=_FakeLiveResolver(),
                budget=budget,
                tv_module=_FakeMod,
                client_factory=_FallbackClient,
            )
            sub, lease, srv, _ident = await prov.async_subscribe_quotes("AMEX:SPY", callback=lambda _q: None)
            try:
                self.assertEqual(srv, "data")
                self.assertEqual(seen_clients[-1].get("auth_token"), "secret-tok")
            finally:
                lease.release()
            with self.assertRaises(UnsupportedIntervalError):
                await prov.async_subscribe_bars("AMEX:SPY", interval="3h", callback=lambda _c: None)
            self.assertEqual(budget.snapshot()["in_use_total"], 0)

            # Cookie refresh on ExpiredCredentialsError
            attempts = {"n": 0}
            class _AuthClient:
                def __init__(self, **_kw: Any) -> None: pass
                async def subscribe_bars(self, syms: Any, **_kw: Any):
                    attempts["n"] += 1
                    if attempts["n"] == 1:
                        raise _FakeMod.AuthenticationError("expired")
                    return _FakeChannelSub(None)

            prov2 = TradingViewProvider(
                ProviderConfig(data_server="prodata", max_outer_retries=1, cookies_json='{"sessionid":"old"}'),
                resolver=_FakeLiveResolver(),
                budget=budget,
                tv_module=_FakeMod,
                client_factory=_AuthClient,
            )
            # Simulate an already-active token that expires mid-session.
            prov2._active_token = "stale-tok"
            refreshed = {"called": 0}
            async def _fake_refresh(*_a: Any, **_kw: Any) -> None:
                refreshed["called"] += 1
                prov2._active_token = "new-tok"
                prov2._token_version += 1
            prov2._refresh_token_from_cookies = _fake_refresh  # type: ignore[method-assign]
            _sub2, lease2, _srv2, _id2 = await prov2.async_subscribe_bars("AMEX:SPY", interval="1m", callback=lambda _c: None)
            lease2.release()
            self.assertEqual(refreshed["called"], 1)
            self.assertEqual(attempts["n"], 2)
            self.assertEqual(budget.snapshot()["in_use_total"], 0)

        asyncio.run(_run_already_done_cancel())
        asyncio.run(_run_late_future_error())
        asyncio.run(_run_provider_cancel_race())
        asyncio.run(_run_fallback_and_refresh())

    def test_31_reconnect_ownership_atomic_batch_and_capacity_fail_fast(self) -> None:
        """Reconnect owns task until setup ends, batch errors open 0 sockets, 4th stream fails fast."""
        from tv_symbols import AmbiguousSymbolError

        async def _run_reconnect_and_atomic() -> None:
            with tempfile.TemporaryDirectory() as td:
                setup_started = asyncio.Event()
                setup_gate = asyncio.Event()
                mode = {"pause_reconnect": False}

                async def _on_q(_sym: str, _sub: _FakeChannelSub, _cb: Any) -> None:
                    if mode["pause_reconnect"]:
                        setup_started.set()
                        await setup_gate.wait()

                prov = _FakeLiveProvider(on_quote_sub=_on_q)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    # Atomic batch: AMBIG aborts before AMEX:SPY is subscribed.
                    with self.assertRaises(AmbiguousSymbolError):
                        await hub.subscribe_quotes(s1.subscriber_id, ["AMEX:SPY", "AMBIG"])
                    self.assertEqual(len(prov.quote_subs), 0)
                    self.assertEqual(len(s1.quote_keys), 0)

                    # Reconnect retains entry.reconnect_task through paused setup; concurrent subscribe does not duplicate!
                    await hub.subscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    mode["pause_reconnect"] = True
                    prov.quote_subs[0][1].trigger_eof()
                    await asyncio.wait_for(setup_started.wait(), timeout=2.0)
                    entry = hub._quote_entries["AMEX:SPY"]
                    self.assertIsNotNone(entry.reconnect_task)
                    self.assertFalse(entry.reconnect_task.done())
                    await hub.subscribe_quotes(s2.subscriber_id, ["AMEX:SPY"])
                    await asyncio.sleep(0.02)
                    # Only 1 initial + 1 paused reconnect setup started (no competing 3rd setup).
                    self.assertEqual(len(prov.quote_subs), 1)
                    rtask = entry.reconnect_task
                    await hub.shutdown()
                    self.assertTrue(rtask.done())
                    self.assertEqual(hub.get_status()["worker_lock"]["acquired"], False)
                finally:
                    setup_gate.set()
                    await hub.shutdown()

        # Real ConnectionBudget(max_connections=4) -> 3 streams succeed, 4th fails fast (<1.0s), SSE 429, idle evicts.
        def _run_capacity_fail_fast() -> None:
            import time as _time
            with tempfile.TemporaryDirectory() as td:
                tdp = Path(td)
                prov = _FakeLiveProvider(max_connections=4)
                app_cap = web_app.create_app(
                    db_path=tdp / "runs.db",
                    cache_root=tdp / "tv_cache",
                    live_provider=prov,
                    live_lock_path=tdp / "locks" / "live_owner.lock",
                    live_kwargs={"idle_grace_sec": 5.0, "stale_check_interval_sec": 10.0},
                )
                with TestClient(app_cap) as client:
                    self.assertEqual(client.get("/api/health").json()["max_stream_slots"], 3)
                    with client.websocket_connect("/api/live/ws") as ws:
                        for sym in ("AMEX:SPY", "NASDAQ:AAPL", "COINBASE:BTCUSD"):
                            ws.send_json({"action": "subscribe_quotes", "symbols": [sym]})
                            self.assertEqual(ws.receive_json()["symbols"], [sym])
                        t0 = _time.monotonic()
                        ws.send_json({"action": "subscribe_quotes", "symbols": ["BINANCE:ETHUSDT"]})
                        err = ws.receive_json()
                        self.assertLess(_time.monotonic() - t0, 1.0)
                        self.assertEqual(err["code"], "STREAM_CAPACITY_EXCEEDED")
                        self.assertEqual(err["symbol"], "BINANCE:ETHUSDT")
                        # Ping still responds immediately without blocking!
                        ws.send_json({"action": "ping"})
                        self.assertEqual(ws.receive_json()["type"], "pong")
                        # SSE also returns 429 when capacity full.
                        self.assertEqual(
                            client.get("/api/live/quotes/events?symbols=BINANCE:ETHUSDT").status_code,
                            429,
                        )
                        # Unsubscribe one -> 4th symbol evicts idle grace entry and succeeds!
                        ws.send_json({"action": "unsubscribe_quotes", "symbols": ["AMEX:SPY"]})
                        self.assertEqual(ws.receive_json()["symbols"], ["AMEX:SPY"])
                        ws.send_json({"action": "subscribe_quotes", "symbols": ["BINANCE:ETHUSDT"]})
                        self.assertEqual(ws.receive_json()["symbols"], ["BINANCE:ETHUSDT"])

        asyncio.run(_run_reconnect_and_atomic())
        _run_capacity_fail_fast()

    def test_32_subscriber_queue_preserves_finalized_bars_over_disposable_events(self) -> None:
        """Full queue of finalized bars drops incoming disposable events without evicting closed bars."""
        sub = LiveSubscriber("s1", kind="ws", maxlen=2)
        b1 = {"type": "bar", "is_finalized": True, "timestamp": 1}
        b2 = {"type": "bar", "is_finalized": True, "timestamp": 2}
        b3 = {"type": "bar", "is_finalized": True, "timestamp": 3}
        q_disp = {"type": "quote", "price": 100.0}
        f_disp = {"type": "bar", "is_finalized": False, "timestamp": 3}

        self.assertTrue(sub.deliver(b1))
        self.assertTrue(sub.deliver(b2))
        self.assertFalse(sub.deliver(q_disp))
        self.assertFalse(sub.deliver(f_disp))
        self.assertEqual(sub.dropped_slow_events, 2)
        items = [sub.queue.get_nowait(), sub.queue.get_nowait()]
        self.assertEqual([x["timestamp"] for x in items], [1, 2])

        # Refill with b1, b2 -> incoming finalized b3 evicts oldest finalized b1.
        self.assertTrue(sub.deliver(b1))
        self.assertTrue(sub.deliver(b2))
        self.assertTrue(sub.deliver(b3))
        items2 = [sub.queue.get_nowait(), sub.queue.get_nowait()]
        self.assertEqual([x["timestamp"] for x in items2], [2, 3])

    def test_33_pending_bar_overflow_preserves_pre_overflow_hwm(self) -> None:
        """Pending overflow stops overflowing generation so backfill recovers all 5 bars from T."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                seen_starts: list[int] = []

                def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    start_utc = kw.get("start_utc")
                    if start_utc is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    start_s = int(start_utc.timestamp())
                    seen_starts.append(start_s)
                    rows = [
                        (ts, 100.0, 105.0, 99.0, 100.0 + (ts - base_ts) / 60.0, 10.0)
                        for ts in range(start_s, base_ts + 5 * 60 + 1, 60)
                    ]
                    return _make_hist_result(ident, rows, last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    pending_queue_maxlen=2,
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    # Synchronously push 5 successive 1m candles into a 2-slot pending queue.
                    for k in range(1, 6):
                        chan0.push_sync_callback_only(
                            _FakeCandle("AMEX:SPY", base_ts + k * 60, 100, 105, 99, 100.0 + k)
                        )
                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("timestamp") == base_ts + 5 * 60 and x.get("is_finalized") for x in e),
                        timeout=3.0,
                    )
                    self.assertTrue(seen_starts, "Reconnect backfill must have executed")
                    self.assertEqual(seen_starts[0], base_ts, "Backfill must start from pre-overflow HWM T")
                    finals = sorted({x["timestamp"] for x in evs if x.get("is_finalized")})
                    self.assertEqual(finals, [base_ts + k * 60 for k in range(1, 6)])
                    self.assertTrue(any(x.get("code") == "RECONCILE_OVERFLOW" for x in evs))
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_34_eof_during_reconnect_backfill_continues_reconnect(self) -> None:
        """EOF on replacement stream while backfill awaits tears down chan1 and opens chan2."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                bf_started = asyncio.Event()
                bf_gate = asyncio.Event()
                bf_count = {"n": 0}

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    bf_count["n"] += 1
                    if bf_count["n"] == 1:
                        bf_started.set()
                        await bf_gate.wait()
                    return _make_hist_result(ident, [(base_ts + 60, 100, 102, 99, 101, 10)], last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    chan0.trigger_eof()
                    await asyncio.wait_for(bf_started.wait(), timeout=3.0)
                    chan1 = prov.bar_subs[1][2]
                    # Kill replacement stream while backfill is awaiting history.
                    chan1.trigger_eof()
                    await asyncio.sleep(0.01)
                    bf_gate.set()

                    for _ in range(100):
                        if len(prov.bar_subs) >= 3:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(len(prov.bar_subs), 3)
                    self.assertEqual(prov.budget.snapshot()["in_use_by_category"]["stream"], 1)
                    chan2 = prov.bar_subs[2][2]
                    await chan2.push(_FakeCandle("AMEX:SPY", base_ts + 120, 101, 103, 100, 102))
                    await chan2.push(_FakeCandle("AMEX:SPY", base_ts + 180, 102, 104, 101, 103))
                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("timestamp") == base_ts + 120 and x.get("is_finalized") for x in e),
                        timeout=3.0,
                    )
                    self.assertTrue(any(x.get("timestamp") == base_ts + 120 and x.get("is_finalized") for x in evs))
                finally:
                    bf_gate.set()
                    await hub.shutdown()

        asyncio.run(_run())

    def test_35_quote_batch_excludes_requested_idle_symbol_and_rolls_back_cleanly(self) -> None:
        """Batch preflight never self-evicts requested idle symbols; mid-batch rollback leaks zero slots."""
        async def _run_case_a_1_slot() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(max_connections=2)
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=5.0, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    await hub.unsubscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    with self.assertRaises(LiveCapacityExceededError):
                        await hub.subscribe_quotes(s2.subscriber_id, ["AMEX:SPY", "NASDAQ:AAPL"])
                    spy_e = hub._quote_entries["AMEX:SPY"]
                    self.assertEqual(spy_e.state, "GRACE_IDLE")
                    self.assertIsNotNone(spy_e.grace_task)
                    self.assertIsNotNone(spy_e.idle_since_mono)
                    # Unrelated symbol CAN evict idle SPY and succeed.
                    res = await hub.subscribe_quotes(s2.subscriber_id, ["COINBASE:BTCUSD"])
                    self.assertEqual(res, ["COINBASE:BTCUSD"])
                    self.assertEqual(prov.budget.snapshot()["in_use_by_category"]["stream"], 1)
                finally:
                    await hub.shutdown()

        async def _run_case_b_3_slots() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(max_connections=4)
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=5.0, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_quotes(s1.subscriber_id, ["NASDAQ:AAPL", "NASDAQ:MSFT", "AMEX:SPY"])
                    await hub.unsubscribe_quotes(s1.subscriber_id, ["AMEX:SPY"])
                    with self.assertRaises(LiveCapacityExceededError):
                        await hub.subscribe_quotes(s2.subscriber_id, ["AMEX:SPY", "NASDAQ:NVDA"])
                    spy_e = hub._quote_entries["AMEX:SPY"]
                    self.assertEqual(spy_e.state, "GRACE_IDLE")
                    self.assertIsNotNone(spy_e.grace_task)
                    self.assertIsNotNone(spy_e.idle_since_mono)
                    res = await hub.subscribe_quotes(s2.subscriber_id, ["COINBASE:BTCUSD"])
                    self.assertEqual(res, ["COINBASE:BTCUSD"])
                    self.assertEqual(prov.budget.snapshot()["in_use_by_category"]["stream"], 3)
                finally:
                    await hub.shutdown()

        async def _run_case_c_mid_batch_theft() -> None:
            with tempfile.TemporaryDirectory() as td:
                spy_ready = asyncio.Event()
                thief_done = asyncio.Event()

                async def _on_q(sym: str, _sub: _FakeChannelSub, _cb: Any) -> None:
                    if sym == "AMEX:SPY":
                        spy_ready.set()
                        await thief_done.wait()

                prov = _FakeLiveProvider(max_connections=3, on_quote_sub=_on_q)  # 2 stream slots
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=5.0, stale_check_interval_sec=10.0)
                await hub.start()
                s_batch = hub.register_subscriber(kind="ws")
                s_thief = hub.register_subscriber(kind="ws")
                try:
                    batch_task = asyncio.create_task(
                        hub.subscribe_quotes(s_batch.subscriber_id, ["AMEX:SPY", "NASDAQ:AAPL"])
                    )
                    await asyncio.wait_for(spy_ready.wait(), timeout=2.0)
                    # Thief steals the 2nd and final stream slot before batch reaches NASDAQ:AAPL.
                    await hub.subscribe_quotes(s_thief.subscriber_id, ["COINBASE:BTCUSD"])
                    thief_done.set()
                    with self.assertRaises(LiveCapacityExceededError):
                        await batch_task
                    # Rollback must tear down newly opened SPY, leaving only thief's BTCUSD (1/2 slots).
                    self.assertNotIn("AMEX:SPY", hub._quote_entries)
                    self.assertNotIn("NASDAQ:AAPL", hub._quote_entries)
                    self.assertEqual(len(s_batch.quote_keys), 0)
                    self.assertEqual(prov.budget.snapshot()["in_use_by_category"]["stream"], 1)
                    self.assertEqual(hub.get_status()["active_upstream_subscriptions"], 1)
                finally:
                    thief_done.set()
                    await hub.shutdown()

        asyncio.run(_run_case_a_1_slot())
        asyncio.run(_run_case_b_3_slots())
        asyncio.run(_run_case_c_mid_batch_theft())

    def test_36_capacity_rejected_resubscribe_after_idle_eof_leaks_zero_tasks(self) -> None:
        """Capacity-rejected bar resubscribe after idle EOF leaves zero leaked consumer/watchdog tasks."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                prov = _FakeLiveProvider(
                    max_connections=4,
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(base_ts, 500, 501, 499, 500, 10)], last_bar_complete=True
                    ),
                )
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=5.0, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m")
                    entry = hub._bar_entries[("AMEX:SPY", "1m", "regular", "dividends")]
                    old_consumer = entry.consumer_task
                    old_watchdog = entry.watchdog_task
                    await hub.unsubscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m")
                    prov.bar_subs[0][2].trigger_eof()
                    for _ in range(40):
                        if prov.budget.snapshot()["in_use_by_category"]["stream"] == 0:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(prov.budget.snapshot()["in_use_by_category"]["stream"], 0)
                    # Fill all 3 stream slots with other active streams.
                    await hub.subscribe_quotes(s2.subscriber_id, ["NASDAQ:AAPL", "NASDAQ:MSFT", "COINBASE:BTCUSD"])
                    with self.assertRaises(LiveCapacityExceededError):
                        await hub.subscribe_bars(s2.subscriber_id, "AMEX:SPY", interval="1m")
                    self.assertNotIn(("AMEX:SPY", "1m", "regular", "dividends"), hub._bar_entries)
                    self.assertTrue(old_consumer is None or old_consumer.done())
                    self.assertTrue(old_watchdog is None or old_watchdog.done())
                finally:
                    await hub.shutdown()
                self.assertEqual(hub.get_status()["pending_drain_tasks"], 0)

        asyncio.run(_run())

    def test_37_concurrent_same_symbol_subscribe_at_max_capacity_shares_setup(self) -> None:
        """Second subscriber attaches to an in-flight initial connect at max capacity without 429/error."""
        base_ts = 1_750_000_000

        async def _run_quotes() -> None:
            with tempfile.TemporaryDirectory() as td:
                started = asyncio.Event()
                gate = asyncio.Event()

                async def _on_q(_sym: str, _sub: _FakeChannelSub, _cb: Any) -> None:
                    started.set()
                    await gate.wait()

                prov = _FakeLiveProvider(max_connections=2, on_quote_sub=_on_q)  # 1 stream slot
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=5.0, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    t1 = asyncio.create_task(hub.subscribe_quotes(s1.subscriber_id, ["AMEX:SPY"]))
                    await asyncio.wait_for(started.wait(), timeout=2.0)
                    res2 = await asyncio.wait_for(hub.subscribe_quotes(s2.subscriber_id, ["AMEX:SPY"]), timeout=1.0)
                    self.assertEqual(res2, ["AMEX:SPY"])
                    gate.set()
                    await t1
                    self.assertEqual(len(prov.quote_subs), 1)
                    await prov.quote_subs[0][1].push(_FakeQuoteTick("AMEX:SPY", base_ts, 520.25))
                    e1 = await _drain_events(s1, lambda e: any(x.get("price") == 520.25 for x in e), timeout=2.0)
                    e2 = await _drain_events(s2, lambda e: any(x.get("price") == 520.25 for x in e), timeout=2.0)
                    self.assertTrue(any(x.get("price") == 520.25 for x in e1))
                    self.assertTrue(any(x.get("price") == 520.25 for x in e2))
                finally:
                    gate.set()
                    await hub.shutdown()

        async def _run_bars() -> None:
            with tempfile.TemporaryDirectory() as td:
                started = asyncio.Event()
                gate = asyncio.Event()

                async def _on_b(_sym: str, _iv: str, _sub: _FakeChannelSub, _cb: Any) -> None:
                    started.set()
                    await gate.wait()

                prov = _FakeLiveProvider(
                    max_connections=2,
                    on_bar_sub=_on_b,
                    hist_fn=lambda ident, kw: _make_hist_result(
                        ident, [(base_ts, 500, 501, 499, 500, 10)], last_bar_complete=True
                    ),
                )
                hub = LiveMarketHub(prov, lock_path=self._tmp_lock(td), idle_grace_sec=5.0, stale_check_interval_sec=10.0)
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    t1 = asyncio.create_task(hub.subscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m"))
                    await asyncio.wait_for(started.wait(), timeout=2.0)
                    res2 = await asyncio.wait_for(hub.subscribe_bars(s2.subscriber_id, "AMEX:SPY", interval="1m"), timeout=1.0)
                    self.assertEqual(res2["symbol"], "AMEX:SPY")
                    gate.set()
                    await t1
                    self.assertEqual(len(prov.bar_subs), 1)
                    await prov.bar_subs[0][2].push(_FakeCandle("AMEX:SPY", base_ts + 60, 500, 502, 499, 501.0))
                    e1 = await _drain_events(s1, lambda e: any(x.get("timestamp") == base_ts + 60 for x in e), timeout=2.0)
                    e2 = await _drain_events(s2, lambda e: any(x.get("timestamp") == base_ts + 60 for x in e), timeout=2.0)
                    self.assertTrue(any(x.get("timestamp") == base_ts + 60 for x in e1))
                    self.assertTrue(any(x.get("timestamp") == base_ts + 60 for x in e2))
                finally:
                    gate.set()
                    await hub.shutdown()

        asyncio.run(_run_quotes())
        asyncio.run(_run_bars())

    def test_38_grace_remount_during_backfill_preserves_reconciliation(self) -> None:
        """Unsubscribe/resubscribe during BACKFILLING preserves reconciliation across both unsub paths."""
        base_ts = 1_750_000_000

        async def _run_variant(*, use_unsub_all: bool) -> None:
            with tempfile.TemporaryDirectory() as td:
                bf_started = asyncio.Event()
                bf_gate = asyncio.Event()

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    bf_started.set()
                    await bf_gate.wait()
                    return _make_hist_result(
                        ident,
                        [
                            (base_ts + 60, 100, 102, 99, 101, 10),
                            (base_ts + 120, 101, 103, 100, 102, 10),
                        ],
                        last_bar_complete=True,
                    )

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    idle_grace_sec=5.0,
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s1 = hub.register_subscriber(kind="ws")
                s2 = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m")
                    chan0 = prov.bar_subs[0][2]
                    chan0.trigger_eof()
                    await asyncio.wait_for(bf_started.wait(), timeout=3.0)
                    chan1 = prov.bar_subs[1][2]
                    entry = hub._bar_entries[("AMEX:SPY", "1m", "regular", "dividends")]
                    self.assertEqual(entry.state, "BACKFILLING")

                    if use_unsub_all:
                        await hub.unsubscribe_all(s1.subscriber_id)
                    else:
                        await hub.unsubscribe_bars(s1.subscriber_id, "AMEX:SPY", interval="1m")
                    self.assertEqual(entry.state, "BACKFILLING")

                    await hub.subscribe_bars(s2.subscriber_id, "AMEX:SPY", interval="1m")
                    self.assertEqual(entry.state, "BACKFILLING")

                    # Push T+3m and T+4m while historical backfill is still blocked.
                    chan1.push_sync_callback_only(_FakeCandle("AMEX:SPY", base_ts + 180, 102, 104, 101, 103))
                    chan1.push_sync_callback_only(_FakeCandle("AMEX:SPY", base_ts + 240, 103, 105, 102, 104))
                    await asyncio.sleep(0.02)
                    bf_gate.set()

                    evs = await _drain_events(
                        s2,
                        lambda e: any(x.get("timestamp") == base_ts + 180 and x.get("is_finalized") for x in e),
                        timeout=3.0,
                    )
                    self.assertEqual(
                        sorted(entry.finalized_cache.keys()),
                        [base_ts, base_ts + 60, base_ts + 120, base_ts + 180],
                    )
                    self.assertEqual(entry.current_forming_bar["timestamp"], base_ts + 240)
                    self.assertTrue(any(x.get("timestamp") == base_ts + 60 and x.get("is_finalized") for x in evs))
                    self.assertTrue(any(x.get("timestamp") == base_ts + 120 and x.get("is_finalized") for x in evs))
                finally:
                    bf_gate.set()
                    await hub.shutdown()

        asyncio.run(_run_variant(use_unsub_all=False))
        asyncio.run(_run_variant(use_unsub_all=True))

    def test_39_pending_overflow_during_reconnect_completion_opens_third_sub(self) -> None:
        """pending_overflow triggered during post-backfill sleep(0) continues reconnect into chan2."""
        base_ts = 1_750_000_000

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                bf_calls = {"n": 0}
                prov_ref: dict[str, _FakeLiveProvider] = {}

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    bf_calls["n"] += 1
                    if bf_calls["n"] == 1:
                        # Queue 3 callbacks to land squarely in _connect_bar_entry's post-backfill await asyncio.sleep(0).
                        loop = asyncio.get_running_loop()
                        def _burst() -> None:
                            chan1 = prov_ref["p"].bar_subs[1][2]
                            for k in (1, 2, 3):
                                chan1.push_sync_callback_only(
                                    _FakeCandle("AMEX:SPY", base_ts + k * 60, 100, 105, 99, 100.0 + k)
                                )
                        loop.call_soon(_burst)
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    return _make_hist_result(
                        ident,
                        [(base_ts + k * 60, 100, 105, 99, 100.0 + k, 10) for k in range(1, 4)],
                        last_bar_complete=True,
                    )

                prov = _FakeLiveProvider(hist_fn=_hist)
                prov_ref["p"] = prov
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    pending_queue_maxlen=2,
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    prov.bar_subs[0][2].trigger_eof()
                    for _ in range(100):
                        if len(prov.bar_subs) >= 3:
                            break
                        await asyncio.sleep(0.01)
                    self.assertGreaterEqual(len(prov.bar_subs), 3)
                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("timestamp") == base_ts + 3 * 60 and x.get("is_finalized") for x in e),
                        timeout=3.0,
                    )
                    finals = sorted({x["timestamp"] for x in evs if x.get("is_finalized")})
                    for k in (1, 2, 3):
                        self.assertIn(base_ts + k * 60, finals)
                    # Live delivery resumes on chan2.
                    chan2 = prov.bar_subs[2][2]
                    await chan2.push(_FakeCandle("AMEX:SPY", base_ts + 4 * 60, 103, 106, 102, 104))
                    await chan2.push(_FakeCandle("AMEX:SPY", base_ts + 5 * 60, 104, 107, 103, 105))
                    evs2 = await _drain_events(
                        s,
                        lambda e: any(x.get("timestamp") == base_ts + 4 * 60 and x.get("is_finalized") for x in e),
                        timeout=3.0,
                    )
                    self.assertTrue(any(x.get("timestamp") == base_ts + 4 * 60 and x.get("is_finalized") for x in evs2))
                finally:
                    await hub.shutdown()

        asyncio.run(_run())

    def test_40_stale_verify_task_cancelled_on_drain_dead_and_rescheduled_on_chan2(self) -> None:
        """Forming bar buffered on EOF'd chan1 still verifies & finalizes via Tier 3 after chan2 connects."""
        base_ts = int(dt.datetime(2025, 7, 2, 15, 0, 0, tzinfo=UTC).timestamp())
        t1 = base_ts + 60

        async def _run() -> None:
            with tempfile.TemporaryDirectory() as td:
                clock = {"now": dt.datetime(2025, 7, 2, 15, 1, 10, tzinfo=UTC)}
                bf_started = asyncio.Event()
                bf_gate = asyncio.Event()
                verify_wake = asyncio.Event()
                state = {"confirm_t1": False, "bf_calls": 0}

                async def _sleep(secs: float) -> None:
                    if secs > 20.0:
                        await verify_wake.wait()
                    else:
                        await asyncio.sleep(secs)

                async def _hist(ident: InstrumentIdentity, kw: dict[str, Any]) -> HistoricalFetchResult:
                    if kw.get("start_utc") is None:
                        if state["confirm_t1"]:
                            return _make_hist_result(ident, [(t1, 100, 102, 99, 101.25, 20)], last_bar_complete=True)
                        return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)
                    state["bf_calls"] += 1
                    if state["bf_calls"] == 1:
                        bf_started.set()
                        await bf_gate.wait()
                    return _make_hist_result(ident, [(base_ts, 100, 101, 99, 100, 10)], last_bar_complete=True)

                prov = _FakeLiveProvider(hist_fn=_hist)
                hub = LiveMarketHub(
                    prov,
                    lock_path=self._tmp_lock(td),
                    confirm_grace_sec=0.0,
                    verify_retry_delays=(0.01, 0.01),
                    backoff_base_sec=0.005,
                    backoff_jitter_sec=0.0,
                    clock_fn=lambda: clock["now"],
                    sleep_async=_sleep,
                    stale_check_interval_sec=10.0,
                )
                await hub.start()
                s = hub.register_subscriber(kind="ws")
                try:
                    await hub.subscribe_bars(s.subscriber_id, "AMEX:SPY", interval="1m")
                    prov.bar_subs[0][2].trigger_eof()
                    await asyncio.wait_for(bf_started.wait(), timeout=3.0)
                    chan1 = prov.bar_subs[1][2]
                    # Push forming bar t1 into reconcile_buffer and kill chan1 before backfill completes.
                    chan1.push_sync_callback_only(_FakeCandle("AMEX:SPY", t1, 100, 102, 99, 101.0))
                    chan1.trigger_eof()
                    bf_gate.set()

                    for _ in range(100):
                        if len(prov.bar_subs) >= 3:
                            break
                        await asyncio.sleep(0.01)
                    self.assertEqual(len(prov.bar_subs), 3)
                    await asyncio.sleep(0.03)
                    entry = hub._bar_entries[("AMEX:SPY", "1m", "regular", "dividends")]
                    self.assertIsNotNone(entry.verify_task)
                    self.assertFalse(entry.verify_task.done())
                    self.assertEqual(entry.verify_gen, entry.generation)

                    # Wake chan2's own scheduled verify_task (no manual reschedule) to confirm t1 via Tier 3.
                    state["confirm_t1"] = True
                    clock["now"] = dt.datetime(2025, 7, 2, 15, 2, 5, tzinfo=UTC)
                    verify_wake.set()

                    evs = await _drain_events(
                        s,
                        lambda e: any(x.get("is_finalized") and x.get("timestamp") == t1 for x in e),
                        timeout=3.0,
                    )
                    finals = [x for x in evs if x.get("is_finalized") and x.get("timestamp") == t1]
                    self.assertEqual(len(finals), 1)
                    self.assertEqual(finals[0]["confirmation_tier"], "tier3_historical_verified")
                    self.assertEqual(finals[0]["close"], 101.25)
                finally:
                    bf_gate.set()
                    verify_wake.set()
                    await hub.shutdown()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
