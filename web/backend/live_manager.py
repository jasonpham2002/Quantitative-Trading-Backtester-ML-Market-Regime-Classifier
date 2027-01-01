"""Multiplexed live streaming hub for Phase 5 (quotes & closed-bar confirmation).

Design invariants (§§10.1, 13.2):
  - Zero upstream WebSocket connections opened until the first subscriber attaches.
  - Single-worker fail-fast ownership via exclusive non-blocking flock on ``live_owner.lock``
    (supports ``QUANT_DISABLE_LIVE`` and ``QUANT_DISABLE_LIVE_TRADING`` opt-outs).
  - Upstream subscriptions shared by canonical identity (quotes) or
    ``(canonical_symbol, interval, session_type)`` (bars).
  - Strictly 1 symbol per ``subscribe_bars`` call (mitigates upstream ``symbols[0]`` bug).
  - Authoritative ``callback=`` registered at subscription creation time and wrapped in
    top-level ``try/except Exception`` (mitigates ``_trampoline.py:L20`` Python 3.14 bug).
  - Mandatory companion iterator drain task (``async for _ in sub``) prevents Rust's
    1,024-slot ``mpsc`` channel from stalling ``tokio::spawn(tx.send)`` without redispatching.
  - Quote double-dispatch deduplication and invalid-price filtering (``price <= 0``, non-finite).
  - Pre-fetched ``bootstrap_cutoff_ts`` avoids assuming a 100-bar snapshot burst.
  - 3-tier closed-bar confirmation (never finalizes on elapsed wall-clock time alone).
  - Extended/PreMarket/PostMarket bar streams use calendar-aligned ``get_historical`` polling.
  - Reconnect + buffered backfill with explicit ``RECONCILE_OVERFLOW`` full-gap recovery.
  - 15-second idle grace period before tearing down unsubscribed upstream sockets.
  - Paper-trading execution belongs strictly to Phase 6 (not implemented here).
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict, deque
from dataclasses import dataclass, field
import datetime as dt
import errno
import fcntl
import logging
import math
import os
from pathlib import Path
import random
import sys
import threading
import time
from typing import AbstractSet, Any, Awaitable, Callable, Mapping, Sequence
import uuid

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
if str(BACKTEST_DIR) not in sys.path:
    sys.path.insert(0, str(BACKTEST_DIR))

from market_calendar import (  # noqa: E402
    MarketCalendar,
    UnknownCalendarError,
    UTC,
    format_series_timestamp,
    get_market_calendar,
    infer_calendar_id,
)
from tv_provider import (  # noqa: E402
    ProviderCancelledError,
    ProviderConfig,
    ProviderError,
    SlotLease,
    normalize_interval,
    normalize_session,
    normalize_adjustment,
    redact_secrets,
)
from tv_symbols import InstrumentIdentity  # noqa: E402

logger = logging.getLogger(__name__)

_TRUTHY_ENV = frozenset({"1", "true", "yes", "on"})
_POLL_SESSIONS = frozenset({"extended", "premarket", "postmarket"})
_FINALIZED_CACHE_MAX = 64
_OHLC_TOL = 1e-12


def is_live_disabled(env: Mapping[str, str] | None = None) -> tuple[bool, str | None]:
    """Checks ``QUANT_DISABLE_LIVE`` first, then ``QUANT_DISABLE_LIVE_TRADING``."""
    src = os.environ if env is None else env
    for var in ("QUANT_DISABLE_LIVE", "QUANT_DISABLE_LIVE_TRADING"):
        raw = str(src.get(var, "")).strip().lower()
        if raw in _TRUTHY_ENV:
            return True, f"Disabled via {var}={src.get(var)!r}"
    return False, None


class LiveWorkerLockConflictError(RuntimeError):
    """Raised when another worker already owns ``live_owner.lock``."""


class LiveDisabledError(RuntimeError):
    """Raised when live streaming operations are requested while disabled."""


class LiveCapacityExceededError(RuntimeError):
    """Raised when persistent live stream capacity is exhausted with no idle stream to evict."""

    def __init__(
        self,
        message: str,
        *,
        max_stream_slots: int,
        in_use_stream_slots: int,
        symbol: str | None = None,
    ) -> None:
        super().__init__(message)
        self.max_stream_slots = int(max_stream_slots)
        self.in_use_stream_slots = int(in_use_stream_slots)
        self.symbol = symbol


class LiveOwnerLock:
    """Exclusive non-blocking flock guard enforcing single-worker live ownership."""

    def __init__(self, lock_path: Path | str) -> None:
        self.lock_path = Path(lock_path)
        self._guard = threading.Lock()
        self._fd: int | None = None
        self.acquired = False

    def _validate_path(self) -> Path:
        if self.lock_path.name in ("", ".", ".."):
            raise LiveWorkerLockConflictError(
                f"Invalid live owner lock path (missing final filename): {self.lock_path}"
            )
        if self.lock_path.is_symlink():
            raise LiveWorkerLockConflictError(
                f"Refusing symlinked live owner lock file: {self.lock_path}"
            )
        parent_res = self.lock_path.parent.resolve(strict=False)
        target = parent_res / self.lock_path.name
        if target.is_symlink():
            raise LiveWorkerLockConflictError(
                f"Refusing symlinked live owner lock target: {target}"
            )
        return target

    def acquire(self) -> None:
        with self._guard:
            if self.acquired:
                return
            target = self._validate_path()
            target.parent.mkdir(parents=True, exist_ok=True)
            flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
            try:
                fd = os.open(str(target), flags, 0o600)
            except OSError as exc:
                raise LiveWorkerLockConflictError(
                    f"Cannot open live owner lock {target}: {exc}"
                ) from exc
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                hint = ""
                if exc.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                    try:
                        raw = os.read(fd, 256).decode("utf-8", errors="replace").strip()
                        if raw:
                            hint = f" Existing owner: {raw.splitlines()[0]}."
                    except OSError:
                        pass
                os.close(fd)
                if exc.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                    raise LiveWorkerLockConflictError(
                        f"Another Uvicorn worker already holds live_owner.lock ({target}).{hint} "
                        "Run with '--workers 1', or set QUANT_DISABLE_LIVE=1 / QUANT_DISABLE_LIVE_TRADING=1 "
                        "for multi-worker historical-only mode."
                    ) from exc
                raise LiveWorkerLockConflictError(
                    f"Failed to acquire live_owner.lock ({target}): {exc}"
                ) from exc
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                os.ftruncate(fd, 0)
                payload = f"pid={os.getpid()}\nstarted_utc={dt.datetime.now(UTC).isoformat()}\n"
                os.write(fd, payload.encode("utf-8"))
                os.fsync(fd)
            except OSError:
                pass
            self._fd = fd
            self.acquired = True

    def release(self) -> None:
        with self._guard:
            fd = self._fd
            self._fd = None
            self.acquired = False
            if fd is None:
                return
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass

    def status_dict(self) -> dict[str, Any]:
        with self._guard:
            return {
                "path": str(self.lock_path),
                "acquired": self.acquired,
                "pid": os.getpid() if self.acquired else None,
            }


# ─────────────────────────────────────────────────────────────────────────────
# Calendar & validation helpers
# ─────────────────────────────────────────────────────────────────────────────


def _resolve_calendar(identity: InstrumentIdentity) -> MarketCalendar:
    cid = identity.calendar_id
    if cid:
        try:
            return get_market_calendar(cid)
        except UnknownCalendarError:
            pass
    try:
        inferred = infer_calendar_id(
            identity.provider_exchange,
            identity.asset_class,
            identity.exchange_timezone,
        )
        return get_market_calendar(inferred)
    except UnknownCalendarError:
        return get_market_calendar("XNYS")


def _is_market_open(
    cal: MarketCalendar,
    now_utc: dt.datetime,
    session_type: str = "regular",
) -> bool:
    if cal.calendar_id == "CRYPTO_24_7":
        return True
    now = now_utc.astimezone(UTC)
    local_d = now.astimezone(cal._tz).date()
    for offset in (-1, 0, 1):
        cand = local_d + dt.timedelta(days=offset)
        try:
            if not cal.is_session(cand):
                continue
            bounds = cal.session_window_bounds(cand, session_type)
        except Exception:
            continue
        if bounds.open_utc <= now < bounds.close_utc:
            return True
    return False


def _next_poll_target_utc(
    cal: MarketCalendar,
    now_utc: dt.datetime,
    interval: str,
    session_type: str,
    *,
    feed_delay_sec: int = 0,
    poll_grace_sec: float = 2.0,
) -> dt.datetime:
    now = now_utc.astimezone(UTC)
    lag = dt.timedelta(seconds=max(0, int(feed_delay_sec)) + max(0.0, float(poll_grace_sec)))
    local_d = now.astimezone(cal._tz).date()
    if interval == "1W":
        weeks = cal.expected_weeks(local_d - dt.timedelta(days=7), local_d + dt.timedelta(days=21))
        for _w_open, w_close, _wk in weeks:
            target = w_close + lag
            if target > now:
                return target
        return now + dt.timedelta(seconds=60.0)
    for offset in range(-1, 15):
        cand = local_d + dt.timedelta(days=offset)
        try:
            if not cal.is_session(cand):
                continue
            bars = cal.expected_bars_in_session(cand, interval, session_type)
        except Exception:
            continue
        for _b_open, b_close in bars:
            target = b_close + lag
            if target > now:
                return target
    return now + dt.timedelta(seconds=60.0)


def _finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return f if math.isfinite(f) else None


def _strict_int_ts(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val if val > 0 else None
    if isinstance(val, float) and math.isfinite(val) and val.is_integer() and val > 0:
        return int(val)
    return None


def _symbol_matches(raw_symbol: str, identity: InstrumentIdentity) -> bool:
    s = str(raw_symbol or "").strip().upper()
    if not s:
        return True
    return s in (identity.canonical_symbol.upper(), identity.provider_symbol.upper())


def _ohlcv_equal(a: dict[str, Any], b: dict[str, Any]) -> bool:
    for k in ("open", "high", "low", "close"):
        if not math.isclose(float(a[k]), float(b[k]), rel_tol=_OHLC_TOL, abs_tol=_OHLC_TOL):
            return False
    av = a.get("volume")
    bv = b.get("volume")
    if av is None and bv is None:
        return True
    if (av is None) != (bv is None):
        return False
    return math.isclose(float(av), float(bv), rel_tol=_OHLC_TOL, abs_tol=_OHLC_TOL)


def _extract_quote_raw(item: Any) -> dict[str, Any]:
    if isinstance(item, dict):
        return {k: item.get(k) for k in ("symbol", "timestamp", "timestamp_trusted", "price", "volume", "bid", "ask", "change", "change_percent")}
    return {
        "symbol": getattr(item, "symbol", ""),
        "timestamp": getattr(item, "timestamp", None),
        "timestamp_trusted": getattr(item, "timestamp_trusted", None),
        "price": getattr(item, "price", None),
        "volume": getattr(item, "volume", None),
        "bid": getattr(item, "bid", None),
        "ask": getattr(item, "ask", None),
        "change": getattr(item, "change", None),
        "change_percent": getattr(item, "change_percent", None),
    }


def _extract_bar_raw(item: Any) -> dict[str, Any]:
    if isinstance(item, dict):
        return {k: item.get(k) for k in ("symbol", "timestamp", "open", "high", "low", "close", "volume")}
    return {
        "symbol": getattr(item, "symbol", ""),
        "timestamp": getattr(item, "timestamp", None),
        "open": getattr(item, "open", None),
        "high": getattr(item, "high", None),
        "low": getattr(item, "low", None),
        "close": getattr(item, "close", None),
        "volume": getattr(item, "volume", None),
    }


def _extract_confirmed_bars(res: Any) -> tuple[list[dict[str, Any]], int | None, bool | None]:
    """Returns ``(confirmed_bars_asc, newest_raw_ts, last_bar_complete_upstream)``.

    Strict rule: rows earlier than the newest row are confirmed by a subsequent bar;
    the newest row itself is confirmed ONLY when ``last_bar_complete_upstream is True``.
    """
    df = getattr(res, "df", None)
    last_complete = getattr(res, "last_bar_complete_upstream", None)
    if df is None or df.empty:
        return [], None, last_complete
    ordered = df.sort_index()
    n = len(ordered)
    confirmed: list[dict[str, Any]] = []
    newest_ts: int | None = None
    for i, (idx, row) in enumerate(ordered.iterrows()):
        ts_int = int(idx.timestamp())
        newest_ts = ts_int
        is_last = i == n - 1
        if is_last and last_complete is not True:
            continue
        op = _finite_float(row["Open"])
        hi = _finite_float(row["High"])
        lo = _finite_float(row["Low"])
        cl = _finite_float(row["Close"])
        vol_raw = _finite_float(row["Volume"])
        if op is None or hi is None or lo is None or cl is None or op <= 0 or cl <= 0:
            continue
        if hi < lo or hi < max(op, cl) - _OHLC_TOL or lo > min(op, cl) + _OHLC_TOL:
            continue
        if vol_raw is not None and vol_raw < 0:
            continue
        confirmed.append(
            {
                "timestamp": ts_int,
                "open": op,
                "high": hi,
                "low": lo,
                "close": cl,
                "volume": vol_raw,
            }
        )
    return confirmed, newest_ts, last_complete


async def _cancel_and_await(task: asyncio.Task[Any] | None, timeout_sec: float = 2.0) -> None:
    if task is None or task is asyncio.current_task():
        return
    if task.done():
        try:
            task.exception()
        except BaseException:
            pass
        return
    task.cancel()
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=timeout_sec)
    except (asyncio.CancelledError, asyncio.TimeoutError):
        pass
    except BaseException:
        pass


# ─────────────────────────────────────────────────────────────────────────────
# Subscriber & Stream Entries
# ─────────────────────────────────────────────────────────────────────────────


class LiveSubscriber:
    """Isolated per-client subscriber backed by a bounded queue."""

    def __init__(self, subscriber_id: str, kind: str, maxlen: int = 512) -> None:
        self.subscriber_id = subscriber_id
        self.kind = kind
        self.queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=max(1, int(maxlen)))
        self.quote_keys: set[str] = set()
        self.bar_keys: set[tuple[str, str, str, str]] = set()
        self.dropped_slow_events = 0
        self.closed = False

    def deliver(self, event: dict[str, Any]) -> bool:
        if self.closed:
            return False
        try:
            self.queue.put_nowait(event)
            return True
        except asyncio.QueueFull:
            incoming_is_final_bar = event.get("type") == "bar" and bool(event.get("is_finalized"))
            # Prefer evicting the oldest non-finalized event so closed bars survive slow clients.
            drained: list[dict[str, Any] | None] = []
            evicted = False
            while True:
                try:
                    item = self.queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if item is None:
                    drained.append(None)
                    continue
                is_final_bar = item.get("type") == "bar" and bool(item.get("is_finalized"))
                if not evicted and not is_final_bar:
                    evicted = True
                    continue
                drained.append(item)
            if not evicted and not incoming_is_final_bar:
                for item in drained:
                    try:
                        self.queue.put_nowait(item)
                    except asyncio.QueueFull:
                        break
                self.dropped_slow_events += 1
                return False
            if not evicted and drained:
                for idx, item in enumerate(drained):
                    if item is not None:
                        drained.pop(idx)
                        evicted = True
                        break
            for item in drained:
                try:
                    self.queue.put_nowait(item)
                except asyncio.QueueFull:
                    break
            try:
                self.queue.put_nowait(event)
            except asyncio.QueueFull:
                pass
            self.dropped_slow_events += 1
            return evicted

    def close(self) -> None:
        self.closed = True
        try:
            self.queue.put_nowait(None)
        except asyncio.QueueFull:
            try:
                self.queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            try:
                self.queue.put_nowait(None)
            except asyncio.QueueFull:
                pass


@dataclass
class _QuoteStreamEntry:
    canonical_symbol: str
    identity: InstrumentIdentity
    calendar: MarketCalendar
    subscribers: dict[str, LiveSubscriber] = field(default_factory=dict)
    start_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    state: str = "DISCONNECTED"
    sub: Any = None
    lease: SlotLease | None = None
    data_server: str | None = None
    feed_delay_sec: int | None = None
    generation: int = 0
    connecting: bool = False
    stopping: bool = False
    drain_task: asyncio.Task[Any] | None = None
    consumer_task: asyncio.Task[Any] | None = None
    watchdog_task: asyncio.Task[Any] | None = None
    reconnect_task: asyncio.Task[Any] | None = None
    grace_task: asyncio.Task[Any] | None = None
    idle_since_mono: float | None = None
    pending_queue: asyncio.Queue[dict[str, Any]] = field(default_factory=lambda: asyncio.Queue(maxsize=512))
    last_dedup_key: tuple[Any, ...] | None = None
    last_quote_ts: int | None = None
    last_quote_event: dict[str, Any] | None = None
    last_valid_quote_mono: float | None = None
    is_stale: bool = False
    backoff_attempt: int = 0
    drained_events: int = 0
    reconnect_count: int = 0
    invalid_events: int = 0
    duplicate_events: int = 0
    callback_errors: int = 0


@dataclass
class _BarStreamEntry:
    key: tuple[str, str, str, str]
    canonical_symbol: str
    interval: str
    session_type: str
    identity: InstrumentIdentity
    calendar: MarketCalendar
    adjustment: str
    live_transport: str  # "ws_stream" | "poll_historical"
    reconcile_buffer_maxlen: int = 256
    pending_queue_maxlen: int = 512
    subscribers: dict[str, LiveSubscriber] = field(default_factory=dict)
    start_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    state: str = "DISCONNECTED"
    sub: Any = None
    lease: SlotLease | None = None
    data_server: str | None = None
    feed_delay_sec: int | None = None
    generation: int = 0
    connecting: bool = False
    stopping: bool = False
    drain_task: asyncio.Task[Any] | None = None
    consumer_task: asyncio.Task[Any] | None = None
    watchdog_task: asyncio.Task[Any] | None = None
    verify_task: asyncio.Task[Any] | None = None
    verify_target_ts: int | None = None
    verify_gen: int | None = None
    reconnect_task: asyncio.Task[Any] | None = None
    poll_task: asyncio.Task[Any] | None = None
    grace_task: asyncio.Task[Any] | None = None
    idle_since_mono: float | None = None
    pending_bars: deque[dict[str, Any]] = field(default_factory=deque)
    pending_event: asyncio.Event = field(default_factory=asyncio.Event)
    reconcile_buffer: deque[dict[str, Any]] = field(init=False)
    reconcile_overflow: bool = False
    pending_overflow: bool = False
    bootstrapped: bool = False
    bootstrap_cutoff_ts: int | None = None
    last_finalized_bar_ts: int | None = None
    current_forming_bar: dict[str, Any] | None = None
    finalized_cache: OrderedDict[int, dict[str, Any]] = field(default_factory=OrderedDict)
    last_event_mono: float | None = None
    backoff_attempt: int = 0
    drained_events: int = 0
    reconnect_count: int = 0
    invalid_events: int = 0
    duplicate_events: int = 0
    late_correction_events: int = 0
    unconfirmed_bars_skipped: int = 0
    reconcile_overflow_count: int = 0
    callback_errors: int = 0
    poll_unconfirmed_ts: int | None = None
    poll_unconfirmed_attempts: int = 0
    poll_skipped_ts: set[int] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.reconcile_buffer = deque(maxlen=max(1, int(self.reconcile_buffer_maxlen)))


# ─────────────────────────────────────────────────────────────────────────────
# LiveMarketHub
# ─────────────────────────────────────────────────────────────────────────────


class LiveMarketHub:
    """Shared multiplexed quote & bar streaming hub with single-worker ownership."""

    def __init__(
        self,
        provider: Any,
        *,
        resolver: SymbolResolver | None = None,
        lock_path: Path | str | None = None,
        live_disabled: bool | None = None,
        idle_grace_sec: float = 15.0,
        stale_threshold_sec: float = 45.0,
        stale_check_interval_sec: float = 5.0,
        confirm_grace_sec: float = 15.0,
        verify_retry_delays: tuple[float, ...] = (5.0, 15.0, 30.0),
        backoff_base_sec: float = 1.0,
        backoff_max_sec: float = 30.0,
        backoff_jitter_sec: float = 0.5,
        reconcile_buffer_maxlen: int = 256,
        pending_queue_maxlen: int = 512,
        subscriber_queue_maxlen: int = 512,
        stop_timeout_sec: float = 3.0,
        drain_cancel_timeout_sec: float = 2.0,
        poll_interval_override_sec: float | None = None,
        clock_fn: Callable[[], dt.datetime] | None = None,
        mono_fn: Callable[[], float] | None = None,
        sleep_async: Callable[[float], Awaitable[Any]] | None = None,
        rng_fn: Callable[[], float] | None = None,
    ) -> None:
        self.provider = provider
        self.resolver = resolver or getattr(provider, "resolver", None)
        if live_disabled is None:
            disabled, reason = is_live_disabled()
        else:
            disabled = bool(live_disabled)
            reason = "Disabled by configuration" if disabled else None
        self.live_enabled = not disabled
        self.disabled_reason = reason
        eff_lock = Path(lock_path) if lock_path is not None else (REPO_ROOT / "data" / "locks" / "live_owner.lock")
        self._owner_lock = LiveOwnerLock(eff_lock)
        self.idle_grace_sec = max(0.0, float(idle_grace_sec))
        self.stale_threshold_sec = max(0.05, float(stale_threshold_sec))
        self.stale_check_interval_sec = max(0.02, float(stale_check_interval_sec))
        self.confirm_grace_sec = max(0.0, float(confirm_grace_sec))
        self.verify_retry_delays = tuple(float(x) for x in verify_retry_delays)
        self.backoff_base_sec = max(0.0, float(backoff_base_sec))
        self.backoff_max_sec = max(self.backoff_base_sec, float(backoff_max_sec))
        self.backoff_jitter_sec = max(0.0, float(backoff_jitter_sec))
        self.reconcile_buffer_maxlen = max(1, int(reconcile_buffer_maxlen))
        self.pending_queue_maxlen = max(1, int(pending_queue_maxlen))
        self.subscriber_queue_maxlen = max(1, int(subscriber_queue_maxlen))
        self.stop_timeout_sec = max(0.05, float(stop_timeout_sec))
        self.drain_cancel_timeout_sec = max(0.05, float(drain_cancel_timeout_sec))
        self.poll_interval_override_sec = poll_interval_override_sec
        self._clock_fn = clock_fn or (lambda: dt.datetime.now(UTC))
        self._mono_fn = mono_fn or time.monotonic
        self._sleep_async = sleep_async or asyncio.sleep
        self._rng_fn = rng_fn or random.random

        self._loop: asyncio.AbstractEventLoop | None = None
        self._started = False
        self._shutting_down = False
        self._subscribers: dict[str, LiveSubscriber] = {}
        self._quote_entries: dict[str, _QuoteStreamEntry] = {}
        self._bar_entries: dict[tuple[str, str, str, str], _BarStreamEntry] = {}
        self._total_drained = 0
        self._total_reconnects = 0
        self._total_invalid_quotes = 0
        self._total_dup_quotes = 0
        self._total_invalid_bars = 0
        self._total_dup_bars = 0
        self._total_late_corrections = 0
        self._total_unconfirmed_skipped = 0
        self._total_reconcile_overflows = 0
        self._total_dropped_slow = 0
        self._total_callback_errors = 0

    def _ensure_enabled(self) -> None:
        if not self.live_enabled:
            raise LiveDisabledError(self.disabled_reason or "Live streaming is disabled.")
        if self._shutting_down:
            raise RuntimeError("LiveMarketHub is shutting down.")

    def _compute_backoff(self, attempt: int) -> float:
        base = min(self.backoff_max_sec, self.backoff_base_sec * (2 ** max(0, attempt)))
        jitter = self._rng_fn() * self.backoff_jitter_sec
        return base + jitter

    def _schedule_on_loop(self, fn: Callable[[], Any]) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        try:
            loop.call_soon_threadsafe(fn)
        except RuntimeError:
            pass

    def _auth_mode_and_delay_note(self) -> tuple[str, str]:
        cfg = getattr(self.provider, "config", None)
        if not isinstance(cfg, ProviderConfig):
            try:
                cfg = ProviderConfig.from_env()
            except Exception:
                return "anonymous", "Anonymous TradingView feed may be delayed (typically 15m for select equities)."
        auth_mode = cfg.auth_mode
        note = (
            "Anonymous TradingView mode may serve delayed exchange quotes (typically 15m for select equities)."
            if auth_mode == "anonymous"
            else "Authenticated TradingView session configured via environment variables (entitlements depend on account plan)."
        )
        return auth_mode, note

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        if self._started:
            return
        self._shutting_down = False
        if self.live_enabled:
            self._owner_lock.acquire()
        self._started = True

    async def shutdown(self) -> None:
        if self._shutting_down and not self._quote_entries and not self._bar_entries and not self._subscribers:
            self._owner_lock.release()
            return
        self._shutting_down = True

        q_entries = list(self._quote_entries.values())
        b_entries = list(self._bar_entries.values())
        subs = list(self._subscribers.values())
        self._quote_entries.clear()
        self._bar_entries.clear()
        self._subscribers.clear()

        for sub in subs:
            sub.close()

        for entry in q_entries:
            await self._teardown_quote_entry(entry)
        for entry in b_entries:
            await self._teardown_bar_entry(entry)

        self._started = False
        self._owner_lock.release()

    def register_subscriber(self, *, kind: str = "ws") -> LiveSubscriber:
        self._ensure_enabled()
        sid = f"{kind}_{uuid.uuid4().hex[:12]}"
        sub = LiveSubscriber(sid, kind=kind, maxlen=self.subscriber_queue_maxlen)
        self._subscribers[sid] = sub
        return sub

    async def _resolve_symbol(self, raw: str) -> InstrumentIdentity:
        norm = str(raw or "").strip()
        if self.resolver is None:
            raise RuntimeError("No SymbolResolver configured for LiveMarketHub")
        if hasattr(self.resolver, "async_resolve"):
            return await self.resolver.async_resolve(norm)
        return await asyncio.to_thread(self.resolver.resolve, norm)

    # ── Capacity-pressure idle grace eviction ──

    def _stream_capacity_snapshot(self) -> tuple[int, int] | None:
        budget = getattr(self.provider, "budget", None)
        if budget is None or not hasattr(budget, "snapshot"):
            return None
        snap = budget.snapshot()
        in_use_stream = int((snap.get("in_use_by_category") or {}).get("stream", 0))
        max_conn = int(snap.get("max_connections", 4))
        default_max_stream = max(1, max_conn - 1) if max_conn >= 2 else 1
        max_stream = int(getattr(budget, "_max_stream_slots", default_max_stream))
        return in_use_stream, max_stream

    async def _evict_idle_streams_for_slots(
        self,
        needed: int = 1,
        *,
        exclude_quote_symbols: AbstractSet[str] = frozenset(),
        exclude_bar_keys: AbstractSet[tuple[str, str, str, str]] = frozenset(),
    ) -> tuple[bool, int, int]:
        snap = self._stream_capacity_snapshot()
        if snap is None:
            return True, 0, 0
        in_use_stream, max_stream = snap
        need = max(1, int(needed))
        while in_use_stream + need > max_stream:
            candidates: list[tuple[float, str, Any]] = []
            for k, qe in self._quote_entries.items():
                if k in exclude_quote_symbols:
                    continue
                if not qe.subscribers and qe.sub is not None and qe.idle_since_mono is not None:
                    candidates.append((qe.idle_since_mono, f"q:{k}", qe))
            for k, be in self._bar_entries.items():
                if k in exclude_bar_keys:
                    continue
                if not be.subscribers and be.sub is not None and be.idle_since_mono is not None:
                    candidates.append((be.idle_since_mono, f"b:{k}", be))
            if not candidates:
                return False, in_use_stream, max_stream
            candidates.sort(key=lambda item: item[0])
            _ts, tag, victim = candidates[0]
            if tag.startswith("q:"):
                if self._quote_entries.get(victim.canonical_symbol) is victim:
                    self._quote_entries.pop(victim.canonical_symbol, None)
                await self._teardown_quote_entry(victim)
            else:
                if self._bar_entries.get(victim.key) is victim:
                    self._bar_entries.pop(victim.key, None)
                await self._teardown_bar_entry(victim)
            snap = self._stream_capacity_snapshot()
            if snap is None:
                return True, 0, 0
            in_use_stream, max_stream = snap
        return True, in_use_stream, max_stream

    # ── Shared upstream teardown helpers ──

    async def _stop_upstream_handle(
        self,
        sub: Any,
        drain_task: asyncio.Task[Any] | None,
        lease: SlotLease | None,
        label: str,
    ) -> None:
        if sub is not None and callable(getattr(sub, "stop", None)):
            try:
                await asyncio.wait_for(sub.stop(), timeout=self.stop_timeout_sec)
            except BaseException as exc:
                logger.warning("Live %s stop() error: %s", label, redact_secrets(f"{type(exc).__name__}: {exc}"))
        await _cancel_and_await(drain_task, timeout_sec=self.drain_cancel_timeout_sec)
        if lease is not None:
            try:
                lease.release()
            except BaseException:
                pass

    def _broadcast_quote_entry(self, entry: _QuoteStreamEntry, event: dict[str, Any]) -> None:
        for sub in list(entry.subscribers.values()):
            before = sub.dropped_slow_events
            sub.deliver(event)
            self._total_dropped_slow += sub.dropped_slow_events - before

    def _broadcast_bar_entry(self, entry: _BarStreamEntry, event: dict[str, Any]) -> None:
        for sub in list(entry.subscribers.values()):
            before = sub.dropped_slow_events
            sub.deliver(event)
            self._total_dropped_slow += sub.dropped_slow_events - before

    # ── Quote subscriptions ──

    def _capacity_error(self, in_use: int, max_stream: int, symbol: str | None) -> LiveCapacityExceededError:
        return LiveCapacityExceededError(
            f"Live stream capacity reached ({in_use}/{max_stream} active streams; "
            "1 slot reserved for historical/backfill). Unsubscribe a symbol first.",
            max_stream_slots=max_stream,
            in_use_stream_slots=in_use,
            symbol=symbol,
        )

    def _entry_needs_new_stream(self, entry: Any) -> bool:
        if entry is None:
            return True
        if entry.connecting:
            return False
        if entry.reconnect_task is not None and not entry.reconnect_task.done():
            return False
        return entry.sub is None or entry.drain_task is None or entry.drain_task.done()

    async def subscribe_quotes(self, subscriber_id: str, symbols: Sequence[str]) -> list[str]:
        self._ensure_enabled()
        subscriber = self._subscribers.get(subscriber_id)
        if subscriber is None:
            raise KeyError(f"Unknown subscriber '{subscriber_id}'")
        # Resolve the entire batch before mutating hub state so errors cannot leak partial subscriptions.
        resolved_idents: list[InstrumentIdentity] = []
        resolved_canons: list[str] = []
        seen_canons: set[str] = set()
        for raw in symbols:
            ident = await self._resolve_symbol(raw)
            canon = ident.canonical_symbol
            if canon in seen_canons:
                continue
            seen_canons.add(canon)
            resolved_idents.append(ident)
            resolved_canons.append(canon)

        needed_new = 0
        first_new_sym: str | None = None
        for ident in resolved_idents:
            existing = self._quote_entries.get(ident.canonical_symbol)
            if self._entry_needs_new_stream(existing):
                needed_new += 1
                if first_new_sym is None:
                    first_new_sym = ident.canonical_symbol
        if needed_new > 0:
            ok_cap, in_use, max_stream = await self._evict_idle_streams_for_slots(
                needed_new, exclude_quote_symbols=seen_canons
            )
            if not ok_cap:
                raise self._capacity_error(in_use, max_stream, first_new_sym)

        attached: list[tuple[_QuoteStreamEntry, bool, bool]] = []
        for ident in resolved_idents:
            canon = ident.canonical_symbol
            entry = self._quote_entries.get(canon)
            if entry is None:
                entry = _QuoteStreamEntry(
                    canonical_symbol=canon,
                    identity=ident,
                    calendar=_resolve_calendar(ident),
                    pending_queue=asyncio.Queue(maxsize=self.pending_queue_maxlen),
                    feed_delay_sec=ident.feed_delay_sec,
                )
                self._quote_entries[canon] = entry
            is_new_for_sub = subscriber_id not in entry.subscribers
            entry.subscribers[subscriber_id] = subscriber
            subscriber.quote_keys.add(canon)
            entry.idle_since_mono = None
            if entry.grace_task is not None:
                await _cancel_and_await(entry.grace_task, timeout_sec=0.5)
                entry.grace_task = None
            opened_here = False
            attached.append((entry, is_new_for_sub, opened_here))

            # Avoid blocking on a slow in-flight initial connect or reconnect that already owns this entry.
            in_flight = entry.connecting or (entry.reconnect_task is not None and not entry.reconnect_task.done())
            if in_flight and entry.start_lock.locked():
                pass
            else:
                rollback_err: LiveCapacityExceededError | None = None
                async with entry.start_lock:
                    if entry.sub is not None and (entry.drain_task is None or entry.drain_task.done()):
                        dead_sub, dead_drain, dead_lease = entry.sub, entry.drain_task, entry.lease
                        entry.sub, entry.drain_task, entry.lease = None, None, None
                        await self._stop_upstream_handle(dead_sub, dead_drain, dead_lease, f"quote:{canon}:dead")
                    if entry.sub is not None:
                        if entry.state == "GRACE_IDLE":
                            entry.state = "STREAMING"
                    elif (
                        not entry.connecting
                        and (entry.reconnect_task is None or entry.reconnect_task.done())
                        and not entry.stopping
                        and not self._shutting_down
                    ):
                        ok_cap, in_use, max_stream = await self._evict_idle_streams_for_slots(
                            1, exclude_quote_symbols=seen_canons
                        )
                        if not ok_cap:
                            rollback_err = self._capacity_error(in_use, max_stream, canon)
                        else:
                            await self._connect_quote_entry(entry, initial=True)
                            opened_here = entry.sub is not None
                            attached[-1] = (entry, is_new_for_sub, opened_here)
                if rollback_err is not None:
                    for att_entry, att_is_new, att_opened_here in reversed(attached):
                        if not att_is_new:
                            continue
                        att_entry.subscribers.pop(subscriber_id, None)
                        subscriber.quote_keys.discard(att_entry.canonical_symbol)
                        if not att_entry.subscribers and not att_entry.stopping:
                            if att_opened_here or (
                                att_entry.sub is None
                                and not att_entry.connecting
                                and (att_entry.reconnect_task is None or att_entry.reconnect_task.done())
                            ):
                                if self._quote_entries.get(att_entry.canonical_symbol) is att_entry:
                                    self._quote_entries.pop(att_entry.canonical_symbol, None)
                                await self._teardown_quote_entry(att_entry)
                            elif att_entry.grace_task is None:
                                att_entry.state = "GRACE_IDLE"
                                att_entry.idle_since_mono = self._mono_fn()
                                att_entry.grace_task = asyncio.create_task(self._quote_grace_expire(att_entry))
                    raise rollback_err
            if is_new_for_sub and entry.last_quote_event is not None:
                before = subscriber.dropped_slow_events
                subscriber.deliver(dict(entry.last_quote_event))
                self._total_dropped_slow += subscriber.dropped_slow_events - before
        return resolved_canons

    async def unsubscribe_quotes(
        self,
        subscriber_id: str,
        symbols: Sequence[str] | None = None,
    ) -> list[str]:
        subscriber = self._subscribers.get(subscriber_id)
        if subscriber is None:
            return []
        targets = list(subscriber.quote_keys) if symbols is None else []
        if symbols is not None:
            for raw in symbols:
                try:
                    ident = await self._resolve_symbol(raw)
                    targets.append(ident.canonical_symbol)
                except Exception:
                    cleaned = str(raw or "").strip().upper()
                    if cleaned:
                        targets.append(cleaned)
        removed: list[str] = []
        for canon in dict.fromkeys(targets):
            subscriber.quote_keys.discard(canon)
            entry = self._quote_entries.get(canon)
            if entry is None:
                continue
            if entry.subscribers.pop(subscriber_id, None) is not None:
                removed.append(canon)
            if not entry.subscribers and entry.grace_task is None and not entry.stopping:
                entry.state = "GRACE_IDLE"
                entry.idle_since_mono = self._mono_fn()
                entry.grace_task = asyncio.create_task(self._quote_grace_expire(entry))
        return removed

    async def _quote_grace_expire(self, entry: _QuoteStreamEntry) -> None:
        try:
            await self._sleep_async(self.idle_grace_sec)
        except asyncio.CancelledError:
            return
        if entry.subscribers or entry.stopping or self._shutting_down:
            return
        entry.grace_task = None
        if self._quote_entries.get(entry.canonical_symbol) is entry:
            self._quote_entries.pop(entry.canonical_symbol, None)
        await self._teardown_quote_entry(entry)

    async def _connect_quote_entry(
        self,
        entry: _QuoteStreamEntry,
        *,
        initial: bool = False,
        schedule_on_error: bool = True,
    ) -> bool:
        entry.connecting = True
        try:
            ok_cap, in_use, max_stream = await self._evict_idle_streams_for_slots(
                1, exclude_quote_symbols={entry.canonical_symbol}
            )
            if not ok_cap:
                entry.state = "BACKOFF_WAIT"
                self._broadcast_quote_entry(
                    entry,
                    {
                        "type": "stream_status",
                        "stream": "quotes",
                        "symbol": entry.canonical_symbol,
                        "state": "capacity_exceeded",
                        "max_stream_slots": max_stream,
                        "in_use_stream_slots": in_use,
                        "detail": f"Stream capacity reached ({in_use}/{max_stream} active streams); waiting for free slot.",
                    },
                )
                if schedule_on_error and not entry.stopping and not self._shutting_down and entry.subscribers:
                    self._schedule_quote_reconnect(entry, entry.generation)
                return False
            entry.generation += 1
            gen = entry.generation
            entry.state = "CONNECTING" if initial else "RECONNECTING"
            if entry.consumer_task is None or entry.consumer_task.done():
                entry.consumer_task = asyncio.create_task(self._quote_consumer_loop(entry))

            def _on_quote_cb(tick: Any) -> None:
                try:
                    raw = _extract_quote_raw(tick)
                    raw["receipt"] = self._clock_fn().astimezone(UTC)
                    self._schedule_on_loop(lambda r=raw, g=gen: self._enqueue_quote_raw(entry, r, g))
                except Exception as exc:
                    entry.callback_errors += 1
                    self._total_callback_errors += 1
                    logger.warning("Quote callback error for %s: %s", entry.canonical_symbol, redact_secrets(str(exc)))

            try:
                sub, lease, srv_name, ident = await self.provider.async_subscribe_quotes(
                    entry.canonical_symbol,
                    callback=_on_quote_cb,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                entry.state = "BACKOFF_WAIT"
                self._broadcast_quote_entry(
                    entry,
                    {
                        "type": "stream_status",
                        "stream": "quotes",
                        "symbol": entry.canonical_symbol,
                        "state": "reconnecting",
                        "detail": redact_secrets(f"{type(exc).__name__}: {exc}"),
                    },
                )
                if schedule_on_error and not entry.stopping and not self._shutting_down and entry.subscribers:
                    self._schedule_quote_reconnect(entry, gen)
                return False

            if entry.stopping or self._shutting_down or entry.generation != gen:
                await self._stop_upstream_handle(sub, None, lease, f"quote:{entry.canonical_symbol}:stale")
                return False

            entry.sub = sub
            entry.lease = lease
            entry.data_server = srv_name
            entry.identity = ident
            if ident.feed_delay_sec is not None:
                entry.feed_delay_sec = ident.feed_delay_sec
            entry.state = "STREAMING"
            entry.backoff_attempt = 0
            entry.last_valid_quote_mono = self._mono_fn()
            entry.drain_task = asyncio.create_task(self._drain_quote_iterator(entry, sub, gen))
            if entry.watchdog_task is None or entry.watchdog_task.done():
                entry.watchdog_task = asyncio.create_task(self._quote_watchdog_loop(entry))
            return True
        finally:
            entry.connecting = False

    def _enqueue_quote_raw(self, entry: _QuoteStreamEntry, raw: dict[str, Any], gen: int) -> None:
        if entry.stopping or self._shutting_down or entry.generation != gen:
            return
        try:
            entry.pending_queue.put_nowait(raw)
        except asyncio.QueueFull:
            try:
                entry.pending_queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            try:
                entry.pending_queue.put_nowait(raw)
            except asyncio.QueueFull:
                pass

    async def _drain_quote_iterator(self, entry: _QuoteStreamEntry, sub: Any, gen: int) -> None:
        try:
            async for _ in sub:
                entry.drained_events += 1
                self._total_drained += 1
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.warning("Quote iterator error for %s: %s", entry.canonical_symbol, redact_secrets(str(exc)))
        if entry.stopping or self._shutting_down or entry.generation != gen:
            return
        if entry.subscribers:
            self._schedule_quote_reconnect(entry, gen)
            return
        # Clean up dead idle handles immediately so grace-window resubscribers never attach to an EOF socket.
        async with entry.start_lock:
            if entry.stopping or self._shutting_down or entry.generation != gen:
                return
            if entry.subscribers:
                self._schedule_quote_reconnect(entry, gen)
                return
            if entry.sub is sub:
                old_lease = entry.lease
                entry.sub = None
                entry.lease = None
                if entry.drain_task is asyncio.current_task():
                    entry.drain_task = None
                entry.state = "DISCONNECTED"
                await _cancel_and_await(entry.watchdog_task, timeout_sec=0.5)
                await _cancel_and_await(entry.consumer_task, timeout_sec=0.5)
                entry.watchdog_task = None
                entry.consumer_task = None
                await self._stop_upstream_handle(sub, None, old_lease, f"quote:{entry.canonical_symbol}:eof_idle")

    async def _quote_consumer_loop(self, entry: _QuoteStreamEntry) -> None:
        try:
            while not entry.stopping and not self._shutting_down:
                raw = await entry.pending_queue.get()
                self._process_quote_raw(entry, raw)
        except asyncio.CancelledError:
            return

    def _process_quote_raw(self, entry: _QuoteStreamEntry, raw: dict[str, Any]) -> None:
        if not _symbol_matches(str(raw.get("symbol") or ""), entry.identity):
            entry.invalid_events += 1
            self._total_invalid_quotes += 1
            return
        price = _finite_float(raw.get("price"))
        ts_int = _strict_int_ts(raw.get("timestamp"))
        if price is None or price <= 0.0 or ts_int is None:
            entry.invalid_events += 1
            self._total_invalid_quotes += 1
            return
        # Reject older quote timestamps before mutating freshness or cached price (non-monotonic upstream guard).
        if entry.last_quote_ts is not None and ts_int < entry.last_quote_ts:
            entry.invalid_events += 1
            self._total_invalid_quotes += 1
            return
        bid_raw = _finite_float(raw.get("bid"))
        ask_raw = _finite_float(raw.get("ask"))
        bid = bid_raw if (bid_raw is not None and bid_raw > 0.0) else None
        ask = ask_raw if (ask_raw is not None and ask_raw > 0.0) else None
        vol_raw = _finite_float(raw.get("volume"))
        volume = vol_raw if (vol_raw is not None and vol_raw >= 0.0) else None
        change = _finite_float(raw.get("change"))
        change_pct = _finite_float(raw.get("change_percent"))

        dedup_key = (entry.canonical_symbol, ts_int, price, bid, ask, volume)
        if dedup_key == entry.last_dedup_key:
            entry.duplicate_events += 1
            self._total_dup_quotes += 1
            return
        entry.last_dedup_key = dedup_key
        entry.last_quote_ts = ts_int
        entry.last_valid_quote_mono = self._mono_fn()
        entry.is_stale = False

        now_utc = self._clock_fn().astimezone(UTC)
        event = {
            "type": "quote",
            "symbol": entry.canonical_symbol,
            "timestamp": ts_int,
            "date": dt.datetime.fromtimestamp(ts_int, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "received_at_utc": raw.get("receipt", now_utc).isoformat(),
            # The pinned binding can synthesize lp_time. A new timestamp alone proves nothing.
            "timestamp_trusted": raw.get("timestamp_trusted") is True,
            "market_activity": (
                raw.get("timestamp_trusted") is not False
                and entry.last_quote_event is not None
                and ts_int > entry.last_quote_event["timestamp"]
                and (price != entry.last_quote_event["price"] or (
                    volume is not None and entry.last_quote_event["volume"] is not None
                    and volume > entry.last_quote_event["volume"]
                ))
            ),
            "price": price,
            "volume": volume,
            "bid": bid,
            "ask": ask,
            "change": change,
            "change_percent": change_pct,
            "is_stale": False,
            "feed_delay_sec": entry.feed_delay_sec,
            "data_server": entry.data_server,
        }
        entry.last_quote_event = event
        self._broadcast_quote_entry(entry, event)

    async def _quote_watchdog_loop(self, entry: _QuoteStreamEntry) -> None:
        try:
            while not entry.stopping and not self._shutting_down:
                await self._sleep_async(self.stale_check_interval_sec)
                if entry.stopping or self._shutting_down or not entry.subscribers:
                    continue
                if entry.state != "STREAMING" or entry.last_valid_quote_mono is None:
                    continue
                if not _is_market_open(entry.calendar, self._clock_fn(), "regular"):
                    continue
                elapsed = self._mono_fn() - entry.last_valid_quote_mono
                if elapsed > self.stale_threshold_sec:
                    entry.is_stale = True
                    entry.state = "STALE_WATCHDOG"
                    self._broadcast_quote_entry(
                        entry,
                        {
                            "type": "stream_status",
                            "stream": "quotes",
                            "symbol": entry.canonical_symbol,
                            "state": "stale",
                            "is_stale": True,
                            "detail": f"No valid quote received for {elapsed:.1f}s during open session.",
                        },
                    )
                    if entry.last_quote_event is not None:
                        stale_ev = {**entry.last_quote_event, "is_stale": True}
                        entry.last_quote_event = stale_ev
                        self._broadcast_quote_entry(entry, stale_ev)
                    self._schedule_quote_reconnect(entry, entry.generation)
        except asyncio.CancelledError:
            return

    def _schedule_quote_reconnect(self, entry: _QuoteStreamEntry, expected_gen: int) -> None:
        if entry.stopping or self._shutting_down or entry.generation != expected_gen:
            return
        if entry.reconnect_task is not None and not entry.reconnect_task.done():
            return
        entry.reconnect_task = asyncio.create_task(self._reconnect_quote_entry(entry, expected_gen))

    async def _reconnect_quote_entry(self, entry: _QuoteStreamEntry, failed_gen: int) -> None:
        current = asyncio.current_task()
        try:
            if entry.stopping or self._shutting_down or entry.generation != failed_gen:
                return
            entry.generation += 1
            old_sub, old_drain, old_lease = entry.sub, entry.drain_task, entry.lease
            entry.sub, entry.drain_task, entry.lease = None, None, None
            entry.state = "RECONNECTING"
            entry.reconnect_count += 1
            self._total_reconnects += 1
            await self._stop_upstream_handle(old_sub, old_drain, old_lease, f"quote:{entry.canonical_symbol}")
            while not entry.stopping and not self._shutting_down and entry.subscribers:
                delay = self._compute_backoff(entry.backoff_attempt)
                entry.backoff_attempt += 1
                entry.state = "BACKOFF_WAIT"
                await self._sleep_async(delay)
                if entry.stopping or self._shutting_down or not entry.subscribers:
                    return
                async with entry.start_lock:
                    if entry.stopping or self._shutting_down or not entry.subscribers:
                        return
                    if entry.sub is not None and entry.drain_task is not None and not entry.drain_task.done():
                        return
                    ok = await self._connect_quote_entry(entry, initial=False, schedule_on_error=False)
                if ok:
                    return
                if not entry.stopping and not self._shutting_down and entry.subscribers:
                    entry.reconnect_count += 1
                    self._total_reconnects += 1
        except asyncio.CancelledError:
            return
        finally:
            if entry.reconnect_task is current:
                entry.reconnect_task = None

    async def _teardown_quote_entry(self, entry: _QuoteStreamEntry) -> None:
        entry.stopping = True
        entry.generation += 1
        await _cancel_and_await(entry.grace_task, timeout_sec=0.5)
        await _cancel_and_await(entry.watchdog_task, timeout_sec=0.5)
        await _cancel_and_await(entry.reconnect_task, timeout_sec=self.stop_timeout_sec + self.drain_cancel_timeout_sec)
        old_sub, old_drain, old_lease = entry.sub, entry.drain_task, entry.lease
        entry.sub, entry.drain_task, entry.lease = None, None, None
        await self._stop_upstream_handle(old_sub, old_drain, old_lease, f"quote:{entry.canonical_symbol}")
        await _cancel_and_await(entry.consumer_task, timeout_sec=0.5)
        entry.grace_task = None
        entry.watchdog_task = None
        entry.reconnect_task = None
        entry.consumer_task = None
        entry.state = "STOPPED"

    # ── Bar subscriptions (WS for regular; calendar-aligned polling for extended) ──

    async def subscribe_bars(
        self,
        subscriber_id: str,
        symbol: str,
        interval: str = "1m",
        session_type: str = "regular",
        *, adjustment: str = "dividends",
    ) -> dict[str, Any]:
        self._ensure_enabled()
        subscriber = self._subscribers.get(subscriber_id)
        if subscriber is None:
            raise KeyError(f"Unknown subscriber '{subscriber_id}'")
        norm_iv = normalize_interval(interval)
        norm_sess = normalize_session(session_type)
        ident = await self._resolve_symbol(symbol)
        key = (ident.canonical_symbol, norm_iv, norm_sess, normalize_adjustment(adjustment))
        transport = "poll_historical" if norm_sess in _POLL_SESSIONS else "ws_stream"

        entry = self._bar_entries.get(key)
        if entry is None:
            entry = _BarStreamEntry(
                key=key,
                canonical_symbol=ident.canonical_symbol,
                interval=norm_iv,
                session_type=norm_sess,
                identity=ident,
                calendar=_resolve_calendar(ident),
                live_transport=transport,
                adjustment=key[3],
                reconcile_buffer_maxlen=self.reconcile_buffer_maxlen,
                pending_queue_maxlen=self.pending_queue_maxlen,
                feed_delay_sec=ident.feed_delay_sec,
            )
            self._bar_entries[key] = entry
        is_new_for_sub = subscriber_id not in entry.subscribers
        entry.subscribers[subscriber_id] = subscriber
        subscriber.bar_keys.add(key)
        entry.idle_since_mono = None
        if entry.grace_task is not None:
            await _cancel_and_await(entry.grace_task, timeout_sec=0.5)
            entry.grace_task = None

        # Avoid blocking on a slow in-flight initial connect or reconnect that already owns this entry.
        in_flight = entry.connecting or (entry.reconnect_task is not None and not entry.reconnect_task.done())
        if entry.live_transport != "poll_historical" and in_flight and entry.start_lock.locked():
            pass
        else:
            rollback_err: LiveCapacityExceededError | None = None
            async with entry.start_lock:
                if entry.live_transport == "poll_historical":
                    if entry.state == "GRACE_IDLE":
                        entry.state = "POLL_STREAMING"
                    if (entry.poll_task is None or entry.poll_task.done()) and not entry.stopping and not self._shutting_down:
                        await self._start_poll_bar_entry(entry)
                else:
                    if entry.sub is not None and (entry.drain_task is None or entry.drain_task.done()):
                        dead_sub, dead_drain, dead_lease = entry.sub, entry.drain_task, entry.lease
                        entry.sub, entry.drain_task, entry.lease = None, None, None
                        await self._stop_upstream_handle(dead_sub, dead_drain, dead_lease, f"bar:{entry.canonical_symbol}:dead")
                    if entry.sub is not None:
                        if entry.state == "GRACE_IDLE":
                            entry.state = (
                                "BOOTSTRAPPING"
                                if (entry.current_forming_bar is None and entry.bootstrap_cutoff_ts is not None)
                                else "STREAMING"
                            )
                    elif (
                        not entry.connecting
                        and (entry.reconnect_task is None or entry.reconnect_task.done())
                        and not entry.stopping
                        and not self._shutting_down
                    ):
                        ok_cap, in_use, max_stream = await self._evict_idle_streams_for_slots(
                            1, exclude_bar_keys={key}
                        )
                        if not ok_cap:
                            rollback_err = self._capacity_error(in_use, max_stream, entry.canonical_symbol)
                        else:
                            await self._connect_bar_entry(entry, is_reconnect=entry.bootstrapped)
            if rollback_err is not None:
                if is_new_for_sub:
                    entry.subscribers.pop(subscriber_id, None)
                    subscriber.bar_keys.discard(key)
                if not entry.subscribers and not entry.stopping:
                    if (
                        entry.sub is None
                        and not entry.connecting
                        and (entry.reconnect_task is None or entry.reconnect_task.done())
                    ):
                        if self._bar_entries.get(key) is entry:
                            self._bar_entries.pop(key, None)
                        await self._teardown_bar_entry(entry)
                    elif entry.grace_task is None:
                        if entry.state not in ("BACKFILLING", "CONNECTING", "RECONNECTING"):
                            entry.state = "GRACE_IDLE"
                        entry.idle_since_mono = self._mono_fn()
                        entry.grace_task = asyncio.create_task(self._bar_grace_expire(entry))
                raise rollback_err

        return {
            "symbol": entry.canonical_symbol,
            "interval": entry.interval,
            "session_type": entry.session_type,
            "live_transport": entry.live_transport,
            "state": entry.state,
        }

    async def unsubscribe_bars(
        self,
        subscriber_id: str,
        symbol: str,
        interval: str = "1m",
        session_type: str = "regular",
        *, adjustment: str = "dividends",
    ) -> bool:
        subscriber = self._subscribers.get(subscriber_id)
        if subscriber is None:
            return False
        norm_iv = normalize_interval(interval)
        norm_sess = normalize_session(session_type)
        try:
            ident = await self._resolve_symbol(symbol)
            canon = ident.canonical_symbol
        except Exception:
            canon = str(symbol or "").strip().upper()
        key = (canon, norm_iv, norm_sess, normalize_adjustment(adjustment))
        subscriber.bar_keys.discard(key)
        entry = self._bar_entries.get(key)
        if entry is None:
            return False
        removed = entry.subscribers.pop(subscriber_id, None) is not None
        if not entry.subscribers and entry.grace_task is None and not entry.stopping:
            if entry.state not in ("BACKFILLING", "CONNECTING", "RECONNECTING"):
                entry.state = "GRACE_IDLE"
            entry.idle_since_mono = self._mono_fn()
            entry.grace_task = asyncio.create_task(self._bar_grace_expire(entry))
        return removed

    async def unsubscribe_all(self, subscriber_id: str) -> None:
        subscriber = self._subscribers.pop(subscriber_id, None)
        if subscriber is None:
            return
        subscriber.close()
        for canon in list(subscriber.quote_keys):
            entry = self._quote_entries.get(canon)
            if entry is not None:
                entry.subscribers.pop(subscriber_id, None)
                if not entry.subscribers and entry.grace_task is None and not entry.stopping:
                    entry.state = "GRACE_IDLE"
                    entry.idle_since_mono = self._mono_fn()
                    entry.grace_task = asyncio.create_task(self._quote_grace_expire(entry))
        for key in list(subscriber.bar_keys):
            entry = self._bar_entries.get(key)
            if entry is not None:
                entry.subscribers.pop(subscriber_id, None)
                if not entry.subscribers and entry.grace_task is None and not entry.stopping:
                    if entry.state not in ("BACKFILLING", "CONNECTING", "RECONNECTING"):
                        entry.state = "GRACE_IDLE"
                    entry.idle_since_mono = self._mono_fn()
                    entry.grace_task = asyncio.create_task(self._bar_grace_expire(entry))

    async def _bar_grace_expire(self, entry: _BarStreamEntry) -> None:
        try:
            await self._sleep_async(self.idle_grace_sec)
        except asyncio.CancelledError:
            return
        if entry.subscribers or entry.stopping or self._shutting_down:
            return
        entry.grace_task = None
        if self._bar_entries.get(entry.key) is entry:
            self._bar_entries.pop(entry.key, None)
        await self._teardown_bar_entry(entry)

    def _build_bar_event(
        self,
        entry: _BarStreamEntry,
        bar: dict[str, Any],
        *,
        event_kind: str,
        is_finalized: bool,
        confirmation_tier: str | None = None,
    ) -> dict[str, Any]:
        ts_int = int(bar["timestamp"])
        tf = format_series_timestamp(
            ts_int,
            entry.interval,
            entry.calendar,
            provider_hint=entry.identity.provider_exchange,
        )
        return {
            "type": "bar",
            "symbol": entry.canonical_symbol,
            "interval": entry.interval,
            "session_type": entry.session_type,
            "live_transport": entry.live_transport,
            "event_kind": event_kind,
            "is_finalized": bool(is_finalized),
            "confirmation_tier": confirmation_tier,
            "date": tf["date"],
            "timestamp": tf["timestamp"],
            "exchange_date": tf["exchange_date"],
            "open": float(bar["open"]),
            "high": float(bar["high"]),
            "low": float(bar["low"]),
            "close": float(bar["close"]),
            "volume": bar["volume"],
            "feed_delay_sec": entry.feed_delay_sec,
            "data_server": entry.data_server,
        }

    def _record_finalized(self, entry: _BarStreamEntry, bar: dict[str, Any]) -> None:
        ts_int = int(bar["timestamp"])
        entry.finalized_cache[ts_int] = dict(bar)
        entry.finalized_cache.move_to_end(ts_int)
        while len(entry.finalized_cache) > _FINALIZED_CACHE_MAX:
            entry.finalized_cache.popitem(last=False)
        if entry.last_finalized_bar_ts is None or ts_int > entry.last_finalized_bar_ts:
            entry.last_finalized_bar_ts = ts_int

    def _make_bar_callback(self, entry: _BarStreamEntry, gen: int) -> Callable[[Any], None]:
        def _on_candle_cb(candle: Any) -> None:
            try:
                raw = _extract_bar_raw(candle)
                self._schedule_on_loop(lambda r=raw, g=gen: self._enqueue_bar_raw(entry, r, g))
            except Exception as exc:
                entry.callback_errors += 1
                self._total_callback_errors += 1
                logger.warning("Bar callback error for %s: %s", entry.canonical_symbol, redact_secrets(str(exc)))

        return _on_candle_cb

    def _enqueue_bar_raw(self, entry: _BarStreamEntry, raw: dict[str, Any], gen: int) -> None:
        if entry.stopping or self._shutting_down or entry.generation != gen or entry.pending_overflow:
            return
        if entry.state == "BACKFILLING":
            raw_ts_bf = _strict_int_ts(raw.get("timestamp"))
            # Ignore reconnect create_series snapshot bars already finalized so they cannot trigger false overflow.
            if raw_ts_bf is not None and entry.last_finalized_bar_ts is not None and raw_ts_bf <= entry.last_finalized_bar_ts:
                return
            validated_bf = self._validate_bar_raw(entry, raw)
            if validated_bf is None:
                return
            bf_ts = int(validated_bf["timestamp"])
            if entry.reconcile_buffer and int(entry.reconcile_buffer[-1]["timestamp"]) == bf_ts:
                # Coalesce volatile single-bar forming updates during slow backfill to avoid false overflow.
                entry.reconcile_buffer[-1] = validated_bf
                return
            if len(entry.reconcile_buffer) >= entry.reconcile_buffer.maxlen:
                entry.reconcile_overflow = True
                entry.reconcile_overflow_count += 1
                self._total_reconcile_overflows += 1
            entry.reconcile_buffer.append(validated_bf)
            return
        validated = self._validate_bar_raw(entry, raw)
        if validated is None:
            return
        raw_ts = int(validated["timestamp"])
        if entry.pending_bars:
            tail_ts = int(entry.pending_bars[-1]["timestamp"])
            if tail_ts == raw_ts:
                # Coalesce consecutive valid forming updates in-place without losing closed transitions.
                entry.pending_bars[-1] = validated
                entry.pending_event.set()
                return
        if len(entry.pending_bars) >= entry.pending_queue_maxlen:
            entry.pending_bars.clear()
            entry.pending_overflow = True
            entry.state = "RECONNECTING"
            entry.reconcile_overflow_count += 1
            self._total_reconcile_overflows += 1
            self._broadcast_bar_entry(
                entry,
                {
                    "type": "bar_warning",
                    "code": "RECONCILE_OVERFLOW",
                    "symbol": entry.canonical_symbol,
                    "interval": entry.interval,
                    "session_type": entry.session_type,
                    "detail": "Pending bar queue reached capacity; triggering full historical gap recovery.",
                },
            )
            self._schedule_bar_reconnect(entry, gen)
            return
        entry.pending_bars.append(validated)
        entry.pending_event.set()

    async def _connect_bar_entry(
        self,
        entry: _BarStreamEntry,
        *,
        is_reconnect: bool,
        schedule_on_error: bool = True,
    ) -> bool:
        entry.connecting = True
        try:
            ok_cap, in_use, max_stream = await self._evict_idle_streams_for_slots(
                1, exclude_bar_keys={entry.key}
            )
            if not ok_cap:
                entry.state = "BACKOFF_WAIT"
                self._broadcast_bar_entry(
                    entry,
                    {
                        "type": "stream_status",
                        "stream": "bars",
                        "symbol": entry.canonical_symbol,
                        "interval": entry.interval,
                        "session_type": entry.session_type,
                        "state": "capacity_exceeded",
                        "max_stream_slots": max_stream,
                        "in_use_stream_slots": in_use,
                        "detail": f"Stream capacity reached ({in_use}/{max_stream} active streams); waiting for free slot.",
                    },
                )
                if schedule_on_error and not entry.stopping and not self._shutting_down and entry.subscribers:
                    self._schedule_bar_reconnect(entry, entry.generation)
                return False
            await _cancel_and_await(entry.verify_task, timeout_sec=0.2)
            entry.verify_task = None
            entry.verify_target_ts = None
            entry.verify_gen = None
            entry.generation += 1
            gen = entry.generation
            entry.state = "BACKFILLING" if is_reconnect else "CONNECTING"
            if is_reconnect:
                entry.reconcile_buffer.clear()
                entry.reconcile_overflow = entry.pending_overflow
                entry.pending_overflow = False
            if entry.consumer_task is None or entry.consumer_task.done():
                entry.consumer_task = asyncio.create_task(self._bar_consumer_loop(entry))

            if not is_reconnect:
                try:
                    boot_res = await self.provider.async_get_historical(
                        entry.canonical_symbol,
                        interval=entry.interval,
                        n_bars=5,
                        session_type=entry.session_type,
                        adjustment=entry.adjustment,
                        drop_incomplete_last_bar=True,
                        category="backfill",
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    entry.state = "BACKOFF_WAIT"
                    self._broadcast_bar_entry(
                        entry,
                        {
                            "type": "stream_status",
                            "stream": "bars",
                            "symbol": entry.canonical_symbol,
                            "interval": entry.interval,
                            "session_type": entry.session_type,
                            "state": "reconnecting",
                            "detail": redact_secrets(f"Bootstrap prefetch failed: {type(exc).__name__}: {exc}"),
                        },
                    )
                    if schedule_on_error and not entry.stopping and not self._shutting_down and entry.subscribers:
                        self._schedule_bar_reconnect(entry, gen)
                    return False
                if entry.stopping or self._shutting_down or entry.generation != gen:
                    return False
                confirmed, _newest_ts, _last_ok = _extract_confirmed_bars(boot_res)
                entry.data_server = getattr(boot_res, "data_server", entry.data_server)
                if getattr(boot_res, "feed_delay_sec", None) is not None:
                    entry.feed_delay_sec = boot_res.feed_delay_sec
                cutoff = confirmed[-1]["timestamp"] if confirmed else 0
                if entry.last_finalized_bar_ts is not None:
                    cutoff = max(cutoff, entry.last_finalized_bar_ts)
                entry.bootstrap_cutoff_ts = cutoff
                entry.bootstrapped = True
                for cbar in confirmed:
                    if entry.last_finalized_bar_ts is None or cbar["timestamp"] > entry.last_finalized_bar_ts:
                        self._record_finalized(entry, cbar)
                # Enter BOOTSTRAPPING before subscribe_bars so synchronous setup callbacks classify as bootstrap.
                entry.state = "BOOTSTRAPPING"

            on_cb = self._make_bar_callback(entry, gen)
            try:
                sub, lease, srv_name, ident = await self.provider.async_subscribe_bars(
                    entry.canonical_symbol,
                    interval=entry.interval,
                    callback=on_cb,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                entry.state = "BACKOFF_WAIT"
                self._broadcast_bar_entry(
                    entry,
                    {
                        "type": "stream_status",
                        "stream": "bars",
                        "symbol": entry.canonical_symbol,
                        "interval": entry.interval,
                        "session_type": entry.session_type,
                        "state": "reconnecting",
                        "detail": redact_secrets(f"{type(exc).__name__}: {exc}"),
                    },
                )
                if schedule_on_error and not entry.stopping and not self._shutting_down and entry.subscribers:
                    self._schedule_bar_reconnect(entry, gen)
                return False

            if entry.stopping or self._shutting_down or entry.generation != gen:
                await self._stop_upstream_handle(sub, None, lease, f"bar:{entry.canonical_symbol}:stale")
                return False

            entry.sub = sub
            entry.lease = lease
            entry.data_server = srv_name
            entry.identity = ident
            if ident.feed_delay_sec is not None:
                entry.feed_delay_sec = ident.feed_delay_sec
            entry.last_event_mono = self._mono_fn()
            entry.drain_task = asyncio.create_task(self._drain_bar_iterator(entry, sub, gen))

            ok = await self._run_reconnect_backfill(entry, gen) if is_reconnect else True
            if ok:
                # Yield once so an EOF or pending_overflow queued on the subscription surfaces before returning.
                await asyncio.sleep(0)
            drain_dead = entry.drain_task is None or entry.drain_task.done()
            if not ok or drain_dead or entry.pending_overflow:
                if entry.generation == gen:
                    entry.generation += 1
                    old_sub, old_drain, old_lease = entry.sub, entry.drain_task, entry.lease
                    entry.sub, entry.drain_task, entry.lease = None, None, None
                    await _cancel_and_await(entry.verify_task, timeout_sec=0.2)
                    entry.verify_task = None
                    entry.verify_target_ts = None
                    entry.verify_gen = None
                    await self._stop_upstream_handle(old_sub, old_drain, old_lease, f"bar:{entry.canonical_symbol}:bf_retry")
                if schedule_on_error and not entry.stopping and not self._shutting_down and entry.subscribers:
                    self._schedule_bar_reconnect(entry, entry.generation)
                return False
            entry.backoff_attempt = 0
            if entry.watchdog_task is None or entry.watchdog_task.done():
                entry.watchdog_task = asyncio.create_task(self._bar_watchdog_loop(entry))
            return True
        finally:
            entry.connecting = False

    async def _run_reconnect_backfill(self, entry: _BarStreamEntry, gen: int) -> bool:
        emitted_overflow_warning = False
        resolved = False
        try:
            passes = 0
            while passes < 3:
                passes += 1
                had_overflow = entry.reconcile_overflow
                if had_overflow and not emitted_overflow_warning:
                    emitted_overflow_warning = True
                    self._broadcast_bar_entry(
                        entry,
                        {
                            "type": "bar_warning",
                            "code": "RECONCILE_OVERFLOW",
                            "symbol": entry.canonical_symbol,
                            "interval": entry.interval,
                            "session_type": entry.session_type,
                            "detail": "Reconciliation buffer overflowed; running full gap recovery from last finalized bar.",
                        },
                    )
                entry.reconcile_overflow = False
                kwargs: dict[str, Any] = {
                    "interval": entry.interval,
                    "session_type": entry.session_type,
                    "adjustment": entry.adjustment,
                    "drop_incomplete_last_bar": True,
                    "category": "backfill",
                }
                if entry.last_finalized_bar_ts is not None:
                    kwargs["start_utc"] = dt.datetime.fromtimestamp(entry.last_finalized_bar_ts, tz=UTC)
                else:
                    kwargs["n_bars"] = 5
                bf_res = await self.provider.async_get_historical(entry.canonical_symbol, **kwargs)
                if entry.stopping or self._shutting_down or entry.generation != gen:
                    return False
                confirmed, _newest_ts, _last_ok = _extract_confirmed_bars(bf_res)
                tier = "reconnect_backfill_overflow" if (had_overflow or emitted_overflow_warning) else "reconnect_backfill"
                for cbar in confirmed:
                    ts_int = cbar["timestamp"]
                    if entry.last_finalized_bar_ts is not None and ts_int <= entry.last_finalized_bar_ts:
                        continue
                    self._record_finalized(entry, cbar)
                    entry.bootstrap_cutoff_ts = max(entry.bootstrap_cutoff_ts or 0, ts_int)
                    if entry.current_forming_bar is not None and entry.current_forming_bar["timestamp"] <= ts_int:
                        entry.current_forming_bar = None
                        await _cancel_and_await(entry.verify_task, timeout_sec=0.2)
                        entry.verify_task = None
                        entry.verify_target_ts = None
                        entry.verify_gen = None
                    self._broadcast_bar_entry(
                        entry,
                        self._build_bar_event(
                            entry, cbar, event_kind="finalized", is_finalized=True, confirmation_tier=tier
                        ),
                    )
                if entry.reconcile_overflow:
                    if not emitted_overflow_warning:
                        emitted_overflow_warning = True
                        self._broadcast_bar_entry(
                            entry,
                            {
                                "type": "bar_warning",
                                "code": "RECONCILE_OVERFLOW",
                                "symbol": entry.canonical_symbol,
                                "interval": entry.interval,
                                "session_type": entry.session_type,
                                "detail": "Reconciliation buffer overflowed during backfill; running full gap recovery.",
                            },
                        )
                    continue
                resolved = True
                break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            entry.state = "BACKOFF_WAIT"
            logger.warning("Bar backfill failed for %s: %s", entry.canonical_symbol, redact_secrets(str(exc)))
            return False

        # Never resume replay while overflow remains unresolved; retain recovery requirement for next attempt.
        if not resolved or entry.reconcile_overflow:
            if not emitted_overflow_warning:
                self._broadcast_bar_entry(
                    entry,
                    {
                        "type": "bar_warning",
                        "code": "RECONCILE_OVERFLOW",
                        "symbol": entry.canonical_symbol,
                        "interval": entry.interval,
                        "session_type": entry.session_type,
                        "detail": "Reconciliation buffer overflowed repeatedly; retaining full gap recovery.",
                    },
                )
            entry.reconcile_buffer.clear()
            entry.reconcile_overflow = True
            entry.pending_overflow = True
            entry.state = "BACKOFF_WAIT"
            return False

        # Replay buffered live callbacks strictly above the backfill high-water mark; keep
        # BOOTSTRAPPING until a bar strictly above cutoff arrives so late reconnect snapshots stay bootstrap.
        buffered = list(entry.reconcile_buffer)
        entry.reconcile_buffer.clear()
        entry.reconcile_overflow = False
        hwm = entry.last_finalized_bar_ts
        if hwm is not None:
            entry.bootstrap_cutoff_ts = max(entry.bootstrap_cutoff_ts or 0, hwm)
        entry.state = "BOOTSTRAPPING"
        for raw in buffered:
            raw_ts = _strict_int_ts(raw.get("timestamp"))
            if hwm is not None and raw_ts is not None and raw_ts <= hwm:
                continue
            self._process_bar_raw(entry, raw, already_validated=True)
        # Restore verification timer for any surviving forming bar after reconnect reconciliation.
        if (
            entry.current_forming_bar is not None
            and not entry.stopping
            and not self._shutting_down
            and entry.generation == gen
            and (entry.verify_task is None or entry.verify_task.done() or entry.verify_gen != gen)
        ):
            self._schedule_verify_timer(entry, int(entry.current_forming_bar["timestamp"]))
        if not entry.subscribers and entry.grace_task is not None and not entry.grace_task.done() and not entry.stopping:
            entry.state = "GRACE_IDLE"
        return True

    async def _drain_bar_iterator(self, entry: _BarStreamEntry, sub: Any, gen: int) -> None:
        try:
            async for _ in sub:
                entry.drained_events += 1
                self._total_drained += 1
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.warning("Bar iterator error for %s: %s", entry.canonical_symbol, redact_secrets(str(exc)))
        if entry.stopping or self._shutting_down or entry.generation != gen:
            return
        if entry.subscribers:
            self._schedule_bar_reconnect(entry, gen)
            return
        # Clean up dead idle handles immediately so grace-window resubscribers never attach to an EOF socket.
        async with entry.start_lock:
            if entry.stopping or self._shutting_down or entry.generation != gen:
                return
            if entry.subscribers:
                self._schedule_bar_reconnect(entry, gen)
                return
            if entry.sub is sub:
                old_lease = entry.lease
                entry.sub = None
                entry.lease = None
                if entry.drain_task is asyncio.current_task():
                    entry.drain_task = None
                await _cancel_and_await(entry.verify_task, timeout_sec=0.2)
                await _cancel_and_await(entry.watchdog_task, timeout_sec=0.5)
                await _cancel_and_await(entry.consumer_task, timeout_sec=0.5)
                entry.verify_task = None
                entry.verify_target_ts = None
                entry.verify_gen = None
                entry.watchdog_task = None
                entry.consumer_task = None
                entry.state = "DISCONNECTED"
                await self._stop_upstream_handle(sub, None, old_lease, f"bar:{entry.canonical_symbol}:eof_idle")

    async def _bar_consumer_loop(self, entry: _BarStreamEntry) -> None:
        try:
            while not entry.stopping and not self._shutting_down:
                if entry.pending_overflow:
                    entry.pending_bars.clear()
                    entry.pending_event.clear()
                    await entry.pending_event.wait()
                    continue
                if not entry.pending_bars:
                    entry.pending_event.clear()
                    if not entry.pending_bars:
                        await entry.pending_event.wait()
                        continue
                raw = entry.pending_bars.popleft()
                if entry.pending_overflow:
                    entry.pending_bars.clear()
                    continue
                self._process_bar_raw(entry, raw, already_validated=True)
        except asyncio.CancelledError:
            return

    def _validate_bar_raw(self, entry: _BarStreamEntry, raw: dict[str, Any]) -> dict[str, Any] | None:
        if not _symbol_matches(str(raw.get("symbol") or ""), entry.identity):
            entry.invalid_events += 1
            self._total_invalid_bars += 1
            return None
        ts_int = _strict_int_ts(raw.get("timestamp"))
        op = _finite_float(raw.get("open"))
        hi = _finite_float(raw.get("high"))
        lo = _finite_float(raw.get("low"))
        cl = _finite_float(raw.get("close"))
        vol_val = raw.get("volume")
        if vol_val is None:
            vol: float | None = None
        else:
            vol = _finite_float(vol_val)
            if vol is None or vol < 0.0:
                entry.invalid_events += 1
                self._total_invalid_bars += 1
                return None
        if ts_int is None or op is None or hi is None or lo is None or cl is None:
            entry.invalid_events += 1
            self._total_invalid_bars += 1
            return None
        if op <= 0.0 or cl <= 0.0 or hi < lo or hi < max(op, cl) - _OHLC_TOL or lo > min(op, cl) + _OHLC_TOL:
            entry.invalid_events += 1
            self._total_invalid_bars += 1
            return None
        return {
            "timestamp": ts_int,
            "open": op,
            "high": hi,
            "low": lo,
            "close": cl,
            "volume": vol,
        }

    def _process_bar_raw(
        self,
        entry: _BarStreamEntry,
        raw: dict[str, Any],
        *,
        already_validated: bool = False,
    ) -> None:
        bar = raw if already_validated else self._validate_bar_raw(entry, raw)
        if bar is None:
            return
        entry.last_event_mono = self._mono_fn()
        ts_int = int(bar["timestamp"])

        if entry.state == "BOOTSTRAPPING":
            cutoff = entry.bootstrap_cutoff_ts or 0
            if ts_int <= cutoff:
                self._broadcast_bar_entry(
                    entry,
                    self._build_bar_event(entry, bar, event_kind="bootstrap", is_finalized=False),
                )
                return
            # Fall through into STREAMING so any pre-disconnect forming bar is finalized or updated cleanly.
            entry.state = "STREAMING"

        # STREAMING classification
        if (entry.last_finalized_bar_ts is not None and ts_int <= entry.last_finalized_bar_ts) or (
            entry.current_forming_bar is not None and ts_int < int(entry.current_forming_bar["timestamp"])
        ):
            cached = entry.finalized_cache.get(ts_int)
            if cached is not None and _ohlcv_equal(cached, bar):
                entry.duplicate_events += 1
                self._total_dup_bars += 1
                return
            entry.late_correction_events += 1
            self._total_late_corrections += 1
            self._broadcast_bar_entry(
                entry,
                self._build_bar_event(entry, bar, event_kind="late_correction", is_finalized=False),
            )
            return

        cur = entry.current_forming_bar
        if cur is None:
            entry.current_forming_bar = bar
            self._schedule_verify_timer(entry, ts_int)
            self._broadcast_bar_entry(
                entry,
                self._build_bar_event(entry, bar, event_kind="forming", is_finalized=False),
            )
            return

        cur_ts = int(cur["timestamp"])
        if ts_int == cur_ts:
            if entry.verify_task is None or entry.verify_task.done() or entry.verify_gen != entry.generation:
                self._schedule_verify_timer(entry, cur_ts)
            if _ohlcv_equal(cur, bar):
                entry.duplicate_events += 1
                self._total_dup_bars += 1
                return
            entry.current_forming_bar = bar
            self._broadcast_bar_entry(
                entry,
                self._build_bar_event(entry, bar, event_kind="forming", is_finalized=False),
            )
            return

        # Tier 1: next bar arrival immediately finalizes the prior forming bar.
        if entry.verify_task is not None and not entry.verify_task.done():
            entry.verify_task.cancel()
        entry.verify_task = None
        entry.verify_target_ts = None
        entry.verify_gen = None
        if entry.state == "VERIFY_RETRY":
            entry.state = "STREAMING"
        self._record_finalized(entry, cur)
        self._broadcast_bar_entry(
            entry,
            self._build_bar_event(
                entry, cur, event_kind="finalized", is_finalized=True, confirmation_tier="tier1_next_bar"
            ),
        )
        entry.current_forming_bar = bar
        self._schedule_verify_timer(entry, ts_int)
        self._broadcast_bar_entry(
            entry,
            self._build_bar_event(entry, bar, event_kind="forming", is_finalized=False),
        )

    def _schedule_verify_timer(self, entry: _BarStreamEntry, bar_ts: int) -> None:
        if (
            entry.verify_task is not None
            and entry.verify_target_ts == bar_ts
            and entry.verify_gen == entry.generation
            and not entry.verify_task.done()
        ):
            return
        if entry.verify_task is not None and not entry.verify_task.done():
            entry.verify_task.cancel()
        entry.verify_target_ts = bar_ts
        gen = entry.generation
        entry.verify_gen = gen
        entry.verify_task = asyncio.create_task(self._verify_bar_close(entry, bar_ts, gen))

    async def _verify_bar_close(self, entry: _BarStreamEntry, bar_ts: int, gen: int) -> None:
        try:
            close_utc = entry.calendar.bar_close_utc(
                dt.datetime.fromtimestamp(bar_ts, tz=UTC),
                interval=entry.interval,
                session_type=entry.session_type,
                provider_hint=entry.identity.provider_exchange,
            )
            delay_s = max(0, int(entry.feed_delay_sec or 0))
            target_utc = close_utc + dt.timedelta(seconds=delay_s + self.confirm_grace_sec)
            wait_sec = max(0.0, (target_utc - self._clock_fn().astimezone(UTC)).total_seconds())
            if wait_sec > 0:
                await self._sleep_async(wait_sec)

            retry_idx = 0
            while not entry.stopping and not self._shutting_down and entry.generation == gen:
                cur = entry.current_forming_bar
                if cur is None or int(cur["timestamp"]) != bar_ts:
                    return
                if entry.last_finalized_bar_ts is not None and bar_ts <= entry.last_finalized_bar_ts:
                    return
                if entry.subscribers and entry.state == "STREAMING":
                    entry.state = "VERIFY_RETRY"
                try:
                    ver_res = await self.provider.async_get_historical(
                        entry.canonical_symbol,
                        interval=entry.interval,
                        n_bars=5,
                        session_type=entry.session_type,
                        adjustment=entry.adjustment,
                        drop_incomplete_last_bar=True,
                        category="backfill",
                    )
                    confirmed, _newest_ts, _last_ok = _extract_confirmed_bars(ver_res)
                except asyncio.CancelledError:
                    return
                except Exception as exc:
                    logger.warning("Bar verify fetch failed for %s ts=%s: %s", entry.canonical_symbol, bar_ts, redact_secrets(str(exc)))
                    confirmed = []

                if entry.stopping or self._shutting_down or entry.generation != gen:
                    return
                match = next((b for b in confirmed if b["timestamp"] == bar_ts), None)
                if match is not None:
                    cur_now = entry.current_forming_bar
                    if cur_now is not None and int(cur_now["timestamp"]) == bar_ts:
                        entry.current_forming_bar = None
                    if entry.last_finalized_bar_ts is None or bar_ts > entry.last_finalized_bar_ts:
                        self._record_finalized(entry, match)
                        self._broadcast_bar_entry(
                            entry,
                            self._build_bar_event(
                                entry,
                                match,
                                event_kind="finalized",
                                is_finalized=True,
                                confirmation_tier="tier3_historical_verified",
                            ),
                        )
                    if entry.state == "VERIFY_RETRY":
                        entry.state = "STREAMING"
                    return

                if retry_idx >= len(self.verify_retry_delays):
                    entry.unconfirmed_bars_skipped += 1
                    self._total_unconfirmed_skipped += 1
                    logger.warning(
                        "UNCONFIRMED_BAR_SKIPPED for %s %s ts=%s after %d retries",
                        entry.canonical_symbol, entry.interval, bar_ts, retry_idx,
                    )
                    self._broadcast_bar_entry(
                        entry,
                        {
                            "type": "bar_warning",
                            "code": "UNCONFIRMED_BAR_SKIPPED",
                            "symbol": entry.canonical_symbol,
                            "interval": entry.interval,
                            "session_type": entry.session_type,
                            "timestamp": bar_ts,
                            "detail": "Bar completeness could not be verified by historical lookup; skipped without finalizing on elapsed time.",
                        },
                    )
                    if entry.state == "VERIFY_RETRY":
                        entry.state = "STREAMING"
                    return

                backoff = self.verify_retry_delays[retry_idx]
                retry_idx += 1
                await self._sleep_async(backoff)
        except asyncio.CancelledError:
            return
        finally:
            if entry.verify_target_ts == bar_ts and entry.verify_task is asyncio.current_task():
                entry.verify_task = None
                entry.verify_target_ts = None
                entry.verify_gen = None
            if (
                entry.state == "VERIFY_RETRY"
                and not entry.stopping
                and not self._shutting_down
                and entry.generation == gen
                and (entry.verify_task is None or entry.verify_task is asyncio.current_task())
            ):
                entry.state = "STREAMING"

    async def _bar_watchdog_loop(self, entry: _BarStreamEntry) -> None:
        try:
            while not entry.stopping and not self._shutting_down:
                await self._sleep_async(self.stale_check_interval_sec)
                if entry.stopping or self._shutting_down or not entry.subscribers:
                    continue
                if entry.state not in ("STREAMING", "BOOTSTRAPPING") or entry.last_event_mono is None:
                    continue
                if not _is_market_open(entry.calendar, self._clock_fn(), entry.session_type):
                    continue
                elapsed = self._mono_fn() - entry.last_event_mono
                if elapsed > self.stale_threshold_sec:
                    entry.state = "STALE_WATCHDOG"
                    self._broadcast_bar_entry(
                        entry,
                        {
                            "type": "stream_status",
                            "stream": "bars",
                            "symbol": entry.canonical_symbol,
                            "interval": entry.interval,
                            "session_type": entry.session_type,
                            "state": "stale",
                            "detail": f"No bar update received for {elapsed:.1f}s during open session.",
                        },
                    )
                    self._schedule_bar_reconnect(entry, entry.generation)
        except asyncio.CancelledError:
            return

    def _schedule_bar_reconnect(self, entry: _BarStreamEntry, expected_gen: int) -> None:
        if entry.stopping or self._shutting_down or entry.generation != expected_gen:
            return
        if entry.reconnect_task is not None and not entry.reconnect_task.done():
            return
        entry.reconnect_task = asyncio.create_task(self._reconnect_bar_entry(entry, expected_gen))

    async def _reconnect_bar_entry(self, entry: _BarStreamEntry, failed_gen: int) -> None:
        current = asyncio.current_task()
        try:
            if entry.stopping or self._shutting_down or entry.generation != failed_gen:
                return
            entry.generation += 1
            old_sub, old_drain, old_lease = entry.sub, entry.drain_task, entry.lease
            entry.sub, entry.drain_task, entry.lease = None, None, None
            await _cancel_and_await(entry.verify_task, timeout_sec=0.3)
            entry.verify_task = None
            entry.verify_target_ts = None
            entry.verify_gen = None
            entry.state = "RECONNECTING"
            entry.reconnect_count += 1
            self._total_reconnects += 1
            await self._stop_upstream_handle(old_sub, old_drain, old_lease, f"bar:{entry.canonical_symbol}")
            while not entry.stopping and not self._shutting_down and entry.subscribers:
                delay = self._compute_backoff(entry.backoff_attempt)
                entry.backoff_attempt += 1
                entry.state = "BACKOFF_WAIT"
                await self._sleep_async(delay)
                if entry.stopping or self._shutting_down or not entry.subscribers:
                    return
                async with entry.start_lock:
                    if entry.stopping or self._shutting_down or not entry.subscribers:
                        return
                    if entry.sub is not None and entry.drain_task is not None and not entry.drain_task.done():
                        return
                    ok = await self._connect_bar_entry(
                        entry,
                        is_reconnect=entry.bootstrapped,
                        schedule_on_error=False,
                    )
                if ok:
                    return
                if not entry.stopping and not self._shutting_down and entry.subscribers:
                    entry.reconnect_count += 1
                    self._total_reconnects += 1
        except asyncio.CancelledError:
            return
        finally:
            if entry.reconnect_task is current:
                entry.reconnect_task = None

    # ── Calendar-aligned historical polling for Extended / PreMarket / PostMarket ──

    async def _start_poll_bar_entry(self, entry: _BarStreamEntry) -> None:
        entry.generation += 1
        gen = entry.generation
        entry.state = "POLL_STREAMING"
        try:
            boot_res = await self.provider.async_get_historical(
                entry.canonical_symbol,
                interval=entry.interval,
                n_bars=5,
                session_type=entry.session_type,
                adjustment=entry.adjustment,
                drop_incomplete_last_bar=True,
                category="historical",
            )
            confirmed, _newest_ts, _last_ok = _extract_confirmed_bars(boot_res)
            entry.data_server = getattr(boot_res, "data_server", entry.data_server)
            if getattr(boot_res, "feed_delay_sec", None) is not None:
                entry.feed_delay_sec = boot_res.feed_delay_sec
            if confirmed:
                entry.bootstrap_cutoff_ts = confirmed[-1]["timestamp"]
                for cbar in confirmed:
                    self._record_finalized(entry, cbar)
            entry.bootstrapped = True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Extended poll bootstrap failed for %s: %s", entry.canonical_symbol, redact_secrets(str(exc)))
        entry.poll_task = asyncio.create_task(self._poll_bar_loop(entry, gen))

    async def _poll_bar_loop(self, entry: _BarStreamEntry, gen: int) -> None:
        retry_wait_sec: float | None = None
        try:
            while not entry.stopping and not self._shutting_down and entry.generation == gen:
                if retry_wait_sec is not None:
                    wait_sec = retry_wait_sec
                    retry_wait_sec = None
                elif self.poll_interval_override_sec is not None:
                    wait_sec = max(0.0, float(self.poll_interval_override_sec))
                else:
                    target = _next_poll_target_utc(
                        entry.calendar,
                        self._clock_fn(),
                        entry.interval,
                        entry.session_type,
                        feed_delay_sec=entry.feed_delay_sec or 0,
                    )
                    wait_sec = max(0.0, (target - self._clock_fn().astimezone(UTC)).total_seconds())
                if wait_sec > 0:
                    await self._sleep_async(wait_sec)
                if entry.stopping or self._shutting_down or entry.generation != gen:
                    return
                if not entry.subscribers:
                    continue
                poll_kwargs: dict[str, Any] = {
                    "interval": entry.interval,
                    "session_type": entry.session_type,
                    "adjustment": entry.adjustment,
                    "drop_incomplete_last_bar": True,
                    "category": "historical",
                }
                if entry.bootstrapped and entry.last_finalized_bar_ts is not None:
                    poll_kwargs["start_utc"] = dt.datetime.fromtimestamp(entry.last_finalized_bar_ts, tz=UTC)
                else:
                    poll_kwargs["n_bars"] = 5
                try:
                    res = await self.provider.async_get_historical(entry.canonical_symbol, **poll_kwargs)
                except asyncio.CancelledError:
                    return
                except Exception as exc:
                    entry.reconnect_count += 1
                    self._total_reconnects += 1
                    delay = self._compute_backoff(entry.backoff_attempt)
                    entry.backoff_attempt += 1
                    self._broadcast_bar_entry(
                        entry,
                        {
                            "type": "stream_status",
                            "stream": "bars",
                            "symbol": entry.canonical_symbol,
                            "interval": entry.interval,
                            "session_type": entry.session_type,
                            "live_transport": "poll_historical",
                            "state": "reconnecting",
                            "detail": redact_secrets(f"{type(exc).__name__}: {exc}"),
                        },
                    )
                    await self._sleep_async(delay)
                    continue

                entry.backoff_attempt = 0
                entry.data_server = getattr(res, "data_server", entry.data_server)
                if getattr(res, "feed_delay_sec", None) is not None:
                    entry.feed_delay_sec = res.feed_delay_sec
                confirmed, newest_ts, last_ok = _extract_confirmed_bars(res)
                if not entry.bootstrapped:
                    if confirmed:
                        entry.bootstrap_cutoff_ts = confirmed[-1]["timestamp"]
                        for cbar in confirmed:
                            self._record_finalized(entry, cbar)
                    entry.bootstrapped = True
                    continue
                for cbar in confirmed:
                    ts_int = cbar["timestamp"]
                    if entry.last_finalized_bar_ts is not None and ts_int <= entry.last_finalized_bar_ts:
                        continue
                    self._record_finalized(entry, cbar)
                    entry.poll_unconfirmed_ts = None
                    entry.poll_unconfirmed_attempts = 0
                    retry_wait_sec = None
                    self._broadcast_bar_entry(
                        entry,
                        self._build_bar_event(
                            entry,
                            cbar,
                            event_kind="finalized",
                            is_finalized=True,
                            confirmation_tier="poll_historical_verified",
                        ),
                    )
                if newest_ts is not None and last_ok is None:
                    if entry.last_finalized_bar_ts is None or newest_ts > entry.last_finalized_bar_ts:
                        if newest_ts not in entry.poll_skipped_ts:
                            if entry.poll_unconfirmed_ts != newest_ts:
                                entry.poll_unconfirmed_ts = newest_ts
                                entry.poll_unconfirmed_attempts = 1
                            else:
                                entry.poll_unconfirmed_attempts += 1
                            if entry.poll_unconfirmed_attempts > len(self.verify_retry_delays):
                                entry.poll_skipped_ts.add(newest_ts)
                                entry.unconfirmed_bars_skipped += 1
                                self._total_unconfirmed_skipped += 1
                                entry.poll_unconfirmed_ts = None
                                entry.poll_unconfirmed_attempts = 0
                                retry_wait_sec = None
                                self._broadcast_bar_entry(
                                    entry,
                                    {
                                        "type": "bar_warning",
                                        "code": "UNCONFIRMED_BAR_SKIPPED",
                                        "symbol": entry.canonical_symbol,
                                        "interval": entry.interval,
                                        "session_type": entry.session_type,
                                        "timestamp": newest_ts,
                                        "detail": "Extended-session polled bar returned unknown completeness; skipped without finalizing on elapsed time.",
                                    },
                                )
                            else:
                                retry_wait_sec = max(
                                    0.0, float(self.verify_retry_delays[entry.poll_unconfirmed_attempts - 1])
                                )
        except asyncio.CancelledError:
            return

    async def _teardown_bar_entry(self, entry: _BarStreamEntry) -> None:
        entry.stopping = True
        entry.generation += 1
        await _cancel_and_await(entry.grace_task, timeout_sec=0.5)
        await _cancel_and_await(entry.watchdog_task, timeout_sec=0.5)
        await _cancel_and_await(entry.verify_task, timeout_sec=0.5)
        await _cancel_and_await(entry.reconnect_task, timeout_sec=self.stop_timeout_sec + self.drain_cancel_timeout_sec)
        await _cancel_and_await(entry.poll_task, timeout_sec=0.5)
        old_sub, old_drain, old_lease = entry.sub, entry.drain_task, entry.lease
        entry.sub, entry.drain_task, entry.lease = None, None, None
        await self._stop_upstream_handle(old_sub, old_drain, old_lease, f"bar:{entry.canonical_symbol}")
        await _cancel_and_await(entry.consumer_task, timeout_sec=0.5)
        entry.grace_task = None
        entry.watchdog_task = None
        entry.verify_task = None
        entry.verify_target_ts = None
        entry.verify_gen = None
        entry.reconnect_task = None
        entry.poll_task = None
        entry.consumer_task = None
        entry.state = "STOPPED"

    # ── Status & Diagnostics ──

    def get_status(self) -> dict[str, Any]:
        active_ws = sum(1 for s in self._subscribers.values() if s.kind == "ws")
        active_sse = sum(1 for s in self._subscribers.values() if s.kind == "sse")
        q_streams = [
            {
                "symbol": e.canonical_symbol,
                "state": e.state,
                "subscriber_count": len(e.subscribers),
                "is_stale": e.is_stale,
                "feed_delay_sec": e.feed_delay_sec,
                "data_server": e.data_server,
                "drained_events": e.drained_events,
                "reconnect_count": e.reconnect_count,
                "invalid_events": e.invalid_events,
                "duplicate_events": e.duplicate_events,
                "idle_grace_active": e.grace_task is not None and not e.grace_task.done(),
            }
            for e in self._quote_entries.values()
        ]
        b_streams = [
            {
                "symbol": e.canonical_symbol,
                "interval": e.interval,
                "session_type": e.session_type,
                "live_transport": e.live_transport,
                "adjustment": e.adjustment,
                "state": e.state,
                "subscriber_count": len(e.subscribers),
                "feed_delay_sec": e.feed_delay_sec,
                "data_server": e.data_server,
                "bootstrap_cutoff_ts": e.bootstrap_cutoff_ts,
                "last_finalized_bar_ts": e.last_finalized_bar_ts,
                "drained_events": e.drained_events,
                "reconnect_count": e.reconnect_count,
                "invalid_events": e.invalid_events,
                "duplicate_events": e.duplicate_events,
                "late_correction_events": e.late_correction_events,
                "unconfirmed_bars_skipped": e.unconfirmed_bars_skipped,
                "reconcile_overflow_count": e.reconcile_overflow_count,
                "idle_grace_active": e.grace_task is not None and not e.grace_task.done(),
            }
            for e in self._bar_entries.values()
        ]
        pending_drains = sum(
            1 for e in self._quote_entries.values() if e.drain_task is not None and not e.drain_task.done()
        ) + sum(
            1 for e in self._bar_entries.values() if e.drain_task is not None and not e.drain_task.done()
        )
        active_upstream = sum(
            1 for e in self._quote_entries.values() if e.sub is not None
        ) + sum(
            1
            for e in self._bar_entries.values()
            if e.sub is not None or (e.poll_task is not None and not e.poll_task.done())
        )
        delays = [
            d for d in (
                [e.feed_delay_sec for e in self._quote_entries.values()]
                + [e.feed_delay_sec for e in self._bar_entries.values()]
            )
            if d is not None
        ]
        auth_mode, feed_delay_note = self._auth_mode_and_delay_note()
        budget = getattr(self.provider, "budget", None)
        budget_snap = budget.snapshot() if (budget is not None and hasattr(budget, "snapshot")) else None
        cap_snap = self._stream_capacity_snapshot()
        return {
            "live_enabled": self.live_enabled,
            "disabled_reason": self.disabled_reason,
            "worker_lock": self._owner_lock.status_dict(),
            "max_stream_slots": cap_snap[1] if cap_snap is not None else None,
            "active_ws_clients": active_ws,
            "active_sse_clients": active_sse,
            "total_subscribers": len(self._subscribers),
            "active_quote_subscriptions": len(self._quote_entries),
            "active_bar_subscriptions": len(self._bar_entries),
            "active_upstream_subscriptions": active_upstream,
            "pending_drain_tasks": pending_drains,
            "reconnect_count": self._total_reconnects,
            "drained_events": self._total_drained,
            "invalid_quote_events": self._total_invalid_quotes,
            "duplicate_quote_events": self._total_dup_quotes,
            "invalid_bar_events": self._total_invalid_bars,
            "duplicate_bar_events": self._total_dup_bars,
            "late_correction_events": self._total_late_corrections,
            "unconfirmed_bars_skipped": self._total_unconfirmed_skipped,
            "reconcile_overflow_count": self._total_reconcile_overflows,
            "dropped_slow_subscriber_events": self._total_dropped_slow,
            "callback_errors": self._total_callback_errors,
            "auth_mode": auth_mode,
            "feed_delay_sec": max(delays) if delays else None,
            "feed_delay_note": feed_delay_note,
            "connection_budget": budget_snap,
            "quote_streams": q_streams,
            "bar_streams": b_streams,
        }
