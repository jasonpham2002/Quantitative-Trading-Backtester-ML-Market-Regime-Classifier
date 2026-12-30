"""TradingView historical daily data provider, ConnectionBudget & TokenBucket (Phase 1B).

Design invariants:
  - Uses pinned ``tradingview-rs 0.4.7`` directly with zero Polars and zero yfinance fallback.
  - String-keyed internal enum mappings (all 6 PyO3 enums are empirically unhashable).
  - Blacklists ``Interval.ThreeHours`` (upstream ``ThreeHours -> TwoHours`` bug).
  - Phase 1 production ingestion enforces ``interval == "1D"`` (intraday/weekly raise
    ``NotImplementedInPhaseError`` rather than silently substituting daily bars).
  - Exact upstream signatures: ``(symbol, exchange)`` arg order, ``from_timestamp``,
    ``as_dataframe=False``, NO ``to_timestamp``, NO ``timeout_secs``; local ``end_utc`` filtering.
  - Thread-safe, cross-loop ``ConnectionBudget`` (``threading.Lock`` + ``threading.Condition``)
    counting actual upstream connections with cancellation-safe late-grant release and separate
    accounting for persistent streams vs historical/backfill/auth/search operations.
  - Thread-safe ``TokenBucket`` (default 2.0 req/s, burst 4.0) releasing locks before sleeping.
  - Auth-preserving ``DataServer.ProData -> DataServer.Data`` fallback & cookie-to-token refresh
    constructing a fresh ``TradingViewClient(auth_token=..., server=...)``.
  - Secrets are strictly redacted from repr, logs, exceptions, and diagnostics.
  - Native cancellation boundary (verified in ``pyo3-async-runtimes 0.29.0``
    ``src/generic.rs:618-685``): Python ``future_into_py_with_locals`` wraps the Tokio
    future in ``Cancellable::new_with_cancel_rx(fut, cancel_rx)`` triggered by
    ``PyDoneCallback`` on ``py_fut.cancel()``. Python cancellation resolves immediately
    and drops the Tokio future asynchronously; Python cannot synchronously await native
    Tokio socket-drop completion. ``_dispatch_leased`` keeps the ``ConnectionBudget``
    lease held until the Python coroutine/task finishes cleanly.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import datetime as dt
import logging
import os
import random
import re
from numbers import Integral, Real
import threading
import time
from typing import Any, Callable, Coroutine, Sequence, TypeVar

import numpy as np
import pandas as pd

try:
    import tradingview as tv  # type: ignore[import-not-found]
except Exception as _tv_exc:  # pragma: no cover
    tv = None  # type: ignore[assignment]
    _TV_IMPORT_ERR: Exception | None = _tv_exc
else:
    _TV_IMPORT_ERR = None

from tv_symbols import (
    InstrumentIdentity,
    SymbolResolver,
    is_crypto_identity,
    split_canonical_symbol,
    verify_returned_symbol_info,
)

logger = logging.getLogger(__name__)
UTC = dt.timezone.utc
T = TypeVar("T")

ALLOWED_INTERVALS: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h", "1D", "1W")
PHASE1_SUPPORTED_INTERVALS: frozenset[str] = frozenset({"1D"})
SUPPORTED_INTERVALS: frozenset[str] = frozenset(ALLOWED_INTERVALS)
BLACKLISTED_INTERVALS: frozenset[str] = frozenset({"3h", "3H", "180", "180m"})

# Phase 4: String-keyed maps for unhashable PyO3 enums (FinancialPeriod, EconomicImportance)
FUNDAMENTAL_PERIOD_MAP: dict[str, str] = {
    "FY": "FiscalYear",
    "FQ": "FiscalQuarter",
    "FH": "FiscalHalfYear",
    "TTM": "TrailingTwelveMonths",
    "NOAGG": "NoAggregation",
}
ECONOMIC_IMPORTANCE_MAP: dict[str, str] = {
    "low": "Low",
    "medium": "Medium",
    "high": "High",
}
_ECONOMIC_IMPORTANCE_INT: dict[str, int] = {
    "low": -1,
    "medium": 0,
    "high": 1,
}
VERIFIED_FUNDAMENTAL_SPECS: dict[str, str] = {
    "total_revenue": "FQ",
    "earnings_per_share_diluted": "TTM",
    "net_margin": "FQ",
    "return_on_equity": "FQ",
    "free_cash_flow": "FQ",
    "total_debt": "FQ",
    "total_equity": "FQ",
}
UNSUPPORTED_TTM_FUND_IDS: frozenset[str] = frozenset(
    {"return_on_equity", "total_debt", "total_equity"}
)

VALID_PAGINATION_STOPS: frozenset[str] = frozenset(
    {
        "reached_from",
        "reached_max_bars",
        "max_pages",
        "end_of_history",
        "bar_limit",
        "no_more_data",
        "timeout",
        "connection_closed",
    }
)

_INTERVAL_ALIASES: dict[str, str] = {
    "1m": "1m", "1min": "1m", "1": "1m",
    "5m": "5m", "5min": "5m", "5": "5m",
    "15m": "15m", "15min": "15m", "15": "15m",
    "1h": "1h", "60m": "1h", "60": "1h",
    "4h": "4h", "240m": "4h", "240": "4h",
    "1d": "1D", "1D": "1D", "d": "1D", "D": "1D",
    "1w": "1W", "1W": "1W", "w": "1W", "W": "1W", "1wk": "1W",
}
_ADJUSTMENT_CANON: dict[str, str] = {
    "dividends": "dividends", "dividend": "dividends",
    "splits": "splits", "split": "splits",
    "none": "none", "unadjusted": "none",
}
_SESSION_CANON: dict[str, str] = {
    "regular": "regular", "rth": "regular",
    "extended": "extended", "ext": "extended",
    "premarket": "premarket", "pre": "premarket",
    "postmarket": "postmarket", "post": "postmarket",
}
_SERVER_CANON: dict[str, str] = {
    "prodata": "prodata", "pro": "prodata",
    "data": "data",
    "widgetdata": "widgetdata",
    "mobile-data": "mobile-data", "mobiledata": "mobile-data",
}
_BUDGET_CATEGORIES: frozenset[str] = frozenset(
    {"historical", "backfill", "auth", "search", "stream"}
)
_SECRET_RE = re.compile(
    r"(session(?:_signature|_hash)?|auth_token|device_token|token|password|authorization|set-cookie|cookie)\s*[=:]\s*['\"]?[^'\"\s,;}{]+",
    re.IGNORECASE,
)
_BEARER_RE = re.compile(r"(bearer)\s+[A-Za-z0-9._~+/=-]+", re.IGNORECASE)


def redact_secrets(text: str, extra_secrets: Sequence[str | None] = ()) -> str:
    """Removes credential-like tokens/cookies/headers from any error, log, or diagnostic string."""
    out = str(text or "")
    for sec in extra_secrets:
        if sec and len(sec) >= 4:
            out = out.replace(sec, "[REDACTED]")
    out = _BEARER_RE.sub(lambda m: f"{m.group(1)} [REDACTED]", out)
    out = _SECRET_RE.sub(lambda m: f"{m.group(1)}=[REDACTED]", out)
    return out


def _ensure_aware_utc(ts: dt.datetime | None, name: str) -> dt.datetime | None:
    if ts is None:
        return None
    if ts.tzinfo is None:
        raise ValueError(f"{name} must be timezone-aware UTC datetime, got naive {ts!r}")
    return ts.astimezone(UTC)


def _classify_batch_failure_message(msg: str) -> str:
    """Conservatively classifies upstream HistoricalBatch.failed error strings (H-09)."""
    low = str(msg or "").lower()
    if any(k in low for k in ("symbolnotfound", "symbol not found", "valueerror", "invalid", "unsupportedinterval")):
        return "permanent"
    if "authenticationerror" in low or "expired" in low or "unauthorized" in low:
        return "auth_expired" if ("expired" in low or "session" in low) else "permanent_auth"
    if any(k in low for k in ("ratelimiterror", "rate limit", "429", "too many requests")):
        return "transient_rate_limit"
    if any(k in low for k in ("connectionerror", "timeouterror", "timed out", "connection reset", "connection closed", "websocket")):
        return "transient_connection"
    return "uncertain_no_retry"


# ─────────────────────────────────────────────────────────────────────────────
# Error hierarchy
# ─────────────────────────────────────────────────────────────────────────────


class ProviderError(RuntimeError):
    """Base error for TradingViewProvider operations."""


class ProviderAuthError(ProviderError):
    """Authentication or session failure."""


class InvalidCredentialsError(ProviderAuthError):
    """Malformed or rejected credentials/cookies."""


class ExpiredCredentialsError(ProviderAuthError):
    """Expired auth token or cookie session."""


class ProviderRateLimitError(ProviderError):
    """Upstream rate limiting or throttling."""


class ProviderConnectionError(ProviderError):
    """Network/WebSocket connection failure."""


class ProviderTimeoutError(ProviderError):
    """Operation or slot-wait timeout."""


class ProviderSymbolNotFoundError(ProviderError):
    """Requested symbol not found on TradingView."""


class UnsupportedIntervalError(ValueError):
    """Blacklisted or unknown interval (e.g. ``3h``)."""


class NotImplementedInPhaseError(NotImplementedError):
    """Interval/capability scheduled for a later phase (e.g. intraday/weekly in Phase 3)."""


class MalformedOHLCVError(ProviderError):
    """Returned OHLCV data violated integrity invariants."""


class EmptyHistoryError(ProviderError):
    """Provider returned zero bars for the requested instrument/window."""


class PartialHistoryRejectedError(ProviderError):
    """Returned history failed CoverageReport policy."""


class ProviderCancelledError(ProviderError):
    """Cooperative cancellation triggered before dispatch or between waves."""


# ─────────────────────────────────────────────────────────────────────────────
# Config & runtime helpers
# ─────────────────────────────────────────────────────────────────────────────


def normalize_interval(raw: str) -> str:
    s = str(raw or "").strip()
    if s in BLACKLISTED_INTERVALS or s.lower() in {"3h", "180m"}:
        raise UnsupportedIntervalError(
            f"Interval {raw!r} is blacklisted due to upstream Interval.ThreeHours -> TwoHours mapping bug."
        )
    canon = _INTERVAL_ALIASES.get(s) or _INTERVAL_ALIASES.get(s.lower())
    if canon is None:
        raise UnsupportedIntervalError(
            f"Unsupported interval {raw!r}. Allowed: {list(ALLOWED_INTERVALS)}"
        )
    return canon


def normalize_adjustment(raw: str | None) -> str:
    if raw is None:
        return "dividends"
    key = str(raw).strip().lower()
    if key not in _ADJUSTMENT_CANON:
        raise ValueError(f"Unsupported adjustment {raw!r}. Allowed: dividends, splits, none/unadjusted")
    return _ADJUSTMENT_CANON[key]


def resolve_effective_adjustment(identity: InstrumentIdentity, requested: str) -> tuple[str, str | None]:
    req = normalize_adjustment(requested)
    if is_crypto_identity(identity) and req == "dividends":
        return "none", "crypto_unadjusted"
    return req, None


def normalize_session(raw: str | None) -> str:
    if raw is None:
        return "regular"
    key = str(raw).strip().lower()
    if key not in _SESSION_CANON:
        raise ValueError(f"Unsupported session_type {raw!r}. Allowed: regular, extended, premarket, postmarket")
    return _SESSION_CANON[key]


def normalize_server(raw: str | None) -> str:
    if raw is None:
        return "prodata"
    key = str(raw).strip().lower()
    if key not in _SERVER_CANON:
        raise ValueError(f"Unsupported data_server {raw!r}. Allowed: prodata, data, widgetdata, mobile-data")
    return _SERVER_CANON[key]


def _tv_module(explicit: Any = None) -> Any:
    mod = explicit if explicit is not None else tv
    if mod is None:
        raise ProviderError(f"tradingview-rs runtime unavailable: {_TV_IMPORT_ERR}")
    return mod


def _interval_to_enum(interval: str, mod: Any) -> Any:
    mapping = {
        "1m": mod.Interval.OneMinute,
        "5m": mod.Interval.FiveMinutes,
        "15m": mod.Interval.FifteenMinutes,
        "1h": mod.Interval.OneHour,
        "4h": mod.Interval.FourHours,
        "1D": mod.Interval.OneDay,
        "1W": mod.Interval.OneWeek,
    }
    return mapping[interval]


def _adjustment_to_enum(adj: str, mod: Any) -> Any:
    mapping = {
        "dividends": mod.MarketAdjustment.Dividends,
        "splits": mod.MarketAdjustment.Splits,
        "none": mod.MarketAdjustment.Unadjusted,
    }
    return mapping[adj]


def _session_to_enum(session_type: str, mod: Any) -> Any:
    mapping = {
        "regular": mod.SessionType.Regular,
        "extended": mod.SessionType.Extended,
        "premarket": mod.SessionType.PreMarket,
        "postmarket": mod.SessionType.PostMarket,
    }
    return mapping[session_type]


def _server_to_enum(server: str, mod: Any) -> Any:
    mapping = {
        "prodata": mod.DataServer.ProData,
        "data": mod.DataServer.Data,
        "widgetdata": mod.DataServer.WidgetData,
        "mobile-data": mod.DataServer.MobileData,
    }
    return mapping[server]


def normalize_fundamental_period(raw: str | None) -> str:
    key = str(raw or "FQ").strip().upper()
    if key not in FUNDAMENTAL_PERIOD_MAP:
        raise ValueError(
            f"Unsupported fundamental period {raw!r}. Allowed: {sorted(FUNDAMENTAL_PERIOD_MAP)}"
        )
    return key


def normalize_economic_importance(raw: str | int | None) -> str:
    if raw is None:
        return "medium"
    if isinstance(raw, int) and not isinstance(raw, bool):
        rev = {-1: "low", 0: "medium", 1: "high"}
        if raw in rev:
            return rev[raw]
    key = str(raw).strip().lower()
    if key not in ECONOMIC_IMPORTANCE_MAP:
        raise ValueError(
            f"Unsupported economic importance {raw!r}. Allowed: {sorted(ECONOMIC_IMPORTANCE_MAP)}"
        )
    return key


def _fundamental_period_to_enum(period: str, mod: Any) -> Any:
    attr = FUNDAMENTAL_PERIOD_MAP[normalize_fundamental_period(period)]
    return getattr(mod.FinancialPeriod, attr)


def _economic_importance_to_enum(importance: str, mod: Any) -> Any:
    attr = ECONOMIC_IMPORTANCE_MAP[normalize_economic_importance(importance)]
    return getattr(mod.EconomicImportance, attr)


def _importance_to_int(val: Any) -> int:
    raw = getattr(val, "value", val)
    if isinstance(raw, (int, np.integer)) and not isinstance(raw, (bool, np.bool_)) and raw in (-1, 0, 1):
        return int(raw)
    name = getattr(val, "name", val)
    if isinstance(raw, str) and isinstance(name, str) and name.strip().lower() in _ECONOMIC_IMPORTANCE_INT:
        name = name.strip().lower()
        return _ECONOMIC_IMPORTANCE_INT[name]
    raise ProviderError("Invalid raw calendar importance; expected Low/Medium/High or -1/0/1")


def _raw_timestamp_seconds(value: Any, field: str) -> int:
    if not isinstance(value, (int, np.integer)) or isinstance(value, (bool, np.bool_)):
        raise ProviderError(f"Invalid raw {field}; expected integer Unix seconds")
    try:
        stamp = pd.Timestamp(int(value), unit="s", tz="UTC").as_unit("ns")
        if pd.isna(stamp):
            raise ValueError("NaT timestamp sentinel")
    except (ValueError, OverflowError) as exc:
        raise ProviderError(f"Raw {field} is outside the supported timestamp range") from exc
    return int(value)


def _coerce_utc_datetime(val: dt.datetime | str | int | float, name: str) -> dt.datetime:
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return dt.datetime.fromtimestamp(float(val), tz=UTC)
    if isinstance(val, str):
        s = val.strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        ts = pd.Timestamp(s)
        if ts.tzinfo is None:
            return ts.tz_localize("UTC").to_pydatetime()
        return ts.tz_convert("UTC").to_pydatetime()
    if isinstance(val, dt.datetime):
        return _ensure_aware_utc(val, name)  # type: ignore[return-value]
    raise ValueError(f"{name} must be datetime, ISO string, or Unix seconds, got {type(val).__name__}")


@dataclass(frozen=True)
class ProviderConfig:
    """Configuration with automatic secret redaction in repr."""

    auth_token: str | None = field(default=None, repr=False)
    cookies_json: str | None = field(default=None, repr=False)
    data_server: str = "prodata"
    max_concurrency: int = 4
    max_req_per_sec: float = 2.0
    burst_capacity: float = 4.0
    request_timeout_sec: float = 30.0
    max_outer_retries: int = 1
    retry_base_backoff_sec: float = 0.25
    retry_max_backoff_sec: float = 2.0
    page_size: int = 5000
    page_delay_sec: float = 0.35

    def __post_init__(self) -> None:
        clamped = max(1, min(4, int(self.max_concurrency)))
        object.__setattr__(self, "max_concurrency", clamped)
        object.__setattr__(self, "data_server", normalize_server(self.data_server))
        if self.max_req_per_sec <= 0:
            raise ValueError("max_req_per_sec must be > 0")
        if self.burst_capacity < 1:
            raise ValueError("burst_capacity must be >= 1")
        if self.request_timeout_sec <= 0:
            raise ValueError("request_timeout_sec must be > 0")
        if not (0 <= int(self.max_outer_retries) <= 1):
            raise ValueError(
                f"max_outer_retries must be 0 or 1 (approved bound), got {self.max_outer_retries}"
            )

    @property
    def auth_mode(self) -> str:
        if self.auth_token:
            return "auth_token"
        if self.cookies_json:
            return "cookies"
        return "anonymous"

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> ProviderConfig:
        src = env if env is not None else os.environ
        tok = (src.get("TV_AUTH_TOKEN") or "").strip() or None
        ck = (src.get("TV_COOKIES_JSON") or "").strip() or None
        srv = (src.get("TV_DATA_SERVER") or "prodata").strip()
        mc_raw = src.get("TV_MAX_CONCURRENCY")
        mc = int(mc_raw) if mc_raw and mc_raw.strip() else 4
        rps_raw = src.get("TV_MAX_REQ_PER_SEC")
        rps = float(rps_raw) if rps_raw and rps_raw.strip() else 2.0
        to_raw = src.get("TV_REQUEST_TIMEOUT_SEC")
        to_sec = float(to_raw) if to_raw and to_raw.strip() else 30.0
        return cls(
            auth_token=tok,
            cookies_json=ck,
            data_server=srv,
            max_concurrency=mc,
            max_req_per_sec=rps,
            request_timeout_sec=to_sec,
        )


def _run_sync(coro: Coroutine[Any, Any, T]) -> T:
    """Runs an async coroutine safely from sync, thread-pool, CLI, or running-loop (Jupyter) contexts."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="tv_sync_bridge") as pool:
        return pool.submit(asyncio.run, coro).result()


# ─────────────────────────────────────────────────────────────────────────────
# Thread-safe, cross-loop, cancellation-safe ConnectionBudget & TokenBucket
# ─────────────────────────────────────────────────────────────────────────────


class SlotLease:
    """Idempotent lease representing reserved slots inside a ``ConnectionBudget``."""

    def __init__(self, budget: ConnectionBudget, slots: int, category: str) -> None:
        self._budget = budget
        self.slots = int(slots)
        self.category = category
        self._lock = threading.Lock()
        self._released = False

    def release(self) -> None:
        with self._lock:
            if self._released:
                return
            self._released = True
        self._budget._release_slots(self.slots, self.category)

    def __enter__(self) -> SlotLease:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.release()


class _AsyncAcquireState:
    """Coordinates cancellation vs late background-thread grant with zero leaked slots."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.cancelled = False
        self.cancel_event = threading.Event()


class ConnectionBudget:
    """Process-wide thread-safe connection budget accounting actual upstream connections."""

    def __init__(
        self,
        max_connections: int = 4,
        *,
        clock_fn: Callable[[], float] | None = None,
    ) -> None:
        clamped = max(1, min(4, int(max_connections)))
        self.max_connections = clamped
        self._clock = clock_fn or time.monotonic
        self._cond = threading.Condition(threading.Lock())
        self._in_use_total = 0
        self._in_use_by_cat: dict[str, int] = {c: 0 for c in _BUDGET_CATEGORIES}
        self._peak_total = 0
        self._max_stream_slots = max(1, clamped - 1) if clamped >= 2 else 1

    def _grantable_locked(self, category: str) -> int:
        total_avail = max(0, self.max_connections - self._in_use_total)
        if category == "stream" and self.max_connections >= 2:
            stream_avail = max(0, self._max_stream_slots - self._in_use_by_cat["stream"])
            return min(total_avail, stream_avail)
        return total_avail

    def _can_grant_locked(self, slots: int, category: str) -> bool:
        return self._grantable_locked(category) >= slots

    def _timeout_detail_locked(self, req: int, category: str, timeout: float | None) -> str:
        if self.max_connections == 1 and self._in_use_by_cat["stream"] >= 1 and category != "stream":
            return (
                f"Timed out after {timeout}s waiting for {req} {category} slot(s): "
                "max_connections=1 is held by an active persistent stream"
            )
        return (
            f"Timed out after {timeout}s waiting for {req} {category} slot(s) "
            f"(in_use={self._in_use_total}/{self.max_connections})"
        )

    def acquire_up_to(
        self,
        max_slots: int,
        min_slots: int = 1,
        *,
        category: str = "historical",
        timeout: float | None = 30.0,
        cancel_event: threading.Event | None = None,
        _async_state: _AsyncAcquireState | None = None,
    ) -> SlotLease:
        """Atomically reserves between ``min_slots`` and ``max_slots`` grantable slots (H-10)."""
        if category not in _BUDGET_CATEGORIES:
            raise ValueError(f"Unknown ConnectionBudget category: {category!r}")
        hi = int(max_slots)
        lo = int(min_slots)
        if lo <= 0 or hi < lo:
            raise ValueError(f"Invalid slot range min_slots={lo}, max_slots={hi}")
        if lo > self.max_connections:
            raise ValueError(
                f"Cannot atomically reserve min_slots={lo} exceeding max_connections={self.max_connections}"
            )
        hi = min(hi, self.max_connections)
        if cancel_event is not None and cancel_event.is_set():
            raise ProviderCancelledError("Cancelled before acquiring ConnectionBudget slot")
        if _async_state is not None and _async_state.cancel_event.is_set():
            raise ProviderCancelledError("Async caller cancelled before slot wait")

        deadline = (self._clock() + timeout) if timeout is not None else None
        with self._cond:
            while self._grantable_locked(category) < lo:
                if cancel_event is not None and cancel_event.is_set():
                    raise ProviderCancelledError("Cancelled while waiting for ConnectionBudget slot")
                if _async_state is not None and _async_state.cancel_event.is_set():
                    raise ProviderCancelledError("Async caller cancelled while waiting for slot")
                wait_for = 0.05
                if deadline is not None:
                    rem = deadline - self._clock()
                    if rem <= 0:
                        raise ProviderTimeoutError(self._timeout_detail_locked(lo, category, timeout))
                    wait_for = min(wait_for, rem)
                self._cond.wait(timeout=wait_for)

            grant = min(hi, self._grantable_locked(category))
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled immediately before granting slot")
            if _async_state is not None:
                with _async_state.lock:
                    if _async_state.cancelled:
                        raise ProviderCancelledError("Async caller cancelled at slot grant")
                    self._in_use_total += grant
                    self._in_use_by_cat[category] += grant
                    if self._in_use_total > self._peak_total:
                        self._peak_total = self._in_use_total
                    return SlotLease(self, grant, category)
            self._in_use_total += grant
            self._in_use_by_cat[category] += grant
            if self._in_use_total > self._peak_total:
                self._peak_total = self._in_use_total
            return SlotLease(self, grant, category)

    async def async_acquire_up_to(
        self,
        max_slots: int,
        min_slots: int = 1,
        *,
        category: str = "historical",
        timeout: float | None = 30.0,
        cancel_event: threading.Event | None = None,
    ) -> SlotLease:
        """Async cancellation-safe elastic reservation preventing stream starvation (H-10)."""
        if cancel_event is not None and cancel_event.is_set():
            raise ProviderCancelledError("Cancelled before async ConnectionBudget acquisition")
        state = _AsyncAcquireState()
        fut = asyncio.get_running_loop().run_in_executor(
            None,
            lambda: self.acquire_up_to(
                max_slots, min_slots, category=category, timeout=timeout, cancel_event=cancel_event, _async_state=state
            ),
        )
        try:
            lease = await asyncio.shield(fut)
        except asyncio.CancelledError:
            with state.lock:
                state.cancelled = True
                state.cancel_event.set()
            def _release_late(f: Any) -> None:
                if f.cancelled():
                    return
                try:
                    late_lease = f.result()
                except BaseException:
                    return
                if isinstance(late_lease, SlotLease):
                    late_lease.release()
            fut.add_done_callback(_release_late)
            raise
        with state.lock:
            if state.cancelled:
                lease.release()
                raise ProviderCancelledError("Slot released due to concurrent cancellation")
        return lease

    def acquire_slots(
        self,
        slots: int = 1,
        *,
        category: str = "historical",
        timeout: float | None = 30.0,
        cancel_event: threading.Event | None = None,
        _async_state: _AsyncAcquireState | None = None,
    ) -> SlotLease:
        if category not in _BUDGET_CATEGORIES:
            raise ValueError(f"Unknown ConnectionBudget category: {category!r}")
        req = int(slots)
        if req <= 0:
            raise ValueError(f"Requested slots must be >= 1, got {req}")
        if req > self.max_connections:
            raise ValueError(
                f"Cannot atomically reserve {req} slots exceeding max_connections={self.max_connections}"
            )
        if cancel_event is not None and cancel_event.is_set():
            raise ProviderCancelledError("Cancelled before acquiring ConnectionBudget slot")
        if _async_state is not None and _async_state.cancel_event.is_set():
            raise ProviderCancelledError("Async caller cancelled before slot wait")

        deadline = (self._clock() + timeout) if timeout is not None else None
        with self._cond:
            while not self._can_grant_locked(req, category):
                if cancel_event is not None and cancel_event.is_set():
                    raise ProviderCancelledError("Cancelled while waiting for ConnectionBudget slot")
                if _async_state is not None and _async_state.cancel_event.is_set():
                    raise ProviderCancelledError("Async caller cancelled while waiting for slot")
                wait_for = 0.05
                if deadline is not None:
                    rem = deadline - self._clock()
                    if rem <= 0:
                        raise ProviderTimeoutError(
                            f"Timed out after {timeout}s waiting for {req} {category} slot(s) "
                            f"(in_use={self._in_use_total}/{self.max_connections})"
                        )
                    wait_for = min(wait_for, rem)
                self._cond.wait(timeout=wait_for)

            # Re-check cancellation atomically before committing reservation
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled immediately before granting slot")
            if _async_state is not None:
                with _async_state.lock:
                    if _async_state.cancelled:
                        raise ProviderCancelledError("Async caller cancelled at slot grant")
                    self._in_use_total += req
                    self._in_use_by_cat[category] += req
                    if self._in_use_total > self._peak_total:
                        self._peak_total = self._in_use_total
                    return SlotLease(self, req, category)
            self._in_use_total += req
            self._in_use_by_cat[category] += req
            if self._in_use_total > self._peak_total:
                self._peak_total = self._in_use_total
            return SlotLease(self, req, category)

    def _release_slots(self, slots: int, category: str) -> None:
        with self._cond:
            self._in_use_total -= slots
            self._in_use_by_cat[category] -= slots
            if self._in_use_total < 0 or self._in_use_by_cat[category] < 0:
                raise RuntimeError("ConnectionBudget underflow detected")
            self._cond.notify_all()

    async def async_acquire_slots(
        self,
        slots: int = 1,
        *,
        category: str = "historical",
        timeout: float | None = 30.0,
        cancel_event: threading.Event | None = None,
    ) -> SlotLease:
        """Non-blocking async acquisition immune to leaked late background-thread grants."""
        if cancel_event is not None and cancel_event.is_set():
            raise ProviderCancelledError("Cancelled before async ConnectionBudget acquisition")
        state = _AsyncAcquireState()
        fut = asyncio.get_running_loop().run_in_executor(
            None,
            lambda: self.acquire_slots(
                slots, category=category, timeout=timeout, cancel_event=cancel_event, _async_state=state
            ),
        )
        try:
            lease = await asyncio.shield(fut)
        except asyncio.CancelledError:
            with state.lock:
                state.cancelled = True
                state.cancel_event.set()
            # Ensure late grant (if executor thread already committed) is released immediately!
            def _release_late(f: Any) -> None:
                if f.cancelled():
                    return
                try:
                    late_lease = f.result()
                except BaseException:
                    return
                if isinstance(late_lease, SlotLease):
                    late_lease.release()

            fut.add_done_callback(_release_late)
            raise
        with state.lock:
            if state.cancelled:
                lease.release()
                raise ProviderCancelledError("Slot released due to concurrent cancellation")
        return lease

    def snapshot(self) -> dict[str, Any]:
        with self._cond:
            return {
                "max_connections": self.max_connections,
                "in_use_total": self._in_use_total,
                "in_use_by_category": dict(self._in_use_by_cat),
                "peak_total": self._peak_total,
            }


_PROCESS_BUDGET_LOCK = threading.Lock()
_PROCESS_BUDGET: ConnectionBudget | None = None


def get_process_connection_budget(max_connections: int | None = None) -> ConnectionBudget:
    """Returns the shared process-wide ``ConnectionBudget`` singleton."""
    global _PROCESS_BUDGET
    with _PROCESS_BUDGET_LOCK:
        if _PROCESS_BUDGET is None:
            mc = max_connections
            if mc is None:
                raw = os.environ.get("TV_MAX_CONCURRENCY")
                mc = int(raw) if raw and raw.strip() else 4
            _PROCESS_BUDGET = ConnectionBudget(max_connections=mc)
        return _PROCESS_BUDGET


def reset_process_connection_budget_for_tests(max_connections: int = 4) -> ConnectionBudget:
    global _PROCESS_BUDGET
    with _PROCESS_BUDGET_LOCK:
        _PROCESS_BUDGET = ConnectionBudget(max_connections=max_connections)
        return _PROCESS_BUDGET


_PROCESS_BUCKET_LOCK = threading.Lock()
_PROCESS_BUCKET: TokenBucket | None = None


def get_process_token_bucket(
    rate_per_sec: float | None = None,
    burst: float | None = None,
) -> TokenBucket:
    """Returns the shared process-wide ``TokenBucket`` singleton (H-10)."""
    global _PROCESS_BUCKET
    with _PROCESS_BUCKET_LOCK:
        if _PROCESS_BUCKET is None:
            r = rate_per_sec
            if r is None:
                raw = os.environ.get("TV_MAX_REQ_PER_SEC")
                r = float(raw) if raw and raw.strip() else 2.0
            b = float(burst) if burst is not None else 4.0
            _PROCESS_BUCKET = TokenBucket(rate_per_sec=r, burst=b)
        return _PROCESS_BUCKET


def reset_process_token_bucket_for_tests(
    rate_per_sec: float = 2.0,
    burst: float = 4.0,
) -> TokenBucket:
    global _PROCESS_BUCKET
    with _PROCESS_BUCKET_LOCK:
        _PROCESS_BUCKET = TokenBucket(rate_per_sec=rate_per_sec, burst=burst)
        return _PROCESS_BUCKET


async def _dispatch_leased(
    lease: SlotLease,
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
    timeout_sec: float,
) -> T:
    """Runs an upstream coroutine created by ``coro_factory`` with exception-safe lease ownership (C-05.2).

    Guarantees ``lease`` is released EXACTLY ONCE:
      - If ``coro_factory()`` or ``asyncio.ensure_future()`` raises synchronously after slot
        acquisition, any unscheduled coroutine is closed and ``lease`` is released immediately.
      - On async timeout or cancellation, ``lease`` stays held until ``op_task`` finishes.

    Note on native boundary: ``pyo3-async-runtimes 0.29.0`` cancels Tokio futures asynchronously
    via ``Cancellable::new_with_cancel_rx``; Python task completion bounds Python coroutine
    cleanup rather than synchronous native socket-drop completion.
    """
    coro: Coroutine[Any, Any, T] | None = None
    op_task: asyncio.Future[T] | None = None
    deferred_release = False
    try:
        coro = coro_factory()
        op_task = asyncio.ensure_future(coro)
        coro = None  # Owned by op_task now
        return await asyncio.wait_for(asyncio.shield(op_task), timeout=timeout_sec)
    except BaseException:
        if coro is not None:
            try:
                coro.close()
            except BaseException:
                pass
        if op_task is not None and not op_task.done():
            op_task.cancel()
            deferred_release = True
            def _release_on_done(t: asyncio.Future[Any]) -> None:
                try:
                    if not t.cancelled():
                        t.exception()
                except BaseException:
                    pass
                lease.release()
            op_task.add_done_callback(_release_on_done)
        raise
    finally:
        if not deferred_release:
            lease.release()


async def _run_leased_coro(coro: Coroutine[Any, Any, T], lease: SlotLease, timeout_sec: float) -> T:
    """Backward-compatible wrapper around ``_dispatch_leased``."""
    return await _dispatch_leased(lease, lambda: coro, timeout_sec)


class TokenBucket:
    """Thread-safe token bucket releasing its lock before sleeping."""

    def __init__(
        self,
        rate_per_sec: float = 2.0,
        burst: float = 4.0,
        *,
        clock_fn: Callable[[], float] | None = None,
        sleep_fn: Callable[[float], None] | None = None,
    ) -> None:
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec must be > 0")
        if burst < 1:
            raise ValueError("burst must be >= 1")
        self.rate_per_sec = float(rate_per_sec)
        self.burst = float(burst)
        self._clock = clock_fn or time.monotonic
        self._sleep = sleep_fn or time.sleep
        self._lock = threading.Lock()
        self._tokens = float(burst)
        self._last_refill = self._clock()

    def acquire(
        self,
        tokens: float = 1.0,
        *,
        timeout: float | None = 30.0,
        cancel_event: threading.Event | None = None,
    ) -> None:
        need = float(tokens)
        if need <= 0:
            return
        if need > self.burst:
            raise ValueError(f"Requested {need} tokens exceeds burst capacity {self.burst}")
        deadline = (self._clock() + timeout) if timeout is not None else None
        while True:
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled while waiting for TokenBucket")
            with self._lock:
                now = self._clock()
                elapsed = max(0.0, now - self._last_refill)
                if elapsed > 0:
                    self._tokens = min(self.burst, self._tokens + elapsed * self.rate_per_sec)
                    self._last_refill = now
                if self._tokens >= need:
                    self._tokens -= need
                    return
                wait_sec = (need - self._tokens) / self.rate_per_sec
            if deadline is not None:
                rem = deadline - self._clock()
                if rem <= 0:
                    raise ProviderTimeoutError(f"TokenBucket timed out after {timeout}s")
                wait_sec = min(wait_sec, rem)
            self._sleep(max(0.001, wait_sec))

    async def async_acquire(
        self,
        tokens: float = 1.0,
        *,
        timeout: float | None = 30.0,
        cancel_event: threading.Event | None = None,
    ) -> None:
        await asyncio.to_thread(self.acquire, tokens, timeout=timeout, cancel_event=cancel_event)


# ─────────────────────────────────────────────────────────────────────────────
# Result & Normalization
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class HistoricalFetchResult:
    """Normalized historical response preserving full upstream metadata & provenance fields."""

    df: pd.DataFrame
    identity: InstrumentIdentity
    interval: str
    requested_adjustment: str
    effective_adjustment: str
    adjustment_fallback_reason: str | None
    requested_session_type: str
    effective_session_type: str | None
    data_server: str
    pagination_stop: str | None
    pages_fetched: int
    dropped_rows_upstream: int
    dropped_rows_local: int
    duplicates_removed: int
    is_complete_upstream: bool | None
    last_bar_complete_upstream: bool | None
    feed_delay_sec: int | None
    fetched_at_utc: str
    retry_attempts: int
    raw_symbol_info: dict[str, Any]
    end_filtered_rows: int = 0
    raw_provider_timestamps: list[int] = field(default_factory=list)
    sent_session_type: str = "regular"
    session_verification_status: str = "unverified_upstream_request_only"
    fallback_used: bool = False


@dataclass
class FundamentalFetchResult:
    """Normalized fundamental series preserving spacing & period metadata (Phase 4)."""

    df: pd.DataFrame
    identity: InstrumentIdentity
    fund_id: str
    period: str
    data_server: str
    fallback_used: bool
    fetched_at_utc: str
    retry_attempts: int
    spacing_median_days: float | None
    series_structure: str  # "sparse_periodic" | "dense_step" | "single_point" | "empty"
    point_count: int
    statement_currency: str | None = None
    warnings: list[str] = field(default_factory=list)


@dataclass
class EconomicCalendarFetchResult:
    """Normalized, adaptively chunked and deduplicated macroeconomic calendar result (Phase 4)."""

    df: pd.DataFrame
    countries: tuple[str, ...]
    min_importance: str
    from_utc: str
    to_utc: str
    fetched_at_utc: str
    chunk_count: int
    subdivisions: int
    raw_event_count: int
    deduplicated_count: int
    overlap_conflicts: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def _empty_fundamental_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "timestamp": pd.Series(dtype="int64"),
            "point_ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
            "value": pd.Series(dtype="float64"),
            "raw_index": pd.Series(dtype="int64"),
            "fund_id": pd.Series(dtype="string"),
            "period": pd.Series(dtype="string"),
        }
    )


def _empty_economic_calendar_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "event_id": pd.Series(dtype="string"),
            "event_ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
            "timestamp": pd.Series(dtype="int64"),
            "country": pd.Series(dtype="string"),
            "indicator": pd.Series(dtype="string"),
            "ticker": pd.Series(dtype="string"),
            "title": pd.Series(dtype="string"),
            "importance": pd.Series(dtype="int64"),
            "actual": pd.Series(dtype="float64"),
            "forecast": pd.Series(dtype="float64"),
            "previous": pd.Series(dtype="float64"),
        }
    )


def normalize_fundamental_series(
    series: Any,
    identity: InstrumentIdentity,
    fund_id: str,
    period: str,
) -> tuple[pd.DataFrame, float | None, str, list[str]]:
    """Normalizes a FundamentalSeries into ascending UTC rows without collapsing equal values."""
    expected_fields = {"fund_id": fund_id, "period": period}
    if identity is not None:
        symbol, exchange = split_canonical_symbol(identity.canonical_symbol)
        expected_fields.update(symbol=symbol, exchange=exchange, canonical_symbol=identity.canonical_symbol)
    for field, expected in expected_fields.items():
        if hasattr(series, field) and str(getattr(series, field)) != expected:
            raise ProviderError(f"Fundamental response {field} does not match requested identity")
    rows: list[dict[str, Any]] = []
    warnings: list[str] = []
    pts = getattr(series, "points", None)
    if pts is not None:
        if not isinstance(pts, (list, tuple)):
            raise ProviderError("Malformed fundamental points collection")
        for p in pts:
            for field, expected in expected_fields.items():
                if hasattr(p, field) and str(getattr(p, field)) != expected:
                    raise ProviderError(f"Fundamental point {field} contradicts requested identity")
            if not hasattr(p, "value"):
                raise ProviderError("Fundamental point requires a value field; explicit null is allowed")
            ts_raw = getattr(p, "timestamp", None)
            val_raw = getattr(p, "value", None)
            if val_raw is not None and val_raw is not pd.NA and (not isinstance(val_raw, Real) or isinstance(val_raw, (bool, np.bool_)) or np.isinf(val_raw)):
                raise ProviderError("Invalid fundamental numeric value")
            idx_raw = getattr(p, "index", 0)
            if idx_raw is not None and (not isinstance(idx_raw, Integral) or isinstance(idx_raw, (bool, np.bool_)) or not -(2**31) <= idx_raw < 2**31):
                raise ProviderError("Invalid fundamental int32 point index")
            ts_i = _raw_timestamp_seconds(ts_raw, "fundamental timestamp")
            try:
                val_f = float(val_raw) if val_raw is not None and val_raw is not pd.NA else float("nan")
                idx_i = int(idx_raw) if idx_raw is not None else 0
            except (TypeError, ValueError, OverflowError) as exc:
                raise ProviderError("Malformed raw fundamental point") from exc
            rows.append(
                {
                    "timestamp": ts_i,
                    "value": val_f,
                    "raw_index": idx_i,
                    "fund_id": fund_id,
                    "period": period,
                }
            )
    elif hasattr(series, "to_pandas"):
        pdf = series.to_pandas()
        if not isinstance(pdf, pd.DataFrame):
            raise ProviderError("Malformed fundamental DataFrame response")
        if (len(pdf.columns) or len(pdf)) and not {"timestamp", "value"} <= set(pdf.columns):
            raise ProviderError("Fundamental DataFrame requires timestamp and value columns")
        if isinstance(pdf, pd.DataFrame) and not pdf.empty:
            if not {"timestamp", "value"} <= set(pdf.columns):
                raise ProviderError("Fundamental DataFrame requires timestamp and value columns")
            row_identity = {**expected_fields}
            if identity is not None:
                row_identity["canonical_symbol"] = identity.canonical_symbol
            for field, expected in row_identity.items():
                if field in pdf and not all(str(value) == expected for value in pdf[field]):
                    raise ProviderError(f"Fundamental DataFrame {field} contradicts requested identity")
            for pos, (r_idx, rec) in enumerate(pdf.iterrows()):
                ts_raw = pdf["timestamp"].iloc[pos] if "timestamp" in pdf else None
                val_raw = rec.get("value")
                if val_raw is not None and val_raw is not pd.NA and (not isinstance(val_raw, Real) or isinstance(val_raw, (bool, np.bool_)) or np.isinf(val_raw)):
                    raise ProviderError("Invalid fundamental numeric value")
                idx_raw = pdf["index"].iloc[pos] if "index" in pdf else r_idx
                if idx_raw is not None and (not isinstance(idx_raw, Integral) or isinstance(idx_raw, (bool, np.bool_)) or not -(2**31) <= idx_raw < 2**31):
                    raise ProviderError("Invalid fundamental int32 point index")
                rows.append(
                    {
                        "timestamp": _raw_timestamp_seconds(ts_raw, "fundamental timestamp"),
                        "value": float(val_raw) if val_raw is not None and not pd.isna(val_raw) else float("nan"),
                        "raw_index": int(idx_raw) if idx_raw is not None and not pd.isna(idx_raw) else 0,
                        "fund_id": fund_id,
                        "period": period,
                    }
                )
    else:
        raise ProviderError("Malformed fundamental response; expected points or a DataFrame")
    if not rows:
        return _empty_fundamental_df(), None, "empty", warnings

    work = pd.DataFrame(rows)
    work = work.sort_values(["timestamp", "raw_index"], kind="mergesort")
    if work["timestamp"].duplicated().any():
        # Deduplicate exact same timestamp only (NEVER deduplicate equal values across distinct timestamps!)
        dup_count = int(work["timestamp"].duplicated().sum())
        finite_flag = np.isfinite(work["value"].to_numpy(dtype="float64"))
        work = work.assign(_fin=finite_flag).sort_values(
            ["timestamp", "_fin", "raw_index"], kind="mergesort"
        ).drop_duplicates(subset=["timestamp"], keep="last").drop(columns=["_fin"])
        warnings.append(f"Deduplicated {dup_count} exact duplicate fundamental timestamp(s) for {fund_id}:{period}.")

    work = work.reset_index(drop=True)
    work["timestamp"] = work["timestamp"].astype("int64")
    work["value"] = work["value"].astype("float64")
    work["raw_index"] = work["raw_index"].astype("int64")
    work["point_ts_utc"] = pd.to_datetime(work["timestamp"].to_numpy(), unit="s", utc=True).as_unit("ns")
    work = work[["timestamp", "point_ts_utc", "value", "raw_index", "fund_id", "period"]]

    if len(work) == 1:
        return work, None, "single_point", warnings

    diffs_days = np.diff(work["timestamp"].to_numpy(dtype="float64")) / 86400.0
    pos_diffs = diffs_days[diffs_days > 0]
    med_days = float(np.median(pos_diffs)) if len(pos_diffs) > 0 else None
    if med_days is None:
        structure = "single_point"
    elif med_days >= 45.0:
        structure = "sparse_periodic"
    else:
        structure = "dense_step"
    return work, med_days, structure, warnings


def _event_to_record(ev: Any) -> dict[str, Any]:
    for field in ("id", "country", "indicator", "ticker", "title"):
        raw = ev.get(field) if isinstance(ev, dict) else getattr(ev, field, None)
        if raw is not None and not isinstance(raw, str):
            raise ProviderError(f"Invalid calendar {field} string")
    if isinstance(ev, dict):
        ev_id = str(ev.get("id", "") or "").strip()
        ts_val = ev.get("date")
        imp = _importance_to_int(ev.get("importance"))
        country = str(ev.get("country", "") or "").strip().upper()
        indicator = str(ev.get("indicator", "") or "").strip()
        ticker = str(ev.get("ticker", "") or "").strip()
        title = str(ev.get("title", "") or "").strip()
        actual = ev.get("actual")
        forecast = ev.get("forecast")
        previous = ev.get("previous")
    else:
        ev_id = str(getattr(ev, "id", "") or "").strip()
        ts_val = getattr(ev, "date", None)
        imp = _importance_to_int(getattr(ev, "importance", None))
        country = str(getattr(ev, "country", "") or "").strip().upper()
        indicator = str(getattr(ev, "indicator", "") or "").strip()
        ticker = str(getattr(ev, "ticker", "") or "").strip()
        title = str(getattr(ev, "title", "") or "").strip()
        actual = getattr(ev, "actual", None)
        forecast = getattr(ev, "forecast", None)
        previous = getattr(ev, "previous", None)

    def _to_opt_float(v: Any) -> float:
        if v is None or v is pd.NA:
            return float("nan")
        if not isinstance(v, Real) or isinstance(v, (bool, np.bool_)) or np.isinf(v):
            raise ProviderError("Invalid calendar numeric observation")
        return float(v)

    ts_int = _raw_timestamp_seconds(ts_val, "calendar date")
    if not ev_id or not country or not indicator:
        raise ProviderError("Calendar id, country and indicator must be nonempty strings")
    return {
        "event_id": ev_id,
        "timestamp": ts_int,
        "country": country,
        "indicator": indicator,
        "ticker": ticker,
        "title": title,
        "importance": int(imp),
        "actual": _to_opt_float(actual),
        "forecast": _to_opt_float(forecast),
        "previous": _to_opt_float(previous),
    }


def _events_field_diff(prev_rec: dict[str, Any], new_rec: dict[str, Any]) -> list[str]:
    diffs: list[str] = []
    for k in ("timestamp", "country", "indicator", "ticker", "title", "importance"):
        if prev_rec.get(k) != new_rec.get(k):
            diffs.append(k)
    for k in ("actual", "forecast", "previous"):
        a = float(prev_rec.get(k, float("nan")))
        b = float(new_rec.get(k, float("nan")))
        if np.isnan(a) and np.isnan(b):
            continue
        if np.isnan(a) != np.isnan(b) or not np.isclose(a, b, rtol=1e-9, atol=1e-9):
            diffs.append(k)
    return diffs


def normalize_historical_series(
    series: Any,
    identity: InstrumentIdentity,
    *,
    end_utc: dt.datetime | None = None,
    start_utc: dt.datetime | None = None,
) -> tuple[pd.DataFrame, InstrumentIdentity, dict[str, Any]]:
    """Normalizes a native ``HistoricalSeries`` via ``to_pandas()`` (zero Polars).

    Enforces:
      - ``SymbolInfo.id`` matches requested canonical identity.
      - UTC DatetimeIndex, strictly increasing unique timestamps, float64 OHLCV.
      - Finite OHLC, ``Open > 0``, ``Close > 0``, ``High >= max(Open, Close)``,
        ``Low <= min(Open, Close)``, ``High >= Low``, ``Volume >= 0`` when present.
      - Zero volume and NaN volume preserved verbatim (NEVER forward-filled!).
      - Identical duplicate finalized timestamps deduplicated deterministically;
        conflicting duplicate bars raise ``MalformedOHLCVError``.
    """
    verified_ident = verify_returned_symbol_info(identity, getattr(series, "symbol_info", None))
    ps = getattr(series, "pagination_stop", None)
    if ps is not None and ps not in VALID_PAGINATION_STOPS:
        raise MalformedOHLCVError(f"Upstream returned unrecognized pagination_stop={ps!r}")

    raw_df = series.to_pandas()
    if not isinstance(raw_df, pd.DataFrame):
        raise MalformedOHLCVError(f"Expected pandas.DataFrame from to_pandas(), got {type(raw_df).__name__}")
    req_cols = {"timestamp", "open", "high", "low", "close", "volume"}
    if not req_cols.issubset(set(raw_df.columns)):
        raise MalformedOHLCVError(f"HistoricalSeries missing required columns: {sorted(req_cols - set(raw_df.columns))}")

    if raw_df.empty:
        empty_idx = pd.DatetimeIndex([], tz="UTC", name="timestamp_utc")
        empty_df = pd.DataFrame(
            {"Open": pd.Series(dtype="float64"), "High": pd.Series(dtype="float64"),
             "Low": pd.Series(dtype="float64"), "Close": pd.Series(dtype="float64"),
             "Volume": pd.Series(dtype="float64")},
            index=empty_idx,
        )
        return empty_df, verified_ident, {
            "dropped_rows_local": 0, "duplicates_removed": 0, "end_filtered_rows": 0,
            "raw_provider_timestamps": [],
        }

    work = raw_df[["timestamp", "open", "high", "low", "close", "volume"]].copy()
    work["timestamp"] = pd.to_numeric(work["timestamp"], errors="coerce")
    for col in ("open", "high", "low", "close", "volume"):
        work[col] = pd.to_numeric(work[col], errors="coerce").astype("float64")

    if work["timestamp"].isna().any() or not np.isfinite(work["timestamp"].to_numpy()).all():
        raise MalformedOHLCVError("HistoricalSeries contains invalid/non-finite timestamps")
    work["timestamp"] = work["timestamp"].astype("int64")

    # Local requested window filtering (binding has no to_timestamp)
    end_filtered = 0
    if end_utc is not None:
        end_ts = int(end_utc.astimezone(UTC).timestamp())
        before = len(work)
        work = work[work["timestamp"] <= end_ts]
        end_filtered += before - len(work)
    if start_utc is not None:
        start_ts = int(start_utc.astimezone(UTC).timestamp())
        work = work[work["timestamp"] >= start_ts]

    if work.empty:
        empty_idx = pd.DatetimeIndex([], tz="UTC", name="timestamp_utc")
        empty_df = pd.DataFrame(
            {"Open": pd.Series(dtype="float64"), "High": pd.Series(dtype="float64"),
             "Low": pd.Series(dtype="float64"), "Close": pd.Series(dtype="float64"),
             "Volume": pd.Series(dtype="float64")},
            index=empty_idx,
        )
        return empty_df, verified_ident, {
            "dropped_rows_local": 0, "duplicates_removed": 0, "end_filtered_rows": end_filtered,
            "raw_provider_timestamps": [],
        }

    # Check OHLCV invariants on every bar (reject malformed bars loudly)
    o = work["open"].to_numpy()
    h = work["high"].to_numpy()
    lo = work["low"].to_numpy()
    c = work["close"].to_numpy()
    v = work["volume"].to_numpy()

    if not (np.isfinite(o).all() and np.isfinite(h).all() and np.isfinite(lo).all() and np.isfinite(c).all()):
        raise MalformedOHLCVError(f"{verified_ident.canonical_symbol}: non-finite OHLC values detected")
    if (o <= 0).any() or (c <= 0).any():
        raise MalformedOHLCVError(f"{verified_ident.canonical_symbol}: non-positive Open or Close detected")
    if (h < lo).any():
        raise MalformedOHLCVError(f"{verified_ident.canonical_symbol}: High < Low invariant violated")
    if (h < np.maximum(o, c) - 1e-12).any():
        raise MalformedOHLCVError(f"{verified_ident.canonical_symbol}: High < max(Open, Close) invariant violated")
    if (lo > np.minimum(o, c) + 1e-12).any():
        raise MalformedOHLCVError(f"{verified_ident.canonical_symbol}: Low > min(Open, Close) invariant violated")
    vol_finite = np.isfinite(v)
    if (v[vol_finite] < 0).any():
        raise MalformedOHLCVError(f"{verified_ident.canonical_symbol}: negative Volume detected")
    # Preserve NaN and 0.0; replace +/-inf volume if ever present with NaN? Reject inf explicitly
    if np.isinf(v).any():
        raise MalformedOHLCVError(f"{verified_ident.canonical_symbol}: infinite Volume detected")

    # Deterministic duplicate timestamp handling: identical bars deduplicated; conflicting bars rejected!
    work = work.sort_values("timestamp", kind="mergesort")
    dups_mask = work["timestamp"].duplicated(keep=False)
    duplicates_removed = 0
    if dups_mask.any():
        for ts_val, grp in work[dups_mask].groupby("timestamp", sort=True):
            ref = grp.iloc[0]
            for j in range(1, len(grp)):
                row = grp.iloc[j]
                ohlc_same = all(
                    np.isclose(float(ref[col]), float(row[col]), rtol=1e-12, atol=1e-12)
                    for col in ("open", "high", "low", "close")
                )
                rv, cv = float(ref["volume"]), float(row["volume"])
                vol_same = (np.isnan(rv) and np.isnan(cv)) or np.isclose(rv, cv, rtol=1e-12, atol=1e-12)
                if not (ohlc_same and vol_same):
                    raise MalformedOHLCVError(
                        f"{verified_ident.canonical_symbol}: conflicting duplicate finalized bars at timestamp={ts_val}"
                    )
        before_dup = len(work)
        work = work.drop_duplicates(subset=["timestamp"], keep="last")
        duplicates_removed = before_dup - len(work)

    raw_ts = [int(t) for t in work["timestamp"].tolist()]
    idx = pd.to_datetime(work["timestamp"].to_numpy(), unit="s", utc=True).as_unit("ns")
    idx.name = "timestamp_utc"
    df = pd.DataFrame(
        {
            "Open": work["open"].to_numpy(dtype="float64"),
            "High": work["high"].to_numpy(dtype="float64"),
            "Low": work["low"].to_numpy(dtype="float64"),
            "Close": work["close"].to_numpy(dtype="float64"),
            "Volume": work["volume"].to_numpy(dtype="float64"),
        },
        index=idx,
    )
    return df, verified_ident, {
        "dropped_rows_local": 0,
        "duplicates_removed": duplicates_removed,
        "end_filtered_rows": end_filtered,
        "raw_provider_timestamps": raw_ts,
    }


def _map_binding_error(exc: Exception, mod: Any, extra_secrets: Sequence[str | None] = ()) -> ProviderError:
    msg = redact_secrets(str(exc), extra_secrets)
    if isinstance(exc, ProviderError):
        return exc
    if isinstance(exc, asyncio.TimeoutError):
        return ProviderTimeoutError(f"Request timed out: {msg}")
    if mod is not None:
        if isinstance(exc, mod.AuthenticationError):
            low = msg.lower()
            if "expired" in low or "session" in low:
                return ExpiredCredentialsError(f"TradingView authentication expired: {msg}")
            return InvalidCredentialsError(f"TradingView authentication invalid: {msg}")
        if isinstance(exc, mod.RateLimitError):
            return ProviderRateLimitError(f"TradingView rate limit: {msg}")
        if isinstance(exc, mod.SymbolNotFoundError):
            return ProviderSymbolNotFoundError(f"TradingView symbol not found: {msg}")
        if isinstance(exc, mod.TimeoutError):
            return ProviderTimeoutError(f"TradingView timeout: {msg}")
        if isinstance(exc, mod.ConnectionError):
            return ProviderConnectionError(f"TradingView connection failed: {msg}")
        if isinstance(exc, (mod.ProtocolError, mod.IncompleteHistoryError, mod.TradingViewError)):
            return ProviderError(f"TradingView error ({type(exc).__name__}): {msg}")
    if isinstance(exc, ValueError):
        return InvalidCredentialsError(f"Invalid input/credentials: {msg}")
    return ProviderError(f"{type(exc).__name__}: {msg}")


def _is_retryable_transient(err: ProviderError) -> bool:
    return isinstance(err, (ProviderRateLimitError, ProviderConnectionError, ProviderTimeoutError))


def _is_fallback_eligible(err: ProviderError) -> bool:
    return isinstance(err, (ProviderConnectionError, ProviderTimeoutError))


# ─────────────────────────────────────────────────────────────────────────────
# TradingViewProvider
# ─────────────────────────────────────────────────────────────────────────────


class TradingViewProvider:
    """Daily TradingView historical data provider with budgeting, fallback & auth refresh."""

    def __init__(
        self,
        config: ProviderConfig | None = None,
        *,
        resolver: SymbolResolver | None = None,
        budget: ConnectionBudget | None = None,
        token_bucket: TokenBucket | None = None,
        tv_module: Any = None,
        client_factory: Callable[..., Any] | None = None,
        sleep_async: Callable[[float], Coroutine[Any, Any, Any]] | None = None,
    ) -> None:
        self.config = config or ProviderConfig.from_env()
        self.budget = budget or get_process_connection_budget(self.config.max_concurrency)
        self.token_bucket = token_bucket or get_process_token_bucket(
            rate_per_sec=self.config.max_req_per_sec,
            burst=self.config.burst_capacity,
        )
        self.resolver = resolver or SymbolResolver(budget=self.budget, token_bucket=self.token_bucket)
        self._tv_mod = tv_module
        self._client_factory = client_factory
        self._sleep_async = sleep_async or asyncio.sleep
        self._active_token: str | None = self.config.auth_token
        self._token_version: int = 0
        self._cookie_client: Any | None = None
        self._auth_cond = threading.Condition(threading.Lock())
        self._refresh_in_progress = False
        self._last_refresh_error: str | None = None
        self._last_refresh_err_cls: type[ProviderAuthError] | None = None
        self.request_count = 0
        self.last_batch_diagnostics: dict[str, Any] = {}

    def _secrets(self) -> tuple[str | None, ...]:
        return (self.config.auth_token, self.config.cookies_json, self._active_token)

    def _session_provenance(self, req_sess: str) -> tuple[str | None, str]:
        # C-03.3: Pinned tradingview-rs 0.4.7 symbol_init() sends `"session": s.to_string()`,
        # but neither SymbolInfo nor HistoricalSeries echoes/confirms the server-applied effective
        # session (crates/tradingview/src/utils.rs:327-329, chart/models.rs:343-420,
        # tradingview-py/src/models/bar.rs:100-122). Report unverified for ALL sessions honestly.
        return None, "unverified_upstream_request_only"

    def _make_client(self, server: str, *, token: str | None = None) -> Any:
        mod = _tv_module(self._tv_mod)
        srv_enum = _server_to_enum(server, mod)
        eff_tok = token if token is not None else self._active_token
        if self._client_factory is not None:
            return self._client_factory(auth_token=eff_tok, server=srv_enum)
        if eff_tok:
            return mod.TradingViewClient(auth_token=eff_tok, server=srv_enum)
        return mod.TradingViewClient(server=srv_enum)

    async def _refresh_token_from_cookies(
        self,
        server: str,
        *,
        failed_token_version: int | None = None,
        cancel_event: threading.Event | None = None,
    ) -> str:
        """Single-flight cookie-to-token renewal preventing concurrent refresh storms (H-09)."""
        if not self.config.cookies_json:
            raise InvalidCredentialsError("Cannot refresh token: no TV_COOKIES_JSON configured")

        def _claim_or_wait() -> tuple[str, str | None]:
            with self._auth_cond:
                while True:
                    if failed_token_version is not None and self._token_version > failed_token_version and self._active_token:
                        return "reused", self._active_token
                    if not self._refresh_in_progress:
                        self._refresh_in_progress = True
                        self._last_refresh_error = None
                        self._last_refresh_err_cls = None
                        return "owner", None
                    self._auth_cond.wait(timeout=0.1)
                    if not self._refresh_in_progress:
                        if self._last_refresh_error is not None:
                            err_cls = self._last_refresh_err_cls or ExpiredCredentialsError
                            raise err_cls(self._last_refresh_error)
                        if self._active_token:
                            return "reused", self._active_token

        try:
            role, existing_tok = await asyncio.to_thread(_claim_or_wait)
        except ProviderAuthError:
            raise
        if role == "reused" and existing_tok:
            return existing_tok

        mod = _tv_module(self._tv_mod)
        srv_enum = _server_to_enum(server, mod)
        try:
            await self.token_bucket.async_acquire(
                1.0, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
            )
            lease = await self.budget.async_acquire_slots(
                1, category="auth", timeout=self.config.request_timeout_sec, cancel_event=cancel_event
            )
            def _start_refresh() -> Coroutine[Any, Any, Any]:
                if self._cookie_client is None:
                    self._cookie_client = mod.TradingViewClient.from_cookies(
                        self.config.cookies_json, server=srv_enum
                    )
                return self._cookie_client.get_tradingview_token()
            new_tok = await _dispatch_leased(
                lease,
                _start_refresh,
                self.config.request_timeout_sec,
            )
            if not new_tok or not isinstance(new_tok, str):
                raise ExpiredCredentialsError("Cookie refresh returned empty auth token")
        except ProviderCancelledError:
            with self._auth_cond:
                self._refresh_in_progress = False
                self._auth_cond.notify_all()
            raise
        except Exception as exc:
            mapped = _map_binding_error(exc, mod, self._secrets())
            err_cls = type(mapped) if isinstance(mapped, ProviderAuthError) else ExpiredCredentialsError
            with self._auth_cond:
                self._refresh_in_progress = False
                self._last_refresh_error = redact_secrets(str(mapped), self._secrets())
                self._last_refresh_err_cls = err_cls
                self._auth_cond.notify_all()
            raise mapped from None
        else:
            with self._auth_cond:
                self._active_token = new_tok
                self._token_version += 1
                self._refresh_in_progress = False
                self._last_refresh_error = None
                self._last_refresh_err_cls = None
                self._auth_cond.notify_all()
            return new_tok

    def _resolve_effective_adjustment(
        self,
        identity: InstrumentIdentity,
        requested: str,
    ) -> tuple[str, str | None]:
        return resolve_effective_adjustment(identity, requested)

    def _validate_supported_interval(self, interval: str) -> str:
        norm = normalize_interval(interval)
        if norm not in SUPPORTED_INTERVALS:
            raise UnsupportedIntervalError(
                f"Interval '{norm}' is not supported (allowed: {list(ALLOWED_INTERVALS)})."
            )
        return norm

    def _validate_phase1_interval(self, interval: str) -> str:
        return self._validate_supported_interval(interval)

    def _server_candidates(self) -> list[str]:
        if self.config.data_server == "prodata":
            return ["prodata", "data"]
        return [self.config.data_server]

    async def async_get_historical(
        self,
        symbol: str,
        *,
        interval: str = "1D",
        start_utc: dt.datetime | None = None,
        end_utc: dt.datetime | None = None,
        n_bars: int | None = None,
        max_pages: int | None = None,
        max_bars: int | None = None,
        adjustment: str = "dividends",
        session_type: str = "regular",
        drop_incomplete_last_bar: bool = True,
        allow_partial: bool = False,
        cancel_event: threading.Event | None = None,
        category: str = "historical",
        _max_outer_retries_override: int | None = None,
        _allow_auth_refresh: bool = True,
    ) -> HistoricalFetchResult:
        """Fetches daily historical OHLCV for one symbol with unified bounded retry, single-flight auth & fallback."""
        start_utc = _ensure_aware_utc(start_utc, "start_utc")
        end_utc = _ensure_aware_utc(end_utc, "end_utc")
        norm_iv = self._validate_phase1_interval(interval)
        req_adj = normalize_adjustment(adjustment)
        req_sess = normalize_session(session_type)
        eff_sess, sess_status = self._session_provenance(req_sess)
        if cancel_event is not None and cancel_event.is_set():
            raise ProviderCancelledError("Cancelled before symbol resolution")

        identity = await self.resolver.async_resolve(symbol)
        eff_adj, adj_reason = self._resolve_effective_adjustment(identity, req_adj)
        prov_sym, prov_exch = split_canonical_symbol(identity.canonical_symbol)

        mod = _tv_module(self._tv_mod)
        iv_enum = _interval_to_enum(norm_iv, mod)
        adj_enum = _adjustment_to_enum(eff_adj, mod)
        sess_enum = _session_to_enum(req_sess, mod)

        from_ts = int(start_utc.timestamp()) if start_utc is not None else None
        eff_max_pages = max_pages
        if from_ts is not None and eff_max_pages is None:
            eff_max_pages = 10

        servers = self._server_candidates()
        max_outer = self.config.max_outer_retries if _max_outer_retries_override is None else max(0, min(1, int(_max_outer_retries_override)))
        outer_retries_used = 0
        total_attempts = 0
        refreshed_once = False
        fallback_used = False
        srv_idx = 0
        last_err: ProviderError | None = None

        while srv_idx < len(servers):
            srv_name = servers[srv_idx]
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled before upstream dispatch")
            if self.config.cookies_json and not self._active_token and not refreshed_once:
                refreshed_once = True
                await self._refresh_token_from_cookies(srv_name, cancel_event=cancel_event)

            tok_ver_used = self._token_version
            total_attempts += 1
            try:
                # Acquire pacing token BEFORE holding a connection slot (H-10)!
                await self.token_bucket.async_acquire(
                    1.0, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                lease = await self.budget.async_acquire_slots(
                    1, category=category, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                self.request_count += 1
                def _start_hist() -> Coroutine[Any, Any, Any]:
                    client = self._make_client(srv_name)
                    srv_enum = _server_to_enum(srv_name, mod)
                    kwargs: dict[str, Any] = {
                        "interval": iv_enum,
                        "n_bars": n_bars,
                        "as_dataframe": False,
                        "server": srv_enum,
                        "adjustment": adj_enum,
                        "session_type": sess_enum,
                        "allow_partial": bool(allow_partial),
                        "drop_incomplete_last_bar": bool(drop_incomplete_last_bar),
                    }
                    if from_ts is not None:
                        kwargs["from_timestamp"] = from_ts
                    if max_bars is not None:
                        kwargs["max_bars"] = int(max_bars)
                    if eff_max_pages is not None:
                        kwargs["max_pages"] = int(eff_max_pages)
                        kwargs["page_size"] = int(self.config.page_size)
                        kwargs["page_delay"] = float(self.config.page_delay_sec)
                    return client.get_historical(prov_sym, prov_exch, **kwargs)
                series = await _dispatch_leased(
                    lease,
                    _start_hist,
                    self.config.request_timeout_sec,
                )
            except ProviderCancelledError:
                raise
            except Exception as exc:
                mapped = _map_binding_error(exc, mod, self._secrets())
                last_err = mapped
                if _allow_auth_refresh and isinstance(mapped, ExpiredCredentialsError) and self.config.cookies_json and not refreshed_once:
                    refreshed_once = True
                    await self._refresh_token_from_cookies(
                        srv_name, failed_token_version=tok_ver_used, cancel_event=cancel_event
                    )
                    continue
                if isinstance(mapped, (ProviderAuthError, ProviderSymbolNotFoundError, UnsupportedIntervalError)):
                    raise mapped from None
                # Unified outer retry budget across ALL servers (never reset on fallback, H-09)!
                if outer_retries_used < max_outer:
                    if srv_idx + 1 < len(servers) and _is_fallback_eligible(mapped):
                        outer_retries_used += 1
                        fallback_used = True
                        srv_idx += 1
                        logger.warning(
                            "TradingView %s failed (%s); falling back to %s (auth_mode=%s)",
                            srv_name, type(mapped).__name__, servers[srv_idx], self.config.auth_mode,
                        )
                        continue
                    if _is_retryable_transient(mapped):
                        outer_retries_used += 1
                        backoff = min(self.config.retry_max_backoff_sec, self.config.retry_base_backoff_sec)
                        await self._sleep_async(backoff + random.uniform(0.0, 0.05))
                        continue
                raise mapped from None
            else:
                df, verified_ident, norm_meta = normalize_historical_series(
                    series, identity, start_utc=start_utc, end_utc=end_utc
                )
                si_raw = series.symbol_info.to_dict() if getattr(series, "symbol_info", None) is not None else {}
                return HistoricalFetchResult(
                    df=df,
                    identity=verified_ident,
                    interval=norm_iv,
                    requested_adjustment=req_adj,
                    effective_adjustment=eff_adj,
                    adjustment_fallback_reason=adj_reason,
                    requested_session_type=req_sess,
                    effective_session_type=eff_sess,
                    sent_session_type=req_sess,
                    session_verification_status=sess_status,
                    fallback_used=fallback_used,
                    data_server=srv_name,
                    pagination_stop=getattr(series, "pagination_stop", None),
                    pages_fetched=int(getattr(series, "pages_fetched", 0) or 0),
                    dropped_rows_upstream=int(getattr(series, "dropped_rows", 0) or 0),
                    dropped_rows_local=int(norm_meta["dropped_rows_local"]),
                    duplicates_removed=int(norm_meta["duplicates_removed"]),
                    is_complete_upstream=getattr(series, "is_complete", None),
                    last_bar_complete_upstream=getattr(series, "last_bar_complete", None),
                    feed_delay_sec=verified_ident.feed_delay_sec,
                    fetched_at_utc=dt.datetime.now(UTC).isoformat(),
                    retry_attempts=total_attempts,
                    raw_symbol_info=si_raw,
                    end_filtered_rows=int(norm_meta["end_filtered_rows"]),
                    raw_provider_timestamps=norm_meta["raw_provider_timestamps"],
                )

        assert last_err is not None
        raise last_err from None

    def _prepare_batch_wave(
        self,
        remaining: list[tuple[InstrumentIdentity, str, str | None]],
        slots: int,
    ) -> tuple[
        list[tuple[InstrumentIdentity, str, str | None]],
        list[tuple[InstrumentIdentity, str, str | None]],
        dict[str, tuple[InstrumentIdentity, str | None]],
        list[tuple[str, str]],
    ]:
        """Slices one wave and builds symbol tuples safely inside the lease-owning try/finally (R-04.2)."""
        wave = remaining[:slots]
        rest = remaining[slots:]
        ident_by_canon = {ident.canonical_symbol: (ident, adj_reason) for ident, _, adj_reason in wave}
        sym_tuples = [split_canonical_symbol(ident.canonical_symbol) for ident, _, _ in wave]
        return wave, rest, ident_by_canon, sym_tuples

    async def async_get_historical_batch(
        self,
        symbols: Sequence[str],
        *,
        interval: str = "1D",
        start_utc: dt.datetime | None = None,
        end_utc: dt.datetime | None = None,
        n_bars: int | None = None,
        max_pages: int | None = None,
        max_bars: int | None = None,
        max_concurrency: int = 4,
        adjustment: str = "dividends",
        session_type: str = "regular",
        drop_incomplete_last_bar: bool = True,
        allow_partial: bool = False,
        cancel_event: threading.Event | None = None,
    ) -> tuple[dict[str, HistoricalFetchResult], dict[str, str]]:
        """Fetches multiple symbols with elastic anti-starvation waves, auth renewal & bounded partial retry (H-09, H-10)."""
        start_utc = _ensure_aware_utc(start_utc, "start_utc")
        end_utc = _ensure_aware_utc(end_utc, "end_utc")
        norm_iv = self._validate_phase1_interval(interval)
        req_adj = normalize_adjustment(adjustment)
        req_sess = normalize_session(session_type)
        eff_sess, sess_status = self._session_provenance(req_sess)
        per_symbol_dispatches: dict[str, int] = {}
        per_symbol_ordinary_retries: dict[str, int] = {}
        diag: dict[str, Any] = {
            "wave_dispatches": 0,
            "symbol_retries": 0,
            "auth_refreshes": 0,
            "fallback_used": False,
            "unknown_returned": [],
            "missing_returned": [],
            "duplicates_deduped": 0,
            "per_symbol_dispatches": per_symbol_dispatches,
            "per_symbol_ordinary_retries": per_symbol_ordinary_retries,
            "total_dispatches": 0,
        }
        self.last_batch_diagnostics = diag
        if not symbols:
            return {}, {}

        # Resolve & deduplicate canonical instruments
        resolved_pairs: list[tuple[InstrumentIdentity, str, str | None]] = []
        seen_canons: set[str] = set()
        failed: dict[str, str] = {}
        for raw in symbols:
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled during batch symbol resolution")
            try:
                ident = await self.resolver.async_resolve(raw)
                if ident.canonical_symbol in seen_canons:
                    diag["duplicates_deduped"] += 1
                    continue
                seen_canons.add(ident.canonical_symbol)
                eff_adj, adj_reason = self._resolve_effective_adjustment(ident, req_adj)
                resolved_pairs.append((ident, eff_adj, adj_reason))
            except Exception as exc:
                failed[str(raw)] = redact_secrets(f"{type(exc).__name__}: {exc}", self._secrets())

        by_adj: dict[str, list[tuple[InstrumentIdentity, str, str | None]]] = {}
        for item in resolved_pairs:
            by_adj.setdefault(item[1], []).append(item)

        mod = _tv_module(self._tv_mod)
        iv_enum = _interval_to_enum(norm_iv, mod)
        sess_enum = _session_to_enum(req_sess, mod)
        from_ts = int(start_utc.timestamp()) if start_utc is not None else None
        eff_max_pages = max_pages if (max_pages is not None or from_ts is None) else 10
        servers = self._server_candidates()
        results: dict[str, HistoricalFetchResult] = {}
        retry_queue: list[tuple[str, InstrumentIdentity, str]] = []  # (canon, ident, kind)

        for eff_adj, group in by_adj.items():
            adj_enum = _adjustment_to_enum(eff_adj, mod)
            remaining = list(group)
            while remaining:
                if cancel_event is not None and cancel_event.is_set():
                    raise ProviderCancelledError("Cancelled between batch waves")
                req_width = max(1, min(int(max_concurrency), len(remaining), self.budget.max_connections))
                # Elastic anti-starvation acquisition: proceeds immediately with 3 slots if 1 is held by stream!
                await self.token_bucket.async_acquire(
                    1.0, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                lease = await self.budget.async_acquire_up_to(
                    req_width, 1, category="historical",
                    timeout=self.config.request_timeout_sec, cancel_event=cancel_event,
                )
                # R-04.2: Transfer acquired lease to guarded ownership IMMEDIATELY before any wave prep!
                active_lease: SlotLease | None = lease
                wave: list[tuple[InstrumentIdentity, str, str | None]] = []
                ident_by_canon: dict[str, tuple[InstrumentIdentity, str | None]] = {}
                sym_tuples: list[tuple[str, str]] = []
                wave_srv_idx = 0
                wave_retries_used = 0
                wave_refreshed = False
                batch: Any = None
                wave_err: ProviderError | None = None
                try:
                    wave, remaining, ident_by_canon, sym_tuples = self._prepare_batch_wave(remaining, active_lease.slots)
                    while wave_srv_idx < len(servers):
                        srv_name = servers[wave_srv_idx]
                        if self.config.cookies_json and not self._active_token and not wave_refreshed:
                            if active_lease is not None:
                                active_lease.release()
                                active_lease = None
                            wave_refreshed = True
                            diag["auth_refreshes"] += 1
                            await self._refresh_token_from_cookies(srv_name, cancel_event=cancel_event)
                        if active_lease is None:
                            await self.token_bucket.async_acquire(
                                1.0, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                            )
                            active_lease = await self.budget.async_acquire_up_to(
                                len(wave), 1, category="historical",
                                timeout=self.config.request_timeout_sec, cancel_event=cancel_event,
                            )
                        tok_ver_used = self._token_version
                        self.request_count += 1
                        diag["wave_dispatches"] += 1
                        diag["total_dispatches"] += 1
                        for c_sym in ident_by_canon:
                            per_symbol_dispatches[c_sym] = per_symbol_dispatches.get(c_sym, 0) + 1
                        _cur_slots = active_lease.slots
                        def _start_batch(_srv_name: str = srv_name, _slots: int = _cur_slots) -> Coroutine[Any, Any, Any]:
                            client = self._make_client(_srv_name)
                            srv_enum = _server_to_enum(_srv_name, mod)
                            kwargs: dict[str, Any] = {
                                "interval": iv_enum,
                                "n_bars": n_bars,
                                "max_concurrency": min(_slots, len(wave)),
                                "as_dataframe": False,
                                "server": srv_enum,
                                "adjustment": adj_enum,
                                "session_type": sess_enum,
                                "allow_partial": bool(allow_partial),
                                "drop_incomplete_last_bar": bool(drop_incomplete_last_bar),
                            }
                            if from_ts is not None:
                                kwargs["from_timestamp"] = from_ts
                            if max_bars is not None:
                                kwargs["max_bars"] = int(max_bars)
                            if eff_max_pages is not None:
                                kwargs["max_pages"] = int(eff_max_pages)
                                kwargs["page_size"] = int(self.config.page_size)
                                kwargs["page_delay"] = float(self.config.page_delay_sec)
                            return client.get_historical_batch(sym_tuples, **kwargs)
                        _wave_timeout = self.config.request_timeout_sec * max(1, len(wave))
                        cur_lease = active_lease
                        active_lease = None
                        try:
                            batch = await _dispatch_leased(
                                cur_lease,
                                _start_batch,
                                _wave_timeout,
                            )
                            wave_err = None
                            break
                        except ProviderCancelledError:
                            raise
                        except Exception as exc:
                            mapped = _map_binding_error(exc, mod, self._secrets())
                            wave_err = mapped
                            if isinstance(mapped, ExpiredCredentialsError) and self.config.cookies_json and not wave_refreshed:
                                wave_refreshed = True
                                diag["auth_refreshes"] += 1
                                await self._refresh_token_from_cookies(
                                    srv_name, failed_token_version=tok_ver_used, cancel_event=cancel_event
                                )
                                continue
                            if wave_retries_used < self.config.max_outer_retries:
                                if wave_srv_idx + 1 < len(servers) and _is_fallback_eligible(mapped):
                                    wave_retries_used += 1
                                    for c_sym in ident_by_canon:
                                        per_symbol_ordinary_retries[c_sym] = per_symbol_ordinary_retries.get(c_sym, 0) + 1
                                    diag["fallback_used"] = True
                                    wave_srv_idx += 1
                                    continue
                                if _is_retryable_transient(mapped):
                                    wave_retries_used += 1
                                    for c_sym in ident_by_canon:
                                        per_symbol_ordinary_retries[c_sym] = per_symbol_ordinary_retries.get(c_sym, 0) + 1
                                    backoff = min(self.config.retry_max_backoff_sec, self.config.retry_base_backoff_sec)
                                    await self._sleep_async(backoff + random.uniform(0.0, 0.05))
                                    continue
                            break
                finally:
                    if active_lease is not None:
                        active_lease.release()
                        active_lease = None

                if wave_err is not None or batch is None:
                    msg = redact_secrets(str(wave_err), self._secrets())
                    for canon in ident_by_canon:
                        failed[canon] = msg
                    continue

                used_srv = servers[wave_srv_idx]
                returned_keys: set[str] = set()
                for canon, err_msg in (getattr(batch, "failed", None) or {}).items():
                    returned_keys.add(canon)
                    clean_err = redact_secrets(str(err_msg), self._secrets())
                    if canon not in ident_by_canon:
                        diag["unknown_returned"].append(canon)
                        continue
                    cls_kind = _classify_batch_failure_message(clean_err)
                    # C-05.1: Unified per-symbol outer retry budget!
                    # If wave fallback/retry already spent max_outer_retries, NEVER dispatch a 3rd ordinary attempt.
                    if cls_kind == "auth_expired" and not wave_refreshed and self.config.cookies_json:
                        retry_queue.append((canon, ident_by_canon[canon][0], cls_kind))
                    elif cls_kind in ("transient_connection", "transient_rate_limit") and wave_retries_used < self.config.max_outer_retries:
                        retry_queue.append((canon, ident_by_canon[canon][0], cls_kind))
                    else:
                        failed[canon] = clean_err

                for canon, series in batch.items():
                    returned_keys.add(canon)
                    if canon not in ident_by_canon:
                        diag["unknown_returned"].append(canon)
                        continue
                    ident, adj_reason = ident_by_canon[canon]
                    try:
                        df, verified_ident, norm_meta = normalize_historical_series(
                            series, ident, start_utc=start_utc, end_utc=end_utc
                        )
                        si_raw = series.symbol_info.to_dict() if getattr(series, "symbol_info", None) is not None else {}
                        results[canon] = HistoricalFetchResult(
                            df=df,
                            identity=verified_ident,
                            interval=norm_iv,
                            requested_adjustment=req_adj,
                            effective_adjustment=eff_adj,
                            adjustment_fallback_reason=adj_reason,
                            requested_session_type=req_sess,
                            effective_session_type=eff_sess,
                            sent_session_type=req_sess,
                            session_verification_status=sess_status,
                            fallback_used=bool(diag["fallback_used"]),
                            data_server=used_srv,
                            pagination_stop=getattr(series, "pagination_stop", None),
                            pages_fetched=int(getattr(series, "pages_fetched", 0) or 0),
                            dropped_rows_upstream=int(getattr(series, "dropped_rows", 0) or 0),
                            dropped_rows_local=int(norm_meta["dropped_rows_local"]),
                            duplicates_removed=int(norm_meta["duplicates_removed"]),
                            is_complete_upstream=getattr(series, "is_complete", None),
                            last_bar_complete_upstream=getattr(series, "last_bar_complete", None),
                            feed_delay_sec=verified_ident.feed_delay_sec,
                            fetched_at_utc=dt.datetime.now(UTC).isoformat(),
                            retry_attempts=1 + wave_retries_used,
                            raw_symbol_info=si_raw,
                            end_filtered_rows=int(norm_meta["end_filtered_rows"]),
                            raw_provider_timestamps=norm_meta["raw_provider_timestamps"],
                        )
                    except Exception as exc:
                        failed[canon] = redact_secrets(f"{type(exc).__name__}: {exc}", self._secrets())

                for canon in ident_by_canon:
                    if canon not in returned_keys and canon not in results and canon not in failed:
                        diag["missing_returned"].append(canon)
                        failed[canon] = "Missing from HistoricalBatch response"

        # Retry ONLY eligible failed symbols individually (NEVER refetch succeeded symbols, max 1 retry!).
        auth_retried_once = False
        for canon, _ident, kind in retry_queue:
            if canon in results:
                continue
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled before individual failed-symbol retry")
            try:
                if kind == "auth_expired":
                    if not self.config.cookies_json:
                        failed[canon] = "ExpiredCredentialsError: no cookie session configured"
                        continue
                    if not auth_retried_once:
                        auth_retried_once = True
                        diag["auth_refreshes"] += 1
                        await self._refresh_token_from_cookies(servers[0], cancel_event=cancel_event)
                diag["symbol_retries"] += 1
                diag["total_dispatches"] += 1
                per_symbol_dispatches[canon] = per_symbol_dispatches.get(canon, 0) + 1
                if kind in ("transient_connection", "transient_rate_limit"):
                    per_symbol_ordinary_retries[canon] = per_symbol_ordinary_retries.get(canon, 0) + 1
                res_ind = await self.async_get_historical(
                    canon,
                    interval=norm_iv,
                    start_utc=start_utc,
                    end_utc=end_utc,
                    n_bars=n_bars,
                    max_pages=max_pages,
                    max_bars=max_bars,
                    adjustment=req_adj,
                    session_type=req_sess,
                    drop_incomplete_last_bar=drop_incomplete_last_bar,
                    allow_partial=allow_partial,
                    cancel_event=cancel_event,
                    _max_outer_retries_override=0,  # Already spent the 1 allowed retry!
                    _allow_auth_refresh=False,      # Auth recovery never resets ordinary retry budgets!
                )
                results[canon] = res_ind
                failed.pop(canon, None)
            except ProviderCancelledError:
                raise
            except Exception as exc:
                failed[canon] = redact_secrets(f"{type(exc).__name__}: {exc}", self._secrets())

        return results, failed

    def get_historical(self, symbol: str, **kwargs: Any) -> HistoricalFetchResult:
        return _run_sync(self.async_get_historical(symbol, **kwargs))

    def get_historical_batch(
        self, symbols: Sequence[str], **kwargs: Any
    ) -> tuple[dict[str, HistoricalFetchResult], dict[str, str]]:
        return _run_sync(self.async_get_historical_batch(symbols, **kwargs))

    # ── Phase 4: Fundamentals & Adaptive Chunked Economic Calendar ──

    async def async_get_fundamental(
        self,
        symbol: str,
        fund_id: str,
        period: str = "FQ",
        *,
        n_bars: int = 40,
        cancel_event: threading.Event | None = None,
    ) -> FundamentalFetchResult:
        """Fetches a verified lowercase fundamental series from TradingView (Phase 4)."""
        fid = str(fund_id or "").strip()
        if not fid or fid != fid.lower() or not re.fullmatch(r"[a-z][a-z0-9_]*", fid):
            raise ValueError(
                f"fund_id must be case-sensitive lowercase snake_case (e.g. 'total_revenue'), got {fund_id!r}"
            )
        norm_period = normalize_fundamental_period(period)
        if fid in UNSUPPORTED_TTM_FUND_IDS and norm_period == "TTM":
            raise ValueError(
                f"Fundamental '{fid}' does not support period='TTM' in TradingView registry "
                "(Phase 0 Probe 4); use period='FQ'."
            )
        if not isinstance(n_bars, int) or isinstance(n_bars, bool) or n_bars < 1:
            raise ValueError(f"n_bars must be a positive integer, got {n_bars!r}")
        if cancel_event is not None and cancel_event.is_set():
            raise ProviderCancelledError("Cancelled before fundamental resolution")

        identity = await self.resolver.async_resolve(symbol)
        prov_sym, prov_exch = split_canonical_symbol(identity.canonical_symbol)
        mod = _tv_module(self._tv_mod)
        fp_enum = _fundamental_period_to_enum(norm_period, mod)

        servers = self._server_candidates()
        outer_retries_used = 0
        total_attempts = 0
        refreshed_once = False
        fallback_used = False
        srv_idx = 0
        last_err: ProviderError | None = None

        while srv_idx < len(servers):
            srv_name = servers[srv_idx]
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled before fundamental dispatch")
            if self.config.cookies_json and not self._active_token and not refreshed_once:
                refreshed_once = True
                await self._refresh_token_from_cookies(srv_name, cancel_event=cancel_event)

            tok_ver_used = self._token_version
            total_attempts += 1
            try:
                await self.token_bucket.async_acquire(
                    1.0, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                lease = await self.budget.async_acquire_slots(
                    1, category="historical", timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                self.request_count += 1

                def _start_fund() -> Coroutine[Any, Any, Any]:
                    client = self._make_client(srv_name)
                    srv_enum = _server_to_enum(srv_name, mod)
                    return client.get_fundamental(
                        prov_sym,
                        prov_exch,
                        fid,
                        period=fp_enum,
                        n_bars=int(n_bars),
                        as_dataframe=False,
                        server=srv_enum,
                    )

                series = await _dispatch_leased(lease, _start_fund, self.config.request_timeout_sec)
            except ProviderCancelledError:
                raise
            except Exception as exc:
                mapped = _map_binding_error(exc, mod, self._secrets())
                last_err = mapped
                if isinstance(mapped, ExpiredCredentialsError) and self.config.cookies_json and not refreshed_once:
                    refreshed_once = True
                    await self._refresh_token_from_cookies(
                        srv_name, failed_token_version=tok_ver_used, cancel_event=cancel_event
                    )
                    continue
                if isinstance(mapped, (ProviderAuthError, ProviderSymbolNotFoundError)):
                    raise mapped from None
                if outer_retries_used < self.config.max_outer_retries:
                    if srv_idx + 1 < len(servers) and _is_fallback_eligible(mapped):
                        outer_retries_used += 1
                        fallback_used = True
                        srv_idx += 1
                        continue
                    if _is_retryable_transient(mapped):
                        outer_retries_used += 1
                        backoff = min(self.config.retry_max_backoff_sec, self.config.retry_base_backoff_sec)
                        await self._sleep_async(backoff + random.uniform(0.0, 0.05))
                        continue
                raise mapped from None
            else:
                df, med_days, structure, warnings = normalize_fundamental_series(
                    series, identity, fid, norm_period
                )
                stmt_ccy = getattr(series, "currency_code", None) or getattr(series, "statement_currency", None)
                if not stmt_ccy:
                    warnings.append(
                        f"Statement currency absent from TradingView FundamentalSeries for {identity.canonical_symbol} {fid}:{norm_period}."
                    )
                return FundamentalFetchResult(
                    df=df,
                    identity=identity,
                    fund_id=fid,
                    period=norm_period,
                    data_server=srv_name,
                    fallback_used=fallback_used,
                    fetched_at_utc=dt.datetime.now(UTC).isoformat(),
                    retry_attempts=total_attempts,
                    spacing_median_days=med_days,
                    series_structure=structure,
                    point_count=len(df),
                    statement_currency=str(stmt_ccy).upper() if stmt_ccy else None,
                    warnings=warnings,
                )

        assert last_err is not None
        raise last_err from None

    async def async_get_economic_calendar(
        self,
        countries: Sequence[str] = ("US",),
        from_utc: dt.datetime | str | int | float = ...,  # type: ignore[assignment]
        to_utc: dt.datetime | str | int | float = ...,    # type: ignore[assignment]
        min_importance: str = "medium",
        *,
        max_chunk_days: int = 45,
        overlap_days: int = 1,
        subdivide_threshold: int = 500,
        min_chunk_days: int = 3,
        cancel_event: threading.Event | None = None,
    ) -> EconomicCalendarFetchResult:
        """Fetches global economic calendar using adaptive overlapping UTC chunking (prevents ~681-702 truncation)."""
        c_list = tuple(sorted({str(c).strip().upper() for c in (countries or ("US",)) if str(c).strip()}))
        if not c_list:
            raise ValueError("countries must contain at least one ISO country code (e.g. 'US').")
        if from_utc is ... or to_utc is ...:
            raise ValueError("from_utc and to_utc are required.")
        dt_from = _coerce_utc_datetime(from_utc, "from_utc")
        dt_to = _coerce_utc_datetime(to_utc, "to_utc")
        from_ts = int(dt_from.timestamp())
        to_ts = int(dt_to.timestamp())
        if to_ts < from_ts:
            raise ValueError(f"to_utc ({dt_to.isoformat()}) must be >= from_utc ({dt_from.isoformat()}).")

        norm_imp = normalize_economic_importance(min_importance)
        chunk_days = max(1, min(60, int(max_chunk_days)))
        ov_sec = max(0, int(overlap_days)) * 86400
        if ov_sec >= chunk_days * 86400:
            raise ValueError("overlap_days must be smaller than the effective calendar chunk span")
        min_chunk_sec = max(1, int(min_chunk_days)) * 86400
        thresh = max(10, int(subdivide_threshold))

        mod = _tv_module(self._tv_mod)
        imp_enum = _economic_importance_to_enum(norm_imp, mod)

        # Build initial overlapping UTC chunks (each strictly <= 60 days)
        step_sec = chunk_days * 86400
        queue: list[tuple[int, int]] = []
        cursor = from_ts
        while cursor <= to_ts:
            c_end = min(to_ts, cursor + step_sec - 1)
            queue.append((cursor, c_end))
            if c_end >= to_ts:
                break
            next_start = c_end + 1 - ov_sec
            cursor = max(cursor + 1, next_start)

        chunk_count = 0
        subdivisions = 0
        raw_count = 0
        dedup_map: dict[str, dict[str, Any]] = {}
        overlap_conflicts: list[dict[str, Any]] = []
        warnings: list[str] = []

        idx = 0
        while idx < len(queue):
            c_start, c_end = queue[idx]
            idx += 1
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled during economic calendar chunk fetch")

            events = await self._fetch_calendar_chunk(
                c_list, c_start, c_end, imp_enum, mod, cancel_event=cancel_event
            )
            events = [_event_to_record(ev) for ev in events]
            if any(not c_start <= rec["timestamp"] <= c_end for rec in events):
                raise ProviderError("Economic calendar response contains events outside the requested chunk window")
            chunk_count += 1
            n_ev = len(events)
            if n_ev >= thresh and (c_end - c_start) > min_chunk_sec:
                mid = (c_start + c_end) // 2
                left_end = min(c_end, mid + ov_sec)
                right_start = max(c_start, mid + 1 - ov_sec)
                if (left_end - c_start) < (c_end - c_start) and (c_end - right_start) < (c_end - c_start):
                    subdivisions += 1
                    # Replace processing of this saturated chunk with 2 overlapping halves
                    queue.insert(idx, (right_start, c_end))
                    queue.insert(idx, (c_start, left_end))
                    continue

            if n_ev >= 650:
                warnings.append(
                    f"Economic calendar chunk [{c_start}, {c_end}] returned {n_ev} events at minimum chunk span; "
                    "server truncation limit (~681-702) may apply."
                )

            raw_count += n_ev
            for rec in events:
                eid = rec["event_id"]
                if eid in dedup_map:
                    diff_fields = _events_field_diff(dedup_map[eid], rec)
                    if diff_fields:
                        overlap_conflicts.append(
                            {
                                "event_id": eid,
                                "fields": diff_fields,
                                "previous": {k: dedup_map[eid][k] for k in diff_fields},
                                "updated": {k: rec[k] for k in diff_fields},
                            }
                        )
                # Keep latest chunk's record deterministically on overlap
                dedup_map[eid] = rec

        if overlap_conflicts:
            warnings.append(
                f"Detected {len(overlap_conflicts)} field conflict(s) across overlapping calendar chunks."
            )

        filtered = [r for r in dedup_map.values() if from_ts <= r["timestamp"] <= to_ts]
        if not filtered:
            df = _empty_economic_calendar_df()
        else:
            df = pd.DataFrame(filtered)
            df = df.sort_values(["timestamp", "event_id"], kind="mergesort").reset_index(drop=True)
            df["timestamp"] = df["timestamp"].astype("int64")
            df["importance"] = df["importance"].astype("int64")
            for fcol in ("actual", "forecast", "previous"):
                df[fcol] = df[fcol].astype("float64")
            df["event_ts_utc"] = pd.to_datetime(df["timestamp"].to_numpy(), unit="s", utc=True).as_unit("ns")
            df = df[
                [
                    "event_id",
                    "event_ts_utc",
                    "timestamp",
                    "country",
                    "indicator",
                    "ticker",
                    "title",
                    "importance",
                    "actual",
                    "forecast",
                    "previous",
                ]
            ]

        return EconomicCalendarFetchResult(
            df=df,
            countries=c_list,
            min_importance=norm_imp,
            from_utc=dt_from.isoformat(),
            to_utc=dt_to.isoformat(),
            fetched_at_utc=dt.datetime.now(UTC).isoformat(),
            chunk_count=chunk_count,
            subdivisions=subdivisions,
            raw_event_count=raw_count,
            deduplicated_count=len(df),
            overlap_conflicts=overlap_conflicts,
            warnings=warnings,
        )

    async def _fetch_calendar_chunk(
        self,
        countries: tuple[str, ...],
        from_ts: int,
        to_ts: int,
        imp_enum: Any,
        mod: Any,
        *,
        cancel_event: threading.Event | None = None,
    ) -> list[Any]:
        srv_name = self._server_candidates()[0]
        retries = 0
        while True:
            try:
                await self.token_bucket.async_acquire(
                    1.0, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                lease = await self.budget.async_acquire_slots(
                    1, category="historical", timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                self.request_count += 1

                def _start_cal() -> Coroutine[Any, Any, Any]:
                    client = self._make_client(srv_name)
                    return client.get_economic_calendar(
                        countries=list(countries),
                        from_timestamp=int(from_ts),
                        to_timestamp=int(to_ts),
                        min_importance=imp_enum,
                        as_dataframe=False,
                    )

                res = await _dispatch_leased(lease, _start_cal, self.config.request_timeout_sec)
                if not isinstance(res, (list, tuple)):
                    raise ProviderError("Malformed calendar response; expected an event collection")
                return list(res)
            except ProviderCancelledError:
                raise
            except Exception as exc:
                mapped = _map_binding_error(exc, mod, self._secrets())
                if retries < self.config.max_outer_retries and _is_retryable_transient(mapped):
                    retries += 1
                    backoff = min(self.config.retry_max_backoff_sec, self.config.retry_base_backoff_sec)
                    await self._sleep_async(backoff + random.uniform(0.0, 0.05))
                    continue
                raise mapped from None

    def get_fundamental(self, symbol: str, fund_id: str, period: str = "FQ", **kwargs: Any) -> FundamentalFetchResult:
        return _run_sync(self.async_get_fundamental(symbol, fund_id, period=period, **kwargs))

    def get_economic_calendar(
        self,
        countries: Sequence[str] = ("US",),
        from_utc: dt.datetime | str | int | float = ...,  # type: ignore[assignment]
        to_utc: dt.datetime | str | int | float = ...,    # type: ignore[assignment]
        min_importance: str = "medium",
        **kwargs: Any,
    ) -> EconomicCalendarFetchResult:
        return _run_sync(
            self.async_get_economic_calendar(
                countries=countries,
                from_utc=from_utc,
                to_utc=to_utc,
                min_importance=min_importance,
                **kwargs,
            )
        )

    # ── Phase 5: Live Streaming Bridge (callback-at-creation, stream leases) ──

    async def _async_subscribe_stream(
        self,
        symbol: str,
        *,
        kind: str,
        callback: Callable[[Any], None],
        interval: str | None = None,
        cancel_event: threading.Event | None = None,
    ) -> tuple[Any, SlotLease, str, InstrumentIdentity]:
        """Opens a single-symbol WS subscription with ``callback`` bound at creation time.

        Returns ``(subscription, lease, active_server, identity)``. The caller owns ``lease``
        and must release it only after ``await subscription.stop()`` finishes.
        """
        if not callable(callback):
            raise ValueError("Live stream callback must be callable")
        norm_iv = self._validate_supported_interval(interval) if kind == "bars" and interval is not None else None
        if cancel_event is not None and cancel_event.is_set():
            raise ProviderCancelledError("Cancelled before live stream resolution")

        identity = await self.resolver.async_resolve(symbol)
        canonical = identity.canonical_symbol
        mod = _tv_module(self._tv_mod)
        iv_enum = _interval_to_enum(norm_iv, mod) if norm_iv is not None else None

        servers = self._server_candidates()
        max_outer = self.config.max_outer_retries
        outer_retries_used = 0
        refreshed_once = False
        srv_idx = 0
        last_err: ProviderError | None = None

        while srv_idx < len(servers):
            srv_name = servers[srv_idx]
            if cancel_event is not None and cancel_event.is_set():
                raise ProviderCancelledError("Cancelled before live stream dispatch")
            if self.config.cookies_json and not self._active_token and not refreshed_once:
                refreshed_once = True
                await self._refresh_token_from_cookies(srv_name, cancel_event=cancel_event)

            tok_ver_used = self._token_version
            lease: SlotLease | None = None
            op_task: asyncio.Future[Any] | None = None
            try:
                await self.token_bucket.async_acquire(
                    1.0, timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                lease = await self.budget.async_acquire_slots(
                    1, category="stream", timeout=self.config.request_timeout_sec, cancel_event=cancel_event
                )
                self.request_count += 1
                client = self._make_client(srv_name)
                srv_enum = _server_to_enum(srv_name, mod)
                if kind == "quotes":
                    coro = client.subscribe_quotes([canonical], callback=callback, server=srv_enum)
                else:
                    coro = client.subscribe_bars([canonical], interval=iv_enum, callback=callback, server=srv_enum)
                op_task = asyncio.ensure_future(coro)
                sub = await asyncio.wait_for(asyncio.shield(op_task), timeout=self.config.request_timeout_sec)
                return sub, lease, srv_name, identity
            except (ProviderCancelledError, asyncio.CancelledError):
                if op_task is not None:
                    if not op_task.done():
                        op_task.cancel()
                    _attach_orphan_stream_cleanup(op_task, lease)
                elif lease is not None:
                    lease.release()
                raise
            except Exception as exc:
                if op_task is not None:
                    if not op_task.done():
                        op_task.cancel()
                    _attach_orphan_stream_cleanup(op_task, lease)
                elif lease is not None:
                    lease.release()
                mapped = _map_binding_error(exc, mod, self._secrets())
                last_err = mapped
                if isinstance(mapped, ExpiredCredentialsError) and self.config.cookies_json and not refreshed_once:
                    refreshed_once = True
                    await self._refresh_token_from_cookies(
                        srv_name, failed_token_version=tok_ver_used, cancel_event=cancel_event
                    )
                    continue
                if isinstance(mapped, (ProviderAuthError, ProviderSymbolNotFoundError, UnsupportedIntervalError)):
                    raise mapped from None
                if outer_retries_used < max_outer:
                    if srv_idx + 1 < len(servers) and _is_fallback_eligible(mapped):
                        outer_retries_used += 1
                        srv_idx += 1
                        logger.warning(
                            "TradingView live %s %s failed (%s); falling back to %s (auth_mode=%s)",
                            kind, srv_name, type(mapped).__name__, servers[srv_idx], self.config.auth_mode,
                        )
                        continue
                    if _is_retryable_transient(mapped):
                        outer_retries_used += 1
                        backoff = min(self.config.retry_max_backoff_sec, self.config.retry_base_backoff_sec)
                        await self._sleep_async(backoff + random.uniform(0.0, 0.05))
                        continue
                raise mapped from None

        assert last_err is not None
        raise last_err from None

    async def async_subscribe_quotes(
        self,
        symbol: str,
        *,
        callback: Callable[[Any], None],
        cancel_event: threading.Event | None = None,
    ) -> tuple[Any, SlotLease, str, InstrumentIdentity]:
        return await self._async_subscribe_stream(
            symbol, kind="quotes", callback=callback, cancel_event=cancel_event
        )

    async def async_subscribe_bars(
        self,
        symbol: str,
        *,
        interval: str = "1m",
        callback: Callable[[Any], None],
        cancel_event: threading.Event | None = None,
    ) -> tuple[Any, SlotLease, str, InstrumentIdentity]:
        return await self._async_subscribe_stream(
            symbol, kind="bars", callback=callback, interval=interval, cancel_event=cancel_event
        )


def _attach_orphan_stream_cleanup(op_task: asyncio.Future[Any], lease: SlotLease | None) -> None:
    """Stops any late- or just-completed subscription and releases its lease after cancel/timeout."""
    def _on_done(t: asyncio.Future[Any]) -> None:
        late_sub = None
        try:
            if not t.cancelled() and t.exception() is None:
                late_sub = t.result()
        except BaseException:
            late_sub = None
        if late_sub is not None and callable(getattr(late_sub, "stop", None)):
            try:
                loop = t.get_loop()
                if not loop.is_closed():
                    stop_fut = asyncio.ensure_future(late_sub.stop(), loop=loop)

                    def _on_stop_done(st: asyncio.Future[Any]) -> None:
                        try:
                            if not st.cancelled():
                                _ = st.exception()
                        except BaseException:
                            pass
                        finally:
                            if lease is not None:
                                lease.release()

                    stop_fut.add_done_callback(_on_stop_done)
                    return
            except BaseException:
                pass
        if lease is not None:
            lease.release()

    if op_task.done():
        _on_done(op_task)
    else:
        op_task.add_done_callback(_on_done)
