"""Immutable content-addressed Parquet cache, replay manifests, publication safety & CoverageReport.

Storage layout (under injectable ``cache_root`` — zero filesystem writes at import time):
  <cache_root>/
    snapshots/ohlcv/<content_sha256>.parquet     # write-once immutable Parquet bytes
    snapshots/manifests/<manifest_id>.json       # write-once self-hashed dataset-identity manifests
    ohlcv/<slug>__<hash16>[__cN].meta.json       # logical-key-verified v3 pointer metadata
    locks/_snapshots_gc.lock                     # global GC/publication/replay lock (Level 2)
    locks/<slug>__<hash16>.lock                  # per-key cross-process writer lock (Level 1)
    .corrupt/                                    # quarantined corrupt files (never silently deleted)

Lock ordering (deadlock-free):
  - Writers: Level 1 per-key LOCK_EX -> Level 2 _snapshots_gc.lock LOCK_SH.
  - Replay readers: Level 2 _snapshots_gc.lock LOCK_SH only.
  - Garbage collector: Level 2 _snapshots_gc.lock LOCK_EX only (NEVER acquires Level 1 locks).

Invariants:
  - Content hash (Parquet bytes) is strictly separated from dataset identity (manifest binding
    logical_key, dataset_version, instrument, and original acquisition provenance).
  - Centralized candidate-publication validation protects active pointers from every rejected,
    incomplete, or depth-losing replacement (including equal/greater-row-count earlier loss).
  - Strict zero-network ``cache_only=True`` enforced at entry before symbol resolution.
  - Consistent logical session-date filtering across XNYS, XNAS, CRYPTO_24_7, and FX_24_5.
  - All writes fsync temporary files AND parent directory after ``os.replace``.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
import datetime as dt
import fcntl
import hashlib
import json
import math
from numbers import Real
import os
from pathlib import Path
import re
import shutil
import time
from typing import Any, Callable, Protocol, Sequence

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from market_calendar import (
    CalendarRangeError,
    INTRADAY_INTERVALS,
    MarketCalendar,
    _ISO_DATE_ONLY_RE,
    _ISO_DATETIME_RE,
    _parse_iso_date,
    _parse_iso_timestamp_to_utc,
    get_annualization_factor,
    get_market_calendar,
    is_datetime_bound,
)
from tv_provider import (
    EconomicCalendarFetchResult,
    FundamentalFetchResult,
    HistoricalFetchResult,
    ProviderError,
    TradingViewProvider,
    VALID_PAGINATION_STOPS,
    VERIFIED_FUNDAMENTAL_SPECS,
    normalize_adjustment,
    resolve_effective_adjustment,
    normalize_economic_importance,
    normalize_fundamental_period,
    normalize_interval,
    normalize_session,
    redact_secrets,
)
from tv_symbols import (
    InstrumentIdentity,
    SymbolResolver,
    validate_instrument_identity_dict,
    validate_symbol_input,
)

UTC = dt.timezone.utc
CACHE_SCHEMA_VERSION = 3
MANIFEST_SCHEMA_VERSION = 1
INPUT_MANIFEST_SCHEMA_VERSION = "input_manifest_v1"
SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS: frozenset[str] = frozenset({INPUT_MANIFEST_SCHEMA_VERSION})
SUPPORTED_FEATURE_SCHEMA_VERSIONS: frozenset[str] = frozenset({"phase4_quant_v1"})
SUPPORTED_INPUT_MANIFEST_TRANSFORM_VERSIONS: frozenset[str] = frozenset({
    "train_only_zscore_winsor_v1",
    "train_only_zscore_winsor_v2",
    "train_only_zscore_winsor_v3",
    "train_only_zscore_winsor_v4",
})
SUPPORTED_INPUT_MANIFEST_FEATURE_SETS: frozenset[str] = frozenset({"basic", "extended", "macro", "full_quant"})
SUPPORTED_INPUT_MANIFEST_SPLIT_POLICIES: frozenset[str] = frozenset({"purged_v2", "legacy_v1"})
SUPPORTED_INPUT_MANIFEST_LOOKBACK_MODES: frozenset[str] = frozenset({"bar_native", "trading_day_scaled", "calendar_time_scaled"})
SUPPORTED_INPUT_MANIFEST_FALLBACKS: frozenset[str] = frozenset({"macro", "fixed_width_imputed", "error"})
PROVIDER_REVISION = "tradingview-rs@5794fe4a"
UPSTREAM_COMMIT_PIN = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
COMPATIBLE_CACHE_PROVIDER_REVISIONS: frozenset[str] = frozenset({PROVIDER_REVISION})
COMPATIBLE_REPLAY_PROVIDER_REVISIONS: frozenset[str] = frozenset({PROVIDER_REVISION})

OVERLAP_BARS_DEFAULT = 20
# Volume-revision rule (H-05): denominator is max(|v_cached|, |v_fresh|); strictly > 0.01 triggers revision.
VOLUME_RATIO_REVISION_TOL = 0.01
PRICE_REL_TOL = 1e-5
PRICE_ABS_TOL_FLOOR = 1e-4

_PARQUET_SCHEMA = pa.schema(
    [
        pa.field("timestamp_utc", pa.timestamp("ns", tz="UTC")),
        pa.field("Open", pa.float64()),
        pa.field("High", pa.float64()),
        pa.field("Low", pa.float64()),
        pa.field("Close", pa.float64()),
        pa.field("Volume", pa.float64()),
        pa.field("is_finalized", pa.bool_()),
    ]
)

_SEVERITY_RANK = {"PROCEED": 0, "WARN": 1, "REJECT_OVERRIDABLE": 2, "REJECT_HARD": 3}
_DEPTH_ONLY_CODES: frozenset[str] = frozenset(
    {"PAGINATION_DEPTH_TRUNCATED", "START_COVERAGE_SHORTFALL", "HISTORY_DEPTH_LOSS"}
)
_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_-]+")
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z", re.ASCII)
ALLOWED_REVISION_STATUSES: frozenset[str] = frozenset(
    {
        "clean",
        "corporate_action_full_refresh",
        "full_refresh_depth_truncated",
    }
)
_REQUIRED_PARQUET_NON_NULL_COLS: tuple[str, ...] = (
    "timestamp_utc",
    "Open",
    "High",
    "Low",
    "Close",
    "is_finalized",
)
_REQUIRED_META_KEYS: frozenset[str] = frozenset(
    {
        "cache_schema_version",
        "logical_key",
        "provider_version",
        "instrument",
        "dataset_version",
        "active_snapshot_sha256",
        "active_manifest_id",
        "row_count",
        "first_bar_utc",
        "last_finalized_bar_utc",
        "fetched_at_utc",
    }
)
_REQUIRED_MANIFEST_BODY_KEYS: frozenset[str] = frozenset(
    {
        "content_sha256",
        "logical_key",
        "dataset_version",
        "instrument",
        "provider_version",
        "fetched_at_utc",
        "row_count",
        "first_bar_utc",
        "last_finalized_bar_utc",
        "data_server",
        "requested_adjustment",
        "effective_adjustment",
        "requested_session_type",
        "sent_session_type",
        "session_verification_status",
    }
)


# ─────────────────────────────────────────────────────────────────────────────
# Error hierarchy
# ─────────────────────────────────────────────────────────────────────────────


class CacheError(RuntimeError):
    """Base cache error."""


class CacheMissError(CacheError):
    """Raised under ``cache_only=True`` when no valid local dataset exists."""


class CacheCorruptionError(CacheError):
    """Raised when a cached artifact or metadata is corrupt/incompatible."""


class SnapshotNotFoundError(CacheError):
    """Raised when an explicitly requested immutable snapshot cannot be located."""


class SnapshotIdentityMismatchError(CacheError):
    """Raised when a snapshot/manifest does not match requested instrument, adjustment, session, interval, or version."""


class UnverifiedSnapshotProvenanceError(CacheError):
    """Raised when raw Parquet bytes lack a verified immutable identity manifest."""


class AmbiguousSnapshotError(CacheError):
    """Raised when a bare content SHA-256 maps to multiple distinct logical dataset identities."""


class InvalidCacheRequestError(ValueError):
    """Raised on contradictory cache options (e.g., ``cache_only=True`` + ``force_refresh=True``)."""


class SnapshotReferenceProvider(Protocol):
    """Interface for Phase 2 SQLite ``snapshot_refs`` integration."""

    def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
        ...


# ─────────────────────────────────────────────────────────────────────────────
# CoverageReport & DataProvenance (§9.2, §18, H-04, H-11)
# ─────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class CoverageIssue:
    code: str
    severity: str  # "WARN" | "REJECT_OVERRIDABLE" | "REJECT_HARD"
    message: str
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CoverageReport:
    decision: str  # "PROCEED" | "WARN" | "REJECT"
    allow_partial_history: bool
    upstream_pagination_complete: bool | None
    expected_session_coverage_complete: bool | None
    pagination_stop: str | None
    calendar_id: str | None
    requested_start_date: str | None
    requested_end_date: str | None
    expected_sessions_count: int | None
    actual_sessions_count: int
    authorized_closures_count: int | None
    first_finalized_utc: str | None
    last_finalized_utc: str | None
    missing_leading_sessions: list[str]
    missing_trailing_sessions: list[str]
    missing_interior_sessions: list[str]
    missing_interior_pct: float | None
    missing_interior_denominator: int | None
    max_consecutive_missing_interior: int
    unexpected_timestamps: list[str]
    duplicate_timestamps_removed: int
    dropped_rows_upstream: int
    dropped_rows_local: int
    dropped_rows_ratio: float
    last_bar_status: str
    unknown_coverage: bool
    revision_coverage_loss_bars: int
    issues: list[CoverageIssue]

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["issues"] = [i.to_dict() for i in self.issues]
        return d


@dataclass
class DataProvenance:
    provider: str
    provider_version: str
    canonical_symbol: str
    requested_symbol: str
    effective_symbol: str
    requested_adjustment: str
    effective_adjustment: str
    adjustment_fallback_reason: str | None
    requested_session_type: str
    effective_session_type: str | None
    interval: str
    requested_start_utc: str | None
    requested_end_utc: str | None
    effective_first_utc: str | None
    effective_last_utc: str | None
    calendar_id: str | None
    exchange_timezone: str | None
    data_server: str
    feed_delay_sec: int | None
    pagination_stop: str | None
    pages_fetched: int
    row_count: int
    cache_status: str  # "hit" | "miss" | "tail_append" | "full_refresh" | "replay" | "bypass"
    snapshot_sha256: str | None
    dataset_version: int | None
    revision_status: str
    history_coverage_loss_bars: int
    prior_unrevised_snapshot_sha256: str | None
    finalized_only: bool
    fetched_at_utc: str  # Strictly ORIGINAL acquisition timestamp (never overwritten on hit/replay!)
    coverage_report: dict[str, Any]
    warnings: list[str] = field(default_factory=list)
    instrument: dict[str, Any] = field(default_factory=dict)
    accessed_at_utc: str = ""
    served_from: str = "provider"  # "provider" | "cache" | "manifest_replay"
    replay_manifest_id: str | None = None
    sent_session_type: str = "regular"
    session_verification_status: str = "unverified_upstream_request_only"
    is_complete_upstream: bool | None = None
    dropped_rows_upstream: int = 0
    dropped_rows_local: int = 0
    duplicates_removed: int = 0
    last_bar_complete_at_fetch: bool | None = None
    original_first_utc: str | None = None
    original_last_utc: str | None = None
    original_row_count: int | None = None
    upstream_commit: str = UPSTREAM_COMMIT_PIN

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        factor, basis = get_annualization_factor(self.calendar_id, self.interval, self.requested_session_type)
        out.update(annualization_factor=factor, annualization_basis=basis)
        return out


@dataclass
class CacheResult:
    df: pd.DataFrame
    coverage: CoverageReport
    provenance: DataProvenance
    provisional_df: pd.DataFrame | None = None


def _cal_parse_bound_to_utc(cal: Any, value: str | dt.date | dt.datetime, *, is_end: bool = False) -> dt.datetime:
    if hasattr(cal, "parse_bound_to_utc"):
        return cal.parse_bound_to_utc(value, is_end=is_end)
    s_utc, e_excl = cal.date_range_to_utc_half_open_bounds(value, value)
    return (e_excl - dt.timedelta(microseconds=1)) if is_end else s_utc


def _validate_utc_bounds(start_date: Any, end_date: Any) -> None:
    has_s = start_date is not None and start_date != ""
    has_e = end_date is not None and end_date != ""
    s_utc = None
    if has_s:
        s_utc = (
            _parse_iso_timestamp_to_utc(start_date, dt.timezone.utc)
            if is_datetime_bound(start_date)
            else pd.Timestamp(_parse_iso_date(start_date), tz="UTC")
        )
    if has_e:
        if is_datetime_bound(end_date):
            e_utc = _parse_iso_timestamp_to_utc(end_date, dt.timezone.utc)
            if s_utc is not None and e_utc < s_utc:
                raise CalendarRangeError(f"end_date {end_date} precedes start_date {start_date}")
        else:
            e_d = _parse_iso_date(end_date)
            e_excl = pd.Timestamp(e_d, tz="UTC") + pd.Timedelta(days=1)
            if s_utc is not None and e_excl <= s_utc:
                raise CalendarRangeError(f"end_date {end_date} precedes start_date {start_date}")


def _parse_strict_iso_bound(val: Any, *, is_end: bool = False, allow_datetime_objs: bool = False) -> pd.Timestamp:
    if isinstance(val, str):
        if not val or val != val.strip():
            raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}")
        try:
            if _ISO_DATE_ONLY_RE.fullmatch(val):
                ts = pd.Timestamp(_parse_iso_date(val), tz="UTC")
                return ts + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1) if is_end else ts
            if _ISO_DATETIME_RE.fullmatch(val):
                return _parse_iso_timestamp_to_utc(val, dt.timezone.utc)
        except (TypeError, ValueError, CalendarRangeError) as exc:
            raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}") from exc
        raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}")
    if allow_datetime_objs and not isinstance(val, bool):
        if val is pd.NaT:
            raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}")
        try:
            if isinstance(val, pd.Timestamp):
                if pd.isna(val):
                    raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}")
                return val.tz_localize("UTC") if val.tzinfo is None else val.tz_convert("UTC")
            if isinstance(val, dt.datetime):
                ts = pd.Timestamp(val)
                if pd.isna(ts):
                    raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}")
                return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
            if isinstance(val, dt.date):
                ts = pd.Timestamp(val, tz="UTC")
                return ts + pd.Timedelta(days=1) - pd.Timedelta(nanoseconds=1) if is_end else ts
        except (TypeError, ValueError, CalendarRangeError) as exc:
            raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}") from exc
    raise SnapshotIdentityMismatchError(f"Input manifest has invalid ISO bound {val!r}")


def _to_utc_datetime(val: Any) -> dt.datetime:
    raw = pd.Timestamp(val)
    return (raw.tz_localize("UTC") if raw.tzinfo is None else raw.tz_convert("UTC")).to_pydatetime()


def _cal_bounds_half_open(cal: Any, start: Any, end: Any) -> tuple[dt.datetime, dt.datetime]:
    if hasattr(cal, "bounds_to_utc_half_open"):
        s_utc, e_excl = cal.bounds_to_utc_half_open(start, end)
        return _to_utc_datetime(s_utc), _to_utc_datetime(e_excl)
    s_is_dt = is_datetime_bound(start)
    e_is_dt = is_datetime_bound(end)
    s_parsed = _parse_iso_timestamp_to_utc(start, dt.timezone.utc) if s_is_dt else _parse_iso_date(start)
    e_parsed = _parse_iso_timestamp_to_utc(end, dt.timezone.utc) if e_is_dt else _parse_iso_date(end)
    s_utc, e_excl = cal.date_range_to_utc_half_open_bounds(start, end)
    s_cal_u = pd.Timestamp(_to_utc_datetime(s_utc))
    e_cal_u = pd.Timestamp(_to_utc_datetime(e_excl))
    s_ts = s_parsed if s_is_dt else s_cal_u
    e_ts = e_parsed if e_is_dt else e_cal_u
    if (e_ts < s_ts) if e_is_dt else (e_ts <= s_ts):
        raise CalendarRangeError(f"end {end!r} precedes start {start!r}")
    return s_cal_u.to_pydatetime(), e_cal_u.to_pydatetime()


def _cal_filter_df(
    cal: Any,
    df: pd.DataFrame,
    start: str | None,
    end: str | None,
    *,
    interval: str = "1D",
    session_type: str = "regular",
) -> pd.DataFrame:
    if hasattr(cal, "filter_df_by_bounds"):
        return cal.filter_df_by_bounds(df, start, end, interval=interval, session_type=session_type)
    return cal.filter_df_by_session_dates(df, start, end)


def _cal_eval_finalization(
    cal: Any,
    bar_ts_utc: Any,
    last_bar_complete_upstream: bool | None,
    *,
    interval: str = "1D",
    session_type: str = "regular",
    now_utc: dt.datetime | None = None,
    feed_delay_sec: int | None = 0,
    provider_hint: str = "fx_idc",
) -> Any:
    if interval != "1D" or isinstance(cal, MarketCalendar):
        return cal.evaluate_bar_finalization(
            bar_ts_utc,
            last_bar_complete_upstream,
            interval=interval,
            session_type=session_type,
            now_utc=now_utc,
            feed_delay_sec=feed_delay_sec,
            provider_hint=provider_hint,
        )
    return cal.evaluate_bar_finalization(
        bar_ts_utc,
        last_bar_complete_upstream,
        now_utc=now_utc,
        feed_delay_sec=feed_delay_sec,
        provider_hint=provider_hint,
    )


def _cal_is_cache_fresh(
    cal: Any,
    last_ts: Any,
    *,
    interval: str = "1D",
    session_type: str = "regular",
    now_utc: dt.datetime | None = None,
    feed_delay_sec: int = 0,
) -> bool:
    if interval != "1D" or isinstance(cal, MarketCalendar):
        return cal.is_cache_fresh(
            last_ts,
            interval=interval,
            session_type=session_type,
            now_utc=now_utc,
            feed_delay_sec=feed_delay_sec,
        )
    return cal.is_cache_fresh(last_ts, now_utc=now_utc, feed_delay_sec=feed_delay_sec)


def evaluate_coverage(
    df: pd.DataFrame,
    *,
    calendar: MarketCalendar | None,
    interval: str = "1D",
    session_type: str = "regular",
    requested_start_date: str | None = None,
    requested_end_date: str | None = None,
    pagination_stop: str | None = None,
    is_complete_upstream: bool | None = None,
    dropped_rows_upstream: int = 0,
    dropped_rows_local: int = 0,
    duplicates_removed: int = 0,
    last_bar_complete_upstream: bool | None = True,
    feed_delay_sec: int | None = 0,
    now_utc: dt.datetime | None = None,
    allow_partial_history: bool = False,
    drop_incomplete_last_bar: bool = True,
    min_required_rows: int | None = None,
    warmup_bars: int = 0,
    unrecoverable_pre_revision: bool = False,
    revision_coverage_loss_bars: int = 0,
    provider_hint: str = "fx_idc",
    expect_latest_history: bool = True,
) -> tuple[CoverageReport, pd.DataFrame, pd.DataFrame | None]:
    """Evaluates ALL simultaneous Section 9.2 coverage checks and enforces strict precedence."""
    if pagination_stop is not None and pagination_stop not in VALID_PAGINATION_STOPS:
        raise ValueError(
            f"Invalid PaginationStop {pagination_stop!r}; allowed: {sorted(VALID_PAGINATION_STOPS)} + [None]"
        )

    norm_iv = normalize_interval(interval)
    norm_sess = normalize_session(session_type)
    is_intraday = norm_iv in INTRADAY_INTERVALS

    issues: list[CoverageIssue] = []
    provisional_df: pd.DataFrame | None = None
    work_df = df.copy()
    last_bar_status = "finalized"

    # 1. Final-bar completeness check (closes upstream last_bar_complete=None gap)
    if not work_df.empty:
        last_ts = work_df.index[-1]
        if calendar is not None:
            fin_dec = _cal_eval_finalization(
                calendar,
                last_ts,
                last_bar_complete_upstream,
                interval=norm_iv,
                session_type=norm_sess,
                now_utc=now_utc,
                feed_delay_sec=feed_delay_sec,
                provider_hint=provider_hint,
            )
            last_bar_status = fin_dec.status
            if fin_dec.status == "provisional":
                provisional_df = work_df.iloc[-1:].copy()
                work_df = work_df.iloc[:-1].copy()
                issues.append(CoverageIssue(
                    "PROVISIONAL_FINAL_BAR", "WARN",
                    "Excluded incomplete/provisional latest bar from finalized history.",
                    {"bar_ts_utc": last_ts.isoformat(), "reason": fin_dec.reason},
                ))
            elif fin_dec.status == "inferred_finalized":
                issues.append(CoverageIssue(
                    "LAST_BAR_COMPLETENESS_INFERRED", "WARN",
                    "Upstream last_bar_complete was None; finalized via calendar close + feed delay + 5s grace.",
                    {"bar_ts_utc": last_ts.isoformat(), "expected_close_utc": fin_dec.expected_close_utc},
                ))
            elif fin_dec.status == "unknown":
                provisional_df = work_df.iloc[-1:].copy()
                work_df = work_df.iloc[:-1].copy()
                issues.append(CoverageIssue(
                    "UNKNOWN_FINAL_BAR_STATUS", "WARN",
                    "Final-bar completeness could not be verified safely; excluded from finalized snapshot.",
                    {"bar_ts_utc": last_ts.isoformat(), "reason": fin_dec.reason},
                ))
        else:
            if last_bar_complete_upstream is False:
                last_bar_status = "provisional"
                provisional_df = work_df.iloc[-1:].copy()
                work_df = work_df.iloc[:-1].copy()
                issues.append(CoverageIssue(
                    "PROVISIONAL_FINAL_BAR", "WARN",
                    "Dropped provisional latest bar (no calendar available).",
                    {"bar_ts_utc": last_ts.isoformat()},
                ))
            elif last_bar_complete_upstream is None:
                last_bar_status = "unknown"
                provisional_df = work_df.iloc[-1:].copy()
                work_df = work_df.iloc[:-1].copy()
                issues.append(CoverageIssue(
                    "UNKNOWN_FINAL_BAR_STATUS", "WARN",
                    "last_bar_complete is None without calendar verification; excluded from finalized snapshot.",
                    {"bar_ts_utc": last_ts.isoformat()},
                ))

    # 2. Unrecoverable pre-revision history (always REJECT_HARD)
    if unrecoverable_pre_revision:
        issues.append(CoverageIssue(
            "UNRECOVERABLE_PRE_REVISION_HISTORY", "REJECT_HARD",
            "Requested window reaches into unrevised history truncated by a corporate-action depth limit.",
            {"history_coverage_loss_bars": int(revision_coverage_loss_bars)},
        ))

    # 3. Empty result (always REJECT_HARD for data-consuming request)
    row_count = len(work_df)
    if row_count == 0:
        issues.append(CoverageIssue(
            "EMPTY_RESULT", "REJECT_HARD",
            "Zero finalized bars returned for data-consuming request.",
            {},
        ))

    # 4. Warmup / minimum usable rows (always REJECT_HARD)
    if min_required_rows is not None:
        usable = max(0, row_count - max(0, int(warmup_bars)))
        if usable < int(min_required_rows):
            issues.append(CoverageIssue(
                "INSUFFICIENT_WARMUP_OR_ML_MIN_ROWS", "REJECT_HARD",
                f"Post-warmup usable rows ({usable}) below required minimum ({min_required_rows}).",
                {"row_count": row_count, "warmup_bars": warmup_bars, "usable_rows": usable, "min_required_rows": min_required_rows},
            ))

    # 5. Pagination transport failure
    if pagination_stop in ("timeout", "connection_closed"):
        issues.append(CoverageIssue(
            "PAGINATION_TRANSPORT_INCOMPLETE", "REJECT_OVERRIDABLE",
            f"Pagination stopped prematurely due to transport issue: {pagination_stop}",
            {"pagination_stop": pagination_stop},
        ))

    # 6. Calendar expected-session coverage (independent of pagination completion!)
    missing_leading: list[str] = []
    missing_trailing: list[str] = []
    missing_interior: list[str] = []
    unexpected_ts: list[str] = []
    actual_count = row_count
    expected_count: int | None = None
    authorized_closures: int | None = None
    missing_pct: float | None = None
    missing_denom: int | None = None
    max_consec_interior = 0
    unknown_cov = calendar is None
    cov_complete: bool | None = None

    first_finalized_iso = work_df.index[0].isoformat() if row_count > 0 else None
    last_finalized_iso = work_df.index[-1].isoformat() if row_count > 0 else None

    if calendar is not None:
        actual_dates = [
            calendar.utc_to_session_date(ts, provider_hint=provider_hint) for ts in work_df.index
        ]
        if is_intraday:
            eff_now = now_utc or dt.datetime.now(UTC)
            try:
                latest_bar_open, _latest_bar_close = calendar.latest_expected_finalized_bar(
                    norm_iv, norm_sess, now_utc=eff_now, feed_delay_sec=max(0, int(feed_delay_sec or 0))
                )
            except CalendarRangeError:
                latest_bar_open = None
            start_b_utc = (
                calendar.parse_bound_to_utc(requested_start_date, is_end=False)
                if requested_start_date
                else (work_df.index[0].to_pydatetime() if row_count > 0 else None)
            )
            if requested_end_date:
                req_end_utc = calendar.parse_bound_to_utc(requested_end_date, is_end=True)
                if latest_bar_open is not None:
                    # Only cap at latest finalized bar when request reaches past now
                    end_cap = calendar.bar_close_utc(latest_bar_open, norm_iv, norm_sess, provider_hint=provider_hint)
                    if req_end_utc > end_cap:
                        req_end_utc = latest_bar_open
                end_b_utc = req_end_utc
            elif expect_latest_history and latest_bar_open is not None:
                end_b_utc = latest_bar_open
            elif row_count > 0:
                end_b_utc = work_df.index[-1].to_pydatetime()
            else:
                end_b_utc = None

            if start_b_utc is not None and end_b_utc is not None and end_b_utc >= start_b_utc:
                bar_gap = calendar.analyze_intraday_bar_gaps(
                    list(work_df.index), start_b_utc, end_b_utc, norm_iv, norm_sess, provider_hint=provider_hint
                )
                expected_count = bar_gap["expected_sessions_count"]
                actual_count = bar_gap["actual_sessions_count"]
                authorized_closures = None
                missing_leading = bar_gap["leading_missing_bars"]
                missing_trailing = bar_gap["trailing_missing_bars"]
                missing_interior = bar_gap["interior_missing_bars"]
                unexpected_ts = bar_gap["unexpected_bars"]
                max_consec_interior = 0
                missing_pct = bar_gap["missing_bar_pct"]
                missing_denom = bar_gap["expected_bars_count"]
                cov_complete = (
                    row_count > 0
                    and bar_gap["missing_bars_count"] == 0
                    and not unexpected_ts
                )
                if pagination_stop in ("bar_limit", "max_pages", "no_more_data") and missing_leading:
                    issues.append(CoverageIssue(
                        "PAGINATION_DEPTH_TRUNCATED", "REJECT_OVERRIDABLE",
                        f"Pagination stopped ({pagination_stop}) before requested start ({requested_start_date}).",
                        {"pagination_stop": pagination_stop, "missing_leading_bars": len(missing_leading)},
                    ))
                if bar_gap["missing_bars_count"] > 0 and bar_gap["expected_bars_count"] > 0:
                    mb_pct = bar_gap["missing_bar_pct"]
                    if norm_sess == "regular":
                        sev = "WARN" if mb_pct <= 0.15 else "REJECT_OVERRIDABLE"
                    else:
                        sev = "WARN"
                    issues.append(CoverageIssue(
                        "MISSING_INTRADAY_BARS_WITHIN_SESSION", sev,
                        f"Missing {bar_gap['missing_bars_count']}/{bar_gap['expected_bars_count']} expected "
                        f"{norm_iv} ({norm_sess}) bars ({mb_pct * 100:.2f}%).",
                        {
                            "interval": norm_iv,
                            "session_type": norm_sess,
                            "missing_bars_count": bar_gap["missing_bars_count"],
                            "expected_bars_count": bar_gap["expected_bars_count"],
                            "missing_bar_pct": mb_pct,
                            "missing_leading_count": len(missing_leading),
                            "missing_trailing_count": len(missing_trailing),
                            "missing_interior_count": len(missing_interior),
                            "samples": (missing_interior or missing_leading or missing_trailing)[:10],
                        },
                    ))
                if unexpected_ts:
                    u_sev = "WARN" if len(unexpected_ts) <= 2 else "REJECT_OVERRIDABLE"
                    issues.append(CoverageIssue(
                        "UNEXPECTED_SESSIONS", u_sev,
                        f"Observed {len(unexpected_ts)} unexpected {norm_iv} bar timestamp(s) outside {calendar.calendar_id} {norm_sess} window.",
                        {"unexpected_count": len(unexpected_ts), "samples": unexpected_ts[:10]},
                    ))
            else:
                unknown_cov = True
                issues.append(CoverageIssue(
                    "UNKNOWN_CALENDAR_COVERAGE", "WARN",
                    "Expected intraday bar bounds could not be established for coverage evaluation.",
                    {"interval": norm_iv, "requested_start": requested_start_date, "requested_end": requested_end_date},
                ))
        elif norm_iv == "1W":
            win_start = requested_start_date[:10] if requested_start_date else (actual_dates[0] if actual_dates else None)
            try:
                latest_wk_open, _latest_wk_close = calendar.latest_expected_finalized_bar(
                    "1W", norm_sess, now_utc=now_utc, feed_delay_sec=max(0, int(feed_delay_sec or 0))
                )
                latest_fin_wk_date = calendar.utc_to_session_date(latest_wk_open, provider_hint=provider_hint)
            except CalendarRangeError:
                latest_fin_wk_date = calendar.latest_expected_finalized_session(
                    now_utc=now_utc, feed_delay_sec=max(0, int(feed_delay_sec or 0))
                )
            if requested_end_date:
                win_end = min(requested_end_date[:10], latest_fin_wk_date)
            elif expect_latest_history:
                win_end = latest_fin_wk_date
            elif actual_dates:
                win_end = actual_dates[-1]
            else:
                win_end = None
            if win_start and win_end and win_end >= win_start:
                wk_gap = calendar.analyze_weekly_gaps(list(work_df.index), win_start, win_end, provider_hint=provider_hint)
                expected_count = wk_gap["expected_weeks_count"]
                authorized_closures = None
                missing_leading = wk_gap["leading_missing"]
                missing_trailing = wk_gap["trailing_missing"]
                missing_interior = wk_gap["interior_missing"]
                unexpected_ts = wk_gap["unexpected_weeks"]
                max_consec_interior = wk_gap["max_consecutive_interior_missing"]
                missing_pct = wk_gap["missing_interior_pct"]
                missing_denom = wk_gap["missing_interior_denominator"]
                cov_complete = (
                    row_count > 0
                    and not missing_leading
                    and not missing_trailing
                    and not missing_interior
                    and not unexpected_ts
                )
                if pagination_stop in ("bar_limit", "max_pages", "no_more_data") and missing_leading:
                    issues.append(CoverageIssue(
                        "PAGINATION_DEPTH_TRUNCATED", "REJECT_OVERRIDABLE",
                        f"Pagination stopped ({pagination_stop}) before requested start ({win_start}).",
                        {"pagination_stop": pagination_stop, "missing_leading_count": len(missing_leading)},
                    ))
                if missing_leading and row_count > 0:
                    issues.append(CoverageIssue(
                        "START_COVERAGE_SHORTFALL", "REJECT_OVERRIDABLE",
                        f"Missing {len(missing_leading)} leading expected week(s) starting {missing_leading[0]}.",
                        {"missing_leading_count": len(missing_leading), "first_missing": missing_leading[0]},
                    ))
                if missing_trailing and row_count > 0:
                    issues.append(CoverageIssue(
                        "END_COVERAGE_SHORTFALL", "REJECT_OVERRIDABLE",
                        f"Missing {len(missing_trailing)} trailing expected finalized week(s) ending {missing_trailing[-1]}.",
                        {"missing_trailing_count": len(missing_trailing), "last_missing": missing_trailing[-1]},
                    ))
                if unexpected_ts:
                    u_sev = "WARN" if len(unexpected_ts) <= 2 else "REJECT_OVERRIDABLE"
                    issues.append(CoverageIssue(
                        "UNEXPECTED_SESSIONS", u_sev,
                        f"Observed {len(unexpected_ts)} unexpected weekly bar(s) outside {calendar.calendar_id} window.",
                        {"unexpected_count": len(unexpected_ts), "samples": unexpected_ts[:10]},
                    ))
                n_int = len(missing_interior)
                if n_int > 0 and missing_pct is not None:
                    if max_consec_interior > 5 or missing_pct >= 0.05:
                        sev = "REJECT_HARD"
                    elif max_consec_interior in (4, 5) or missing_pct >= 0.01:
                        sev = "REJECT_OVERRIDABLE"
                    else:
                        sev = "WARN"
                    issues.append(CoverageIssue(
                        "MISSING_INTERIOR_SESSIONS", sev,
                        f"Missing {n_int}/{missing_denom} interior expected week(s) ({missing_pct * 100:.2f}%).",
                        {"missing_count": n_int, "denominator": missing_denom, "missing_pct": missing_pct},
                    ))
            else:
                unknown_cov = True
                issues.append(CoverageIssue(
                    "UNKNOWN_CALENDAR_COVERAGE", "WARN",
                    "Expected weekly bounds could not be established for coverage evaluation.",
                    {"win_start": win_start, "win_end": win_end},
                ))
        else:
            win_start = requested_start_date[:10] if requested_start_date else (actual_dates[0] if actual_dates else None)
            latest_fin_sess = calendar.latest_expected_finalized_session(
                now_utc=now_utc, feed_delay_sec=max(0, int(feed_delay_sec or 0)),
                **({"session_type": norm_sess} if isinstance(calendar, MarketCalendar) else {})
            )
            if requested_end_date:
                win_end = min(requested_end_date[:10], latest_fin_sess)
            elif expect_latest_history:
                # H-06: Stale history without explicit end_date evaluates through latest finalized session!
                win_end = latest_fin_sess
            elif actual_dates:
                win_end = actual_dates[-1]
            else:
                win_end = None

            if win_start and win_end and win_end >= win_start:
                gap_info = calendar.analyze_expected_session_gaps(actual_dates, win_start, win_end)
                expected_count = gap_info["expected_sessions_count"]
                authorized_closures = gap_info["authorized_closures_count"]
                missing_leading = gap_info["leading_missing"]
                missing_trailing = gap_info["trailing_missing"]
                missing_interior = gap_info["interior_missing"]
                unexpected_ts = gap_info["unexpected_sessions"]
                max_consec_interior = gap_info["max_consecutive_interior_missing"]
                missing_pct = gap_info["missing_interior_pct"]
                missing_denom = gap_info["missing_interior_denominator"]
                cov_complete = (
                    row_count > 0
                    and not missing_leading
                    and not missing_trailing
                    and not missing_interior
                    and not unexpected_ts
                )

                if pagination_stop in ("bar_limit", "max_pages", "no_more_data") and missing_leading:
                    issues.append(CoverageIssue(
                        "PAGINATION_DEPTH_TRUNCATED", "REJECT_OVERRIDABLE",
                        f"Pagination stopped ({pagination_stop}) before requested start ({win_start}).",
                        {"pagination_stop": pagination_stop, "missing_leading_count": len(missing_leading)},
                    ))
                if missing_leading and row_count > 0:
                    issues.append(CoverageIssue(
                        "START_COVERAGE_SHORTFALL", "REJECT_OVERRIDABLE",
                        f"Missing {len(missing_leading)} leading expected session(s) starting {missing_leading[0]}.",
                        {"missing_leading_count": len(missing_leading), "first_missing": missing_leading[0]},
                    ))
                if missing_trailing and row_count > 0:
                    issues.append(CoverageIssue(
                        "END_COVERAGE_SHORTFALL", "REJECT_OVERRIDABLE",
                        f"Missing {len(missing_trailing)} trailing expected finalized session(s) ending {missing_trailing[-1]}.",
                        {"missing_trailing_count": len(missing_trailing), "last_missing": missing_trailing[-1]},
                    ))
                if unexpected_ts:
                    u_sev = "WARN" if len(unexpected_ts) <= 2 else "REJECT_OVERRIDABLE"
                    issues.append(CoverageIssue(
                        "UNEXPECTED_SESSIONS", u_sev,
                        f"Observed {len(unexpected_ts)} unexpected session date(s) outside {calendar.calendar_id} window.",
                        {"unexpected_count": len(unexpected_ts), "samples": unexpected_ts[:10]},
                    ))

                n_int = len(missing_interior)
                if n_int > 0 and missing_pct is not None:
                    if max_consec_interior > 5 or missing_pct >= 0.05:
                        sev = "REJECT_HARD"
                    elif max_consec_interior in (4, 5) or missing_pct >= 0.01:
                        sev = "REJECT_OVERRIDABLE"
                    else:
                        sev = "WARN"
                    issues.append(CoverageIssue(
                        "MISSING_INTERIOR_SESSIONS", sev,
                        f"Missing {n_int}/{missing_denom} interior expected session(s) "
                        f"({missing_pct * 100:.2f}%, max consecutive={max_consec_interior}).",
                        {
                            "missing_count": n_int,
                            "denominator": missing_denom,
                            "missing_pct": missing_pct,
                            "max_consecutive": max_consec_interior,
                            "runs": gap_info["interior_missing_runs"][:10],
                        },
                    ))
            else:
                unknown_cov = True
                issues.append(CoverageIssue(
                    "UNKNOWN_CALENDAR_COVERAGE", "WARN",
                    "Expected-session bounds could not be established for coverage evaluation.",
                    {"win_start": win_start, "win_end": win_end},
                ))
                if pagination_stop in ("bar_limit", "max_pages", "no_more_data"):
                    issues.append(CoverageIssue(
                        "PAGINATION_DEPTH_TRUNCATED", "REJECT_OVERRIDABLE",
                        f"Pagination stopped ({pagination_stop}); start coverage unverified.",
                        {"pagination_stop": pagination_stop},
                    ))
    else:
        issues.append(CoverageIssue(
            "UNKNOWN_CALENDAR_COVERAGE", "WARN",
            "No exchange calendar available; expected-session completeness cannot be verified.",
            {},
        ))
        if pagination_stop in ("bar_limit", "max_pages", "no_more_data"):
            issues.append(CoverageIssue(
                "PAGINATION_DEPTH_TRUNCATED", "REJECT_OVERRIDABLE",
                f"Pagination stopped ({pagination_stop}) without calendar.",
                {"pagination_stop": pagination_stop},
            ))

    # 7. Dropped / malformed rows — strongest applicable rule ALWAYS wins!
    dropped_total = max(0, int(dropped_rows_upstream)) + max(0, int(dropped_rows_local))
    total_seen = row_count + dropped_total
    dropped_ratio = (dropped_total / total_seen) if total_seen > 0 else 0.0
    if dropped_total > 0:
        if dropped_total > 5 or dropped_ratio >= 0.02:
            d_sev = "REJECT_HARD"
        elif dropped_total >= 3 or dropped_ratio >= 0.005:
            d_sev = "REJECT_OVERRIDABLE"
        else:
            d_sev = "WARN"
        issues.append(CoverageIssue(
            "DROPPED_MALFORMED_ROWS", d_sev,
            f"Dropped {dropped_total} malformed row(s) ({dropped_ratio * 100:.3f}% of {total_seen} seen).",
            {"dropped_upstream": dropped_rows_upstream, "dropped_local": dropped_rows_local, "ratio": dropped_ratio},
        ))

    # 8. Deterministic decision precedence: REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED
    has_hard = any(i.severity == "REJECT_HARD" for i in issues)
    has_overridable = any(i.severity == "REJECT_OVERRIDABLE" for i in issues)
    has_warn = any(i.severity == "WARN" for i in issues)
    if has_hard:
        decision = "REJECT"
    elif has_overridable and not allow_partial_history:
        decision = "REJECT"
    elif has_overridable or has_warn:
        decision = "WARN"
    else:
        decision = "PROCEED"

    report = CoverageReport(
        decision=decision,
        allow_partial_history=bool(allow_partial_history),
        upstream_pagination_complete=is_complete_upstream,
        expected_session_coverage_complete=cov_complete,
        pagination_stop=pagination_stop,
        calendar_id=calendar.calendar_id if calendar else None,
        requested_start_date=requested_start_date[:10] if requested_start_date else None,
        requested_end_date=requested_end_date[:10] if requested_end_date else None,
        expected_sessions_count=expected_count,
        actual_sessions_count=actual_count,
        authorized_closures_count=authorized_closures,
        first_finalized_utc=first_finalized_iso,
        last_finalized_utc=last_finalized_iso,
        missing_leading_sessions=missing_leading,
        missing_trailing_sessions=missing_trailing,
        missing_interior_sessions=missing_interior,
        missing_interior_pct=missing_pct,
        missing_interior_denominator=missing_denom,
        max_consecutive_missing_interior=max_consec_interior,
        unexpected_timestamps=unexpected_ts,
        duplicate_timestamps_removed=int(duplicates_removed),
        dropped_rows_upstream=int(dropped_rows_upstream),
        dropped_rows_local=int(dropped_rows_local),
        dropped_rows_ratio=dropped_ratio,
        last_bar_status=last_bar_status,
        unknown_coverage=unknown_cov,
        revision_coverage_loss_bars=int(revision_coverage_loss_bars),
        issues=issues,
    )
    return report, work_df, provisional_df


# ─────────────────────────────────────────────────────────────────────────────
# Logical keys, fsync, SHA-256 & Corporate-Action Comparison
# ─────────────────────────────────────────────────────────────────────────────


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _fsync_dir(dir_path: Path) -> None:
    try:
        fd = os.open(str(dir_path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _canonical_json_bytes(obj: dict[str, Any]) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _sha256_json(obj: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical_json_bytes(obj)).hexdigest()


def _default_key_hash16(logical_key: dict[str, str]) -> str:
    return hashlib.sha256(_canonical_json_bytes(logical_key)).hexdigest()[:16]


def _safe_slug(logical_key: dict[str, str]) -> str:
    raw = f"{logical_key['canonical_symbol']}__{logical_key['interval']}__{logical_key['adjustment']}__{logical_key['session_type']}"
    return _SAFE_SLUG_RE.sub("_", raw).strip("_")


def _is_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_nonneg_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def _is_sha64(val: Any) -> bool:
    return isinstance(val, str) and len(val) == 64 and bool(_SHA256_RE.fullmatch(val))


def resolve_manifest_effective_field(body: dict[str, Any], field: str) -> Any:
    """Resolves a run-level manifest setting across body, fitted_transforms_summary states, and fundamentals default."""
    if field in body and body[field] is not None:
        return body[field]
    cand_states: list[Any] = []
    fts_obj = body.get("fitted_transforms_summary")
    if isinstance(fts_obj, dict):
        if isinstance(fts_obj.get("folds"), list):
            cand_states.extend(fts_obj["folds"])
        else:
            cand_states.append(fts_obj)
            cv_obj = fts_obj.get("cross_validation")
            if isinstance(cv_obj, dict) and isinstance(cv_obj.get("folds"), list):
                for cf in cv_obj["folds"]:
                    if isinstance(cf, dict):
                        cand_states.append(cf.get("fitted_transforms_summary"))
        for cst in cand_states:
            if isinstance(cst, dict) and cst.get(field) is not None:
                return cst[field]
    if field == "include_missing_flags" and cand_states:
        import sys as _sys

        _mrp_dir = str(Path(__file__).resolve().parent.parent / "Market_Regime_Prediction")
        if _mrp_dir not in _sys.path:
            _sys.path.insert(0, _mrp_dir)
        from preprocessing_pipeline import feature_names_for_set

        for cst in cand_states:
            if not isinstance(cst, dict):
                continue
            efs_s = cst.get("effective_feature_set")
            fnames = cst.get("feature_names")
            if isinstance(efs_s, str) and efs_s in SUPPORTED_INPUT_MANIFEST_FEATURE_SETS and isinstance(fnames, list):
                names_false = feature_names_for_set(efs_s, include_missing_flags=False)
                names_true = feature_names_for_set(efs_s, include_missing_flags=True)
                if names_true != names_false:
                    if fnames == names_true:
                        return True
                    if fnames == names_false:
                        return False
    if field == "fundamental_lag_days" and body.get("fundamentals"):
        return 45
    return None


def resolve_effective_manifest_lag(body: dict[str, Any]) -> int | None:
    """Returns effective integer fundamental_lag_days for a validated manifest, or None when absent everywhere."""
    val = resolve_manifest_effective_field(body, "fundamental_lag_days")
    return int(val) if val is not None else None


def _parse_iso_utc_strict(val: Any, label: str) -> dt.datetime:
    if not isinstance(val, str) or not val.strip():
        raise CacheCorruptionError(f"Invalid/missing UTC timestamp for {label}: {val!r}")
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(s)
    except Exception as exc:
        raise CacheCorruptionError(f"Unparseable UTC timestamp for {label}={val!r}: {exc}") from None
    if parsed.tzinfo is None:
        raise CacheCorruptionError(f"Naive timestamp disallowed for {label}={val!r}")
    return parsed.astimezone(UTC)


class _InvalidReferenceRegistryError(ValueError):
    """Raised when a SnapshotReferenceProvider returns a malformed reference collection (R-03.1)."""


def _validate_reference_registry_response(raw: Any) -> set[str]:
    """Strictly validates the complete reference-registry response before destructive GC (R-03.1)."""
    if raw is None or isinstance(raw, (str, bytes, bytearray, dict, int, float, bool)):
        raise _InvalidReferenceRegistryError(
            f"reference registry returned invalid collection type {type(raw).__name__}"
        )
    try:
        iterator = iter(raw)
    except TypeError as exc:
        raise _InvalidReferenceRegistryError(
            f"reference registry response is not iterable: {exc}"
        ) from None
    out: set[str] = set()
    for idx, item in enumerate(iterator):
        if not _is_sha64(item):
            raise _InvalidReferenceRegistryError(
                f"reference registry entry[{idx}] is not a valid 64-char lowercase hex SHA-256: {item!r}"
            )
        out.add(item)
    return out


def _validate_instrument_dict(inst: Any, canonical_symbol: str, label: str) -> InstrumentIdentity:
    try:
        return validate_instrument_identity_dict(inst, expected_canonical=canonical_symbol, label=label)
    except Exception as exc:
        raise CacheCorruptionError(f"{label} invalid instrument metadata: {exc}") from None


def _is_valid_logical_key(val: Any) -> bool:
    if not isinstance(val, dict):
        return False
    req = {"provider", "canonical_symbol", "interval", "adjustment", "session_type"}
    if set(val.keys()) != req:
        return False
    return all(isinstance(v, str) and bool(v) for v in val.values())


def _max_seen_version(meta: dict[str, Any] | None) -> int:
    if not isinstance(meta, dict):
        return 0
    mv = int(meta["dataset_version"]) if _is_int(meta.get("dataset_version")) and meta["dataset_version"] >= 1 else 0
    tv = meta.get("truncated_dataset_version")
    if _is_int(tv) and tv > mv:
        mv = int(tv)
    prevs = meta.get("previous_snapshots")
    if isinstance(prevs, list):
        for p in prevs:
            if isinstance(p, dict) and _is_int(p.get("dataset_version")) and p["dataset_version"] > mv:
                mv = int(p["dataset_version"])
    return mv


def compare_overlap_for_revision(
    cached_df: pd.DataFrame,
    fresh_df: pd.DataFrame,
    *,
    tick_size: float | None = None,
    overlap_expected: int = OVERLAP_BARS_DEFAULT,
) -> dict[str, Any]:
    """Compares overlapping finalized bars per Section 9.1 corporate-action rules (H-05).

    Rules:
      - Missing >= 50% of expected overlap (``shared * 2 <= expected``) triggers full refresh.
      - Price tolerance: ``abs_tol = max(1e-4, 0.5 * tick_size)``, ``rel_tol = 1e-5``.
      - Volume tolerance: ``|v_c - v_f| / max(|v_c|, |v_f|) > 0.01`` (zero vs non-zero or NaN vs finite diffs).
    """
    shared_idx = cached_df.index.intersection(fresh_df.index).sort_values()
    n_shared = len(shared_idx)
    if n_shared == 0:
        return {"status": "empty_overlap", "shared_bars": 0, "revision_detected": True, "reason": "OVERLAP_EMPTY"}

    expected_ref = min(int(overlap_expected), len(cached_df))
    shallow = n_shared < 5
    # Exact >= 50% missing boundary: 10 shared of 20 expected -> missing 10/20 = 50% -> True!
    malformed_half = (expected_ref >= 2) and (n_shared * 2 <= expected_ref)

    eff_tick = float(tick_size) if (tick_size is not None and np.isfinite(tick_size) and tick_size > 0) else 0.0
    abs_tol = max(PRICE_ABS_TOL_FLOOR, 0.5 * eff_tick)
    rel_tol = PRICE_REL_TOL

    c_sub = cached_df.loc[shared_idx]
    f_sub = fresh_df.loc[shared_idx]

    price_diffs = 0
    max_price_diff = 0.0
    vol_diffs = 0
    for col in ("Open", "High", "Low", "Close"):
        cv = c_sub[col].to_numpy(dtype="float64")
        fv = f_sub[col].to_numpy(dtype="float64")
        if not (np.isfinite(cv).all() and np.isfinite(fv).all()):
            return {"status": "malformed_overlap", "shared_bars": n_shared, "revision_detected": True, "reason": "OVERLAP_MALFORMED"}
        diff = np.abs(cv - fv)
        thresh = np.maximum(abs_tol, rel_tol * np.maximum(np.abs(cv), np.abs(fv)))
        bad = diff > thresh
        if bad.any():
            price_diffs += int(bad.sum())
            max_price_diff = max(max_price_diff, float(diff.max()))

    cv_vol = c_sub["Volume"].to_numpy(dtype="float64")
    fv_vol = f_sub["Volume"].to_numpy(dtype="float64")
    both_nan = np.isnan(cv_vol) & np.isnan(fv_vol)
    one_nan = np.isnan(cv_vol) ^ np.isnan(fv_vol)
    if one_nan.any():
        vol_diffs += int(one_nan.sum())
    both_valid = ~both_nan & ~one_nan
    if both_valid.any():
        a = cv_vol[both_valid]
        b = fv_vol[both_valid]
        zero_a = a == 0
        zero_b = b == 0
        vol_diffs += int((zero_a ^ zero_b).sum())
        pos = (~zero_a) & (~zero_b)
        if pos.any():
            rel_v = np.abs(a[pos] - b[pos]) / np.maximum(np.abs(a[pos]), np.abs(b[pos]))
            vol_diffs += int((rel_v > (VOLUME_RATIO_REVISION_TOL + 1e-12)).sum())

    revision = bool(price_diffs > 0 or vol_diffs > 0)
    if malformed_half:
        return {
            "status": "malformed_overlap_ratio",
            "shared_bars": n_shared,
            "expected_overlap": expected_ref,
            "revision_detected": True,
            "reason": "OVERLAP_MISSING_GE_50PCT",
            "price_diffs": price_diffs,
            "vol_diffs": vol_diffs,
        }
    return {
        "status": "revision_detected" if revision else ("overlap_shallow_match" if shallow else "match"),
        "shared_bars": n_shared,
        "shallow": shallow,
        "revision_detected": revision,
        "reason": "OVERLAP_SHALLOW" if (shallow and not revision) else ("CORPORATE_ACTION_REVISION" if revision else "WITHIN_TOLERANCE"),
        "price_diffs": price_diffs,
        "vol_diffs": vol_diffs,
        "max_price_diff": max_price_diff,
        "abs_tol": abs_tol,
        "rel_tol": rel_tol,
    }


def _is_consistent_depth_truncation(
    fin_df: pd.DataFrame,
    cached_df: pd.DataFrame,
    cov: CoverageReport,
    pagination_stop: str | None,
    depth_info: dict[str, Any] | None = None,
) -> bool:
    """True only when a shorter replacement cleanly hit earlier-history depth (no interior/trailing/hard/transport errors)."""
    if depth_info is not None:
        if depth_info.get("lost_interior_sessions", 0) > 0 or depth_info.get("lost_trailing_sessions", 0) > 0:
            return False
    return (
        not fin_df.empty
        and pagination_stop in ("bar_limit", "max_pages", "no_more_data")
        and fin_df.index[0] > cached_df.index[0]
        and not any(i.severity == "REJECT_HARD" for i in cov.issues)
        and all(
            i.code in _DEPTH_ONLY_CODES
            for i in cov.issues
            if i.severity == "REJECT_OVERRIDABLE"
        )
    )


def _request_reaches_before_bar(
    start_date: str | None,
    first_bar_ts: pd.Timestamp,
    cal: MarketCalendar | None,
    *,
    interval: str = "1D",
) -> bool:
    if start_date is None:
        return True
    if is_datetime_bound(start_date) or interval in INTRADAY_INTERVALS:
        if cal is not None:
            s_utc = _cal_parse_bound_to_utc(cal, start_date, is_end=False)
        else:
            s_ts = pd.Timestamp(start_date)
            s_utc = (s_ts.tz_localize("UTC") if s_ts.tzinfo is None else s_ts.tz_convert("UTC")).to_pydatetime()
        return s_utc < first_bar_ts.tz_convert("UTC").to_pydatetime()
    first_sess = cal.utc_to_session_date(first_bar_ts) if cal is not None else first_bar_ts.strftime("%Y-%m-%d")
    return start_date[:10] < first_sess


def _check_depth_preservation(
    cand_df: pd.DataFrame,
    cached_df: pd.DataFrame,
    cal: MarketCalendar | None,
    *,
    interval: str = "1D",
) -> dict[str, Any]:
    """Compares actual historical span & interior bars/sessions — never row count alone (H-05)."""
    if cand_df.empty:
        return {
            "preserved": False,
            "lost_earlier_bars": len(cached_df),
            "lost_trailing_bars": 0,
            "lost_interior_sessions": 0,
            "reason": "empty_candidate",
        }
    cand_first = cand_df.index[0]
    cand_last = cand_df.index[-1]
    lost_earlier = int((cached_df.index < cand_first).sum())
    lost_trailing = int((cached_df.index > cand_last).sum())
    if cal is not None and interval == "1D":
        c_sessions = {cal.utc_to_session_date(ts) for ts in cached_df.index}
        n_sessions = {cal.utc_to_session_date(ts) for ts in cand_df.index}
        cand_fs = cal.utc_to_session_date(cand_first)
        cand_ls = cal.utc_to_session_date(cand_last)
        lost_interior = len({s for s in c_sessions if cand_fs <= s <= cand_ls and s not in n_sessions})
        lost_earlier_sess = len({s for s in c_sessions if s < cand_fs})
        lost_trailing_sess = len({s for s in c_sessions if s > cand_ls})
    else:
        c_idx_mid = cached_df.index[(cached_df.index >= cand_first) & (cached_df.index <= cand_last)]
        lost_interior = len(c_idx_mid.difference(cand_df.index))
        lost_earlier_sess = lost_earlier
        lost_trailing_sess = lost_trailing

    preserved = (lost_earlier_sess == 0) and (lost_interior == 0) and (lost_trailing_sess == 0)
    return {
        "preserved": preserved,
        "lost_earlier_bars": lost_earlier,
        "lost_earlier_sessions": lost_earlier_sess,
        "lost_trailing_bars": lost_trailing,
        "lost_trailing_sessions": lost_trailing_sess,
        "lost_interior_sessions": lost_interior,
    }


def _empty_ohlcv_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Open": pd.Series(dtype="float64"),
            "High": pd.Series(dtype="float64"),
            "Low": pd.Series(dtype="float64"),
            "Close": pd.Series(dtype="float64"),
            "Volume": pd.Series(dtype="float64"),
        },
        index=pd.DatetimeIndex([], tz="UTC", name="timestamp_utc"),
    )


def _infer_cal_for_logical_key(logical_key: dict[str, str], now: dt.datetime | None = None) -> MarketCalendar | None:
    ex = logical_key["canonical_symbol"].split(":", 1)[0]
    try:
        from tv_symbols import _infer_asset_class, _infer_calendar_and_tz
        ac = _infer_asset_class(ex, None)
        cal_id, _ = _infer_calendar_and_tz(ex, ac)
    except Exception:
        cal_id = None
    if not cal_id:
        return None
    return get_market_calendar(cal_id, clock_fn=(lambda: now) if now is not None else None)


# ─────────────────────────────────────────────────────────────────────────────
# MarketDataCache
# ─────────────────────────────────────────────────────────────────────────────


class MarketDataCache:
    """Atomic, cross-process-locked, manifest-bound immutable OHLCV Parquet cache."""

    def __init__(
        self,
        cache_root: Path | str,
        provider: TradingViewProvider | None = None,
        *,
        clock_fn: Callable[[], dt.datetime] | None = None,
        key_hash_fn: Callable[[dict[str, str]], str] | None = None,
        overlap_bars: int = OVERLAP_BARS_DEFAULT,
    ) -> None:
        self.cache_root = Path(cache_root)
        self.provider = provider
        self._clock_fn = clock_fn or (lambda: dt.datetime.now(UTC))
        self._key_hash_fn = key_hash_fn or _default_key_hash16
        self.overlap_bars = max(5, int(overlap_bars))

    @property
    def snapshots_dir(self) -> Path:
        return self.cache_root / "snapshots" / "ohlcv"

    @property
    def manifests_dir(self) -> Path:
        return self.cache_root / "snapshots" / "manifests"

    @property
    def meta_dir(self) -> Path:
        return self.cache_root / "ohlcv"

    @property
    def locks_dir(self) -> Path:
        return self.cache_root / "locks"

    @property
    def gc_lock_path(self) -> Path:
        return self.locks_dir / "_snapshots_gc.lock"

    @property
    def corrupt_dir(self) -> Path:
        return self.cache_root / ".corrupt"

    @property
    def fundamentals_snapshots_dir(self) -> Path:
        return self.cache_root / "snapshots" / "fundamentals"

    @property
    def fundamentals_meta_dir(self) -> Path:
        return self.cache_root / "fundamentals"

    @property
    def calendar_snapshots_dir(self) -> Path:
        return self.cache_root / "snapshots" / "calendar"

    @property
    def calendar_meta_dir(self) -> Path:
        return self.cache_root / "calendar"

    @property
    def input_manifests_dir(self) -> Path:
        return self.cache_root / "snapshots" / "input_manifests"

    def _now_utc(self) -> dt.datetime:
        now = self._clock_fn()
        if now.tzinfo is None:
            return now.replace(tzinfo=UTC)
        return now.astimezone(UTC)

    def _build_logical_key(
        self,
        canonical_symbol: str,
        interval: str,
        effective_adjustment: str,
        effective_session: str,
    ) -> dict[str, str]:
        return {
            "provider": "tradingview",
            "canonical_symbol": validate_symbol_input(canonical_symbol),
            "interval": normalize_interval(interval),
            "adjustment": normalize_adjustment(effective_adjustment),
            "session_type": normalize_session(effective_session),
        }

    def _base_stem(self, logical_key: dict[str, str]) -> str:
        return f"{_safe_slug(logical_key)}__{self._key_hash_fn(logical_key)}"

    def _ensure_within_root(self, path: Path) -> Path:
        if self.cache_root.is_symlink():
            raise CacheCorruptionError(f"Refusing symlinked cache root: {self.cache_root}")
        root_res = self.cache_root.resolve()
        # Reject symlinks anywhere at or below cache_root!
        cur = path
        while cur != self.cache_root and cur != cur.parent:
            if cur.is_symlink():
                raise CacheCorruptionError(f"Refusing symlink inside cache root: {cur}")
            cur = cur.parent
        p_res = path.resolve()
        if not p_res.is_relative_to(root_res):
            raise CacheCorruptionError(f"Cache path {p_res} escapes cache root {root_res}")
        return p_res

    def _ensure_safe_dir(self, dir_path: Path, *, create: bool = False) -> Path:
        if self.cache_root.is_symlink():
            raise CacheCorruptionError(f"Refusing symlinked cache root: {self.cache_root}")
        root_res = self.cache_root.resolve()
        # Check every ancestor from dir_path up to cache_root (even before mkdir!)
        cur = dir_path
        while cur != self.cache_root and cur != cur.parent:
            if cur.is_symlink():
                raise CacheCorruptionError(f"Refusing symlinked cache directory: {cur}")
            if cur.exists() and not cur.is_dir():
                raise CacheCorruptionError(f"Expected directory inside cache, found non-directory: {cur}")
            cur = cur.parent
        p_res = dir_path.resolve()
        if not p_res.is_relative_to(root_res):
            raise CacheCorruptionError(f"Cache directory {p_res} escapes cache root {root_res}")
        if create:
            p_res.mkdir(parents=True, exist_ok=True)
            # Re-verify after creation
            if dir_path.is_symlink() or not p_res.is_dir():
                raise CacheCorruptionError(f"Cache directory unsafe after creation: {dir_path}")
        return p_res

    def _ensure_safe_file(self, path: Path) -> Path:
        safe = self._ensure_within_root(path)
        if safe.exists() and safe.is_dir():
            raise CacheCorruptionError(f"Expected file inside cache, found directory: {safe}")
        return safe

    def _lock_path(self, logical_key: dict[str, str]) -> Path:
        self._ensure_safe_dir(self.locks_dir, create=True)
        return self._ensure_safe_file(self.locks_dir / f"{self._base_stem(logical_key)}.lock")

    def _open_gc_lock(self, mode: int) -> Any:
        self._ensure_safe_dir(self.locks_dir, create=True)
        gp = self._ensure_safe_file(self.gc_lock_path)
        fh = gp.open("a+b")
        try:
            fcntl.flock(fh.fileno(), mode)
        except BaseException:
            fh.close()
            raise
        return fh

    def _resolve_pointer_path(self, logical_key: dict[str, str], *, for_write: bool) -> tuple[Path, dict[str, Any] | None]:
        """Resolves exact logical-key pointer with non-shadowing ``__cN`` collision probing (H-12)."""
        base = self._base_stem(logical_key)
        first_free: Path | None = None
        first_corrupt: Path | None = None
        for idx in range(0, 64):
            suffix = "" if idx == 0 else f"__c{idx}"
            cand = self._ensure_safe_file(self.meta_dir / f"{base}{suffix}.meta.json")
            if not cand.exists():
                if first_free is None:
                    first_free = cand
                if not for_write:
                    continue
                continue
            try:
                meta = json.loads(cand.read_text(encoding="utf-8"))
                if not isinstance(meta, dict):
                    raise ValueError("meta root must be dict")
            except Exception:
                # Do NOT stop probing — a corrupt unrelated colliding slot must never shadow a valid sibling!
                if first_corrupt is None:
                    first_corrupt = cand
                continue
            if meta.get("logical_key") == logical_key:
                return cand, meta
        if first_corrupt is not None:
            return first_corrupt, {"_corrupt_json": True}
        if first_free is not None:
            return first_free, None
        raise CacheError(f"Exhausted hash collision suffixes for {logical_key}")

    def _quarantine(self, path: Path, reason: str) -> Path | None:
        if not path.exists() or path.is_symlink():
            return None
        try:
            self._ensure_within_root(path)
            safe_cdir = self._ensure_safe_dir(self.corrupt_dir, create=True)
        except CacheCorruptionError:
            return None
        safe_reason = _SAFE_SLUG_RE.sub("_", reason)[:40]
        dst = self._ensure_within_root(safe_cdir / f"{path.name}.{int(time.time())}.{os.getpid()}.{safe_reason}")
        try:
            shutil.move(str(path), str(dst))
            _fsync_dir(safe_cdir)
            _fsync_dir(path.parent)
            return dst
        except OSError:
            return None

    # ── Atomic Snapshot & Immutable Manifest Writers/Readers (H-04, H-12) ──

    def _write_snapshot_atomic(self, finalized_df: pd.DataFrame) -> str:
        self._ensure_safe_dir(self.snapshots_dir, create=True)
        if finalized_df.empty:
            raise CacheError("Refusing to persist empty OHLCV snapshot")
        idx_utc = pd.DatetimeIndex(finalized_df.index)
        idx_utc = idx_utc.tz_localize("UTC") if idx_utc.tz is None else idx_utc.tz_convert("UTC")
        idx_ns = idx_utc.as_unit("ns")
        table = pa.table(
            {
                "timestamp_utc": pa.array(idx_ns.to_pydatetime(), type=pa.timestamp("ns", tz="UTC")),
                "Open": pa.array(finalized_df["Open"].to_numpy(dtype="float64"), type=pa.float64()),
                "High": pa.array(finalized_df["High"].to_numpy(dtype="float64"), type=pa.float64()),
                "Low": pa.array(finalized_df["Low"].to_numpy(dtype="float64"), type=pa.float64()),
                "Close": pa.array(finalized_df["Close"].to_numpy(dtype="float64"), type=pa.float64()),
                "Volume": pa.array(finalized_df["Volume"].to_numpy(dtype="float64"), type=pa.float64()),
                "is_finalized": pa.array(np.ones(len(finalized_df), dtype=bool), type=pa.bool_()),
            },
            schema=_PARQUET_SCHEMA,
        )
        tmp_path = self._ensure_safe_file(self.snapshots_dir / f".tmp.{os.getpid()}.{time.monotonic_ns()}.parquet")
        try:
            pq.write_table(table, tmp_path, compression="snappy")
            with tmp_path.open("rb") as fh:
                os.fsync(fh.fileno())
            sha = _sha256_file(tmp_path)
            target = self._ensure_safe_file(self.snapshots_dir / f"{sha}.parquet")
            if target.exists():
                if _sha256_file(target) == sha:
                    tmp_path.unlink(missing_ok=True)
                    # C-04.2: Refresh mtime on content-dedup reuse so age-based GC won't immediately collect reused bytes
                    try:
                        now_ts = self._now_utc().timestamp()
                        os.utime(target, (now_ts, now_ts))
                    except OSError:
                        pass
                    return sha
                self._quarantine(target, "dedup_hash_mismatch")
            os.replace(tmp_path, target)
            _fsync_dir(self.snapshots_dir)
            return sha
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise

    def _build_manifest_body(
        self,
        *,
        content_sha256: str,
        logical_key: dict[str, str],
        dataset_version: int,
        identity: InstrumentIdentity,
        data_server: str,
        fetched_at_utc: str,
        df: pd.DataFrame,
        pagination_stop: str | None,
        pages_fetched: int,
        is_complete_upstream: bool | None,
        dropped_rows_upstream: int,
        dropped_rows_local: int,
        duplicates_removed: int,
        last_bar_complete_at_fetch: bool | None,
        requested_adjustment: str,
        adjustment_fallback_reason: str | None,
        requested_session_type: str,
        sent_session_type: str,
        effective_session_type: str | None,
        session_verification_status: str,
        coverage: CoverageReport,
        revision_status: str = "clean",
        prior_unrevised_snapshot_sha256: str | None = None,
        history_coverage_loss_bars: int = 0,
    ) -> dict[str, Any]:
        return {
            "content_sha256": content_sha256,
            "logical_key": logical_key,
            "dataset_version": int(dataset_version),
            "provider": "tradingview",
            "provider_version": PROVIDER_REVISION,
            "upstream_commit": UPSTREAM_COMMIT_PIN,
            "instrument": identity.to_dict(),
            "calendar_id": identity.calendar_id,
            "quote_currency": identity.quote_currency,
            "asset_class": identity.asset_class,
            "data_server": data_server,
            "feed_delay_sec": identity.feed_delay_sec,
            "fetched_at_utc": fetched_at_utc,
            "row_count": int(len(df)),
            "first_bar_utc": df.index[0].isoformat(),
            "last_finalized_bar_utc": df.index[-1].isoformat(),
            "pagination_stop": pagination_stop,
            "pages_fetched": int(pages_fetched),
            "is_complete_upstream": is_complete_upstream,
            "dropped_rows_upstream": int(dropped_rows_upstream),
            "dropped_rows_local": int(dropped_rows_local),
            "duplicates_removed": int(duplicates_removed),
            "last_bar_complete_at_fetch": last_bar_complete_at_fetch,
            "last_bar_status": coverage.last_bar_status,
            "requested_adjustment": requested_adjustment,
            "effective_adjustment": logical_key["adjustment"],
            "adjustment_fallback_reason": adjustment_fallback_reason,
            "requested_session_type": requested_session_type,
            "sent_session_type": sent_session_type,
            "effective_session_type": effective_session_type,
            "session_verification_status": session_verification_status,
            "revision_status": revision_status,
            "prior_unrevised_snapshot_sha256": prior_unrevised_snapshot_sha256,
            "history_coverage_loss_bars": int(history_coverage_loss_bars),
            "original_coverage_summary": {
                "decision": coverage.decision,
                "expected_session_coverage_complete": coverage.expected_session_coverage_complete,
                "upstream_pagination_complete": coverage.upstream_pagination_complete,
                "expected_sessions_count": coverage.expected_sessions_count,
                "actual_sessions_count": coverage.actual_sessions_count,
                "missing_leading_count": len(coverage.missing_leading_sessions),
                "missing_interior_count": len(coverage.missing_interior_sessions),
                "missing_trailing_count": len(coverage.missing_trailing_sessions),
            },
        }

    def _write_manifest_atomic(self, body: dict[str, Any]) -> str:
        self._ensure_safe_dir(self.manifests_dir, create=True)
        manifest_id = _sha256_json(body)
        envelope = {
            "manifest_schema_version": MANIFEST_SCHEMA_VERSION,
            "manifest_id": manifest_id,
            "body": body,
        }
        target = self._ensure_safe_file(self.manifests_dir / f"{manifest_id}.json")
        if target.exists():
            try:
                existing = self._read_and_validate_manifest(manifest_id)
                if existing == body:
                    try:
                        now_ts = self._now_utc().timestamp()
                        os.utime(target, (now_ts, now_ts))
                    except OSError:
                        pass
                    return manifest_id
            except CacheCorruptionError:
                self._quarantine(target, "corrupt_manifest_dedup")
        tmp = self._ensure_safe_file(self.manifests_dir / f".tmp.{os.getpid()}.{time.monotonic_ns()}.json")
        try:
            with tmp.open("w", encoding="utf-8") as fh:
                fh.write(json.dumps(envelope, indent=2, sort_keys=True) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, target)
            _fsync_dir(self.manifests_dir)
            return manifest_id
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise

    def _read_and_validate_manifest(self, manifest_id: str) -> dict[str, Any]:
        if not _is_sha64(manifest_id):
            raise CacheCorruptionError(f"Invalid replay_manifest_id: {manifest_id!r}")
        mp = self._ensure_safe_file(self.manifests_dir / f"{manifest_id}.json")
        if not mp.is_file():
            raise SnapshotNotFoundError(f"Replay manifest missing: {manifest_id}")
        try:
            env = json.loads(mp.read_text(encoding="utf-8"))
        except Exception as exc:
            raise CacheCorruptionError(f"Malformed replay manifest {manifest_id}: {exc}") from None
        if not isinstance(env, dict):
            raise CacheCorruptionError(f"Replay manifest root must be dict: {manifest_id}")
        msv = env.get("manifest_schema_version")
        if not _is_int(msv) or msv != MANIFEST_SCHEMA_VERSION:
            raise CacheCorruptionError(f"Unsupported manifest_schema_version={msv!r}")
        body = env.get("body")
        if not isinstance(body, dict):
            raise CacheCorruptionError(f"Replay manifest body must be dict: {manifest_id}")
        try:
            recomputed = _sha256_json(body)
        except Exception as exc:
            raise CacheCorruptionError(f"Replay manifest {manifest_id} body not canonical JSON: {exc}") from None
        env_mid = env.get("manifest_id")
        if not _is_sha64(env_mid) or env_mid != manifest_id or recomputed != manifest_id:
            raise CacheCorruptionError(f"Replay manifest self-hash mismatch for {manifest_id}")
        missing = sorted(_REQUIRED_MANIFEST_BODY_KEYS - set(body.keys()))
        if missing:
            raise CacheCorruptionError(f"Replay manifest {manifest_id} missing required fields: {missing}")
        lkey = body.get("logical_key")
        if not _is_valid_logical_key(lkey):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} has invalid logical_key")
        if not _is_sha64(body.get("content_sha256")):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} has invalid content_sha256")
        if body.get("provider") not in (None, "tradingview"):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} invalid provider={body.get('provider')!r}")
        pv = body.get("provider_version")
        if not isinstance(pv, str) or pv not in COMPATIBLE_REPLAY_PROVIDER_REVISIONS:
            raise CacheCorruptionError(f"Incompatible replay provider_version={pv!r}")
        if not _is_int(body.get("dataset_version")) or body["dataset_version"] < 1:
            raise CacheCorruptionError(f"Invalid dataset_version={body.get('dataset_version')!r}")
        if not _is_int(body.get("row_count")) or body["row_count"] < 1:
            raise CacheCorruptionError(f"Invalid row_count={body.get('row_count')!r}")
        _validate_instrument_dict(body.get("instrument"), lkey["canonical_symbol"], f"Replay manifest {manifest_id}")
        first_dt = _parse_iso_utc_strict(body.get("first_bar_utc"), f"manifest[{manifest_id}].first_bar_utc")
        last_dt = _parse_iso_utc_strict(body.get("last_finalized_bar_utc"), f"manifest[{manifest_id}].last_finalized_bar_utc")
        if first_dt > last_dt:
            raise CacheCorruptionError(f"Replay manifest {manifest_id} first_bar_utc > last_finalized_bar_utc")
        _parse_iso_utc_strict(body.get("fetched_at_utc"), f"manifest[{manifest_id}].fetched_at_utc")
        for sk in ("data_server", "requested_adjustment", "effective_adjustment", "requested_session_type", "sent_session_type", "session_verification_status"):
            if not isinstance(body.get(sk), str) or not body[sk]:
                raise CacheCorruptionError(f"Replay manifest {manifest_id} invalid {sk}={body.get(sk)!r}")
        if body.get("effective_session_type") is not None and not isinstance(body.get("effective_session_type"), str):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} effective_session_type must be str or None")
        if body.get("adjustment_fallback_reason") is not None and not isinstance(body.get("adjustment_fallback_reason"), str):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} adjustment_fallback_reason must be str or None")
        rev = body.get("revision_status")
        if rev is not None and (not isinstance(rev, str) or rev not in ALLOWED_REVISION_STATUSES):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} invalid revision_status={rev!r}")
        prior_sha = body.get("prior_unrevised_snapshot_sha256")
        if prior_sha is not None and not _is_sha64(prior_sha):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} invalid prior_unrevised_snapshot_sha256={prior_sha!r}")
        for ck in ("pages_fetched", "dropped_rows_upstream", "dropped_rows_local", "duplicates_removed", "history_coverage_loss_bars"):
            if ck in body and body[ck] is not None and not _is_nonneg_int(body[ck]):
                raise CacheCorruptionError(f"Replay manifest {manifest_id} invalid counter {ck}={body[ck]!r}")
        for bk in ("is_complete_upstream", "last_bar_complete_at_fetch"):
            if bk in body and body[bk] is not None and not isinstance(body[bk], bool):
                raise CacheCorruptionError(f"Replay manifest {manifest_id} invalid bool {bk}={body[bk]!r}")
        ps = body.get("pagination_stop")
        if ps is not None and (not isinstance(ps, str) or ps not in VALID_PAGINATION_STOPS):
            raise CacheCorruptionError(f"Replay manifest {manifest_id} invalid pagination_stop={ps!r}")
        return body

    def _find_manifests_for_snapshot(
        self,
        content_sha256: str,
        *,
        logical_key: dict[str, str] | None = None,
        expected_dataset_version: int | None = None,
    ) -> tuple[list[tuple[str, dict[str, Any]]], list[tuple[str, dict[str, Any]]]]:
        """Returns ``(matching_filtered, all_for_sha)`` manifests under caller's GC lock."""
        all_for_sha: list[tuple[str, dict[str, Any]]] = []
        if not self.manifests_dir.exists():
            return [], []
        for mf in sorted(self.manifests_dir.glob("*.json")):
            if mf.is_symlink() or mf.is_dir():
                continue
            mid = mf.stem
            if not _is_sha64(mid):
                continue
            try:
                raw_env = json.loads(mf.read_text(encoding="utf-8"))
                raw_body = raw_env.get("body") if isinstance(raw_env, dict) else None
                claims_sha = isinstance(raw_body, dict) and raw_body.get("content_sha256") == content_sha256
            except Exception:
                continue
            if not claims_sha:
                continue
            # Strictly validate every manifest claiming this content_sha256 (catches tampering!)
            body = self._read_and_validate_manifest(mid)
            all_for_sha.append((mid, body))
        filtered = all_for_sha
        if logical_key is not None:
            filtered = [(m, b) for m, b in filtered if b["logical_key"] == logical_key]
        if expected_dataset_version is not None:
            filtered = [(m, b) for m, b in filtered if b["dataset_version"] == expected_dataset_version]
        return filtered, all_for_sha

    def _read_and_validate_snapshot(
        self,
        snapshot_sha256: str,
        *,
        expected_row_count: int | None = None,
        expected_first_utc: str | None = None,
        expected_last_utc: str | None = None,
        quarantine_on_corrupt: bool = True,
    ) -> pd.DataFrame:
        if not _is_sha64(snapshot_sha256):
            raise CacheCorruptionError(f"Invalid snapshot SHA-256: {snapshot_sha256!r}")
        snap_path = self._ensure_safe_file(self.snapshots_dir / f"{snapshot_sha256}.parquet")
        if not snap_path.is_file():
            raise SnapshotNotFoundError(f"Snapshot missing: {snapshot_sha256}")
        actual_sha = _sha256_file(snap_path)
        if actual_sha != snapshot_sha256:
            if quarantine_on_corrupt:
                self._quarantine(snap_path, "sha256_mismatch")
            raise CacheCorruptionError(f"Snapshot checksum mismatch: expected {snapshot_sha256}, got {actual_sha}")
        try:
            tbl = pq.read_table(snap_path)
            # C-02.3: Enforce EXACT Parquet schema (count, names, order, types; zero duplicates/extras)!
            exp_names = [f.name for f in _PARQUET_SCHEMA]
            got_names = list(tbl.schema.names)
            if got_names != exp_names:
                raise ValueError(f"Parquet schema columns {got_names} != expected {exp_names}")
            for i, fld in enumerate(_PARQUET_SCHEMA):
                got_type = tbl.schema.field(i).type
                if got_type != fld.type:
                    raise ValueError(f"column {fld.name} type {got_type} != {fld.type}")
            for req_col in _REQUIRED_PARQUET_NON_NULL_COLS:
                if tbl.column(req_col).null_count > 0:
                    raise ValueError(f"required column {req_col} contains null values")
            df = tbl.to_pandas()
        except Exception as exc:
            if quarantine_on_corrupt:
                self._quarantine(snap_path, "parquet_read_error")
            raise CacheCorruptionError(f"Corrupt Parquet snapshot {snapshot_sha256}: {exc}") from None

        if df.empty:
            if quarantine_on_corrupt:
                self._quarantine(snap_path, "empty_snapshot")
            raise CacheCorruptionError(f"Snapshot {snapshot_sha256} is empty")
        if expected_row_count is not None and len(df) != expected_row_count:
            raise CacheCorruptionError(f"Row count mismatch: meta={expected_row_count}, parquet={len(df)}")
        if not df["is_finalized"].all():
            raise CacheCorruptionError("Snapshot contains unfinalized row(s)")
        ts = pd.to_datetime(df["timestamp_utc"], utc=True)
        if not ts.is_monotonic_increasing or ts.duplicated().any():
            raise CacheCorruptionError("Snapshot timestamps are not strictly increasing unique UTC")
        out = df[["Open", "High", "Low", "Close", "Volume"]].copy()
        out.index = pd.DatetimeIndex(ts, name="timestamp_utc")
        if expected_first_utc and out.index[0].isoformat() != expected_first_utc:
            raise CacheCorruptionError(f"Snapshot first_bar_utc mismatch: {out.index[0].isoformat()} != {expected_first_utc}")
        if expected_last_utc and out.index[-1].isoformat() != expected_last_utc:
            raise CacheCorruptionError(f"Snapshot last_bar_utc mismatch: {out.index[-1].isoformat()} != {expected_last_utc}")
        o, h, lo, c, v = (out[col].to_numpy(dtype="float64") for col in ("Open", "High", "Low", "Close", "Volume"))
        if not (np.isfinite(o).all() and np.isfinite(h).all() and np.isfinite(lo).all() and np.isfinite(c).all()):
            raise CacheCorruptionError("Snapshot contains non-finite OHLC")
        if (o <= 0).any() or (c <= 0).any() or (h < lo).any():
            raise CacheCorruptionError("Snapshot violates OHLC invariants")
        if (h < np.maximum(o, c) - 1e-12).any() or (lo > np.minimum(o, c) + 1e-12).any():
            raise CacheCorruptionError("Snapshot violates High/Low bounds")
        if np.isinf(v).any() or (v[np.isfinite(v)] < 0).any():
            raise CacheCorruptionError("Snapshot violates Volume invariants")
        return out

    def _write_meta_atomic(self, meta_path: Path, meta: dict[str, Any]) -> None:
        meta_path = self._ensure_safe_file(meta_path)
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._ensure_safe_file(meta_path.with_name(f".{meta_path.name}.{os.getpid()}.{time.monotonic_ns()}.tmp"))
        try:
            with tmp.open("w", encoding="utf-8") as fh:
                fh.write(json.dumps(meta, indent=2, sort_keys=True) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, meta_path)
            _fsync_dir(meta_path.parent)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise

    def _validate_meta(self, meta: dict[str, Any], logical_key: dict[str, str]) -> None:
        if not isinstance(meta, dict) or meta.get("_corrupt_json"):
            raise CacheCorruptionError("Malformed pointer JSON")
        csv = meta.get("cache_schema_version")
        if not _is_int(csv) or csv != CACHE_SCHEMA_VERSION:
            raise CacheCorruptionError(f"Unsupported cache_schema_version={csv!r}")
        missing = sorted(_REQUIRED_META_KEYS - set(meta.keys()))
        if missing:
            raise CacheCorruptionError(f"Pointer metadata missing required keys: {missing}")
        if not _is_valid_logical_key(meta.get("logical_key")) or meta.get("logical_key") != logical_key:
            raise CacheCorruptionError("Pointer logical_key mismatch")
        pv = meta.get("provider_version")
        if not isinstance(pv, str) or pv not in COMPATIBLE_CACHE_PROVIDER_REVISIONS:
            raise CacheCorruptionError(f"Incompatible provider_version={pv!r}")
        _validate_instrument_dict(meta.get("instrument"), logical_key["canonical_symbol"], "Pointer")
        if not _is_int(meta.get("dataset_version")) or meta["dataset_version"] < 1:
            raise CacheCorruptionError(f"Invalid dataset_version={meta.get('dataset_version')!r}")
        if not _is_int(meta.get("row_count")) or meta["row_count"] < 1:
            raise CacheCorruptionError(f"Invalid row_count={meta.get('row_count')!r}")
        if not _is_sha64(meta.get("active_snapshot_sha256")):
            raise CacheCorruptionError("Invalid active_snapshot_sha256 in metadata")
        if not _is_sha64(meta.get("active_manifest_id")):
            raise CacheCorruptionError("Invalid active_manifest_id in metadata")
        first_dt = _parse_iso_utc_strict(meta.get("first_bar_utc"), "meta.first_bar_utc")
        last_dt = _parse_iso_utc_strict(meta.get("last_finalized_bar_utc"), "meta.last_finalized_bar_utc")
        if first_dt > last_dt:
            raise CacheCorruptionError("Pointer first_bar_utc > last_finalized_bar_utc")
        _parse_iso_utc_strict(meta.get("fetched_at_utc"), "meta.fetched_at_utc")
        if "data_server" in meta and (not isinstance(meta.get("data_server"), str) or not meta["data_server"]):
            raise CacheCorruptionError(f"Invalid data_server={meta.get('data_server')!r}")
        ps = meta.get("pagination_stop")
        if ps is not None and (not isinstance(ps, str) or ps not in VALID_PAGINATION_STOPS):
            raise CacheCorruptionError(f"Invalid pagination_stop={ps!r}")
        rev = meta.get("revision_status", "clean")
        if not isinstance(rev, str) or rev not in ALLOWED_REVISION_STATUSES:
            raise CacheCorruptionError(f"Invalid revision_status={rev!r}")
        for ref_k in ("active_manifest_id", "prior_unrevised_snapshot_sha256", "prior_unrevised_manifest_id", "truncated_snapshot_sha256", "truncated_manifest_id"):
            rv = meta.get(ref_k)
            if rv is not None and not _is_sha64(rv):
                raise CacheCorruptionError(f"Invalid {ref_k}={rv!r}")
        for ck in ("pages_fetched", "dropped_rows_upstream", "dropped_rows_local", "dropped_rows_total", "duplicates_removed", "history_coverage_loss_bars"):
            if ck in meta and meta[ck] is not None and not _is_nonneg_int(meta[ck]):
                raise CacheCorruptionError(f"Invalid meta counter {ck}={meta[ck]!r}")
        for bk in ("is_complete_upstream", "last_bar_complete_at_fetch"):
            if bk in meta and meta[bk] is not None and not isinstance(meta[bk], bool):
                raise CacheCorruptionError(f"Invalid meta bool {bk}={meta[bk]!r}")
        if rev == "full_refresh_depth_truncated":
            for req_tk in ("truncated_snapshot_sha256", "truncated_manifest_id", "prior_unrevised_snapshot_sha256"):
                if not _is_sha64(meta.get(req_tk)):
                    raise CacheCorruptionError(f"Truncated revision state missing valid {req_tk}")
            _parse_iso_utc_strict(meta.get("truncated_first_bar_utc"), "meta.truncated_first_bar_utc")
            if "truncated_dataset_version" in meta and meta["truncated_dataset_version"] is not None:
                if not _is_int(meta["truncated_dataset_version"]) or meta["truncated_dataset_version"] < 1:
                    raise CacheCorruptionError(f"Invalid truncated_dataset_version={meta.get('truncated_dataset_version')!r}")
        else:
            if meta.get("truncated_snapshot_sha256") is not None or meta.get("truncated_manifest_id") is not None:
                raise CacheCorruptionError("Dangling truncated snapshot/manifest references on non-truncated pointer")
        prevs = meta.get("previous_snapshots")
        if prevs is not None:
            if not isinstance(prevs, list):
                raise CacheCorruptionError("Pointer previous_snapshots must be a list")
            for idx, p in enumerate(prevs):
                if not isinstance(p, dict):
                    raise CacheCorruptionError(f"previous_snapshots[{idx}] must be dict")
                if not _is_sha64(p.get("snapshot_sha256")):
                    raise CacheCorruptionError(f"previous_snapshots[{idx}] invalid snapshot_sha256")
                if p.get("manifest_id") is not None and not _is_sha64(p.get("manifest_id")):
                    raise CacheCorruptionError(f"previous_snapshots[{idx}] invalid manifest_id")
                if not _is_int(p.get("dataset_version")) or p["dataset_version"] < 1:
                    raise CacheCorruptionError(f"previous_snapshots[{idx}] invalid dataset_version")
                if not _is_nonneg_int(p.get("row_count", 0)):
                    raise CacheCorruptionError(f"previous_snapshots[{idx}] invalid row_count")
                p_first = _parse_iso_utc_strict(p["first_bar_utc"], f"previous_snapshots[{idx}].first_bar_utc") if p.get("first_bar_utc") is not None else None
                p_last = _parse_iso_utc_strict(p["last_finalized_bar_utc"], f"previous_snapshots[{idx}].last_finalized_bar_utc") if p.get("last_finalized_bar_utc") is not None else None
                if p_first is not None and p_last is not None and p_first > p_last:
                    raise CacheCorruptionError(f"previous_snapshots[{idx}] first_bar_utc > last_finalized_bar_utc")

    def _load_verified_generation(
        self,
        *,
        manifest_id: str,
        expected_sha256: str,
        logical_key: dict[str, str],
        expected_dataset_version: int | None = None,
        expected_row_count: int | None = None,
        expected_first_utc: str | None = None,
        expected_last_utc: str | None = None,
        quarantine_corrupt_bytes: bool = False,
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Validates manifest ownership, identity, and bindings BEFORE trusting or quarantining Parquet bytes (C-02.1)."""
        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
        try:
            body = self._read_and_validate_manifest(manifest_id)
            if body["logical_key"] != logical_key:
                raise SnapshotIdentityMismatchError(
                    f"Manifest {manifest_id} logical_key {body['logical_key']} != requested {logical_key}"
                )
            if body["content_sha256"] != expected_sha256:
                raise CacheCorruptionError(
                    f"Manifest {manifest_id} content_sha256 {body['content_sha256']} != pointer {expected_sha256}"
                )
            if expected_dataset_version is not None and body["dataset_version"] != expected_dataset_version:
                raise CacheCorruptionError(
                    f"Manifest {manifest_id} dataset_version {body['dataset_version']} != expected {expected_dataset_version}"
                )
            if expected_row_count is not None and body["row_count"] != expected_row_count:
                raise CacheCorruptionError(
                    f"Manifest {manifest_id} row_count {body['row_count']} != pointer {expected_row_count}"
                )
            if expected_first_utc is not None and body["first_bar_utc"] != expected_first_utc:
                raise CacheCorruptionError(
                    f"Manifest {manifest_id} first_bar_utc {body['first_bar_utc']} != pointer {expected_first_utc}"
                )
            if expected_last_utc is not None and body["last_finalized_bar_utc"] != expected_last_utc:
                raise CacheCorruptionError(
                    f"Manifest {manifest_id} last_finalized_bar_utc {body['last_finalized_bar_utc']} != pointer {expected_last_utc}"
                )
            df = self._read_and_validate_snapshot(
                body["content_sha256"],
                expected_row_count=body["row_count"],
                expected_first_utc=body["first_bar_utc"],
                expected_last_utc=body["last_finalized_bar_utc"],
                quarantine_on_corrupt=quarantine_corrupt_bytes,
            )
            return df, body
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()

    # ── Immutable Replay (H-04, H-06, H-08, H-11) ──

    def _replay_with_manifest(
        self,
        snapshot_sha256: str | None = None,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        logical_key: dict[str, str] | None = None,
        replay_manifest_id: str | None = None,
        expected_dataset_version: int | None = None,
    ) -> tuple[pd.DataFrame, dict[str, Any], str]:
        """Loads and verifies an immutable snapshot strictly via verified identity manifest (zero network)."""
        if replay_manifest_id is None and snapshot_sha256 is None:
            raise InvalidCacheRequestError("Either snapshot_sha256 or replay_manifest_id is required")
        if replay_manifest_id is not None and not _is_sha64(replay_manifest_id):
            raise CacheCorruptionError(f"Invalid replay_manifest_id: {replay_manifest_id!r}")
        if snapshot_sha256 is not None and not _is_sha64(snapshot_sha256):
            raise CacheCorruptionError(f"Invalid snapshot SHA-256: {snapshot_sha256!r}")
        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
        try:
            chosen_mid: str
            body: dict[str, Any]
            if replay_manifest_id is not None:
                body = self._read_and_validate_manifest(replay_manifest_id)
                chosen_mid = replay_manifest_id
                if snapshot_sha256 is not None and body["content_sha256"] != snapshot_sha256:
                    raise SnapshotIdentityMismatchError(
                        f"Manifest {replay_manifest_id} binds content {body['content_sha256']}, not {snapshot_sha256}"
                    )
                if logical_key is not None and body["logical_key"] != logical_key:
                    raise SnapshotIdentityMismatchError(
                        f"Manifest logical_key {body['logical_key']} != requested {logical_key}"
                    )
                if expected_dataset_version is not None and body["dataset_version"] != expected_dataset_version:
                    raise SnapshotIdentityMismatchError(
                        f"Manifest dataset_version {body['dataset_version']} != requested {expected_dataset_version}"
                    )
            else:
                assert snapshot_sha256 is not None
                filtered, all_for_sha = self._find_manifests_for_snapshot(
                    snapshot_sha256,
                    logical_key=logical_key,
                    expected_dataset_version=expected_dataset_version,
                )
                if not all_for_sha:
                    snap_fp = self._ensure_safe_file(self.snapshots_dir / f"{snapshot_sha256}.parquet")
                    if snap_fp.is_file():
                        raise UnverifiedSnapshotProvenanceError(
                            f"Snapshot {snapshot_sha256} lacks a verified immutable identity manifest"
                        )
                    raise SnapshotNotFoundError(f"Snapshot missing: {snapshot_sha256}")
                if not filtered:
                    raise SnapshotIdentityMismatchError(
                        f"Snapshot {snapshot_sha256} does not match requested identity={logical_key} version={expected_dataset_version}"
                    )
                distinct_keys = {json.dumps(b["logical_key"], sort_keys=True) for _, b in filtered}
                if len(distinct_keys) > 1:
                    raise AmbiguousSnapshotError(
                        f"Content SHA-256 {snapshot_sha256} maps to {len(distinct_keys)} distinct logical identities; "
                        "pass logical_key or replay_manifest_id."
                    )
                # Same logical_key: pick highest dataset_version deterministically
                filtered.sort(key=lambda pair: (int(pair[1]["dataset_version"]), pair[1]["fetched_at_utc"], pair[0]))
                chosen_mid, body = filtered[-1]

            df = self._read_and_validate_snapshot(
                body["content_sha256"],
                expected_row_count=body["row_count"],
                expected_first_utc=body["first_bar_utc"],
                expected_last_utc=body["last_finalized_bar_utc"],
                quarantine_on_corrupt=False,
            )
            cal = _infer_cal_for_logical_key(body["logical_key"], now=self._now_utc())
            lk_iv = body["logical_key"].get("interval", "1D")
            lk_sess = body["logical_key"].get("session_type", "regular")
            if start_date or end_date:
                df = self._slice_df(df, cal, start_date, end_date, interval=lk_iv, session_type=lk_sess)
            return df, body, chosen_mid
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()

    def replay_snapshot(
        self,
        snapshot_sha256: str | None = None,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        logical_key: dict[str, str] | None = None,
        replay_manifest_id: str | None = None,
        expected_dataset_version: int | None = None,
    ) -> pd.DataFrame:
        """Loads an immutable historical snapshot strictly by verified SHA-256 + identity manifest."""
        df, _body, _mid = self._replay_with_manifest(
            snapshot_sha256,
            start_date=start_date,
            end_date=end_date,
            logical_key=logical_key,
            replay_manifest_id=replay_manifest_id,
            expected_dataset_version=expected_dataset_version,
        )
        return df

    def _slice_df(
        self,
        df: pd.DataFrame,
        calendar: MarketCalendar | None,
        start_date: str | None,
        end_date: str | None,
        *,
        interval: str = "1D",
        session_type: str = "regular",
    ) -> pd.DataFrame:
        if start_date == "":
            start_date = None
        if end_date == "":
            end_date = None
        has_s = start_date is not None
        has_e = end_date is not None
        if has_s or has_e:
            if calendar is not None:
                if has_s and has_e:
                    # Validate bounds (raises CalendarRangeError if end precedes start)
                    if hasattr(calendar, "validate_bounds"):
                        calendar.validate_bounds(start_date, end_date)
                    else:
                        _cal_bounds_half_open(calendar, start_date, end_date)
                else:
                    _validate_utc_bounds(start_date if has_s else None, end_date if has_e else None)
            else:
                _validate_utc_bounds(start_date, end_date)
        if df.empty or (not has_s and not has_e):
            return df.copy()
        if calendar is not None:
            return _cal_filter_df(calendar, df, start_date, end_date, interval=interval, session_type=session_type)
        out = df
        if has_s:
            s_utc = (
                _parse_iso_timestamp_to_utc(start_date, dt.timezone.utc)
                if is_datetime_bound(start_date)
                else pd.Timestamp(_parse_iso_date(start_date), tz="UTC")
            )
            out = out[out.index >= s_utc]
        if has_e:
            if is_datetime_bound(end_date):
                e_utc = _parse_iso_timestamp_to_utc(end_date, dt.timezone.utc)
                out = out[out.index <= e_utc]
            else:
                next_d = (_parse_iso_date(end_date) + dt.timedelta(days=1)).isoformat()
                out = out[out.index < pd.Timestamp(next_d, tz="UTC")]
        return out.copy()

    def _build_provenance(
        self,
        *,
        identity: InstrumentIdentity,
        requested_symbol: str,
        requested_adjustment: str,
        effective_adjustment: str,
        adjustment_fallback_reason: str | None,
        requested_session: str,
        sent_session: str,
        effective_session: str | None,
        session_verification_status: str,
        interval: str,
        start_date: str | None,
        end_date: str | None,
        df: pd.DataFrame,
        data_server: str,
        pagination_stop: str | None,
        pages_fetched: int,
        cache_status: str,
        snapshot_sha256: str | None,
        replay_manifest_id: str | None,
        dataset_version: int | None,
        revision_status: str,
        history_coverage_loss_bars: int,
        prior_unrevised_snapshot_sha256: str | None,
        fetched_at_utc: str,
        accessed_at_utc: str,
        served_from: str,
        coverage: CoverageReport,
        is_complete_upstream: bool | None = None,
        dropped_rows_upstream: int = 0,
        dropped_rows_local: int = 0,
        duplicates_removed: int = 0,
        last_bar_complete_at_fetch: bool | None = None,
        original_first_utc: str | None = None,
        original_last_utc: str | None = None,
        original_row_count: int | None = None,
    ) -> DataProvenance:
        return DataProvenance(
            provider="tradingview",
            provider_version=PROVIDER_REVISION,
            canonical_symbol=identity.canonical_symbol,
            requested_symbol=requested_symbol,
            effective_symbol=identity.canonical_symbol,
            requested_adjustment=requested_adjustment,
            effective_adjustment=effective_adjustment,
            adjustment_fallback_reason=adjustment_fallback_reason,
            requested_session_type=requested_session,
            effective_session_type=effective_session,
            sent_session_type=sent_session,
            session_verification_status=session_verification_status,
            interval=interval,
            requested_start_utc=start_date,
            requested_end_utc=end_date,
            effective_first_utc=df.index[0].isoformat() if not df.empty else None,
            effective_last_utc=df.index[-1].isoformat() if not df.empty else None,
            calendar_id=identity.calendar_id,
            exchange_timezone=identity.exchange_timezone,
            data_server=data_server,
            feed_delay_sec=identity.feed_delay_sec,
            pagination_stop=pagination_stop,
            pages_fetched=int(pages_fetched),
            row_count=len(df),
            cache_status=cache_status,
            snapshot_sha256=snapshot_sha256,
            replay_manifest_id=replay_manifest_id,
            dataset_version=dataset_version,
            revision_status=revision_status,
            history_coverage_loss_bars=int(history_coverage_loss_bars),
            prior_unrevised_snapshot_sha256=prior_unrevised_snapshot_sha256,
            finalized_only=True,
            fetched_at_utc=fetched_at_utc,
            accessed_at_utc=accessed_at_utc,
            served_from=served_from,
            coverage_report=coverage.to_dict(),
            warnings=[f"{i.code}: {i.message}" for i in coverage.issues],
            instrument=identity.to_dict(),
            is_complete_upstream=is_complete_upstream,
            dropped_rows_upstream=int(dropped_rows_upstream),
            dropped_rows_local=int(dropped_rows_local),
            duplicates_removed=int(duplicates_removed),
            last_bar_complete_at_fetch=last_bar_complete_at_fetch,
            original_first_utc=original_first_utc or (df.index[0].isoformat() if not df.empty else None),
            original_last_utc=original_last_utc or (df.index[-1].isoformat() if not df.empty else None),
            original_row_count=original_row_count if original_row_count is not None else len(df),
        )

    def _build_meta(
        self,
        *,
        logical_key: dict[str, str],
        identity: InstrumentIdentity,
        data_server: str,
        dataset_version: int,
        active_sha: str,
        active_manifest_id: str,
        previous_snapshots: list[dict[str, Any]],
        df: pd.DataFrame,
        pagination_stop: str | None,
        pages_fetched: int,
        is_complete_upstream: bool | None,
        dropped_rows_upstream: int,
        dropped_rows_local: int,
        duplicates_removed: int,
        last_bar_complete_at_fetch: bool | None,
        fetched_at_utc: str,
        coverage: CoverageReport,
        requested_adjustment: str,
        adjustment_fallback_reason: str | None,
        requested_session: str,
        sent_session: str,
        effective_session: str | None,
        session_verification_status: str,
        revision_status: str = "clean",
        prior_unrevised_snapshot_sha256: str | None = None,
        prior_unrevised_manifest_id: str | None = None,
        history_coverage_loss_bars: int = 0,
        truncated_snapshot_sha256: str | None = None,
        truncated_manifest_id: str | None = None,
        truncated_first_bar_utc: str | None = None,
        truncated_dataset_version: int | None = None,
    ) -> dict[str, Any]:
        return {
            "cache_schema_version": CACHE_SCHEMA_VERSION,
            "logical_key": logical_key,
            "provider_version": PROVIDER_REVISION,
            "upstream_commit": UPSTREAM_COMMIT_PIN,
            "data_server": data_server,
            "instrument": identity.to_dict(),
            "dataset_version": int(dataset_version),
            "active_snapshot_sha256": active_sha,
            "active_manifest_id": active_manifest_id,
            "previous_snapshots": previous_snapshots,
            "row_count": int(len(df)),
            "first_bar_utc": df.index[0].isoformat() if not df.empty else None,
            "last_finalized_bar_utc": df.index[-1].isoformat() if not df.empty else None,
            "pagination_stop": pagination_stop,
            "pages_fetched": int(pages_fetched),
            "is_complete_upstream": is_complete_upstream,
            "dropped_rows_upstream": int(dropped_rows_upstream),
            "dropped_rows_local": int(dropped_rows_local),
            "dropped_rows_total": int(dropped_rows_upstream) + int(dropped_rows_local),
            "duplicates_removed": int(duplicates_removed),
            "last_bar_complete_at_fetch": last_bar_complete_at_fetch,
            "fetched_at_utc": fetched_at_utc,
            "requested_adjustment": requested_adjustment,
            "effective_adjustment": logical_key["adjustment"],
            "adjustment_fallback_reason": adjustment_fallback_reason,
            "requested_session_type": requested_session,
            "sent_session_type": sent_session,
            "effective_session_type": effective_session,
            "session_verification_status": session_verification_status,
            "coverage_summary": {
                "decision": coverage.decision,
                "expected_session_coverage_complete": coverage.expected_session_coverage_complete,
                "upstream_pagination_complete": coverage.upstream_pagination_complete,
                "issues": [i.to_dict() for i in coverage.issues],
            },
            "revision_status": revision_status,
            "prior_unrevised_snapshot_sha256": prior_unrevised_snapshot_sha256,
            "prior_unrevised_manifest_id": prior_unrevised_manifest_id,
            "history_coverage_loss_bars": int(history_coverage_loss_bars),
            "truncated_snapshot_sha256": truncated_snapshot_sha256,
            "truncated_manifest_id": truncated_manifest_id,
            "truncated_first_bar_utc": truncated_first_bar_utc,
            "truncated_dataset_version": truncated_dataset_version,
        }

    def _publish_snapshot_manifest_and_meta(
        self,
        *,
        meta_path: Path,
        df: pd.DataFrame,
        logical_key: dict[str, str],
        dataset_version: int,
        identity: InstrumentIdentity,
        data_server: str,
        fetched_at_utc: str,
        pagination_stop: str | None,
        pages_fetched: int,
        is_complete_upstream: bool | None,
        dropped_rows_upstream: int,
        dropped_rows_local: int,
        duplicates_removed: int,
        last_bar_complete_at_fetch: bool | None,
        requested_adjustment: str,
        adjustment_fallback_reason: str | None,
        requested_session: str,
        sent_session: str,
        effective_session: str | None,
        session_verification_status: str,
        coverage: CoverageReport,
        previous_snapshots: list[dict[str, Any]],
        revision_status: str = "clean",
        prior_unrevised_snapshot_sha256: str | None = None,
        prior_unrevised_manifest_id: str | None = None,
        history_coverage_loss_bars: int = 0,
        prev_sha: str | None = None,
        prev_manifest_id: str | None = None,
        prev_ver: int = 0,
        max_seen_version: int | None = None,
        cached_df: pd.DataFrame | None = None,
        superseded_reason: str = "refresh",
    ) -> tuple[str, str, int]:
        """Atomically writes snapshot + manifest + pointer under Level 2 _snapshots_gc.lock (LOCK_SH)."""
        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
        try:
            sha = self._write_snapshot_atomic(df)
            base_max = max(prev_ver, int(max_seen_version or 0))
            new_ver = prev_ver if (prev_sha == sha and prev_ver > 0 and base_max <= prev_ver) else (base_max + 1)
            eff_prior_sha = prior_unrevised_snapshot_sha256 if (prev_sha != sha) else None
            eff_prior_mid = prior_unrevised_manifest_id if (prev_sha != sha) else None
            m_body = self._build_manifest_body(
                content_sha256=sha, logical_key=logical_key, dataset_version=new_ver,
                identity=identity, data_server=data_server, fetched_at_utc=fetched_at_utc,
                df=df, pagination_stop=pagination_stop, pages_fetched=pages_fetched,
                is_complete_upstream=is_complete_upstream,
                dropped_rows_upstream=dropped_rows_upstream, dropped_rows_local=dropped_rows_local,
                duplicates_removed=duplicates_removed,
                last_bar_complete_at_fetch=last_bar_complete_at_fetch,
                requested_adjustment=requested_adjustment,
                adjustment_fallback_reason=adjustment_fallback_reason,
                requested_session_type=requested_session, sent_session_type=sent_session,
                effective_session_type=effective_session,
                session_verification_status=session_verification_status,
                coverage=coverage, revision_status=revision_status,
                prior_unrevised_snapshot_sha256=eff_prior_sha,
                history_coverage_loss_bars=history_coverage_loss_bars,
            )
            mid = self._write_manifest_atomic(m_body)
            prev_list = list(previous_snapshots)
            if prev_sha and prev_sha != sha:
                prev_list.append({
                    "dataset_version": prev_ver,
                    "snapshot_sha256": prev_sha,
                    "manifest_id": prev_manifest_id,
                    "first_bar_utc": cached_df.index[0].isoformat() if cached_df is not None and not cached_df.empty else None,
                    "last_finalized_bar_utc": cached_df.index[-1].isoformat() if cached_df is not None and not cached_df.empty else None,
                    "row_count": len(cached_df) if cached_df is not None else 0,
                    "superseded_reason": superseded_reason,
                })
            meta_out = self._build_meta(
                logical_key=logical_key, identity=identity, data_server=data_server,
                dataset_version=new_ver, active_sha=sha, active_manifest_id=mid,
                previous_snapshots=prev_list, df=df, pagination_stop=pagination_stop,
                pages_fetched=pages_fetched, is_complete_upstream=is_complete_upstream,
                dropped_rows_upstream=dropped_rows_upstream, dropped_rows_local=dropped_rows_local,
                duplicates_removed=duplicates_removed,
                last_bar_complete_at_fetch=last_bar_complete_at_fetch,
                fetched_at_utc=fetched_at_utc, coverage=coverage,
                requested_adjustment=requested_adjustment,
                adjustment_fallback_reason=adjustment_fallback_reason,
                requested_session=requested_session, sent_session=sent_session,
                effective_session=effective_session,
                session_verification_status=session_verification_status,
                revision_status=revision_status,
                prior_unrevised_snapshot_sha256=eff_prior_sha,
                prior_unrevised_manifest_id=eff_prior_mid,
                history_coverage_loss_bars=history_coverage_loss_bars,
            )
            self._write_meta_atomic(meta_path, meta_out)
            return sha, mid, new_ver
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()

    def _publish_truncated_revision(
        self,
        *,
        meta_path: Path,
        existing_meta: dict[str, Any],
        trunc_df: pd.DataFrame,
        logical_key: dict[str, str],
        identity: InstrumentIdentity,
        data_server: str,
        fetched_at_utc: str,
        pagination_stop: str | None,
        pages_fetched: int,
        is_complete_upstream: bool | None,
        dropped_rows_upstream: int,
        dropped_rows_local: int,
        duplicates_removed: int,
        last_bar_complete_at_fetch: bool | None,
        requested_adjustment: str,
        adjustment_fallback_reason: str | None,
        requested_session: str,
        sent_session: str,
        effective_session: str | None,
        session_verification_status: str,
        coverage: CoverageReport,
        prior_full_sha: str,
        loss_bars: int,
        dataset_version: int,
        trunc_first_bar_iso: str,
        prior_trunc_df: pd.DataFrame | None = None,
    ) -> tuple[str, str, int]:
        """Stores a consistent truncated revision separately with monotonic version while preserving the FULL prior snapshot."""
        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
        try:
            trunc_sha = self._write_snapshot_atomic(trunc_df)
            prior_t_sha = existing_meta.get("truncated_snapshot_sha256")
            prior_t_mid = existing_meta.get("truncated_manifest_id")
            prior_t_ver = existing_meta.get("truncated_dataset_version")
            if prior_t_sha == trunc_sha and _is_int(prior_t_ver) and prior_t_ver >= 1:
                trunc_ver = int(prior_t_ver)
            else:
                trunc_ver = max(_max_seen_version(existing_meta), int(dataset_version)) + 1
            m_body = self._build_manifest_body(
                content_sha256=trunc_sha, logical_key=logical_key, dataset_version=trunc_ver,
                identity=identity, data_server=data_server, fetched_at_utc=fetched_at_utc,
                df=trunc_df, pagination_stop=pagination_stop, pages_fetched=pages_fetched,
                is_complete_upstream=is_complete_upstream,
                dropped_rows_upstream=dropped_rows_upstream, dropped_rows_local=dropped_rows_local,
                duplicates_removed=duplicates_removed,
                last_bar_complete_at_fetch=last_bar_complete_at_fetch,
                requested_adjustment=requested_adjustment,
                adjustment_fallback_reason=adjustment_fallback_reason,
                requested_session_type=requested_session, sent_session_type=sent_session,
                effective_session_type=effective_session,
                session_verification_status=session_verification_status,
                coverage=coverage, revision_status="full_refresh_depth_truncated",
                prior_unrevised_snapshot_sha256=prior_full_sha,
                history_coverage_loss_bars=loss_bars,
            )
            trunc_mid = self._write_manifest_atomic(m_body)
            updated = dict(existing_meta)
            prev_list = list(existing_meta.get("previous_snapshots") or [])
            if prior_t_sha and prior_t_sha != trunc_sha and _is_int(prior_t_ver) and prior_t_ver >= 1:
                prev_list.append({
                    "dataset_version": int(prior_t_ver),
                    "snapshot_sha256": prior_t_sha,
                    "manifest_id": prior_t_mid,
                    "first_bar_utc": prior_trunc_df.index[0].isoformat() if prior_trunc_df is not None and not prior_trunc_df.empty else existing_meta.get("truncated_first_bar_utc"),
                    "last_finalized_bar_utc": prior_trunc_df.index[-1].isoformat() if prior_trunc_df is not None and not prior_trunc_df.empty else None,
                    "row_count": len(prior_trunc_df) if prior_trunc_df is not None else 0,
                    "superseded_reason": "truncated_revision_superseded",
                })
            updated["previous_snapshots"] = prev_list
            updated["revision_status"] = "full_refresh_depth_truncated"
            updated["prior_unrevised_snapshot_sha256"] = prior_full_sha
            updated["prior_unrevised_manifest_id"] = existing_meta.get("active_manifest_id")
            updated["truncated_snapshot_sha256"] = trunc_sha
            updated["truncated_manifest_id"] = trunc_mid
            updated["truncated_first_bar_utc"] = trunc_first_bar_iso
            updated["truncated_dataset_version"] = trunc_ver
            updated["history_coverage_loss_bars"] = int(loss_bars)
            self._write_meta_atomic(meta_path, updated)
            return trunc_sha, trunc_mid, trunc_ver
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()

    def _validate_candidate_publication(
        self,
        cand_df: pd.DataFrame,
        cached_df: pd.DataFrame | None,
        cal: MarketCalendar | None,
        *,
        interval: str = "1D",
        session_type: str = "regular",
        full_req_start: str | None,
        requested_end_date: str | None,
        pagination_stop: str | None,
        is_complete_upstream: bool | None,
        dropped_rows_upstream: int,
        dropped_rows_local: int,
        duplicates_removed: int,
        last_bar_complete_upstream: bool | None,
        feed_delay_sec: int | None,
        now: dt.datetime,
        drop_incomplete_last_bar: bool,
        protected_dfs: Sequence[pd.DataFrame] | None = None,
    ) -> tuple[bool, CoverageReport, pd.DataFrame, pd.DataFrame | None, dict[str, Any]]:
        """Centralized multi-generation cache durability check (C-03.1): allow_partial_history NEVER weakens durability!"""
        cov_strict, fin_df, prov_df = evaluate_coverage(
            cand_df, calendar=cal,
            interval=interval,
            session_type=session_type,
            requested_start_date=full_req_start,
            requested_end_date=requested_end_date,
            pagination_stop=pagination_stop,
            is_complete_upstream=is_complete_upstream,
            dropped_rows_upstream=dropped_rows_upstream,
            dropped_rows_local=dropped_rows_local,
            duplicates_removed=duplicates_removed,
            last_bar_complete_upstream=last_bar_complete_upstream,
            feed_delay_sec=feed_delay_sec,
            now_utc=now,
            allow_partial_history=False,  # Durability check ignores caller partial override!
            drop_incomplete_last_bar=drop_incomplete_last_bar,
            expect_latest_history=(requested_end_date is None),
        )
        transport_bad = pagination_stop in ("timeout", "connection_closed")
        depth_info: dict[str, Any] = {
            "preserved": True,
            "lost_earlier_bars": 0,
            "lost_earlier_sessions": 0,
            "lost_interior_sessions": 0,
            "lost_trailing_bars": 0,
            "lost_trailing_sessions": 0,
            "generations_checked": 0,
        }
        gens: list[pd.DataFrame]
        if protected_dfs is not None:
            gens = [g for g in protected_dfs if g is not None and not g.empty]
        elif cached_df is not None and not cached_df.empty:
            gens = [cached_df]
        else:
            gens = []
        depth_info["generations_checked"] = len(gens)
        for gen_idx, p_df in enumerate(gens):
            di = _check_depth_preservation(fin_df, p_df, cal, interval=interval)
            if not di["preserved"]:
                depth_info["preserved"] = False
                depth_info["lost_earlier_bars"] = max(depth_info["lost_earlier_bars"], int(di.get("lost_earlier_bars", 0)))
                depth_info["lost_earlier_sessions"] = max(depth_info["lost_earlier_sessions"], int(di.get("lost_earlier_sessions", 0)))
                depth_info["lost_interior_sessions"] = max(depth_info["lost_interior_sessions"], int(di.get("lost_interior_sessions", 0)))
                depth_info["lost_trailing_bars"] = max(depth_info["lost_trailing_bars"], int(di.get("lost_trailing_bars", 0)))
                depth_info["lost_trailing_sessions"] = max(depth_info["lost_trailing_sessions"], int(di.get("lost_trailing_sessions", 0)))
                cov_strict.issues.append(CoverageIssue(
                    "HISTORY_DEPTH_LOSS", "REJECT_OVERRIDABLE",
                    f"Candidate replacement loses historical coverage relative to protected generation #{gen_idx} "
                    f"(earlier_bars={di.get('lost_earlier_bars', 0)}, "
                    f"interior={di.get('lost_interior_sessions', 0)}, "
                    f"trailing={di.get('lost_trailing_sessions', 0)}).",
                    {**di, "generation_index": gen_idx},
                ))
                cov_strict.decision = "REJECT"
        ok = (cov_strict.decision != "REJECT") and (not transport_bad) and depth_info["preserved"] and (not fin_df.empty)
        if not ok and cov_strict.decision != "REJECT":
            cov_strict.decision = "REJECT"
        return ok, cov_strict, fin_df, prov_df, depth_info

    # ── Primary Public Entry Point ──

    def get_ohlcv(
        self,
        symbol: str,
        *,
        interval: str = "1D",
        start_date: str | None = None,
        end_date: str | None = None,
        adjustment: str = "dividends",
        session_type: str = "regular",
        drop_incomplete_last_bar: bool = True,
        allow_partial_history: bool = False,
        force_refresh: bool = False,
        cache_only: bool = False,
        min_required_rows: int | None = None,
        warmup_bars: int = 0,
        snapshot_sha256: str | None = None,
        replay_manifest_id: str | None = None,
        expected_dataset_version: int | None = None,
    ) -> CacheResult:
        """Reads, validates, refreshes, and caches daily OHLCV with strict identity & durability invariants."""
        # H-07: Reject contradictory options BEFORE any I/O or symbol resolution!
        if cache_only and force_refresh:
            raise InvalidCacheRequestError("cache_only=True cannot be combined with force_refresh=True")
        if (snapshot_sha256 is not None or replay_manifest_id is not None) and force_refresh:
            raise InvalidCacheRequestError("Immutable snapshot replay cannot be combined with force_refresh=True")
        if snapshot_sha256 is not None and not _is_sha64(snapshot_sha256):
            raise CacheCorruptionError(f"Invalid snapshot SHA-256: {snapshot_sha256!r}")
        if replay_manifest_id is not None and not _is_sha64(replay_manifest_id):
            raise CacheCorruptionError(f"Invalid replay_manifest_id: {replay_manifest_id!r}")
        if start_date == "":
            start_date = None
        if end_date == "":
            end_date = None
        has_start = start_date is not None
        has_end = end_date is not None
        s_pre_dt = is_datetime_bound(start_date) if has_start else False
        e_pre_dt = is_datetime_bound(end_date) if has_end else False
        s_pre = (
            (_parse_iso_timestamp_to_utc(start_date, dt.timezone.utc) if s_pre_dt else _parse_iso_date(start_date))
            if has_start
            else None
        )
        e_pre = (
            (_parse_iso_timestamp_to_utc(end_date, dt.timezone.utc) if e_pre_dt else _parse_iso_date(end_date))
            if has_end
            else None
        )
        if s_pre is not None and e_pre is not None and s_pre_dt == e_pre_dt and e_pre < s_pre:
            raise CalendarRangeError(f"end_date {end_date} precedes start_date {start_date}")

        norm_iv = normalize_interval(interval)
        req_adj = normalize_adjustment(adjustment)
        req_sess = normalize_session(session_type)
        now = self._now_utc()
        access_iso = now.isoformat()

        # H-07: Strict zero-network symbol resolution for cache_only or immutable replay!
        is_replay = snapshot_sha256 is not None or replay_manifest_id is not None
        resolver = self.provider.resolver if self.provider is not None else SymbolResolver(cache_root=self.cache_root)
        if cache_only or is_replay:
            ident = resolver.resolve_offline(symbol)
        else:
            ident = resolver.resolve(symbol)

        eff_adj = req_adj
        adj_reason: str | None = None
        if self.provider is not None:
            eff_adj, adj_reason = self.provider._resolve_effective_adjustment(ident, req_adj)
        else:
            eff_adj, adj_reason = resolve_effective_adjustment(ident, req_adj)

        logical_key = self._build_logical_key(ident.canonical_symbol, norm_iv, eff_adj, req_sess)
        cal = get_market_calendar(ident.calendar_id, clock_fn=lambda: now) if ident.calendar_id else None
        if has_start and has_end:
            if cal is not None:
                if hasattr(cal, "validate_bounds"):
                    cal.validate_bounds(start_date, end_date)
                else:
                    _cal_bounds_half_open(cal, start_date, end_date)
            else:
                _validate_utc_bounds(start_date, end_date)

        # H-04 / H-11: Immutable manifest-bound replay (zero network, preserves ORIGINAL acquisition provenance!)
        if is_replay:
            replayed_df, m_body, mid = self._replay_with_manifest(
                snapshot_sha256,
                start_date=start_date,
                end_date=end_date,
                logical_key=logical_key,
                replay_manifest_id=replay_manifest_id,
                expected_dataset_version=expected_dataset_version,
            )
            orig_ident = InstrumentIdentity.from_dict(m_body["instrument"])
            rep_cal = get_market_calendar(orig_ident.calendar_id, clock_fn=lambda: now) if orig_ident.calendar_id else cal
            cov, fin_df, prov_df = evaluate_coverage(
                replayed_df,
                calendar=rep_cal,
                interval=norm_iv,
                session_type=req_sess,
                requested_start_date=start_date,
                requested_end_date=end_date,
                pagination_stop=m_body.get("pagination_stop"),
                is_complete_upstream=m_body.get("is_complete_upstream"),
                dropped_rows_upstream=int(m_body.get("dropped_rows_upstream") or 0),
                dropped_rows_local=int(m_body.get("dropped_rows_local") or 0),
                duplicates_removed=int(m_body.get("duplicates_removed") or 0),
                last_bar_complete_upstream=True,
                feed_delay_sec=m_body.get("feed_delay_sec"),
                now_utc=now,
                allow_partial_history=allow_partial_history,
                drop_incomplete_last_bar=drop_incomplete_last_bar,
                min_required_rows=min_required_rows,
                warmup_bars=warmup_bars,
                expect_latest_history=False,  # Explicit historical replay!
            )
            prov = self._build_provenance(
                identity=orig_ident,
                requested_symbol=symbol,
                requested_adjustment=req_adj,
                effective_adjustment=m_body["effective_adjustment"],
                adjustment_fallback_reason=resolve_effective_adjustment(orig_ident, req_adj)[1],
                requested_session=req_sess,
                sent_session=m_body.get("sent_session_type", req_sess),
                effective_session=m_body.get("effective_session_type"),
                session_verification_status=m_body.get("session_verification_status", "unverified_upstream_request_only"),
                interval=norm_iv,
                start_date=start_date,
                end_date=end_date,
                df=fin_df,
                data_server=m_body.get("data_server", "unknown"),
                pagination_stop=m_body.get("pagination_stop"),
                pages_fetched=int(m_body.get("pages_fetched") or 0),
                cache_status="replay",
                snapshot_sha256=m_body["content_sha256"],
                replay_manifest_id=mid,
                dataset_version=int(m_body["dataset_version"]),
                revision_status=m_body.get("revision_status", "clean"),
                history_coverage_loss_bars=int(m_body.get("history_coverage_loss_bars") or 0),
                prior_unrevised_snapshot_sha256=m_body.get("prior_unrevised_snapshot_sha256"),
                fetched_at_utc=m_body["fetched_at_utc"],
                accessed_at_utc=access_iso,
                served_from="manifest_replay",
                coverage=cov,
                is_complete_upstream=m_body.get("is_complete_upstream"),
                dropped_rows_upstream=int(m_body.get("dropped_rows_upstream") or 0),
                dropped_rows_local=int(m_body.get("dropped_rows_local") or 0),
                duplicates_removed=int(m_body.get("duplicates_removed") or 0),
                last_bar_complete_at_fetch=m_body.get("last_bar_complete_at_fetch"),
                original_first_utc=m_body.get("first_bar_utc"),
                original_last_utc=m_body.get("last_finalized_bar_utc"),
                original_row_count=int(m_body.get("row_count") or 0),
            )
            return CacheResult(df=fin_df, coverage=cov, provenance=prov, provisional_df=prov_df)

        # Level 1 per-key lock (never touch provider under cache_only!)
        self._ensure_safe_dir(self.locks_dir, create=True)
        self._ensure_safe_dir(self.meta_dir, create=True)
        lock_file = self._lock_path(logical_key)

        with lock_file.open("a+b") as lfh:
            fcntl.flock(lfh.fileno(), fcntl.LOCK_EX)
            try:
                meta_path, existing_meta = self._resolve_pointer_path(logical_key, for_write=not cache_only)
                cached_df: pd.DataFrame | None = None
                active_manifest: dict[str, Any] | None = None
                trunc_df: pd.DataFrame | None = None
                trunc_manifest: dict[str, Any] | None = None
                if existing_meta is not None:
                    try:
                        self._validate_meta(existing_meta, logical_key)
                        cached_df, active_manifest = self._load_verified_generation(
                            manifest_id=existing_meta["active_manifest_id"],
                            expected_sha256=existing_meta["active_snapshot_sha256"],
                            logical_key=logical_key,
                            expected_dataset_version=int(existing_meta["dataset_version"]),
                            expected_row_count=int(existing_meta["row_count"]),
                            expected_first_utc=existing_meta["first_bar_utc"],
                            expected_last_utc=existing_meta["last_finalized_bar_utc"],
                            quarantine_corrupt_bytes=not cache_only,
                        )
                        if (
                            existing_meta.get("revision_status") == "full_refresh_depth_truncated"
                            and existing_meta.get("truncated_snapshot_sha256")
                            and existing_meta.get("truncated_manifest_id")
                        ):
                            exp_tv = existing_meta.get("truncated_dataset_version")
                            trunc_df, trunc_manifest = self._load_verified_generation(
                                manifest_id=existing_meta["truncated_manifest_id"],
                                expected_sha256=existing_meta["truncated_snapshot_sha256"],
                                logical_key=logical_key,
                                expected_dataset_version=int(exp_tv) if _is_int(exp_tv) else None,
                                expected_first_utc=existing_meta.get("truncated_first_bar_utc"),
                                quarantine_corrupt_bytes=False,
                            )
                        ident = InstrumentIdentity.from_dict(active_manifest["instrument"])
                    except (CacheCorruptionError, SnapshotNotFoundError, SnapshotIdentityMismatchError) as exc:
                        if cache_only:
                            raise CacheCorruptionError(
                                f"Corrupt or mismatched cache for {ident.canonical_symbol} under cache_only=True: {exc}"
                            ) from None
                        # Quarantine ONLY the corrupt pointer (NEVER destroy foreign shared snapshots!)
                        self._quarantine(meta_path, "corrupt_meta_or_snapshot")
                        if self.provider is None:
                            raise CacheCorruptionError(
                                f"Corrupt cache for {ident.canonical_symbol} and no provider configured: {exc}"
                            ) from None
                        existing_meta = None
                        cached_df = None
                        active_manifest = None
                        trunc_df = None
                        trunc_manifest = None

                # H-07: Strict cache_only miss raises immediately with ZERO network!
                if cache_only and (cached_df is None or existing_meta is None or active_manifest is None):
                    raise CacheMissError(f"No valid local cache for {logical_key}")

                # Check cache hit (or truncated-revision serving!)
                if cached_df is not None and existing_meta is not None and active_manifest is not None and not force_refresh:
                    rev_status = existing_meta.get("revision_status", "clean")
                    loss_bars = int(existing_meta.get("history_coverage_loss_bars") or 0)
                    prior_sha = existing_meta.get("prior_unrevised_snapshot_sha256")
                    trunc_sha = existing_meta.get("truncated_snapshot_sha256")
                    trunc_mid = existing_meta.get("truncated_manifest_id")
                    trunc_start_iso = existing_meta.get("truncated_first_bar_utc")

                    eval_df = cached_df
                    eval_sha = existing_meta["active_snapshot_sha256"]
                    eval_mid = existing_meta["active_manifest_id"]
                    eval_manifest = active_manifest
                    if rev_status == "full_refresh_depth_truncated" and trunc_start_iso and trunc_df is not None and trunc_manifest is not None:
                        trunc_ts = pd.Timestamp(trunc_start_iso)
                        t_ident = InstrumentIdentity.from_dict(trunc_manifest["instrument"])
                        if _request_reaches_before_bar(start_date, trunc_ts, cal, interval=norm_iv):
                            empty_df = _empty_ohlcv_df()
                            cov_rej, _, _ = evaluate_coverage(
                                empty_df, calendar=cal, interval=norm_iv, session_type=req_sess,
                                requested_start_date=start_date, requested_end_date=end_date,
                                allow_partial_history=allow_partial_history,
                                unrecoverable_pre_revision=True,
                                revision_coverage_loss_bars=loss_bars,
                                now_utc=now,
                            )
                            prov = self._build_provenance(
                                identity=t_ident, requested_symbol=symbol, requested_adjustment=req_adj,
                                effective_adjustment=trunc_manifest["effective_adjustment"],
                                adjustment_fallback_reason=resolve_effective_adjustment(t_ident, req_adj)[1],
                                requested_session=req_sess,
                                sent_session=trunc_manifest.get("sent_session_type", req_sess),
                                effective_session=trunc_manifest.get("effective_session_type"),
                                session_verification_status=trunc_manifest.get("session_verification_status", "unverified_upstream_request_only"),
                                interval=norm_iv, start_date=start_date, end_date=end_date, df=empty_df,
                                data_server=trunc_manifest.get("data_server", "cache"),
                                pagination_stop=trunc_manifest.get("pagination_stop"),
                                pages_fetched=int(trunc_manifest.get("pages_fetched") or 0),
                                cache_status="hit", snapshot_sha256=trunc_sha,
                                replay_manifest_id=trunc_mid,
                                dataset_version=int(trunc_manifest["dataset_version"]),
                                revision_status=trunc_manifest.get("revision_status", rev_status),
                                history_coverage_loss_bars=int(trunc_manifest.get("history_coverage_loss_bars", loss_bars) or 0),
                                prior_unrevised_snapshot_sha256=trunc_manifest.get("prior_unrevised_snapshot_sha256", prior_sha),
                                fetched_at_utc=trunc_manifest["fetched_at_utc"],
                                accessed_at_utc=access_iso, served_from="cache", coverage=cov_rej,
                                is_complete_upstream=trunc_manifest.get("is_complete_upstream"),
                                dropped_rows_upstream=int(trunc_manifest.get("dropped_rows_upstream") or 0),
                                dropped_rows_local=int(trunc_manifest.get("dropped_rows_local") or 0),
                                duplicates_removed=int(trunc_manifest.get("duplicates_removed") or 0),
                                last_bar_complete_at_fetch=trunc_manifest.get("last_bar_complete_at_fetch"),
                                original_first_utc=trunc_manifest.get("first_bar_utc"),
                                original_last_utc=trunc_manifest.get("last_finalized_bar_utc"),
                                original_row_count=int(trunc_manifest.get("row_count") or 0),
                            )
                            return CacheResult(df=empty_df, coverage=cov_rej, provenance=prov)
                        eval_df = trunc_df
                        eval_sha = str(trunc_sha)
                        eval_mid = str(trunc_mid)
                        eval_manifest = trunc_manifest

                    eval_ident = InstrumentIdentity.from_dict(eval_manifest["instrument"])
                    first_ts = eval_df.index[0]
                    last_ts = eval_df.index[-1]
                    covers_start = True
                    if start_date:
                        if norm_iv in INTRADAY_INTERVALS:
                            req_s_u = cal.parse_bound_to_utc(start_date, is_end=False) if cal else (
                                (pd.Timestamp(start_date).tz_localize("UTC") if pd.Timestamp(start_date).tzinfo is None else pd.Timestamp(start_date).tz_convert("UTC")).to_pydatetime()
                            )
                            if cal is not None:
                                req_e_chk = cal.parse_bound_to_utc(end_date, is_end=True) if end_date else max(req_s_u, last_ts.to_pydatetime())
                                exp_s_bars = cal.expected_bars(req_s_u, req_e_chk, norm_iv, req_sess) if req_e_chk >= req_s_u else []
                                covers_start = (first_ts.to_pydatetime() <= exp_s_bars[0][0]) if exp_s_bars else (first_ts.to_pydatetime() <= req_s_u)
                            else:
                                covers_start = first_ts.to_pydatetime() <= req_s_u
                        else:
                            first_sess = cal.utc_to_session_date(first_ts) if cal else first_ts.strftime("%Y-%m-%d")
                            if cal is not None:
                                req_sess_s = cal.expected_sessions(start_date, start_date)
                                if not req_sess_s:
                                    span_end = (
                                        end_date[:10]
                                        if (end_date and end_date[:10] >= start_date[:10])
                                        else max(start_date[:10], cal.utc_to_session_date(last_ts))
                                    )
                                    req_sess_s = cal.expected_sessions(start_date, span_end)
                                covers_start = (first_sess <= req_sess_s[0]) if req_sess_s else (first_sess <= start_date[:10])
                            else:
                                covers_start = first_sess <= start_date[:10]

                    covers_end = False
                    if end_date and cal is not None:
                        if norm_iv in INTRADAY_INTERVALS:
                            try:
                                latest_open, latest_close = cal.latest_expected_finalized_bar(
                                    norm_iv, req_sess, now_utc=now, feed_delay_sec=eval_ident.feed_delay_sec or 0
                                )
                            except CalendarRangeError:
                                latest_open, latest_close = last_ts.to_pydatetime(), last_ts.to_pydatetime()
                            req_e_u = cal.parse_bound_to_utc(end_date, is_end=True)
                            target_e_u = latest_open if req_e_u > latest_close else req_e_u
                            first_b_u = first_ts.to_pydatetime()
                            exp_e_bars = cal.expected_bars(first_b_u, target_e_u, norm_iv, req_sess) if target_e_u >= first_b_u else []
                            covers_end = (last_ts.to_pydatetime() >= exp_e_bars[-1][0]) if exp_e_bars else (last_ts.to_pydatetime() >= target_e_u or cache_only)
                        elif norm_iv == "1W":
                            try:
                                latest_wk_open, _latest_wk_close = cal.latest_expected_finalized_bar(
                                    "1W", req_sess, now_utc=now, feed_delay_sec=eval_ident.feed_delay_sec or 0
                                )
                                latest_fin_wk = cal.utc_to_session_date(latest_wk_open)
                            except CalendarRangeError:
                                latest_fin_wk = cal.latest_expected_finalized_session(now_utc=now, feed_delay_sec=eval_ident.feed_delay_sec or 0)
                            target_end = min(end_date[:10], latest_fin_wk)
                            first_sess_e = cal.utc_to_session_date(first_ts)
                            last_sess = cal.utc_to_session_date(last_ts)
                            exp_wks = cal.expected_weeks(first_sess_e, target_end) if target_end >= first_sess_e else []
                            covers_end = (last_ts.to_pydatetime() >= exp_wks[-1][0]) if exp_wks else (last_sess >= target_end or cache_only)
                        else:
                            latest_fin = cal.latest_expected_finalized_session(
                                now_utc=now, feed_delay_sec=eval_ident.feed_delay_sec or 0,
                                **({"session_type": req_sess} if isinstance(cal, MarketCalendar) else {}),
                            )
                            target_end = min(end_date[:10], latest_fin)
                            first_sess_e = cal.utc_to_session_date(first_ts)
                            last_sess = cal.utc_to_session_date(last_ts)
                            exp_end_list = cal.expected_sessions(target_end, target_end)
                            if not exp_end_list and target_end >= first_sess_e:
                                exp_end_list = cal.expected_sessions(first_sess_e, target_end)
                            covers_end = (last_sess >= exp_end_list[-1]) if exp_end_list else (last_sess >= target_end or cache_only)
                    elif cal is not None:
                        covers_end = _cal_is_cache_fresh(
                            cal, last_ts, interval=norm_iv, session_type=req_sess, now_utc=now, feed_delay_sec=eval_ident.feed_delay_sec or 0
                        )
                    else:
                        covers_end = cache_only

                    if (covers_start and covers_end) or cache_only:
                        sliced = self._slice_df(eval_df, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                        cov, fin_df, prov_df = evaluate_coverage(
                            sliced, calendar=cal, interval=norm_iv, session_type=req_sess,
                            requested_start_date=start_date, requested_end_date=end_date,
                            pagination_stop=eval_manifest.get("pagination_stop"),
                            is_complete_upstream=eval_manifest.get("is_complete_upstream"),
                            dropped_rows_upstream=int(eval_manifest.get("dropped_rows_upstream") or 0),
                            dropped_rows_local=int(eval_manifest.get("dropped_rows_local") or 0),
                            duplicates_removed=int(eval_manifest.get("duplicates_removed") or 0),
                            last_bar_complete_upstream=True,
                            feed_delay_sec=eval_manifest.get("feed_delay_sec") or 0, now_utc=now,
                            allow_partial_history=allow_partial_history,
                            drop_incomplete_last_bar=drop_incomplete_last_bar,
                            min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                            expect_latest_history=(end_date is None),
                        )
                        prov = self._build_provenance(
                            identity=eval_ident, requested_symbol=symbol, requested_adjustment=req_adj,
                            effective_adjustment=eval_manifest["effective_adjustment"],
                            adjustment_fallback_reason=resolve_effective_adjustment(eval_ident, req_adj)[1],
                            requested_session=req_sess,
                            sent_session=eval_manifest.get("sent_session_type", req_sess),
                            effective_session=eval_manifest.get("effective_session_type"),
                            session_verification_status=eval_manifest.get("session_verification_status", "unverified_upstream_request_only"),
                            interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_df,
                            data_server=eval_manifest.get("data_server", "cache"),
                            pagination_stop=eval_manifest.get("pagination_stop"),
                            pages_fetched=int(eval_manifest.get("pages_fetched") or 0),
                            cache_status="hit", snapshot_sha256=eval_sha,
                            replay_manifest_id=eval_mid,
                            dataset_version=int(eval_manifest["dataset_version"]),
                            revision_status=eval_manifest.get("revision_status", rev_status),
                            history_coverage_loss_bars=int(eval_manifest.get("history_coverage_loss_bars", loss_bars) or 0),
                            prior_unrevised_snapshot_sha256=eval_manifest.get("prior_unrevised_snapshot_sha256", prior_sha),
                            fetched_at_utc=eval_manifest["fetched_at_utc"],
                            accessed_at_utc=access_iso, served_from="cache", coverage=cov,
                            is_complete_upstream=eval_manifest.get("is_complete_upstream"),
                            dropped_rows_upstream=int(eval_manifest.get("dropped_rows_upstream") or 0),
                            dropped_rows_local=int(eval_manifest.get("dropped_rows_local") or 0),
                            duplicates_removed=int(eval_manifest.get("duplicates_removed") or 0),
                            last_bar_complete_at_fetch=eval_manifest.get("last_bar_complete_at_fetch"),
                            original_first_utc=eval_manifest["first_bar_utc"],
                            original_last_utc=eval_manifest["last_finalized_bar_utc"],
                            original_row_count=int(eval_manifest["row_count"]),
                        )
                        return CacheResult(df=fin_df, coverage=cov, provenance=prov, provisional_df=prov_df)

                if self.provider is None:
                    raise CacheError(f"Cache miss for {ident.canonical_symbol} and no TradingViewProvider configured")

                prev_snaps: list[dict[str, Any]] = list(existing_meta.get("previous_snapshots") or []) if existing_meta else []
                prev_ver = int(existing_meta.get("dataset_version", 0)) if existing_meta else 0
                prev_sha = existing_meta.get("active_snapshot_sha256") if existing_meta else None
                prev_mid = existing_meta.get("active_manifest_id") if existing_meta else None
                rev_state = existing_meta.get("revision_status", "clean") if existing_meta else "clean"
                max_ver = _max_seen_version(existing_meta)
                protected_gens: list[pd.DataFrame] = [g for g in (cached_df, trunc_df) if g is not None and not g.empty]

                def _append_prior_trunc_to_prev(base_prevs: list[dict[str, Any]]) -> list[dict[str, Any]]:
                    out_p = list(base_prevs)
                    if (
                        existing_meta is not None
                        and existing_meta.get("truncated_snapshot_sha256")
                        and existing_meta.get("truncated_manifest_id")
                    ):
                        tv_old = existing_meta.get("truncated_dataset_version")
                        if _is_int(tv_old) and tv_old >= 1:
                            out_p.append({
                                "dataset_version": int(tv_old),
                                "snapshot_sha256": existing_meta["truncated_snapshot_sha256"],
                                "manifest_id": existing_meta["truncated_manifest_id"],
                                "first_bar_utc": trunc_df.index[0].isoformat() if trunc_df is not None and not trunc_df.empty else existing_meta.get("truncated_first_bar_utc"),
                                "last_finalized_bar_utc": trunc_df.index[-1].isoformat() if trunc_df is not None and not trunc_df.empty else None,
                                "row_count": len(trunc_df) if trunc_df is not None else 0,
                                "superseded_reason": "truncated_revision_cleared_by_full_recovery",
                            })
                    return out_p

                need_earlier = False
                if cached_df is not None and start_date:
                    if norm_iv in INTRADAY_INTERVALS or is_datetime_bound(start_date):
                        req_s_u = cal.parse_bound_to_utc(start_date, is_end=False) if cal else (
                            (pd.Timestamp(start_date).tz_localize("UTC") if pd.Timestamp(start_date).tzinfo is None else pd.Timestamp(start_date).tz_convert("UTC")).to_pydatetime()
                        )
                        need_earlier = req_s_u < cached_df.index[0].to_pydatetime()
                    else:
                        first_sess = cal.utc_to_session_date(cached_df.index[0]) if cal else cached_df.index[0].strftime("%Y-%m-%d")
                        need_earlier = start_date[:10] < first_sess

                # ── Cold miss, force_refresh, or earlier historical backfill ──
                if cached_df is None or force_refresh or need_earlier:
                    if start_date:
                        req_s_dt = (
                            _cal_parse_bound_to_utc(cal, start_date, is_end=False)
                            if cal is not None
                            else (
                                (pd.Timestamp(start_date).tz_localize("UTC") if pd.Timestamp(start_date).tzinfo is None else pd.Timestamp(start_date).tz_convert("UTC")).to_pydatetime()
                                if is_datetime_bound(start_date)
                                else dt.datetime.fromisoformat(start_date[:10]).replace(tzinfo=UTC)
                            )
                        )
                        if cached_df is not None and (force_refresh or need_earlier):
                            min_prot_dt = min(g.index[0].to_pydatetime() for g in protected_gens)
                            fetch_start_dt = min(req_s_dt, min_prot_dt)
                            if norm_iv in INTRADAY_INTERVALS or is_datetime_bound(start_date):
                                full_req_start = fetch_start_dt.isoformat()
                            else:
                                prot_fs = min(
                                    (cal.utc_to_session_date(g.index[0]) if cal else g.index[0].strftime("%Y-%m-%d"))
                                    for g in protected_gens
                                )
                                full_req_start = min(start_date[:10], prot_fs)
                        else:
                            fetch_start_dt = req_s_dt
                            full_req_start = start_date if (norm_iv in INTRADAY_INTERVALS or is_datetime_bound(start_date)) else start_date[:10]
                    elif cached_df is not None:
                        min_prot_dt = min(g.index[0].to_pydatetime() for g in protected_gens)
                        fetch_start_dt = min_prot_dt
                        if norm_iv in INTRADAY_INTERVALS:
                            full_req_start = min_prot_dt.isoformat()
                        else:
                            full_req_start = min(
                                (cal.utc_to_session_date(g.index[0]) if cal else g.index[0].strftime("%Y-%m-%d"))
                                for g in protected_gens
                            )
                    else:
                        fetch_start_dt = None
                        full_req_start = None

                    # End filter in fetch uses inclusive exchange-local end or exact UTC instant (H-06);
                    # if durable protected history extends past end_date on force_refresh/backfill, request union!
                    full_req_end: str | None = end_date
                    if end_date and protected_gens and (force_refresh or need_earlier):
                        if norm_iv in INTRADAY_INTERVALS or is_datetime_bound(end_date):
                            max_prot_dt = max(g.index[-1].to_pydatetime() for g in protected_gens)
                            req_e_chk = cal.parse_bound_to_utc(end_date, is_end=True) if cal is not None else (
                                (pd.Timestamp(end_date).tz_localize("UTC") if pd.Timestamp(end_date).tzinfo is None else pd.Timestamp(end_date).tz_convert("UTC")).to_pydatetime()
                            )
                            if max_prot_dt > req_e_chk:
                                full_req_end = max_prot_dt.isoformat()
                        else:
                            prot_ls = max(
                                (cal.utc_to_session_date(g.index[-1]) if cal else g.index[-1].strftime("%Y-%m-%d"))
                                for g in protected_gens
                            )
                            if prot_ls > end_date[:10]:
                                full_req_end = prot_ls
                    fetch_end_dt = (
                        _cal_parse_bound_to_utc(cal, full_req_end, is_end=True)
                        if (full_req_end and cal is not None)
                        else (
                            (pd.Timestamp(full_req_end).tz_localize("UTC") if pd.Timestamp(full_req_end).tzinfo is None else pd.Timestamp(full_req_end).tz_convert("UTC")).to_pydatetime()
                            if (full_req_end and is_datetime_bound(full_req_end))
                            else None
                        )
                    )
                    res = self.provider.get_historical(
                        ident.canonical_symbol,
                        interval=norm_iv,
                        start_utc=fetch_start_dt,
                        end_utc=fetch_end_dt,
                        adjustment=req_adj,
                        session_type=req_sess,
                        drop_incomplete_last_bar=drop_incomplete_last_bar,
                        allow_partial=allow_partial_history,
                    )
                    pub_ok, cov_full, fin_full, prov_df, _depth_info = self._validate_candidate_publication(
                        res.df, cached_df, cal,
                        interval=norm_iv,
                        session_type=req_sess,
                        full_req_start=full_req_start,
                        requested_end_date=full_req_end,
                        pagination_stop=res.pagination_stop,
                        is_complete_upstream=res.is_complete_upstream,
                        dropped_rows_upstream=res.dropped_rows_upstream,
                        dropped_rows_local=res.dropped_rows_local,
                        duplicates_removed=res.duplicates_removed,
                        last_bar_complete_upstream=res.last_bar_complete_upstream,
                        feed_delay_sec=res.feed_delay_sec,
                        now=now,
                        drop_incomplete_last_bar=drop_incomplete_last_bar,
                        protected_dfs=protected_gens,
                    )
                    if not pub_ok:
                        if cached_df is not None and existing_meta is not None and force_refresh and _is_consistent_depth_truncation(fin_full, cached_df, cov_full, res.pagination_stop, _depth_info):
                            trunc_loss = int((cached_df.index < fin_full.index[0]).sum())
                            t_sha, t_mid, t_ver = self._publish_truncated_revision(
                                meta_path=meta_path, existing_meta=existing_meta,
                                trunc_df=fin_full, logical_key=logical_key, identity=res.identity,
                                data_server=res.data_server, fetched_at_utc=res.fetched_at_utc,
                                pagination_stop=res.pagination_stop, pages_fetched=res.pages_fetched,
                                is_complete_upstream=res.is_complete_upstream,
                                dropped_rows_upstream=res.dropped_rows_upstream,
                                dropped_rows_local=res.dropped_rows_local,
                                duplicates_removed=res.duplicates_removed,
                                last_bar_complete_at_fetch=res.last_bar_complete_upstream,
                                requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                                requested_session=req_sess, sent_session=res.sent_session_type,
                                effective_session=res.effective_session_type,
                                session_verification_status=res.session_verification_status,
                                coverage=cov_full, prior_full_sha=str(prev_sha),
                                loss_bars=trunc_loss, dataset_version=prev_ver,
                                trunc_first_bar_iso=fin_full.index[0].isoformat(),
                                prior_trunc_df=trunc_df,
                            )
                            req_old = _request_reaches_before_bar(start_date, fin_full.index[0], cal, interval=norm_iv)
                            ret_df = _empty_ohlcv_df() if req_old else self._slice_df(fin_full, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                            cov_ret, fin_ret, _ = evaluate_coverage(
                                ret_df, calendar=cal, interval=norm_iv, session_type=req_sess,
                                requested_start_date=start_date, requested_end_date=end_date,
                                pagination_stop=res.pagination_stop, is_complete_upstream=res.is_complete_upstream,
                                last_bar_complete_upstream=True, feed_delay_sec=res.feed_delay_sec, now_utc=now,
                                allow_partial_history=allow_partial_history,
                                unrecoverable_pre_revision=req_old, revision_coverage_loss_bars=trunc_loss,
                            )
                            prov = self._build_provenance(
                                identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                                effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                                requested_session=req_sess, sent_session=res.sent_session_type,
                                effective_session=res.effective_session_type,
                                session_verification_status=res.session_verification_status,
                                interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_ret,
                                data_server=res.data_server, pagination_stop=res.pagination_stop,
                                pages_fetched=res.pages_fetched, cache_status="full_refresh",
                                snapshot_sha256=t_sha, replay_manifest_id=t_mid, dataset_version=t_ver,
                                revision_status="full_refresh_depth_truncated",
                                history_coverage_loss_bars=trunc_loss,
                                prior_unrevised_snapshot_sha256=prev_sha,
                                fetched_at_utc=res.fetched_at_utc, accessed_at_utc=access_iso,
                                served_from="provider", coverage=cov_ret,
                                is_complete_upstream=res.is_complete_upstream,
                                dropped_rows_upstream=res.dropped_rows_upstream,
                                dropped_rows_local=res.dropped_rows_local,
                                duplicates_removed=res.duplicates_removed,
                                last_bar_complete_at_fetch=res.last_bar_complete_upstream,
                                original_first_utc=fin_full.index[0].isoformat(),
                                original_last_utc=fin_full.index[-1].isoformat(),
                                original_row_count=len(fin_full),
                            )
                            return CacheResult(df=fin_ret, coverage=cov_ret, provenance=prov, provisional_df=prov_df)

                        # C-03.1: Bounded force_refresh may return valid requested subwindow WITHOUT shrinking durable cache!
                        if (
                            cached_df is not None
                            and force_refresh
                            and (start_date or end_date)
                            and not fin_full.empty
                            and res.pagination_stop not in ("timeout", "connection_closed", "bar_limit", "max_pages", "no_more_data")
                            and not any(i.severity == "REJECT_HARD" for i in cov_full.issues)
                            and all(i.code in {"HISTORY_DEPTH_LOSS", "START_COVERAGE_SHORTFALL", "END_COVERAGE_SHORTFALL"} for i in cov_full.issues if i.severity == "REJECT_OVERRIDABLE")
                        ):
                            b_sliced = self._slice_df(fin_full, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                            cov_b, fin_b, _ = evaluate_coverage(
                                b_sliced, calendar=cal, interval=norm_iv, session_type=req_sess,
                                requested_start_date=start_date, requested_end_date=end_date,
                                pagination_stop=res.pagination_stop, is_complete_upstream=res.is_complete_upstream,
                                dropped_rows_upstream=res.dropped_rows_upstream, dropped_rows_local=res.dropped_rows_local,
                                duplicates_removed=res.duplicates_removed, last_bar_complete_upstream=True,
                                feed_delay_sec=res.feed_delay_sec, now_utc=now,
                                allow_partial_history=False,
                                min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                                expect_latest_history=(end_date is None),
                            )
                            if cov_b.decision != "REJECT" and not fin_b.empty:
                                prov_b = self._build_provenance(
                                    identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                                    effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                                    requested_session=req_sess, sent_session=res.sent_session_type,
                                    effective_session=res.effective_session_type,
                                    session_verification_status=res.session_verification_status,
                                    interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_b,
                                    data_server=res.data_server, pagination_stop=res.pagination_stop,
                                    pages_fetched=res.pages_fetched, cache_status="bypass",
                                    snapshot_sha256=None, replay_manifest_id=None, dataset_version=prev_ver or None,
                                    revision_status="bounded_refresh_not_cached",
                                    history_coverage_loss_bars=0, prior_unrevised_snapshot_sha256=prev_sha,
                                    fetched_at_utc=res.fetched_at_utc, accessed_at_utc=access_iso,
                                    served_from="provider", coverage=cov_b,
                                    is_complete_upstream=res.is_complete_upstream,
                                    dropped_rows_upstream=res.dropped_rows_upstream,
                                    dropped_rows_local=res.dropped_rows_local,
                                    duplicates_removed=res.duplicates_removed,
                                    last_bar_complete_at_fetch=res.last_bar_complete_upstream,
                                    original_first_utc=fin_full.index[0].isoformat(),
                                    original_last_utc=fin_full.index[-1].isoformat(),
                                    original_row_count=len(fin_full),
                                )
                                return CacheResult(df=fin_b, coverage=cov_b, provenance=prov_b, provisional_df=prov_df)

                        # H-05: Rejected publication leaves prior valid cache untouched AND returns empty df + snapshot_sha256=None!
                        empty_df = _empty_ohlcv_df()
                        prov = self._build_provenance(
                            identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                            effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                            requested_session=req_sess, sent_session=res.sent_session_type,
                            effective_session=res.effective_session_type,
                            session_verification_status=res.session_verification_status,
                            interval=norm_iv, start_date=start_date, end_date=end_date, df=empty_df,
                            data_server=res.data_server, pagination_stop=res.pagination_stop,
                            pages_fetched=res.pages_fetched,
                            cache_status="miss" if cached_df is None else "full_refresh",
                            snapshot_sha256=None, replay_manifest_id=None, dataset_version=prev_ver or None,
                            revision_status="rejected_not_cached" if cached_df is None else "rejected_incomplete_full_refresh",
                            history_coverage_loss_bars=0, prior_unrevised_snapshot_sha256=prev_sha,
                            fetched_at_utc=res.fetched_at_utc, accessed_at_utc=access_iso,
                            served_from="provider", coverage=cov_full,
                            is_complete_upstream=res.is_complete_upstream,
                            dropped_rows_upstream=res.dropped_rows_upstream,
                            dropped_rows_local=res.dropped_rows_local,
                            duplicates_removed=res.duplicates_removed,
                            last_bar_complete_at_fetch=res.last_bar_complete_upstream,
                        )
                        return CacheResult(df=empty_df, coverage=cov_full, provenance=prov, provisional_df=prov_df)

                    # Full validated publication (clears full_refresh_depth_truncated ONLY when ALL protected spans recovered!)
                    pub_prev_snaps = _append_prior_trunc_to_prev(prev_snaps)
                    new_sha, new_mid, new_ver = self._publish_snapshot_manifest_and_meta(
                        meta_path=meta_path, df=fin_full, logical_key=logical_key,
                        dataset_version=max_ver + 1, identity=res.identity,
                        data_server=res.data_server, fetched_at_utc=res.fetched_at_utc,
                        pagination_stop=res.pagination_stop, pages_fetched=res.pages_fetched,
                        is_complete_upstream=res.is_complete_upstream,
                        dropped_rows_upstream=res.dropped_rows_upstream,
                        dropped_rows_local=res.dropped_rows_local,
                        duplicates_removed=res.duplicates_removed,
                        last_bar_complete_at_fetch=res.last_bar_complete_upstream,
                        requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, sent_session=res.sent_session_type,
                        effective_session=res.effective_session_type,
                        session_verification_status=res.session_verification_status,
                        coverage=cov_full, previous_snapshots=pub_prev_snaps,
                        revision_status="clean",
                        prior_unrevised_snapshot_sha256=prev_sha,
                        prev_sha=prev_sha, prev_manifest_id=prev_mid, prev_ver=prev_ver,
                        max_seen_version=max_ver, cached_df=cached_df,
                        superseded_reason="force_refresh" if force_refresh else "backfill_full_refresh",
                    )
                    sliced = self._slice_df(fin_full, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                    cov_slice, fin_slice, _ = evaluate_coverage(
                        sliced, calendar=cal, interval=norm_iv, session_type=req_sess,
                        requested_start_date=start_date, requested_end_date=end_date,
                        pagination_stop=res.pagination_stop, is_complete_upstream=res.is_complete_upstream,
                        dropped_rows_upstream=res.dropped_rows_upstream, dropped_rows_local=res.dropped_rows_local,
                        duplicates_removed=res.duplicates_removed, last_bar_complete_upstream=True,
                        feed_delay_sec=res.feed_delay_sec, now_utc=now,
                        allow_partial_history=allow_partial_history,
                        min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                        expect_latest_history=(end_date is None),
                    )
                    prov = self._build_provenance(
                        identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                        effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, sent_session=res.sent_session_type,
                        effective_session=res.effective_session_type,
                        session_verification_status=res.session_verification_status,
                        interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_slice,
                        data_server=res.data_server, pagination_stop=res.pagination_stop,
                        pages_fetched=res.pages_fetched,
                        cache_status="miss" if cached_df is None else "full_refresh",
                        snapshot_sha256=new_sha, replay_manifest_id=new_mid, dataset_version=new_ver,
                        revision_status="clean", history_coverage_loss_bars=0,
                        prior_unrevised_snapshot_sha256=prev_sha if prev_sha != new_sha else None,
                        fetched_at_utc=res.fetched_at_utc, accessed_at_utc=access_iso,
                        served_from="provider", coverage=cov_slice,
                        is_complete_upstream=res.is_complete_upstream,
                        dropped_rows_upstream=res.dropped_rows_upstream,
                        dropped_rows_local=res.dropped_rows_local,
                        duplicates_removed=res.duplicates_removed,
                        last_bar_complete_at_fetch=res.last_bar_complete_upstream,
                        original_first_utc=fin_full.index[0].isoformat(),
                        original_last_utc=fin_full.index[-1].isoformat(),
                        original_row_count=len(fin_full),
                    )
                    return CacheResult(df=fin_slice, coverage=cov_slice, provenance=prov, provisional_df=prov_df)

                # ── Normal tail refresh with ~20-bar overlap corporate-action check (§9.1) ──
                assert cached_df is not None and existing_meta is not None
                base_df = cached_df
                is_trunc_state = rev_state == "full_refresh_depth_truncated" and trunc_df is not None
                if is_trunc_state and trunc_df is not None:
                    base_df = trunc_df

                tail_fetch_end_dt = (
                    _cal_parse_bound_to_utc(cal, end_date, is_end=True)
                    if (end_date and cal is not None)
                    else None
                )
                ov_idx = max(0, len(base_df) - self.overlap_bars)
                ov_start = base_df.index[ov_idx].to_pydatetime()
                ov_req_start = ov_start.isoformat() if norm_iv in INTRADAY_INTERVALS else ov_start.strftime("%Y-%m-%d")
                tail_res = self.provider.get_historical(
                    ident.canonical_symbol,
                    interval=norm_iv,
                    start_utc=ov_start,
                    end_utc=tail_fetch_end_dt,
                    adjustment=req_adj,
                    session_type=req_sess,
                    drop_incomplete_last_bar=drop_incomplete_last_bar,
                    allow_partial=allow_partial_history,
                )
                _, tail_fin, tail_prov = evaluate_coverage(
                    tail_res.df, calendar=cal, interval=norm_iv, session_type=req_sess,
                    requested_start_date=ov_req_start,
                    requested_end_date=end_date, pagination_stop=tail_res.pagination_stop,
                    is_complete_upstream=tail_res.is_complete_upstream,
                    dropped_rows_upstream=tail_res.dropped_rows_upstream,
                    dropped_rows_local=tail_res.dropped_rows_local,
                    duplicates_removed=tail_res.duplicates_removed,
                    last_bar_complete_upstream=tail_res.last_bar_complete_upstream,
                    feed_delay_sec=tail_res.feed_delay_sec, now_utc=now,
                    allow_partial_history=True, drop_incomplete_last_bar=drop_incomplete_last_bar,
                )
                cmp_res = compare_overlap_for_revision(
                    base_df.iloc[ov_idx:], tail_fin,
                    tick_size=tail_res.identity.tick_size or ident.tick_size,
                    overlap_expected=self.overlap_bars,
                )

                if cmp_res["revision_detected"]:
                    full_start = cached_df.index[0].to_pydatetime()
                    full_fs = (
                        full_start.isoformat()
                        if norm_iv in INTRADAY_INTERVALS
                        else (cal.utc_to_session_date(cached_df.index[0]) if cal else cached_df.index[0].strftime("%Y-%m-%d"))
                    )
                    full_res = self.provider.get_historical(
                        ident.canonical_symbol,
                        interval=norm_iv,
                        start_utc=full_start,
                        end_utc=tail_fetch_end_dt,
                        adjustment=req_adj,
                        session_type=req_sess,
                        drop_incomplete_last_bar=drop_incomplete_last_bar,
                        allow_partial=allow_partial_history,
                    )
                    pub_ok, cov_f, fin_f, prov_f, _di = self._validate_candidate_publication(
                        full_res.df, cached_df, cal,
                        interval=norm_iv,
                        session_type=req_sess,
                        full_req_start=full_fs,
                        requested_end_date=end_date,
                        pagination_stop=full_res.pagination_stop,
                        is_complete_upstream=full_res.is_complete_upstream,
                        dropped_rows_upstream=full_res.dropped_rows_upstream,
                        dropped_rows_local=full_res.dropped_rows_local,
                        duplicates_removed=full_res.duplicates_removed,
                        last_bar_complete_upstream=full_res.last_bar_complete_upstream,
                        feed_delay_sec=full_res.feed_delay_sec,
                        now=now,
                        drop_incomplete_last_bar=drop_incomplete_last_bar,
                        protected_dfs=protected_gens,
                    )
                    if not pub_ok:
                        if _is_consistent_depth_truncation(fin_f, cached_df, cov_f, full_res.pagination_stop, _di):
                            loss = int((cached_df.index < fin_f.index[0]).sum())
                            t_sha, t_mid, t_ver = self._publish_truncated_revision(
                                meta_path=meta_path, existing_meta=existing_meta,
                                trunc_df=fin_f, logical_key=logical_key, identity=full_res.identity,
                                data_server=full_res.data_server, fetched_at_utc=full_res.fetched_at_utc,
                                pagination_stop=full_res.pagination_stop, pages_fetched=full_res.pages_fetched,
                                is_complete_upstream=full_res.is_complete_upstream,
                                dropped_rows_upstream=full_res.dropped_rows_upstream,
                                dropped_rows_local=full_res.dropped_rows_local,
                                duplicates_removed=full_res.duplicates_removed,
                                last_bar_complete_at_fetch=full_res.last_bar_complete_upstream,
                                requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                                requested_session=req_sess, sent_session=full_res.sent_session_type,
                                effective_session=full_res.effective_session_type,
                                session_verification_status=full_res.session_verification_status,
                                coverage=cov_f, prior_full_sha=str(prev_sha),
                                loss_bars=loss, dataset_version=prev_ver,
                                trunc_first_bar_iso=fin_f.index[0].isoformat(),
                                prior_trunc_df=trunc_df,
                            )
                            req_old = _request_reaches_before_bar(start_date, fin_f.index[0], cal, interval=norm_iv)
                            ret_df = _empty_ohlcv_df() if req_old else self._slice_df(fin_f, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                            cov_ret, fin_ret, _ = evaluate_coverage(
                                ret_df, calendar=cal, interval=norm_iv, session_type=req_sess,
                                requested_start_date=start_date, requested_end_date=end_date,
                                pagination_stop=full_res.pagination_stop,
                                is_complete_upstream=full_res.is_complete_upstream,
                                last_bar_complete_upstream=True, now_utc=now,
                                allow_partial_history=allow_partial_history,
                                unrecoverable_pre_revision=req_old, revision_coverage_loss_bars=loss,
                            )
                            prov = self._build_provenance(
                                identity=full_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                                effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                                requested_session=req_sess, sent_session=full_res.sent_session_type,
                                effective_session=full_res.effective_session_type,
                                session_verification_status=full_res.session_verification_status,
                                interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_ret,
                                data_server=full_res.data_server, pagination_stop=full_res.pagination_stop,
                                pages_fetched=full_res.pages_fetched, cache_status="full_refresh",
                                snapshot_sha256=t_sha, replay_manifest_id=t_mid, dataset_version=t_ver,
                                revision_status="full_refresh_depth_truncated",
                                history_coverage_loss_bars=loss, prior_unrevised_snapshot_sha256=prev_sha,
                                fetched_at_utc=full_res.fetched_at_utc, accessed_at_utc=access_iso,
                                served_from="provider", coverage=cov_ret,
                                is_complete_upstream=full_res.is_complete_upstream,
                                dropped_rows_upstream=full_res.dropped_rows_upstream,
                                dropped_rows_local=full_res.dropped_rows_local,
                                duplicates_removed=full_res.duplicates_removed,
                                last_bar_complete_at_fetch=full_res.last_bar_complete_upstream,
                                original_first_utc=fin_f.index[0].isoformat(),
                                original_last_utc=fin_f.index[-1].isoformat(),
                                original_row_count=len(fin_f),
                            )
                            return CacheResult(df=fin_ret, coverage=cov_ret, provenance=prov, provisional_df=prov_f)

                        # Incomplete/invalid replacement rejected -> keep original snapshot untouched!
                        empty_df = _empty_ohlcv_df()
                        prov = self._build_provenance(
                            identity=ident, requested_symbol=symbol, requested_adjustment=req_adj,
                            effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                            requested_session=req_sess, sent_session=full_res.sent_session_type,
                            effective_session=full_res.effective_session_type,
                            session_verification_status=full_res.session_verification_status,
                            interval=norm_iv, start_date=start_date, end_date=end_date, df=empty_df,
                            data_server=full_res.data_server, pagination_stop=full_res.pagination_stop,
                            pages_fetched=full_res.pages_fetched, cache_status="full_refresh",
                            snapshot_sha256=None, replay_manifest_id=None, dataset_version=prev_ver,
                            revision_status="rejected_incomplete_full_refresh",
                            history_coverage_loss_bars=0, prior_unrevised_snapshot_sha256=prev_sha,
                            fetched_at_utc=full_res.fetched_at_utc, accessed_at_utc=access_iso,
                            served_from="provider", coverage=cov_f,
                            is_complete_upstream=full_res.is_complete_upstream,
                            dropped_rows_upstream=full_res.dropped_rows_upstream,
                            dropped_rows_local=full_res.dropped_rows_local,
                            duplicates_removed=full_res.duplicates_removed,
                            last_bar_complete_at_fetch=full_res.last_bar_complete_upstream,
                        )
                        return CacheResult(df=empty_df, coverage=cov_f, provenance=prov, provisional_df=prov_f)

                    pub_prev_snaps = _append_prior_trunc_to_prev(prev_snaps)
                    new_sha, new_mid, new_ver = self._publish_snapshot_manifest_and_meta(
                        meta_path=meta_path, df=fin_f, logical_key=logical_key,
                        dataset_version=max_ver + 1, identity=full_res.identity,
                        data_server=full_res.data_server, fetched_at_utc=full_res.fetched_at_utc,
                        pagination_stop=full_res.pagination_stop, pages_fetched=full_res.pages_fetched,
                        is_complete_upstream=full_res.is_complete_upstream,
                        dropped_rows_upstream=full_res.dropped_rows_upstream,
                        dropped_rows_local=full_res.dropped_rows_local,
                        duplicates_removed=full_res.duplicates_removed,
                        last_bar_complete_at_fetch=full_res.last_bar_complete_upstream,
                        requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, sent_session=full_res.sent_session_type,
                        effective_session=full_res.effective_session_type,
                        session_verification_status=full_res.session_verification_status,
                        coverage=cov_f, previous_snapshots=pub_prev_snaps,
                        revision_status="corporate_action_full_refresh",
                        prior_unrevised_snapshot_sha256=prev_sha,
                        prior_unrevised_manifest_id=prev_mid,
                        prev_sha=prev_sha, prev_manifest_id=prev_mid, prev_ver=prev_ver,
                        max_seen_version=max_ver, cached_df=cached_df,
                        superseded_reason="corporate_action_adjustment_revision",
                    )
                    sliced = self._slice_df(fin_f, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                    cov_s, fin_s, _ = evaluate_coverage(
                        sliced, calendar=cal, interval=norm_iv, session_type=req_sess,
                        requested_start_date=start_date, requested_end_date=end_date,
                        pagination_stop=full_res.pagination_stop, is_complete_upstream=full_res.is_complete_upstream,
                        last_bar_complete_upstream=True, now_utc=now,
                        allow_partial_history=allow_partial_history,
                        min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                        expect_latest_history=(end_date is None),
                    )
                    prov = self._build_provenance(
                        identity=full_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                        effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, sent_session=full_res.sent_session_type,
                        effective_session=full_res.effective_session_type,
                        session_verification_status=full_res.session_verification_status,
                        interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_s,
                        data_server=full_res.data_server, pagination_stop=full_res.pagination_stop,
                        pages_fetched=full_res.pages_fetched, cache_status="full_refresh",
                        snapshot_sha256=new_sha, replay_manifest_id=new_mid, dataset_version=new_ver,
                        revision_status="corporate_action_full_refresh", history_coverage_loss_bars=0,
                        prior_unrevised_snapshot_sha256=prev_sha, fetched_at_utc=full_res.fetched_at_utc,
                        accessed_at_utc=access_iso, served_from="provider", coverage=cov_s,
                        is_complete_upstream=full_res.is_complete_upstream,
                        dropped_rows_upstream=full_res.dropped_rows_upstream,
                        dropped_rows_local=full_res.dropped_rows_local,
                        duplicates_removed=full_res.duplicates_removed,
                        last_bar_complete_at_fetch=full_res.last_bar_complete_upstream,
                        original_first_utc=fin_f.index[0].isoformat(),
                        original_last_utc=fin_f.index[-1].isoformat(),
                        original_row_count=len(fin_f),
                    )
                    return CacheResult(df=fin_s, coverage=cov_s, provenance=prov, provisional_df=prov_f)

                # Sub-tolerance overlap match -> VALIDATE merged tail before publishing (H-05)!
                new_tail = tail_fin[tail_fin.index > base_df.index[-1]]
                merged = pd.concat([base_df, new_tail]).sort_index() if not new_tail.empty else base_df
                base_fs = (
                    base_df.index[0].isoformat()
                    if norm_iv in INTRADAY_INTERVALS
                    else (cal.utc_to_session_date(base_df.index[0]) if cal else base_df.index[0].strftime("%Y-%m-%d"))
                )
                pub_ok_t, cov_merge, merged_fin, _mp, _tdi = self._validate_candidate_publication(
                    merged, base_df, cal,
                    interval=norm_iv,
                    session_type=req_sess,
                    full_req_start=base_fs,
                    requested_end_date=end_date,
                    pagination_stop=tail_res.pagination_stop,
                    is_complete_upstream=tail_res.is_complete_upstream,
                    dropped_rows_upstream=tail_res.dropped_rows_upstream,
                    dropped_rows_local=tail_res.dropped_rows_local,
                    duplicates_removed=tail_res.duplicates_removed,
                    last_bar_complete_upstream=True,
                    feed_delay_sec=tail_res.feed_delay_sec,
                    now=now,
                    drop_incomplete_last_bar=drop_incomplete_last_bar,
                )
                if not pub_ok_t:
                    # H-05: Rejected tail append leaves active pointer untouched & returns empty df + snapshot_sha256=None!
                    empty_df = _empty_ohlcv_df()
                    prov = self._build_provenance(
                        identity=tail_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                        effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, sent_session=tail_res.sent_session_type,
                        effective_session=tail_res.effective_session_type,
                        session_verification_status=tail_res.session_verification_status,
                        interval=norm_iv, start_date=start_date, end_date=end_date, df=empty_df,
                        data_server=tail_res.data_server, pagination_stop=tail_res.pagination_stop,
                        pages_fetched=tail_res.pages_fetched, cache_status="tail_append",
                        snapshot_sha256=None, replay_manifest_id=None, dataset_version=prev_ver,
                        revision_status="rejected_incomplete_tail_append",
                        history_coverage_loss_bars=int(existing_meta.get("history_coverage_loss_bars") or 0),
                        prior_unrevised_snapshot_sha256=existing_meta.get("prior_unrevised_snapshot_sha256"),
                        fetched_at_utc=tail_res.fetched_at_utc, accessed_at_utc=access_iso,
                        served_from="provider", coverage=cov_merge,
                        is_complete_upstream=tail_res.is_complete_upstream,
                        dropped_rows_upstream=tail_res.dropped_rows_upstream,
                        dropped_rows_local=tail_res.dropped_rows_local,
                        duplicates_removed=tail_res.duplicates_removed,
                        last_bar_complete_at_fetch=tail_res.last_bar_complete_upstream,
                    )
                    return CacheResult(df=empty_df, coverage=cov_merge, provenance=prov, provisional_df=tail_prov)

                # If currently in full_refresh_depth_truncated state, PRESERVE that state & full prior snapshot!
                if is_trunc_state:
                    loss = int(existing_meta.get("history_coverage_loss_bars") or 0)
                    t_sha, t_mid, t_ver = self._publish_truncated_revision(
                        meta_path=meta_path, existing_meta=existing_meta,
                        trunc_df=merged_fin, logical_key=logical_key, identity=tail_res.identity,
                        data_server=tail_res.data_server, fetched_at_utc=tail_res.fetched_at_utc,
                        pagination_stop=tail_res.pagination_stop, pages_fetched=tail_res.pages_fetched,
                        is_complete_upstream=tail_res.is_complete_upstream,
                        dropped_rows_upstream=tail_res.dropped_rows_upstream,
                        dropped_rows_local=tail_res.dropped_rows_local,
                        duplicates_removed=tail_res.duplicates_removed,
                        last_bar_complete_at_fetch=tail_res.last_bar_complete_upstream,
                        requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, sent_session=tail_res.sent_session_type,
                        effective_session=tail_res.effective_session_type,
                        session_verification_status=tail_res.session_verification_status,
                        coverage=cov_merge, prior_full_sha=str(prev_sha),
                        loss_bars=loss, dataset_version=prev_ver,
                        trunc_first_bar_iso=merged_fin.index[0].isoformat(),
                        prior_trunc_df=trunc_df,
                    )
                    req_old = _request_reaches_before_bar(start_date, merged_fin.index[0], cal, interval=norm_iv)
                    ret_df = _empty_ohlcv_df() if req_old else self._slice_df(merged_fin, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                    cov_ret, fin_ret, _ = evaluate_coverage(
                        ret_df, calendar=cal, interval=norm_iv, session_type=req_sess,
                        requested_start_date=start_date, requested_end_date=end_date,
                        pagination_stop=tail_res.pagination_stop, is_complete_upstream=tail_res.is_complete_upstream,
                        last_bar_complete_upstream=True, feed_delay_sec=tail_res.feed_delay_sec, now_utc=now,
                        allow_partial_history=allow_partial_history,
                        unrecoverable_pre_revision=req_old, revision_coverage_loss_bars=loss,
                    )
                    prov = self._build_provenance(
                        identity=tail_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                        effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, sent_session=tail_res.sent_session_type,
                        effective_session=tail_res.effective_session_type,
                        session_verification_status=tail_res.session_verification_status,
                        interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_ret,
                        data_server=tail_res.data_server, pagination_stop=tail_res.pagination_stop,
                        pages_fetched=tail_res.pages_fetched,
                        cache_status="tail_append" if not new_tail.empty else "hit",
                        snapshot_sha256=t_sha, replay_manifest_id=t_mid, dataset_version=t_ver,
                        revision_status="full_refresh_depth_truncated",
                        history_coverage_loss_bars=loss, prior_unrevised_snapshot_sha256=prev_sha,
                        fetched_at_utc=tail_res.fetched_at_utc, accessed_at_utc=access_iso,
                        served_from="provider", coverage=cov_ret,
                        is_complete_upstream=tail_res.is_complete_upstream,
                        dropped_rows_upstream=tail_res.dropped_rows_upstream,
                        dropped_rows_local=tail_res.dropped_rows_local,
                        duplicates_removed=tail_res.duplicates_removed,
                        last_bar_complete_at_fetch=tail_res.last_bar_complete_upstream,
                        original_first_utc=merged_fin.index[0].isoformat(),
                        original_last_utc=merged_fin.index[-1].isoformat(),
                        original_row_count=len(merged_fin),
                    )
                    return CacheResult(df=fin_ret, coverage=cov_ret, provenance=prov, provisional_df=tail_prov)

                # Clean tail append publication
                new_sha, new_mid, new_ver = self._publish_snapshot_manifest_and_meta(
                    meta_path=meta_path, df=merged_fin, logical_key=logical_key,
                    dataset_version=max_ver + 1, identity=tail_res.identity,
                    data_server=tail_res.data_server, fetched_at_utc=tail_res.fetched_at_utc,
                    pagination_stop=tail_res.pagination_stop, pages_fetched=tail_res.pages_fetched,
                    is_complete_upstream=tail_res.is_complete_upstream,
                    dropped_rows_upstream=int(existing_meta.get("dropped_rows_upstream", 0)) + tail_res.dropped_rows_upstream,
                    dropped_rows_local=int(existing_meta.get("dropped_rows_local", 0)) + tail_res.dropped_rows_local,
                    duplicates_removed=tail_res.duplicates_removed,
                    last_bar_complete_at_fetch=tail_res.last_bar_complete_upstream,
                    requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                    requested_session=req_sess, sent_session=tail_res.sent_session_type,
                    effective_session=tail_res.effective_session_type,
                    session_verification_status=tail_res.session_verification_status,
                    coverage=cov_merge, previous_snapshots=prev_snaps,
                    revision_status="clean",
                    prev_sha=prev_sha, prev_manifest_id=prev_mid, prev_ver=prev_ver,
                    max_seen_version=max_ver, cached_df=cached_df,
                    superseded_reason="tail_append",
                )
                sliced = self._slice_df(merged_fin, cal, start_date, end_date, interval=norm_iv, session_type=req_sess)
                cov_m, fin_m, _ = evaluate_coverage(
                    sliced, calendar=cal, interval=norm_iv, session_type=req_sess,
                    requested_start_date=start_date, requested_end_date=end_date,
                    pagination_stop=tail_res.pagination_stop, is_complete_upstream=tail_res.is_complete_upstream,
                    dropped_rows_upstream=tail_res.dropped_rows_upstream, dropped_rows_local=tail_res.dropped_rows_local,
                    duplicates_removed=tail_res.duplicates_removed, last_bar_complete_upstream=True,
                    feed_delay_sec=tail_res.feed_delay_sec, now_utc=now,
                    allow_partial_history=allow_partial_history,
                    min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                    expect_latest_history=(end_date is None),
                )
                if cmp_res.get("shallow"):
                    cov_m.issues.append(CoverageIssue(
                        "OVERLAP_SHALLOW", "WARN",
                        f"Tail refresh overlap had only {cmp_res['shared_bars']} bars (< 5).",
                        cmp_res,
                    ))
                    if cov_m.decision == "PROCEED":
                        cov_m.decision = "WARN"
                prov = self._build_provenance(
                    identity=tail_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                    effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                    requested_session=req_sess, sent_session=tail_res.sent_session_type,
                    effective_session=tail_res.effective_session_type,
                    session_verification_status=tail_res.session_verification_status,
                    interval=norm_iv, start_date=start_date, end_date=end_date, df=fin_m,
                    data_server=tail_res.data_server, pagination_stop=tail_res.pagination_stop,
                    pages_fetched=tail_res.pages_fetched,
                    cache_status="tail_append" if not new_tail.empty else "hit",
                    snapshot_sha256=new_sha, replay_manifest_id=new_mid, dataset_version=new_ver,
                    revision_status="clean", history_coverage_loss_bars=0,
                    prior_unrevised_snapshot_sha256=prev_sha if new_sha != prev_sha else None,
                    fetched_at_utc=tail_res.fetched_at_utc, accessed_at_utc=access_iso,
                    served_from="provider", coverage=cov_m,
                    is_complete_upstream=tail_res.is_complete_upstream,
                    dropped_rows_upstream=tail_res.dropped_rows_upstream,
                    dropped_rows_local=tail_res.dropped_rows_local,
                    duplicates_removed=tail_res.duplicates_removed,
                    last_bar_complete_at_fetch=tail_res.last_bar_complete_upstream,
                    original_first_utc=merged_fin.index[0].isoformat(),
                    original_last_utc=merged_fin.index[-1].isoformat(),
                    original_row_count=len(merged_fin),
                )
                return CacheResult(df=fin_m, coverage=cov_m, provenance=prov, provisional_df=tail_prov)
            finally:
                fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)

    async def async_get_ohlcv(self, symbol: str, **kwargs: Any) -> CacheResult:
        """Runs blocking flock/Parquet I/O off the active asyncio event loop."""
        return await asyncio.to_thread(self.get_ohlcv, symbol, **kwargs)

    # ── Phase 4: Fundamentals, Economic Calendar & Multi-Input Replay Manifests ──

    def _atomic_write_bytes(self, target: Path, data: bytes, *, write_once: bool = False) -> None:
        self._ensure_safe_dir(target.parent, create=True)
        safe_target = self._ensure_safe_file(target)
        if write_once and safe_target.exists():
            if _sha256_file(safe_target) != hashlib.sha256(data).hexdigest():
                raise CacheCorruptionError(f"Write-once artifact collision/corruption at {safe_target}")
            try:
                now_ts = self._now_utc().timestamp()
                os.utime(safe_target, (now_ts, now_ts))
            except OSError:
                pass
            return
        tmp = safe_target.with_name(f".{safe_target.name}.{os.getpid()}.{time.time_ns()}.tmp")
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, safe_target)
        _fsync_dir(safe_target.parent)

    def _aux_lock_path(self, family: str, key_id: str) -> Path:
        self._ensure_safe_dir(self.locks_dir, create=True)
        slug = _SAFE_SLUG_RE.sub("_", f"aux_{family}_{key_id}").strip("_")
        return self._ensure_safe_file(self.locks_dir / f"{slug}.lock")

    def _resolve_aux_symbol(self, symbol: str, *, cache_only: bool) -> str:
        raw = str(symbol or "").strip()
        if ":" in raw:
            return validate_symbol_input(raw)
        resolver = getattr(self.provider, "resolver", None) if self.provider is not None else None
        if resolver is None:
            resolver = SymbolResolver(cache_root=self.cache_root)
        ident = resolver.resolve_offline(raw) if cache_only else resolver.resolve(raw)
        return validate_symbol_input(ident.canonical_symbol)

    @staticmethod
    def _merge_previous_snapshots(existing_meta: dict[str, Any] | None, new_sha: str) -> list[str]:
        prevs: list[str] = []
        if isinstance(existing_meta, dict):
            raw_prevs = existing_meta.get("previous_snapshots")
            if isinstance(raw_prevs, list):
                for item in raw_prevs:
                    sha_v = item.get("snapshot_sha256") if isinstance(item, dict) else item
                    if _is_sha64(sha_v) and sha_v != new_sha and sha_v not in prevs:
                        prevs.append(str(sha_v))
            old_sha = existing_meta.get("snapshot_sha256")
            if _is_sha64(old_sha) and old_sha != new_sha and old_sha not in prevs:
                prevs.append(str(old_sha))
        return prevs[-32:]

    def _df_to_parquet_bytes(self, df: pd.DataFrame, *, identity: dict[str, Any] | None = None) -> bytes:
        sink = pa.BufferOutputStream()
        table = pa.Table.from_pandas(df, preserve_index=False)
        if identity is not None:
            table = table.replace_schema_metadata({**(table.schema.metadata or {}), b"quant_aux_identity": _canonical_json_bytes(identity),
                b"quant_statement_currency": _canonical_json_bytes(df.attrs.get("statement_currency")),
                b"quant_aux_cache_schema_version": _canonical_json_bytes(df.attrs.get("cache_schema_version", 1)),
                b"quant_acquisition_metadata": _canonical_json_bytes(df.attrs.get("aux_acquisition_metadata", {}))})
        pq.write_table(table, sink, compression="zstd")
        return sink.getvalue().to_pybytes()

    def _read_aux_parquet(self, path: Path, expected_sha: str) -> pd.DataFrame:
        safe = self._ensure_safe_file(path)
        if not safe.is_file():
            raise SnapshotNotFoundError(f"Snapshot missing: {safe}")
        got = _sha256_file(safe)
        if got != expected_sha:
            raise CacheCorruptionError(f"Snapshot SHA-256 mismatch at {safe}: got {got}, expected {expected_sha}")
        try:
            return pq.read_table(safe).to_pandas()
        except (OSError, pa.ArrowException, ValueError) as exc:
            raise CacheCorruptionError(f"Unreadable auxiliary snapshot {expected_sha}") from exc

    def _calendar_identity(self, countries: Sequence[str], year: int, importance: str) -> dict[str, Any]:
        return {"kind": "calendar", "provider": "tradingview", "countries": sorted(countries),
                "year": year, "min_importance": normalize_economic_importance(importance)}

    def _read_and_validate_aux_snapshot(
        self, identity: dict[str, Any], sha: str, *, expected_count: int | None = None,
    ) -> pd.DataFrame:
        """Verifies immutable ownership and row contents for cache reads, pins and GC alike."""
        if not _is_sha64(sha):
            raise CacheCorruptionError(f"Invalid auxiliary snapshot SHA: {sha!r}")
        family = identity["kind"]
        directory = self.fundamentals_snapshots_dir if family == "fundamentals" else self.calendar_snapshots_dir
        path = directory / f"{sha}.parquet"
        frame = self._read_aux_parquet(path, sha)
        metadata = pq.read_schema(path).metadata or {}
        try:
            bound = json.loads(metadata[b"quant_aux_identity"])
            frame.attrs["statement_currency"] = json.loads(metadata.get(b"quant_statement_currency", b"null"))
            frame.attrs["cache_schema_version"] = json.loads(metadata.get(b"quant_aux_cache_schema_version", b"1"))
            frame.attrs["aux_acquisition_metadata"] = json.loads(metadata.get(b"quant_acquisition_metadata", b"{}"))
        except (KeyError, ValueError, TypeError) as exc:
            raise SnapshotIdentityMismatchError(f"Auxiliary snapshot {sha} has no verifiable immutable ownership; legacy file was left unchanged.") from exc
        if bound != identity:
            raise SnapshotIdentityMismatchError(f"Auxiliary snapshot {sha} binds {bound!r}, not {identity!r}")
        self._validate_aux_frame(identity, frame, sha, expected_count=expected_count)
        return frame

    def _validate_aux_frame(
        self, identity: dict[str, Any], frame: pd.DataFrame, sha: str,
        *, expected_count: int | None = None,
    ) -> None:
        family = identity["kind"]
        if expected_count is not None and (not _is_int(expected_count) or expected_count != len(frame)):
            raise CacheCorruptionError(f"Auxiliary snapshot {sha} row count does not match its pointer")
        try:
            version = frame.attrs.get("cache_schema_version", 1)
            if version not in (1, 2):
                raise ValueError("unsupported auxiliary cache schema version")
            if version == 2:
                if family == "fundamentals":
                    if not {"point_index", "fiscal_period_id"} <= set(frame) or str(frame["point_index"].dtype) != "int32":
                        raise ValueError("invalid fundamental v2 schema")
                    if not np.array_equal(frame["point_index"], frame["raw_index"]):
                        raise ValueError("fundamental point index aliases conflict")
                    if not all(pd.isna(value) or isinstance(value, str) and bool(value.strip()) for value in frame["fiscal_period_id"]):
                        raise ValueError("invalid fiscal period identifier")
                elif "scheduled_release_ts_utc" not in frame or str(frame["importance"].dtype) != "int8" or not pd.to_datetime(frame["scheduled_release_ts_utc"], utc=True).equals(pd.to_datetime(frame["event_ts_utc"], utc=True)):
                    raise ValueError("invalid calendar v2 schema or release aliases")
            if family == "fundamentals":
                required = {"point_ts_utc", "value", "fund_id", "period", "fundamental_lag_days", "assumed_available_ts_utc"}
                if not required <= set(frame):
                    raise ValueError("missing fundamental columns")
                points = pd.to_datetime(frame["point_ts_utc"], utc=True)
                if points.isna().any() or points.duplicated().any() or not points.is_monotonic_increasing:
                    raise ValueError("invalid fundamental timestamps")
                for column in ("fund_id", "period", "fundamental_lag_days"):
                    if len(frame) and (frame[column].isna().any() or set(frame[column]) != {identity[column]}):
                        raise ValueError(f"fundamental {column} mismatch")
                available = pd.to_datetime(frame["assumed_available_ts_utc"], utc=True)
                if not available.equals(points + pd.Timedelta(days=identity["fundamental_lag_days"])):
                    raise ValueError("fundamental availability/lag mismatch")
                if "timestamp" not in frame or not np.array_equal(pd.DatetimeIndex(points).as_unit("ns").asi8 // 10**9, frame["timestamp"].to_numpy()):
                    raise ValueError("fundamental timestamp mismatch")
                if not frame["value"].map(lambda v: v is None or v is pd.NA or (isinstance(v, Real) and not isinstance(v, (bool, np.bool_)))).all():
                    raise ValueError("invalid fundamental numeric value")
                if np.isinf(pd.to_numeric(frame["value"], errors="raise").to_numpy(dtype=float, na_value=np.nan)).any():
                    raise ValueError("infinite fundamental value")
            else:
                required = {"event_ts_utc", "timestamp", "country", "importance", "event_id", "indicator", "ticker", "title", "actual", "forecast", "previous"}
                if not required <= set(frame):
                    raise ValueError("missing calendar columns")
                for column in ("event_id", "country", "indicator", "ticker", "title"):
                    if not all(isinstance(value, str) and (bool(value.strip()) or column in {"ticker", "title"}) for value in frame[column]):
                        raise ValueError(f"invalid calendar {column} string")
                for column in ("actual", "forecast", "previous"):
                    if not frame[column].map(lambda v: v is None or v is pd.NA or (isinstance(v, Real) and not isinstance(v, (bool, np.bool_)))).all():
                        raise ValueError(f"invalid calendar {column} numeric value")
                    values = pd.to_numeric(frame[column], errors="raise").to_numpy(dtype=float, na_value=np.nan)
                    if np.isinf(values).any():
                        raise ValueError(f"infinite calendar {column}")
                for column in ("timestamp", "importance"):
                    if not frame[column].map(lambda v: isinstance(v, (int, np.integer)) and not isinstance(v, (bool, np.bool_))).all():
                        raise ValueError(f"invalid calendar {column} integer")
                events = pd.to_datetime(frame["event_ts_utc"], utc=True)
                if events.isna().any() or not (events.dt.year == identity["year"]).all():
                    raise ValueError("calendar year mismatch")
                if not set(frame["country"]).issubset(set(identity["countries"])):
                    raise ValueError("calendar country mismatch")
                floor = {"low": -1, "medium": 0, "high": 1}[identity["min_importance"]]
                if frame["importance"].isna().any() or not frame["importance"].isin(range(floor, 2)).all():
                    raise ValueError("calendar importance mismatch")
                if frame["event_id"].isna().any() or frame["event_id"].astype(str).eq("").any() or frame["event_id"].duplicated().any():
                    raise ValueError("invalid calendar event identity")
                seconds = pd.DatetimeIndex(events).as_unit("ns").asi8 // 10**9
                if not np.array_equal(seconds, frame["timestamp"].to_numpy()):
                    raise ValueError("calendar timestamp mismatch")
                # Exercise the merge consumers before a candidate can replace an active pointer.
                frame.sort_values(["timestamp", "event_id"], kind="mergesort").drop_duplicates(subset=["event_id"])
        except (ValueError, TypeError, KeyError) as exc:
            raise SnapshotIdentityMismatchError(f"Auxiliary snapshot {sha} content mismatch: {exc}") from exc

    def _validate_calendar_counts(self, metadata: dict[str, Any], event_count: int) -> None:
        chunks, subdivisions = metadata.get("chunk_count"), metadata.get("subdivisions")
        raw_count = metadata.get("raw_event_count")
        if (not _is_int(chunks) or chunks < 1 or not _is_int(subdivisions)
                or subdivisions < 0 or chunks < 2 * subdivisions + 1
                or ("raw_event_count" in metadata and (not _is_int(raw_count) or raw_count < event_count))):
            raise CacheCorruptionError("Invalid calendar acquisition counts")
        overlaps = metadata.get("overlap_conflicts", [])
        if not isinstance(overlaps, list):
            raise CacheCorruptionError("Invalid calendar overlap conflicts")
        conflicts = metadata.get("overlap_conflict_count", len(overlaps))
        if not _is_int(conflicts) or conflicts < len(overlaps) or (raw_count is not None and conflicts > raw_count - event_count):
            raise CacheCorruptionError("Invalid calendar overlap conflict count")

    def _read_aux_pointer(self, path: Path, expected: dict[str, Any] | None = None) -> tuple[dict[str, Any], pd.DataFrame]:
        path = self._ensure_safe_file(path)
        try:
            meta = json.loads(path.read_text(encoding="utf-8"))
        except (ValueError, OSError) as exc:
            raise CacheCorruptionError(f"Unreadable auxiliary pointer {path.name}") from exc
        return meta, self._validate_aux_pointer(meta, path, expected)

    def _validate_aux_pointer(self, meta: dict[str, Any], path: Path, expected: dict[str, Any] | None = None) -> pd.DataFrame:
        try:
            if not isinstance(meta, dict):
                raise ValueError("auxiliary pointer must be an object")
            if meta["kind"] == "fundamentals":
                lag = meta["fundamental_lag_days"]
                if not _is_int(lag) or lag < 0:
                    raise ValueError("invalid fundamental lag")
                identity = self._fundamental_logical_key(meta["canonical_symbol"], meta["fund_id"], meta["period"], lag)
                if meta["logical_key"] != identity or self._fundamental_meta_path(identity) != path:
                    raise ValueError("fundamental pointer identity mismatch")
                role = f"fundamentals:{meta['fund_id']}:{meta['period']}"
                count = meta["point_count"]
            elif meta["kind"] == "calendar":
                countries, year, importance = meta["countries"], meta["year"], meta["min_importance"]
                if not isinstance(countries, list) or not countries or any(not isinstance(c, str) or not c for c in countries):
                    raise ValueError("invalid calendar countries")
                if not _is_int(year) or not 1900 <= year <= 9999 or importance not in {"low", "medium", "high"}:
                    raise ValueError("invalid calendar partition")
                identity = self._calendar_identity(countries, year, importance)
                if self._calendar_meta_path(tuple(countries), year, importance) != path:
                    raise ValueError("calendar pointer identity mismatch")
                role, count = f"calendar:{'-'.join(countries)}:{year}", meta["event_count"]
                self._validate_calendar_counts(meta, count)
            else:
                raise ValueError("invalid auxiliary pointer kind")
            if expected is not None and identity != expected:
                raise ValueError("auxiliary request/pointer identity mismatch")
            if meta["role"] != role or not _is_int(count) or count < 0:
                raise ValueError("invalid auxiliary role or row count")
            _parse_iso_utc_strict(meta["fetched_at_utc"], "auxiliary fetched_at_utc")
            previous = meta["previous_snapshots"]
            if not isinstance(previous, list) or any(not _is_sha64(p.get("snapshot_sha256") if isinstance(p, dict) else p) for p in previous):
                raise ValueError("invalid auxiliary history")
            directory = self.fundamentals_snapshots_dir if identity["kind"] == "fundamentals" else self.calendar_snapshots_dir
            for generation in previous:
                historical_sha = generation.get("snapshot_sha256") if isinstance(generation, dict) else generation
                historical_path = self._ensure_safe_file(directory / f"{historical_sha}.parquet")
                if historical_path.exists():
                    self._read_and_validate_aux_snapshot(identity, historical_sha)
            frame = self._read_and_validate_aux_snapshot(identity, meta["snapshot_sha256"], expected_count=count)
            version = frame.attrs["cache_schema_version"]
            if meta.get("cache_schema_version", 1) != version:
                raise ValueError("auxiliary pointer/snapshot schema versions disagree")
            if version == 2:
                if meta.get("active_snapshot_sha256") != meta["snapshot_sha256"] or meta.get("logical_key") != identity:
                    raise ValueError("auxiliary v2 pointer identity mismatch")
                acquisition = frame.attrs.get("aux_acquisition_metadata", {})
                if not acquisition or any(meta.get(key) != value for key, value in acquisition.items()):
                    raise ValueError("auxiliary v2 acquisition metadata mismatch")
            if identity["kind"] == "fundamentals" and meta.get("statement_currency") != frame.attrs.get("statement_currency"):
                raise ValueError("statement currency does not match immutable acquisition metadata")
            return frame
        except (ValueError, TypeError, KeyError) as exc:
            raise CacheCorruptionError(f"Invalid auxiliary pointer {path.name}: {exc}") from exc

    def _fundamental_logical_key(
        self,
        canonical_symbol: str,
        fund_id: str,
        period: str,
        fundamental_lag_days: int,
    ) -> dict[str, Any]:
        return {
            "kind": "fundamentals",
            "schema_version": "fund_v1",
            "provider": "tradingview",
            "canonical_symbol": validate_symbol_input(canonical_symbol),
            "fund_id": str(fund_id).strip(),
            "period": normalize_fundamental_period(period),
            "fundamental_lag_days": int(fundamental_lag_days),
        }

    def _fundamental_meta_path(self, lkey: dict[str, Any]) -> Path:
        digest = _sha256_json(lkey)[:16]
        slug = _SAFE_SLUG_RE.sub(
            "_",
            f"{lkey['canonical_symbol']}__{lkey['fund_id']}__{lkey['period']}__lag{lkey['fundamental_lag_days']}",
        ).strip("_")
        return self._ensure_safe_file(self.fundamentals_meta_dir / f"{slug}__{digest}.meta.json")

    def get_or_fetch_fundamental(
        self,
        symbol: str,
        fund_id: str,
        period: str = "FQ",
        *,
        fundamental_lag_days: int = 45,
        n_bars: int = 40,
        refresh: bool = False,
        cache_only: bool = False,
        ttl_sec: float = 86400.0,
        pinned_snapshot_sha256: str | None = None,
        cancel_event: Any = None,
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Fetches or replays an immutable fundamental snapshot whose cache key includes fundamental_lag_days."""
        if cache_only and refresh:
            raise InvalidCacheRequestError("Cannot combine cache_only=True and refresh=True")
        lag = int(fundamental_lag_days)
        if lag < 0:
            raise ValueError(f"fundamental_lag_days must be >= 0, got {fundamental_lag_days!r}")
        fid = str(fund_id or "").strip()
        if not fid or fid != fid.lower():
            raise ValueError(f"fund_id must be lowercase snake_case, got {fund_id!r}")
        norm_period = normalize_fundamental_period(period)
        if pinned_snapshot_sha256 is not None:
            try:
                canon = self._resolve_aux_symbol(symbol, cache_only=True)
            except Exception:
                canon = validate_symbol_input(symbol)
        else:
            canon = self._resolve_aux_symbol(symbol, cache_only=cache_only)
        lkey = self._fundamental_logical_key(canon, fid, norm_period, lag)

        self._ensure_safe_dir(self.fundamentals_snapshots_dir, create=True)
        self._ensure_safe_dir(self.fundamentals_meta_dir, create=True)

        # Pinned immutable replay path (zero network!)
        if pinned_snapshot_sha256 is not None:
            if not _is_sha64(pinned_snapshot_sha256):
                raise CacheCorruptionError(f"Invalid pinned fundamental snapshot SHA: {pinned_snapshot_sha256!r}")
            gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
            try:
                snap_fp = self.fundamentals_snapshots_dir / f"{pinned_snapshot_sha256}.parquet"
                df = self._read_and_validate_aux_snapshot(lkey, pinned_snapshot_sha256)
                meta_out = {
                    "kind": "fundamentals",
                    "role": f"fundamentals:{fid}:{norm_period}",
                    "canonical_symbol": canon,
                    "fund_id": fid,
                    "period": norm_period,
                    "fundamental_lag_days": lag,
                    "snapshot_sha256": pinned_snapshot_sha256,
                    "point_count": len(df),
                    "statement_currency": df.attrs.get("statement_currency"),
                    "cache_status": "replay",
                    "served_from": "manifest_replay",
                }
                return df, meta_out
            finally:
                fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
                gc_fh.close()

        meta_fp = self._fundamental_meta_path(lkey)
        now = self._now_utc()
        l1_path = self._aux_lock_path("fundamentals", _sha256_json(lkey)[:16])

        with l1_path.open("a+b") as l1_fh:
            fcntl.flock(l1_fh.fileno(), fcntl.LOCK_EX)
            try:
                existing_meta: dict[str, Any] | None = None
                # Check pointer cache hit
                if meta_fp.is_file():
                    gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
                    try:
                        meta, verified = self._read_aux_pointer(meta_fp, lkey)
                        existing_meta = meta
                        if (
                            not refresh
                            and isinstance(meta, dict)
                            and meta.get("logical_key") == lkey
                            and _is_sha64(meta.get("snapshot_sha256"))
                        ):
                            fetched_dt = _parse_iso_utc_strict(meta["fetched_at_utc"], "fundamental fetched_at_utc")
                            age = (now - fetched_dt).total_seconds()
                            if cache_only or age <= float(ttl_sec):
                                snap_fp = self.fundamentals_snapshots_dir / f"{meta['snapshot_sha256']}.parquet"
                                df = verified
                                out_meta = dict(meta)
                                out_meta["cache_status"] = "hit"
                                out_meta["served_from"] = "cache"
                                return df, out_meta
                    except SnapshotNotFoundError:
                        if cache_only:
                            raise
                    finally:
                        fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
                        gc_fh.close()

                if cache_only:
                    raise CacheMissError(
                        f"Offline cache miss for fundamental {canon} {fid}:{norm_period} (lag={lag}d)"
                    )
                if self.provider is None:
                    raise CacheMissError(f"No provider configured to fetch fundamental {canon} {fid}:{norm_period}")

                res: FundamentalFetchResult = self.provider.get_fundamental(
                    canon, fid, period=norm_period, n_bars=n_bars, cancel_event=cancel_event
                )
                if (res.identity.canonical_symbol != canon or res.fund_id != fid or res.period != norm_period
                        or not _is_int(res.point_count) or res.point_count != len(res.df)):
                    raise SnapshotIdentityMismatchError("Fundamental provider result does not match the requested identity/count")
                try:
                    _parse_iso_utc_strict(res.fetched_at_utc, "fundamental fetched_at_utc")
                except (TypeError, ValueError) as exc:
                    raise SnapshotIdentityMismatchError("Invalid fundamental provider fetch timestamp") from exc
                df = res.df.copy()
                if not {"timestamp", "point_ts_utc", "value", "fund_id", "period"} <= set(df):
                    raise SnapshotIdentityMismatchError("Fundamental provider result is missing required columns")
                if not df.empty:
                    try:
                        df["point_ts_utc"] = pd.to_datetime(df["point_ts_utc"], utc=True).dt.as_unit("ns")
                    except (ValueError, TypeError) as exc:
                        raise SnapshotIdentityMismatchError("Invalid fundamental provider point timestamp") from exc
                    df["assumed_available_ts_utc"] = (
                        df["point_ts_utc"] + pd.Timedelta(days=lag)
                    ).dt.as_unit("ns")
                    df["fundamental_lag_days"] = np.full(len(df), lag, dtype="int64")
                else:
                    df["assumed_available_ts_utc"] = pd.Series(dtype="datetime64[ns, UTC]")
                    df["fundamental_lag_days"] = pd.Series(dtype="int64")

                if "raw_index" not in df:
                    raise SnapshotIdentityMismatchError("Fundamental provider result has no point index")
                if not df["raw_index"].map(lambda value: isinstance(value, (int, np.integer)) and not isinstance(value, (bool, np.bool_)) and -(2**31) <= value < 2**31).all():
                    raise SnapshotIdentityMismatchError("Fundamental point index is outside int32")
                df["point_index"] = df["raw_index"].astype("int32")
                for column in ("fund_id", "period"):
                    df[column] = df[column].astype("string")
                if "fiscal_period_id" not in df:
                    df["fiscal_period_id"] = pd.Series(pd.NA, index=df.index, dtype="string")
                else:
                    df["fiscal_period_id"] = df["fiscal_period_id"].astype("string")
                spacing = df["point_ts_utc"].diff().dropna().dt.total_seconds() / 86400
                acquisition = {
                    "cache_schema_version": 2, "logical_key": lkey, "statement_currency": res.statement_currency,
                    "instrument_currency": getattr(res.identity, "quote_currency", None), "n_bars_requested": int(n_bars),
                    "output_density": "dense_step" if res.series_structure == "dense_step" else "sparse",
                    "period_reconstruction_status": "verified_sparse" if res.series_structure == "sparse_periodic" and len(spacing) and spacing.between(70, 115).all() else "degraded_unverified",
                    "availability_lag_days": lag, "pit_disclaimer": "Availability uses an explicit lag heuristic, not SEC filing timestamps or unrevised point-in-time vintages.",
                    "fetched_at_utc": res.fetched_at_utc,
                }
                df.attrs.update(cache_schema_version=2, aux_acquisition_metadata=acquisition)
                self._validate_aux_frame(lkey, df, "incoming", expected_count=res.point_count)
                df.attrs["statement_currency"] = res.statement_currency
                pq_bytes = self._df_to_parquet_bytes(df, identity=lkey)
                sha = hashlib.sha256(pq_bytes).hexdigest()
                snap_fp = self.fundamentals_snapshots_dir / f"{sha}.parquet"

                gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
                try:
                    self._atomic_write_bytes(snap_fp, pq_bytes, write_once=True)
                    prev_list = self._merge_previous_snapshots(existing_meta, sha)
                    meta_doc: dict[str, Any] = {
                        **acquisition,
                        "kind": "fundamentals",
                        "role": f"fundamentals:{fid}:{norm_period}",
                        "logical_key": lkey,
                        "canonical_symbol": canon,
                        "fund_id": fid,
                        "period": norm_period,
                        "fundamental_lag_days": lag,
                        "snapshot_sha256": sha,
                        "active_snapshot_sha256": sha,
                        "previous_snapshots": prev_list,
                        "point_count": len(df),
                        "spacing_median_days": res.spacing_median_days,
                        "series_structure": res.series_structure,
                        "statement_currency": res.statement_currency,
                        "data_server": res.data_server,
                        "fetched_at_utc": res.fetched_at_utc,
                        "warnings": list(res.warnings),
                        "cache_status": "miss",
                        "served_from": "provider",
                    }
                    self._atomic_write_bytes(meta_fp, _canonical_json_bytes(meta_doc))
                    return df, meta_doc
                finally:
                    fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
                    gc_fh.close()
            finally:
                fcntl.flock(l1_fh.fileno(), fcntl.LOCK_UN)

    def get_or_fetch_fundamental_bundle(
        self,
        symbol: str,
        *,
        specs: dict[str, str] | None = None,
        fundamental_lag_days: int = 45,
        n_bars: int = 40,
        refresh: bool = False,
        cache_only: bool = False,
        pinned_snapshots: dict[str, str] | None = None,
        cancel_event: Any = None,
    ) -> tuple[dict[str, pd.DataFrame], dict[str, dict[str, Any]]]:
        """Fetches or replays all required fundamental (fund_id, period) series cleanly."""
        target_specs = dict(specs or VERIFIED_FUNDAMENTAL_SPECS)
        series_map: dict[str, pd.DataFrame] = {}
        meta_map: dict[str, dict[str, Any]] = {}
        for fid, period in target_specs.items():
            key = f"{fid}:{normalize_fundamental_period(period)}"
            pin_sha = None
            if pinned_snapshots:
                pin_sha = pinned_snapshots.get(key) or pinned_snapshots.get(fid)
            try:
                df, meta = self.get_or_fetch_fundamental(
                    symbol,
                    fid,
                    period=period,
                    fundamental_lag_days=fundamental_lag_days,
                    n_bars=n_bars,
                    refresh=refresh,
                    cache_only=cache_only,
                    pinned_snapshot_sha256=pin_sha,
                    cancel_event=cancel_event,
                )
                series_map[fid] = df
                meta_map[key] = meta
            except (SnapshotIdentityMismatchError, CacheCorruptionError):
                raise
            except (CacheMissError, ProviderError, SnapshotNotFoundError) as exc:
                if pinned_snapshots is not None and pin_sha is not None:
                    raise
                try:
                    err_canon = self._resolve_aux_symbol(symbol, cache_only=True)
                except Exception:
                    err_canon = validate_symbol_input(symbol)
                meta_map[key] = {
                    "kind": "fundamentals",
                    "role": f"fundamentals:{key}",
                    "canonical_symbol": err_canon,
                    "fund_id": fid,
                    "period": normalize_fundamental_period(period),
                    "fundamental_lag_days": int(fundamental_lag_days),
                    "snapshot_sha256": None,
                    "point_count": 0,
                    "series_structure": "unavailable",
                    "error": redact_secrets(f"{type(exc).__name__}: {exc}"),
                }
        return series_map, meta_map

    def _calendar_meta_path(self, countries: tuple[str, ...], year: int, min_importance: str) -> Path:
        c_slug = "-".join(sorted(countries)).upper()
        imp_norm = normalize_economic_importance(min_importance)
        suffix = "" if imp_norm == "medium" else f"_{imp_norm}"
        return self._ensure_safe_file(self.calendar_meta_dir / f"econ_{c_slug}_{int(year)}{suffix}.meta.json")

    def get_or_fetch_economic_calendar(
        self,
        countries: Sequence[str] = ("US",),
        start_utc: dt.datetime | str = ...,  # type: ignore[assignment]
        end_utc: dt.datetime | str = ...,    # type: ignore[assignment]
        *,
        min_importance: str = "medium",
        refresh: bool = False,
        cache_only: bool = False,
        current_year_ttl_sec: float = 21600.0,
        pinned_year_snapshots: dict[int | str, str] | None = None,
        cancel_event: Any = None,
    ) -> tuple[pd.DataFrame, dict[str, Any]]:
        """Fetches or replays year-partitioned immutable economic calendar snapshots."""
        if cache_only and refresh:
            raise InvalidCacheRequestError("Cannot combine cache_only=True and refresh=True")
        c_list = tuple(sorted({str(c).strip().upper() for c in (countries or ("US",)) if str(c).strip()}))
        if not c_list:
            raise ValueError("countries must contain at least one country code")
        if start_utc is ... or end_utc is ...:
            raise ValueError("start_utc and end_utc are required")
        ts_start = pd.Timestamp(start_utc)
        if pd.isna(ts_start):
            raise ValueError("start_utc must be a valid timestamp")
        ts_start = ts_start.tz_localize("UTC") if ts_start.tzinfo is None else ts_start.tz_convert("UTC")
        ts_end = pd.Timestamp(end_utc)
        if pd.isna(ts_end):
            raise ValueError("end_utc must be a valid timestamp")
        ts_end = ts_end.tz_localize("UTC") if ts_end.tzinfo is None else ts_end.tz_convert("UTC")
        if ts_end < ts_start:
            raise ValueError("end_utc must be >= start_utc")
        imp_norm = normalize_economic_importance(min_importance)

        self._ensure_safe_dir(self.calendar_snapshots_dir, create=True)
        self._ensure_safe_dir(self.calendar_meta_dir, create=True)

        now = self._now_utc()
        years = list(range(ts_start.year, ts_end.year + 1))
        part_dfs: list[pd.DataFrame] = []
        partitions_meta: list[dict[str, Any]] = []
        all_warnings: list[str] = []

        for yr in years:
            y_start = dt.datetime(yr, 1, 1, 0, 0, 0, tzinfo=UTC)
            y_end = dt.datetime(yr, 12, 31, 23, 59, 59, tzinfo=UTC)
            pin_sha = None
            if pinned_year_snapshots is not None:
                pin_sha = pinned_year_snapshots.get(yr) or pinned_year_snapshots.get(str(yr))
            if pin_sha is not None:
                if not _is_sha64(pin_sha):
                    raise CacheCorruptionError(f"Invalid pinned calendar snapshot SHA: {pin_sha!r}")
                gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
                try:
                    df_y = self._read_and_validate_aux_snapshot(self._calendar_identity(c_list, yr, imp_norm), pin_sha)
                finally:
                    fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
                    gc_fh.close()
                part_dfs.append(df_y)
                partitions_meta.append(
                    {
                        "kind": "calendar",
                        "role": f"calendar:{'-'.join(c_list)}:{yr}",
                        "countries": list(c_list),
                        "year": yr,
                        "min_importance": imp_norm,
                        "snapshot_sha256": pin_sha,
                        "event_count": len(df_y),
                        "cache_status": "replay",
                    }
                )
                continue

            meta_fp = self._calendar_meta_path(c_list, yr, imp_norm)
            is_past_year = yr < now.year
            l1_cal_path = self._aux_lock_path("calendar", f"{'-'.join(c_list)}_{yr}_{imp_norm}")

            with l1_cal_path.open("a+b") as l1_fh:
                fcntl.flock(l1_fh.fileno(), fcntl.LOCK_EX)
                try:
                    existing_meta: dict[str, Any] | None = None
                    loaded = False
                    if meta_fp.is_file():
                        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
                        try:
                            meta, verified = self._read_aux_pointer(meta_fp, self._calendar_identity(c_list, yr, imp_norm))
                            existing_meta = meta
                            if (
                                not refresh
                                and isinstance(meta, dict)
                                and tuple(meta.get("countries", ())) == c_list
                                and meta.get("year") == yr
                                and meta.get("min_importance") == imp_norm
                                and _is_sha64(meta.get("snapshot_sha256"))
                            ):
                                fetched_dt = _parse_iso_utc_strict(meta["fetched_at_utc"], "calendar fetched_at_utc")
                                fresh = cache_only or is_past_year or ((now - fetched_dt).total_seconds() <= float(current_year_ttl_sec))
                                if fresh:
                                    df_y = verified
                                    part_dfs.append(df_y)
                                    m_copy = dict(meta)
                                    m_copy["cache_status"] = "hit"
                                    partitions_meta.append(m_copy)
                                    loaded = True
                        except SnapshotNotFoundError:
                            if cache_only:
                                raise
                        finally:
                            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
                            gc_fh.close()
                    if loaded:
                        continue

                    if cache_only:
                        raise CacheMissError(
                            f"Offline cache miss for economic calendar {'-'.join(c_list)} {yr} ({imp_norm})"
                        )
                    if self.provider is None:
                        raise CacheMissError(
                            f"No provider configured for economic calendar {'-'.join(c_list)} {yr}"
                        )

                    res: EconomicCalendarFetchResult = self.provider.get_economic_calendar(
                        countries=c_list,
                        from_utc=y_start,
                        to_utc=y_end,
                        min_importance=imp_norm,
                        cancel_event=cancel_event,
                    )
                    try:
                        if (tuple(res.countries) != c_list or res.min_importance != imp_norm
                                or pd.Timestamp(res.from_utc) != pd.Timestamp(y_start)
                                or pd.Timestamp(res.to_utc) != pd.Timestamp(y_end)
                                or not _is_int(res.deduplicated_count) or res.deduplicated_count != len(res.df)):
                            raise SnapshotIdentityMismatchError("Calendar provider result does not match the requested partition/count")
                        _parse_iso_utc_strict(res.fetched_at_utc, "calendar fetched_at_utc")
                    except (TypeError, ValueError) as exc:
                        raise SnapshotIdentityMismatchError("Invalid calendar provider partition metadata") from exc
                    self._validate_calendar_counts(vars(res), res.deduplicated_count)
                    df_y = res.df.copy()
                    self._validate_aux_frame(self._calendar_identity(c_list, yr, imp_norm), df_y, "incoming", expected_count=res.deduplicated_count)
                    for column in ("event_id", "country", "indicator", "ticker", "title"):
                        df_y[column] = df_y[column].astype("string")
                    if not df_y.empty:
                        df_y["event_ts_utc"] = pd.to_datetime(df_y["event_ts_utc"], utc=True).dt.as_unit("ns")
                    df_y["scheduled_release_ts_utc"] = df_y["event_ts_utc"].copy()
                    df_y["importance"] = df_y["importance"].astype("int8")
                    acquisition = {"cache_schema_version": 2, "logical_key": self._calendar_identity(c_list, yr, imp_norm),
                        "fetched_at_utc": res.fetched_at_utc, "revision_caveat": "Latest revised actuals and schedules; original first-release vintages are unavailable."}
                    df_y.attrs.update(cache_schema_version=2, aux_acquisition_metadata=acquisition)
                    self._validate_aux_frame(self._calendar_identity(c_list, yr, imp_norm), df_y, "incoming", expected_count=res.deduplicated_count)
                    pq_bytes = self._df_to_parquet_bytes(df_y, identity=self._calendar_identity(c_list, yr, imp_norm))
                    sha = hashlib.sha256(pq_bytes).hexdigest()
                    snap_fp = self.calendar_snapshots_dir / f"{sha}.parquet"

                    gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
                    try:
                        self._atomic_write_bytes(snap_fp, pq_bytes, write_once=True)
                        prev_list = self._merge_previous_snapshots(existing_meta, sha)
                        meta_doc = {
                            **acquisition,
                            "kind": "calendar",
                            "role": f"calendar:{'-'.join(c_list)}:{yr}",
                            "countries": list(c_list),
                            "year": yr,
                            "min_importance": imp_norm,
                            "snapshot_sha256": sha,
                            "active_snapshot_sha256": sha,
                            "previous_snapshots": prev_list,
                            "event_count": len(df_y),
                            "chunk_count": res.chunk_count,
                            "subdivisions": res.subdivisions,
                            "raw_event_count": res.raw_event_count,
                            "overlap_conflict_count": len(res.overlap_conflicts),
                            "overlap_conflicts": res.overlap_conflicts[:50],
                            "fetched_at_utc": res.fetched_at_utc,
                            "warnings": list(res.warnings),
                            "cache_status": "miss",
                        }
                        self._atomic_write_bytes(meta_fp, _canonical_json_bytes(meta_doc))
                    finally:
                        fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
                        gc_fh.close()
                    part_dfs.append(df_y)
                    partitions_meta.append(meta_doc)
                    all_warnings.extend(res.warnings)
                finally:
                    fcntl.flock(l1_fh.fileno(), fcntl.LOCK_UN)

        if part_dfs:
            non_empty = [d for d in part_dfs if not d.empty]
            if non_empty:
                combined = pd.concat(non_empty, ignore_index=True)
                combined["event_ts_utc"] = pd.to_datetime(combined["event_ts_utc"], utc=True).dt.as_unit("ns")
                combined = combined.sort_values(["timestamp", "event_id"], kind="mergesort")
                combined = combined.drop_duplicates(subset=["event_id"], keep="last")
                combined = combined[(combined["event_ts_utc"] >= ts_start) & (combined["event_ts_utc"] <= ts_end)].reset_index(drop=True)
            else:
                combined = part_dfs[0].copy()
        else:
            from tv_provider import _empty_economic_calendar_df
            combined = _empty_economic_calendar_df()

        cal_composite_sha = _sha256_json(
            {
                "countries": list(c_list),
                "min_importance": imp_norm,
                "partitions": [(p["year"], p["snapshot_sha256"]) for p in sorted(partitions_meta, key=lambda x: x["year"])],
            }
        )
        return combined, {
            "kind": "calendar",
            "countries": list(c_list),
            "min_importance": imp_norm,
            "calendar_snapshot_sha256": cal_composite_sha,
            "partitions": partitions_meta,
            "event_count": len(combined),
            "warnings": all_warnings,
        }

    def _validate_input_manifest_graph(self, body: dict[str, Any], extra_refs: Sequence[dict[str, Any]] | None = None) -> None:
        """Binds every consumed role, immutable owner and reference to one primary input graph."""
        def require(ok: bool, message: str) -> None:
            if not ok:
                raise SnapshotIdentityMismatchError(f"Inconsistent input manifest graph: {message}")

        sv = body.get("schema_version")
        require(
            isinstance(sv, str) and sv in SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS,
            f"unsupported input manifest schema_version {sv!r}",
        )
        if (
            "feature_schema_version" in body
            or body.get("requested_feature_set") is not None
            or body.get("fitted_transforms_summary") is not None
        ):
            fsv = body.get("feature_schema_version")
            require(
                isinstance(fsv, str) and fsv in SUPPORTED_FEATURE_SCHEMA_VERSIONS,
                f"unsupported feature_schema_version {fsv!r}",
            )
        if "transform_version" in body:
            tv = body["transform_version"]
            require(
                isinstance(tv, str) and tv in SUPPORTED_INPUT_MANIFEST_TRANSFORM_VERSIONS,
                f"unsupported transform_version {tv!r}",
            )
        if "requested_feature_set" in body:
            rfs = body["requested_feature_set"]
            require(
                isinstance(rfs, str) and rfs in SUPPORTED_INPUT_MANIFEST_FEATURE_SETS,
                f"invalid requested_feature_set {rfs!r}",
            )
        if "effective_feature_set" in body:
            efs = body["effective_feature_set"]
            ok_efs = (
                (isinstance(efs, str) and efs in SUPPORTED_INPUT_MANIFEST_FEATURE_SETS)
                or (
                    isinstance(efs, list)
                    and bool(efs)
                    and all(isinstance(x, str) and x in SUPPORTED_INPUT_MANIFEST_FEATURE_SETS for x in efs)
                )
            )
            require(ok_efs, f"invalid effective_feature_set {efs!r}")
        if "split_policy" in body:
            sp = body["split_policy"]
            require(
                isinstance(sp, str) and sp in SUPPORTED_INPUT_MANIFEST_SPLIT_POLICIES,
                f"invalid split_policy {sp!r}",
            )
        if "lookback_mode" in body:
            lm = body["lookback_mode"]
            require(
                isinstance(lm, str) and lm in SUPPORTED_INPUT_MANIFEST_LOOKBACK_MODES,
                f"invalid lookback_mode {lm!r}",
            )
        if "prediction_horizon_bars" in body:
            phb = body["prediction_horizon_bars"]
            require(_is_int(phb) and 1 <= phb <= 60, f"invalid prediction_horizon_bars {phb!r}")
        if "fundamental_lag_days" in body:
            fld = body["fundamental_lag_days"]
            require(_is_int(fld) and 0 <= fld <= 180, f"invalid fundamental_lag_days {fld!r}")
        if "include_missing_flags" in body:
            imf = body["include_missing_flags"]
            require(isinstance(imf, bool), f"invalid include_missing_flags {imf!r}")
        if "non_equity_fallback" in body:
            nef = body["non_equity_fallback"]
            require(
                isinstance(nef, str) and nef in SUPPORTED_INPUT_MANIFEST_FALLBACKS,
                f"invalid non_equity_fallback {nef!r}",
            )
        def _validate_fitted_state(st: Any, label: str) -> dict[str, Any]:
            import sys as _sys

            _mrp_dir = str(Path(__file__).resolve().parent.parent / "Market_Regime_Prediction")
            if _mrp_dir not in _sys.path:
                _sys.path.insert(0, _mrp_dir)
            from preprocessing_pipeline import FUNDAMENTAL_FEATURE_COLS, feature_names_for_set

            require(isinstance(st, dict) and bool(st), f"{label} must be a non-empty JSON object")
            require("folds" not in st, f"nested folds not allowed in {label}")
            fsv_s = st.get("feature_schema_version", st.get("schema_version"))
            require(
                isinstance(fsv_s, str) and fsv_s in SUPPORTED_FEATURE_SCHEMA_VERSIONS,
                f"invalid feature_schema_version in {label}: {fsv_s!r}",
            )
            if "feature_schema_version" in st and "schema_version" in st:
                require(
                    st["feature_schema_version"] == st["schema_version"],
                    f"conflicting schema versions in {label}",
                )
            tv_s = st.get("transform_version")
            require(
                isinstance(tv_s, str) and tv_s in SUPPORTED_INPUT_MANIFEST_TRANSFORM_VERSIONS,
                f"invalid transform_version in {label}: {tv_s!r}",
            )
            rfs_s = st.get("requested_feature_set")
            require(
                isinstance(rfs_s, str) and rfs_s in SUPPORTED_INPUT_MANIFEST_FEATURE_SETS,
                f"invalid requested_feature_set in {label}: {rfs_s!r}",
            )
            efs_s = st.get("effective_feature_set")
            require(
                isinstance(efs_s, str) and efs_s in SUPPORTED_INPUT_MANIFEST_FEATURE_SETS,
                f"invalid effective_feature_set in {label}: {efs_s!r}",
            )
            fbr_s = st.get("feature_fallback_reason")
            require(
                fbr_s is None or (isinstance(fbr_s, str) and bool(fbr_s.strip())),
                f"invalid feature_fallback_reason in {label}: {fbr_s!r}",
            )
            if "include_missing_flags" in st:
                require(isinstance(st["include_missing_flags"], bool), f"invalid include_missing_flags in {label}")
            if "non_equity_fallback" in st:
                require(
                    isinstance(st["non_equity_fallback"], str) and st["non_equity_fallback"] in SUPPORTED_INPUT_MANIFEST_FALLBACKS,
                    f"invalid non_equity_fallback in {label}",
                )
            if fbr_s is None:
                require(
                    efs_s == rfs_s,
                    f"effective_feature_set {efs_s!r} differs from requested {rfs_s!r} without feature_fallback_reason in {label}",
                )
            else:
                require(
                    rfs_s == "full_quant",
                    f"unexpected feature_fallback_reason for requested_feature_set={rfs_s!r} in {label}",
                )
                eff_nef = st.get("non_equity_fallback", body.get("non_equity_fallback"))
                if eff_nef == "macro":
                    require(efs_s == "macro", f"fallback policy 'macro' requires effective_feature_set='macro' in {label}")
                elif eff_nef == "fixed_width_imputed":
                    require(efs_s == "full_quant", f"fallback policy 'fixed_width_imputed' requires effective_feature_set='full_quant' in {label}")
                elif eff_nef == "error":
                    require(False, f"feature_fallback_reason present under non_equity_fallback='error' in {label}")
                else:
                    require(efs_s in {"macro", "full_quant"}, f"invalid fallback target effective_feature_set={efs_s!r} in {label}")

            fnames = st.get("feature_names")
            require(
                isinstance(fnames, list)
                and bool(fnames)
                and all(isinstance(x, str) and bool(x.strip()) for x in fnames),
                f"invalid feature_names in {label}",
            )
            names_false = feature_names_for_set(efs_s, include_missing_flags=False)
            names_true = feature_names_for_set(efs_s, include_missing_flags=True)
            if "include_missing_flags" in st:
                flags_s = st["include_missing_flags"]
                require(
                    isinstance(flags_s, bool) and fnames == (names_true if flags_s else names_false),
                    f"invalid feature_names/order or include_missing_flags in {label}",
                )
                known_flags: bool | None = flags_s
            elif names_true != names_false:
                if fnames == names_true:
                    known_flags = True
                elif fnames == names_false:
                    known_flags = False
                else:
                    require(False, f"invalid feature_names/order or include_missing_flags in {label}")
            else:
                require(
                    fnames == names_false,
                    f"invalid feature_names/order or include_missing_flags in {label}",
                )
                known_flags = None
            for runtime_k, stat_key in (("mean_", "mean"), ("std_", "std")):
                stat_vals = st.get(stat_key)
                require(
                    isinstance(stat_vals, list)
                    and len(stat_vals) == len(fnames)
                    and all(
                        not isinstance(x, bool)
                        and isinstance(x, (int, float))
                        and math.isfinite(float(x))
                        for x in stat_vals
                    ),
                    f"invalid {stat_key} in {label}",
                )
                if stat_key == "std":
                    require(all(float(x) > 0.0 for x in stat_vals), f"non-positive std in {label}")
                if runtime_k in st:
                    rt_vals = st[runtime_k]
                    require(
                        isinstance(rt_vals, list)
                        and len(rt_vals) == len(fnames)
                        and all(
                            not isinstance(x, bool)
                            and isinstance(x, (int, float))
                            and math.isfinite(float(x))
                            for x in rt_vals
                        ),
                        f"invalid {runtime_k} in {label}",
                    )
                    if stat_key == "std":
                        require(all(float(x) > 0.0 for x in rt_vals), f"non-positive {runtime_k} in {label}")
                    require(
                        [float(a) for a in rt_vals] == [float(b) for b in stat_vals],
                        f"conflicting {runtime_k}/{stat_key} aliases in {label}",
                    )
            if efs_s in {"macro", "full_quant"}:
                macro_s = st.get("macro_scale_state")
                require(
                    isinstance(macro_s, dict) and isinstance(macro_s.get("per_indicator_sigma"), dict),
                    f"missing or invalid macro_scale_state in {label}",
                )
                m_vals = [macro_s.get("global_sigma"), *macro_s["per_indicator_sigma"].values()]
                require(
                    all(
                        not isinstance(v, bool)
                        and isinstance(v, (int, float))
                        and math.isfinite(float(v))
                        and float(v) > 0.0
                        for v in m_vals
                    ),
                    f"invalid macro_scale_state sigma in {label}",
                )
                m_cnt = macro_s.get("train_surprise_count")
                require(_is_int(m_cnt) and m_cnt >= 0, f"invalid macro_scale_state train_surprise_count in {label}")
            if efs_s == "full_quant":
                fund_s = st.get("fund_transform_state")
                require(
                    isinstance(fund_s, dict)
                    and isinstance(fund_s.get("winsor_bounds"), dict)
                    and isinstance(fund_s.get("medians"), dict),
                    f"missing or invalid fund_transform_state in {label}",
                )
                for col in FUNDAMENTAL_FEATURE_COLS:
                    wb = fund_s["winsor_bounds"].get(col)
                    require(
                        isinstance(wb, list)
                        and len(wb) == 2
                        and all(
                            not isinstance(x, bool)
                            and isinstance(x, (int, float))
                            and math.isfinite(float(x))
                            for x in wb
                        )
                        and float(wb[0]) <= float(wb[1]),
                        f"invalid fundamental winsor_bounds[{col!r}] in {label}",
                    )
                    med = fund_s["medians"].get(col)
                    require(
                        not isinstance(med, bool)
                        and isinstance(med, (int, float))
                        and math.isfinite(float(med)),
                        f"invalid fundamental median[{col!r}] in {label}",
                    )
            if "split_policy" in st:
                require(
                    isinstance(st["split_policy"], str) and st["split_policy"] in SUPPORTED_INPUT_MANIFEST_SPLIT_POLICIES,
                    f"invalid split_policy in {label}",
                )
            if "lookback_mode" in st:
                require(
                    isinstance(st["lookback_mode"], str) and st["lookback_mode"] in SUPPORTED_INPUT_MANIFEST_LOOKBACK_MODES,
                    f"invalid lookback_mode in {label}",
                )
            if "prediction_horizon_bars" in st:
                phb_s = st["prediction_horizon_bars"]
                require(_is_int(phb_s) and 1 <= phb_s <= 60, f"invalid prediction_horizon_bars in {label}")
            if "fundamental_lag_days" in st:
                lag_s = st["fundamental_lag_days"]
                require(_is_int(lag_s) and 0 <= lag_s <= 180, f"invalid fundamental_lag_days in {label}")

            if "feature_schema_version" in body:
                require(fsv_s == body["feature_schema_version"], f"{label}.feature_schema_version contradicts manifest")
            if "transform_version" in body:
                require(tv_s == body["transform_version"], f"{label}.transform_version contradicts manifest")
            if "requested_feature_set" in body:
                require(rfs_s == body["requested_feature_set"], f"{label}.requested_feature_set contradicts manifest")
            if "include_missing_flags" in body and known_flags is not None:
                require(
                    type(known_flags) is bool and known_flags == body["include_missing_flags"],
                    f"{label}.include_missing_flags contradicts manifest",
                )
            for opt_k in (
                "include_missing_flags",
                "non_equity_fallback",
                "split_policy",
                "lookback_mode",
                "prediction_horizon_bars",
                "fundamental_lag_days",
            ):
                if opt_k in body and opt_k in st:
                    require(
                        type(st[opt_k]) is type(body[opt_k]) and st[opt_k] == body[opt_k],
                        f"{label}.{opt_k} contradicts manifest",
                    )
            return {
                "feature_schema_version": fsv_s,
                "transform_version": tv_s,
                "requested_feature_set": rfs_s,
                "include_missing_flags": known_flags,
                "non_equity_fallback": st.get("non_equity_fallback"),
                "split_policy": st.get("split_policy"),
                "lookback_mode": st.get("lookback_mode"),
                "prediction_horizon_bars": st.get("prediction_horizon_bars"),
                "fundamental_lag_days": st.get("fundamental_lag_days"),
            }

        def _reconcile_manifest_states(
            states_with_labels: list[tuple[str, dict[str, Any], dict[str, Any]]],
        ) -> dict[str, Any]:
            resolved: dict[str, Any] = {}
            for field in (
                "feature_schema_version",
                "transform_version",
                "requested_feature_set",
                "include_missing_flags",
                "non_equity_fallback",
                "split_policy",
                "lookback_mode",
                "prediction_horizon_bars",
                "fundamental_lag_days",
            ):
                anchor_label: str | None = None
                anchor_val: Any = None
                if field in body and body[field] is not None:
                    anchor_label = "manifest"
                    anchor_val = body[field]
                for label, _st, info in states_with_labels:
                    val = info.get(field)
                    if val is None:
                        continue
                    if anchor_val is None:
                        anchor_label = label
                        anchor_val = val
                    else:
                        require(
                            type(val) is type(anchor_val) and val == anchor_val,
                            f"{label}.{field} contradicts {anchor_label}",
                        )
                resolved[field] = anchor_val
            eff_nef = resolved.get("non_equity_fallback")
            if eff_nef is not None:
                for label, st, _info in states_with_labels:
                    if st.get("feature_fallback_reason") is not None:
                        efs_s = st.get("effective_feature_set")
                        if eff_nef == "macro":
                            require(efs_s == "macro", f"fallback policy 'macro' requires effective_feature_set='macro' in {label}")
                        elif eff_nef == "fixed_width_imputed":
                            require(efs_s == "full_quant", f"fallback policy 'fixed_width_imputed' requires effective_feature_set='full_quant' in {label}")
                        elif eff_nef == "error":
                            require(False, f"feature_fallback_reason present under non_equity_fallback='error' in {label}")
            return resolved

        if "feature_fallback_reason" in body and body["feature_fallback_reason"] is not None:
            fbr = body["feature_fallback_reason"]
            ok_fbr = (
                (isinstance(fbr, str) and bool(fbr.strip()))
                or (
                    isinstance(fbr, list)
                    and bool(fbr)
                    and all(x is None or (isinstance(x, str) and bool(x.strip())) for x in fbr)
                )
            )
            require(ok_fbr, f"invalid feature_fallback_reason {fbr!r}")
        if "feature_fallback_reason" in body and isinstance(body["feature_fallback_reason"], list):
            require(
                isinstance(body.get("effective_feature_set"), list)
                and len(body["feature_fallback_reason"]) == len(body["effective_feature_set"]),
                "feature_fallback_reason list requires matching effective_feature_set list",
            )
        if "effective_feature_set" in body and body.get("feature_fallback_reason") is not None:
            efs = body["effective_feature_set"]
            fbr = body["feature_fallback_reason"]
            if isinstance(efs, list):
                require(isinstance(fbr, list) and len(fbr) == len(efs), "feature_fallback_reason list length mismatch")
            elif isinstance(efs, str):
                require(isinstance(fbr, str), "feature_fallback_reason must be scalar string for single-state manifest")
        resolved_fts: dict[str, Any] = {}
        if "fitted_transforms_summary" in body:
            fts = body["fitted_transforms_summary"]
            require(isinstance(fts, dict) and bool(fts), "fitted_transforms_summary must be a non-empty JSON object")
            if "folds" in fts:
                require(
                    set(fts.keys()) == {"folds"},
                    "unexpected keys in multi-fold fitted_transforms_summary",
                )
                require(isinstance(fts["folds"], list) and bool(fts["folds"]), "invalid fitted_transforms_summary.folds")
                fold_state_tuples = [
                    (
                        f"fitted_transforms_summary.folds[{fi}]",
                        sf,
                        _validate_fitted_state(sf, f"fitted_transforms_summary.folds[{fi}]"),
                    )
                    for fi, sf in enumerate(fts["folds"])
                ]
                resolved_fts = _reconcile_manifest_states(fold_state_tuples)
                fold_effs = [sf["effective_feature_set"] for sf in fts["folds"]]
                fold_fbrs = [sf.get("feature_fallback_reason") for sf in fts["folds"]]
                if "effective_feature_set" in body:
                    require(
                        body["effective_feature_set"] == fold_effs,
                        "effective_feature_set must match fitted_transforms_summary.folds",
                    )
                if "feature_fallback_reason" in body:
                    require(
                        body["feature_fallback_reason"] == fold_fbrs,
                        "feature_fallback_reason must match fitted_transforms_summary.folds",
                    )
            else:
                primary_info = _validate_fitted_state(fts, "fitted_transforms_summary")
                if "effective_feature_set" in body:
                    require(
                        body["effective_feature_set"] == fts["effective_feature_set"],
                        "effective_feature_set must match fitted_transforms_summary",
                    )
                if "feature_fallback_reason" in body:
                    require(
                        body["feature_fallback_reason"] == fts.get("feature_fallback_reason"),
                        "feature_fallback_reason must match fitted_transforms_summary",
                    )
            if "cross_validation" in fts:
                cv_fts = fts["cross_validation"]
                require(
                    isinstance(cv_fts, dict) and bool(cv_fts),
                    "fitted_transforms_summary.cross_validation must be a non-empty JSON object",
                )
                cv_mode = cv_fts.get("mode")
                require(
                    isinstance(cv_mode, str) and cv_mode.strip().lower() in {"expanding", "rolling"},
                    "invalid fitted_transforms_summary.cross_validation.mode",
                )
                cv_folds = cv_fts.get("folds")
                require(
                    isinstance(cv_folds, list) and bool(cv_folds),
                    "missing or invalid fitted_transforms_summary.cross_validation.folds",
                )
                cv_n = cv_fts.get("n_folds")
                require(
                    _is_int(cv_n) and 2 <= cv_n <= 10 and cv_n == len(cv_folds),
                    "invalid fitted_transforms_summary.cross_validation.n_folds",
                )
                cv_state_tuples: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
                for ci, cf in enumerate(cv_folds):
                    require(isinstance(cf, dict) and bool(cf), f"invalid fitted_transforms_summary.cross_validation.folds[{ci}]")
                    require(
                        _is_int(cf.get("fold")) and cf["fold"] == ci + 1,
                        f"invalid fold index on fitted_transforms_summary.cross_validation.folds[{ci}]",
                    )
                    require(
                        "fitted_transforms_summary" in cf,
                        f"missing fitted_transforms_summary on fitted_transforms_summary.cross_validation.folds[{ci}]",
                    )
                    cf_label = f"fitted_transforms_summary.cross_validation.folds[{ci}].fitted_transforms_summary"
                    cf_st = cf["fitted_transforms_summary"]
                    cf_info = _validate_fitted_state(cf_st, cf_label)
                    for fk in ("requested_feature_set", "effective_feature_set", "feature_fallback_reason"):
                        if fk in cf:
                            require(
                                cf[fk] == cf_st.get(fk),
                                f"cross_validation.folds[{ci}].{fk} contradicts fitted_transforms_summary",
                            )
                    cv_state_tuples.append((cf_label, cf_st, cf_info))
                resolved_fts = _reconcile_manifest_states([("fitted_transforms_summary", fts, primary_info), *cv_state_tuples])
                cv_policy = resolved_fts["split_policy"]
                cv_lookback = resolved_fts["lookback_mode"]
                cv_horizon = resolved_fts["prediction_horizon_bars"]
                cv_pg = cv_fts.get("purge_gap")
                require(
                    _is_int(cv_pg) and cv_pg >= 0,
                    "invalid fitted_transforms_summary.cross_validation.purge_gap",
                )
                min_pg: int | None = None
                if "min_purge_gap" in cv_fts:
                    require(
                        _is_int(cv_fts["min_purge_gap"]) and cv_fts["min_purge_gap"] >= 0,
                        "invalid fitted_transforms_summary.cross_validation.min_purge_gap",
                    )
                    min_pg = int(cv_fts["min_purge_gap"])
                req_pg: int | None = None
                if "requested_purge_gap" in cv_fts:
                    require(
                        _is_int(cv_fts["requested_purge_gap"]) and cv_fts["requested_purge_gap"] >= 0,
                        "invalid fitted_transforms_summary.cross_validation.requested_purge_gap",
                    )
                    req_pg = int(cv_fts["requested_purge_gap"])
                fold_gaps: list[int] = []
                for ci, cf in enumerate(cv_folds):
                    cfg_fg = cf.get("purge_gap")
                    require(_is_int(cfg_fg) and cfg_fg >= 0, f"invalid purge_gap on cross_validation.folds[{ci}]")
                    fold_gaps.append(int(cfg_fg))

                def _cv_gaps_valid_for_policy(policy: str) -> bool:
                    if policy == "legacy_v1":
                        if min_pg is not None and req_pg is not None and min_pg != req_pg:
                            return False
                        eff_min = min_pg if min_pg is not None else req_pg
                        if len(set(fold_gaps)) != 1:
                            return False
                        if eff_min is not None:
                            return fold_gaps[0] == eff_min and cv_pg == eff_min
                        return cv_pg == fold_gaps[0]
                    if policy == "purged_v2":
                        if min_pg is not None and min_pg < 1:
                            return False
                        if min_pg is not None and req_pg is not None:
                            if cv_horizon is not None:
                                if min_pg != max(req_pg, cv_horizon):
                                    return False
                            elif min_pg < max(req_pg, 1) or min_pg > max(req_pg, 60):
                                return False
                        elif min_pg is not None and cv_horizon is not None and min_pg < cv_horizon:
                            return False
                        if min_pg is not None:
                            eff_min, exact_bar, bar_upper = min_pg, True, min_pg
                        elif req_pg is not None and cv_horizon is not None:
                            eff_min = max(req_pg, cv_horizon)
                            exact_bar, bar_upper = True, eff_min
                        elif req_pg is not None:
                            eff_min, exact_bar, bar_upper = max(req_pg, 1), False, max(req_pg, 60)
                        elif cv_horizon is not None:
                            eff_min, exact_bar, bar_upper = int(cv_horizon), False, None
                        else:
                            eff_min, exact_bar, bar_upper = 1, False, None
                        if str(cv_lookback or "").lower() == "bar_native":
                            if len(set(fold_gaps)) != 1:
                                return False
                            if exact_bar:
                                if fold_gaps[0] != eff_min:
                                    return False
                            elif fold_gaps[0] < eff_min or (bar_upper is not None and fold_gaps[0] > bar_upper):
                                return False
                        elif any(g < eff_min for g in fold_gaps):
                            return False
                        return cv_pg == max([eff_min, *fold_gaps])
                    return False

                candidate_policies = (cv_policy,) if cv_policy is not None else ("legacy_v1", "purged_v2")
                require(
                    any(_cv_gaps_valid_for_policy(pol) for pol in candidate_policies),
                    f"cross_validation purge_gap values {fold_gaps} (purge_gap={cv_pg}, min_purge_gap={min_pg}, requested_purge_gap={req_pg}) are infeasible for policy={cv_policy or 'any'}",
                )
            elif "folds" not in fts:
                resolved_fts = _reconcile_manifest_states([("fitted_transforms_summary", fts, primary_info)])

        primary = body.get("primary_ohlcv")
        require(isinstance(primary, dict), "missing primary")
        symbol = primary.get("canonical_symbol")
        require(isinstance(symbol, str) and ":" in symbol, "invalid primary symbol")
        def bounds(entry: dict[str, Any], start: str, end: str) -> tuple[pd.Timestamp, pd.Timestamp]:
            try:
                first = _parse_strict_iso_bound(entry[start], is_end=False)
                last = _parse_strict_iso_bound(entry[end], is_end=True)
                require(not pd.isna(first) and not pd.isna(last) and first <= last, "invalid or reversed window")
                return first, last
            except SnapshotIdentityMismatchError:
                raise
            except (KeyError, TypeError, ValueError, CalendarRangeError) as exc:
                raise SnapshotIdentityMismatchError("Input manifest has invalid window bounds") from exc
        primary_start, primary_end = bounds(primary, "start_date", "end_date")
        if body.get("calendar_window_start_utc") is not None or body.get("calendar_window_end_utc") is not None:
            cal_start, cal_end = bounds(body, "calendar_window_start_utc", "calendar_window_end_utc")
            require(cal_start <= primary_start and cal_end >= primary_end, "calendar window does not cover primary")
        else:
            cal_start, cal_end = primary_start - pd.Timedelta(days=60), primary_end + pd.Timedelta(days=45)
        expected: list[dict[str, Any]] = []
        for kind, entry in (("ohlcv", primary), ("ohlcv_splits", body.get("split_adjusted_ohlcv"))):
            if not entry:
                continue
            require(isinstance(entry, dict), "invalid OHLCV role")
            require(entry.get("kind", kind) == kind and entry.get("role", kind) == kind, "OHLCV role mismatch")
            require(entry.get("canonical_symbol") == symbol, "secondary OHLCV issuer mismatch")
            require(entry.get("interval") == primary.get("interval") and entry.get("session_type") == primary.get("session_type"), "secondary OHLCV window settings mismatch")
            if kind == "ohlcv_splits":
                require(entry.get("adjustment") == "splits", "split role adjustment mismatch")
            require(_is_sha64(entry.get("snapshot_sha256")) and _is_sha64(entry.get("replay_manifest_id")), "invalid OHLCV snapshot binding")
            acquisition = self._read_and_validate_manifest(entry["replay_manifest_id"])
            if kind == "ohlcv_splits":
                split_start, split_end = bounds(entry, "start_date", "end_date")
                require(split_start <= primary_start and split_end >= primary_end, "split window does not cover primary")
            try:
                cal_id_acq = acquisition.get("calendar_id") or (acquisition.get("instrument") or {}).get("calendar_id")
                if isinstance(cal_id_acq, str) and cal_id_acq.strip():
                    get_market_calendar(cal_id_acq).validate_bounds(entry["start_date"], entry["end_date"])
                else:
                    _validate_utc_bounds(entry["start_date"], entry["end_date"])
            except (KeyError, CalendarRangeError, ValueError) as exc:
                raise SnapshotIdentityMismatchError("Input manifest window bounds failed calendar validation") from exc
            key = acquisition["logical_key"]
            require(acquisition["content_sha256"] == entry["snapshot_sha256"], "OHLCV content binding mismatch")
            require(key["canonical_symbol"] == symbol and key["interval"] == entry["interval"] and key["session_type"] == entry["session_type"], "OHLCV acquisition identity mismatch")
            if entry.get("dataset_version") is not None:
                require(entry["dataset_version"] == acquisition["dataset_version"], "OHLCV dataset version mismatch")
            if kind == "ohlcv_splits":
                require(key["adjustment"] == "splits", "split acquisition adjustment mismatch")
            else:
                effective = normalize_adjustment(acquisition["effective_adjustment"])
                identity = InstrumentIdentity.from_dict(acquisition["instrument"])
                require(resolve_effective_adjustment(identity, entry["adjustment"])[0] == effective, "primary adjustment contradicts acquisition")
                if entry.get("requested_adjustment") is not None:
                    require(resolve_effective_adjustment(identity, entry["requested_adjustment"])[0] == effective, "requested adjustment contradicts acquisition")
                if entry.get("effective_adjustment") is not None:
                    require(normalize_adjustment(entry["effective_adjustment"]) == effective, "effective adjustment contradicts acquisition")
            expected.append({"kind": kind, "role": kind, "snapshot_sha256": entry["snapshot_sha256"],
                             "replay_manifest_id": entry["replay_manifest_id"], "canonical_symbol": symbol, "interval": entry["interval"]})

        funds = body.get("fundamentals") or {}
        require(isinstance(funds, dict) and all(isinstance(key, str) for key in funds), "invalid fundamentals map")
        fund_shas = []
        resolved_lag = resolved_fts.get("fundamental_lag_days")
        if "fundamental_lag_days" in body:
            lag = body["fundamental_lag_days"]
        elif resolved_lag is not None:
            lag = resolved_lag
        else:
            lag = 45
        require(_is_int(lag) and 0 <= lag <= 180, f"invalid fundamental lag {lag!r}")
        if resolved_lag is not None:
            require(resolved_lag == lag, "fitted_transforms_summary.fundamental_lag_days contradicts fundamental lag")
        for key, entry in sorted(funds.items()):
            require(isinstance(entry, dict), "invalid fundamental entry")
            fid, period = entry.get("fund_id"), entry.get("period")
            require(isinstance(fid, str) and fid in VERIFIED_FUNDAMENTAL_SPECS and period == VERIFIED_FUNDAMENTAL_SPECS[fid], "unknown fundamental metric/period role")
            role = f"fundamentals:{fid}:{period}"
            require(key == f"{fid}:{period}" and entry.get("role", role) == role and entry.get("kind", "fundamentals") == "fundamentals", "fundamental role mismatch")
            require(entry.get("canonical_symbol") == symbol and _is_int(entry.get("fundamental_lag_days", lag)) and entry.get("fundamental_lag_days", lag) == lag, "fundamental issuer/lag mismatch")
            identity = self._fundamental_logical_key(symbol, fid, period, lag)
            require(entry.get("logical_key", identity) == identity, "fundamental logical key mismatch")
            sha = entry.get("snapshot_sha256")
            if sha is None:
                continue
            frame = self._read_and_validate_aux_snapshot(identity, sha)
            require(entry.get("statement_currency") == frame.attrs.get("statement_currency"), "fundamental statement currency mismatch")
            fund_shas.append((key, sha))
            expected.append({"kind": "fundamentals", "role": role, "snapshot_sha256": sha, "replay_manifest_id": None,
                             "canonical_symbol": symbol, "interval": period})
        composite = hashlib.sha256(json.dumps(fund_shas, sort_keys=True).encode("utf-8")).hexdigest() if fund_shas else None
        require(body.get("fundamentals_snapshot_sha256") == composite, "fundamental composite mismatch")

        parts = body.get("calendar") or []
        require(isinstance(parts, list), "invalid calendar partitions")
        partition_keys = set()
        for part in parts:
            require(isinstance(part, dict), "invalid calendar entry")
            countries, year, importance = part.get("countries"), part.get("year"), part.get("min_importance")
            require(isinstance(countries, list) and bool(countries) and all(isinstance(c, str) and bool(c.strip()) for c in countries) and countries == sorted(set(countries)) and _is_int(year), "invalid calendar partition identity")
            role = f"calendar:{'-'.join(countries)}:{year}"
            require(part.get("role", role) == role and part.get("kind", "calendar") == "calendar", "calendar role mismatch")
            require(year not in partition_keys, "duplicate calendar partition")
            partition_keys.add(year)
            require(countries == parts[0]["countries"] and importance == parts[0]["min_importance"], "mixed calendar identities")
            self._read_and_validate_aux_snapshot(self._calendar_identity(countries, year, importance), part.get("snapshot_sha256"))
            expected.append({"kind": "calendar", "role": role, "snapshot_sha256": part["snapshot_sha256"],
                             "replay_manifest_id": None, "canonical_symbol": "-".join(countries), "interval": str(year)})
        composite = _sha256_json({"countries": parts[0]["countries"], "min_importance": parts[0]["min_importance"],
            "partitions": [(p["year"], p["snapshot_sha256"]) for p in sorted(parts, key=lambda p: p["year"])]}) if parts else None
        require(body.get("calendar_snapshot_sha256") == composite, "calendar composite mismatch")
        if parts:
            require(set(range(cal_start.year, cal_end.year + 1)) <= partition_keys, "calendar partitions do not cover recorded window")

        def reference_keys(refs: Any) -> list[str]:
            require(isinstance(refs, (list, tuple)) and all(isinstance(ref, dict) for ref in refs), "invalid reference list")
            fields = ("kind", "role", "snapshot_sha256", "replay_manifest_id", "canonical_symbol", "interval")
            return sorted(json.dumps({key: ref.get(key) for key in fields}, sort_keys=True) for ref in refs)
        require(reference_keys(body.get("snapshot_refs", [])) == reference_keys(expected), "snapshot reference list mismatch")
        if extra_refs is not None:
            require(reference_keys(extra_refs) == reference_keys(expected), "persisted reference list mismatch")

    def write_input_manifest(self, manifest_body: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        """Writes an immutable self-hashed multi-input composite replay manifest."""
        self._ensure_safe_dir(self.input_manifests_dir, create=True)
        body = dict(manifest_body)
        body.setdefault("schema_version", "input_manifest_v1")
        manifest_id = _sha256_json(body)
        envelope = {
            "input_manifest_id": manifest_id,
            "body": body,
        }
        fp = self._ensure_safe_file(self.input_manifests_dir / f"{manifest_id}.json")
        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
        try:
            self._validate_input_manifest_graph(body)
            self._atomic_write_bytes(fp, _canonical_json_bytes(envelope), write_once=True)
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()
        return manifest_id, body

    def read_input_manifest(self, input_manifest_id: str) -> dict[str, Any]:
        """Reads and cryptographically verifies a composite multi-input manifest."""
        if not _is_sha64(input_manifest_id):
            raise CacheCorruptionError(f"Invalid input_manifest_id: {input_manifest_id!r}")
        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
        try:
            fp = self._ensure_safe_file(self.input_manifests_dir / f"{input_manifest_id}.json")
            if not fp.is_file():
                raise SnapshotNotFoundError(f"Input manifest not found: {input_manifest_id}")
            env = json.loads(fp.read_text(encoding="utf-8"))
            if not isinstance(env, dict) or env.get("input_manifest_id") != input_manifest_id:
                raise CacheCorruptionError(f"Input manifest envelope mismatch for {input_manifest_id}")
            body = env.get("body")
            if not isinstance(body, dict) or _sha256_json(body) != input_manifest_id:
                raise CacheCorruptionError(f"Input manifest digest mismatch for {input_manifest_id}")
            self._validate_input_manifest_graph(body)
            return body
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()

    def replay_input_manifest(
        self,
        input_manifest_id: str,
        *,
        expected_symbol: str | None = None,
        expected_interval: str | None = None,
        expected_adjustment: str | None = None,
        expected_session_type: str | None = None,
        expected_snapshot_sha256: str | None = None,
        expected_replay_manifest_id: str | None = None,
        expected_dataset_version: int | None = None,
        expected_fundamental_lag_days: int | None = None,
        calendar_window: tuple[Any, Any] | None = None,
    ) -> dict[str, Any]:
        """Strictly offline deterministic replay of ALL roles in an immutable input_manifest."""
        body = self.read_input_manifest(input_manifest_id)
        calendar_context = None
        if calendar_window is not None and body.get("calendar"):
            if not isinstance(calendar_window, (tuple, list)) or len(calendar_window) != 2:
                raise SnapshotIdentityMismatchError("Invalid calendar_window override")
            start = _parse_strict_iso_bound(calendar_window[0], is_end=False, allow_datetime_objs=True)
            end = _parse_strict_iso_bound(calendar_window[1], is_end=True, allow_datetime_objs=True)
            if pd.isna(start) or pd.isna(end) or start > end:
                raise SnapshotIdentityMismatchError("Invalid or reversed calendar_window override")
            years = {int(part["year"]) for part in body["calendar"]}
            if not set(range(start.year, end.year + 1)) <= years:
                raise SnapshotIdentityMismatchError("Pinned calendar partitions do not cover the requested derived context; no live substitution is permitted")
            parts = [part for part in body["calendar"] if start.year <= int(part["year"]) <= end.year]
            if not parts:
                raise SnapshotIdentityMismatchError("Pinned calendar partitions do not cover the requested derived context; no live substitution is permitted")
            roles = {part.get("role") or f"calendar:{'-'.join(part['countries'])}:{part['year']}" for part in parts}
            calendar_context = {"calendar_window_start_utc": start.isoformat(), "calendar_window_end_utc": end.isoformat(),
                                "calendar": parts,
                                "snapshot_refs": [ref for ref in body["snapshot_refs"] if ref["kind"] != "calendar" or ref["role"] in roles],
                                "calendar_snapshot_sha256": _sha256_json({"countries": parts[0]["countries"], "min_importance": parts[0]["min_importance"],
                                    "partitions": [(part["year"], part["snapshot_sha256"]) for part in sorted(parts, key=lambda part: part["year"]) ]})}
        p_info = body.get("primary_ohlcv") or {}
        if p_info.get("provisional_bar_included") is True:
            raise SnapshotIdentityMismatchError(
                f"Input manifest {input_manifest_id} recorded provisional "
                "bar(s) included; finalized snapshot replay cannot reproduce those bars deterministically."
            )

        if expected_symbol is not None and str(expected_symbol).strip():
            req_sym_raw = str(expected_symbol).strip().upper()
            try:
                req_canon = self._resolve_aux_symbol(req_sym_raw, cache_only=True)
            except Exception:
                req_canon = req_sym_raw
            m_sym = str(p_info.get("canonical_symbol") or "").strip().upper()
            if m_sym and req_canon != m_sym:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds symbol {m_sym!r}, not {req_canon!r}."
                )
        if expected_interval is not None and str(expected_interval).strip():
            req_iv = normalize_interval(expected_interval)
            m_iv = normalize_interval(p_info.get("interval", "1D")) if p_info.get("interval") else None
            if m_iv and req_iv != m_iv:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds interval {m_iv!r}, not {req_iv!r}."
                )
        if expected_adjustment is not None and str(expected_adjustment).strip():
            req_adj = normalize_adjustment(expected_adjustment)
            acquisition = self._read_and_validate_manifest(p_info["replay_manifest_id"])
            effective = normalize_adjustment(acquisition["effective_adjustment"])
            if resolve_effective_adjustment(InstrumentIdentity.from_dict(acquisition["instrument"]), req_adj)[0] != effective:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds effective adjustment {effective!r}, not {req_adj!r}."
                )
        if expected_session_type is not None and str(expected_session_type).strip():
            req_sess = normalize_session(expected_session_type)
            m_sess = normalize_session(p_info.get("session_type", "regular")) if p_info.get("session_type") else None
            if m_sess and req_sess != m_sess:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds session_type {m_sess!r}, not {req_sess!r}."
                )
        if expected_snapshot_sha256 is not None and p_info.get("snapshot_sha256") and expected_snapshot_sha256 != p_info["snapshot_sha256"]:
            raise SnapshotIdentityMismatchError(
                f"Input manifest {input_manifest_id} binds snapshot_sha256 {p_info['snapshot_sha256']!r}, not {expected_snapshot_sha256!r}."
            )
        if expected_replay_manifest_id is not None and p_info.get("replay_manifest_id") and expected_replay_manifest_id != p_info["replay_manifest_id"]:
            raise SnapshotIdentityMismatchError(
                f"Input manifest {input_manifest_id} binds replay_manifest_id {p_info['replay_manifest_id']!r}, not {expected_replay_manifest_id!r}."
            )
        if expected_dataset_version is not None and p_info.get("dataset_version") is not None and int(expected_dataset_version) != int(p_info["dataset_version"]):
            raise SnapshotIdentityMismatchError(
                f"Input manifest {input_manifest_id} binds dataset_version {p_info['dataset_version']}, not {expected_dataset_version}."
            )
        effective_manifest_lag = resolve_effective_manifest_lag(body)
        if (
            expected_fundamental_lag_days is not None
            and effective_manifest_lag is not None
            and int(expected_fundamental_lag_days) != effective_manifest_lag
        ):
            raise SnapshotIdentityMismatchError(
                f"Input manifest {input_manifest_id} binds fundamental_lag_days={effective_manifest_lag}, "
                f"not {expected_fundamental_lag_days}."
            )

        out: dict[str, Any] = {
            "input_manifest_id": input_manifest_id,
            "manifest": body,
            "calendar_context": calendar_context,
            "primary_result": None,
            "split_adjusted_close": None,
            "fundamental_series": {},
            "calendar_df": None,
        }
        if p_info.get("snapshot_sha256") and p_info.get("replay_manifest_id"):
            out["primary_result"] = self.get_ohlcv(
                p_info["canonical_symbol"],
                interval=p_info.get("interval", "1D"),
                adjustment=expected_adjustment or p_info.get("requested_adjustment") or p_info.get("adjustment", "dividends"),
                session_type=p_info.get("session_type", "regular"),
                start_date=p_info.get("start_date"),
                end_date=p_info.get("end_date"),
                cache_only=True,
                snapshot_sha256=p_info["snapshot_sha256"],
                replay_manifest_id=p_info["replay_manifest_id"],
                allow_partial_history=True,
            )
        s_info = body.get("split_adjusted_ohlcv") or {}
        if s_info.get("snapshot_sha256") and s_info.get("replay_manifest_id"):
            sp_res = self.get_ohlcv(
                s_info["canonical_symbol"],
                interval=s_info.get("interval", "1D"),
                adjustment="splits",
                session_type=s_info.get("session_type", "regular"),
                start_date=s_info.get("start_date"),
                end_date=s_info.get("end_date"),
                cache_only=True,
                snapshot_sha256=s_info["snapshot_sha256"],
                replay_manifest_id=s_info["replay_manifest_id"],
                allow_partial_history=True,
            )
            out["split_adjusted_close"] = sp_res.df["Close"].copy()

        f_map = body.get("fundamentals") or {}
        for _key, finfo in f_map.items():
            if not finfo or not finfo.get("snapshot_sha256"):
                continue
            df_f, verified_fmeta = self.get_or_fetch_fundamental(
                finfo["canonical_symbol"],
                finfo["fund_id"],
                period=finfo["period"],
                fundamental_lag_days=int(finfo.get("fundamental_lag_days", effective_manifest_lag if effective_manifest_lag is not None else 45)),
                cache_only=True,
                pinned_snapshot_sha256=finfo["snapshot_sha256"],
            )
            if finfo.get("statement_currency") != verified_fmeta.get("statement_currency"):
                raise SnapshotIdentityMismatchError("Input manifest statement currency differs from immutable snapshot metadata")
            out["fundamental_series"][finfo["fund_id"]] = df_f

        cal_src = calendar_context or body
        cal_parts = cal_src.get("calendar") or []
        if cal_parts:
            cw_s = cal_src.get("calendar_window_start_utc")
            cw_e = cal_src.get("calendar_window_end_utc")
            dt_s = (
                _parse_strict_iso_bound(cw_s, is_end=False)
                if cw_s
                else (
                    _parse_strict_iso_bound(p_info["start_date"], is_end=False) - pd.Timedelta(days=60)
                    if p_info.get("start_date")
                    else None
                )
            )
            dt_e = (
                _parse_strict_iso_bound(cw_e, is_end=True)
                if cw_e
                else (
                    _parse_strict_iso_bound(p_info["end_date"], is_end=True) + pd.Timedelta(days=45)
                    if p_info.get("end_date")
                    else None
                )
            )
            active_parts = [
                cinfo
                for cinfo in cal_parts
                if cinfo
                and cinfo.get("snapshot_sha256")
                and (dt_s is None or dt_e is None or dt_s.year <= int(cinfo["year"]) <= dt_e.year)
            ]
            c_dfs: list[pd.DataFrame] = []
            for cinfo in active_parts:
                df_c, _ = self.get_or_fetch_economic_calendar(
                    countries=tuple(cinfo.get("countries") or ("US",)),
                    start_utc=f"{int(cinfo['year'])}-01-01T00:00:00Z",
                    end_utc=f"{int(cinfo['year'])}-12-31T23:59:59.999999999Z",
                    min_importance=str(cinfo.get("min_importance", "medium")),
                    cache_only=True,
                    pinned_year_snapshots={int(cinfo["year"]): cinfo["snapshot_sha256"]},
                )
                if not df_c.empty:
                    c_dfs.append(df_c)
            if c_dfs:
                comb = pd.concat(c_dfs, ignore_index=True)
                comb["event_ts_utc"] = pd.to_datetime(comb["event_ts_utc"], utc=True).dt.as_unit("ns")
                comb = comb.sort_values(["timestamp", "event_id"], kind="mergesort").drop_duplicates(subset=["event_id"], keep="last")
                # Slice strictly to the recorded calendar window so replay matches initial run event_count bit-for-bit!
                if dt_s is not None and dt_e is not None:
                    comb = comb[(comb["event_ts_utc"] >= dt_s) & (comb["event_ts_utc"] <= dt_e)]
                out["calendar_df"] = comb.reset_index(drop=True)
            else:
                from tv_provider import _empty_economic_calendar_df
                out["calendar_df"] = _empty_economic_calendar_df()

        return out

    # ── Phase 1 Reference Registration Coordination Contract (C-04.4) ──

    def register_snapshot_reference(
        self,
        *,
        snapshot_sha256: str,
        replay_manifest_id: str,
        register_fn: Callable[[str, str], Any] | None = None,
        register_with_meta_fn: Callable[[str, str, dict[str, Any]], Any] | None = None,
        logical_key: dict[str, str] | None = None,
        expected_dataset_version: int | None = None,
        extra_refs: Sequence[dict[str, Any]] | None = None,
        input_manifest_id: str | None = None,
        fitted_transforms_summary: dict[str, Any] | None = None,
        source_input_manifest_id: str | None = None,
        expected_composites: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Atomically validates and registers a durable snapshot+manifest reference against GC races.

        Locking contract (deadlock-free):
          - Acquires ONLY Level 2 ``_snapshots_gc.lock (LOCK_SH)`` (never acquires Level 1 per-key locks).
          - Verifies directory containment, manifest integrity & identity, logical key, dataset version,
            content SHA-256 & Parquet schema.
          - Refreshes ``mtime`` on both artifacts (best-effort) before invoking callback
            so a concurrent GC waiting for ``LOCK_EX`` observes the newly registered reference.
          - If ``register_with_meta_fn`` is provided, passes ``(sha, mid, verified_meta)`` so callers
            can commit runs + snapshot_refs + logical_key_json + dataset_version in ONE atomic transaction.
          - Retains ``register_fn(sha, mid)`` for full Phase 1 backward compatibility.
        """
        if register_fn is None and register_with_meta_fn is None:
            raise ValueError("Must supply register_fn or register_with_meta_fn")
        if not _is_sha64(snapshot_sha256):
            raise CacheCorruptionError(f"Invalid snapshot_sha256: {snapshot_sha256!r}")
        if not _is_sha64(replay_manifest_id):
            raise CacheCorruptionError(f"Invalid replay_manifest_id: {replay_manifest_id!r}")
        if expected_dataset_version is not None:
            if not _is_int(expected_dataset_version) or int(expected_dataset_version) < 1:
                raise SnapshotIdentityMismatchError(
                    f"Invalid expected_dataset_version: {expected_dataset_version!r}"
                )
        self._ensure_safe_dir(self.cache_root / "snapshots")
        self._ensure_safe_dir(self.snapshots_dir)
        self._ensure_safe_dir(self.manifests_dir)

        gc_fh = self._open_gc_lock(fcntl.LOCK_SH)
        try:
            body = self._read_and_validate_manifest(replay_manifest_id)
            if body["content_sha256"] != snapshot_sha256:
                raise SnapshotIdentityMismatchError(
                    f"Manifest {replay_manifest_id} binds content {body['content_sha256']}, not {snapshot_sha256}"
                )
            if logical_key is not None and body["logical_key"] != logical_key:
                raise SnapshotIdentityMismatchError(
                    f"Manifest logical_key {body['logical_key']} != requested {logical_key}"
                )
            if expected_dataset_version is not None and int(body["dataset_version"]) != int(expected_dataset_version):
                raise SnapshotIdentityMismatchError(
                    f"Manifest dataset_version {body['dataset_version']} != expected {expected_dataset_version}"
                )
            self._read_and_validate_snapshot(
                snapshot_sha256,
                expected_row_count=body["row_count"],
                expected_first_utc=body["first_bar_utc"],
                expected_last_utc=body["last_finalized_bar_utc"],
                quarantine_on_corrupt=False,
            )
            now_ts = self._now_utc().timestamp()
            touch_paths: list[Path] = [
                self.snapshots_dir / f"{snapshot_sha256}.parquet",
                self.manifests_dir / f"{replay_manifest_id}.json",
            ]
            # Phase 4 (P1-1): validate ALL secondary snapshots & input_manifest under LOCK_SH before SQLite commit!
            input_bodies = {}
            for m in (input_manifest_id, source_input_manifest_id):
                if m is not None and not _is_sha64(m):
                    raise CacheCorruptionError(f"Invalid input_manifest_id: {m!r}")
            for mid in dict.fromkeys(m for m in (input_manifest_id, source_input_manifest_id) if m is not None):
                self._ensure_safe_dir(self.input_manifests_dir)
                im_fp = self._ensure_safe_file(self.input_manifests_dir / f"{mid}.json")
                if not im_fp.is_file():
                    raise SnapshotNotFoundError(f"Input manifest missing on disk: {mid}")
                env = json.loads(im_fp.read_text(encoding="utf-8"))
                if not isinstance(env, dict) or env.get("input_manifest_id") != mid:
                    raise CacheCorruptionError(f"Input manifest envelope mismatch for {mid}")
                im_body = env.get("body")
                if not isinstance(im_body, dict) or _sha256_json(im_body) != mid:
                    raise CacheCorruptionError(f"Input manifest digest mismatch for {mid}")
                self._validate_input_manifest_graph(im_body, extra_refs if mid == input_manifest_id else None)
                input_bodies[mid] = im_body
                if im_body["primary_ohlcv"]["snapshot_sha256"] != snapshot_sha256 or im_body["primary_ohlcv"]["replay_manifest_id"] != replay_manifest_id:
                    raise SnapshotIdentityMismatchError("Input manifest primary contradicts persisted snapshot")
                if mid == input_manifest_id and expected_composites is not None:
                    for field, value in expected_composites.items():
                        if im_body.get(field) != value:
                            raise SnapshotIdentityMismatchError(f"Persisted {field} contradicts input manifest")
                if mid == input_manifest_id and fitted_transforms_summary is not None and im_body.get("fitted_transforms_summary") != fitted_transforms_summary:
                    raise SnapshotIdentityMismatchError("Input manifest fitted transforms contradict the result being persisted")
                touch_paths.append(im_fp)

            if input_manifest_id and source_input_manifest_id:
                source_refs = {(ref["kind"], ref["role"]): ref for ref in input_bodies[source_input_manifest_id]["snapshot_refs"]}
                result_body = input_bodies[input_manifest_id]
                result_refs = {(ref["kind"], ref["role"]): ref for ref in result_body["snapshot_refs"]}
                feature_set = result_body.get("requested_feature_set")
                if isinstance(feature_set, str) and feature_set in {"macro", "full_quant"}:
                    primary = result_body["primary_ohlcv"]
                    start = (
                        _parse_strict_iso_bound(result_body["calendar_window_start_utc"], is_end=False)
                        if result_body.get("calendar_window_start_utc")
                        else _parse_strict_iso_bound(primary["start_date"], is_end=False) - pd.Timedelta(days=60)
                    )
                    end = (
                        _parse_strict_iso_bound(result_body["calendar_window_end_utc"], is_end=True)
                        if result_body.get("calendar_window_end_utc")
                        else _parse_strict_iso_bound(primary["end_date"], is_end=True) + pd.Timedelta(days=45)
                    )
                    for key, ref in source_refs.items():
                        required = (ref["kind"] == "calendar" and start.year <= int(ref["interval"]) <= end.year
                                    or feature_set == "full_quant" and ref["kind"] in {"fundamentals", "ohlcv_splits"})
                        if required and key not in result_refs:
                            raise SnapshotIdentityMismatchError("Result omits a required dependency from its source input manifest")
                for ref in result_refs.values():
                    source_ref = source_refs.get((ref["kind"], ref["role"]))
                    if source_ref is None or any(ref.get(field) != source_ref.get(field) for field in ("snapshot_sha256", "replay_manifest_id")):
                        raise SnapshotIdentityMismatchError("Result input dependency contradicts the source input manifest")

            if extra_refs is not None:
                if not isinstance(extra_refs, (list, tuple)) or any(not isinstance(er, dict) for er in extra_refs):
                    raise SnapshotIdentityMismatchError("extra_refs must be a list or tuple of dict entries")
                if input_manifest_id is None and len(extra_refs) > 0:
                    raise SnapshotIdentityMismatchError(
                        "Cannot register extraneous snapshot extra_refs without a verified input_manifest_id"
                    )
            for er in (extra_refs or ()):
                raw_ekind = er.get("kind")
                if not isinstance(raw_ekind, str) or raw_ekind.strip() not in {"ohlcv", "ohlcv_splits", "fundamentals", "calendar"}:
                    raise SnapshotIdentityMismatchError(f"Unsupported snapshot_ref kind: {raw_ekind!r}")
                ekind = raw_ekind.strip()
                esha = er.get("snapshot_sha256")
                if ekind == "ohlcv":
                    if er.get("snapshot_sha256") != snapshot_sha256 or er.get("replay_manifest_id") != replay_manifest_id:
                        raise SnapshotIdentityMismatchError("snapshot_refs ohlcv entry contradicts primary snapshot")
                    continue
                if not _is_sha64(esha):
                    raise CacheCorruptionError(f"Invalid {ekind} snapshot_sha256: {esha!r}")
                if ekind == "ohlcv_splits":
                    emid = er.get("replay_manifest_id")
                    if emid is not None:
                        if not _is_sha64(emid):
                            raise CacheCorruptionError(f"Invalid ohlcv_splits replay_manifest_id: {emid!r}")
                        sp_body = self._read_and_validate_manifest(emid)
                        if sp_body["content_sha256"] != esha:
                            raise SnapshotIdentityMismatchError(
                                f"Split manifest {emid} binds content {sp_body['content_sha256']}, not {esha}"
                            )
                        self._read_and_validate_snapshot(
                            esha,
                            expected_row_count=sp_body["row_count"],
                            expected_first_utc=sp_body["first_bar_utc"],
                            expected_last_utc=sp_body["last_finalized_bar_utc"],
                            quarantine_on_corrupt=False,
                        )
                        touch_paths.append(self.manifests_dir / f"{emid}.json")
                    else:
                        sp_fp = self._ensure_safe_file(self.snapshots_dir / f"{esha}.parquet")
                        if not sp_fp.is_file():
                            raise SnapshotNotFoundError(f"Split OHLCV snapshot missing: {sp_fp}")
                        if _sha256_file(sp_fp) != esha:
                            raise CacheCorruptionError(f"Split OHLCV snapshot SHA mismatch: {sp_fp}")
                    touch_paths.append(self.snapshots_dir / f"{esha}.parquet")
                elif ekind == "fundamentals":
                    self._ensure_safe_dir(self.fundamentals_snapshots_dir)
                    f_fp = self._ensure_safe_file(self.fundamentals_snapshots_dir / f"{esha}.parquet")
                    if not f_fp.is_file():
                        raise SnapshotNotFoundError(f"Fundamental snapshot missing: {f_fp}")
                    if _sha256_file(f_fp) != esha:
                        raise CacheCorruptionError(f"Fundamental snapshot SHA mismatch: {f_fp}")
                    touch_paths.append(f_fp)
                else:  # calendar
                    self._ensure_safe_dir(self.calendar_snapshots_dir)
                    c_fp = self._ensure_safe_file(self.calendar_snapshots_dir / f"{esha}.parquet")
                    if not c_fp.is_file():
                        raise SnapshotNotFoundError(f"Calendar snapshot missing: {c_fp}")
                    if _sha256_file(c_fp) != esha:
                        raise CacheCorruptionError(f"Calendar snapshot SHA mismatch: {c_fp}")
                    touch_paths.append(c_fp)

            for fp in touch_paths:
                try:
                    os.utime(fp, (now_ts, now_ts))
                except OSError:
                    pass
            verified_meta: dict[str, Any] = {
                "snapshot_sha256": snapshot_sha256,
                "replay_manifest_id": replay_manifest_id,
                "dataset_version": int(body["dataset_version"]),
                "logical_key": dict(body["logical_key"]),
                "effective_adjustment": body.get("effective_adjustment"),
                "effective_session_type": body.get("effective_session_type"),
                "session_verification_status": body.get("session_verification_status"),
            }
            if register_with_meta_fn is not None:
                reg_result = register_with_meta_fn(snapshot_sha256, replay_manifest_id, verified_meta)
            else:
                assert register_fn is not None
                reg_result = register_fn(snapshot_sha256, replay_manifest_id)
            return {
                "status": "registered",
                "snapshot_sha256": snapshot_sha256,
                "replay_manifest_id": replay_manifest_id,
                "dataset_version": int(body["dataset_version"]),
                "logical_key": dict(body["logical_key"]),
                "register_result": reg_result,
            }
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()

    # ── Coordinated Cross-Process Safe Garbage Collection (H-08, C-04) ──

    def prune_unreferenced_snapshots(
        self,
        ref_provider: SnapshotReferenceProvider | None,
        *,
        keep_latest_per_key: int = 2,
        max_age_days: float = 90.0,
        dry_run: bool = False,
        _on_before_gc_lock: Callable[[], None] | None = None,
        _on_after_gc_lock: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        """Reference-aware GC holding Level 2 ``_snapshots_gc.lock (LOCK_EX)`` (deadlock-free).

        NEVER acquires Level 1 per-key locks. Aborts safely on unsafe symlinked/escaping dirs,
        missing/failing reference registry, unreadable metadata, or unreadable manifest.
        Uses bidirectional fixed-point closure across content SHA-256 <-> acquisition manifests.
        """
        if not _is_int(keep_latest_per_key) or keep_latest_per_key < 0:
            raise ValueError(f"keep_latest_per_key must be non-negative int, got {keep_latest_per_key!r}")
        keep_n = int(keep_latest_per_key)

        if ref_provider is None:
            return {"status": "aborted_no_reference_registry", "deleted": [], "deleted_manifests": [], "preserved_reason": "ref_provider is None"}

        # C-04.3: Validate ALL cache directory hierarchies BEFORE opening locks, enumerating, or deleting!
        try:
            self._ensure_safe_dir(self.locks_dir)
            self._ensure_safe_dir(self.meta_dir)
            self._ensure_safe_dir(self.cache_root / "snapshots")
            self._ensure_safe_dir(self.snapshots_dir)
            self._ensure_safe_dir(self.manifests_dir)
            self._ensure_safe_dir(self.fundamentals_meta_dir)
            self._ensure_safe_dir(self.fundamentals_snapshots_dir)
            self._ensure_safe_dir(self.calendar_meta_dir)
            self._ensure_safe_dir(self.calendar_snapshots_dir)
            self._ensure_safe_dir(self.input_manifests_dir)
            self._ensure_safe_dir(self.corrupt_dir)
            if _on_before_gc_lock is not None:
                _on_before_gc_lock()
            gc_fh = self._open_gc_lock(fcntl.LOCK_EX)
            if _on_after_gc_lock is not None:
                _on_after_gc_lock()
        except CacheCorruptionError as exc:
            return {
                "status": "aborted_unsafe_cache_directory",
                "deleted": [],
                "deleted_manifests": [],
                "error": redact_secrets(str(exc)),
            }

        try:
            # Re-verify containment after acquiring LOCK_EX
            try:
                self._ensure_safe_dir(self.meta_dir)
                self._ensure_safe_dir(self.cache_root / "snapshots")
                self._ensure_safe_dir(self.snapshots_dir)
                self._ensure_safe_dir(self.manifests_dir)
            except CacheCorruptionError as exc:
                return {
                    "status": "aborted_unsafe_cache_directory",
                    "deleted": [],
                    "deleted_manifests": [],
                    "error": redact_secrets(str(exc)),
                }

            try:
                raw_refs = ref_provider.get_referenced_snapshot_shas("ohlcv")
                pinned_raw = _validate_reference_registry_response(raw_refs)
                raw_splits_refs = ref_provider.get_referenced_snapshot_shas("ohlcv_splits")
                pinned_splits_raw = _validate_reference_registry_response(raw_splits_refs)
                raw_fund_refs = ref_provider.get_referenced_snapshot_shas("fundamentals")
                pinned_fund_raw = _validate_reference_registry_response(raw_fund_refs)
                raw_cal_refs = ref_provider.get_referenced_snapshot_shas("calendar")
                pinned_cal_raw = _validate_reference_registry_response(raw_cal_refs)
                raw_im_refs = ref_provider.get_referenced_snapshot_shas("input_manifest")
                pinned_im_raw = _validate_reference_registry_response(raw_im_refs)
            except _InvalidReferenceRegistryError as exc:
                return {
                    "status": "aborted_reference_registry_invalid",
                    "deleted": [],
                    "deleted_manifests": [],
                    "error": redact_secrets(str(exc)),
                }
            except Exception as exc:
                return {
                    "status": "aborted_reference_registry_error",
                    "deleted": [],
                    "deleted_manifests": [],
                    "error": redact_secrets(f"{type(exc).__name__}: {exc}"),
                }

            protected_snaps: set[str] = set(pinned_raw) | set(pinned_splits_raw)
            protected_manifests: set[str] = set(pinned_raw) | set(pinned_splits_raw)
            protected_fund_snaps: set[str] = set(pinned_fund_raw)
            protected_cal_snaps: set[str] = set(pinned_cal_raw)
            protected_input_manifests: set[str] = set(pinned_im_raw)
            manifest_bodies: dict[str, dict[str, Any]] = {}

            # Defensively close protected input_manifests -> all referenced primary/secondary SHAs
            for mid in list(protected_input_manifests):
                im_fp = self.input_manifests_dir / f"{mid}.json"
                try:
                    self._ensure_safe_file(im_fp)
                    if not im_fp.is_file():
                        raise SnapshotNotFoundError(f"Protected input manifest missing: {mid}")
                    env = json.loads(im_fp.read_text(encoding="utf-8"))
                    im_body = env.get("body") if isinstance(env, dict) else None
                    if not isinstance(im_body, dict) or env.get("input_manifest_id") != mid or _sha256_json(im_body) != mid:
                        return {
                            "status": "aborted_unreadable_manifest",
                            "deleted": [],
                            "deleted_manifests": [],
                            "manifest_file": im_fp.name,
                        }
                    self._validate_input_manifest_graph(im_body)
                    for key_name in ("primary_ohlcv", "split_adjusted_ohlcv"):
                        sec = im_body.get(key_name) or {}
                        if _is_sha64(sec.get("snapshot_sha256")):
                            protected_snaps.add(sec["snapshot_sha256"])
                        if _is_sha64(sec.get("replay_manifest_id")):
                            protected_manifests.add(sec["replay_manifest_id"])
                    for fmeta in (im_body.get("fundamentals") or {}).values():
                        if isinstance(fmeta, dict) and _is_sha64(fmeta.get("snapshot_sha256")):
                            protected_fund_snaps.add(fmeta["snapshot_sha256"])
                    for cmeta in (im_body.get("calendar") or []):
                        if isinstance(cmeta, dict) and _is_sha64(cmeta.get("snapshot_sha256")):
                            protected_cal_snaps.add(cmeta["snapshot_sha256"])
                except Exception:
                    return {
                        "status": "aborted_unreadable_manifest",
                        "deleted": [],
                        "deleted_manifests": [],
                        "manifest_file": im_fp.name,
                    }

            if self.snapshots_dir.exists():
                for sf in self.snapshots_dir.glob("*.parquet"):
                    if sf.is_symlink() or sf.is_dir():
                        return {"status": "aborted_unsafe_snapshot_entry", "deleted": [], "deleted_manifests": [], "snapshot_file": sf.name}
                    if not _is_sha64(sf.stem):
                        return {"status": "aborted_unsafe_snapshot_entry", "deleted": [], "deleted_manifests": [], "snapshot_file": sf.name}

            if self.manifests_dir.exists():
                for mf in self.manifests_dir.glob("*.json"):
                    if mf.is_symlink() or mf.is_dir():
                        return {"status": "aborted_unsafe_manifest_entry", "deleted": [], "deleted_manifests": [], "manifest_file": mf.name}
                    mid = mf.stem
                    try:
                        manifest_bodies[mid] = self._read_and_validate_manifest(mid)
                    except Exception:
                        return {"status": "aborted_unreadable_manifest", "deleted": [], "deleted_manifests": [], "manifest_file": mf.name}

            if self.meta_dir.exists():
                for mf in self.meta_dir.glob("*.meta.json"):
                    if mf.is_symlink() or mf.is_dir():
                        return {"status": "aborted_unsafe_meta_entry", "deleted": [], "deleted_manifests": [], "meta_file": mf.name}
                    try:
                        meta = json.loads(mf.read_text(encoding="utf-8"))
                        if not isinstance(meta, dict):
                            raise ValueError("meta root not dict")
                    except Exception:
                        return {"status": "aborted_unreadable_meta", "deleted": [], "deleted_manifests": [], "meta_file": mf.name}
                    # R-03.2: Strictly validate full pointer schema & instrument metadata BEFORE any deletion
                    # (never quarantines or rewrites pointer metadata during GC!)
                    lkey = meta.get("logical_key")
                    if not _is_valid_logical_key(lkey):
                        return {
                            "status": "aborted_invalid_meta",
                            "deleted": [],
                            "deleted_manifests": [],
                            "meta_file": mf.name,
                            "error": "invalid or missing logical_key",
                        }
                    try:
                        self._validate_meta(meta, lkey)
                    except Exception as exc:
                        return {
                            "status": "aborted_invalid_meta",
                            "deleted": [],
                            "deleted_manifests": [],
                            "meta_file": mf.name,
                            "error": redact_secrets(str(exc)),
                        }

                    # Cross-verify active manifest & snapshot relationship
                    active_mid = meta["active_manifest_id"]
                    active_sha = meta["active_snapshot_sha256"]
                    act_body = manifest_bodies.get(active_mid)
                    act_snap_path = self.snapshots_dir / f"{active_sha}.parquet"
                    if (
                        act_body is None
                        or act_body["content_sha256"] != active_sha
                        or act_body["logical_key"] != lkey
                        or act_body["dataset_version"] != meta["dataset_version"]
                        or act_body["row_count"] != meta["row_count"]
                        or act_body["first_bar_utc"] != meta["first_bar_utc"]
                        or act_body["last_finalized_bar_utc"] != meta["last_finalized_bar_utc"]
                        or act_snap_path.is_symlink()
                        or not act_snap_path.is_file()
                    ):
                        return {
                            "status": "aborted_invalid_meta_relationship",
                            "deleted": [],
                            "deleted_manifests": [],
                            "meta_file": mf.name,
                            "error": "active manifest/snapshot ownership or integrity mismatch",
                        }

                    # Cross-verify truncated generation relationship when in truncated state
                    if meta.get("revision_status") == "full_refresh_depth_truncated":
                        trunc_mid = meta["truncated_manifest_id"]
                        trunc_sha = meta["truncated_snapshot_sha256"]
                        tr_body = manifest_bodies.get(trunc_mid)
                        tr_snap_path = self.snapshots_dir / f"{trunc_sha}.parquet"
                        tr_ver = meta.get("truncated_dataset_version")
                        if (
                            tr_body is None
                            or tr_body["content_sha256"] != trunc_sha
                            or tr_body["logical_key"] != lkey
                            or (tr_ver is not None and tr_body["dataset_version"] != tr_ver)
                            or tr_snap_path.is_symlink()
                            or not tr_snap_path.is_file()
                        ):
                            return {
                                "status": "aborted_invalid_meta_relationship",
                                "deleted": [],
                                "deleted_manifests": [],
                                "meta_file": mf.name,
                                "error": "truncated manifest/snapshot ownership or integrity mismatch",
                            }

                    # Verify prior_unrevised_manifest_id if still physically present on disk
                    prior_mid = meta.get("prior_unrevised_manifest_id")
                    prior_sha = meta.get("prior_unrevised_snapshot_sha256")
                    if prior_mid is not None and prior_mid in manifest_bodies:
                        pb = manifest_bodies[prior_mid]
                        if pb["logical_key"] != lkey or (prior_sha is not None and pb["content_sha256"] != prior_sha):
                            return {
                                "status": "aborted_invalid_meta_relationship",
                                "deleted": [],
                                "deleted_manifests": [],
                                "meta_file": mf.name,
                                "error": "prior_unrevised manifest relationship mismatch",
                            }

                    for sk in ("active_snapshot_sha256", "prior_unrevised_snapshot_sha256", "truncated_snapshot_sha256"):
                        if _is_sha64(meta.get(sk)):
                            protected_snaps.add(meta[sk])
                    for mk in ("active_manifest_id", "prior_unrevised_manifest_id", "truncated_manifest_id"):
                        if _is_sha64(meta.get(mk)):
                            protected_manifests.add(meta[mk])
                    prevs = meta.get("previous_snapshots") or []
                    # Verify any still-present historical manifest matches its pointer entry
                    # (do NOT require already-pruned historical files to exist on disk!)
                    for idx_p, p in enumerate(prevs):
                        p_mid = p.get("manifest_id")
                        if p_mid is not None and p_mid in manifest_bodies:
                            pm_body = manifest_bodies[p_mid]
                            if pm_body["logical_key"] != lkey or pm_body["content_sha256"] != p["snapshot_sha256"]:
                                return {
                                    "status": "aborted_invalid_meta_relationship",
                                    "deleted": [],
                                    "deleted_manifests": [],
                                    "meta_file": mf.name,
                                    "error": f"previous_snapshots[{idx_p}] manifest relationship mismatch",
                                }
                    # C-04.1: Fix prevs[-0:] bug! keep_n == 0 retains ZERO previous snapshots via retention policy.
                    kept_prevs = prevs[-keep_n:] if keep_n > 0 else []
                    for p in kept_prevs:
                        if isinstance(p, dict):
                            if _is_sha64(p.get("snapshot_sha256")):
                                protected_snaps.add(p["snapshot_sha256"])
                            if _is_sha64(p.get("manifest_id")):
                                protected_manifests.add(p["manifest_id"])

            # C-04.2: Bidirectional fixed-point closure (manifest <-> content_sha256).
            # Conservatively retains all manifests claiming a protected content-only SHA so replay stays valid!
            changed = True
            while changed:
                changed = False
                for mid, body in manifest_bodies.items():
                    csha = body["content_sha256"]
                    if mid in protected_manifests and csha not in protected_snaps:
                        protected_snaps.add(csha)
                        changed = True
                    if csha in protected_snaps and mid not in protected_manifests:
                        protected_manifests.add(mid)
                        changed = True

            # Phase 4: Protect active pointer + keep_latest_per_key history & DB-referenced fundamentals/calendar/input_manifests!
            def _protect_aux_meta_dir(meta_dir_p: Path, target_set: set[str]) -> str | None:
                if not meta_dir_p.exists():
                    return None
                for mf in meta_dir_p.glob("*.meta.json"):
                    if mf.is_symlink() or not mf.is_file():
                        return mf.name
                    try:
                        mobj, _ = self._read_aux_pointer(mf)
                        target_set.add(mobj["snapshot_sha256"])
                        prevs = mobj["previous_snapshots"]
                        kept = prevs[-keep_n:] if keep_n > 0 else []
                        for p in kept:
                            psha = p.get("snapshot_sha256") if isinstance(p, dict) else p
                            if _is_sha64(psha):
                                target_set.add(str(psha))
                    except Exception:
                        return mf.name
                return None

            bad_fm = _protect_aux_meta_dir(self.fundamentals_meta_dir, protected_fund_snaps)
            if bad_fm is not None:
                return {"status": "aborted_unreadable_meta", "deleted": [], "deleted_manifests": [], "meta_file": bad_fm}
            bad_cm = _protect_aux_meta_dir(self.calendar_meta_dir, protected_cal_snaps)
            if bad_cm is not None:
                return {"status": "aborted_unreadable_meta", "deleted": [], "deleted_manifests": [], "meta_file": bad_cm}
            now_ts = self._now_utc().timestamp()
            min_age_sec = max(0.0, float(max_age_days)) * 86400.0
            deleted_snaps: list[str] = []
            deleted_manifests: list[str] = []
            preserved_count = 0

            if self.snapshots_dir.exists():
                for sf in self.snapshots_dir.glob("*.parquet"):
                    if sf.is_symlink() or sf.is_dir():
                        return {"status": "aborted_unsafe_snapshot_entry", "deleted": [], "deleted_manifests": [], "snapshot_file": sf.name}
                    if not _is_sha64(sf.stem):
                        return {"status": "aborted_unsafe_snapshot_entry", "deleted": [], "deleted_manifests": [], "snapshot_file": sf.name}

            if self.manifests_dir.exists():
                for fp in sorted(self.manifests_dir.glob("*.json")):
                    if fp.is_symlink() or fp.is_dir():
                        continue
                    mid = fp.stem
                    if mid in protected_manifests:
                        continue
                    if (now_ts - fp.stat().st_mtime) < min_age_sec:
                        continue
                    if not dry_run:
                        fp.unlink(missing_ok=True)
                    deleted_manifests.append(mid)
                if deleted_manifests and not dry_run:
                    _fsync_dir(self.manifests_dir)

            if self.snapshots_dir.exists():
                for fp in sorted(self.snapshots_dir.glob("*.parquet")):
                    if fp.is_symlink() or fp.is_dir():
                        continue
                    sha = fp.stem
                    if sha in protected_snaps:
                        preserved_count += 1
                        continue
                    if (now_ts - fp.stat().st_mtime) < min_age_sec:
                        preserved_count += 1
                        continue
                    if not dry_run:
                        fp.unlink(missing_ok=True)
                    deleted_snaps.append(sha)
                if deleted_snaps and not dry_run:
                    _fsync_dir(self.snapshots_dir)

            deleted_fundamentals: list[str] = []
            if self.fundamentals_snapshots_dir.exists():
                for fp in sorted(self.fundamentals_snapshots_dir.glob("*.parquet")):
                    if fp.is_symlink() or fp.is_dir() or not _is_sha64(fp.stem):
                        continue
                    if fp.stem in protected_fund_snaps or (now_ts - fp.stat().st_mtime) < min_age_sec:
                        preserved_count += 1
                        continue
                    if not dry_run:
                        fp.unlink(missing_ok=True)
                    deleted_fundamentals.append(fp.stem)
                if deleted_fundamentals and not dry_run:
                    _fsync_dir(self.fundamentals_snapshots_dir)

            deleted_calendar: list[str] = []
            if self.calendar_snapshots_dir.exists():
                for fp in sorted(self.calendar_snapshots_dir.glob("*.parquet")):
                    if fp.is_symlink() or fp.is_dir() or not _is_sha64(fp.stem):
                        continue
                    if fp.stem in protected_cal_snaps or (now_ts - fp.stat().st_mtime) < min_age_sec:
                        preserved_count += 1
                        continue
                    if not dry_run:
                        fp.unlink(missing_ok=True)
                    deleted_calendar.append(fp.stem)
                if deleted_calendar and not dry_run:
                    _fsync_dir(self.calendar_snapshots_dir)

            deleted_input_manifests: list[str] = []
            if self.input_manifests_dir.exists():
                for fp in sorted(self.input_manifests_dir.glob("*.json")):
                    if fp.is_symlink() or fp.is_dir() or not _is_sha64(fp.stem):
                        continue
                    if fp.stem in protected_input_manifests or (now_ts - fp.stat().st_mtime) < min_age_sec:
                        preserved_count += 1
                        continue
                    if not dry_run:
                        fp.unlink(missing_ok=True)
                    deleted_input_manifests.append(fp.stem)
                if deleted_input_manifests and not dry_run:
                    _fsync_dir(self.input_manifests_dir)

            return {
                "status": "ok",
                "dry_run": dry_run,
                "deleted": deleted_snaps,
                "deleted_manifests": deleted_manifests,
                "deleted_fundamentals": deleted_fundamentals,
                "deleted_calendar": deleted_calendar,
                "deleted_input_manifests": deleted_input_manifests,
                "preserved_count": preserved_count,
                "protected_refs_count": len(protected_snaps),
                "protected_manifests_count": len(protected_manifests),
                "protected_fundamentals_count": len(protected_fund_snaps),
                "protected_calendar_count": len(protected_cal_snaps),
                "protected_input_manifests_count": len(protected_input_manifests),
            }
        finally:
            fcntl.flock(gc_fh.fileno(), fcntl.LOCK_UN)
            gc_fh.close()
