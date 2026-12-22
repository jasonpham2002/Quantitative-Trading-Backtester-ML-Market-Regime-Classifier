"""Immutable content-addressed Parquet cache, corporate-action refresh & CoverageReport (Phase 1B).

Storage layout (under injectable ``cache_root`` — zero filesystem writes at import time):
  <cache_root>/
    snapshots/ohlcv/<content_sha256>.parquet   # write-once immutable Parquet artifacts
    ohlcv/<slug>__<hash16>[__cN].meta.json     # logical-key-verified v3 pointer metadata
    locks/<slug>__<hash16>.lock                # per-key cross-process fcntl.flock lock
    .corrupt/                                  # quarantined corrupt files (never silently deleted)

Invariants:
  - Native Pandas + PyArrow only (zero Polars).
  - Persists ONLY finalized rows (``is_finalized == True``).
  - Full logical key equality checked on every read and write; truncated-hash collisions resolved
    via deterministic ``__c1``, ``__c2`` suffix probing.
  - Complete Section 9.1 corporate-action refresh protocol (all 10 edge cases including 50k -> 15k
    depth-shrinkage protection keeping the original snapshot intact).
  - Exhaustive Section 9.2 ``CoverageReport`` with exact 8 ``PaginationStop`` literals + ``None``
    and strict ``REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED`` precedence.
  - Reference-aware snapshot GC preserving ALL snapshots whenever reference registry is absent/unavailable.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import time
from typing import Any, Callable, Protocol

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from market_calendar import MarketCalendar, get_market_calendar
from tv_provider import (
    HistoricalFetchResult,
    ProviderError,
    TradingViewProvider,
    VALID_PAGINATION_STOPS,
    normalize_adjustment,
    normalize_interval,
    normalize_session,
    redact_secrets,
)
from tv_symbols import InstrumentIdentity, validate_symbol_input

UTC = dt.timezone.utc
CACHE_SCHEMA_VERSION = 3
PROVIDER_REVISION = "tradingview-rs@5794fe4a"
OVERLAP_BARS_DEFAULT = 20
VOLUME_RATIO_REVISION_TOL = 0.01  # > 1% relative volume change triggers revision check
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
_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9_-]+")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class CacheError(RuntimeError):
    """Base cache error."""


class CacheCorruptionError(CacheError):
    """Raised when a cached artifact is corrupt and refetch is disabled or impossible."""


class SnapshotNotFoundError(CacheError):
    """Raised when an explicitly requested immutable snapshot cannot be located or verified."""


class SnapshotReferenceProvider(Protocol):
    """Interface for Phase 2 SQLite ``snapshot_refs`` integration."""

    def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
        ...


# ─────────────────────────────────────────────────────────────────────────────
# CoverageReport & DataProvenance (§9.2, §18)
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
    effective_session_type: str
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
    fetched_at_utc: str
    coverage_report: dict[str, Any]
    warnings: list[str] = field(default_factory=list)
    instrument: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CacheResult:
    df: pd.DataFrame
    coverage: CoverageReport
    provenance: DataProvenance
    provisional_df: pd.DataFrame | None = None


def evaluate_coverage(
    df: pd.DataFrame,
    *,
    calendar: MarketCalendar | None,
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
) -> tuple[CoverageReport, pd.DataFrame, pd.DataFrame | None]:
    """Evaluates ALL simultaneous Section 9.2 coverage checks and enforces strict precedence.

    Returns ``(report, finalized_df, provisional_df_or_None)``.
    """
    if pagination_stop is not None and pagination_stop not in VALID_PAGINATION_STOPS:
        raise ValueError(
            f"Invalid PaginationStop {pagination_stop!r}; allowed: {sorted(VALID_PAGINATION_STOPS)} + [None]"
        )

    issues: list[CoverageIssue] = []
    provisional_df: pd.DataFrame | None = None
    work_df = df.copy()
    last_bar_status = "finalized"

    # 1. Final-bar completeness check (closes upstream last_bar_complete=None gap)
    if not work_df.empty:
        last_ts = work_df.index[-1]
        if calendar is not None:
            fin_dec = calendar.evaluate_bar_finalization(
                last_ts,
                last_bar_complete_upstream,
                now_utc=now_utc,
                feed_delay_sec=feed_delay_sec,
                provider_hint=provider_hint,
            )
            last_bar_status = fin_dec.status
            if fin_dec.status == "provisional":
                if drop_incomplete_last_bar:
                    provisional_df = work_df.iloc[-1:].copy()
                    work_df = work_df.iloc[:-1].copy()
                    issues.append(CoverageIssue(
                        "PROVISIONAL_FINAL_BAR", "WARN",
                        "Dropped incomplete/provisional latest bar from finalized history.",
                        {"bar_ts_utc": last_ts.isoformat(), "reason": fin_dec.reason},
                    ))
                else:
                    provisional_df = work_df.iloc[-1:].copy()
                    work_df = work_df.iloc[:-1].copy()
                    issues.append(CoverageIssue(
                        "PROVISIONAL_FINAL_BAR", "WARN",
                        "Latest bar is provisional; excluded from finalized snapshot and returned separately.",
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
            {"history_coverage_loss_bars": revision_coverage_loss_bars},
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

    # 5. Pagination transport & depth checks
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
        if requested_start_date:
            win_start = requested_start_date[:10]
        elif actual_dates:
            win_start = actual_dates[0]
        else:
            win_start = None

        latest_fin_sess = calendar.latest_expected_finalized_session(
            now_utc=now_utc, feed_delay_sec=max(0, int(feed_delay_sec or 0))
        )
        if requested_end_date:
            win_end = min(requested_end_date[:10], latest_fin_sess)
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

            # PAGINATION_DEPTH_TRUNCATED
            if pagination_stop in ("bar_limit", "max_pages", "no_more_data") and missing_leading:
                issues.append(CoverageIssue(
                    "PAGINATION_DEPTH_TRUNCATED", "REJECT_OVERRIDABLE",
                    f"Pagination stopped ({pagination_stop}) before requested start ({win_start}).",
                    {"pagination_stop": pagination_stop, "missing_leading_count": len(missing_leading)},
                ))

            # START_COVERAGE_SHORTFALL
            if missing_leading and row_count > 0:
                issues.append(CoverageIssue(
                    "START_COVERAGE_SHORTFALL", "REJECT_OVERRIDABLE",
                    f"Missing {len(missing_leading)} leading expected session(s) starting {missing_leading[0]}.",
                    {"missing_leading_count": len(missing_leading), "first_missing": missing_leading[0]},
                ))

            # END_COVERAGE_SHORTFALL
            if missing_trailing and row_count > 0:
                issues.append(CoverageIssue(
                    "END_COVERAGE_SHORTFALL", "REJECT_OVERRIDABLE",
                    f"Missing {len(missing_trailing)} trailing expected finalized session(s) ending {missing_trailing[-1]}.",
                    {"missing_trailing_count": len(missing_trailing), "last_missing": missing_trailing[-1]},
                ))

            # MISSING_INTERIOR_SESSIONS — strongest applicable rule ALWAYS wins!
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
            if pagination_stop in ("bar_limit", "max_pages", "no_more_data"):
                issues.append(CoverageIssue(
                    "PAGINATION_DEPTH_TRUNCATED", "REJECT_OVERRIDABLE",
                    f"Pagination stopped ({pagination_stop}); start coverage unverified.",
                    {"pagination_stop": pagination_stop},
                ))
    elif pagination_stop in ("bar_limit", "max_pages", "no_more_data"):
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
        actual_sessions_count=row_count,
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
# Logical keys, SHA-256 helpers & Corporate-Action Comparison
# ─────────────────────────────────────────────────────────────────────────────


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _canonical_json_bytes(obj: dict[str, Any]) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _default_key_hash16(logical_key: dict[str, str]) -> str:
    return hashlib.sha256(_canonical_json_bytes(logical_key)).hexdigest()[:16]


def _safe_slug(logical_key: dict[str, str]) -> str:
    raw = f"{logical_key['canonical_symbol']}__{logical_key['interval']}__{logical_key['adjustment']}__{logical_key['session_type']}"
    return _SAFE_SLUG_RE.sub("_", raw).strip("_")


def compare_overlap_for_revision(
    cached_df: pd.DataFrame,
    fresh_df: pd.DataFrame,
    *,
    tick_size: float | None = None,
    overlap_expected: int = OVERLAP_BARS_DEFAULT,
) -> dict[str, Any]:
    """Compares overlapping finalized bars per Section 9.1 corporate-action tolerance rules."""
    shared_idx = cached_df.index.intersection(fresh_df.index).sort_values()
    n_shared = len(shared_idx)
    if n_shared == 0:
        return {"status": "empty_overlap", "shared_bars": 0, "revision_detected": True, "reason": "OVERLAP_EMPTY"}

    # Check if >= 50% of expected overlap window is missing/malformed
    expected_ref = min(overlap_expected, len(cached_df))
    shallow = n_shared < 5
    malformed_half = (expected_ref >= 2) and (n_shared < (expected_ref * 0.5))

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
        finite_mask = np.isfinite(cv) & np.isfinite(fv)
        if not finite_mask.all():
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
        # Changed from zero to non-zero or vice versa counts as diff; both zero is equal
        vol_diffs += int((zero_a ^ zero_b).sum())
        pos = (~zero_a) & (~zero_b)
        if pos.any():
            rel_v = np.abs(a[pos] - b[pos]) / np.maximum(np.abs(a[pos]), np.abs(b[pos]))
            vol_diffs += int((rel_v > VOLUME_RATIO_REVISION_TOL).sum())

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


_DEPTH_ONLY_CODES: frozenset[str] = frozenset(
    {"PAGINATION_DEPTH_TRUNCATED", "START_COVERAGE_SHORTFALL"}
)


def _is_consistent_depth_truncation(
    fin_df: pd.DataFrame,
    cached_df: pd.DataFrame,
    cov: CoverageReport,
    pagination_stop: str | None,
) -> bool:
    """Returns True only when a shorter replacement cleanly hit history depth."""
    return (
        not fin_df.empty
        and len(fin_df) < len(cached_df)
        and not any(i.severity == "REJECT_HARD" for i in cov.issues)
        and pagination_stop not in ("timeout", "connection_closed")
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
) -> bool:
    """Compares logical YYYY-MM-DD start against the bar's calendar session date."""
    if start_date is None:
        return True
    first_sess = (
        cal.utc_to_session_date(first_bar_ts)
        if cal is not None
        else first_bar_ts.strftime("%Y-%m-%d")
    )
    return start_date[:10] < first_sess


# ─────────────────────────────────────────────────────────────────────────────
# MarketDataCache
# ─────────────────────────────────────────────────────────────────────────────


class MarketDataCache:
    """Atomic, cross-process-locked, content-addressed immutable OHLCV Parquet cache."""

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
    def meta_dir(self) -> Path:
        return self.cache_root / "ohlcv"

    @property
    def locks_dir(self) -> Path:
        return self.cache_root / "locks"

    @property
    def corrupt_dir(self) -> Path:
        return self.cache_root / ".corrupt"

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
        root_res = self.cache_root.resolve()
        p_res = path.resolve()
        if not p_res.is_relative_to(root_res):
            raise CacheCorruptionError(f"Cache path {p_res} escapes cache root {root_res}")
        return p_res

    def _lock_path(self, logical_key: dict[str, str]) -> Path:
        p = self.locks_dir / f"{self._base_stem(logical_key)}.lock"
        return self._ensure_within_root(p)

    def _resolve_pointer_path(self, logical_key: dict[str, str], *, for_write: bool) -> tuple[Path, dict[str, Any] | None]:
        """Resolves exact logical-key pointer with deterministic ``__cN`` collision probing."""
        base = self._base_stem(logical_key)
        first_free: Path | None = None
        for idx in range(0, 64):
            suffix = "" if idx == 0 else f"__c{idx}"
            cand = self._ensure_within_root(self.meta_dir / f"{base}{suffix}.meta.json")
            if not cand.exists():
                if first_free is None:
                    first_free = cand
                if not for_write:
                    return cand, None
                continue
            try:
                meta = json.loads(cand.read_text(encoding="utf-8"))
            except Exception:
                # Corrupt pointer JSON handled by caller
                return cand, {"_corrupt_json": True}
            if isinstance(meta, dict) and meta.get("logical_key") == logical_key:
                return cand, meta
            # Different logical_key on same truncated hash -> probe next suffix!
        if first_free is not None:
            return first_free, None
        raise CacheError(f"Exhausted hash collision suffixes for {logical_key}")

    def _quarantine(self, path: Path, reason: str) -> Path | None:
        if not path.exists():
            return None
        self.corrupt_dir.mkdir(parents=True, exist_ok=True)
        safe_reason = _SAFE_SLUG_RE.sub("_", reason)[:40]
        dst = self.corrupt_dir / f"{path.name}.{int(time.time())}.{os.getpid()}.{safe_reason}"
        try:
            shutil.move(str(path), str(dst))
            return dst
        except OSError:
            return None

    def _write_snapshot_atomic(self, finalized_df: pd.DataFrame) -> str:
        """Writes an immutable content-addressed Parquet snapshot and returns its SHA-256."""
        self.snapshots_dir.mkdir(parents=True, exist_ok=True)
        if finalized_df.empty:
            raise CacheError("Refusing to persist empty OHLCV snapshot")
        tbl_df = finalized_df.copy()
        idx_utc = pd.DatetimeIndex(tbl_df.index)
        if idx_utc.tz is None:
            idx_utc = idx_utc.tz_localize("UTC")
        else:
            idx_utc = idx_utc.tz_convert("UTC")
        idx_ns = idx_utc.as_unit("ns")
        table = pa.table(
            {
                "timestamp_utc": pa.array(idx_ns.to_pydatetime(), type=pa.timestamp("ns", tz="UTC")),
                "Open": pa.array(tbl_df["Open"].to_numpy(dtype="float64"), type=pa.float64()),
                "High": pa.array(tbl_df["High"].to_numpy(dtype="float64"), type=pa.float64()),
                "Low": pa.array(tbl_df["Low"].to_numpy(dtype="float64"), type=pa.float64()),
                "Close": pa.array(tbl_df["Close"].to_numpy(dtype="float64"), type=pa.float64()),
                "Volume": pa.array(tbl_df["Volume"].to_numpy(dtype="float64"), type=pa.float64()),
                "is_finalized": pa.array(np.ones(len(tbl_df), dtype=bool), type=pa.bool_()),
            },
            schema=_PARQUET_SCHEMA,
        )
        tmp_path = self.snapshots_dir / f".tmp.{os.getpid()}.{time.monotonic_ns()}.parquet"
        try:
            pq.write_table(table, tmp_path, compression="snappy")
            with tmp_path.open("rb") as fh:
                os.fsync(fh.fileno())
            sha = _sha256_file(tmp_path)
            target = self._ensure_within_root(self.snapshots_dir / f"{sha}.parquet")
            if target.exists():
                # Content deduplication: verify existing file integrity; never overwrite valid snapshot!
                if _sha256_file(target) == sha:
                    tmp_path.unlink(missing_ok=True)
                    return sha
                self._quarantine(target, "dedup_hash_mismatch")
            os.replace(tmp_path, target)
            return sha
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise

    def _read_and_validate_snapshot(
        self,
        snapshot_sha256: str,
        *,
        expected_row_count: int | None = None,
    ) -> pd.DataFrame:
        if not isinstance(snapshot_sha256, str) or not _SHA256_RE.match(snapshot_sha256):
            raise CacheCorruptionError(f"Invalid snapshot SHA-256: {snapshot_sha256!r}")
        snap_path = self._ensure_within_root(self.snapshots_dir / f"{snapshot_sha256}.parquet")
        if not snap_path.is_file():
            raise SnapshotNotFoundError(f"Snapshot missing: {snapshot_sha256}")
        actual_sha = _sha256_file(snap_path)
        if actual_sha != snapshot_sha256:
            self._quarantine(snap_path, "sha256_mismatch")
            raise CacheCorruptionError(f"Snapshot checksum mismatch: expected {snapshot_sha256}, got {actual_sha}")
        try:
            tbl = pq.read_table(snap_path)
            df = tbl.to_pandas()
        except Exception as exc:
            self._quarantine(snap_path, "parquet_read_error")
            raise CacheCorruptionError(f"Corrupt Parquet snapshot {snapshot_sha256}: {exc}") from exc

        req = {"timestamp_utc", "Open", "High", "Low", "Close", "Volume", "is_finalized"}
        if not req.issubset(set(df.columns)):
            self._quarantine(snap_path, "schema_mismatch")
            raise CacheCorruptionError(f"Snapshot schema missing columns: {sorted(req - set(df.columns))}")
        if expected_row_count is not None and len(df) != expected_row_count:
            raise CacheCorruptionError(f"Row count mismatch: meta={expected_row_count}, parquet={len(df)}")
        if not df["is_finalized"].all():
            raise CacheCorruptionError("Snapshot contains unfinalized row(s)")
        ts = pd.to_datetime(df["timestamp_utc"], utc=True)
        if not ts.is_monotonic_increasing or ts.duplicated().any():
            raise CacheCorruptionError("Snapshot timestamps are not strictly increasing unique UTC")
        out = df[["Open", "High", "Low", "Close", "Volume"]].copy()
        out.index = pd.DatetimeIndex(ts, name="timestamp_utc")
        # Re-verify OHLCV invariants
        o, h, lo, c = (out[col].to_numpy(dtype="float64") for col in ("Open", "High", "Low", "Close"))
        if not (np.isfinite(o).all() and np.isfinite(h).all() and np.isfinite(lo).all() and np.isfinite(c).all()):
            raise CacheCorruptionError("Snapshot contains non-finite OHLC")
        if (o <= 0).any() or (c <= 0).any() or (h < lo).any():
            raise CacheCorruptionError("Snapshot violates OHLC invariants")
        if (h < np.maximum(o, c) - 1e-12).any() or (lo > np.minimum(o, c) + 1e-12).any():
            raise CacheCorruptionError("Snapshot violates High/Low bounds")
        return out

    def _write_meta_atomic(self, meta_path: Path, meta: dict[str, Any]) -> None:
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = meta_path.with_name(f".{meta_path.name}.{os.getpid()}.{time.monotonic_ns()}.tmp")
        try:
            with tmp.open("w", encoding="utf-8") as fh:
                fh.write(json.dumps(meta, indent=2, sort_keys=True) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, meta_path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise

    def _validate_meta(self, meta: dict[str, Any], logical_key: dict[str, str]) -> None:
        if meta.get("_corrupt_json"):
            raise CacheCorruptionError("Malformed pointer JSON")
        if meta.get("cache_schema_version") != CACHE_SCHEMA_VERSION:
            raise CacheCorruptionError(f"Unsupported cache_schema_version={meta.get('cache_schema_version')!r}")
        if meta.get("logical_key") != logical_key:
            raise CacheCorruptionError("Pointer logical_key mismatch")
        if meta.get("provider_version") and not str(meta["provider_version"]).startswith("tradingview-rs"):
            raise CacheCorruptionError(f"Incompatible provider_version={meta.get('provider_version')!r}")
        sha = meta.get("active_snapshot_sha256")
        if not isinstance(sha, str) or not _SHA256_RE.match(sha):
            raise CacheCorruptionError("Invalid active_snapshot_sha256 in metadata")

    def replay_snapshot(
        self,
        snapshot_sha256: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        logical_key: dict[str, str] | None = None,
    ) -> pd.DataFrame:
        """Loads an immutable historical snapshot strictly by verified SHA-256."""
        df = self._read_and_validate_snapshot(snapshot_sha256)
        if logical_key is not None and start_date and end_date:
            cal_id = None
            ex = logical_key["canonical_symbol"].split(":", 1)[0]
            try:
                from tv_symbols import _infer_asset_class, _infer_calendar_and_tz
                ac = _infer_asset_class(ex, None)
                cal_id, _ = _infer_calendar_and_tz(ex, ac)
            except Exception:
                cal_id = None
            cal = get_market_calendar(cal_id) if cal_id else None
            if cal is not None:
                s_utc, e_utc = cal.date_range_to_utc_bounds(start_date, end_date)
                df = df[(df.index >= s_utc) & (df.index <= e_utc)].copy()
        elif start_date or end_date:
            if start_date:
                s_utc = pd.Timestamp(start_date[:10], tz="UTC")
                df = df[df.index >= s_utc]
            if end_date:
                e_utc = pd.Timestamp(end_date[:10], tz="UTC") + pd.Timedelta(hours=23, minutes=59, seconds=59)
                df = df[df.index <= e_utc]
            df = df.copy()
        return df

    def _slice_df(
        self,
        df: pd.DataFrame,
        calendar: MarketCalendar | None,
        start_date: str | None,
        end_date: str | None,
    ) -> pd.DataFrame:
        if df.empty or (not start_date and not end_date):
            return df.copy()
        s_utc: dt.datetime | None = None
        e_utc: dt.datetime | None = None
        if calendar is not None and start_date and end_date:
            s_utc, e_utc = calendar.date_range_to_utc_bounds(start_date, end_date)
        else:
            if start_date:
                s_utc = dt.datetime.fromisoformat(start_date[:10]).replace(tzinfo=UTC)
            if end_date:
                e_utc = dt.datetime.fromisoformat(end_date[:10]).replace(hour=23, minute=59, second=59, tzinfo=UTC)
        out = df
        if s_utc is not None:
            out = out[out.index >= s_utc]
        if e_utc is not None:
            out = out[out.index <= e_utc]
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
        effective_session: str,
        interval: str,
        start_date: str | None,
        end_date: str | None,
        df: pd.DataFrame,
        data_server: str,
        pagination_stop: str | None,
        pages_fetched: int,
        cache_status: str,
        snapshot_sha256: str | None,
        dataset_version: int | None,
        revision_status: str,
        history_coverage_loss_bars: int,
        prior_unrevised_snapshot_sha256: str | None,
        fetched_at_utc: str,
        coverage: CoverageReport,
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
            pages_fetched=pages_fetched,
            row_count=len(df),
            cache_status=cache_status,
            snapshot_sha256=snapshot_sha256,
            dataset_version=dataset_version,
            revision_status=revision_status,
            history_coverage_loss_bars=history_coverage_loss_bars,
            prior_unrevised_snapshot_sha256=prior_unrevised_snapshot_sha256,
            finalized_only=True,
            fetched_at_utc=fetched_at_utc,
            coverage_report=coverage.to_dict(),
            warnings=[f"{i.code}: {i.message}" for i in coverage.issues],
            instrument=identity.to_dict(),
        )

    def _build_meta(
        self,
        *,
        logical_key: dict[str, str],
        identity: InstrumentIdentity,
        data_server: str,
        dataset_version: int,
        active_sha: str,
        previous_snapshots: list[dict[str, Any]],
        df: pd.DataFrame,
        pagination_stop: str | None,
        dropped_rows_total: int,
        last_bar_complete_at_fetch: bool | None,
        fetched_at_utc: str,
        coverage: CoverageReport,
        requested_adjustment: str,
        adjustment_fallback_reason: str | None,
        requested_session: str,
        revision_status: str = "clean",
        prior_unrevised_snapshot_sha256: str | None = None,
        history_coverage_loss_bars: int = 0,
        truncated_snapshot_sha256: str | None = None,
    ) -> dict[str, Any]:
        return {
            "cache_schema_version": CACHE_SCHEMA_VERSION,
            "logical_key": logical_key,
            "provider_version": PROVIDER_REVISION,
            "data_server": data_server,
            "instrument": identity.to_dict(),
            "dataset_version": int(dataset_version),
            "active_snapshot_sha256": active_sha,
            "previous_snapshots": previous_snapshots,
            "row_count": int(len(df)),
            "first_bar_utc": df.index[0].isoformat() if not df.empty else None,
            "last_finalized_bar_utc": df.index[-1].isoformat() if not df.empty else None,
            "pagination_stop": pagination_stop,
            "dropped_rows_total": int(dropped_rows_total),
            "last_bar_complete_at_fetch": last_bar_complete_at_fetch,
            "fetched_at_utc": fetched_at_utc,
            "requested_adjustment": requested_adjustment,
            "effective_adjustment": logical_key["adjustment"],
            "adjustment_fallback_reason": adjustment_fallback_reason,
            "requested_session_type": requested_session,
            "effective_session_type": logical_key["session_type"],
            "coverage_summary": {
                "decision": coverage.decision,
                "expected_session_coverage_complete": coverage.expected_session_coverage_complete,
                "upstream_pagination_complete": coverage.upstream_pagination_complete,
                "issues": [i.to_dict() for i in coverage.issues],
            },
            "revision_status": revision_status,
            "prior_unrevised_snapshot_sha256": prior_unrevised_snapshot_sha256,
            "history_coverage_loss_bars": int(history_coverage_loss_bars),
            "truncated_snapshot_sha256": truncated_snapshot_sha256,
        }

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
    ) -> CacheResult:
        """Reads, validates, refreshes (with corporate-action protection), and caches daily OHLCV."""
        norm_iv = normalize_interval(interval)
        req_adj = normalize_adjustment(adjustment)
        req_sess = normalize_session(session_type)
        now = self._clock_fn()
        if now.tzinfo is None:
            now = now.replace(tzinfo=UTC)

        # Resolve identity (explicit or curated/search via provider.resolver)
        resolver = self.provider.resolver if self.provider is not None else None
        if resolver is not None:
            ident = resolver.resolve(symbol)
        else:
            from tv_symbols import SymbolResolver
            ident = SymbolResolver(cache_root=self.cache_root).resolve(symbol)

        eff_adj = req_adj
        adj_reason: str | None = None
        if self.provider is not None:
            eff_adj, adj_reason = self.provider._resolve_effective_adjustment(ident, req_adj)
        else:
            from tv_symbols import is_crypto_identity
            if is_crypto_identity(ident) and req_adj == "dividends":
                eff_adj, adj_reason = "none", "crypto_unadjusted"

        logical_key = self._build_logical_key(ident.canonical_symbol, norm_iv, eff_adj, req_sess)
        cal = get_market_calendar(ident.calendar_id, clock_fn=lambda: now) if ident.calendar_id else None

        # Explicit replay pin bypasses latest pointer and returns exact historical snapshot
        if snapshot_sha256 is not None:
            replayed = self.replay_snapshot(snapshot_sha256, start_date=start_date, end_date=end_date, logical_key=logical_key)
            cov, fin_df, prov_df = evaluate_coverage(
                replayed, calendar=cal, requested_start_date=start_date, requested_end_date=end_date,
                pagination_stop=None, is_complete_upstream=True, last_bar_complete_upstream=True,
                feed_delay_sec=ident.feed_delay_sec or 0, now_utc=now,
                allow_partial_history=allow_partial_history, drop_incomplete_last_bar=drop_incomplete_last_bar,
                min_required_rows=min_required_rows, warmup_bars=warmup_bars,
            )
            prov = self._build_provenance(
                identity=ident, requested_symbol=symbol, requested_adjustment=req_adj,
                effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                start_date=start_date, end_date=end_date, df=fin_df, data_server="local_snapshot",
                pagination_stop=None, pages_fetched=0, cache_status="replay",
                snapshot_sha256=snapshot_sha256, dataset_version=None,
                revision_status="replay", history_coverage_loss_bars=0,
                prior_unrevised_snapshot_sha256=None, fetched_at_utc=now.isoformat(), coverage=cov,
            )
            return CacheResult(df=fin_df, coverage=cov, provenance=prov, provisional_df=prov_df)

        self.locks_dir.mkdir(parents=True, exist_ok=True)
        self.meta_dir.mkdir(parents=True, exist_ok=True)
        lock_file = self._lock_path(logical_key)

        with lock_file.open("a+b") as lfh:
            fcntl.flock(lfh.fileno(), fcntl.LOCK_EX)
            try:
                meta_path, existing_meta = self._resolve_pointer_path(logical_key, for_write=True)
                cached_df: pd.DataFrame | None = None
                if existing_meta is not None:
                    try:
                        self._validate_meta(existing_meta, logical_key)
                        cached_df = self._read_and_validate_snapshot(
                            existing_meta["active_snapshot_sha256"],
                            expected_row_count=existing_meta.get("row_count"),
                        )
                        if isinstance(existing_meta.get("instrument"), dict):
                            ident = InstrumentIdentity.from_dict(existing_meta["instrument"])
                    except (CacheCorruptionError, SnapshotNotFoundError) as exc:
                        self._quarantine(meta_path, "corrupt_meta_or_snapshot")
                        if cache_only or self.provider is None:
                            raise CacheCorruptionError(
                                f"Corrupt cache for {ident.canonical_symbol} and refetch unavailable: {exc}"
                            ) from exc
                        existing_meta = None
                        cached_df = None

                # Check if valid cached data satisfies request with zero network calls
                if cached_df is not None and existing_meta is not None and not force_refresh:
                    rev_status = existing_meta.get("revision_status", "clean")
                    loss_bars = int(existing_meta.get("history_coverage_loss_bars") or 0)
                    prior_sha = existing_meta.get("prior_unrevised_snapshot_sha256")
                    trunc_sha = existing_meta.get("truncated_snapshot_sha256")

                    # Check unrecoverable pre-revision region if a prior depth-truncated revision exists!
                    trunc_start_iso = existing_meta.get("truncated_first_bar_utc")
                    eval_df = cached_df
                    eval_sha = existing_meta["active_snapshot_sha256"]
                    if rev_status == "full_refresh_depth_truncated" and trunc_start_iso:
                        trunc_ts = pd.Timestamp(trunc_start_iso)
                        if _request_reaches_before_bar(start_date, trunc_ts, cal):
                            cov_rej, _, _ = evaluate_coverage(
                                cached_df.iloc[:0], calendar=cal,
                                requested_start_date=start_date, requested_end_date=end_date,
                                allow_partial_history=allow_partial_history,
                                unrecoverable_pre_revision=True,
                                revision_coverage_loss_bars=loss_bars,
                                now_utc=now,
                            )
                            prov = self._build_provenance(
                                identity=ident, requested_symbol=symbol, requested_adjustment=req_adj,
                                effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                                requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                                start_date=start_date, end_date=end_date, df=cached_df.iloc[:0],
                                data_server=existing_meta.get("data_server", "cache"),
                                pagination_stop=existing_meta.get("pagination_stop"),
                                pages_fetched=0, cache_status="hit",
                                snapshot_sha256=trunc_sha or existing_meta["active_snapshot_sha256"],
                                dataset_version=existing_meta.get("dataset_version"),
                                revision_status=rev_status, history_coverage_loss_bars=loss_bars,
                                prior_unrevised_snapshot_sha256=prior_sha,
                                fetched_at_utc=existing_meta.get("fetched_at_utc", now.isoformat()),
                                coverage=cov_rej,
                            )
                            return CacheResult(df=cached_df.iloc[:0], coverage=cov_rej, provenance=prov)
                        if trunc_sha:
                            # Serve revised post-truncation snapshot while keeping active_snapshot_sha256
                            # pointing to the preserved full prior snapshot.
                            eval_df = self._read_and_validate_snapshot(trunc_sha)
                            eval_sha = trunc_sha

                    first_ts = eval_df.index[0]
                    last_ts = eval_df.index[-1]
                    covers_start = True
                    if start_date:
                        req_s_dt = (
                            cal.date_range_to_utc_bounds(start_date, start_date)[0]
                            if cal else dt.datetime.fromisoformat(start_date[:10]).replace(tzinfo=UTC)
                        )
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
                        else:
                            req_sess_s = [start_date[:10]]
                        covers_start = (first_ts <= req_s_dt) or (bool(req_sess_s) and first_sess <= req_sess_s[0])

                    covers_end = False
                    if end_date and cal is not None:
                        latest_fin = cal.latest_expected_finalized_session(now_utc=now, feed_delay_sec=ident.feed_delay_sec or 0)
                        target_end = min(end_date[:10], latest_fin)
                        last_sess = cal.utc_to_session_date(last_ts)
                        exp_end_list = cal.expected_sessions(target_end, target_end) if target_end >= first_ts.strftime("%Y-%m-%d") else []
                        if not exp_end_list:
                            covers_end = last_sess >= target_end or cache_only
                        else:
                            covers_end = last_sess >= exp_end_list[0]
                    elif cal is not None:
                        covers_end = cal.is_cache_fresh(last_ts, now_utc=now, feed_delay_sec=ident.feed_delay_sec or 0)
                    else:
                        covers_end = cache_only

                    if (covers_start and covers_end) or cache_only:
                        sliced = self._slice_df(eval_df, cal, start_date, end_date)
                        cov, fin_df, prov_df = evaluate_coverage(
                            sliced, calendar=cal, requested_start_date=start_date, requested_end_date=end_date,
                            pagination_stop=existing_meta.get("pagination_stop"),
                            is_complete_upstream=True, last_bar_complete_upstream=True,
                            feed_delay_sec=ident.feed_delay_sec or 0, now_utc=now,
                            allow_partial_history=allow_partial_history, drop_incomplete_last_bar=drop_incomplete_last_bar,
                            min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                        )
                        prov = self._build_provenance(
                            identity=ident, requested_symbol=symbol, requested_adjustment=req_adj,
                            effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                            requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                            start_date=start_date, end_date=end_date, df=fin_df,
                            data_server=existing_meta.get("data_server", "cache"),
                            pagination_stop=existing_meta.get("pagination_stop"),
                            pages_fetched=0, cache_status="hit",
                            snapshot_sha256=eval_sha,
                            dataset_version=existing_meta.get("dataset_version"),
                            revision_status=rev_status, history_coverage_loss_bars=loss_bars,
                            prior_unrevised_snapshot_sha256=prior_sha,
                            fetched_at_utc=existing_meta.get("fetched_at_utc", now.isoformat()),
                            coverage=cov,
                        )
                        return CacheResult(df=fin_df, coverage=cov, provenance=prov, provisional_df=prov_df)

                if self.provider is None:
                    raise CacheError(f"Cache miss for {ident.canonical_symbol} and no TradingViewProvider configured")

                # Determine cold fetch vs tail refresh vs earlier backfill
                prev_snaps: list[dict[str, Any]] = list(existing_meta.get("previous_snapshots") or []) if existing_meta else []
                prev_ver = int(existing_meta.get("dataset_version", 0)) if existing_meta else 0
                prev_sha = existing_meta.get("active_snapshot_sha256") if existing_meta else None

                need_earlier = False
                if cached_df is not None and start_date:
                    first_sess = cal.utc_to_session_date(cached_df.index[0]) if cal else cached_df.index[0].strftime("%Y-%m-%d")
                    need_earlier = start_date[:10] < first_sess

                if cached_df is None or force_refresh or need_earlier:
                    if start_date:
                        req_s_dt = (
                            cal.date_range_to_utc_bounds(start_date, start_date)[0]
                            if cal is not None
                            else dt.datetime.fromisoformat(start_date[:10]).replace(tzinfo=UTC)
                        )
                        if cached_df is not None and force_refresh:
                            # Refresh the full cached span so a shorter subwindow force_refresh never triggers false depth shrinkage!
                            fetch_start_dt = min(req_s_dt, cached_df.index[0].to_pydatetime())
                            cached_first_sess = (
                                cal.utc_to_session_date(cached_df.index[0])
                                if cal is not None
                                else cached_df.index[0].strftime("%Y-%m-%d")
                            )
                            full_req_start: str | None = min(start_date[:10], cached_first_sess)
                        else:
                            fetch_start_dt = req_s_dt
                            full_req_start = start_date[:10]
                    elif cached_df is not None:
                        fetch_start_dt = cached_df.index[0].to_pydatetime()
                        full_req_start = (
                            cal.utc_to_session_date(cached_df.index[0])
                            if cal is not None
                            else cached_df.index[0].strftime("%Y-%m-%d")
                        )
                    else:
                        fetch_start_dt = None
                        full_req_start = None
                    res = self.provider.get_historical(
                        ident.canonical_symbol,
                        interval=norm_iv,
                        start_utc=fetch_start_dt,
                        adjustment=req_adj,
                        session_type=req_sess,
                        drop_incomplete_last_bar=drop_incomplete_last_bar,
                        allow_partial=allow_partial_history,
                    )
                    cov_full, fin_full, prov_df = evaluate_coverage(
                        res.df, calendar=cal, requested_start_date=full_req_start, requested_end_date=end_date,
                        pagination_stop=res.pagination_stop, is_complete_upstream=res.is_complete_upstream,
                        dropped_rows_upstream=res.dropped_rows_upstream, dropped_rows_local=res.dropped_rows_local,
                        duplicates_removed=res.duplicates_removed, last_bar_complete_upstream=res.last_bar_complete_upstream,
                        feed_delay_sec=res.feed_delay_sec, now_utc=now,
                        allow_partial_history=allow_partial_history, drop_incomplete_last_bar=drop_incomplete_last_bar,
                        min_required_rows=None, warmup_bars=0,
                    )
                    # Case 1 (50k -> 15k) vs Case 5 (incomplete/invalid full refresh) unified!
                    if cached_df is not None and existing_meta is not None:
                        transport_incomplete = res.pagination_stop in ("timeout", "connection_closed")
                        depth_shrunk = len(fin_full) < len(cached_df)
                        if cov_full.decision == "REJECT" or transport_incomplete or (force_refresh and depth_shrunk):
                            if force_refresh and _is_consistent_depth_truncation(fin_full, cached_df, cov_full, res.pagination_stop):
                                trunc_loss = len(cached_df) - len(fin_full)
                                trunc_sha = self._write_snapshot_atomic(fin_full)
                                # Preserve the FULL previous snapshot as active_snapshot_sha256 AND record truncated separately!
                                updated_meta = dict(existing_meta)
                                updated_meta["revision_status"] = "full_refresh_depth_truncated"
                                updated_meta["prior_unrevised_snapshot_sha256"] = prev_sha
                                updated_meta["truncated_snapshot_sha256"] = trunc_sha
                                updated_meta["truncated_first_bar_utc"] = fin_full.index[0].isoformat()
                                updated_meta["history_coverage_loss_bars"] = trunc_loss
                                self._write_meta_atomic(meta_path, updated_meta)

                                req_spans_unrec = _request_reaches_before_bar(start_date, fin_full.index[0], cal)
                                sliced = fin_full.iloc[:0] if req_spans_unrec else self._slice_df(fin_full, cal, start_date, end_date)
                                cov_ret, fin_ret, _ = evaluate_coverage(
                                    sliced, calendar=cal, requested_start_date=start_date, requested_end_date=end_date,
                                    pagination_stop=res.pagination_stop, is_complete_upstream=res.is_complete_upstream,
                                    dropped_rows_upstream=res.dropped_rows_upstream, dropped_rows_local=res.dropped_rows_local,
                                    duplicates_removed=res.duplicates_removed, last_bar_complete_upstream=True,
                                    feed_delay_sec=res.feed_delay_sec, now_utc=now,
                                    allow_partial_history=allow_partial_history,
                                    unrecoverable_pre_revision=req_spans_unrec,
                                    revision_coverage_loss_bars=trunc_loss,
                                )
                                prov = self._build_provenance(
                                    identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                                    effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                                    requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                                    start_date=start_date, end_date=end_date, df=fin_ret,
                                    data_server=res.data_server, pagination_stop=res.pagination_stop,
                                    pages_fetched=res.pages_fetched, cache_status="full_refresh",
                                    snapshot_sha256=trunc_sha, dataset_version=prev_ver,
                                    revision_status="full_refresh_depth_truncated",
                                    history_coverage_loss_bars=trunc_loss,
                                    prior_unrevised_snapshot_sha256=prev_sha,
                                    fetched_at_utc=res.fetched_at_utc, coverage=cov_ret,
                                )
                                return CacheResult(df=fin_ret, coverage=cov_ret, provenance=prov, provisional_df=prov_df)

                            # Case 5: Incomplete/invalid full refresh NEVER supersedes a valid full snapshot!
                            if cov_full.decision != "REJECT":
                                cov_full.decision = "REJECT"
                            prov = self._build_provenance(
                                identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                                effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                                requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                                start_date=start_date, end_date=end_date, df=fin_full,
                                data_server=res.data_server, pagination_stop=res.pagination_stop,
                                pages_fetched=res.pages_fetched, cache_status="full_refresh",
                                snapshot_sha256=prev_sha, dataset_version=prev_ver,
                                revision_status="rejected_incomplete_full_refresh",
                                history_coverage_loss_bars=0, prior_unrevised_snapshot_sha256=prev_sha,
                                fetched_at_utc=res.fetched_at_utc, coverage=cov_full,
                            )
                            return CacheResult(df=fin_full, coverage=cov_full, provenance=prov, provisional_df=prov_df)

                    # Valid write (cold miss or clean full refresh)
                    if cov_full.decision == "REJECT":
                        prov = self._build_provenance(
                            identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                            effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                            requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                            start_date=start_date, end_date=end_date, df=fin_full,
                            data_server=res.data_server, pagination_stop=res.pagination_stop,
                            pages_fetched=res.pages_fetched, cache_status="miss" if cached_df is None else "full_refresh",
                            snapshot_sha256=None, dataset_version=prev_ver or None,
                            revision_status="rejected_not_cached", history_coverage_loss_bars=0,
                            prior_unrevised_snapshot_sha256=prev_sha, fetched_at_utc=res.fetched_at_utc,
                            coverage=cov_full,
                        )
                        return CacheResult(df=fin_full, coverage=cov_full, provenance=prov, provisional_df=prov_df)

                    new_sha = self._write_snapshot_atomic(fin_full)
                    new_ver = prev_ver if (prev_sha == new_sha and prev_ver > 0) else (prev_ver + 1)
                    if prev_sha and prev_sha != new_sha:
                        prev_snaps.append({
                            "dataset_version": prev_ver,
                            "snapshot_sha256": prev_sha,
                            "first_bar_utc": cached_df.index[0].isoformat() if cached_df is not None else None,
                            "last_finalized_bar_utc": cached_df.index[-1].isoformat() if cached_df is not None else None,
                            "row_count": len(cached_df) if cached_df is not None else 0,
                            "superseded_reason": "force_refresh" if force_refresh else "backfill_full_refresh",
                        })
                    meta_out = self._build_meta(
                        logical_key=logical_key, identity=res.identity, data_server=res.data_server,
                        dataset_version=new_ver, active_sha=new_sha, previous_snapshots=prev_snaps,
                        df=fin_full, pagination_stop=res.pagination_stop,
                        dropped_rows_total=res.dropped_rows_upstream + res.dropped_rows_local,
                        last_bar_complete_at_fetch=res.last_bar_complete_upstream,
                        fetched_at_utc=res.fetched_at_utc, coverage=cov_full,
                        requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess,
                    )
                    self._write_meta_atomic(meta_path, meta_out)

                    sliced = self._slice_df(fin_full, cal, start_date, end_date)
                    cov_slice, fin_slice, _ = evaluate_coverage(
                        sliced, calendar=cal, requested_start_date=start_date, requested_end_date=end_date,
                        pagination_stop=res.pagination_stop, is_complete_upstream=res.is_complete_upstream,
                        dropped_rows_upstream=res.dropped_rows_upstream, dropped_rows_local=res.dropped_rows_local,
                        duplicates_removed=res.duplicates_removed, last_bar_complete_upstream=True,
                        feed_delay_sec=res.feed_delay_sec, now_utc=now,
                        allow_partial_history=allow_partial_history,
                        min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                    )
                    prov = self._build_provenance(
                        identity=res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                        effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                        start_date=start_date, end_date=end_date, df=fin_slice,
                        data_server=res.data_server, pagination_stop=res.pagination_stop,
                        pages_fetched=res.pages_fetched, cache_status="miss" if cached_df is None else "full_refresh",
                        snapshot_sha256=new_sha, dataset_version=new_ver,
                        revision_status="clean", history_coverage_loss_bars=0,
                        prior_unrevised_snapshot_sha256=prev_sha if prev_sha != new_sha else None,
                        fetched_at_utc=res.fetched_at_utc, coverage=cov_slice,
                    )
                    return CacheResult(df=fin_slice, coverage=cov_slice, provenance=prov, provisional_df=prov_df)

                # ── Normal tail refresh with ~20-bar overlap corporate-action check (§9.1) ──
                assert cached_df is not None and existing_meta is not None
                ov_idx = max(0, len(cached_df) - self.overlap_bars)
                ov_start = cached_df.index[ov_idx].to_pydatetime()
                tail_res = self.provider.get_historical(
                    ident.canonical_symbol,
                    interval=norm_iv,
                    start_utc=ov_start,
                    adjustment=req_adj,
                    session_type=req_sess,
                    drop_incomplete_last_bar=drop_incomplete_last_bar,
                    allow_partial=allow_partial_history,
                )
                _, tail_fin, tail_prov = evaluate_coverage(
                    tail_res.df, calendar=cal, requested_start_date=ov_start.strftime("%Y-%m-%d"),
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
                    cached_df.iloc[ov_idx:], tail_fin,
                    tick_size=tail_res.identity.tick_size or ident.tick_size,
                    overlap_expected=self.overlap_bars,
                )

                if cmp_res["revision_detected"]:
                    # Trigger validated full replacement covering earliest cached history!
                    full_start = cached_df.index[0].to_pydatetime()
                    full_res = self.provider.get_historical(
                        ident.canonical_symbol,
                        interval=norm_iv,
                        start_utc=full_start,
                        adjustment=req_adj,
                        session_type=req_sess,
                        drop_incomplete_last_bar=drop_incomplete_last_bar,
                        allow_partial=allow_partial_history,
                    )
                    cov_f, fin_f, prov_f = evaluate_coverage(
                        full_res.df, calendar=cal, requested_start_date=full_start.strftime("%Y-%m-%d"),
                        requested_end_date=end_date, pagination_stop=full_res.pagination_stop,
                        is_complete_upstream=full_res.is_complete_upstream,
                        dropped_rows_upstream=full_res.dropped_rows_upstream,
                        dropped_rows_local=full_res.dropped_rows_local,
                        duplicates_removed=full_res.duplicates_removed,
                        last_bar_complete_upstream=full_res.last_bar_complete_upstream,
                        feed_delay_sec=full_res.feed_delay_sec, now_utc=now,
                        allow_partial_history=allow_partial_history, drop_incomplete_last_bar=drop_incomplete_last_bar,
                    )
                    # Case 1 (50k -> 15k) vs Case 5 (invalid/incomplete full replacement):
                    # If the full refresh hit depth limit cleanly (no REJECT_HARD, no transport error,
                    # no corrupt/dropped/interior gaps) and shrank depth, store the consistent truncated
                    # revision separately while preserving the FULL previous snapshot untouched!
                    is_consistent_trunc = _is_consistent_depth_truncation(
                        fin_f, cached_df, cov_f, full_res.pagination_stop
                    )
                    if cov_f.decision == "REJECT" or full_res.pagination_stop in ("bar_limit", "max_pages", "no_more_data", "timeout", "connection_closed") or len(fin_f) < len(cached_df):
                        loss = max(0, len(cached_df) - len(fin_f))
                        if is_consistent_trunc:
                            trunc_sha = self._write_snapshot_atomic(fin_f)
                            updated = dict(existing_meta)
                            updated["revision_status"] = "full_refresh_depth_truncated"
                            updated["prior_unrevised_snapshot_sha256"] = prev_sha
                            updated["truncated_snapshot_sha256"] = trunc_sha
                            updated["truncated_first_bar_utc"] = fin_f.index[0].isoformat()
                            updated["history_coverage_loss_bars"] = loss
                            self._write_meta_atomic(meta_path, updated)
                            req_old = _request_reaches_before_bar(start_date, fin_f.index[0], cal)
                            ret_df = fin_f.iloc[:0] if req_old else self._slice_df(fin_f, cal, start_date, end_date)
                            cov_ret, fin_ret, _ = evaluate_coverage(
                                ret_df, calendar=cal, requested_start_date=start_date, requested_end_date=end_date,
                                pagination_stop=full_res.pagination_stop,
                                is_complete_upstream=full_res.is_complete_upstream,
                                last_bar_complete_upstream=True, now_utc=now,
                                allow_partial_history=allow_partial_history,
                                unrecoverable_pre_revision=req_old,
                                revision_coverage_loss_bars=loss,
                            )
                            prov = self._build_provenance(
                                identity=full_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                                effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                                requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                                start_date=start_date, end_date=end_date, df=fin_ret,
                                data_server=full_res.data_server, pagination_stop=full_res.pagination_stop,
                                pages_fetched=full_res.pages_fetched, cache_status="full_refresh",
                                snapshot_sha256=trunc_sha, dataset_version=prev_ver,
                                revision_status="full_refresh_depth_truncated",
                                history_coverage_loss_bars=loss, prior_unrevised_snapshot_sha256=prev_sha,
                                fetched_at_utc=full_res.fetched_at_utc, coverage=cov_ret,
                            )
                            return CacheResult(df=fin_ret, coverage=cov_ret, provenance=prov, provisional_df=prov_f)
                        # Incomplete/invalid replacement rejected -> keep original snapshot intact!
                        if cov_f.decision != "REJECT":
                            cov_f.decision = "REJECT"
                        prov = self._build_provenance(
                            identity=ident, requested_symbol=symbol, requested_adjustment=req_adj,
                            effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                            requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                            start_date=start_date, end_date=end_date, df=cached_df.iloc[:0],
                            data_server=full_res.data_server, pagination_stop=full_res.pagination_stop,
                            pages_fetched=full_res.pages_fetched, cache_status="full_refresh",
                            snapshot_sha256=prev_sha, dataset_version=prev_ver,
                            revision_status="rejected_incomplete_full_refresh",
                            history_coverage_loss_bars=loss, prior_unrevised_snapshot_sha256=prev_sha,
                            fetched_at_utc=full_res.fetched_at_utc, coverage=cov_f,
                        )
                        return CacheResult(df=cached_df.iloc[:0], coverage=cov_f, provenance=prov, provisional_df=prov_f)

                    # Full replacement passed -> publish new immutable snapshot & preserve previous!
                    new_sha = self._write_snapshot_atomic(fin_f)
                    new_ver = prev_ver if prev_sha == new_sha else prev_ver + 1
                    if prev_sha and prev_sha != new_sha:
                        prev_snaps.append({
                            "dataset_version": prev_ver,
                            "snapshot_sha256": prev_sha,
                            "first_bar_utc": cached_df.index[0].isoformat(),
                            "last_finalized_bar_utc": cached_df.index[-1].isoformat(),
                            "row_count": len(cached_df),
                            "superseded_reason": "corporate_action_adjustment_revision",
                        })
                    meta_out = self._build_meta(
                        logical_key=logical_key, identity=full_res.identity, data_server=full_res.data_server,
                        dataset_version=new_ver, active_sha=new_sha, previous_snapshots=prev_snaps,
                        df=fin_f, pagination_stop=full_res.pagination_stop,
                        dropped_rows_total=full_res.dropped_rows_upstream + full_res.dropped_rows_local,
                        last_bar_complete_at_fetch=full_res.last_bar_complete_upstream,
                        fetched_at_utc=full_res.fetched_at_utc, coverage=cov_f,
                        requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, revision_status="corporate_action_full_refresh",
                        prior_unrevised_snapshot_sha256=prev_sha,
                    )
                    self._write_meta_atomic(meta_path, meta_out)
                    sliced = self._slice_df(fin_f, cal, start_date, end_date)
                    cov_s, fin_s, _ = evaluate_coverage(
                        sliced, calendar=cal, requested_start_date=start_date, requested_end_date=end_date,
                        pagination_stop=full_res.pagination_stop, is_complete_upstream=full_res.is_complete_upstream,
                        last_bar_complete_upstream=True, now_utc=now,
                        allow_partial_history=allow_partial_history,
                        min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                    )
                    prov = self._build_provenance(
                        identity=full_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                        effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                        requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                        start_date=start_date, end_date=end_date, df=fin_s,
                        data_server=full_res.data_server, pagination_stop=full_res.pagination_stop,
                        pages_fetched=full_res.pages_fetched, cache_status="full_refresh",
                        snapshot_sha256=new_sha, dataset_version=new_ver,
                        revision_status="corporate_action_full_refresh", history_coverage_loss_bars=0,
                        prior_unrevised_snapshot_sha256=prev_sha, fetched_at_utc=full_res.fetched_at_utc,
                        coverage=cov_s,
                    )
                    return CacheResult(df=fin_s, coverage=cov_s, provenance=prov, provisional_df=prov_f)

                # Sub-tolerance overlap match -> preserve cached finalized overlap bars (`keep="first"`) & append new tail!
                new_tail = tail_fin[tail_fin.index > cached_df.index[-1]]
                merged = pd.concat([cached_df, new_tail]) if not new_tail.empty else cached_df
                merged = merged.sort_index()
                new_sha = self._write_snapshot_atomic(merged) if not new_tail.empty else str(prev_sha)
                new_ver = prev_ver if new_sha == prev_sha else prev_ver + 1
                if prev_sha and new_sha != prev_sha:
                    prev_snaps.append({
                        "dataset_version": prev_ver,
                        "snapshot_sha256": prev_sha,
                        "first_bar_utc": cached_df.index[0].isoformat(),
                        "last_finalized_bar_utc": cached_df.index[-1].isoformat(),
                        "row_count": len(cached_df),
                        "superseded_reason": "tail_append",
                    })
                sliced = self._slice_df(merged, cal, start_date, end_date)
                cov_m, fin_m, _ = evaluate_coverage(
                    sliced, calendar=cal, requested_start_date=start_date, requested_end_date=end_date,
                    pagination_stop=tail_res.pagination_stop, is_complete_upstream=tail_res.is_complete_upstream,
                    dropped_rows_upstream=tail_res.dropped_rows_upstream, dropped_rows_local=tail_res.dropped_rows_local,
                    duplicates_removed=tail_res.duplicates_removed, last_bar_complete_upstream=True,
                    feed_delay_sec=tail_res.feed_delay_sec, now_utc=now,
                    allow_partial_history=allow_partial_history,
                    min_required_rows=min_required_rows, warmup_bars=warmup_bars,
                )
                if cmp_res.get("shallow"):
                    cov_m.issues.append(CoverageIssue(
                        "OVERLAP_SHALLOW", "WARN",
                        f"Tail refresh overlap had only {cmp_res['shared_bars']} bars (< 5).",
                        cmp_res,
                    ))
                    if cov_m.decision == "PROCEED":
                        cov_m.decision = "WARN"

                meta_out = self._build_meta(
                    logical_key=logical_key, identity=tail_res.identity, data_server=tail_res.data_server,
                    dataset_version=new_ver, active_sha=new_sha, previous_snapshots=prev_snaps,
                    df=merged, pagination_stop=tail_res.pagination_stop,
                    dropped_rows_total=int(existing_meta.get("dropped_rows_total", 0)) + tail_res.dropped_rows_upstream + tail_res.dropped_rows_local,
                    last_bar_complete_at_fetch=tail_res.last_bar_complete_upstream,
                    fetched_at_utc=tail_res.fetched_at_utc, coverage=cov_m,
                    requested_adjustment=req_adj, adjustment_fallback_reason=adj_reason,
                    requested_session=req_sess,
                )
                self._write_meta_atomic(meta_path, meta_out)
                prov = self._build_provenance(
                    identity=tail_res.identity, requested_symbol=symbol, requested_adjustment=req_adj,
                    effective_adjustment=eff_adj, adjustment_fallback_reason=adj_reason,
                    requested_session=req_sess, effective_session=req_sess, interval=norm_iv,
                    start_date=start_date, end_date=end_date, df=fin_m,
                    data_server=tail_res.data_server, pagination_stop=tail_res.pagination_stop,
                    pages_fetched=tail_res.pages_fetched,
                    cache_status="tail_append" if not new_tail.empty else "hit",
                    snapshot_sha256=new_sha, dataset_version=new_ver,
                    revision_status="clean", history_coverage_loss_bars=0,
                    prior_unrevised_snapshot_sha256=prev_sha if new_sha != prev_sha else None,
                    fetched_at_utc=tail_res.fetched_at_utc, coverage=cov_m,
                )
                return CacheResult(df=fin_m, coverage=cov_m, provenance=prov, provisional_df=tail_prov)
            finally:
                fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)

    async def async_get_ohlcv(self, symbol: str, **kwargs: Any) -> CacheResult:
        """Runs blocking flock/Parquet I/O off the active asyncio event loop."""
        return await asyncio.to_thread(self.get_ohlcv, symbol, **kwargs)

    def prune_unreferenced_snapshots(
        self,
        ref_provider: SnapshotReferenceProvider | None,
        *,
        keep_latest_per_key: int = 2,
        max_age_days: float = 90.0,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Reference-aware safe GC.

        NEVER deletes snapshots if ``ref_provider`` is ``None`` or raises (never assumes
        a missing reference registry means zero references!).
        """
        if ref_provider is None:
            return {"status": "aborted_no_reference_registry", "deleted": [], "preserved_reason": "ref_provider is None"}
        try:
            pinned_refs = set(ref_provider.get_referenced_snapshot_shas("ohlcv"))
        except Exception as exc:
            return {
                "status": "aborted_reference_registry_error",
                "deleted": [],
                "error": redact_secrets(f"{type(exc).__name__}: {exc}"),
            }

        protected: set[str] = set(pinned_refs)
        if self.meta_dir.exists():
            for mf in self.meta_dir.glob("*.meta.json"):
                try:
                    meta = json.loads(mf.read_text(encoding="utf-8"))
                except Exception:
                    # Unknown meta -> abort GC safely to avoid deleting referenced data
                    return {"status": "aborted_unreadable_meta", "deleted": [], "meta_file": mf.name}
                if meta.get("active_snapshot_sha256"):
                    protected.add(meta["active_snapshot_sha256"])
                if meta.get("prior_unrevised_snapshot_sha256"):
                    protected.add(meta["prior_unrevised_snapshot_sha256"])
                if meta.get("truncated_snapshot_sha256"):
                    protected.add(meta["truncated_snapshot_sha256"])
                prevs = meta.get("previous_snapshots") or []
                for p in prevs[-max(0, int(keep_latest_per_key)):]:
                    if isinstance(p, dict) and p.get("snapshot_sha256"):
                        protected.add(p["snapshot_sha256"])

        deleted: list[str] = []
        preserved: list[str] = []
        now_ts = self._clock_fn().timestamp()
        min_age_sec = max(0.0, float(max_age_days)) * 86400.0
        if self.snapshots_dir.exists():
            for fp in sorted(self.snapshots_dir.glob("*.parquet")):
                sha = fp.stem
                if sha in protected:
                    preserved.append(sha)
                    continue
                age_sec = now_ts - fp.stat().st_mtime
                if age_sec < min_age_sec:
                    preserved.append(sha)
                    continue
                if not dry_run:
                    fp.unlink(missing_ok=True)
                deleted.append(sha)
        return {
            "status": "ok",
            "dry_run": dry_run,
            "deleted": deleted,
            "preserved_count": len(preserved),
            "protected_refs_count": len(protected),
        }
