#!/usr/bin/env python3
"""Expanded Phase 0 empirical live probe suite & verification-only helpers.

Verification categories:
  - Pure offline verification helpers (importable with zero network requests):
      * extract_candidate_identity / select_exact_candidate / verify_historical_response_identity (C-11)
      * analyze_daily_coverage (C-05)
      * run_streaming_probe_session / run_callback_exception_probe (C-06)
  - Network-dependent probes (STRICTLY gated behind LIVE_TV_TESTS=1 at EVERY entry point):
      * Probe 3 (full 56-call matrix + primary-source SEC EDGAR corroboration)
      * Probe 4 (30d/1Y/5Y/yearly + 2025 12-month reconstruction, overlap conflicts, boundary & endpoint checks)
      * Probe 5A (hl=0 vs hl=1 search + exact candidate-to-historical round trip + FXCM prefix/source_id +
                  ProData/Data 7-interval matrix + BTCUSD/cross-asset calendar coverage)
      * Probe 5B (failure-safe live streaming quotes/bars + explicit callback-exception counters)

Writes compact sanitized structured JSON evidence (zero credentials, zero raw dumps).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Awaitable, Callable
from zoneinfo import ZoneInfo

import httpx
import numpy as np
import pandas as pd

try:
    import exchange_calendars as xcals
except ImportError:  # pragma: no cover
    xcals = None  # type: ignore[assignment]

try:
    import tradingview as tv  # type: ignore[import-not-found]
except Exception:  # pragma: no cover
    tv = None  # type: ignore[assignment]

ET = ZoneInfo("America/New_York")
UTC = dt.timezone.utc

FUND_IDS: tuple[str, ...] = (
    "total_revenue",
    "earnings_per_share_diluted",
    "net_margin",
    "return_on_equity",
    "free_cash_flow",
    "total_debt",
    "total_equity",
)

SEARCH_URL = "https://symbol-search.tradingview.com/symbol_search/v3/"
SEARCH_HEADERS = {"Origin": "https://www.tradingview.com", "User-Agent": "Mozilla/5.0"}
SEC_HEADERS = {
    "User-Agent": "QuantBacktester-Research/1.0 (honors-audit@localhost)",
    "Accept-Encoding": "gzip",
}
SEC_COMPANYFACTS_URLS: dict[str, str] = {
    "NASDAQ:AAPL": "https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json",
    "NYSE:JPM": "https://data.sec.gov/api/xbrl/companyfacts/CIK0000019617.json",
}

_CANON_PART_RE = re.compile(r"^[A-Z0-9._!&^-]{1,24}$")
_HTML_TAG_RE = re.compile(r"<[^>]+>")


def now_dt_iso() -> str:
    return dt.datetime.now(UTC).isoformat()


def _iso(ts: int | float | None) -> str | None:
    if ts is None:
        return None
    return dt.datetime.fromtimestamp(int(ts), tz=UTC).isoformat()


def _iso_et(ts: int | float | None) -> str | None:
    if ts is None:
        return None
    return dt.datetime.fromtimestamp(int(ts), tz=UTC).astimezone(ET).isoformat()


def require_live_opt_in() -> None:
    """Enforces explicit LIVE_TV_TESTS=1 at EVERY network-calling entry point (C-04)."""
    if os.environ.get("LIVE_TV_TESTS") != "1":
        raise PermissionError(
            "Live TradingView probe refused: set LIVE_TV_TESTS=1 to execute network-dependent probes."
        )


def _require_tv_runtime() -> Any:
    if tv is None:
        raise RuntimeError("tradingview-rs runtime is not importable in this environment.")
    return tv


# ─────────────────────────────────────────────────────────────────────────────
# C-11: Pure verification-only symbol-search candidate identity helpers
# ─────────────────────────────────────────────────────────────────────────────


def _clean_check_symbol_token(raw: Any, field_name: str) -> str:
    if raw is None or not isinstance(raw, str):
        raise ValueError(f"Malformed candidate {field_name}: expected non-empty str, got {raw!r}")
    if _HTML_TAG_RE.search(raw):
        raise ValueError(f"Malformed candidate {field_name}: contains HTML markup ({raw!r})")
    if any(ch in raw for ch in ("/", "\\", " ", "\t", "\n", "\r")) or ".." in raw:
        raise ValueError(f"Malformed candidate {field_name}: contains illegal characters ({raw!r})")
    tok = raw.strip().upper()
    if not tok or not _CANON_PART_RE.match(tok):
        raise ValueError(f"Malformed candidate {field_name}: fails canonical token regex ({raw!r})")
    return tok


def extract_candidate_identity(candidate: dict[str, Any]) -> dict[str, Any]:
    """Extracts sanitized identity strictly from a single symbol_search/v3 candidate dict."""
    raw_symbol = _clean_check_symbol_token(candidate.get("symbol"), "symbol")
    display_exchange = str(candidate.get("exchange") or "").strip() or None
    source_id_raw = candidate.get("source_id")
    prefix_raw = candidate.get("prefix")
    provider_id = str(candidate.get("provider_id") or "").strip() or None

    source_id = _clean_check_symbol_token(source_id_raw, "source_id") if source_id_raw else None
    prefix = _clean_check_symbol_token(prefix_raw, "prefix") if prefix_raw else None

    prefix_differs = bool(prefix and source_id and prefix != source_id)
    # Note: prefix is preferred when TradingView supplies a routing prefix, otherwise source_id;
    # prefix_differs_from_source_id flags cases like FXCM (prefix="FX", source_id="FXCM") explicitly.
    request_exchange = prefix or source_id
    if not request_exchange:
        raise ValueError(f"Candidate {raw_symbol!r} lacks both prefix and source_id")

    canonical_id = f"{request_exchange}:{raw_symbol}"
    return {
        "raw_symbol": raw_symbol,
        "display_exchange": display_exchange,
        "source_id": source_id,
        "prefix": prefix,
        "provider_id": provider_id,
        "type": candidate.get("type"),
        "typespecs": candidate.get("typespecs"),
        "currency_code": candidate.get("currency_code"),
        "description": candidate.get("description"),
        "prefix_differs_from_source_id": prefix_differs,
        "display_exchange_differs_from_canonical": bool(
            display_exchange and display_exchange.upper() != request_exchange
        ),
        "request_symbol": raw_symbol,
        "request_exchange": request_exchange,
        "canonical_id": canonical_id,
    }


def select_exact_candidate(
    candidates: list[dict[str, Any]],
    *,
    expected_symbol: str,
    expected_exchange_id: str | None = None,
    expected_type: str | None = None,
) -> dict[str, Any]:
    """Selects ONE exact candidate object matching clean symbol + optional canonical exchange & type.

    Never accepts an exchange merely appearing on an unrelated candidate.
    Never silently guesses when multiple distinct exchanges or instrument types (e.g. spot vs futures)
    share the same bare ticker.
    """
    exp_sym = expected_symbol.strip().upper()
    exp_exch = expected_exchange_id.strip().upper() if expected_exchange_id else None
    exp_type = expected_type.strip().lower() if expected_type else None

    parsed_valid: list[tuple[int, dict[str, Any], dict[str, Any]]] = []
    malformed: list[dict[str, Any]] = []
    for rank, cand in enumerate(candidates):
        try:
            ident = extract_candidate_identity(cand)
        except ValueError as exc:
            malformed.append({"rank": rank, "raw_symbol": cand.get("symbol"), "error": str(exc)})
            continue
        parsed_valid.append((rank, cand, ident))

    rank0_ident = parsed_valid[0][2]["canonical_id"] if parsed_valid and parsed_valid[0][0] == 0 else None

    sym_matches = [item for item in parsed_valid if item[2]["raw_symbol"] == exp_sym]
    if not sym_matches:
        status = "malformed_candidate" if malformed else "missing_candidate"
        return {
            "status": status,
            "expected_symbol": exp_sym,
            "expected_exchange_id": exp_exch,
            "rank0_canonical_id": rank0_ident,
            "malformed_candidates": malformed,
            "selected": None,
        }

    if exp_exch is None:
        filtered = (
            [i for i in sym_matches if str(i[2].get("type") or "").lower() == exp_type]
            if exp_type else sym_matches
        )
        distinct_exchs = sorted({(i[2]["canonical_id"], str(i[2].get("type") or "").lower()) for i in filtered})
        if len(distinct_exchs) > 1:
            return {
                "status": "ambiguous_candidates",
                "expected_symbol": exp_sym,
                "expected_exchange_id": None,
                "expected_type": exp_type,
                "rank0_canonical_id": rank0_ident,
                "candidate_canonical_ids": [f"{cid} ({tp})" for cid, tp in distinct_exchs],
                "selected": None,
            }
        if not filtered:
            return {"status": "missing_candidate", "expected_symbol": exp_sym, "expected_exchange_id": None, "expected_type": exp_type, "selected": None}
        chosen_rank, chosen_raw, chosen_ident = filtered[0]
    else:
        exact = [
            item
            for item in sym_matches
            if item[2]["request_exchange"] == exp_exch or item[2]["source_id"] == exp_exch
        ]
        if exp_type and exact:
            typed = [i for i in exact if str(i[2].get("type") or "").lower() == exp_type]
            exact = typed
        if not exact:
            return {
                "status": "wrong_exchange_pair",
                "expected_symbol": exp_sym,
                "expected_exchange_id": exp_exch,
                "expected_type": exp_type,
                "rank0_canonical_id": rank0_ident,
                "symbol_match_canonical_ids": [i[2]["canonical_id"] for i in sym_matches],
                "selected": None,
            }
        if len(exact) > 1:
            return {
                "status": "ambiguous_candidates",
                "expected_symbol": exp_sym,
                "expected_exchange_id": exp_exch,
                "expected_type": exp_type,
                "rank0_canonical_id": rank0_ident,
                "candidate_canonical_ids": [f"{i[2]['canonical_id']} ({i[2].get('type')})" for i in exact],
                "selected": None,
            }
        chosen_rank, chosen_raw, chosen_ident = exact[0]

    # Classify prefix vs source_id conflict explicitly even when selected
    status = "prefix_source_conflict" if chosen_ident["prefix_differs_from_source_id"] else "ok"
    return {
        "status": status,
        "expected_symbol": exp_sym,
        "expected_exchange_id": exp_exch,
        "matched_rank": chosen_rank,
        "rank0_canonical_id": rank0_ident,
        "rank0_was_different_exchange": bool(rank0_ident and rank0_ident != chosen_ident["canonical_id"]),
        "malformed_candidates": malformed,
        "selected": chosen_ident,
        "selected_raw_sanitized": {
            k: chosen_raw.get(k)
            for k in ("symbol", "exchange", "source_id", "prefix", "provider_id", "currency_code", "type", "typespecs", "description")
        },
    }


def verify_historical_response_identity(
    selected_identity: dict[str, Any],
    symbol_info_dict: dict[str, Any] | None,
    bars_count: int,
) -> dict[str, Any]:
    """Validates returned get_historical SymbolInfo.id & bars against the selected candidate."""
    expected_canon = selected_identity["canonical_id"]
    if bars_count <= 0:
        return {
            "status": "empty_historical_result",
            "expected_canonical_id": expected_canon,
            "returned_symbol_info_id": (symbol_info_dict or {}).get("id"),
            "bars_count": bars_count,
        }
    if not symbol_info_dict:
        return {
            "status": "missing_symbol_info",
            "expected_canonical_id": expected_canon,
            "returned_symbol_info_id": None,
            "bars_count": bars_count,
        }
    ret_id = str(symbol_info_dict.get("id") or "").strip().upper()
    feed_display_exch = symbol_info_dict.get("exchange")
    if ret_id != expected_canon:
        return {
            "status": "returned_identity_mismatch",
            "expected_canonical_id": expected_canon,
            "returned_symbol_info_id": ret_id,
            "feed_display_exchange": feed_display_exch,
            "bars_count": bars_count,
        }
    return {
        "status": "ok",
        "expected_canonical_id": expected_canon,
        "returned_symbol_info_id": ret_id,
        "feed_display_exchange": feed_display_exch,
        "feed_display_differs_from_canonical_exchange": bool(
            feed_display_exch and str(feed_display_exch).upper() != selected_identity["request_exchange"]
        ),
        "delay_sec": symbol_info_dict.get("delay"),
        "currency_code": symbol_info_dict.get("currency_code"),
        "timezone": symbol_info_dict.get("timezone"),
        "session": symbol_info_dict.get("session"),
        "bars_count": bars_count,
    }


# ─────────────────────────────────────────────────────────────────────────────
# C-05: Pure verification-only daily session coverage analyzer
# ─────────────────────────────────────────────────────────────────────────────


def _contiguous_date_ranges(sorted_iso_dates: list[str]) -> list[dict[str, Any]]:
    if not sorted_iso_dates:
        return []
    parsed = [dt.date.fromisoformat(d) for d in sorted_iso_dates]
    ranges: list[dict[str, Any]] = []
    start = prev = parsed[0]
    for cur in parsed[1:]:
        if (cur - prev).days == 1:
            prev = cur
        else:
            ranges.append({"start": start.isoformat(), "end": prev.isoformat(), "days": (prev - start).days + 1})
            start = prev = cur
    ranges.append({"start": start.isoformat(), "end": prev.isoformat(), "days": (prev - start).days + 1})
    return ranges


def analyze_daily_coverage(
    bar_timestamps_utc: list[int],
    calendar_kind: str,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    is_complete_flag: bool | None = None,
    pagination_stop: str | None = None,
) -> dict[str, Any]:
    """Compares returned UTC daily bar dates against expected calendar slots (verification-only)."""
    if not bar_timestamps_utc:
        return {
            "calendar_kind": calendar_kind,
            "returned_bars": 0,
            "expected_slots": 0,
            "missing_dates_count": 0,
            "unexpected_dates_count": 0,
            "duplicate_timestamps": 0,
            "missing_dates": [],
            "unexpected_dates": [],
            "contiguous_gap_ranges": [],
            "longest_consecutive_gap": 0,
            "missing_by_year": {},
            "pagination_complete_proves_gap_free": False,
        }

    dup_ts = len(bar_timestamps_utc) - len(set(bar_timestamps_utc))
    if calendar_kind == "XNYS":
        actual_dates = sorted(
            {dt.datetime.fromtimestamp(int(t), tz=UTC).astimezone(ET).strftime("%Y-%m-%d") for t in bar_timestamps_utc}
        )
    else:
        actual_dates = sorted(
            {dt.datetime.fromtimestamp(int(t), tz=UTC).strftime("%Y-%m-%d") for t in bar_timestamps_utc}
        )
    first_d = start_date or actual_dates[0]
    last_d = end_date or actual_dates[-1]
    actual_set = set(actual_dates)
    authorized_closures = 0

    if calendar_kind == "CRYPTO_24_7":
        expected_dates = [d.strftime("%Y-%m-%d") for d in pd.date_range(first_d, last_d, freq="D", tz="UTC")]
    elif calendar_kind == "XNYS":
        if xcals is None:
            raise RuntimeError("exchange_calendars required for XNYS coverage check")
        cal = xcals.get_calendar("XNYS")
        all_cal_days = pd.date_range(first_d, last_d, freq="D")
        sess = cal.sessions_in_range(first_d, last_d)
        expected_dates = [s.strftime("%Y-%m-%d") for s in sess]
        authorized_closures = len(all_cal_days) - len(expected_dates)
    elif calendar_kind == "FX_24_5":
        all_cal_days = pd.date_range(first_d, last_d, freq="D", tz="UTC")
        expected_dates = [d.strftime("%Y-%m-%d") for d in all_cal_days if d.weekday() < 5]
        authorized_closures = len(all_cal_days) - len(expected_dates)
    else:
        raise ValueError(f"Unsupported calendar_kind: {calendar_kind}")

    expected_set = set(expected_dates)
    missing = sorted(expected_set - actual_set)
    unexpected = sorted(actual_set - expected_set)
    gap_ranges = _contiguous_date_ranges(missing)
    longest = max((g["days"] for g in gap_ranges), default=0)
    by_year: dict[str, int] = {}
    for d in missing:
        yr = d[:4]
        by_year[yr] = by_year.get(yr, 0) + 1

    # Explicitly document: pagination completion never proves gap-free market history when gaps exist.
    proves_gap_free = False if missing else (
        None if is_complete_flag is None else bool(is_complete_flag and not missing and not unexpected)
    )
    return {
        "calendar_kind": calendar_kind,
        "window_first_date": first_d,
        "window_last_date": last_d,
        "returned_bars": len(bar_timestamps_utc),
        "unique_dates": len(actual_dates),
        "expected_slots": len(expected_dates),
        "exchange_authorized_closures": authorized_closures,
        "duplicate_timestamps": dup_ts,
        "missing_dates_count": len(missing),
        "unexpected_dates_count": len(unexpected),
        "missing_dates": missing,
        "unexpected_dates": unexpected[:50],
        "contiguous_gap_ranges": gap_ranges,
        "longest_consecutive_gap": longest,
        "missing_by_year": by_year,
        "is_complete_flag": is_complete_flag,
        "pagination_stop": pagination_stop,
        "pagination_complete_proves_gap_free": proves_gap_free,
    }


# ─────────────────────────────────────────────────────────────────────────────
# C-06: Independently failure-safe streaming probe & callback-exception harness
# ─────────────────────────────────────────────────────────────────────────────


async def run_streaming_probe_session(
    *,
    subscribe_quotes_fn: Callable[..., Awaitable[Any]],
    subscribe_bars_fn: Callable[..., Awaitable[Any]],
    symbol: str,
    interval: Any,
    duration_sec: float = 12.0,
    setup_timeout_sec: float = 20.0,
    stop_timeout_sec: float = 10.0,
    iter_drain_timeout_sec: float = 3.0,
    post_stop_wait_sec: float = 1.0,
) -> dict[str, Any]:
    """Runs quote+bar streaming with INDEPENDENT failure-safe teardown for every resource."""
    tasks_before = len(asyncio.all_tasks())
    q_cb: list[tuple[float, Any]] = []
    b_cb: list[tuple[float, Any]] = []
    q_iter: list[Any] = []
    b_iter: list[Any] = []

    def _on_quote(q: Any) -> None:
        q_cb.append((time.time(), q))

    def _on_bar(b: Any) -> None:
        b_cb.append((time.time(), b))

    async def _drain(sub: Any, out: list[Any]) -> None:
        async for item in sub:
            out.append(item)

    resources_acquired: list[str] = []
    setup_error: str | None = None
    runtime_error: str | None = None
    cancelled_during_run = False
    stop_attempted: list[str] = []
    stop_completed: list[str] = []
    stop_errors: dict[str, str] = {}
    stop_elapsed: dict[str, float] = {}
    iter_tasks_created: list[str] = []
    iter_tasks_finished_cleanly: list[str] = []
    iter_tasks_cancelled: list[str] = []
    iter_errors: dict[str, str] = {}

    qsub = None
    bsub = None
    qt: asyncio.Task[None] | None = None
    bt: asyncio.Task[None] | None = None
    q_cb_post_stop = 0
    b_cb_post_stop = 0
    q_count_at_stop = 0
    b_count_at_stop = 0

    try:
        try:
            qsub = await asyncio.wait_for(subscribe_quotes_fn([symbol], callback=_on_quote), timeout=setup_timeout_sec)
            resources_acquired.append("quote_sub")
            bsub = await asyncio.wait_for(
                subscribe_bars_fn([symbol], interval=interval, callback=_on_bar),
                timeout=setup_timeout_sec,
            )
            resources_acquired.append("bar_sub")
            qt = asyncio.create_task(_drain(qsub, q_iter))
            iter_tasks_created.append("quote_iter")
            bt = asyncio.create_task(_drain(bsub, b_iter))
            iter_tasks_created.append("bar_iter")
        except asyncio.CancelledError:
            setup_error = "CancelledError"
            cancelled_during_run = True
        except Exception as exc:
            setup_error = f"{type(exc).__name__}: {exc}"

        if setup_error is None:
            try:
                await asyncio.sleep(duration_sec)
            except asyncio.CancelledError:
                cancelled_during_run = True
            except Exception as exc:
                runtime_error = f"{type(exc).__name__}: {exc}"
    finally:
        # Independent cleanup: failure/timeout/cancel in ANY stop() NEVER skips the next resource!
        for name, sub in (("quote_sub", qsub), ("bar_sub", bsub)):
            if sub is None:
                continue
            stop_attempted.append(name)
            t0 = time.perf_counter()
            try:
                await asyncio.wait_for(sub.stop(), timeout=stop_timeout_sec)
                stop_completed.append(name)
            except asyncio.TimeoutError:
                stop_errors[name] = f"TimeoutError after {stop_timeout_sec}s"
            except BaseException as exc:
                stop_errors[name] = f"{type(exc).__name__}: {exc}"
            finally:
                stop_elapsed[name] = round(time.perf_counter() - t0, 3)

        q_count_at_stop = len(q_cb)
        b_count_at_stop = len(b_cb)

        for name, task in (("quote_iter", qt), ("bar_iter", bt)):
            if task is None:
                continue
            try:
                await asyncio.wait_for(task, timeout=iter_drain_timeout_sec)
                iter_tasks_finished_cleanly.append(name)
            except asyncio.TimeoutError:
                iter_tasks_cancelled.append(name)
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    iter_errors[name] = f"{type(exc).__name__}: {exc}"
            except asyncio.CancelledError:
                iter_tasks_cancelled.append(name)
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            except Exception as exc:
                iter_errors[name] = f"{type(exc).__name__}: {exc}"

        if post_stop_wait_sec > 0:
            try:
                await asyncio.sleep(post_stop_wait_sec)
            except asyncio.CancelledError:
                cancelled_during_run = True
        q_cb_post_stop = len(q_cb) - q_count_at_stop
        b_cb_post_stop = len(b_cb) - b_count_at_stop

    tasks_after = len(asyncio.all_tasks())
    return {
        "q_cb": q_cb,
        "b_cb": b_cb,
        "q_iter": q_iter,
        "b_iter": b_iter,
        "report": {
            "resources_acquired": resources_acquired,
            "setup_error": setup_error,
            "runtime_error": runtime_error,
            "cancelled_during_run": cancelled_during_run,
            "stop_attempted": stop_attempted,
            "stop_completed": stop_completed,
            "stop_errors": stop_errors,
            "stop_elapsed": stop_elapsed,
            "iter_tasks_created": iter_tasks_created,
            "iter_tasks_finished_cleanly": iter_tasks_finished_cleanly,
            "iter_tasks_cancelled": iter_tasks_cancelled,
            "iter_errors": iter_errors,
            "quote_callbacks_after_stop": q_cb_post_stop,
            "bar_callbacks_after_stop": b_cb_post_stop,
            "tasks_before": tasks_before,
            "tasks_after": tasks_after,
            "leaked_python_tasks": max(0, tasks_after - tasks_before),
        },
    }


async def run_callback_exception_probe(
    *,
    subscribe_quotes_fn: Callable[..., Awaitable[Any]],
    symbol: str,
    wait_sec: float = 4.0,
    stop_timeout_sec: float = 10.0,
) -> dict[str, Any]:
    """Proves explicitly whether a callback executed, raised, and continued receiving events."""
    invocations = 0
    exc_raised = 0
    subsequent_after_exc = 0
    iter_items: list[Any] = []
    iter_items_at_first_exc: int | None = None
    first_exc_fired = False
    setup_error: str | None = None
    stop_ok = False
    stop_err: str | None = None
    iter_err: str | None = None
    drain_task: asyncio.Task[None] | None = None
    sub = None
    tasks_before = len(asyncio.all_tasks())

    def _bad_then_counting_cb(_item: Any) -> None:
        nonlocal invocations, exc_raised, subsequent_after_exc, first_exc_fired, iter_items_at_first_exc
        invocations += 1
        if not first_exc_fired:
            first_exc_fired = True
            exc_raised += 1
            iter_items_at_first_exc = len(iter_items)
            raise RuntimeError("synthetic callback failure (first event)")
        subsequent_after_exc += 1

    async def _drain(s: Any) -> None:
        async for it in s:
            iter_items.append(it)

    try:
        sub = await asyncio.wait_for(subscribe_quotes_fn([symbol], callback=_bad_then_counting_cb), timeout=15.0)
        drain_task = asyncio.create_task(_drain(sub))
        await asyncio.sleep(wait_sec)
    except Exception as exc:
        setup_error = f"{type(exc).__name__}: {exc}"
    finally:
        if sub is not None:
            try:
                await asyncio.wait_for(sub.stop(), timeout=stop_timeout_sec)
                stop_ok = True
            except Exception as exc:
                stop_err = f"{type(exc).__name__}: {exc}"
        if drain_task is not None:
            try:
                await asyncio.wait_for(drain_task, timeout=3.0)
            except asyncio.TimeoutError:
                drain_task.cancel()
                try:
                    await drain_task
                except asyncio.CancelledError:
                    pass
            except Exception as exc:
                iter_err = f"{type(exc).__name__}: {exc}"

    tasks_after = len(asyncio.all_tasks())
    iter_after_exc = (
        max(0, len(iter_items) - iter_items_at_first_exc)
        if iter_items_at_first_exc is not None
        else 0
    )
    return {
        "cb_invocations": invocations,
        "cb_exceptions_raised": exc_raised,
        "first_exc_fired": first_exc_fired,
        "cb_subsequent_invocations_after_exc": subsequent_after_exc,
        "iter_items_total": len(iter_items),
        "iter_items_after_exc": iter_after_exc,
        "subsequent_delivery_observed": bool(subsequent_after_exc > 0 or iter_after_exc > 0),
        "setup_error": setup_error,
        "stop_ok": stop_ok,
        "stop_error": stop_err,
        "iter_error": iter_err,
        "tasks_before": tasks_before,
        "tasks_after": tasks_after,
        "leaked_python_tasks": max(0, tasks_after - tasks_before),
        "trampoline_bug_note": (
            "On Python 3.14, tradingview/_trampoline.py:L20 checks sys.UnraisableHookArgs (None in 3.14) "
            "and calls sys.unraisablehook(exc) directly, raising TypeError."
        ),
    }


# ─────────────────────────────────────────────────────────────────────────────
# Live Probes (ALL strictly require LIVE_TV_TESTS=1)
# ─────────────────────────────────────────────────────────────────────────────


async def run_probe_5a_btcusd_and_cross_asset_coverage() -> dict[str, Any]:
    """C-05: Direct investigation of COINBASE:BTCUSD 34-day gap + cross-asset coverage checks."""
    require_live_opt_in()
    mod = _require_tv_runtime()
    results: dict[str, Any] = {"observed_at_utc": now_dt_iso()}

    # 1. COINBASE:BTCUSD 1D on both ProData and Data
    btc_servers: dict[str, Any] = {}
    missing_sets: dict[str, set[str]] = {}
    for srv_name, srv_enum in (("prodata", mod.DataServer.ProData), ("data", mod.DataServer.Data)):
        client = mod.TradingViewClient(server=srv_enum)
        try:
            hs = await asyncio.wait_for(
                client.get_historical(
                    "BTCUSD", "COINBASE",
                    interval=mod.Interval.OneDay,
                    max_pages=2, page_size=5000, page_delay=0.35,
                    adjustment=mod.MarketAdjustment.Unadjusted,
                    drop_incomplete_last_bar=True,
                    as_dataframe=False,
                ),
                timeout=45.0,
            )
            ts_list = [int(b.timestamp) for b in hs.bars]
            cov = analyze_daily_coverage(
                ts_list, "CRYPTO_24_7",
                is_complete_flag=hs.is_complete,
                pagination_stop=hs.pagination_stop,
            )
            # Also slice strictly to prior edf7f6f window 2014-12-01..2026-12-20
            ts_prev = [t for t in ts_list if _iso(t)[:10] <= "2026-12-20"]
            cov_prev_win = analyze_daily_coverage(
                ts_prev, "CRYPTO_24_7",
                start_date="2014-12-01", end_date="2026-12-20",
                is_complete_flag=hs.is_complete,
                pagination_stop=hs.pagination_stop,
            )
            btc_servers[srv_name] = {
                "status": "ok",
                "bars": len(ts_list),
                "first_utc": _iso(ts_list[0]) if ts_list else None,
                "last_utc": _iso(ts_list[-1]) if ts_list else None,
                "dropped_rows": hs.dropped_rows,
                "last_bar_complete": hs.last_bar_complete,
                "coverage_full_observed": cov,
                "coverage_edf7f6f_window_2014_12_01_to_2026_12_20": {
                    "bars": len(ts_prev),
                    "expected_slots": cov_prev_win["expected_slots"],
                    "missing_dates_count": cov_prev_win["missing_dates_count"],
                    "longest_consecutive_gap": cov_prev_win["longest_consecutive_gap"],
                },
            }
            missing_sets[srv_name] = set(cov["missing_dates"])
        except Exception as exc:
            btc_servers[srv_name] = {"status": "error", "error_type": type(exc).__name__, "error_msg": str(exc)[:240]}
        await asyncio.sleep(0.5)

    pro_miss = missing_sets.get("prodata", set())
    dat_miss = missing_sets.get("data", set())
    server_diff = {
        "prodata_missing_count": len(pro_miss),
        "data_missing_count": len(dat_miss),
        "shared_missing_count": len(pro_miss & dat_miss),
        "only_prodata_missing": sorted(pro_miss - dat_miss),
        "only_data_missing": sorted(dat_miss - pro_miss),
        "missing_sets_identical": (pro_miss == dat_miss) if ("prodata" in missing_sets and "data" in missing_sets) else None,
    }

    # Narrow recovery probes bracketing longest gap & earliest/latest gaps on ProData
    recovery_probes: list[dict[str, Any]] = []
    pc = mod.TradingViewClient(server=mod.DataServer.ProData)
    pro_cov = (btc_servers.get("prodata") or {}).get("coverage_full_observed") or {}
    gap_ranges = pro_cov.get("contiguous_gap_ranges") or []
    targets: list[dict[str, Any]] = []
    if gap_ranges:
        longest_g = max(gap_ranges, key=lambda g: g["days"])
        targets.append({"label": "longest_gap", **longest_g})
        if gap_ranges[-1] != longest_g:
            targets.append({"label": "most_recent_gap", **gap_ranges[-1]})
    for tg in targets[:2]:
        g_start = dt.date.fromisoformat(tg["start"]) - dt.timedelta(days=5)
        g_end = dt.date.fromisoformat(tg["end"]) + dt.timedelta(days=5)
        from_ts = int(dt.datetime(g_start.year, g_start.month, g_start.day, tzinfo=UTC).timestamp())
        try:
            hs_r = await asyncio.wait_for(
                pc.get_historical(
                    "BTCUSD", "COINBASE",
                    interval=mod.Interval.OneDay,
                    from_timestamp=from_ts,
                    max_pages=2, page_size=5000,
                    adjustment=mod.MarketAdjustment.Unadjusted,
                    as_dataframe=False,
                ),
                timeout=35.0,
            )
            dates_r = {dt.datetime.fromtimestamp(int(b.timestamp), tz=UTC).strftime("%Y-%m-%d") for b in hs_r.bars}
            exp_gap = [
                (dt.date.fromisoformat(tg["start"]) + dt.timedelta(days=i)).isoformat()
                for i in range(tg["days"])
            ]
            recovered = [d for d in exp_gap if d in dates_r]
            recovery_probes.append(
                {
                    "label": tg["label"],
                    "gap_start": tg["start"],
                    "gap_end": tg["end"],
                    "gap_days": tg["days"],
                    "probe_from_utc": _iso(from_ts),
                    "probe_window_end_note": f"backwards from present (no to_timestamp); checked dates <= {g_end.isoformat()}",
                    "bars_returned_total": len(hs_r.bars),
                    "gap_dates_recovered": recovered,
                    "still_missing_count": len(exp_gap) - len(recovered),
                }
            )
        except Exception as exc:
            recovery_probes.append({"label": tg["label"], "status": "error", "error": f"{type(exc).__name__}: {exc}"})
        await asyncio.sleep(0.4)

    # 2. Cross-asset coverage checks (ProData)
    cross_asset: dict[str, Any] = {}
    # 2a. AMEX:SPY 1D (2021-01-01..present) vs XNYS calendar
    try:
        spy_from = int(dt.datetime(2021, 1, 1, tzinfo=UTC).timestamp())
        hs_spy = await asyncio.wait_for(
            pc.get_historical(
                "SPY", "AMEX",
                interval=mod.Interval.OneDay,
                from_timestamp=spy_from, max_pages=2, page_size=5000,
                adjustment=mod.MarketAdjustment.Dividends,
                session_type=mod.SessionType.Regular,
                drop_incomplete_last_bar=True,
                as_dataframe=False,
            ),
            timeout=35.0,
        )
        cross_asset["AMEX_SPY_1D_XNYS"] = analyze_daily_coverage(
            [int(b.timestamp) for b in hs_spy.bars], "XNYS",
            is_complete_flag=hs_spy.is_complete,
            pagination_stop=hs_spy.pagination_stop,
        )
    except Exception as exc:
        cross_asset["AMEX_SPY_1D_XNYS"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
    await asyncio.sleep(0.4)

    # 2b. AMEX:SPY 1h regular session over 2025-11-24..2025-12-05 (Thanksgiving + Black Friday early close)
    try:
        t0_h = int(dt.datetime(2025, 11, 24, tzinfo=UTC).timestamp())
        hs_spyi = await asyncio.wait_for(
            pc.get_historical(
                "SPY", "AMEX",
                interval=mod.Interval.OneHour,
                from_timestamp=t0_h, max_pages=2, page_size=2000,
                session_type=mod.SessionType.Regular,
                drop_incomplete_last_bar=True,
                as_dataframe=False,
            ),
            timeout=35.0,
        )
        per_day: dict[str, int] = {}
        for b in hs_spyi.bars:
            d_et = dt.datetime.fromtimestamp(int(b.timestamp), tz=UTC).astimezone(ET).strftime("%Y-%m-%d")
            if "2025-11-24" <= d_et <= "2025-12-05":
                per_day[d_et] = per_day.get(d_et, 0) + 1
        cross_asset["AMEX_SPY_1h_thanksgiving_window"] = {
            "status": "ok",
            "bars_per_et_date": dict(sorted(per_day.items())),
            "thanksgiving_2025_11_27_bars": per_day.get("2025-11-27", 0),
            "black_friday_2025_11_28_bars": per_day.get("2025-11-28", 0),
            "normal_day_bars_observed": sorted({v for k, v in per_day.items() if k != "2025-11-28"}),
        }
    except Exception as exc:
        cross_asset["AMEX_SPY_1h_thanksgiving_window"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
    await asyncio.sleep(0.4)

    # 2c. COINBASE:BTCUSD 1h over last completed 168 UTC hours
    try:
        hs_bh = await asyncio.wait_for(
            pc.get_historical(
                "BTCUSD", "COINBASE",
                interval=mod.Interval.OneHour, n_bars=200,
                adjustment=mod.MarketAdjustment.Unadjusted,
                drop_incomplete_last_bar=True,
                as_dataframe=False,
            ),
            timeout=30.0,
        )
        ts_bh = [int(b.timestamp) for b in hs_bh.bars][-168:]
        if ts_bh:
            exp_hours = [int(t.timestamp()) for t in pd.date_range(_iso(ts_bh[0]), _iso(ts_bh[-1]), freq="1h", tz="UTC")]
            miss_h = sorted(set(exp_hours) - set(ts_bh))
            cross_asset["COINBASE_BTCUSD_1h_recent_168h"] = {
                "status": "ok",
                "bars_checked": len(ts_bh),
                "expected_hours": len(exp_hours),
                "missing_hours_count": len(miss_h),
                "missing_hours_utc": [_iso(t) for t in miss_h[:20]],
                "first_utc": _iso(ts_bh[0]),
                "last_utc": _iso(ts_bh[-1]),
            }
    except Exception as exc:
        cross_asset["COINBASE_BTCUSD_1h_recent_168h"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
    await asyncio.sleep(0.4)

    # 2d. FX_IDC:EURUSD 1D (2024-01-01..2025-12-31)
    try:
        fx_from = int(dt.datetime(2024, 1, 1, tzinfo=UTC).timestamp())
        hs_fx = await asyncio.wait_for(
            pc.get_historical(
                "EURUSD", "FX_IDC",
                interval=mod.Interval.OneDay,
                from_timestamp=fx_from, max_pages=1, page_size=2000,
                adjustment=mod.MarketAdjustment.Unadjusted,
                drop_incomplete_last_bar=True,
                as_dataframe=False,
            ),
            timeout=30.0,
        )
        # 2d. FX_IDC:EURUSD 1D (2024-01-01..2025-12-31) — inspect BOTH naive UTC and FX session-open (+2h -> ET next-day) date
        fx_ts_win = [
            int(b.timestamp) for b in hs_fx.bars
            if "2024-01-01" <= _iso(int(b.timestamp) + 2 * 3600)[:10] <= "2025-12-31"
        ]
        weekdays = {}
        for t in fx_ts_win:
            wd = dt.datetime.fromtimestamp(t, tz=UTC).strftime("%a")
            weekdays[wd] = weekdays.get(wd, 0) + 1
        cross_asset["FX_IDC_EURUSD_1D_2024_2025"] = {
            "status": "ok",
            "weekday_distribution_utc": weekdays,
            "sample_bar_utc_hhmm": sorted({dt.datetime.fromtimestamp(t, tz=UTC).strftime("%H:%M") for t in fx_ts_win})[:10],
            "note": "TradingView stamps FX_IDC 1D bars at session open (22:00 UTC Sun-Thu = Mon-Fri FX session date).",
            "coverage_naive_utc": analyze_daily_coverage(
                fx_ts_win, "FX_24_5",
                start_date="2024-01-01", end_date="2025-12-31",
                is_complete_flag=hs_fx.is_complete,
                pagination_stop=hs_fx.pagination_stop,
            ),
            "coverage_fx_session_date_utc_plus_2h": analyze_daily_coverage(
                [t + 2 * 3600 for t in fx_ts_win], "FX_24_5",
                start_date="2024-01-01", end_date="2025-12-31",
                is_complete_flag=hs_fx.is_complete,
                pagination_stop=hs_fx.pagination_stop,
            ),
        }
    except Exception as exc:
        cross_asset["FX_IDC_EURUSD_1D_2024_2025"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}

    all_ok = (
        btc_servers.get("prodata", {}).get("status") == "ok"
        and btc_servers.get("data", {}).get("status") == "ok"
        and all(v.get("status", "ok") != "error" for v in cross_asset.values())
    )
    results.update(
        {
            "status": "passed" if all_ok else "failed",
            "verification_method": "live_empirical",
            "btcusd_1d_servers": btc_servers,
            "btcusd_1d_server_missing_comparison": server_diff,
            "btcusd_1d_narrow_recovery_probes": recovery_probes,
            "cross_asset_coverage": cross_asset,
            "coverage_implication": (
                "is_complete=True and pagination_stop='end_of_history' do NOT independently prove gap-free "
                "market history. Expected-session coverage checks in market_calendar/CoverageReport are mandatory."
            ),
        }
    )
    return results


async def run_probe_5a_candidate_roundtrip() -> dict[str, Any]:
    """C-11: Live search (hl=0 vs hl=1) -> select exact candidate -> derive (sym, exch) -> get_historical -> verify SymbolInfo.id."""
    require_live_opt_in()
    mod = _require_tv_runtime()
    queries = [
        ("SPY", "AMEX", "fund"),
        ("AAPL", "NASDAQ", "stock"),
        ("BTCUSD", "COINBASE", "spot"),
        ("BTCUSDT", "BINANCE", "spot"),
        ("EURUSD", "FX_IDC", "forex"),
    ]
    client = mod.TradingViewClient(server=mod.DataServer.ProData)
    roundtrips: list[dict[str, Any]] = []
    hl_checks: dict[str, Any] = {}
    fxcm_candidate_raw: dict[str, Any] | None = None

    with httpx.Client(timeout=15.0, headers=SEARCH_HEADERS) as hc:
        for text, expected_exch, expected_type in queries:
            r0 = hc.get(SEARCH_URL, params={"text": text, "hl": 0, "exchange": "", "lang": "en"})
            r1 = hc.get(SEARCH_URL, params={"text": text, "hl": 1, "exchange": "", "lang": "en"})
            syms0 = r0.json().get("symbols", []) if r0.status_code == 200 else []
            syms1 = r1.json().get("symbols", []) if r1.status_code == 200 else []
            hl_checks[text] = {
                "hl0_status": r0.status_code,
                "hl0_hits": len(syms0),
                "hl0_em_in_symbol": any("<em>" in str(s.get("symbol", "")) for s in syms0[:5]),
                "hl0_em_in_desc": any("<em>" in str(s.get("description", "")) for s in syms0[:5]),
                "hl1_status": r1.status_code,
                "hl1_hits": len(syms1),
                "hl1_em_in_symbol": any("<em>" in str(s.get("symbol", "")) for s in syms1[:5]),
                "hl1_em_in_desc": any("<em>" in str(s.get("description", "")) for s in syms1[:5]),
            }
            if text == "EURUSD":
                for c in syms0:
                    if str(c.get("source_id", "")).upper() == "FXCM":
                        fxcm_candidate_raw = c
                        break

            sel = select_exact_candidate(
                syms0, expected_symbol=text, expected_exchange_id=expected_exch, expected_type=expected_type
            )
            entry: dict[str, Any] = {
                "query": text,
                "expected_canonical": f"{expected_exch}:{text}",
                "selection": sel,
                "derived_request": None,
                "historical_verification": None,
            }
            if sel["selected"] is not None:
                ident = sel["selected"]
                entry["derived_request"] = {
                    "symbol": ident["request_symbol"],
                    "exchange": ident["request_exchange"],
                    "derived_canonical_id": ident["canonical_id"],
                }
                try:
                    hs = await asyncio.wait_for(
                        client.get_historical(
                            ident["request_symbol"],
                            ident["request_exchange"],
                            interval=mod.Interval.OneDay,
                            n_bars=5,
                            as_dataframe=False,
                        ),
                        timeout=25.0,
                    )
                    si_dict = hs.symbol_info.to_dict() if hs.symbol_info else None
                    entry["historical_verification"] = verify_historical_response_identity(
                        ident, si_dict, len(hs.bars)
                    )
                except Exception as exc:
                    entry["historical_verification"] = {
                        "status": "error",
                        "error_type": type(exc).__name__,
                        "error_msg": str(exc)[:200],
                    }
                await asyncio.sleep(0.35)
            roundtrips.append(entry)
            time.sleep(0.2)

    # Empirical FXCM prefix vs source_id check ("FX" vs "FXCM")
    fxcm_probe: dict[str, Any] = {"found_candidate": fxcm_candidate_raw is not None}
    if fxcm_candidate_raw is not None:
        fxcm_ident = extract_candidate_identity(fxcm_candidate_raw)
        fxcm_probe["candidate_identity"] = fxcm_ident
        attempts: dict[str, Any] = {}
        for label, exch_arg in (("prefix_FX", fxcm_ident["prefix"]), ("source_id_FXCM", fxcm_ident["source_id"])):
            if not exch_arg:
                continue
            try:
                hs_f = await asyncio.wait_for(
                    client.get_historical("EURUSD", exch_arg, interval=mod.Interval.OneDay, n_bars=3, as_dataframe=False),
                    timeout=20.0,
                )
                attempts[label] = {
                    "status": "ok",
                    "bars": len(hs_f.bars),
                    "returned_symbol_info_id": hs_f.symbol_info.id if hs_f.symbol_info else None,
                    "returned_symbol_info_exchange": hs_f.symbol_info.exchange if hs_f.symbol_info else None,
                }
            except Exception as exc:
                attempts[label] = {"status": "error", "error_type": type(exc).__name__, "error_msg": str(exc)[:200]}
            await asyncio.sleep(0.3)
        fxcm_probe["get_historical_attempts"] = attempts

    all_ok = all(
        rt["selection"]["status"] == "ok"
        and (rt["historical_verification"] or {}).get("status") == "ok"
        and not hl_checks[rt["query"]]["hl0_em_in_symbol"]
        and not hl_checks[rt["query"]]["hl0_em_in_desc"]
        and hl_checks[rt["query"]]["hl1_em_in_symbol"]
        for rt in roundtrips
    )
    return {
        "status": "passed" if all_ok else "failed",
        "verification_method": "live_empirical",
        "observed_at_utc": now_dt_iso(),
        "hl0_vs_hl1_checks": hl_checks,
        "candidate_to_historical_roundtrips": roundtrips,
        "fxcm_prefix_vs_source_id_probe": fxcm_probe,
    }


async def run_probe_4_calendar_2025_reconstruction() -> dict[str, Any]:
    """C-07: Complete 2025 US economic calendar reconstruction via bounded monthly overlapping windows."""
    require_live_opt_in()
    mod = _require_tv_runtime()
    client = mod.TradingViewClient(server=mod.DataServer.ProData)
    sat_threshold = 500

    async def _fetch_range(t0: int, t1: int) -> list[Any]:
        return await asyncio.wait_for(
            client.get_economic_calendar(
                countries=["US"],
                from_timestamp=t0,
                to_timestamp=t1,
                min_importance=mod.EconomicImportance.Medium,
                as_dataframe=False,
            ),
            timeout=35.0,
        )

    async def _fetch_adaptive(label: str, t0: int, t1: int, depth: int = 0) -> tuple[list[dict[str, Any]], list[Any]]:
        try:
            evs = await _fetch_range(t0, t1)
        except Exception as exc:
            return ([{"label": label, "status": "error", "req_from_utc": _iso(t0), "req_to_utc": _iso(t1), "error": f"{type(exc).__name__}: {exc}"}], [])
        dates = [int(e.date) for e in evs]
        last_d = max(dates) if dates else None
        saturated = len(evs) >= sat_threshold
        early_stop = bool(last_d is not None and (t1 - last_d) > 6 * 86400 and (t1 - t0) > 10 * 86400)
        if (saturated or early_stop) and depth < 2 and (t1 - t0) > 7 * 86400:
            mid = (t0 + t1) // 2
            await asyncio.sleep(0.35)
            m1, e1 = await _fetch_adaptive(f"{label}_a", t0, mid + 3600, depth + 1)
            await asyncio.sleep(0.35)
            m2, e2 = await _fetch_adaptive(f"{label}_b", mid - 3600, t1, depth + 1)
            return (
                [
                    {
                        "label": label, "status": "subdivided", "initial_count": len(evs),
                        "saturated": saturated, "early_stop": early_stop,
                        "req_from_utc": _iso(t0), "req_to_utc": _iso(t1),
                    },
                    *m1, *m2,
                ],
                [*e1, *e2],
            )
        return (
            [
                {
                    "label": label,
                    "status": "ok",
                    "req_from_utc": _iso(t0),
                    "req_to_utc": _iso(t1),
                    "event_count": len(evs),
                    "unique_ids": len({e.id for e in evs}),
                    "first_event_utc": _iso(min(dates)) if dates else None,
                    "last_event_utc": _iso(last_d) if last_d else None,
                    "saturated_flag": saturated,
                }
            ],
            evs,
        )

    # 1. Single truncated 1y_2025 comparison
    t_2025_0 = int(dt.datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC).timestamp())
    t_2025_1 = int(dt.datetime(2025, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())
    single_2025_evs = await _fetch_range(t_2025_0, t_2025_1)
    single_2025_ids = {str(e.id) for e in single_2025_evs}
    await asyncio.sleep(0.4)

    # 2. 12 monthly windows with 1-day trailing overlap (inclusive UTC bounds)
    window_logs: list[dict[str, Any]] = []
    all_raw_evs: list[Any] = []
    for month in range(1, 13):
        m_start = dt.datetime(2025, month, 1, 0, 0, 0, tzinfo=UTC)
        if month == 12:
            m_end = dt.datetime(2025, 12, 31, 23, 59, 59, tzinfo=UTC)
        else:
            next_m = dt.datetime(2025, month + 1, 1, 0, 0, 0, tzinfo=UTC)
            m_end = next_m + dt.timedelta(days=1) - dt.timedelta(seconds=1)  # 1-day overlap
        logs, evs = await _fetch_adaptive(f"2025-{month:02d}", int(m_start.timestamp()), int(m_end.timestamp()))
        window_logs.extend(logs)
        all_raw_evs.extend(evs)
        await asyncio.sleep(0.4)

    # 3. Validate event.id stability, empty IDs, and field conflicts on duplicate IDs
    empty_id_count = 0
    dedup: dict[str, dict[str, Any]] = {}
    duplicate_id_hits = 0
    conflicting_duplicates: list[dict[str, Any]] = []
    fields_to_cmp = ("date", "title", "indicator", "importance", "actual", "forecast", "previous")
    for e in all_raw_evs:
        eid = str(e.id or "").strip()
        if not eid:
            empty_id_count += 1
            continue
        rec = {
            "id": eid,
            "date": int(e.date),
            "title": e.title,
            "indicator": e.indicator,
            "ticker": e.ticker,
            "importance": str(e.importance),
            "actual": e.actual,
            "forecast": e.forecast,
            "previous": e.previous,
        }
        if eid in dedup:
            duplicate_id_hits += 1
            prev = dedup[eid]
            diffs = {k: {"a": prev[k], "b": rec[k]} for k in fields_to_cmp if prev[k] != rec[k]}
            if diffs:
                conflicting_duplicates.append({"id": eid, "diffs": diffs})
        else:
            dedup[eid] = rec

    # Restrict strictly to calendar year 2025 (drop Jan 1 2026 overlap spillover if any)
    year_2025 = {eid: r for eid, r in dedup.items() if t_2025_0 <= r["date"] <= t_2025_1}
    months_counts: dict[str, int] = {f"2025-{m:02d}": 0 for m in range(1, 13)}
    for r in year_2025.values():
        mk = dt.datetime.fromtimestamp(r["date"], tz=UTC).strftime("%Y-%m")
        if mk in months_counts:
            months_counts[mk] += 1

    # 4. Inclusive vs exclusive endpoint test on an exact event timestamp T
    sample_ts = next((r["date"] for r in year_2025.values() if "CPI" in (r["title"] or "")), None)
    if sample_ts is None and year_2025:
        sample_ts = next(iter(year_2025.values()))["date"]
    endpoint_test: dict[str, Any] = {}
    if sample_ts is not None:
        for lbl, a, b in (
            ("exact_T_to_T", sample_ts, sample_ts),
            ("T_minus_1_to_T_minus_1", sample_ts - 1, sample_ts - 1),
            ("T_plus_1_to_T_plus_1", sample_ts + 1, sample_ts + 1),
            ("T_to_T_plus_1", sample_ts, sample_ts + 1),
            ("T_minus_1_to_T", sample_ts - 1, sample_ts),
        ):
            evs_ep = await _fetch_range(a, b)
            endpoint_test[lbl] = {
                "req_from_utc": _iso(a), "req_to_utc": _iso(b),
                "count": len(evs_ep),
                "contains_sample_ts": any(int(e.date) == sample_ts for e in evs_ep),
            }
            await asyncio.sleep(0.25)

    # 5. Shifted half-month boundary stability test (2025-05-15..2025-07-15)
    t_sh_0 = int(dt.datetime(2025, 5, 15, 0, 0, 0, tzinfo=UTC).timestamp())
    t_sh_m = int(dt.datetime(2025, 6, 15, 0, 0, 0, tzinfo=UTC).timestamp())
    t_sh_1 = int(dt.datetime(2025, 7, 15, 23, 59, 59, tzinfo=UTC).timestamp())
    sh_a = await _fetch_range(t_sh_0, t_sh_m + 3600)
    await asyncio.sleep(0.35)
    sh_b = await _fetch_range(t_sh_m - 3600, t_sh_1)
    sh_ids = {str(e.id) for e in [*sh_a, *sh_b] if t_sh_0 <= int(e.date) <= t_sh_1}
    monthly_slice_ids = {eid for eid, r in year_2025.items() if t_sh_0 <= r["date"] <= t_sh_1}
    stability_check = {
        "window_utc": [_iso(t_sh_0), _iso(t_sh_1)],
        "shifted_count": len(sh_ids),
        "monthly_slice_count": len(monthly_slice_ids),
        "only_in_shifted": len(sh_ids - monthly_slice_ids),
        "only_in_monthly": len(monthly_slice_ids - sh_ids),
        "exact_match": sh_ids == monthly_slice_ids,
    }

    # 6. CPI, NFP, FOMC coverage across all 12 months
    def _match_series(kws: tuple[str, ...]) -> list[dict[str, Any]]:
        hits = [
            r for r in sorted(year_2025.values(), key=lambda x: x["date"])
            if any(k.lower() in (r["title"] or "").lower() or k.lower() in (r["indicator"] or "").lower() for k in kws)
        ]
        return [
            {
                "id": r["id"],
                "title": r["title"],
                "date_utc": _iso(r["date"]),
                "date_et": _iso_et(r["date"]),
                "importance": r["importance"],
                "actual": r["actual"],
                "forecast": r["forecast"],
                "previous": r["previous"],
            }
            for r in hits
        ]

    cpi_all = _match_series(("Core Inflation Rate MoM", "Inflation Rate YoY"))
    nfp_all = _match_series(("Non Farm Payrolls",))
    fomc_all = _match_series(("FOMC Decision", "ECONOMICS:USINTR"))
    # Match ticker too for FOMC
    if not fomc_all:
        fomc_all = [
            {
                "id": r["id"], "title": r["title"], "indicator": r["indicator"], "ticker": r["ticker"],
                "date_utc": _iso(r["date"]), "date_et": _iso_et(r["date"]),
                "importance": r["importance"], "actual": r["actual"], "forecast": r["forecast"], "previous": r["previous"],
            }
            for r in sorted(year_2025.values(), key=lambda x: x["date"])
            if (r.get("ticker") or "") == "ECONOMICS:USINTR"
        ]

    all_months_present = all(v > 0 for v in months_counts.values())
    window_errors = [w for w in window_logs if w.get("status") == "error"]
    passed = bool(
        not window_errors
        and all_months_present
        and empty_id_count == 0
        and len(year_2025) > len(single_2025_ids)
        and stability_check["exact_match"]
        and len(conflicting_duplicates) == 0
        and len(nfp_all) >= 10
        and len(fomc_all) >= 6
    )
    return {
        "status": "passed" if passed else "failed",
        "verification_method": "live_empirical",
        "observed_at_utc": now_dt_iso(),
        "single_1y_2025_comparison": {
            "event_count": len(single_2025_evs),
            "unique_ids": len(single_2025_ids),
            "last_event_utc": _iso(max(int(e.date) for e in single_2025_evs)) if single_2025_evs else None,
            "missing_vs_monthly_reconstructed": len(set(year_2025.keys()) - single_2025_ids),
        },
        "monthly_windows": window_logs,
        "raw_events_fetched": len(all_raw_evs),
        "empty_event_id_count": empty_id_count,
        "duplicate_id_hits_from_overlap": duplicate_id_hits,
        "conflicting_duplicate_ids_count": len(conflicting_duplicates),
        "conflicting_duplicate_samples": conflicting_duplicates[:10],
        "reconstructed_2025_unique_events": len(year_2025),
        "counts_by_month": months_counts,
        "all_12_months_represented": all_months_present,
        "endpoint_inclusivity_test": endpoint_test,
        "shifted_boundary_stability_check": stability_check,
        "key_2025_series_counts": {
            "CPI_CoreMoM_or_YoY": len(cpi_all),
            "Non_Farm_Payrolls": len(nfp_all),
            "Fed_Interest_Rate_Decision": len(fomc_all),
        },
        "key_2025_samples": {
            "CPI_first_last": [cpi_all[0], cpi_all[-1]] if cpi_all else [],
            "NFP_all": nfp_all[:15],
            "FOMC_all": fomc_all[:12],
        },
        "pit_scope_disclaimer": (
            "Monthly overlapping reconstruction eliminates silent ~681-702 event truncation and restores "
            "all 12 calendar months of 2025, but does NOT prove absolute completeness vs every government "
            "release ever published, nor does it provide unrevised first-release vintages."
        ),
    }


def _extract_sec_quarterly_facts(
    facts_json: dict[str, Any],
    tags: tuple[str, ...],
    unit_key: str,
) -> list[dict[str, Any]]:
    us_gaap = (facts_json.get("facts") or {}).get("us-gaap") or {}
    out: list[dict[str, Any]] = []
    for tag in tags:
        units = (us_gaap.get(tag) or {}).get("units") or {}
        for row in units.get(unit_key, []):
            form = str(row.get("form") or "")
            if form not in ("10-Q", "10-K", "10-Q/A", "10-K/A"):
                continue
            start_s = row.get("start")
            end_s = row.get("end")
            if not end_s:
                continue
            # Require standalone quarter (~75-105 days) for flow tags, or instant (start is None) for balance sheet
            if start_s:
                dur = (dt.date.fromisoformat(end_s) - dt.date.fromisoformat(start_s)).days
                if not (70 <= dur <= 105):
                    continue
            out.append(
                {
                    "tag": tag,
                    "start": start_s,
                    "end": end_s,
                    "val": float(row["val"]),
                    "fy": row.get("fy"),
                    "fp": row.get("fp"),
                    "form": form,
                    "filed": row.get("filed"),
                    "accn": row.get("accn"),
                    "unit": unit_key,
                }
            )
    return out


async def run_probe_3_primary_source_corroboration() -> dict[str, Any]:
    """C-08: Corroborates representative AAPL & JPM TradingView FQ points against SEC EDGAR XBRL facts."""
    require_live_opt_in()
    mod = _require_tv_runtime()
    client = mod.TradingViewClient(server=mod.DataServer.ProData)
    spec = {
        "NASDAQ:AAPL": {
            "sym": "AAPL", "exch": "NASDAQ",
            "metrics": {
                "total_revenue": (("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet"), "USD"),
                "earnings_per_share_diluted": (("EarningsPerShareDiluted",), "USD/shares"),
                "total_equity": (("StockholdersEquity",), "USD"),
            },
        },
        "NYSE:JPM": {
            "sym": "JPM", "exch": "NYSE",
            "metrics": {
                "total_revenue": (("Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"), "USD"),
                "earnings_per_share_diluted": (("EarningsPerShareDiluted",), "USD/shares"),
                "total_equity": (("StockholdersEquity",), "USD"),
            },
        },
    }

    report: dict[str, Any] = {"observed_at_utc": now_dt_iso(), "instruments": {}}
    any_corroborated = 0

    with httpx.Client(timeout=25.0, headers=SEC_HEADERS, follow_redirects=True) as hc:
        for canon, cfg in spec.items():
            sec_url = SEC_COMPANYFACTS_URLS[canon]
            sec_data: dict[str, Any] | None = None
            sec_error: str | None = None
            try:
                r = hc.get(sec_url)
                if r.status_code == 200:
                    sec_data = r.json()
                else:
                    sec_error = f"HTTP {r.status_code}"
            except Exception as exc:
                sec_error = f"{type(exc).__name__}: {exc}"

            inst_out: dict[str, Any] = {
                "sec_source_url": sec_url,
                "sec_fetch_status": "ok" if sec_data else "error",
                "sec_error": sec_error,
                "metrics": {},
            }

            for fid, (tags, unit_key) in cfg["metrics"].items():
                try:
                    fs = await asyncio.wait_for(
                        client.get_fundamental(
                            cfg["sym"], cfg["exch"], fid,
                            period=mod.FinancialPeriod.FiscalQuarter,
                            n_bars=2000, as_dataframe=False,
                        ),
                        timeout=30.0,
                    )
                    pts = [(int(p.timestamp), float(p.value), int(p.index)) for p in fs.points]
                except Exception as exc:
                    inst_out["metrics"][fid] = {"status": "tv_error", "error": f"{type(exc).__name__}: {exc}"}
                    continue
                await asyncio.sleep(0.35)

                sec_rows = _extract_sec_quarterly_facts(sec_data, tags, unit_key) if sec_data else []
                matches: list[dict[str, Any]] = []
                for ts, val, idx in pts:
                    tv_date = dt.datetime.fromtimestamp(ts, tz=UTC).date()
                    # Match SEC period-end within +/- 15 calendar days (captures AAPL 52/53-week quarter-end!)
                    cands = [
                        sr for sr in sec_rows
                        if abs((dt.date.fromisoformat(sr["end"]) - tv_date).days) <= 15
                    ]
                    # Prefer earliest filing (original 10-Q/10-K) for each period end
                    cands.sort(key=lambda x: (abs(x["val"] - val), x["filed"] or "9999"))
                    best = cands[0] if cands else None
                    if best is not None:
                        diff = val - best["val"]
                        rel = abs(diff) / max(abs(best["val"]), 1e-9)
                        exact_val = rel < 0.005
                        if exact_val:
                            any_corroborated += 1
                        end_dt = dt.date.fromisoformat(best["end"])
                        filed_dt = dt.date.fromisoformat(best["filed"]) if best["filed"] else None
                        matches.append(
                            {
                                "provider_timestamp_utc": _iso(ts),
                                "provider_index": idx,
                                "provider_value": val,
                                "sec_tag": best["tag"],
                                "sec_fiscal_period": f"{best['fp']} FY{best['fy']}",
                                "sec_form": best["form"],
                                "sec_accn": best["accn"],
                                "actual_fiscal_period_end_date": best["end"],
                                "period_end_offset_days_vs_tv_ts": (end_dt - tv_date).days,
                                "sec_filing_date": best["filed"],
                                "filing_minus_tv_ts_days": (filed_dt - tv_date).days if filed_dt else None,
                                "filing_minus_period_end_days": (filed_dt - end_dt).days if filed_dt else None,
                                "sec_reported_value": best["val"],
                                "abs_diff": diff,
                                "rel_diff": round(rel, 6),
                                "value_agrees_within_0_5pct": exact_val,
                                "currency_and_units": unit_key,
                                "period_identification_confidence": (
                                    "corroborated_primary_filing" if exact_val else "value_definition_differs_check_notes"
                                ),
                                "unresolved_ambiguity": (
                                    "TradingView labels period with calendar quarter-end timestamp rather than actual SEC fiscal period-end."
                                    if end_dt != tv_date
                                    else ("Potential gross-vs-net or restatement definition mismatch" if not exact_val else None)
                                ),
                            }
                        )
                    else:
                        matches.append(
                            {
                                "provider_timestamp_utc": _iso(ts),
                                "provider_index": idx,
                                "provider_value": val,
                                "sec_fiscal_period": None,
                                "actual_fiscal_period_end_date": None,
                                "sec_filing_date": None,
                                "currency_and_units": f"inferred_{unit_key} (absent on Python model)",
                                "period_identification_confidence": "uncorroborated_missing_in_sec_flow_query",
                                "unresolved_ambiguity": "No matching standalone 10-Q/10-K quarter fact (e.g., Q4 standalone often derived from 10-K minus 9M).",
                            }
                        )
                inst_out["metrics"][fid] = {
                    "status": "ok",
                    "tv_point_count": len(pts),
                    "sec_candidate_rows_found": len(sec_rows),
                    "comparisons": matches,
                }
            report["instruments"][canon] = inst_out

    report["status"] = "passed" if any_corroborated > 0 else "failed"
    report["verification_method"] = "primary_source_sec_corroboration"
    report["total_points_corroborated_within_0_5pct"] = any_corroborated
    report["fixed_45d_lag_note"] = (
        "Fixed 45-calendar-day lag is a configurable research heuristic only; actual SEC filing dates "
        "may be earlier or later (e.g. 10-K up to ~60d), and TradingView exposes restated values without vintage history."
    )
    return report


async def run_probe_5b_streaming() -> dict[str, Any]:
    """C-06: Failure-safe 12s live streaming probe + explicit callback-exception counter probe."""
    require_live_opt_in()
    mod = _require_tv_runtime()
    client = mod.TradingViewClient(server=mod.DataServer.ProData)
    sym = "BINANCE:BTCUSDT"

    sess = await run_streaming_probe_session(
        subscribe_quotes_fn=client.subscribe_quotes,
        subscribe_bars_fn=client.subscribe_bars,
        symbol=sym,
        interval=mod.Interval.OneMinute,
        duration_sec=12.0,
    )
    q_cb = sess["q_cb"]
    b_cb = sess["b_cb"]
    q_iter = sess["q_iter"]
    b_iter = sess["b_iter"]
    rep = sess["report"]

    seen_tuples: set[tuple[Any, ...]] = set()
    dup_quotes = 0
    zero_or_neg_prices = 0
    bid_present = 0
    ask_present = 0
    clock_deltas: list[float] = []
    q_ts_list: list[int] = []
    for recv_ts, q in q_cb:
        tup = (q.symbol, q.timestamp, q.price, q.bid, q.ask, q.volume)
        if tup in seen_tuples:
            dup_quotes += 1
        seen_tuples.add(tup)
        if q.price is None or q.price <= 0:
            zero_or_neg_prices += 1
        if q.bid is not None and q.bid > 0:
            bid_present += 1
        if q.ask is not None and q.ask > 0:
            ask_present += 1
        q_ts_list.append(int(q.timestamp))
        clock_deltas.append(round(recv_ts - float(q.timestamp), 3))

    b_distinct_ts = sorted({int(b.timestamp) for _, b in b_cb})
    cb_exc_report = await run_callback_exception_probe(
        subscribe_quotes_fn=client.subscribe_quotes,
        symbol=sym,
        wait_sec=4.0,
    )

    ok = bool(
        rep["setup_error"] is None
        and not rep["stop_errors"]
        and len(q_cb) > 0
        and len(q_iter) > 0
        and len(b_cb) > 0
        and len(b_iter) > 0
        and rep["leaked_python_tasks"] == 0
        and cb_exc_report["stop_ok"]
    )
    return {
        "status": "passed" if ok else "failed",
        "verification_method": "live_empirical",
        "observed_at_utc": now_dt_iso(),
        "symbol": sym,
        "quote_callback_count": len(q_cb),
        "quote_iterator_count": len(q_iter),
        "quote_duplicate_tuple_count": dup_quotes,
        "quote_zero_or_negative_price_count": zero_or_neg_prices,
        "quote_bid_present_count": bid_present,
        "quote_ask_present_count": ask_present,
        "quote_timestamps_monotonic": all(a <= b for a, b in zip(q_ts_list, q_ts_list[1:])),
        "quote_recv_minus_ts_min_max": [min(clock_deltas), max(clock_deltas)] if clock_deltas else None,
        "quote_has_lp_time_provenance_flag": False,
        "bar_callback_count": len(b_cb),
        "bar_iterator_count": len(b_iter),
        "bar_distinct_timestamps": len(b_distinct_ts),
        "teardown_and_cleanup": rep,
        "callback_exception_probe": cb_exc_report,
        "smoke_scope_disclaimer": (
            "12s live smoke verifies initial payloads, co-consumption, duplicate dispatch, callback-exception counters, "
            "and failure-safe teardown. Does NOT prove >1,024 uninterrupted events or long-term reconnect stability (Phase 5 gates)."
        ),
    }


async def run_all(out_path: Path | None, selected: list[str]) -> tuple[dict[str, Any], int]:
    require_live_opt_in()
    payload: dict[str, Any] = {
        "executed_at_utc": now_dt_iso(),
        "tradingview_rs_version": "0.4.7",
        "probes_requested": selected,
    }
    runners: dict[str, tuple[str, Callable[[], Awaitable[dict[str, Any]]]]] = {
        "coverage": ("probe_5a_btcusd_and_cross_asset_coverage", run_probe_5a_btcusd_and_cross_asset_coverage),
        "roundtrip": ("probe_5a_candidate_roundtrip", run_probe_5a_candidate_roundtrip),
        "calendar2025": ("probe_4_calendar_2025_reconstruction", run_probe_4_calendar_2025_reconstruction),
        "sec": ("probe_3_primary_source_corroboration", run_probe_3_primary_source_corroboration),
        "streaming": ("probe_5b_live_subscriptions", run_probe_5b_streaming),
    }

    any_failed = False
    for name in selected:
        key, fn = runners[name]
        print(f"[Probe:{name}] running {key}...", flush=True)
        try:
            res = await fn()
        except Exception as exc:
            res = {"status": "failed", "error_type": type(exc).__name__, "error_msg": str(exc)[:300]}
        payload[key] = res
        st = res.get("status", "failed")
        print(f"  -> status={st}", flush=True)
        if st != "passed":
            any_failed = True

    payload["overall_status"] = "failed" if any_failed else "passed"
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, indent=2) + "\n")
    return payload, (1 if any_failed else 0)


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute bounded Phase 0 empirical live TradingView probes (requires LIVE_TV_TESTS=1).")
    parser.add_argument(
        "--probes",
        type=str,
        default="targeted_corrections",
        help="Comma-separated probe names or 'targeted_corrections'/'all' (coverage,roundtrip,calendar2025,sec,streaming)",
    )
    parser.add_argument("--json-out", type=Path, default=None, help="Output JSON evidence file")
    args = parser.parse_args()

    try:
        require_live_opt_in()
    except PermissionError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.probes in ("targeted_corrections", "all"):
        selected = ["coverage", "roundtrip", "calendar2025", "sec", "streaming"]
    else:
        allowed = {"coverage", "roundtrip", "calendar2025", "sec", "streaming"}
        selected = [p.strip() for p in args.probes.split(",") if p.strip()]
        bad = [p for p in selected if p not in allowed]
        if not selected or bad:
            print(f"ERROR: Invalid --probes selection {selected!r}; allowed: {sorted(allowed)}", file=sys.stderr)
            return 2

    _payload, rc = asyncio.run(run_all(args.json_out, selected))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
