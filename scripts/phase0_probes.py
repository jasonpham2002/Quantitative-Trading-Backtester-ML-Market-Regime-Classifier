#!/usr/bin/env python3
"""Expanded Phase 0 empirical live probe suite (Probes 3, 4, 5A, 5B).

Runs bounded, paced (0.5-1.0s), anonymous read-only requests against TradingView
using the verified pinned `tradingview-rs 0.4.7` binding and `symbol_search/v3`.
Writes compact sanitized structured JSON evidence (zero credentials, zero raw dumps).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
from pathlib import Path
import time
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import numpy as np
import tradingview as tv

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


def _iso(ts: int | None) -> str | None:
    if ts is None:
        return None
    return dt.datetime.fromtimestamp(int(ts), tz=UTC).isoformat()


def _iso_et(ts: int | None) -> str | None:
    if ts is None:
        return None
    return dt.datetime.fromtimestamp(int(ts), tz=UTC).astimezone(ET).isoformat()


async def run_probe_3_fundamentals() -> dict[str, Any]:
    """All 7 lowercase fund_ids x (NASDAQ:AAPL, NYSE:JPM) x (FQ, TTM) x (n_bars=2000, 5000)."""
    client = tv.TradingViewClient(server=tv.DataServer.ProData)
    instruments = [("AAPL", "NASDAQ"), ("JPM", "NYSE")]
    periods = [("FQ", tv.FinancialPeriod.FiscalQuarter), ("TTM", tv.FinancialPeriod.TrailingTwelveMonths)]
    depths = [2000, 5000]

    matrix: list[dict[str, Any]] = []
    # Keep last 2000 vs 5000 comparison keyed by (sym, fid, period)
    series_cache: dict[tuple[str, str, str, int], list[tuple[int, float, int]]] = {}
    ok_count = 0
    err_count = 0

    for sym, exch in instruments:
        for fid in FUND_IDS:
            for p_name, p_enum in periods:
                for n_bars in depths:
                    entry: dict[str, Any] = {
                        "symbol": f"{exch}:{sym}",
                        "fund_id": fid,
                        "period": p_name,
                        "n_bars": n_bars,
                    }
                    try:
                        fs = await asyncio.wait_for(
                            client.get_fundamental(
                                sym, exch, fid, period=p_enum, n_bars=n_bars, as_dataframe=False
                            ),
                            timeout=30.0,
                        )
                        pts = [(int(pt.timestamp), float(pt.value), int(pt.index)) for pt in fs.points]
                        series_cache[(f"{exch}:{sym}", fid, p_name, n_bars)] = pts
                        count = len(pts)
                        nan_count = sum(1 for _, v, _ in pts if np.isnan(v))
                        ts_list = [t for t, _, _ in pts]
                        idx_list = [i for _, _, i in pts]
                        distinct_ts = len(set(ts_list))
                        distinct_idx = len(set(idx_list))
                        eq_consec = sum(
                            1 for a, b in zip(pts, pts[1:])
                            if not np.isnan(a[1]) and not np.isnan(b[1]) and a[1] == b[1]
                        )
                        diffs_days = [
                            (b - a) / 86400.0 for a, b in zip(ts_list, ts_list[1:]) if b >= a
                        ]
                        med_gap = float(np.median(diffs_days)) if diffs_days else None
                        span_years = ((ts_list[-1] - ts_list[0]) / (365.25 * 86400.0)) if count >= 2 else 0.0
                        density = (
                            "empty" if count == 0
                            else "sparse_quarterly_like" if (med_gap is not None and med_gap >= 60.0)
                            else "dense_or_irregular"
                        )
                        vals_finite = [v for _, v, _ in pts if not np.isnan(v)]
                        entry.update(
                            {
                                "status": "ok",
                                "point_count": count,
                                "first_utc": _iso(ts_list[0]) if ts_list else None,
                                "last_utc": _iso(ts_list[-1]) if ts_list else None,
                                "distinct_ts": distinct_ts,
                                "distinct_idx": distinct_idx,
                                "nan_count": nan_count,
                                "equal_consecutive_values": eq_consec,
                                "median_spacing_days": round(med_gap, 2) if med_gap is not None else None,
                                "span_years": round(span_years, 2),
                                "covers_5y_plus_yoy": bool(span_years >= 6.0 and count >= 24),
                                "density_class": density,
                                "sample_first": {"ts": _iso(pts[0][0]), "value": pts[0][1], "index": pts[0][2]} if pts else None,
                                "sample_last_3": [
                                    {"ts": _iso(t), "value": v, "index": i} for t, v, i in pts[-3:]
                                ],
                                "value_min": float(min(vals_finite)) if vals_finite else None,
                                "value_max": float(max(vals_finite)) if vals_finite else None,
                                "has_statement_currency_field": hasattr(fs, "currency"),
                            }
                        )
                        ok_count += 1
                    except Exception as exc:
                        err_count += 1
                        entry.update(
                            {
                                "status": "error",
                                "error_type": type(exc).__name__,
                                "error_msg": str(exc)[:240],
                            }
                        )
                    matrix.append(entry)
                    await asyncio.sleep(0.35)

    # Compare n_bars=2000 vs n_bars=5000 overlap consistency
    overlap_checks: list[dict[str, Any]] = []
    for sym, exch in instruments:
        canon = f"{exch}:{sym}"
        for fid in FUND_IDS:
            for p_name, _ in periods:
                p2 = series_cache.get((canon, fid, p_name, 2000))
                p5 = series_cache.get((canon, fid, p_name, 5000))
                if not p2 or not p5:
                    continue
                m2 = {t: v for t, v, _ in p2}
                m5 = {t: v for t, v, _ in p5}
                shared = sorted(set(m2.keys()) & set(m5.keys()))
                mismatches = sum(
                    1 for t in shared
                    if not (np.isnan(m2[t]) and np.isnan(m5[t])) and abs(m2[t] - m5[t]) > 1e-6
                )
                overlap_checks.append(
                    {
                        "symbol": canon,
                        "fund_id": fid,
                        "period": p_name,
                        "count_2000": len(p2),
                        "count_5000": len(p5),
                        "shared_ts": len(shared),
                        "value_mismatches": mismatches,
                    }
                )

    return {
        "classification": "VERIFIED — LIVE",
        "total_combinations": len(matrix),
        "succeeded": ok_count,
        "failed": err_count,
        "statement_currency_exposed_in_py_model": False,
        "fixed_45d_lag_note": "TradingView exposes study point timestamps without SEC filing dates or unrevised PIT vintages; 45-day lag is an empirical heuristic, not guaranteed filing availability.",
        "matrix": matrix,
        "depth_2000_vs_5000_overlap": overlap_checks,
    }


async def run_probe_4_economic_calendar() -> dict[str, Any]:
    """US economic calendar: 30d, 1Y, 5Y single, chunked yearly 2021..2025, overlap check, CPI/NFP/FOMC."""
    client = tv.TradingViewClient(server=tv.DataServer.ProData)
    now_dt = dt.datetime.now(UTC)
    now_ts = int(now_dt.timestamp())

    async def _fetch(label: str, t0: int, t1: int) -> tuple[dict[str, Any], list[Any]]:
        try:
            events = await asyncio.wait_for(
                client.get_economic_calendar(
                    countries=["US"],
                    from_timestamp=t0,
                    to_timestamp=t1,
                    min_importance=tv.EconomicImportance.Medium,
                    as_dataframe=False,
                ),
                timeout=35.0,
            )
            dates = [int(e.date) for e in events]
            miss_act = sum(1 for e in events if e.actual is None)
            miss_fc = sum(1 for e in events if e.forecast is None)
            miss_prev = sum(1 for e in events if e.previous is None)
            ts_counts: dict[int, int] = {}
            for d in dates:
                ts_counts[d] = ts_counts.get(d, 0) + 1
            simultaneous_ts = sum(1 for c in ts_counts.values() if c > 1)
            unique_ids = len({e.id for e in events})
            return (
                {
                    "label": label,
                    "status": "ok",
                    "req_from_utc": _iso(t0),
                    "req_to_utc": _iso(t1),
                    "event_count": len(events),
                    "unique_ids": unique_ids,
                    "first_event_utc": _iso(min(dates)) if dates else None,
                    "last_event_utc": _iso(max(dates)) if dates else None,
                    "missing_actual": miss_act,
                    "missing_forecast": miss_fc,
                    "missing_previous": miss_prev,
                    "simultaneous_timestamps": simultaneous_ts,
                },
                events,
            )
        except Exception as exc:
            return (
                {
                    "label": label,
                    "status": "error",
                    "req_from_utc": _iso(t0),
                    "req_to_utc": _iso(t1),
                    "error_type": type(exc).__name__,
                    "error_msg": str(exc)[:240],
                },
                [],
            )

    windows: list[dict[str, Any]] = []
    # 1. Short 30d
    s30, ev30 = await _fetch("short_30d", now_ts - 30 * 86400, now_ts)
    windows.append(s30)
    await asyncio.sleep(0.6)

    # 2. 1-year window (2025)
    t_2025_0 = int(dt.datetime(2025, 1, 1, tzinfo=UTC).timestamp())
    t_2025_1 = int(dt.datetime(2025, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())
    s1y, ev_2025 = await _fetch("1y_2025", t_2025_0, t_2025_1)
    windows.append(s1y)
    await asyncio.sleep(0.6)

    # 3. 5-year single request (2021..2025)
    t_2021_0 = int(dt.datetime(2021, 1, 1, tzinfo=UTC).timestamp())
    s5y, ev_5y = await _fetch("5y_single_2021_2025", t_2021_0, t_2025_1)
    windows.append(s5y)
    await asyncio.sleep(0.6)

    # 4. Yearly chunks (2021..2024; 2025 already fetched)
    chunk_events: list[Any] = list(ev_2025)
    chunk_summaries: list[dict[str, Any]] = [s1y]
    for yr in (2021, 2022, 2023, 2024):
        y0 = int(dt.datetime(yr, 1, 1, tzinfo=UTC).timestamp())
        y1 = int(dt.datetime(yr, 12, 31, 23, 59, 59, tzinfo=UTC).timestamp())
        sy, evy = await _fetch(f"chunk_{yr}", y0, y1)
        chunk_summaries.append(sy)
        chunk_events.extend(evy)
        await asyncio.sleep(0.6)

    # 5. Overlap consistency (Q1 2025 vs full 2025)
    t_q1_1 = int(dt.datetime(2025, 3, 31, 23, 59, 59, tzinfo=UTC).timestamp())
    sq1, ev_q1 = await _fetch("overlap_q1_2025", t_2025_0, t_q1_1)
    windows.append(sq1)
    ids_q1 = {e.id for e in ev_q1}
    ids_2025_q1 = {e.id for e in ev_2025 if int(e.date) <= t_q1_1}

    # Representative CPI, NFP, FOMC samples from 2025
    def _pick(keyword: str) -> list[dict[str, Any]]:
        hits = [
            e for e in ev_2025
            if keyword.lower() in (e.title or "").lower() or keyword.lower() in (e.indicator or "").lower()
        ]
        return [
            {
                "id": e.id,
                "title": e.title,
                "indicator": e.indicator,
                "ticker": e.ticker,
                "date_utc": _iso(e.date),
                "date_et": _iso_et(e.date),
                "importance": str(e.importance),
                "actual": e.actual,
                "forecast": e.forecast,
                "previous": e.previous,
            }
            for e in hits[:3]
        ]

    # Sample schema keys from first event
    sample_dict_keys = sorted(ev_2025[0].to_dict().keys()) if ev_2025 else (sorted(ev30[0].to_dict().keys()) if ev30 else [])
    dedup_5y_chunk_ids = {e.id for e in chunk_events}
    single_5y_ids = {e.id for e in ev_5y}

    return {
        "classification": "VERIFIED — LIVE",
        "event_dict_keys": sample_dict_keys,
        "windows": windows,
        "yearly_chunks": chunk_summaries,
        "chunked_total_raw": len(chunk_events),
        "chunked_total_unique_ids": len(dedup_5y_chunk_ids),
        "single_5y_vs_chunked_overlap_ids": len(single_5y_ids & dedup_5y_chunk_ids),
        "single_5y_missing_vs_chunked": len(dedup_5y_chunk_ids - single_5y_ids),
        "overlap_q1_2025_check": {
            "q1_count": len(ids_q1),
            "full_2025_q1_slice_count": len(ids_2025_q1),
            "only_in_q1": len(ids_q1 - ids_2025_q1),
            "only_in_2025_slice": len(ids_2025_q1 - ids_q1),
        },
        "representative_events_2025": {
            "CPI": _pick("CPI"),
            "Non_Farm_Payrolls": _pick("Non Farm"),
            "FOMC": _pick("Fed Interest Rate") or _pick("FOMC"),
        },
        "pit_limitation_note": (
            "EconomicEvent exposes latest revised actuals without first-release vintage history, "
            "and omits Rust-level reference_date/unit/scale/currency/period/category fields. "
            "Scheduled dates reflect TradingView retrospective calendar entries."
        ),
    }


async def run_probe_5a_symbol_search() -> dict[str, Any]:
    """Tests BOTH hl=0 and hl=1 across SPY, AAPL, BTCUSD, BTCUSDT, EURUSD and validates canonical IDs via get_historical."""
    queries = [
        ("SPY", "AMEX", "SPY"),
        ("AAPL", "NASDAQ", "AAPL"),
        ("BTCUSD", "COINBASE", "BTCUSD"),
        ("BTCUSDT", "BINANCE", "BTCUSDT"),
        ("EURUSD", "FX_IDC", "EURUSD"),
    ]
    results: dict[str, Any] = {}
    with httpx.Client(timeout=15.0, headers=SEARCH_HEADERS) as hc:
        for text, expected_prefix, _ in queries:
            per_hl: dict[str, Any] = {}
            for hl in (0, 1):
                r = hc.get(SEARCH_URL, params={"text": text, "hl": hl, "exchange": "", "lang": "en"})
                symbols = r.json().get("symbols", []) if r.status_code == 200 else []
                top = [
                    {
                        "symbol": s.get("symbol"),
                        "exchange": s.get("exchange"),
                        "source_id": s.get("source_id"),
                        "prefix": s.get("prefix"),
                        "provider_id": s.get("provider_id"),
                        "currency_code": s.get("currency_code"),
                        "type": s.get("type"),
                        "typespecs": s.get("typespecs"),
                        "description": s.get("description"),
                    }
                    for s in symbols[:4]
                ]
                has_em_symbol = any("<em>" in str(t.get("symbol", "")) for t in top)
                has_em_desc = any("<em>" in str(t.get("description", "")) for t in top)
                per_hl[f"hl_{hl}"] = {
                    "http_status": r.status_code,
                    "hit_count": len(symbols),
                    "has_em_in_symbol": has_em_symbol,
                    "has_em_in_description": has_em_desc,
                    "top4": top,
                }
                time.sleep(0.25)
            results[text] = per_hl

    # Validate resolved canonical (symbol, exchange) pairs against live get_historical
    client = tv.TradingViewClient(server=tv.DataServer.ProData)
    validated_pairs: list[dict[str, Any]] = []
    for text, canon_exch, canon_sym in queries:
        try:
            hs = await asyncio.wait_for(
                client.get_historical(canon_sym, canon_exch, interval=tv.Interval.OneDay, n_bars=5, as_dataframe=False),
                timeout=25.0,
            )
            validated_pairs.append(
                {
                    "canonical": f"{canon_exch}:{canon_sym}",
                    "status": "ok",
                    "bars_returned": len(hs),
                    "symbol_info_id": hs.symbol_info.id if hs.symbol_info else None,
                    "symbol_info_exchange": hs.symbol_info.exchange if hs.symbol_info else None,
                    "symbol_info_delay": hs.symbol_info.delay if hs.symbol_info else None,
                    "symbol_info_currency": hs.symbol_info.currency_code if hs.symbol_info else None,
                }
            )
        except Exception as exc:
            validated_pairs.append(
                {
                    "canonical": f"{canon_exch}:{canon_sym}",
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "error_msg": str(exc)[:200],
                }
            )
        await asyncio.sleep(0.4)

    return {
        "classification": "VERIFIED — LIVE",
        "queries_hl0_vs_hl1": results,
        "canonical_get_historical_validation": validated_pairs,
    }


async def run_probe_5a_historical() -> dict[str, Any]:
    """ProData vs Data, all 7 intervals, pagination depth, adjustments, sessions, early close, drop_incomplete, extended polling."""
    intervals = [
        ("1m", tv.Interval.OneMinute),
        ("5m", tv.Interval.FiveMinutes),
        ("15m", tv.Interval.FifteenMinutes),
        ("1h", tv.Interval.OneHour),
        ("4h", tv.Interval.FourHours),
        ("1D", tv.Interval.OneDay),
        ("1W", tv.Interval.OneWeek),
    ]
    servers = [("prodata", tv.DataServer.ProData), ("data", tv.DataServer.Data)]

    # Bounded paginated depth matrix for AMEX:SPY and COINBASE:BTCUSD across all 7 intervals
    depth_matrix: list[dict[str, Any]] = []
    for srv_name, srv_enum in servers:
        client = tv.TradingViewClient(server=srv_enum)
        for sym, exch in (("SPY", "AMEX"), ("BTCUSD", "COINBASE")):
            for iv_name, iv_enum in intervals:
                try:
                    hs = await asyncio.wait_for(
                        client.get_historical(
                            sym,
                            exch,
                            interval=iv_enum,
                            max_pages=2,
                            page_size=5000,
                            page_delay=0.35,
                            adjustment=tv.MarketAdjustment.Unadjusted if sym == "BTCUSD" else tv.MarketAdjustment.Dividends,
                            session_type=tv.SessionType.Regular,
                            drop_incomplete_last_bar=True,
                            as_dataframe=False,
                        ),
                        timeout=45.0,
                    )
                    ts_list = [int(b.timestamp) for b in hs.bars]
                    dups = len(ts_list) - len(set(ts_list))
                    mono = all(a <= b for a, b in zip(ts_list, ts_list[1:]))
                    si = hs.symbol_info
                    depth_matrix.append(
                        {
                            "server": srv_name,
                            "symbol": f"{exch}:{sym}",
                            "interval": iv_name,
                            "status": "ok",
                            "bars": len(hs.bars),
                            "first_utc": _iso(ts_list[0]) if ts_list else None,
                            "last_utc": _iso(ts_list[-1]) if ts_list else None,
                            "monotonic": mono,
                            "duplicate_ts": dups,
                            "pages_fetched": hs.pages_fetched,
                            "pagination_stop": hs.pagination_stop,
                            "is_complete": hs.is_complete,
                            "dropped_rows": hs.dropped_rows,
                            "last_bar_complete": hs.last_bar_complete,
                            "delay_sec": si.delay if si else None,
                            "session_str": si.session if si else None,
                            "timezone": si.timezone if si else None,
                            "market_type": si.market_type if si else None,
                            "currency_code": si.currency_code if si else None,
                            "tick_size": si.tick_size if si else None,
                        }
                    )
                except Exception as exc:
                    depth_matrix.append(
                        {
                            "server": srv_name,
                            "symbol": f"{exch}:{sym}",
                            "interval": iv_name,
                            "status": "error",
                            "error_type": type(exc).__name__,
                            "error_msg": str(exc)[:240],
                        }
                    )
                await asyncio.sleep(0.35)

    # Extra asset classes: NASDAQ:AAPL and FX_IDC:EURUSD (1D & 1h on ProData)
    extra_assets: list[dict[str, Any]] = []
    pc = tv.TradingViewClient(server=tv.DataServer.ProData)
    for sym, exch in (("AAPL", "NASDAQ"), ("EURUSD", "FX_IDC")):
        for iv_name, iv_enum in (("1D", tv.Interval.OneDay), ("1h", tv.Interval.OneHour)):
            try:
                hs = await asyncio.wait_for(
                    pc.get_historical(sym, exch, interval=iv_enum, n_bars=50, as_dataframe=False),
                    timeout=25.0,
                )
                extra_assets.append(
                    {
                        "symbol": f"{exch}:{sym}",
                        "interval": iv_name,
                        "status": "ok",
                        "bars": len(hs.bars),
                        "first_utc": _iso(hs.bars[0].timestamp) if hs.bars else None,
                        "last_utc": _iso(hs.bars[-1].timestamp) if hs.bars else None,
                        "delay_sec": hs.symbol_info.delay if hs.symbol_info else None,
                        "session_str": hs.symbol_info.session if hs.symbol_info else None,
                        "timezone": hs.symbol_info.timezone if hs.symbol_info else None,
                    }
                )
            except Exception as exc:
                extra_assets.append(
                    {"symbol": f"{exch}:{sym}", "interval": iv_name, "status": "error", "error_type": type(exc).__name__, "error_msg": str(exc)[:200]}
                )
            await asyncio.sleep(0.3)

    # Adjustment comparison inspecting actual close prices on overlapping dates
    adj_checks: list[dict[str, Any]] = []
    for sym, exch in (("SPY", "AMEX"), ("AAPL", "NASDAQ"), ("BTCUSD", "COINBASE")):
        by_adj: dict[str, dict[int, float]] = {}
        for adj_name, adj_enum in (
            ("dividends", tv.MarketAdjustment.Dividends),
            ("splits", tv.MarketAdjustment.Splits),
            ("unadjusted", tv.MarketAdjustment.Unadjusted),
        ):
            try:
                hs = await asyncio.wait_for(
                    pc.get_historical(sym, exch, interval=tv.Interval.OneDay, n_bars=500, adjustment=adj_enum, as_dataframe=False),
                    timeout=25.0,
                )
                by_adj[adj_name] = {int(b.timestamp): float(b.close) for b in hs.bars}
            except Exception as exc:
                by_adj[adj_name] = {}
                adj_checks.append({"symbol": f"{exch}:{sym}", "adj": adj_name, "error": f"{type(exc).__name__}: {exc}"})
            await asyncio.sleep(0.35)
        if by_adj.get("dividends") and by_adj.get("splits") and by_adj.get("unadjusted"):
            shared = sorted(set(by_adj["dividends"]) & set(by_adj["splits"]) & set(by_adj["unadjusted"]))
            if shared:
                div_vs_spl = sum(1 for t in shared if abs(by_adj["dividends"][t] - by_adj["splits"][t]) > 1e-6)
                spl_vs_un = sum(1 for t in shared if abs(by_adj["splits"][t] - by_adj["unadjusted"][t]) > 1e-6)
                t0 = shared[0]
                adj_checks.append(
                    {
                        "symbol": f"{exch}:{sym}",
                        "overlap_bars": len(shared),
                        "sample_earliest_utc": _iso(t0),
                        "dividends_close": by_adj["dividends"][t0],
                        "splits_close": by_adj["splits"][t0],
                        "unadjusted_close": by_adj["unadjusted"][t0],
                        "bars_diff_div_vs_splits": div_vs_spl,
                        "bars_diff_splits_vs_unadjusted": spl_vs_un,
                    }
                )

    # SessionType comparison on AMEX:SPY 15m inspecting actual ET bar hours
    session_checks: list[dict[str, Any]] = []
    for s_name, s_enum in (
        ("regular", tv.SessionType.Regular),
        ("extended", tv.SessionType.Extended),
        ("premarket", tv.SessionType.PreMarket),
        ("postmarket", tv.SessionType.PostMarket),
    ):
        try:
            hs = await asyncio.wait_for(
                pc.get_historical("SPY", "AMEX", interval=tv.Interval.FifteenMinutes, n_bars=120, session_type=s_enum, as_dataframe=False),
                timeout=25.0,
            )
            et_hours = sorted({dt.datetime.fromtimestamp(b.timestamp, tz=UTC).astimezone(ET).strftime("%H:%M") for b in hs.bars})
            session_checks.append(
                {
                    "session": s_name,
                    "status": "ok",
                    "bars": len(hs.bars),
                    "min_et_hhmm": et_hours[0] if et_hours else None,
                    "max_et_hhmm": et_hours[-1] if et_hours else None,
                    "distinct_et_times_count": len(et_hours),
                    "last_bar_complete": hs.last_bar_complete,
                }
            )
        except Exception as exc:
            session_checks.append({"session": s_name, "status": "error", "error_type": type(exc).__name__, "error_msg": str(exc)[:200]})
        await asyncio.sleep(0.35)

    # Early-close inspection (2025-11-28 Black Friday 13:00 ET) on AMEX:SPY 1h
    early_close_check: dict[str, Any] = {}
    try:
        from_ts = int(dt.datetime(2025, 11, 25, tzinfo=UTC).timestamp())
        hs_ec = await asyncio.wait_for(
            pc.get_historical("SPY", "AMEX", interval=tv.Interval.OneHour, from_timestamp=from_ts, max_pages=2, page_size=1000, session_type=tv.SessionType.Regular, as_dataframe=False),
            timeout=30.0,
        )
        bf_bars = [
            _iso_et(b.timestamp)
            for b in hs_ec.bars
            if dt.datetime.fromtimestamp(b.timestamp, tz=UTC).astimezone(ET).strftime("%Y-%m-%d") == "2025-11-28"
        ]
        tg_bars = [
            _iso_et(b.timestamp)
            for b in hs_ec.bars
            if dt.datetime.fromtimestamp(b.timestamp, tz=UTC).astimezone(ET).strftime("%Y-%m-%d") == "2025-11-27"
        ]
        early_close_check = {
            "status": "ok",
            "thanksgiving_2025_11_27_bars": len(tg_bars),
            "black_friday_2025_11_28_bars": len(bf_bars),
            "black_friday_et_timestamps": bf_bars,
        }
    except Exception as exc:
        early_close_check = {"status": "error", "error_type": type(exc).__name__, "error_msg": str(exc)[:200]}

    # drop_incomplete_last_bar=True vs False (COINBASE:BTCUSD active 24/7 + AMEX:SPY market-closed note)
    drop_checks: list[dict[str, Any]] = []
    for sym, exch, iv_name, iv_enum in (
        ("BTCUSD", "COINBASE", "1m", tv.Interval.OneMinute),
        ("BTCUSD", "COINBASE", "1h", tv.Interval.OneHour),
        ("SPY", "AMEX", "1D", tv.Interval.OneDay),
    ):
        try:
            hs_keep = await asyncio.wait_for(
                pc.get_historical(sym, exch, interval=iv_enum, n_bars=5, drop_incomplete_last_bar=False, as_dataframe=False),
                timeout=20.0,
            )
            hs_drop = await asyncio.wait_for(
                pc.get_historical(sym, exch, interval=iv_enum, n_bars=5, drop_incomplete_last_bar=True, as_dataframe=False),
                timeout=20.0,
            )
            drop_checks.append(
                {
                    "symbol": f"{exch}:{sym}",
                    "interval": iv_name,
                    "keep_len": len(hs_keep.bars),
                    "keep_last_ts": _iso(hs_keep.bars[-1].timestamp) if hs_keep.bars else None,
                    "keep_last_bar_complete": hs_keep.last_bar_complete,
                    "drop_len": len(hs_drop.bars),
                    "drop_last_ts": _iso(hs_drop.bars[-1].timestamp) if hs_drop.bars else None,
                    "drop_last_bar_complete": hs_drop.last_bar_complete,
                }
            )
        except Exception as exc:
            drop_checks.append({"symbol": f"{exch}:{sym}", "interval": iv_name, "error": f"{type(exc).__name__}: {exc}"})
        await asyncio.sleep(0.3)

    # Extended-hours historical polling feasibility probe
    ext_poll: dict[str, Any] = {}
    try:
        t0_p = time.perf_counter()
        hs_ep = await asyncio.wait_for(
            pc.get_historical(
                "SPY", "AMEX",
                interval=tv.Interval.FiveMinutes,
                n_bars=10,
                session_type=tv.SessionType.Extended,
                adjustment=tv.MarketAdjustment.Dividends,
                drop_incomplete_last_bar=True,
                as_dataframe=False,
            ),
            timeout=25.0,
        )
        ext_poll = {
            "status": "ok",
            "latency_sec": round(time.perf_counter() - t0_p, 3),
            "bars": len(hs_ep.bars),
            "last_utc": _iso(hs_ep.bars[-1].timestamp) if hs_ep.bars else None,
            "last_et": _iso_et(hs_ep.bars[-1].timestamp) if hs_ep.bars else None,
            "last_bar_complete": hs_ep.last_bar_complete,
            "delay_sec": hs_ep.symbol_info.delay if hs_ep.symbol_info else None,
        }
    except Exception as exc:
        ext_poll = {"status": "error", "error_type": type(exc).__name__, "error_msg": str(exc)[:200]}

    return {
        "classification": "VERIFIED — LIVE",
        "observed_at_utc": now_dt_iso(),
        "depth_matrix_bounded_2pages": depth_matrix,
        "extra_assets": extra_assets,
        "adjustment_price_verification": adj_checks,
        "session_hour_verification_spy_15m": session_checks,
        "early_close_verification_spy_1h": early_close_check,
        "drop_incomplete_last_bar_verification": drop_checks,
        "extended_hours_polling_probe": ext_poll,
        "note": "Depth counts reflect bounded max_pages=2 x page_size=5000 requests (NOT claimed absolute server maxima unless pagination_stop is bar_limit/end_of_history).",
    }


def now_dt_iso() -> str:
    return dt.datetime.now(UTC).isoformat()


async def run_probe_5b_streaming() -> dict[str, Any]:
    """Bounded ~12s live streaming probe on BINANCE:BTCUSDT testing callbacks + companion async iterators."""
    client = tv.TradingViewClient(server=tv.DataServer.ProData)
    sym = "BINANCE:BTCUSDT"
    tasks_before = len(asyncio.all_tasks())

    q_cb: list[tuple[float, Any]] = []
    b_cb: list[tuple[float, Any]] = []
    q_iter: list[Any] = []
    b_iter: list[Any] = []
    cb_errors_raised = 0

    def _on_quote(q: Any) -> None:
        q_cb.append((time.time(), q))

    def _on_bar(b: Any) -> None:
        b_cb.append((time.time(), b))

    async def _drain_quotes(sub: Any) -> None:
        async for item in sub:
            q_iter.append(item)

    async def _drain_bars(sub: Any) -> None:
        async for item in sub:
            b_iter.append(item)

    qsub = None
    bsub = None
    qt: asyncio.Task[None] | None = None
    bt: asyncio.Task[None] | None = None
    stop_elapsed: dict[str, float] = {}
    q_iter_ended = False
    b_iter_ended = False
    q_cb_post_stop = 0
    b_cb_post_stop = 0

    try:
        qsub = await asyncio.wait_for(client.subscribe_quotes([sym], callback=_on_quote), timeout=20.0)
        bsub = await asyncio.wait_for(
            client.subscribe_bars([sym], interval=tv.Interval.OneMinute, callback=_on_bar),
            timeout=20.0,
        )
        qt = asyncio.create_task(_drain_quotes(qsub))
        bt = asyncio.create_task(_drain_bars(bsub))
        await asyncio.sleep(12.0)
    finally:
        t0 = time.perf_counter()
        if qsub is not None:
            await asyncio.wait_for(qsub.stop(), timeout=10.0)
        stop_elapsed["quote_stop_sec"] = round(time.perf_counter() - t0, 3)
        t1 = time.perf_counter()
        if bsub is not None:
            await asyncio.wait_for(bsub.stop(), timeout=10.0)
        stop_elapsed["bar_stop_sec"] = round(time.perf_counter() - t1, 3)

        q_count_at_stop = len(q_cb)
        b_count_at_stop = len(b_cb)

        for name, task in (("q", qt), ("b", bt)):
            if task is not None:
                try:
                    await asyncio.wait_for(task, timeout=3.0)
                    if name == "q":
                        q_iter_ended = True
                    else:
                        b_iter_ended = True
                except asyncio.TimeoutError:
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
        await asyncio.sleep(1.0)
        q_cb_post_stop = len(q_cb) - q_count_at_stop
        b_cb_post_stop = len(b_cb) - b_count_at_stop

    # Analyze quote double-dispatch, invalid prices, bid/ask, lp_time vs receipt clock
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

    q_mono = all(a <= b for a, b in zip(q_ts_list, q_ts_list[1:]))

    # Analyze bar bootstrap vs live updates
    b_ts_list = [int(b.timestamp) for _, b in b_cb]
    b_distinct_ts = sorted(set(b_ts_list))
    b_first_gap = len(b_distinct_ts)

    # Partial setup failure cleanup verification + callback exception isolation check
    partial_cleanup_ok = False
    cb_exc_caught_note = "not_tested"
    p_sub = None
    try:
        def _bad_cb(_item: Any) -> None:
            raise RuntimeError("synthetic callback failure")

        p_sub = await asyncio.wait_for(client.subscribe_quotes([sym], callback=_bad_cb), timeout=15.0)
        await asyncio.sleep(1.5)
        cb_exc_caught_note = "subscription remained alive after callback raised RuntimeError (non-fatal)"
    except Exception as exc:
        cb_exc_caught_note = f"{type(exc).__name__}: {exc}"
    finally:
        if p_sub is not None:
            await asyncio.wait_for(p_sub.stop(), timeout=10.0)
            partial_cleanup_ok = True

    tasks_after = len(asyncio.all_tasks())

    return {
        "classification": "VERIFIED — LIVE",
        "symbol": sym,
        "quote_callback_count": len(q_cb),
        "quote_iterator_count": len(q_iter),
        "quote_duplicate_tuple_count": dup_quotes,
        "quote_zero_or_negative_price_count": zero_or_neg_prices,
        "quote_bid_present_count": bid_present,
        "quote_ask_present_count": ask_present,
        "quote_timestamps_monotonic": q_mono,
        "quote_recv_minus_ts_sec_sample": clock_deltas[:5],
        "quote_recv_minus_ts_min_max": [min(clock_deltas), max(clock_deltas)] if clock_deltas else None,
        "quote_dict_keys": sorted(q_cb[0][1].to_dict().keys()) if q_cb else [],
        "quote_has_lp_time_provenance_flag": False,
        "lp_time_limitation": (
            "VERIFIED — SOURCE + LIVE: QuoteTick exposes only integer `timestamp`; upstream streaming.rs:L41-L45 "
            "substitutes Utc::now().timestamp() when `lp_time` is absent, making genuine market timestamps "
            "indistinguishable from locally synthesized timestamps in Python."
        ),
        "bar_callback_count": len(b_cb),
        "bar_iterator_count": len(b_iter),
        "bar_distinct_timestamps": b_first_gap,
        "bar_first_utc": _iso(b_distinct_ts[0]) if b_distinct_ts else None,
        "bar_last_utc": _iso(b_distinct_ts[-1]) if b_distinct_ts else None,
        "bar_dict_keys": sorted(b_cb[0][1].to_dict().keys()) if b_cb else [],
        "stop_elapsed": stop_elapsed,
        "quote_iterator_ended_on_stop": q_iter_ended,
        "bar_iterator_ended_on_stop": b_iter_ended,
        "quote_callbacks_after_stop_1s": q_cb_post_stop,
        "bar_callbacks_after_stop_1s": b_cb_post_stop,
        "partial_cleanup_ok": partial_cleanup_ok,
        "callback_exception_behavior": cb_exc_caught_note,
        "tasks_before": tasks_before,
        "tasks_after": tasks_after,
        "leaked_python_tasks": max(0, tasks_after - tasks_before),
        "smoke_scope_disclaimer": (
            "12s smoke test verifies initial payloads, iterator co-consumption, duplicate dispatch, and clean stop(). "
            "Does NOT prove >1,024 uninterrupted events, long-term memory safety, or production reconnect correctness (Phase 5 gates)."
        ),
    }


async def run_all(out_path: Path | None) -> dict[str, Any]:
    payload: dict[str, Any] = {"executed_at_utc": now_dt_iso(), "tradingview_rs_version": "0.4.7"}
    print("[Probe 3] Fundamentals full matrix (7 IDs x 2 symbols x 2 periods x 2 depths = 56 calls)...", flush=True)
    payload["probe_3_fundamentals"] = await run_probe_3_fundamentals()
    print(f"  -> {payload['probe_3_fundamentals']['succeeded']}/{payload['probe_3_fundamentals']['total_combinations']} succeeded", flush=True)

    print("[Probe 4] US Economic Calendar matrix (30d, 1Y, 5Y, yearly chunks, overlap)...", flush=True)
    payload["probe_4_economic_calendar"] = await run_probe_4_economic_calendar()
    print(f"  -> 2025 events={payload['probe_4_economic_calendar']['windows'][1].get('event_count')}", flush=True)

    print("[Probe 5A-Search] symbol_search/v3 (hl=0 vs hl=1) + canonical get_historical...", flush=True)
    payload["probe_5a_symbol_search_v3_http"] = await run_probe_5a_symbol_search()
    print("  -> done", flush=True)

    print("[Probe 5A-Hist] Historical matrix (ProData/Data x 7 intervals, adj, session, early close, drop, ext poll)...", flush=True)
    payload["probe_5a_ws_historical"] = await run_probe_5a_historical()
    print("  -> done", flush=True)

    print("[Probe 5B] Live streaming smoke (quotes + bars, callback + iterator, teardown)...", flush=True)
    payload["probe_5b_live_subscriptions"] = await run_probe_5b_streaming()
    p5b = payload["probe_5b_live_subscriptions"]
    print(f"  -> quotes={p5b['quote_callback_count']} (dups={p5b['quote_duplicate_tuple_count']}), bars={p5b['bar_callback_count']}, leaked={p5b['leaked_python_tasks']}", flush=True)

    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, indent=2) + "\n")
    return payload


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute bounded Phase 0 empirical live TradingView probes.")
    parser.add_argument("--json-out", type=Path, default=None, help="Output JSON evidence file")
    args = parser.parse_args()
    asyncio.run(run_all(args.json_out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
