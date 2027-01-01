"""Point-in-time macroeconomic event feature engineering (Phase 4, exact 4 macro columns).

Produces:
  1. ``macro_high_impact_today``  — 1.0 if a High-importance event occurs on bar's exchange date/week.
  2. ``macro_days_to_next_high``  — min(days until next High event, 30) / 30.0 in [0, 1].
  3. ``macro_days_since_high``    — min(days since last strictly prior High event, 30) / 30.0 in [0, 1].
  4. ``macro_surprise_ewm``       — EWM (half-life 5 trading sessions) of clipped train-standardized surprises.

Strict anti-leakage guarantees:
  - ``event_ts < decision_cutoff_ts(t)`` strictly enforced via ``MarketCalendar`` across all
    7 intervals (1m..1W), early-close days (13:00 ET), weekly closes, FX_24_5 (17:00 ET rollover),
    and CRYPTO_24_7 (UTC midnight).
  - Pre-window events prior to bar 0 decay causally by elapsed trading sessions instead of
    dumping undiluted into bar 0.
  - Two-stage surprise scaling: ``fit_macro_surprise_scales`` fits per-``(country, indicator)``
    ``sigma_train`` strictly on the Train partition; Val/Tune/Test never influence scales.
  - Only events with the same release timestamp are averaged.
  - Events missing ``actual`` or ``forecast`` are excluded (neutral 0.0 prior).
  - Honest PIT disclosures cover retrospective calendar schedules and revised historical actuals.
"""

from __future__ import annotations

import datetime as dt
import math
from pathlib import Path
import sys
from typing import Any, Sequence
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

UTC = dt.timezone.utc
NY_TZ = ZoneInfo("America/New_York")

_REPO_ROOT = Path(__file__).resolve().parent.parent
_BT_DIR = _REPO_ROOT / "Trading Strategies Backtesting System"


def _get_cal(calendar_id: str | None = None):
    if str(_BT_DIR) not in sys.path:
        sys.path.insert(0, str(_BT_DIR))
    from market_calendar import SUPPORTED_CALENDAR_IDS, get_market_calendar

    cid = str(calendar_id or "XNYS").strip().upper()
    if cid not in SUPPORTED_CALENDAR_IDS:
        cid = "XNYS"
    return get_market_calendar(cid)

MACRO_FEATURE_COLS: tuple[str, ...] = (
    "macro_high_impact_today",
    "macro_days_to_next_high",
    "macro_days_since_high",
    "macro_surprise_ewm",
)
MACRO_MISSING_FLAG_COLS: tuple[str, ...] = ("macro_surprise_available",)

CAP_DAYS: float = 30.0
SURPRISE_CLIP: float = 5.0
DEFAULT_HALF_LIFE_SESSIONS: float = 5.0
LEGACY_TRANSFORM_VERSION = "train_only_zscore_winsor_v1"
TRANSFORM_VERSION = "train_only_zscore_winsor_v4"
SUPPORTED_TRANSFORM_VERSIONS = (LEGACY_TRANSFORM_VERSION, "train_only_zscore_winsor_v2", "train_only_zscore_winsor_v3", TRANSFORM_VERSION)

_INTRADAY_BAR_SECONDS: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "4h": 14400,
}

MACRO_PIT_DISCLOSURES: tuple[str, ...] = (
    "Retrospective macro schedule caveat: macro_high_impact_today and macro_days_to_next_high "
    "reflect event dates from the historical TradingView economic calendar snapshot, not archived "
    "pre-release scheduling snapshots.",
    "Revised actuals caveat: macro_surprise_ewm uses TradingView historical actual/forecast fields, "
    "which may incorporate post-release revisions rather than strictly first-print values.",
)


def _to_utc_index(index: pd.DatetimeIndex) -> pd.DatetimeIndex:
    idx = pd.DatetimeIndex(index)
    if idx.tz is None:
        return idx.tz_localize("UTC")
    return idx.tz_convert("UTC")


def _normalize_interval_key(interval: str | None) -> str:
    s = str(interval or "1D").strip()
    low = s.lower()
    if low in ("1d", "d"):
        return "1D"
    if low in ("1w", "w", "1wk"):
        return "1W"
    if low in ("1m", "1min", "1"):
        return "1m"
    if low in ("5m", "5min", "5"):
        return "5m"
    if low in ("15m", "15min", "15"):
        return "15m"
    if low in ("1h", "60m", "60"):
        return "1h"
    if low in ("4h", "240m", "240"):
        return "4h"
    return s


def _compute_cutoffs_and_spans(
    index: pd.DatetimeIndex,
    *,
    interval: str = "1D",
    calendar_id: str | None = None,
    session_type: str = "regular",
    explicit_cutoffs: pd.DatetimeIndex | None = None,
) -> tuple[pd.DatetimeIndex, list[str], list[str]]:
    """Computes strict UTC decision_cutoff_ts, exchange_date, and span_start_date via MarketCalendar.

    Rules:
      - Intraday (1m/5m/15m/1h/4h): ``cal.bar_close_utc(ts, iv, session_type) - 60s`` so equity
        1h (15:30 ET) / 4h (13:30 ET) closing bars and early closes (13:00 ET) never leak post-close prints.
      - Daily (1D): ``cal.session_window_bounds(sd, session_type).close_utc`` (exact 13:00 ET on early-close
        days, 16:00 ET regular, 17:00 ET rollover for FX_24_5, 00:00Z+1d for CRYPTO_24_7).
      - Weekly (1W): containing week's actual ``week_close_utc`` via ``cal.expected_weeks`` (Friday close,
        Thursday on Good Friday, 13:00 ET early close). ``span_start_date`` tracks the week's first session.
    """
    utc_idx = _to_utc_index(index)
    iv = _normalize_interval_key(interval)
    cal = _get_cal(calendar_id)
    cid = cal.calendar_id
    eff_sess = str(session_type or "regular").strip().lower() or "regular"

    ex_dates: list[str] = []
    span_starts: list[str] = []
    cut_list: list[dt.datetime] = []

    if iv in _INTRADAY_BAR_SECONDS:
        for ts in utc_idx:
            py_ts = ts.to_pydatetime()
            sd = cal.utc_to_session_date(py_ts)
            bar_close = cal.bar_close_utc(py_ts, interval=iv, session_type=eff_sess)
            ex_dates.append(sd)
            span_starts.append(sd)
            cut_list.append(bar_close - dt.timedelta(seconds=60))
    elif iv == "1W":
        for ts in utc_idx:
            py_ts = ts.to_pydatetime()
            if ts.hour == 0 and ts.minute == 0 and ts.second == 0:
                sd = ts.strftime("%Y-%m-%d")
            else:
                sd = cal.utc_to_session_date(py_ts)
            d_obj = dt.date.fromisoformat(sd)
            iso_target = (int(d_obj.isocalendar().year), int(d_obj.isocalendar().week))
            weeks = cal.expected_weeks(sd, sd)
            if not weeks:
                cand_weeks = cal.expected_weeks(d_obj, d_obj + dt.timedelta(days=6))
                weeks = [w for w in cand_weeks if w[2] == f"{iso_target[0]}-W{iso_target[1]:02d}"] or cand_weeks[:1]
            if weeks:
                w_open, w_close, _ = weeks[0]
                w_start_d = cal.utc_to_session_date(w_open)
                w_end_d = cal.utc_to_session_date(w_close - dt.timedelta(seconds=1))
                ex_dates.append(w_end_d)
                span_starts.append(w_start_d)
                cut_list.append(w_close)
            else:
                ex_dates.append(sd)
                span_starts.append(sd)
                cut_list.append(py_ts + dt.timedelta(days=5))
    else:  # 1D
        for ts in utc_idx:
            py_ts = ts.to_pydatetime()
            is_midnight_utc = (ts.hour == 0 and ts.minute == 0 and ts.second == 0)
            if cid == "CRYPTO_24_7":
                sd = ts.strftime("%Y-%m-%d")
                cut_dt = cal.session_bounds(sd).close_utc
            elif cid == "FX_24_5":
                if is_midnight_utc and ts.weekday() < 5:
                    sd = ts.strftime("%Y-%m-%d")
                else:
                    sd = cal.utc_to_session_date(py_ts)
                if cal.is_session(sd):
                    cut_dt = cal.session_bounds(sd).close_utc
                else:
                    d_obj = dt.date.fromisoformat(sd)
                    cut_dt = dt.datetime(d_obj.year, d_obj.month, d_obj.day, 17, 0, 0, tzinfo=NY_TZ).astimezone(UTC)
            else:  # XNYS / XNAS
                sd = ts.strftime("%Y-%m-%d") if is_midnight_utc else cal.utc_to_session_date(py_ts)
                if cal.is_session(sd):
                    cut_dt = cal.session_window_bounds(sd, eff_sess).close_utc
                else:
                    d_obj = dt.date.fromisoformat(sd)
                    hr = 20 if eff_sess in {"extended", "postmarket", "post_market"} else 16
                    cut_dt = dt.datetime(d_obj.year, d_obj.month, d_obj.day, hr, 0, 0, tzinfo=NY_TZ).astimezone(UTC)
            ex_dates.append(sd)
            span_starts.append(sd)
            cut_list.append(cut_dt)

    if explicit_cutoffs is not None:
        cuts = _to_utc_index(explicit_cutoffs)
    else:
        cuts = pd.DatetimeIndex(cut_list, tz="UTC").as_unit("ns")
    return cuts, ex_dates, span_starts


def compute_decision_cutoffs(
    index: pd.DatetimeIndex,
    *,
    interval: str = "1D",
    calendar_id: str | None = None,
    session_type: str = "regular",
    explicit_cutoffs: pd.DatetimeIndex | None = None,
) -> tuple[pd.DatetimeIndex, list[str]]:
    """Computes strict UTC decision_cutoff_ts and exchange_date strings per bar via MarketCalendar."""
    cuts, ex_dates, _ = _compute_cutoffs_and_spans(
        index,
        interval=interval,
        calendar_id=calendar_id,
        session_type=session_type,
        explicit_cutoffs=explicit_cutoffs,
    )
    return cuts, ex_dates


def _normalize_calendar_df(calendar_df: pd.DataFrame | None) -> pd.DataFrame:
    if calendar_df is None or calendar_df.empty:
        return pd.DataFrame(
            {
                "event_id": pd.Series(dtype="object"),
                "event_ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
                "timestamp": pd.Series(dtype="int64"),
                "country": pd.Series(dtype="object"),
                "indicator": pd.Series(dtype="object"),
                "importance": pd.Series(dtype="int64"),
                "actual": pd.Series(dtype="float64"),
                "forecast": pd.Series(dtype="float64"),
            }
        )
    df = calendar_df.copy()
    if "event_ts_utc" in df.columns:
        ts = pd.DatetimeIndex(pd.to_datetime(df["event_ts_utc"], utc=True)).as_unit("ns")
    elif "timestamp" in df.columns:
        ts = pd.DatetimeIndex(pd.to_datetime(df["timestamp"].astype("int64"), unit="s", utc=True)).as_unit("ns")
    elif "date" in df.columns:
        ts = pd.DatetimeIndex(pd.to_datetime(df["date"], utc=True)).as_unit("ns")
    else:
        raise ValueError("calendar_df must contain 'event_ts_utc', 'timestamp', or 'date'")
    df["event_ts_utc"] = ts
    df["timestamp"] = (ts.as_unit("ns").asi8 // 10**9).astype("int64")
    if "event_id" not in df.columns:
        df["event_id"] = [f"ev_{i}" for i in range(len(df))]
    if "country" not in df.columns:
        df["country"] = "US"
    df["country"] = df["country"].astype(str).str.strip().str.upper()
    if "indicator" not in df.columns:
        df["indicator"] = df.get("title", pd.Series("UNKNOWN", index=df.index)).astype(str)
    df["indicator"] = df["indicator"].astype(str).str.strip()
    if "importance" not in df.columns:
        df["importance"] = 0
    df["importance"] = pd.to_numeric(df["importance"], errors="coerce").fillna(0).astype("int64")
    for col in ("actual", "forecast"):
        if col not in df.columns:
            df[col] = np.nan
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    df = df.sort_values(["timestamp", "event_id"], kind="mergesort").drop_duplicates(
        subset=["event_id"], keep="last"
    )
    return df.reset_index(drop=True)


def prepare_macro_raw_features(
    index: pd.DatetimeIndex,
    calendar_df: pd.DataFrame | None,
    *,
    interval: str = "1D",
    calendar_id: str | None = None,
    session_type: str = "regular",
    explicit_cutoffs: pd.DatetimeIndex | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Stage 1 (causal, unscaled): builds schedule features & aligns raw surprise events to bars.

    ``macro_surprise_ewm`` is initialized to 0.0 here and MUST be filled per-split via
    ``fit_macro_surprise_scales`` + ``transform_macro_surprise_ewm`` using Train-only statistics.
    """
    n = len(index)
    iv = _normalize_interval_key(interval)
    cal_obj = _get_cal(calendar_id)
    cutoffs, ex_dates, span_starts = _compute_cutoffs_and_spans(
        index,
        interval=iv,
        calendar_id=cal_obj.calendar_id,
        session_type=session_type,
        explicit_cutoffs=explicit_cutoffs,
    )
    cutoff_ns = cutoffs.as_unit("ns").asi8

    cal = _normalize_calendar_df(calendar_df)
    cal_missing = calendar_df is None or calendar_df.empty

    high_today = np.zeros(n, dtype="float64")
    days_to_next = np.ones(n, dtype="float64")
    days_since = np.ones(n, dtype="float64")
    surprise_avail = np.zeros(n, dtype="float64")
    aligned_events: list[list[tuple[str, str, float]]] = [[] for _ in range(n)]
    pre_window_events: list[tuple[str, str, str, float]] = []
    release_events: list[tuple[pd.Timestamp, str, str, float]] = []

    excluded_missing_af = 0
    high_count = 0

    if not cal.empty and n > 0:
        ev_ns = cal["event_ts_utc"].dt.as_unit("ns").astype("int64").to_numpy()
        ev_imp = cal["importance"].to_numpy()
        ev_dates = [cal_obj.utc_to_session_date(ts.to_pydatetime()) for ts in cal["event_ts_utc"]]
        bar_date_ords = np.array([dt.date.fromisoformat(d).toordinal() for d in ex_dates], dtype="int64")
        span_start_ords = np.array([dt.date.fromisoformat(d).toordinal() for d in span_starts], dtype="int64")
        bar0_start_date = span_starts[0]

        # High-impact events
        high_mask = ev_imp >= 1
        high_count = int(high_mask.sum())
        if high_count > 0:
            high_ns = np.sort(ev_ns[high_mask])
            high_date_set = {ev_dates[i] for i in np.flatnonzero(high_mask)}
            high_date_ords = np.sort(
                np.unique(np.array([dt.date.fromisoformat(ev_dates[i]).toordinal() for i in np.flatnonzero(high_mask)], dtype="int64"))
            )
            for i in range(n):
                if iv == "1W":
                    lo_ord = int(span_start_ords[i])
                    hi_ord = int(bar_date_ords[i])
                    p_lo = int(np.searchsorted(high_date_ords, lo_ord, side="left"))
                    if p_lo < len(high_date_ords) and int(high_date_ords[p_lo]) <= hi_ord:
                        high_today[i] = 1.0
                elif ex_dates[i] in high_date_set:
                    high_today[i] = 1.0
                # days_to_next_high: earliest high-impact event date >= bar exchange date, scaled to [0, 1]
                pos_next = int(np.searchsorted(high_date_ords, bar_date_ords[i], side="left"))
                if pos_next < len(high_date_ords):
                    diff_next = float(high_date_ords[pos_next] - bar_date_ords[i])
                    days_to_next[i] = min(CAP_DAYS, max(0.0, diff_next)) / CAP_DAYS

                # days_since_high: STRICT event_ts < decision_cutoff_ts(t), scaled to [0, 1]
                pos_prev = int(np.searchsorted(high_ns, cutoff_ns[i], side="left")) - 1
                if pos_prev >= 0:
                    delta_days = (cutoff_ns[i] - high_ns[pos_prev]) / (86400.0 * 1e9)
                    days_since[i] = min(CAP_DAYS, max(0.0, float(delta_days))) / CAP_DAYS

        # Surprise events: assign strictly to the FIRST bar where event_ts < decision_cutoff_ts(t).
        # Events strictly prior to bar 0's session start go to pre_window_events for exact elapsed-session decay.
        actuals = cal["actual"].to_numpy(dtype="float64")
        forecasts = cal["forecast"].to_numpy(dtype="float64")
        countries = cal["country"].tolist()
        indicators = cal["indicator"].tolist()

        for j in range(len(cal)):
            a = actuals[j]
            f = forecasts[j]
            if not (np.isfinite(a) and np.isfinite(f)):
                excluded_missing_af += 1
                continue
            release_events.append((cal["event_ts_utc"].iloc[j], countries[j], indicators[j], float(a - f)))
            # First bar i with cutoff_ns[i] > ev_ns[j]  <=>  ev_ns[j] < cutoff_ns[i]
            bar_i = int(np.searchsorted(cutoff_ns, ev_ns[j], side="right"))
            if bar_i == 0 and ev_dates[j] < bar0_start_date:
                pre_window_events.append((ev_dates[j], countries[j], indicators[j], float(a - f)))
            elif 0 <= bar_i < n:
                aligned_events[bar_i].append((countries[j], indicators[j], float(a - f)))
                surprise_avail[bar_i] = 1.0

    out_df = pd.DataFrame(
        {
            "macro_high_impact_today": high_today,
            "macro_days_to_next_high": days_to_next,
            "macro_days_since_high": days_since,
            "macro_surprise_ewm": np.zeros(n, dtype="float64"),
            "macro_surprise_available": surprise_avail,
        },
        index=index,
    )

    n_with_surprise = int((surprise_avail > 0).sum())
    state = {
        "aligned_events": aligned_events,
        "pre_window_events": pre_window_events,
        "release_events": release_events,
        "exchange_dates": ex_dates,
        "week_start_dates": span_starts,
        "decision_cutoffs": cutoffs,
        "calendar_id": cal_obj.calendar_id,
        "interval": iv,
        "diagnostics": {
            "macro_calendar_missing": bool(cal_missing),
            "macro_event_count": int(len(cal)),
            "macro_high_impact_count": int(high_count),
            "macro_excluded_missing_actual_or_forecast": int(excluded_missing_af),
            "macro_bars_with_surprise": n_with_surprise,
            "macro_pre_window_surprise_count": int(len(pre_window_events)),
            "macro_surprise_missing_rate": float(1.0 - (n_with_surprise / n)) if n > 0 else 1.0,
        },
        "pit_disclosures": list(MACRO_PIT_DISCLOSURES),
    }
    return out_df, state


def fit_macro_surprise_scales(
    aligned_events: Sequence[Sequence[tuple[str, str, float]]],
    train_indices: Sequence[int] | np.ndarray,
) -> dict[str, Any]:
    """Fits per-(country, indicator) sigma_train STRICTLY from Train indices ONLY."""
    by_key: dict[tuple[str, str], list[float]] = {}
    all_train_vals: list[float] = []
    for idx in train_indices:
        i = int(idx)
        if 0 <= i < len(aligned_events):
            for ctry, ind, raw_s in aligned_events[i]:
                if np.isfinite(raw_s):
                    by_key.setdefault((ctry, ind), []).append(float(raw_s))
                    all_train_vals.append(float(raw_s))

    global_std = float(np.std(all_train_vals)) if len(all_train_vals) >= 2 else (
        float(np.mean(np.abs(all_train_vals))) if all_train_vals else 1.0
    )
    if not np.isfinite(global_std) or global_std < 1e-6:
        global_std = 1.0

    scales: dict[str, float] = {}
    for (ctry, ind), vals in by_key.items():
        if len(vals) >= 2:
            sd = float(np.std(vals))
            scales[f"{ctry}|{ind}"] = sd if (np.isfinite(sd) and sd >= 1e-6) else global_std
        else:
            abs_v = abs(vals[0])
            scales[f"{ctry}|{ind}"] = max(global_std, abs_v if abs_v >= 1e-6 else global_std)

    return {
        "per_indicator_sigma": scales,
        "global_sigma": global_std,
        "train_surprise_count": len(all_train_vals),
    }


def _elapsed_sessions(d1_str: str, d2_str: str, cal_obj: Any, cache_map: dict[tuple[str, str], int], *, historical: bool = False) -> int:
    if d2_str <= d1_str:
        return 0
    key = (d1_str, d2_str)
    hit = cache_map.get(key)
    if hit is not None:
        return hit
    d1 = dt.date.fromisoformat(d1_str)
    d2 = dt.date.fromisoformat(d2_str)
    if not historical:
        if cal_obj is not None:
            val = cal_obj.count_expected_sessions(d1_str, d2_str) - int(cal_obj.is_session(d1_str))
        else:
            val = int(np.busday_count(d1 + dt.timedelta(days=1), d2 + dt.timedelta(days=1)))
        cache_map[key] = val
        return val
    if (d2 - d1).days == 1:
        cache_map[key] = 1
        return 1
    if cal_obj is not None:
        if cal_obj.calendar_id == "CRYPTO_24_7":
            val = (d2 - d1).days
        else:
            cnt = int(cal_obj.count_expected_sessions(d1_str, d2_str))
            val = max(1, cnt - 1) if cal_obj.is_session(d1_str) else max(1, cnt)
    else:
        val = max(1, int(np.busday_count(d1_str, d2_str)))
    cache_map[key] = val
    return val


def transform_macro_surprise_ewm(
    aligned_events: Sequence[Sequence[tuple[str, str, float]]],
    scale_state: dict[str, Any],
    *,
    indices: Sequence[int] | np.ndarray | None = None,
    exchange_dates: Sequence[str] | None = None,
    half_life_sessions: float = DEFAULT_HALF_LIFE_SESSIONS,
    pre_window_events: Sequence[tuple[str, str, str, float]] | None = None,
    calendar_id: str | None = None,
    transform_version: str = TRANSFORM_VERSION,
    release_events: Sequence[tuple[pd.Timestamp, str, str, float]] | None = None,
    decision_cutoffs: pd.DatetimeIndex | None = None,
) -> np.ndarray:
    """Causally computes clipped standardized macro surprise EWM across bars.

    V3/V4 preserve release timestamps and average only truly simultaneous events.
    Pass ``release_events`` and ``decision_cutoffs`` from Stage 1 for release-time decay;
    bare three-field events describe only per-bar aggregates.
    V1/V2 retain historical bar grouping and session counting for exact saved replay.
    Decay uses exact elapsed trading sessions via ``MarketCalendar`` so intraday bars within
    a session preserve the 5-session half-life, weekly bars decay across ~5 sessions, and
    pre-window events decay cleanly by elapsed sessions prior to bar 0.
    """
    if transform_version not in SUPPORTED_TRANSFORM_VERSIONS:
        raise ValueError("Unsupported macro transform version")
    legacy = transform_version == LEGACY_TRANSFORM_VERSION
    legacy_sessions = transform_version in (LEGACY_TRANSFORM_VERSION, "train_only_zscore_winsor_v2")
    n_total = len(aligned_events)
    if indices is None:
        pos_list = list(range(n_total))
    else:
        pos_list = [int(i) for i in indices]
    n = len(pos_list)
    out = np.zeros(n, dtype="float64")
    if n == 0:
        return out

    scales: dict[str, float] = scale_state.get("per_indicator_sigma") or {}
    g_sigma = float(scale_state.get("global_sigma") or 1.0)
    if not np.isfinite(g_sigma) or g_sigma < 1e-6:
        g_sigma = 1.0
    decay = math.exp(-math.log(2.0) / max(float(half_life_sessions), 1e-6))
    cal_obj = _get_cal(calendar_id) if (pre_window_events or exchange_dates is not None) else None
    sess_cache: dict[tuple[str, str], int] = {}

    def _bar_z(evs: Sequence[tuple[str, str, float]]) -> float | None:
        z_vals: list[float] = []
        for ctry, ind, raw_s in evs:
            if not np.isfinite(raw_s):
                continue
            sig = float(scales.get(f"{ctry}|{ind}", g_sigma))
            if not np.isfinite(sig) or sig < 1e-6:
                sig = g_sigma
            z_vals.append(max(-SURPRISE_CLIP, min(SURPRISE_CLIP, float(raw_s) / sig)))
        return float(np.mean(z_vals)) if z_vals else None

    ewm_val = 0.0
    prev_date: str | None = None

    if not legacy_sessions and release_events is not None:
        if exchange_dates is None or decision_cutoffs is None:
            raise ValueError("Release-time macro decay requires exchange dates and decision cutoffs")
        by_time: dict[pd.Timestamp, list[tuple[str, str, float]]] = {}
        for stamp, ctry, ind, raw_s in release_events:
            by_time.setdefault(stamp, []).append((ctry, ind, raw_s))
        releases = sorted(by_time.items())
        release_i = 0
        for k, orig_i in enumerate(pos_list):
            cutoff = decision_cutoffs[orig_i]
            while release_i < len(releases) and releases[release_i][0] < cutoff:
                stamp, evs = releases[release_i]
                release_date = cal_obj.utc_to_session_date(stamp.to_pydatetime())
                if prev_date is not None:
                    ewm_val *= decay ** _elapsed_sessions(prev_date, release_date, cal_obj, sess_cache)
                bz = _bar_z(evs)
                if bz is not None:
                    ewm_val += (1.0 - decay) * bz
                prev_date = release_date
                release_i += 1
            cur_date = exchange_dates[orig_i]
            if prev_date is not None:
                ewm_val *= decay ** _elapsed_sessions(prev_date, cur_date, cal_obj, sess_cache)
            prev_date = cur_date
            out[k] = ewm_val
        return out

    if pre_window_events and exchange_dates is not None and pos_list[0] < len(exchange_dates):
        by_date: dict[str, list[tuple[str, str, float]]] = {}
        for ev_d, ctry, ind, raw_s in pre_window_events:
            by_date.setdefault(str(ev_d), []).append((ctry, ind, raw_s))
        first_bar_date = exchange_dates[pos_list[0]]
        for ev_d in sorted(by_date.keys()):
            if ev_d >= first_bar_date:
                continue
            if prev_date is not None and ev_d != prev_date:
                step = _elapsed_sessions(prev_date, ev_d, cal_obj, sess_cache, historical=legacy_sessions)
                ewm_val *= decay ** step
            bz = _bar_z(by_date[ev_d])
            if bz is not None:
                ewm_val += (1.0 - decay) * (bz - ewm_val if legacy else bz)
            prev_date = ev_d
        if prev_date is not None and first_bar_date > prev_date:
            step = _elapsed_sessions(prev_date, first_bar_date, cal_obj, sess_cache, historical=legacy_sessions)
            ewm_val *= decay ** step
        prev_date = first_bar_date

    for k, orig_i in enumerate(pos_list):
        cur_date = exchange_dates[orig_i] if (exchange_dates is not None and orig_i < len(exchange_dates)) else None
        if k > 0:
            if cur_date is None or prev_date is None:
                ewm_val *= decay
            elif cur_date != prev_date:
                step = _elapsed_sessions(prev_date, cur_date, cal_obj, sess_cache, historical=legacy_sessions)
                ewm_val *= decay ** step
        prev_date = cur_date

        evs = aligned_events[orig_i] if 0 <= orig_i < n_total else ()
        if evs:
            bz = _bar_z(evs)
            if bz is not None:
                ewm_val += (1.0 - decay) * (bz - ewm_val if legacy else bz)
        out[k] = ewm_val
    return out
