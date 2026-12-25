"""Point-in-time macroeconomic event feature engineering (Phase 4, exact 4 macro columns).

Produces:
  1. ``macro_high_impact_today``  — 1.0 if a High-importance event occurs on bar's exchange date.
  2. ``macro_days_to_next_high``  — days until next scheduled High-importance event (capped at 30.0).
  3. ``macro_days_since_high``    — days since last strictly prior High-importance event (capped at 30.0).
  4. ``macro_surprise_ewm``       — EWM (half-life 5 trading sessions) of clipped train-standardized surprises.

Strict anti-leakage guarantees:
  - ``event_ts < decision_cutoff_ts(t)`` strictly enforced for ``macro_days_since_high`` and
    ``macro_surprise_ewm`` (events AT or AFTER the cutoff are excluded from bar ``t``).
  - Two-stage surprise scaling: ``fit_macro_surprise_scales`` fits per-``(country, indicator)``
    ``sigma_train`` strictly on the Train partition; Val/Tune/Test never influence scales.
  - Simultaneous events mapped to the same bar are averaged.
  - Events missing ``actual`` or ``forecast`` are excluded (neutral 0.0 prior).
  - Honest PIT disclosures cover retrospective calendar schedules and revised historical actuals.
"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any, Sequence
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

UTC = dt.timezone.utc
NY_TZ = ZoneInfo("America/New_York")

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


def compute_decision_cutoffs(
    index: pd.DatetimeIndex,
    *,
    interval: str = "1D",
    calendar_id: str | None = None,
    session_type: str = "regular",
    explicit_cutoffs: pd.DatetimeIndex | None = None,
) -> tuple[pd.DatetimeIndex, list[str]]:
    """Computes strict UTC decision_cutoff_ts and exchange_date strings per bar.

    Rules:
      - Daily/Weekly equity sessions: 16:00 America/New_York (session close) for that exchange date.
      - Daily/Weekly 24/7 crypto/FX: 23:59:59 UTC for that date.
      - Intraday (1m/5m/15m/1h/4h): bar_close_ts - 60 seconds.
    """
    utc_idx = _to_utc_index(index)
    iv = _normalize_interval_key(interval)
    cal_upper = str(calendar_id or "").upper()
    is_24_7 = cal_upper in {"CRYPTO_24_7", "FX_24_5"}

    if iv in _INTRADAY_BAR_SECONDS:
        dur = pd.Timedelta(seconds=_INTRADAY_BAR_SECONDS[iv])
        if is_24_7:
            ex_dates = [ts.strftime("%Y-%m-%d") for ts in utc_idx]
        else:
            ex_dates = [ts.tz_convert(NY_TZ).strftime("%Y-%m-%d") for ts in utc_idx]
        if explicit_cutoffs is not None:
            cuts = _to_utc_index(explicit_cutoffs)
        else:
            cuts = (utc_idx + dur - pd.Timedelta(seconds=60)).as_unit("ns")
        return cuts, ex_dates

    # Daily / Weekly
    ex_dates = []
    cut_list = []
    for ts in utc_idx:
        if is_24_7:
            d_str = ts.strftime("%Y-%m-%d")
            ex_dates.append(d_str)
            d_obj = dt.date.fromisoformat(d_str)
            cut_list.append(dt.datetime(d_obj.year, d_obj.month, d_obj.day, 23, 59, 59, tzinfo=UTC))
        else:
            # Handle UTC session-close stamps (e.g., 21:00Z / 20:00Z) or naive daily midnight dates
            ts_ny = ts.tz_convert(NY_TZ)
            if ts.hour == 0 and ts.minute == 0 and ts.second == 0:
                d_obj = ts.date()
            else:
                d_obj = ts_ny.date()
            ex_dates.append(d_obj.isoformat())
            cut_ny = dt.datetime(d_obj.year, d_obj.month, d_obj.day, 16, 0, 0, tzinfo=NY_TZ)
            cut_list.append(cut_ny.astimezone(UTC))

    if explicit_cutoffs is not None:
        cuts = _to_utc_index(explicit_cutoffs)
    else:
        cuts = pd.DatetimeIndex(cut_list, tz="UTC").as_unit("ns")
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
    cutoffs, ex_dates = compute_decision_cutoffs(
        index,
        interval=interval,
        calendar_id=calendar_id,
        session_type=session_type,
        explicit_cutoffs=explicit_cutoffs,
    )
    cutoff_ns = cutoffs.as_unit("ns").asi8

    cal = _normalize_calendar_df(calendar_df)
    cal_missing = calendar_df is None or calendar_df.empty

    high_today = np.zeros(n, dtype="float64")
    days_to_next = np.full(n, CAP_DAYS, dtype="float64")
    days_since = np.full(n, CAP_DAYS, dtype="float64")
    surprise_avail = np.zeros(n, dtype="float64")
    aligned_events: list[list[tuple[str, str, float]]] = [[] for _ in range(n)]

    excluded_missing_af = 0
    high_count = 0

    if not cal.empty and n > 0:
        ev_ns = cal["event_ts_utc"].dt.as_unit("ns").astype("int64").to_numpy()
        ev_imp = cal["importance"].to_numpy()
        ev_dates = [ts.tz_convert(NY_TZ).strftime("%Y-%m-%d") if str(calendar_id or "").upper() not in {"CRYPTO_24_7", "FX_24_5"} else ts.strftime("%Y-%m-%d") for ts in cal["event_ts_utc"]]
        bar_date_ords = np.array([dt.date.fromisoformat(d).toordinal() for d in ex_dates], dtype="int64")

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
                if ex_dates[i] in high_date_set:
                    high_today[i] = 1.0
                # days_to_next_high: earliest high-impact event date >= bar exchange date (or strictly > cutoff if same day passed? keep calendar schedule day diff >= 0)
                pos_next = int(np.searchsorted(high_date_ords, bar_date_ords[i], side="left"))
                if pos_next < len(high_date_ords):
                    diff_next = float(high_date_ords[pos_next] - bar_date_ords[i])
                    days_to_next[i] = min(CAP_DAYS, max(0.0, diff_next))

                # days_since_high: STRICT event_ts < decision_cutoff_ts(t)
                pos_prev = int(np.searchsorted(high_ns, cutoff_ns[i], side="left")) - 1
                if pos_prev >= 0:
                    delta_days = (cutoff_ns[i] - high_ns[pos_prev]) / (86400.0 * 1e9)
                    days_since[i] = min(CAP_DAYS, max(0.0, float(delta_days)))

        # Surprise events: assign strictly to the FIRST bar where event_ts < decision_cutoff_ts(t)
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
            # First bar i with cutoff_ns[i] > ev_ns[j]  <=>  ev_ns[j] < cutoff_ns[i]
            bar_i = int(np.searchsorted(cutoff_ns, ev_ns[j], side="right"))
            if 0 <= bar_i < n:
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
        "exchange_dates": ex_dates,
        "decision_cutoffs": cutoffs,
        "interval": _normalize_interval_key(interval),
        "diagnostics": {
            "macro_calendar_missing": bool(cal_missing),
            "macro_event_count": int(len(cal)),
            "macro_high_impact_count": int(high_count),
            "macro_excluded_missing_actual_or_forecast": int(excluded_missing_af),
            "macro_bars_with_surprise": n_with_surprise,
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


def transform_macro_surprise_ewm(
    aligned_events: Sequence[Sequence[tuple[str, str, float]]],
    scale_state: dict[str, Any],
    *,
    indices: Sequence[int] | np.ndarray | None = None,
    exchange_dates: Sequence[str] | None = None,
    half_life_sessions: float = DEFAULT_HALF_LIFE_SESSIONS,
) -> np.ndarray:
    """Causally computes clipped standardized macro surprise EWM across bars.

    Simultaneous events mapped to the same bar are averaged.
    Decay uses exact session transitions when ``exchange_dates`` is supplied so intraday bars
    within the same session preserve the 5-session half-life rather than collapsing to 5 bars.
    """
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

    ewm_val = 0.0
    prev_date: str | None = None
    for k, orig_i in enumerate(pos_list):
        cur_date = exchange_dates[orig_i] if (exchange_dates is not None and orig_i < len(exchange_dates)) else None
        if k > 0:
            if cur_date is None or prev_date is None or cur_date != prev_date:
                ewm_val *= decay
        prev_date = cur_date

        evs = aligned_events[orig_i] if 0 <= orig_i < n_total else ()
        if evs:
            z_vals: list[float] = []
            for ctry, ind, raw_s in evs:
                if not np.isfinite(raw_s):
                    continue
                sig = float(scales.get(f"{ctry}|{ind}", g_sigma))
                if not np.isfinite(sig) or sig < 1e-6:
                    sig = g_sigma
                z = max(-SURPRISE_CLIP, min(SURPRISE_CLIP, float(raw_s) / sig))
                z_vals.append(z)
            if z_vals:
                bar_z = float(np.mean(z_vals))
                # Inject bar's averaged standardized surprise causally
                ewm_val = ewm_val + (1.0 - decay) * (bar_z - ewm_val)
        out[k] = ewm_val
    return out
