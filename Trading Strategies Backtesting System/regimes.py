from __future__ import annotations

import math
from typing import Any

import numpy as np
import pandas as pd


from market_calendar import annualize_return, get_annualization_factor, format_series_timestamp, is_intraday_interval


def _clean_float(val: Any, default: float = 0.0) -> float:
    f = float(val)
    if math.isnan(f) or math.isinf(f):
        return default
    return f


def _summarize_mask(
    mask: np.ndarray,
    label: str,
    strat_rets: np.ndarray,
    bench_rets: np.ndarray,
    signals: np.ndarray,
    total_bars: int,
    annualization_factor: float,
) -> dict[str, Any]:
    bars = int(np.sum(mask))
    if bars == 0:
        return {
            "regime": label,
            "days": 0,
            "bars": 0,
            "pct_of_period": 0.0,
            "exposure_pct": 0.0,
            "cumulative_return": 0.0,
            "annualized_return": 0.0,
            "sharpe_ratio": 0.0,
            "benchmark_return": 0.0,
            "alpha": 0.0,
            "win_day_rate": 0.0,
            "max_drawdown": 0.0,
        }

    r_s = strat_rets[mask]
    r_b = bench_rets[mask]
    sig_s = signals[mask]

    cum_ret = _clean_float(np.prod(1.0 + r_s) - 1.0)
    bench_cum = _clean_float(np.prod(1.0 + r_b) - 1.0)
    # Non-contiguous regime slices use nominal A / N annualization
    if bars > 0 and (1.0 + cum_ret) > 0:
        ann_ret = annualize_return(cum_ret, annualization_factor / bars)
    else:
        ann_ret = 0.0

    std_s = float(np.std(r_s, ddof=1)) if bars > 1 else 0.0
    sharpe = _clean_float(np.sqrt(annualization_factor) * (float(np.mean(r_s)) / std_s)) if std_s > 1e-12 else 0.0

    # Compound sub-series starting from 1.0 so first-bar losses show drawdown accurately
    eq_sub = np.cumprod(1.0 + r_s)
    peaks = np.maximum(1.0, np.maximum.accumulate(eq_sub))
    dd_sub = (eq_sub - peaks) / peaks
    max_dd = _clean_float(np.min(dd_sub)) if len(dd_sub) > 0 else 0.0

    exposure_pct = _clean_float(np.mean(sig_s == 1))
    win_day_rate = _clean_float(np.mean(r_s > 0))

    return {
        "regime": label,
        "days": bars,
        "bars": bars,
        "pct_of_period": _clean_float(bars / max(total_bars, 1)),
        "exposure_pct": exposure_pct,
        "cumulative_return": cum_ret,
        "annualized_return": ann_ret,
        "sharpe_ratio": sharpe,
        "benchmark_return": bench_cum,
        "alpha": cum_ret - bench_cum,
        "win_day_rate": win_day_rate,
        "max_drawdown": max_dd,
    }


def _compute_adx_or_er(hist: pd.DataFrame) -> tuple[pd.Series, bool]:
    """Computes Wilder ADX(14) from OHLC, falling back to Kaufman ER on Close-only series."""
    close = hist["Close"].astype(float)
    has_hl = "High" in hist.columns and "Low" in hist.columns
    if has_hl:
        high = hist["High"].astype(float)
        low = hist["Low"].astype(float)
        spread = (high - low).abs().max()
        has_hl = bool(pd.notna(spread) and float(spread) > 1e-12)

    if not has_hl:
        net_change = (close - close.shift(20)).abs()
        path_len = close.diff().abs().rolling(20, min_periods=5).sum()
        er = (net_change / path_len.replace(0.0, np.nan)).fillna(0.0)
        return (er * 60.0), True

    high = hist["High"].astype(float)
    low = hist["Low"].astype(float)
    prev_close = close.shift(1)

    tr = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)

    up_move = high.diff()
    down_move = -low.diff()

    plus_dm = pd.Series(
        np.where((up_move > down_move) & (up_move > 0), up_move, 0.0),
        index=hist.index,
    )
    minus_dm = pd.Series(
        np.where((down_move > up_move) & (down_move > 0), down_move, 0.0),
        index=hist.index,
    )

    alpha = 1.0 / 14.0
    atr = tr.ewm(alpha=alpha, adjust=False).mean().replace(0.0, np.nan)
    plus_di = 100.0 * (plus_dm.ewm(alpha=alpha, adjust=False).mean() / atr)
    minus_di = 100.0 * (minus_dm.ewm(alpha=alpha, adjust=False).mean() / atr)

    denom = (plus_di + minus_di).replace(0.0, np.nan)
    dx = 100.0 * ((plus_di - minus_di).abs() / denom)
    adx = dx.ewm(alpha=alpha, adjust=False).mean().fillna(0.0)
    return adx, False


def compute_regime_breakdown(
    full_df: pd.DataFrame,
    equity_df: pd.DataFrame,
    *,
    annualization_factor: float | None = None,
    annualization_basis: str | None = None,
    interval: str = "1D",
    calendar: Any | None = None,
    execution_mode: str = "same_bar_close_legacy",
) -> dict[str, Any] | None:
    """
    Tags each simulated bar by Volatility (Low/High vs median) and Trend (Bull/Bear/Choppy)
    plus 4-Quadrant market state without lookahead beyond equity_df's end date.
    Non-contiguous regime slices use nominal ``A / N`` annualization.
    """
    if equity_df is None or len(equity_df) < 5 or full_df is None or full_df.empty:
        return None

    if annualization_factor is None:
        annualization_factor, annualization_basis = get_annualization_factor(getattr(calendar, "calendar_id", None), interval)
    ann_factor = float(annualization_factor)
    if not math.isfinite(ann_factor) or ann_factor <= 0:
        raise ValueError("annualization_factor must be finite and positive")
    unit_label = "bars" if is_intraday_interval(interval) else ("weeks" if interval == "1W" else "days")

    max_ts = equity_df.index.max()
    hist = full_df.loc[full_df.index <= max_ts].copy()
    if hist.empty:
        return None

    close_hist = hist["Close"].astype(float)
    bar_ret_hist = close_hist.pct_change()
    vol_hist = bar_ret_hist.rolling(20, min_periods=5).std() * np.sqrt(ann_factor)
    sma50_hist = close_hist.rolling(50, min_periods=10).mean()
    adx_hist, used_er_fallback = _compute_adx_or_er(hist)

    idx = equity_df.index
    close_al = close_hist.reindex(idx).bfill().ffill().fillna(0.0)
    vol_al = vol_hist.reindex(idx).bfill().ffill().fillna(0.0)
    sma50_al = sma50_hist.reindex(idx).bfill().ffill().fillna(close_al)
    adx_al = adx_hist.reindex(idx).bfill().ffill().fillna(0.0)

    vol_vals = vol_al.values.astype(float)
    vol_med = _clean_float(np.median(vol_vals))
    adx_thresh = 20.0

    is_high_vol = vol_vals > vol_med
    is_bull = close_al.values.astype(float) > sma50_al.values.astype(float)
    is_trending = adx_al.values.astype(float) >= adx_thresh

    vol_labels = np.where(is_high_vol, "High Volatility", "Low Volatility")
    trend_labels = np.where(
        ~is_trending,
        "Choppy",
        np.where(is_bull, "Bull Trending", "Bear Trending"),
    )
    quad_labels = np.where(
        is_bull & (~is_high_vol),
        "Bull-Quiet",
        np.where(
            is_bull & is_high_vol,
            "Bull-Volatile",
            np.where((~is_bull) & (~is_high_vol), "Bear-Quiet", "Bear-Volatile"),
        ),
    )

    strat_rets = equity_df["equity"].astype(float).pct_change().fillna(0.0).values
    bench_rets = equity_df["benchmark_equity"].astype(float).pct_change().fillna(0.0).values
    signals = equity_df["signal"].astype(int).values
    n_bars = len(equity_df)

    volatility_rows = [
        _summarize_mask(vol_labels == lbl, lbl, strat_rets, bench_rets, signals, n_bars, ann_factor)
        for lbl in ("Low Volatility", "High Volatility")
    ]
    trend_rows = [
        _summarize_mask(trend_labels == lbl, lbl, strat_rets, bench_rets, signals, n_bars, ann_factor)
        for lbl in ("Bull Trending", "Bear Trending", "Choppy")
    ]
    quadrant_rows = [
        _summarize_mask(quad_labels == lbl, lbl, strat_rets, bench_rets, signals, n_bars, ann_factor)
        for lbl in ("Bull-Quiet", "Bull-Volatile", "Bear-Quiet", "Bear-Volatile")
    ]

    timeline = []
    for i, ts in enumerate(idx):
        tf = format_series_timestamp(ts, interval=interval, calendar=calendar)
        timeline.append({
            "date": tf["date"],
            "timestamp": tf["timestamp"],
            "exchange_date": tf["exchange_date"],
            "vol_regime": str(vol_labels[i]),
            "trend_regime": str(trend_labels[i]),
            "quadrant": str(quad_labels[i]),
        })

    return {
        "vol_threshold_ann": vol_med,
        "adx_threshold": adx_thresh,
        "used_er_fallback": bool(used_er_fallback),
        "total_days": n_bars,
        "total_bars": n_bars,
        "unit_label": unit_label,
        "interval": interval,
        "execution_mode": execution_mode,
        "annualization_factor": ann_factor,
        "annualization_basis": annualization_basis or f"nominal {ann_factor:g} bars/yr (A/N non-contiguous slice convention)",
        "volatility": volatility_rows,
        "trend": trend_rows,
        "quadrants": quadrant_rows,
        "timeline": timeline,
    }
