from __future__ import annotations

import math
import threading
import time
from typing import Any

import numpy as np
import pandas as pd

from backtester import Backtest, VALID_EXECUTION_MODES
from market_calendar import get_annualization_factor, is_intraday_interval
from strategy import Strategy


class _PrecomputedSignalStrategy(Strategy):
    """Replays precomputed signals without recalculating indicators or retraining ML."""

    def __init__(self, asset_data: pd.DataFrame, signals: np.ndarray):
        super().__init__(asset_data)
        self._signals = np.asarray(signals, dtype=int).ravel()

    def generate_signal(self):
        self.data["signal"] = self._signals[: len(self.data)]
        return self.data["signal"]


def _clean_val(v: Any) -> Any:
    if isinstance(v, (bool, np.bool_)):
        return bool(v)
    if isinstance(v, (int, np.integer)):
        return int(v)
    if isinstance(v, (float, np.floating)):
        fv = float(v)
        return None if (math.isnan(fv) or math.isinf(fv)) else fv
    if isinstance(v, dict):
        return {str(k): _clean_val(val) for k, val in v.items()}
    if isinstance(v, (list, tuple)):
        return [_clean_val(val) for val in v]
    return v


def _stress_factor(config: dict[str, Any], interval: str) -> float:
    value = config.get("annualization_factor")
    if value is None and interval == "1D":
        return get_annualization_factor("XNYS")[0]
    if value is None or not math.isfinite(float(value)) or float(value) <= 0:
        raise ValueError("Provide the source run's positive annualization_factor.")
    return float(value)


def run_monte_carlo(
    config: dict[str, Any],
    progress_cb: Any = None,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    """
    Runs chunked vectorized Monte Carlo simulations across Trade Bootstrap,
    Trade Permutation, or Daily Block Bootstrap, returning percentile fans and tail-risk metrics.
    """
    t0 = time.perf_counter()
    if cancel_event is not None and cancel_event.is_set():
        raise RuntimeError("Job cancelled by user.")

    raw_method = str(config.get("method", "bar_block_bootstrap")).lower()
    execution_mode = str(config.get("execution_mode", "same_bar_close_legacy"))
    if execution_mode not in VALID_EXECUTION_MODES:
        raise ValueError(f"Unsupported execution_mode {execution_mode!r}")
    interval = str(config.get("interval") or "1D")
    ann_factor = _stress_factor(config, interval)
    ann_basis = config.get("annualization_basis")
    is_intraday = is_intraday_interval(interval)
    has_bar_returns = config.get("bar_returns") is not None

    n_sims = int(config.get("n_simulations", 2000))
    block_size = int(config.get("block_size", 5))
    seed = int(config.get("seed", 42))
    starting_capital = float(config.get("starting_capital", 100_000.0))

    trade_returns = np.asarray(config.get("trade_returns") or [], dtype=float).ravel()
    raw_bar_rets = config.get("bar_returns") if has_bar_returns else config.get("daily_returns")
    bar_returns = np.asarray(raw_bar_rets or [], dtype=float).ravel()
    actual_eq_in = np.asarray(config.get("actual_equity") or [], dtype=float).ravel()

    if raw_method not in {"trade_bootstrap", "trade_permutation", "bar_block_bootstrap", "daily_block_bootstrap"}:
        raise ValueError(f"Unsupported Monte Carlo method '{raw_method}'.")
    is_block_method = raw_method in {"bar_block_bootstrap", "daily_block_bootstrap"}
    if not (500 <= n_sims <= 10_000):
        raise ValueError(f"n_simulations must be between 500 and 10,000 (got {n_sims}).")
    if not (2 <= block_size <= 30):
        raise ValueError(f"block_size must be between 2 and 30 (got {block_size}).")
    if starting_capital <= 0:
        raise ValueError("starting_capital must be > 0.")

    trade_returns = np.clip(trade_returns[np.isfinite(trade_returns)], -0.99, 10.0)
    bar_returns = np.clip(bar_returns[np.isfinite(bar_returns)], -0.99, 5.0)

    if not is_block_method and len(trade_returns) == 0:
        raise ValueError("No executed trades available for trade-level Monte Carlo. Use Bar Block Bootstrap instead.")
    if is_block_method and len(bar_returns) < 5:
        raise ValueError("Insufficient bar return observations for Bar Block Bootstrap.")

    # Legacy alias preservation: when called with daily-only payload & no bar_returns/bar_block_bootstrap,
    # keep legacy recommended_method label 'daily_block_bootstrap' while exposing canonical 'bar_block_bootstrap'.
    use_legacy_rec_label = (not is_intraday) and (not has_bar_returns) and (raw_method != "bar_block_bootstrap")
    low_trades = len(trade_returns) < 10
    rec_canonical = "bar_block_bootstrap" if low_trades else "trade_bootstrap"
    recommended_method = ("daily_block_bootstrap" if use_legacy_rec_label else "bar_block_bootstrap") if low_trades else "trade_bootstrap"
    low_trade_warning = (
        f"Only {len(trade_returns)} trades recorded; "
        f"{'Daily' if use_legacy_rec_label else 'Bar'} Block Bootstrap is recommended for richer path variance."
        if low_trades
        else None
    )

    rng = np.random.default_rng(seed)
    chunk_size = 500

    # Determine simulation step count + actual reference trajectory
    if is_block_method:
        n_steps = len(bar_returns)
        if len(actual_eq_in) == n_steps:
            actual_series = np.r_[starting_capital, actual_eq_in]
        else:
            actual_series = np.r_[starting_capital, starting_capital * np.cumprod(1.0 + bar_returns)]
    else:
        n_steps = len(trade_returns)
        actual_series = np.r_[starting_capital, starting_capital * np.cumprod(1.0 + trade_returns)]

    paths = np.empty((n_sims, n_steps + 1), dtype=float)
    done = 0

    while done < n_sims:
        if cancel_event is not None and cancel_event.is_set():
            raise RuntimeError("Job cancelled by user.")
        b = min(chunk_size, n_sims - done)

        if raw_method == "trade_bootstrap":
            idx = rng.integers(0, n_steps, size=(b, n_steps))
            sampled = trade_returns[idx]
        elif raw_method == "trade_permutation":
            # Vectorized batched row permutations
            noise = rng.random((b, n_steps))
            perm = np.argsort(noise, axis=1)
            sampled = trade_returns[perm]
        else:
            # Circular block bootstrap (bar_block_bootstrap / legacy daily_block_bootstrap)
            n_blocks = int(math.ceil(n_steps / block_size))
            starts = rng.integers(0, n_steps, size=(b, n_blocks))
            offsets = np.arange(block_size)[None, None, :]
            indices = (starts[:, :, None] + offsets) % n_steps
            sampled = bar_returns[indices.reshape(b, n_blocks * block_size)[:, :n_steps]]

        comp = starting_capital * np.cumprod(1.0 + sampled, axis=1)
        paths[done: done + b, 0] = starting_capital
        paths[done: done + b, 1:] = comp
        done += b

        if progress_cb is not None:
            pct = 10 + int(85 * (done / n_sims))
            progress_cb({
                "stage": "monte_carlo",
                "percent": min(95, pct),
                "message": f"Simulated {done}/{n_sims} paths ({raw_method})...",
            })

    final_equities = paths[:, -1]
    total_returns = (final_equities - starting_capital) / starting_capital

    running_peaks = np.maximum.accumulate(paths, axis=1)
    drawdowns = (paths - running_peaks) / np.maximum(running_peaks, 1e-12)
    max_drawdowns = np.min(drawdowns, axis=1)

    p5_curve = np.percentile(paths, 5, axis=0)
    p25_curve = np.percentile(paths, 25, axis=0)
    p50_curve = np.percentile(paths, 50, axis=0)
    p75_curve = np.percentile(paths, 75, axis=0)
    p95_curve = np.percentile(paths, 95, axis=0)

    total_pts = n_steps + 1
    if total_pts > 200:
        sample_idx = np.unique(np.linspace(0, total_pts - 1, 200, dtype=int))
    else:
        sample_idx = np.arange(total_pts)

    fan_curves = [
        {
            "step": int(i),
            "p5": float(p5_curve[i]),
            "p25": float(p25_curve[i]),
            "p50": float(p50_curve[i]),
            "p75": float(p75_curve[i]),
            "p95": float(p95_curve[i]),
            "actual": float(actual_series[i]) if i < len(actual_series) else float(actual_series[-1]),
        }
        for i in sample_idx
    ]

    # 16-bin Max Drawdown histogram (negative percentages converted to magnitude [0, max] or signed)
    dd_pct = max_drawdowns * 100.0
    counts, edges = np.histogram(dd_pct, bins=16)
    drawdown_histogram = [
        {
            "bin_start": float(edges[i]),
            "bin_end": float(edges[i + 1]),
            "count": int(counts[i]),
            "pct": float(counts[i] / n_sims),
        }
        for i in range(len(counts))
    ]

    var_95 = float(np.percentile(total_returns, 5))
    tail = total_returns[total_returns <= var_95]
    cvar_95 = float(np.mean(tail)) if len(tail) > 0 else var_95

    act_peaks = np.maximum.accumulate(actual_series)
    act_dd = float(np.min((actual_series - act_peaks) / np.maximum(act_peaks, 1e-12)))

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    if progress_cb is not None:
        progress_cb({"stage": "complete", "percent": 100, "message": f"Monte Carlo completed ({n_sims} paths) in {runtime_ms:.0f} ms"})

    return _clean_val({
        "metadata": {
            "method": raw_method,
            "execution_mode": execution_mode,
            "method_canonical": "bar_block_bootstrap" if is_block_method else raw_method,
            "recommended_method": recommended_method,
            "recommended_method_canonical": rec_canonical,
            "block_unit": "bars" if is_intraday else ("weeks" if interval == "1W" else "days"),
            "interval": interval,
            "annualization_factor": ann_factor,
            "annualization_basis": ann_basis,
            "low_trade_warning": low_trade_warning,
            "n_simulations": n_sims,
            "block_size": block_size if is_block_method else None,
            "n_trades": int(len(trade_returns)),
            "n_steps": int(n_steps),
            "starting_capital": starting_capital,
            "seed": seed,
            "runtime_ms": runtime_ms,
        },
        "summary": {
            "median_final_equity": float(np.percentile(final_equities, 50)),
            "p5_final_equity": float(np.percentile(final_equities, 5)),
            "p95_final_equity": float(np.percentile(final_equities, 95)),
            "var_95_return": var_95,
            "cvar_95_return": cvar_95,
            "median_max_drawdown": float(np.percentile(max_drawdowns, 50)),
            "p95_max_drawdown": float(np.percentile(max_drawdowns, 5)),  # worst 5% tail (most negative)
            "prob_loss": float(np.mean(total_returns < 0.0)),
            "prob_dd_20": float(np.mean(max_drawdowns <= -0.20)),
            "actual_final_equity": float(actual_series[-1]),
            "actual_max_drawdown": act_dd,
        },
        "fan_curves": fan_curves,
        "drawdown_histogram": drawdown_histogram,
    })


def _find_breakeven_bps(curve: list[dict[str, Any]], key: str) -> dict[str, Any]:
    if not curve:
        return {"bps": None, "status": "unavailable"}
    if float(curve[0][key]) <= 0.0:
        return {"bps": 0.0, "status": "negative_at_zero"}

    for i in range(1, len(curve)):
        y0 = float(curve[i - 1][key])
        y1 = float(curve[i][key])
        x0 = float(curve[i - 1]["cost_bps"])
        x1 = float(curve[i]["cost_bps"])
        if y0 > 0.0 and y1 <= 0.0:
            frac = y0 / max(y0 - y1, 1e-12)
            return {"bps": round(x0 + frac * (x1 - x0), 1), "status": "crossed"}

    return {"bps": None, "status": "survives_max", "max_tested_bps": float(curve[-1]["cost_bps"])}


def run_friction_stress(
    config: dict[str, Any],
    progress_cb: Any = None,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    """
    Re-simulates precomputed price + signal bars across 0..max_bps total friction
    plus a 5x5 Commission (%) x Slippage (bps) sensitivity matrix.
    """
    t0 = time.perf_counter()
    if cancel_event is not None and cancel_event.is_set():
        raise RuntimeError("Job cancelled by user.")

    series = config.get("price_series") or []
    starting_capital = float(config.get("starting_capital", 100_000.0))
    max_bps = float(config.get("max_bps", 100.0))
    steps = int(config.get("steps", 21))
    interval = str(config.get("interval") or "1D")
    execution_mode = str(config.get("execution_mode") or "same_bar_close_legacy")
    ann_factor = _stress_factor(config, interval)
    ann_basis = config.get("annualization_basis")
    fractional_qty_allowed = bool(config.get("fractional_qty_allowed", False))
    qty_step = float(config.get("qty_step", 1.0))
    min_order_notional = float(config.get("min_order_notional", 0.0))
    fallback_half_spread_bps = float(config.get("fallback_half_spread_bps", 0.0))

    if len(series) < 5:
        raise ValueError("At least 5 price bars are required for friction stress testing.")
    if execution_mode not in VALID_EXECUTION_MODES:
        raise ValueError(f"Unsupported execution_mode '{execution_mode}'. Allowed: {list(VALID_EXECUTION_MODES)}")
    if not (10.0 <= max_bps <= 250.0):
        raise ValueError("max_bps must be between 10 and 250.")
    if not (5 <= steps <= 31):
        raise ValueError("steps must be between 5 and 31.")

    has_ts = all(pt.get("timestamp") is not None for pt in series)
    if has_ts:
        dates = pd.to_datetime([int(pt["timestamp"]) for pt in series], unit="s", utc=True)
    else:
        dates = pd.to_datetime([str(pt["date"]) for pt in series], utc=True)
    closes = np.asarray([float(pt["close"]) for pt in series], dtype=float)
    signals = np.asarray([int(pt.get("signal", 0)) for pt in series], dtype=int)

    df_cols: dict[str, Any] = {"Close": closes}
    if execution_mode == "next_bar_open":
        opens_raw: list[float] = []
        for idx_b, pt in enumerate(series):
            ov = pt.get("open")
            if ov is None:
                raise ValueError(
                    f"execution_mode='next_bar_open' requires finite positive 'open' on every bar (missing at bar {idx_b})."
                )
            of = float(ov)
            if not math.isfinite(of) or of <= 0:
                raise ValueError(
                    f"execution_mode='next_bar_open' requires finite positive 'open' on every bar (got {ov!r} at bar {idx_b})."
                )
            opens_raw.append(of)
        df_cols["Open"] = np.asarray(opens_raw, dtype=float)
    elif any(pt.get("open") is not None for pt in series):
        df_cols["Open"] = np.asarray(
            [float(pt["open"]) if pt.get("open") is not None else float(pt["close"]) for pt in series],
            dtype=float,
        )

    price_df = pd.DataFrame(df_cols, index=dates)

    def _run_once(comm_frac: float, slip_frac: float) -> dict[str, Any]:
        strat = _PrecomputedSignalStrategy(price_df.copy(), signals)
        bt = Backtest(
            price_df.copy(),
            strat,
            starting_cash=starting_capital,
            commission=comm_frac,
            slippage=slip_frac,
            annualization_factor=ann_factor,
            annualization_basis=ann_basis,
            execution_mode=execution_mode,
            fractional_qty_allowed=fractional_qty_allowed,
            qty_step=qty_step,
            min_order_notional=min_order_notional,
            fallback_half_spread_bps=fallback_half_spread_bps,
        )
        bt.run()
        m = bt.cal_metrics()
        ret = float(m["Total returns"])
        bench = float(m["Baseline score (buy-hold)"])
        return {
            "total_return": ret,
            "sharpe_ratio": float(m["Sharpe Ratio"]),
            "max_drawdown": float(m["Max drawdown"]),
            "total_fees": float(bt.total_fees),
            "alpha": ret - bench,
            **({"pending_unfilled_final_signal": bt.pending_unfilled_final_signal} if execution_mode == "next_bar_open" else {}),
        }

    bps_grid = np.linspace(0.0, max_bps, steps)
    decay_curve: list[dict[str, Any]] = []
    for idx, bps in enumerate(bps_grid):
        if cancel_event is not None and cancel_event.is_set():
            raise RuntimeError("Job cancelled by user.")
        # Split total one-way bps symmetrically between commission & slippage
        half_frac = (float(bps) / 2.0) / 10_000.0
        res = _run_once(half_frac, half_frac)
        decay_curve.append({"cost_bps": round(float(bps), 2), **res})
        if progress_cb is not None and (idx % 4 == 0 or idx == len(bps_grid) - 1):
            progress_cb({
                "stage": "friction",
                "percent": 15 + int(50 * ((idx + 1) / len(bps_grid))),
                "message": f"Sweeping execution cost {bps:.0f}/{max_bps:.0f} bps...",
            })

    commissions_pct = [0.0, 0.02, 0.05, 0.10, 0.25]
    slippages_bps = [0.0, 2.0, 5.0, 15.0, 30.0]
    matrix_cells: list[dict[str, Any]] = []

    for si, slip_bps in enumerate(slippages_bps):
        for ci, comm_pct in enumerate(commissions_pct):
            if cancel_event is not None and cancel_event.is_set():
                raise RuntimeError("Job cancelled by user.")
            res = _run_once(comm_pct / 100.0, slip_bps / 10_000.0)
            matrix_cells.append({
                "comm_idx": ci,
                "slip_idx": si,
                "commission_pct": comm_pct,
                "slippage_bps": slip_bps,
                **res,
            })

    zero_return_be = _find_breakeven_bps(decay_curve, "total_return")
    zero_alpha_be = _find_breakeven_bps(decay_curve, "alpha")

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    if progress_cb is not None:
        progress_cb({"stage": "complete", "percent": 100, "message": f"Friction stress completed in {runtime_ms:.0f} ms"})

    return _clean_val({
        "metadata": {
            "bars": len(price_df),
            "interval": interval,
            "execution_mode": execution_mode,
            "annualization_factor": ann_factor,
            "annualization_basis": ann_basis,
            "fractional_qty_allowed": fractional_qty_allowed,
            "qty_step": qty_step,
            "min_order_notional": min_order_notional,
            "fallback_half_spread_bps": fallback_half_spread_bps,
            "starting_capital": starting_capital,
            "max_bps": max_bps,
            "steps": steps,
            "runtime_ms": runtime_ms,
        },
        "breakeven": {
            "zero_return": zero_return_be,
            "zero_alpha": zero_alpha_be,
        },
        "decay_curve": decay_curve,
        "matrix": {
            "commissions_pct": commissions_pct,
            "slippages_bps": slippages_bps,
            "cells": matrix_cells,
        },
    })
