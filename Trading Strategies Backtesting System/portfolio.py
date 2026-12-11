from __future__ import annotations

import math
import time
from typing import Any

import numpy as np
import pandas as pd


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


def run_portfolio_simulation(
    sleeves: list[dict[str, Any]],
    config: dict[str, Any],
) -> dict[str, Any]:
    """
    Combines 2-6 strategy sleeves into a single multi-strategy portfolio with
    Configurable weighting (equal/inverse_vol/custom), rebalancing, correlation matrix,
    Diversification Ratio, and marginal risk contributions.
    """
    t0 = time.perf_counter()
    if not (2 <= len(sleeves) <= 6):
        raise ValueError(f"Portfolio requires between 2 and 6 sleeves (got {len(sleeves)}).")

    weighting = str(config.get("weighting", "equal")).lower()
    rebalance = str(config.get("rebalance", "monthly")).lower()
    alignment = str(config.get("alignment", "intersection")).lower()
    starting_capital = float(config.get("starting_capital", 100_000.0))
    custom_weights = config.get("custom_weights")

    if weighting not in {"equal", "inverse_vol", "custom"}:
        raise ValueError(f"Unsupported weighting mode '{weighting}'.")
    if rebalance not in {"none", "monthly", "quarterly", "daily"}:
        raise ValueError(f"Unsupported rebalance frequency '{rebalance}'.")
    if alignment not in {"intersection", "union"}:
        raise ValueError(f"Unsupported date alignment '{alignment}'.")
    if starting_capital <= 0:
        raise ValueError("starting_capital must be > 0.")

    ret_series_map: dict[str, pd.Series] = {}
    for s in sleeves:
        rid = str(s["run_id"])
        eq_list = s.get("equity_series") or []
        if len(eq_list) < 2:
            raise ValueError(f"Sleeve '{s.get('label', rid)}' has insufficient equity history.")
        dates = pd.to_datetime([pt["date"] for pt in eq_list])
        vals = pd.Series([float(pt["equity"]) for pt in eq_list], index=dates).sort_index()
        # Deduplicate dates safely
        vals = vals[~vals.index.duplicated(keep="last")]
        rets = vals.pct_change().fillna(0.0)
        ret_series_map[rid] = rets

    join_how = "inner" if alignment == "intersection" else "outer"
    returns_df = pd.concat(ret_series_map, axis=1, join=join_how).sort_index().fillna(0.0)

    if len(returns_df) < 10:
        raise ValueError(
            f"Only {len(returns_df)} overlapping trading days remain under '{alignment}' alignment (minimum 10 required)."
        )

    run_ids = list(returns_df.columns)
    n_sleeves = len(run_ids)

    if weighting == "equal":
        w = np.full(n_sleeves, 1.0 / n_sleeves, dtype=float)
    elif weighting == "inverse_vol":
        vols_daily = returns_df.std(ddof=1).values.astype(float)
        inv = np.array([1.0 / max(v, 1e-6) for v in vols_daily], dtype=float)
        w = inv / np.sum(inv)
    else:
        if not custom_weights or len(custom_weights) != n_sleeves:
            raise ValueError(f"custom_weights must contain exactly {n_sleeves} numeric entries.")
        w_raw = np.asarray([float(x) for x in custom_weights], dtype=float)
        if np.any(w_raw < 0) or float(np.sum(w_raw)) <= 0:
            raise ValueError("Custom weights must be non-negative and sum to > 0.")
        w = w_raw / float(np.sum(w_raw))

    # Daily portfolio simulation with configured rebalancing schedule
    ret_mat = returns_df.values.astype(float)
    dates_idx = returns_df.index
    n_days = len(dates_idx)

    alloc = starting_capital * w.copy()
    port_equity = np.empty(n_days, dtype=float)
    sleeve_equities = np.empty((n_days, n_sleeves), dtype=float)
    sleeve_equities[0] = starting_capital * (1.0 + ret_mat[0])

    for t in range(n_days):
        if t > 0:
            if rebalance == "daily":
                tot_prev = float(np.sum(alloc))
                alloc = tot_prev * w
            elif rebalance == "monthly" and (
                dates_idx[t].month != dates_idx[t - 1].month or dates_idx[t].year != dates_idx[t - 1].year
            ):
                tot_prev = float(np.sum(alloc))
                alloc = tot_prev * w
            elif rebalance == "quarterly":
                q_curr = (dates_idx[t].month - 1) // 3
                q_prev = (dates_idx[t - 1].month - 1) // 3
                if q_curr != q_prev or dates_idx[t].year != dates_idx[t - 1].year:
                    tot_prev = float(np.sum(alloc))
                    alloc = tot_prev * w

            sleeve_equities[t] = sleeve_equities[t - 1] * (1.0 + ret_mat[t])

        alloc = alloc * (1.0 + ret_mat[t])
        port_equity[t] = float(np.sum(alloc))

    port_series = pd.Series(port_equity, index=dates_idx)
    port_rets = port_series.pct_change().dropna()
    port_peaks = port_series.cummax()
    port_dd = (port_series - port_peaks) / port_peaks

    total_return = float((port_equity[-1] - starting_capital) / starting_capital)
    port_std_daily = float(port_rets.std(ddof=1)) if len(port_rets) > 1 else 0.0
    port_sharpe = float(np.sqrt(252.0) * (port_rets.mean() / port_std_daily)) if port_std_daily > 1e-12 else 0.0
    port_ann_vol = float(port_std_daily * np.sqrt(252.0))
    port_max_dd = float(port_dd.min())

    # Covariance, Diversification Ratio & Risk Contributions
    cov_ann = returns_df.cov().fillna(0.0).values.astype(float) * 252.0
    sleeve_vols = np.sqrt(np.maximum(np.diag(cov_ann), 0.0))
    port_var_w = float(w @ cov_ann @ w)
    port_vol_cov = math.sqrt(max(port_var_w, 0.0))

    weighted_vol_sum = float(w @ sleeve_vols)
    diversification_ratio = float(weighted_vol_sum / port_vol_cov) if port_vol_cov > 1e-12 else 1.0

    if port_var_w > 1e-12:
        mrc = (cov_ann @ w) / port_vol_cov
        rc_pct = (w * mrc) / port_vol_cov
    else:
        rc_pct = np.full(n_sleeves, 1.0 / n_sleeves, dtype=float)

    corr_mat = returns_df.corr().fillna(0.0).values.astype(float).copy()
    np.fill_diagonal(corr_mat, 1.0)
    off_diag = [corr_mat[i, j] for i in range(n_sleeves) for j in range(i + 1, n_sleeves)]
    avg_pairwise_corr = float(np.mean(off_diag)) if off_diag else 0.0

    # Per-sleeve summaries
    sleeve_rows: list[dict[str, Any]] = []
    weighted_dd_sum = 0.0
    for i, s in enumerate(sleeves):
        r_i = returns_df.iloc[:, i]
        eq_i = pd.Series(sleeve_equities[:, i], index=dates_idx)
        dd_i = (eq_i - eq_i.cummax()) / eq_i.cummax()
        s_ret = float((eq_i.iloc[-1] - starting_capital) / starting_capital)
        s_std = float(r_i.std(ddof=1)) if len(r_i) > 1 else 0.0
        s_sr = float(np.sqrt(252.0) * (r_i.mean() / s_std)) if s_std > 1e-12 else 0.0
        s_dd = float(dd_i.min())
        weighted_dd_sum += float(w[i]) * s_dd

        sleeve_rows.append({
            "run_id": s["run_id"],
            "label": s.get("label", s["run_id"]),
            "ticker": s.get("ticker", ""),
            "strategy_label": s.get("strategy_label", ""),
            "weight": float(w[i]),
            "total_return": s_ret,
            "sharpe_ratio": s_sr,
            "max_drawdown": s_dd,
            "annualized_vol": float(sleeve_vols[i]),
            "risk_contribution_pct": float(rc_pct[i]),
        })

    # weighted_dd_sum and port_max_dd are negative numbers; positive reduction means smaller loss magnitude
    dd_reduction = float(abs(weighted_dd_sum) - abs(port_max_dd))

    series_out = []
    for t, ts in enumerate(dates_idx):
        sleeve_ret_map = {
            run_ids[i]: float(((sleeve_equities[t, i] - starting_capital) / starting_capital) * 100.0)
            for i in range(n_sleeves)
        }
        series_out.append({
            "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
            "portfolio_equity": float(port_equity[t]),
            "portfolio_return_pct": float(((port_equity[t] - starting_capital) / starting_capital) * 100.0),
            "portfolio_drawdown": float(port_dd.iloc[t]),
            "sleeves": sleeve_ret_map,
        })

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    return _clean_val({
        "metadata": {
            "weighting": weighting,
            "rebalance": rebalance,
            "alignment": alignment,
            "starting_capital": starting_capital,
            "start_date": dates_idx.min().strftime("%Y-%m-%d"),
            "end_date": dates_idx.max().strftime("%Y-%m-%d"),
            "simulated_days": int(n_days),
            "n_sleeves": n_sleeves,
            "runtime_ms": runtime_ms,
        },
        "metrics": {
            "total_return": total_return,
            "sharpe_ratio": port_sharpe,
            "max_drawdown": port_max_dd,
            "annualized_vol": port_ann_vol,
            "diversification_ratio": diversification_ratio,
            "avg_pairwise_corr": avg_pairwise_corr,
            "dd_reduction": dd_reduction,
            "final_equity": float(port_equity[-1]),
        },
        "correlation": {
            "labels": [s.get("label", s["run_id"]) for s in sleeves],
            "matrix": [[round(float(v), 4) for v in row] for row in corr_mat.tolist()],
        },
        "sleeves": sleeve_rows,
        "series": series_out,
    })
