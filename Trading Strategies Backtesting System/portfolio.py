from __future__ import annotations

import math
import time
from typing import Any

import numpy as np
import pandas as pd


from market_calendar import (
    SUPPORTED_INTERVALS,
    annualize_return,
    format_series_timestamp,
    get_annualization_factor,
    get_market_calendar,
    is_intraday_interval,
)

VALID_CALENDAR_RECONCILIATIONS = ("daily_resample", "exact_timestamp_intersection")
MIN_ALIGNED_POINTS = 5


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


def _parse_sleeve_equity_series(eq_list: list[dict[str, Any]], label: str) -> pd.Series:
    """Parses sleeve equity series safely into a UTC-indexed, deduplicated, sorted float Series."""
    if len(eq_list) < 2:
        raise ValueError(f"Sleeve '{label}' has insufficient equity history.")
    has_ts = all(pt.get("timestamp") is not None for pt in eq_list)
    if has_ts:
        idx = pd.to_datetime([int(pt["timestamp"]) for pt in eq_list], unit="s", utc=True)
    else:
        raw_dates = [str(pt["date"]) for pt in eq_list]
        idx = pd.to_datetime(raw_dates, utc=True)
    vals = pd.Series([float(pt["equity"]) for pt in eq_list], index=idx, dtype="float64").sort_index()
    vals = vals[~vals.index.duplicated(keep="last")]
    return vals


def align_portfolio_sleeves(
    sleeves: list[dict[str, Any]],
    config: dict[str, Any],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Aligns 2-6 strategy sleeves and resolves calendar reconciliation & annualization metadata.

    Modes:
      - ``daily_resample`` (default): preserves daily parity when all sleeves are daily same-calendar;
        for mixed calendars/intervals or intraday sleeves, resamples each sleeve NAV to end-of-UTC-day
        (``1D`` UTC) with explicit ``365.0`` / ``260.0`` / ``252.0`` basis and disclosed closed-day
        zero-return fill policy under ``alignment='union'``.
      - ``exact_timestamp_intersection``: aligns strictly on exact shared UTC timestamps across all
        sleeves and raises ``ValueError`` (HTTP 422) when fewer than 5 shared timestamps remain.
    """
    if not (2 <= len(sleeves) <= 6):
        raise ValueError(f"Portfolio requires between 2 and 6 sleeves (got {len(sleeves)}).")

    alignment = str(config.get("alignment", "intersection")).lower()
    cal_recon = str(config.get("calendar_reconciliation", "daily_resample")).lower()
    if alignment not in {"intersection", "union"}:
        raise ValueError(f"Unsupported date alignment '{alignment}'.")
    if cal_recon not in VALID_CALENDAR_RECONCILIATIONS:
        raise ValueError(
            f"Unsupported calendar_reconciliation '{cal_recon}'. Allowed: {list(VALID_CALENDAR_RECONCILIATIONS)}"
        )

    sleeve_intervals: dict[str, str] = {}
    sleeve_calendars: dict[str, str] = {}
    sleeve_sessions: dict[str, str] = {}
    nav_map: dict[str, pd.Series] = {}

    for s in sleeves:
        rid = str(s["run_id"])
        lbl = str(s.get("label", rid))
        iv = str(s.get("interval") or "1D")
        cal_id = str(s.get("calendar_id") or "XNYS").upper()
        sess = str(s.get("session_type") or "regular")
        sleeve_intervals[rid] = iv
        sleeve_calendars[rid] = cal_id
        sleeve_sessions[rid] = sess
        nav_map[rid] = _parse_sleeve_equity_series(s.get("equity_series") or [], lbl)

    unique_ivs = set(sleeve_intervals.values())
    unique_cals = set(sleeve_calendars.values())
    any_intraday = any(is_intraday_interval(iv) for iv in unique_ivs)
    mixed_calendar_detected = (len(unique_cals) > 1) or (len(unique_ivs) > 1)
    effective_interval = max(unique_ivs, key=SUPPORTED_INTERVALS.index)

    closed_day_policy = "none_intersection_only"
    if cal_recon == "exact_timestamp_intersection":
        if any_intraday and len(unique_ivs) > 1:
            for sleeve in sleeves:
                if not is_intraday_interval(sleeve_intervals[str(sleeve["run_id"])]):
                    if any(pt.get("timestamp") is None for pt in sleeve["equity_series"]):
                        raise ValueError("Exact intraday alignment requires explicit UTC timestamps on date bars.")
        # Strict exact UTC timestamp inner-join
        nav_df = pd.concat(nav_map, axis=1, join="inner").sort_index().dropna(how="any")
        if len(nav_df) < MIN_ALIGNED_POINTS:
            raise ValueError(
                f"Only {len(nav_df)} shared exact UTC timestamps remain under "
                f"'exact_timestamp_intersection' (minimum {MIN_ALIGNED_POINTS} required)."
            )
        returns_df = nav_df.pct_change().fillna(0.0)
        # The least frequent session at the coarsest interval limits shared observations.
        ann_factor, ann_basis = min(
            get_annualization_factor(sleeve_calendars[rid], effective_interval, sleeve_sessions[rid])
            for rid in nav_map
        )
        if mixed_calendar_detected:
            ann_basis = f"Exact intersection, limiting nominal session ({ann_basis})"
        reconciliation_policy = "exact_timestamp_intersection"
        out_interval = effective_interval
    else:
        # daily_resample
        if mixed_calendar_detected or any_intraday:
            daily_nav_map: dict[str, pd.Series] = {}
            for rid, ser in nav_map.items():
                res = ser.resample("1D").last().dropna()
                if len(res) < 2:
                    raise ValueError(f"Sleeve '{rid}' has fewer than 2 UTC daily resampled NAV points.")
                daily_nav_map[rid] = res
            join_how = "inner" if alignment == "intersection" else "outer"
            nav_df = pd.concat(daily_nav_map, axis=1, join=join_how, sort=False).sort_index()
            if alignment == "union":
                nav_df = nav_df.ffill().dropna(how="any")
                closed_day_policy = "closed_market_zero_return_ffill_nav"
            else:
                nav_df = nav_df.dropna(how="any")
            returns_df = nav_df.pct_change().fillna(0.0)
            if "CRYPTO_24_7" in unique_cals:
                ann_factor = 365.0
                ann_basis = "UTC daily end-of-day NAV resample; 365.0 days/yr basis (CRYPTO_24_7 sleeve present)"
            elif "FX_24_5" in unique_cals:
                ann_factor = 260.0
                ann_basis = "UTC daily end-of-day NAV resample; 260.0 sessions/yr basis (FX_24_5 sleeve present)"
            else:
                ann_factor = get_annualization_factor("XNYS")[0]
                ann_basis = "UTC daily end-of-day NAV resample; 252.0 sessions/yr basis (US equity calendars)"
            reconciliation_policy = "utc_daily_end_of_day_resample"
            out_interval = "1D"
        else:
            # Homogeneous daily or weekly sleeves — preserve legacy parity!
            sole_cal = next(iter(unique_cals))
            sole_iv = next(iter(unique_ivs))
            sole_sess = next(iter(set(sleeve_sessions.values()))) if len(set(sleeve_sessions.values())) == 1 else "regular"
            ret_series_map = {rid: ser.pct_change().fillna(0.0) for rid, ser in nav_map.items()}
            join_how = "inner" if alignment == "intersection" else "outer"
            returns_df = pd.concat(ret_series_map, axis=1, join=join_how).sort_index().fillna(0.0)
            if alignment == "union":
                closed_day_policy = "closed_market_zero_return_fill"
            ann_factor, ann_basis = get_annualization_factor(sole_cal, sole_iv, sole_sess)
            reconciliation_policy = "daily_resample_homogeneous"
            out_interval = sole_iv

        if len(returns_df) < MIN_ALIGNED_POINTS:
            raise ValueError(
                f"Only {len(returns_df)} overlapping points remain under '{alignment}' / '{cal_recon}' "
                f"(minimum {MIN_ALIGNED_POINTS} required)."
            )

    recon_meta = {
        "calendar_reconciliation": cal_recon,
        "reconciliation_policy": reconciliation_policy,
        "closed_day_policy": closed_day_policy,
        "mixed_calendar_detected": bool(mixed_calendar_detected),
        "annualization_factor": float(ann_factor),
        "annualization_basis": ann_basis,
        "sleeve_intervals": sleeve_intervals,
        "sleeve_calendars": sleeve_calendars,
        "aligned_points": int(len(returns_df)),
        "effective_interval": out_interval,
    }
    return returns_df, recon_meta


def run_portfolio_simulation(
    sleeves: list[dict[str, Any]],
    config: dict[str, Any],
) -> dict[str, Any]:
    """
    Combines 2-6 strategy sleeves into a single multi-strategy portfolio with
    configurable weighting (equal/inverse_vol/custom), rebalancing, calendar reconciliation,
    correlation matrix, Diversification Ratio, and marginal risk contributions.
    """
    t0 = time.perf_counter()
    weighting = str(config.get("weighting", "equal")).lower()
    rebalance = str(config.get("rebalance", "monthly")).lower()
    alignment = str(config.get("alignment", "intersection")).lower()
    starting_capital = float(config.get("starting_capital", 100_000.0))
    custom_weights = config.get("custom_weights")

    if weighting not in {"equal", "inverse_vol", "custom"}:
        raise ValueError(f"Unsupported weighting mode '{weighting}'.")
    if rebalance not in {"none", "monthly", "quarterly", "daily"}:
        raise ValueError(f"Unsupported rebalance frequency '{rebalance}'.")
    if starting_capital <= 0:
        raise ValueError("starting_capital must be > 0.")

    returns_df, recon_meta = align_portfolio_sleeves(sleeves, config)
    ann_factor = float(recon_meta["annualization_factor"])
    out_interval = str(recon_meta["effective_interval"])
    out_is_intraday = is_intraday_interval(out_interval)
    sole_cal_id = next(iter(set(recon_meta["sleeve_calendars"].values()))) if len(set(recon_meta["sleeve_calendars"].values())) == 1 else "CRYPTO_24_7"
    try:
        out_cal = get_market_calendar("CRYPTO_24_7" if recon_meta["reconciliation_policy"] == "utc_daily_end_of_day_resample" else sole_cal_id)
    except Exception:
        out_cal = None

    run_ids = list(returns_df.columns)
    n_sleeves = len(run_ids)
    sleeve_execution_modes = {
        str(s["run_id"]): str(s.get("execution_mode") or "same_bar_close_legacy")
        for s in sleeves
    }
    execution_modes = set(sleeve_execution_modes.values())

    if weighting == "equal":
        w = np.full(n_sleeves, 1.0 / n_sleeves, dtype=float)
    elif weighting == "inverse_vol":
        vols_bar = returns_df.std(ddof=1).values.astype(float)
        inv = np.array([1.0 / max(v, 1e-6) for v in vols_bar], dtype=float)
        w = inv / np.sum(inv)
    else:
        if not custom_weights or len(custom_weights) != n_sleeves:
            raise ValueError(f"custom_weights must contain exactly {n_sleeves} numeric entries.")
        w_raw = np.asarray([float(x) for x in custom_weights], dtype=float)
        if np.any(w_raw < 0) or float(np.sum(w_raw)) <= 0:
            raise ValueError("Custom weights must be non-negative and sum to > 0.")
        w = w_raw / float(np.sum(w_raw))

    # Portfolio simulation with configured rebalancing schedule
    ret_mat = returns_df.values.astype(float)
    dates_idx = returns_df.index
    n_bars = len(dates_idx)

    alloc = starting_capital * w.copy()
    port_equity = np.empty(n_bars, dtype=float)
    sleeve_equities = np.empty((n_bars, n_sleeves), dtype=float)
    sleeve_equities[0] = starting_capital * (1.0 + ret_mat[0])

    for t in range(n_bars):
        if t > 0:
            if rebalance == "daily" and dates_idx[t].date() != dates_idx[t - 1].date():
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
    elapsed_sec = (dates_idx[-1] - dates_idx[0]).total_seconds() if n_bars >= 2 else 0.0
    elapsed_years = elapsed_sec / (365.25 * 86400.0) if elapsed_sec > 0 else 0.0
    if elapsed_years > 0 and (1.0 + total_return) > 0:
        port_ann_ret = annualize_return(total_return, 1.0 / elapsed_years)
    elif n_bars > 0 and (1.0 + total_return) > 0:
        port_ann_ret = annualize_return(total_return, ann_factor / n_bars)
    else:
        port_ann_ret = 0.0

    port_std_bar = float(port_rets.std(ddof=1)) if len(port_rets) > 1 else 0.0
    port_sharpe = float(np.sqrt(ann_factor) * (port_rets.mean() / port_std_bar)) if port_std_bar > 1e-12 else 0.0
    port_ann_vol = float(port_std_bar * np.sqrt(ann_factor))
    port_max_dd = float(port_dd.min())

    # Covariance, Diversification Ratio & Risk Contributions
    cov_ann = returns_df.cov().fillna(0.0).values.astype(float) * ann_factor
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
        s_sr = float(np.sqrt(ann_factor) * (r_i.mean() / s_std)) if s_std > 1e-12 else 0.0
        s_dd = float(dd_i.min())
        weighted_dd_sum += float(w[i]) * s_dd

        sleeve_rows.append({
            "run_id": s["run_id"],
            "label": s.get("label", s["run_id"]),
            "ticker": s.get("ticker", ""),
            "strategy_label": s.get("strategy_label", ""),
            "interval": recon_meta["sleeve_intervals"][str(s["run_id"])],
            "calendar_id": recon_meta["sleeve_calendars"][str(s["run_id"])],
            "execution_mode": sleeve_execution_modes[str(s["run_id"])],
            "weight": float(w[i]),
            "total_return": s_ret,
            "sharpe_ratio": s_sr,
            "max_drawdown": s_dd,
            "annualized_vol": float(sleeve_vols[i]),
            "risk_contribution_pct": float(rc_pct[i]),
        })

    dd_reduction = float(abs(weighted_dd_sum) - abs(port_max_dd))

    series_out = []
    for t, ts in enumerate(dates_idx):
        tf = format_series_timestamp(ts, interval=out_interval, calendar=out_cal)
        sleeve_ret_map = {
            run_ids[i]: float(((sleeve_equities[t, i] - starting_capital) / starting_capital) * 100.0)
            for i in range(n_sleeves)
        }
        series_out.append({
            "date": tf["date"],
            "timestamp": tf["timestamp"],
            "exchange_date": tf["exchange_date"],
            "portfolio_equity": float(port_equity[t]),
            "portfolio_return_pct": float(((port_equity[t] - starting_capital) / starting_capital) * 100.0),
            "portfolio_drawdown": float(port_dd.iloc[t]),
            "sleeves": sleeve_ret_map,
        })

    start_fmt = format_series_timestamp(dates_idx.min(), interval=out_interval, calendar=out_cal)
    end_fmt = format_series_timestamp(dates_idx.max(), interval=out_interval, calendar=out_cal)
    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    return _clean_val({
        "metadata": {
            "weighting": weighting,
            "rebalance": rebalance,
            "alignment": alignment,
            "calendar_reconciliation": recon_meta["calendar_reconciliation"],
            "reconciliation_policy": recon_meta["reconciliation_policy"],
            "closed_day_policy": recon_meta["closed_day_policy"],
            "mixed_calendar_detected": recon_meta["mixed_calendar_detected"],
            "annualization_factor": ann_factor,
            "annualization_basis": recon_meta["annualization_basis"],
            "effective_interval": out_interval,
            "sleeve_intervals": recon_meta["sleeve_intervals"],
            "sleeve_calendars": recon_meta["sleeve_calendars"],
            "sleeve_execution_modes": sleeve_execution_modes,
            "execution_mode": next(iter(execution_modes)) if len(execution_modes) == 1 else "mixed",
            "aligned_points": int(n_bars),
            "starting_capital": starting_capital,
            "start_date": start_fmt["date"],
            "end_date": end_fmt["date"],
            "simulated_days": int(n_bars),
            "simulated_bars": int(n_bars),
            "unit_label": "bars" if out_is_intraday else ("weeks" if out_interval == "1W" else "days"),
            "n_sleeves": n_sleeves,
            "runtime_ms": runtime_ms,
        },
        "metrics": {
            "total_return": total_return,
            "annualized_return": port_ann_ret,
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
