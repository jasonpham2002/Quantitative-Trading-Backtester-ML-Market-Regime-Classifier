"""Point-in-time fundamental feature engineering (Phase 4, exact 6 full_quant columns).

Produces:
  1. ``fund_rev_yoy``          — quarterly revenue YoY from verified fiscal quarters ([t-395d, t-335d]).
  2. ``fund_earnings_yield``   — eps_diluted_ttm / Close_splits_only[t] (currency & split-only guarded).
  3. ``fund_net_margin``       — net_margin_fq / 100.0 (UNCLIPPED percentage points).
  4. ``fund_roe``              — return_on_equity_fq / 100.0 (UNCLIPPED; NaN if total_equity <= 0).
  5. ``fund_debt_to_equity``   — total_debt_fq / total_equity_fq (NaN if total_equity <= 0).
  6. ``fund_fcf_margin``       — free_cash_flow_fq / max(|total_revenue_fq|, 1e-6).

Anti-leakage & integrity invariants:
  - Strict backward ``merge_asof(..., allow_exact_matches=False)`` on
    ``assumed_available_ts_utc = point_ts_utc + fundamental_lag_days``.
  - NEVER collapses equal consecutive quarters (``Q2 == Q3 == 110.0`` remain distinct).
  - Branch B dense-step fallback verifies period transitions independently of value equality;
    unverified period identity degrades ``fund_rev_yoy`` to NaN with diagnostic reason.
  - ``fund_earnings_yield`` strictly requires split-only adjusted Close (never dividend-adjusted).
  - Training-fold-only eligibility check: non-equities, ``< 5`` verifiable train quarters, or
    any all-NaN training fundamental column trigger fallback (default ``non_equity_fallback='macro'``).
  - Train-only ``[p1, p99]`` winsorization and train-only median imputation.
"""

from __future__ import annotations

import datetime as dt
from typing import Any, Sequence

import numpy as np
import pandas as pd

FUNDAMENTAL_FEATURE_COLS: tuple[str, ...] = (
    "fund_rev_yoy",
    "fund_earnings_yield",
    "fund_net_margin",
    "fund_roe",
    "fund_debt_to_equity",
    "fund_fcf_margin",
)
FUNDAMENTAL_MISSING_FLAG_COLS: tuple[str, ...] = ("fund_missing_any",)

REQUIRED_FUND_IDS: dict[str, str] = {
    "total_revenue": "FQ",
    "earnings_per_share_diluted": "TTM",
    "net_margin": "FQ",
    "return_on_equity": "FQ",
    "free_cash_flow": "FQ",
    "total_debt": "FQ",
    "total_equity": "FQ",
}

NON_EQUITY_ASSET_CLASSES: frozenset[str] = frozenset(
    {
        "etf",
        "fund",
        "crypto",
        "spot",
        "swap",
        "forex",
        "fx",
        "index",
        "futures",
        "bond",
        "commodity",
    }
)
_KNOWN_NON_EQUITY_SYMBOLS: frozenset[str] = frozenset(
    {
        "SPY",
        "QQQ",
        "IWM",
        "DIA",
        "TLT",
        "IEF",
        "GLD",
        "SLV",
        "VTI",
        "VOO",
        "XLK",
        "XLF",
        "XLE",
        "XLV",
        "XLY",
        "XLP",
        "XLI",
        "XLB",
        "XLU",
        "XLRE",
        "XLC",
        "VXX",
        "SPX",
        "NDX",
        "DJI",
        "VIX",
        "BTC",
        "BTCUSD",
        "BTCUSDT",
        "ETH",
        "ETHUSD",
        "ETHUSDT",
        "EURUSD",
        "GBPUSD",
        "USDJPY",
    }
)
_FINANCIAL_SECTOR_HINT_SYMBOLS: frozenset[str] = frozenset(
    {"JPM", "BAC", "WFC", "C", "GS", "MS", "USB", "PNC", "TFC", "BLK", "SCHW", "COF", "AXP"}
)


def is_non_equity_asset(
    ticker: str | None = None,
    asset_class: str | None = None,
) -> tuple[bool, str | None]:
    """Determines whether a symbol is ineligible for corporate equity fundamentals."""
    if asset_class:
        ac = str(asset_class).strip().lower()
        if ac in NON_EQUITY_ASSET_CLASSES:
            return True, f"non_equity_asset_class:{ac}"
        if ac in {"stock", "equity", "dr", "common"}:
            return False, None
    raw = str(ticker or "").strip().upper()
    if not raw:
        return False, None
    if raw.startswith("LEGACY:"):
        bare = raw.split(":", 1)[1]
        if bare.startswith("SPY"):
            return True, "non_equity_asset_class:etf"
    if ":" in raw:
        exch, sym = raw.split(":", 1)
        if exch in {"BINANCE", "COINBASE", "BYBIT", "OKX", "KRAKEN", "BITSTAMP", "CRYPTO"}:
            return True, "non_equity_asset_class:crypto"
        if exch in {"FX", "FX_IDC", "OANDA", "FOREX"}:
            return True, "non_equity_asset_class:forex"
        if exch in {"TVC", "SP", "CBOE"} and sym in {"SPX", "NDX", "DJI", "VIX", "DXY", "US10Y"}:
            return True, "non_equity_asset_class:index"
        bare = sym
    else:
        bare = raw
    if bare in _KNOWN_NON_EQUITY_SYMBOLS:
        if "BTC" in bare or "ETH" in bare:
            return True, "non_equity_asset_class:crypto"
        if bare in {"EURUSD", "GBPUSD", "USDJPY"}:
            return True, "non_equity_asset_class:forex"
        if bare in {"SPX", "NDX", "DJI", "VIX"}:
            return True, "non_equity_asset_class:index"
        return True, "non_equity_asset_class:etf"
    return False, None


def _normalize_fund_frame(df: pd.DataFrame | None, fund_id: str) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(
            {
                "point_ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
                "value": pd.Series(dtype="float64"),
            }
        )
    work = df.copy()
    if "point_ts_utc" in work.columns:
        pts = pd.DatetimeIndex(pd.to_datetime(work["point_ts_utc"], utc=True)).as_unit("ns")
    elif "timestamp" in work.columns:
        pts = pd.DatetimeIndex(pd.to_datetime(work["timestamp"].astype("int64"), unit="s", utc=True)).as_unit("ns")
    else:
        raise ValueError(f"Fundamental DataFrame for '{fund_id}' missing 'point_ts_utc'/'timestamp'")
    work["point_ts_utc"] = pts
    work["value"] = pd.to_numeric(work["value"], errors="coerce").astype("float64")
    # Deduplicate ONLY identical timestamps (NEVER identical values across distinct timestamps!)
    work = work.sort_values("point_ts_utc", kind="mergesort").drop_duplicates(
        subset=["point_ts_utc"], keep="last"
    )
    markers = [c for c in ("fiscal_period_id", "point_index", "raw_index") if c in work]
    return work[["point_ts_utc", "value", *markers]].reset_index(drop=True)


def reconstruct_quarterly_periods(
    df: pd.DataFrame,
    *,
    joint_transition_dates: Sequence[pd.Timestamp] | None = None,
) -> tuple[pd.DataFrame, bool, str, str | None]:
    """Accepts corroborated quarter cadence; never promotes a short timestamp gap into a quarter."""
    work = _normalize_fund_frame(df, "period")
    if work.empty:
        return work, False, "empty", "empty_series"
    if len(work) == 1:
        return work, True, "single_point", None
    gaps = np.diff(pd.DatetimeIndex(work["point_ts_utc"]).as_unit("ns").asi8) / (86400.0 * 1e9)
    missing_steps = np.maximum(1, np.rint(gaps / 91.0))
    if (gaps >= 70).all() and ((gaps / missing_steps >= 70) & (gaps / missing_steps <= 115)).all():
        return work, True, "sparse_periodic", None
    if joint_transition_dates is not None and len(joint_transition_dates):
        dates = pd.to_datetime(list(joint_transition_dates), utc=True)
        sub = work[work["point_ts_utc"].isin(dates)].reset_index(drop=True)
        if len(sub) >= 2:
            gaps = np.diff(pd.DatetimeIndex(sub["point_ts_utc"]).as_unit("ns").asi8) / (86400.0 * 1e9)
            stale = (work["point_ts_utc"].iloc[-1] - sub["point_ts_utc"].iloc[-1]).total_seconds() / 86400 > 120
            if ((gaps >= 70) & (gaps <= 115)).all() and not stale:
                return sub, True, "dense_step_joint_verified", None
    return work, False, "dense_step_unverified", "unverified_dense_step_period_identity"


def _joint_period_transitions(series: dict[str, pd.DataFrame], cutoff: pd.Timestamp) -> list[pd.Timestamp]:
    """Corroborates seven-metric period transitions using only the current prefix."""
    shared, marked, values = None, True, []
    for fid in REQUIRED_FUND_IDS:
        frame = series[fid]
        frame = frame[frame["point_ts_utc"] <= cutoff]
        if frame.empty:
            return []
        values.append(frame.set_index("point_ts_utc")["value"].rename(fid))
        marker = next((c for c in ("fiscal_period_id", "point_index", "raw_index") if c in frame and frame[c].notna().all()), None)
        if marker is None:
            marked = False
            continue
        dates = set(frame.loc[frame[marker].ne(frame[marker].shift()), "point_ts_utc"])
        if len(dates) > 1:
            gaps = np.diff(pd.DatetimeIndex(sorted(dates)).as_unit("ns").asi8) / (86400.0 * 1e9)
            marked &= bool(((gaps >= 70) & (gaps <= 115)).all())
        shared = dates if shared is None else shared.intersection(dates)
    if marked and shared and len(shared) >= 2:
        return sorted(shared)
    # Provider daily row indices are not fiscal markers; use corroborated joint study transitions.
    joint = pd.concat(values, axis=1, join="inner").sort_index()
    if joint.empty or joint.isna().any().any():
        return []
    changed = joint.ne(joint.shift()).sum(axis=1)
    transitions = changed[changed > 0]
    if (transitions < 2).any():
        return []
    return list(transitions.index)


def _compute_rev_yoy_series(rev_quarters: pd.DataFrame, verified: bool, *, last_only: bool = False, require_five_quarters: bool = True) -> pd.DataFrame:
    if rev_quarters.empty or not verified:
        return pd.DataFrame(
            {
                "point_ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
                "value": pd.Series(dtype="float64"),
            }
        )
    ts_ns = rev_quarters["point_ts_utc"].dt.as_unit("ns").astype("int64").to_numpy()
    vals = rev_quarters["value"].to_numpy(dtype="float64")
    yoy = np.full(len(rev_quarters), np.nan, dtype="float64")
    min_ns = int(335 * 86400 * 1e9)
    max_ns = int(395 * 86400 * 1e9)
    target_ns = int(365 * 86400 * 1e9)

    for i in range(len(rev_quarters) - 1 if last_only else 0, len(rev_quarters)):
        if require_five_quarters and i < 4:
            continue
        cur_v = vals[i]
        if not np.isfinite(cur_v):
            continue
        t_i = ts_ns[i]
        # Candidate prior-year quarters in [t - 395d, t - 335d]
        diffs = t_i - ts_ns[:i]
        in_win = (diffs >= min_ns) & (diffs <= max_ns)
        if not np.any(in_win):
            continue
        cand_idx = np.flatnonzero(in_win)
        best = cand_idx[int(np.argmin(np.abs(diffs[cand_idx] - target_ns)))]
        prev_v = vals[best]
        if not np.isfinite(prev_v):
            continue
        denom = max(abs(prev_v), 1e-6)
        yoy[i] = (cur_v - prev_v) / denom

    return pd.DataFrame(
        {
            "point_ts_utc": rev_quarters["point_ts_utc"].values,
            "value": yoy,
        }
    )


def _strict_asof_join(
    bar_ts_utc: pd.DatetimeIndex,
    series_df: pd.DataFrame,
    *,
    fundamental_lag_days: int,
    out_col: str,
) -> np.ndarray:
    n = len(bar_ts_utc)
    if n == 0 or series_df is None or series_df.empty:
        return np.full(n, np.nan, dtype="float64")

    pts = series_df[["point_ts_utc", "value"]].copy()
    pts["point_ts_utc"] = pd.to_datetime(pts["point_ts_utc"], utc=True).dt.as_unit("ns")
    pts["assumed_available_ts_utc"] = (
        pts["point_ts_utc"] + pd.Timedelta(days=int(fundamental_lag_days))
    ).dt.as_unit("ns")
    pts = pts.sort_values("assumed_available_ts_utc", kind="mergesort").drop_duplicates(
        subset=["assumed_available_ts_utc"], keep="last"
    )

    left = pd.DataFrame({"bar_ts_utc": bar_ts_utc.as_unit("ns"), "_pos": np.arange(n, dtype="int64")})
    left_sorted = left.sort_values("bar_ts_utc", kind="mergesort")
    right = pts[["assumed_available_ts_utc", "value"]].rename(columns={"value": out_col})

    # STRICT anti-lookahead: allow_exact_matches=False guarantees available_ts == bar_ts is EXCLUDED!
    merged = pd.merge_asof(
        left_sorted,
        right,
        left_on="bar_ts_utc",
        right_on="assumed_available_ts_utc",
        direction="backward",
        allow_exact_matches=False,
    )
    merged = merged.sort_values("_pos", kind="mergesort")
    return merged[out_col].to_numpy(dtype="float64")


def build_pit_disclosures(
    *,
    ticker: str | None,
    fundamental_lag_days: int,
    statement_currency: str | None,
    trading_currency: str | None,
    currency_mismatch_masked: bool,
    period_branch: str,
    period_verified: bool,
) -> list[str]:
    notes = [
        f"Fixed-lag PIT caveat: fundamentals assume availability at fiscal_period_end + {int(fundamental_lag_days)}d "
        "(TradingView Python API omits SEC filing timestamps; Phase 0 Probe 5A observed AAPL 52/53-week fiscal "
        "fiscal/calendar quarter-end offset of 2–4 days; the separate observed SEC filing lag was 34–38 days).",
    ]
    raw_sym = str(ticker or "").upper().split(":", 1)[-1]
    if raw_sym in _FINANCIAL_SECTOR_HINT_SYMBOLS:
        notes.append(
            f"Financial-sector revenue caveat: Phase 0 Probe 5A found JPM total_revenue uncorroborated (0/8) "
            f"against SEC net-revenue tags; interpret fund_rev_yoy on financial institution '{raw_sym}' cautiously."
        )
    else:
        notes.append(
            "Financial-sector caveat: bank/insurer total_revenue definitions may differ from SEC net-revenue tags "
            "(Phase 0 Probe 5A JPM finding)."
        )
    if currency_mismatch_masked:
        notes.append(
            f"Currency guard triggered: statement_currency={statement_currency} != trading_currency={trading_currency}; "
            "fund_earnings_yield was masked to NaN."
        )
    elif not statement_currency:
        notes.append(
            "Statement currency caveat: TradingView Python FundamentalSeries does not expose statement currency; "
            "verify trading vs reporting currency when comparing fund_earnings_yield across foreign ADRs/listings."
        )
    if not period_verified:
        notes.append(
            f"Period identity unverified ({period_branch}); fund_rev_yoy degraded to NaN rather than guessing periods."
        )
    return notes


def prepare_raw_fundamental_features(
    index: pd.DatetimeIndex,
    fundamental_series: dict[str, pd.DataFrame] | None,
    *,
    split_adjusted_close: pd.Series | np.ndarray | None,
    fundamental_lag_days: int = 45,
    ticker: str | None = None,
    asset_class: str | None = None,
    trading_currency: str | None = None,
    statement_currency: str | None = None,
    strict_currency_match: bool = True,
    require_five_quarters: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Builds raw (unwinsorized, unimputed) PIT fundamental columns aligned to price bar timestamps."""
    idx = pd.DatetimeIndex(index)
    bar_ts_utc = (idx.tz_localize("UTC") if idx.tz is None else idx.tz_convert("UTC")).as_unit("ns")
    n = len(idx)

    nan_cols = {c: np.full(n, np.nan, dtype="float64") for c in FUNDAMENTAL_FEATURE_COLS}
    nan_cols["fund_missing_any"] = np.ones(n, dtype="float64")

    non_eq, non_eq_reason = is_non_equity_asset(ticker=ticker, asset_class=asset_class)
    if non_eq or not fundamental_series:
        reason = non_eq_reason or "fundamental_snapshot_unavailable"
        return pd.DataFrame(nan_cols, index=index), {
            "non_equity_reason": non_eq_reason,
            "unavailable_reason": reason,
            "period_verified": False,
            "period_branch": "none",
            "available_quarters_by_ts": [],
            "currency_mismatch_masked": False,
            "equity_diagnostics": {"nonpositive_equity_masked": False, "nonpositive_equity_bars": 0, "missing_equity_bars": n},
            "missingness": {c: 1.0 for c in FUNDAMENTAL_FEATURE_COLS},
            "pit_disclosures": build_pit_disclosures(
                ticker=ticker,
                fundamental_lag_days=fundamental_lag_days,
                statement_currency=statement_currency,
                trading_currency=trading_currency,
                currency_mismatch_masked=False,
                period_branch="none",
                period_verified=False,
            ),
        }

    norm_map: dict[str, pd.DataFrame] = {}
    for fid in REQUIRED_FUND_IDS:
        norm_map[fid] = _normalize_fund_frame(fundamental_series.get(fid), fid)

    rev_q = norm_map["total_revenue"]
    period_history = []
    yoy_values, fq_values = [], []
    periods = rev_q.iloc[:0]
    for i, ts in enumerate(rev_q["point_ts_utc"]):
        prefix = rev_q.iloc[:i + 1]
        periods, verified, branch, reason = reconstruct_quarterly_periods(prefix)
        if not verified:
            periods, verified, branch, reason = reconstruct_quarterly_periods(
                prefix, joint_transition_dates=_joint_period_transitions(norm_map, ts)
            )
        yoy = _compute_rev_yoy_series(periods, verified, last_only=True, require_five_quarters=require_five_quarters)
        yoy_values.append(yoy["value"].iloc[-1] if not yoy.empty else np.nan)
        fq_values.append(float(periods["value"].iloc[-1]) if verified else np.nan)
        period_history.append({
            "available_ts": (ts + pd.Timedelta(days=int(fundamental_lag_days))).isoformat(),
            "period_verified": verified, "period_branch": branch,
            "unavailable_reason": reason, "quarter_count": len(periods) if verified else 0,
        })
    period_verified = bool(period_history and period_history[-1]["period_verified"])
    period_branch = period_history[-1]["period_branch"] if period_history else "empty"
    period_reason = period_history[-1]["unavailable_reason"] if period_history else "empty_series"
    rev_yoy_pts = pd.DataFrame({"point_ts_utc": rev_q["point_ts_utc"], "value": yoy_values})
    rev_fq_pts = pd.DataFrame({"point_ts_utc": rev_q["point_ts_utc"], "value": fq_values})

    # Align raw fundamental inputs strictly backward (allow_exact_matches=False)
    rev_yoy_arr = _strict_asof_join(
        bar_ts_utc, rev_yoy_pts, fundamental_lag_days=fundamental_lag_days, out_col="fund_rev_yoy"
    )
    rev_fq_arr = _strict_asof_join(
        bar_ts_utc, rev_fq_pts,
        fundamental_lag_days=fundamental_lag_days, out_col="rev_fq"
    )
    eps_ttm_arr = _strict_asof_join(
        bar_ts_utc, norm_map["earnings_per_share_diluted"], fundamental_lag_days=fundamental_lag_days, out_col="eps_ttm"
    )
    net_margin_arr = _strict_asof_join(
        bar_ts_utc, norm_map["net_margin"], fundamental_lag_days=fundamental_lag_days, out_col="net_margin"
    )
    roe_arr = _strict_asof_join(
        bar_ts_utc, norm_map["return_on_equity"], fundamental_lag_days=fundamental_lag_days, out_col="roe"
    )
    fcf_arr = _strict_asof_join(
        bar_ts_utc, norm_map["free_cash_flow"], fundamental_lag_days=fundamental_lag_days, out_col="fcf"
    )
    debt_arr = _strict_asof_join(
        bar_ts_utc, norm_map["total_debt"], fundamental_lag_days=fundamental_lag_days, out_col="debt"
    )
    equity_arr = _strict_asof_join(
        bar_ts_utc, norm_map["total_equity"], fundamental_lag_days=fundamental_lag_days, out_col="equity"
    )

    # Split-only Close denominator for fund_earnings_yield + currency guard
    stmt_ccy = str(statement_currency).strip().upper() if statement_currency else None
    trad_ccy = str(trading_currency).strip().upper() if trading_currency else None
    currency_mismatch_masked = False
    # Currency verification is mandatory; strict_currency_match remains for older callers.
    if stmt_ccy and trad_ccy and stmt_ccy != trad_ccy:
        currency_mismatch_masked = True
    elif not stmt_ccy or not trad_ccy:
        currency_mismatch_masked = True

    earnings_yield = np.full(n, np.nan, dtype="float64")
    if not currency_mismatch_masked and split_adjusted_close is not None:
        if isinstance(split_adjusted_close, pd.Series):
            sc_idx = pd.DatetimeIndex(split_adjusted_close.index)
            sc_utc = (sc_idx.tz_localize("UTC") if sc_idx.tz is None else sc_idx.tz_convert("UTC")).as_unit("ns")
            sc_aligned = pd.Series(split_adjusted_close.to_numpy(dtype="float64"), index=sc_utc).reindex(bar_ts_utc)
            sc_arr = sc_aligned.to_numpy(dtype="float64")
        else:
            sc_arr = np.asarray(split_adjusted_close, dtype="float64")
        if len(sc_arr) == n:
            valid_ey = np.isfinite(eps_ttm_arr) & np.isfinite(sc_arr) & (sc_arr > 0.0)
            earnings_yield[valid_ey] = eps_ttm_arr[valid_ey] / sc_arr[valid_ey]

    # Percentage-point metrics divided by 100.0 WITHOUT clipping (AAPL ROE > 136% is valid!)
    fund_net_margin = net_margin_arr / 100.0
    fund_roe = roe_arr / 100.0
    fund_d2e = np.full(n, np.nan, dtype="float64")
    fund_fcf_m = np.full(n, np.nan, dtype="float64")

    # Guard total_equity <= 0: mask BOTH fund_roe and fund_debt_to_equity to NaN
    invalid_eq = (~np.isfinite(equity_arr)) | (equity_arr <= 0.0)
    fund_roe[invalid_eq] = np.nan
    valid_d2e = np.isfinite(debt_arr) & (~invalid_eq)
    fund_d2e[valid_d2e] = debt_arr[valid_d2e] / equity_arr[valid_d2e]

    valid_fcf = np.isfinite(fcf_arr) & np.isfinite(rev_fq_arr) & (np.abs(rev_fq_arr) >= 1e-6)
    fund_fcf_m[valid_fcf] = fcf_arr[valid_fcf] / np.maximum(np.abs(rev_fq_arr[valid_fcf]), 1e-6)

    out_df = pd.DataFrame(
        {
            "fund_rev_yoy": rev_yoy_arr,
            "fund_earnings_yield": earnings_yield,
            "fund_net_margin": fund_net_margin,
            "fund_roe": fund_roe,
            "fund_debt_to_equity": fund_d2e,
            "fund_fcf_margin": fund_fcf_m,
        },
        index=index,
    )
    out_df = out_df.replace([np.inf, -np.inf], np.nan)
    missing_any = out_df[list(FUNDAMENTAL_FEATURE_COLS)].isna().any(axis=1).astype("float64")
    out_df["fund_missing_any"] = missing_any

    avail_quarters = [
        (ts + pd.Timedelta(days=int(fundamental_lag_days))).isoformat()
        for ts in periods["point_ts_utc"]
    ] if period_verified and not periods.empty else []

    missingness = {
        c: float(out_df[c].isna().mean()) if n > 0 else 1.0
        for c in FUNDAMENTAL_FEATURE_COLS
    }
    meta = {
        "non_equity_reason": None,
        "unavailable_reason": period_reason,
        "period_verified": bool(period_verified),
        "period_branch": period_branch,
        "period_history": period_history,
        "available_quarters_by_ts": avail_quarters,
        "currency_mismatch_masked": bool(currency_mismatch_masked),
        "equity_diagnostics": {
            "nonpositive_equity_masked": bool((np.isfinite(equity_arr) & (equity_arr <= 0)).any()),
            "nonpositive_equity_bars": int((np.isfinite(equity_arr) & (equity_arr <= 0)).sum()),
            "missing_equity_bars": int((~np.isfinite(equity_arr)).sum()),
        },
        "split_adjusted_close_provided": split_adjusted_close is not None,
        "statement_currency": stmt_ccy,
        "trading_currency": trad_ccy,
        "fundamental_lag_days": int(fundamental_lag_days),
        "missingness": missingness,
        "pit_disclosures": build_pit_disclosures(
            ticker=ticker,
            fundamental_lag_days=fundamental_lag_days,
            statement_currency=stmt_ccy,
            trading_currency=trad_ccy,
            currency_mismatch_masked=currency_mismatch_masked,
            period_branch=period_branch,
            period_verified=period_verified,
        ),
    }
    return out_df, meta


def evaluate_fundamental_eligibility(
    raw_df: pd.DataFrame,
    train_indices: Sequence[int] | np.ndarray,
    fund_meta: dict[str, Any],
    *,
    min_quarters: int = 5,
    non_equity_fallback: str = "macro",
) -> tuple[bool, str | None]:
    """Training-fold-only eligibility check (Val/Tune/Test are NEVER consulted)."""
    fb_mode = str(non_equity_fallback or "macro").strip().lower()
    if fb_mode not in {"macro", "fixed_width_imputed", "error"}:
        raise ValueError(f"Unsupported non_equity_fallback={non_equity_fallback!r}")

    if fund_meta.get("non_equity_reason"):
        return False, str(fund_meta["non_equity_reason"])

    pos = [int(i) for i in train_indices]
    if not pos:
        return False, "empty_training_fold"

    train_slice = raw_df.iloc[pos]
    train_end_idx = pd.DatetimeIndex(train_slice.index)
    train_end_utc = (train_end_idx.tz_localize("UTC") if train_end_idx.tz is None else train_end_idx.tz_convert("UTC")).max()

    history = fund_meta.get("period_history")
    if history is not None:
        known = [p for p in history if pd.Timestamp(p["available_ts"]) < train_end_utc]
        period = known[-1] if known else {}
    else:
        period = fund_meta
    if not period.get("period_verified", False):
        return False, str(period.get("unavailable_reason") or "fundamental_period_identity_unverified")
    if not fund_meta.get("statement_currency") or not fund_meta.get("trading_currency"):
        return False, "statement_currency_unverified"
    if fund_meta["statement_currency"] != fund_meta["trading_currency"]:
        return False, "statement_currency_mismatch"

    avail_ts = fund_meta.get("available_quarters_by_ts") or []
    train_q_count = period.get("quarter_count", sum(1 for s in avail_ts if pd.Timestamp(s) < train_end_utc))
    if train_q_count < int(min_quarters):
        return False, f"insufficient_train_fundamental_quarters:{train_q_count}<{int(min_quarters)}"

    for col in FUNDAMENTAL_FEATURE_COLS:
        if col not in train_slice.columns:
            return False, f"missing_fundamental_column:{col}"
        vals = train_slice[col].to_numpy(dtype="float64")
        if not np.isfinite(vals).any():
            return False, f"all_nan_train_fundamental_column:{col}"

    return True, None


def fit_fundamental_transforms(
    raw_df: pd.DataFrame,
    train_indices: Sequence[int] | np.ndarray,
    *,
    fallback_fill_zero: bool = False,
) -> dict[str, Any]:
    """Fits [p1, p99] winsorization bounds and medians strictly on Train indices."""
    pos = [int(i) for i in train_indices]
    train_slice = raw_df.iloc[pos]
    bounds: dict[str, tuple[float, float]] = {}
    medians: dict[str, float] = {}
    for col in FUNDAMENTAL_FEATURE_COLS:
        vals = train_slice[col].to_numpy(dtype="float64")
        fin = vals[np.isfinite(vals)]
        if len(fin) == 0:
            if fallback_fill_zero:
                bounds[col] = (0.0, 0.0)
                medians[col] = 0.0
            else:
                raise ValueError(
                    f"Cannot fit train-only median for all-NaN column '{col}' without fixed_width_imputed fallback."
                )
        else:
            p1, p99 = np.nanpercentile(fin, [1.0, 99.0])
            med = float(np.nanmedian(fin))
            bounds[col] = (float(p1), float(p99))
            medians[col] = med if np.isfinite(med) else 0.0
    return {
        "winsor_bounds": bounds,
        "medians": medians,
        "fallback_fill_zero": bool(fallback_fill_zero),
    }


def apply_fundamental_transforms(
    raw_df: pd.DataFrame,
    transform_state: dict[str, Any],
    *,
    indices: Sequence[int] | np.ndarray | None = None,
) -> pd.DataFrame:
    """Applies frozen train-only [p1, p99] winsorization and median imputation."""
    sub = raw_df if indices is None else raw_df.iloc[[int(i) for i in indices]]
    out = pd.DataFrame(index=sub.index)
    bounds = transform_state.get("winsor_bounds") or {}
    medians = transform_state.get("medians") or {}
    for col in FUNDAMENTAL_FEATURE_COLS:
        vals = sub[col].to_numpy(dtype="float64").copy() if col in sub.columns else np.full(len(sub), np.nan, dtype="float64")
        if col in bounds:
            lo, hi = bounds[col]
            fin_mask = np.isfinite(vals)
            vals[fin_mask] = np.clip(vals[fin_mask], lo, hi)
        fill_v = float(medians.get(col, 0.0))
        vals[~np.isfinite(vals)] = fill_v
        out[col] = vals
    return out
