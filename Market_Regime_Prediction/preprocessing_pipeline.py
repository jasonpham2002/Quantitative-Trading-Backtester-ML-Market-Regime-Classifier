"""Feature engineering, target generation, lookback modes, leak-free purging & inference pipeline (Phase 4).

Supports:
  - Exact ordered feature schemas:
      * ``basic``      (4F):  ['ret_5d', 'vol_20d', 'rsi_14', 'sma50_ratio']
      * ``extended``   (14F): legacy stationary OHLCV/momentum/volatility schema (exact order)
      * ``macro``      (18F): extended + 4 PIT macroeconomic event features
      * ``full_quant`` (24F): macro + 6 PIT fundamental features (train-fold eligibility fallback)
  - Split policies:
      * ``purged_v2`` (DEFAULT): purges EVERY adjacent boundary strictly by ``target_ref_ts < first_eval_bar_ts``
        (and ``>= horizon`` bars under ``bar_native``), fits ALL transforms strictly on Train,
        preserves true contiguous prior feature context for sequences, and leaves Test sealed.
      * ``legacy_v1`` (explicit opt-in): reproduces pre-migration unpurged 80/20, 65/15/20, +5 HPO,
        and +5 WFA splits bit-for-bit.
  - Lookback modes across all 7 intervals (1m, 5m, 15m, 1h, 4h, 1D, 1W):
      * ``bar_native`` (DEFAULT)
      * ``trading_day_scaled``
      * ``calendar_time_scaled``
  - Target-free inference: ``prepare_inference_features()`` produces features through bar ``T``
    without calling ``generate_target()`` and without dropping the trailing ``H`` rows.
"""

from __future__ import annotations

import datetime as dt
from typing import Any, Sequence

import numpy as np
import pandas as pd

try:
    from .fundamental_features import (
        FUNDAMENTAL_FEATURE_COLS,
        FUNDAMENTAL_MISSING_FLAG_COLS,
        apply_fundamental_transforms,
        evaluate_fundamental_eligibility,
        fit_fundamental_transforms,
        prepare_raw_fundamental_features,
    )
    from .macro_features import (
        MACRO_FEATURE_COLS,
        MACRO_MISSING_FLAG_COLS,
        TRANSFORM_VERSION,
        LEGACY_TRANSFORM_VERSION,
        SUPPORTED_TRANSFORM_VERSIONS,
        compute_decision_cutoffs,
        fit_macro_surprise_scales,
        prepare_macro_raw_features,
        transform_macro_surprise_ewm,
    )
except ImportError:
    from fundamental_features import (
        FUNDAMENTAL_FEATURE_COLS,
        FUNDAMENTAL_MISSING_FLAG_COLS,
        apply_fundamental_transforms,
        evaluate_fundamental_eligibility,
        fit_fundamental_transforms,
        prepare_raw_fundamental_features,
    )
    from macro_features import (
        MACRO_FEATURE_COLS,
        MACRO_MISSING_FLAG_COLS,
        TRANSFORM_VERSION,
        LEGACY_TRANSFORM_VERSION,
        SUPPORTED_TRANSFORM_VERSIONS,
        compute_decision_cutoffs,
        fit_macro_surprise_scales,
        prepare_macro_raw_features,
        transform_macro_surprise_ewm,
    )

FEATURE_SCHEMA_VERSION = "phase4_quant_v1"


def _prepare_versioned_fundamentals(index, series, *, transform_version, **kwargs):
    raw, meta = prepare_raw_fundamental_features(
        index, series, require_five_quarters=transform_version == TRANSFORM_VERSION, **kwargs
    )
    # Two historical producers used v3; only data on which they agree can be reproduced.
    if transform_version == "train_only_zscore_winsor_v3":
        strict, _ = prepare_raw_fundamental_features(index, series, require_five_quarters=True, **kwargs)
        if not raw.equals(strict):
            raise ValueError(
                "Ambiguous historical v3 fundamental semantics: two incompatible implementations used "
                "the same version and fitted-state format, and produce different features for these inputs. "
                "Exact replay or saved inference cannot be established. Re-run on Latest to fit explicit v4 semantics."
            )
    return raw, meta


BASIC_FEATURES: list[str] = ["ret_5d", "vol_20d", "rsi_14", "sma50_ratio"]
EXTENDED_FEATURES: list[str] = [
    "candle_body",
    "intraday_range",
    "volume_ratio",
    "ret_1d",
    "ret_5d",
    "ret_10d",
    "vol_10d",
    "vol_20d",
    "sma20_ratio",
    "sma50_ratio",
    "rsi_14",
    "macd_norm",
    "macd_hist_norm",
    "vol_regime",
]
MACRO_FEATURES: list[str] = EXTENDED_FEATURES + list(MACRO_FEATURE_COLS)
FULL_QUANT_FEATURES: list[str] = MACRO_FEATURES + list(FUNDAMENTAL_FEATURE_COLS)

SUPPORTED_FEATURE_SETS: frozenset[str] = frozenset({"basic", "extended", "macro", "full_quant"})
SUPPORTED_SPLIT_POLICIES: frozenset[str] = frozenset({"purged_v2", "legacy_v1"})
SUPPORTED_LOOKBACK_MODES: frozenset[str] = frozenset(
    {"bar_native", "trading_day_scaled", "calendar_time_scaled"}
)
SUPPORTED_FALLBACK_MODES: frozenset[str] = frozenset({"macro", "fixed_width_imputed", "error"})
SUPPORTED_INTERVALS: frozenset[str] = frozenset({"1m", "5m", "15m", "1h", "4h", "1D", "1W"})

_INTERVAL_NORM: dict[str, str] = {
    "1m": "1m", "1min": "1m", "1": "1m",
    "5m": "5m", "5min": "5m", "5": "5m",
    "15m": "15m", "15min": "15m", "15": "15m",
    "1h": "1h", "60m": "1h", "60": "1h",
    "4h": "4h", "240m": "4h", "240": "4h",
    "1d": "1D", "d": "1D",
    "1w": "1W", "w": "1W", "1wk": "1W",
}


def normalize_pipeline_interval(raw: str | None) -> str:
    s = str(raw or "1D").strip()
    if s in SUPPORTED_INTERVALS:
        return s
    norm = _INTERVAL_NORM.get(s.lower())
    if norm is None:
        raise ValueError(f"Unsupported interval {raw!r}. Allowed: {sorted(SUPPORTED_INTERVALS)}")
    return norm


def feature_names_for_set(feature_set: str, *, include_missing_flags: bool = False) -> list[str]:
    fs = str(feature_set or "basic").strip().lower()
    if fs == "basic":
        return list(BASIC_FEATURES)
    if fs == "extended":
        return list(EXTENDED_FEATURES)
    if fs == "macro":
        cols = list(MACRO_FEATURES)
        if include_missing_flags:
            cols.extend(MACRO_MISSING_FLAG_COLS)
        return cols
    if fs == "full_quant":
        cols = list(FULL_QUANT_FEATURES)
        if include_missing_flags:
            cols.extend(MACRO_MISSING_FLAG_COLS)
            cols.extend(FUNDAMENTAL_MISSING_FLAG_COLS)
        return cols
    raise ValueError(f"Unsupported feature_set {feature_set!r}. Allowed: {sorted(SUPPORTED_FEATURE_SETS)}")


def _to_utc_index(index: pd.Index) -> pd.DatetimeIndex:
    idx = pd.DatetimeIndex(index)
    if idx.tz is None:
        return idx.tz_localize("UTC").as_unit("ns")
    return idx.tz_convert("UTC").as_unit("ns")


def _to_utc_ts(val: Any) -> pd.Timestamp:
    ts = pd.Timestamp(val)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC").as_unit("ns")
    return ts.tz_convert("UTC").as_unit("ns")


def _compute_rsi_series(close: pd.Series, window: int = 14, *, preserve_missing: bool = False) -> pd.Series:
    delta = close.diff()
    gain = np.where(delta > 0, delta, 0.0)
    loss = np.where(delta < 0, -delta, 0.0)
    if preserve_missing:
        gain[delta.isna()] = np.nan
        loss[delta.isna()] = np.nan
    roll_gain = pd.Series(gain, index=close.index).rolling(window=window).mean()
    roll_loss = pd.Series(loss, index=close.index).rolling(window=window).mean()
    rs = roll_gain / (roll_loss + 1e-10)
    return 100.0 - (100.0 / (1.0 + rs))


class _ObservableFeatures(np.ndarray):
    """Carries observable coordinates through supervised slices used by sequence builders."""
    def __array_finalize__(self, source):
        self.history = getattr(source, "history", None)
        self.positions = getattr(source, "positions", None)

    def __getitem__(self, key):
        result = super().__getitem__(key)
        if isinstance(result, _ObservableFeatures) and result.ndim != 2:
            return np.asarray(result)
        if isinstance(result, _ObservableFeatures) and self.positions is not None:
            rows = key[0] if isinstance(key, tuple) else key
            result.positions = self.positions[rows]
            if isinstance(key, tuple) and len(key) > 1:
                result.history = self.history[:, key[1]]
        return result

    def __array_ufunc__(self, ufunc, method, *inputs, **kwargs):
        inputs = tuple(np.asarray(x) if isinstance(x, _ObservableFeatures) else x for x in inputs)
        if "out" in kwargs:
            kwargs["out"] = tuple(np.asarray(x) if isinstance(x, _ObservableFeatures) else x for x in kwargs["out"])
        return getattr(ufunc, method)(*inputs, **kwargs)

    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        if self.history is not None and self.ndim == 2:
            self.history = self.history.copy()
            self.history[self.positions] = np.asarray(self)


class Pipeline:
    """Feature engineering, purging, train-only scaling, and target-free inference pipeline."""

    def __init__(
        self,
        dataset,
        ticker=None,
        feature_set="basic",
        *,
        split_policy: str = "purged_v2",
        lookback_mode: str = "bar_native",
        interval: str = "1D",
        calendar_id: str | None = None,
        session_type: str = "regular",
        prediction_horizon_bars: int = 5,
        fundamental_lag_days: int = 45,
        include_missing_flags: bool = False,
        non_equity_fallback: str = "macro",
        asset_class: str | None = None,
        trading_currency: str | None = None,
        statement_currency: str | None = None,
        strict_currency_match: bool = True,
        calendar_df: pd.DataFrame | None = None,
        fundamental_series: dict[str, pd.DataFrame] | None = None,
        split_adjusted_close: pd.Series | np.ndarray | None = None,
        transform_version: str = TRANSFORM_VERSION,
    ):
        fs_norm = str(feature_set or "basic").strip().lower()
        if fs_norm not in SUPPORTED_FEATURE_SETS:
            raise ValueError(
                f"Unsupported feature_set={feature_set!r}. Allowed: {sorted(SUPPORTED_FEATURE_SETS)}"
            )
        sp_norm = str(split_policy or "purged_v2").strip().lower()
        if sp_norm not in SUPPORTED_SPLIT_POLICIES:
            raise ValueError(
                f"Unsupported split_policy={split_policy!r}. Allowed: {sorted(SUPPORTED_SPLIT_POLICIES)}"
            )
        lb_norm = str(lookback_mode or "bar_native").strip().lower()
        if lb_norm not in SUPPORTED_LOOKBACK_MODES:
            raise ValueError(
                f"Unsupported lookback_mode={lookback_mode!r}. Allowed: {sorted(SUPPORTED_LOOKBACK_MODES)}"
            )
        fb_norm = str(non_equity_fallback or "macro").strip().lower()
        if fb_norm not in SUPPORTED_FALLBACK_MODES:
            raise ValueError(
                f"Unsupported non_equity_fallback={non_equity_fallback!r}. Allowed: {sorted(SUPPORTED_FALLBACK_MODES)}"
            )
        if not isinstance(prediction_horizon_bars, int) or isinstance(prediction_horizon_bars, bool) or prediction_horizon_bars < 1:
            raise ValueError(f"prediction_horizon_bars must be int >= 1, got {prediction_horizon_bars!r}")
        if not isinstance(fundamental_lag_days, int) or isinstance(fundamental_lag_days, bool) or fundamental_lag_days < 0:
            raise ValueError(f"fundamental_lag_days must be int >= 0, got {fundamental_lag_days!r}")

        if not isinstance(transform_version, str) or transform_version not in SUPPORTED_TRANSFORM_VERSIONS:
            raise ValueError("Unsupported transform version")
        self.transform_version = transform_version
        self.raw_data = dataset.copy()
        self.ticker = ticker
        self.feature_set = fs_norm
        self.requested_feature_set = fs_norm
        self.effective_feature_set = fs_norm
        self.feature_fallback_reason: str | None = None
        self.split_policy = sp_norm
        self.lookback_mode = lb_norm
        self.interval = normalize_pipeline_interval(interval)
        self.calendar_id = calendar_id
        self.session_type = str(session_type or "regular")
        self.prediction_horizon_bars = int(prediction_horizon_bars)
        self.fundamental_lag_days = int(fundamental_lag_days)
        self.include_missing_flags = bool(include_missing_flags)
        self.non_equity_fallback = fb_norm
        self.asset_class = asset_class
        self.trading_currency = trading_currency
        self.statement_currency = statement_currency
        self.strict_currency_match = bool(strict_currency_match)
        self.calendar_df = calendar_df
        self.fundamental_series = fundamental_series
        self.split_adjusted_close = split_adjusted_close
        self._last_horizon = int(prediction_horizon_bars)

        # Handle MultiIndex columns using df.xs() if multi-level columns exist
        if isinstance(self.raw_data.columns, pd.MultiIndex):
            price_cols = {"Open", "High", "Low", "Close", "Adj Close", "Volume"}
            level_0_vals = set(self.raw_data.columns.get_level_values(0))
            ticker_level = 1 if price_cols.intersection(level_0_vals) else 0
            if ticker is not None:
                self.df = self.raw_data.xs(ticker, axis=1, level=ticker_level).copy()
            else:
                first_ticker = self.raw_data.columns.get_level_values(ticker_level)[0]
                self.df = self.raw_data.xs(first_ticker, axis=1, level=ticker_level).copy()
        else:
            self.df = self.raw_data.copy()

        # Ensure index is datetime sorted
        if not self.df.index.is_monotonic_increasing:
            self.df = self.df.sort_index()

        # Align split_adjusted_close if Series
        if isinstance(self.split_adjusted_close, pd.Series) and not self.split_adjusted_close.index.is_monotonic_increasing:
            self.split_adjusted_close = self.split_adjusted_close.sort_index()

        self.feature_names: list[str] = feature_names_for_set(
            self.feature_set, include_missing_flags=self.include_missing_flags
        )
        self._core_required_cols: list[str] = (
            list(BASIC_FEATURES) if self.feature_set == "basic" else list(EXTENDED_FEATURES)
        )

        self._observable_df: pd.DataFrame | None = None
        self._has_label_gaps = False
        self._structural_target_mask: np.ndarray | None = None
        self._schedule_orig_positions: np.ndarray | None = None
        self._schedule_index: pd.Index | None = None
        self._clean_schedule_positions: np.ndarray | None = None
        self.clean_df: pd.DataFrame | None = None
        self._raw_target_ref_ts: pd.Series | None = None
        self.target_ref_ts: pd.Series | None = None
        self.train_df: pd.DataFrame | None = None
        self.val_df: pd.DataFrame | None = None
        self.tune_df: pd.DataFrame | None = None
        self.test_df: pd.DataFrame | None = None
        self.mean_: np.ndarray | None = None
        self.std_: np.ndarray | None = None

        self._macro_state: dict[str, Any] | None = None
        self._fund_meta: dict[str, Any] | None = None
        self._clean_row_orig_positions: np.ndarray | None = None
        self._clean_macro_aligned_events: list[list[tuple[str, str, float]]] | None = None
        self._clean_exchange_dates: list[str] | None = None
        self._partition_positions: dict[str, tuple[int, int]] = {}
        self.fitted_transform_state: dict[str, Any] | None = None
        self.split_diagnostics: dict[str, Any] = {}
        self.pit_disclosures: list[str] = []
        self.missingness_diagnostics: dict[str, Any] = {}

    def _compute_ohlcv_features_on(self, work: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
        """Computes core basic (4F) or extended (14F) features on ``work`` under ``self.lookback_mode``."""
        df = work.copy()
        close = df["Close"].astype("float64")
        open_p = df["Open"].astype("float64") if "Open" in df.columns else close
        high = df["High"].astype("float64") if "High" in df.columns else close
        low = df["Low"].astype("float64") if "Low" in df.columns else close
        volume = df["Volume"].astype("float64") if "Volume" in df.columns else pd.Series(1.0, index=df.index)
        is_ext = self.feature_set in {"extended", "macro", "full_quant"}

        if self.lookback_mode == "bar_native":
            daily_returns = close.pct_change()
            df["ret_5d"] = close.pct_change(5)
            df["vol_20d"] = daily_returns.rolling(window=20).std()
            df["rsi_14"] = _compute_rsi_series(close, window=14)
            sma_50 = close.rolling(window=50).mean()
            df["sma50_ratio"] = close / sma_50

            if is_ext:
                df["candle_body"] = (close - open_p) / open_p
                df["intraday_range"] = (high - low) / close
                vol_sma20 = volume.rolling(window=20).mean()
                df["volume_ratio"] = volume / (vol_sma20 + 1e-10)
                df["ret_1d"] = daily_returns
                df["ret_10d"] = close.pct_change(10)
                df["vol_10d"] = daily_returns.rolling(window=10).std()
                sma_20 = close.rolling(window=20).mean()
                df["sma20_ratio"] = close / sma_20
                ema_12 = close.ewm(span=12, adjust=False).mean()
                ema_26 = close.ewm(span=26, adjust=False).mean()
                macd = ema_12 - ema_26
                df["macd_norm"] = macd / close
                macd_sig = macd.ewm(span=9, adjust=False).mean()
                macd_hist = macd - macd_sig
                df["macd_hist_norm"] = macd_hist / close
                df["vol_regime"] = df["vol_10d"] / (df["vol_20d"] + 1e-10)

            if len(df) > 0 and isinstance(df.index, pd.DatetimeIndex):
                try:
                    _, ex_dates = compute_decision_cutoffs(
                        pd.DatetimeIndex(df.index),
                        interval=self.interval,
                        calendar_id=self.calendar_id,
                        session_type=self.session_type,
                    )
                except ModuleNotFoundError:
                    if self.feature_set not in {"basic", "extended"}:
                        raise
                    ex_dates = [pd.Timestamp(ts).strftime("%Y-%m-%d") for ts in df.index]
            else:
                ex_dates = [str(i) for i in range(len(df))]
            return df, ex_dates

        if len(df) == 0:
            return df, []

        utc_idx = _to_utc_index(df.index)
        _, ex_dates = compute_decision_cutoffs(
            utc_idx,
            interval=self.interval,
            calendar_id=self.calendar_id,
            session_type=self.session_type,
        )

        if self.lookback_mode == "trading_day_scaled":
            if self.interval == "1D":
                # Keep absent exchange sessions unknown, rather than shifting every lag after a gap.
                original_index = df.index
                if self.split_policy != "legacy_v1":
                    df.index = ex_dates
                    df = df.reindex(self._expected_sessions(ex_dates))
                    close, open_p, high, low, volume = (df[c] for c in ("Close", "Open", "High", "Low", "Volume"))
                daily_returns = close.pct_change(fill_method=None)
                df["ret_5d"] = close.pct_change(5, fill_method=None)
                df["vol_20d"] = daily_returns.rolling(window=20).std()
                df["rsi_14"] = _compute_rsi_series(close, window=14, preserve_missing=self.split_policy != "legacy_v1")
                df["sma50_ratio"] = close / close.rolling(window=50).mean()
                if is_ext:
                    df["candle_body"] = (close - open_p) / open_p
                    df["intraday_range"] = (high - low) / close
                    vol_sma20 = volume.rolling(window=20).mean()
                    df["volume_ratio"] = volume / (vol_sma20 + 1e-10)
                    df["ret_1d"] = daily_returns
                    df["ret_10d"] = close.pct_change(10, fill_method=None)
                    df["vol_10d"] = daily_returns.rolling(window=10).std()
                    df["sma20_ratio"] = close / close.rolling(window=20).mean()
                    ema_12 = close.ewm(span=12, adjust=False).mean()
                    ema_26 = close.ewm(span=26, adjust=False).mean()
                    macd = ema_12 - ema_26
                    df["macd_norm"] = macd / close
                    df["macd_hist_norm"] = (macd - macd.ewm(span=9, adjust=False).mean()) / close
                    df["vol_regime"] = df["vol_10d"] / (df["vol_20d"] + 1e-10)
                if self.split_policy != "legacy_v1":
                    df = df.reindex(ex_dates)
                    df.index = original_index
                return df, ex_dates

            if self.interval == "1W":
                positions = self._weekly_session_positions(df.index)
                utc_idx = pd.DatetimeIndex(pd.Timestamp("1970-01-01", tz="UTC") + pd.to_timedelta(positions, unit="D")).as_unit("ns")
            else:
                # Intraday (1m, 5m, 15m, 1h, 4h): build causal COMPLETED-session summary series!
                # For any bar on session d_t, prior-session indicators strictly shift(1) so zero intra-session
                # future close leaks into bar t.
                sess_series = pd.Series(ex_dates, index=df.index)
                sess_df = pd.DataFrame(
                    {"_d": sess_series.values, "Close": close.values, "Volume": volume.values}
                ).groupby("_d", sort=True).agg(sess_close=("Close", "last"), sess_vol=("Volume", "mean"))
                sess_df = sess_df.reindex(self._expected_sessions(ex_dates))
                close_positions = self._session_close_positions(df.index, ex_dates)
                sess_df["sess_close"] = pd.Series({d:close.iloc[p] for d,p in close_positions.items()})
                sess_df.loc[~sess_df.index.isin(close_positions), "sess_vol"] = np.nan
                sc = sess_df["sess_close"]
                sv = sess_df["sess_vol"]
                s_ret = sc.pct_change(fill_method=None)
                # Map COMPLETED prior-session rolling stats onto current session (shift(1) = strictly causal!)
                prior_c1 = sc.shift(1)
                prior_c5 = sc.shift(5)
                prior_c10 = sc.shift(10)
                prior_vol10 = s_ret.rolling(window=10).std().shift(1)
                prior_vol20 = s_ret.rolling(window=20).std().shift(1)
                prior_sma20 = sc.rolling(window=20).mean().shift(1)
                prior_sma50 = sc.rolling(window=50).mean().shift(1)
                prior_rsi14 = _compute_rsi_series(sc, window=14, preserve_missing=self.split_policy != "legacy_v1").shift(1)
                prior_vol_sma20 = sv.rolling(window=20).mean().shift(1)
                prior_ema12 = sc.ewm(span=12, adjust=False).mean().shift(1)
                prior_ema26 = sc.ewm(span=26, adjust=False).mean().shift(1)
                prior_macd = (prior_ema12 - prior_ema26)
                prior_macd_sig = prior_macd.ewm(span=9, adjust=False).mean()

                df["ret_5d"] = (close / sess_series.map(prior_c5).to_numpy()) - 1.0
                df["vol_20d"] = sess_series.map(prior_vol20).to_numpy()
                df["rsi_14"] = sess_series.map(prior_rsi14).to_numpy()
                df["sma50_ratio"] = close / sess_series.map(prior_sma50).to_numpy()

                if is_ext:
                    df["candle_body"] = (close - open_p) / open_p
                    df["intraday_range"] = (high - low) / close
                    df["volume_ratio"] = volume / (sess_series.map(prior_vol_sma20).to_numpy() + 1e-10)
                    df["ret_1d"] = (close / sess_series.map(prior_c1).to_numpy()) - 1.0
                    df["ret_10d"] = (close / sess_series.map(prior_c10).to_numpy()) - 1.0
                    df["vol_10d"] = sess_series.map(prior_vol10).to_numpy()
                    df["sma20_ratio"] = close / sess_series.map(prior_sma20).to_numpy()
                    p_macd_arr = sess_series.map(prior_macd).to_numpy()
                    p_hist_arr = sess_series.map(prior_macd - prior_macd_sig).to_numpy()
                    df["macd_norm"] = p_macd_arr / close
                    df["macd_hist_norm"] = p_hist_arr / close
                    df["vol_regime"] = df["vol_10d"] / (df["vol_20d"] + 1e-10)
                return df, ex_dates

        # calendar_time_scaled: exact UTC Timedelta rolling windows strictly causal (ts <= t)
        ts_ns = utc_idx.asi8
        close_t = pd.Series(close.to_numpy(dtype="float64"), index=utc_idx)
        vol_t = pd.Series(volume.to_numpy(dtype="float64"), index=utc_idx)
        ret_bar = close_t.pct_change()

        def _lag_value(days: int, *, min_shift_one: bool = False) -> np.ndarray:
            target_ns = ts_ns - int(days * 86400 * 1e9)
            pos = np.searchsorted(ts_ns, target_ns, side="right") - 1
            out = np.full(len(ts_ns), np.nan, dtype="float64")
            c_arr = close_t.to_numpy()
            for i in range(len(ts_ns)):
                p = int(pos[i])
                if min_shift_one and p < 0 and i >= 1:
                    p = i - 1
                if p >= 0:
                    out[i] = c_arr[p]
            return out

        def _require_history(days: int) -> np.ndarray:
            span = (ts_ns - ts_ns[0]) >= int(days * 86400 * 1e9)
            return span

        c_arr = close_t.to_numpy()
        c_1d = _lag_value(1, min_shift_one=(self.interval == "1W"))
        c_5d = _lag_value(5, min_shift_one=(self.interval == "1W"))
        c_10d = _lag_value(10)

        delta_t = close_t.diff()
        gain_t = pd.Series(np.where(delta_t > 0, delta_t, 0.0), index=utc_idx)
        loss_t = pd.Series(np.where(delta_t < 0, -delta_t, 0.0), index=utc_idx)
        rg14 = gain_t.rolling("14D", min_periods=1).mean()
        rl14 = loss_t.rolling("14D", min_periods=1).mean()
        rsi_arr = (100.0 - (100.0 / (1.0 + (rg14 / (rl14 + 1e-10))))).to_numpy(dtype="float64", copy=True)
        rsi_arr[~_require_history(14)] = np.nan

        sma50_t = close_t.rolling("50D", min_periods=1).mean().to_numpy(dtype="float64", copy=True)
        sma50_t[~_require_history(50)] = np.nan
        vol20_t = ret_bar.rolling("20D", min_periods=2).std().to_numpy(dtype="float64", copy=True)
        vol20_t[~_require_history(20)] = np.nan

        df["ret_5d"] = (c_arr / c_5d) - 1.0
        df["vol_20d"] = vol20_t
        df["rsi_14"] = rsi_arr
        df["sma50_ratio"] = c_arr / sma50_t

        if is_ext:
            df["candle_body"] = (close - open_p) / open_p
            df["intraday_range"] = (high - low) / close
            vol_sma20_t = vol_t.rolling("20D", min_periods=1).mean().to_numpy(dtype="float64", copy=True)
            vol_sma20_t[~_require_history(20)] = np.nan
            df["volume_ratio"] = volume.to_numpy() / (vol_sma20_t + 1e-10)
            df["ret_1d"] = (c_arr / c_1d) - 1.0
            df["ret_10d"] = (c_arr / c_10d) - 1.0
            vol10_t = ret_bar.rolling("10D", min_periods=2).std().to_numpy(dtype="float64", copy=True)
            vol10_t[~_require_history(10)] = np.nan
            df["vol_10d"] = vol10_t
            sma20_t = close_t.rolling("20D", min_periods=1).mean().to_numpy(dtype="float64", copy=True)
            sma20_t[~_require_history(20)] = np.nan
            df["sma20_ratio"] = c_arr / sma20_t
            # Exact time-based EWM using halflife in calendar days (12/26/9 bar analogs)
            ema_12 = close_t.ewm(halflife=pd.Timedelta(days=4), times=utc_idx, adjust=False).mean()
            ema_26 = close_t.ewm(halflife=pd.Timedelta(days=9), times=utc_idx, adjust=False).mean()
            macd = ema_12 - ema_26
            macd_sig = macd.ewm(halflife=pd.Timedelta(days=3), times=utc_idx, adjust=False).mean()
            df["macd_norm"] = macd.to_numpy() / c_arr
            df["macd_hist_norm"] = (macd - macd_sig).to_numpy() / c_arr
            df["vol_regime"] = df["vol_10d"] / (df["vol_20d"] + 1e-10)

        return df, ex_dates

    def _expected_sessions(self, dates: Sequence[str]) -> list[str]:
        from market_calendar import get_market_calendar
        if self.split_policy == "legacy_v1":
            return sorted(set(dates))
        return get_market_calendar(self.calendar_id or "XNYS").expected_sessions(min(dates), max(dates)) if dates else []

    def _session_close_positions(self, index: pd.DatetimeIndex, dates: Sequence[str]) -> dict[str, int]:
        if self.split_policy == "legacy_v1":
            return {d:i for i,d in enumerate(dates)}
        from market_calendar import get_market_calendar
        cal = get_market_calendar(self.calendar_id or "XNYS")
        sessions = set(self._expected_sessions(dates))
        observed = {ts:i for i,ts in enumerate(_to_utc_index(index))}
        result = {}
        for d in set(dates).intersection(sessions):
            bars = cal.expected_bars_in_session(d, self.interval, self.session_type)
            if bars and pd.Timestamp(bars[-1][0]) in observed:
                result[d] = observed[pd.Timestamp(bars[-1][0])]
        return result

    def _weekly_session_positions(self, index: pd.DatetimeIndex) -> np.ndarray:
        """Maps weekly observations to actual exchange-session ordinals, including holiday weeks."""
        from market_calendar import get_market_calendar
        _, dates = compute_decision_cutoffs(
            pd.DatetimeIndex(index), interval="1W", calendar_id=self.calendar_id, session_type=self.session_type
        )
        if not dates:
            return np.array([], dtype="int64")
        sessions = get_market_calendar(self.calendar_id or "XNYS").expected_sessions(dates[0], dates[-1])
        ranks = {d: i for i, d in enumerate(sessions)}
        return np.asarray([ranks[d] for d in dates], dtype="int64")

    def generate_features(self):
        """Calculates technical (+ raw macro & raw fundamental when requested) features."""
        self.df, ex_dates = self._compute_ohlcv_features_on(self.df)
        self._exchange_dates_all = ex_dates
        self.pit_disclosures = []
        if self.interval == "1W" and self.lookback_mode == "trading_day_scaled":
            self.pit_disclosures.append(
                "Weekly session scaling counts actual exchange sessions: lags use the last observed weekly close "
                "at/before the session cutoff; targets use the first observed weekly close at/after it. "
                "Daily closes inside a weekly candle are unavailable; target_ref_ts records the observed bar."
            )

        if self.feature_set in {"macro", "full_quant"}:
            if self.transform_version == LEGACY_TRANSFORM_VERSION:
                self.pit_disclosures.append("Legacy v1 macro decay retains historical event-day damping for exact replay; Re-run on Latest uses release-time session decay.")
            elif self.transform_version == "train_only_zscore_winsor_v2":
                self.pit_disclosures.append("Legacy v2 macro decay retains historical bar grouping and holiday counting for exact replay; Re-run on Latest uses release-time session decay.")
            if self.transform_version in {LEGACY_TRANSFORM_VERSION, "train_only_zscore_winsor_v2"}:
                self.pit_disclosures.append("Historical v1-v2 fundamental transforms retain prior-year matching before five observed quarters for exact replay; new v4 fits require five observed quarters.")
            elif self.transform_version == "train_only_zscore_winsor_v3":
                self.pit_disclosures.append("Historical v3 has two incompatible fundamental implementations; replay and saved inference reject inputs on which they differ. New v4 fits require five observed quarters.")
            m_idx = pd.DatetimeIndex(self.df.index)
            macro_df, m_state = prepare_macro_raw_features(
                m_idx,
                self.calendar_df,
                interval=self.interval,
                calendar_id=self.calendar_id,
                session_type=self.session_type,
            )
            for col in macro_df.columns:
                self.df[col] = macro_df[col].to_numpy()
            self._macro_state = m_state
            self.missingness_diagnostics.update(m_state["diagnostics"])
            self.pit_disclosures.extend(m_state["pit_disclosures"])
        else:
            self._macro_state = None

        if self.feature_set == "full_quant":
            f_idx = pd.DatetimeIndex(self.df.index)
            fund_df, f_meta = _prepare_versioned_fundamentals(
                f_idx,
                self.fundamental_series,
                split_adjusted_close=self.split_adjusted_close,
                fundamental_lag_days=self.fundamental_lag_days,
                ticker=self.ticker,
                asset_class=self.asset_class,
                trading_currency=self.trading_currency,
                statement_currency=self.statement_currency,
                strict_currency_match=self.strict_currency_match,
                transform_version=self.transform_version,
            )
            for col in fund_df.columns:
                self.df[col] = fund_df[col].to_numpy()
            self._fund_meta = f_meta
            self.missingness_diagnostics["fundamental_missingness"] = f_meta["missingness"]
            self.missingness_diagnostics["fundamental_period_branch"] = f_meta["period_branch"]
            self.missingness_diagnostics["fundamental_period_verified"] = f_meta["period_verified"]
            self.missingness_diagnostics["currency_mismatch_masked"] = f_meta["currency_mismatch_masked"]
            self.missingness_diagnostics["fundamental_equity"] = f_meta["equity_diagnostics"]
            self.pit_disclosures.extend(f_meta["pit_disclosures"])
        else:
            self._fund_meta = None

        return self.df

    def generate_target(self, horizon: int | None = None):
        """Creates forward-looking binary regime label and exact UTC ``target_ref_ts`` per row."""
        h = int(self.prediction_horizon_bars if horizon is None else horizon)
        if h < 1:
            raise ValueError(f"horizon must be >= 1, got {horizon!r}")
        self._last_horizon = h

        close = self.df["Close"].astype("float64")
        n = len(self.df)
        if n == 0:
            self._structural_target_mask = np.array([], dtype=bool)
            self.df["forward_return"] = pd.Series(dtype="float64")
            self.df["target"] = pd.Series(dtype="float64")
            self._raw_target_ref_ts = pd.Series(
                dtype="datetime64[ns, UTC]", index=self.df.index, name="target_ref_ts"
            )
            return self.df

        c_arr = close.to_numpy(dtype="float64")
        future_close = np.full(n, np.nan, dtype="float64")
        ref_ts_list: list[pd.Timestamp | None] = [None] * n
        struct_tgt = np.zeros(n, dtype=bool)

        if self.lookback_mode == "bar_native":
            sma_50 = close.rolling(window=50).mean().to_numpy(dtype="float64")
            if h < n:
                future_close[: n - h] = c_arr[h:]
                idx_vals = self.df.index
                for i in range(n - h):
                    ref_ts_list[i] = _to_utc_ts(idx_vals[i + h])
            pos_idx = np.arange(n)
            struct_tgt = (pos_idx >= 49) & (pos_idx < max(0, n - h))
        elif self.lookback_mode == "trading_day_scaled":
            if self.interval == "1D":
                if self.split_policy == "legacy_v1":
                    sma_50 = close.rolling(window=50).mean().to_numpy(dtype="float64")
                    for i in range(max(0, n - h)):
                        future_close[i] = c_arr[i + h]
                        ref_ts_list[i] = _to_utc_ts(self.df.index[i + h])
                    pos_idx = np.arange(n)
                    struct_tgt = (pos_idx >= 49) & (pos_idx < max(0, n - h))
                else:
                    _, dates = compute_decision_cutoffs(pd.DatetimeIndex(self.df.index), interval="1D", calendar_id=self.calendar_id, session_type=self.session_type)
                    sessions = self._expected_sessions(dates)
                    ranks = {d: i for i, d in enumerate(sessions)}
                    observed = {d: i for i, d in enumerate(dates)}
                    values = pd.Series(c_arr, index=dates).reindex(sessions)
                    sma_50 = values.rolling(50).mean().reindex(dates).to_numpy(dtype=float)
                    for i, d in enumerate(dates):
                        if d not in ranks:
                            continue
                        target = ranks[d] + h
                        j = observed.get(sessions[target]) if target < len(sessions) else None
                        if j is not None:
                            struct_tgt[i] = True
                            future_close[i] = c_arr[j]
                            ref_ts_list[i] = _to_utc_ts(self.df.index[j])
            elif self.interval == "1W":
                positions = self._weekly_session_positions(self.df.index)
                axis = pd.DatetimeIndex(pd.Timestamp("1970-01-01", tz="UTC") + pd.to_timedelta(positions, unit="D")).as_unit("ns")
                sma_50 = pd.Series(c_arr, index=axis).rolling("50D", min_periods=1).mean().to_numpy(copy=True)
                sma_50[(positions - positions[0]) < 50] = np.nan
                targets = np.searchsorted(positions, positions + h, side="left")
                struct_tgt = (targets < n) & ((positions - positions[0]) >= 50)
                for i, j in enumerate(targets):
                    if j < n:
                        future_close[i] = c_arr[j]
                        ref_ts_list[i] = _to_utc_ts(self.df.index[j])
            else:
                # Intraday: target is final bar of session (s_t + h)
                utc_idx = _to_utc_index(self.df.index)
                ex_dates = getattr(self, "_exchange_dates_all", None)
                if ex_dates is None or len(ex_dates) != n:
                    _, ex_dates = compute_decision_cutoffs(
                        utc_idx, interval=self.interval, calendar_id=self.calendar_id, session_type=self.session_type
                    )
                unique_sessions = self._expected_sessions(ex_dates)
                sess_to_last_pos = self._session_close_positions(utc_idx, ex_dates)
                sess_to_idx = {d: k for k, d in enumerate(unique_sessions)}
                # Prior-session 50-day SMA matches trading_day_scaled features
                sess_close = pd.Series({d: c_arr[p] for d, p in sess_to_last_pos.items()}).reindex(unique_sessions)
                prior_sma50_map = sess_close.rolling(window=50).mean().shift(1)
                sma_50 = np.array([prior_sma50_map.get(d, np.nan) for d in ex_dates], dtype="float64")
                for i, d in enumerate(ex_dates):
                    if d not in sess_to_idx:
                        continue
                    s_idx = sess_to_idx[d]
                    tgt_s_idx = s_idx + h
                    if tgt_s_idx < len(unique_sessions):
                        tgt_pos = sess_to_last_pos.get(unique_sessions[tgt_s_idx])
                        if tgt_pos is not None:
                            struct_tgt[i] = True
                            future_close[i] = c_arr[tgt_pos]
                            ref_ts_list[i] = utc_idx[tgt_pos]
        else:
            # calendar_time_scaled: first bar with ts >= ts_t + Timedelta(days=h)
            utc_idx = _to_utc_index(self.df.index)
            ts_ns = utc_idx.asi8
            close_t = pd.Series(c_arr, index=utc_idx)
            sma50_t = close_t.rolling("50D", min_periods=1).mean().to_numpy(dtype="float64", copy=True)
            sma50_t[(ts_ns - ts_ns[0]) < int(50 * 86400 * 1e9)] = np.nan
            sma_50 = sma50_t
            target_ns = ts_ns + int(h * 86400 * 1e9)
            pos = np.searchsorted(ts_ns, target_ns, side="left")
            struct_tgt = (pos < n) & ((ts_ns - ts_ns[0]) >= int(50 * 86400 * 1e9))
            for i in range(n):
                p = int(pos[i])
                if p < n:
                    future_close[i] = c_arr[p]
                    ref_ts_list[i] = utc_idx[p]

        self._structural_target_mask = struct_tgt

        forward_return = (future_close - c_arr) / c_arr
        target = np.where(future_close > sma_50, 1.0, 0.0)
        invalid = np.isnan(future_close) | np.isnan(sma_50)
        target[invalid] = np.nan
        for i in np.flatnonzero(invalid):
            ref_ts_list[i] = None

        self.df["forward_return"] = forward_return
        self.df["target"] = target
        self._raw_target_ref_ts = pd.Series(
            pd.DatetimeIndex([pd.NaT if t is None else t for t in ref_ts_list], tz="UTC").as_unit("ns"),
            index=self.df.index,
            name="target_ref_ts",
        )
        return self.df

    def get_target_ref_ts(
        self, index_or_df: pd.DataFrame | pd.Index | None = None
    ) -> pd.Series | None:
        """Returns UTC ``target_ref_ts`` Series kept outside ``clean_df`` so ``clean_df`` stays strictly numeric."""
        if self.target_ref_ts is None:
            return None
        if index_or_df is None:
            return self.target_ref_ts
        idx = index_or_df.index if isinstance(index_or_df, pd.DataFrame) else index_or_df
        return self.target_ref_ts.reindex(idx)

    def _compute_structural_schedule_positions(self, horizon: int) -> np.ndarray:
        """Chronological bar positions eligible purely from index/calendar structure (independent of OHLCV/macro values)."""
        n = len(self.df)
        if n == 0:
            return np.array([], dtype="int64")
        if self.lookback_mode == "bar_native":
            return np.arange(49, max(49, n - horizon), dtype="int64")
        c = 100.0 + np.arange(n, dtype="float64") * 0.01
        synth = pd.DataFrame(
            {"Open": c, "High": c + 0.01, "Low": c - 0.01, "Close": c, "Volume": np.full(n, 1000.0, dtype="float64")},
            index=self.df.index,
        )
        synth_feat, _ = self._compute_ohlcv_features_on(synth)
        feat_ok = synth_feat[self._core_required_cols].notna().all(axis=1).to_numpy()
        tgt_ok = (
            self._structural_target_mask
            if (self._structural_target_mask is not None and len(self._structural_target_mask) == n)
            else np.ones(n, dtype=bool)
        )
        return np.flatnonzero(feat_ok & tgt_ok).astype("int64")

    def _active_schedule(self) -> tuple[pd.Index, np.ndarray]:
        if (
            self._schedule_index is not None
            and self._clean_schedule_positions is not None
            and len(self._schedule_index) > 0
            and len(self._clean_schedule_positions) == len(self.clean_df)
            and (len(self._clean_schedule_positions) == 0 or (self._clean_schedule_positions >= 0).all())
        ):
            return self._schedule_index, self._clean_schedule_positions
        return self.clean_df.index, np.arange(len(self.clean_df), dtype="int64")

    @staticmethod
    def _slice_clean_by_schedule(clean_sched_pos: np.ndarray, start_s: int, end_s: int) -> list[int]:
        return [int(i) for i in np.flatnonzero((clean_sched_pos >= start_s) & (clean_sched_pos < end_s))]

    def clean_and_prepare(self):
        """Drops warmup/non-finite core OHLCV rows and target-less tail rows without dropping valid optional fundamentals."""
        self.df = self.df.replace([np.inf, -np.inf], np.nan)
        needed_check = list(self._core_required_cols)
        if self.feature_set in {"macro", "full_quant"}:
            needed_check.extend(["macro_high_impact_today", "macro_days_to_next_high", "macro_days_since_high"])
        if not all(col in self.df.columns for col in needed_check):
            self.generate_features()
        if "target" not in self.df.columns or self._raw_target_ref_ts is None:
            self.generate_target(horizon=self.prediction_horizon_bars)
        self.df = self.df.replace([np.inf, -np.inf], np.nan)
        observable_mask = self.df[needed_check + ["Close"]].notna().all(axis=1).to_numpy()
        self._observable_df = self.df.iloc[np.flatnonzero(observable_mask)].copy()
        required_cols = list(needed_check) + ["target", "Close", "forward_return"]
        mask = (
            self.df[required_cols].notna().all(axis=1).to_numpy()
            & self._raw_target_ref_ts.notna().to_numpy()
        )
        orig_pos = np.flatnonzero(mask)
        self.clean_df = self.df.iloc[orig_pos].copy()
        self.clean_df["target"] = self.clean_df["target"].astype(int)
        self.target_ref_ts = self._raw_target_ref_ts.iloc[orig_pos].copy()
        self._clean_row_orig_positions = orig_pos
        self._schedule_orig_positions = self._compute_structural_schedule_positions(self._last_horizon)
        self._schedule_index = self.df.index[self._schedule_orig_positions]
        self._clean_schedule_positions = self._schedule_index.get_indexer(self.clean_df.index)
        supervised_positions = self._observable_df.index.get_indexer(self.clean_df.index)
        self._has_label_gaps = bool((np.diff(supervised_positions) > 1).any())

        if self._macro_state is not None:
            raw_ev = self._macro_state["aligned_events"]
            raw_ed = self._macro_state["exchange_dates"]
            pre_evs = list(self._macro_state.get("pre_window_events") or [])
            if len(orig_pos) > 0:
                first_kept = int(orig_pos[0])
                for p_drop in range(first_kept):
                    for ctry, ind, raw_s in raw_ev[p_drop]:
                        pre_evs.append((raw_ed[p_drop], ctry, ind, raw_s))
            self._clean_macro_aligned_events = [raw_ev[int(p)] for p in orig_pos]
            self._clean_exchange_dates = [raw_ed[int(p)] for p in orig_pos]
            self._clean_macro_pre_window_events = pre_evs
        else:
            self._clean_macro_aligned_events = None
            self._clean_exchange_dates = None
            self._clean_macro_pre_window_events = None
        return self.clean_df

    def _fit_transform_state(
        self,
        df_frame: pd.DataFrame,
        train_positions: Sequence[int] | np.ndarray,
        *,
        macro_events: Sequence[Sequence[tuple[str, str, float]]] | None = None,
        exchange_dates: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Fits ALL preprocessing transforms strictly on ``train_positions`` ONLY."""
        pos = np.asarray([int(i) for i in train_positions], dtype="int64")
        eff_fs = self.requested_feature_set
        fb_reason: str | None = None
        fund_state: dict[str, Any] | None = None
        macro_scale_state: dict[str, Any] | None = None
        eligibility = None

        if self.requested_feature_set == "full_quant":
            eligible, reason = evaluate_fundamental_eligibility(
                df_frame,
                pos,
                self._fund_meta or {},
                non_equity_fallback=self.non_equity_fallback,
            )
            cutoff = _to_utc_ts(df_frame.iloc[pos].index.max())
            known_periods = [p for p in (self._fund_meta or {}).get("period_history", []) if pd.Timestamp(p["available_ts"]) < cutoff]
            eligibility = {
                "eligible": eligible, "reason": reason, "training_cutoff": cutoff.isoformat(),
                "period": known_periods[-1] if known_periods else None,
                "statement_currency": self.statement_currency, "trading_currency": self.trading_currency,
            }
            if not eligible:
                fb_reason = reason
                if self.non_equity_fallback == "error":
                    raise ValueError(f"full_quant ineligible on training fold: {reason}")
                if self.non_equity_fallback == "macro":
                    eff_fs = "macro"
                else:
                    # fixed_width_imputed: keep 24F, fill all-NaN fundamental columns with 0.0
                    eff_fs = "full_quant"
                    fund_state = fit_fundamental_transforms(
                        df_frame, pos, fallback_fill_zero=True
                    )
            else:
                fund_state = fit_fundamental_transforms(df_frame, pos, fallback_fill_zero=False)

        if eff_fs in {"macro", "full_quant"} and macro_events is not None:
            macro_scale_state = fit_macro_surprise_scales(macro_events, pos)

        eff_cols = feature_names_for_set(eff_fs, include_missing_flags=self.include_missing_flags)
        base_state: dict[str, Any] = {
            "schema_version": FEATURE_SCHEMA_VERSION,
            "transform_version": self.transform_version,
            "requested_feature_set": self.requested_feature_set,
            "effective_feature_set": eff_fs,
            "feature_fallback_reason": fb_reason,
            "include_missing_flags": self.include_missing_flags,
            "non_equity_fallback": self.non_equity_fallback,
            "split_policy": self.split_policy,
            "lookback_mode": self.lookback_mode,
            "prediction_horizon_bars": int(getattr(self, "_last_horizon", self.prediction_horizon_bars)),
            "fundamental_lag_days": int(self.fundamental_lag_days),
            "feature_names": list(eff_cols),
            "macro_scale_state": macro_scale_state,
            "fund_transform_state": fund_state,
            "fundamental_eligibility": eligibility,
            "mean_": None,
            "std_": None,
        }

        train_mat = self._extract_transformed_matrix(
            df_frame,
            pos,
            base_state,
            macro_events=macro_events,
            exchange_dates=exchange_dates,
            full_df_for_ewm=df_frame,
        )
        mean_ = np.mean(train_mat, axis=0)
        std_ = np.std(train_mat, axis=0)
        std_[std_ == 0] = 1e-10
        base_state["mean_"] = mean_
        base_state["std_"] = std_
        return base_state

    def _extract_transformed_matrix(
        self,
        df_frame: pd.DataFrame,
        indices: Sequence[int] | np.ndarray,
        state: dict[str, Any],
        *,
        macro_events: Sequence[Sequence[tuple[str, str, float]]] | None = None,
        exchange_dates: Sequence[str] | None = None,
        full_df_for_ewm: pd.DataFrame | None = None,
        pre_window_events: Sequence[tuple[str, str, str, float]] | None = None,
    ) -> np.ndarray:
        """Constructs the un-Z-scored numeric matrix using frozen Train-only macro/fund transforms."""
        idx_list = [int(i) for i in indices]
        work = df_frame.iloc[idx_list].copy()
        eff_fs = state["effective_feature_set"]

        if eff_fs in {"macro", "full_quant"} and macro_events is not None and state.get("macro_scale_state") is not None:
            # Label availability never removes an observable macro event from causal history.
            if (df_frame is self.clean_df or df_frame is self._observable_df) and self._macro_state is not None:
                events = self._macro_state["aligned_events"]
                dates = self._macro_state["exchange_dates"]
                positions = self.df.index.get_indexer(work.index)
                pre = self._macro_state.get("pre_window_events")
            else:
                events, dates, positions = macro_events, exchange_dates, idx_list
                pre = pre_window_events if pre_window_events is not None else getattr(self, "_clean_macro_pre_window_events", None)
            ewm = transform_macro_surprise_ewm(
                events, state["macro_scale_state"], indices=range(max(positions) + 1) if len(positions) else [],
                exchange_dates=dates, pre_window_events=pre, calendar_id=self.calendar_id,
                transform_version=state["transform_version"],
                release_events=self._macro_state["release_events"] if self._macro_state is not None else None,
                decision_cutoffs=self._macro_state["decision_cutoffs"] if self._macro_state is not None else None,
            )
            work["macro_surprise_ewm"] = ewm[positions]

        if eff_fs == "full_quant" and state.get("fund_transform_state") is not None:
            f_clean = apply_fundamental_transforms(
                df_frame, state["fund_transform_state"], indices=idx_list
            )
            for col in FUNDAMENTAL_FEATURE_COLS:
                work[col] = f_clean[col].to_numpy(dtype="float64")

        cols = state["feature_names"]
        for c in cols:
            if c not in work.columns:
                work[c] = 0.0
        arr = work[cols].to_numpy(dtype="float64", copy=True)
        arr[~np.isfinite(arr)] = 0.0
        return arr

    def _apply_transform_state(
        self,
        df_frame: pd.DataFrame,
        indices: Sequence[int] | np.ndarray,
        state: dict[str, Any],
        *,
        macro_events: Sequence[Sequence[tuple[str, str, float]]] | None = None,
        exchange_dates: Sequence[str] | None = None,
        pre_window_events: Sequence[tuple[str, str, str, float]] | None = None,
    ) -> tuple[np.ndarray, pd.DataFrame]:
        idx_list = [int(i) for i in indices]
        raw_mat = self._extract_transformed_matrix(
            df_frame,
            idx_list,
            state,
            macro_events=macro_events,
            exchange_dates=exchange_dates,
            pre_window_events=pre_window_events,
        )
        mean_ = np.asarray(state["mean_"], dtype="float64")
        std_ = np.asarray(state["std_"], dtype="float64")
        scaled = (raw_mat - mean_) / std_
        if df_frame is self.clean_df and self._has_label_gaps:
            history_raw = self._extract_transformed_matrix(
                self._observable_df, range(len(self._observable_df)), state,
                macro_events=self._clean_macro_aligned_events, exchange_dates=self._clean_exchange_dates,
            )
            scaled = scaled.view(_ObservableFeatures)
            scaled.history = (history_raw - mean_) / std_
            scaled.positions = self._observable_df.index.get_indexer(df_frame.iloc[idx_list].index)

        out_df = df_frame.iloc[idx_list].copy()
        for j, col in enumerate(state["feature_names"]):
            out_df[col] = raw_mat[:, j]
        return scaled, out_df

    def _sync_state_attrs(self, state: dict[str, Any]) -> None:
        self.fitted_transform_state = state
        self.effective_feature_set = state["effective_feature_set"]
        self.feature_fallback_reason = state["feature_fallback_reason"]
        self.feature_names = list(state["feature_names"])
        self.mean_ = state["mean_"].copy()
        self.std_ = state["std_"].copy()

    def _purge_positions_before_boundary(
        self,
        df_frame: pd.DataFrame,
        cand_positions: Sequence[int],
        boundary_ts: pd.Timestamp,
        boundary_sched_pos: int,
        clean_sched_pos: np.ndarray,
        *,
        min_bar_purge: int = 0,
    ) -> tuple[list[int], int]:
        """Returns indices in ``cand_positions`` strictly purged before ``(boundary_ts, boundary_sched_pos)``."""
        if self.target_ref_ts is not None and df_frame is self.clean_df and len(self.target_ref_ts) == len(df_frame):
            ref_col = self.target_ref_ts
        elif self.target_ref_ts is not None:
            ref_col = self.target_ref_ts.reindex(df_frame.index)
        elif "target_ref_ts" in df_frame.columns:
            ref_col = df_frame["target_ref_ts"]
        else:
            ref_col = None
        use_bar_purge = self.lookback_mode == "bar_native" or min_bar_purge > 0
        bar_limit = boundary_sched_pos - max(0, int(min_bar_purge))

        kept: list[int] = []
        for i in cand_positions:
            if use_bar_purge and int(clean_sched_pos[i]) >= bar_limit:
                continue
            if ref_col is not None:
                rt = ref_col.iloc[i]
                if pd.isna(rt) or _to_utc_ts(rt) >= boundary_ts:
                    continue
            kept.append(int(i))
        return kept, len(cand_positions) - len(kept)

    def _purge_prefix_before(
        self,
        df_frame: pd.DataFrame,
        candidate_start: int,
        candidate_end: int,
        next_eval_start: int,
        *,
        min_bar_purge: int = 0,
    ) -> tuple[list[int], int]:
        """Returns indices in [candidate_start, candidate_end) strictly purged before ``df_frame.index[next_eval_start]``."""
        if next_eval_start >= len(df_frame):
            return list(range(candidate_start, candidate_end)), 0
        return self._purge_positions_before_boundary(
            df_frame,
            list(range(candidate_start, candidate_end)),
            _to_utc_ts(df_frame.index[next_eval_start]),
            next_eval_start,
            np.arange(len(df_frame), dtype="int64"),
            min_bar_purge=min_bar_purge,
        )

    @staticmethod
    def _fit_transform_arrays(train_raw, *other_raws):
        """Fits Z-score parameters strictly on train_raw and transforms all splits."""
        mean_ = np.mean(train_raw, axis=0)
        std_ = np.std(train_raw, axis=0)
        std_[std_ == 0] = 1e-10
        scaled = [(arr - mean_) / std_ for arr in (train_raw, *other_raws)]
        return mean_, std_, scaled

    @staticmethod
    def create_sequences(features_2d, targets_1d=None, seq_len=20, prev_features_2d=None):
        """Converts 2D tabular features (N, F) into 3D sequence tensors (num_windows, seq_len, F)."""
        if not isinstance(seq_len, int) or isinstance(seq_len, bool) or seq_len < 1:
            raise ValueError(f"seq_len must be a positive integer >= 1, got {seq_len}")

        if isinstance(features_2d, _ObservableFeatures) and features_2d.history is not None:
            if targets_1d is not None and len(targets_1d) != len(features_2d):
                raise ValueError("features_2d and targets_1d length mismatch")
            if prev_features_2d is not None:
                context = np.asarray(prev_features_2d, dtype=float)
                if context.ndim != 2 or context.shape[1] != features_2d.shape[1] or len(context) < seq_len - 1:
                    raise ValueError("Insufficient or mismatched prior feature context")
            selected = np.arange(len(features_2d)) if prev_features_2d is not None else np.arange(seq_len - 1, len(features_2d))
            positions = features_2d.positions[selected]
            if len(positions) == 0:
                raise ValueError("Insufficient observable feature history for sequences")
            windows = []
            for i in positions:
                window = features_2d.history[max(0, i-seq_len+1):i+1]
                if len(window) < seq_len:
                    # At the observable boundary, left padding can use only the first known row.
                    window = np.vstack([np.repeat(features_2d.history[:1], seq_len-len(window), axis=0), window])
                windows.append(window)
            windows = np.stack(windows)
            return (windows, np.asarray(targets_1d)[selected]) if targets_1d is not None else windows

        if isinstance(features_2d, (pd.DataFrame, pd.Series)):
            features_2d = features_2d.values
        if prev_features_2d is not None and isinstance(prev_features_2d, (pd.DataFrame, pd.Series)):
            prev_features_2d = prev_features_2d.values
        if targets_1d is not None and isinstance(targets_1d, (pd.DataFrame, pd.Series)):
            targets_1d = targets_1d.values

        features_2d = np.asarray(features_2d, dtype=float)
        if features_2d.ndim != 2:
            raise ValueError(f"features_2d must be a 2D array, got ndim={features_2d.ndim}")

        N, F = features_2d.shape
        if targets_1d is not None:
            targets_1d = np.asarray(targets_1d)
            if len(targets_1d) != N:
                raise ValueError(f"features_2d length ({N}) and targets_1d length ({len(targets_1d)}) mismatch")

        if prev_features_2d is not None:
            prev_features_2d = np.asarray(prev_features_2d, dtype=float)
            if prev_features_2d.ndim != 2 or prev_features_2d.shape[1] != F:
                raise ValueError(f"prev_features_2d shape mismatch: expected (_, {F}), got {prev_features_2d.shape}")
            if len(prev_features_2d) < seq_len - 1:
                raise ValueError(f"prev_features_2d must have at least {seq_len - 1} rows, got {len(prev_features_2d)}")
            context = prev_features_2d[-(seq_len - 1):] if seq_len > 1 else np.empty((0, F))
            full_features = np.vstack([context, features_2d])
            trim_target = False
        else:
            full_features = features_2d
            trim_target = True

        N_full = len(full_features)
        num_seqs = N_full - seq_len + 1
        if num_seqs <= 0:
            raise ValueError(f"Not enough rows ({N_full}) to create sequences of length {seq_len}")

        shape = (num_seqs, seq_len, F)
        strides = (full_features.strides[0], full_features.strides[0], full_features.strides[1])
        X_seq = np.lib.stride_tricks.as_strided(full_features, shape=shape, strides=strides).copy()

        if targets_1d is not None:
            y_seq = targets_1d[seq_len - 1:] if trim_target else targets_1d
            return X_seq, y_seq
        return X_seq

    def get_prior_scaled_context(
        self,
        partition_start_pos: int,
        seq_len: int,
        transform_state: dict[str, Any] | None = None,
    ) -> np.ndarray:
        """Returns the TRUE immediately preceding ``seq_len - 1`` scaled feature rows (including purged rows, zero targets)."""
        if self.clean_df is None:
            raise RuntimeError("Pipeline.clean_df is not initialized.")
        state = transform_state or self.fitted_transform_state
        if state is None:
            raise RuntimeError("Transform state not fitted yet.")
        need = max(0, int(seq_len) - 1)
        if need == 0:
            return np.empty((0, len(state["feature_names"])), dtype="float64")
        if int(partition_start_pos) == len(self.clean_df):
            boundary = self._observable_df.index.get_loc(self.clean_df.index[-1]) + 1
        else:
            boundary = self._observable_df.index.get_loc(self.clean_df.index[int(partition_start_pos)])
        idx_list = list(range(max(0, boundary - need), boundary))
        if not idx_list:
            return np.empty((0, len(state["feature_names"])), dtype="float64")
        ctx_scaled, _ = self._apply_transform_state(
            self._observable_df, idx_list, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        return ctx_scaled

    def get_partition_prior_context(self, split_name: str, seq_len: int) -> np.ndarray | None:
        """Returns true contiguous prior context up to the start of ``val``, ``tune``, or ``test``."""
        if split_name not in self._partition_positions:
            return None
        start_pos, _ = self._partition_positions[split_name]
        if self._observable_df.index.get_loc(self.clean_df.index[start_pos]) < max(0, int(seq_len) - 1):
            return None
        return self.get_prior_scaled_context(start_pos, seq_len)

    def _effective_policy(self, override: str | None) -> str:
        p = self.split_policy if override is None else str(override).strip().lower()
        if p not in SUPPORTED_SPLIT_POLICIES:
            raise ValueError(f"Unsupported split_policy={override!r}")
        return p

    def train_test_split_scale(self, train_ratio=0.8, *, split_policy: str | None = None, purge_gap: int | None = None):
        """Chronological train/test split (purged_v2 default purges overlapping boundary rows)."""
        if self.clean_df is None:
            self.clean_and_prepare()

        policy = self._effective_policy(split_policy)
        sched_idx, clean_sched_pos = self._active_schedule()
        n_sched = len(sched_idx)
        split_idx = int(n_sched * train_ratio)

        if policy == "legacy_v1":
            tr_idx = self._slice_clean_by_schedule(clean_sched_pos, 0, split_idx)
            te_idx = self._slice_clean_by_schedule(clean_sched_pos, split_idx, n_sched)
            purged_cnt = 0
            if len(tr_idx) < 1 or len(te_idx) < 1:
                raise ValueError(
                    f"Insufficient rows ({len(self.clean_df)}) for legacy_v1 train/test split (train={len(tr_idx)}, test={len(te_idx)})."
                )
        else:
            if purge_gap is not None:
                bar_gap = max(0, int(purge_gap))
            else:
                bar_gap = self._last_horizon if self.lookback_mode == "bar_native" else 0
            tr_cand = self._slice_clean_by_schedule(clean_sched_pos, 0, split_idx)
            if split_idx < n_sched:
                tr_idx, purged_cnt = self._purge_positions_before_boundary(
                    self.clean_df, tr_cand, _to_utc_ts(sched_idx[split_idx]), split_idx, clean_sched_pos, min_bar_purge=bar_gap
                )
            else:
                tr_idx, purged_cnt = tr_cand, 0
            te_idx = self._slice_clean_by_schedule(clean_sched_pos, split_idx, n_sched)
            if len(tr_idx) < 5 or len(te_idx) < 1:
                raise ValueError(
                    f"Insufficient rows ({len(self.clean_df)}) after purged_v2 train->test purge (train={len(tr_idx)}, test={len(te_idx)})."
                )

        state = self._fit_transform_state(
            self.clean_df,
            tr_idx,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        self._sync_state_attrs(state)

        X_train_scaled, self.train_df = self._apply_transform_state(
            self.clean_df, tr_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        X_test_scaled, self.test_df = self._apply_transform_state(
            self.clean_df, te_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        self.val_df = None
        self.tune_df = None
        self._partition_positions = {"train": (tr_idx[0], tr_idx[-1] + 1), "test": (te_idx[0], te_idx[-1] + 1)}
        self.split_diagnostics = {
            "split_policy": policy,
            "lookback_mode": self.lookback_mode,
            "prediction_horizon_bars": self._last_horizon,
            "train_rows": len(tr_idx),
            "test_rows": len(te_idx),
            "purged_train_to_test": purged_cnt,
            "total_purged_rows": purged_cnt,
            "test_start_ts": str(sched_idx[split_idx]) if split_idx < n_sched else None,
        }

        y_train = self.train_df["target"].values.reshape(-1, 1)
        y_test = self.test_df["target"].values.reshape(-1, 1)
        return X_train_scaled, X_test_scaled, y_train, y_test

    def train_val_test_split_scale(
        self,
        train_ratio=0.65,
        val_ratio=0.15,
        *,
        split_policy: str | None = None,
        purge_gap: int | None = None,
    ):
        """Chronological 3-way Train/Val/Test split (purged_v2 default purges both boundaries)."""
        if not (train_ratio > 0 and val_ratio > 0 and (train_ratio + val_ratio) < 1.0):
            raise ValueError(
                f"Invalid split ratios: train_ratio={train_ratio}, val_ratio={val_ratio}. "
                "train_ratio and val_ratio must be positive, and their sum must be strictly less than 1.0."
            )

        if self.clean_df is None:
            self.clean_and_prepare()

        policy = self._effective_policy(split_policy)
        sched_idx, clean_sched_pos = self._active_schedule()
        n_sched = len(sched_idx)
        train_end = int(n_sched * train_ratio)
        val_end = train_end + int(n_sched * val_ratio)

        if policy == "legacy_v1":
            tr_idx = self._slice_clean_by_schedule(clean_sched_pos, 0, train_end)
            va_idx = self._slice_clean_by_schedule(clean_sched_pos, train_end, val_end)
            te_idx = self._slice_clean_by_schedule(clean_sched_pos, val_end, n_sched)
            p_tv = 0
            p_vt = 0
            if min(len(tr_idx), len(va_idx), len(te_idx)) < 1:
                raise ValueError(
                    f"Insufficient rows ({len(self.clean_df)}) for legacy_v1 3-way split (train={len(tr_idx)}, val={len(va_idx)}, test={len(te_idx)})."
                )
        else:
            if purge_gap is not None:
                bar_gap = max(0, int(purge_gap))
            else:
                bar_gap = self._last_horizon if self.lookback_mode == "bar_native" else 0
            tr_cand = self._slice_clean_by_schedule(clean_sched_pos, 0, train_end)
            va_cand = self._slice_clean_by_schedule(clean_sched_pos, train_end, val_end)
            te_idx = self._slice_clean_by_schedule(clean_sched_pos, val_end, n_sched)
            if train_end < n_sched:
                tr_idx, p_tv = self._purge_positions_before_boundary(
                    self.clean_df, tr_cand, _to_utc_ts(sched_idx[train_end]), train_end, clean_sched_pos, min_bar_purge=bar_gap
                )
            else:
                tr_idx, p_tv = tr_cand, 0
            if val_end < n_sched:
                va_idx, p_vt = self._purge_positions_before_boundary(
                    self.clean_df, va_cand, _to_utc_ts(sched_idx[val_end]), val_end, clean_sched_pos, min_bar_purge=bar_gap
                )
            else:
                va_idx, p_vt = va_cand, 0
            if min(len(tr_idx), len(va_idx), len(te_idx)) < 1:
                raise ValueError(
                    f"Insufficient rows ({len(self.clean_df)}) after purged_v2 3-way purge (train={len(tr_idx)}, val={len(va_idx)}, test={len(te_idx)})."
                )

        state = self._fit_transform_state(
            self.clean_df,
            tr_idx,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        self._sync_state_attrs(state)

        X_train_scaled, self.train_df = self._apply_transform_state(
            self.clean_df, tr_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        X_val_scaled, self.val_df = self._apply_transform_state(
            self.clean_df, va_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        X_test_scaled, self.test_df = self._apply_transform_state(
            self.clean_df, te_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        self.tune_df = None
        self._partition_positions = {
            "train": (tr_idx[0], tr_idx[-1] + 1),
            "val": (va_idx[0], va_idx[-1] + 1),
            "test": (te_idx[0], te_idx[-1] + 1),
        }
        self.split_diagnostics = {
            "split_policy": policy,
            "lookback_mode": self.lookback_mode,
            "prediction_horizon_bars": self._last_horizon,
            "train_rows": len(tr_idx),
            "val_rows": len(va_idx),
            "test_rows": len(te_idx),
            "purged_train_to_val": p_tv,
            "purged_val_to_test": p_vt,
            "total_purged_rows": p_tv + p_vt,
            "val_start_ts": str(sched_idx[train_end]) if train_end < n_sched else None,
            "test_start_ts": str(sched_idx[val_end]) if val_end < n_sched else None,
        }

        return (
            X_train_scaled,
            X_val_scaled,
            X_test_scaled,
            self.train_df["target"].values.reshape(-1, 1),
            self.val_df["target"].values.reshape(-1, 1),
            self.test_df["target"].values.reshape(-1, 1),
        )

    def train_val_tune_test_split_scale(
        self,
        train_ratio=0.55,
        val_ratio=0.12,
        tune_ratio=0.13,
        purge_gap: int | None = None,
        *,
        split_policy: str | None = None,
    ):
        """Chronological 4-way split (Train / Early-Stop Val / Tune / Sealed Test).

        - ``purged_v2`` (default): purges ALL 3 boundaries (Train->Val, Val->Tune, Tune->Test)
          by ``target_ref_ts < first_eval_bar_ts`` (and ``>= horizon`` bars on ``bar_native``),
          yielding 15 excluded bars across 3 boundaries at ``H=5``.
        - ``legacy_v1`` (opt-in): reproduces pre-migration single embargo before Test (5 excluded bars).
        """
        if not (train_ratio > 0 and val_ratio > 0 and tune_ratio > 0 and (train_ratio + val_ratio + tune_ratio) < 1.0):
            raise ValueError("train_ratio, val_ratio, and tune_ratio must be positive and sum to < 1.0.")

        if self.clean_df is None:
            self.clean_and_prepare()

        policy = self._effective_policy(split_policy)
        sched_idx, clean_sched_pos = self._active_schedule()
        n_sched = len(sched_idx)
        train_end = int(n_sched * train_ratio)
        val_end = train_end + int(n_sched * val_ratio)
        tune_end = val_end + int(n_sched * tune_ratio)

        if policy == "legacy_v1":
            eff_gap = 5 if purge_gap is None else int(purge_gap)
            if eff_gap < 0:
                raise ValueError("purge_gap must be >= 0.")
            test_start = tune_end + eff_gap
            tr_idx = self._slice_clean_by_schedule(clean_sched_pos, 0, train_end)
            va_idx = self._slice_clean_by_schedule(clean_sched_pos, train_end, val_end)
            tu_idx = self._slice_clean_by_schedule(clean_sched_pos, val_end, tune_end)
            te_idx = self._slice_clean_by_schedule(clean_sched_pos, test_start, n_sched)
            if min(len(tr_idx), len(va_idx), len(tu_idx), len(te_idx)) < 10:
                raise ValueError(
                    f"Insufficient rows ({len(self.clean_df)}) for 4-way HPO split with purge_gap={eff_gap}. Widen the date range."
                )
            p_tv, p_vt, p_tt = 0, 0, eff_gap
            val_start_s, tune_start_s, test_start_s = train_end, val_end, test_start
        else:
            if purge_gap is not None:
                eff_gap = int(purge_gap)
                if eff_gap < 0:
                    raise ValueError("purge_gap must be >= 0.")
                bar_gap = eff_gap
            else:
                eff_gap = self._last_horizon
                bar_gap = eff_gap if self.lookback_mode == "bar_native" else 0
            val_start_s, tune_start_s, test_start_s = train_end, val_end, tune_end
            tr_cand = self._slice_clean_by_schedule(clean_sched_pos, 0, train_end)
            va_cand = self._slice_clean_by_schedule(clean_sched_pos, train_end, val_end)
            tu_cand = self._slice_clean_by_schedule(clean_sched_pos, val_end, tune_end)
            if val_start_s < n_sched:
                tr_idx, p_tv = self._purge_positions_before_boundary(
                    self.clean_df, tr_cand, _to_utc_ts(sched_idx[val_start_s]), val_start_s, clean_sched_pos, min_bar_purge=bar_gap
                )
            else:
                tr_idx, p_tv = tr_cand, 0
            if tune_start_s < n_sched:
                va_idx, p_vt = self._purge_positions_before_boundary(
                    self.clean_df, va_cand, _to_utc_ts(sched_idx[tune_start_s]), tune_start_s, clean_sched_pos, min_bar_purge=bar_gap
                )
            else:
                va_idx, p_vt = va_cand, 0
            if test_start_s < n_sched:
                tu_idx, p_tt = self._purge_positions_before_boundary(
                    self.clean_df, tu_cand, _to_utc_ts(sched_idx[test_start_s]), test_start_s, clean_sched_pos, min_bar_purge=bar_gap
                )
            else:
                tu_idx, p_tt = tu_cand, 0
            te_idx = self._slice_clean_by_schedule(clean_sched_pos, test_start_s, n_sched)
            if min(len(tr_idx), len(va_idx), len(tu_idx), len(te_idx)) < 10:
                raise ValueError(
                    f"Insufficient rows ({len(self.clean_df)}) for purged_v2 4-way HPO split "
                    f"(train={len(tr_idx)}, val={len(va_idx)}, tune={len(tu_idx)}, test={len(te_idx)})."
                )

        state = self._fit_transform_state(
            self.clean_df,
            tr_idx,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        self._sync_state_attrs(state)

        X_tr_s, self.train_df = self._apply_transform_state(
            self.clean_df, tr_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        X_val_s, self.val_df = self._apply_transform_state(
            self.clean_df, va_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        X_tune_s, self.tune_df = self._apply_transform_state(
            self.clean_df, tu_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )
        X_te_s, self.test_df = self._apply_transform_state(
            self.clean_df, te_idx, state,
            macro_events=self._clean_macro_aligned_events,
            exchange_dates=self._clean_exchange_dates,
        )

        self._partition_positions = {
            "train": (tr_idx[0], tr_idx[-1] + 1),
            "val": (va_idx[0], va_idx[-1] + 1),
            "tune": (tu_idx[0], tu_idx[-1] + 1),
            "test": (te_idx[0], te_idx[-1] + 1),
        }
        self.split_diagnostics = {
            "split_policy": policy,
            "lookback_mode": self.lookback_mode,
            "prediction_horizon_bars": self._last_horizon,
            "train_rows": len(tr_idx),
            "val_rows": len(va_idx),
            "tune_rows": len(tu_idx),
            "test_rows": len(te_idx),
            "purged_train_to_val": p_tv,
            "purged_val_to_tune": p_vt,
            "purged_tune_to_test": p_tt,
            "total_purged_rows": p_tv + p_vt + p_tt,
            "val_start_ts": str(sched_idx[val_start_s]) if val_start_s < n_sched else None,
            "tune_start_ts": str(sched_idx[tune_start_s]) if tune_start_s < n_sched else None,
            "test_start_ts": str(sched_idx[test_start_s]) if test_start_s < n_sched else None,
        }

        return (
            X_tr_s,
            X_val_s,
            X_tune_s,
            X_te_s,
            self.train_df["target"].values.reshape(-1, 1),
            self.val_df["target"].values.reshape(-1, 1),
            self.tune_df["target"].values.reshape(-1, 1),
            self.test_df["target"].values.reshape(-1, 1),
        )

    def compute_walk_forward_fold_schedule(
        self,
        n_folds=4,
        mode="expanding",
        min_train_ratio=0.45,
        purge_gap: int | None = None,
        val_ratio=0.0,
        *,
        split_policy: str | None = None,
    ) -> list[dict[str, Any]]:
        """Computes exact chronological walk-forward fold indices and purge counts without fitting transforms."""
        if not (2 <= n_folds <= 10):
            raise ValueError("n_folds must be between 2 and 10.")
        mode_norm = str(mode).lower()
        if mode_norm not in {"expanding", "rolling"}:
            raise ValueError(f"Unsupported CV mode '{mode}'. Use 'expanding' or 'rolling'.")
        if not (0.0 <= val_ratio < 0.5):
            raise ValueError("val_ratio must be in [0.0, 0.5).")

        if self.clean_df is None:
            self.clean_and_prepare()

        policy = self._effective_policy(split_policy)
        eff_gap = (5 if policy == "legacy_v1" else self._last_horizon) if purge_gap is None else int(purge_gap)
        if eff_gap < 0:
            raise ValueError("purge_gap must be >= 0.")

        sched_idx, clean_sched_pos = self._active_schedule()
        n_sched = len(sched_idx)
        min_train_end = int(n_sched * min_train_ratio)
        fold_size = (n_sched - min_train_end) // n_folds
        if fold_size < 10:
            raise ValueError(
                f"Insufficient rows ({n_sched}) for {n_folds} walk-forward folds. Reduce folds or widen date range."
            )

        rolling_width = max(15, min_train_end - eff_gap)
        bar_gap = eff_gap if (purge_gap is not None or self.lookback_mode == "bar_native") else 0
        schedule: list[dict[str, Any]] = []

        for k in range(n_folds):
            test_start_s = min_train_end + k * fold_size
            test_end_s = n_sched if k == n_folds - 1 else test_start_s + fold_size
            raw_train_start_s = 0 if mode_norm == "expanding" else max(0, (test_start_s - eff_gap) - rolling_width)
            te_idx = self._slice_clean_by_schedule(clean_sched_pos, test_start_s, test_end_s)

            if policy == "legacy_v1":
                raw_train_end_s = test_start_s - eff_gap
                train_span = raw_train_end_s - raw_train_start_s
                if train_span < 15 or len(te_idx) < 10:
                    raise ValueError(
                        f"Fold {k + 1} has insufficient rows (train={train_span}, test={len(te_idx)})."
                    )
                if val_ratio > 0 and train_span >= 25:
                    val_len = max(10, int(train_span * val_ratio))
                    train_end_s = raw_train_end_s - val_len
                    tr_idx = self._slice_clean_by_schedule(clean_sched_pos, raw_train_start_s, train_end_s)
                    va_idx = self._slice_clean_by_schedule(clean_sched_pos, train_end_s, raw_train_end_s)
                    if len(tr_idx) < 15 or len(va_idx) < 1:
                        raise ValueError(f"Fold {k + 1} training window too small after carving validation split.")
                else:
                    tr_idx = self._slice_clean_by_schedule(clean_sched_pos, raw_train_start_s, raw_train_end_s)
                    if len(tr_idx) < 15:
                        raise ValueError(f"Fold {k + 1} has insufficient rows (train={len(tr_idx)}, test={len(te_idx)}).")
                    va_idx = None
                p_tv, p_vt = 0, eff_gap
            else:
                # purged_v2: purge strictly by (target_ref_ts, structural schedule boundary) across every boundary!
                span_before_test = test_start_s - raw_train_start_s
                test_boundary_ts = _to_utc_ts(sched_idx[test_start_s])
                if val_ratio > 0 and span_before_test >= 30:
                    val_len = max(10, int(span_before_test * val_ratio))
                    val_start_s = test_start_s - val_len
                    tr_cand = self._slice_clean_by_schedule(clean_sched_pos, raw_train_start_s, val_start_s)
                    va_cand = self._slice_clean_by_schedule(clean_sched_pos, val_start_s, test_start_s)
                    tr_idx, p_tv = self._purge_positions_before_boundary(
                        self.clean_df, tr_cand, _to_utc_ts(sched_idx[val_start_s]), val_start_s, clean_sched_pos, min_bar_purge=bar_gap
                    )
                    va_idx, p_vt = self._purge_positions_before_boundary(
                        self.clean_df, va_cand, test_boundary_ts, test_start_s, clean_sched_pos, min_bar_purge=bar_gap
                    )
                    if len(tr_idx) < 15 or len(va_idx) < 5 or len(te_idx) < 10:
                        raise ValueError(
                            f"Fold {k + 1} has insufficient rows after purged_v2 purge "
                            f"(train={len(tr_idx)}, val={len(va_idx)}, test={len(te_idx)})."
                        )
                else:
                    tr_cand = self._slice_clean_by_schedule(clean_sched_pos, raw_train_start_s, test_start_s)
                    tr_idx, p_vt = self._purge_positions_before_boundary(
                        self.clean_df, tr_cand, test_boundary_ts, test_start_s, clean_sched_pos, min_bar_purge=bar_gap
                    )
                    va_idx = None
                    p_tv = 0
                    if len(tr_idx) < 15 or len(te_idx) < 10:
                        raise ValueError(
                            f"Fold {k + 1} has insufficient rows after purged_v2 purge "
                            f"(train={len(tr_idx)}, test={len(te_idx)})."
                        )

            schedule.append({
                "fold": k + 1,
                "tr_idx": tr_idx,
                "va_idx": va_idx,
                "te_idx": te_idx,
                "is_bars": int(len(tr_idx)),
                "val_bars": int(len(va_idx)) if va_idx is not None else 0,
                "oos_bars": int(len(te_idx)),
                "purged_train_to_val": int(p_tv),
                "purged_val_to_test": int(p_vt),
                "eff_gap": int(eff_gap),
                "policy": policy,
            })

        return schedule

    def generate_walk_forward_splits(
        self,
        n_folds=4,
        mode="expanding",
        min_train_ratio=0.45,
        purge_gap: int | None = None,
        val_ratio=0.0,
        *,
        split_policy: str | None = None,
    ):
        """Generates leak-free chronological walk-forward CV folds ('expanding' or 'rolling')."""
        schedule = self.compute_walk_forward_fold_schedule(
            n_folds=n_folds,
            mode=mode,
            min_train_ratio=min_train_ratio,
            purge_gap=purge_gap,
            val_ratio=val_ratio,
            split_policy=split_policy,
        )
        folds = []

        for entry in schedule:
            k = int(entry["fold"]) - 1
            tr_idx = entry["tr_idx"]
            va_idx = entry["va_idx"]
            te_idx = entry["te_idx"]
            p_tv = int(entry["purged_train_to_val"])
            p_vt = int(entry["purged_val_to_test"])
            eff_gap = int(entry["eff_gap"])
            policy = entry["policy"]

            train_start_pos = int(tr_idx[0])
            val_start_pos = int(va_idx[0]) if va_idx is not None else None
            test_start_pos = int(te_idx[0])
            fold_state = self._fit_transform_state(
                self.clean_df,
                tr_idx,
                macro_events=self._clean_macro_aligned_events,
                exchange_dates=self._clean_exchange_dates,
            )
            X_tr_s, train_df = self._apply_transform_state(
                self.clean_df, tr_idx, fold_state,
                macro_events=self._clean_macro_aligned_events,
                exchange_dates=self._clean_exchange_dates,
            )
            X_te_s, test_df = self._apply_transform_state(
                self.clean_df, te_idx, fold_state,
                macro_events=self._clean_macro_aligned_events,
                exchange_dates=self._clean_exchange_dates,
            )
            if va_idx is not None:
                X_val_s, val_df = self._apply_transform_state(
                    self.clean_df, va_idx, fold_state,
                    macro_events=self._clean_macro_aligned_events,
                    exchange_dates=self._clean_exchange_dates,
                )
                y_val = val_df["target"].values.reshape(-1, 1)
                prior_val_ctx = self.get_prior_scaled_context(val_start_pos, min(val_start_pos + 1, 61), fold_state) if val_start_pos is not None else None
            else:
                X_val_s, val_df, y_val, prior_val_ctx = None, None, None, None

            prior_test_ctx = self.get_prior_scaled_context(test_start_pos, min(test_start_pos + 1, 61), fold_state)

            folds.append({
                "fold": k + 1,
                "X_train": X_tr_s,
                "y_train": train_df["target"].values.reshape(-1, 1),
                "X_val": X_val_s,
                "y_val": y_val,
                "X_test": X_te_s,
                "y_test": test_df["target"].values.reshape(-1, 1),
                "train_df": train_df,
                "val_df": val_df,
                "test_df": test_df,
                "train_target_ref_ts": self.target_ref_ts.iloc[tr_idx].copy() if self.target_ref_ts is not None else None,
                "val_target_ref_ts": (
                    self.target_ref_ts.iloc[va_idx].copy()
                    if (va_idx is not None and self.target_ref_ts is not None)
                    else None
                ),
                "purge_gap": int(eff_gap),
                "purged_train_to_val": int(p_tv),
                "purged_val_to_test": int(p_vt),
                "split_policy": policy,
                "prior_val_context": prior_val_ctx,
                "prior_test_context": prior_test_ctx,
                "transform_state": fold_state,
                "effective_feature_set": fold_state["effective_feature_set"],
                "feature_fallback_reason": fold_state["feature_fallback_reason"],
                "feature_names": list(fold_state["feature_names"]),
                "train_start_pos": train_start_pos,
                "val_start_pos": val_start_pos,
                "test_start_pos": test_start_pos,
                "train_clean_positions": list(tr_idx),
                "val_clean_positions": list(va_idx) if va_idx is not None else None,
                "test_clean_positions": list(te_idx),
            })

        return folds

    def _load_fitted_state(self, supplied: dict[str, Any]) -> dict[str, Any]:
        """Accepts runtime states and JSON manifest summaries through one validated inference boundary."""
        if not isinstance(supplied, dict):
            raise ValueError("Expected one fitted transform state; select a fold before inference")
        state = dict(supplied)
        version = state.get("schema_version", state.get("feature_schema_version"))
        st_tv = state.get("transform_version")
        if version != FEATURE_SCHEMA_VERSION or not isinstance(st_tv, str) or st_tv not in SUPPORTED_TRANSFORM_VERSIONS:
            raise ValueError("Unsupported fitted transform/schema version")
        if "feature_schema_version" in state and state["feature_schema_version"] != version:
            raise ValueError("Conflicting fitted schema versions")
        effective = state.get("effective_feature_set")
        requested = state.get("requested_feature_set")
        if not isinstance(effective, str) or effective not in SUPPORTED_FEATURE_SETS or requested != self.requested_feature_set:
            raise ValueError("Fitted feature set does not match this inference pipeline")
        names = state.get("feature_names")
        if not isinstance(names, list) or any(not isinstance(c, str) for c in names):
            raise ValueError("Invalid fitted feature names")
        flags = state.get("include_missing_flags")
        if "include_missing_flags" not in state:
            flags = names == feature_names_for_set(effective, include_missing_flags=True)
        if type(flags) is not bool or names != feature_names_for_set(effective, include_missing_flags=flags):
            raise ValueError("Invalid fitted feature names/order or missing flags")
        for runtime, saved in (("mean_", "mean"), ("std_", "std")):
            value = state.get(runtime, state.get(saved))
            try:
                arr = np.asarray(value)
                if arr.ndim != 1 or len(arr) != len(names) or arr.dtype.kind not in "iuf" or not np.isfinite(arr).all():
                    raise ValueError("invalid numeric vector")
                if runtime == "std_" and (arr <= 0).any():
                    raise ValueError("nonpositive standard deviation")
                if runtime in state and saved in state and not np.array_equal(arr, np.asarray(state[saved])):
                    raise ValueError("conflicting scaler aliases")
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Invalid fitted {saved}") from exc
            state[runtime] = arr.astype("float64")
        if effective in {"macro", "full_quant"}:
            macro = state.get("macro_scale_state")
            if not isinstance(macro, dict) or not isinstance(macro.get("per_indicator_sigma"), dict):
                raise ValueError("Missing fitted macro scales")
            values = [macro.get("global_sigma"), *macro["per_indicator_sigma"].values()]
            if any(not isinstance(v, (int, float)) or isinstance(v, bool) or not np.isfinite(v) or v <= 0 for v in values):
                raise ValueError("Invalid fitted macro scales")
            count = macro.get("train_surprise_count")
            if type(count) is not int or count < 0:
                raise ValueError("Invalid fitted macro observation count")
        if effective == "full_quant":
            fund = state.get("fund_transform_state")
            try:
                if not isinstance(fund, dict):
                    raise ValueError("missing fundamental transforms")
                for col in FUNDAMENTAL_FEATURE_COLS:
                    bounds = np.asarray(fund["winsor_bounds"][col])
                    median = fund["medians"][col]
                    if (bounds.shape != (2,) or bounds.dtype.kind not in "iuf" or not np.isfinite(bounds).all() or bounds[0] > bounds[1]
                            or isinstance(median, (bool, np.bool_)) or not isinstance(median, (int, float, np.integer, np.floating)) or not np.isfinite(median)):
                        raise ValueError("invalid fundamental bounds/median")
            except (TypeError, ValueError, KeyError) as exc:
                raise ValueError("Invalid fitted fundamental transforms") from exc
        if "non_equity_fallback" in state and (not isinstance(state["non_equity_fallback"], str) or state["non_equity_fallback"] not in {"macro", "fixed_width_imputed", "error"}):
            raise ValueError("Invalid fitted fallback policy")
        state.update(schema_version=version, include_missing_flags=flags)
        return state

    def prepare_inference_features(
        self,
        *,
        fitted_state: dict[str, Any] | None = None,
        df_override: pd.DataFrame | None = None,
    ) -> tuple[np.ndarray, pd.DataFrame, dict[str, Any]]:
        """Target-free inference feature builder through final bar ``T`` (NO ``generate_target()``, NO tail drop).

        Applies the frozen Train-only ``fitted_state`` (never re-fits on inference data) and matches
        training-mode scaled features bit-for-bit on all overlapping timestamps ``<= T - H``.
        """
        state = fitted_state if fitted_state is not None else self.fitted_transform_state
        if state is None:
            raise ValueError(
                "prepare_inference_features requires a fitted_state from a prior training split."
            )

        state = self._load_fitted_state(state)

        work_src = self.raw_data.copy() if df_override is None else df_override.copy()
        if isinstance(work_src.columns, pd.MultiIndex):
            price_cols = {"Open", "High", "Low", "Close", "Adj Close", "Volume"}
            level_0_vals = set(work_src.columns.get_level_values(0))
            ticker_level = 1 if price_cols.intersection(level_0_vals) else 0
            key = self.ticker if self.ticker is not None else work_src.columns.get_level_values(ticker_level)[0]
            work_src = work_src.xs(key, axis=1, level=ticker_level).copy()
        if not work_src.index.is_monotonic_increasing:
            work_src = work_src.sort_index()

        # Compute core OHLCV features ONLY (zero target generation, zero tail drop!)
        feat_df, ex_dates = self._compute_ohlcv_features_on(work_src)

        macro_events = None
        inf_pre_events = None
        if self.feature_set in {"macro", "full_quant"}:
            m_df, m_state = prepare_macro_raw_features(
                pd.DatetimeIndex(feat_df.index),
                self.calendar_df,
                interval=self.interval,
                calendar_id=self.calendar_id,
                session_type=self.session_type,
            )
            for col in m_df.columns:
                feat_df[col] = m_df[col].to_numpy()
            macro_events = m_state["aligned_events"]
            ex_dates = m_state["exchange_dates"]
            inf_pre_events = list(m_state.get("pre_window_events") or [])

        if self.feature_set == "full_quant":
            f_df, _ = _prepare_versioned_fundamentals(
                pd.DatetimeIndex(feat_df.index),
                self.fundamental_series,
                split_adjusted_close=self.split_adjusted_close,
                fundamental_lag_days=self.fundamental_lag_days,
                ticker=self.ticker,
                asset_class=self.asset_class,
                trading_currency=self.trading_currency,
                statement_currency=self.statement_currency,
                strict_currency_match=self.strict_currency_match,
                transform_version=state["transform_version"],
            )
            for col in f_df.columns:
                feat_df[col] = f_df[col].to_numpy()

        feat_df = feat_df.replace([np.inf, -np.inf], np.nan)
        if len(feat_df) == 0:
            raise ValueError("Cannot run inference on empty input data; current bar is unavailable.")
        eff_fs = state["effective_feature_set"]
        needed_check = list(BASIC_FEATURES) if eff_fs == "basic" else list(EXTENDED_FEATURES)
        if eff_fs in {"macro", "full_quant"}:
            needed_check.extend(["macro_high_impact_today", "macro_days_to_next_high", "macro_days_since_high"])
        # Drop ONLY warmup rows (NO target, NO tail drop!)
        valid_pos = np.flatnonzero(feat_df[needed_check + ["Close"]].notna().all(axis=1).to_numpy())
        if len(valid_pos) == 0 or int(valid_pos[-1]) != len(feat_df) - 1:
            final_ts = feat_df.index[-1]
            missing_cols = [c for c in (needed_check + ["Close"]) if pd.isna(feat_df[c].iloc[-1])]
            raise ValueError(
                f"Current-bar inference unavailable at final timestamp {final_ts}: "
                f"missing or non-finite required features {missing_cols}."
            )
        valid_df = feat_df.iloc[valid_pos].copy()
        if macro_events is not None and state.get("macro_scale_state") is not None:
            ewm = transform_macro_surprise_ewm(
                macro_events, state["macro_scale_state"], indices=range(len(feat_df)),
                exchange_dates=ex_dates, pre_window_events=inf_pre_events, calendar_id=self.calendar_id,
                transform_version=state["transform_version"],
                release_events=m_state["release_events"], decision_cutoffs=m_state["decision_cutoffs"],
            )
            valid_df["macro_surprise_ewm"] = ewm[valid_pos]
        X_scaled, infer_df = self._apply_transform_state(valid_df, range(len(valid_df)), state)
        info = {
            "effective_feature_set": state["effective_feature_set"],
            "feature_fallback_reason": state["feature_fallback_reason"],
            "feature_names": list(state["feature_names"]),
            "row_count": len(infer_df),
            "first_ts": str(infer_df.index[0]) if len(infer_df) > 0 else None,
            "last_ts": str(infer_df.index[-1]) if len(infer_df) > 0 else None,
            "target_generated": False,
            "tail_dropped": False,
        }
        return X_scaled, infer_df, info

    def get_test_dataframe(self):
        """Returns the unscaled test DataFrame with intact dates and prices."""
        return self.test_df

    def get_val_dataframe(self):
        """Returns the unscaled validation DataFrame with intact dates and prices."""
        return self.val_df

    def get_tune_dataframe(self):
        """Returns the unscaled separated tuning DataFrame with intact dates and prices."""
        return self.tune_df
