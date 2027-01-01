from __future__ import annotations

import threading
import time
import warnings
from typing import Any

import numpy as np
import pandas as pd

from backtester import Backtest
from engine import (
    ALL_ML_MODEL_TYPES,
    ProgressCallback,
    VAL_SPLIT_MODELS,
    _build_base_strategy,
    _build_ml_strategy,
    _check_cancel,
    _emit,
    _extract_phase4_ml_settings,
    _fit_regime_model_split,
    _prepare_phase4_ml_inputs,
    _record_phase4_fitted_transforms,
    _resolve_input_manifest_pins,
    _safe_calendar,
    _sanitize_value,
    _slice_window_df,
    _strict_param_float,
    _strict_param_int,
    load_dataset,
    load_dataset_with_provenance,
    resolve_effective_ml_params,
    validate_strategy_params,
)
from market_calendar import format_series_timestamp, get_annualization_factor, is_intraday_interval
from pipeline import (
    normalize_phase2_session,
    prediction_horizon_details,
    normalize_supported_interval,
    resolve_and_validate_phase4_options,
    sync_phase4_options_into_config,
)
from tv_cache import MarketDataCache
from preprocessing_pipeline import Pipeline


def get_sweep_schemas() -> list[dict[str, Any]]:
    """Sweepable numeric parameter definitions and defaults per strategy."""
    return [
        {
            "strategy": "MACrossover",
            "default_x": "short_window",
            "default_y": "long_window",
            "axes": [
                {"name": "short_window", "label": "Short SMA window", "type": "integer", "min": 5, "max": 35, "steps": 7, "bound_min": 2, "bound_max": 150},
                {"name": "long_window", "label": "Long SMA window", "type": "integer", "min": 30, "max": 120, "steps": 7, "bound_min": 5, "bound_max": 300},
            ],
        },
        {
            "strategy": "RSIMeanReversion",
            "default_x": "oversold",
            "default_y": "overbought",
            "axes": [
                {"name": "oversold", "label": "Oversold threshold", "type": "integer", "min": 15, "max": 40, "steps": 6, "bound_min": 5, "bound_max": 49},
                {"name": "overbought", "label": "Overbought threshold", "type": "integer", "min": 60, "max": 85, "steps": 6, "bound_min": 51, "bound_max": 95},
                {"name": "time_window", "label": "RSI lookback (days)", "type": "integer", "min": 7, "max": 28, "steps": 5, "bound_min": 2, "bound_max": 60},
            ],
        },
        {
            "strategy": "MLHybridStrategy",
            "default_x": "threshold",
            "default_y": "smooth_window",
            "axes": [
                {"name": "threshold", "label": "Bullish probability threshold", "type": "number", "min": 0.15, "max": 0.65, "steps": 6, "bound_min": 0.05, "bound_max": 0.95},
                {"name": "smooth_window", "label": "Probability smoothing (days)", "type": "integer", "min": 1, "max": 9, "steps": 5, "bound_min": 1, "bound_max": 15},
                {"name": "short_window", "label": "Short SMA window", "type": "integer", "min": 10, "max": 30, "steps": 5, "bound_min": 2, "bound_max": 150},
                {"name": "long_window", "label": "Long SMA window", "type": "integer", "min": 35, "max": 95, "steps": 5, "bound_min": 5, "bound_max": 300},
            ],
        },
        {
            "strategy": "PureMLStrategy",
            "default_x": "entry_threshold",
            "default_y": "exit_threshold",
            "axes": [
                {"name": "entry_threshold", "label": "Long entry P(Bull) >=", "type": "number", "min": 0.25, "max": 0.75, "steps": 6, "bound_min": 0.05, "bound_max": 0.95},
                {"name": "exit_threshold", "label": "Cash exit P(Bull) <=", "type": "number", "min": 0.15, "max": 0.65, "steps": 6, "bound_min": 0.05, "bound_max": 0.95},
                {"name": "smooth_window", "label": "Probability smoothing (days)", "type": "integer", "min": 1, "max": 9, "steps": 5, "bound_min": 1, "bound_max": 15},
            ],
        },
    ]


STRICT_INTEGER_SWEEP_AXES = frozenset({"short_window", "long_window", "time_window", "smooth_window"})
STRICT_NUMBER_SWEEP_AXES = frozenset({"threshold", "entry_threshold", "exit_threshold"})
DEFAULT_SWEEP_AXIS_TYPES: dict[str, str] = {
    "short_window": "integer",
    "long_window": "integer",
    "time_window": "integer",
    "smooth_window": "integer",
    "oversold": "integer",
    "overbought": "integer",
    "threshold": "number",
    "entry_threshold": "number",
    "exit_threshold": "number",
}


def resolve_sweep_axis_type(name: Any, declared_type: Any = None) -> str:
    """Resolves and validates a sweep axis's numeric type against parameter semantics."""
    if not isinstance(name, str):
        raise ValueError(f"Unsupported sweep axis {name!r}.")
    default = DEFAULT_SWEEP_AXIS_TYPES.get(name)
    if default is None:
        raise ValueError(f"Unsupported sweep axis '{name}'.")
    if declared_type is None:
        return default
    if not isinstance(declared_type, str) or declared_type not in {"integer", "number"}:
        raise ValueError(f"Invalid sweep axis type {declared_type!r} for '{name}'. Use 'integer' or 'number'.")
    if name in STRICT_INTEGER_SWEEP_AXES and declared_type != "integer":
        raise ValueError(f"Sweep axis '{name}' requires type 'integer' (got {declared_type!r}).")
    if name in STRICT_NUMBER_SWEEP_AXES and declared_type != "number":
        raise ValueError(f"Sweep axis '{name}' requires type 'number' (got {declared_type!r}).")
    return declared_type


def _build_axis_values(
    spec: dict[str, Any],
    axis_label: str,
    *,
    resolved_type: str | None = None,
) -> list[int | float]:
    if not isinstance(spec, dict):
        raise ValueError(f"Axis {axis_label} spec must be a JSON object.")
    raw_min = spec.get("min")
    raw_max = spec.get("max")
    raw_steps = spec.get("steps")
    if any(isinstance(v, int) and not -(2**63) <= v < 2**63 for v in (raw_min, raw_max)):
        raise ValueError(f"Axis {axis_label} bound outside signed 64-bit range.")
    vmin = _strict_param_float(raw_min, f"Axis {axis_label} min")
    vmax = _strict_param_float(raw_max, f"Axis {axis_label} max")
    if isinstance(raw_steps, bool) or not isinstance(raw_steps, int):
        raise ValueError(f"Axis {axis_label} steps must be an integer (got {raw_steps!r}).")
    steps = int(raw_steps)
    if steps < 2 or steps > 12:
        raise ValueError(f"Axis {axis_label} steps must be between 2 and 12 (got {steps}).")
    if vmin >= vmax:
        raise ValueError(f"Axis {axis_label} min ({vmin}) must be strictly less than max ({vmax}).")
    axis_name = spec.get("name")
    if resolved_type is not None:
        axis_type = resolved_type
    elif isinstance(axis_name, str) and axis_name in DEFAULT_SWEEP_AXIS_TYPES:
        axis_type = resolve_sweep_axis_type(axis_name, spec.get("type"))
    else:
        raw_type = spec.get("type")
        axis_type = "number" if raw_type is None else raw_type
        if not isinstance(axis_type, str) or axis_type not in {"integer", "number"}:
            raise ValueError(f"Invalid Axis {axis_label} type {axis_type!r}. Use 'integer' or 'number'.")
    if axis_type == "integer" and max(abs(raw_min), abs(raw_max), vmax - vmin) >= 2**53:
        raise ValueError(f"Axis {axis_label} integer bounds must be within the safe integer range.")
    raw = np.linspace(vmin, vmax, steps)
    if not np.isfinite(raw).all():
        raise ValueError(f"Axis {axis_label} generated non-finite values.")
    if axis_type == "integer":
        if not (vmin.is_integer() and vmax.is_integer()):
            raise ValueError(
                f"Axis {axis_label} integer range bounds must be whole numbers (got min={raw_min}, max={raw_max})."
            )
        vals = sorted({int(round(v)) for v in raw})
        if len(vals) < 2:
            raise ValueError(f"Axis {axis_label} integer range produces fewer than 2 distinct values.")
        return vals
    vals = [round(float(v), 4) for v in raw]
    if len(set(vals)) != len(vals):
        raise ValueError(
            f"Axis {axis_label} numeric range collapses to duplicate rounded values "
            f"({len(set(vals))}/{len(vals)} distinct)."
        )
    return vals


def get_allowed_sweep_axis_names(strategy_id: str, params: dict[str, Any] | None = None) -> frozenset[str]:
    """Returns parameter names genuinely swept post-fit for a strategy configuration."""
    if params is not None and not isinstance(params, dict):
        raise ValueError("Sweep params must be a JSON object.")
    if strategy_id == "MACrossover":
        return frozenset({"short_window", "long_window"})
    if strategy_id == "RSIMeanReversion":
        return frozenset({"oversold", "overbought", "time_window"})
    if strategy_id == "PureMLStrategy":
        return frozenset({"entry_threshold", "exit_threshold", "smooth_window"})
    if strategy_id == "MLHybridStrategy":
        raw_base = (params or {})["base_strategy"] if (params and "base_strategy" in params) else "MACrossover"
        if not isinstance(raw_base, str):
            raise ValueError(f"Unsupported base_strategy {raw_base!r}.")
        base = raw_base
        if base == "MACrossover":
            return frozenset({"threshold", "smooth_window", "short_window", "long_window"})
        if base == "RSIMeanReversion":
            return frozenset({"threshold", "smooth_window", "oversold", "overbought", "time_window"})
        raise ValueError(f"Unsupported base_strategy '{base}'.")
    raise ValueError(f"Unsupported sweep strategy '{strategy_id}'.")


def validate_sweep_axis_names(
    strategy_id: str,
    x_axis: dict[str, Any],
    y_axis: dict[str, Any],
    params: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """Validates sweep axis names and distinctness against post-fit supported axes."""
    if not isinstance(x_axis, dict) or not isinstance(y_axis, dict):
        raise ValueError("Both x_axis and y_axis must be JSON objects.")
    x_name = x_axis.get("name")
    y_name = y_axis.get("name")
    if not isinstance(x_name, str) or not x_name.strip() or not isinstance(y_name, str) or not y_name.strip():
        raise ValueError("Both x_axis and y_axis parameter names are required.")
    if x_name == y_name:
        raise ValueError("Axis X and Axis Y must select two different parameters.")
    allowed = get_allowed_sweep_axis_names(strategy_id, params)
    for axis_label, name in (("X", x_name), ("Y", y_name)):
        if name not in allowed:
            raise ValueError(
                f"Unsupported sweep axis '{name}' ({axis_label}) for strategy '{strategy_id}'. "
                f"Supported post-fit sweep axes: {sorted(allowed)}."
            )
    return x_name, y_name


def validate_sweep_axes(
    strategy_id: str,
    x_axis: dict[str, Any],
    y_axis: dict[str, Any],
    params: dict[str, Any] | None = None,
) -> tuple[list[int | float], list[int | float]]:
    """Validates sweep axis names, types, distinctness, bounds, and grid size before fitting."""
    x_name, y_name = validate_sweep_axis_names(strategy_id, x_axis, y_axis, params)
    x_type = resolve_sweep_axis_type(x_name, x_axis.get("type"))
    y_type = resolve_sweep_axis_type(y_name, y_axis.get("type"))
    x_vals = _build_axis_values(x_axis, "X", resolved_type=x_type)
    y_vals = _build_axis_values(y_axis, "Y", resolved_type=y_type)
    total_cells = len(x_vals) * len(y_vals)
    if total_cells > 144:
        raise ValueError(f"Grid size ({total_cells} cells) exceeds maximum 144.")
    return x_vals, y_vals


def _is_valid_cell(strategy_id: str, params: dict[str, Any]) -> bool:
    try:
        validate_strategy_params(strategy_id, params, kind="sweep")
    except ValueError:
        return False
    return True


def _apply_smoothing_and_threshold(probs: np.ndarray, threshold: float, smooth_window: int) -> np.ndarray:
    p = np.asarray(probs, dtype=float).ravel()
    if smooth_window > 1:
        p = np.array([
            np.mean(p[max(0, i - smooth_window + 1):i + 1])
            for i in range(len(p))
        ])
    return (p >= threshold).astype(int)


def run_parameter_sweep(
    config: dict[str, Any],
    progress_cb: ProgressCallback | None = None,
    cancel_event: threading.Event | None = None,
    *,
    cache: MarketDataCache | None = None,
) -> dict[str, Any]:
    """
    Executes a 2D grid search across two strategy parameters and returns a matrix + top combinations.
    For MLHybridStrategy, trains the ML model once and sweeps fast post-model / base parameters.
    """
    t0 = time.perf_counter()

    dataset_id = str(config.get("dataset_id") or "SPY")
    strategy_id = str(config.get("strategy", "MACrossover"))
    start_date = config.get("start_date")
    end_date = config.get("end_date")
    starting_capital = float(config.get("starting_capital", 100_000.0))
    commission_pct = float(config.get("commission_pct", 0.0))
    slippage_bps = float(config.get("slippage_bps", 0.0))
    canon_interval = normalize_supported_interval(config.get("interval") or "1D")
    canon_sess = normalize_phase2_session(config.get("session_type") or "regular")
    execution_mode = str(config.get("execution_mode", "same_bar_close_legacy"))
    fractional_qty_allowed = bool(config.get("fractional_qty_allowed", False))
    qty_step = float(config.get("qty_step", 1.0))
    min_order_notional = float(config.get("min_order_notional", 0.0))
    fallback_half_spread_bps = float(config.get("fallback_half_spread_bps", 0.0))
    raw_params = config.get("params")
    if raw_params is not None and not isinstance(raw_params, dict):
        raise ValueError("Sweep params must be a JSON object.")
    base_params = dict(raw_params or {})
    raw_x_axis = config.get("x_axis")
    raw_y_axis = config.get("y_axis")

    x_vals, y_vals = validate_sweep_axes(strategy_id, raw_x_axis, raw_y_axis, base_params)
    x_axis = dict(raw_x_axis)
    y_axis = dict(raw_y_axis)
    total_cells = len(x_vals) * len(y_vals)

    # Unified strict validation & conflict rejection BEFORE any manifest read / cache / provider access!
    phase4_opts = resolve_and_validate_phase4_options(config, base_params, is_sweep=True)
    validate_strategy_params(
        strategy_id,
        base_params,
        kind="sweep",
        swept_axes=(x_axis["name"], y_axis["name"]),
        sweep_eval_split=phase4_opts["sweep_eval_split"],
    )
    pin_info = _resolve_input_manifest_pins(config=config, phase4_opts=phase4_opts, cache=cache)
    dataset_id = pin_info["dataset_id"]
    canon_interval = pin_info["interval"]
    adjustment = pin_info["adjustment"]
    canon_sess = pin_info["session_type"]
    start_date = pin_info["start_date"]
    end_date = pin_info["end_date"]
    phase4_opts["fundamental_lag_days"] = pin_info["fundamental_lag_days"]
    base_params = sync_phase4_options_into_config(config, phase4_opts, is_sweep=True)["params"]
    snapshot_sha256 = pin_info["snapshot_sha256"]
    replay_manifest_id = pin_info["replay_manifest_id"]
    expected_dataset_version = pin_info["expected_dataset_version"]
    cache_only = pin_info["cache_only"]
    force_refresh = pin_info["force_refresh"]

    _emit(progress_cb, {"stage": "loading", "percent": 6, "message": f"Resolving {dataset_id} market data..."})
    ticker, full_df, data_provenance = load_dataset_with_provenance(
        dataset_id,
        start_date=start_date,
        end_date=end_date,
        progress_cb=progress_cb,
        loader_fn=load_dataset,
        execution_mode=execution_mode,
        interval=canon_interval,
        adjustment=adjustment,
        session_type=canon_sess,
        drop_incomplete_last_bar=bool(config.get("drop_incomplete_last_bar", True)),
        allow_partial_history=bool(config.get("allow_partial_history", False)),
        force_refresh=force_refresh,
        cache_only=cache_only,
        snapshot_sha256=snapshot_sha256,
        replay_manifest_id=replay_manifest_id,
        expected_dataset_version=expected_dataset_version,
        cache=cache,
    )
    _check_cancel(cancel_event)

    calendar_id = data_provenance.get("calendar_id") or "XNYS"
    cal = _safe_calendar(calendar_id)
    ann_factor, ann_basis = get_annualization_factor(calendar_id, canon_interval, canon_sess)

    window_df = _slice_window_df(
        full_df, start_date, end_date, calendar=cal, interval=canon_interval, session_type=canon_sess
    )
    if len(window_df) < 10:
        raise ValueError(f"Selected window has only {len(window_df)} bars; widen the range.")

    commission_frac = commission_pct / 100.0
    slippage_frac = slippage_bps / 10_000.0

    ml_probs: np.ndarray | None = None
    sim_df = window_df.copy()
    sweep_eval_split = phase4_opts["sweep_eval_split"]
    selection_bias_warning: str | None = None
    sweep_warnings: list[str] = []
    phase4_meta: dict[str, Any] = {}
    test_partition_sealed = False

    if strategy_id in {"MLHybridStrategy", "PureMLStrategy"}:
        model_type = str(base_params.get("model_type", "xgboost" if strategy_id == "PureMLStrategy" else "logistic_regression")).lower()
        if model_type not in ALL_ML_MODEL_TYPES:
            raise ValueError(f"Unsupported sweep model_type '{model_type}'.")
        check_params = dict(base_params)

        default_feat = "basic" if model_type == "logistic_regression" else "extended"
        feature_set = phase4_opts["feature_set"] or default_feat
        base_params["feature_set"] = feature_set
        uses_val = model_type in VAL_SPLIT_MODELS
        effective_ml = resolve_effective_ml_params(
            strategy_id, base_params, kind="sweep", sweep_eval_split=sweep_eval_split,
            swept_axes=(x_axis["name"], y_axis["name"]),
        )
        seq_len = effective_ml.get("seq_len", 20)
        check_params["seq_len"] = seq_len

        phase4_cfg = phase4_opts
        cal_df, fund_series, split_close, input_meta = _prepare_phase4_ml_inputs(
            dataset_id=dataset_id,
            ticker=ticker,
            window_df=window_df,
            full_df=full_df,
            data_provenance=data_provenance,
            feature_set=feature_set,
            interval=canon_interval,
            adjustment=adjustment,
            session_type=canon_sess,
            phase4_cfg=phase4_cfg,
            cache=cache,
            cache_only=cache_only,
            force_refresh=force_refresh,
            drop_incomplete_last_bar=bool(config.get("drop_incomplete_last_bar", True)),
            defer_manifest_write=True,
        )
        horizon_bars = int(phase4_cfg["prediction_horizon_bars"])

        _emit(progress_cb, {"stage": "training", "percent": 15, "message": f"Training {model_type} once before 2D sweep..."})
        ml_pipe = Pipeline(
            window_df.copy(),
            ticker=ticker,
            feature_set=feature_set,
            transform_version=data_provenance["transform_version"],
            split_policy=phase4_cfg["split_policy"],
            lookback_mode=phase4_cfg["lookback_mode"],
            interval=canon_interval,
            calendar_id=calendar_id,
            session_type=canon_sess,
            prediction_horizon_bars=horizon_bars,
            fundamental_lag_days=phase4_cfg["fundamental_lag_days"],
            include_missing_flags=phase4_cfg["include_missing_flags"],
            non_equity_fallback=phase4_cfg["non_equity_fallback"],
            asset_class=input_meta.get("asset_class"),
            trading_currency=input_meta.get("trading_currency"),
            statement_currency=input_meta.get("statement_currency"),
            calendar_df=cal_df,
            fundamental_series=fund_series,
            split_adjusted_close=split_close,
        )
        ml_pipe.generate_features()
        ml_pipe.generate_target(horizon=horizon_bars)
        clean_df = ml_pipe.clean_and_prepare()
        if len(clean_df) < (80 if uses_val else 50):
            horizon_desc = prediction_horizon_details(phase4_cfg["lookback_mode"], horizon_bars, canon_interval)["prediction_horizon_description"]
            raise ValueError(f"Insufficient rows after indicator warmup ({phase4_cfg['lookback_mode']}) and {horizon_desc} target trimming for {strategy_id} sweep.")

        eval_thr = float(check_params.get("entry_threshold", 0.45)) if strategy_id == "PureMLStrategy" else float(check_params.get("threshold", 0.22))
        if sweep_eval_split == "val_tune":
            # Default leak-free path: rank sweep combinations strictly on separated Val/Tune; Test stays SEALED!
            test_partition_sealed = True
            X_tr_s, X_val_s, X_tune_s, _X_te_s, y_tr_s, y_val_s, y_tune_s, _y_te_s = ml_pipe.train_val_tune_test_split_scale(
                train_ratio=0.55,
                val_ratio=0.12,
                tune_ratio=0.13,
                purge_gap=5 if phase4_cfg["split_policy"] == "legacy_v1" else None,
            )
            from ensemble_models import ENSEMBLE_MODELS, SoftVotingRegimeEnsemble, TREE_MODELS
            from engine import _tree_instance
            from LogisticRegression import LogisticRegression
            from torch_models import DeepRegimeClassifier
            from hpo import SEQUENTIAL_MODELS

            tune_df = ml_pipe.get_tune_dataframe().copy()
            if "seq_len" in effective_ml:
                val_ctx = ml_pipe.get_partition_prior_context("val", seq_len)
                tune_ctx = ml_pipe.get_partition_prior_context("tune", seq_len)
            else:
                val_ctx = tune_ctx = None

            if model_type == "logistic_regression":
                clf = LogisticRegression(
                    learning_rate=float(check_params.get("learning_rate", 0.05)),
                    n_epochs=int(check_params.get("n_epochs", 2000)),
                    class_weight="balanced",
                )
                clf.fit(X_tr_s, y_tr_s)
                ml_probs = clf.predict_proba(X_tune_s).ravel()
            elif model_type in TREE_MODELS:
                clf = _tree_instance(model_type, check_params)
                clf.fit(X_tr_s, y_tr_s, X_val=X_val_s, y_val=y_val_s)
                ml_probs = clf.predict_proba(X_tune_s).ravel()
            elif model_type in ENSEMBLE_MODELS:
                members = list(check_params.get("ensemble_members") or ["xgboost", "lightgbm", "logistic_regression"])
                weighting = str(check_params.get("ensemble_weighting", "val_auc")).lower()
                clf = SoftVotingRegimeEnsemble(member_models=members, weighting=weighting)
                clf.fit_members(X_tr_s, y_tr_s, X_val_s, y_val_s, params=check_params, cancel_event=cancel_event, val_prev_ctx=val_ctx)
                ml_probs = clf.predict_proba(X_tune_s, prev_ctx_2d=tune_ctx).ravel()
            else:
                if model_type in SEQUENTIAL_MODELS:
                    X_tr_in, y_tr_in = Pipeline.create_sequences(X_tr_s, y_tr_s, seq_len=seq_len)
                    if val_ctx is not None and len(val_ctx) >= seq_len - 1:
                        v_ctx = val_ctx
                    elif phase4_cfg["split_policy"] == "legacy_v1":
                        v_ctx = X_tr_s
                    else:
                        raise ValueError(f"purged_v2 sweep requires >= {seq_len - 1} prior rows before val start.")
                    X_val_in, y_val_in = Pipeline.create_sequences(X_val_s, y_val_s, seq_len=seq_len, prev_features_2d=v_ctx)
                    if tune_ctx is not None and len(tune_ctx) >= seq_len - 1:
                        t_ctx = tune_ctx
                    elif phase4_cfg["split_policy"] == "legacy_v1":
                        t_ctx = np.vstack([X_tr_s, X_val_s])
                    else:
                        raise ValueError(f"purged_v2 sweep requires >= {seq_len - 1} prior rows before tune start.")
                    X_tu_in, _ = Pipeline.create_sequences(X_tune_s, y_tune_s, seq_len=seq_len, prev_features_2d=t_ctx)
                else:
                    X_tr_in, y_tr_in = X_tr_s, y_tr_s
                    X_val_in, y_val_in = X_val_s, y_val_s
                    X_tu_in = X_tune_s
                clf = DeepRegimeClassifier(
                    model_name=model_type,
                    input_dim=X_tr_s.shape[1],
                    seq_len=seq_len,
                    hidden_dim=int(check_params.get("hidden_dim", 32)),
                    num_layers=int(check_params.get("num_layers", 1 if model_type in {"lstm", "gru", "transformer"} else 2)),
                    dropout=float(check_params.get("dropout", 0.2)),
                    learning_rate=float(check_params.get("torch_lr", 0.001)),
                    n_epochs=int(check_params.get("torch_epochs", 80)),
                    patience=int(check_params.get("patience", 15)),
                    filters=int(check_params.get("filters", 32)),
                    nhead=4,
                    class_weight="balanced",
                )
                clf.fit(X_tr_in, y_tr_in, X_val=X_val_in, y_val=y_val_in)
                ml_probs = clf.predict_proba(X_tu_in).ravel()
            sim_df = tune_df
        else:
            selection_bias_warning = (
                "In-Test Selection Bias Warning: sweep_eval_split='test' evaluates parameter combinations "
                "directly on the held-out Test partition. Use sweep_eval_split='val_tune' for unbiased selection."
            )
            sweep_warnings.append(selection_bias_warning)
            split_res = _fit_regime_model_split(
                ml_pipe=ml_pipe,
                strategy_id=strategy_id,
                model_type=model_type,
                feature_set=feature_set,
                params=check_params,
                eval_threshold=eval_thr,
                smooth_window=int(base_params.get("smooth_window", 3)),
                train_ratio=effective_ml["train_ratio"],
                val_ratio=effective_ml.get("val_ratio", 0.15),
                enable_hpo=False,
                hpo_budget="quick",
                hpo_metric="roc_auc",
                progress_cb=progress_cb,
                cancel_event=cancel_event,
                compute_diagnostics=False,
            )
            ml_probs = split_res["probs"]
            sim_df = split_res["test_df"].copy()

        _record_phase4_fitted_transforms(
            data_provenance, input_meta, [ml_pipe.fitted_transform_state or {}],
            cache=cache, ml_pipe=ml_pipe,
        )

        phase4_meta = {
            **prediction_horizon_details(ml_pipe.lookback_mode, horizon_bars, canon_interval),
            "split_policy": ml_pipe.split_policy,
            "lookback_mode": ml_pipe.lookback_mode,
            "prediction_horizon_bars": horizon_bars,
            "requested_feature_set": ml_pipe.requested_feature_set,
            "effective_feature_set": ml_pipe.effective_feature_set,
            "feature_fallback_reason": ml_pipe.feature_fallback_reason,
            "sweep_eval_split": sweep_eval_split,
            "test_partition_sealed": test_partition_sealed,
            "selection_bias_warning": selection_bias_warning,
            "purge_summary": dict(ml_pipe.split_diagnostics),
            "pit_disclosures": list(ml_pipe.pit_disclosures),
            "input_manifest_id": input_meta.get("input_manifest_id"),
            "fundamentals_snapshot_sha256": input_meta.get("fundamentals_snapshot_sha256"),
            "calendar_snapshot_sha256": input_meta.get("calendar_snapshot_sha256"),
        }

    cells: list[dict[str, Any]] = []
    valid_cells: list[dict[str, Any]] = []
    done = 0
    warmup_df = full_df.loc[full_df.index <= sim_df.index.max()].copy()

    for yi, y_val_cur in enumerate(y_vals):
        for xi, x_val_cur in enumerate(x_vals):
            _check_cancel(cancel_event)
            done += 1
            cell_params = dict(base_params)
            cell_params[x_axis["name"]] = x_val_cur
            cell_params[y_axis["name"]] = y_val_cur

            if not _is_valid_cell(strategy_id, cell_params):
                cells.append({
                    "x_idx": xi,
                    "y_idx": yi,
                    "x_val": x_val_cur,
                    "y_val": y_val_cur,
                    "valid": False,
                    "sharpe_ratio": None,
                    "total_return": None,
                    "max_drawdown": None,
                    "win_rate": None,
                    "profit_factor": None,
                    "total_trades": 0,
                })
                continue

            if strategy_id in {"MLHybridStrategy", "PureMLStrategy"}:
                preds = None
                if strategy_id == "MLHybridStrategy":
                    preds = _apply_smoothing_and_threshold(
                        ml_probs,
                        threshold=float(cell_params.get("threshold", 0.22)),
                        smooth_window=int(cell_params.get("smooth_window", 3)),
                    )
                strat, _ = _build_ml_strategy(strategy_id, sim_df, warmup_df, ticker, cell_params, ml_probs, preds)
            else:
                strat, _ = _build_base_strategy(strategy_id, sim_df, warmup_df, ticker, cell_params)

            bt = Backtest(
                sim_df.copy(),
                strat,
                starting_cash=starting_capital,
                commission=commission_frac,
                slippage=slippage_frac,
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
            pf_raw = float(m["Profit factor"])
            pf_inf = bool(np.isinf(pf_raw))

            cell = {
                "x_idx": xi,
                "y_idx": yi,
                "x_val": x_val_cur,
                "y_val": y_val_cur,
                "valid": True,
                "sharpe_ratio": float(m["Sharpe Ratio"]),
                "total_return": float(m["Total returns"]),
                "max_drawdown": float(m["Max drawdown"]),
                "win_rate": float(m["Win rate"]),
                "profit_factor": None if pf_inf else pf_raw,
                "profit_factor_infinite": pf_inf,
                "total_trades": int(len(bt.get_trades_dataframe())),
                **({"pending_unfilled_final_signal": bt.pending_unfilled_final_signal} if execution_mode == "next_bar_open" else {}),
            }
            cells.append(cell)
            valid_cells.append(cell)

            if done == 1 or done % 5 == 0 or done == total_cells:
                pct = 20 + int(78 * (done / total_cells))
                _emit(progress_cb, {
                    "stage": "sweeping",
                    "percent": pct,
                    "message": f"Sweeping grid cell {done}/{total_cells} ({x_axis['name']}={x_val_cur}, {y_axis['name']}={y_val_cur})...",
                })

    # Compute neighbor-average Sharpe robustness score per valid cell
    coord_map = {(c["x_idx"], c["y_idx"]): c for c in cells if c["valid"]}
    for c in valid_cells:
        neighbors = []
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                nb = coord_map.get((c["x_idx"] + dx, c["y_idx"] + dy))
                if nb is not None and nb["sharpe_ratio"] is not None:
                    neighbors.append(nb["sharpe_ratio"])
        c["robustness_sharpe"] = float(np.mean(neighbors)) if neighbors else c["sharpe_ratio"]

    top_combos = sorted(
        valid_cells,
        key=lambda c: tuple(
            c[key] if c[key] is not None and np.isfinite(c[key]) else -np.inf
            for key in ("sharpe_ratio", "total_return")
        ),
        reverse=True,
    )[:5]

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    _emit(progress_cb, {"stage": "complete", "percent": 100, "message": f"Sweep completed ({total_cells} cells) in {runtime_ms:.0f} ms"})

    s_fmt = format_series_timestamp(sim_df.index.min(), interval=canon_interval, calendar=cal)
    e_fmt = format_series_timestamp(sim_df.index.max(), interval=canon_interval, calendar=cal)
    swept_names = (x_axis["name"], y_axis["name"])
    if strategy_id in {"MLHybridStrategy", "PureMLStrategy"}:
        resolved_base_params = {**base_params, **effective_ml}
    elif strategy_id == "MACrossover":
        resolved_base_params = dict(base_params)
        for k, d in (("short_window", 20), ("long_window", 50)):
            if k not in swept_names:
                resolved_base_params[k] = _strict_param_int(resolved_base_params.get(k, d), k)
    elif strategy_id == "RSIMeanReversion":
        resolved_base_params = dict(base_params)
        for k, d in (("time_window", 14), ("oversold", 30.0), ("overbought", 70.0)):
            if k not in swept_names:
                resolved_base_params[k] = (
                    _strict_param_int(resolved_base_params.get(k, d), k)
                    if k == "time_window"
                    else _strict_param_float(resolved_base_params.get(k, d), k)
                )
    else:
        resolved_base_params = dict(base_params)

    return _sanitize_value({
        "metadata": {
            "dataset_id": dataset_id,
            "ticker": ticker,
            "strategy": strategy_id,
            "interval": canon_interval,
            "session_type": canon_sess,
            "calendar_id": calendar_id,
            "annualization_factor": float(ann_factor),
            "annualization_basis": ann_basis,
            "execution_mode": execution_mode,
            "fractional_qty_allowed": fractional_qty_allowed,
            "qty_step": qty_step,
            "min_order_notional": min_order_notional,
            "fallback_half_spread_bps": fallback_half_spread_bps,
            "starting_capital": starting_capital,
            "commission_pct": commission_pct,
            "slippage_bps": slippage_bps,
            "start_date": s_fmt["date"],
            "end_date": e_fmt["date"],
            "simulated_days": int(len(sim_df)),
            "simulated_bars": int(len(sim_df)),
            "unit_label": "bars" if is_intraday_interval(canon_interval) else ("weeks" if canon_interval == "1W" else "days"),
            "total_cells": total_cells,
            "valid_cells": len(valid_cells),
            "runtime_ms": runtime_ms,
            "base_params": resolved_base_params,
            "data_provenance": data_provenance,
            "warnings": sweep_warnings,
            "selection_bias_warning": selection_bias_warning,
            "sweep_eval_split": sweep_eval_split if strategy_id in {"MLHybridStrategy", "PureMLStrategy"} else "full_window",
            "test_partition_sealed": test_partition_sealed,
            **phase4_meta,
        },
        "warnings": sweep_warnings,
        "selection_bias_warning": selection_bias_warning,
        "x_axis": {"name": x_axis["name"], "label": x_axis.get("label", x_axis["name"]), "values": x_vals},
        "y_axis": {"name": y_axis["name"], "label": y_axis.get("label", y_axis["name"]), "values": y_vals},
        "cells": cells,
        "top_combos": top_combos,
    })
