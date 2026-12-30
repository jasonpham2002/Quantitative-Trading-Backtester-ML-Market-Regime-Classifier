from __future__ import annotations

import threading
import time
import warnings
from typing import Any

import numpy as np
import pandas as pd

from backtester import Backtest
from engine import (
    HPO_CAPABLE_MODELS,
    ProgressCallback,
    VAL_SPLIT_MODELS,
    _build_base_strategy,
    _build_ml_strategy,
    _check_cancel,
    _emit,
    _extract_phase4_ml_settings,
    _fit_predict_fold_ml,
    _prepare_phase4_ml_inputs,
    _record_phase4_fitted_transforms,
    _resolve_input_manifest_pins,
    _safe_calendar,
    _sanitize_value,
    _slice_window_df,
    _validate_ml_strategy_params,
    load_dataset,
    load_dataset_with_provenance,
    resolve_effective_ml_params,
    validate_strategy_params,
)
from market_calendar import annualize_return, format_series_timestamp, get_annualization_factor, is_intraday_interval
from pipeline import (
    normalize_phase2_session,
    prediction_horizon_details,
    normalize_supported_interval,
    resolve_and_validate_phase4_options,
    sync_phase4_options_into_config,
)
from tv_cache import MarketDataCache
from preprocessing_pipeline import Pipeline


def _build_is_candidates(strategy_id: str, base_params: dict[str, Any]) -> list[dict[str, Any]]:
    if strategy_id == "MACrossover":
        shorts = [5, 10, 15, 20, 30]
        longs = [30, 50, 75, 100, 120]
        cands = [
            {"short_window": s, "long_window": l}
            for s in shorts
            for l in longs
            if s < l
        ]
        return cands or [{"short_window": 20, "long_window": 50}]

    windows = [7, 14, 21]
    oversolds = [20, 25, 30, 35]
    overboughts = [65, 70, 75, 80]
    cands = [
        {"time_window": w, "oversold": os_v, "overbought": ob_v}
        for w in windows
        for os_v in oversolds
        for ob_v in overboughts
        if os_v < ob_v
    ]
    return cands or [{"time_window": 14, "oversold": 30, "overbought": 70}]


def _evaluate_technical_slice(
    strategy_id: str,
    target_df: pd.DataFrame,
    warmup_df: pd.DataFrame,
    ticker: str,
    params: dict[str, Any],
    starting_capital: float,
    commission_frac: float,
    slippage_frac: float,
    annualization_factor: float | None = None,
    annualization_basis: str | None = None,
    execution_mode: str = "same_bar_close_legacy",
    fractional_qty_allowed: bool = False,
    qty_step: float = 1.0,
    min_order_notional: float = 0.0,
    fallback_half_spread_bps: float = 0.0,
) -> tuple[dict[str, Any], Backtest]:
    strat, _ = _build_base_strategy(strategy_id, target_df, warmup_df, ticker, params)
    bt = Backtest(
        target_df.copy(),
        strat,
        starting_cash=starting_capital,
        commission=commission_frac,
        slippage=slippage_frac,
        annualization_factor=annualization_factor,
        annualization_basis=annualization_basis,
        execution_mode=execution_mode,
        fractional_qty_allowed=fractional_qty_allowed,
        qty_step=qty_step,
        min_order_notional=min_order_notional,
        fallback_half_spread_bps=fallback_half_spread_bps,
    )
    bt.run()
    return bt.cal_metrics(), bt


def run_walk_forward_analysis(
    config: dict[str, Any],
    progress_cb: ProgressCallback | None = None,
    cancel_event: threading.Event | None = None,
    *,
    cache: MarketDataCache | None = None,
) -> dict[str, Any]:
    """
    Runs chronological Walk-Forward Analysis with rolling or expanding In-Sample (IS) windows,
    embargo purge gap, IS parameter optimization (or per-fold ML retraining), OOS evaluation,
    stitched OOS equity compounding, and Walk-Forward Efficiency (WFE).
    """
    t0 = time.perf_counter()
    _check_cancel(cancel_event)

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
    mode = str(config.get("mode", "rolling")).lower()
    n_folds = int(config.get("n_folds", 5))
    train_ratio = float(config.get("train_ratio", 0.55))
    purge_gap = int(config.get("purge_gap", 5))
    optimize_metric = str(config.get("optimize_metric", "sharpe_ratio")).lower()
    raw_params = config.get("params")
    if raw_params is not None and not isinstance(raw_params, dict):
        raise ValueError(f"Walk-Forward params must be a JSON object (got {type(raw_params).__name__}).")
    params = dict(raw_params or {})
    is_ml = strategy_id in {"MLHybridStrategy", "PureMLStrategy"}
    phase4_cfg = resolve_and_validate_phase4_options(config, params, is_wfa=True)
    pin_info = _resolve_input_manifest_pins(config=config, phase4_opts=phase4_cfg, cache=cache)
    params = sync_phase4_options_into_config(config, phase4_cfg)["params"]
    target_horizon = int(phase4_cfg.get("prediction_horizon_bars", 5)) if is_ml else 0
    phase4_meta: dict[str, Any] = {}

    if strategy_id not in {"MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"}:
        raise ValueError(f"Unsupported Walk-Forward strategy '{strategy_id}'.")
    validate_strategy_params(strategy_id, params, kind="wfa")
    if is_ml:
        if purge_gap < target_horizon:
            raise ValueError(
                f"ML Walk-Forward purge_gap ({purge_gap} bars) must be >= target horizon "
                f"({prediction_horizon_details(phase4_cfg['lookback_mode'], target_horizon, canon_interval)['prediction_horizon_description']}) "
                "to prevent forward-label overlap between IS and OOS."
            )
    if mode not in {"rolling", "expanding"}:
        raise ValueError(f"Unsupported WFA mode '{mode}'. Use 'rolling' or 'expanding'.")
    if not (3 <= n_folds <= 8):
        raise ValueError(f"n_folds must be between 3 and 8 (got {n_folds}).")
    if not (0.35 <= train_ratio <= 0.75):
        raise ValueError(f"train_ratio must be between 0.35 and 0.75 (got {train_ratio}).")
    if not (0 <= purge_gap <= 60):
        raise ValueError(f"purge_gap must be between 0 and 60 (got {purge_gap}).")
    if optimize_metric not in {"sharpe_ratio", "total_return"}:
        raise ValueError(f"Unsupported optimize_metric '{optimize_metric}'.")

    dataset_id = pin_info["dataset_id"]
    canon_interval = pin_info["interval"]
    adjustment = pin_info["adjustment"]
    canon_sess = pin_info["session_type"]
    start_date = pin_info["start_date"]
    end_date = pin_info["end_date"]
    phase4_cfg["fundamental_lag_days"] = pin_info["fundamental_lag_days"]
    params = sync_phase4_options_into_config(config, phase4_cfg)["params"]
    snapshot_sha256 = pin_info["snapshot_sha256"]
    replay_manifest_id = pin_info["replay_manifest_id"]
    expected_dataset_version = pin_info["expected_dataset_version"]
    cache_only = pin_info["cache_only"]
    force_refresh = pin_info["force_refresh"]

    _emit(progress_cb, {"stage": "loading", "percent": 6, "message": f"Loading {dataset_id} for Walk-Forward Analysis..."})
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
    unit_label = "bars" if is_intraday_interval(canon_interval) else ("weeks" if canon_interval == "1W" else "days")

    window_df = _slice_window_df(
        full_df, start_date, end_date, calendar=cal, interval=canon_interval, session_type=canon_sess
    )
    if len(window_df) < 60:
        raise ValueError(f"Selected window has only {len(window_df)} bars; WFA needs at least 60.")

    commission_frac = commission_pct / 100.0
    slippage_frac = slippage_bps / 10_000.0

    fold_rows: list[dict[str, Any]] = []
    oos_return_chunks: list[pd.Series] = []
    oos_close_chunks: list[pd.Series] = []
    fold_boundaries: list[dict[str, Any]] = []
    total_oos_trades = 0
    winning_oos_trades = 0

    if strategy_id in {"MACrossover", "RSIMeanReversion"}:
        n = len(window_df)
        init_train = int(n * train_ratio)
        oos_len = (n - init_train) // n_folds
        if oos_len < 15 or (init_train - purge_gap) < 30:
            raise ValueError(
                f"Insufficient bars ({n}) for {n_folds} folds (train_ratio={train_ratio:.2f}, purge_gap={purge_gap})."
            )

        candidates = _build_is_candidates(strategy_id, params)
        rolling_span = max(30, init_train - purge_gap)

        for k in range(n_folds):
            _check_cancel(cancel_event)
            oos_start = init_train + k * oos_len
            oos_end = n if k == n_folds - 1 else oos_start + oos_len
            is_end = oos_start - purge_gap
            is_start = 0 if mode == "expanding" else max(0, is_end - rolling_span)

            is_df = window_df.iloc[is_start:is_end].copy()
            oos_df = window_df.iloc[oos_start:oos_end].copy()
            # Strict causal warmup slice ending at each window's final date
            warmup_is = full_df.loc[full_df.index <= is_df.index.max()].copy()
            warmup_oos = full_df.loc[full_df.index <= oos_df.index.max()].copy()

            best_cand = candidates[0]
            best_score = float("-inf")
            best_is_metrics: dict[str, Any] | None = None

            for c_idx, cand in enumerate(candidates):
                _check_cancel(cancel_event)
                m_is, bt_is = _evaluate_technical_slice(
                    strategy_id, is_df, warmup_is, ticker, cand, starting_capital, commission_frac, slippage_frac,
                    annualization_factor=ann_factor, annualization_basis=ann_basis, execution_mode=execution_mode,
                    fractional_qty_allowed=fractional_qty_allowed,
                    qty_step=qty_step,
                    min_order_notional=min_order_notional,
                    fallback_half_spread_bps=fallback_half_spread_bps,
                )
                primary = float(m_is["Sharpe Ratio"] if optimize_metric == "sharpe_ratio" else m_is["Total returns"])
                trades_is = len(bt_is.get_trades_dataframe())
                # Lightly penalize degenerate 0-trade candidates so optimization avoids empty inactivity when possible
                adj_score = primary if trades_is > 0 else (primary - 0.5)
                if adj_score > best_score or best_is_metrics is None:
                    best_score = adj_score
                    best_cand = dict(cand)
                    best_is_metrics = m_is

                if (c_idx + 1) % 6 == 0 or c_idx == len(candidates) - 1:
                    pct = 12 + int(80 * ((k + (c_idx + 1) / len(candidates)) / n_folds))
                    _emit(progress_cb, {
                        "stage": "wfa",
                        "percent": min(92, pct),
                        "message": f"WFA Fold {k + 1}/{n_folds}: optimizing IS ({c_idx + 1}/{len(candidates)})...",
                    })

            m_oos, bt_oos = _evaluate_technical_slice(
                strategy_id, oos_df, warmup_oos, ticker, best_cand, starting_capital, commission_frac, slippage_frac,
                annualization_factor=ann_factor, annualization_basis=ann_basis, execution_mode=execution_mode,
                fractional_qty_allowed=fractional_qty_allowed,
                qty_step=qty_step,
                min_order_notional=min_order_notional,
                fallback_half_spread_bps=fallback_half_spread_bps,
            )
            eq_oos = bt_oos.get_equity_dataframe()
            trades_oos_df = bt_oos.get_trades_dataframe()

            oos_rets = eq_oos["equity"].astype(float).pct_change().fillna(0.0)
            oos_return_chunks.append(oos_rets)
            oos_close_chunks.append(oos_df["Close"].astype(float))

            total_oos_trades += int(len(trades_oos_df))
            if len(trades_oos_df) > 0:
                winning_oos_trades += int((trades_oos_df["net_pnl"] > 0).sum())

            is_ret = float(best_is_metrics["Total returns"])
            is_sr = float(best_is_metrics["Sharpe Ratio"])
            oos_ret = float(m_oos["Total returns"])
            oos_sr = float(m_oos["Sharpe Ratio"])

            is_s_fmt = format_series_timestamp(is_df.index.min(), interval=canon_interval, calendar=cal)
            is_e_fmt = format_series_timestamp(is_df.index.max(), interval=canon_interval, calendar=cal)
            oos_s_fmt = format_series_timestamp(oos_df.index.min(), interval=canon_interval, calendar=cal)
            oos_e_fmt = format_series_timestamp(oos_df.index.max(), interval=canon_interval, calendar=cal)

            fold_boundaries.append({
                "fold": k + 1,
                "start_date": oos_s_fmt["date"],
                "end_date": oos_e_fmt["date"],
                "start_timestamp": oos_s_fmt["timestamp"],
                "end_timestamp": oos_e_fmt["timestamp"],
                "start_exchange_date": oos_s_fmt["exchange_date"],
                "end_exchange_date": oos_e_fmt["exchange_date"],
            })
            fold_rows.append({
                "fold": k + 1,
                **({"pending_unfilled_final_signal": bt_oos.pending_unfilled_final_signal} if execution_mode == "next_bar_open" else {}),
                "is_start": is_s_fmt["date"],
                "is_end": is_e_fmt["date"],
                "oos_start": oos_s_fmt["date"],
                "oos_end": oos_e_fmt["date"],
                "is_start_timestamp": is_s_fmt["timestamp"],
                "is_end_timestamp": is_e_fmt["timestamp"],
                "oos_start_timestamp": oos_s_fmt["timestamp"],
                "oos_end_timestamp": oos_e_fmt["timestamp"],
                "is_days": int(len(is_df)),
                "oos_days": int(len(oos_df)),
                "is_bars": int(len(is_df)),
                "oos_bars": int(len(oos_df)),
                "best_params": best_cand,
                "is_return": is_ret,
                "is_sharpe": is_sr,
                "oos_return": oos_ret,
                "oos_sharpe": oos_sr,
                "oos_max_drawdown": float(m_oos["Max drawdown"]),
                "oos_trades": int(len(trades_oos_df)),
                "oos_accuracy": None,
            })

    else:
        # MLHybridStrategy or PureMLStrategy: per-fold retrain with strict zero-leakage scaling & purge gap
        model_type = str(params.get("model_type", "xgboost" if strategy_id == "PureMLStrategy" else "logistic_regression")).lower()
        default_feat = "basic" if model_type == "logistic_regression" else "extended"
        feature_set = phase4_cfg["feature_set"] or default_feat
        params["feature_set"] = feature_set
        eval_threshold = float(params.get("entry_threshold", 0.45)) if strategy_id == "PureMLStrategy" else float(params.get("threshold", 0.22))
        smooth_window = int(params.get("smooth_window", 3))
        enable_hpo = bool(params.get("enable_hpo", False)) and (model_type in HPO_CAPABLE_MODELS)
        uses_val = (model_type in VAL_SPLIT_MODELS) or enable_hpo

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
            prediction_horizon_bars=target_horizon,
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
        ml_pipe.generate_target(horizon=target_horizon)
        clean_df = ml_pipe.clean_and_prepare()
        if len(clean_df) < 80:
            horizon_desc = prediction_horizon_details(phase4_cfg["lookback_mode"], target_horizon, canon_interval)["prediction_horizon_description"]
            raise ValueError(f"Only {len(clean_df)} clean rows remain after indicator warmup ({phase4_cfg['lookback_mode']}) and {horizon_desc} target trimming; widen date range.")

        folds = ml_pipe.generate_walk_forward_splits(
            n_folds=n_folds,
            mode=mode,
            min_train_ratio=train_ratio,
            purge_gap=purge_gap,
            val_ratio=0.15 if uses_val else 0.0,
        )

        fitted_states: list[dict[str, Any]] = []
        eff_sets: list[str] = []
        fb_reasons: list[str] = []
        for idx, fold in enumerate(folds, start=1):
            _check_cancel(cancel_event)
            _emit(progress_cb, {
                "stage": "wfa",
                "percent": 14 + int(78 * (idx / len(folds))),
                "message": f"WFA Fold {idx}/{len(folds)} ({mode}): training {model_type}...",
            })
            f_train_df = fold["train_df"]
            f_test_df = fold["test_df"]
            fold_res = _fit_predict_fold_ml(
                ml_pipe=ml_pipe,
                model_type=model_type,
                params=params,
                threshold=eval_threshold,
                smooth_window=smooth_window,
                X_tr=fold["X_train"],
                y_tr=fold["y_train"],
                X_val=fold["X_val"],
                y_val=fold["y_val"],
                X_te=fold["X_test"],
                y_te=fold["y_test"],
                f_train_df=f_train_df,
                f_test_df=f_test_df,
                enable_hpo=enable_hpo,
                cancel_event=cancel_event,
                prior_val_context=fold.get("prior_val_context"),
                prior_test_context=fold.get("prior_test_context"),
                transform_state=fold.get("transform_state"),
                split_policy=str(fold.get("split_policy", phase4_cfg["split_policy"])),
                horizon=target_horizon,
                train_clean_positions=fold.get("train_clean_positions"),
                val_clean_positions=fold.get("val_clean_positions"),
                test_clean_positions=fold.get("test_clean_positions"),
                val_start_pos=fold.get("val_start_pos"),
                test_start_pos=fold.get("test_start_pos"),
                f_train_target_ref_ts=fold.get("train_target_ref_ts"),
            )

            selected_state = fold_res.get("inner_transform_state") or fold["transform_state"]
            fitted_states.append(selected_state)
            eff_sets.append(selected_state["effective_feature_set"])
            if selected_state.get("feature_fallback_reason"):
                fb_reasons.append(selected_state["feature_fallback_reason"])

            best_fold_params = dict(fold_res["best_fold_params"])
            if strategy_id == "PureMLStrategy":
                best_fold_params.update({
                    "entry_threshold": float(params.get("entry_threshold", 0.45)),
                    "exit_threshold": float(params.get("exit_threshold", 0.35)),
                    "smooth_window": smooth_window,
                })
            else:
                best_fold_params.update({
                    "base_strategy": str(params.get("base_strategy", "MACrossover")),
                    "threshold": eval_threshold,
                    "smooth_window": smooth_window,
                })
            eval_oos = fold_res["eval_oos"]

            # Evaluate IS and OOS trading performance
            warmup_is = full_df.loc[full_df.index <= f_train_df.index.max()].copy()
            strat_is, _ = _build_ml_strategy(
                strategy_id, f_train_df, warmup_is, ticker, params, fold_res["is_probs"], fold_res["is_preds"]
            )
            bt_is = Backtest(
                f_train_df.copy(), strat_is, starting_cash=starting_capital, commission=commission_frac, slippage=slippage_frac,
                annualization_factor=ann_factor, annualization_basis=ann_basis, execution_mode=execution_mode,
                fractional_qty_allowed=fractional_qty_allowed,
                qty_step=qty_step,
                min_order_notional=min_order_notional,
                fallback_half_spread_bps=fallback_half_spread_bps,
            )
            bt_is.run()
            m_is = bt_is.cal_metrics()

            warmup_oos = full_df.loc[full_df.index <= f_test_df.index.max()].copy()
            strat_oos, _ = _build_ml_strategy(
                strategy_id, f_test_df, warmup_oos, ticker, params, fold_res["oos_probs"], fold_res["oos_preds"]
            )
            bt_oos = Backtest(
                f_test_df.copy(), strat_oos, starting_cash=starting_capital, commission=commission_frac, slippage=slippage_frac,
                annualization_factor=ann_factor, annualization_basis=ann_basis, execution_mode=execution_mode,
                fractional_qty_allowed=fractional_qty_allowed,
                qty_step=qty_step,
                min_order_notional=min_order_notional,
                fallback_half_spread_bps=fallback_half_spread_bps,
            )
            bt_oos.run()
            m_oos = bt_oos.cal_metrics()
            eq_oos = bt_oos.get_equity_dataframe()
            trades_oos_df = bt_oos.get_trades_dataframe()

            oos_return_chunks.append(eq_oos["equity"].astype(float).pct_change().fillna(0.0))
            oos_close_chunks.append(f_test_df["Close"].astype(float))

            total_oos_trades += int(len(trades_oos_df))
            if len(trades_oos_df) > 0:
                winning_oos_trades += int((trades_oos_df["net_pnl"] > 0).sum())

            is_s_fmt = format_series_timestamp(f_train_df.index.min(), interval=canon_interval, calendar=cal)
            is_e_fmt = format_series_timestamp(f_train_df.index.max(), interval=canon_interval, calendar=cal)
            oos_s_fmt = format_series_timestamp(f_test_df.index.min(), interval=canon_interval, calendar=cal)
            oos_e_fmt = format_series_timestamp(f_test_df.index.max(), interval=canon_interval, calendar=cal)

            fold_boundaries.append({
                "fold": idx,
                "start_date": oos_s_fmt["date"],
                "end_date": oos_e_fmt["date"],
                "start_timestamp": oos_s_fmt["timestamp"],
                "end_timestamp": oos_e_fmt["timestamp"],
                "start_exchange_date": oos_s_fmt["exchange_date"],
                "end_exchange_date": oos_e_fmt["exchange_date"],
            })
            fold_hpo_applied = bool(fold_res.get("hpo_applied", False))
            fold_hpo_meta: dict[str, Any] = {}
            if enable_hpo:
                fold_hpo_meta["val_bars"] = int(len(fold["X_val"])) if fold["X_val"] is not None else 0
                fold_hpo_meta["hpo_applied"] = fold_hpo_applied
                if not fold_hpo_applied:
                    fold_hpo_meta["hpo_fallback_reason"] = (
                        f"Insufficient fold rows for HPO "
                        f"(train={len(fold['X_train'])}, val={len(fold['X_val']) if fold['X_val'] is not None else 0})"
                    )
            fold_rows.append({
                "fold": idx,
                **({"pending_unfilled_final_signal": bt_oos.pending_unfilled_final_signal} if execution_mode == "next_bar_open" else {}),
                "is_start": is_s_fmt["date"],
                "is_end": is_e_fmt["date"],
                "oos_start": oos_s_fmt["date"],
                "oos_end": oos_e_fmt["date"],
                "is_start_timestamp": is_s_fmt["timestamp"],
                "is_end_timestamp": is_e_fmt["timestamp"],
                "oos_start_timestamp": oos_s_fmt["timestamp"],
                "oos_end_timestamp": oos_e_fmt["timestamp"],
                "is_days": int(len(f_train_df)),
                "oos_days": int(len(f_test_df)),
                "is_bars": int(len(f_train_df)),
                "oos_bars": int(len(f_test_df)),
                "best_params": best_fold_params,
                **fold_hpo_meta,
                "is_return": float(m_is["Total returns"]),
                "is_sharpe": float(m_is["Sharpe Ratio"]),
                "oos_return": float(m_oos["Total returns"]),
                "oos_sharpe": float(m_oos["Sharpe Ratio"]),
                "oos_max_drawdown": float(m_oos["Max drawdown"]),
                "oos_trades": int(len(trades_oos_df)),
                "oos_accuracy": float(eval_oos["Accuracy"]),
                "purged_train_to_val": int(fold.get("purged_train_to_val", 0)),
                "purged_val_to_test": int(fold.get("purged_val_to_test", purge_gap)),
                "effective_feature_set": selected_state["effective_feature_set"],
                "feature_fallback_reason": selected_state.get("feature_fallback_reason"),
            })

        _record_phase4_fitted_transforms(
            data_provenance, input_meta, fitted_states,
            cache=cache, ml_pipe=ml_pipe,
        )

        phase4_meta = {
            **prediction_horizon_details(ml_pipe.lookback_mode, target_horizon, canon_interval),
            "split_policy": phase4_cfg["split_policy"],
            "lookback_mode": phase4_cfg["lookback_mode"],
            "prediction_horizon_bars": target_horizon,
            "fundamental_lag_days": phase4_cfg["fundamental_lag_days"],
            "requested_feature_set": feature_set,
            "effective_feature_set": eff_sets[0] if eff_sets and len(set(eff_sets)) == 1 else (eff_sets or feature_set),
            "feature_fallback_reason": fb_reasons[0] if fb_reasons else None,
            "pit_disclosures": list(getattr(ml_pipe, "pit_disclosures", [])),
            "input_manifest_id": input_meta.get("input_manifest_id"),
            "fundamentals_snapshot_sha256": input_meta.get("fundamentals_snapshot_sha256"),
            "calendar_snapshot_sha256": input_meta.get("calendar_snapshot_sha256"),
        }

    # Stitch all chronological OOS slices into a single continuous equity curve
    stitched_rets = pd.concat(oos_return_chunks)
    stitched_close = pd.concat(oos_close_chunks)
    stitched_eq = starting_capital * (1.0 + stitched_rets).cumprod()
    stitched_peaks = stitched_eq.cummax()
    stitched_dd = (stitched_eq - stitched_peaks) / stitched_peaks

    bench_eq = starting_capital * (stitched_close / float(stitched_close.iloc[0]))
    bench_rets = bench_eq.pct_change().dropna()
    bench_sharpe = float(np.sqrt(ann_factor) * (bench_rets.mean() / bench_rets.std())) if bench_rets.std() > 0 else 0.0

    strat_bar_rets = stitched_eq.pct_change().dropna()
    stitched_sharpe = float(np.sqrt(ann_factor) * (strat_bar_rets.mean() / strat_bar_rets.std())) if strat_bar_rets.std() > 0 else 0.0
    stitched_return = float((stitched_eq.iloc[-1] - starting_capital) / starting_capital)
    bench_return = float((bench_eq.iloc[-1] - starting_capital) / starting_capital)
    stitched_max_dd = float(stitched_dd.min())

    # Contiguous elapsed-year CAGR for stitched curve
    try:
        s_t = pd.Timestamp(stitched_eq.index[0])
        e_t = pd.Timestamp(stitched_eq.index[-1])
        elapsed_years = max(0.0, (e_t - s_t).total_seconds() / (365.25 * 86400.0))
    except Exception:
        elapsed_years = 0.0
    if elapsed_years > 0 and (1.0 + stitched_return) > 0:
        stitched_ann_ret = annualize_return(stitched_return, 1.0 / elapsed_years)
    elif len(strat_bar_rets) > 0 and (1.0 + stitched_return) > 0:
        stitched_ann_ret = annualize_return(stitched_return, ann_factor / len(strat_bar_rets))
    else:
        stitched_ann_ret = 0.0

    is_mean_sharpe = float(np.mean([f["is_sharpe"] for f in fold_rows]))
    oos_mean_sharpe = float(np.mean([f["oos_sharpe"] for f in fold_rows]))
    wfe_sharpe = float(oos_mean_sharpe / is_mean_sharpe) if abs(is_mean_sharpe) > 1e-4 else None

    def mean_fold_return(prefix: str) -> float | None:
        values = []
        for fold in fold_rows:
            seconds = fold[f"{prefix}_end_timestamp"] - fold[f"{prefix}_start_timestamp"]
            if seconds <= 0:
                return None
            value = annualize_return(fold[f"{prefix}_return"], 365.25 * 86400 / seconds)
            if value is None:
                return None
            values.append(value / len(fold_rows))
        return sum(values)

    mean_is_ann = mean_fold_return("is")
    mean_oos_ann = mean_fold_return("oos")
    wfe_return = None
    if mean_is_ann is not None and mean_oos_ann is not None and abs(mean_is_ann) > 1e-4:
        wfe_return = mean_oos_ann / mean_is_ann

    stitched_curve = []
    for i, ts in enumerate(stitched_eq.index):
        tf = format_series_timestamp(ts, interval=canon_interval, calendar=cal)
        stitched_curve.append({
            "date": tf["date"],
            "timestamp": tf["timestamp"],
            "exchange_date": tf["exchange_date"],
            "equity": float(stitched_eq.iloc[i]),
            "benchmark_equity": float(bench_eq.iloc[i]),
            "drawdown": float(stitched_dd.iloc[i]),
        })

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    _emit(progress_cb, {"stage": "complete", "percent": 100, "message": f"Walk-Forward completed ({n_folds} folds) in {runtime_ms:.0f} ms"})

    resolved_base_params = (
        {**params, **resolve_effective_ml_params(strategy_id, params, kind="wfa")}
        if is_ml
        else dict(params)
    )
    return _sanitize_value({
        "metadata": {
            "dataset_id": dataset_id,
            "ticker": ticker,
            "strategy": strategy_id,
            "base_params": resolved_base_params,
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
            "mode": mode,
            "n_folds": n_folds,
            "train_ratio": train_ratio,
            "purge_gap": purge_gap,
            "purge_gap_bars": purge_gap,
            "target_horizon_bars": target_horizon,
            "optimize_metric": optimize_metric,
            "start_date": fold_rows[0]["oos_start"],
            "end_date": fold_rows[-1]["oos_end"],
            "simulated_oos_days": int(len(stitched_eq)),
            "simulated_oos_bars": int(len(stitched_eq)),
            "unit_label": unit_label,
            "starting_capital": starting_capital,
            "commission_pct": commission_pct,
            "slippage_bps": slippage_bps,
            "runtime_ms": runtime_ms,
            "data_provenance": data_provenance,
            **phase4_meta,
        },
        "stitched_metrics": {
            "total_return": stitched_return,
            "annualized_return": stitched_ann_ret,
            "sharpe_ratio": stitched_sharpe,
            "max_drawdown": stitched_max_dd,
            "win_rate": float(winning_oos_trades / total_oos_trades) if total_oos_trades > 0 else 0.0,
            "total_trades": total_oos_trades,
            "benchmark_return": bench_return,
            "benchmark_sharpe": bench_sharpe,
            "alpha": stitched_return - bench_return,
            "is_mean_sharpe": is_mean_sharpe,
            "oos_mean_sharpe": oos_mean_sharpe,
            "wfe_sharpe": wfe_sharpe,
            "wfe_return": wfe_return,
            "final_equity": float(stitched_eq.iloc[-1]),
        },
        "stitched_curve": stitched_curve,
        "fold_boundaries": fold_boundaries,
        "folds": fold_rows,
    })
