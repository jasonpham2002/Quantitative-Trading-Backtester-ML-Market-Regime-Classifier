from __future__ import annotations

import threading
import time
import warnings
from typing import Any

import numpy as np
import pandas as pd

from backtester import Backtest
from engine import (
    JobCancelledError,
    ProgressCallback,
    _build_base_strategy,
    _check_cancel,
    _emit,
    _prior_scaled_context,
    _roc_auc_numpy,
    _sanitize_value,
    load_dataset,
)
from hpo import SEQUENTIAL_MODELS, tune_pytorch_model
from LogisticRegression import LogisticRegression
from preprocessing_pipeline import Pipeline
from strategy import MLHybridStrategy
from torch_models import DeepRegimeClassifier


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
) -> tuple[dict[str, Any], Backtest]:
    strat, _ = _build_base_strategy(strategy_id, target_df, warmup_df, ticker, params)
    bt = Backtest(
        target_df.copy(),
        strat,
        starting_cash=starting_capital,
        commission=commission_frac,
        slippage=slippage_frac,
    )
    bt.run()
    return bt.cal_metrics(), bt


def run_walk_forward_analysis(
    config: dict[str, Any],
    progress_cb: ProgressCallback | None = None,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    """
    Runs chronological Walk-Forward Analysis with rolling or expanding In-Sample (IS) windows,
    embargo purge gap, IS parameter optimization (or per-fold ML retraining), OOS evaluation,
    stitched OOS equity compounding, and Walk-Forward Efficiency (WFE).
    """
    t0 = time.perf_counter()
    _check_cancel(cancel_event)

    dataset_id = str(config.get("dataset_id", "SPY"))
    strategy_id = str(config.get("strategy", "MACrossover"))
    start_date = config.get("start_date")
    end_date = config.get("end_date")
    starting_capital = float(config.get("starting_capital", 100_000.0))
    commission_pct = float(config.get("commission_pct", 0.0))
    slippage_bps = float(config.get("slippage_bps", 0.0))
    mode = str(config.get("mode", "rolling")).lower()
    n_folds = int(config.get("n_folds", 5))
    train_ratio = float(config.get("train_ratio", 0.55))
    purge_gap = int(config.get("purge_gap", 5))
    optimize_metric = str(config.get("optimize_metric", "sharpe_ratio")).lower()
    params = dict(config.get("params") or {})

    if strategy_id not in {"MACrossover", "RSIMeanReversion", "MLHybridStrategy"}:
        raise ValueError(f"Unsupported Walk-Forward strategy '{strategy_id}'.")
    if mode not in {"rolling", "expanding"}:
        raise ValueError(f"Unsupported WFA mode '{mode}'. Use 'rolling' or 'expanding'.")
    if not (3 <= n_folds <= 8):
        raise ValueError(f"n_folds must be between 3 and 8 (got {n_folds}).")
    if not (0.35 <= train_ratio <= 0.75):
        raise ValueError(f"train_ratio must be between 0.35 and 0.75 (got {train_ratio}).")
    if not (0 <= purge_gap <= 20):
        raise ValueError(f"purge_gap must be between 0 and 20 (got {purge_gap}).")
    if optimize_metric not in {"sharpe_ratio", "total_return"}:
        raise ValueError(f"Unsupported optimize_metric '{optimize_metric}'.")

    _emit(progress_cb, {"stage": "loading", "percent": 6, "message": f"Loading {dataset_id} for Walk-Forward Analysis..."})
    ticker, full_df = load_dataset(dataset_id, start_date=start_date, end_date=end_date, progress_cb=progress_cb)
    _check_cancel(cancel_event)

    window_df = full_df.copy()
    if start_date:
        window_df = window_df.loc[window_df.index >= pd.Timestamp(start_date)]
    if end_date:
        window_df = window_df.loc[window_df.index <= pd.Timestamp(end_date)]
    if len(window_df) < 60:
        raise ValueError(f"Selected window has only {len(window_df)} trading days; WFA needs at least 60.")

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
                    strategy_id, is_df, warmup_is, ticker, cand, starting_capital, commission_frac, slippage_frac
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
                strategy_id, oos_df, warmup_oos, ticker, best_cand, starting_capital, commission_frac, slippage_frac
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

            fold_boundaries.append({
                "fold": k + 1,
                "start_date": oos_df.index.min().strftime("%Y-%m-%d"),
                "end_date": oos_df.index.max().strftime("%Y-%m-%d"),
            })
            fold_rows.append({
                "fold": k + 1,
                "is_start": is_df.index.min().strftime("%Y-%m-%d"),
                "is_end": is_df.index.max().strftime("%Y-%m-%d"),
                "oos_start": oos_df.index.min().strftime("%Y-%m-%d"),
                "oos_end": oos_df.index.max().strftime("%Y-%m-%d"),
                "is_days": int(len(is_df)),
                "oos_days": int(len(oos_df)),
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
        # MLHybridStrategy: per-fold retrain with strict zero-leakage scaling & purge gap
        base_name = str(params.get("base_strategy", "MACrossover"))
        model_type = str(params.get("model_type", "logistic_regression")).lower()
        default_feat = "basic" if model_type == "logistic_regression" else "extended"
        feature_set = str(params.get("feature_set", default_feat))
        threshold = float(params.get("threshold", 0.22))
        smooth_window = int(params.get("smooth_window", 3))
        is_torch = model_type != "logistic_regression"
        is_seq = model_type in SEQUENTIAL_MODELS

        ml_pipe = Pipeline(window_df.copy(), ticker=ticker, feature_set=feature_set)
        ml_pipe.generate_features()
        ml_pipe.generate_target(horizon=5)
        clean_df = ml_pipe.clean_and_prepare()
        if len(clean_df) < 80:
            raise ValueError(f"Only {len(clean_df)} clean rows remain after feature warmup; widen date range.")

        folds = ml_pipe.generate_walk_forward_splits(
            n_folds=n_folds,
            mode=mode,
            min_train_ratio=train_ratio,
            purge_gap=purge_gap,
            val_ratio=0.15 if is_torch else 0.0,
        )

        for idx, fold in enumerate(folds, start=1):
            _check_cancel(cancel_event)
            _emit(progress_cb, {
                "stage": "wfa",
                "percent": 14 + int(78 * (idx / len(folds))),
                "message": f"WFA Fold {idx}/{len(folds)} ({mode}): training {model_type}...",
            })

            X_tr, y_tr = fold["X_train"], fold["y_train"]
            X_val, y_val = fold["X_val"], fold["y_val"]
            X_te, y_te = fold["X_test"], fold["y_test"]
            f_train_df = fold["train_df"]
            f_test_df = fold["test_df"]

            if not is_torch:
                clf = LogisticRegression(
                    learning_rate=float(params.get("learning_rate", 0.05)),
                    n_epochs=int(params.get("n_epochs", 2000)),
                    class_weight="balanced",
                )
                clf.fit(X_tr, y_tr)
                is_preds = clf.predict(X_tr, threshold=threshold, smooth_window=smooth_window).ravel()
                oos_probs = clf.predict_proba(X_te).ravel()
                oos_preds = clf.predict(X_te, threshold=threshold, smooth_window=smooth_window).ravel()
                eval_oos = clf.evaluate(y_te, oos_preds)
                best_fold_params = {
                    "base_strategy": base_name,
                    "model_type": model_type,
                    "threshold": threshold,
                    "smooth_window": smooth_window,
                }
            else:
                seq_len = int(params.get("seq_len", 20))
                enable_hpo = bool(params.get("enable_hpo", False))
                if is_seq:
                    if len(X_tr) < seq_len + 1:
                        raise ValueError(f"Fold {idx} train split ({len(X_tr)}d) < seq_len ({seq_len}).")
                    X_tr_in, y_tr_in = Pipeline.create_sequences(X_tr, y_tr, seq_len=seq_len)
                    val_ctx = X_tr if (X_val is not None and len(X_tr) >= seq_len - 1) else None
                    X_val_in, y_val_in = (
                        Pipeline.create_sequences(X_val, y_val, seq_len=seq_len, prev_features_2d=val_ctx)
                        if X_val is not None else (None, None)
                    )
                    te_ctx = _prior_scaled_context(
                        ml_pipe.clean_df, ml_pipe.feature_names, f_train_df, f_test_df.index[0], seq_len
                    )
                    if te_ctx is None:
                        te_ctx = np.vstack([X_tr, X_val]) if X_val is not None else X_tr
                    X_te_in, y_te_in = Pipeline.create_sequences(X_te, y_te, seq_len=seq_len, prev_features_2d=te_ctx)
                else:
                    X_tr_in, y_tr_in = X_tr, y_tr
                    X_val_in, y_val_in = X_val, y_val
                    X_te_in, y_te_in = X_te, y_te

                if enable_hpo and X_val is not None and len(X_tr) >= 35 and len(X_val) >= 12:
                    # Carve tune set from end of training inside fold so OOS remains strictly untouched
                    split_t = max(15, int(len(X_tr) * 0.8))
                    tune_res = tune_pytorch_model(
                        model_type,
                        X_tr[:split_t], y_tr[:split_t],
                        X_tr[split_t:], y_tr[split_t:],
                        X_val, y_val,
                        threshold=threshold,
                        smooth_window=smooth_window,
                        n_trials=4,
                        n_epochs=min(40, int(params.get("torch_epochs", 50))),
                        patience=8,
                        cancel_event=cancel_event,
                    )
                    clf = tune_res["best_model"]
                    bp = tune_res["best_params"]
                    best_fold_params = {
                        "base_strategy": base_name,
                        "model_type": model_type,
                        "hidden_dim": int(bp["hidden_dim"]),
                        "lr": float(bp["learning_rate"]),
                        "seq_len": bp["seq_len"],
                    }
                    sl_win = int(bp.get("seq_len") or 20)
                    if is_seq:
                        X_tr_in, _ = Pipeline.create_sequences(X_tr, y_tr, seq_len=sl_win)
                        te_ctx = _prior_scaled_context(
                            ml_pipe.clean_df, ml_pipe.feature_names, f_train_df, f_test_df.index[0], sl_win
                        )
                        if te_ctx is None:
                            te_ctx = np.vstack([X_tr, X_val])
                        X_te_in, y_te_in = Pipeline.create_sequences(X_te, y_te, seq_len=sl_win, prev_features_2d=te_ctx)
                else:
                    clf = DeepRegimeClassifier(
                        model_name=model_type,
                        input_dim=X_tr.shape[1],
                        seq_len=seq_len,
                        hidden_dim=int(params.get("hidden_dim", 32)),
                        learning_rate=float(params.get("torch_lr", 0.001)),
                        n_epochs=int(params.get("torch_epochs", 50)),
                        patience=int(params.get("patience", 10)),
                        class_weight="balanced",
                    )
                    clf.fit(X_tr_in, y_tr_in, X_val=X_val_in, y_val=y_val_in)
                    best_fold_params = {
                        "base_strategy": base_name,
                        "model_type": model_type,
                        "hidden_dim": int(params.get("hidden_dim", 32)),
                        "seq_len": seq_len if is_seq else None,
                    }

                is_preds = clf.predict(X_tr_in, threshold=threshold, smooth_window=smooth_window).ravel()
                oos_probs = clf.predict_proba(X_te_in).ravel()
                oos_preds = clf.predict(X_te_in, threshold=threshold, smooth_window=smooth_window).ravel()
                eval_oos = clf.evaluate(y_te_in, oos_preds, y_prob=oos_probs)

            # Evaluate IS and OOS trading performance
            warmup_is = full_df.loc[full_df.index <= f_train_df.index.max()].copy()
            base_is, _ = _build_base_strategy(base_name, f_train_df, warmup_is, ticker, params)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                hyb_is = MLHybridStrategy(f_train_df.copy(), base_is, is_preds)
            bt_is = Backtest(f_train_df.copy(), hyb_is, starting_cash=starting_capital, commission=commission_frac, slippage=slippage_frac)
            bt_is.run()
            m_is = bt_is.cal_metrics()

            warmup_oos = full_df.loc[full_df.index <= f_test_df.index.max()].copy()
            base_oos, _ = _build_base_strategy(base_name, f_test_df, warmup_oos, ticker, params)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                hyb_oos = MLHybridStrategy(f_test_df.copy(), base_oos, oos_preds)
            bt_oos = Backtest(f_test_df.copy(), hyb_oos, starting_cash=starting_capital, commission=commission_frac, slippage=slippage_frac)
            bt_oos.run()
            m_oos = bt_oos.cal_metrics()
            eq_oos = bt_oos.get_equity_dataframe()
            trades_oos_df = bt_oos.get_trades_dataframe()

            oos_return_chunks.append(eq_oos["equity"].astype(float).pct_change().fillna(0.0))
            oos_close_chunks.append(f_test_df["Close"].astype(float))

            total_oos_trades += int(len(trades_oos_df))
            if len(trades_oos_df) > 0:
                winning_oos_trades += int((trades_oos_df["net_pnl"] > 0).sum())

            fold_boundaries.append({
                "fold": idx,
                "start_date": f_test_df.index.min().strftime("%Y-%m-%d"),
                "end_date": f_test_df.index.max().strftime("%Y-%m-%d"),
            })
            fold_rows.append({
                "fold": idx,
                "is_start": f_train_df.index.min().strftime("%Y-%m-%d"),
                "is_end": f_train_df.index.max().strftime("%Y-%m-%d"),
                "oos_start": f_test_df.index.min().strftime("%Y-%m-%d"),
                "oos_end": f_test_df.index.max().strftime("%Y-%m-%d"),
                "is_days": int(len(f_train_df)),
                "oos_days": int(len(f_test_df)),
                "best_params": best_fold_params,
                "is_return": float(m_is["Total returns"]),
                "is_sharpe": float(m_is["Sharpe Ratio"]),
                "oos_return": float(m_oos["Total returns"]),
                "oos_sharpe": float(m_oos["Sharpe Ratio"]),
                "oos_max_drawdown": float(m_oos["Max drawdown"]),
                "oos_trades": int(len(trades_oos_df)),
                "oos_accuracy": float(eval_oos["Accuracy"]),
            })

    # Stitch all chronological OOS slices into a single continuous equity curve
    stitched_rets = pd.concat(oos_return_chunks)
    stitched_close = pd.concat(oos_close_chunks)
    stitched_eq = starting_capital * (1.0 + stitched_rets).cumprod()
    stitched_peaks = stitched_eq.cummax()
    stitched_dd = (stitched_eq - stitched_peaks) / stitched_peaks

    bench_eq = starting_capital * (stitched_close / float(stitched_close.iloc[0]))
    bench_rets = bench_eq.pct_change().dropna()
    bench_sharpe = float(np.sqrt(252.0) * (bench_rets.mean() / bench_rets.std())) if bench_rets.std() > 0 else 0.0

    strat_daily = stitched_eq.pct_change().dropna()
    stitched_sharpe = float(np.sqrt(252.0) * (strat_daily.mean() / strat_daily.std())) if strat_daily.std() > 0 else 0.0
    stitched_return = float((stitched_eq.iloc[-1] - starting_capital) / starting_capital)
    bench_return = float((bench_eq.iloc[-1] - starting_capital) / starting_capital)
    stitched_max_dd = float(stitched_dd.min())

    is_mean_sharpe = float(np.mean([f["is_sharpe"] for f in fold_rows]))
    oos_mean_sharpe = float(np.mean([f["oos_sharpe"] for f in fold_rows]))
    wfe_sharpe = float(oos_mean_sharpe / is_mean_sharpe) if abs(is_mean_sharpe) > 1e-4 else None

    is_ann_returns = [
        ((1.0 + f["is_return"]) ** (252.0 / max(1, f["is_days"])) - 1.0)
        for f in fold_rows
        if (1.0 + f["is_return"]) > 0
    ]
    oos_ann_returns = [
        ((1.0 + f["oos_return"]) ** (252.0 / max(1, f["oos_days"])) - 1.0)
        for f in fold_rows
        if (1.0 + f["oos_return"]) > 0
    ]
    mean_is_ann = float(np.mean(is_ann_returns)) if is_ann_returns else 0.0
    mean_oos_ann = float(np.mean(oos_ann_returns)) if oos_ann_returns else 0.0
    wfe_return = float(mean_oos_ann / mean_is_ann) if abs(mean_is_ann) > 1e-4 else None

    stitched_curve = [
        {
            "date": ts.strftime("%Y-%m-%d") if hasattr(ts, "strftime") else str(ts)[:10],
            "equity": float(stitched_eq.iloc[i]),
            "benchmark_equity": float(bench_eq.iloc[i]),
            "drawdown": float(stitched_dd.iloc[i]),
        }
        for i, ts in enumerate(stitched_eq.index)
    ]

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    _emit(progress_cb, {"stage": "complete", "percent": 100, "message": f"Walk-Forward completed ({n_folds} folds) in {runtime_ms:.0f} ms"})

    return _sanitize_value({
        "metadata": {
            "dataset_id": dataset_id,
            "ticker": ticker,
            "strategy": strategy_id,
            "mode": mode,
            "n_folds": n_folds,
            "train_ratio": train_ratio,
            "purge_gap": purge_gap,
            "optimize_metric": optimize_metric,
            "start_date": fold_rows[0]["oos_start"],
            "end_date": fold_rows[-1]["oos_end"],
            "simulated_oos_days": int(len(stitched_eq)),
            "starting_capital": starting_capital,
            "commission_pct": commission_pct,
            "slippage_bps": slippage_bps,
            "runtime_ms": runtime_ms,
        },
        "stitched_metrics": {
            "total_return": stitched_return,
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
