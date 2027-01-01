from __future__ import annotations

import itertools
import random
import threading
import time
from typing import Any, Callable

import numpy as np

from ensemble_models import ENSEMBLE_MODELS, TORCH_MODELS, TREE_MODELS, TreeRegimeClassifier
from preprocessing_pipeline import Pipeline
from torch_models import DeepRegimeClassifier

SEQUENTIAL_MODELS = {"lstm", "gru", "cnn1d", "transformer"}


def sample_trials(
    model_type: str,
    n_trials: int = 6,
    seed: int = 42,
    max_seq_len: int = 30,
) -> list[dict[str, Any]]:
    """
    Deterministically samples `n_trials` distinct PyTorch hyperparameter configurations.
    Trial 1 is always the baseline configuration so HPO can never underperform the default.
    """
    m = str(model_type).lower()
    is_seq = m in SEQUENTIAL_MODELS
    seq_choices = [s for s in (10, 20, 30) if s <= max_seq_len] or [min(10, max_seq_len)]

    baseline: dict[str, Any] = {
        "hidden_dim": 32,
        "learning_rate": 0.001,
        "dropout": 0.2,
        "num_layers": 1 if m in {"lstm", "gru", "transformer"} else 2,
        "filters": 32,
        "seq_len": min(20, max_seq_len) if is_seq else None,
    }

    hidden_opts = [16, 32, 64]
    lr_opts = [0.0005, 0.001, 0.003]
    drop_opts = [0.1, 0.2, 0.35]
    layer_opts = [1] if m == "cnn1d" else [1, 2]
    filter_opts = [16, 32, 64] if m == "cnn1d" else [32]
    seq_opts = seq_choices if is_seq else [None]

    all_combos = []
    for hd, lr, dr, nl, flt, sl in itertools.product(
        hidden_opts, lr_opts, drop_opts, layer_opts, filter_opts, seq_opts
    ):
        cfg = {
            "hidden_dim": hd,
            "learning_rate": lr,
            "dropout": dr,
            "num_layers": nl,
            "filters": flt,
            "seq_len": sl,
        }
        if cfg != baseline:
            all_combos.append(cfg)

    rng = random.Random(seed)
    rng.shuffle(all_combos)
    return [baseline] + all_combos[: max(0, n_trials - 1)]


def tune_pytorch_model(
    model_type: str,
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
    X_tune: np.ndarray,
    y_tune: np.ndarray,
    *,
    threshold: float = 0.22,
    smooth_window: int = 3,
    n_trials: int = 6,
    metric: str = "roc_auc",
    n_epochs: int = 60,
    patience: int = 12,
    seed: int = 42,
    progress_cb: Callable[[dict[str, Any]], None] | None = None,
    cancel_event: threading.Event | None = None,
    val_prev_ctx: np.ndarray | None = None,
    tune_prev_ctx: np.ndarray | None = None,
) -> dict[str, Any]:
    """
    Runs budgeted hyperparameter tuning for DeepRegimeClassifier strictly using:
    - Train split for gradient updates
    - Early-Stop Val split for early stopping
    - Separated Tune split for trial ranking (never touching Test)
    """
    m = str(model_type).lower()
    is_seq = m in SEQUENTIAL_MODELS
    max_seq = max(5, min(30, len(X_train) - 2))
    trials_cfg = sample_trials(m, n_trials=n_trials, seed=seed, max_seq_len=max_seq)

    minimize = metric == "log_loss"
    best_score = float("inf") if minimize else float("-inf")
    best_model: DeepRegimeClassifier | None = None
    best_params: dict[str, Any] = trials_cfg[0]
    best_trial_id = 1
    leaderboard: list[dict[str, Any]] = []

    total_trials = len(trials_cfg)
    for idx, cfg in enumerate(trials_cfg, start=1):
        if cancel_event is not None and cancel_event.is_set():
            raise RuntimeError("Job cancelled by user.")
        t0 = time.perf_counter()
        seq_len = int(cfg["seq_len"]) if cfg["seq_len"] is not None else 20

        if is_seq:
            X_tr_in, y_tr_in = Pipeline.create_sequences(X_train, y_train, seq_len=seq_len)
            if val_prev_ctx is not None and len(val_prev_ctx) >= seq_len - 1:
                val_ctx = val_prev_ctx
            else:
                val_ctx = X_train if len(X_train) >= seq_len - 1 else None
            X_val_in, y_val_in = Pipeline.create_sequences(
                X_val, y_val, seq_len=seq_len, prev_features_2d=val_ctx
            )
            if tune_prev_ctx is not None and len(tune_prev_ctx) >= seq_len - 1:
                tune_ctx = tune_prev_ctx
            else:
                tune_ctx = np.vstack([X_train, X_val])
            X_tune_in, y_tune_in = Pipeline.create_sequences(
                X_tune, y_tune, seq_len=seq_len, prev_features_2d=tune_ctx
            )
        else:
            X_tr_in, y_tr_in = X_train, y_train
            X_val_in, y_val_in = X_val, y_val
            X_tune_in, y_tune_in = X_tune, y_tune

        clf = DeepRegimeClassifier(
            model_name=m,
            input_dim=X_train.shape[1],
            seq_len=seq_len,
            hidden_dim=int(cfg["hidden_dim"]),
            num_layers=int(cfg["num_layers"]),
            dropout=float(cfg["dropout"]),
            learning_rate=float(cfg["learning_rate"]),
            n_epochs=n_epochs,
            patience=patience,
            filters=int(cfg["filters"]),
            nhead=4,
            class_weight="balanced",
            random_state=seed + idx - 1,
        )

        def _epoch_cb(ep: int, tot_ep: int, tr_l: float, v_l: float | None) -> None:
            if cancel_event is not None and cancel_event.is_set():
                raise RuntimeError("Job cancelled by user.")
            if progress_cb is not None and (ep == 1 or ep % 5 == 0 or ep == tot_ep):
                base_pct = 18 + int(56 * ((idx - 1 + ep / max(tot_ep, 1)) / total_trials))
                progress_cb({
                    "stage": "tuning",
                    "percent": min(74, base_pct),
                    "epoch": ep,
                    "total_epochs": tot_ep,
                    "train_loss": float(tr_l),
                    "val_loss": float(v_l) if v_l is not None else None,
                    "message": (
                        f"HPO Trial {idx}/{total_trials} · Epoch {ep}/{tot_ep}"
                        + (f" · val {v_l:.4f}" if v_l is not None else "")
                    ),
                })

        clf.fit(X_tr_in, y_tr_in, X_val=X_val_in, y_val=y_val_in, progress_callback=_epoch_cb)

        tune_probs = clf.predict_proba(X_tune_in).ravel()
        tune_preds = clf.predict(X_tune_in, threshold=threshold, smooth_window=smooth_window).ravel()
        eval_tune = clf.evaluate(y_tune_in, tune_preds, y_prob=tune_probs)

        score_map = {
            "roc_auc": float(eval_tune.get("ROC-AUC", 0.5)),
            "f1_score": float(eval_tune["F1-Score"]),
            "log_loss": float(eval_tune.get("Log Loss", 1.0)),
        }
        score = score_map.get(metric, score_map["roc_auc"])
        is_better = (score < best_score) if minimize else (score > best_score)
        if is_better or best_model is None:
            best_score = score
            best_model = clf
            best_params = dict(cfg)
            best_trial_id = idx

        leaderboard.append({
            "trial_id": idx,
            "is_best": False,
            "hidden_dim": int(cfg["hidden_dim"]),
            "learning_rate": float(cfg["learning_rate"]),
            "dropout": float(cfg["dropout"]),
            "num_layers": int(cfg["num_layers"]),
            "filters": int(cfg["filters"]) if m == "cnn1d" else None,
            "seq_len": seq_len if is_seq else None,
            "tune_roc_auc": float(eval_tune.get("ROC-AUC", 0.5)),
            "tune_f1": float(eval_tune["F1-Score"]),
            "tune_accuracy": float(eval_tune["Accuracy"]),
            "tune_log_loss": float(eval_tune.get("Log Loss", 0.0)),
            "score": float(score),
            "epochs_run": len(clf.train_loss_history),
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 1),
        })

    for row in leaderboard:
        row["is_best"] = row["trial_id"] == best_trial_id

    leaderboard.sort(key=lambda r: r["score"], reverse=not minimize)

    return {
        "hpo_family": "pytorch",
        "best_model": best_model,
        "best_params": best_params,
        "best_trial_id": best_trial_id,
        "best_score": float(best_score),
        "metric": metric,
        "trials": leaderboard,
    }


def sample_tree_trials(
    model_type: str,
    n_trials: int = 6,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """
    Deterministically samples `n_trials` tree hyperparameter configs.
    Trial 1 is always the baseline config so HPO can never underperform the default.
    """
    m = str(model_type).lower()
    if m not in TREE_MODELS:
        raise ValueError(f"sample_tree_trials only supports tree models, got '{model_type}'.")

    if m == "random_forest":
        baseline = {
            "n_estimators": 200,
            "max_depth": 6,
            "learning_rate": 0.05,
            "subsample": 1.0,
            "colsample_bytree": 0.85,
            "num_leaves": None,
            "min_samples_leaf": 5,
        }
        all_combos = []
        for ne, md, col, msl in itertools.product(
            [100, 200, 350],
            [4, 6, 10],
            [0.6, 0.85, 1.0],
            [2, 5, 12],
        ):
            cfg = {
                "n_estimators": ne,
                "max_depth": md,
                "learning_rate": 0.05,
                "subsample": 1.0,
                "colsample_bytree": col,
                "num_leaves": None,
                "min_samples_leaf": msl,
            }
            if cfg != baseline:
                all_combos.append(cfg)
    else:
        baseline = {
            "n_estimators": 200,
            "max_depth": 4,
            "learning_rate": 0.05,
            "subsample": 0.85,
            "colsample_bytree": 0.85,
            "num_leaves": 15 if m == "lightgbm" else None,
            "min_samples_leaf": 10 if m == "lightgbm" else None,
        }
        all_combos = []
        leaf_opts = [7, 15, 31] if m == "lightgbm" else [None]
        for md, lr, sub, col, nl in itertools.product(
            [3, 4, 6],
            [0.02, 0.05, 0.1],
            [0.7, 0.85, 1.0],
            [0.7, 0.85, 1.0],
            leaf_opts,
        ):
            cfg = {
                "n_estimators": 250,
                "max_depth": md,
                "learning_rate": lr,
                "subsample": sub,
                "colsample_bytree": col,
                "num_leaves": nl,
                "min_samples_leaf": 10 if m == "lightgbm" else None,
            }
            if cfg != baseline:
                all_combos.append(cfg)

    rng = random.Random(seed)
    rng.shuffle(all_combos)
    return [baseline] + all_combos[: max(0, n_trials - 1)]


def tune_tree_model(
    model_type: str,
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
    X_tune: np.ndarray,
    y_tune: np.ndarray,
    *,
    threshold: float = 0.5,
    smooth_window: int = 3,
    n_trials: int = 6,
    metric: str = "roc_auc",
    patience: int = 20,
    seed: int = 42,
    progress_cb: Callable[[dict[str, Any]], None] | None = None,
    cancel_event: threading.Event | None = None,
    val_prev_ctx: np.ndarray | None = None,
    tune_prev_ctx: np.ndarray | None = None,
) -> dict[str, Any]:
    """
    Runs separated-set HPO for XGBoost, LightGBM, or Random Forest using:
    - Train split for tree fitting
    - Val split for GBDT early stopping
    - Separated Tune split for trial ranking (Test remains untouched)
    """
    m = str(model_type).lower()
    trials_cfg = sample_tree_trials(m, n_trials=n_trials, seed=seed)
    minimize = metric == "log_loss"
    best_score = float("inf") if minimize else float("-inf")
    best_model: TreeRegimeClassifier | None = None
    best_params: dict[str, Any] = trials_cfg[0]
    best_trial_id = 1
    leaderboard: list[dict[str, Any]] = []

    total_trials = len(trials_cfg)
    for idx, cfg in enumerate(trials_cfg, start=1):
        if cancel_event is not None and cancel_event.is_set():
            raise RuntimeError("Job cancelled by user.")
        t0 = time.perf_counter()

        if progress_cb is not None:
            pct = 18 + int(56 * ((idx - 1) / max(total_trials, 1)))
            progress_cb({
                "stage": "tuning",
                "percent": min(74, pct),
                "message": f"Tree HPO Trial {idx}/{total_trials} ({m})...",
            })

        clf = TreeRegimeClassifier(
            model_name=m,
            n_estimators=int(cfg["n_estimators"]),
            max_depth=int(cfg["max_depth"]),
            learning_rate=float(cfg["learning_rate"]),
            subsample=float(cfg["subsample"]),
            colsample_bytree=float(cfg["colsample_bytree"]),
            num_leaves=int(cfg["num_leaves"]) if cfg["num_leaves"] is not None else 15,
            min_samples_leaf=int(cfg["min_samples_leaf"]) if cfg["min_samples_leaf"] is not None else 5,
            patience=patience,
            random_state=seed + idx - 1,
        )
        clf.fit(X_train, y_train, X_val=X_val, y_val=y_val)

        tune_probs = clf.predict_proba(X_tune).ravel()
        tune_preds = clf.predict(X_tune, threshold=threshold, smooth_window=smooth_window).ravel()
        eval_tune = clf.evaluate(y_tune, tune_preds, y_prob=tune_probs)

        score_map = {
            "roc_auc": float(eval_tune.get("ROC-AUC", 0.5)),
            "f1_score": float(eval_tune["F1-Score"]),
            "log_loss": float(eval_tune.get("Log Loss", 1.0)),
        }
        score = score_map.get(metric, score_map["roc_auc"])
        is_better = (score < best_score) if minimize else (score > best_score)
        if is_better or best_model is None:
            best_score = score
            best_model = clf
            best_params = dict(cfg)
            best_trial_id = idx

        leaderboard.append({
            "trial_id": idx,
            "is_best": False,
            "hpo_family": "tree",
            "n_estimators": int(cfg["n_estimators"]),
            "max_depth": int(cfg["max_depth"]),
            "learning_rate": float(cfg["learning_rate"]),
            "subsample": float(cfg["subsample"]),
            "colsample_bytree": float(cfg["colsample_bytree"]),
            "num_leaves": int(cfg["num_leaves"]) if cfg["num_leaves"] is not None else None,
            "min_samples_leaf": int(cfg["min_samples_leaf"]) if cfg["min_samples_leaf"] is not None else None,
            "best_iteration": clf.best_iteration,
            "tune_roc_auc": float(eval_tune.get("ROC-AUC", 0.5)),
            "tune_f1": float(eval_tune["F1-Score"]),
            "tune_accuracy": float(eval_tune["Accuracy"]),
            "tune_log_loss": float(eval_tune.get("Log Loss", 0.0)),
            "score": float(score),
            "epochs_run": clf.best_iteration or int(cfg["n_estimators"]),
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 1),
        })

    for row in leaderboard:
        row["is_best"] = row["trial_id"] == best_trial_id

    leaderboard.sort(key=lambda r: r["score"], reverse=not minimize)
    return {
        "hpo_family": "tree",
        "best_model": best_model,
        "best_params": best_params,
        "best_trial_id": best_trial_id,
        "best_score": float(best_score),
        "metric": metric,
        "trials": leaderboard,
    }
