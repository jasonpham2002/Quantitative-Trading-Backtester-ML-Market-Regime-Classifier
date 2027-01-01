from __future__ import annotations

import os
import threading
from typing import Any, Callable

# Prevent macOS Apple Silicon double-libomp abort when PyTorch + XGBoost/LightGBM share a process.
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")
os.environ.setdefault("OMP_NUM_THREADS", "1")

import numpy as np
from sklearn.ensemble import RandomForestClassifier

from LogisticRegression import LogisticRegression
from preprocessing_pipeline import Pipeline
from torch_models import DeepRegimeClassifier

TREE_MODELS = {"xgboost", "lightgbm", "random_forest"}
ENSEMBLE_MODELS = {"voting_ensemble"}
TORCH_MODELS = {"mlp", "lstm", "gru", "cnn1d", "transformer"}
SEQUENTIAL_MODELS = {"lstm", "gru", "cnn1d", "transformer"}
ALL_INDIVIDUAL_MODELS = (
    "logistic_regression",
    "xgboost",
    "lightgbm",
    "random_forest",
    "mlp",
    "lstm",
    "gru",
    "cnn1d",
    "transformer",
)

MODEL_LABELS: dict[str, str] = {
    "logistic_regression": "Logistic Regression (NumPy)",
    "xgboost": "XGBoost (GBDT)",
    "lightgbm": "LightGBM (GBDT)",
    "random_forest": "Random Forest (Ensemble)",
    "voting_ensemble": "Soft-Voting Meta-Ensemble",
    "mlp": "MLP (PyTorch)",
    "lstm": "LSTM (PyTorch)",
    "gru": "GRU (PyTorch)",
    "cnn1d": "1D-CNN (PyTorch)",
    "transformer": "Transformer (PyTorch)",
}


def _smooth_and_threshold(probs: np.ndarray, threshold: float, smooth_window: int | None) -> np.ndarray:
    p = np.asarray(probs, dtype=float).ravel()
    if smooth_window is not None and smooth_window > 1 and len(p) > 0:
        p = np.array([
            np.mean(p[max(0, i - smooth_window + 1):i + 1])
            for i in range(len(p))
        ])
    return (p >= threshold).astype(int).reshape(-1, 1)


def _roc_auc_np(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    y_t = np.asarray(y_true).ravel()
    p = np.asarray(y_prob, dtype=float).ravel()
    n_pos = int(np.sum(y_t == 1))
    n_neg = int(np.sum(y_t == 0))
    if n_pos == 0 or n_neg == 0:
        return 0.5
    desc_idx = np.argsort(-p)
    y_sorted = y_t[desc_idx]
    p_sorted = p[desc_idx]
    distinct = np.where(np.diff(p_sorted))[0]
    thresh = np.r_[distinct, len(y_sorted) - 1]
    tps = np.r_[0, np.cumsum(y_sorted == 1)[thresh]]
    fps = np.r_[0, np.cumsum(y_sorted == 0)[thresh]]
    fpr = fps / n_neg
    tpr = tps / n_pos
    return float(np.sum(0.5 * (tpr[1:] + tpr[:-1]) * (fpr[1:] - fpr[:-1])))


def _evaluate_binary(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    y_prob: np.ndarray | None = None,
) -> dict[str, Any]:
    y_t = np.asarray(y_true).ravel().astype(int)
    y_p = np.asarray(y_pred).ravel().astype(int)
    tp = int(np.sum((y_t == 1) & (y_p == 1)))
    fp = int(np.sum((y_t == 0) & (y_p == 1)))
    fn = int(np.sum((y_t == 1) & (y_p == 0)))
    tn = int(np.sum((y_t == 0) & (y_p == 0)))
    cm = np.array([[tn, fp], [fn, tp]])

    acc = float(np.mean(y_t == y_p)) if len(y_t) > 0 else 0.0
    prec = float(tp / (tp + fp)) if (tp + fp) > 0 else 0.0
    rec = float(tp / (tp + fn)) if (tp + fn) > 0 else 0.0
    f1 = float((2.0 * prec * rec) / (prec + rec)) if (prec + rec) > 0 else 0.0
    base_acc = float(np.mean(y_t == 1)) if len(y_t) > 0 else 0.0

    out: dict[str, Any] = {
        "Accuracy": acc,
        "Precision": prec,
        "Recall": rec,
        "F1-Score": f1,
        "Baseline (Always Bullish)": base_acc,
        "Confusion Matrix": cm,
    }
    if y_prob is not None:
        p = np.clip(np.asarray(y_prob, dtype=float).ravel(), 1e-15, 1.0 - 1e-15)
        out["ROC-AUC"] = _roc_auc_np(y_t, p)
        out["Log Loss"] = float(-np.mean(y_t * np.log(p) + (1.0 - y_t) * np.log(1.0 - p))) if len(y_t) > 0 else 0.0
    return out


class TreeRegimeClassifier:
    """
    Unified regime classifier for XGBoost, LightGBM, and Random Forest matching the
    LogisticRegression / DeepRegimeClassifier interface (fit, predict_proba, predict, evaluate).
    """

    def __init__(
        self,
        model_name: str = "xgboost",
        *,
        n_estimators: int = 200,
        max_depth: int = 4,
        learning_rate: float = 0.05,
        subsample: float = 0.85,
        colsample_bytree: float = 0.85,
        reg_lambda: float = 2.0,
        num_leaves: int = 15,
        min_samples_leaf: int = 5,
        patience: int = 20,
        random_state: int = 42,
    ):
        self.model_name = str(model_name).lower()
        if self.model_name not in TREE_MODELS:
            raise ValueError(f"Unsupported tree model '{model_name}'. Expected one of {sorted(TREE_MODELS)}.")

        self.n_estimators = int(n_estimators)
        self.max_depth = int(max_depth)
        self.learning_rate = float(learning_rate)
        self.subsample = float(subsample)
        self.colsample_bytree = float(colsample_bytree)
        self.reg_lambda = float(reg_lambda)
        self.num_leaves = int(num_leaves)
        self.min_samples_leaf = int(min_samples_leaf)
        self.patience = int(patience)
        self.random_state = int(random_state)

        self.model: Any = None
        self.device = "cpu (tree ensemble)"
        self._constant_prob: float | None = None
        self.train_loss_history: list[float] = []
        self.val_loss_history: list[float] = []
        self.cost_history: list[float] = []
        self.feature_importances_: np.ndarray | None = None
        self.best_iteration: int | None = None
        self.is_fitted = False

    def fit(
        self,
        X_train: np.ndarray,
        y_train: np.ndarray,
        X_val: np.ndarray | None = None,
        y_val: np.ndarray | None = None,
        progress_callback: Callable[[int, int, float, float | None], None] | None = None,
    ) -> "TreeRegimeClassifier":
        X_tr = np.asarray(X_train, dtype=float)
        y_tr = np.asarray(y_train).ravel().astype(int)
        n_features = X_tr.shape[1]

        self.train_loss_history = []
        self.val_loss_history = []
        self.cost_history = []
        self.best_iteration = None
        self._constant_prob = None

        n_pos = int(np.sum(y_tr == 1))
        n_neg = int(np.sum(y_tr == 0))
        if n_pos == 0 or n_neg == 0:
            self._constant_prob = 1.0 if n_pos > 0 else 0.0
            self.feature_importances_ = np.full(n_features, 1.0 / max(n_features, 1), dtype=float)
            self.is_fitted = True
            return self

        pos_weight = float(n_neg / max(n_pos, 1))
        has_valid_val = (
            X_val is not None
            and y_val is not None
            and len(X_val) > 0
            and len(np.unique(np.asarray(y_val).ravel().astype(int))) >= 2
        )
        X_v = np.asarray(X_val, dtype=float) if has_valid_val else None
        y_v = np.asarray(y_val).ravel().astype(int) if has_valid_val else None

        if self.model_name == "xgboost":
            from xgboost import XGBClassifier

            early_stop = self.patience if (has_valid_val and self.patience > 0) else None
            clf = XGBClassifier(
                n_estimators=self.n_estimators,
                max_depth=self.max_depth,
                learning_rate=self.learning_rate,
                subsample=self.subsample,
                colsample_bytree=self.colsample_bytree,
                reg_lambda=self.reg_lambda,
                scale_pos_weight=pos_weight,
                objective="binary:logistic",
                eval_metric="logloss",
                early_stopping_rounds=early_stop,
                importance_type="gain",
                random_state=self.random_state,
                n_jobs=1,
            )
            eval_set = [(X_tr, y_tr), (X_v, y_v)] if has_valid_val else [(X_tr, y_tr)]
            clf.fit(X_tr, y_tr, eval_set=eval_set, verbose=False)

            res = clf.evals_result()
            tr_losses = [float(x) for x in res.get("validation_0", {}).get("logloss", [])]
            val_losses = [float(x) for x in res.get("validation_1", {}).get("logloss", [])]
            self.train_loss_history = tr_losses
            self.val_loss_history = val_losses
            self.cost_history = tr_losses
            best_it = getattr(clf, "best_iteration", None)
            self.best_iteration = int(best_it + 1) if best_it is not None else len(tr_losses)

            raw_imp = np.asarray(clf.feature_importances_, dtype=float)
            self.model = clf

        elif self.model_name == "lightgbm":
            import lightgbm as lgb

            eff_leaves = max(4, min(self.num_leaves, 2 ** max(2, self.max_depth)))
            clf = lgb.LGBMClassifier(
                n_estimators=self.n_estimators,
                max_depth=self.max_depth,
                num_leaves=eff_leaves,
                learning_rate=self.learning_rate,
                subsample=self.subsample,
                subsample_freq=1 if self.subsample < 1.0 else 0,
                colsample_bytree=self.colsample_bytree,
                reg_lambda=self.reg_lambda,
                scale_pos_weight=pos_weight,
                min_child_samples=max(5, self.min_samples_leaf),
                random_state=self.random_state,
                n_jobs=1,
                verbose=-1,
            )
            callbacks = [lgb.log_evaluation(period=0)]
            if has_valid_val:
                if self.patience > 0:
                    callbacks.append(lgb.early_stopping(stopping_rounds=self.patience, verbose=False))
                eval_X = (X_tr, X_v)
                eval_y = (y_tr, y_v)
                eval_names = ["train", "val"]
            else:
                eval_X = (X_tr,)
                eval_y = (y_tr,)
                eval_names = ["train"]

            try:
                clf.fit(
                    X_tr,
                    y_tr,
                    eval_X=eval_X,
                    eval_y=eval_y,
                    eval_names=eval_names,
                    eval_metric="binary_logloss",
                    callbacks=callbacks,
                )
            except TypeError:
                eval_set = list(zip(eval_X, eval_y))
                clf.fit(
                    X_tr,
                    y_tr,
                    eval_set=eval_set,
                    eval_names=eval_names,
                    eval_metric="binary_logloss",
                    callbacks=callbacks,
                )
            res = getattr(clf, "evals_result_", {}) or {}
            tr_losses = [float(x) for x in res.get("train", {}).get("binary_logloss", [])]
            val_losses = [float(x) for x in res.get("val", {}).get("binary_logloss", [])]
            self.train_loss_history = tr_losses
            self.val_loss_history = val_losses
            self.cost_history = tr_losses
            best_it = getattr(clf, "best_iteration_", None)
            self.best_iteration = int(best_it) if (best_it is not None and best_it > 0) else len(tr_losses)

            try:
                raw_imp = np.asarray(clf.booster_.feature_importance(importance_type="gain"), dtype=float)
            except Exception:
                raw_imp = np.asarray(clf.feature_importances_, dtype=float)
            self.model = clf

        else:  # random_forest
            clf = RandomForestClassifier(
                n_estimators=self.n_estimators,
                max_depth=self.max_depth if self.max_depth > 0 else None,
                min_samples_leaf=max(1, self.min_samples_leaf),
                max_features=max(0.1, min(1.0, self.colsample_bytree)),
                class_weight="balanced",
                random_state=self.random_state,
                n_jobs=1,
            )
            clf.fit(X_tr, y_tr)
            raw_imp = np.asarray(clf.feature_importances_, dtype=float)
            self.model = clf
            self.best_iteration = self.n_estimators

        imp_sum = float(np.sum(raw_imp))
        if imp_sum > 0 and len(raw_imp) == n_features:
            self.feature_importances_ = raw_imp / imp_sum
        else:
            self.feature_importances_ = np.full(n_features, 1.0 / max(n_features, 1), dtype=float)

        self.is_fitted = True
        if progress_callback is not None and self.train_loss_history:
            last_tr = self.train_loss_history[-1]
            last_v = self.val_loss_history[-1] if self.val_loss_history else None
            progress_callback(len(self.train_loss_history), self.n_estimators, last_tr, last_v)
        return self

    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        X_arr = np.asarray(X, dtype=float)
        if X_arr.shape[0] == 0:
            return np.empty((0, 1), dtype=float)
        if self._constant_prob is not None:
            return np.full((len(X_arr), 1), self._constant_prob, dtype=float)
        probs = self.model.predict_proba(X_arr)
        if probs.ndim == 2 and probs.shape[1] >= 2:
            p1 = probs[:, 1]
        else:
            p1 = probs.ravel()
        return np.clip(p1, 0.0, 1.0).reshape(-1, 1)

    def predict(self, X: np.ndarray, threshold: float = 0.5, smooth_window: int = 1) -> np.ndarray:
        return _smooth_and_threshold(self.predict_proba(X), threshold=threshold, smooth_window=smooth_window)

    def evaluate(self, y_true: np.ndarray, y_pred: np.ndarray, y_prob: np.ndarray | None = None) -> dict[str, Any]:
        return _evaluate_binary(y_true, y_pred, y_prob=y_prob)


def _create_member_sequences(
    X_target: np.ndarray,
    y_target: np.ndarray | None,
    seq_len: int,
    prev_ctx: np.ndarray | None,
) -> tuple[np.ndarray, np.ndarray | None] | np.ndarray:
    """Builds 3D sequences aligned 1-to-1 with X_target, padding context safely on tiny slices."""
    X_arr = np.asanyarray(X_target, dtype=float)
    n, f = X_arr.shape
    need = max(0, seq_len - 1)
    if need == 0:
        ctx = np.empty((0, f), dtype=float)
    elif prev_ctx is not None and len(prev_ctx) >= need:
        ctx = np.asarray(prev_ctx, dtype=float)[-need:]
    elif prev_ctx is not None and len(prev_ctx) > 0:
        pad = np.repeat(np.asarray(prev_ctx, dtype=float)[:1], need - len(prev_ctx), axis=0)
        ctx = np.vstack([pad, np.asarray(prev_ctx, dtype=float)])
    elif n > 0:
        ctx = np.repeat(X_arr[:1], need, axis=0)
    else:
        ctx = np.empty((0, f), dtype=float)
    return Pipeline.create_sequences(X_arr, y_target, seq_len=seq_len, prev_features_2d=ctx if need > 0 else None)


def build_individual_classifier(model_type: str, input_dim: int, params: dict[str, Any]) -> Any:
    """Instantiates any non-voting individual classifier consistently from config params."""
    m = str(model_type).lower()
    if m == "logistic_regression":
        return LogisticRegression(
            learning_rate=float(params.get("learning_rate", 0.05)),
            n_epochs=int(params.get("n_epochs", 3000)),
            class_weight="balanced",
        )
    if m in TREE_MODELS:
        default_depth = 6 if m == "random_forest" else 4
        return TreeRegimeClassifier(
            model_name=m,
            n_estimators=int(params.get("tree_n_estimators", 200)),
            max_depth=int(params.get("tree_max_depth", default_depth)),
            learning_rate=float(params.get("tree_lr", 0.05)),
            subsample=float(params.get("tree_subsample", 0.85)),
            colsample_bytree=float(params.get("tree_colsample", 0.85)),
            num_leaves=int(params.get("lgb_num_leaves", 15)),
            min_samples_leaf=int(params.get("rf_min_samples_leaf", 5)),
            patience=int(params.get("tree_patience", 20)),
            random_state=int(params.get("random_state", 42)),
        )
    if m in TORCH_MODELS:
        return DeepRegimeClassifier(
            model_name=m,
            input_dim=input_dim,
            seq_len=int(params.get("seq_len", 20)),
            hidden_dim=int(params.get("hidden_dim", 32)),
            num_layers=int(params.get("num_layers", 1 if m in {"lstm", "gru", "transformer"} else 2)),
            dropout=float(params.get("dropout", 0.2)),
            learning_rate=float(params.get("torch_lr", 0.001)),
            n_epochs=int(params.get("torch_epochs", 80)),
            patience=int(params.get("patience", 15)),
            filters=int(params.get("filters", 32)),
            nhead=4,
            class_weight="balanced",
            random_state=int(params.get("random_state", 42)),
        )
    raise ValueError(f"Unsupported ensemble member model '{model_type}'.")


class SoftVotingRegimeEnsemble:
    """
    Soft-voting meta-ensemble combining 2+ heterogeneous classifiers (tabular and/or PyTorch)
    using equal or zero-leakage validation-AUC weighting.
    """

    def __init__(
        self,
        member_models: list[str] | None = None,
        weighting: str = "val_auc",
    ):
        raw_members = list(member_models or ["xgboost", "lightgbm", "logistic_regression"])
        # Preserve user order while deduplicating
        deduped = list(dict.fromkeys(str(m).lower() for m in raw_members))
        invalid = [m for m in deduped if m not in ALL_INDIVIDUAL_MODELS]
        if invalid:
            raise ValueError(f"Unsupported ensemble member(s): {invalid}")
        if len(deduped) < 2:
            raise ValueError("Soft-Voting Meta-Ensemble requires at least 2 distinct member models.")

        w_mode = str(weighting).lower()
        if w_mode not in {"equal", "val_auc"}:
            raise ValueError(f"Unsupported ensemble weighting '{weighting}'. Use 'equal' or 'val_auc'.")

        self.member_models = deduped
        self.weighting = w_mode
        self.fitted_members: list[dict[str, Any]] = []
        self.device = "cpu"
        self.train_loss_history: list[float] = []
        self.val_loss_history: list[float] = []
        self._default_prev_ctx: np.ndarray | None = None
        self.is_fitted = False

    def fit_members(
        self,
        X_train: np.ndarray,
        y_train: np.ndarray,
        X_val: np.ndarray | None,
        y_val: np.ndarray | None,
        *,
        params: dict[str, Any],
        progress_callback: Callable[[int, int, str], None] | None = None,
        cancel_event: threading.Event | None = None,
        val_prev_ctx: np.ndarray | None = None,
    ) -> "SoftVotingRegimeEnsemble":
        X_tr = np.asanyarray(X_train, dtype=float)
        y_tr = np.asarray(y_train).ravel().astype(int)
        has_val = X_val is not None and y_val is not None and len(X_val) > 0
        X_v = np.asanyarray(X_val, dtype=float) if has_val else None
        y_v = np.asarray(y_val).ravel().astype(int) if has_val else None

        n_members = len(self.member_models)
        self.fitted_members = []
        seq_len = int(params.get("seq_len", 20))
        devices: list[str] = []

        for idx, m_type in enumerate(self.member_models, start=1):
            if cancel_event is not None and cancel_event.is_set():
                raise RuntimeError("Job cancelled by user.")
            if progress_callback is not None:
                progress_callback(idx, n_members, MODEL_LABELS.get(m_type, m_type))

            clf = build_individual_classifier(m_type, input_dim=X_tr.shape[1], params=params)
            if m_type in SEQUENTIAL_MODELS:
                if len(X_tr) < seq_len + 1:
                    raise ValueError(
                        f"Ensemble member '{m_type}' needs at least {seq_len + 1} training rows (got {len(X_tr)})."
                    )
                X_tr_in, y_tr_in = Pipeline.create_sequences(X_tr, y_tr, seq_len=seq_len)
                if has_val:
                    v_ctx = val_prev_ctx if (val_prev_ctx is not None and len(val_prev_ctx) >= seq_len - 1) else X_tr
                    X_val_in, y_val_in = _create_member_sequences(X_v, y_v, seq_len=seq_len, prev_ctx=v_ctx)
                else:
                    X_val_in, y_val_in = None, None
                clf.fit(X_tr_in, y_tr_in, X_val=X_val_in, y_val=y_val_in)
                val_probs = clf.predict_proba(X_val_in).ravel() if has_val else np.empty(0)
            elif m_type in TORCH_MODELS or m_type in {"xgboost", "lightgbm"}:
                clf.fit(X_tr, y_tr, X_val=X_v, y_val=y_v)
                val_probs = clf.predict_proba(X_v).ravel() if has_val else np.empty(0)
            else:
                clf.fit(X_tr, y_tr)
                val_probs = clf.predict_proba(X_v).ravel() if has_val else np.empty(0)

            val_auc = _roc_auc_np(y_v, val_probs) if has_val else 0.5
            devices.append(str(getattr(clf, "device", "cpu")))
            self.fitted_members.append({
                "model_type": m_type,
                "label": MODEL_LABELS.get(m_type, m_type),
                "model": clf,
                "seq_len": seq_len if m_type in SEQUENTIAL_MODELS else None,
                "val_auc": float(val_auc),
                "weight": 1.0 / n_members,
            })

        if self.weighting == "val_auc" and has_val and y_v is not None and len(np.unique(y_v)) >= 2:
            raw_w = np.array([max(m["val_auc"] - 0.5, 0.01) for m in self.fitted_members], dtype=float)
            norm_w = raw_w / float(np.sum(raw_w))
            for m_info, w in zip(self.fitted_members, norm_w):
                m_info["weight"] = float(w)
        else:
            for m_info in self.fitted_members:
                m_info["weight"] = float(1.0 / n_members)

        self.device = ", ".join(dict.fromkeys(devices)) if devices else "cpu"
        self.is_fitted = True
        return self

    def predict_member_probs(
        self,
        X_2d: np.ndarray,
        prev_ctx_2d: np.ndarray | None = None,
    ) -> dict[str, np.ndarray]:
        X_arr = np.asanyarray(X_2d, dtype=float)
        if prev_ctx_2d is not None:
            self._default_prev_ctx = np.asarray(prev_ctx_2d, dtype=float)
        ctx = prev_ctx_2d if prev_ctx_2d is not None else self._default_prev_ctx

        out: dict[str, np.ndarray] = {}
        for m_info in self.fitted_members:
            m_type = m_info["model_type"]
            clf = m_info["model"]
            if m_type in SEQUENTIAL_MODELS:
                seq_in = _create_member_sequences(X_arr, None, seq_len=int(m_info["seq_len"]), prev_ctx=ctx)
                probs = np.asarray(clf.predict_proba(seq_in), dtype=float).ravel()
            else:
                probs = np.asarray(clf.predict_proba(X_arr), dtype=float).ravel()
            out[m_type] = np.clip(probs, 0.0, 1.0)
        return out

    def predict_proba(self, X_2d: np.ndarray, prev_ctx_2d: np.ndarray | None = None) -> np.ndarray:
        member_probs = self.predict_member_probs(X_2d, prev_ctx_2d=prev_ctx_2d)
        n = len(X_2d)
        blended = np.zeros(n, dtype=float)
        for m_info in self.fitted_members:
            blended += m_info["weight"] * member_probs[m_info["model_type"]]
        return np.clip(blended, 0.0, 1.0).reshape(-1, 1)

    def predict(
        self,
        X_2d: np.ndarray,
        threshold: float = 0.5,
        smooth_window: int = 1,
        prev_ctx_2d: np.ndarray | None = None,
    ) -> np.ndarray:
        probs = self.predict_proba(X_2d, prev_ctx_2d=prev_ctx_2d)
        return _smooth_and_threshold(probs, threshold=threshold, smooth_window=smooth_window)

    def evaluate(self, y_true: np.ndarray, y_pred: np.ndarray, y_prob: np.ndarray | None = None) -> dict[str, Any]:
        return _evaluate_binary(y_true, y_pred, y_prob=y_prob)

    def get_member_summary(
        self,
        X_test_2d: np.ndarray,
        y_test: np.ndarray,
        threshold: float,
        smooth_window: int,
        prev_ctx_2d: np.ndarray | None = None,
    ) -> dict[str, Any]:
        yt = np.asarray(y_test).ravel().astype(int)
        member_probs = self.predict_member_probs(X_test_2d, prev_ctx_2d=prev_ctx_2d)
        blended_probs = self.predict_proba(X_test_2d, prev_ctx_2d=prev_ctx_2d).ravel()
        blended_preds = _smooth_and_threshold(blended_probs, threshold=threshold, smooth_window=smooth_window).ravel()

        member_rows: list[dict[str, Any]] = []
        binary_cols: list[np.ndarray] = []
        prob_cols: list[np.ndarray] = []

        for m_info in self.fitted_members:
            m_type = m_info["model_type"]
            p = member_probs[m_type]
            pred = _smooth_and_threshold(p, threshold=threshold, smooth_window=smooth_window).ravel()
            ev = _evaluate_binary(yt, pred, y_prob=p)
            binary_cols.append(pred)
            prob_cols.append(p)
            member_rows.append({
                "model_type": m_type,
                "label": m_info["label"],
                "weight": float(m_info["weight"]),
                "val_auc": float(m_info["val_auc"]),
                "test_auc": float(ev.get("ROC-AUC", 0.5)),
                "test_accuracy": float(ev["Accuracy"]),
                "test_f1": float(ev["F1-Score"]),
            })

        agreement_rate = 1.0
        if len(binary_cols) >= 2 and len(yt) > 0:
            mat_b = np.column_stack(binary_cols)
            agreement_rate = float(np.mean(np.all(mat_b == mat_b[:, :1], axis=1)))

        pairwise_corr = 1.0
        if len(prob_cols) >= 2 and len(yt) >= 3:
            corrs: list[float] = []
            for i in range(len(prob_cols)):
                for j in range(i + 1, len(prob_cols)):
                    if float(np.std(prob_cols[i])) > 1e-12 and float(np.std(prob_cols[j])) > 1e-12:
                        c = float(np.corrcoef(prob_cols[i], prob_cols[j])[0, 1])
                        if np.isfinite(c):
                            corrs.append(c)
            if corrs:
                pairwise_corr = float(np.mean(corrs))

        ensemble_eval = _evaluate_binary(yt, blended_preds, y_prob=blended_probs)
        return {
            "weighting": self.weighting,
            "agreement_rate": round(agreement_rate, 4),
            "pairwise_prob_corr": round(pairwise_corr, 4),
            "ensemble_test_auc": round(float(ensemble_eval.get("ROC-AUC", 0.5)), 4),
            "members": member_rows,
        }
