from __future__ import annotations

import math
from typing import Any

import numpy as np
import pandas as pd


def _clean(val: Any, default: float = 0.0) -> float:
    f = float(val)
    if math.isnan(f) or math.isinf(f):
        return default
    return f


def _roc_auc(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    y_t = np.asarray(y_true).ravel()
    p = np.asarray(y_prob).ravel()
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


def _pr_auc(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    y_t = np.asarray(y_true).ravel()
    p = np.asarray(y_prob).ravel()
    n_pos = int(np.sum(y_t == 1))
    if n_pos == 0:
        return 0.0
    desc_idx = np.argsort(-p)
    y_sorted = y_t[desc_idx]
    p_sorted = p[desc_idx]
    distinct = np.where(np.diff(p_sorted))[0]
    thresh = np.r_[distinct, len(y_sorted) - 1]
    tps = np.cumsum(y_sorted == 1)[thresh]
    fps = np.cumsum(y_sorted == 0)[thresh]
    recall = tps / n_pos
    precision = tps / np.maximum(tps + fps, 1)
    recall = np.r_[0.0, recall]
    precision = np.r_[1.0, precision]
    return float(np.sum((recall[1:] - recall[:-1]) * precision[1:]))


def compute_feature_correlation(train_df: pd.DataFrame, feature_names: list[str]) -> dict[str, Any]:
    """
    Computes Pearson correlation matrix strictly on the training split (zero test leakage)
    and flags collinear feature pairs with |r| >= 0.75.
    """
    cols = [c for c in feature_names if c in train_df.columns]
    if "target" in train_df.columns:
        cols.append("target")

    if not cols or train_df.empty:
        return {"labels": [], "matrix": [], "high_collinearity_pairs": []}

    corr_df = train_df[cols].astype(float).corr(method="pearson").fillna(0.0)
    mat = corr_df.values.astype(float).copy()
    np.fill_diagonal(mat, 1.0)
    mat = np.clip(mat, -1.0, 1.0)

    feat_only_count = len([c for c in feature_names if c in train_df.columns])
    pairs: list[dict[str, Any]] = []
    for i in range(feat_only_count):
        for j in range(i + 1, feat_only_count):
            r_val = _clean(mat[i, j])
            if abs(r_val) >= 0.75:
                pairs.append({
                    "feature_a": cols[i],
                    "feature_b": cols[j],
                    "corr": round(r_val, 4),
                })

    pairs.sort(key=lambda item: abs(item["corr"]), reverse=True)

    return {
        "labels": cols,
        "matrix": [[round(_clean(v), 4) for v in row] for row in mat.tolist()],
        "high_collinearity_pairs": pairs,
    }


def compute_quant_ml_metrics(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    y_prob: np.ndarray,
    forward_returns: np.ndarray | None = None,
    *,
    horizon: int = 5,
    lookback_mode: str = "bar_native",
) -> dict[str, Any]:
    """Computes quant researcher diagnostics: Spearman IC, Quintiles, Calibration, MCC, Brier, PR-AUC, Flip Rate."""
    yt = np.asarray(y_true).ravel().astype(int)
    yp = np.asarray(y_pred).ravel().astype(int)
    pr = np.clip(np.asarray(y_prob, dtype=float).ravel(), 0.0, 1.0)
    n = len(yt)

    tp = int(np.sum((yt == 1) & (yp == 1)))
    fp = int(np.sum((yt == 0) & (yp == 1)))
    fn = int(np.sum((yt == 1) & (yp == 0)))
    tn = int(np.sum((yt == 0) & (yp == 0)))

    mcc_denom = math.sqrt(float((tp + fp) * (tp + fn) * (tn + fp) * (tn + fn)))
    mcc = _clean((tp * tn - fp * fn) / mcc_denom) if mcc_denom > 0 else 0.0

    tpr = (tp / (tp + fn)) if (tp + fn) > 0 else 0.0
    tnr = (tn / (tn + fp)) if (tn + fp) > 0 else 0.0
    balanced_accuracy = _clean(0.5 * (tpr + tnr))

    brier_score = _clean(np.mean((pr - yt) ** 2)) if n > 0 else 0.0
    pr_clip = np.clip(pr, 1e-15, 1.0 - 1e-15)
    log_loss = _clean(-np.mean(yt * np.log(pr_clip) + (1 - yt) * np.log(1.0 - pr_clip))) if n > 0 else 0.0
    pr_auc = _clean(_pr_auc(yt, pr))

    transitions = int(np.sum(np.diff(yp) != 0)) if n > 1 else 0
    flip_rate = _clean(transitions / max(n - 1, 1)) if n > 1 else 0.0
    avg_regime_streak = _clean(n / (1 + transitions)) if n > 0 else 0.0

    # Spearman Rank Information Coefficient vs 5d forward return
    spearman_ic = 0.0
    ic_t_stat = 0.0
    fwd = np.asarray(forward_returns, dtype=float).ravel() if forward_returns is not None else None
    if fwd is not None and len(fwd) == n and n >= 3:
        valid = np.isfinite(pr) & np.isfinite(fwd)
        if int(np.sum(valid)) >= 3:
            r_p = pd.Series(pr[valid]).rank(method="average").values
            r_f = pd.Series(fwd[valid]).rank(method="average").values
            if float(np.std(r_p)) > 1e-12 and float(np.std(r_f)) > 1e-12:
                spearman_ic = _clean(np.corrcoef(r_p, r_f)[0, 1])
                m_v = int(np.sum(valid))
                ic_t_stat = _clean(spearman_ic * math.sqrt((m_v - 2) / max(1.0 - spearman_ic ** 2, 1e-12)))

    # Probability Quintile Forward-Return Spread
    quintiles: list[dict[str, Any]] = []
    q5_minus_q1 = 0.0
    if fwd is not None and len(fwd) == n and n >= 5:
        try:
            codes = pd.qcut(pd.Series(pr), q=5, labels=False, duplicates="drop")
        except Exception:
            codes = pd.Series(np.zeros(n, dtype=int))
        unique_bins = sorted(int(c) for c in pd.Series(codes).dropna().unique())
        for idx, b in enumerate(unique_bins, start=1):
            mask = (codes.values == b)
            if int(np.sum(mask)) == 0:
                continue
            quintiles.append({
                "bucket": f"Q{idx}",
                "count": int(np.sum(mask)),
                "prob_min": _clean(np.min(pr[mask])),
                "prob_max": _clean(np.max(pr[mask])),
                "mean_fwd_return": _clean(np.mean(fwd[mask])),
                "bullish_rate": _clean(np.mean(yt[mask] == 1)),
            })
        if len(quintiles) >= 2:
            q5_minus_q1 = _clean(quintiles[-1]["mean_fwd_return"] - quintiles[0]["mean_fwd_return"])

    # Calibration / Reliability Curve (6 quantile bins falling back cleanly)
    calibration_bins: list[dict[str, Any]] = []
    ece = 0.0
    if n >= 3:
        try:
            cal_codes = pd.qcut(pd.Series(pr), q=min(6, n), labels=False, duplicates="drop")
        except Exception:
            cal_codes = pd.Series(np.zeros(n, dtype=int))
        cal_unique = sorted(int(c) for c in pd.Series(cal_codes).dropna().unique())
        for b in cal_unique:
            mask = (cal_codes.values == b)
            cnt = int(np.sum(mask))
            if cnt == 0:
                continue
            mean_p = _clean(np.mean(pr[mask]))
            emp_r = _clean(np.mean(yt[mask] == 1))
            ece += (cnt / n) * abs(mean_p - emp_r)
            calibration_bins.append({
                "bin_label": f"{np.min(pr[mask]):.2f}–{np.max(pr[mask]):.2f}",
                "mean_pred_prob": mean_p,
                "empirical_bull_rate": emp_r,
                "count": cnt,
            })

    return {
        "spearman_ic": spearman_ic,
        "ic_t_stat": ic_t_stat,
        "mcc": mcc,
        "balanced_accuracy": balanced_accuracy,
        "brier_score": brier_score,
        "log_loss": log_loss,
        "pr_auc": pr_auc,
        "flip_rate": flip_rate,
        "avg_regime_streak": avg_regime_streak,
        "q5_minus_q1_spread": q5_minus_q1,
        "quintiles": quintiles,
        "ece": _clean(ece),
        "calibration_bins": calibration_bins,
    }


def compute_permutation_importance(
    model: Any,
    X_test_in: np.ndarray,
    y_test: np.ndarray,
    feature_names: list[str],
    n_repeats: int = 5,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """
    Computes permutation feature importance across 2D (N, F) or 3D (N, L, F) test arrays
    without re-training the model.
    """
    X_arr = np.asanyarray(X_test_in, dtype=float)
    yt = np.asarray(y_test).ravel()
    if len(X_arr) < 5 or X_arr.ndim not in (2, 3):
        return []

    n_samples = X_arr.shape[0]
    n_features = X_arr.shape[-1]
    base_probs = np.asarray(model.predict_proba(X_arr), dtype=float).ravel()
    base_auc = _roc_auc(yt, base_probs)
    single_class = (int(np.sum(yt == 1)) == 0) or (int(np.sum(yt == 0)) == 0)

    rng = np.random.default_rng(seed)
    rows: list[dict[str, Any]] = []

    for f_idx in range(min(n_features, len(feature_names))):
        auc_drops: list[float] = []
        prob_shifts: list[float] = []
        for _ in range(max(1, n_repeats)):
            perm_idx = rng.permutation(n_samples)
            X_perm = X_arr.copy()
            if X_perm.ndim == 2:
                X_perm[:, f_idx] = X_perm[perm_idx, f_idx]
            else:
                X_perm[:, :, f_idx] = X_perm[perm_idx, :, f_idx]
            perm_probs = np.asarray(model.predict_proba(X_perm), dtype=float).ravel()
            perm_auc = _roc_auc(yt, perm_probs)
            auc_drops.append(base_auc - perm_auc)
            prob_shifts.append(float(np.mean(np.abs(perm_probs - base_probs))))

        rows.append({
            "feature": feature_names[f_idx],
            "auc_drop": _clean(np.mean(auc_drops)),
            "auc_drop_std": _clean(np.std(auc_drops)),
            "prob_shift": _clean(np.mean(prob_shifts)),
        })

    rows.sort(
        key=lambda r: r["prob_shift"] if single_class else abs(r["auc_drop"]),
        reverse=True,
    )
    return rows
