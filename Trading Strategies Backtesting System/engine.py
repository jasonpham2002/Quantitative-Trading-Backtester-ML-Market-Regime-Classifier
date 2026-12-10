from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable
import math
import sys
import time
import warnings

import numpy as np
import pandas as pd

THIS_DIR = Path(__file__).resolve().parent
REPO_ROOT = THIS_DIR.parent
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
DATA_DIR = REPO_ROOT / "data"
LEGACY_SPY_PATH = THIS_DIR / "SPY_5_years"

for _p in (str(THIS_DIR), str(ML_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from pipeline import DataPipeline
from strategy import MACrossover, RSIMeanReversion, MLHybridStrategy
from backtester import Backtest
from preprocessing_pipeline import Pipeline
from LogisticRegression import LogisticRegression
from torch_models import DeepRegimeClassifier

ProgressCallback = Callable[[dict[str, Any]], None]


def _sanitize_value(val: Any) -> Any:
    """Recursively converts pandas/NumPy/non-finite numbers into strict JSON-safe primitives."""
    if val is None:
        return None
    if isinstance(val, (bool, np.bool_)):
        return bool(val)
    if isinstance(val, (int, np.integer)):
        return int(val)
    if isinstance(val, (float, np.floating)):
        fval = float(val)
        if math.isnan(fval) or math.isinf(fval):
            return None
        return fval
    if isinstance(val, (pd.Timestamp,)):
        return val.strftime("%Y-%m-%d")
    if isinstance(val, np.ndarray):
        return [_sanitize_value(v) for v in val.tolist()]
    if isinstance(val, dict):
        return {str(k): _sanitize_value(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [_sanitize_value(v) for v in val]
    if hasattr(val, "isoformat"):
        try:
            return val.isoformat()[:10]
        except Exception:
            return str(val)
    return val


@dataclass
class BacktestResult:
    """Structured result returned by engine.run_backtest(config)."""

    metrics: dict[str, Any]
    equity_curve: pd.DataFrame
    trades: pd.DataFrame
    metadata: dict[str, Any]
    ml_diagnostics: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serializes the full backtest result into JSON-safe dictionaries and record lists."""
        eq_df = self.equity_curve.copy()
        if not isinstance(eq_df.index, pd.RangeIndex):
            eq_df = eq_df.reset_index()
            first_col = eq_df.columns[0]
            if first_col != "date":
                eq_df = eq_df.rename(columns={first_col: "date"})
        if "date" in eq_df.columns:
            eq_df["date"] = eq_df["date"].apply(
                lambda x: x.strftime("%Y-%m-%d") if hasattr(x, "strftime") else str(x)[:10]
            )

        trades_df = self.trades.copy()
        for col in ("entry_date", "exit_date"):
            if col in trades_df.columns:
                trades_df[col] = trades_df[col].apply(
                    lambda x: x.strftime("%Y-%m-%d") if hasattr(x, "strftime") else str(x)[:10]
                )

        eq_records = [
            {str(k): _sanitize_value(v) for k, v in row.items()}
            for row in eq_df.to_dict(orient="records")
        ]
        trade_records = [
            {str(k): _sanitize_value(v) for k, v in row.items()}
            for row in trades_df.to_dict(orient="records")
        ]

        return {
            "metrics": _sanitize_value(self.metrics),
            "equity_curve": eq_records,
            "trades": trade_records,
            "metadata": _sanitize_value(self.metadata),
            "ml_diagnostics": _sanitize_value(self.ml_diagnostics),
        }


def _read_parquet_df(file_path: Path) -> pd.DataFrame:
    """Reads a Parquet file via pandas or duckdb fallback, normalizing DatetimeIndex."""
    try:
        df = pd.read_parquet(file_path)
    except Exception:
        import duckdb

        escaped = str(file_path).replace("'", "''")
        df = duckdb.sql(f"SELECT * FROM read_parquet('{escaped}')").df()

    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.set_index("Date")
    elif "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"])
        df = df.set_index("date")
    elif not isinstance(df.index, pd.DatetimeIndex):
        df.index = pd.to_datetime(df.index)

    df = df.sort_index().ffill().dropna(how="all")
    return df


def _discover_dataset_paths() -> dict[str, tuple[str, Path, str]]:
    """Maps dataset_id -> (ticker, path, format)."""
    found: dict[str, tuple[str, Path, str]] = {}

    if LEGACY_SPY_PATH.exists() and LEGACY_SPY_PATH.is_file():
        found["SPY"] = ("SPY", LEGACY_SPY_PATH, "csv")

    if DATA_DIR.exists() and DATA_DIR.is_dir():
        for path in sorted(DATA_DIR.iterdir()):
            if not path.is_file() or path.name.startswith("."):
                continue
            suffix = path.suffix.lower()
            if suffix not in {".csv", ".parquet"}:
                continue
            stem = path.stem
            ticker = stem.split("_")[0].upper() if "_" in stem else stem.upper()
            dataset_id = stem.upper()
            if dataset_id == "SPY_5_YEARS":
                dataset_id = "SPY"
                ticker = "SPY"
            found[dataset_id] = (ticker, path, suffix.lstrip("."))

    return found


def _load_df_from_path(ticker: str, path: Path, fmt: str) -> pd.DataFrame:
    if fmt == "parquet":
        df = _read_parquet_df(path)
    else:
        dp = DataPipeline(start_date=None, end_date=None, ticker=ticker)
        df = dp.fetch_data(str(path))
        if not isinstance(df.index, pd.DatetimeIndex):
            df.index = pd.to_datetime(df.index)
        df = df.sort_index()
    required = {"Close"}
    if not required.issubset(set(df.columns)):
        raise ValueError(f"Dataset '{path.name}' is missing required 'Close' column.")
    return df


def list_datasets() -> list[dict[str, Any]]:
    """Lists all available local CSV/Parquet OHLCV datasets."""
    datasets = []
    for dataset_id, (ticker, path, fmt) in _discover_dataset_paths().items():
        try:
            df = _load_df_from_path(ticker, path, fmt)
            if df.empty:
                continue
            datasets.append({
                "id": dataset_id,
                "ticker": ticker,
                "name": f"{ticker} ({path.name})",
                "filename": path.name,
                "format": fmt,
                "rows": int(len(df)),
                "start_date": df.index.min().strftime("%Y-%m-%d"),
                "end_date": df.index.max().strftime("%Y-%m-%d"),
            })
        except Exception:
            continue
    return datasets


def load_dataset(dataset_id: str) -> tuple[str, pd.DataFrame]:
    """Loads a local dataset by ID (case-insensitive) and returns (ticker, DataFrame)."""
    catalog = _discover_dataset_paths()
    key = dataset_id.upper()
    if key not in catalog:
        # Also allow lookup by ticker symbol if unique
        for cid, (tkr, path, fmt) in catalog.items():
            if tkr.upper() == key:
                return tkr, _load_df_from_path(tkr, path, fmt)
        available = ", ".join(sorted(catalog.keys())) or "none"
        raise ValueError(f"Unknown dataset '{dataset_id}'. Available datasets: {available}")
    ticker, path, fmt = catalog[key]
    return ticker, _load_df_from_path(ticker, path, fmt)


def get_strategy_schemas() -> list[dict[str, Any]]:
    """Declarative metadata driving dynamic strategy parameter controls in the UI."""
    return [
        {
            "id": "MACrossover",
            "name": "Dual MA Crossover",
            "category": "Technical",
            "description": "Goes long when the short Simple Moving Average crosses above the long Simple Moving Average.",
            "params": [
                {
                    "name": "short_window",
                    "label": "Short SMA window (days)",
                    "type": "integer",
                    "default": 20,
                    "min": 2,
                    "max": 150,
                    "step": 1,
                    "group": "Signal rules",
                },
                {
                    "name": "long_window",
                    "label": "Long SMA window (days)",
                    "type": "integer",
                    "default": 50,
                    "min": 5,
                    "max": 300,
                    "step": 1,
                    "group": "Signal rules",
                },
            ],
        },
        {
            "id": "RSIMeanReversion",
            "name": "RSI Mean Reversion",
            "category": "Technical",
            "description": "Enters long when RSI drops below the oversold threshold and exits above the overbought threshold.",
            "params": [
                {
                    "name": "time_window",
                    "label": "RSI lookback window (days)",
                    "type": "integer",
                    "default": 14,
                    "min": 2,
                    "max": 60,
                    "step": 1,
                    "group": "Signal rules",
                },
                {
                    "name": "oversold",
                    "label": "Oversold entry threshold",
                    "type": "number",
                    "default": 30,
                    "min": 5,
                    "max": 49,
                    "step": 1,
                    "group": "Signal rules",
                },
                {
                    "name": "overbought",
                    "label": "Overbought exit threshold",
                    "type": "number",
                    "default": 70,
                    "min": 51,
                    "max": 95,
                    "step": 1,
                    "group": "Signal rules",
                },
            ],
        },
        {
            "id": "MLHybridStrategy",
            "name": "ML Regime Hybrid",
            "category": "Hybrid ML",
            "description": "Gates technical entries with an out-of-sample ML regime classifier (NumPy Logistic Regression or PyTorch deep models).",
            "params": [
                {
                    "name": "base_strategy",
                    "label": "Technical base strategy",
                    "type": "select",
                    "default": "MACrossover",
                    "options": [
                        {"value": "MACrossover", "label": "Dual MA Crossover"},
                        {"value": "RSIMeanReversion", "label": "RSI Mean Reversion"},
                    ],
                    "group": "Technical base",
                },
                {
                    "name": "short_window",
                    "label": "Short SMA window (days)",
                    "type": "integer",
                    "default": 20,
                    "min": 2,
                    "max": 150,
                    "step": 1,
                    "group": "Technical base",
                    "visible_when": {"base_strategy": ["MACrossover"]},
                },
                {
                    "name": "long_window",
                    "label": "Long SMA window (days)",
                    "type": "integer",
                    "default": 50,
                    "min": 5,
                    "max": 300,
                    "step": 1,
                    "group": "Technical base",
                    "visible_when": {"base_strategy": ["MACrossover"]},
                },
                {
                    "name": "time_window",
                    "label": "RSI lookback window (days)",
                    "type": "integer",
                    "default": 14,
                    "min": 2,
                    "max": 60,
                    "step": 1,
                    "group": "Technical base",
                    "visible_when": {"base_strategy": ["RSIMeanReversion"]},
                },
                {
                    "name": "oversold",
                    "label": "Oversold entry threshold",
                    "type": "number",
                    "default": 30,
                    "min": 5,
                    "max": 49,
                    "step": 1,
                    "group": "Technical base",
                    "visible_when": {"base_strategy": ["RSIMeanReversion"]},
                },
                {
                    "name": "overbought",
                    "label": "Overbought exit threshold",
                    "type": "number",
                    "default": 70,
                    "min": 51,
                    "max": 95,
                    "step": 1,
                    "group": "Technical base",
                    "visible_when": {"base_strategy": ["RSIMeanReversion"]},
                },
                {
                    "name": "model_type",
                    "label": "Regime classifier model",
                    "type": "select",
                    "default": "logistic_regression",
                    "options": [
                        {"value": "logistic_regression", "label": "Logistic Regression (NumPy)"},
                        {"value": "mlp", "label": "MLP (PyTorch)"},
                        {"value": "lstm", "label": "LSTM (PyTorch)"},
                        {"value": "gru", "label": "GRU (PyTorch)"},
                        {"value": "cnn1d", "label": "1D-CNN (PyTorch)"},
                        {"value": "transformer", "label": "Transformer (PyTorch)"},
                    ],
                    "group": "ML classifier",
                },
                {
                    "name": "feature_set",
                    "label": "Feature set",
                    "type": "select",
                    "default": "basic",
                    "options": [
                        {"value": "basic", "label": "Basic (4 features)"},
                        {"value": "extended", "label": "Extended (14 stationary features)"},
                    ],
                    "group": "ML classifier",
                },
                {
                    "name": "threshold",
                    "label": "Bullish probability threshold",
                    "type": "number",
                    "default": 0.22,
                    "min": 0.05,
                    "max": 0.95,
                    "step": 0.01,
                    "group": "ML classifier",
                },
                {
                    "name": "smooth_window",
                    "label": "Probability smoothing (days)",
                    "type": "integer",
                    "default": 3,
                    "min": 1,
                    "max": 15,
                    "step": 1,
                    "group": "ML classifier",
                },
                {
                    "name": "train_ratio",
                    "label": "Train split ratio",
                    "type": "number",
                    "default": 0.80,
                    "min": 0.40,
                    "max": 0.85,
                    "step": 0.05,
                    "group": "ML classifier",
                },
                {
                    "name": "val_ratio",
                    "label": "Validation split ratio (PyTorch)",
                    "type": "number",
                    "default": 0.15,
                    "min": 0.05,
                    "max": 0.30,
                    "step": 0.05,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["mlp", "lstm", "gru", "cnn1d", "transformer"]},
                },
                {
                    "name": "n_epochs",
                    "label": "Training epochs",
                    "type": "integer",
                    "default": 3000,
                    "min": 20,
                    "max": 5000,
                    "step": 50,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["logistic_regression"]},
                },
                {
                    "name": "torch_epochs",
                    "label": "Max PyTorch epochs",
                    "type": "integer",
                    "default": 80,
                    "min": 10,
                    "max": 200,
                    "step": 5,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["mlp", "lstm", "gru", "cnn1d", "transformer"]},
                },
                {
                    "name": "learning_rate",
                    "label": "Learning rate",
                    "type": "number",
                    "default": 0.05,
                    "min": 0.0001,
                    "max": 0.5,
                    "step": 0.005,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["logistic_regression"]},
                },
                {
                    "name": "torch_lr",
                    "label": "PyTorch learning rate",
                    "type": "number",
                    "default": 0.001,
                    "min": 0.0001,
                    "max": 0.05,
                    "step": 0.0002,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["mlp", "lstm", "gru", "cnn1d", "transformer"]},
                },
                {
                    "name": "hidden_dim",
                    "label": "Hidden dimension",
                    "type": "integer",
                    "default": 32,
                    "min": 8,
                    "max": 128,
                    "step": 8,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["mlp", "lstm", "gru", "cnn1d", "transformer"]},
                },
                {
                    "name": "seq_len",
                    "label": "Sequence lookback (days)",
                    "type": "integer",
                    "default": 20,
                    "min": 5,
                    "max": 60,
                    "step": 1,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["lstm", "gru", "cnn1d", "transformer"]},
                },
                {
                    "name": "patience",
                    "label": "Early stopping patience",
                    "type": "integer",
                    "default": 15,
                    "min": 3,
                    "max": 50,
                    "step": 1,
                    "group": "ML hyperparameters",
                    "visible_when": {"model_type": ["mlp", "lstm", "gru", "cnn1d", "transformer"]},
                },
            ],
        },
    ]


def _roc_auc_numpy(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    """Pure-NumPy trapezoidal ROC-AUC matching DeepRegimeClassifier.roc_auc_score."""
    y_t = np.asarray(y_true).ravel()
    p = np.asarray(y_prob).ravel()
    n_pos = int(np.sum(y_t == 1))
    n_neg = int(np.sum(y_t == 0))
    if n_pos == 0 or n_neg == 0:
        return 0.5
    desc_idx = np.argsort(-p)
    y_sorted = y_t[desc_idx]
    p_sorted = p[desc_idx]
    distinct_indices = np.where(np.diff(p_sorted))[0]
    threshold_indices = np.r_[distinct_indices, len(y_sorted) - 1]
    tps = np.cumsum(y_sorted == 1)[threshold_indices]
    fps = np.cumsum(y_sorted == 0)[threshold_indices]
    tps = np.r_[0, tps]
    fps = np.r_[0, fps]
    fpr = fps / n_neg
    tpr = tps / n_pos
    return float(np.sum(0.5 * (tpr[1:] + tpr[:-1]) * (fpr[1:] - fpr[:-1])))


def _downsample_series(values: list[float], max_points: int = 200) -> list[dict[str, Any]]:
    """Downsamples a per-epoch loss list cleanly while preserving endpoints."""
    n = len(values)
    if n == 0:
        return []
    if n <= max_points:
        return [{"epoch": i + 1, "loss": float(v)} for i, v in enumerate(values)]
    indices = np.unique(np.linspace(0, n - 1, max_points, dtype=int))
    return [{"epoch": int(i + 1), "loss": float(values[i])} for i in indices]


def _emit(progress_cb: ProgressCallback | None, payload: dict[str, Any]) -> None:
    if progress_cb is not None:
        progress_cb(payload)


def _validate_technical_params(strategy_name: str, params: dict[str, Any]) -> None:
    if strategy_name == "MACrossover":
        short_w = int(params.get("short_window", 20))
        long_w = int(params.get("long_window", 50))
        if short_w < 1 or long_w < 2:
            raise ValueError("Moving average windows must be positive integers.")
        if short_w >= long_w:
            raise ValueError(
                f"Short SMA window ({short_w}) must be strictly smaller than Long SMA window ({long_w})."
            )
    elif strategy_name == "RSIMeanReversion":
        win = int(params.get("time_window", 14))
        oversold = float(params.get("oversold", 30))
        overbought = float(params.get("overbought", 70))
        if win < 2:
            raise ValueError("RSI lookback window must be at least 2 days.")
        if not (0 < oversold < overbought < 100):
            raise ValueError(
                f"RSI thresholds must satisfy 0 < oversold ({oversold}) < overbought ({overbought}) < 100."
            )


def run_backtest(config: dict[str, Any], progress_cb: ProgressCallback | None = None) -> BacktestResult:
    """
    Main decoupled entrypoint from UI/API config dict -> structured BacktestResult.
    """
    t0 = time.perf_counter()

    dataset_id = str(config.get("dataset_id", "SPY"))
    strategy_id = str(config.get("strategy", "MACrossover"))
    start_date = config.get("start_date")
    end_date = config.get("end_date")
    starting_capital = float(config.get("starting_capital", 100_000.0))
    commission_pct = float(config.get("commission_pct", 0.0))
    slippage_bps = float(config.get("slippage_bps", 0.0))
    params = dict(config.get("params") or {})

    if starting_capital <= 0:
        raise ValueError("Starting capital must be greater than $0.")
    if commission_pct < 0 or slippage_bps < 0:
        raise ValueError("Commission and slippage cannot be negative.")
    if strategy_id not in {"MACrossover", "RSIMeanReversion", "MLHybridStrategy"}:
        raise ValueError(f"Unsupported strategy '{strategy_id}'.")

    _emit(progress_cb, {"stage": "loading", "percent": 8, "message": f"Loading {dataset_id} market data..."})
    ticker, full_df = load_dataset(dataset_id)

    # Slice date range while keeping full_df for leak-free indicator warmup
    window_df = full_df.copy()
    if start_date:
        start_ts = pd.Timestamp(start_date)
        window_df = window_df.loc[window_df.index >= start_ts]
    if end_date:
        end_ts = pd.Timestamp(end_date)
        if start_date and end_ts < pd.Timestamp(start_date):
            raise ValueError("End date must be on or after Start date.")
        window_df = window_df.loc[window_df.index <= end_ts]

    if len(window_df) < 10:
        raise ValueError(
            f"Selected date window contains only {len(window_df)} trading days; select a wider range."
        )

    commission_frac = commission_pct / 100.0
    slippage_frac = slippage_bps / 10_000.0

    ml_diagnostics: dict[str, Any] | None = None
    ml_prob_series: pd.Series | None = None
    ml_pred_series: pd.Series | None = None
    resolved_params: dict[str, Any] = {}

    if strategy_id == "MACrossover":
        _validate_technical_params("MACrossover", params)
        short_w = int(params.get("short_window", 20))
        long_w = int(params.get("long_window", 50))
        resolved_params = {"short_window": short_w, "long_window": long_w}
        _emit(progress_cb, {"stage": "signals", "percent": 40, "message": f"Computing {short_w}/{long_w} SMA signals..."})
        strat = MACrossover(
            window_df.copy(),
            short_window=short_w,
            long_window=long_w,
            full_data=full_df,
            ticker=ticker,
        )
        sim_df = window_df.copy()

    elif strategy_id == "RSIMeanReversion":
        _validate_technical_params("RSIMeanReversion", params)
        win = int(params.get("time_window", 14))
        oversold = float(params.get("oversold", 30))
        overbought = float(params.get("overbought", 70))
        resolved_params = {"time_window": win, "oversold": oversold, "overbought": overbought}
        _emit(progress_cb, {"stage": "signals", "percent": 40, "message": f"Computing {win}-day RSI ({oversold}/{overbought}) signals..."})
        strat = RSIMeanReversion(
            window_df.copy(),
            time_window=win,
            full_data=full_df,
            ticker=ticker,
            oversold=oversold,
            overbought=overbought,
        )
        sim_df = window_df.copy()

    else:
        # MLHybridStrategy
        base_name = str(params.get("base_strategy", "MACrossover"))
        if base_name not in {"MACrossover", "RSIMeanReversion"}:
            raise ValueError(f"Unsupported base_strategy '{base_name}'.")
        _validate_technical_params(base_name, params)

        model_type = str(params.get("model_type", "logistic_regression")).lower()
        default_feat = "basic" if model_type == "logistic_regression" else "extended"
        feature_set = str(params.get("feature_set", default_feat))
        threshold = float(params.get("threshold", 0.22))
        smooth_window = int(params.get("smooth_window", 3))
        is_torch = model_type != "logistic_regression"

        default_train = 0.65 if is_torch else 0.80
        train_ratio = float(params.get("train_ratio", default_train))
        val_ratio = float(params.get("val_ratio", 0.15))

        if is_torch and (train_ratio + val_ratio >= 0.95):
            # Auto-clamp train_ratio when user switched from 0.80 default to PyTorch
            if "train_ratio" not in params or train_ratio >= 0.80:
                train_ratio = 0.65
            else:
                raise ValueError(
                    f"Train ({train_ratio:.2f}) + Validation ({val_ratio:.2f}) split must be < 0.95 to leave test rows."
                )

        _emit(progress_cb, {"stage": "features", "percent": 18, "message": f"Engineering {feature_set} regime features..."})
        ml_pipe = Pipeline(window_df.copy(), ticker=ticker, feature_set=feature_set)
        ml_pipe.generate_features()
        ml_pipe.generate_target(horizon=5)
        clean_df = ml_pipe.clean_and_prepare()

        min_rows = 80 if is_torch else 50
        if len(clean_df) < min_rows:
            raise ValueError(
                f"After 50-day indicator warmup and 5-day horizon trimming, only {len(clean_df)} rows remain "
                f"(minimum {min_rows} required for {model_type}). Widen your date range."
            )

        if model_type == "logistic_regression":
            lr = float(params.get("learning_rate", 0.05))
            n_epochs = int(params.get("n_epochs", 3000))
            X_train, X_test, y_train, y_test = ml_pipe.train_test_split_scale(train_ratio=train_ratio)
            test_df = ml_pipe.get_test_dataframe().copy()
            train_df = ml_pipe.train_df

            model = LogisticRegression(learning_rate=lr, n_epochs=n_epochs, class_weight="balanced")

            def _lr_cb(epoch: int, total: int, cost: float) -> None:
                pct = 25 + int(55 * (epoch / max(total, 1)))
                _emit(progress_cb, {
                    "stage": "training",
                    "percent": pct,
                    "epoch": epoch,
                    "total_epochs": total,
                    "train_loss": float(cost),
                    "val_loss": None,
                    "message": f"Training Logistic Regression · Epoch {epoch}/{total} · loss {cost:.4f}",
                })

            _emit(progress_cb, {"stage": "training", "percent": 25, "message": "Training NumPy Logistic Regression..."})
            model.fit(X_train, y_train, progress_callback=_lr_cb)

            probs = model.predict_proba(X_test).ravel()
            preds = model.predict(X_test, threshold=threshold, smooth_window=smooth_window).ravel()
            eval_dict = model.evaluate(y_test, preds, )
            cm = eval_dict["Confusion Matrix"]
            roc_auc = _roc_auc_numpy(y_test, probs)

            train_curve = _downsample_series(model.cost_history, max_points=180)
            val_curve: list[dict[str, Any]] = []
            loss_history = [
                {"epoch": pt["epoch"], "train_loss": pt["loss"], "val_loss": None}
                for pt in train_curve
            ]

            weights_flat = model.w.ravel()[1:] if model.w is not None else np.zeros(len(ml_pipe.feature_names))
            feature_weights = [
                {"feature": fname, "weight": float(w)}
                for fname, w in sorted(
                    zip(ml_pipe.feature_names, weights_flat),
                    key=lambda item: abs(item[1]),
                    reverse=True,
                )
            ]

            ml_diagnostics = {
                "model_type": "logistic_regression",
                "model_label": "Logistic Regression (NumPy)",
                "feature_set": feature_set,
                "feature_count": len(ml_pipe.feature_names),
                "device": "cpu (numpy)",
                "split": {
                    "train_days": int(len(train_df)),
                    "train_start": train_df.index.min().strftime("%Y-%m-%d"),
                    "train_end": train_df.index.max().strftime("%Y-%m-%d"),
                    "val_days": 0,
                    "val_start": None,
                    "val_end": None,
                    "test_days": int(len(test_df)),
                    "test_start": test_df.index.min().strftime("%Y-%m-%d"),
                    "test_end": test_df.index.max().strftime("%Y-%m-%d"),
                },
                "classification": {
                    "accuracy": float(eval_dict["Accuracy"]),
                    "baseline_accuracy": float(eval_dict["Baseline (Always Bullish)"]),
                    "precision": float(eval_dict["Precision"]),
                    "recall": float(eval_dict["Recall"]),
                    "f1_score": float(eval_dict["F1-Score"]),
                    "roc_auc": float(roc_auc),
                    "bullish_predictions": int(np.sum(preds == 1)),
                    "bearish_predictions": int(np.sum(preds == 0)),
                },
                "confusion_matrix": {
                    "tn": int(cm[0, 0]),
                    "fp": int(cm[0, 1]),
                    "fn": int(cm[1, 0]),
                    "tp": int(cm[1, 1]),
                },
                "loss_history": loss_history,
                "feature_weights": feature_weights,
            }
            resolved_params = {
                "base_strategy": base_name,
                "model_type": model_type,
                "feature_set": feature_set,
                "threshold": threshold,
                "smooth_window": smooth_window,
                "train_ratio": train_ratio,
                "learning_rate": lr,
                "n_epochs": n_epochs,
            }
        else:
            # PyTorch DeepRegimeClassifier
            torch_epochs = int(params.get("torch_epochs", 80))
            torch_lr = float(params.get("torch_lr", 0.001))
            hidden_dim = int(params.get("hidden_dim", 32))
            seq_len = int(params.get("seq_len", 20))
            patience = int(params.get("patience", 15))

            X_tr, X_val, X_te, y_tr, y_val, y_te = ml_pipe.train_val_test_split_scale(
                train_ratio=train_ratio,
                val_ratio=val_ratio,
            )
            train_df = ml_pipe.train_df
            val_df = ml_pipe.val_df
            test_df = ml_pipe.get_test_dataframe().copy()

            is_seq = model_type in {"lstm", "gru", "cnn1d", "transformer"}
            if is_seq:
                if len(X_tr) < seq_len + 1:
                    raise ValueError(
                        f"Training split ({len(X_tr)} rows) is too small for sequence length {seq_len}."
                    )
                X_tr_in, y_tr_in = Pipeline.create_sequences(X_tr, y_tr, seq_len=seq_len)
                val_ctx = X_tr if len(X_tr) >= seq_len - 1 else None
                X_val_in, y_val_in = Pipeline.create_sequences(X_val, y_val, seq_len=seq_len, prev_features_2d=val_ctx)
                test_ctx = np.vstack([X_tr, X_val])
                X_te_in, y_te_in = Pipeline.create_sequences(X_te, y_te, seq_len=seq_len, prev_features_2d=test_ctx)
            else:
                X_tr_in, y_tr_in = X_tr, y_tr
                X_val_in, y_val_in = X_val, y_val
                X_te_in, y_te_in = X_te, y_te

            clf = DeepRegimeClassifier(
                model_name=model_type,
                input_dim=X_tr.shape[1],
                seq_len=seq_len,
                hidden_dim=hidden_dim,
                learning_rate=torch_lr,
                n_epochs=torch_epochs,
                patience=patience,
                class_weight="balanced",
            )

            def _torch_cb(epoch: int, total: int, tr_loss: float, v_loss: float | None) -> None:
                pct = 25 + int(55 * (epoch / max(total, 1)))
                v_str = f" · val {v_loss:.4f}" if v_loss is not None else ""
                _emit(progress_cb, {
                    "stage": "training",
                    "percent": pct,
                    "epoch": epoch,
                    "total_epochs": total,
                    "train_loss": float(tr_loss),
                    "val_loss": float(v_loss) if v_loss is not None else None,
                    "message": f"Training {model_type.upper()} · Epoch {epoch}/{total} · train {tr_loss:.4f}{v_str}",
                })

            _emit(progress_cb, {
                "stage": "training",
                "percent": 25,
                "message": f"Training PyTorch {model_type.upper()} ({len(X_tr_in)} samples)...",
            })
            clf.fit(X_tr_in, y_tr_in, X_val=X_val_in, y_val=y_val_in, progress_callback=_torch_cb)

            probs = clf.predict_proba(X_te_in).ravel()
            preds = clf.predict(X_te_in, threshold=threshold, smooth_window=smooth_window).ravel()
            eval_dict = clf.evaluate(y_te_in, preds, y_prob=probs)
            cm = eval_dict["Confusion Matrix"]

            loss_history = [
                {
                    "epoch": idx + 1,
                    "train_loss": float(tr_l),
                    "val_loss": float(clf.val_loss_history[idx]) if idx < len(clf.val_loss_history) else None,
                }
                for idx, tr_l in enumerate(clf.train_loss_history)
            ]

            model_labels = {
                "mlp": "MLP (PyTorch)",
                "lstm": "LSTM (PyTorch)",
                "gru": "GRU (PyTorch)",
                "cnn1d": "1D-CNN (PyTorch)",
                "transformer": "Transformer (PyTorch)",
            }
            ml_diagnostics = {
                "model_type": model_type,
                "model_label": model_labels.get(model_type, model_type.upper()),
                "feature_set": feature_set,
                "feature_count": len(ml_pipe.feature_names),
                "device": str(clf.device),
                "epochs_completed": len(clf.train_loss_history),
                "split": {
                    "train_days": int(len(train_df)),
                    "train_start": train_df.index.min().strftime("%Y-%m-%d"),
                    "train_end": train_df.index.max().strftime("%Y-%m-%d"),
                    "val_days": int(len(val_df)),
                    "val_start": val_df.index.min().strftime("%Y-%m-%d"),
                    "val_end": val_df.index.max().strftime("%Y-%m-%d"),
                    "test_days": int(len(test_df)),
                    "test_start": test_df.index.min().strftime("%Y-%m-%d"),
                    "test_end": test_df.index.max().strftime("%Y-%m-%d"),
                },
                "classification": {
                    "accuracy": float(eval_dict["Accuracy"]),
                    "baseline_accuracy": float(eval_dict["Baseline (Always Bullish)"]),
                    "precision": float(eval_dict["Precision"]),
                    "recall": float(eval_dict["Recall"]),
                    "f1_score": float(eval_dict["F1-Score"]),
                    "roc_auc": float(eval_dict.get("ROC-AUC", 0.5)),
                    "bullish_predictions": int(np.sum(preds == 1)),
                    "bearish_predictions": int(np.sum(preds == 0)),
                },
                "confusion_matrix": {
                    "tn": int(cm[0, 0]),
                    "fp": int(cm[0, 1]),
                    "fn": int(cm[1, 0]),
                    "tp": int(cm[1, 1]),
                },
                "loss_history": loss_history,
                "feature_weights": None,
            }
            resolved_params = {
                "base_strategy": base_name,
                "model_type": model_type,
                "feature_set": feature_set,
                "threshold": threshold,
                "smooth_window": smooth_window,
                "train_ratio": train_ratio,
                "val_ratio": val_ratio,
                "torch_epochs": torch_epochs,
                "torch_lr": torch_lr,
                "hidden_dim": hidden_dim,
                "seq_len": seq_len if is_seq else None,
                "patience": patience,
            }

        # Build base technical strategy on test_df with full_df warmup
        if base_name == "MACrossover":
            short_w = int(params.get("short_window", 20))
            long_w = int(params.get("long_window", 50))
            resolved_params.update({"short_window": short_w, "long_window": long_w})
            base_strat = MACrossover(
                test_df.copy(),
                short_window=short_w,
                long_window=long_w,
                full_data=full_df,
                ticker=ticker,
            )
        else:
            win = int(params.get("time_window", 14))
            oversold = float(params.get("oversold", 30))
            overbought = float(params.get("overbought", 70))
            resolved_params.update({"time_window": win, "oversold": oversold, "overbought": overbought})
            base_strat = RSIMeanReversion(
                test_df.copy(),
                time_window=win,
                full_data=full_df,
                ticker=ticker,
                oversold=oversold,
                overbought=overbought,
            )

        ml_prob_series = pd.Series(probs, index=test_df.index)
        ml_pred_series = pd.Series(preds, index=test_df.index)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            strat = MLHybridStrategy(test_df.copy(), base_strat, preds)
        sim_df = test_df.copy()

    _emit(progress_cb, {"stage": "simulating", "percent": 88, "message": "Simulating historical trades & computing metrics..."})
    bt = Backtest(
        sim_df.copy(),
        strat,
        starting_cash=starting_capital,
        commission=commission_frac,
        slippage=slippage_frac,
    )
    bt.run()

    raw_metrics = bt.cal_metrics()
    trades_df = bt.get_trades_dataframe()
    equity_df = bt.get_equity_dataframe()

    # Attach indicator columns for the Price & Trade Signals chart
    indicator_src = strat.base_strategy.data if hasattr(strat, "base_strategy") else strat.data
    if "short_average_close" in indicator_src.columns:
        equity_df["short_ma"] = indicator_src["short_average_close"].reindex(equity_df.index)
    if "long_average_close" in indicator_src.columns:
        equity_df["long_ma"] = indicator_src["long_average_close"].reindex(equity_df.index)
    rsi_cols = [c for c in indicator_src.columns if str(c).startswith("RSI_")]
    if rsi_cols:
        equity_df["rsi"] = indicator_src[rsi_cols[0]].reindex(equity_df.index)
    if ml_prob_series is not None:
        equity_df["ml_prob"] = ml_prob_series.reindex(equity_df.index)
    if ml_pred_series is not None:
        equity_df["ml_pred"] = ml_pred_series.reindex(equity_df.index)

    # Benchmark Sharpe & Max Drawdown
    bench_rets = equity_df["benchmark_equity"].pct_change().dropna()
    bench_sharpe = float(np.sqrt(252) * (bench_rets.mean() / bench_rets.std())) if bench_rets.std() > 0 else 0.0
    bench_max_dd = float(equity_df["benchmark_drawdown"].min()) if not equity_df.empty else 0.0

    tot_trades = int(len(trades_df))
    closed_trades = int((trades_df["status"] == "Closed").sum()) if tot_trades > 0 else 0
    open_positions = int((trades_df["status"] != "Closed").sum()) if tot_trades > 0 else 0
    winning_trades = int((trades_df["net_pnl"] > 0).sum()) if tot_trades > 0 else 0
    losing_trades = int((trades_df["net_pnl"] <= 0).sum()) if tot_trades > 0 else 0

    pf_raw = raw_metrics["Profit factor"]
    pf_is_inf = bool(np.isinf(pf_raw))

    final_equity = float(bt.tot_net_worth.iloc[-1]) if len(bt.tot_net_worth) > 0 else starting_capital
    tot_ret = float(raw_metrics["Total returns"])
    bench_ret = float(raw_metrics["Baseline score (buy-hold)"])

    metrics = {
        "total_return": tot_ret,
        "sharpe_ratio": float(raw_metrics["Sharpe Ratio"]),
        "max_drawdown": float(raw_metrics["Max drawdown"]),
        "win_rate": float(raw_metrics["Win rate"]),
        "profit_factor": None if pf_is_inf else float(pf_raw),
        "profit_factor_infinite": pf_is_inf,
        "total_trades": tot_trades,
        "closed_trades": closed_trades,
        "open_positions": open_positions,
        "winning_trades": winning_trades,
        "losing_trades": losing_trades,
        "starting_capital": starting_capital,
        "final_equity": final_equity,
        "net_profit": final_equity - starting_capital,
        "total_fees": float(bt.total_fees),
        "benchmark_return": bench_ret,
        "benchmark_sharpe": bench_sharpe,
        "benchmark_max_drawdown": bench_max_dd,
        "alpha": tot_ret - bench_ret,
        "avg_trade_pnl": float(trades_df["net_pnl"].mean()) if tot_trades > 0 else 0.0,
        "best_trade_pnl": float(trades_df["net_pnl"].max()) if tot_trades > 0 else 0.0,
        "worst_trade_pnl": float(trades_df["net_pnl"].min()) if tot_trades > 0 else 0.0,
    }

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    metadata = {
        "dataset_id": dataset_id,
        "ticker": ticker,
        "strategy": strategy_id,
        "strategy_label": next(
            (s["name"] for s in get_strategy_schemas() if s["id"] == strategy_id),
            strategy_id,
        ),
        "requested_start_date": window_df.index.min().strftime("%Y-%m-%d"),
        "requested_end_date": window_df.index.max().strftime("%Y-%m-%d"),
        "effective_start_date": equity_df.index.min().strftime("%Y-%m-%d"),
        "effective_end_date": equity_df.index.max().strftime("%Y-%m-%d"),
        "simulated_days": int(len(equity_df)),
        "starting_capital": starting_capital,
        "commission_pct": commission_pct,
        "slippage_bps": slippage_bps,
        "params": resolved_params,
        "runtime_ms": runtime_ms,
    }

    _emit(progress_cb, {"stage": "complete", "percent": 100, "message": f"Completed in {runtime_ms:.0f} ms"})
    return BacktestResult(
        metrics=metrics,
        equity_curve=equity_df,
        trades=trades_df,
        metadata=metadata,
        ml_diagnostics=ml_diagnostics,
    )
