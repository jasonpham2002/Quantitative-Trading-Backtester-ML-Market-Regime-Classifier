from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable
import datetime as dt
import io
import math
import os
import re
import sys
import threading
import time
import warnings

# Prevent macOS Apple Silicon double-libomp abort when PyTorch + XGBoost/LightGBM share a process.
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")
os.environ.setdefault("OMP_NUM_THREADS", "1")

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

from pipeline import (
    DataPipeline,
    LEGACY_CSV_PREFIX,
    LEGACY_SPY_ID,
    _ffill_prices_preserve_volume,
    get_shared_cache,
    normalize_daily_interval,
    normalize_phase2_adjustment,
    normalize_phase2_session,
    normalize_supported_interval,
    public_adjustment_label,
    prediction_horizon_details,
    macro_calendar_window,
    resolve_and_validate_phase4_options,
    sync_phase4_options_into_config,
    to_daily_session_df,
    to_interval_frame,
)
from market_calendar import (
    MarketCalendar,
    UTC,
    _ISO_DATE_ONLY_RE,
    _ISO_DATETIME_RE,
    _parse_iso_date,
    _parse_iso_timestamp_to_utc,
    format_series_timestamp,
    get_annualization_factor,
    get_market_calendar,
    is_datetime_bound,
    is_intraday_interval,
)
from tv_provider import ALLOWED_INTERVALS, resolve_effective_adjustment
if TYPE_CHECKING:
    from tv_cache import MarketDataCache
from tv_symbols import InstrumentIdentity, InvalidSymbolError, validate_symbol_input
from strategy import MACrossover, RSIMeanReversion, MLHybridStrategy, PureMLStrategy
from backtester import Backtest
from regimes import compute_regime_breakdown
from ml_metrics import (
    compute_feature_correlation,
    compute_permutation_importance,
    compute_quant_ml_metrics,
)
from preprocessing_pipeline import (
    FEATURE_SCHEMA_VERSION,
    Pipeline,
    TRANSFORM_VERSION,
    LEGACY_TRANSFORM_VERSION,
    SUPPORTED_TRANSFORM_VERSIONS,
)
from fundamental_features import is_non_equity_asset
from LogisticRegression import LogisticRegression
from ensemble_models import (
    ALL_INDIVIDUAL_MODELS,
    ENSEMBLE_MODELS,
    MODEL_LABELS,
    SoftVotingRegimeEnsemble,
    TORCH_MODELS,
    TREE_MODELS,
    TreeRegimeClassifier,
)
from torch_models import DeepRegimeClassifier
from hpo import SEQUENTIAL_MODELS, tune_pytorch_model, tune_tree_model


class JobCancelledError(RuntimeError):
    """Raised when a queued or active job is cancelled cooperatively."""


def _check_cancel(cancel_event: threading.Event | None) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise JobCancelledError("Job cancelled by user.")

ProgressCallback = Callable[[dict[str, Any]], None]

WATCHLIST_TICKERS: list[tuple[str, str]] = [
    ("AMEX:SPY", "SPDR S&P 500 ETF"),
    ("NASDAQ:QQQ", "Invesco QQQ Trust (Nasdaq-100)"),
    ("AMEX:IWM", "iShares Russell 2000 ETF"),
    ("NASDAQ:AAPL", "Apple Inc."),
    ("NASDAQ:MSFT", "Microsoft Corp."),
    ("NASDAQ:NVDA", "NVIDIA Corp."),
    ("NASDAQ:AMZN", "Amazon.com Inc."),
    ("NASDAQ:GOOGL", "Alphabet Inc."),
    ("NASDAQ:META", "Meta Platforms Inc."),
    ("NASDAQ:TSLA", "Tesla Inc."),
    ("NASDAQ:TLT", "iShares 20+ Year Treasury Bond ETF"),
    ("AMEX:GLD", "SPDR Gold Shares"),
    ("COINBASE:BTCUSD", "Bitcoin / USD (Coinbase)"),
    ("FX_IDC:EURUSD", "EUR / USD (FX_IDC)"),
]
_WATCHLIST_MAP = {cid: label for cid, label in WATCHLIST_TICKERS}
for _cid, _label in list(_WATCHLIST_MAP.items()):
    if ":" in _cid:
        _WATCHLIST_MAP.setdefault(_cid.split(":", 1)[1], _label)

_LEGACY_STEM_RE = re.compile(r"^[A-Z0-9._-]{1,20}$")
_SHA64_RE = re.compile(r"\A[0-9a-f]{64}\Z", re.ASCII)
_PROVENANCE_CTX = threading.local()


def normalize_ticker(raw: str | None) -> str:
    """Validates and normalizes a dataset ID (LEGACY:SPY_5Y, LEGACY_CSV:<STEM>, or canonical/bare TV symbol)."""
    if raw is None:
        raise ValueError("Ticker symbol cannot be empty.")
    cleaned = str(raw).strip().upper()
    if not cleaned:
        raise ValueError("Ticker symbol cannot be empty.")
    if cleaned == LEGACY_SPY_ID:
        return LEGACY_SPY_ID
    if cleaned.startswith(LEGACY_CSV_PREFIX):
        stem = cleaned[len(LEGACY_CSV_PREFIX):]
        if not stem or ".." in stem or not _LEGACY_STEM_RE.fullmatch(stem):
            raise ValueError(f"Invalid legacy CSV dataset ID '{raw}'.")
        return f"{LEGACY_CSV_PREFIX}{stem}"
    try:
        return validate_symbol_input(cleaned)
    except InvalidSymbolError as exc:
        raise ValueError(
            f"Invalid ticker symbol '{raw}': {exc}"
        ) from exc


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
        if val.tzinfo is not None:
            u = val.tz_convert("UTC")
            if u.hour == 0 and u.minute == 0 and u.second == 0 and u.microsecond == 0:
                return u.strftime("%Y-%m-%d")
            return u.strftime("%Y-%m-%dT%H:%M:%SZ")
        if val.hour == 0 and val.minute == 0 and val.second == 0 and val.microsecond == 0:
            return val.strftime("%Y-%m-%d")
        return val.strftime("%Y-%m-%dT%H:%M:%S")
    if isinstance(val, np.ndarray):
        return [_sanitize_value(v) for v in val.tolist()]
    if isinstance(val, dict):
        return {str(k): _sanitize_value(v) for k, v in val.items()}
    if isinstance(val, (list, tuple)):
        return [_sanitize_value(v) for v in val]
    if hasattr(val, "isoformat"):
        try:
            iso = val.isoformat()
            return iso[:10] if "T00:00:00" in iso or "T" not in iso else iso
        except Exception:
            return str(val)
    return val


def _safe_calendar(calendar_id: str | None) -> MarketCalendar | None:
    if not calendar_id:
        return None
    try:
        return get_market_calendar(calendar_id)
    except Exception:
        return None


def _slice_window_df(
    df: pd.DataFrame,
    start_date: str | None,
    end_date: str | None,
    *,
    calendar: MarketCalendar | None = None,
    interval: str = "1D",
    session_type: str = "regular",
) -> pd.DataFrame:
    """UTC-safe inclusive window slicer handling naive daily CSVs, UTC intraday/weekly, and exact ISO instants."""
    start_date = _parse_optional_date(start_date, "start_date")
    end_date = _parse_optional_date(end_date, "end_date")
    is_tz_aware = isinstance(df.index, pd.DatetimeIndex) and df.index.tz is not None
    if start_date and end_date:
        if calendar is not None and is_tz_aware:
            calendar.validate_bounds(start_date, end_date)
        else:
            s_is_dt = is_datetime_bound(start_date)
            e_is_dt = is_datetime_bound(end_date)
            s_ts = _parse_iso_timestamp_to_utc(start_date, UTC) if s_is_dt else pd.Timestamp(_parse_iso_date(start_date), tz="UTC")
            if e_is_dt:
                e_ts = _parse_iso_timestamp_to_utc(end_date, UTC)
                if e_ts < s_ts:
                    raise ValueError("End date must be on or after Start date.")
            else:
                e_excl = pd.Timestamp(_parse_iso_date(end_date), tz="UTC") + pd.Timedelta(days=1)
                if e_excl <= s_ts:
                    raise ValueError("End date must be on or after Start date.")
    if df.empty or (not start_date and not end_date):
        return df.copy()
    if is_tz_aware:
        if calendar is not None:
            return calendar.filter_df_by_bounds(
                df, start_date, end_date, interval=interval, session_type=session_type
            )
        out = df
        if start_date:
            s_ts = _parse_iso_timestamp_to_utc(start_date, UTC) if is_datetime_bound(start_date) else pd.Timestamp(_parse_iso_date(start_date), tz="UTC")
            out = out.loc[out.index >= s_ts]
        if end_date:
            if is_datetime_bound(end_date):
                e_ts = _parse_iso_timestamp_to_utc(end_date, UTC)
                out = out.loc[out.index <= e_ts]
            else:
                e_excl = pd.Timestamp(_parse_iso_date(end_date), tz="UTC") + pd.Timedelta(days=1)
                out = out.loc[out.index < e_excl]
        return out.copy()
    out = df.copy()
    if start_date:
        s_n = (
            _parse_iso_timestamp_to_utc(start_date, UTC).tz_localize(None)
            if is_datetime_bound(start_date)
            else pd.Timestamp(_parse_iso_date(start_date))
        )
        out = out.loc[out.index >= s_n]
    if end_date:
        if is_datetime_bound(end_date):
            e_n = _parse_iso_timestamp_to_utc(end_date, UTC).tz_localize(None)
            out = out.loc[out.index <= e_n]
        else:
            e_excl = pd.Timestamp(_parse_iso_date(end_date)) + pd.Timedelta(days=1)
            out = out.loc[out.index < e_excl]
    return out


@dataclass
class BacktestResult:
    """Structured result returned by engine.run_backtest(config)."""

    metrics: dict[str, Any]
    equity_curve: pd.DataFrame
    trades: pd.DataFrame
    metadata: dict[str, Any]
    ml_diagnostics: dict[str, Any] | None = None
    regime_breakdown: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serializes the full backtest result into JSON-safe dictionaries and record lists."""
        meta_iv = str(self.metadata.get("interval") or "1D")
        cal_id = self.metadata.get("calendar_id") or (self.metadata.get("data_provenance") or {}).get("calendar_id")
        cal = _safe_calendar(cal_id)

        eq_df = self.equity_curve.copy()
        orig_eq_index = list(eq_df.index)
        if not isinstance(eq_df.index, pd.RangeIndex):
            eq_df = eq_df.reset_index()
            first_col = eq_df.columns[0]
            if first_col != "date":
                eq_df = eq_df.rename(columns={first_col: "date"})
        eq_ts_fields = [format_series_timestamp(ts, interval=meta_iv, calendar=cal) for ts in orig_eq_index]
        if "date" in eq_df.columns and len(eq_ts_fields) == len(eq_df):
            eq_df["date"] = [tf["date"] for tf in eq_ts_fields]
            eq_df["timestamp"] = [tf["timestamp"] for tf in eq_ts_fields]
            eq_df["exchange_date"] = [tf["exchange_date"] for tf in eq_ts_fields]

        trades_df = self.trades.copy()
        for col, ts_col, ex_col in (
            ("entry_date", "entry_timestamp", "entry_exchange_date"),
            ("exit_date", "exit_timestamp", "exit_exchange_date"),
        ):
            if col in trades_df.columns and not trades_df.empty:
                t_fields = [format_series_timestamp(x, interval=meta_iv, calendar=cal) for x in trades_df[col]]
                trades_df[col] = [tf["date"] for tf in t_fields]
                trades_df[ts_col] = [tf["timestamp"] for tf in t_fields]
                trades_df[ex_col] = [tf["exchange_date"] for tf in t_fields]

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
            "regime_breakdown": _sanitize_value(self.regime_breakdown),
        }


def _normalize_parquet_df(df: pd.DataFrame) -> pd.DataFrame:
    """Normalizes DatetimeIndex and forward-fills prices (preserving Volume) for Parquet frames."""
    if "Date" in df.columns:
        df["Date"] = pd.to_datetime(df["Date"])
        df = df.set_index("Date")
    elif "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"])
        df = df.set_index("date")
    elif not isinstance(df.index, pd.DatetimeIndex):
        df.index = pd.to_datetime(df.index)

    return _ffill_prices_preserve_volume(df.sort_index())


def _read_parquet_df(file_path: Path) -> pd.DataFrame:
    """Reads a Parquet file via pandas or duckdb fallback, normalizing DatetimeIndex."""
    try:
        df = pd.read_parquet(file_path)
    except Exception:
        import duckdb

        escaped = str(file_path).replace("'", "''")
        df = duckdb.sql(f"SELECT * FROM read_parquet('{escaped}')").df()

    return _normalize_parquet_df(df)


def _discover_legacy_csv_datasets() -> dict[str, tuple[str, Path, str, str]]:
    """Maps distinct legacy dataset ID -> (display_ticker, path, format, provider).

    Never shadows canonical TradingView symbols (e.g. 'SPY' or 'AMEX:SPY').
    """
    found: dict[str, tuple[str, Path, str, str]] = {}

    if LEGACY_SPY_PATH.exists() and LEGACY_SPY_PATH.is_file():
        found[LEGACY_SPY_ID] = ("SPY", LEGACY_SPY_PATH, "csv", "legacy_csv")

    if DATA_DIR.exists() and DATA_DIR.is_dir():
        for path in sorted(DATA_DIR.iterdir()):
            if not path.is_file() or path.name.startswith("."):
                continue
            suffix = path.suffix.lower()
            if suffix not in {".csv", ".parquet"}:
                continue
            stem = path.stem.upper()
            if not _LEGACY_STEM_RE.fullmatch(stem):
                continue
            ticker = stem.split("_")[0].upper() if "_" in stem else stem
            dataset_id = f"{LEGACY_CSV_PREFIX}{stem}"
            found[dataset_id] = (ticker, path, suffix.lstrip("."), "legacy_csv_local")

    return found


def _discover_dataset_paths() -> dict[str, tuple[str, Path, str]]:
    """Read-only legacy compatibility shim for scripts/capture_legacy_baseline.py.

    Returns the pre-migration flat dataset_id -> (ticker, path, format) map.
    Never called by list_datasets(), load_dataset(), load_dataset_with_provenance(), or run_backtest().
    """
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


def _discover_cached_tv_datasets(cache: MarketDataCache | None = None) -> list[dict[str, Any]]:
    """Lists locally cached TradingView snapshots across all supported intervals (zero network)."""
    c = cache if cache is not None else get_shared_cache()
    meta_dir = c.meta_dir
    if not meta_dir.exists() or not meta_dir.is_dir():
        return []
    import json as _json

    by_canon: dict[str, dict[str, Any]] = {}
    for mf in sorted(meta_dir.glob("*.meta.json")):
        try:
            meta = _json.loads(mf.read_text(encoding="utf-8"))
            if not isinstance(meta, dict):
                continue
            lk = meta.get("logical_key") or {}
            iv = str(lk.get("interval", "")).strip()
            if iv not in ALLOWED_INTERVALS:
                continue
            inst = meta.get("instrument") or {}
            canon = str(inst.get("canonical_symbol") or "").strip().upper()
            if not canon or ":" not in canon:
                continue
            first_u = str(meta.get("first_bar_utc") or "")
            last_u = str(meta.get("last_finalized_bar_utc") or "")
            start_d = first_u[:10] if len(first_u) >= 10 else None
            end_d = last_u[:10] if len(last_u) >= 10 else None
            if canon not in by_canon:
                label = _WATCHLIST_MAP.get(canon) or _WATCHLIST_MAP.get(canon.split(":", 1)[1])
                display_name = f"{canon} — {label}" if label else canon
                by_canon[canon] = {
                    "id": canon,
                    "ticker": canon,
                    "canonical_symbol": canon,
                    "name": display_name,
                    "filename": None,
                    "format": "parquet",
                    "cached": True,
                    "source": "tradingview",
                    "dataset_kind": "tradingview_cached",
                    "rows": int(meta.get("row_count") or 0),
                    "start_date": start_d,
                    "end_date": end_d,
                    "snapshot_sha256": meta.get("active_snapshot_sha256"),
                    "replay_manifest_id": meta.get("active_manifest_id"),
                    "dataset_version": meta.get("dataset_version"),
                    "supported_intervals": list(ALLOWED_INTERVALS),
                    "cached_intervals": [iv],
                }
            else:
                entry = by_canon[canon]
                if iv not in entry["cached_intervals"]:
                    entry["cached_intervals"].append(iv)
                if iv == "1D":
                    entry["rows"] = int(meta.get("row_count") or 0)
                    entry["start_date"] = start_d
                    entry["end_date"] = end_d
                    entry["snapshot_sha256"] = meta.get("active_snapshot_sha256")
                    entry["replay_manifest_id"] = meta.get("active_manifest_id")
                    entry["dataset_version"] = meta.get("dataset_version")
        except Exception:
            continue
    return list(by_canon.values())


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


def _load_legacy_df_from_bytes(
    ticker: str,
    raw_bytes: bytes,
    fmt: str,
    *,
    source_name: str = "<bytes>",
) -> pd.DataFrame:
    buf = io.BytesIO(raw_bytes)
    if fmt == "parquet":
        df = _normalize_parquet_df(pd.read_parquet(buf))
    else:
        dp = DataPipeline(start_date=None, end_date=None, ticker=ticker)
        df = dp.fetch_data(buf)
        if not isinstance(df.index, pd.DatetimeIndex):
            df.index = pd.to_datetime(df.index)
        df = df.sort_index()
    if "Close" not in df.columns:
        raise ValueError(f"Dataset '{source_name}' is missing required 'Close' column.")
    return df


def list_datasets(*, cache: MarketDataCache | None = None) -> list[dict[str, Any]]:
    """Lists distinct dataset identities: LEGACY:SPY_5Y, LEGACY_CSV:*, cached TradingView, and watchlist."""
    datasets: list[dict[str, Any]] = []

    # 1. Explicit legacy CSV datasets (never merged with TradingView symbols)
    for dataset_id, (ticker, path, fmt, provider_name) in _discover_legacy_csv_datasets().items():
        try:
            df = _load_df_from_path(ticker, path, fmt)
            if df.empty:
                continue
            label = _WATCHLIST_MAP.get(ticker.upper())
            if dataset_id == LEGACY_SPY_ID:
                display_name = f"LEGACY:SPY_5Y — Frozen 5Y SPY Baseline ({path.name})"
                kind = "legacy_spy_5y"
            else:
                display_name = f"{dataset_id} — {label} ({path.name})" if label else f"{dataset_id} ({path.name})"
                kind = "legacy_csv"
            datasets.append({
                "id": dataset_id,
                "ticker": ticker,
                "canonical_symbol": None,
                "name": display_name,
                "filename": path.name,
                "format": fmt,
                "cached": True,
                "source": provider_name,
                "dataset_kind": kind,
                "rows": int(len(df)),
                "start_date": df.index.min().strftime("%Y-%m-%d"),
                "end_date": df.index.max().strftime("%Y-%m-%d"),
                "supported_intervals": ["1D"],
            })
        except Exception:
            continue

    # 2. Cached TradingView daily datasets
    cached_tv_ids: set[str] = set()
    for item in _discover_cached_tv_datasets(cache=cache):
        cached_tv_ids.add(item["id"])
        datasets.append(item)

    # 3. Curated TradingView watchlist (on-demand via tradingview-rs)
    for canon, label in WATCHLIST_TICKERS:
        if canon in cached_tv_ids:
            continue
        datasets.append({
            "id": canon,
            "ticker": canon,
            "canonical_symbol": canon,
            "name": f"{canon} — {label}",
            "filename": None,
            "format": "tradingview",
            "cached": False,
            "source": "tradingview",
            "dataset_kind": "tradingview_watchlist",
            "rows": None,
            "start_date": None,
            "end_date": None,
            "supported_intervals": list(ALLOWED_INTERVALS),
        })

    return datasets


def _format_utc_canonical_ts(ts: pd.Timestamp) -> str:
    u = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    frac_ns = int(u.microsecond) * 1000 + int(u.nanosecond)
    if frac_ns == 0:
        return u.strftime("%Y-%m-%dT%H:%M:%SZ")
    frac_str = f"{frac_ns:09d}".rstrip("0")
    return f"{u.strftime('%Y-%m-%dT%H:%M:%S')}.{frac_str}Z"


def _parse_optional_date(raw: Any, field_name: str) -> str | None:
    if raw is None:
        return None
    if isinstance(raw, bool):
        raise ValueError(f"Invalid {field_name} '{raw}'. Expected YYYY-MM-DD or ISO-8601 UTC timestamp.")
    if isinstance(raw, pd.Timestamp):
        if pd.isna(raw):
            raise ValueError(f"Invalid {field_name} '{raw}'. Expected YYYY-MM-DD or ISO-8601 UTC timestamp.")
        return _format_utc_canonical_ts(raw)
    if isinstance(raw, dt.datetime):
        return _format_utc_canonical_ts(pd.Timestamp(raw))
    if isinstance(raw, dt.date):
        return raw.strftime("%Y-%m-%d")
    if not isinstance(raw, str):
        raise ValueError(f"Invalid {field_name} '{raw}'. Expected YYYY-MM-DD or ISO-8601 UTC timestamp.")
    s = raw.strip()
    if not s:
        return None
    try:
        if _ISO_DATE_ONLY_RE.fullmatch(s):
            return _parse_iso_date(s).isoformat()
        if _ISO_DATETIME_RE.fullmatch(s):
            return _format_utc_canonical_ts(_parse_iso_timestamp_to_utc(s, UTC))
    except ValueError as exc:
        raise ValueError(f"Invalid {field_name} '{raw}'. Expected YYYY-MM-DD or ISO-8601 UTC timestamp.") from exc
    raise ValueError(f"Invalid {field_name} '{raw}'. Expected YYYY-MM-DD or ISO-8601 UTC timestamp.")


def _build_legacy_provenance(
    *,
    dataset_id: str,
    ticker: str,
    provider_name: str,
    path: Path,
    df: pd.DataFrame,
    requested_start: str | None,
    requested_end: str | None,
) -> dict[str, Any]:
    import hashlib as _hashlib

    file_sha = None
    try:
        file_sha = _hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        pass
    first_d = df.index.min().strftime("%Y-%m-%d") if not df.empty else None
    last_d = df.index.max().strftime("%Y-%m-%d") if not df.empty else None
    return {
        "provider": provider_name,
        "provider_version": "local_csv",
        "dataset_id": dataset_id,
        "canonical_symbol": None,
        "requested_symbol": dataset_id,
        "effective_symbol": ticker,
        "requested_adjustment": "legacy_adjusted_close",
        "effective_adjustment": "legacy_adjusted_close",
        "adjustment_fallback_reason": None,
        "requested_session_type": "regular",
        "sent_session_type": "regular",
        "effective_session_type": "regular",
        "session_verification_status": "legacy_static_csv",
        "interval": "1D",
        "requested_start_utc": requested_start,
        "requested_end_utc": requested_end,
        "effective_first_utc": first_d,
        "effective_last_utc": last_d,
        "calendar_id": None,
        "exchange_timezone": None,
        "data_server": "local_file",
        "feed_delay_sec": None,
        "row_count": int(len(df)),
        "cache_status": "local_file",
        "served_from": "legacy_csv",
        "snapshot_sha256": file_sha,
        "replay_manifest_id": None,
        "dataset_version": None,
        "finalized_only": True,
        "fetched_at_utc": None,
        "accessed_at_utc": pd.Timestamp.now(tz="UTC").isoformat(),
        "coverage_report": None,
        "warnings": [],
        "source_path": path.name,
    }


def _enrich_tv_provenance(prov_dict: dict[str, Any], *, dataset_id: str) -> dict[str, Any]:
    out = dict(prov_dict)
    out["dataset_id"] = dataset_id
    out["provider"] = "tradingview"
    out["requested_adjustment_public"] = public_adjustment_label(out.get("requested_adjustment"))
    out["effective_adjustment_public"] = public_adjustment_label(out.get("effective_adjustment"))
    is_bypass = out.get("cache_status") == "bypass"
    out["replayable"] = bool(not is_bypass and out.get("snapshot_sha256") and out.get("replay_manifest_id"))
    if is_bypass:
        out["ephemeral_bypass"] = True
    return out


def _load_dataset_impl(
    dataset_id: str,
    start_date: str | None = None,
    end_date: str | None = None,
    progress_cb: ProgressCallback | None = None,
    *,
    interval: str = "1D",
    adjustment: str = "dividends",
    session_type: str = "regular",
    drop_incomplete_last_bar: bool = True,
    allow_partial_history: bool = False,
    force_refresh: bool = False,
    cache_only: bool = False,
    snapshot_sha256: str | None = None,
    replay_manifest_id: str | None = None,
    expected_dataset_version: int | None = None,
    cache: MarketDataCache | None = None,
) -> tuple[str, pd.DataFrame, dict[str, Any]]:
    key = normalize_ticker(dataset_id)
    req_start = _parse_optional_date(start_date, "start_date")
    req_end = _parse_optional_date(end_date, "end_date")
    if req_start is not None and req_end is not None:
        s_is_dt = is_datetime_bound(req_start)
        e_is_dt = is_datetime_bound(req_end)
        if s_is_dt and e_is_dt:
            s_chk = pd.Timestamp(req_start)
            e_chk = pd.Timestamp(req_end)
            s_chk_u = s_chk.tz_localize("UTC") if s_chk.tzinfo is None else s_chk.tz_convert("UTC")
            e_chk_u = e_chk.tz_localize("UTC") if e_chk.tzinfo is None else e_chk.tz_convert("UTC")
            if e_chk_u < s_chk_u:
                raise ValueError("End date must be on or after Start date.")
        elif not s_is_dt and not e_is_dt:
            if req_end[:10] < req_start[:10]:
                raise ValueError("End date must be on or after Start date.")
    canon_interval = normalize_supported_interval(interval)
    canon_adj = normalize_phase2_adjustment(adjustment)
    canon_sess = normalize_phase2_session(session_type)

    if snapshot_sha256 is not None and not _SHA64_RE.fullmatch(str(snapshot_sha256)):
        raise ValueError(f"Invalid snapshot_sha256: expected exact 64 lowercase hex characters.")
    if replay_manifest_id is not None and not _SHA64_RE.fullmatch(str(replay_manifest_id)):
        raise ValueError(f"Invalid replay_manifest_id: expected exact 64 lowercase hex characters.")

    # Explicit legacy CSV paths ONLY — never shadow canonical TradingView requests!
    if key == LEGACY_SPY_ID or key.startswith(LEGACY_CSV_PREFIX):
        if canon_interval != "1D":
            raise ValueError(
                f"Legacy CSV dataset '{key}' only supports daily ('1D') interval (requested '{canon_interval}')."
            )
        if req_start is not None and req_end is not None and (is_datetime_bound(req_start) != is_datetime_bound(req_end)):
            s_l = pd.Timestamp(req_start)
            s_n = s_l.tz_convert("UTC").tz_localize(None) if s_l.tzinfo is not None else s_l
            if is_datetime_bound(req_end):
                e_l = pd.Timestamp(req_end)
                e_n = e_l.tz_convert("UTC").tz_localize(None) if e_l.tzinfo is not None else e_l
                if e_n < s_n:
                    raise ValueError("End date must be on or after Start date.")
            else:
                e_excl = pd.Timestamp(req_end[:10]) + pd.Timedelta(days=1)
                if e_excl <= s_n:
                    raise ValueError("End date must be on or after Start date.")
        legacy_catalog = _discover_legacy_csv_datasets()
        matched = legacy_catalog.get(key)
        if matched is None:
            raise ValueError(f"Legacy dataset '{key}' was not found on disk.")
        if snapshot_sha256 or replay_manifest_id:
            raise ValueError(
                f"TradingView snapshot replay options cannot be used with legacy CSV dataset '{key}'."
            )
        ticker, path, fmt, provider_name = matched
        df = _load_df_from_path(ticker, path, fmt)
        prov = _build_legacy_provenance(
            dataset_id=key,
            ticker=ticker,
            provider_name=provider_name,
            path=path,
            df=df,
            requested_start=req_start,
            requested_end=req_end,
        )
        return ticker, df, prov

    # Route ALL canonical & bare symbols exclusively through shared MarketDataCache (zero yfinance fallback)
    start_s = req_start
    end_s = req_end
    tv_cache = cache if cache is not None else get_shared_cache()

    is_replay = bool(snapshot_sha256 or replay_manifest_id)
    if is_replay and force_refresh:
        raise ValueError("Cannot combine explicit snapshot replay with force_refresh=True.")

    _emit(progress_cb, {
        "stage": "fetching" if not is_replay else "loading",
        "percent": 10,
        "message": (
            f"Replaying pinned snapshot for {key}..."
            if is_replay
            else f"Loading {key} ({canon_interval}, {public_adjustment_label(canon_adj)}, {canon_sess}) via TradingView..."
        ),
    })

    cache_res = tv_cache.get_ohlcv(
        key,
        interval=canon_interval,
        start_date=start_s,
        end_date=end_s,
        adjustment=canon_adj,
        session_type=canon_sess,
        drop_incomplete_last_bar=bool(drop_incomplete_last_bar),
        allow_partial_history=bool(allow_partial_history),
        force_refresh=bool(force_refresh),
        cache_only=bool(cache_only or is_replay),
        snapshot_sha256=snapshot_sha256,
        replay_manifest_id=replay_manifest_id,
        expected_dataset_version=expected_dataset_version,
    )
    df = to_interval_frame(cache_res.df, interval=canon_interval, calendar_id=cache_res.provenance.calendar_id)
    if df.empty or "Close" not in df.columns or df["Close"].dropna().empty:
        raise ValueError(f"No valid Close price data returned for '{key}'.")
    canon_sym = cache_res.provenance.canonical_symbol
    prov = _enrich_tv_provenance(cache_res.provenance.to_dict(), dataset_id=key)
    if not drop_incomplete_last_bar and cache_res.provisional_df is not None and not cache_res.provisional_df.empty:
        prov["provisional_bar_count"] = int(len(cache_res.provisional_df))
        prov.setdefault("warnings", []).append(
            f"INCLUDE_INCOMPLETE_LAST_BAR_EXPLICIT: {len(cache_res.provisional_df)} provisional bar(s) "
            "observed at fetch time; finalized Parquet snapshots exclude provisional bars."
        )
    _emit(progress_cb, {
        "stage": "loading",
        "percent": 16,
        "message": f"Loaded {len(df)} bars for {canon_sym} ({prov.get('served_from')}, {prov.get('cache_status')}).",
    })
    return canon_sym, df, prov


def load_dataset(
    dataset_id: str,
    start_date: str | None = None,
    end_date: str | None = None,
    progress_cb: ProgressCallback | None = None,
    *,
    interval: str = "1D",
    adjustment: str = "dividends",
    session_type: str = "regular",
    drop_incomplete_last_bar: bool = True,
    allow_partial_history: bool = False,
    force_refresh: bool = False,
    cache_only: bool = False,
    snapshot_sha256: str | None = None,
    replay_manifest_id: str | None = None,
    expected_dataset_version: int | None = None,
    cache: MarketDataCache | None = None,
) -> tuple[str, pd.DataFrame]:
    """Loads a daily dataset (LEGACY:SPY_5Y, LEGACY_CSV:*, or TradingView EXCHANGE:SYMBOL / bare ticker).

    Returns ``(ticker, df)`` for backward compatibility with existing callers and tests.
    Use ``load_dataset_with_provenance()`` to also receive full ``DataProvenance``.
    """
    ticker, df, prov = _load_dataset_impl(
        dataset_id,
        start_date=start_date,
        end_date=end_date,
        progress_cb=progress_cb,
        interval=interval,
        adjustment=adjustment,
        session_type=session_type,
        drop_incomplete_last_bar=drop_incomplete_last_bar,
        allow_partial_history=allow_partial_history,
        force_refresh=force_refresh,
        cache_only=cache_only,
        snapshot_sha256=snapshot_sha256,
        replay_manifest_id=replay_manifest_id,
        expected_dataset_version=expected_dataset_version,
        cache=cache,
    )
    _PROVENANCE_CTX.last = prov
    return ticker, df


_ORIG_LOAD_DATASET = load_dataset


def load_dataset_with_provenance(
    dataset_id: str,
    start_date: str | None = None,
    end_date: str | None = None,
    progress_cb: ProgressCallback | None = None,
    *,
    loader_fn: Callable[..., tuple[str, pd.DataFrame]] | None = None,
    interval: str = "1D",
    adjustment: str = "dividends",
    session_type: str = "regular",
    execution_mode: str = "same_bar_close_legacy",
    drop_incomplete_last_bar: bool = True,
    allow_partial_history: bool = False,
    force_refresh: bool = False,
    cache_only: bool = False,
    snapshot_sha256: str | None = None,
    replay_manifest_id: str | None = None,
    expected_dataset_version: int | None = None,
    cache: MarketDataCache | None = None,
) -> tuple[str, pd.DataFrame, dict[str, Any]]:
    """Acquires and pins a daily dataset ONCE, returning ``(ticker, df, provenance_dict)``.

    Preserves monkeypatching of ``engine.load_dataset`` / ``sweep.load_dataset`` /
    ``walk_forward.load_dataset`` in existing unit tests.
    """
    effective_loader = loader_fn if loader_fn is not None else load_dataset
    if effective_loader is _ORIG_LOAD_DATASET:
        ticker, df, prov = _load_dataset_impl(
            dataset_id,
            start_date=start_date,
            end_date=end_date,
            progress_cb=progress_cb,
            interval=interval,
            adjustment=adjustment,
            session_type=session_type,
            drop_incomplete_last_bar=drop_incomplete_last_bar,
            allow_partial_history=allow_partial_history,
            force_refresh=force_refresh,
            cache_only=cache_only,
            snapshot_sha256=snapshot_sha256,
            replay_manifest_id=replay_manifest_id,
            expected_dataset_version=expected_dataset_version,
            cache=cache,
        )
        prov.update(adjustment=normalize_phase2_adjustment(adjustment), session_type=normalize_phase2_session(session_type), execution_mode=execution_mode)
        _PROVENANCE_CTX.last = prov
        return ticker, df, prov

    # Monkeypatched loader (unit test mock returning (ticker, df))
    ticker, df = effective_loader(
        dataset_id,
        start_date=start_date,
        end_date=end_date,
        progress_cb=progress_cb,
    )
    first_d = df.index.min().strftime("%Y-%m-%d") if not df.empty and hasattr(df.index.min(), "strftime") else None
    last_d = df.index.max().strftime("%Y-%m-%d") if not df.empty and hasattr(df.index.max(), "strftime") else None
    prov = {
        "provider": "mocked_loader",
        "dataset_id": str(dataset_id),
        "canonical_symbol": None,
        "requested_symbol": str(dataset_id),
        "effective_symbol": str(ticker),
        "interval": normalize_supported_interval(interval),
        "requested_adjustment": normalize_phase2_adjustment(adjustment),
        "effective_adjustment": normalize_phase2_adjustment(adjustment),
        "requested_session_type": normalize_phase2_session(session_type),
        "adjustment": normalize_phase2_adjustment(adjustment),
        "session_type": normalize_phase2_session(session_type),
        "execution_mode": execution_mode,
        "effective_session_type": None,
        "session_verification_status": "mocked_loader",
        "effective_first_utc": first_d,
        "effective_last_utc": last_d,
        "row_count": int(len(df)),
        "cache_status": "mocked",
        "served_from": "mocked_loader",
        "snapshot_sha256": None,
        "replay_manifest_id": None,
        "dataset_version": None,
        "fetched_at_utc": None,
        "warnings": [],
    }
    return ticker, df, prov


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
            "description": "Gates technical entries with an out-of-sample ML regime classifier (NumPy, Tree Ensembles, Soft-Voting, or PyTorch).",
            "params": _shared_ml_param_schemas(is_pure=False),
        },
        {
            "id": "PureMLStrategy",
            "name": "Pure ML Regime",
            "category": "Pure ML",
            "description": "Trades Long/Cash directly from smoothed ML bullish probabilities using an entry/exit hysteresis band.",
            "params": _shared_ml_param_schemas(is_pure=True),
        },
    ]



def _shared_ml_param_schemas(is_pure: bool) -> list[dict[str, Any]]:
    """Shared ML classifier, ensemble, tree, PyTorch, CV, and HPO schema definitions."""
    val_models = ["mlp", "lstm", "gru", "cnn1d", "transformer", "xgboost", "lightgbm", "voting_ensemble"]
    torch_models = ["mlp", "lstm", "gru", "cnn1d", "transformer"]
    tree_models = ["xgboost", "lightgbm", "random_forest"]
    tree_or_ens = ["xgboost", "lightgbm", "random_forest", "voting_ensemble"]
    gbdt_or_ens = ["xgboost", "lightgbm", "voting_ensemble"]
    hpo_models = torch_models + tree_models

    params: list[dict[str, Any]] = []
    if is_pure:
        params.extend([
            {
                "name": "entry_threshold",
                "label": "Long entry P(Bull) >= ",
                "type": "number",
                "default": 0.45,
                "min": 0.05,
                "max": 0.95,
                "step": 0.01,
                "group": "Signal rules",
            },
            {
                "name": "exit_threshold",
                "label": "Cash exit P(Bull) <= ",
                "type": "number",
                "default": 0.35,
                "min": 0.05,
                "max": 0.95,
                "step": 0.01,
                "group": "Signal rules",
            },
            {
                "name": "smooth_window",
                "label": "Probability smoothing (days)",
                "type": "integer",
                "default": 3,
                "min": 1,
                "max": 15,
                "step": 1,
                "group": "Signal rules",
            },
        ])
    else:
        params.extend([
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
        ])

    params.extend([
        {
            "name": "model_type",
            "label": "Regime classifier model",
            "type": "select",
            "default": "xgboost" if is_pure else "logistic_regression",
            "options": [
                {"value": "logistic_regression", "label": "Logistic Regression (NumPy)"},
                {"value": "xgboost", "label": "XGBoost (GBDT)"},
                {"value": "lightgbm", "label": "LightGBM (GBDT)"},
                {"value": "random_forest", "label": "Random Forest (Ensemble)"},
                {"value": "voting_ensemble", "label": "Soft-Voting Meta-Ensemble"},
                {"value": "mlp", "label": "MLP (PyTorch)"},
                {"value": "lstm", "label": "LSTM (PyTorch)"},
                {"value": "gru", "label": "GRU (PyTorch)"},
                {"value": "cnn1d", "label": "1D-CNN (PyTorch)"},
                {"value": "transformer", "label": "Transformer (PyTorch)"},
            ],
            "group": "ML classifier",
        },
        {
            "name": "ensemble_members",
            "label": "Soft-Voting ensemble members (min 2)",
            "type": "multiselect",
            "default": ["xgboost", "lightgbm", "logistic_regression"],
            "options": [
                {"value": "xgboost", "label": "XGBoost"},
                {"value": "lightgbm", "label": "LightGBM"},
                {"value": "random_forest", "label": "Random Forest"},
                {"value": "logistic_regression", "label": "LogReg (NumPy)"},
                {"value": "mlp", "label": "MLP"},
                {"value": "lstm", "label": "LSTM"},
                {"value": "gru", "label": "GRU"},
                {"value": "cnn1d", "label": "1D-CNN"},
                {"value": "transformer", "label": "Transformer"},
            ],
            "group": "ML classifier",
            "visible_when": {"model_type": ["voting_ensemble"]},
        },
        {
            "name": "ensemble_weighting",
            "label": "Ensemble weighting",
            "type": "select",
            "default": "val_auc",
            "options": [
                {"value": "val_auc", "label": "Validation-AUC weighted"},
                {"value": "equal", "label": "Equal weights (1/M)"},
            ],
            "group": "ML classifier",
            "visible_when": {"model_type": ["voting_ensemble"]},
        },
        {
            "name": "feature_set",
            "label": "Feature set",
            "type": "select",
            "default": "extended" if is_pure else "basic",
            "options": [
                {"value": "basic", "label": "Basic (4 features)"},
                {"value": "extended", "label": "Extended (14 stationary features)"},
                {"value": "macro", "label": "Macro (18 features: +4 PIT macro)"},
                {"value": "full_quant", "label": "Full Quant (24 features: +6 PIT fundamentals)"},
            ],
            "group": "ML classifier",
        },
        {
            "name": "split_policy",
            "label": "Split policy",
            "type": "select",
            "default": "purged_v2",
            "options": [
                {"value": "purged_v2", "label": "Purged v2 (Leak-free default)"},
                {"value": "legacy_v1", "label": "Legacy v1 (Unpurged parity)"},
            ],
            "group": "ML classifier",
        },
        {
            "name": "lookback_mode",
            "label": "Lookback mode",
            "type": "select",
            "default": "bar_native",
            "options": [
                {"value": "bar_native", "label": "Bar-native (default)"},
                {"value": "trading_day_scaled", "label": "Trading-day scaled"},
                {"value": "calendar_time_scaled", "label": "Calendar-time scaled"},
            ],
            "group": "ML classifier",
        },
        {
            "name": "prediction_horizon_bars",
            "label": "Prediction horizon (mode units)",
            "type": "integer",
            "default": 5,
            "min": 1,
            "max": 60,
            "step": 1,
            "group": "ML classifier",
        },
        {
            "name": "fundamental_lag_days",
            "label": "Fundamental lag (days)",
            "type": "integer",
            "default": 45,
            "min": 0,
            "max": 180,
            "step": 5,
            "group": "ML classifier",
            "visible_when": {"feature_set": ["full_quant"]},
        },
        {
            "name": "non_equity_fallback",
            "label": "Non-equity / ineligible fallback",
            "type": "select",
            "default": "macro",
            "options": [
                {"value": "macro", "label": "Fallback to Macro (18F)"},
                {"value": "fixed_width_imputed", "label": "Keep 24F (zero-imputed)"},
                {"value": "error", "label": "Raise error"},
            ],
            "group": "ML classifier",
            "visible_when": {"feature_set": ["full_quant"]},
        },
        {
            "name": "include_missing_flags",
            "label": "Append missingness indicator flags",
            "type": "boolean",
            "default": False,
            "group": "ML classifier",
            "visible_when": {"feature_set": ["macro", "full_quant"]},
        },
    ])

    if not is_pure:
        params.extend([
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
        ])

    params.extend([
        {
            "name": "train_ratio",
            "label": "Train split ratio",
            "type": "number",
            "default": 0.65 if is_pure else 0.80,
            "min": 0.40,
            "max": 0.85,
            "step": 0.05,
            "group": "ML classifier",
        },
        {
            "name": "val_ratio",
            "label": "Validation split ratio (Val/Early-Stop)",
            "type": "number",
            "default": 0.15,
            "min": 0.05,
            "max": 0.30,
            "step": 0.05,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": val_models},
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
            "name": "tree_n_estimators",
            "label": "Trees / boosting rounds",
            "type": "integer",
            "default": 200,
            "min": 20,
            "max": 600,
            "step": 20,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": tree_or_ens},
        },
        {
            "name": "tree_max_depth",
            "label": "Max tree depth",
            "type": "integer",
            "default": 4,
            "min": 2,
            "max": 12,
            "step": 1,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": tree_or_ens},
        },
        {
            "name": "tree_lr",
            "label": "Boosting learning rate",
            "type": "number",
            "default": 0.05,
            "min": 0.005,
            "max": 0.30,
            "step": 0.005,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": gbdt_or_ens},
        },
        {
            "name": "tree_subsample",
            "label": "Row subsample ratio",
            "type": "number",
            "default": 0.85,
            "min": 0.50,
            "max": 1.00,
            "step": 0.05,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": gbdt_or_ens},
        },
        {
            "name": "tree_colsample",
            "label": "Feature subsample ratio",
            "type": "number",
            "default": 0.85,
            "min": 0.30,
            "max": 1.00,
            "step": 0.05,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": tree_or_ens},
        },
        {
            "name": "lgb_num_leaves",
            "label": "LightGBM max leaves",
            "type": "integer",
            "default": 15,
            "min": 4,
            "max": 64,
            "step": 1,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": ["lightgbm"]},
        },
        {
            "name": "rf_min_samples_leaf",
            "label": "Min samples per leaf",
            "type": "integer",
            "default": 5,
            "min": 1,
            "max": 30,
            "step": 1,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": ["random_forest"]},
        },
        {
            "name": "tree_patience",
            "label": "Early stopping rounds",
            "type": "integer",
            "default": 20,
            "min": 5,
            "max": 80,
            "step": 5,
            "group": "ML hyperparameters",
            "visible_when": {"model_type": gbdt_or_ens},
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
            "visible_when": {"model_type": torch_models},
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
            "visible_when": {"model_type": torch_models},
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
            "visible_when": {"model_type": torch_models},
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
            "visible_when": {"model_type": torch_models},
        },
        {
            "name": "enable_cv",
            "label": "Walk-forward cross-validation",
            "type": "boolean",
            "default": False,
            "group": "Cross-validation",
        },
        {
            "name": "cv_mode",
            "label": "CV window mode",
            "type": "select",
            "default": "expanding",
            "options": [
                {"value": "expanding", "label": "Expanding window"},
                {"value": "rolling", "label": "Rolling window"},
            ],
            "group": "Cross-validation",
            "visible_when": {"enable_cv": ["true"]},
        },
        {
            "name": "cv_folds",
            "label": "Walk-forward folds",
            "type": "integer",
            "default": 4,
            "min": 3,
            "max": 5,
            "step": 1,
            "group": "Cross-validation",
            "visible_when": {"enable_cv": ["true"]},
        },
        {
            "name": "cv_purge_gap",
            "label": "Purge gap (trading days)",
            "type": "integer",
            "default": 5,
            "min": 0,
            "max": 20,
            "step": 1,
            "group": "Cross-validation",
            "visible_when": {"enable_cv": ["true"]},
        },
        {
            "name": "enable_hpo",
            "label": "Tune hyperparameters (separated set)",
            "type": "boolean",
            "default": False,
            "group": "Hyperparameter tuning",
            "visible_when": {"model_type": hpo_models},
        },
        {
            "name": "hpo_budget",
            "label": "Tuning search budget",
            "type": "select",
            "default": "quick",
            "options": [
                {"value": "quick", "label": "Quick (6 trials)"},
                {"value": "thorough", "label": "Thorough (12 trials)"},
            ],
            "group": "Hyperparameter tuning",
            "visible_when": {
                "model_type": hpo_models,
                "enable_hpo": ["true"],
            },
        },
        {
            "name": "hpo_metric",
            "label": "Tuning selection metric",
            "type": "select",
            "default": "roc_auc",
            "options": [
                {"value": "roc_auc", "label": "ROC-AUC (higher better)"},
                {"value": "f1_score", "label": "F1 Score (higher better)"},
                {"value": "log_loss", "label": "Log Loss (lower better)"},
            ],
            "group": "Hyperparameter tuning",
            "visible_when": {
                "model_type": hpo_models,
                "enable_hpo": ["true"],
            },
        },
    ])
    return params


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


def _build_base_strategy(
    base_name: str,
    target_df: pd.DataFrame,
    full_df: pd.DataFrame,
    ticker: str,
    params: dict[str, Any],
) -> tuple[Any, dict[str, Any]]:
    """Shared factory for standalone/hybrid technical base strategies."""
    if base_name == "MACrossover":
        short_w = int(params.get("short_window", 20))
        long_w = int(params.get("long_window", 50))
        strat = MACrossover(
            target_df.copy(),
            short_window=short_w,
            long_window=long_w,
            full_data=full_df,
            ticker=ticker,
        )
        return strat, {"short_window": short_w, "long_window": long_w}

    win = int(params.get("time_window", 14))
    oversold = float(params.get("oversold", 30))
    overbought = float(params.get("overbought", 70))
    strat = RSIMeanReversion(
        target_df.copy(),
        time_window=win,
        full_data=full_df,
        ticker=ticker,
        oversold=oversold,
        overbought=overbought,
    )
    return strat, {"time_window": win, "oversold": oversold, "overbought": overbought}


def _prior_scaled_context(
    clean_df: pd.DataFrame,
    feature_names: list[str],
    train_df: pd.DataFrame,
    target_first_ts: Any,
    seq_len: int,
    *,
    ml_pipe: Pipeline | None = None,
    split_name: str | None = None,
    transform_state: dict[str, Any] | None = None,
) -> np.ndarray | None:
    """Returns `seq_len - 1` true immediately preceding feature rows (including purged rows, zero targets)."""
    if seq_len == 1:
        return np.empty((0, len(feature_names)))
    if ml_pipe is not None and hasattr(ml_pipe, "get_prior_scaled_context"):
        try:
            if split_name is not None and transform_state is None:
                ctx = ml_pipe.get_partition_prior_context(split_name, seq_len)
                if ctx is not None and len(ctx) >= seq_len - 1:
                    return ctx
            if clean_df is not None and len(clean_df) > 0:
                pos_arr = np.flatnonzero(clean_df.index < target_first_ts)
                if len(pos_arr) >= seq_len - 1:
                    start_pos = int(pos_arr[-1]) + 1
                    ctx = ml_pipe.get_prior_scaled_context(start_pos, seq_len, transform_state=transform_state)
                    if ctx is not None and len(ctx) >= seq_len - 1:
                        return ctx
        except Exception:
            pass
    prior_raw = clean_df.loc[clean_df.index < target_first_ts, feature_names].tail(seq_len - 1).values
    if len(prior_raw) < seq_len - 1:
        return None
    tr_raw = train_df[feature_names].values
    mu = np.mean(tr_raw, axis=0)
    sd = np.std(tr_raw, axis=0)
    sd[sd == 0] = 1e-10
    return (prior_raw - mu) / sd


def _extract_phase4_ml_settings(config: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
    """Resolves and strictly validates unified Phase 4 ML/quant & replay settings."""
    return resolve_and_validate_phase4_options(config, params)


def _resolve_input_manifest_pins(
    *,
    phase4_opts: dict[str, Any],
    cache: MarketDataCache | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Resolves & validates primary OHLCV and manifest identity pins from ``input_manifest_id``."""
    cfg = dict(config or {})
    snapshot_sha256 = phase4_opts["snapshot_sha256"]
    replay_manifest_id = phase4_opts["replay_manifest_id"]
    input_manifest_id = phase4_opts["input_manifest_id"]
    expected_dataset_version = phase4_opts["expected_dataset_version"]
    cache_only = bool(phase4_opts["cache_only"])
    force_refresh = bool(phase4_opts["force_refresh"])
    fund_lag = phase4_opts.get("fundamental_lag_days")

    raw_ds = cfg.get("dataset_id")
    raw_iv = cfg.get("interval")
    raw_adj = cfg.get("adjustment")
    raw_sess = cfg.get("session_type")
    start_date = _parse_optional_date(cfg.get("start_date"), "start_date")
    end_date = _parse_optional_date(cfg.get("end_date"), "end_date")
    m_body: dict[str, Any] | None = None

    if (cfg.get("strategy") in {"MLHybridStrategy", "PureMLStrategy"}
            and phase4_opts.get("feature_set") in {"macro", "full_quant"}
            and (snapshot_sha256 or replay_manifest_id or expected_dataset_version is not None)
            and not input_manifest_id):
        from tv_cache import SnapshotIdentityMismatchError
        raise SnapshotIdentityMismatchError("Multi-input replay requires input_manifest_id; primary OHLCV pins cannot reproduce macro/fundamental inputs. Re-run on latest to create a complete manifest.")

    if input_manifest_id:
        from tv_cache import (
            SUPPORTED_FEATURE_SCHEMA_VERSIONS,
            SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS,
            SnapshotIdentityMismatchError,
            resolve_effective_manifest_lag,
            resolve_manifest_effective_field,
        )

        _im_cache = cache
        if _im_cache is None:
            try:
                _im_cache = get_shared_cache()
            except Exception:
                _im_cache = None
        if _im_cache is None:
            raise ValueError(f"Cannot resolve input_manifest_id={input_manifest_id!r} without an available cache.")
        m_body = _im_cache.read_input_manifest(str(input_manifest_id))
        m_sv = m_body.get("schema_version")
        if not isinstance(m_sv, str) or m_sv not in SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS:
            raise SnapshotIdentityMismatchError("Unsupported pinned input manifest schema version")
        m_fsv = m_body.get("feature_schema_version", FEATURE_SCHEMA_VERSION)
        if not isinstance(m_fsv, str) or m_fsv not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
            raise SnapshotIdentityMismatchError("Unsupported pinned feature schema version")
        m_tv = m_body.get("transform_version", LEGACY_TRANSFORM_VERSION)
        if not isinstance(m_tv, str) or m_tv not in SUPPORTED_TRANSFORM_VERSIONS:
            raise SnapshotIdentityMismatchError("Unsupported pinned transform version")
        if "requested_feature_set" in m_body:
            m_rfs = m_body["requested_feature_set"]
            if not isinstance(m_rfs, str) or m_rfs not in {"basic", "extended", "macro", "full_quant"}:
                raise SnapshotIdentityMismatchError("Unsupported pinned requested_feature_set")
        if "prediction_horizon_bars" in m_body:
            m_phb = m_body["prediction_horizon_bars"]
            if isinstance(m_phb, bool) or not isinstance(m_phb, int) or not (1 <= m_phb <= 60):
                raise SnapshotIdentityMismatchError(f"Invalid pinned prediction_horizon_bars {m_phb!r}")
        if "fundamental_lag_days" in m_body:
            m_lag = m_body["fundamental_lag_days"]
            if isinstance(m_lag, bool) or not isinstance(m_lag, int) or not (0 <= m_lag <= 180):
                raise SnapshotIdentityMismatchError(f"Invalid pinned fundamental_lag_days {m_lag!r}")
        for key, default in {"feature_set": None, "split_policy": "purged_v2", "lookback_mode": "bar_native",
                             "prediction_horizon_bars": 5, "include_missing_flags": False, "non_equity_fallback": "macro"}.items():
            if phase4_opts.get(key) is None:
                m_key = "requested_feature_set" if key == "feature_set" else key
                m_val = resolve_manifest_effective_field(m_body, m_key)
                phase4_opts[key] = m_val if m_val is not None else default
        resolve_and_validate_phase4_options({**phase4_opts, "strategy": cfg.get("strategy")})
        _p_info = m_body.get("primary_ohlcv") or {}
        if _p_info.get("provisional_bar_included") is True:
            raise SnapshotIdentityMismatchError(
                f"Input manifest {input_manifest_id} recorded provisional "
                "bar(s) included; finalized snapshot replay cannot reproduce those bars deterministically."
            )

        if raw_ds is not None and str(raw_ds).strip():
            req_raw = str(raw_ds).strip().upper()
            try:
                req_canon = _im_cache._resolve_aux_symbol(req_raw, cache_only=True)
            except Exception:
                req_canon = req_raw
            m_sym = str(_p_info.get("canonical_symbol") or "").strip().upper()
            if m_sym and req_canon != m_sym:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds symbol {m_sym!r}, not {req_canon!r}."
                )
        if raw_iv is not None and str(raw_iv).strip():
            req_iv = normalize_supported_interval(str(raw_iv))
            m_iv = normalize_supported_interval(_p_info["interval"]) if _p_info.get("interval") else None
            if m_iv and req_iv != m_iv:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds interval {m_iv!r}, not {req_iv!r}."
                )
        if raw_adj is not None and str(raw_adj).strip():
            req_adj = normalize_phase2_adjustment(str(raw_adj))
            acquisition = _im_cache._read_and_validate_manifest(_p_info["replay_manifest_id"])
            effective = normalize_phase2_adjustment(acquisition["effective_adjustment"])
            if resolve_effective_adjustment(InstrumentIdentity.from_dict(acquisition["instrument"]), req_adj)[0] != effective:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds effective adjustment {effective!r}, not {req_adj!r}."
                )
        if raw_sess is not None and str(raw_sess).strip():
            req_sess = normalize_phase2_session(str(raw_sess))
            m_sess = normalize_phase2_session(_p_info["session_type"]) if _p_info.get("session_type") else None
            if m_sess and req_sess != m_sess:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {input_manifest_id} binds session_type {m_sess!r}, not {req_sess!r}."
                )
        if snapshot_sha256 and _p_info.get("snapshot_sha256") and snapshot_sha256 != _p_info["snapshot_sha256"]:
            raise SnapshotIdentityMismatchError(
                f"Conflicting snapshot_sha256 pin ({snapshot_sha256}) vs input_manifest primary_ohlcv "
                f"({_p_info['snapshot_sha256']})."
            )
        if replay_manifest_id and _p_info.get("replay_manifest_id") and replay_manifest_id != _p_info["replay_manifest_id"]:
            raise SnapshotIdentityMismatchError(
                f"Conflicting replay_manifest_id pin ({replay_manifest_id}) vs input_manifest primary_ohlcv "
                f"({_p_info['replay_manifest_id']})."
            )
        if (
            expected_dataset_version is not None
            and _p_info.get("dataset_version") is not None
            and int(expected_dataset_version) != int(_p_info["dataset_version"])
        ):
            raise SnapshotIdentityMismatchError(
                f"Conflicting expected_dataset_version ({expected_dataset_version}) vs input_manifest "
                f"primary_ohlcv ({_p_info['dataset_version']})."
            )
        eff_manifest_lag = resolve_effective_manifest_lag(m_body)
        if (
            fund_lag is not None
            and eff_manifest_lag is not None
            and int(fund_lag) != eff_manifest_lag
        ):
            raise SnapshotIdentityMismatchError(
                f"Conflicting fundamental_lag_days ({fund_lag}) vs input_manifest "
                f"({eff_manifest_lag})."
            )

        dataset_id = _p_info.get("canonical_symbol") or (str(raw_ds) if raw_ds else "SPY")
        canon_interval = normalize_supported_interval(_p_info.get("interval") or raw_iv or "1D")
        adjustment = str(raw_adj or _p_info.get("requested_adjustment") or _p_info.get("adjustment") or "dividends")
        session_type = normalize_phase2_session(raw_sess or _p_info.get("session_type") or "regular")
        if not start_date and _p_info.get("start_date"):
            start_date = _p_info["start_date"]
        if not end_date and _p_info.get("end_date"):
            end_date = _p_info["end_date"]
        if fund_lag is None and eff_manifest_lag is not None:
            fund_lag = eff_manifest_lag
        if fund_lag is not None:
            phase4_opts["fundamental_lag_days"] = int(fund_lag)
            resolve_and_validate_phase4_options({**phase4_opts, "strategy": cfg.get("strategy")})
        if not snapshot_sha256 and _p_info.get("snapshot_sha256"):
            snapshot_sha256 = _p_info["snapshot_sha256"]
        if not replay_manifest_id and _p_info.get("replay_manifest_id"):
            replay_manifest_id = _p_info["replay_manifest_id"]
        if expected_dataset_version is None and _p_info.get("dataset_version") is not None:
            expected_dataset_version = int(_p_info["dataset_version"])
        cache_only = True
        force_refresh = False
    else:
        dataset_id = str(raw_ds if raw_ds not in (None, "") else "SPY")
        canon_interval = normalize_supported_interval(raw_iv or "1D")
        adjustment = str(raw_adj or "dividends")
        session_type = normalize_phase2_session(raw_sess or "regular")

    return {
        "dataset_id": dataset_id,
        "interval": canon_interval,
        "adjustment": adjustment,
        "session_type": session_type,
        "start_date": start_date,
        "end_date": end_date,
        "fundamental_lag_days": int(fund_lag) if fund_lag is not None else 45,
        "snapshot_sha256": snapshot_sha256,
        "replay_manifest_id": replay_manifest_id,
        "expected_dataset_version": expected_dataset_version,
        "cache_only": cache_only,
        "force_refresh": force_refresh,
        "manifest_body": m_body,
    }


def _format_manifest_bound(ts: Any, *, interval: str) -> str:
    """Formats manifest start/end bounds: date-only YYYY-MM-DD for 1D, exact UTC ISO-8601 instant otherwise."""
    canon_iv = normalize_supported_interval(interval)
    t = pd.Timestamp(ts)
    if canon_iv == "1D":
        return t.strftime("%Y-%m-%d")
    t_u = t.tz_localize("UTC") if t.tzinfo is None else t.tz_convert("UTC")
    return t_u.isoformat().replace("+00:00", "Z")


def _verified_statement_currency(metadata: dict[str, dict[str, Any]]) -> str | None:
    values = [m.get("statement_currency") for m in metadata.values() if m.get("snapshot_sha256")]
    if not values or any(not isinstance(v, str) or not v.strip() for v in values):
        return None
    currencies = {v.strip().upper() for v in values}
    return next(iter(currencies)) if len(currencies) == 1 else None


def _prepare_phase4_ml_inputs(
    *,
    dataset_id: str,
    ticker: str,
    window_df: pd.DataFrame,
    full_df: pd.DataFrame,
    data_provenance: dict[str, Any],
    feature_set: str,
    interval: str,
    adjustment: str,
    session_type: str,
    phase4_cfg: dict[str, Any],
    cache: MarketDataCache | None = None,
    cache_only: bool = False,
    force_refresh: bool = False,
    drop_incomplete_last_bar: bool = True,
    defer_manifest_write: bool = False,
) -> tuple[pd.DataFrame | None, dict[str, pd.DataFrame] | None, pd.Series | None, dict[str, Any]]:
    """Loads/replays macro calendar, fundamentals & split-only Close and records composite input_manifest."""
    fs = str(feature_set or "basic").lower()
    inst = data_provenance.get("instrument") or {}
    asset_class = inst.get("market_type") or inst.get("asset_class")
    trading_ccy = inst.get("quote_currency") or inst.get("currency_code") or inst.get("currency")
    input_meta: dict[str, Any] = {
        "asset_class": asset_class,
        "trading_currency": trading_ccy,
        "statement_currency": None,
        "input_manifest_id": None,
        "fundamentals_snapshot_sha256": None,
        "calendar_snapshot_sha256": None,
        "snapshot_refs": [],
        "warnings": [],
    }
    data_provenance["feature_schema_version"] = FEATURE_SCHEMA_VERSION
    data_provenance["transform_version"] = TRANSFORM_VERSION
    data_provenance["split_policy"] = phase4_cfg["split_policy"]
    data_provenance["requested_feature_set"] = fs
    if fs not in {"macro", "full_quant"} and not phase4_cfg.get("input_manifest_id"):
        return None, None, None, input_meta

    from tv_cache import SnapshotIdentityMismatchError, CacheCorruptionError

    pin_mid = phase4_cfg.get("input_manifest_id")
    is_legacy_ds = str(data_provenance.get("provider", "")).startswith("legacy")
    tv_cache: MarketDataCache | None = cache
    if tv_cache is None and (pin_mid or not is_legacy_ds):
        try:
            tv_cache = get_shared_cache()
        except Exception:
            tv_cache = None

    cal_df: pd.DataFrame | None = None
    fund_series: dict[str, pd.DataFrame] | None = None
    split_close: pd.Series | None = None
    cal_meta: dict[str, Any] | None = None
    fund_meta_map: dict[str, dict[str, Any]] = {}
    splits_meta: dict[str, Any] | None = None
    stmt_ccy: str | None = None

    # 1. Exact deterministic offline replay of a pinned composite input_manifest
    if pin_mid and tv_cache is not None:
        from tv_cache import (
            SUPPORTED_FEATURE_SCHEMA_VERSIONS,
            SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS,
            SnapshotIdentityMismatchError,
        )

        replayed = tv_cache.replay_input_manifest(
            str(pin_mid),
            expected_symbol=data_provenance.get("canonical_symbol") or dataset_id,
            expected_interval=interval,
            expected_adjustment=adjustment,
            expected_session_type=session_type,
            expected_snapshot_sha256=phase4_cfg.get("snapshot_sha256"),
            expected_replay_manifest_id=phase4_cfg.get("replay_manifest_id"),
            expected_dataset_version=phase4_cfg.get("expected_dataset_version"),
            expected_fundamental_lag_days=phase4_cfg.get("fundamental_lag_days"),
            calendar_window=macro_calendar_window(window_df.index.min(), window_df.index.max()),
        )
        m_body = {**replayed["manifest"], **(replayed.get("calendar_context") or {})}
        m_sv = m_body.get("schema_version")
        if not isinstance(m_sv, str) or m_sv not in SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS:
            raise SnapshotIdentityMismatchError("Unsupported pinned input manifest schema version")
        m_fsv = m_body.get("feature_schema_version", FEATURE_SCHEMA_VERSION)
        if not isinstance(m_fsv, str) or m_fsv not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
            raise SnapshotIdentityMismatchError("Unsupported pinned feature schema version")
        p_info_rep = m_body.get("primary_ohlcv") or {}
        if p_info_rep.get("incomplete_bar_policy") == "include_incomplete_last_bar_explicit":
            obs_n = p_info_rep.get("observed_window_bar_count")
            if p_info_rep.get("provisional_bar_included") is True:
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {pin_mid} recorded include_incomplete_last_bar_explicit with provisional "
                    "bar(s) included; finalized snapshot replay cannot reproduce those bars deterministically."
                )
            if obs_n is not None and int(obs_n) != int(len(window_df)):
                raise SnapshotIdentityMismatchError(
                    f"Input manifest {pin_mid} recorded {obs_n} bars under include_incomplete_last_bar_explicit, "
                    f"but replay loaded {len(window_df)} bars."
                )
            input_meta["warnings"].append(
                "Manifest used include_incomplete_last_bar_explicit; exact finalized bar count verified on replay."
            )
        cal_df = replayed.get("calendar_df")
        fund_series = replayed.get("fundamental_series") or None
        split_close_raw = replayed.get("split_adjusted_close")
        if split_close_raw is not None:
            _sp_df = pd.DataFrame({"Close": split_close_raw})
            _sp_df = to_interval_frame(_sp_df, interval=interval, calendar_id=data_provenance.get("calendar_id"))
            split_close = _sp_df["Close"].copy()
        else:
            split_close = (
                full_df["Close"].copy()
                if str(data_provenance.get("effective_adjustment") or p_info_rep.get("adjustment")).lower() == "splits"
                else None
            )
        input_meta["input_manifest_id"] = str(pin_mid)
        cal_parts = m_body.get("calendar") or []
        if cal_parts:
            input_meta["calendar_snapshot_sha256"] = m_body.get("calendar_snapshot_sha256") or cal_parts[0].get("snapshot_sha256")
        f_map = m_body.get("fundamentals") or {}
        if f_map:
            input_meta["fundamentals_snapshot_sha256"] = m_body.get("fundamentals_snapshot_sha256")
            stmt_ccy = _verified_statement_currency(f_map)
        input_meta["statement_currency"] = stmt_ccy
        input_meta["snapshot_refs"] = list(m_body.get("snapshot_refs") or [])
        data_provenance["input_manifest_id"] = str(pin_mid)
        data_provenance["transform_version"] = m_body.get("transform_version", LEGACY_TRANSFORM_VERSION)
        data_provenance["input_manifest"] = {**m_body, "primary_ohlcv": {**p_info_rep,
            "requested_adjustment": data_provenance["requested_adjustment"],
            "start_date": _format_manifest_bound(window_df.index.min(), interval=interval),
            "end_date": _format_manifest_bound(window_df.index.max(), interval=interval),
            "observed_window_bar_count": int(len(window_df))}}
        data_provenance["calendar_snapshot_sha256"] = input_meta["calendar_snapshot_sha256"]
        data_provenance["fundamentals_snapshot_sha256"] = input_meta["fundamentals_snapshot_sha256"]
        data_provenance["snapshot_refs"] = list(input_meta["snapshot_refs"])
        data_provenance["feature_schema_version"] = m_body.get("feature_schema_version") or FEATURE_SCHEMA_VERSION
        data_provenance["split_policy"] = phase4_cfg["split_policy"]
        return cal_df, fund_series, split_close, input_meta

    # 2. Live/cache fetch path for macro / full_quant inputs
    if tv_cache is not None and not window_df.empty:
        win_start = pd.Timestamp(window_df.index.min())
        win_end = pd.Timestamp(window_df.index.max())
        win_start_bound = _format_manifest_bound(win_start, interval=interval)
        win_end_bound = _format_manifest_bound(win_end, interval=interval)
        s_utc, e_utc = macro_calendar_window(win_start, win_end)
        try:
            cal_df, cal_meta = tv_cache.get_or_fetch_economic_calendar(
                countries=("US",),
                start_utc=s_utc.to_pydatetime(),
                end_utc=e_utc.to_pydatetime(),
                min_importance="medium",
                refresh=force_refresh,
                cache_only=cache_only,
            )
            input_meta["calendar_snapshot_sha256"] = cal_meta.get("calendar_snapshot_sha256")
            input_meta["warnings"].extend(cal_meta.get("warnings") or [])
        except (SnapshotIdentityMismatchError, CacheCorruptionError):
            raise
        except Exception as exc:
            input_meta["warnings"].append(f"Macro calendar unavailable ({type(exc).__name__}: {exc}); using empty calendar.")
            cal_df = None

        non_eq, _ = is_non_equity_asset(ticker=ticker, asset_class=asset_class)
        if fs == "full_quant" and not non_eq:
            lag_days = int(phase4_cfg["fundamental_lag_days"])
            try:
                fund_series, fund_meta_map = tv_cache.get_or_fetch_fundamental_bundle(
                    ticker,
                    fundamental_lag_days=lag_days,
                    refresh=force_refresh,
                    cache_only=cache_only,
                )
                stmt_ccy = _verified_statement_currency(fund_meta_map)
                input_meta["statement_currency"] = stmt_ccy
            except (SnapshotIdentityMismatchError, CacheCorruptionError):
                raise
            except Exception as exc:
                input_meta["warnings"].append(f"Fundamentals unavailable ({type(exc).__name__}: {exc}).")
                fund_series = None

            # Ensure split-only Close denominator for fund_earnings_yield!
            eff_adj = str(data_provenance.get("effective_adjustment") or adjustment).lower()
            if eff_adj == "splits":
                split_close = full_df["Close"].copy()
            elif not is_legacy_ds:
                try:
                    sp_res = tv_cache.get_ohlcv(
                        ticker,
                        interval=interval,
                        start_date=win_start_bound,
                        end_date=win_end_bound,
                        adjustment="splits",
                        session_type=session_type,
                        drop_incomplete_last_bar=drop_incomplete_last_bar,
                        allow_partial_history=True,
                        force_refresh=force_refresh,
                        cache_only=cache_only,
                    )
                    _sp_frame = to_interval_frame(sp_res.df, interval=interval, calendar_id=data_provenance.get("calendar_id"))
                    split_close = _sp_frame["Close"].copy()
                    splits_meta = {
                        "role": "ohlcv_splits",
                        "kind": "ohlcv_splits",
                        "canonical_symbol": sp_res.provenance.canonical_symbol,
                        "interval": interval,
                        "adjustment": "splits",
                        "session_type": session_type,
                        "snapshot_sha256": sp_res.provenance.snapshot_sha256,
                        "replay_manifest_id": sp_res.provenance.replay_manifest_id,
                        "start_date": win_start_bound,
                        "end_date": win_end_bound,
                    }
                except Exception as exc:
                    input_meta["warnings"].append(
                        f"Split-only OHLCV unavailable for fund_earnings_yield ({type(exc).__name__}: {exc}); masked to NaN."
                    )
                    split_close = None

        # Build composite snapshot_refs and immutable input_manifest
        refs: list[dict[str, Any]] = []
        if data_provenance.get("snapshot_sha256"):
            refs.append({
                "kind": "ohlcv",
                "role": "ohlcv",
                "snapshot_sha256": data_provenance["snapshot_sha256"],
                "replay_manifest_id": data_provenance.get("replay_manifest_id"),
                "canonical_symbol": data_provenance.get("canonical_symbol") or ticker,
                "interval": interval,
            })
        if splits_meta and splits_meta.get("snapshot_sha256"):
            refs.append({
                "kind": "ohlcv_splits",
                "role": "ohlcv_splits",
                "snapshot_sha256": splits_meta["snapshot_sha256"],
                "replay_manifest_id": splits_meta.get("replay_manifest_id"),
                "canonical_symbol": splits_meta["canonical_symbol"],
                "interval": interval,
            })
        fund_shas: list[tuple[str, str]] = []
        for fkey, fmeta in sorted(fund_meta_map.items()):
            fsha = fmeta.get("snapshot_sha256")
            if fsha:
                fund_shas.append((fkey, fsha))
                refs.append({
                    "kind": "fundamentals",
                    "role": f"fundamentals:{fkey}",
                    "snapshot_sha256": fsha,
                    "replay_manifest_id": None,
                    "canonical_symbol": fmeta.get("canonical_symbol") or ticker,
                    "interval": fmeta.get("period", "FQ"),
                })
        cal_parts_list: list[dict[str, Any]] = []
        if cal_meta and cal_meta.get("partitions"):
            for part in cal_meta["partitions"]:
                psha = part.get("snapshot_sha256")
                if psha:
                    cal_parts_list.append({
                        "role": part.get("role"),
                        "kind": "calendar",
                        "countries": part.get("countries"),
                        "year": part.get("year"),
                        "min_importance": part.get("min_importance"),
                        "snapshot_sha256": psha,
                        "event_count": part.get("event_count"),
                    })
                    refs.append({
                        "kind": "calendar",
                        "role": part.get("role") or f"calendar:{part.get('year')}",
                        "snapshot_sha256": psha,
                        "replay_manifest_id": None,
                        "canonical_symbol": "-".join(part.get("countries") or ("US",)),
                        "interval": str(part.get("year")),
                    })

        import hashlib, json as _json
        fund_composite_sha = (
            hashlib.sha256(_json.dumps(fund_shas, sort_keys=True).encode("utf-8")).hexdigest()
            if fund_shas
            else None
        )
        input_meta["fundamentals_snapshot_sha256"] = fund_composite_sha
        input_meta["snapshot_refs"] = refs

        if refs and data_provenance.get("snapshot_sha256"):
            m_body = {
                "schema_version": "input_manifest_v1",
                "feature_schema_version": FEATURE_SCHEMA_VERSION,
                "transform_version": TRANSFORM_VERSION,
                "primary_ohlcv": {
                    "role": "ohlcv",
                    "kind": "ohlcv",
                    "canonical_symbol": data_provenance.get("canonical_symbol") or ticker,
                    "interval": interval,
                    "requested_adjustment": adjustment,
                    "adjustment": data_provenance.get("effective_adjustment") or adjustment,
                    "session_type": session_type,
                    "snapshot_sha256": data_provenance.get("snapshot_sha256"),
                    "replay_manifest_id": data_provenance.get("replay_manifest_id"),
                    "dataset_version": data_provenance.get("dataset_version"),
                    "start_date": win_start_bound,
                    "end_date": win_end_bound,
                    "observed_window_bar_count": int(len(window_df)),
                    "provisional_bar_included": bool(
                        not drop_incomplete_last_bar
                        and (
                            data_provenance.get("finalized_only") is False
                            or int(data_provenance.get("provisional_bar_count") or 0) > 0
                        )
                    ),
                    "incomplete_bar_policy": "drop_incomplete_last_bar" if drop_incomplete_last_bar else "include_incomplete_last_bar_explicit",
                },
                "split_adjusted_ohlcv": splits_meta,
                "fundamentals": fund_meta_map,
                "fundamentals_snapshot_sha256": fund_composite_sha,
                "calendar": cal_parts_list,
                "calendar_snapshot_sha256": input_meta["calendar_snapshot_sha256"],
                "calendar_window_start_utc": s_utc.isoformat(),
                "calendar_window_end_utc": e_utc.isoformat(),
                "split_policy": phase4_cfg["split_policy"],
                "lookback_mode": phase4_cfg["lookback_mode"],
                "prediction_horizon_bars": phase4_cfg["prediction_horizon_bars"],
                "fundamental_lag_days": int(phase4_cfg["fundamental_lag_days"]),
                "requested_feature_set": fs,
                "include_missing_flags": phase4_cfg["include_missing_flags"],
                "non_equity_fallback": phase4_cfg["non_equity_fallback"],
                "snapshot_refs": refs,
            }
            if defer_manifest_write:
                data_provenance["input_manifest"] = m_body
            else:
                try:
                    mid, stored_body = tv_cache.write_input_manifest(m_body)
                    input_meta["input_manifest_id"] = mid
                    data_provenance["input_manifest_id"] = mid
                    data_provenance["input_manifest"] = stored_body
                except Exception as exc:
                    raise CacheCorruptionError(f"Failed to persist input_manifest: {exc}") from exc

        data_provenance["fundamentals_snapshot_sha256"] = input_meta["fundamentals_snapshot_sha256"]
        data_provenance["calendar_snapshot_sha256"] = input_meta["calendar_snapshot_sha256"]
        data_provenance["feature_schema_version"] = FEATURE_SCHEMA_VERSION
        data_provenance["split_policy"] = phase4_cfg["split_policy"]
        data_provenance["snapshot_refs"] = refs

    data_provenance["feature_schema_version"] = FEATURE_SCHEMA_VERSION
    data_provenance["split_policy"] = phase4_cfg["split_policy"]
    return cal_df, fund_series, split_close, input_meta


_ARCHIVED_SUMMARY_VERSIONS = frozenset({
    "train_only_zscore_winsor_v1",
    "train_only_zscore_winsor_v2",
    "train_only_zscore_winsor_v3",
})


def _summarize_fitted_transform(state: dict[str, Any]) -> dict[str, Any]:
    """Serializable fitted values sufficient to audit a model's preprocessing coordinates."""
    payload: dict[str, Any] = {
        "feature_schema_version": state.get("schema_version"),
        "transform_version": state.get("transform_version"),
        "requested_feature_set": state.get("requested_feature_set"),
        "effective_feature_set": state.get("effective_feature_set"),
        "feature_fallback_reason": state.get("feature_fallback_reason"),
        "feature_names": state.get("feature_names", []),
        "include_missing_flags": state.get("include_missing_flags", False),
        "non_equity_fallback": state.get("non_equity_fallback", "macro"),
        "mean": np.asarray(state.get("mean_", [])),
        "std": np.asarray(state.get("std_", [])),
        "macro_scale_state": state.get("macro_scale_state"),
        "fund_transform_state": state.get("fund_transform_state"),
        "fundamental_eligibility": state.get("fundamental_eligibility"),
    }
    if state.get("transform_version") not in _ARCHIVED_SUMMARY_VERSIONS:
        payload.update({
            "split_policy": state.get("split_policy"),
            "lookback_mode": state.get("lookback_mode"),
            "prediction_horizon_bars": state.get("prediction_horizon_bars"),
            "fundamental_lag_days": state.get("fundamental_lag_days"),
        })
    return _sanitize_value(payload)


def _record_phase4_fitted_transforms(
    provenance: dict[str, Any], input_meta: dict[str, Any], states: list[dict[str, Any]],
    *, cache: MarketDataCache | None, ml_pipe: Pipeline, cross_validation: dict[str, Any] | None = None,
) -> None:
    summaries = [_summarize_fitted_transform(state) for state in states]
    summary = summaries[0] if len(summaries) == 1 else {"folds": summaries}
    if cross_validation is not None:
        summary = {**summary, "cross_validation": cross_validation}
    provenance["fitted_transforms_summary"] = summary
    provenance["pit_disclosures"] = list(ml_pipe.pit_disclosures)
    provenance["missingness_diagnostics"] = dict(ml_pipe.missingness_diagnostics)
    if not isinstance(provenance.get("input_manifest"), dict):
        if provenance.get("provider") == "tradingview" and any(s["requested_feature_set"] in {"macro", "full_quant"} for s in summaries):
            from tv_cache import CacheCorruptionError
            raise CacheCorruptionError("Multi-input run has no complete input manifest; refusing to return an unreplayable result.")
        return
    body = {**provenance["input_manifest"], "fitted_transforms_summary": summary}
    body.update(requested_feature_set=ml_pipe.requested_feature_set, split_policy=ml_pipe.split_policy,
                transform_version=ml_pipe.transform_version,
                lookback_mode=ml_pipe.lookback_mode, prediction_horizon_bars=ml_pipe.prediction_horizon_bars,
                include_missing_flags=ml_pipe.include_missing_flags, non_equity_fallback=ml_pipe.non_equity_fallback)
    body["effective_feature_set"] = summaries[0]["effective_feature_set"] if len(summaries) == 1 else [s["effective_feature_set"] for s in summaries]
    body["feature_fallback_reason"] = summaries[0]["feature_fallback_reason"] if len(summaries) == 1 else [s["feature_fallback_reason"] for s in summaries]
    try:
        target_cache = cache if cache is not None else get_shared_cache()
        mid, stored = target_cache.write_input_manifest(body)
    except Exception as exc:
        from tv_cache import CacheCorruptionError
        raise CacheCorruptionError(f"Failed to persist enriched input_manifest: {exc}") from exc
    input_meta["input_manifest_id"] = mid
    provenance["input_manifest_id"] = mid
    provenance["input_manifest"] = stored


ALL_ML_MODEL_TYPES = {"logistic_regression", *TREE_MODELS, *ENSEMBLE_MODELS, *TORCH_MODELS}
VAL_SPLIT_MODELS = TORCH_MODELS | {"xgboost", "lightgbm"} | ENSEMBLE_MODELS
HPO_CAPABLE_MODELS = TORCH_MODELS | TREE_MODELS


def _strict_param_float(val: Any, label: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"Invalid numeric setting for {label}: {val!r}")
    try:
        out = float(val)
    except OverflowError as exc:
        raise ValueError(f"Numeric setting out of range for {label}.") from exc
    if not math.isfinite(out):
        raise ValueError(f"Non-finite numeric setting for {label}: {val!r}")
    return out


def _strict_param_int(val: Any, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"Invalid integer setting for {label}: {val!r}")
    return val


def _strict_param_bool(val: Any, label: str) -> bool:
    if not isinstance(val, bool):
        raise ValueError(f"Invalid boolean setting for {label}: {val!r}")
    return val


def _sequence_length(params: dict[str, Any]) -> int:
    raw = params.get("seq_len")
    length = _strict_param_int(20 if raw is None else raw, "seq_len")
    if length < 1:
        raise ValueError("seq_len must be a positive integer.")
    return length


def _resolve_ensemble_member_params(
    members: list[str],
    prm: dict[str, Any],
    *,
    kind: str,
) -> dict[str, Any]:
    """Resolves canonical ensemble config and member-specific consumed hyperparameters."""
    if not isinstance(members, (list, tuple)) or any(not isinstance(x, str) or not x.strip() for x in members):
        raise ValueError("ensemble_members must be a list of non-empty model name strings.")
    deduped = list(dict.fromkeys(x.lower() for x in members))
    raw_weighting = prm.get("ensemble_weighting", "val_auc")
    if not isinstance(raw_weighting, str):
        raise ValueError(f"Invalid ensemble_weighting: {raw_weighting!r}")
    out: dict[str, Any] = {
        "ensemble_members": deduped,
        "ensemble_weighting": raw_weighting.lower(),
    }
    if "logistic_regression" in deduped:
        out["learning_rate"] = _strict_param_float(prm.get("learning_rate", 0.05), "learning_rate")
        out["n_epochs"] = _strict_param_int(
            prm.get("n_epochs", 1500 if kind == "wfa" else 3000), "n_epochs"
        )
    tree_members = [m for m in deduped if m in TREE_MODELS]
    if tree_members:
        out["tree_n_estimators"] = _strict_param_int(prm.get("tree_n_estimators", 200), "tree_n_estimators")
        out["tree_lr"] = _strict_param_float(prm.get("tree_lr", 0.05), "tree_lr")
        out["tree_subsample"] = _strict_param_float(prm.get("tree_subsample", 0.85), "tree_subsample")
        out["tree_colsample"] = _strict_param_float(prm.get("tree_colsample", 0.85), "tree_colsample")
        out["tree_patience"] = _strict_param_int(prm.get("tree_patience", 20), "tree_patience")
        out["lgb_num_leaves"] = _strict_param_int(prm.get("lgb_num_leaves", 15), "lgb_num_leaves")
        out["rf_min_samples_leaf"] = _strict_param_int(prm.get("rf_min_samples_leaf", 5), "rf_min_samples_leaf")
        out["random_state"] = _strict_param_int(prm.get("random_state", 42), "random_state")
        depth_defaults = {6 if m == "random_forest" else 4 for m in tree_members}
        if len(depth_defaults) == 1:
            d_def = next(iter(depth_defaults))
            out["tree_max_depth"] = _strict_param_int(prm.get("tree_max_depth", d_def), "tree_max_depth")
        else:
            out["tree_max_depth_gbdt"] = _strict_param_int(prm.get("tree_max_depth", 4), "tree_max_depth")
            out["tree_max_depth_rf"] = _strict_param_int(prm.get("tree_max_depth", 6), "tree_max_depth")
    torch_members = [m for m in deduped if m in TORCH_MODELS]
    if torch_members:
        out["torch_epochs"] = _strict_param_int(
            prm.get("torch_epochs", 50 if kind == "wfa" else 80), "torch_epochs"
        )
        out["torch_lr"] = _strict_param_float(prm.get("torch_lr", 0.001), "torch_lr")
        out["hidden_dim"] = _strict_param_int(prm.get("hidden_dim", 32), "hidden_dim")
        out["dropout"] = _strict_param_float(prm.get("dropout", 0.2), "dropout")
        out["patience"] = _strict_param_int(prm.get("patience", 15), "patience")
        out["filters"] = _strict_param_int(prm.get("filters", 32), "filters")
        out["random_state"] = _strict_param_int(prm.get("random_state", 42), "random_state")
        layer_defaults = {1 if m in {"lstm", "gru", "transformer"} else 2 for m in torch_members}
        if len(layer_defaults) == 1:
            l_def = next(iter(layer_defaults))
            out["num_layers"] = _strict_param_int(prm.get("num_layers", l_def), "num_layers")
        else:
            out["num_layers_seq"] = _strict_param_int(prm.get("num_layers", 1), "num_layers")
            out["num_layers_dense"] = _strict_param_int(prm.get("num_layers", 2), "num_layers")
        if any(m in SEQUENTIAL_MODELS for m in torch_members):
            out["seq_len"] = _sequence_length(prm)
    return out


def resolve_effective_ml_params(
    strategy_id: str,
    params: dict[str, Any] | None,
    *,
    kind: str = "backtest",
    sweep_eval_split: str = "val_tune",
    swept_axes: tuple[str, ...] | list[str] | set[str] | frozenset[str] = (),
) -> dict[str, Any]:
    """Computes canonical effective ML parameters matching backtest, sweep, and WFA execution."""
    if params is not None and not isinstance(params, dict):
        raise ValueError("Strategy params must be a JSON object.")
    prm = dict(params or {})
    swept = frozenset(swept_axes)
    default_model = "xgboost" if strategy_id == "PureMLStrategy" else "logistic_regression"
    raw_model = prm["model_type"] if "model_type" in prm else default_model
    if not isinstance(raw_model, str):
        raise ValueError(f"Unsupported regime classifier {raw_model!r}.")
    model_type = raw_model.lower()
    if model_type not in ALL_ML_MODEL_TYPES:
        raise ValueError(f"Unsupported regime classifier '{model_type}'.")

    uses_val = model_type in VAL_SPLIT_MODELS
    if "enable_hpo" in prm:
        hpo_flag = _strict_param_bool(prm["enable_hpo"], "enable_hpo")
    else:
        hpo_flag = False
    if "enable_cv" in prm:
        _strict_param_bool(prm["enable_cv"], "enable_cv")
    if "hpo_budget" in prm:
        if not isinstance(prm["hpo_budget"], str) or prm["hpo_budget"].lower() not in {"quick", "thorough"}:
            raise ValueError(f"Unsupported hpo_budget {prm['hpo_budget']!r}.")
    if "hpo_metric" in prm:
        if not isinstance(prm["hpo_metric"], str) or prm["hpo_metric"].lower() not in {"roc_auc", "f1_score", "log_loss"}:
            raise ValueError(f"Unsupported hpo_metric {prm['hpo_metric']!r}.")
    if "cv_mode" in prm:
        if not isinstance(prm["cv_mode"], str) or prm["cv_mode"].lower() not in {"expanding", "rolling"}:
            raise ValueError(f"Unsupported cv_mode {prm['cv_mode']!r}.")
    if "ensemble_weighting" in prm:
        if not isinstance(prm["ensemble_weighting"], str) or prm["ensemble_weighting"].lower() not in {"val_auc", "equal"}:
            raise ValueError(f"Unsupported ensemble_weighting {prm['ensemble_weighting']!r}.")
    run_hpo = kind in {"backtest", "wfa"} and hpo_flag and model_type in HPO_CAPABLE_MODELS
    out: dict[str, Any] = {
        "model_type": model_type,
        "enable_hpo": run_hpo,
    }

    if (kind == "backtest" and run_hpo) or (kind == "sweep" and sweep_eval_split == "val_tune"):
        out.update(train_ratio=0.55, val_ratio=0.12)
    elif kind in {"backtest", "sweep"}:
        tr = _strict_param_float(prm.get("train_ratio", 0.65 if uses_val else 0.80), "train_ratio")
        if not (0.0 < tr < 1.0):
            raise ValueError(f"train_ratio must be strictly between 0 and 1 (got {tr}).")
        if uses_val:
            vr = _strict_param_float(prm.get("val_ratio", 0.15), "val_ratio")
            if not (0.0 < vr < 1.0):
                raise ValueError(f"val_ratio must be strictly between 0 and 1 (got {vr}).")
            if tr + vr >= 0.95:
                if kind == "backtest" and "train_ratio" in prm and tr < 0.80:
                    raise ValueError(
                        f"Train ({tr:.2f}) + Validation ({vr:.2f}) split must be < 0.95 to leave test rows."
                    )
                tr = 0.65
            if tr + vr >= 0.95:
                raise ValueError(
                    f"Train ({tr:.2f}) + Validation ({vr:.2f}) split must be < 0.95 to leave test rows."
                )
            out["val_ratio"] = vr
        out["train_ratio"] = tr

    if "smooth_window" not in swept:
        out["smooth_window"] = _strict_param_int(prm.get("smooth_window", 3), "smooth_window")

    if strategy_id == "PureMLStrategy":
        et = _strict_param_float(prm.get("entry_threshold", 0.45), "entry_threshold")
        xt = _strict_param_float(prm.get("exit_threshold", 0.35), "exit_threshold")
        if "entry_threshold" not in swept:
            out["entry_threshold"] = et
        if "exit_threshold" not in swept:
            out["exit_threshold"] = xt
    elif strategy_id == "MLHybridStrategy":
        raw_base = prm["base_strategy"] if "base_strategy" in prm else "MACrossover"
        if not isinstance(raw_base, str):
            raise ValueError(f"Unsupported base_strategy {raw_base!r}.")
        base_name = raw_base
        out["base_strategy"] = base_name
        if "threshold" not in swept:
            out["threshold"] = _strict_param_float(prm.get("threshold", 0.22), "threshold")
        if base_name == "MACrossover":
            if "short_window" not in swept:
                out["short_window"] = _strict_param_int(prm.get("short_window", 20), "short_window")
            if "long_window" not in swept:
                out["long_window"] = _strict_param_int(prm.get("long_window", 50), "long_window")
        elif base_name == "RSIMeanReversion":
            if "time_window" not in swept:
                out["time_window"] = _strict_param_int(prm.get("time_window", 14), "time_window")
            if "oversold" not in swept:
                out["oversold"] = _strict_param_float(prm.get("oversold", 30), "oversold")
            if "overbought" not in swept:
                out["overbought"] = _strict_param_float(prm.get("overbought", 70), "overbought")

    if run_hpo:
        if model_type in TREE_MODELS:
            req_tp = _strict_param_int(prm.get("tree_patience", 20), "tree_patience")
            if kind == "wfa":
                out["requested_tree_patience"] = req_tp
                out["tree_patience"] = min(15, req_tp)
            else:
                out["tree_patience"] = req_tp
        elif model_type in TORCH_MODELS:
            if kind == "wfa":
                req_te = _strict_param_int(prm.get("torch_epochs", 50), "torch_epochs")
                out["requested_torch_epochs"] = req_te
                out["torch_epochs"] = min(40, req_te)
                out["patience"] = 8
                out["requested_patience"] = (
                    _strict_param_int(prm["patience"], "patience")
                    if ("patience" in prm and prm["patience"] is not None)
                    else None
                )
            else:
                out["torch_epochs"] = _strict_param_int(prm.get("torch_epochs", 60), "torch_epochs")
                out["patience"] = _strict_param_int(prm.get("patience", 12), "patience")
    elif model_type == "logistic_regression":
        out["learning_rate"] = _strict_param_float(prm.get("learning_rate", 0.05), "learning_rate")
        default_epochs = 3000 if (kind == "backtest" or (kind == "sweep" and sweep_eval_split == "test")) else 2000
        out["n_epochs"] = _strict_param_int(prm.get("n_epochs", default_epochs), "n_epochs")
    elif model_type in TREE_MODELS:
        default_depth = 6 if model_type == "random_forest" else 4
        out["tree_n_estimators"] = _strict_param_int(prm.get("tree_n_estimators", 200), "tree_n_estimators")
        out["tree_max_depth"] = _strict_param_int(prm.get("tree_max_depth", default_depth), "tree_max_depth")
        out["tree_lr"] = _strict_param_float(prm.get("tree_lr", 0.05), "tree_lr")
        out["tree_subsample"] = _strict_param_float(prm.get("tree_subsample", 0.85), "tree_subsample")
        out["tree_colsample"] = _strict_param_float(prm.get("tree_colsample", 0.85), "tree_colsample")
        out["tree_patience"] = _strict_param_int(prm.get("tree_patience", 20), "tree_patience")
        out["lgb_num_leaves"] = _strict_param_int(prm.get("lgb_num_leaves", 15), "lgb_num_leaves")
        out["rf_min_samples_leaf"] = _strict_param_int(prm.get("rf_min_samples_leaf", 5), "rf_min_samples_leaf")
        out["random_state"] = _strict_param_int(prm.get("random_state", 42), "random_state")
    elif model_type in ENSEMBLE_MODELS:
        raw_members = prm.get("ensemble_members")
        if raw_members is None:
            raw_members = ["xgboost", "lightgbm", "logistic_regression"]
        elif not isinstance(raw_members, (list, tuple)):
            raise ValueError("ensemble_members must be a list of model names.")
        out.update(_resolve_ensemble_member_params(list(raw_members), prm, kind=kind))
    elif model_type in TORCH_MODELS:
        out["torch_epochs"] = _strict_param_int(
            prm.get("torch_epochs", 60 if kind == "wfa" else 80), "torch_epochs"
        )
        raw_tlr = prm.get("torch_lr", prm.get("learning_rate", 0.001)) if kind == "wfa" else prm.get("torch_lr", 0.001)
        out["torch_lr"] = _strict_param_float(raw_tlr, "torch_lr")
        out["hidden_dim"] = _strict_param_int(prm.get("hidden_dim", 32), "hidden_dim")
        default_layers = 1 if model_type in {"lstm", "gru", "transformer"} else 2
        out["num_layers"] = _strict_param_int(prm.get("num_layers", default_layers), "num_layers")
        out["dropout"] = _strict_param_float(prm.get("dropout", 0.2), "dropout")
        out["patience"] = _strict_param_int(
            prm.get("patience", 12 if kind == "wfa" else 15), "patience"
        )
        out["filters"] = _strict_param_int(prm.get("filters", 32), "filters")
        if model_type in SEQUENTIAL_MODELS:
            out["seq_len"] = _sequence_length(prm)

    return out


def _validate_ml_strategy_params(
    strategy_id: str,
    params: dict[str, Any],
    *,
    swept: frozenset[str] = frozenset(),
    kind: str = "backtest",
    sweep_eval_split: str = "val_tune",
) -> None:
    """Validates MLHybridStrategy and PureMLStrategy settings strictly up front."""
    if not isinstance(params, dict):
        raise ValueError("Strategy params must be a JSON object.")
    default_model = "xgboost" if strategy_id == "PureMLStrategy" else "logistic_regression"
    raw_model = params["model_type"] if "model_type" in params else default_model
    if not isinstance(raw_model, str):
        raise ValueError(f"Unsupported regime classifier {raw_model!r}.")
    model_type = raw_model.lower()
    if model_type not in ALL_ML_MODEL_TYPES:
        raise ValueError(f"Unsupported regime classifier '{model_type}'.")

    if model_type in ENSEMBLE_MODELS:
        raw_members = params.get("ensemble_members")
        if raw_members is None:
            raw_members = ["xgboost", "lightgbm", "logistic_regression"]
        elif not isinstance(raw_members, (list, tuple)) or any(not isinstance(m, str) or not m.strip() for m in raw_members):
            raise ValueError("ensemble_members must be a list of non-empty model name strings.")
        deduped = list(dict.fromkeys(m.lower() for m in raw_members))
        if len(deduped) < 2:
            raise ValueError("Soft-Voting Meta-Ensemble requires at least 2 distinct member models.")
        bad = [m for m in deduped if m not in ALL_INDIVIDUAL_MODELS]
        if bad:
            raise ValueError(f"Unsupported ensemble member model(s): {bad}")

    if "ensemble_weighting" in params:
        if not isinstance(params["ensemble_weighting"], str) or params["ensemble_weighting"].lower() not in {"val_auc", "equal"}:
            raise ValueError(f"Unsupported ensemble_weighting {params['ensemble_weighting']!r}.")

    if "smooth_window" not in swept or "smooth_window" in params:
        smooth_w = _strict_param_int(params["smooth_window"] if "smooth_window" in params else 3, "smooth_window")
        if smooth_w < 1:
            raise ValueError("Probability smoothing window must be at least 1 day.")

    if strategy_id == "PureMLStrategy":
        entry_t = None
        exit_t = None
        if "entry_threshold" not in swept or "entry_threshold" in params:
            entry_t = _strict_param_float(params["entry_threshold"] if "entry_threshold" in params else 0.45, "entry_threshold")
            if not (0.0 < entry_t < 1.0):
                raise ValueError(f"PureMLStrategy entry_threshold must satisfy 0 < entry_threshold ({entry_t}) < 1.")
        if "exit_threshold" not in swept or "exit_threshold" in params:
            exit_t = _strict_param_float(params["exit_threshold"] if "exit_threshold" in params else 0.35, "exit_threshold")
            if not (0.0 < exit_t < 1.0):
                raise ValueError(f"PureMLStrategy exit_threshold must satisfy 0 < exit_threshold ({exit_t}) < 1.")
        if "entry_threshold" not in swept and "exit_threshold" not in swept and entry_t is not None and exit_t is not None:
            if not (exit_t <= entry_t):
                raise ValueError(
                    f"PureMLStrategy thresholds must satisfy 0 < exit_threshold ({exit_t}) <= entry_threshold ({entry_t}) < 1."
                )
    elif strategy_id == "MLHybridStrategy":
        raw_base = params["base_strategy"] if "base_strategy" in params else "MACrossover"
        if not isinstance(raw_base, str) or raw_base not in {"MACrossover", "RSIMeanReversion"}:
            raise ValueError(f"Unsupported base_strategy {raw_base!r}.")
        if "threshold" not in swept or "threshold" in params:
            thr = _strict_param_float(params["threshold"] if "threshold" in params else 0.22, "threshold")
            if not (0.0 <= thr <= 1.0):
                raise ValueError(f"MLHybridStrategy threshold must be in [0, 1] (got {thr}).")
        _validate_technical_params(raw_base, params, swept=swept, check_ordering=True, only_present=False)

    enable_hpo = False
    if "enable_hpo" in params:
        enable_hpo = _strict_param_bool(params["enable_hpo"], "enable_hpo")
    enable_cv = False
    if "enable_cv" in params:
        enable_cv = _strict_param_bool(params["enable_cv"], "enable_cv")
    if "hpo_budget" in params:
        if not isinstance(params["hpo_budget"], str) or params["hpo_budget"].lower() not in {"quick", "thorough"}:
            raise ValueError(f"Unsupported hpo_budget {params['hpo_budget']!r}.")
    if "hpo_metric" in params:
        if not isinstance(params["hpo_metric"], str) or params["hpo_metric"].lower() not in {"roc_auc", "f1_score", "log_loss"}:
            raise ValueError(f"Unsupported hpo_metric {params['hpo_metric']!r}.")
    if "cv_mode" in params:
        if not isinstance(params["cv_mode"], str) or params["cv_mode"].lower() not in {"expanding", "rolling"}:
            raise ValueError(f"Unsupported cv_mode {params['cv_mode']!r}.")
    if kind == "backtest" and enable_cv:
        cv_folds = _strict_param_int(params["cv_folds"] if "cv_folds" in params else 4, "cv_folds")
        if not (2 <= cv_folds <= 10):
            raise ValueError(f"cv_folds must be between 2 and 10 (got {cv_folds}).")
        cv_pg = _strict_param_int(params["cv_purge_gap"] if "cv_purge_gap" in params else 5, "cv_purge_gap")
        if cv_pg < 0:
            raise ValueError(f"cv_purge_gap must be >= 0 (got {cv_pg}).")

    resolve_effective_ml_params(
        strategy_id,
        params,
        kind=kind,
        sweep_eval_split=sweep_eval_split,
        swept_axes=swept,
    )


def validate_strategy_params(
    strategy_id: str,
    params: Any,
    *,
    kind: str = "backtest",
    swept_axes: tuple[str, ...] | list[str] | set[str] | frozenset[str] = (),
    sweep_eval_split: str = "val_tune",
) -> None:
    """Canonical strict validator for strategy parameters across API, jobs, engine, sweep, and WFA."""
    if params is not None and not isinstance(params, dict):
        raise ValueError(f"Strategy params must be a JSON object (got {type(params).__name__}).")
    if strategy_id not in {"MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"}:
        raise ValueError(f"Unsupported strategy '{strategy_id}'.")
    prm = params or {}
    swept = frozenset(swept_axes)
    if strategy_id in {"MACrossover", "RSIMeanReversion"}:
        _validate_technical_params(
            strategy_id,
            prm,
            swept=swept,
            check_ordering=(kind != "wfa"),
            only_present=(kind == "wfa"),
        )
    else:
        _validate_ml_strategy_params(
            strategy_id,
            prm,
            swept=swept,
            kind=kind,
            sweep_eval_split=sweep_eval_split,
        )


def _build_ml_strategy(
    strategy_id: str,
    target_df: pd.DataFrame,
    full_df: pd.DataFrame,
    ticker: str,
    params: dict[str, Any],
    probs: np.ndarray,
    preds: np.ndarray | None,
) -> tuple[Any, dict[str, Any]]:
    """Constructs either MLHybridStrategy or PureMLStrategy uniformly."""
    if strategy_id == "PureMLStrategy":
        entry_t = float(params.get("entry_threshold", 0.45))
        exit_t = float(params.get("exit_threshold", 0.35))
        smooth_w = int(params.get("smooth_window", 3))
        strat = PureMLStrategy(
            target_df.copy(),
            probs,
            entry_threshold=entry_t,
            exit_threshold=exit_t,
            smooth_window=smooth_w,
            full_data=full_df,
            ticker=ticker,
        )
        return strat, {"entry_threshold": entry_t, "exit_threshold": exit_t, "smooth_window": smooth_w}

    base_name = str(params.get("base_strategy", "MACrossover"))
    base_strat, base_resolved = _build_base_strategy(base_name, target_df, full_df, ticker, params)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        hyb = MLHybridStrategy(target_df.copy(), base_strat, preds)
    return hyb, {"base_strategy": base_name, **base_resolved}


def _fallback_param_int(
    params: dict[str, Any],
    key: str,
    default: int,
    *,
    minimum: int | None = None,
) -> int:
    raw = params.get(key)
    val = default if raw is None else _strict_param_int(raw, key)
    if minimum is not None and val < minimum:
        raise ValueError(f"{key} must be >= {minimum} (got {val}).")
    return val


def _fallback_param_float(
    params: dict[str, Any],
    key: str,
    default: float,
    *,
    min_gt: float | None = None,
    min_ge: float | None = None,
    max_lt: float | None = None,
    max_le: float | None = None,
) -> float:
    raw = params.get(key)
    val = default if raw is None else _strict_param_float(raw, key)
    if min_gt is not None and not (val > min_gt):
        raise ValueError(f"{key} must be > {min_gt} (got {val}).")
    if min_ge is not None and not (val >= min_ge):
        raise ValueError(f"{key} must be >= {min_ge} (got {val}).")
    if max_lt is not None and not (val < max_lt):
        raise ValueError(f"{key} must be < {max_lt} (got {val}).")
    if max_le is not None and not (val <= max_le):
        raise ValueError(f"{key} must be <= {max_le} (got {val}).")
    return val


def _tree_instance(model_type: str, params: dict[str, Any]) -> TreeRegimeClassifier:
    default_depth = 6 if model_type == "random_forest" else 4
    return TreeRegimeClassifier(
        model_name=model_type,
        n_estimators=_fallback_param_int(params, "tree_n_estimators", 200, minimum=1),
        max_depth=_fallback_param_int(params, "tree_max_depth", default_depth, minimum=1),
        learning_rate=_fallback_param_float(params, "tree_lr", 0.05, min_gt=0.0),
        subsample=_fallback_param_float(params, "tree_subsample", 0.85, min_gt=0.0, max_le=1.0),
        colsample_bytree=_fallback_param_float(params, "tree_colsample", 0.85, min_gt=0.0, max_le=1.0),
        num_leaves=_fallback_param_int(params, "lgb_num_leaves", 15, minimum=2),
        min_samples_leaf=_fallback_param_int(params, "rf_min_samples_leaf", 5, minimum=1),
        patience=_fallback_param_int(params, "tree_patience", 20, minimum=1),
        random_state=_fallback_param_int(params, "random_state", 42),
    )


def _format_tree_loss_history(clf: TreeRegimeClassifier) -> list[dict[str, Any]]:
    tr_h = clf.train_loss_history or []
    val_h = clf.val_loss_history or []
    if not tr_h:
        return []
    indices = np.unique(np.linspace(0, len(tr_h) - 1, min(180, len(tr_h)), dtype=int))
    return [
        {
            "epoch": int(i + 1),
            "train_loss": float(tr_h[i]),
            "val_loss": float(val_h[i]) if i < len(val_h) else None,
        }
        for i in indices
    ]


def _inner_hpo_purged_split(
    X_tr: np.ndarray,
    y_tr: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
    f_train_df: pd.DataFrame | None,
    *,
    f_train_target_ref_ts: pd.Series | None = None,
    split_policy: str = "purged_v2",
    horizon: int = 5,
    is_seq: bool = False,
    max_seq: int = 30,
    lookback_mode: str = "bar_native",
    ml_pipe: Pipeline | None = None,
    train_clean_positions: list[int] | None = None,
    val_clean_positions: list[int] | None = None,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray | None,
    np.ndarray | None,
    dict[str, Any] | None,
]:
    """Splits fold's X_tr into inner_train + inner_val with fail-closed purging & refitting under purged_v2."""
    n_tr = len(X_tr)
    split_t = max(15, int(n_tr * 0.8))
    if split_policy == "legacy_v1":
        return X_tr[:split_t], y_tr[:split_t], X_tr[split_t:], y_tr[split_t:], X_val, y_val, None, None, None

    # purged_v2: FAIL CLOSED whenever required alignment or target_ref_ts metadata is absent/invalid!
    if f_train_df is None or len(f_train_df) != n_tr:
        raise ValueError(
            f"purged_v2 inner HPO split requires f_train_df aligned with X_tr (got n_tr={n_tr}, "
            f"f_train_df={'None' if f_train_df is None else len(f_train_df)})."
        )
    if split_t >= n_tr or (n_tr - split_t) < 5:
        raise ValueError(
            f"Insufficient rows for purged_v2 inner HPO split (n_tr={n_tr}, split_t={split_t}, "
            f"inner_val={max(0, n_tr - split_t)}). Refusing unpurged fallback."
        )
    if f_train_target_ref_ts is not None:
        if len(f_train_target_ref_ts) == n_tr and f_train_target_ref_ts.index.equals(f_train_df.index):
            ref_col = f_train_target_ref_ts
        else:
            ref_col = f_train_target_ref_ts.reindex(f_train_df.index)
    elif "target_ref_ts" in f_train_df.columns:
        ref_col = f_train_df["target_ref_ts"]
    else:
        ref_col = None

    if ref_col is None or len(ref_col) != n_tr:
        raise ValueError("purged_v2 inner HPO split requires aligned target_ref_ts; refusing unpurged fallback.")
    if ref_col.iloc[:split_t].isna().any():
        raise ValueError("purged_v2 inner HPO split found missing/NaT target_ref_ts in inner_train.")

    # Purge inner_train -> inner_val strictly by target_ref_ts < f_train_df.index[split_t]
    first_iv_ts = pd.Timestamp(f_train_df.index[split_t])
    first_iv_utc = first_iv_ts.tz_localize("UTC") if first_iv_ts.tzinfo is None else first_iv_ts.tz_convert("UTC")
    bar_native_mode = str(lookback_mode or "bar_native").strip().lower() == "bar_native"
    kept_it: list[int] = []
    for i in range(split_t):
        if bar_native_mode and i >= split_t - int(horizon):
            continue
        rt = pd.Timestamp(ref_col.iloc[i])
        rt_utc = rt.tz_localize("UTC") if rt.tzinfo is None else rt.tz_convert("UTC")
        if rt_utc >= first_iv_utc:
            continue
        kept_it.append(i)
    if len(kept_it) < 10 or (n_tr - split_t) < 5:
        raise ValueError(
            f"Insufficient rows after purged_v2 inner HPO purge (inner_train={len(kept_it)}, "
            f"inner_val={n_tr - split_t}, n_tr={n_tr}). Refusing unpurged fallback."
        )

    y_it = y_tr[kept_it]
    y_iv = y_tr[split_t:]
    inner_state: dict[str, Any] | None = None

    # Full leak-free refit of ALL transforms (macro sigma, fund winsor/medians, Z-score) strictly on inner_train!
    if (
        ml_pipe is not None
        and ml_pipe.clean_df is not None
        and train_clean_positions is not None
        and val_clean_positions is not None
        and len(train_clean_positions) == n_tr
    ):
        inner_train_pos = [int(train_clean_positions[i]) for i in kept_it]
        inner_val_pos = [int(train_clean_positions[i]) for i in range(split_t, n_tr)]
        inner_state = ml_pipe._fit_transform_state(
            ml_pipe.clean_df,
            inner_train_pos,
            macro_events=ml_pipe._clean_macro_aligned_events,
            exchange_dates=ml_pipe._clean_exchange_dates,
        )
        X_it, _ = ml_pipe._apply_transform_state(
            ml_pipe.clean_df, inner_train_pos, inner_state,
            macro_events=ml_pipe._clean_macro_aligned_events,
            exchange_dates=ml_pipe._clean_exchange_dates,
        )
        X_iv, _ = ml_pipe._apply_transform_state(
            ml_pipe.clean_df, inner_val_pos, inner_state,
            macro_events=ml_pipe._clean_macro_aligned_events,
            exchange_dates=ml_pipe._clean_exchange_dates,
        )
        X_tu, _ = ml_pipe._apply_transform_state(
            ml_pipe.clean_df, [int(p) for p in val_clean_positions], inner_state,
            macro_events=ml_pipe._clean_macro_aligned_events,
            exchange_dates=ml_pipe._clean_exchange_dates,
        )
        if is_seq:
            iv_ctx = ml_pipe.get_prior_scaled_context(inner_val_pos[0], max_seq, inner_state)
            tu_ctx = ml_pipe.get_prior_scaled_context(int(val_clean_positions[0]), max_seq, inner_state)
        else:
            iv_ctx, tu_ctx = None, None
        return X_it, y_it, X_iv, y_iv, X_tu, y_val, iv_ctx, tu_ctx, inner_state

    # Standalone array fallback (caller did not pass ml_pipe/positions): refit linear scaler strictly on inner_train
    X_it_raw = X_tr[kept_it]
    X_iv_raw = X_tr[split_t:]
    mu = np.mean(X_it_raw, axis=0)
    sd = np.std(X_it_raw, axis=0)
    sd[sd == 0] = 1e-10
    X_it = (X_it_raw - mu) / sd
    X_iv = (X_iv_raw - mu) / sd
    X_tu = (X_val - mu) / sd
    iv_ctx = (X_tr[:split_t] - mu) / sd if is_seq else None
    tu_ctx = None
    return X_it, y_it, X_iv, y_iv, X_tu, y_val, iv_ctx, tu_ctx, {"standalone_mu": mu, "standalone_sd": sd}


def _fit_predict_fold_ml(
    *,
    ml_pipe: Pipeline,
    model_type: str,
    params: dict[str, Any],
    threshold: float,
    smooth_window: int,
    X_tr: np.ndarray,
    y_tr: np.ndarray,
    X_val: np.ndarray | None,
    y_val: np.ndarray | None,
    X_te: np.ndarray,
    y_te: np.ndarray,
    f_train_df: pd.DataFrame,
    f_test_df: pd.DataFrame,
    enable_hpo: bool = False,
    cancel_event: threading.Event | None = None,
    prior_val_context: np.ndarray | None = None,
    prior_test_context: np.ndarray | None = None,
    transform_state: dict[str, Any] | None = None,
    split_policy: str = "purged_v2",
    horizon: int = 5,
    train_clean_positions: list[int] | None = None,
    val_clean_positions: list[int] | None = None,
    test_clean_positions: list[int] | None = None,
    val_start_pos: int | None = None,
    test_start_pos: int | None = None,
    f_train_target_ref_ts: pd.Series | None = None,
) -> dict[str, Any]:
    """Fits any supported ML classifier on a CV/WFA fold and computes IS & OOS probabilities/preds."""
    m = str(model_type).lower()
    is_seq = m in SEQUENTIAL_MODELS
    f_names = list((transform_state or {}).get("feature_names") or ml_pipe.feature_names)
    inner_state: dict[str, Any] | None = None
    hpo_applied = False

    if ml_pipe.clean_df is not None:
        if train_clean_positions is None and f_train_df is not None and len(f_train_df) == len(X_tr):
            idx_pos = ml_pipe.clean_df.index.get_indexer(f_train_df.index)
            if (idx_pos >= 0).all():
                train_clean_positions = [int(p) for p in idx_pos]
        if test_clean_positions is None and f_test_df is not None and len(f_test_df) == len(X_te):
            idx_pos = ml_pipe.clean_df.index.get_indexer(f_test_df.index)
            if (idx_pos >= 0).all():
                test_clean_positions = [int(p) for p in idx_pos]
                if test_start_pos is None and len(test_clean_positions) > 0:
                    test_start_pos = test_clean_positions[0]
        if val_start_pos is None and val_clean_positions:
            val_start_pos = int(val_clean_positions[0])

    def _resolve_te_ctx(sl: int, eff_state: dict[str, Any] | None = None) -> np.ndarray | None:
        if eff_state is not None and "standalone_mu" in eff_state:
            raw_ctx = _resolve_te_ctx(sl, eff_state=None)
            if raw_ctx is None:
                return None
            return (raw_ctx - eff_state["standalone_mu"]) / eff_state["standalone_sd"]
        if eff_state is None and prior_test_context is not None and len(prior_test_context) >= sl - 1:
            return prior_test_context
        use_state = eff_state if eff_state is not None else transform_state
        if test_start_pos is not None and ml_pipe.clean_df is not None and use_state is not None:
            ctx_pos = ml_pipe.get_prior_scaled_context(int(test_start_pos), sl, use_state)
            if ctx_pos is not None and len(ctx_pos) >= sl - 1:
                return ctx_pos
        ctx = _prior_scaled_context(
            ml_pipe.clean_df, f_names, f_train_df, f_test_df.index[0], sl,
            ml_pipe=ml_pipe, transform_state=use_state,
        )
        if ctx is not None:
            return ctx
        if split_policy == "legacy_v1":
            return np.vstack([X_tr, X_val]) if X_val is not None else X_tr
        raise ValueError(
            f"purged_v2 requires >= {sl - 1} contiguous prior feature rows before fold test start; "
            "refusing gap-skipping sequence context fallback."
        )

    def _resolve_val_ctx(sl: int) -> np.ndarray | None:
        if X_val is None:
            return None
        if sl <= 1:
            return np.empty((0, X_tr.shape[1]), dtype=float)
        if prior_val_context is not None and len(prior_val_context) >= sl - 1:
            return prior_val_context
        if val_start_pos is not None and ml_pipe.clean_df is not None and transform_state is not None:
            ctx_pos = ml_pipe.get_prior_scaled_context(int(val_start_pos), sl, transform_state)
            if ctx_pos is not None and len(ctx_pos) >= sl - 1:
                return ctx_pos
        if split_policy == "legacy_v1":
            return X_tr if len(X_tr) >= sl - 1 else None
        raise ValueError(
            f"purged_v2 requires >= {sl - 1} contiguous prior feature rows before fold validation start; "
            "refusing gap-skipping sequence context fallback."
        )

    if m == "logistic_regression":
        clf = LogisticRegression(
            learning_rate=float(params.get("learning_rate", 0.05)),
            n_epochs=int(params.get("n_epochs", 2000)),
            class_weight="balanced",
        )
        clf.fit(X_tr, y_tr)
        is_probs = clf.predict_proba(X_tr).ravel()
        is_preds = clf.predict(X_tr, threshold=threshold, smooth_window=smooth_window).ravel()
        oos_probs = clf.predict_proba(X_te).ravel()
        oos_preds = clf.predict(X_te, threshold=threshold, smooth_window=smooth_window).ravel()
        eval_d = clf.evaluate(y_te, oos_preds)
        roc_auc = _roc_auc_numpy(y_te, oos_probs)
        best_p: dict[str, Any] = {"model_type": m}

    elif m in TREE_MODELS:
        if enable_hpo and X_val is not None and len(X_tr) >= 35 and len(X_val) >= 12:
            hpo_applied = True
            X_it, y_it, X_iv, y_iv, X_tu, y_tu, _, _, inner_state = _inner_hpo_purged_split(
                X_tr, y_tr, X_val, y_val, f_train_df,
                f_train_target_ref_ts=(
                    f_train_target_ref_ts
                    if f_train_target_ref_ts is not None
                    else ml_pipe.get_target_ref_ts(f_train_df.index)
                ),
                split_policy=split_policy,
                horizon=horizon,
                is_seq=False,
                lookback_mode=getattr(ml_pipe, "lookback_mode", "bar_native"),
                ml_pipe=ml_pipe,
                train_clean_positions=train_clean_positions,
                val_clean_positions=val_clean_positions,
            )
            tune_res = tune_tree_model(
                m,
                X_it, y_it,
                X_iv, y_iv,
                X_tu, y_tu,
                threshold=threshold,
                smooth_window=smooth_window,
                n_trials=4,
                patience=min(15, int(params.get("tree_patience", 20))),
                cancel_event=cancel_event,
            )
            clf = tune_res["best_model"]
            bp = tune_res["best_params"]
            best_p = {
                "model_type": m,
                "max_depth": int(bp["max_depth"]),
                "tree_lr": float(bp["learning_rate"]),
                "trees": int(bp["n_estimators"]),
            }
            if inner_state is not None and "standalone_mu" in inner_state:
                mu, sd = inner_state["standalone_mu"], inner_state["standalone_sd"]
                X_tr_eval, X_te_eval = (X_tr - mu) / sd, (X_te - mu) / sd
            elif inner_state is not None and train_clean_positions is not None and test_clean_positions is not None:
                X_tr_eval, _ = ml_pipe._apply_transform_state(
                    ml_pipe.clean_df, train_clean_positions, inner_state,
                    macro_events=ml_pipe._clean_macro_aligned_events,
                    exchange_dates=ml_pipe._clean_exchange_dates,
                )
                X_te_eval, _ = ml_pipe._apply_transform_state(
                    ml_pipe.clean_df, test_clean_positions, inner_state,
                    macro_events=ml_pipe._clean_macro_aligned_events,
                    exchange_dates=ml_pipe._clean_exchange_dates,
                )
            else:
                X_tr_eval, X_te_eval = X_tr, X_te
        else:
            clf = _tree_instance(m, params)
            clf.fit(X_tr, y_tr, X_val=X_val, y_val=y_val)
            best_p = {
                "model_type": m,
                "max_depth": clf.max_depth,
                "trees": clf.n_estimators,
            }
            X_tr_eval, X_te_eval = X_tr, X_te
        is_probs = clf.predict_proba(X_tr_eval).ravel()
        is_preds = clf.predict(X_tr_eval, threshold=threshold, smooth_window=smooth_window).ravel()
        oos_probs = clf.predict_proba(X_te_eval).ravel()
        oos_preds = clf.predict(X_te_eval, threshold=threshold, smooth_window=smooth_window).ravel()
        eval_d = clf.evaluate(y_te, oos_preds, y_prob=oos_probs)
        roc_auc = float(eval_d.get("ROC-AUC", 0.5))

    elif m in ENSEMBLE_MODELS:
        members = list(params.get("ensemble_members") or ["xgboost", "lightgbm", "logistic_regression"])
        weighting = str(params.get("ensemble_weighting", "val_auc")).lower()
        ens_params = dict(params)
        ens_params.setdefault("n_epochs", 1500)
        ens_params.setdefault("torch_epochs", 50)
        seq_len = _resolve_ensemble_member_params(members, ens_params, kind="wfa").get("seq_len")
        ens_params["seq_len"] = seq_len or 20
        val_ctx = _resolve_val_ctx(seq_len) if (seq_len and X_val is not None) else None
        clf = SoftVotingRegimeEnsemble(member_models=members, weighting=weighting)
        clf.fit_members(X_tr, y_tr, X_val, y_val, params=ens_params, cancel_event=cancel_event, val_prev_ctx=val_ctx)

        te_ctx = _resolve_te_ctx(seq_len) if seq_len else None
        is_probs = clf.predict_proba(X_tr).ravel()
        is_preds = clf.predict(X_tr, threshold=threshold, smooth_window=smooth_window).ravel()
        oos_probs = clf.predict_proba(X_te, prev_ctx_2d=te_ctx).ravel()
        oos_preds = clf.predict(X_te, threshold=threshold, smooth_window=smooth_window, prev_ctx_2d=te_ctx).ravel()
        eval_d = clf.evaluate(y_te, oos_preds, y_prob=oos_probs)
        roc_auc = float(eval_d.get("ROC-AUC", 0.5))
        best_p = {"model_type": m, "members": "+".join(members), "weighting": weighting}

    else:  # TORCH_MODELS
        if enable_hpo and X_val is not None and len(X_tr) >= 35 and len(X_val) >= 12:
            hpo_applied = True
            X_it, y_it, X_iv, y_iv, X_tu, y_tu, iv_ctx, tu_ctx, inner_state = _inner_hpo_purged_split(
                X_tr, y_tr, X_val, y_val, f_train_df,
                f_train_target_ref_ts=(
                    f_train_target_ref_ts
                    if f_train_target_ref_ts is not None
                    else ml_pipe.get_target_ref_ts(f_train_df.index)
                ),
                split_policy=split_policy,
                horizon=horizon,
                is_seq=is_seq,
                lookback_mode=getattr(ml_pipe, "lookback_mode", "bar_native"),
                ml_pipe=ml_pipe,
                train_clean_positions=train_clean_positions,
                val_clean_positions=val_clean_positions,
            )
            tune_res = tune_pytorch_model(
                m,
                X_it, y_it,
                X_iv, y_iv,
                X_tu, y_tu,
                threshold=threshold,
                smooth_window=smooth_window,
                n_trials=4,
                n_epochs=min(40, int(params.get("torch_epochs", 50))),
                patience=8,
                cancel_event=cancel_event,
                val_prev_ctx=iv_ctx,
                tune_prev_ctx=tu_ctx,
            )
            clf = tune_res["best_model"]
            bp = tune_res["best_params"]
            sl_win = int(bp.get("seq_len") or 20)
            if inner_state is not None and "standalone_mu" in inner_state:
                mu, sd = inner_state["standalone_mu"], inner_state["standalone_sd"]
                X_tr_eval, X_te_eval = (X_tr - mu) / sd, (X_te - mu) / sd
            elif inner_state is not None and train_clean_positions is not None and test_clean_positions is not None:
                X_tr_eval, _ = ml_pipe._apply_transform_state(
                    ml_pipe.clean_df, train_clean_positions, inner_state,
                    macro_events=ml_pipe._clean_macro_aligned_events,
                    exchange_dates=ml_pipe._clean_exchange_dates,
                )
                X_te_eval, _ = ml_pipe._apply_transform_state(
                    ml_pipe.clean_df, test_clean_positions, inner_state,
                    macro_events=ml_pipe._clean_macro_aligned_events,
                    exchange_dates=ml_pipe._clean_exchange_dates,
                )
            else:
                X_tr_eval, X_te_eval = X_tr, X_te
            if is_seq:
                X_tr_in, _ = Pipeline.create_sequences(X_tr_eval, y_tr, seq_len=sl_win)
                te_ctx = _resolve_te_ctx(sl_win, eff_state=inner_state)
                X_te_in, y_te_in = Pipeline.create_sequences(X_te_eval, y_te, seq_len=sl_win, prev_features_2d=te_ctx)
            else:
                X_tr_in, X_te_in, y_te_in = X_tr_eval, X_te_eval, y_te
            best_p = {
                "model_type": m,
                "hidden_dim": int(bp["hidden_dim"]),
                "lr": float(bp["learning_rate"]),
                "seq_len": bp["seq_len"],
            }
        else:
            seq_len = _sequence_length(params) if is_seq else 20
            if is_seq:
                if len(X_tr) < seq_len + 1:
                    raise ValueError(f"Fold training split ({len(X_tr)} rows) < seq_len={seq_len}.")
                X_tr_in, y_tr_in = Pipeline.create_sequences(X_tr, y_tr, seq_len=seq_len)
                val_ctx = _resolve_val_ctx(seq_len) if X_val is not None else None
                X_val_in, y_val_in = (
                    Pipeline.create_sequences(X_val, y_val, seq_len=seq_len, prev_features_2d=val_ctx)
                    if X_val is not None else (None, None)
                )
                te_ctx = _resolve_te_ctx(seq_len)
                X_te_in, y_te_in = Pipeline.create_sequences(X_te, y_te, seq_len=seq_len, prev_features_2d=te_ctx)
            else:
                X_tr_in, y_tr_in = X_tr, y_tr
                X_val_in, y_val_in = X_val, y_val
                X_te_in, y_te_in = X_te, y_te

            default_layers = 1 if m in {"lstm", "gru", "transformer"} else 2
            eff_hd = _fallback_param_int(params, "hidden_dim", 32, minimum=1)
            eff_nl = _fallback_param_int(params, "num_layers", default_layers, minimum=1)
            eff_drop = _fallback_param_float(params, "dropout", 0.2, min_ge=0.0, max_lt=1.0)
            tlr_params = params if params.get("torch_lr") is not None else {**params, "torch_lr": params.get("learning_rate")}
            eff_tlr = _fallback_param_float(tlr_params, "torch_lr", 0.001, min_gt=0.0)
            eff_ep = _fallback_param_int(params, "torch_epochs", 60, minimum=1)
            eff_pat = _fallback_param_int(params, "patience", 12, minimum=1)
            eff_filters = _fallback_param_int(params, "filters", 32, minimum=1)
            clf = DeepRegimeClassifier(
                model_name=m,
                input_dim=X_tr.shape[1],
                seq_len=seq_len,
                hidden_dim=eff_hd,
                num_layers=eff_nl,
                dropout=eff_drop,
                learning_rate=eff_tlr,
                n_epochs=eff_ep,
                patience=eff_pat,
                filters=eff_filters,
                nhead=4,
                class_weight="balanced",
            )
            clf.fit(X_tr_in, y_tr_in, X_val=X_val_in, y_val=y_val_in)
            best_p = {"model_type": m, "hidden_dim": eff_hd, "seq_len": seq_len if is_seq else None}

        is_probs = clf.predict_proba(X_tr_in).ravel()
        is_preds = clf.predict(X_tr_in, threshold=threshold, smooth_window=smooth_window).ravel()
        oos_probs = clf.predict_proba(X_te_in).ravel()
        oos_preds = clf.predict(X_te_in, threshold=threshold, smooth_window=smooth_window).ravel()
        eval_d = clf.evaluate(y_te_in, oos_preds, y_prob=oos_probs)
        roc_auc = float(eval_d.get("ROC-AUC", 0.5))

    return {
        "is_probs": is_probs,
        "is_preds": is_preds,
        "oos_probs": oos_probs,
        "oos_preds": oos_preds,
        "eval_oos": eval_d,
        "roc_auc": float(roc_auc),
        "best_fold_params": best_p,
        "model": clf,
        "inner_transform_state": inner_state,
        "hpo_applied": hpo_applied,
    }


def _fit_regime_model_split(
    *,
    ml_pipe: Pipeline,
    strategy_id: str,
    model_type: str,
    feature_set: str,
    params: dict[str, Any],
    eval_threshold: float,
    smooth_window: int,
    train_ratio: float,
    val_ratio: float,
    enable_hpo: bool,
    hpo_budget: str,
    hpo_metric: str,
    progress_cb: ProgressCallback | None = None,
    cancel_event: threading.Event | None = None,
    compute_diagnostics: bool = True,
) -> dict[str, Any]:
    """
    Unified single-split trainer for Backtest and Parameter Sweep across all 10 ML models
    (LogReg, XGBoost, LightGBM, Random Forest, Soft-Voting Ensemble, and PyTorch models).
    """
    m = str(model_type).lower()
    uses_val = m in VAL_SPLIT_MODELS
    supports_hpo = m in HPO_CAPABLE_MODELS
    run_hpo = bool(enable_hpo) and supports_hpo
    is_seq = m in SEQUENTIAL_MODELS

    cv_params = dict(params)
    hpo_info: dict[str, Any] | None = None
    tune_df = None
    val_df = None
    feature_weights: list[dict[str, Any]] | None = None
    native_importance: list[dict[str, Any]] | None = None
    ensemble_summary: dict[str, Any] | None = None
    perm_imp: list[dict[str, Any]] | None = None
    loss_history: list[dict[str, Any]] = []
    resolved_extra: dict[str, Any] = {}
    epochs_completed: int | None = None

    if run_hpo:
        n_trials = 12 if hpo_budget == "thorough" else 6
        hpo_purge_arg = 5 if getattr(ml_pipe, "split_policy", "purged_v2") == "legacy_v1" else None
        X_tr, X_val, X_tune, X_te, y_tr, y_val, y_tune, y_te = ml_pipe.train_val_tune_test_split_scale(
            train_ratio=0.55, val_ratio=0.12, tune_ratio=0.13, purge_gap=hpo_purge_arg
        )
        train_df = ml_pipe.train_df
        val_df = ml_pipe.val_df
        tune_df = ml_pipe.get_tune_dataframe()
        test_df = ml_pipe.get_test_dataframe().copy()

        _emit(progress_cb, {
            "stage": "tuning",
            "percent": 20,
            "message": f"Running {n_trials}-trial HPO on separated tuning split...",
        })

        if m in TREE_MODELS:
            tree_patience = int(params.get("tree_patience", 20))
            tune_res = tune_tree_model(
                m, X_tr, y_tr, X_val, y_val, X_tune, y_tune,
                threshold=eval_threshold, smooth_window=smooth_window,
                n_trials=n_trials, metric=hpo_metric, patience=tree_patience,
                progress_cb=progress_cb, cancel_event=cancel_event,
            )
            clf = tune_res["best_model"]
            bp = tune_res["best_params"]
            cv_params.update({
                "tree_n_estimators": int(bp["n_estimators"]),
                "tree_max_depth": int(bp["max_depth"]),
                "tree_lr": float(bp["learning_rate"]),
                "tree_subsample": float(bp["subsample"]),
                "tree_colsample": float(bp["colsample_bytree"]),
                **({"lgb_num_leaves": int(bp["num_leaves"])} if bp.get("num_leaves") is not None else {}),
                **({"rf_min_samples_leaf": int(bp["min_samples_leaf"])} if bp.get("min_samples_leaf") is not None else {}),
            })
            X_te_in, y_te_in = X_te, y_te
            probs = clf.predict_proba(X_te_in).ravel()
            preds = clf.predict(X_te_in, threshold=eval_threshold, smooth_window=smooth_window).ravel()
            eval_dict = clf.evaluate(y_te_in, preds, y_prob=probs)
            roc_auc = float(eval_dict.get("ROC-AUC", 0.5))
            loss_history = _format_tree_loss_history(clf)
            epochs_completed = clf.best_iteration or clf.n_estimators
            if clf.feature_importances_ is not None:
                native_importance = [
                    {"feature": fn, "importance": float(val)}
                    for fn, val in sorted(zip(ml_pipe.feature_names, clf.feature_importances_), key=lambda item: item[1], reverse=True)
                ]
            resolved_extra = {
                "tree_n_estimators": clf.n_estimators,
                "tree_max_depth": clf.max_depth,
                "tree_lr": clf.learning_rate,
                "tree_subsample": clf.subsample,
                "tree_colsample": clf.colsample_bytree,
                "tree_patience": tree_patience,
            }
        else:
            hpo_epochs = int(params.get("torch_epochs", 60))
            hpo_patience = int(params.get("patience", 12))
            max_hpo_seq = 30
            hpo_val_ctx = ml_pipe.get_partition_prior_context("val", max_hpo_seq) if hasattr(ml_pipe, "get_partition_prior_context") else None
            hpo_tune_ctx = ml_pipe.get_partition_prior_context("tune", max_hpo_seq) if hasattr(ml_pipe, "get_partition_prior_context") else None
            tune_res = tune_pytorch_model(
                m, X_tr, y_tr, X_val, y_val, X_tune, y_tune,
                threshold=eval_threshold, smooth_window=smooth_window,
                n_trials=n_trials, metric=hpo_metric, n_epochs=hpo_epochs,
                patience=hpo_patience, progress_cb=progress_cb, cancel_event=cancel_event,
                val_prev_ctx=hpo_val_ctx, tune_prev_ctx=hpo_tune_ctx,
            )
            clf = tune_res["best_model"]
            bp = tune_res["best_params"]
            seq_len = int(bp.get("seq_len") or 20)
            cv_params.update({
                "hidden_dim": int(bp["hidden_dim"]),
                "torch_lr": float(bp["learning_rate"]),
                "dropout": float(bp["dropout"]),
                "num_layers": int(bp["num_layers"]),
                "filters": int(bp["filters"]),
                "seq_len": seq_len,
            })
            if is_seq:
                te_ctx = _prior_scaled_context(
                    ml_pipe.clean_df, ml_pipe.feature_names, train_df, test_df.index[0], seq_len,
                    ml_pipe=ml_pipe, split_name="test",
                )
                if te_ctx is None:
                    if getattr(ml_pipe, "split_policy", "purged_v2") == "legacy_v1":
                        te_ctx = np.vstack([X_tr, X_val, X_tune])
                    else:
                        raise ValueError(
                            f"purged_v2 requires >= {seq_len - 1} contiguous prior feature rows before test start."
                        )
                X_te_in, y_te_in = Pipeline.create_sequences(X_te, y_te, seq_len=seq_len, prev_features_2d=te_ctx)
            else:
                X_te_in, y_te_in = X_te, y_te
            probs = clf.predict_proba(X_te_in).ravel()
            preds = clf.predict(X_te_in, threshold=eval_threshold, smooth_window=smooth_window).ravel()
            eval_dict = clf.evaluate(y_te_in, preds, y_prob=probs)
            roc_auc = float(eval_dict.get("ROC-AUC", 0.5))
            loss_history = [
                {
                    "epoch": idx + 1,
                    "train_loss": float(tr_l),
                    "val_loss": float(clf.val_loss_history[idx]) if idx < len(clf.val_loss_history) else None,
                }
                for idx, tr_l in enumerate(clf.train_loss_history)
            ]
            epochs_completed = len(clf.train_loss_history)
            resolved_extra = {
                "torch_epochs": hpo_epochs,
                "torch_lr": float(bp["learning_rate"]),
                "hidden_dim": int(bp["hidden_dim"]),
                "seq_len": seq_len if is_seq else None,
                "patience": hpo_patience,
            }

        hpo_info = {
            "enabled": True,
            "hpo_family": tune_res.get("hpo_family", "tree" if m in TREE_MODELS else "pytorch"),
            "budget": hpo_budget,
            "n_trials": len(tune_res["trials"]),
            "metric": hpo_metric,
            "best_trial_id": tune_res["best_trial_id"],
            "best_score": tune_res["best_score"],
            "best_params": bp,
            "trials": tune_res["trials"],
        }

    elif uses_val:
        X_tr, X_val, X_te, y_tr, y_val, y_te = ml_pipe.train_val_test_split_scale(
            train_ratio=train_ratio, val_ratio=val_ratio
        )
        train_df = ml_pipe.train_df
        val_df = ml_pipe.val_df
        test_df = ml_pipe.get_test_dataframe().copy()

        if m in TREE_MODELS:
            _emit(progress_cb, {"stage": "training", "percent": 35, "message": f"Training {MODEL_LABELS.get(m, m)}..."})
            clf = _tree_instance(m, params)
            clf.fit(X_tr, y_tr, X_val=X_val, y_val=y_val)
            X_te_in, y_te_in = X_te, y_te
            probs = clf.predict_proba(X_te_in).ravel()
            preds = clf.predict(X_te_in, threshold=eval_threshold, smooth_window=smooth_window).ravel()
            eval_dict = clf.evaluate(y_te_in, preds, y_prob=probs)
            roc_auc = float(eval_dict.get("ROC-AUC", 0.5))
            loss_history = _format_tree_loss_history(clf)
            epochs_completed = clf.best_iteration or clf.n_estimators
            if clf.feature_importances_ is not None:
                native_importance = [
                    {"feature": fn, "importance": float(val)}
                    for fn, val in sorted(zip(ml_pipe.feature_names, clf.feature_importances_), key=lambda item: item[1], reverse=True)
                ]
            resolved_extra = {
                "tree_n_estimators": clf.n_estimators,
                "tree_max_depth": clf.max_depth,
                "tree_lr": clf.learning_rate,
                "tree_subsample": clf.subsample,
                "tree_colsample": clf.colsample_bytree,
                "tree_patience": clf.patience,
                "lgb_num_leaves": clf.num_leaves,
                "rf_min_samples_leaf": clf.min_samples_leaf,
                "random_state": clf.random_state,
            }

        elif m in ENSEMBLE_MODELS:
            members = list(params.get("ensemble_members") or ["xgboost", "lightgbm", "logistic_regression"])
            weighting = str(params.get("ensemble_weighting", "val_auc")).lower()
            clf = SoftVotingRegimeEnsemble(member_models=members, weighting=weighting)

            def _ens_cb(idx: int, total: int, label: str) -> None:
                _check_cancel(cancel_event)
                pct = 25 + int(45 * (idx / max(total, 1)))
                _emit(progress_cb, {
                    "stage": "training",
                    "percent": pct,
                    "message": f"Training Ensemble Member {idx}/{total} · {label}...",
                })

            resolved_extra = _resolve_ensemble_member_params(clf.member_models, params, kind="backtest")
            seq_len = resolved_extra.get("seq_len")
            if seq_len and X_val is not None:
                if seq_len <= 1:
                    val_ctx = np.empty((0, X_tr.shape[1]), dtype=float)
                else:
                    val_ctx = ml_pipe.get_partition_prior_context("val", seq_len) if hasattr(ml_pipe, "get_partition_prior_context") else None
                    if val_ctx is None:
                        if getattr(ml_pipe, "split_policy", "purged_v2") == "legacy_v1":
                            val_ctx = X_tr if len(X_tr) >= seq_len - 1 else None
                        else:
                            raise ValueError(
                                f"purged_v2 requires >= {seq_len - 1} contiguous prior feature rows before validation start."
                            )
            else:
                val_ctx = None
            clf.fit_members(
                X_tr, y_tr, X_val, y_val, params={**params, "seq_len": seq_len or 20}, progress_callback=_ens_cb,
                cancel_event=cancel_event, val_prev_ctx=val_ctx,
            )
            te_ctx = _prior_scaled_context(
                ml_pipe.clean_df, ml_pipe.feature_names, train_df, test_df.index[0], seq_len,
                ml_pipe=ml_pipe, split_name="test",
            ) if seq_len else None
            if seq_len and te_ctx is None:
                if getattr(ml_pipe, "split_policy", "purged_v2") == "legacy_v1":
                    te_ctx = np.vstack([X_tr, X_val])
                else:
                    raise ValueError(
                        f"purged_v2 requires >= {seq_len - 1} contiguous prior feature rows before test start."
                    )
            X_te_in, y_te_in = X_te, y_te
            probs = clf.predict_proba(X_te_in, prev_ctx_2d=te_ctx).ravel()
            preds = clf.predict(X_te_in, threshold=eval_threshold, smooth_window=smooth_window, prev_ctx_2d=te_ctx).ravel()
            eval_dict = clf.evaluate(y_te_in, preds, y_prob=probs)
            roc_auc = float(eval_dict.get("ROC-AUC", 0.5))
            ensemble_summary = clf.get_member_summary(X_te_in, y_te_in, eval_threshold, smooth_window, prev_ctx_2d=te_ctx)

        else:  # PyTorch
            torch_epochs = int(params.get("torch_epochs", 80))
            torch_lr = float(params.get("torch_lr", 0.001))
            hidden_dim = int(params.get("hidden_dim", 32))
            seq_len = _sequence_length(params) if is_seq else 20
            patience = int(params.get("patience", 15))

            if is_seq:
                if len(X_tr) < seq_len + 1:
                    raise ValueError(f"Training split ({len(X_tr)} rows) is too small for sequence length {seq_len}.")
                X_tr_in, y_tr_in = Pipeline.create_sequences(X_tr, y_tr, seq_len=seq_len)
                if seq_len <= 1:
                    val_ctx = np.empty((0, X_tr.shape[1]), dtype=float)
                else:
                    val_ctx = (
                        ml_pipe.get_partition_prior_context("val", seq_len)
                        if hasattr(ml_pipe, "get_partition_prior_context")
                        else None
                    )
                    if val_ctx is None:
                        if getattr(ml_pipe, "split_policy", "purged_v2") == "legacy_v1":
                            val_ctx = X_tr if len(X_tr) >= seq_len - 1 else None
                        else:
                            raise ValueError(
                                f"purged_v2 requires >= {seq_len - 1} contiguous prior feature rows before validation start."
                            )
                X_val_in, y_val_in = Pipeline.create_sequences(X_val, y_val, seq_len=seq_len, prev_features_2d=val_ctx)
                test_ctx = _prior_scaled_context(
                    ml_pipe.clean_df, ml_pipe.feature_names, train_df, test_df.index[0], seq_len,
                    ml_pipe=ml_pipe, split_name="test",
                )
                if test_ctx is None:
                    if getattr(ml_pipe, "split_policy", "purged_v2") == "legacy_v1":
                        test_ctx = np.vstack([X_tr, X_val])
                    else:
                        raise ValueError(
                            f"purged_v2 requires >= {seq_len - 1} contiguous prior feature rows before test start."
                        )
                X_te_in, y_te_in = Pipeline.create_sequences(X_te, y_te, seq_len=seq_len, prev_features_2d=test_ctx)
            else:
                X_tr_in, y_tr_in = X_tr, y_tr
                X_val_in, y_val_in = X_val, y_val
                X_te_in, y_te_in = X_te, y_te

            clf = DeepRegimeClassifier(
                model_name=m,
                input_dim=X_tr.shape[1],
                seq_len=seq_len,
                hidden_dim=hidden_dim,
                num_layers=int(params.get("num_layers", 1 if m in {"lstm", "gru", "transformer"} else 2)),
                dropout=float(params.get("dropout", 0.2)),
                learning_rate=torch_lr,
                n_epochs=torch_epochs,
                patience=patience,
                filters=int(params.get("filters", 32)),
                nhead=4,
                class_weight="balanced",
            )

            def _torch_cb(epoch: int, total: int, tr_loss: float, v_loss: float | None) -> None:
                _check_cancel(cancel_event)
                pct = 25 + int(50 * (epoch / max(total, 1)))
                v_str = f" · val {v_loss:.4f}" if v_loss is not None else ""
                _emit(progress_cb, {
                    "stage": "training",
                    "percent": pct,
                    "epoch": epoch,
                    "total_epochs": total,
                    "train_loss": float(tr_loss),
                    "val_loss": float(v_loss) if v_loss is not None else None,
                    "message": f"Training {m.upper()} · Epoch {epoch}/{total} · train {tr_loss:.4f}{v_str}",
                })

            _emit(progress_cb, {
                "stage": "training",
                "percent": 25,
                "message": f"Training PyTorch {m.upper()} ({len(X_tr_in)} samples)...",
            })
            clf.fit(X_tr_in, y_tr_in, X_val=X_val_in, y_val=y_val_in, progress_callback=_torch_cb)
            probs = clf.predict_proba(X_te_in).ravel()
            preds = clf.predict(X_te_in, threshold=eval_threshold, smooth_window=smooth_window).ravel()
            eval_dict = clf.evaluate(y_te_in, preds, y_prob=probs)
            roc_auc = float(eval_dict.get("ROC-AUC", 0.5))
            loss_history = [
                {
                    "epoch": idx + 1,
                    "train_loss": float(tr_l),
                    "val_loss": float(clf.val_loss_history[idx]) if idx < len(clf.val_loss_history) else None,
                }
                for idx, tr_l in enumerate(clf.train_loss_history)
            ]
            epochs_completed = len(clf.train_loss_history)
            resolved_extra = {
                "torch_epochs": torch_epochs,
                "torch_lr": torch_lr,
                "hidden_dim": hidden_dim,
                "num_layers": int(params.get("num_layers", 1 if m in {"lstm", "gru", "transformer"} else 2)),
                "dropout": float(params.get("dropout", 0.2)),
                "filters": int(params.get("filters", 32)),
                "seq_len": seq_len if is_seq else None,
                "patience": patience,
            }

    else:  # 2-way split: logistic_regression or random_forest (HPO OFF)
        X_tr, X_te, y_tr, y_te = ml_pipe.train_test_split_scale(train_ratio=train_ratio)
        train_df = ml_pipe.train_df
        test_df = ml_pipe.get_test_dataframe().copy()
        X_te_in, y_te_in = X_te, y_te

        if m == "logistic_regression":
            lr = float(params.get("learning_rate", 0.05))
            n_epochs = int(params.get("n_epochs", 3000))
            clf = LogisticRegression(learning_rate=lr, n_epochs=n_epochs, class_weight="balanced")

            def _lr_cb(epoch: int, total: int, cost: float) -> None:
                _check_cancel(cancel_event)
                pct = 25 + int(50 * (epoch / max(total, 1)))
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
            clf.fit(X_tr, y_tr, progress_callback=_lr_cb)
            probs = clf.predict_proba(X_te_in).ravel()
            preds = clf.predict(X_te_in, threshold=eval_threshold, smooth_window=smooth_window).ravel()
            eval_dict = clf.evaluate(y_te_in, preds)
            roc_auc = _roc_auc_numpy(y_te_in, probs)
            train_curve = _downsample_series(clf.cost_history, max_points=180)
            loss_history = [{"epoch": pt["epoch"], "train_loss": pt["loss"], "val_loss": None} for pt in train_curve]
            weights_flat = clf.w.ravel()[1:] if clf.w is not None else np.zeros(len(ml_pipe.feature_names))
            feature_weights = [
                {"feature": fname, "weight": float(w)}
                for fname, w in sorted(zip(ml_pipe.feature_names, weights_flat), key=lambda item: abs(item[1]), reverse=True)
            ]
            resolved_extra = {"learning_rate": lr, "n_epochs": n_epochs}
        else:  # random_forest
            _emit(progress_cb, {"stage": "training", "percent": 35, "message": "Training Random Forest Ensemble..."})
            clf = _tree_instance(m, params)
            clf.fit(X_tr, y_tr)
            probs = clf.predict_proba(X_te_in).ravel()
            preds = clf.predict(X_te_in, threshold=eval_threshold, smooth_window=smooth_window).ravel()
            eval_dict = clf.evaluate(y_te_in, preds, y_prob=probs)
            roc_auc = float(eval_dict.get("ROC-AUC", 0.5))
            if clf.feature_importances_ is not None:
                native_importance = [
                    {"feature": fn, "importance": float(val)}
                    for fn, val in sorted(zip(ml_pipe.feature_names, clf.feature_importances_), key=lambda item: item[1], reverse=True)
                ]
            resolved_extra = {
                "tree_n_estimators": clf.n_estimators,
                "tree_max_depth": clf.max_depth,
                "tree_lr": clf.learning_rate,
                "tree_subsample": clf.subsample,
                "tree_colsample": clf.colsample_bytree,
                "tree_patience": clf.patience,
                "lgb_num_leaves": clf.num_leaves,
                "rf_min_samples_leaf": clf.min_samples_leaf,
                "random_state": clf.random_state,
            }

    ml_diagnostics = None
    def _fmt_split_ts(ts: Any) -> str:
        return _sanitize_value(ts)

    if compute_diagnostics:
        cm = eval_dict["Confusion Matrix"]
        feature_corr = compute_feature_correlation(train_df, ml_pipe.feature_names)
        split_diag = dict(getattr(ml_pipe, "split_diagnostics", {}) or {})
        eff_fs = getattr(ml_pipe, "effective_feature_set", feature_set)
        fb_reason = getattr(ml_pipe, "feature_fallback_reason", None)
        quant_m = compute_quant_ml_metrics(
            y_te_in,
            preds,
            probs,
            test_df["forward_return"].values if "forward_return" in test_df.columns else None,
            horizon=int(getattr(ml_pipe, "_last_horizon", 5)),
            lookback_mode=str(getattr(ml_pipe, "lookback_mode", "bar_native")),
        )
        perm_imp = compute_permutation_importance(clf, X_te_in, y_te_in, ml_pipe.feature_names, n_repeats=5, seed=42)
        ml_diagnostics = {
            "model_type": m,
            "model_label": MODEL_LABELS.get(m, m.upper()),
            "feature_set": eff_fs,
            "requested_feature_set": getattr(ml_pipe, "requested_feature_set", feature_set),
            "effective_feature_set": eff_fs,
            "feature_fallback_reason": fb_reason,
            "feature_schema_version": FEATURE_SCHEMA_VERSION,
            "transform_version": ml_pipe.transform_version,
            "interval": ml_pipe.interval,
            **prediction_horizon_details(ml_pipe.lookback_mode, ml_pipe.prediction_horizon_bars, ml_pipe.interval),
            "split_policy": getattr(ml_pipe, "split_policy", "purged_v2"),
            "lookback_mode": getattr(ml_pipe, "lookback_mode", "bar_native"),
            "prediction_horizon_bars": int(getattr(ml_pipe, "_last_horizon", 5)),
            "fundamental_lag_days": int(getattr(ml_pipe, "fundamental_lag_days", 45)),
            "include_missing_flags": bool(getattr(ml_pipe, "include_missing_flags", False)),
            "non_equity_fallback": str(getattr(ml_pipe, "non_equity_fallback", "macro")),
            "feature_count": len(ml_pipe.feature_names),
            "feature_names": list(ml_pipe.feature_names),
            "purge_summary": split_diag,
            "missingness_diagnostics": getattr(ml_pipe, "missingness_diagnostics", {}),
            "pit_disclosures": list(getattr(ml_pipe, "pit_disclosures", [])),
            "device": str(getattr(clf, "device", "cpu (numpy)")),
            **({"epochs_completed": epochs_completed} if epochs_completed is not None else {}),
            "split": {
                "train_days": int(len(train_df)),
                "train_start": _fmt_split_ts(train_df.index.min()),
                "train_end": _fmt_split_ts(train_df.index.max()),
                "val_days": int(len(val_df)) if val_df is not None else 0,
                "val_start": _fmt_split_ts(val_df.index.min()) if val_df is not None else None,
                "val_end": _fmt_split_ts(val_df.index.max()) if val_df is not None else None,
                "tune_days": int(len(tune_df)) if tune_df is not None else 0,
                "tune_start": _fmt_split_ts(tune_df.index.min()) if tune_df is not None else None,
                "tune_end": _fmt_split_ts(tune_df.index.max()) if tune_df is not None else None,
                "purge_gap": int(split_diag.get("total_purged_rows", 5 if tune_df is not None else 0)),
                "split_policy": getattr(ml_pipe, "split_policy", "purged_v2"),
                "test_days": int(len(test_df)),
                "test_start": _fmt_split_ts(test_df.index.min()),
                "test_end": _fmt_split_ts(test_df.index.max()),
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
            "native_importance": native_importance,
            "ensemble_summary": ensemble_summary,
            "feature_correlation": feature_corr,
            "quant_metrics": quant_m,
            "permutation_importance": perm_imp,
            "hpo": hpo_info,
            "cross_validation": None,
        }

    resolved_ml_params = {
        "model_type": m,
        "feature_set": getattr(ml_pipe, "requested_feature_set", feature_set),
        "effective_feature_set": getattr(ml_pipe, "effective_feature_set", feature_set),
        "split_policy": getattr(ml_pipe, "split_policy", "purged_v2"),
        "lookback_mode": getattr(ml_pipe, "lookback_mode", "bar_native"),
        "prediction_horizon_bars": int(getattr(ml_pipe, "_last_horizon", 5)),
        "fundamental_lag_days": int(getattr(ml_pipe, "fundamental_lag_days", 45)),
        "include_missing_flags": bool(getattr(ml_pipe, "include_missing_flags", False)),
        "non_equity_fallback": str(getattr(ml_pipe, "non_equity_fallback", "macro")),
        "smooth_window": smooth_window,
        "train_ratio": 0.55 if run_hpo else train_ratio,
        **({"val_ratio": 0.12 if run_hpo else val_ratio} if (uses_val or run_hpo) else {}),
        **resolved_extra,
        "enable_hpo": run_hpo,
    }
    if strategy_id == "PureMLStrategy":
        resolved_ml_params["entry_threshold"] = float(params.get("entry_threshold", 0.45))
        resolved_ml_params["exit_threshold"] = float(params.get("exit_threshold", 0.35))
    else:
        resolved_ml_params["base_strategy"] = str(params.get("base_strategy", "MACrossover"))
        resolved_ml_params["threshold"] = float(params.get("threshold", 0.22))

    return {
        "probs": probs,
        "preds": preds,
        "test_df": test_df,
        "ml_diagnostics": ml_diagnostics,
        "cv_params": cv_params,
        "resolved_ml_params": resolved_ml_params,
        "model": clf,
    }


def _run_walk_forward_cv(
    *,
    ml_pipe: Pipeline,
    full_df: pd.DataFrame,
    ticker: str,
    strategy_id: str,
    model_type: str,
    params: dict[str, Any],
    cv_mode: str,
    cv_folds: int,
    cv_purge_gap: int,
    raw_cv_purge_gap: int | None = None,
    threshold: float,
    smooth_window: int,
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
    enable_hpo: bool = False,
    progress_cb: ProgressCallback | None = None,
    cancel_event: threading.Event | None = None,
) -> dict[str, Any]:
    """Evaluates ML (Hybrid or Pure) performance chronologically across walk-forward folds."""
    policy = str(getattr(ml_pipe, "split_policy", "purged_v2"))
    uses_val = (model_type in VAL_SPLIT_MODELS) or (
        enable_hpo and policy != "legacy_v1" and model_type in HPO_CAPABLE_MODELS
    )
    folds = ml_pipe.generate_walk_forward_splits(
        n_folds=cv_folds,
        mode=cv_mode,
        min_train_ratio=0.45,
        purge_gap=cv_purge_gap,
        val_ratio=0.15 if uses_val else 0.0,
    )

    fold_rows: list[dict[str, Any]] = []
    for idx, fold in enumerate(folds, start=1):
        _check_cancel(cancel_event)
        _emit(progress_cb, {
            "stage": "cv",
            "percent": min(86, 76 + int(10 * (idx / len(folds)))),
            "message": f"Walk-Forward CV Fold {idx}/{len(folds)} ({cv_mode})...",
        })

        f_train_df = fold["train_df"]
        f_test_df = fold["test_df"]
        run_fold_hpo = bool(enable_hpo and policy != "legacy_v1" and model_type in HPO_CAPABLE_MODELS)
        hpo_applied = False
        hpo_fb_reason: str | None = None
        try:
            fold_res = _fit_predict_fold_ml(
                ml_pipe=ml_pipe,
                model_type=model_type,
                params=params,
                threshold=threshold,
                smooth_window=smooth_window,
                X_tr=fold["X_train"],
                y_tr=fold["y_train"],
                X_val=fold["X_val"],
                y_val=fold["y_val"],
                X_te=fold["X_test"],
                y_te=fold["y_test"],
                f_train_df=f_train_df,
                f_test_df=f_test_df,
                enable_hpo=run_fold_hpo,
                cancel_event=cancel_event,
                prior_val_context=fold.get("prior_val_context"),
                prior_test_context=fold.get("prior_test_context"),
                transform_state=fold.get("transform_state"),
                split_policy=str(fold.get("split_policy", policy)),
                horizon=int(getattr(ml_pipe, "_last_horizon", 5)),
                train_clean_positions=fold.get("train_clean_positions"),
                val_clean_positions=fold.get("val_clean_positions"),
                test_clean_positions=fold.get("test_clean_positions"),
                val_start_pos=fold.get("val_start_pos"),
                test_start_pos=fold.get("test_start_pos"),
                f_train_target_ref_ts=fold.get("train_target_ref_ts"),
            )
            hpo_applied = bool(run_fold_hpo and fold_res.get("inner_transform_state") is not None)
        except ValueError as exc:
            if not run_fold_hpo or "Insufficient rows" not in str(exc):
                raise
            hpo_fb_reason = str(exc)
            fold_res = _fit_predict_fold_ml(
                ml_pipe=ml_pipe,
                model_type=model_type,
                params=params,
                threshold=threshold,
                smooth_window=smooth_window,
                X_tr=fold["X_train"],
                y_tr=fold["y_train"],
                X_val=fold["X_val"],
                y_val=fold["y_val"],
                X_te=fold["X_test"],
                y_te=fold["y_test"],
                f_train_df=f_train_df,
                f_test_df=f_test_df,
                enable_hpo=False,
                cancel_event=cancel_event,
                prior_val_context=fold.get("prior_val_context"),
                prior_test_context=fold.get("prior_test_context"),
                transform_state=fold.get("transform_state"),
                split_policy=str(fold.get("split_policy", policy)),
                horizon=int(getattr(ml_pipe, "_last_horizon", 5)),
                train_clean_positions=fold.get("train_clean_positions"),
                val_clean_positions=fold.get("val_clean_positions"),
                test_clean_positions=fold.get("test_clean_positions"),
                val_start_pos=fold.get("val_start_pos"),
                test_start_pos=fold.get("test_start_pos"),
                f_train_target_ref_ts=fold.get("train_target_ref_ts"),
            )

        strat, _ = _build_ml_strategy(
            strategy_id,
            f_test_df,
            full_df,
            ticker,
            params,
            fold_res["oos_probs"],
            fold_res["oos_preds"],
        )
        f_bt = Backtest(
            f_test_df.copy(),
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
        f_bt.run()
        f_metrics = f_bt.cal_metrics()
        f_trades = f_bt.get_trades_dataframe()
        eval_d = fold_res["eval_oos"]
        fold_eff_purge = int(
            max(
                cv_purge_gap,
                int(fold.get("purged_val_to_test", 0) or 0),
                int(fold.get("purged_train_to_val", 0) or 0),
            )
        )

        selected_state = fold_res.get("inner_transform_state") or fold["transform_state"]
        fitted_summary = _summarize_fitted_transform(selected_state)
        fold_rows.append({
            "fold": idx,
            "train_days": int(len(f_train_df) + (len(fold["val_df"]) if fold["val_df"] is not None else 0)),
            "train_start": _sanitize_value(f_train_df.index.min()),
            "train_end": _sanitize_value(
                fold["val_df"].index.max() if fold["val_df"] is not None else f_train_df.index.max()
            ),
            "purge_gap": fold_eff_purge,
            "test_days": int(len(f_test_df)),
            "test_start": _sanitize_value(f_test_df.index.min()),
            "test_end": _sanitize_value(f_test_df.index.max()),
            "best_params": fold_res["best_fold_params"],
            "requested_feature_set": selected_state["requested_feature_set"],
            "effective_feature_set": selected_state["effective_feature_set"],
            "feature_fallback_reason": selected_state.get("feature_fallback_reason"),
            "fundamental_eligibility": selected_state.get("fundamental_eligibility"),
            "fitted_transforms_summary": fitted_summary,
            **({"hpo_applied": hpo_applied} if enable_hpo else {}),
            **({"hpo_fallback_reason": hpo_fb_reason} if hpo_fb_reason is not None else {}),
            "accuracy": float(eval_d["Accuracy"]),
            "baseline_accuracy": float(eval_d["Baseline (Always Bullish)"]),
            "f1_score": float(eval_d["F1-Score"]),
            "roc_auc": float(fold_res["roc_auc"]),
            "total_return": float(f_metrics["Total returns"]),
            "benchmark_return": float(f_metrics["Baseline score (buy-hold)"]),
            "sharpe_ratio": float(f_metrics["Sharpe Ratio"]),
            "max_drawdown": float(f_metrics["Max drawdown"]),
            "win_rate": float(f_metrics["Win rate"]),
            "total_trades": int(len(f_trades)),
            **({"pending_unfilled_final_signal": f_bt.pending_unfilled_final_signal} if execution_mode == "next_bar_open" else {}),
        })

    def _agg(key: str) -> dict[str, float]:
        vals = [r[key] for r in fold_rows]
        return {"mean": float(np.mean(vals)), "std": float(np.std(vals))}

    eff_top_purge = int(max([cv_purge_gap] + [r["purge_gap"] for r in fold_rows]))
    return {
        "mode": cv_mode,
        "execution_mode": execution_mode,
        "fractional_qty_allowed": fractional_qty_allowed,
        "qty_step": qty_step,
        "min_order_notional": min_order_notional,
        "fallback_half_spread_bps": fallback_half_spread_bps,
        "n_folds": len(fold_rows),
        "purge_gap": eff_top_purge,
        "min_purge_gap": int(cv_purge_gap),
        "requested_purge_gap": int(cv_purge_gap if raw_cv_purge_gap is None else raw_cv_purge_gap),
        "folds": fold_rows,
        "summary": {
            "accuracy": _agg("accuracy"),
            "baseline_accuracy": _agg("baseline_accuracy"),
            "f1_score": _agg("f1_score"),
            "roc_auc": _agg("roc_auc"),
            "total_return": _agg("total_return"),
            "sharpe_ratio": _agg("sharpe_ratio"),
            "max_drawdown": _agg("max_drawdown"),
        },
    }


def _validate_technical_params(
    strategy_name: str,
    params: dict[str, Any],
    *,
    swept: frozenset[str] = frozenset(),
    check_ordering: bool = True,
    only_present: bool = False,
) -> None:
    if strategy_name == "MACrossover":
        short_w: int | None = None
        long_w: int | None = None
        if ("short_window" in params) or (not only_present and "short_window" not in swept):
            short_w = _strict_param_int(params["short_window"] if "short_window" in params else 20, "short_window")
            if short_w < 1:
                raise ValueError("Moving average windows must be positive integers.")
        if ("long_window" in params) or (not only_present and "long_window" not in swept):
            long_w = _strict_param_int(params["long_window"] if "long_window" in params else 50, "long_window")
            if long_w < 2:
                raise ValueError("Moving average windows must be positive integers.")
        if check_ordering and "short_window" not in swept and "long_window" not in swept and short_w is not None and long_w is not None:
            if short_w >= long_w:
                raise ValueError(
                    f"Short SMA window ({short_w}) must be strictly smaller than Long SMA window ({long_w})."
                )
    elif strategy_name == "RSIMeanReversion":
        oversold: float | None = None
        overbought: float | None = None
        if ("time_window" in params) or (not only_present and "time_window" not in swept):
            win = _strict_param_int(params["time_window"] if "time_window" in params else 14, "time_window")
            if win < 2:
                raise ValueError("RSI lookback window must be at least 2 days.")
        if ("oversold" in params) or (not only_present and "oversold" not in swept):
            oversold = _strict_param_float(params["oversold"] if "oversold" in params else 30, "oversold")
            if not (0.0 < oversold < 100.0):
                raise ValueError(f"RSI oversold threshold must satisfy 0 < oversold ({oversold}) < 100.")
        if ("overbought" in params) or (not only_present and "overbought" not in swept):
            overbought = _strict_param_float(params["overbought"] if "overbought" in params else 70, "overbought")
            if not (0.0 < overbought < 100.0):
                raise ValueError(f"RSI overbought threshold must satisfy 0 < overbought ({overbought}) < 100.")
        if check_ordering and "oversold" not in swept and "overbought" not in swept and oversold is not None and overbought is not None:
            if not (oversold < overbought):
                raise ValueError(
                    f"RSI thresholds must satisfy 0 < oversold ({oversold}) < overbought ({overbought}) < 100."
                )


def run_backtest(
    config: dict[str, Any],
    progress_cb: ProgressCallback | None = None,
    cancel_event: threading.Event | None = None,
    *,
    cache: MarketDataCache | None = None,
) -> BacktestResult:
    """
    Main decoupled entrypoint from UI/API config dict -> structured BacktestResult.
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
    raw_params = config.get("params")
    if raw_params is not None and not isinstance(raw_params, dict):
        raise ValueError(f"Strategy params must be a JSON object (got {type(raw_params).__name__}).")
    params = dict(raw_params or {})

    interval = str(config.get("interval") or "1D")
    canon_interval = normalize_supported_interval(interval)
    adjustment = str(config.get("adjustment") or "dividends")
    session_type = str(config.get("session_type") or "regular")
    canon_sess = normalize_phase2_session(session_type)
    execution_mode = str(config.get("execution_mode", "same_bar_close_legacy"))
    fractional_qty_allowed = bool(config.get("fractional_qty_allowed", False))
    qty_step = float(config.get("qty_step", 1.0))
    min_order_notional = float(config.get("min_order_notional", 0.0))
    fallback_half_spread_bps = float(config.get("fallback_half_spread_bps", 0.0))
    drop_incomplete_last_bar = bool(config.get("drop_incomplete_last_bar", True))
    allow_partial_history = bool(config.get("allow_partial_history", False))

    if starting_capital <= 0:
        raise ValueError("Starting capital must be greater than $0.")
    if commission_pct < 0 or slippage_bps < 0:
        raise ValueError("Commission and slippage cannot be negative.")
    if strategy_id not in {"MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"}:
        raise ValueError(f"Unsupported strategy '{strategy_id}'.")

    # Unified strict validation & conflict rejection BEFORE any manifest read / cache / provider access!
    validate_strategy_params(strategy_id, params, kind="backtest")
    phase4_opts = resolve_and_validate_phase4_options(config, params)
    pin_info = _resolve_input_manifest_pins(config=config, phase4_opts=phase4_opts, cache=cache)
    dataset_id = pin_info["dataset_id"]
    canon_interval = pin_info["interval"]
    adjustment = pin_info["adjustment"]
    canon_sess = pin_info["session_type"]
    start_date = pin_info["start_date"]
    end_date = pin_info["end_date"]
    phase4_opts["fundamental_lag_days"] = pin_info["fundamental_lag_days"]
    params = sync_phase4_options_into_config(config, phase4_opts)["params"]
    input_manifest_id = phase4_opts["input_manifest_id"]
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
        drop_incomplete_last_bar=drop_incomplete_last_bar,
        allow_partial_history=allow_partial_history,
        force_refresh=force_refresh,
        cache_only=cache_only,
        snapshot_sha256=snapshot_sha256,
        replay_manifest_id=replay_manifest_id,
        expected_dataset_version=expected_dataset_version,
        cache=cache,
    )
    _check_cancel(cancel_event)

    calendar_id = data_provenance.get("calendar_id") or ("XNYS" if data_provenance.get("provider", "").startswith("legacy") else "XNYS")
    cal = _safe_calendar(calendar_id)
    ann_factor, ann_basis = get_annualization_factor(calendar_id, canon_interval, canon_sess)

    # Slice date/instant range while keeping full_df for leak-free indicator warmup (UTC-safe inclusive!)
    window_df = _slice_window_df(
        full_df,
        start_date,
        end_date,
        calendar=cal,
        interval=canon_interval,
        session_type=canon_sess,
    )

    if len(window_df) < 10:
        raise ValueError(
            f"Selected window contains only {len(window_df)} bars; select a wider range."
        )

    commission_frac = commission_pct / 100.0
    slippage_frac = slippage_bps / 10_000.0

    ml_diagnostics: dict[str, Any] | None = None
    ml_prob_series: pd.Series | None = None
    ml_pred_series: pd.Series | None = None
    resolved_params: dict[str, Any] = {}

    if strategy_id in {"MACrossover", "RSIMeanReversion"}:
        _validate_technical_params(strategy_id, params)
        _emit(progress_cb, {"stage": "signals", "percent": 40, "message": f"Computing {strategy_id} signals..."})
        strat, resolved_params = _build_base_strategy(strategy_id, window_df, full_df, ticker, params)
        sim_df = window_df.copy()

    else:
        _validate_ml_strategy_params(strategy_id, params)
        model_type = str(params.get("model_type", "xgboost" if strategy_id == "PureMLStrategy" else "logistic_regression")).lower()
        default_feat = "basic" if model_type == "logistic_regression" else "extended"
        feature_set = phase4_opts["feature_set"] or default_feat
        params["feature_set"] = feature_set
        eval_threshold = float(params.get("entry_threshold", 0.45)) if strategy_id == "PureMLStrategy" else float(params.get("threshold", 0.22))
        smooth_window = int(params.get("smooth_window", 3))

        uses_val = model_type in VAL_SPLIT_MODELS
        enable_cv = bool(params.get("enable_cv", False))
        horizon_bars = int(phase4_opts["prediction_horizon_bars"])

        enable_hpo = bool(params.get("enable_hpo", False)) and (model_type in HPO_CAPABLE_MODELS)
        hpo_budget = str(params.get("hpo_budget", "quick")).lower()
        hpo_metric = str(params.get("hpo_metric", "roc_auc")).lower()

        effective_ml = resolve_effective_ml_params(strategy_id, params)
        train_ratio = effective_ml["train_ratio"]
        val_ratio = effective_ml.get("val_ratio", 0.15)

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
            drop_incomplete_last_bar=drop_incomplete_last_bar,
            defer_manifest_write=True,
        )

        _emit(progress_cb, {"stage": "features", "percent": 18, "message": f"Engineering {feature_set} regime features..."})
        horizon_bars = int(phase4_cfg["prediction_horizon_bars"])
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

        min_rows = 120 if enable_hpo else (80 if uses_val else 50)
        if len(clean_df) < min_rows:
            raise ValueError(
                f"After indicator warmup ({phase4_cfg['lookback_mode']}) and "
                f"{prediction_horizon_details(phase4_cfg['lookback_mode'], horizon_bars, canon_interval)['prediction_horizon_description']} "
                f"target trimming, only {len(clean_df)} rows remain "
                f"(minimum {min_rows} required for this configuration). Widen your date range."
            )

        split_res = _fit_regime_model_split(
            ml_pipe=ml_pipe,
            strategy_id=strategy_id,
            model_type=model_type,
            feature_set=feature_set,
            params=params,
            eval_threshold=eval_threshold,
            smooth_window=smooth_window,
            train_ratio=train_ratio,
            val_ratio=val_ratio,
            enable_hpo=enable_hpo,
            hpo_budget=hpo_budget,
            hpo_metric=hpo_metric,
            progress_cb=progress_cb,
            cancel_event=cancel_event,
            compute_diagnostics=True,
        )

        probs = split_res["probs"]
        preds = split_res["preds"]
        test_df = split_res["test_df"]
        ml_diagnostics = split_res["ml_diagnostics"]
        fitted_state = ml_pipe.fitted_transform_state or {}

        resolved_params = dict(split_res["resolved_ml_params"])
        resolved_params["enable_cv"] = enable_cv

        if enable_cv and ml_diagnostics is not None:
            cv_mode = str(params.get("cv_mode", "expanding")).lower()
            cv_folds = int(params.get("cv_folds", 4))
            raw_cv_purge = int(params.get("cv_purge_gap", 5))
            cv_purge_gap = raw_cv_purge if phase4_opts["split_policy"] == "legacy_v1" else max(raw_cv_purge, horizon_bars)

            is_legacy_pol = phase4_opts["split_policy"] == "legacy_v1"
            ml_diagnostics["cross_validation"] = _run_walk_forward_cv(
                ml_pipe=ml_pipe,
                full_df=full_df,
                ticker=ticker,
                strategy_id=strategy_id,
                model_type=model_type,
                params=split_res["cv_params"] if is_legacy_pol else dict(params),
                cv_mode=cv_mode,
                cv_folds=cv_folds,
                cv_purge_gap=cv_purge_gap,
                raw_cv_purge_gap=raw_cv_purge,
                threshold=eval_threshold,
                smooth_window=smooth_window,
                starting_capital=starting_capital,
                commission_frac=commission_frac,
                slippage_frac=slippage_frac,
                annualization_factor=ann_factor,
                annualization_basis=ann_basis,
                execution_mode=execution_mode,
                fractional_qty_allowed=fractional_qty_allowed,
                qty_step=qty_step,
                min_order_notional=min_order_notional,
                fallback_half_spread_bps=fallback_half_spread_bps,
                enable_hpo=False if is_legacy_pol else enable_hpo,
                progress_cb=progress_cb,
                cancel_event=cancel_event,
            )
            resolved_params.update({
                "cv_mode": cv_mode,
                "cv_folds": cv_folds,
                "cv_purge_gap": ml_diagnostics["cross_validation"]["purge_gap"],
                "cv_min_purge_gap": int(cv_purge_gap),
                "cv_requested_purge_gap": int(raw_cv_purge),
            })

        _record_phase4_fitted_transforms(
            data_provenance, input_meta, [fitted_state], cache=cache, ml_pipe=ml_pipe,
            cross_validation=(ml_diagnostics or {}).get("cross_validation"),
        )
        if ml_diagnostics is not None:
            ml_diagnostics["input_manifest_id"] = input_meta.get("input_manifest_id")
            ml_diagnostics["fundamentals_snapshot_sha256"] = input_meta.get("fundamentals_snapshot_sha256")
            ml_diagnostics["calendar_snapshot_sha256"] = input_meta.get("calendar_snapshot_sha256")
            if input_meta.get("warnings"):
                ml_diagnostics.setdefault("input_warnings", []).extend(input_meta["warnings"])

        strat, strat_resolved = _build_ml_strategy(strategy_id, test_df, full_df, ticker, params, probs, preds)
        resolved_params.update(strat_resolved)

        ml_prob_series = pd.Series(probs, index=test_df.index)
        ml_pred_series = pd.Series(preds, index=test_df.index)
        sim_df = test_df.copy()

    _emit(progress_cb, {"stage": "simulating", "percent": 88, "message": "Simulating historical trades & computing metrics..."})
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

    raw_metrics = bt.cal_metrics()
    trades_df = bt.get_trades_dataframe()
    equity_df = bt.get_equity_dataframe()
    regime_breakdown = compute_regime_breakdown(
        full_df,
        equity_df,
        annualization_factor=ann_factor,
        annualization_basis=ann_basis,
        interval=canon_interval,
        calendar=cal,
        execution_mode=execution_mode,
    )

    # Attach indicator columns for the Price & Trade Signals chart
    indicator_src = strat.base_strategy.data if hasattr(strat, "base_strategy") else strat.data
    if "short_average_close" in indicator_src.columns:
        equity_df["short_ma"] = indicator_src["short_average_close"].reindex(equity_df.index)
    if "long_average_close" in indicator_src.columns:
        equity_df["long_ma"] = indicator_src["long_average_close"].reindex(equity_df.index)
    rsi_cols = [c for c in indicator_src.columns if str(c).startswith("RSI_")]
    if rsi_cols:
        equity_df["rsi"] = indicator_src[rsi_cols[0]].reindex(equity_df.index)
    if strategy_id == "PureMLStrategy" and "ml_prob_smooth" in strat.data.columns:
        equity_df["ml_prob"] = strat.data["ml_prob_smooth"].reindex(equity_df.index)
        equity_df["ml_pred"] = strat.data["signal"].reindex(equity_df.index)
    else:
        if ml_prob_series is not None:
            equity_df["ml_prob"] = ml_prob_series.reindex(equity_df.index)
        if ml_pred_series is not None:
            equity_df["ml_pred"] = ml_pred_series.reindex(equity_df.index)

    # Benchmark Sharpe & Max Drawdown (annualized via nominal bar frequency)
    bench_rets = equity_df["benchmark_equity"].pct_change().dropna()
    bench_sharpe = float(np.sqrt(ann_factor) * (bench_rets.mean() / bench_rets.std())) if bench_rets.std() > 0 else 0.0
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
        "annualized_return": raw_metrics.get("Annualized return"),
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

    req_s_fmt = format_series_timestamp(window_df.index.min(), interval=canon_interval, calendar=cal)
    req_e_fmt = format_series_timestamp(window_df.index.max(), interval=canon_interval, calendar=cal)
    eff_s_fmt = format_series_timestamp(equity_df.index.min(), interval=canon_interval, calendar=cal)
    eff_e_fmt = format_series_timestamp(equity_df.index.max(), interval=canon_interval, calendar=cal)

    runtime_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    metadata = {
        "dataset_id": dataset_id,
        "ticker": ticker,
        "strategy": strategy_id,
        "strategy_label": next(
            (s["name"] for s in get_strategy_schemas() if s["id"] == strategy_id),
            strategy_id,
        ),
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
        "pending_unfilled_final_signal": bt.pending_unfilled_final_signal,
        "requested_start_date": req_s_fmt["date"],
        "requested_end_date": req_e_fmt["date"],
        "effective_start_date": eff_s_fmt["date"],
        "effective_end_date": eff_e_fmt["date"],
        "simulated_days": int(len(equity_df)),
        "simulated_bars": int(len(equity_df)),
        "unit_label": "bars" if is_intraday_interval(canon_interval) else ("weeks" if canon_interval == "1W" else "days"),
        "starting_capital": starting_capital,
        "commission_pct": commission_pct,
        "slippage_bps": slippage_bps,
        "params": resolved_params,
        "runtime_ms": runtime_ms,
        "data_provenance": data_provenance,
        **(prediction_horizon_details(ml_pipe.lookback_mode, ml_pipe.prediction_horizon_bars, ml_pipe.interval) if ml_diagnostics is not None else {}),
    }

    _emit(progress_cb, {"stage": "complete", "percent": 100, "message": f"Completed in {runtime_ms:.0f} ms"})
    return BacktestResult(
        metrics=metrics,
        equity_curve=equity_df,
        trades=trades_df,
        metadata=metadata,
        ml_diagnostics=ml_diagnostics,
        regime_breakdown=regime_breakdown,
    )
