from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
import threading
from typing import TYPE_CHECKING, Any

import pandas as pd

if TYPE_CHECKING:
    from tv_cache import CacheResult, DataProvenance, MarketDataCache

from tv_provider import (
    ProviderConfig,
    TradingViewProvider,
    UnsupportedIntervalError,
    normalize_adjustment,
    normalize_session,
)
from tv_symbols import (
    InvalidSymbolError,
    SymbolResolver,
    validate_symbol_input,
)

THIS_DIR = Path(__file__).resolve().parent
REPO_ROOT = THIS_DIR.parent
DATA_DIR = REPO_ROOT / "data"
LEGACY_SPY_PATH = THIS_DIR / "SPY_5_years"

LEGACY_SPY_ID = "LEGACY:SPY_5Y"
LEGACY_CSV_PREFIX = "LEGACY_CSV:"

DAILY_INTERVAL_ALIASES: frozenset[str] = frozenset({"1d", "1D", "d", "D", "daily", "day"})
BLACKLISTED_INTERVAL_ALIASES: frozenset[str] = frozenset({"3h", "3H", "180", "180m"})
SUPPORTED_INTERVAL_MAP: dict[str, str] = {
    "1m": "1m", "1min": "1m", "1": "1m",
    "5m": "5m", "5min": "5m", "5": "5m",
    "15m": "15m", "15min": "15m", "15": "15m",
    "1h": "1h", "60m": "1h", "60": "1h", "1hr": "1h", "hourly": "1h",
    "4h": "4h", "240m": "4h", "240": "4h", "4hr": "4h",
    "1d": "1D", "1D": "1D", "d": "1D", "D": "1D", "daily": "1D", "day": "1D",
    "1w": "1W", "1W": "1W", "w": "1W", "W": "1W", "1wk": "1W", "weekly": "1W", "week": "1W",
}

PROTECTED_LEGACY_FILENAMES: tuple[str, ...] = (
    "Trading Strategies Backtesting System/SPY_5_years",
    "data/SPY.csv",
    "data/AAPL.csv",
    "data/AMZN.csv",
    "data/NVDA.csv",
    "data/GOOGL.csv",
    "data/TSLA.csv",
)
_PROTECTED_RESOLVED: frozenset[Path] = frozenset(
    (REPO_ROOT / rel).resolve() for rel in PROTECTED_LEGACY_FILENAMES
)

_SHARED_LOCK = threading.Lock()
_SHARED_RESOLVERS: dict[str, SymbolResolver] = {}
_SHARED_PROVIDERS: dict[str, TradingViewProvider] = {}
_SHARED_CACHES: dict[str, MarketDataCache] = {}


def get_default_cache_root() -> Path:
    """Returns the injectable TradingView Parquet cache root (zero filesystem writes)."""
    env_root = os.environ.get("QUANT_TV_CACHE_ROOT", "").strip()
    if env_root:
        return Path(env_root).expanduser().resolve()
    return (REPO_ROOT / "data" / "tv_cache").resolve()


def normalize_daily_interval(raw: str | None) -> str:
    """Normalizes approved Phase 2 daily interval aliases to canonical ``'1D'`` (kept daily-only for compatibility)."""
    if raw is None:
        return "1D"
    s = str(raw).strip()
    if not s:
        return "1D"
    if s in BLACKLISTED_INTERVAL_ALIASES or s.lower() in {"3h", "180m"}:
        raise UnsupportedIntervalError(
            f"Interval {raw!r} is blacklisted due to upstream Interval.ThreeHours -> TwoHours mapping bug."
        )
    if s in DAILY_INTERVAL_ALIASES or s.lower() in DAILY_INTERVAL_ALIASES:
        return "1D"
    raise UnsupportedIntervalError(
        f"Interval {raw!r} is not supported in Phase 2 (daily-only). Approved daily aliases: 1d, 1D, D, daily, day."
    )


def normalize_supported_interval(raw: str | None) -> str:
    """Normalizes all Phase 3 supported intervals (``1m``, ``5m``, ``15m``, ``1h``, ``4h``, ``1D``, ``1W``).

    Continues rejecting blacklisted ``3h`` / ``180m`` intervals with ``UnsupportedIntervalError``.
    """
    if raw is None:
        return "1D"
    s = str(raw).strip()
    if not s:
        return "1D"
    if s in BLACKLISTED_INTERVAL_ALIASES or s.lower() in {"3h", "180m", "180"}:
        raise UnsupportedIntervalError(
            f"Interval {raw!r} is blacklisted due to upstream Interval.ThreeHours -> TwoHours mapping bug."
        )
    canon = SUPPORTED_INTERVAL_MAP.get(s) or SUPPORTED_INTERVAL_MAP.get(s.lower())
    if canon is not None:
        return canon
    raise UnsupportedIntervalError(
        f"Interval {raw!r} is not supported. Allowed intervals: 1m, 5m, 15m, 1h, 4h, 1D, 1W."
    )


def normalize_phase2_adjustment(raw: str | None) -> str:
    """Maps public adjustment aliases ('dividends', 'splits', 'unadjusted'/'none') to tv_provider canon."""
    return normalize_adjustment(raw)


def normalize_phase2_session(raw: str | None) -> str:
    """Maps public session aliases ('regular', 'extended', 'pre_market'/'premarket', 'post_market'/'postmarket')."""
    if raw is None:
        return "regular"
    cleaned = str(raw).strip().lower().replace("_", "")
    return normalize_session(cleaned)


def public_adjustment_label(canon_adj: str | None) -> str:
    """Converts internal tv_provider 'none' back to public 'unadjusted' label for UI/provenance display."""
    if canon_adj is None:
        return "dividends"
    return "unadjusted" if canon_adj == "none" else str(canon_adj)


def assert_safe_export_path(path: Path | str, *, allowed_root: Path | None = None) -> Path:
    """Prevents accidental overwrite of protected legacy CSVs and optional directory escape."""
    raw_p = Path(path)
    if ".." in raw_p.parts:
        raise ValueError(f"Export path must not contain '..' traversal segments: {path}")
    resolved = raw_p.resolve()
    if resolved in _PROTECTED_RESOLVED:
        raise ValueError(
            f"Refusing to overwrite protected legacy dataset: {resolved}"
        )
    if allowed_root is not None:
        root_resolved = allowed_root.resolve()
        if not resolved.is_relative_to(root_resolved):
            raise ValueError(
                f"Export path '{resolved}' escapes allowed directory '{root_resolved}'."
            )
    return resolved


def get_shared_resolver(cache_root: Path | str | None = None) -> SymbolResolver:
    root = Path(cache_root).resolve() if cache_root is not None else get_default_cache_root()
    key = str(root)
    with _SHARED_LOCK:
        inst = _SHARED_RESOLVERS.get(key)
        if inst is None:
            inst = SymbolResolver(cache_root=root)
            _SHARED_RESOLVERS[key] = inst
        return inst


def get_shared_provider(
    cache_root: Path | str | None = None,
    *,
    resolver: SymbolResolver | None = None,
) -> TradingViewProvider:
    root = Path(cache_root).resolve() if cache_root is not None else get_default_cache_root()
    key = str(root)
    with _SHARED_LOCK:
        if resolver is not None:
            return TradingViewProvider(config=ProviderConfig.from_env(), resolver=resolver)
        inst = _SHARED_PROVIDERS.get(key)
        if inst is None:
            res = _SHARED_RESOLVERS.get(key)
            if res is None:
                res = SymbolResolver(cache_root=root)
                _SHARED_RESOLVERS[key] = res
            inst = TradingViewProvider(config=ProviderConfig.from_env(), resolver=res)
            _SHARED_PROVIDERS[key] = inst
        return inst


def get_shared_cache(
    cache_root: Path | str | None = None,
    *,
    provider: TradingViewProvider | None = None,
) -> MarketDataCache:
    from tv_cache import MarketDataCache

    root = Path(cache_root).resolve() if cache_root is not None else get_default_cache_root()
    key = str(root)
    with _SHARED_LOCK:
        if provider is not None:
            return MarketDataCache(cache_root=root, provider=provider)
        inst = _SHARED_CACHES.get(key)
        if inst is None:
            prov = _SHARED_PROVIDERS.get(key)
            if prov is None:
                res = _SHARED_RESOLVERS.get(key)
                if res is None:
                    res = SymbolResolver(cache_root=root)
                    _SHARED_RESOLVERS[key] = res
                prov = TradingViewProvider(config=ProviderConfig.from_env(), resolver=res)
                _SHARED_PROVIDERS[key] = prov
            inst = MarketDataCache(cache_root=root, provider=prov)
            _SHARED_CACHES[key] = inst
        return inst


def macro_calendar_window(start: Any, end: Any) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Calendar acquisition context shared by prefetch and causal macro backtests."""
    return pd.to_datetime(start, utc=True) - pd.Timedelta(days=60), pd.to_datetime(end, utc=True) + pd.Timedelta(days=45)


def to_daily_session_df(df: pd.DataFrame, *, calendar_id: str | None = None) -> pd.DataFrame:
    """Converts a UTC-indexed OHLCV DataFrame from MarketDataCache into tz-naive logical session dates.

    Never forward-fills Volume (zero and NaN volumes are preserved verbatim).
    Uses MarketCalendar.utc_to_session_date when a calendar is known so FX_24_5 Sunday 22:00 UTC
    bars map to their Monday logical session date.
    """
    if df.empty:
        out = df.copy()
        out.index = pd.DatetimeIndex([], name="Date")
        return out

    work = df.copy()
    cal = None
    if calendar_id:
        try:
            from market_calendar import get_market_calendar

            cal = get_market_calendar(calendar_id)
        except Exception:
            cal = None

    if isinstance(work.index, pd.DatetimeIndex):
        if work.index.tz is not None:
            if cal is not None:
                session_dates = [pd.Timestamp(cal.utc_to_session_date(ts.to_pydatetime())) for ts in work.index]
                work.index = pd.DatetimeIndex(session_dates, name="Date")
            else:
                work.index = pd.DatetimeIndex(work.index.tz_convert("UTC").tz_localize(None).normalize(), name="Date")
        else:
            work.index = pd.DatetimeIndex(work.index.normalize(), name="Date")
    else:
        work.index = pd.DatetimeIndex(pd.to_datetime(work.index).normalize(), name="Date")

    # Keep only standard OHLCV columns if extra metadata columns exist
    keep = [c for c in ("Open", "High", "Low", "Close", "Volume") if c in work.columns]
    if keep:
        work = work[keep].copy()
    for col in work.columns:
        work[col] = pd.to_numeric(work[col], errors="coerce").astype("float64")

    # Sort ascending; if duplicate logical dates appear (rare DST/calendar boundary), keep last
    work = work.sort_index()
    if work.index.has_duplicates:
        work = work[~work.index.duplicated(keep="last")]
    work.index.name = "Date"
    return work


def to_interval_frame(
    df: pd.DataFrame,
    *,
    interval: str = "1D",
    calendar_id: str | None = None,
) -> pd.DataFrame:
    """Converts a UTC-indexed OHLCV DataFrame while preserving exact UTC timestamps for intraday/weekly.

    - ``interval == "1D"`` delegates to :func:`to_daily_session_df` (exact Phase 2 daily parity).
    - Intraday (``1m..4h``) and ``1W`` keep ``DatetimeIndex(tz="UTC")`` with ZERO daily collapse.
    - Never forward-fills Volume.
    """
    norm_iv = normalize_supported_interval(interval)
    if norm_iv == "1D":
        return to_daily_session_df(df, calendar_id=calendar_id)
    if df.empty:
        out = df.copy()
        out.index = pd.DatetimeIndex([], tz="UTC", name="timestamp_utc")
        return out
    work = df.copy()
    if isinstance(work.index, pd.DatetimeIndex):
        if work.index.tz is not None:
            work.index = work.index.tz_convert("UTC")
        else:
            work.index = work.index.tz_localize("UTC")
    else:
        work.index = pd.DatetimeIndex(pd.to_datetime(work.index, utc=True))
    keep = [c for c in ("Open", "High", "Low", "Close", "Volume") if c in work.columns]
    if keep:
        work = work[keep].copy()
    for col in work.columns:
        work[col] = pd.to_numeric(work[col], errors="coerce").astype("float64")
    work = work.sort_index()
    if work.index.has_duplicates:
        work = work[~work.index.duplicated(keep="last")]
    work.index.name = "timestamp_utc"
    return work


def _coerce_date_str(val: Any) -> str | None:
    if val is None or str(val).strip() == "":
        return None
    if isinstance(val, dt.date) and not isinstance(val, dt.datetime):
        return val.isoformat()
    if isinstance(val, str):
        s = val.strip()
        ts = pd.Timestamp(s)
        if pd.isna(ts):
            return None
        if "T" in s or (" " in s and ":" in s):
            if ts.tzinfo is None:
                return ts.tz_localize("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
            return ts.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
        return ts.strftime("%Y-%m-%d")
    ts = pd.Timestamp(val)
    if pd.isna(ts):
        return None
    if ts.tzinfo is not None:
        return ts.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
    if (ts.hour, ts.minute, ts.second, ts.microsecond) != (0, 0, 0, 0):
        return ts.tz_localize("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
    return ts.strftime("%Y-%m-%d")


def _normalize_ticker_list(raw: Any) -> list[str]:
    if isinstance(raw, str):
        items = [t.strip() for t in raw.replace(",", " ").split() if t.strip()]
    elif isinstance(raw, (list, tuple)):
        items = [str(t).strip() for t in raw if str(t).strip()]
    else:
        raise TypeError("Ticker must be a list or a string of tickers")
    if not items:
        raise ValueError("Ticker symbol cannot be empty.")
    validated: list[str] = []
    for item in items:
        up = item.upper()
        if up == LEGACY_SPY_ID or up.startswith(LEGACY_CSV_PREFIX):
            validated.append(up)
        else:
            validated.append(validate_symbol_input(item))
    return validated


def _ffill_prices_preserve_volume(df: pd.DataFrame) -> pd.DataFrame:
    """Forward-fills missing OHLC price gaps on legacy CSVs while NEVER forward-filling Volume."""
    work = df.copy()
    if isinstance(work.columns, pd.MultiIndex):
        price_cols = {"Open", "High", "Low", "Close", "Adj Close"}
        fill_cols = [c for c in work.columns if any(str(part) in price_cols for part in c)]
        if fill_cols:
            work[fill_cols] = work[fill_cols].ffill()
    else:
        fill_cols = [c for c in work.columns if str(c) != "Volume"]
        if fill_cols:
            work[fill_cols] = work[fill_cols].ffill()
    return work.dropna(how="all")


class DataPipeline:
    """
    Daily historical data ingestion and cleaning pipeline for QuantBacktester.
    Routes remote market-data downloads exclusively through the shared Phase 1
    TradingViewProvider + MarketDataCache stack (zero yfinance fallback).
    Preserves explicit read-only legacy CSV loading via ``fetch_data()``.
    """

    def __init__(
        self,
        start_date,
        end_date,
        intervals=None,
        ticker="SPY",
        *,
        interval=None,
        tickers=None,
        adjustment="dividends",
        session_type="regular",
        drop_incomplete_last_bar=True,
        allow_partial_history=False,
        force_refresh=False,
        cache_only=False,
        cache: MarketDataCache | None = None,
        provider: TradingViewProvider | None = None,
        cache_root: Path | str | None = None,
    ):
        self.start_date = start_date
        self.end_date = end_date

        norm_intervals = normalize_supported_interval(intervals)
        if interval is not None:
            norm_interval = normalize_supported_interval(interval)
            if intervals is not None and norm_interval != norm_intervals:
                raise ValueError(
                    f"Conflicting interval arguments: intervals={intervals!r} vs interval={interval!r}."
                )
            self.interval = norm_interval
        else:
            self.interval = norm_intervals

        if tickers is not None:
            norm_tickers_kw = _normalize_ticker_list(tickers)
            norm_ticker_pos = _normalize_ticker_list(ticker)
            if ticker != "SPY" and norm_ticker_pos != norm_tickers_kw:
                raise ValueError(
                    f"Conflicting ticker arguments: ticker={ticker!r} vs tickers={tickers!r}."
                )
            self.ticker = norm_tickers_kw
        else:
            self.ticker = _normalize_ticker_list(ticker)

        self.adjustment = normalize_phase2_adjustment(adjustment)
        self.session_type = normalize_phase2_session(session_type)
        self.drop_incomplete_last_bar = bool(drop_incomplete_last_bar)
        self.allow_partial_history = bool(allow_partial_history)
        self.force_refresh = bool(force_refresh)
        self.cache_only = bool(cache_only)
        self._cache = cache
        self._provider = provider
        self._cache_root = Path(cache_root).resolve() if cache_root is not None else None

        self.data: pd.DataFrame | None = None
        self.last_provenance: dict[str, DataProvenance] = {}
        self.last_cache_results: dict[str, CacheResult] = {}

    @property
    def intervals(self):
        return self.interval

    @intervals.setter
    def intervals(self, value):
        self.interval = normalize_supported_interval(value)

    def _get_cache(self) -> MarketDataCache:
        if self._cache is not None:
            return self._cache
        return get_shared_cache(self._cache_root, provider=self._provider)

    def download_data(self, output_path=None, save_csv=True, save_parquet=False):
        """Downloads OHLCV via shared TradingView MarketDataCache (zero yfinance fallback)."""
        cache = self._get_cache()
        start_s = _coerce_date_str(self.start_date)
        end_s = _coerce_date_str(self.end_date)

        frames: dict[str, pd.DataFrame] = {}
        self.last_provenance = {}
        self.last_cache_results = {}

        for raw_sym in self.ticker:
            if raw_sym == LEGACY_SPY_ID or raw_sym.startswith(LEGACY_CSV_PREFIX):
                raise ValueError(
                    f"Legacy dataset '{raw_sym}' cannot be downloaded via TradingView; use fetch_data() or engine.load_dataset()."
                )
            res = cache.get_ohlcv(
                raw_sym,
                interval=self.interval,
                start_date=start_s,
                end_date=end_s,
                adjustment=self.adjustment,
                session_type=self.session_type,
                drop_incomplete_last_bar=self.drop_incomplete_last_bar,
                allow_partial_history=self.allow_partial_history,
                force_refresh=self.force_refresh,
                cache_only=self.cache_only,
            )
            cal_id = res.provenance.calendar_id
            frame_df = to_interval_frame(res.df, interval=self.interval, calendar_id=cal_id)
            if frame_df.empty or "Close" not in frame_df.columns or frame_df["Close"].dropna().empty:
                raise ValueError(f"No valid Close price data returned for '{raw_sym}'.")
            canon = res.provenance.canonical_symbol
            frames[raw_sym] = frame_df
            self.last_provenance[canon] = res.provenance
            self.last_cache_results[canon] = res

        if len(frames) == 1:
            self.data = next(iter(frames.values()))
        else:
            # Preserve MultiIndex compatibility (level 0 = ticker, level 1 = OHLCV field)
            # Never forward-fill Volume across misaligned calendars/holidays.
            self.data = pd.concat(frames, axis=1).sort_index()
            self.data.index.name = "Date" if self.interval == "1D" else "timestamp_utc"

        if save_csv or save_parquet:
            base_name = "_".join(s.replace(":", "_") for s in self.ticker) + "_Market"
            target = Path(output_path) if output_path is not None else Path(base_name)
            safe_target = assert_safe_export_path(target)
            safe_target.parent.mkdir(parents=True, exist_ok=True)
            if save_csv:
                self.data.to_csv(safe_target)
            if save_parquet:
                pq_target = safe_target if safe_target.suffix.lower() == ".parquet" else safe_target.with_suffix(".parquet")
                assert_safe_export_path(pq_target)
                self.data.to_parquet(pq_target)

        return self.data

    def fetch_data(self, file_path):
        """Loads and parses explicit local legacy historical price CSV files (read-only).

        Preserves Volume verbatim without forward-filling.
        """
        sample = pd.read_csv(file_path, nrows=2)
        if hasattr(file_path, "seek"):
            file_path.seek(0)

        price_cols = {"Open", "High", "Low", "Close", "Adj Close", "Volume"}
        first_row_vals = set(str(v) for v in sample.iloc[0].values) if len(sample) > 0 else set()
        is_multi_header = (
            sample.columns[0] in ("Price", "Ticker")
            or (len(sample) > 0 and str(sample.iloc[0, 0]) in ("Price", "Ticker"))
            or bool(price_cols.intersection(first_row_vals))
        )
        if is_multi_header:
            self.data = pd.read_csv(file_path, header=[0, 1], index_col=0, parse_dates=True)
        else:
            self.data = pd.read_csv(file_path, index_col=0, parse_dates=True)

        self._normalize_columns()
        self.data = _ffill_prices_preserve_volume(self.data)
        return self.data

    def _normalize_columns(self):
        """Normalizes single-ticker MultiIndex DataFrames to standard OHLCV columns using df.xs()."""
        if isinstance(self.data.columns, pd.MultiIndex) and len(self.ticker) == 1:
            price_cols = {"Open", "High", "Low", "Close", "Adj Close", "Volume"}
            level_0 = set(self.data.columns.get_level_values(0))
            ticker_level = 1 if price_cols.intersection(level_0) else 0
            level_tickers = self.data.columns.get_level_values(ticker_level)
            target_ticker = self.ticker[0] if self.ticker[0] in level_tickers else level_tickers[0]
            self.data = self.data.xs(target_ticker, axis=1, level=ticker_level).copy()


# ── Unified Phase 4 ML/Quant Option Resolution & Validation ─────────────────

import re as _re

_PHASE4_SHA64_RE = _re.compile(r"\A[0-9a-f]{64}\Z", _re.ASCII)
PHASE4_FEATURE_SETS: frozenset[str] = frozenset({"basic", "extended", "macro", "full_quant"})
PHASE4_SPLIT_POLICIES: frozenset[str] = frozenset({"purged_v2", "legacy_v1"})
PHASE4_LOOKBACK_MODES: frozenset[str] = frozenset({"bar_native", "trading_day_scaled", "calendar_time_scaled"})
PHASE4_NON_EQUITY_FALLBACKS: frozenset[str] = frozenset({"macro", "fixed_width_imputed", "error"})
PHASE4_SWEEP_EVAL_SPLITS: frozenset[str] = frozenset({"val_tune", "test"})
_PHASE4_ML_STRATEGIES: frozenset[str] = frozenset({"MLHybridStrategy", "PureMLStrategy"})


def _p4_strict_int(val: Any, name: str, *, min_v: int, max_v: int | None = None) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"{name} must be a strict integer (got {type(val).__name__}: {val!r}).")
    if val < min_v or (max_v is not None and val > max_v):
        hi = f" and <= {max_v}" if max_v is not None else ""
        raise ValueError(f"{name} must be >= {min_v}{hi} (got {val}).")
    return val


def _p4_strict_bool(val: Any, name: str) -> bool:
    if not isinstance(val, bool):
        raise ValueError(f"{name} must be a strict boolean (got {type(val).__name__}: {val!r}).")
    return val


def _p4_strict_enum(val: Any, name: str, allowed: frozenset[str]) -> str:
    if not isinstance(val, str):
        raise ValueError(f"{name} must be a string in {sorted(allowed)} (got {type(val).__name__}: {val!r}).")
    norm = val.strip().lower()
    if norm not in allowed:
        raise ValueError(f"Unsupported {name}={val!r}. Allowed: {sorted(allowed)}.")
    return norm


def _p4_strict_sha64(val: Any, name: str) -> str:
    if not isinstance(val, str) or not _PHASE4_SHA64_RE.fullmatch(val):
        raise ValueError(f"{name} must be an exact 64-character lowercase hex SHA-256 string (got {val!r}).")
    return val


def prediction_horizon_details(mode: str, horizon: int, interval: str) -> dict[str, Any]:
    if mode == "trading_day_scaled":
        unit, seconds = "trading sessions", None
        text = f"{horizon} trading sessions (calendar duration varies)"
    elif mode == "calendar_time_scaled":
        unit, seconds = "calendar days", horizon * 86400
        text = f"{horizon} calendar days ({horizon * 24}h minimum; next observed bar)"
    else:
        unit = "bars"
        per_bar = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400}.get(interval)
        seconds = horizon * per_bar if per_bar else None
        duration = f"{seconds / 3600:g}h nominal; gaps vary" if seconds else f"{horizon} {'weeks' if interval == '1W' else 'sessions'} approximately"
        text = f"{horizon} bars ({duration})"
    return {"prediction_horizon_unit": unit, "prediction_horizon_description": text, "prediction_horizon_duration_seconds": seconds}


def resolve_and_validate_phase4_options(
    config: dict[str, Any] | None,
    params: dict[str, Any] | None = None,
    *,
    explicit_top_keys: set[str] | frozenset[str] | None = None,
    is_sweep: bool = False,
    is_wfa: bool = False,
) -> dict[str, Any]:
    """Single canonical resolver & strict validator for Phase 4 ML/quant & replay options.

    Enforces:
      - Strict types (no bool-as-int, no string/float coercion for ints, no non-bool flags).
      - Exact 64-char lowercase hex SHA-256 for snapshot/manifest pin fields.
      - Conflict rejection whenever top-level AND nested ``params`` (or aliases such as
        ``prediction_horizon_bars`` / ``target_horizon``) are both explicitly provided and differ.
      - Legitimate nested UI values are retained whenever the top-level field is omitted.
      - Pin vs ``force_refresh=True`` and ``cache_only=True`` vs ``force_refresh=True`` rejection.
      - ``split_policy='legacy_v1'`` is prohibited on new TradingView runs and permitted ONLY on
        explicit legacy datasets (``LEGACY:SPY_5Y`` / ``LEGACY_CSV:*``) or explicit pinned offline
        snapshot replays (never with ``force_refresh=True``).
      - WFA ``purge_gap >= effective prediction_horizon_bars`` for ML strategies.
    """
    cfg = dict(config or {})
    if cfg.get("params") is not None and not isinstance(cfg.get("params"), dict):
        raise ValueError(f"config.params must be a dictionary (got {type(cfg.get('params')).__name__}).")
    if params is not None and not isinstance(params, dict):
        raise ValueError(f"params must be a dictionary (got {type(params).__name__}).")
    prm = dict(params if params is not None else (cfg.get("params") or {}))

    def _top_explicit(key: str, *, allow_explicit_none: bool = False) -> bool:
        if key not in cfg:
            return False
        if cfg[key] is None:
            return allow_explicit_none and (explicit_top_keys is None or key in explicit_top_keys)
        if explicit_top_keys is not None:
            return key in explicit_top_keys
        return True

    def _prm_explicit(key: str) -> bool:
        return key in prm and prm[key] is not None

    def _resolve_field(
        key: str,
        default: Any,
        validator,
        *,
        aliases: tuple[str, ...] = (),
        allow_explicit_none: bool = False,
    ) -> tuple[Any, bool]:
        found: list[tuple[str, Any]] = []
        for slot_name, is_top, k in (
            [(f"config.{key}", True, key), (f"params.{key}", False, key)]
            + [(f"config.{a}", True, a) for a in aliases]
            + [(f"params.{a}", False, a) for a in aliases]
        ):
            if (is_top and _top_explicit(k, allow_explicit_none=allow_explicit_none)) or (not is_top and _prm_explicit(k)):
                raw = cfg[k] if is_top else prm[k]
                norm = None if (is_top and allow_explicit_none and raw is None) else validator(raw, slot_name)
                found.append((slot_name, norm))
        if not found:
            return default, False
        first_slot, first_val = found[0]
        for other_slot, other_val in found[1:]:
            if other_val != first_val:
                raise ValueError(
                    f"Conflicting explicit values for '{key}': "
                    f"{first_slot}={first_val!r} vs {other_slot}={other_val!r}."
                )
        return first_val, True

    input_manifest_id, _ = _resolve_field(
        "input_manifest_id", None, _p4_strict_sha64, allow_explicit_none=True
    )
    feature_set, _ = _resolve_field(
        "feature_set", None, lambda v, n: _p4_strict_enum(v, n, PHASE4_FEATURE_SETS)
    )
    split_policy, _ = _resolve_field(
        "split_policy", None if input_manifest_id else "purged_v2", lambda v, n: _p4_strict_enum(v, n, PHASE4_SPLIT_POLICIES)
    )
    lookback_mode, _ = _resolve_field(
        "lookback_mode", None if input_manifest_id else "bar_native", lambda v, n: _p4_strict_enum(v, n, PHASE4_LOOKBACK_MODES)
    )
    prediction_horizon_bars, _ = _resolve_field(
        "prediction_horizon_bars",
        None if input_manifest_id else 5,
        lambda v, n: _p4_strict_int(v, n, min_v=1, max_v=60),
        aliases=("target_horizon",),
    )
    lag_default = None if input_manifest_id is not None else 45
    fundamental_lag_days, _ = _resolve_field(
        "fundamental_lag_days",
        lag_default,
        lambda v, n: _p4_strict_int(v, n, min_v=0, max_v=180),
    )
    include_missing_flags, _ = _resolve_field(
        "include_missing_flags", None if input_manifest_id else False, _p4_strict_bool
    )
    non_equity_fallback, _ = _resolve_field(
        "non_equity_fallback", None if input_manifest_id else "macro", lambda v, n: _p4_strict_enum(v, n, PHASE4_NON_EQUITY_FALLBACKS)
    )
    sweep_eval_split, _ = _resolve_field(
        "sweep_eval_split", "val_tune", lambda v, n: _p4_strict_enum(v, n, PHASE4_SWEEP_EVAL_SPLITS)
    )
    snapshot_sha256, _ = _resolve_field(
        "snapshot_sha256", None, _p4_strict_sha64, allow_explicit_none=True
    )
    replay_manifest_id, _ = _resolve_field(
        "replay_manifest_id", None, _p4_strict_sha64, allow_explicit_none=True
    )
    expected_dataset_version, _ = _resolve_field(
        "expected_dataset_version", None, lambda v, n: _p4_strict_int(v, n, min_v=1), allow_explicit_none=True
    )
    cache_only, _ = _resolve_field("cache_only", False, _p4_strict_bool)
    force_refresh, _ = _resolve_field("force_refresh", False, _p4_strict_bool)

    if cache_only and force_refresh:
        raise ValueError("Cannot combine cache_only=True with force_refresh=True.")
    if (snapshot_sha256 or replay_manifest_id or input_manifest_id) and force_refresh:
        raise ValueError("Cannot combine explicit snapshot/manifest replay pin with force_refresh=True.")

    ds_raw_val = cfg.get("dataset_id")
    dataset_id_raw = str(ds_raw_val if ds_raw_val is not None else "").strip().upper()
    is_legacy_dataset = (dataset_id_raw == LEGACY_SPY_ID) or dataset_id_raw.startswith(LEGACY_CSV_PREFIX)
    is_explicit_pinned_replay = bool(input_manifest_id) or (
        bool(cache_only) and bool(snapshot_sha256) and bool(replay_manifest_id)
    )

    if split_policy == "legacy_v1":
        if force_refresh:
            raise ValueError("split_policy='legacy_v1' cannot be combined with force_refresh=True.")
        if not is_legacy_dataset and not is_explicit_pinned_replay:
            raise ValueError(
                "split_policy='legacy_v1' is prohibited on new TradingView runs; it is only allowed on "
                "explicit legacy datasets (LEGACY:SPY_5Y / LEGACY_CSV:*) or explicit pinned offline "
                "snapshot replays (input_manifest_id, or cache_only=True with snapshot_sha256 and replay_manifest_id)."
            )

    strategy_id = str(cfg.get("strategy", "MACrossover"))
    if is_wfa and strategy_id in _PHASE4_ML_STRATEGIES and "purge_gap" in cfg and cfg["purge_gap"] is not None:
        pg = _p4_strict_int(cfg["purge_gap"], "purge_gap", min_v=0, max_v=60)
        if lookback_mode is not None and prediction_horizon_bars is not None and pg < prediction_horizon_bars:
            raise ValueError(
                f"ML Walk-Forward purge_gap ({pg} bars) must be >= the configured prediction horizon "
                f"({prediction_horizon_details(lookback_mode, prediction_horizon_bars, cfg.get('interval') or '1D')['prediction_horizon_description']})."
            )

    return {
        "feature_set": feature_set,
        "split_policy": split_policy,
        "lookback_mode": lookback_mode,
        "prediction_horizon_bars": prediction_horizon_bars,
        "fundamental_lag_days": fundamental_lag_days,
        "include_missing_flags": include_missing_flags,
        "non_equity_fallback": non_equity_fallback,
        "sweep_eval_split": sweep_eval_split,
        "snapshot_sha256": snapshot_sha256,
        "replay_manifest_id": replay_manifest_id,
        "input_manifest_id": input_manifest_id,
        "expected_dataset_version": expected_dataset_version,
        "cache_only": cache_only,
        "force_refresh": force_refresh,
    }


def sync_phase4_options_into_config(
    config: dict[str, Any],
    resolved: dict[str, Any],
    *,
    is_sweep: bool = False,
) -> dict[str, Any]:
    """Returns a copy of ``config`` with canonical unified Phase 4 options synchronized top-level & params."""
    out = dict(config)
    params = dict(out.get("params") or {})
    strategy_id = str(out.get("strategy", "MACrossover"))
    is_ml = strategy_id in _PHASE4_ML_STRATEGIES

    for key in (
        "split_policy",
        "lookback_mode",
        "prediction_horizon_bars",
        "fundamental_lag_days",
        "include_missing_flags",
        "non_equity_fallback",
        "snapshot_sha256",
        "replay_manifest_id",
        "input_manifest_id",
        "expected_dataset_version",
        "cache_only",
        "force_refresh",
    ):
        out[key] = resolved[key]
    out["target_horizon"] = None
    if resolved["feature_set"] is not None:
        out["feature_set"] = resolved["feature_set"]
        params["feature_set"] = resolved["feature_set"]
    if is_sweep:
        out["sweep_eval_split"] = resolved["sweep_eval_split"]
    if "target_horizon" in params:
        params.pop("target_horizon", None)
    if is_ml:
        for key in (
            "split_policy",
            "lookback_mode",
            "prediction_horizon_bars",
            "fundamental_lag_days",
            "include_missing_flags",
            "non_equity_fallback",
        ):
            if resolved[key] is None:
                params.pop(key, None)
            else:
                params[key] = resolved[key]
    else:
        for key in (
            "split_policy",
            "lookback_mode",
            "prediction_horizon_bars",
            "fundamental_lag_days",
            "include_missing_flags",
            "non_equity_fallback",
        ):
            if key in params:
                if resolved[key] is None:
                    params.pop(key, None)
                else:
                    params[key] = resolved[key]
    for pin_key in (
        "snapshot_sha256",
        "replay_manifest_id",
        "input_manifest_id",
        "expected_dataset_version",
        "cache_only",
        "force_refresh",
        "sweep_eval_split",
    ):
        params.pop(pin_key, None)
    out["params"] = params
    return out
