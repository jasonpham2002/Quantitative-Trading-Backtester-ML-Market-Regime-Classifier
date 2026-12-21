"""Deterministic synthetic OHLCV, fundamental, and economic-calendar fixtures for Phase 0+ tests.

No network access, no mutable state, fixed NumPy seeds.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def make_daily_ohlcv(
    n_bars: int = 200,
    *,
    start: str = "2024-01-02",
    seed: int = 42,
    base_price: float = 400.0,
    drift: float = 0.0004,
    vol: float = 0.01,
    multi_index_ticker: str | None = None,
    tz: str | None = None,
) -> pd.DataFrame:
    """Generates a deterministic business-day OHLCV DataFrame."""
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range(start=start, periods=n_bars, tz=tz)
    rets = rng.normal(drift, vol, size=n_bars)
    close = base_price * np.cumprod(1.0 + rets)
    open_p = close * (1.0 + rng.normal(0.0, vol * 0.35, size=n_bars))
    high = np.maximum(open_p, close) * (1.0 + np.abs(rng.normal(0.0, vol * 0.4, size=n_bars)))
    low = np.minimum(open_p, close) * (1.0 - np.abs(rng.normal(0.0, vol * 0.4, size=n_bars)))
    volume = rng.integers(10_000_000, 80_000_000, size=n_bars).astype(float)
    df = pd.DataFrame(
        {"Open": open_p, "High": high, "Low": low, "Close": close, "Volume": volume},
        index=idx,
    )
    if multi_index_ticker is not None:
        df.columns = pd.MultiIndex.from_product([df.columns, [multi_index_ticker]])
    return df


def make_intraday_ohlcv(
    n_sessions: int = 10,
    *,
    start_date: str = "2025-03-03",
    bars_per_session: int = 7,
    seed: int = 7,
) -> pd.DataFrame:
    """Generates deterministic UTC-indexed US equity-like 1h bars (7 bars/session, last bar 30m)."""
    rng = np.random.default_rng(seed)
    session_days = pd.bdate_range(start=start_date, periods=n_sessions)
    timestamps: list[pd.Timestamp] = []
    offsets_et = [
        (9, 30), (10, 30), (11, 30), (12, 30), (13, 30), (14, 30), (15, 30),
    ][:bars_per_session]
    for day in session_days:
        for h, m in offsets_et:
            ts_local = pd.Timestamp(year=day.year, month=day.month, day=day.day, hour=h, minute=m, tz="America/New_York")
            timestamps.append(ts_local.tz_convert("UTC"))
    n = len(timestamps)
    close = 500.0 * np.cumprod(1.0 + rng.normal(0.0001, 0.004, size=n))
    open_p = np.r_[close[0], close[:-1]]
    high = np.maximum(open_p, close) * 1.002
    low = np.minimum(open_p, close) * 0.998
    volume = rng.integers(500_000, 5_000_000, size=n).astype(float)
    return pd.DataFrame(
        {"Open": open_p, "High": high, "Low": low, "Close": close, "Volume": volume},
        index=pd.DatetimeIndex(timestamps, tz="UTC", name="timestamp_utc"),
    )


def make_crypto_24_7_ohlcv(
    n_hours: int = 168,
    *,
    start: str = "2026-01-01T00:00:00Z",
    seed: int = 99,
) -> pd.DataFrame:
    """Generates deterministic 24/7 UTC hourly crypto OHLCV bars."""
    rng = np.random.default_rng(seed)
    idx = pd.date_range(start=start, periods=n_hours, freq="1h", tz="UTC")
    close = 90_000.0 * np.cumprod(1.0 + rng.normal(0.0, 0.008, size=n_hours))
    open_p = np.r_[close[0], close[:-1]]
    high = np.maximum(open_p, close) * (1.0 + np.abs(rng.normal(0.0, 0.003, size=n_hours)))
    low = np.minimum(open_p, close) * (1.0 - np.abs(rng.normal(0.0, 0.003, size=n_hours)))
    volume = rng.uniform(10.0, 500.0, size=n_hours)
    return pd.DataFrame(
        {"Open": open_p, "High": high, "Low": low, "Close": close, "Volume": volume},
        index=idx,
    )


def make_dividend_adjusted_shift(
    df: pd.DataFrame,
    ex_date: str,
    factor: float = 0.9965,
) -> pd.DataFrame:
    """Returns a copy where bars strictly prior to `ex_date` are scaled by `factor`."""
    out = df.copy()
    mask = out.index < pd.Timestamp(ex_date, tz=out.index.tz)
    for col in ("Open", "High", "Low", "Close"):
        out.loc[mask, col] = out.loc[mask, col].astype(float) * factor
    return out


def make_flat_price_ohlcv(n_bars: int = 80, price: float = 100.0, volume: float = 1_000_000.0) -> pd.DataFrame:
    """Constant flat-price OHLCV fixture (tests existing flat rsi_14=0.0, vol_regime=0.0)."""
    idx = pd.bdate_range("2024-01-02", periods=n_bars)
    return pd.DataFrame(
        {"Open": price, "High": price, "Low": price, "Close": price, "Volume": volume},
        index=idx,
    )


def make_zero_volume_ohlcv(n_bars: int = 80) -> pd.DataFrame:
    """Strictly zero-volume trending OHLCV fixture (tests existing volume_ratio=0.0)."""
    idx = pd.bdate_range("2024-01-02", periods=n_bars)
    close = np.linspace(100.0, 120.0, n_bars)
    return pd.DataFrame(
        {"Open": close - 0.5, "High": close + 1.0, "Low": close - 1.0, "Close": close, "Volume": 0.0},
        index=idx,
    )


def make_equal_quarter_fundamentals() -> list[dict[str, float | int | str]]:
    """Synthetic sparse quarterly revenue points where Q2 and Q3 have IDENTICAL values (110.0).

    Used to guarantee downstream fiscal-period reconstruction never collapses adjacent
    equal quarters by value equality.
    """
    quarters = [
        ("2024-03-31", 100.0),
        ("2024-06-30", 105.0),
        ("2024-09-30", 105.0),  # equal to Q2 2024
        ("2024-12-31", 120.0),
        ("2025-03-31", 110.0),  # +10% YoY vs 2024-03-31
        ("2025-06-30", 110.0),  # equal to Q1 2025 (+4.76% YoY)
        ("2025-09-30", 110.0),  # equal to Q2 2025 (+4.76% YoY)
        ("2025-12-31", 132.0),  # +10% YoY vs 2024-12-31
    ]
    out: list[dict[str, float | int | str]] = []
    for idx, (dt_str, val) in enumerate(quarters):
        ts = int(pd.Timestamp(dt_str, tz="UTC").timestamp())
        out.append({"date": dt_str, "timestamp": ts, "index": idx, "value": val})
    return out
