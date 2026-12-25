"""Shared offline TradingView stub support for tests that must persist real TradingView runs.

Builds a MarketDataCache backed by a deterministic in-memory provider so ``engine.run_backtest``
produces genuine, replayable provenance (OHLCV, split-only OHLCV, fundamentals, calendar
& composite input_manifest) without network access.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
for _p in (str(REPO_ROOT / "Trading Strategies Backtesting System"),):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from market_calendar import get_market_calendar  # noqa: E402
from tv_cache import MarketDataCache  # noqa: E402
from tv_provider import (  # noqa: E402
    EconomicCalendarFetchResult,
    FundamentalFetchResult,
    HistoricalFetchResult,
    UNSUPPORTED_TTM_FUND_IDS,
    normalize_economic_importance,
    normalize_fundamental_period,
)
from tv_symbols import CURATED_SYMBOLS  # noqa: E402


def to_session_frame(df: pd.DataFrame, start: str = "2022-01-03") -> pd.DataFrame:
    """Re-indexes OHLCV values onto genuine XNYS session closes (21:00Z) so coverage validation passes."""
    sessions = get_market_calendar("XNYS").expected_sessions(start, "2026-12-31")[: len(df)]
    out = df.iloc[: len(sessions)].copy()
    out.index = pd.DatetimeIndex(
        [pd.Timestamp(f"{s}T21:00:00Z") for s in sessions], tz="UTC", name="timestamp_utc"
    )
    return out


class FakeFinancialPeriod:
    """Unhashable PyO3-faithful enum stub matching tradingview.FinancialPeriod."""

    def __init__(self, name: str, value: str) -> None:
        self.name = name
        self.value = value

    def __hash__(self) -> int:  # pragma: no cover
        raise TypeError("unhashable type: 'FakeFinancialPeriod'")


class FakeEconomicImportance:
    def __init__(self, name: str, value: int) -> None:
        self.name = name
        self.value = value

    def __hash__(self) -> int:  # pragma: no cover
        raise TypeError("unhashable type: 'FakeEconomicImportance'")


class FinancialPeriod:
    FiscalYear = FakeFinancialPeriod("FiscalYear", "FY")
    FiscalQuarter = FakeFinancialPeriod("FiscalQuarter", "FQ")
    FiscalHalfYear = FakeFinancialPeriod("FiscalHalfYear", "FH")
    TrailingTwelveMonths = FakeFinancialPeriod("TrailingTwelveMonths", "TTM")
    NoAggregation = FakeFinancialPeriod("NoAggregation", "NOAGG")


class EconomicImportance:
    Low = FakeEconomicImportance("Low", -1)
    Medium = FakeEconomicImportance("Medium", 0)
    High = FakeEconomicImportance("High", 1)


class FundamentalPoint:
    def __init__(self, timestamp: int, value: float, index: int) -> None:
        self.timestamp = int(timestamp)
        self.value = float(value)
        self.index = int(index)

    def to_dict(self) -> dict[str, Any]:
        return {"timestamp": self.timestamp, "value": self.value, "index": self.index}


class FundamentalSeries:
    def __init__(self, symbol: str, exchange: str, fund_id: str, period: Any, points: list[FundamentalPoint]) -> None:
        self.symbol = symbol
        self.exchange = exchange
        self.fund_id = fund_id
        self.period = period
        self.points = list(points)

    def to_pandas(self) -> pd.DataFrame:
        return pd.DataFrame([p.to_dict() for p in self.points])

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "exchange": self.exchange,
            "fund_id": self.fund_id,
            "period": getattr(self.period, "value", str(self.period)),
            "points": [p.to_dict() for p in self.points],
        }


class EconomicEvent:
    def __init__(
        self,
        id: str,
        title: str,
        country: str,
        indicator: str,
        ticker: str,
        date: int,
        importance: Any,
        actual: float | None = None,
        forecast: float | None = None,
        previous: float | None = None,
    ) -> None:
        self.id = str(id)
        self.title = str(title)
        self.country = str(country)
        self.indicator = str(indicator)
        self.ticker = str(ticker)
        self.date = int(date)
        self.importance = importance
        self.actual = actual
        self.forecast = forecast
        self.previous = previous

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "title": self.title,
            "country": self.country,
            "indicator": self.indicator,
            "ticker": self.ticker,
            "date": self.date,
            "importance": getattr(self.importance, "value", self.importance),
            "actual": self.actual,
            "forecast": self.forecast,
            "previous": self.previous,
        }


class _Resolver:
    def resolve(self, raw: str, **kwargs):
        key = str(raw).upper()
        if key in CURATED_SYMBOLS:
            return CURATED_SYMBOLS[key]
        bare = key.split(":", 1)[-1]
        return CURATED_SYMBOLS.get(bare, CURATED_SYMBOLS["SPY"])

    def resolve_offline(self, raw: str, **kwargs):
        return self.resolve(raw)


class StubProvider:
    def __init__(
        self,
        frames: dict[str, pd.DataFrame],
        *,
        split_frames: dict[str, pd.DataFrame] | None = None,
        fundamentals: dict[str, dict[str, pd.DataFrame]] | None = None,
        calendar_df: pd.DataFrame | None = None,
    ):
        self.frames = frames
        self.split_frames = split_frames or {}
        self.fundamentals = fundamentals or {}
        self.calendar_df = calendar_df
        self.resolver = _Resolver()
        self.calls = 0
        self.fundamental_calls = 0
        self.calendar_calls = 0

    def _resolve_effective_adjustment(self, ident, req_adj: str):
        return req_adj, None

    def get_historical(self, symbol, **kwargs):
        self.calls += 1
        ident = self.resolver.resolve(getattr(symbol, "canonical_symbol", symbol))
        req_adj = kwargs.get("adjustment", "dividends")
        if req_adj == "splits" and ident.canonical_symbol in self.split_frames:
            df = self.split_frames[ident.canonical_symbol]
        else:
            df = self.frames[ident.canonical_symbol]
        return HistoricalFetchResult(
            df=df,
            identity=ident,
            interval=kwargs.get("interval", "1D"),
            requested_adjustment=req_adj,
            effective_adjustment=req_adj,
            adjustment_fallback_reason=None,
            requested_session_type=kwargs.get("session_type", "regular"),
            effective_session_type=kwargs.get("session_type", "regular"),
            data_server="prodata",
            pagination_stop="reached_from",
            pages_fetched=1,
            dropped_rows_upstream=0,
            dropped_rows_local=0,
            duplicates_removed=0,
            is_complete_upstream=True,
            last_bar_complete_upstream=True,
            feed_delay_sec=None,
            fetched_at_utc="2025-07-01T00:00:00+00:00",
            retry_attempts=0,
            raw_symbol_info={"id": ident.canonical_symbol},
        )

    def get_fundamental(self, symbol, fund_id: str, period: str = "FQ", **kwargs):
        self.fundamental_calls += 1
        ident = self.resolver.resolve(getattr(symbol, "canonical_symbol", symbol))
        norm_p = normalize_fundamental_period(period)
        if fund_id in UNSUPPORTED_TTM_FUND_IDS and norm_p == "TTM":
            raise ValueError(f"Unsupported TTM for {fund_id}")
        sym_map = self.fundamentals.get(ident.canonical_symbol, {})
        df = sym_map.get(fund_id)
        if df is None:
            df = pd.DataFrame(
                {
                    "timestamp": pd.Series(dtype="int64"),
                    "point_ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
                    "value": pd.Series(dtype="float64"),
                    "raw_index": pd.Series(dtype="int64"),
                    "fund_id": pd.Series(dtype="object"),
                    "period": pd.Series(dtype="object"),
                }
            )
            structure = "empty"
            med_days = None
        else:
            df = df.copy()
            if "point_ts_utc" not in df.columns:
                df["point_ts_utc"] = pd.to_datetime(df["timestamp"], unit="s", utc=True).as_unit("ns")
            if "raw_index" not in df.columns:
                df["raw_index"] = np.arange(len(df), dtype="int64")
            df["fund_id"] = fund_id
            df["period"] = norm_p
            med_days = 91.0 if len(df) >= 2 else None
            structure = "sparse_periodic" if len(df) >= 2 else ("single_point" if len(df) == 1 else "empty")
        return FundamentalFetchResult(
            df=df,
            identity=ident,
            fund_id=fund_id,
            period=norm_p,
            data_server="prodata",
            fallback_used=False,
            fetched_at_utc="2025-07-01T00:00:00+00:00",
            retry_attempts=0,
            spacing_median_days=med_days,
            series_structure=structure,
            point_count=len(df),
            statement_currency=kwargs.get("statement_currency", "USD"),
            warnings=[],
        )

    def get_economic_calendar(
        self,
        countries=("US",),
        from_utc=None,
        to_utc=None,
        min_importance="medium",
        **kwargs,
    ):
        self.calendar_calls += 1
        norm_imp = normalize_economic_importance(min_importance)
        imp_floor = {"low": -1, "medium": 0, "high": 1}[norm_imp]
        c_list = tuple(sorted({str(c).upper() for c in countries}))
        if self.calendar_df is None or self.calendar_df.empty:
            out = pd.DataFrame(
                {
                    "event_id": pd.Series(dtype="object"),
                    "event_ts_utc": pd.Series(dtype="datetime64[ns, UTC]"),
                    "timestamp": pd.Series(dtype="int64"),
                    "country": pd.Series(dtype="object"),
                    "indicator": pd.Series(dtype="object"),
                    "ticker": pd.Series(dtype="object"),
                    "title": pd.Series(dtype="object"),
                    "importance": pd.Series(dtype="int64"),
                    "actual": pd.Series(dtype="float64"),
                    "forecast": pd.Series(dtype="float64"),
                    "previous": pd.Series(dtype="float64"),
                }
            )
        else:
            out = self.calendar_df.copy()
            if from_utc is not None:
                s_ts = int(pd.Timestamp(from_utc).tz_convert("UTC").timestamp()) if pd.Timestamp(from_utc).tzinfo else int(pd.Timestamp(from_utc, tz="UTC").timestamp())
                out = out[out["timestamp"] >= s_ts]
            if to_utc is not None:
                e_ts = int(pd.Timestamp(to_utc).tz_convert("UTC").timestamp()) if pd.Timestamp(to_utc).tzinfo else int(pd.Timestamp(to_utc, tz="UTC").timestamp())
                out = out[out["timestamp"] <= e_ts]
            out = out[out["country"].str.upper().isin(c_list) & (out["importance"] >= imp_floor)].reset_index(drop=True)
        return EconomicCalendarFetchResult(
            df=out,
            countries=c_list,
            min_importance=norm_imp,
            from_utc=str(from_utc),
            to_utc=str(to_utc),
            fetched_at_utc="2025-07-01T00:00:00+00:00",
            chunk_count=1,
            subdivisions=0,
            raw_event_count=len(out),
            deduplicated_count=len(out),
            overlap_conflicts=[],
            warnings=[],
        )


def make_stub_cache(
    cache_root: Path,
    frames: dict[str, pd.DataFrame],
    *,
    split_frames: dict[str, pd.DataFrame] | None = None,
    fundamentals: dict[str, dict[str, pd.DataFrame]] | None = None,
    calendar_df: pd.DataFrame | None = None,
) -> MarketDataCache:
    latest = max(f.index.max() for f in frames.values()).strftime("%Y-%m-%d")
    fixed = dt.datetime.fromisoformat(f"{latest}T23:00:00+00:00")
    return MarketDataCache(
        cache_root=cache_root,
        provider=StubProvider(
            frames,
            split_frames=split_frames,
            fundamentals=fundamentals,
            calendar_df=calendar_df,
        ),
        clock_fn=lambda: fixed,
    )
