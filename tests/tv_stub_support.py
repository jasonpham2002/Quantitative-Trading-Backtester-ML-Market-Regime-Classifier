"""Shared offline TradingView stub support for tests that must persist real TradingView runs.

Builds a MarketDataCache backed by a deterministic in-memory provider so ``engine.run_backtest``
produces genuine, replayable provenance (snapshot + manifest) without network access.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path
import sys

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
for _p in (str(REPO_ROOT / "Trading Strategies Backtesting System"),):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from market_calendar import get_market_calendar  # noqa: E402
from tv_cache import MarketDataCache  # noqa: E402
from tv_provider import HistoricalFetchResult  # noqa: E402
from tv_symbols import CURATED_SYMBOLS  # noqa: E402


def to_session_frame(df: pd.DataFrame, start: str = "2022-01-03") -> pd.DataFrame:
    """Re-indexes OHLCV values onto genuine XNYS session closes (21:00Z) so coverage validation passes."""
    sessions = get_market_calendar("XNYS").expected_sessions(start, "2026-12-31")[: len(df)]
    out = df.iloc[: len(sessions)].copy()
    out.index = pd.DatetimeIndex(
        [pd.Timestamp(f"{s}T21:00:00Z") for s in sessions], tz="UTC", name="timestamp_utc"
    )
    return out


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
    def __init__(self, frames: dict[str, pd.DataFrame]):
        self.frames = frames
        self.resolver = _Resolver()
        self.calls = 0

    def _resolve_effective_adjustment(self, ident, req_adj: str):
        return req_adj, None

    def get_historical(self, symbol, **kwargs):
        self.calls += 1
        ident = self.resolver.resolve(getattr(symbol, "canonical_symbol", symbol))
        df = self.frames[ident.canonical_symbol]
        return HistoricalFetchResult(
            df=df,
            identity=ident,
            interval=kwargs.get("interval", "1D"),
            requested_adjustment=kwargs.get("adjustment", "dividends"),
            effective_adjustment=kwargs.get("adjustment", "dividends"),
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


def make_stub_cache(cache_root: Path, frames: dict[str, pd.DataFrame]) -> MarketDataCache:
    latest = max(f.index.max() for f in frames.values()).strftime("%Y-%m-%d")
    fixed = dt.datetime.fromisoformat(f"{latest}T23:00:00+00:00")
    return MarketDataCache(cache_root=cache_root, provider=StubProvider(frames), clock_fn=lambda: fixed)
