"""Check the six local CLI datasets without fetching or modifying their contents."""
import argparse
import datetime as dt
import json
from pathlib import Path
import sys
import time

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "Trading Strategies Backtesting System"))
from pipeline import get_default_cache_root, macro_calendar_window
from market_calendar import get_market_calendar
from tv_cache import MarketDataCache
from tv_provider import VERIFIED_FUNDAMENTAL_SPECS

SYMBOLS = ("AMEX:SPY", "NASDAQ:AAPL", "NASDAQ:NVDA", "NASDAQ:AMZN", "NASDAQ:GOOGL", "NASDAQ:TSLA")


def verify(cache_root, start, hourly_start, end):
    if not start <= hourly_start <= end or (end - start).days < 1825:
        raise ValueError("Require five years of daily data and a nested hourly window")
    cache = MarketDataCache(cache_root.resolve())
    started = time.perf_counter()
    prices, fundamentals, calendar = {}, {}, {}
    for symbol in SYMBOLS:
        equity = symbol != "AMEX:SPY"
        for interval, first in (("1D", start), ("1h", hourly_start)):
            for adjustment in (("dividends", "splits") if equity else ("dividends",)):
                key = cache._build_logical_key(symbol, interval, adjustment, "regular")
                path, meta = cache._resolve_pointer_path(key, for_write=False)
                cache._validate_meta(meta, key)
                frame, _ = cache._load_verified_generation(
                    manifest_id=meta["active_manifest_id"], expected_sha256=meta["active_snapshot_sha256"],
                    logical_key=key, expected_dataset_version=meta["dataset_version"],
                    expected_row_count=meta["row_count"], expected_first_utc=meta["first_bar_utc"],
                    expected_last_utc=meta["last_finalized_bar_utc"])
                cal = get_market_calendar(meta["instrument"]["calendar_id"])
                expected = [a for a, _ in cal.expected_bars(first.isoformat(), end.isoformat(), interval)]
                if not expected or not pd.DatetimeIndex(expected).isin(frame.index).all():
                    raise ValueError(f"Incomplete session coverage in {path.name}")
                if not np.isfinite(frame[["Open", "High", "Low", "Close"]]).all().all():
                    raise ValueError(f"Invalid prices in {path.name}")
                prices[path.name] = {"bars": len(expected), "sha256": meta["active_snapshot_sha256"],
                                     "schema": meta["cache_schema_version"]}
        if equity:
            for metric, period in VERIFIED_FUNDAMENTAL_SPECS.items():
                key = cache._fundamental_logical_key(symbol, metric, period, 45)
                path = cache._fundamental_meta_path(key)
                meta = json.loads(path.read_text())
                frame = cache._validate_aux_pointer(meta, path, key)
                if frame.empty or not np.isfinite(frame["value"]).any():
                    raise ValueError(f"Missing values in {path.name}")
                fundamentals[path.name] = {"points": len(frame), "sha256": meta["snapshot_sha256"]}
    first_event, last_event = macro_calendar_window(start, end)
    for year in range(first_event.year, last_event.year + 1):
        path = cache._calendar_meta_path(("US",), year, "medium")
        meta = json.loads(path.read_text())
        events = cache._validate_aux_pointer(meta, path, cache._calendar_identity(["US"], year, "medium"))
        if events.empty or not events["country"].eq("US").all():
            raise ValueError(f"Missing US events in {path.name}")
        calendar[year] = {"events": len(events), "sha256": meta["snapshot_sha256"]}
    return {"prices": prices, "fundamentals": fundamentals, "calendar": calendar,
            "verification_seconds": time.perf_counter() - started}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-root", type=Path, default=get_default_cache_root())
    for arg in ("--start", "--hourly-start", "--end"):
        parser.add_argument(arg, type=dt.date.fromisoformat, required=True)
    print(json.dumps(verify(**vars(parser.parse_args())), indent=2))


if __name__ == "__main__":
    main()
