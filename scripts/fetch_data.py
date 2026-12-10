#!/usr/bin/env python3
"""
Standalone offline data acquisition and cleaning CLI.
Downloads OHLCV market data via DataPipeline and saves clean CSV or Parquet files
into `data/` for the Backtester UI to consume.

Example:
    .venv/bin/python scripts/fetch_data.py --tickers AAPL QQQ MSFT --start 2021-01-01 --end 2026-09-01 --format csv
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
if str(BACKTEST_DIR) not in sys.path:
    sys.path.insert(0, str(BACKTEST_DIR))

from pipeline import DataPipeline


def save_clean_dataset(df, ticker: str, out_dir: Path, fmt: str) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    if fmt == "parquet":
        out_path = out_dir / f"{ticker.upper()}.parquet"
        try:
            df.to_parquet(out_path)
        except Exception:
            import duckdb

            df_reset = df.reset_index()
            con = duckdb.connect()
            con.register("ohlcv_df", df_reset)
            escaped = str(out_path).replace("'", "''")
            con.execute(f"COPY ohlcv_df TO '{escaped}' (FORMAT PARQUET)")
            con.close()
        return out_path
    out_path = out_dir / f"{ticker.upper()}.csv"
    df.to_csv(out_path)
    return out_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Download and clean historical OHLCV market data into local CSV/Parquet files."
    )
    parser.add_argument(
        "--tickers",
        nargs="+",
        required=True,
        help="One or more ticker symbols (e.g. SPY AAPL QQQ).",
    )
    parser.add_argument("--start", required=True, help="Start date (YYYY-MM-DD).")
    parser.add_argument("--end", required=True, help="End date (YYYY-MM-DD).")
    parser.add_argument("--interval", default="1d", help="Bar interval (default: 1d).")
    parser.add_argument(
        "--format",
        choices=["csv", "parquet"],
        default="csv",
        help="Output file format (default: csv).",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=REPO_ROOT / "data",
        help="Destination directory (default: <repo>/data).",
    )
    args = parser.parse_args()

    for raw_ticker in args.tickers:
        ticker = raw_ticker.strip().upper()
        if not ticker:
            continue
        dp = DataPipeline(
            start_date=args.start,
            end_date=args.end,
            intervals=args.interval,
            ticker=ticker,
        )
        # Use yfinance download + DataPipeline cleaning without writing to CWD
        import yfinance as yf

        df = yf.download(
            [ticker],
            start=args.start,
            end=args.end,
            interval=args.interval,
            group_by="ticker",
            auto_adjust=True,
        )
        if df is None or df.empty:
            raise ValueError(f"No data returned for '{ticker}' ({args.start} to {args.end}).")
        dp.data = df
        dp._normalize_columns()
        dp.data = dp.data.ffill().dropna(how="all")
        out_path = save_clean_dataset(dp.data, ticker, args.out_dir, args.format)
        print(f"Saved {len(dp.data)} rows for {ticker} -> {out_path}")


if __name__ == "__main__":
    main()
