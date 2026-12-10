# Local Market Data Directory

Place clean OHLCV `.csv` or `.parquet` files in this folder to make them automatically selectable in the Backtester UI's **Ticker / Dataset** dropdown.

To fetch and clean additional tickers offline using `DataPipeline`:

```bash
.venv/bin/python scripts/fetch_data.py --tickers AAPL QQQ MSFT --start 2021-01-01 --end 2026-09-01 --format csv
```

`Trading Strategies Backtesting System/SPY_5_years` is also discovered automatically as `SPY`.
