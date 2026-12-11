# Local Market Data & Run Store (`data/`)

This directory holds locally cached OHLCV market datasets and the local SQLite run history database used by the Quant Backtester engine and web UI.

---

## 1. Local OHLCV Cache (`.csv` / `.parquet`)

Any clean OHLCV `.csv` or `.parquet` file stored here is automatically discovered by `list_datasets()` ([`engine.py`](../Trading%20Strategies%20Backtesting%20System/engine.py)) and shown as **`cached`** in the UI's **Ticker / dataset** dropdown. [`Trading Strategies Backtesting System/SPY_5_years`](../Trading%20Strategies%20Backtesting%20System/SPY_5_years) is also discovered automatically as `SPY`.

### On-Demand Caching from the Web UI
When you select an uncached ticker from the curated watchlist (`QQQ`, `IWM`, `AAPL`, `MSFT`, `NVDA`, `AMZN`, `GOOGL`, `META`, `TLT`, `GLD`), enter a custom Yahoo Finance symbol (e.g., `TSLA`, `BRK-B`, `BTC-USD`), or request dates beyond a local CSV's cached range, `load_dataset()` fetches split/dividend-adjusted daily bars via [`DataPipeline`](../Trading%20Strategies%20Backtesting%20System/pipeline.py) (`auto_adjust=True`, `.ffill()`) and caches `<TICKER>.csv` directly in this folder so subsequent runs and parameter sweeps execute instantaneously.

### Offline Batch Prefetching (`scripts/fetch_data.py`)
Use the standalone CLI script to pre-download and clean datasets offline before running backtests:

```bash
.venv/bin/python scripts/fetch_data.py \
  --tickers AAPL QQQ MSFT NVDA TSLA \
  --start 2021-01-01 \
  --end 2026-09-01 \
  --format csv
```

Pass `--format parquet` to export Parquet instead of CSV (uses `pandas` or `duckdb` fallback).

---

## 2. Persistent SQLite Run & Job Store (`runs.db`)

Completed runs and background job records triggered through the web interface are automatically saved into a local WAL-mode SQLite database (`data/runs.db`, along with `runs.db-wal` / `runs.db-shm`) managed by `RunHistoryStore` ([`web/backend/history.py`](../web/backend/history.py)).

- Supports listing, inline renaming, loading full configurations back into the sidebar, deleting runs, and comparing 2–4 runs side by side or combining 2–6 runs in the Portfolio Builder.
- Persists background `jobs` records (`backtest`, `sweep`, `wfa`, `monte_carlo`, `friction`, `portfolio`) with startup recovery marking interrupted in-flight jobs as failed.
- `data/runs.db*` files are excluded from version control in [`.gitignore`](../.gitignore).
