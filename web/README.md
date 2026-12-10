# Quant Backtester Web Application (`web/`)

Full-stack FastAPI + React/TypeScript web interface for configuring, streaming, sweeping, and comparing strategy backtests without writing code between runs.

---

## Architecture Overview

- **Clean OOP Engine Boundary:** The React UI sends JSON configurations to FastAPI (`web/backend/app.py`), which dispatches threaded background jobs (`BacktestJobManager`) into `run_backtest(config) -> BacktestResult` ([`engine.py`](../Trading%20Strategies%20Backtesting%20System/engine.py)) and `run_parameter_sweep(config)` ([`sweep.py`](../Trading%20Strategies%20Backtesting%20System/sweep.py)), streaming live epoch, tuning, fold, and grid progress over **Server-Sent Events (SSE)** (`allow_nan=False`).
- **Persistent SQLite Run Store:** Completed backtests are saved automatically (when `save_to_history=True`) into a WAL-mode SQLite database at [`data/runs.db`](../data/README.md) via `RunHistoryStore` (`web/backend/history.py`).

---

## Directory Structure

```text
web/
├── backend/
│   ├── app.py         # FastAPI app, REST/SSE endpoints, CORS & production static SPA serving
│   ├── jobs.py        # ThreadPoolExecutor job queue, SSE event backlog & subscriber fan-out
│   ├── history.py     # Thread-safe WAL SQLite persistence (RunHistoryStore) & multi-run diff builder
│   └── schemas.py     # Pydantic request validation (tickers, sweep axes, history compare/rename)
└── frontend/
    ├── package.json   # React 19, TypeScript 5.7, Vite 6, lightweight-charts v5, lucide-react
    ├── vite.config.ts # Vite dev proxy (/api -> 127.0.0.1:8000)
    └── src/
        ├── App.tsx                       # Top-level workspace state (Backtest, Sweep, History & Compare)
        ├── api/client.ts                 # Typed REST + EventSource SSE client helpers
        ├── types/backtest.ts             # Shared TypeScript interfaces mirroring backend payloads
        ├── styles/                       # Design tokens & Dark/Light theme styling (tokens.css, app.css)
        └── components/
            ├── TopBar.tsx                # Mode tabs, active run metadata pills & Dark/Light toggle
            ├── ConfigSidebar.tsx         # Ticker/watchlist/custom input, dates, friction & dynamic params
            ├── DynamicParamField.tsx     # Schema-driven sliders, numeric inputs, selects & toggles
            ├── KpiStrip.tsx              # 6 headline performance cards + Buy & Hold context
            ├── EquityDrawdownCharts.tsx  # Synced Equity + Benchmark curve stacked above Drawdown (%)
            ├── LowerWorkbench.tsx        # Tabbed Trade log, Price & trade signals & ML diagnostics
            ├── TradeLogTable.tsx         # Filterable/sortable round-trip + Open MTM table + CSV export
            ├── PriceSignalChart.tsx      # Candlestick/Line + Volume + BUY/SELL + SMA/RSI/ML Prob overlays
            ├── MlDiagnosticsPanel.tsx    # 2/3/4-way split bar, Confusion Matrix, Loss curve, HPO & CV tables
            ├── ParameterSweepView.tsx    # 2D Sweep heatmap UI, metric switcher & Top-5 plateau click-through
            └── HistoryCompareView.tsx    # Saved runs sidebar, 2–4 run %/$ equity overlay & parameter diff
```

---

## FastAPI REST & SSE Endpoints (`web/backend/app.py`)

| Method & Path | Handler Role | Notes |
| :--- | :--- | :--- |
| `GET /api/health` | `health()` | Returns service status and active Torch device (`cpu` or `mps`). |
| `GET /api/datasets` | `api_datasets()` | Lists locally cached `.csv`/`.parquet` datasets first, then uncached `yfinance` watchlist symbols. |
| `GET /api/strategies` | `api_strategies()` | Returns declarative parameter schemas (`MACrossover`, `RSIMeanReversion`, `MLHybridStrategy`) driving sidebar controls. |
| `POST /api/backtest` | `api_backtest()` | Synchronous single-run execution returning serialized `BacktestResult` (`422` on invalid symbol/params). |
| `POST /api/runs` | `api_create_run()` | Queues an asynchronous backtest job (`BacktestJobManager`) and returns `{"run_id": ...}`. |
| `GET /api/runs/{run_id}` | `api_get_run()` | Polls current status, latest progress event, or completed `BacktestResult`. |
| `GET /api/runs/{run_id}/events` | `api_stream_run_events()` | SSE stream (`progress`, `complete`, `error`) emitting loading, training, HPO trial, and CV fold updates. |
| `GET /api/sweeps/schemas` | `api_sweep_schemas()` | Lists sweepable parameters, bounds, and defaults per strategy. |
| `POST /api/sweeps` | `api_create_sweep()` | Validates axes (`min < max`, distinct axes, `<= 144` grid cells) and queues a 2D sweep job. |
| `GET /api/sweeps/{run_id}` | `api_get_sweep()` | Polls sweep job status and matrix payload. |
| `GET /api/sweeps/{run_id}/events` | `api_stream_sweep_events()` | SSE stream for grid-cell sweep progress. |
| `GET /api/history` | `api_list_history()` | Lists saved runs from `data/runs.db` (default `limit=100`). |
| `GET /api/history/{run_id}` | `api_get_history_run()` | Fetches a full saved run record, including `config` and `equity_series`. |
| `POST /api/history/compare` | `api_compare_history_runs()` | Normalizes `2–4` saved runs (`return_pct`, `drawdown_pct`, `equity`) and computes highlighted `param_diff` rows. |
| `PATCH /api/history/{run_id}` | `api_update_history_label()` | Renames a saved run label (`1–120` chars). |
| `DELETE /api/history/{run_id}` | `api_delete_history_run()` | Removes a run from SQLite history. |

---

## Running Locally

### Production Mode (Single Server on Port `8000`)

```bash
# Build frontend static bundle into web/frontend/dist/
cd web/frontend
npm install
npm run build
cd ../..

# Serve API + static React SPA
.venv/bin/uvicorn web.backend.app:app --host 127.0.0.1 --port 8000
```

### Hot-Reload Development Mode

Run the API and Vite dev server in parallel terminals (`web/frontend/vite.config.ts` proxies `/api/*` → `http://127.0.0.1:8000`):

```bash
# Terminal 1: FastAPI backend
.venv/bin/uvicorn web.backend.app:app --reload --host 127.0.0.1 --port 8000

# Terminal 2: Frontend Vite dev server (http://localhost:5173)
cd web/frontend && npm run dev
```

---

## Tests

Backend engine, API validation, SQLite history CRUD, parameter sweeps, Walk-Forward CV, and PyTorch HPO endpoints are tested in:
- [`tests/test_web_engine_and_api.py`](../tests/test_web_engine_and_api.py) (`13` tests)
- [`tests/test_v2_features.py`](../tests/test_v2_features.py) (`7` tests)

```bash
.venv/bin/python -m unittest tests/test_web_engine_and_api.py tests/test_v2_features.py -v
```
