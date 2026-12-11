# Quant Backtester Web Application (`web/`)

Full-stack FastAPI + React/TypeScript web interface for configuring, streaming, sweeping, stress-testing, walk-forward optimizing, portfolio-combining, and comparing strategy backtests without writing code between runs.

---

## Architecture Overview

- **Clean OOP Engine Boundary:** The React UI sends JSON configurations to FastAPI (`web/backend/app.py`), which dispatches threaded background jobs (`BacktestJobManager`) with cooperative cancellation into `run_backtest(config) -> BacktestResult` ([`engine.py`](../Trading%20Strategies%20Backtesting%20System/engine.py)), `run_parameter_sweep(config)` ([`sweep.py`](../Trading%20Strategies%20Backtesting%20System/sweep.py)), `run_walk_forward_analysis()` ([`walk_forward.py`](../Trading%20Strategies%20Backtesting%20System/walk_forward.py)), `run_monte_carlo()` / `run_friction_stress()` ([`stress.py`](../Trading%20Strategies%20Backtesting%20System/stress.py)), and `run_portfolio_simulation()` ([`portfolio.py`](../Trading%20Strategies%20Backtesting%20System/portfolio.py)), streaming per-job and global progress over **Server-Sent Events (SSE)** (`allow_nan=False`).
- **Persistent SQLite Run & Job Store:** Completed backtests and background job records are persisted in a WAL-mode SQLite database at [`data/runs.db`](../data/README.md) via `RunHistoryStore` (`web/backend/history.py`).

---

## Directory Structure

```text
web/
├── backend/
│   ├── app.py         # FastAPI app, REST/SSE endpoints, CORS & production static SPA serving
│   ├── jobs.py        # ThreadPoolExecutor job queue, SQLite job sync, cooperative cancel & global SSE feed
│   ├── history.py     # Thread-safe WAL SQLite persistence (runs + jobs tables) & multi-run diff builder
│   └── schemas.py     # Pydantic validation (backtest, sweep, WFA, Monte Carlo, friction, portfolio, history)
└── frontend/
    ├── package.json   # React 19, TypeScript 5.7, Vite 6, lightweight-charts v5, lucide-react
    ├── vite.config.ts # Vite dev proxy (/api -> 127.0.0.1:8000)
    └── src/
        ├── App.tsx                       # Workspace state (Backtest, Sweep, Walk-forward, Portfolio, History, Jobs)
        ├── api/client.ts                 # Typed REST + EventSource SSE client helpers (per-job & global)
        ├── types/backtest.ts             # Shared TypeScript interfaces mirroring V1–V3 backend payloads
        ├── styles/                       # Design tokens & Dark/Light theme styling (tokens.css, app.css)
        └── components/
            ├── TopBar.tsx                # Mode tabs, active run metadata pills, Jobs drawer trigger & Dark/Light toggle
            ├── JobsDrawer.tsx            # Global background job slide-over drawer with live SSE & cancel controls
            ├── ConfigSidebar.tsx         # Ticker/watchlist/custom input, dates, PureML/MLHybrid/Ensemble controls
            ├── DynamicParamField.tsx     # Schema-driven sliders, numeric inputs, selects, toggles & multiselects
            ├── KpiStrip.tsx              # 6 headline performance cards + Buy & Hold context
            ├── EquityDrawdownCharts.tsx  # Synced Equity + Benchmark curve stacked above Drawdown (%)
            ├── LowerWorkbench.tsx        # Tabs: Trade log, Price & signals, Regime breakdown, Stress/MC, ML diagnostics
            ├── TradeLogTable.tsx         # Filterable/sortable round-trip + Open MTM table + CSV export
            ├── PriceSignalChart.tsx      # Candlestick/Line + Volume + BUY/SELL + SMA/RSI/Entry-Exit ML Prob overlays
            ├── RegimeBreakdownPanel.tsx  # Regime timeline ribbon, 4-quadrant matrix & Volatility/Trend tables
            ├── StressMonteCarloPanel.tsx # Monte Carlo equity fan / DD histogram & Friction breakeven / 5x5 matrix
            ├── MlDiagnosticsPanel.tsx    # Split bar, CM, Loss, HPO (PyTorch/Tree), Voting breakdown, Native/Perm Imp & Quant ML
            ├── ParameterSweepView.tsx    # 2D Sweep heatmap UI across 4 strategies / 10 models & Top-5 click-through
            ├── WalkForwardView.tsx       # Rolling/expanding WFA across technical, Hybrid ML & Pure ML strategies
            ├── PortfolioBuilderView.tsx  # 2–6 sleeve portfolio builder (with PureML Quick-run), corr & risk contrib
            └── HistoryCompareView.tsx    # Saved runs sidebar, 2–4 run %/$ equity overlay & parameter diff
```

---

## FastAPI REST & SSE Endpoints (`web/backend/app.py`)

| Method & Path | Handler Role | Notes |
| :--- | :--- | :--- |
| `GET /api/health` | `health()` | Returns service status and active Torch device (`cpu` or `mps`). |
| `GET /api/datasets` | `api_datasets()` | Lists locally cached `.csv`/`.parquet` datasets first, then uncached `yfinance` watchlist symbols. |
| `GET /api/strategies` | `api_strategies()` | Returns declarative parameter schemas (`MACrossover`, `RSIMeanReversion`, `MLHybridStrategy`, `PureMLStrategy`) and 10 ML classifier options driving sidebar controls. |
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
| `POST /api/wfa` | `api_create_wfa()` | Queues a rolling/expanding Walk-Forward Analysis job (`3–8` folds) with purge gap. |
| `GET /api/wfa/{job_id}` | `api_get_wfa()` | Polls Walk-Forward Analysis job status and OOS payload. |
| `GET /api/wfa/{job_id}/events` | `api_stream_wfa_events()` | SSE stream for per-fold WFA progress. |
| `POST /api/stress/monte-carlo` | `api_create_monte_carlo()` | Queues `500–10,000` Monte Carlo paths (`trade_bootstrap`, `trade_permutation`, `daily_block_bootstrap`). |
| `POST /api/stress/friction` | `api_create_friction_stress()` | Queues cached-signal cost sweep (`0–max_bps`) and 5×5 Commission × Slippage sensitivity grid. |
| `POST /api/portfolio/build` | `api_create_portfolio()` | Queues multi-strategy portfolio build (`2–6` saved sleeves, Equal / Inverse-Vol / Custom weights). |
| `GET /api/jobs` | `api_list_jobs()` | Lists active and persisted SQLite background jobs across all job kinds. |
| `GET /api/jobs/events` | `api_stream_all_jobs()` | Global SSE feed updating the top-bar `Jobs` drawer in real time. |
| `GET /api/jobs/{job_id}` | `api_get_job()` | Polls any job record by ID (in-memory or SQLite fallback). |
| `GET /api/jobs/{job_id}/events` | `api_stream_job_events()` | Unified per-job SSE event stream (`progress`, `complete`, `error`, `cancelled`). |
| `POST /api/jobs/{job_id}/cancel` | `api_cancel_job()` | Requests cooperative cancellation for a queued/running job (`JobCancelledError`). |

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

Backend engine, API validation, SQLite history & job queue CRUD, parameter sweeps, Walk-Forward Analysis, Monte Carlo/friction stress, portfolio simulation, market regimes, quant ML metrics, ensemble classifiers, `PureMLStrategy`, and PyTorch/Tree HPO endpoints are tested in:
- [`tests/test_web_engine_and_api.py`](../tests/test_web_engine_and_api.py)
- [`tests/test_v2_features.py`](../tests/test_v2_features.py)
- [`tests/test_v3_features.py`](../tests/test_v3_features.py)
- [`tests/test_ml_ensembles_and_pure_ml.py`](../tests/test_ml_ensembles_and_pure_ml.py)

```bash
.venv/bin/python -m unittest tests/test_web_engine_and_api.py tests/test_v2_features.py tests/test_v3_features.py tests/test_ml_ensembles_and_pure_ml.py -v
```
