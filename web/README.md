# Quant Backtester Web Application (`web/`)

Full-stack FastAPI + React/TypeScript web interface for configuring, streaming, sweeping, stress-testing, walk-forward optimizing, portfolio-combining, and comparing strategy backtests without writing code between runs.

---

## Architecture Overview

- **Clean OOP Engine Boundary:** The React UI sends JSON configurations to FastAPI (`web/backend/app.py`), which dispatches threaded background jobs (`BacktestJobManager`) with cooperative cancellation into `run_backtest(config) -> BacktestResult` ([`engine.py`](../Trading%20Strategies%20Backtesting%20System/engine.py)), `run_parameter_sweep(config)` ([`sweep.py`](../Trading%20Strategies%20Backtesting%20System/sweep.py)), `run_walk_forward_analysis()` ([`walk_forward.py`](../Trading%20Strategies%20Backtesting%20System/walk_forward.py)), `run_monte_carlo()` / `run_friction_stress()` ([`stress.py`](../Trading%20Strategies%20Backtesting%20System/stress.py)), and `run_portfolio_simulation()` ([`portfolio.py`](../Trading%20Strategies%20Backtesting%20System/portfolio.py)), streaming per-job and global progress over **Server-Sent Events (SSE)** (`allow_nan=False`).
- **Live & Paper:** `LiveMarketHub` multiplexes demand-driven quote/bar subscriptions over WebSocket with SSE fallback. `PaperTradingEngine` persists confirmed-close simulations and one-time trained, checksummed model artifacts; it never sends brokerage orders. Closing a browser does not stop a running paper session.
- **Provider and Replay:** `TradingViewProvider` and `MarketDataCache` supply exchange-qualified identities, seven supported intervals, immutable snapshots, calendar-aware timestamps/annualization, and complete replay input manifests. New ML runs use `purged_v2` with train-only transforms. See [data schemas, retention and recovery](../data/README.md).
- **Persistent SQLite Run & Job Store:** Completed backtests and background job records are persisted in a WAL-mode SQLite database at [`data/runs.db`](../data/README.md) via `RunHistoryStore` (`web/backend/history.py`). v1 stores provenance/replay references; opt-in v2 adds isolated paper ledgers. Model artifacts and ledger archives live beside the selected DB. Neither snapshots nor paper state belong in frontend local storage.

---

## Directory Structure

```text
web/
├── backend/
│   ├── app.py         # FastAPI app, REST/SSE endpoints, CORS & production static SPA serving
│   ├── jobs.py        # ThreadPoolExecutor job queue, SQLite job sync, cooperative cancel & global SSE feed
│   ├── history.py     # Thread-safe WAL SQLite persistence (runs + jobs tables) & multi-run diff builder
│   ├── live_manager.py # Ownership lock, shared subscriptions, closed-bar confirmation, recovery
│   ├── paper_engine.py # Persistent paper ledger, controls, artifacts and crash recovery
│   ├── paper_strategy.py # Warmup, train-once inference and reconciliation
│   └── schemas.py     # Pydantic validation (backtest, sweep, WFA, Monte Carlo, friction, portfolio, history)
└── frontend/
    ├── package.json   # React 19, TypeScript 5.7, Vite 6, lightweight-charts v5, lucide-react
    ├── vite.config.ts # Vite dev HTTP/WS proxy (/api -> 127.0.0.1:8000)
    └── src/
        ├── App.tsx                       # Workspace state (historical analysis, Live & Paper, Jobs)
        ├── api/liveWs.ts                 # Shared multiplexed WS client and fallback transport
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
            ├── LiveWatchlistBar.tsx           # Demand-driven quotes and stale/delay/capacity status
            ├── LivePaperView.tsx              # Paper controls, KPIs, charts, fills and export
            └── HistoryCompareView.tsx    # Saved runs sidebar, 2–4 run %/$ equity overlay & parameter diff
```

---

## FastAPI REST & SSE Endpoints (`web/backend/app.py`)

| Method & Path | Handler Role | Notes |
| :--- | :--- | :--- |
| `GET /api/health` | `health()` | Returns service/device, provider version, auth mode, delay note, live-enabled status and stream capacity. |
| `GET /api/datasets` | `api_datasets()` | Lists explicit legacy inputs, cached TradingView identities and watchlist symbols without conflating their sources. |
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
| `GET /api/symbols/search?q=...` | Symbol search | Exchange-qualified candidates; ambiguity requires user selection. |
| `WS /api/live/ws` | Shared live transport | Quote/bar subscribe and unsubscribe commands, plus `subscribe_paper` / `unsubscribe_paper`. |
| `GET /api/live/quotes/events?symbols=NASDAQ:AAPL` | Quote SSE fallback | Subscriber lifecycle and capacity errors remain explicit. |
| `GET /api/live/status` | Live diagnostics | Ownership, subscribers, drains, reconnects, invalid/duplicate events and delay. |
| `POST /api/paper/sessions` | Create paper session | Validates, warms up, trains once, publishes artifacts, commits and subscribes. |
| `GET /api/paper/sessions` | List sessions | Durable state summaries. |
| `GET /api/paper/sessions/{session_id}` | Session detail | Full ledger; bounded live updates do not replace detail/export. |
| `POST /api/paper/sessions/{session_id}/{action}` | Session control | `pause`, `resume`, `flatten`, `stop`, `flatten-and-stop`; conflicts return `409`. |
| `GET /api/paper/sessions/{session_id}/events` | Session SSE | `paper_update` fallback. |
| `DELETE /api/paper/sessions/{session_id}` | Safe deletion | Flat STOPPED/FAILED sessions only, no pending flatten; verified ledger archive precedes removal. |

---

## Running Locally

Install the exact Git-pinned binding and dependencies via the [root quickstart](../README.md#quickstart); the [approved wheel manifest](../docs/tradingview-rs/approved_wheels.json) records source, platform and checksums. The verified environment is `.venv-tv-migration` (CPython 3.14.7, pandas 3.0.3, PyTorch 2.15.0 on macOS arm64), not the original `.venv`.

### Production Bundle, Single Worker

Run from the repository root. Choose dedicated storage paths before app imports; this example uses disposable scratch state:

```bash
npm --prefix web/frontend ci
npm --prefix web/frontend run build
quant_workspace=$(mktemp -d "${TMPDIR:-/tmp}/quant-web.XXXXXX")
export QUANT_RUNS_DB_PATH="$quant_workspace/runs.db"
export QUANT_TV_CACHE_ROOT="$quant_workspace/tv_cache"
export MPLCONFIGDIR="$quant_workspace/matplotlib"
export XDG_CACHE_HOME="$quant_workspace/cache"
.venv-tv-migration/bin/uvicorn web.backend.app:app --host 127.0.0.1 --port 8000 --workers 1
```

FastAPI serves the built SPA and `/api` (HTTP, SSE and WS) together. A reverse proxy must forward WebSocket upgrades and avoid buffering SSE. One process owns `live_owner.lock`; multiple live workers conflict. `QUANT_LIVE_LOCK_PATH` explicitly overrides the lock location. `QUANT_DISABLE_LIVE=1` (or compatibility alias `QUANT_DISABLE_LIVE_TRADING=1`) disables live/paper operation for historical-only use. Never delete an active lock to bypass ownership.

### Development

Use the same isolated backend environment in terminal 1 with Uvicorn `--reload`; run `npm --prefix web/frontend run dev` in terminal 2. Vite on port 5173 proxies `/api`, including WS (`ws: true`), to `http://127.0.0.1:8000`. `VITE_API_TARGET` overrides this target. Dev StrictMode double-mount checks and production SPA checks are separate verification paths.

### Live and Paper Operations

- Start with an empty watchlist: no upstream socket opens before demand. Same-identity subscribers share streams. Four total connection slots normally leave three for streams and reserve one for historical recovery; capacity exhaustion is explicit (`STREAM_CAPACITY_EXCEEDED` / HTTP `429`). Idle subscriptions have a 15-second grace period.
- Quotes expose delay/stale status. The callback is authoritative; the companion iterator is drained without redispatch. Bars distinguish bootstrap, forming, finalized and late correction. Closure requires a later bar or verified historical completeness after calendar close; elapsed time alone is insufficient. Unconfirmed bars are retried then reported as `UNCONFIRMED_BAR_SKIPPED`. Extended/premarket/postmarket bars use historical polling. EOF/staleness reconnects include buffered gap recovery; late corrections do not create retroactive fills.
- Paper startup warms up and trains once. Historical execution defaults to `same_bar_close_legacy`; `next_bar_open` uses the following open across gaps and keeps a final signal pending. Paper `confirmed_close_live_quote` requires a valid fresh post-decision quote in an open session. Costs, spread, sizing and timing must match before claiming parity.
- Pause preserves holdings; flatten leaves PAUSED after execution. Stop with exposure and unsafe deletion return `409`; flatten-and-stop finishes only after a valid exit. No force bypass exists. Restart recovery defaults to PAUSED, validates artifacts/state and does not retrain; explicit auto-resume is opt-in. Interrupted flatten requires reconfirmation.
- **An unverified corporate-action revision pauses execution and preserves the ledger.** The pinned binding has no authoritative split/dividend events. Verified details are required to resume; even a manual exit may remain blocked indefinitely. Price-ratio inference and ledger rewriting are not supported recovery actions.

For persistent deployments, select durable paths rather than temporary ones. Back up the WAL-safe DB, immutable cache, paper models and archives together. See [schema/retention and rollback](../data/README.md#recovery-and-rollback). Test restores on copies. Live/paper rollback requires stopping the owner and preserving v2 state; do not drop tables or overwrite production data to use an earlier application.

---

## Tests

Backend engine, API validation, SQLite history & job queue CRUD, parameter sweeps, Walk-Forward Analysis, Monte Carlo/friction stress, portfolio simulation, market regimes, quant ML metrics, ensemble classifiers, `PureMLStrategy`, and PyTorch/Tree HPO endpoints are tested in:
- [`tests/test_web_engine_and_api.py`](../tests/test_web_engine_and_api.py)
- [`tests/test_v2_features.py`](../tests/test_v2_features.py)
- [`tests/test_v3_features.py`](../tests/test_v3_features.py)
- [`tests/test_ml_ensembles_and_pure_ml.py`](../tests/test_ml_ensembles_and_pure_ml.py)

```bash
.venv-tv-migration/bin/python -m unittest tests/test_web_engine_and_api.py tests/test_v2_features.py tests/test_v3_features.py tests/test_ml_ensembles_and_pure_ml.py -v
```


Migration coverage also includes `tests/test_live_streaming.py`, `tests/test_paper_trading_and_parity.py`, `tests/test_paper_accounting.py`, `tests/test_paper_rollover.py`, and the Phase 2–6 browser smoke scripts. Set the four disposable storage variables before **any** test import. The isolation-aware runner and release gates are described in [root verification guidance](../README.md#verification--test-suites).

The [Phase 5](../docs/tradingview-rs/phase-5-verification-report.md) and [Phase 6](../docs/tradingview-rs/phase-6-verification-report.md) reports are historical evidence for their named commits. Paper browser scenarios use mocked REST/WS/SSE; they do not establish a working live upstream. Live integration, final Phase 7 browser acceptance, prefetch coverage and performance measurements require separate recorded evidence. No fully green release is claimed by this README.
