# Quant Backtester & ML Market Regime Classifier

<p align="center">
  <strong>Object-Oriented Trading Simulation Engine · NumPy, Tree Ensembles (XGBoost / LightGBM / Random Forest), Soft-Voting &amp; PyTorch Classifiers · Interactive Full-Stack Quant Workbench</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.14.7_verified-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.14.7 verified">
  <img src="https://img.shields.io/badge/XGBoost_%26_LightGBM-Ensembles-10B981?style=flat-square" alt="XGBoost & LightGBM">
  <img src="https://img.shields.io/badge/PyTorch-2.15.0-EE4C2C?style=flat-square&logo=pytorch&logoColor=white" alt="PyTorch 2.15.0">
  <img src="https://img.shields.io/badge/FastAPI-0.115%2B-009688?style=flat-square&logo=fastapi&logoColor=white" alt="FastAPI">
  <img src="https://img.shields.io/badge/React_19-TypeScript-3178C6?style=flat-square&logo=typescript&logoColor=white" alt="React + TypeScript">
  <img src="https://img.shields.io/badge/Lightweight_Charts-v5-131722?style=flat-square" alt="Lightweight Charts v5">
</p>

An end-to-end quantitative research and strategy evaluation platform that pairs a modular Python OOP backtesting engine (`MACrossover`, `RSIMeanReversion`, `MLHybridStrategy`, and standalone `PureMLStrategy`) with a stationary feature pipeline, `10` regime classifiers spanning pure-NumPy `LogisticRegression`, tree ensembles (`XGBoost`, `LightGBM`, `Random Forest`), a customizable mixed `Soft-Voting Meta-Ensemble`, and five PyTorch deep learning architectures (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`), backed by a FastAPI + React/TypeScript workbench with persistent SQLite jobs, walk-forward analysis, Monte Carlo and friction stress tests, portfolio construction, ML diagnostics, shared live WebSocket/SSE feeds, and persistent paper simulation.

---

## Current Architecture and Verification Status

Historical acquisition uses the shared `TradingViewProvider` → `MarketDataCache` path, backed by the exact `tradingview-rs` source pin below. Exchange-qualified identities, immutable Parquet snapshots and replay manifests carry through backtests, sweeps, walk-forward analysis, saved history and paper warmup. Supported bars are `1m`, `5m`, `15m`, `1h`, `4h`, `1D` and `1W`; calendars handle sessions, DST, holidays and early closes. `3h` is deliberately rejected because of an upstream interval mapping defect.

New ML runs default to `purged_v2`, train-only transforms and sealed test selection, with `basic` 4, `extended` 14, `macro` 18 and `full_quant` 24 features. Missing flags are opt-in. Frozen notebook results below use `LEGACY:SPY_5Y` and `legacy_v1`; their row counts and scores do not describe the migrated default. `LEGACY_CSV:SPY` and `AMEX:SPY` are separate datasets.

Live & Paper shares demand-driven upstream subscriptions. Run one Uvicorn worker; `QUANT_DISABLE_LIVE=1` disables live and paper operation. Paper fills require confirmed closed bars and eligible post-decision quotes, with transactional ledger/state persistence and checksummed model artifacts. **Unverified corporate-action revisions pause the session and preserve its ledger.** The pinned binding lacks authoritative split/dividend events, so safe resumption can remain blocked indefinitely; do not infer adjustments from price ratios.

[Phase 5 evidence](docs/tradingview-rs/phase-5-verification-report.md) and [Phase 6 evidence](docs/tradingview-rs/phase-6-verification-report.md) record their own approved commits and limitations. Phase 7 release verification is separate: this documentation update does not establish a fully green release, live integration, dataset-prefetch coverage or measured performance. See [data contracts, retention and recovery](data/README.md) and [web operations](web/README.md).

## Key Research & Engineering Highlights

- **Historical Notebook: Out-of-Sample ML Regime Gating (`240` Test Days on `SPY`, `2025-09-11` → `2026-08-25`):**
  - Pure-NumPy `LogisticRegression` (`basic` 4 features) reaches **83.75% accuracy** (F1 `0.905`) vs. the **80.83%** Always-Bullish baseline; expanding to `14` stationary features (`extended`) reaches **85.42% accuracy** (F1 `0.914`).
  - Filtering `MACrossover` (`20/50`) with the 4-feature NumPy regime classifier via `MLHybridStrategy` increases 240-day return from **13.72% → 16.96%**, raises annualized Sharpe Ratio from **1.27 → 1.54**, and reduces maximum drawdown from **5.05% → 4.47%** (roughly half of Buy & Hold's `8.88%` drawdown).
  - Across five PyTorch architectures benchmarked through the same `DeepRegimeClassifier` interface, sequence models (`LSTM`, `GRU`, `1D-CNN`) achieve **18.39%–22.18%** hybrid return and **1.62–1.87** Sharpe Ratio on the same test window.
- **Full-Stack Quantitative Workbench (`web/`):**
  - **Clean Boundary:** The FastAPI backend passes a single JSON config dictionary into `run_backtest(config) -> BacktestResult` ([`engine.py`](Trading%20Strategies%20Backtesting%20System/engine.py)) and `run_parameter_sweep(config)` ([`sweep.py`](Trading%20Strategies%20Backtesting%20System/sweep.py)), keeping the OOP Python simulation engine completely decoupled from the UI.
  - **Market Data and Replay:** Keeps explicit local CSV/Parquet compatibility and frozen [`SPY_5_years`](Trading%20Strategies%20Backtesting%20System/SPY_5_years) distinct from TradingView symbols. Remote requests publish checksummed immutable snapshots with identity-bound manifests; exact replay validates the full input graph. Cache hits avoid acquisition, while latest requests may refresh.
  - **Standalone `PureMLStrategy` & Ensemble Classifiers:** Supports direct Long/Cash trading off smoothed `P(Bull)` hysteresis bands (`entry_threshold >= exit_threshold`) without a technical rule base (`PureMLStrategy`), alongside `XGBoost` (`scale_pos_weight` + Val early stopping), `LightGBM`, `Random Forest`, and customizable **Soft-Voting Meta-Ensembles** blending `2+` tabular or PyTorch members via Equal or zero-leakage Validation-AUC weights.
  - **Strict Validation & Quantitative Risk Analytics (`v3`):** Supports **Walk-Forward Analysis (WFA)** (rolling/expanding optimization folds with purge gap and Walk-Forward Efficiency), **Monte Carlo Tail-Risk Simulation** (`500–10,000` trade/block-bootstrap paths with `VaR 95%`, `CVaR 95%`, and DD distributions), **Friction Stress-Testing** (breakeven cost decay + Commission × Slippage matrix), **Market Regime Breakdown** (Wilder ADX(14) + realized volatility attribution), **Multi-Strategy Portfolio Builder** (Equal, Inverse-Vol, and Custom weighting with correlation & risk contribution), **Quant ML Diagnostics** (train-only Pearson correlation heatmap, Spearman Rank `IC`, `Q1→Q5` spread, Calibration `ECE`, `MCC`, native gain share & permutation importance), **Toggleable PyTorch & Tree HPO** (`55/12/13/5d/20`), and a persistent SQLite **Jobs Queue** with cooperative cancellation.

---

## Web Application Showcase

<table>
  <tr>
    <td width="50%">
      <strong>Backtest Workbench — Candlestick Signals &amp; Synchronized Charts</strong><br>
      <sub>6-KPI strip, Buy &amp; Hold equity comparison, Drawdown curve, and Candlestick/Volume chart with SMA overlays and BUY/SELL markers.</sub>
      <br><br>
      <img src="docs/images/backtest-candlestick-signals.png" alt="Backtest Candlestick & Equity Signals">
    </td>
    <td width="50%">
      <strong>ML Regime Hybrid — Bullish Probability &amp; Causal Threshold</strong><br>
      <sub>Synchronized candlestick chart with BUY/SELL transitions and bottom panel plotting rolling <code>P(Bull)</code> against the active cutoff.</sub>
      <br><br>
      <img src="docs/images/ml-hybrid-signals.png" alt="ML Hybrid Bullish Probability Signals">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>2D Parameter Sweep Heatmap &amp; Plateau Robustness</strong><br>
      <sub>Up to 144-cell grid search with metric switcher, grayed invalid combinations, hover readout, and Top-5 Neighbor Sharpe (<code>Nb SR</code>) ranking.</sub>
      <br><br>
      <img src="docs/images/parameter-sweep-heatmap.png" alt="2D Parameter Sweep Heatmap">
    </td>
    <td width="50%">
      <strong>SQLite Run History &amp; Side-by-Side Comparison</strong><br>
      <sub>Persistent <code>data/runs.db</code> log comparing 2–4 runs in normalized <code>Return (%)</code> or <code>Equity ($)</code> with highlighted parameter diffs.</sub>
      <br><br>
      <img src="docs/images/history-compare-dark.png" alt="History & Compare View">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Walk-Forward Cross-Validation Diagnostics</strong><br>
      <sub>Expanding or rolling chronological folds with embargo purge gap, reporting per-fold ML metrics and out-of-sample trading results.</sub>
      <br><br>
      <img src="docs/images/walk-forward-cv.png" alt="Walk-Forward Cross-Validation">
    </td>
    <td width="50%">
      <strong>Separated-Set PyTorch HPO Leaderboard</strong><br>
      <sub>Toggleable 6-trial (Quick) or 12-trial (Thorough) hyperparameter search ranked on an isolated <code>Tune</code> split while keeping <code>Test</code> untouched.</sub>
      <br><br>
      <img src="docs/images/pytorch-hpo-leaderboard.png" alt="PyTorch HPO Leaderboard">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Walk-Forward Analysis (`Walk-forward`)</strong><br>
      <sub>Rolling/expanding IS optimization or per-fold ML retraining with purge gap, stitched OOS equity curve, WFE KPI, and IS vs. OOS Sharpe bars.</sub>
      <br><br>
      <img src="docs/images/walk-forward-analysis.png" alt="Walk-Forward Analysis">
    </td>
    <td width="50%">
      <strong>Multi-Strategy Portfolio Builder (`Portfolio`)</strong><br>
      <sub>Combines 2–6 saved runs with Equal, Inverse-Vol, or Custom weighting, rebalancing schedules, pairwise correlation matrix, and risk contribution.</sub>
      <br><br>
      <img src="docs/images/portfolio-builder.png" alt="Multi-Strategy Portfolio Builder">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Monte Carlo Tail-Risk Simulator</strong><br>
      <sub>Trade bootstrap, trade permutation, and daily block-bootstrap percentile equity fans (<code>P5–P95</code>), max drawdown histogram, and <code>VaR</code>/<code>CVaR 95%</code>.</sub>
      <br><br>
      <img src="docs/images/monte-carlo-simulation.png" alt="Monte Carlo Simulation">
    </td>
    <td width="50%">
      <strong>Friction Stress-Testing &amp; Breakeven Heatmap</strong><br>
      <sub>Cached-signal decay curve with <code>0% Return</code> / <code>0 Alpha</code> breakeven bps alongside a 5×5 Commission (%) × Slippage (bps) grid.</sub>
      <br><br>
      <img src="docs/images/friction-stress-testing.png" alt="Friction Stress Testing">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Market Regime Breakdown (`ADX` &amp; Volatility)</strong><br>
      <sub>Synchronized regime timeline ribbon, 4-quadrant <code>Bull/Bear × Quiet/Volatile</code> matrix, and trend/volatility attribution tables.</sub>
      <br><br>
      <img src="docs/images/regime-breakdown.png" alt="Market Regime Breakdown">
    </td>
    <td width="50%">
      <strong>Quant ML Diagnostics &amp; Feature Collinearity</strong><br>
      <sub>Spearman Rank <code>IC</code>, <code>Q1→Q5</code> spread, Calibration <code>ECE</code>, <code>MCC</code>, PyTorch permutation importance, and train-only Pearson correlation heatmap.</sub>
      <br><br>
      <img src="docs/images/ml-quant-diagnostics.png" alt="Quant ML Diagnostics">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Train-Only Pearson Feature Correlation Heatmap</strong><br>
      <sub>Flags high-collinearity feature pairs (<code>|r| &gt;= 0.75</code>) strictly on the training split with interactive cell inspection.</sub>
      <br><br>
      <img src="docs/images/ml-feature-correlation.png" alt="ML Feature Correlation Heatmap">
    </td>
    <td width="50%">
      <strong>Persistent Background Jobs Drawer</strong><br>
      <sub>SQLite-backed queue with live global SSE updates, cancel controls, and one-click jump-to-result across backtests, sweeps, WFA, and stress runs.</sub>
      <br><br>
      <img src="docs/images/background-jobs-drawer.png" alt="Background Jobs Drawer">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Pure ML Regime (`PureMLStrategy`) &amp; Hysteresis Entry/Exit</strong><br>
      <sub>Direct Long/Cash trading driven by smoothed <code>P(Bull)</code> crossing green <code>Entry</code> and red <code>Exit</code> hysteresis thresholds with XGBoost.</sub>
      <br><br>
      <img src="docs/images/pureml-xgb-signals.png" alt="PureMLStrategy XGBoost Entry and Exit Signals">
    </td>
    <td width="50%">
      <strong>Separated-Set Tree HPO &amp; Boosting Convergence</strong><br>
      <sub>4-way chronological split (<code>Train / Val / Tune / 5d Purge / Test</code>), Confusion Matrix, and XGBoost round-by-round logloss convergence.</sub>
      <br><br>
      <img src="docs/images/pureml-xgb-hpo.png" alt="Tree Ensemble HPO and Boosting Loss Convergence">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Soft-Voting Meta-Ensemble Breakdown</strong><br>
      <sub>Mix 2+ tabular or PyTorch models with Validation-AUC or Equal weights, agreement rate, pairwise correlation, and per-member AUC/F1.</sub>
      <br><br>
      <img src="docs/images/voting-ensemble-breakdown.png" alt="Soft-Voting Meta-Ensemble Member Breakdown">
    </td>
    <td width="50%">
      <strong>Pure ML 2D Hysteresis Threshold Sweep (`LightGBM`)</strong><br>
      <sub>Sweeps <code>entry_threshold</code> &times; <code>exit_threshold</code> with invalid combinations (<code>exit &gt; entry</code>) masked automatically.</sub>
      <br><br>
      <img src="docs/images/pureml-sweep-hysteresis.png" alt="PureML LightGBM Hysteresis Sweep">
    </td>
  </tr>
</table>

<details>
<summary>View Light Mode UI Screenshot</summary>
<br>
<img src="docs/images/backtest-light-mode.png" alt="Quant Backtester Light Mode">
</details>

---

## System Architecture

```mermaid
flowchart LR
    DATA["Market Data<br/>Immutable TradingView snapshots<br/>Explicit legacy CSV / Parquet"] --> DP["DataPipeline<br/>pipeline.py"]

    DP --> ST["Technical Strategies<br/>MACrossover / RSIMeanReversion<br/>strategy.py"]
    DP --> ML_PIPE["Feature &amp; Split Pipeline<br/>4F / 14F / 18F / 24F<br/>Purged splits · Train-only transforms · WF-CV"]

    ML_PIPE --> NUMPY_ML["NumPy LogisticRegression<br/>From-scratch BCE + GD<br/>LogisticRegression.py"]
    ML_PIPE --> TREE_ML["Tree Ensembles<br/>XGBoost · LightGBM · Random Forest<br/>ensemble_models.py + hpo.py"]
    ML_PIPE --> TORCH_ML["PyTorch DeepRegimeClassifier<br/>MLP, LSTM, GRU, 1D-CNN, Transformer<br/>torch_models.py + hpo.py"]

    NUMPY_ML --> VOTE["Soft-Voting Meta-Ensemble<br/>Equal / Val-AUC Blend"]
    TREE_ML --> VOTE
    TORCH_ML --> VOTE

    ST --> HYB["MLHybridStrategy<br/>Two-Key Trend + Regime Gate"]
    NUMPY_ML --> HYB
    TREE_ML --> HYB
    TORCH_ML --> HYB
    VOTE --> HYB

    NUMPY_ML --> PURE["PureMLStrategy<br/>Hysteresis Entry &gt;= Exit"]
    TREE_ML --> PURE
    TORCH_ML --> PURE
    VOTE --> PURE

    ST --> BT["Backtest Simulation<br/>Close / next-open fills + Costs + Sizing<br/>backtester.py"]
    HYB --> BT
    PURE --> BT

    BT --> ENG["Application Boundary<br/>engine.py &amp; sweep.py"]
    ENG --> V3["V3 Analytics &amp; Risk<br/>walk_forward.py · stress.py · regimes.py<br/>portfolio.py · ml_metrics.py"]
    ENG --> API["FastAPI + Global SSE + SQLite WAL<br/>web/backend/app.py &amp; runs.db"]
    V3 --> API
    API --> UI["React + TypeScript + Lightweight Charts v5<br/>Historical analysis · Live &amp; Paper · Jobs"]
    LIVE["Shared live hub<br/>Demand-driven WS / SSE and confirmed bars"] --> PAPER["Persistent paper simulation<br/>Train-once model + Atomic ledger"]
    LIVE --> API
    PAPER --> API
    DP --> PAPER
```

---

## Core Modules & Capabilities

| Component | Documentation | Responsibility |
| :--- | :--- | :--- |
| **Backtesting, Stress & Portfolio Engine** | [`Trading Strategies Backtesting System/`](Trading%20Strategies%20Backtesting%20System/README.md) | `DataPipeline` (TradingView/explicit CSV), `tv_provider.py`, `tv_cache.py`, `tv_symbols.py`, `market_calendar.py`, OOP `Strategy` hierarchy (`MACrossover`, `RSIMeanReversion`, `MLHybridStrategy`, `PureMLStrategy`), `Backtest` simulator (commission/slippage, OHLCV & trade DataFrames), `engine.py` (`run_backtest`, schemas, caching, `JobCancelledError`), `sweep.py` (2D grid search), `walk_forward.py` (rolling/expanding WFA), `stress.py` (Monte Carlo & friction sweeps), `regimes.py` (`ADX`/volatility regimes), `portfolio.py` (multi-strategy combination), and `ml_metrics.py` (quant ML diagnostics). |
| **ML, Ensemble & PyTorch Suite** | [`Market_Regime_Prediction/`](Market_Regime_Prediction/README.md) | `Pipeline` (stationary 4F/14F/18F/24F features, mode-aware forward labels, purged chronological splitters, zero-leakage Z-score scaling, `create_sequences`), pure-NumPy `LogisticRegression`, `ensemble_models.py` (`TreeRegimeClassifier` for `XGBoost`/`LightGBM`/`Random Forest`, `SoftVotingRegimeEnsemble`), PyTorch `DeepRegimeClassifier` (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`), `hpo.py` (cancellable separated-set PyTorch & Tree HPO), and Matplotlib diagnostics (`visualizations.py`). |
| **Full-Stack Web UI & API** | [`web/`](web/README.md) | FastAPI REST + global/per-job Server-Sent Events (SSE), WAL SQLite run & job persistence (`RunHistoryStore`), cooperative job cancellation (`BacktestJobManager`), schema-driven React 19 UI with Dark/Light modes, `LiveMarketHub`, and `PaperTradingEngine` with a Live & Paper dashboard. |
| **Market Data, Run & Job Store** | [`data/`](data/README.md) | Immutable TradingView snapshots/manifests, explicit legacy CSV/Parquet inputs, network prefetch CLI ([`scripts/fetch_data.py`](scripts/fetch_data.py)), and local WAL SQLite history + background jobs database (`data/runs.db`, gitignored). |
| **Deep Technical Reference** | [`PROJECT_OVERVIEW.md`](PROJECT_OVERVIEW.md) | Mathematical derivations, array-shape traces, technical Q&A, and full Python/PyTorch primer. |

---

## Benchmark Summary (`SPY`, Initial Capital `$100,000`)

These preserved historical benchmark figures use the frozen CSV and `legacy_v1`/legacy close-execution assumptions. They are not fresh `AMEX:SPY` or `purged_v2` results. All quantitative benchmark figures below come from the executed experiments in [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) under zero-commission baseline settings (`commission=0.0`, `slippage=0.0`).

### 1. Standalone 5-Year Backtest (`2021-09-02` → `2026-09-01`, `1,254` Trading Days)

| Strategy | Total Return | Sharpe Ratio | Max Drawdown | Win Rate | Profit Factor |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY` baseline) | 79.85% | — | — | — | — |
| Dual MA Crossover (`20/50`) | 18.54% | 0.3623 | -28.80% | 50.00% | 1.6409 |
| RSI Mean Reversion (`14d`, `30/70`) | 32.48% | 0.4903 | -18.85% | 76.92% | 3.0821 |

### 2. Out-of-Sample Hybrid & PyTorch Comparison (`2025-09-11` → `2026-08-25`, `240` Test Days)

Always-Bullish majority baseline accuracy on the `240`-day test set: **`80.83%`**. Sequence models consume `20`-day rolling windows across `14` stationary features (`65% / 15% / 20%` split = `780 / 180 / 240` days).

| Strategy / Regime Model | Class. Accuracy | F1 | ROC-AUC | Portfolio Return | Sharpe Ratio | Max Drawdown | Total Trades\* |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY` benchmark) | — | — | — | 17.76% | 1.39 | 8.88% | 1 |
| Dual MA Crossover (`20/50`) | — | — | — | 13.72% | 1.27 | 5.05% | 2 |
| RSI Mean Reversion (`14d`, `30/70`) | — | — | — | 8.92% | 1.50 | 4.55% | 2 |
| Hybrid + `LogisticRegression` (`4F`, NumPy) | 83.75% | 0.905 | 0.856 | 16.96% | 1.54 | **4.47%** | 3 |
| Hybrid + `LogisticRegression` (`14F`, NumPy) | **85.42%** | **0.914** | 0.876 | 16.96% | 1.54 | **4.47%** | 3 |
| Hybrid + `MLP` (PyTorch) | 83.33% | 0.894 | 0.861 | 7.85% | 0.84 | 7.44% | 8 |
| Hybrid + `LSTM` (PyTorch) | 84.17% | 0.907 | **0.885** | 18.39% | 1.62 | 4.75% | 4 |
| Hybrid + `GRU` (PyTorch) | 83.75% | 0.898 | 0.870 | 19.74% | 1.84 | 4.49% | 7 |
| Hybrid + `1D-CNN` (PyTorch) | 82.08% | 0.898 | 0.736 | **22.18%** | **1.87** | 5.05% | 2 |
| Hybrid + `Transformer` (PyTorch) | 82.50% | 0.896 | 0.852 | 16.23% | 1.48 | 5.97% | 5 |

<sub>\*<code>Total Trades</code> counts closed round-trips plus any open mark-to-market position at window end. Because the benchmark spans one 240-day period on a single asset with low trade count, treat the multi-architecture comparison as exploratory rather than statistically conclusive.</sub>

---

## Quickstart

### Prerequisites and Binding Pin

- The recorded migration environment is **CPython 3.14.7, pandas 3.0.3, PyTorch 2.15.0 on macOS arm64**. The older `.venv` remains separate. Other platform builds are not established by this local evidence.
- Node.js 18+ and npm build the React/Vite frontend. Use the committed lockfile.
- Rust/Cargo, CMake and a platform C toolchain are needed for the pinned source build. [Approved wheel provenance](docs/tradingview-rs/approved_wheels.json) records `tradingview-rs 0.4.7`, source `5794fe4a6f0cfc94383d588f59a389b2ab193389`, subdirectory `crates/tradingview-py`. This is an exact Git requirement, not a floating published-version assumption.
- The approved local wheel is `tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl`, SHA-256 `c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec`. The independent Git-install route has a different recorded wheel hash. Verify the route against the manifest; do not assume byte-identical builds across platforms.

### 1. Install and Build

From the repository root, create the migration environment only if it does not already exist; leave the original `.venv` intact:

```bash
python3.14 -m venv .venv-tv-migration
source .venv-tv-migration/bin/activate
python -m pip install -r requirements.txt
npm --prefix web/frontend ci
npm --prefix web/frontend run build
```

`requirements.txt` supplies the exact binding pin. The historical [Phase 0 environment spec](requirements-migration-phase0.txt) records the original verification setup; use the current runtime requirements for installation. The manifest records the macOS deployment target `11.0` and a locked maturin build without `PYO3_USE_ABI3_FORWARD_COMPATIBILITY`.

### 2. Start a Scratch Workbench

Set storage paths **before app imports**: startup may initialize SQLite and apply v1; paper use opts into v2. This example uses a fresh temporary workspace, not an existing ledger:

```bash
quant_workspace=$(mktemp -d "${TMPDIR:-/tmp}/quant-workbench.XXXXXX")
export QUANT_RUNS_DB_PATH="$quant_workspace/runs.db"
export QUANT_TV_CACHE_ROOT="$quant_workspace/tv_cache"
export MPLCONFIGDIR="$quant_workspace/matplotlib"
export XDG_CACHE_HOME="$quant_workspace/cache"
.venv-tv-migration/bin/uvicorn web.backend.app:app --host 127.0.0.1 --port 8000 --workers 1
```

Open `http://127.0.0.1:8000`. For durable use, choose dedicated persistent paths and back up the database, cache and paper artifacts together; see [operations and rollback](data/README.md#recovery-and-rollback). Set `TV_AUTH_TOKEN` or `TV_COOKIES_JSON` in the process environment when needed; [.env.example](.env.example) documents configuration names. Never put credentials in CLI arguments, exported evidence or commits. Anonymous feeds may be delayed.

For development, use the same storage environment with Uvicorn `--reload` in one terminal and `npm --prefix web/frontend run dev` in another. Vite proxies `/api` including WebSockets to port 8000; `VITE_API_TARGET` overrides the backend target. `QUANT_DISABLE_LIVE=1` enables historical-only operation.

### 3. Prefetch and Research

Prefetch is a **network acquisition**, after which retained inputs can support offline replay. It preserves successful acquisitions and exits nonzero on partial failure:

```bash
.venv-tv-migration/bin/python scripts/fetch_data.py \
  --tickers AMEX:SPY NASDAQ:AAPL NASDAQ:NVDA NASDAQ:AMZN NASDAQ:GOOGL NASDAQ:TSLA \
  --start 2021-09-02 --end 2026-09-01 --intervals 1D 1h \
  --adjustment dividends --session regular --with-fundamentals --with-calendar \
  --format parquet --out-dir ./exports --json
```

Exports are optional and separate from immutable cache storage. Review per-symbol coverage, checksums and degraded/unsupported fundamentals; a command example is not proof of complete five-year or hourly coverage. See [CLI details](data/README.md#prefetch-and-explicit-exports).

For the preserved notebook, keep the same isolated environment and launch from the strategy directory:

```bash
cd "Trading Strategies Backtesting System"
../.venv-tv-migration/bin/jupyter notebook TradingNotebook.ipynb
```

---

## Verification & Test Suites

Verification is commit-specific. The [Phase 6 closeout](docs/tradingview-rs/phase-6-verification-report.md) records 508 offline passes, 77 browser scenarios, both baselines and isolated legacy regressions on its approved candidate; its M2 harness SyntaxError prevented an entirely green release. Those historical counts do not certify the current Phase 7 tree. Live integration was separately skipped, and paper browser checks used mocked transports.

Use disposable storage variables as above before importing test modules. The [isolation-aware runner](scripts/run_all_tests.py) supports separate `--phase0-only`, `--phase1-only`, `--phase2-only`, `--phase4-only`, `--phase5-only` and `--phase6-only` runs, plus `--existing-only --workspace-mode both` for unit/API, four-tier E2E and five standalone harnesses. Phase 3 calendar tests, compatibility and gap replays, dual baselines, frontend build and browser acceptance remain required independent checks. Inspect suite exits, discovery counts and `regression_delta`, not only the wrapper exit status. Check the current runner's `--help` before use; live integration uses separate opt-in `LIVE_TV_TESTS=1`.

For the full offline run, activate a clean environment with the pinned provider, set the scratch paths above and run the following from the repository root. The browser runner needs the built frontend and a Playwright browser.

```bash
python -m pip install playwright
python -m playwright install chromium
python scripts/run_all_tests.py --timeout 1200 --json-out "$quant_workspace/offline.json"
python tests/e2e_browser/test_workbench_browser.py --json-out "$quant_workspace/browser.json"
```

M3 uses production device selection and checks exact GRU refit repeatability on the selected device. On macOS arm64 with Torch 2.15.0 the seeded Apple GPU and CPU runs differ. Forced CPU execution scored 0.84827, below the unchanged 0.85 ROC-AUC gate. A passing Apple GPU result does not establish CPU parity.

Baseline A is frozen `LEGACY:SPY_5Y` + `legacy_v1`; Baseline B is pinned `AMEX:SPY` + the recorded migrated policy. Do not regenerate fixtures or widen tolerances to pass. Phase 7 release acceptance additionally requires a clean environment without the retired provider package, all 16 planned browser scenarios in dev/production as applicable, separate live prefetch and measured benchmarks; see [the plan §12–13](docs/tradingview-rs/tradingview_rs_migration_plan.md).

---

## Repository Structure

```text
Quantitative-Trading-Backtester-ML-Market-Regime-Classifier/
├── Trading Strategies Backtesting System/   # OOP engine, strategies, decoupled UI facade & V3 quant modules
│   ├── pipeline.py                          # DataPipeline: shared TradingView cache / explicit legacy CSV
│   ├── strategy.py                          # Strategy base class, MACrossover, RSIMeanReversion, MLHybridStrategy, PureMLStrategy
│   ├── backtester.py                        # Backtest simulator (commission/slippage, OHLCV & trade DataFrames)
│   ├── engine.py                            # BacktestResult, on-demand ticker cache, unified 10-model ML/CV/HPO facade
│   ├── sweep.py                             # 2D parameter grid sweep engine (including PureML hysteresis sweeps)
│   ├── walk_forward.py                      # Rolling/expanding Walk-Forward Analysis (WFA) with purge gap
│   ├── stress.py                            # Monte Carlo simulator & cached-signal friction stress testing
│   ├── regimes.py                           # Wilder ADX(14) + volatility market regime attribution
│   ├── portfolio.py                         # Multi-strategy portfolio builder, correlation & risk contribution
│   ├── ml_metrics.py                        # Feature correlation, Spearman IC, calibration ECE & permutation importance
│   ├── TradingNotebook.ipynb                # Executed 6-chapter Jupyter research notebook
│   ├── SPY_5_years                          # Cached 5-year daily SPY CSV (1,254 trading days)
│   └── README.md
├── Market_Regime_Prediction/                # Feature pipeline, NumPy LogisticRegression, Ensembles, PyTorch & HPO
│   ├── preprocessing_pipeline.py            # Pipeline: 4F/14F/18F/24F, purged splits, saved inference
│   ├── LogisticRegression.py                # Pure-NumPy LogisticRegression (balanced BCE loss & gradient descent)
│   ├── ensemble_models.py                   # TreeRegimeClassifier (XGBoost, LightGBM, RF) & SoftVotingRegimeEnsemble
│   ├── torch_models.py                      # MLP, LSTM, GRU, 1D-CNN, Transformer & DeepRegimeClassifier wrapper
│   ├── hpo.py                               # Seeded PyTorch & Tree HPO sampler/evaluator on separated Tune split
│   ├── visualizations.py                    # Matplotlib/NumPy EDA, diagnostics & portfolio plots
│   └── README.md
├── web/                                     # FastAPI + React/TypeScript + live/paper simulation
│   ├── backend/                             # app, jobs, schemas, history, live_manager, paper_engine, paper_strategy
│   ├── frontend/                            # React 19, TypeScript, Vite 6, Lightweight Charts v5
│   └── README.md
├── data/                                    # Immutable tv_cache/, legacy CSVs, SQLite, paper models/archives
├── scripts/fetch_data.py                    # Network prefetch, optional explicit CSV/Parquet exports
├── docs/images/                             # Verified UI screenshots for documentation
├── tests/                                   # Unit/API, 4-tier E2E, harnesses, migration, live & paper tests
├── requirements.txt                         # Core Python, ML, and PyTorch dependencies
├── requirements-web.txt                     # FastAPI, Uvicorn, Pydantic dependencies
├── PROJECT_OVERVIEW.md                      # In-depth technical reference & mathematical walkthrough
└── README.md
```

---

## Sources, References & Credits

- **Market Data:** [TradingView Rust/Python binding](https://github.com/vnquants/tradingview-rs) at the exact source pin in [approved_wheels.json](docs/tradingview-rs/approved_wheels.json), with explicit adjustment/session provenance. Frozen local CSVs remain independent historical research inputs.
- **Technical Indicators:** RSI based on J. Welles Wilder Jr., *New Concepts in Technical Trading Systems* (1978, adapted with 14-day simple moving averages in NumPy); Dual SMA Crossover (`20/50`) and MACD (`12/26/9` EMA, Gerald Appel).
- **ML & Deep Learning:** Binary Logistic Regression gradient descent implemented from scratch in NumPy (`class_weight='balanced'` via `0.5 / p_c`); gradient-boosted trees and bagging ensembles via [XGBoost](https://xgboost.readthedocs.io/), [LightGBM](https://lightgbm.readthedocs.io/), and [scikit-learn](https://scikit-learn.org/); Transformer sinusoidal positional encoding follows Vaswani et al., *"Attention Is All You Need"* (2017).
- **Stack:** [NumPy](https://numpy.org/), [Pandas](https://pandas.pydata.org/), [PyTorch](https://pytorch.org/), [Matplotlib](https://matplotlib.org/), [FastAPI](https://fastapi.tiangolo.com/), [React](https://react.dev/), [TypeScript](https://www.typescriptlang.org/), and [TradingView Lightweight Charts](https://www.tradingview.com/lightweight-charts/).
