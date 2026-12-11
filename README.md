# Quant Backtester & ML Market Regime Classifier

<p align="center">
  <strong>Object-Oriented Trading Simulation Engine · From-Scratch NumPy &amp; PyTorch Regime Classifiers · Interactive Full-Stack Quant Workbench</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.12+">
  <img src="https://img.shields.io/badge/PyTorch-2.2%2B-EE4C2C?style=flat-square&logo=pytorch&logoColor=white" alt="PyTorch 2.2+">
  <img src="https://img.shields.io/badge/FastAPI-0.115%2B-009688?style=flat-square&logo=fastapi&logoColor=white" alt="FastAPI">
  <img src="https://img.shields.io/badge/React_19-TypeScript-3178C6?style=flat-square&logo=typescript&logoColor=white" alt="React + TypeScript">
  <img src="https://img.shields.io/badge/Lightweight_Charts-v5-131722?style=flat-square" alt="Lightweight Charts v5">
</p>

An end-to-end quantitative research and strategy evaluation platform that pairs a modular Python OOP backtesting engine with a stationary feature pipeline, a from-scratch pure-NumPy `LogisticRegression` classifier, five PyTorch deep learning architectures (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`), and a FastAPI + React/TypeScript web application (`v3`) featuring live SSE streams, persistent SQLite job queues with cooperative cancellation, candlestick trade markers, parameter sweep heatmaps, walk-forward analysis, Monte Carlo & friction stress-testing, market regime attribution, multi-strategy portfolio construction, and quant ML diagnostics.

---

## Key Research & Engineering Highlights

- **Out-of-Sample ML Regime Gating (`240` Test Days on `SPY`, `2025-09-11` → `2026-08-25`):**
  - Pure-NumPy `LogisticRegression` (`basic` 4 features) reaches **83.75% accuracy** (F1 `0.905`) vs. the **80.83%** Always-Bullish baseline; expanding to `14` stationary features (`extended`) reaches **85.42% accuracy** (F1 `0.914`).
  - Filtering `MACrossover` (`20/50`) with the 4-feature NumPy regime classifier via `MLHybridStrategy` increases 240-day return from **13.72% → 16.96%**, raises annualized Sharpe Ratio from **1.27 → 1.54**, and reduces maximum drawdown from **5.05% → 4.47%** (roughly half of Buy & Hold's `8.88%` drawdown).
  - Across five PyTorch architectures benchmarked through the same `DeepRegimeClassifier` interface, sequence models (`LSTM`, `GRU`, `1D-CNN`) achieve **18.39%–22.18%** hybrid return and **1.62–1.87** Sharpe Ratio on the same test window.
- **Full-Stack Quantitative Workbench (`web/`):**
  - **Clean Boundary:** The FastAPI backend passes a single JSON config dictionary into `run_backtest(config) -> BacktestResult` ([`engine.py`](Trading%20Strategies%20Backtesting%20System/engine.py)) and `run_parameter_sweep(config)` ([`sweep.py`](Trading%20Strategies%20Backtesting%20System/sweep.py)), keeping the OOP Python simulation engine completely decoupled from the UI.
  - **On-Demand Market Data Caching:** Reads local `.csv`/`.parquet` datasets under [`data/`](data/README.md) and [`SPY_5_years`](Trading%20Strategies%20Backtesting%20System/SPY_5_years), or fetches any valid Yahoo Finance symbol (and out-of-range dates) on demand via `DataPipeline`, caching clean CSVs locally for instant repeat runs.
  - **Strict Validation & Quantitative Risk Analytics (`v3`):** Supports **Walk-Forward Analysis (WFA)** (rolling/expanding optimization folds with purge gap and Walk-Forward Efficiency), **Monte Carlo Tail-Risk Simulation** (`500–10,000` trade/block-bootstrap paths with `VaR 95%`, `CVaR 95%`, and DD distributions), **Friction Stress-Testing** (breakeven cost decay + Commission × Slippage matrix), **Market Regime Breakdown** (Wilder ADX(14) + realized volatility attribution), **Multi-Strategy Portfolio Builder** (Equal, Inverse-Vol, and Custom weighting with correlation & risk contribution), **Quant ML Diagnostics** (train-only Pearson correlation heatmap, Spearman Rank `IC`, `Q1→Q5` spread, Calibration `ECE`, `MCC`, and permutation importance), **Toggleable PyTorch HPO** (`55/12/13/5d/20`), and a persistent SQLite **Jobs Queue** with cooperative cancellation.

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
    DATA["Market Data<br/>data/*.csv, .parquet<br/>SPY_5_years &amp; yfinance"] --> DP["DataPipeline<br/>pipeline.py"]

    DP --> ST["Technical Strategies<br/>MACrossover / RSIMeanReversion<br/>strategy.py"]
    DP --> ML_PIPE["Feature &amp; Split Pipeline<br/>4F Basic / 14F Extended<br/>80/20 · 65/15/20 · 4-Way HPO · WF-CV"]

    ML_PIPE --> NUMPY_ML["NumPy LogisticRegression<br/>From-scratch BCE + GD<br/>LogisticRegression.py"]
    ML_PIPE --> TORCH_ML["PyTorch DeepRegimeClassifier<br/>MLP, LSTM, GRU, 1D-CNN, Transformer<br/>torch_models.py + hpo.py"]

    ST --> HYB["MLHybridStrategy<br/>Two-Key Trend + Regime Gate"]
    NUMPY_ML --> HYB
    TORCH_ML --> HYB

    ST --> BT["Backtest Simulation<br/>Whole Shares + Commission + Slippage<br/>backtester.py"]
    HYB --> BT

    BT --> ENG["Application Boundary<br/>engine.py &amp; sweep.py"]
    ENG --> V3["V3 Analytics &amp; Risk<br/>walk_forward.py · stress.py · regimes.py<br/>portfolio.py · ml_metrics.py"]
    ENG --> API["FastAPI + Global SSE + SQLite WAL<br/>web/backend/app.py &amp; runs.db"]
    V3 --> API
    API --> UI["React + TypeScript + Lightweight Charts v5<br/>Backtest · Sweep · Walk-forward · Portfolio · History · Jobs"]
```

---

## Core Modules & Capabilities

| Component | Documentation | Responsibility |
| :--- | :--- | :--- |
| **Backtesting, Stress & Portfolio Engine** | [`Trading Strategies Backtesting System/`](Trading%20Strategies%20Backtesting%20System/README.md) | `DataPipeline` (`yfinance`/CSV), OOP `Strategy` hierarchy, `Backtest` simulator (commission/slippage, OHLCV & trade DataFrames), `engine.py` (`run_backtest`, schemas, caching, `JobCancelledError`), `sweep.py` (2D grid search), `walk_forward.py` (rolling/expanding WFA), `stress.py` (Monte Carlo & friction sweeps), `regimes.py` (`ADX`/volatility regimes), `portfolio.py` (multi-strategy combination), and `ml_metrics.py` (quant ML diagnostics). |
| **ML & PyTorch Regime Suite** | [`Market_Regime_Prediction/`](Market_Regime_Prediction/README.md) | `Pipeline` (stationary 4F/14F features, forward `Close[t+5] > SMA_50[t]` label, chronological splitters, zero-leakage Z-score scaling, `create_sequences`), pure-NumPy `LogisticRegression`, PyTorch `DeepRegimeClassifier` (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`), `hpo.py` (cancellable separated-set HPO), and Matplotlib diagnostics (`visualizations.py`). |
| **Full-Stack Web UI & API** | [`web/`](web/README.md) | FastAPI REST + global/per-job Server-Sent Events (SSE), WAL SQLite run & job persistence (`RunHistoryStore`), cooperative job cancellation (`BacktestJobManager`), schema-driven React 19 UI (`Backtest`, `Parameter sweep`, `Walk-forward`, `Portfolio`, `History`, and `Jobs` drawer) with Dark/Light modes. |
| **Market Data, Run & Job Store** | [`data/`](data/README.md) | Auto-discovered local OHLCV `.csv`/`.parquet` cache, offline prefetch CLI ([`scripts/fetch_data.py`](scripts/fetch_data.py)), and local WAL SQLite history + background jobs database (`data/runs.db`, gitignored). |
| **Deep Technical Reference** | [`PROJECT_OVERVIEW.md`](PROJECT_OVERVIEW.md) | Mathematical derivations, array-shape traces, technical Q&A, and full Python/PyTorch primer. |

---

## Benchmark Summary (`SPY`, Initial Capital `$100,000`)

All quantitative benchmark figures below come from the executed experiments in [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) under zero-commission baseline settings (`commission=0.0`, `slippage=0.0`).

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

### Prerequisites
- **Python 3.12+** (tested on Python 3.12 / 3.14 `.venv`)
- **Node.js 18+ & npm** (for building or developing the React frontend)

### 1. Install Dependencies & Build Frontend

```bash
git clone https://github.com/jasonpham2002/Quantitative-Trading-Backtester-ML-Market-Regime-Classifier.git
cd Quantitative-Trading-Backtester-ML-Market-Regime-Classifier

python3 -m venv .venv
source .venv/bin/activate

pip install -r requirements.txt
pip install -r requirements-web.txt

cd web/frontend
npm install
npm run build
cd ../..
```

### 2. Launch the Web Workbench (Recommended)

Serves both the FastAPI REST/SSE backend and the production React bundle from a single process:

```bash
.venv/bin/uvicorn web.backend.app:app --host 127.0.0.1 --port 8000
```

Open **`http://127.0.0.1:8000`** in your browser.

<details>
<summary>Optional: Hot-Reload Dev Mode (Vite + FastAPI) &amp; Offline Data CLI</summary>

1. **Terminal 1 — FastAPI API (`127.0.0.1:8000`):**
   ```bash
   .venv/bin/uvicorn web.backend.app:app --reload --host 127.0.0.1 --port 8000
   ```
2. **Terminal 2 — Vite Dev Server (`http://localhost:5173`, proxies `/api` → `8000`):**
   ```bash
   cd web/frontend && npm run dev
   ```
3. **Prefetch Additional Tickers into `data/` Offline:**
   ```bash
   .venv/bin/python scripts/fetch_data.py --tickers AAPL QQQ MSFT --start 2021-01-01 --end 2026-09-01 --format csv
   ```
4. **Explore Research Notebook Chapters 1–6:**
   ```bash
   jupyter notebook "Trading Strategies Backtesting System/TradingNotebook.ipynb"
   ```

</details>

---

## Verification & Test Suites

All Python simulation, ML, sweep, HPO, history persistence, and FastAPI endpoints are covered by automated suites:

| Suite | Command | Verified Result |
| :--- | :--- | :--- |
| **E2E Multi-Tier Suite (Tiers 1–4)** | `.venv/bin/python tests/e2e/run_tests.py` | **89 / 89 passed** (`0` skipped, `0` failed, `0` errors) |
| **Full Unit, Stress, Adversarial & API Suite** | `.venv/bin/python -m unittest discover -s tests -p "test_*.py"` | **220 / 220 passed** (includes `89` E2E tests plus [`test_web_engine_and_api.py`](tests/test_web_engine_and_api.py), [`test_v2_features.py`](tests/test_v2_features.py), and [`test_v3_features.py`](tests/test_v3_features.py)) |
| **Frontend Typecheck & Production Build** | `cd web/frontend && npm run build` | **Exit 0** (`tsc && vite build`) |

---

## Repository Structure

```text
Quantitative-Trading-Backtester-ML-Market-Regime-Classifier/
├── Trading Strategies Backtesting System/   # OOP engine, strategies, decoupled UI facade & V3 quant modules
│   ├── pipeline.py                          # DataPipeline: yfinance / CSV ingestion & MultiIndex flattening
│   ├── strategy.py                          # Strategy base class, MACrossover, RSIMeanReversion, MLHybridStrategy
│   ├── backtester.py                        # Backtest simulator (commission/slippage, OHLCV & trade DataFrames)
│   ├── engine.py                            # BacktestResult, on-demand ticker cache, WF-CV, HPO & cancellation
│   ├── sweep.py                             # 2D parameter grid sweep engine & neighbor Sharpe robustness
│   ├── walk_forward.py                      # Rolling/expanding Walk-Forward Analysis (WFA) with purge gap
│   ├── stress.py                            # Monte Carlo simulator & cached-signal friction stress testing
│   ├── regimes.py                           # Wilder ADX(14) + volatility market regime attribution
│   ├── portfolio.py                         # Multi-strategy portfolio builder, correlation & risk contribution
│   ├── ml_metrics.py                        # Feature correlation, Spearman IC, calibration ECE & permutation importance
│   ├── TradingNotebook.ipynb                # Executed 6-chapter Jupyter research notebook
│   ├── SPY_5_years                          # Cached 5-year daily SPY CSV (1,254 trading days)
│   └── README.md
├── Market_Regime_Prediction/                # Feature pipeline, NumPy LogisticRegression, PyTorch & HPO
│   ├── preprocessing_pipeline.py            # Pipeline: 4F/14F features, forward label, 2/3/4-way & WF-CV splits
│   ├── LogisticRegression.py                # Pure-NumPy LogisticRegression (balanced BCE loss & gradient descent)
│   ├── torch_models.py                      # MLP, LSTM, GRU, 1D-CNN, Transformer & DeepRegimeClassifier wrapper
│   ├── hpo.py                               # Seeded PyTorch HPO sampler & evaluator on separated Tune split
│   ├── visualizations.py                    # Matplotlib/NumPy EDA, diagnostics & portfolio plots
│   └── README.md
├── web/                                     # FastAPI + React/TypeScript web application
│   ├── backend/                             # app.py, jobs.py, schemas.py, history.py (SQLite WAL runs & jobs)
│   ├── frontend/                            # React 19, TypeScript, Vite 6, Lightweight Charts v5
│   └── README.md
├── data/                                    # Local CSV/Parquet OHLCV cache & gitignored SQLite runs.db
├── scripts/fetch_data.py                    # Offline CLI dataset downloader/cleaner
├── docs/images/                             # Verified UI screenshots for documentation
├── tests/                                   # 220 automated unit, E2E, stress, API, v2 & v3 tests
├── requirements.txt                         # Core Python, ML, and PyTorch dependencies
├── requirements-web.txt                     # FastAPI, Uvicorn, Pydantic dependencies
├── PROJECT_OVERVIEW.md                      # In-depth technical reference & mathematical walkthrough
└── README.md
```

---

## Sources, References & Credits

- **Market Data:** Daily OHLCV equities/ETF data retrieved from Yahoo Finance via [`yfinance`](https://github.com/ranaroussi/yfinance) (`auto_adjust=True`).
- **Technical Indicators:** RSI based on J. Welles Wilder Jr., *New Concepts in Technical Trading Systems* (1978, adapted with 14-day simple moving averages in NumPy); Dual SMA Crossover (`20/50`) and MACD (`12/26/9` EMA, Gerald Appel).
- **ML & Deep Learning:** Binary Logistic Regression gradient descent implemented from scratch in NumPy (`class_weight='balanced'` via `0.5 / p_c`); Transformer sinusoidal positional encoding follows Vaswani et al., *"Attention Is All You Need"* (2017).
- **Stack:** [NumPy](https://numpy.org/), [Pandas](https://pandas.pydata.org/), [PyTorch](https://pytorch.org/), [Matplotlib](https://matplotlib.org/), [FastAPI](https://fastapi.tiangolo.com/), [React](https://react.dev/), [TypeScript](https://www.typescriptlang.org/), and [TradingView Lightweight Charts](https://www.tradingview.com/lightweight-charts/).
