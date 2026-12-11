# Quantitative Trading Backtesting, Sweep & Risk Engine

This directory houses the object-oriented market data loader, technical and hybrid trading strategies, daily portfolio simulator, decoupled web/API execution engine, 2D parameter sweep grid search, and V3 quantitative risk/validation modules (`walk_forward.py`, `stress.py`, `regimes.py`, `portfolio.py`, `ml_metrics.py`), alongside the executed research notebook ([`TradingNotebook.ipynb`](TradingNotebook.ipynb)). Companion ML and PyTorch regime classifiers live in [`../Market_Regime_Prediction/`](../Market_Regime_Prediction/README.md).

---

## Module Architecture & Files

| File | Primary Symbols | Responsibility |
| :--- | :--- | :--- |
| [`pipeline.py`](pipeline.py) | `DataPipeline` | Fetches split/dividend-adjusted daily OHLCV bars from `yfinance` (`auto_adjust=True`) or parses local CSVs (including two-row Yahoo MultiIndex headers like `SPY_5_years`), flattens MultiIndex columns via `df.xs()`, forward-fills missing bars, and normalizes naive `DatetimeIndex` timestamps. |
| [`strategy.py`](strategy.py) | `Strategy`, `MACrossover`, `RSIMeanReversion`, `MLHybridStrategy`, `PureMLStrategy` | Defines the template lifecycle (`generate_signal()`, `execute_trade()`, `calculate_return()`), dual SMA crossover rules, manual NumPy RSI mean reversion (`oversold`/`overbought` hysteresis), two-key ML regime gating (`MLHybridStrategy`), and standalone probability hysteresis trading (`PureMLStrategy`). |
| [`backtester.py`](backtester.py) | `Backtest` | Simulates daily discrete whole-share execution with optional proportional commissions (`commission`) and slippage (`slippage`), tracks daily mark-to-market equity (`tot_net_worth`), builds structured trade/OHLCV DataFrames (`get_trades_dataframe()`, `get_equity_dataframe()`), calculates risk-adjusted metrics (`cal_metrics()`), and plots Matplotlib curves. |
| [`engine.py`](engine.py) | `BacktestResult`, `JobCancelledError`, `run_backtest`, `load_dataset`, `list_datasets`, `get_strategy_schemas` | Decoupled facade turning a plain `config` dictionary into a JSON-safe `BacktestResult`, handling local dataset discovery, on-demand `yfinance` caching into `data/`, schema generation across all 4 strategies & 10 classifiers (`LogReg`, `XGBoost`, `LightGBM`, `Random Forest`, `Soft-Voting`, 5 PyTorch nets), Walk-Forward CV, PyTorch/Tree HPO, cooperative cancellation, and V3 regime/ML payloads. |
| [`sweep.py`](sweep.py) | `get_sweep_schemas`, `run_parameter_sweep` | Runs cancellable 2D parameter grid searches (up to `144` cells), marks invalid combinations (e.g., `short_window >= long_window`, `oversold >= overbought`, or `exit_threshold > entry_threshold`), trains any ML/ensemble classifier once prior to sweeping post-model/SMA thresholds, and ranks Top-5 combinations alongside 3×3 neighborhood plateau `robustness_sharpe`. |
| [`walk_forward.py`](walk_forward.py) | `run_walk_forward_analysis` | Runs rolling or expanding In-Sample optimization / per-fold ML retraining (`MLHybridStrategy` and `PureMLStrategy` across all 10 models, with optional per-fold PyTorch/Tree HPO) across `3–8` chronological folds with purge gaps, zero-lookahead warmup slicing, stitched OOS equity curves, and Walk-Forward Efficiency (`WFE`). |
| [`stress.py`](stress.py) | `run_monte_carlo`, `run_friction_stress` | Runs vectorized Monte Carlo tail-risk simulations (`trade_bootstrap`, `trade_permutation`, `daily_block_bootstrap`) reporting `VaR`/`CVaR 95%` and DD histograms, plus zero-retrain cached-signal friction sweeps (`0–max_bps` breakeven markers + 5×5 Commission × Slippage matrix). |
| [`regimes.py`](regimes.py) | `compute_regime_breakdown` | Classifies historical bars by trend/volatility regime using Wilder `ADX(14)` + `SMA_50` + 20-day realized volatility (with Kaufman ER fallback on Close-only series), producing timeline ribbons and 4-quadrant performance breakdowns. |
| [`portfolio.py`](portfolio.py) | `run_portfolio_simulation` | Combines `2–6` saved backtest sleeves with `Equal`, `Inverse-Vol`, or `Custom` weights, `None`/`Daily`/`Monthly`/`Quarterly` rebalancing, `Overlap`/`Union` alignment, Diversification Ratio, correlation matrices, and marginal risk contributions. |
| [`ml_metrics.py`](ml_metrics.py) | `compute_feature_correlation`, `compute_quant_ml_metrics`, `compute_permutation_importance` | Computes train-only Pearson feature correlation heatmaps (`|r| >= 0.75` flags), Spearman Rank `IC` (+ t-stat), `Q1→Q5` forward-return spread, Calibration `ECE`, `MCC`, `Brier Score`, `PR-AUC`, `Flip Rate`, and PyTorch permutation importance. |
| [`TradingNotebook.ipynb`](TradingNotebook.ipynb) | — | Executed 6-chapter research notebook covering data ingestion, standalone strategies, pure-NumPy Logistic Regression, hybrid backtesting, and PyTorch neural benchmarks. |
| [`SPY_5_years`](SPY_5_years) | — | Cached 5-year `SPY` daily OHLCV dataset (`2021-09-02` → `2026-09-01`, `1,254` bars). |

---

## Core Design Details

### 1. Data Ingestion & On-Demand Caching (`pipeline.py` & `engine.py`)
- **Normalization:** `DataPipeline.__init__` accepts comma/space-separated ticker strings or lists via `isinstance()`, exposes `interval` / `intervals` (default `"1d"`), and uses `df.xs()` to extract single-ticker OHLCV tables from Yahoo MultiIndex columns.
- **Auto-Caching Watchlist:** `list_datasets()` scans [`SPY_5_years`](SPY_5_years) and `.csv`/`.parquet` files under [`../data/`](../data/README.md) first, then appends uncached tickers from `WATCHLIST_TICKERS` (`SPY`, `QQQ`, `IWM`, `AAPL`, `MSFT`, `NVDA`, `AMZN`, `GOOGL`, `META`, `TLT`, `GLD`). Calling `load_dataset()` with any custom symbol (or dates outside local file bounds) automatically fetches split-adjusted data via `DataPipeline` and caches `<TICKER>.csv` inside `data/`.

### 2. OOP Strategy Hierarchy (`strategy.py`)
Every strategy implements the `Strategy` contract (`generate_signal()` → `execute_trade()` → `calculate_return()`):
- **`MACrossover(short_window=20, long_window=50)`:** Long (`1`) when `SMA(short) > SMA(long)`, cash (`0`) otherwise. Supports `full_data` to pre-warm rolling windows prior to a sliced test start date without lookahead bias.
- **`RSIMeanReversion(time_window=14, oversold=30, overbought=70)`:** Computes Relative Strength Index in NumPy from simple moving averages of daily gains/losses; enters (`1`) when `RSI < oversold`, exits (`0`) when `RSI > overbought`, and holds its prior state (`ffill().fillna(0)`) inside `[oversold, overbought]`.
- **`MLHybridStrategy(asset_data, base_strategy, ml_predictions)`:** Combines a technical base strategy with aligned ML regime predictions:
  - With `MACrossover`, enters/holds long (`1`) iff `(MACrossover == 1 OR Close > SMA_short) AND (ml_predictions == 1)`.
  - Safeguards automatically threshold continuous probabilities in `(0, 1)` at `0.5` (`UserWarning`) and right-align shorter prediction arrays with leading cash days (`0`).
- **`PureMLStrategy(asset_data, ml_probabilities, entry_threshold=0.45, exit_threshold=0.35, smooth_window=3)`:** Trades Long (`1`) / Cash (`0`) directly from causally smoothed `P(Bull)` using a hysteresis band (entering at `>= entry_threshold`, exiting at `<= exit_threshold`, holding inside; collapsing cleanly to a single threshold when equal) and validating `0 < exit_threshold <= entry_threshold < 1`.

### 3. Simulation & Friction Accounting (`backtester.py`)
- Executes whole-share fills (`int(cash // effective_unit_cost)`) on `position == +1` and full liquidations on `position == -1`, applying directional slippage (`close * (1 ± slippage)`) and notional fees (`notional * commission`) when non-zero while preserving exact arithmetic parity at `0.0`.
- `get_trades_dataframe()` pairs entry/exit fills into closed round-trips plus any end-of-window `Open (MTM)` position.
- `get_equity_dataframe()` returns aligned `equity`, `benchmark_equity`, `drawdown`, `benchmark_drawdown`, OHLC bounds (`high >= max(open, close)`, `low <= min(open, close)` with Close-only fallback), `volume`, `signal`, and `position`.
- `cal_metrics()` computes Total Return, Annualized Sharpe Ratio ($\sqrt{252} \times \mu / \sigma$), Max Drawdown, Win Rate, Profit Factor, and Buy & Hold benchmark return.

---

## Programmatic Usage (`config dict → BacktestResult`)

Run individual backtests or 2D parameter sweeps directly from Python without launching the web server:

```python
import sys
sys.path.insert(0, "Trading Strategies Backtesting System")

from engine import run_backtest
from sweep import run_parameter_sweep

# 1. Single backtest via clean config dictionary
result = run_backtest({
    "dataset_id": "SPY",
    "strategy": "MACrossover",
    "start_date": "2021-09-02",
    "end_date": "2026-09-01",
    "starting_capital": 100_000,
    "commission_pct": 0.05,   # 0.05% per side
    "slippage_bps": 2.0,      # 2 bps slippage
    "params": {"short_window": 20, "long_window": 50},
})

print(result.metrics["total_return"], result.metrics["sharpe_ratio"])
print(result.trades.head())

# 2. Pure ML Strategy with XGBoost & separated-set Tree HPO
pure_res = run_backtest({
    "dataset_id": "SPY",
    "strategy": "PureMLStrategy",
    "params": {
        "model_type": "xgboost",
        "feature_set": "extended",
        "entry_threshold": 0.45,
        "exit_threshold": 0.35,
        "smooth_window": 3,
        "enable_hpo": True,
        "hpo_budget": "quick",
    },
})

# 3. 2D parameter grid sweep
grid = run_parameter_sweep({
    "dataset_id": "SPY",
    "strategy": "MACrossover",
    "x_axis": {"name": "short_window", "type": "integer", "min": 5, "max": 35, "steps": 7},
    "y_axis": {"name": "long_window", "type": "integer", "min": 30, "max": 120, "steps": 7},
})
print("Top combination:", grid["top_combos"][0])
```

<sub>Note: Because internal scripts use intra-directory imports (`from strategy import ...`), keep <code>Trading Strategies Backtesting System/</code> on <code>sys.path</code> (as <code>engine.py</code> and the backend do automatically).</sub>

---

## Notebook Results (`SPY`, `$100,000` Initial Capital, Zero Friction)

### Standalone 5-Year Backtest (`2021-09-02` → `2026-09-01`, `1,254` Days — Chapter 2)

| Strategy | Total Return | Sharpe Ratio | Max Drawdown | Win Rate | Profit Factor |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY` baseline) | 79.85% | — | — | — | — |
| Dual MA Crossover (`20/50`) | 18.54% | 0.3623 | -28.80% | 50.00% | 1.6409 |
| RSI Mean Reversion (`14d`, `30/70`) | 32.48% | 0.4903 | -18.85% | 76.92% | 3.0821 |

### Out-of-Sample Hybrid Integration (`2025-09-11` → `2026-08-25`, `240` Days — Chapter 4)

| Strategy | Final Portfolio | Total Return | Sharpe Ratio | Max Drawdown | Total Trades\* |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY`) | \$117,755.64 | 17.76% | 1.39 | 8.88% | 1 |
| Dual MA Crossover (`20/50`) | \$113,719.77 | 13.72% | 1.27 | 5.05% | 2 |
| RSI Mean Reversion (`14d`, `30/70`) | \$108,915.73 | 8.92% | 1.50 | 4.55% | 2 |
| **ML Hybrid (`MA + NumPy LogReg`)** | **\$116,955.17** | **16.96%** | **1.54** | **4.47%** | **3** |

<sub>\*Includes any open mark-to-market position at the end of the 240-day test window.</sub>

---

## Launching the Notebook

```bash
pip install -r ../requirements.txt
jupyter notebook TradingNotebook.ipynb
```
