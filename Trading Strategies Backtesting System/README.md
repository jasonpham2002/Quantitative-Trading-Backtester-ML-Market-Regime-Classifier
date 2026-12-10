# Quantitative Trading Backtesting System

This directory contains the object-oriented backtesting engine, technical and hybrid trading strategies, and the integrated research notebook ([`TradingNotebook.ipynb`](TradingNotebook.ipynb)). The companion machine learning and deep learning market regime classifiers live in [`../Market_Regime_Prediction/`](../Market_Regime_Prediction/README.md).

---

## Objectives & Scope

- **Objective:** Build an object-oriented backtesting engine in Python that ingests historical daily equity prices, executes rule-based trading strategies day by day from `$100,000`, and evaluates performance using risk-adjusted metrics and Matplotlib visualizations.
- **Module Scope:** Owns market data ingestion (`DataPipeline`), technical strategy abstractions (`Strategy`, `MACrossover`, `RSIMeanReversion`), portfolio simulation (`Backtest`), and the hybrid bridge (`MLHybridStrategy`) that consumes binary regime signals from `Market_Regime_Prediction`.

---

## Methods & Module Architecture

### 1. `pipeline.py` (`DataPipeline`)
- Downloads split-adjusted historical OHLCV bars via `yfinance` (`auto_adjust=True`) or parses cached CSV files (`SPY_5_years`).
- Normalizes single-string ticker arguments into lists using `isinstance()` and exposes `self.interval` / `self.intervals` (default `"1d"`).
- Handles MultiIndex DataFrames with `df.xs()` to isolate single-ticker OHLCV columns and forward-fills missing bars (`.ffill()`).

### 2. `strategy.py` (`Strategy` Hierarchy)
Base class `Strategy` defines `generate_signal()`, `execute_trade()` (`signal.diff()` position changes: `+1` Buy, `-1` Sell, `0` Hold), and `calculate_returns()` / `calculate_return()` (multiplying tomorrow's return by today's signal to prevent lookahead):
- **`MACrossover`:** Dual SMA trend-following rule (`short_window=20`, `long_window=50`). Outputs `1` when `SMA_20 > SMA_50`, else `0`.
- **`RSIMeanReversion`:** Computes the 14-day Relative Strength Index (`RSI`) in NumPy from 14-day rolling average gains and losses. Outputs `1` when `RSI < 30` (oversold entry), `0` when `RSI > 70` (overbought exit), and holds the prior position state in between.
- **`MLHybridStrategy(asset_data, base_strategy, ml_predictions)`:** Integrates regime classifier predictions into the backtesting engine as a risk filter:
  - When `base_strategy` is `MACrossover` (providing `short_average_close` = `SMA_20`), holds long (`1`) only when **`(MACrossover == 1 OR Close > SMA_20) AND (ml_predictions == 1)`**.
  - Continuous probabilities in `(0, 1)` are automatically thresholded at `0.5` with a `UserWarning`; shorter prediction arrays are right-aligned with leading cash (`0`) days with a `UserWarning`.

### 3. `backtester.py` (`Backtest`)
- Simulates daily trading from `starting_cash=100000`, buying whole shares (`int(cash // Close)`) on `+1` signals and liquidating all shares on `-1` signals, recording transactions in `self.trade_history` and daily mark-to-market equity in `self.tot_net_worth`.
- **`cal_metrics()`** returns Total Return, Annualized Sharpe Ratio ($\sqrt{252} \times \mu / \sigma$), Max Drawdown, Win Rate, Profit Factor, and the Buy & Hold benchmark return.
- **`plot_result()`** and **`plot_drawdown()`** generate equity curves, price charts shaded by active positions, and drawdown severity plots.

---

## Results (`SPY`, `$100,000` initial capital)

### Standalone 5-Year Backtest (`2021-09-02` to `2026-09-01`, 1,254 trading days — Chapter 2)

| Strategy | Total Return | Sharpe Ratio | Max Drawdown | Win Rate | Profit Factor |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY` baseline) | 79.85% | — | — | — | — |
| Dual MA Crossover (20/50) | 18.54% | 0.3623 | -28.80% | 50.00% | 1.6409 |
| RSI Mean Reversion (14-day, 30/70) | 32.48% | 0.4903 | -18.85% | 76.92% | 3.0821 |

### Out-of-Sample Hybrid Integration (`2025-09-11` to `2026-08-25`, 240 trading days — Chapter 4)
Using `MACrossover(..., full_data=df_spy)` for SMA warmup and the NumPy `LogisticRegression` predictions from `Market_Regime_Prediction` as the regime gate:

| Strategy | Final Value | Total Return | Sharpe Ratio | Max Drawdown | Total Trades* |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY`) | \$117,755.64 | 17.76% | 1.39 | 8.88% | 1 |
| Dual MA Crossover (20/50) | \$113,719.77 | 13.72% | 1.27 | 5.05% | 2 |
| RSI Mean Reversion (14-d, 30/70) | \$108,915.73 | 8.92% | 1.50 | 4.55% | 2 |
| **ML Hybrid (MA + NumPy LogReg)** | **\$116,955.17** | **16.96%** | **1.54** | **4.47%** | **3** |

*\*Includes open mark-to-market positions recorded at the end of the simulation window.*

---

## Running

```bash
pip install -r ../requirements.txt
jupyter notebook TradingNotebook.ipynb
```

- Chapters 1–5 cover data ingestion, standalone technical strategies, the from-scratch NumPy `LogisticRegression` classifier, and hybrid backtesting.
- Chapter 6 benchmarks the PyTorch deep learning architectures (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`) through the same `MLHybridStrategy` interface.
- The `.py` modules here import each other directly (`from strategy import ...`), so run scripts from inside this directory or ensure it is on `sys.path`.
