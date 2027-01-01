# Quantitative Trading Backtesting, Sweep & Risk Engine

This directory houses the object-oriented market data loader, technical and hybrid trading strategies, calendar-aware multi-interval portfolio simulator, decoupled web/API execution engine, 2D parameter sweep grid search, and V3 quantitative risk/validation modules (`walk_forward.py`, `stress.py`, `regimes.py`, `portfolio.py`, `ml_metrics.py`), alongside the executed research notebook ([`TradingNotebook.ipynb`](TradingNotebook.ipynb)). Companion ML and PyTorch regime classifiers live in [`../Market_Regime_Prediction/`](../Market_Regime_Prediction/README.md).

---

## Module Architecture & Files

| File | Primary Symbols | Responsibility |
| :--- | :--- | :--- |
| [`pipeline.py`](pipeline.py) | `DataPipeline` | Routes acquisition through the shared TradingView provider/cache or reads explicit local CSVs, including legacy MultiIndex headers. Preserves missing Volume, normalizes supported intervals and carries immutable source provenance. |
| [`tv_provider.py`](tv_provider.py), [`tv_cache.py`](tv_cache.py), [`tv_symbols.py`](tv_symbols.py), [`market_calendar.py`](market_calendar.py) | `TradingViewProvider`, `MarketDataCache`, `SymbolResolver`, `MarketCalendar` | Binding/auth/concurrency, validated pagination, immutable snapshot/replay input graphs, exchange identity and session-aware calendars/annualization. |
| [`strategy.py`](strategy.py) | `Strategy`, `MACrossover`, `RSIMeanReversion`, `MLHybridStrategy`, `PureMLStrategy` | Defines the template lifecycle (`generate_signal()`, `execute_trade()`, `calculate_return()`), dual SMA crossover rules, manual NumPy RSI mean reversion (`oversold`/`overbought` hysteresis), two-key ML regime gating (`MLHybridStrategy`), and standalone probability hysteresis trading (`PureMLStrategy`). |
| [`backtester.py`](backtester.py) | `Backtest` | Simulates daily discrete whole-share execution with optional proportional commissions (`commission`) and slippage (`slippage`), tracks daily mark-to-market equity (`tot_net_worth`), builds structured trade/OHLCV DataFrames (`get_trades_dataframe()`, `get_equity_dataframe()`), calculates risk-adjusted metrics (`cal_metrics()`), and plots Matplotlib curves. |
| [`engine.py`](engine.py) | `BacktestResult`, `JobCancelledError`, `run_backtest`, `load_dataset`, `list_datasets`, `get_strategy_schemas` | Decoupled facade turning a plain `config` dictionary into a JSON-safe `BacktestResult`, handling distinct legacy/TradingView dataset discovery, immutable snapshot acquisition/replay, schema generation across all 4 strategies & 10 classifiers (`LogReg`, `XGBoost`, `LightGBM`, `Random Forest`, `Soft-Voting`, 5 PyTorch nets), Walk-Forward CV, PyTorch/Tree HPO, cooperative cancellation, and V3 regime/ML payloads. |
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

### 1. Data Ingestion and Replay (`pipeline.py`, `tv_provider.py`, `tv_cache.py`)

- `DataPipeline` accepts string/list tickers and compatible `interval` / `intervals` names, normalizing to `1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`. `3h` is rejected. Single-symbol output is flat OHLCV; multiple-symbol shape compatibility and explicit MultiIndex CSV parsing remain available.
- `list_datasets()` keeps frozen `LEGACY:SPY_5Y`, top-level `LEGACY_CSV:<STEM>` files, cached TradingView identities and watchlist candidates distinct. Use `AMEX:SPY` for current TradingView inputs, not an implicit legacy-file alias. Ambiguous bare symbols require exchange selection.
- Remote loads publish validated, finalized, checksummed Parquet snapshots and identity-bound replay manifests under `QUANT_TV_CACHE_ROOT` (default `data/tv_cache`). Volume is never forward-filled. Daily/weekly session dates and intraday UTC instants retain correct calendar identity; date-only ends are exchange-local inclusive.
- Coverage checks reject invalid histories. Recoverable partial-depth warnings are explicit; price revisions trigger coherent refresh rather than splicing adjusted and unrevised generations. Pinned inputs preserve bytes and provenance. Macro/full-quant replay needs the complete price/split/fundamental/calendar/transform graph; ambiguous/incomplete pins fail closed.
- Storage schemas, safe reference-aware GC (active plus two prior generations, 90-day unreferenced age default), SQLite v1/v2, recovery and rollback are documented in [data operations](../data/README.md). Saved History, retained jobs and paper references pin transitive dependencies.

### 2. OOP Strategy Hierarchy (`strategy.py`)
Every strategy implements the `Strategy` contract (`generate_signal()` → `execute_trade()` → `calculate_return()`):
- **`MACrossover(short_window=20, long_window=50)`:** Long (`1`) when `SMA(short) > SMA(long)`, cash (`0`) otherwise. Supports `full_data` to pre-warm rolling windows prior to a sliced test start date without lookahead bias.
- **`RSIMeanReversion(time_window=14, oversold=30, overbought=70)`:** Computes Relative Strength Index in NumPy from simple moving averages of daily gains/losses; enters (`1`) when `RSI < oversold`, exits (`0`) when `RSI > overbought`, and holds its prior state (`ffill().fillna(0)`) inside `[oversold, overbought]`.
- **`MLHybridStrategy(asset_data, base_strategy, ml_predictions)`:** Combines a technical base strategy with aligned ML regime predictions:
  - With `MACrossover`, enters/holds long (`1`) iff `(MACrossover == 1 OR Close > SMA_short) AND (ml_predictions == 1)`.
  - Safeguards automatically threshold continuous probabilities in `(0, 1)` at `0.5` (`UserWarning`) and right-align shorter prediction arrays with leading cash days (`0`).
- **`PureMLStrategy(asset_data, ml_probabilities, entry_threshold=0.45, exit_threshold=0.35, smooth_window=3)`:** Trades Long (`1`) / Cash (`0`) directly from causally smoothed `P(Bull)` using a hysteresis band (entering at `>= entry_threshold`, exiting at `<= exit_threshold`, holding inside; collapsing cleanly to a single threshold when equal) and validating `0 < exit_threshold <= entry_threshold < 1`.

### 3. Simulation & Friction Accounting (`backtester.py`)
- Defaults to `same_bar_close_legacy`; `next_bar_open` executes a decision at the following bar’s open, including overnight gaps, and leaves the last signal pending. Equity defaults to whole-share sizing; configured fractional crypto sizing and minimum notional are supported. The legacy path executes whole-share fills (`int(cash // effective_unit_cost)`) on `position == +1` and full liquidations on `position == -1`, applying directional slippage (`close * (1 ± slippage)`) and notional fees (`notional * commission`) when non-zero while preserving exact arithmetic parity at `0.0`.
- `get_trades_dataframe()` pairs entry/exit fills into closed round-trips plus any end-of-window `Open (MTM)` position.
- `get_equity_dataframe()` returns aligned `equity`, `benchmark_equity`, `drawdown`, `benchmark_drawdown`, OHLC bounds (`high >= max(open, close)`, `low <= min(open, close)` with Close-only fallback), `volume`, `signal`, and `position`.
- `cal_metrics()` computes Total Return, Annualized Sharpe Ratio, Max Drawdown, Win Rate, Profit Factor and benchmark return. Calendar-derived expected session bars supply annualization for migrated inputs; `$\sqrt{252} \times \mu / \sigma$` is the legacy daily convention, not a universal intraday/crypto factor. Mixed portfolios default to `daily_resample`, with `exact_timestamp_intersection` available.

---

## Programmatic Usage (`config dict → BacktestResult`)

After the [root installation and scratch-storage setup](../README.md#quickstart), run backtests or sweeps without launching the server. Set storage variables before imports. The first example is local; the qualified-symbol examples acquire network data unless retained inputs satisfy the request:

```python
import sys
sys.path.insert(0, "Trading Strategies Backtesting System")

from engine import run_backtest
from sweep import run_parameter_sweep

# 1. Frozen CSV backtest, fully local
result = run_backtest({
    "dataset_id": "LEGACY:SPY_5Y",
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
    "dataset_id": "AMEX:SPY",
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
    "dataset_id": "AMEX:SPY",
    "strategy": "MACrossover",
    "x_axis": {"name": "short_window", "type": "integer", "min": 5, "max": 35, "steps": 7},
    "y_axis": {"name": "long_window", "type": "integer", "min": 30, "max": 120, "steps": 7},
})
print("Top combination:", grid["top_combos"][0])
```

<sub>Note: Because internal scripts use intra-directory imports (`from strategy import ...`), keep <code>Trading Strategies Backtesting System/</code> on <code>sys.path</code> (as <code>engine.py</code> and the backend do automatically).</sub>

---

## Historical Notebook Results (`SPY`, `$100,000` Initial Capital, Zero Friction)

These preserved results and row counts describe `LEGACY:SPY_5Y`, `legacy_v1` and legacy close fills. They are not new `AMEX:SPY`/`purged_v2` benchmarks or live fill guarantees.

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
# From the repository root after the root quickstart/storage setup
cd "Trading Strategies Backtesting System"
../.venv-tv-migration/bin/jupyter notebook TradingNotebook.ipynb
```


## Installation, ML Policy and Live Boundary

Use [root installation](../README.md#prerequisites-and-binding-pin): the verified `.venv-tv-migration` environment is Python 3.14.7 / pandas 3.0.3 / PyTorch 2.15.0 on macOS arm64. `requirements.txt` pins `tradingview-rs 0.4.7` to `5794fe4a6f0cfc94383d588f59a389b2ab193389`; [approved_wheels.json](../docs/tradingview-rs/approved_wheels.json) binds source and platform-specific hashes. Leave the original `.venv` and protected datasets intact.

New ML defaults use `purged_v2` at every split boundary, train-only transforms and observable context across purge gaps. Ordered feature widths are 4/14/18/24; horizon units depend on `bar_native`, `trading_day_scaled` or `calendar_time_scaled`. Inference does not require targets. See [ML contracts](../Market_Regime_Prediction/README.md).

The [web live/paper layer](../web/README.md) shares subscriptions, confirms closed bars and persists paper models/ledger atomically. Paper `confirmed_close_live_quote` needs a fresh eligible post-decision quote, unlike historical fills. **Unverified corporate-action revisions pause and preserve the ledger**; this binding lacks authoritative event details, so resumption can remain blocked. No real brokerage orders are sent.

Verification is commit-specific in the [Phase 5](../docs/tradingview-rs/phase-5-verification-report.md) and [Phase 6](../docs/tradingview-rs/phase-6-verification-report.md) reports. Full Phase 7 offline/browser/live-prefetch/benchmark acceptance is separate. This documentation update makes no new release or live-coverage claim. For rollback, stop the live owner, retain DB/cache/models/archives and verify a copy with the earlier version; do not drop v2 tables or overwrite production history.
