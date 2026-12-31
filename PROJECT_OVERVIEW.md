# Quantitative Trading Backtester & Market Regime Classifier — Complete Technical Guide

**Author:** Jason Pham  
**Historical teaching dataset:** SPDR S&P 500 ETF Trust (`SPY`), 5 years of split/dividend-adjusted daily OHLCV bars (`2021-09-02` to `2026-09-01`, `1,254` trading days)

The numerical traces and benchmark tables below preserve the frozen `LEGACY:SPY_5Y` notebook under explicit `legacy_v1` and legacy close-fill assumptions. They are educational historical evidence, not fresh `AMEX:SPY` / `purged_v2` results. Current production-facing contracts are summarized in §1.1 and the linked READMEs; exact source snippets from the original walkthrough are illustrative where current implementation has evolved.

This document is a self-contained technical reference explaining everything built across this repository—from basic Python Object-Oriented Programming (OOP) and Pandas/NumPy data engineering to from-scratch Logistic Regression, hybrid backtesting, PyTorch neural networks, and automated testing. Every technical term is defined concretely when first introduced (in terms of what the code and mathematics actually execute, without oversimplified analogies) and summarized in the [Quick-Reference Technical Glossary](#10-quick-reference-technical-glossary).

---

## Table of Contents

1. [System Overview & End-to-End Architecture](#1-system-overview--end-to-end-architecture)
2. [Project 1: Quantitative Trading Backtesting System](#2-project-1-quantitative-trading-backtesting-system)
3. [Project 2: Feature Engineering & From-Scratch NumPy Logistic Regression](#3-project-2-feature-engineering--from-scratch-numpy-logistic-regression)
4. [System Integration: `MLHybridStrategy`](#4-system-integration-mlhybridstrategy)
5. [PyTorch Fundamentals Primer (For Python Beginners)](#5-pytorch-fundamentals-primer-for-python-beginners)
6. [Optional Extension: PyTorch Deep Learning Architectures](#6-optional-extension-pytorch-deep-learning-architectures)
7. [Visualization & Model Interpretability Suite](#7-visualization--model-interpretability-suite)
8. [Notebook Walkthrough & Verification Test Suite Summary](#8-notebook-walkthrough--verification-test-suite-summary)
9. [Self-Check & Technical Walkthrough Q&A](#9-self-check--technical-walkthrough-qa)
10. [Quick-Reference Technical Glossary](#10-quick-reference-technical-glossary)

---

## 1. System Overview & End-to-End Architecture

The repository integrates two core quantitative modules, a PyTorch deep learning comparison suite, a visualization module, an executable research notebook, and an automated verification suite:

1. **Project 1 — Object-Oriented Backtesting Engine** ([`Trading Strategies Backtesting System/`](Trading%20Strategies%20Backtesting%20System/README.md)): Loads historical multi-interval bars or explicit legacy CSVs, computes technical trading signals (`MACrossover`, `RSIMeanReversion`), simulates calendar-aware portfolio execution (the teaching example starts from \$100,000 initial capital), and reports risk-adjusted metrics and equity/drawdown charts.
2. **Project 2 — Market Regime Classifier in Pure NumPy** ([`Market_Regime_Prediction/`](Market_Regime_Prediction/README.md)): Engineers stationary (scale-invariant) market indicators from historical OHLCV data, defines a forward 5-day trend-regime target (`1` = Bullish, `0` = Bearish), enforces chronological train/test separation with zero-leakage standardization, and implements binary `LogisticRegression` from scratch using only NumPy (no `scikit-learn`).
3. **System Integration — `MLHybridStrategy`** ([`strategy.py`](Trading%20Strategies%20Backtesting%20System/strategy.py)): Connects Project 2's regime predictions into Project 1's backtester as a boolean trade filter so capital is invested only when both technical trend rules and the machine learning regime prediction agree.
4. **Optional Extension & Verification** ([`torch_models.py`](Market_Regime_Prediction/torch_models.py), [`visualizations.py`](Market_Regime_Prediction/visualizations.py), [`tests/`](tests/)): Benchmarks five PyTorch neural architectures (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`) through a drop-in wrapper (`DeepRegimeClassifier`) that matches the NumPy `LogisticRegression` API, paired with diagnostic visualizations and an opaque-box/adversarial test suite.

### 1.1 Current Acquisition, Replay and Live/Paper Architecture

The current engine shares `TradingViewProvider`, `MarketDataCache`, `SymbolResolver` and `MarketCalendar` across CLI, notebook, historical jobs and paper warmup. Canonical `EXCHANGE:SYMBOL` identity includes interval, adjustment and session; `LEGACY:SPY_5Y`, `LEGACY_CSV:SPY` and `AMEX:SPY` are separate inputs. Bars support `1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`; `3h` is rejected for an upstream mapping defect. Date-only ends include the exchange-local date, while intraday instants remain UTC.

**Installation:** Follow the [root quickstart](README.md#quickstart) using `.venv-tv-migration`, leaving the original `.venv` intact. The verified macOS arm64 environment is CPython 3.14.7 / pandas 3.0.3 / PyTorch 2.15.0. `requirements.txt` uses `tradingview-rs 0.4.7` at exact source `5794fe4a6f0cfc94383d588f59a389b2ab193389`, subdirectory `crates/tradingview-py`. [approved_wheels.json](docs/tradingview-rs/approved_wheels.json) records independent local-wheel and Git-install provenance; the local arm64 wheel SHA-256 is `c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec`. Build requirements include Rust/Cargo, CMake and the platform C toolchain. Other-platform wheel availability is not established by the recorded local tests.

**Schemas and persistence:** `QUANT_TV_CACHE_ROOT` defaults to `data/tv_cache`. Price cache schema `3` persists ordered `timestamp_utc` (UTC nanoseconds), float64 OHLCV and Boolean `is_finalized`; no missing Volume is forward-filled and incomplete bars are excluded by default. Immutable checksummed price manifests (schema `1`) bind content to logical identity, instrument, coverage, fetch time and adjustment/session provenance. Fundamental/calendar snapshots and `input_manifest_v1` complete the replay graph with fitted transforms and feature schema `phase4_quant_v1`. API series carry ISO `date`, Unix-second `timestamp` and `exchange_date`; calendars determine session-bar annualization. Full contracts and directory layouts are in [data/README.md](data/README.md#persisted-and-api-schemas).

`QUANT_RUNS_DB_PATH` defaults to `data/runs.db`. WAL-safe SQLite v1 adds provenance and replay references; v2 opts in when paper is used, adding session/fill/equity/audit/reference tables. Each financial update commits balances, fills and mutable indicator/feature state together. `(session_id, bar_ts, side)` is unique. Checksummed models under `paper_models/` and deletion archives under `paper_archives/` live beside the DB. Preserve them together. Older unknown-provenance results remain inspectable without inventing an exact source.

**ML:** New runs default to `purged_v2` at every partition/fold boundary, train-only scalers/imputation/winsorization/surprise scales and sealed test selection. Features are ordered `basic` 4, `extended` 14, `macro` 18, `full_quant` 24 (missing flags opt-in). Lookbacks/horizons use `bar_native`, `trading_day_scaled` or `calendar_time_scaled`, so the compatible horizon field has mode-specific units. Sequential context uses contiguous observable history, including unlabeled purge-gap rows; inference is target-free. Current fitting uses `train_only_zscore_winsor_v4`. Supported old transforms retain declared semantics; ambiguous historical v3 fundamentals fail closed rather than claiming exact replay. See [ML contracts](Market_Regime_Prediction/README.md).

Macro releases must be strictly before each decision cutoff. Fundamental availability uses an assumed reporting lag (default 45 days), not verified original filing times. Latest revised calendar actuals are not first-release vintages. Quarter reconstruction/currency/eligibility guards, ETF-to-macro fallback and missingness remain explicit in `pit_disclosures`; earnings yield uses split-only Close. Upstream session application remains unverified even when a requested session was sent.

**Live/paper:** [`LiveMarketHub`](web/backend/live_manager.py) shares demand-driven quote/bar subscriptions, drains the companion iterator without duplicate dispatch, and multiplexes WS `/api/live/ws`, quote SSE and status diagnostics. Bars become finalized only through a later bar or verified historical completeness after close; unknown completeness retries and reports `UNCONFIRMED_BAR_SKIPPED`. Extended sessions use historical polling. EOF/staleness reconnects recover the gap above the last finalized watermark. Run one worker with the live ownership lock; `QUANT_DISABLE_LIVE=1` disables live and paper. No upstream connection opens before demand.

[`PaperTradingEngine`](web/backend/paper_engine.py) warms up, trains once, atomically publishes model artifacts, persists RUNNING and subscribes. Historical `same_bar_close_legacy` remains the default; `next_bar_open` uses the following open across gaps and leaves the final decision pending. Paper `confirmed_close_live_quote` requires a fresh valid post-decision quote in an open session. Costs, spread and sizing must match to compare fills. Pause preserves holdings; flatten leaves PAUSED; exposed stop/delete requests return `409`. No brokerage orders are sent. Browser disconnect does not stop a durable session.

**Corporate-action decision:** Unverified history revisions pause execution before a financial change and preserve the ledger, including pending exits. The pinned binding lacks authoritative split/dividend events. Resume requires verified event details; price-ratio guessing and ledger rewriting are not supported. A held session may remain paused indefinitely. Offline verified-event tests do not establish an available live event source.

**Retention, recovery and rollback:** Cache GC defaults to active plus two prior generations per key and 90-day aging for unreferenced data; retained History, completed jobs and paper sessions pin all transitive replay dependencies. Terminal jobs retain the newest 50 records; paper ledgers/archives have no automatic age purge. GC validates the complete reference graph under locks and aborts on unsafe or corrupt state. Recovery validates saved models/state, defaults paper to PAUSED (explicit auto-resume is opt-in), never retrains or retroactively fills, and requires reconfirmation of interrupted flatten. Stop the live worker and preserve a WAL-safe DB backup, cache, models and archives before rollback. Test recovery on a separate branch/copy; use a separate pre-v2 DB path if older code needs v1, preserving the v2 ledger. See [the operational procedure](data/README.md#recovery-and-rollback).

**Verification limits:** [Phase 5](docs/tradingview-rs/phase-5-verification-report.md) and [Phase 6](docs/tradingview-rs/phase-6-verification-report.md) report their own candidate SHAs and results. Phase 6 recorded 508 offline passes and 77 browser scenarios with a pre-existing M2 harness blocker; browser paper feeds were mocked and live integration was separately skipped. Phase 7 release gates, full live prefetch and measured benchmarks require separate evidence. This guide does not claim a fully green release.

### Repository File Map

| Layer | File | Core Contents |
| :--- | :--- | :--- |
| **Project 1** | [`pipeline.py`](Trading%20Strategies%20Backtesting%20System/pipeline.py) | `DataPipeline`: shared TradingView snapshot acquisition or explicit CSV parsing, legacy MultiIndex flattening, Volume-preserving compatibility |
| **Provider/cache/calendar** | [`tv_provider.py`](Trading%20Strategies%20Backtesting%20System/tv_provider.py), [`tv_cache.py`](Trading%20Strategies%20Backtesting%20System/tv_cache.py), [`tv_symbols.py`](Trading%20Strategies%20Backtesting%20System/tv_symbols.py), [`market_calendar.py`](Trading%20Strategies%20Backtesting%20System/market_calendar.py) | Validated acquisition, source identity, immutable replay and session calendars |
| **Project 1 & Integration** | [`strategy.py`](Trading%20Strategies%20Backtesting%20System/strategy.py) | `Strategy` base class, `MACrossover`, `RSIMeanReversion`, and `MLHybridStrategy` |
| **Project 1** | [`backtester.py`](Trading%20Strategies%20Backtesting%20System/backtester.py) | `Backtest`: daily simulation loop, cash/share accounting, `cal_metrics()`, `plot_result()`, `plot_drawdown()` |
| **Project 1 Data** | [`SPY_5_years`](Trading%20Strategies%20Backtesting%20System/SPY_5_years) | Cached 5-year daily `SPY` OHLCV CSV (`1,254` data rows under 3 header lines) |
| **Project 2 (Core)** | [`preprocessing_pipeline.py`](Market_Regime_Prediction/preprocessing_pipeline.py) | `Pipeline`: 4F/14F/18F/24F features, mode-aware target, purged splits, train-only transforms, observable sequences |
| **Project 2 (Core)** | [`LogisticRegression.py`](Market_Regime_Prediction/LogisticRegression.py) | Pure-NumPy `LogisticRegression`: clipped sigmoid, class-weighted BCE loss, batch gradient descent, causal smoothing, metrics |
| **Extension (PyTorch)** | [`torch_models.py`](Market_Regime_Prediction/torch_models.py) | `RegimeDataset`, `MLPRegimeNet`, `RecurrentRegimeNet`, `Conv1DRegimeNet`, `TransformerRegimeNet`, `DeepRegimeClassifier` |
| **Extension (Plots)** | [`visualizations.py`](Market_Regime_Prediction/visualizations.py) | Part A (EDA), Part B (DL diagnostics & interpretability), Part C (portfolio barcode & risk-return frontier) |
| **Walkthrough** | [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) | Executed 6-chapter Jupyter notebook (Chapters 1–5 core projects, Chapter 6 optional PyTorch benchmark) |
| **Verification** | [`tests/e2e/run_tests.py`](tests/e2e/run_tests.py) & [`tests/`](tests/) | 4-tier opaque-box E2E test suite (`89` tests) plus milestone stress and adversarial verification harnesses |

### End-to-End Architecture Diagram

```mermaid
flowchart TD
    TV["TradingView provider: exact Rust/Python binding pin"] --> CACHE["Immutable snapshots and identity-bound manifests"]
    CSV["Explicit legacy CSV: LEGACY:SPY_5Y / LEGACY_CSV:* "] --> DP["DataPipeline / engine"]
    CACHE --> DP
    CAL["Exchange calendar, fundamentals and economic events"] --> CACHE
    DP --> TECH["Technical strategies"]
    DP --> ML["Pipeline: 4/14/18/24 features, purged splits, Train-only transforms"]
    ML --> MODELS["NumPy, trees, soft voting and PyTorch classifiers"]
    MODELS --> SIG["Hybrid gate / PureML hysteresis"]
    TECH --> SIG
    TECH --> BT["Backtest / sweep / walk-forward / stress / portfolio"]
    SIG --> BT
    BT --> DB["SQLite history/jobs and pinned replay inputs"]
    BT --> UI["React diagnostics / notebook / visualizations"]
    LIVE["Demand-driven live hub: WS/SSE, confirmed bars"] --> PAPER["Train-once paper models and atomic ledger"]
    CACHE --> PAPER
    PAPER --> DB
    PAPER --> UI
```

### Exact Data-Shape Trace (From Raw CSV to Backtest Output)

This trace preserves the original daily `LEGACY:SPY_5Y` / `legacy_v1` teaching example. Purged split sizes and current inference context differ as described in §1.1; do not use these counts as migrated acceptance expectations. Tracking dimensions makes the original pipeline concrete:

```text
1. Raw File: "Trading Strategies Backtesting System/SPY_5_years"
   - 1,257 text lines total = 3 header lines ("Price", "Ticker", "Date") + 1,254 trading days
   - Date span: 2021-09-02 to 2026-09-01

2. DataPipeline.fetch_data()
   -> df_spy: pandas DataFrame, shape (1254, 5), DatetimeIndex, columns ['Close', 'High', 'Low', 'Open', 'Volume']

3. Pipeline(df_spy, feature_set='basic' | 'extended')
   - generate_features(): adds 4 features ('basic') or 14 features ('extended')
     First 49 rows lack a valid 50-day SMA (NaN)
   - generate_target(horizon=5): y_t = 1 if Close[t+5] > SMA_50[t] else 0
     Last 5 rows lack Close[t+5] (NaN)
   - clean_and_prepare(): drops 49 + 5 = 54 boundary rows
   -> clean_df: shape (1200, ...), date span 2021-11-11 to 2026-08-25

4A. Core 80/20 Split (Chapters 3–4, feature_set='basic'):
   - X_train: (960, 4), y_train: (960, 1)   [2021-11-11 to 2025-09-10 | 67.40% Bullish]
   - X_test:  (240, 4), y_test:  (240, 1)   [2025-09-11 to 2026-08-25 | 80.83% Bullish]
   - test_df: unscaled DataFrame (240 rows) matching X_test dates

4B. Extended 65/15/20 Split (Chapter 6, feature_set='extended'):
   - X_tr_2d: (780, 14), y_tr: (780, 1)     [65% Train]
   - X_va_2d: (180, 14), y_va: (180, 1)     [15% Validation]
   - X_te_2d: (240, 14), y_te: (240, 1)     [20% Test — exact same 240 dates as 4A]

5. 3D Sliding-Window Sequences (seq_len L = 20 days):
   - X_tr_3d: (761, 20, 14), y_tr_3d: (761, 1)   [780 - 20 + 1 = 761 windows; no prior split]
   - X_va_3d: (180, 20, 14), y_va_3d: (180, 1)   [prepends last 19 rows of X_tr_2d]
   - X_te_3d: (240, 20, 14), y_te_3d: (240, 1)   [prepends last 19 rows of X_va_2d]

6. Classifier Inference -> Backtest Simulation (240 Out-of-Sample Days):
   - clf.predict(...) / model.predict(...) -> binary {0, 1} array of shape (240, 1)
   - MLHybridStrategy(test_df, MACrossover(..., full_data=df_spy), ml_preds).generate_signal() -> (240,)
   - Backtest(test_df, strat, starting_cash=100000).run() -> tot_net_worth Series (240,), trade_history, cal_metrics()
```

---

## 2. Project 1: Quantitative Trading Backtesting System

Project 1 separates **data loading** (`DataPipeline`), **trading rule calculation** (`Strategy` subclasses), and **portfolio accounting/simulation** (`Backtest`) into three decoupled classes. Decoupling means each class has one narrow responsibility, allowing any strategy to run on any cleaned dataset inside the same backtester.

### Python OOP & Pandas Foundations Used Here

- **Class (`class`) and Instance (`self`):** A class is a Python type definition bundling data attributes (variables stored on `self`) and methods (functions operating on `self`). When you call `bt = Backtest(...)`, Python allocates a new object instance and invokes `__init__` to initialize its attributes.
- **Inheritance & `super()`:** Writing `class MACrossover(Strategy):` makes `MACrossover` a subclass (child class) of `Strategy` (the base/parent class). It inherits methods like `execute_trade()` and `calculate_return()` automatically without duplicating code. Calling `super().__init__(...)` runs the parent class's constructor so shared setup (like `self.data`) is executed once.
- **`@property` and `@staticmethod`:** `@property` exposes a method as a readable attribute (allowing `strategy.signal` instead of `strategy.signal()`), optionally paired with a `@<name>.setter` method for assignment. `@staticmethod` defines a utility function inside a class namespace that does not receive `self` and can be called directly as `Strategy._extract_single_ticker(...)`.
- **`DataFrame`, `DatetimeIndex`, and `MultiIndex`:** A Pandas `DataFrame` is a two-dimensional labeled table with row indices and column labels. Financial bars use a `DatetimeIndex` (chronologically ordered timestamps) and columns for `Open`, `High`, `Low`, `Close`, and `Volume` (collectively called **OHLCV**). A `MultiIndex` stores hierarchical tuples as column labels—for example `('Close', 'SPY')`—as retained in legacy multi-ticker CSV exports or compatibility frames.

---

### 2.1 `DataPipeline` (`Trading Strategies Backtesting System/pipeline.py`)

`DataPipeline` acquires historical OHLCV through the shared TradingView provider/cache and reads explicit local CSV files without replacing their identity.

#### Constructor & Input Normalization (`__init__`, `intervals`)
- Stores `start_date`, `end_date`, `self.interval` (canonical default `"1D"`; supported interval aliases normalize explicitly), and initializes `self.data = None`.
- **Type validation with `isinstance()`:** Rather than crashing later if a caller passes `"SPY"` (a string) instead of `["SPY"]` (a list), `__init__` checks `isinstance(ticker, str)` and normalizes comma- or space-separated ticker strings into a `list` of strings (`[t.strip() for t in ticker.replace(',', ' ').split() if t.strip()]`). Any non-string, non-list type raises `TypeError`.
- **Property alias (`intervals`):** Because some callers read or mutate `pipeline.intervals` while the underlying attribute is `self.interval`, `@property def intervals` and `@intervals.setter` expose both names over the same attribute.

#### Historical Acquisition and Local CSV Loading (`download_data`, `fetch_data`)
- **`download_data()`:** Uses `MarketDataCache.get_ohlcv()` through the shared provider for immutable acquisition. The compatible `download_data()` method can additionally export `<TICKERS>_Market` CSV (`save_csv=True` by default) or optional Parquet, while engine/cache loads use the immutable store. Exchange identity, interval, adjustment/session settings, completeness and partial-history policy remain explicit; price content and replay identity are pinned separately. Multi-symbol compatibility shapes remain supported.
- **Adjustment:** Public settings include `dividends`, `splits`, `unadjusted`/`none`. Crypto can use an explicitly disclosed unadjusted fallback. Requested/sent session is recorded, while applied upstream session remains unverified. Revisions trigger coherent cache refresh, never a guessed splice of adjusted histories.
- **`fetch_data(file_path)`:** Detects legacy multi-header OHLCV CSVs such as `SPY_5_years` (the `Price`, `Ticker`, `Date` header rows), or reads a flat single-header file. Legacy price-column forward filling preserves missing/zero Volume; no synthetic missing timestamps or volumes are created. The original file remains unchanged.

#### MultiIndex Flattening (`_normalize_columns`)
When a legacy/compatibility frame has a two-level column `MultiIndex` for a single ticker, downstream code still needs simple column access like `df['Close']` rather than `df[('Close', 'SPY')]`. `_normalize_columns()` detects which header level holds OHLCV names (`{'Open', 'High', 'Low', 'Close', 'Adj Close', 'Volume'}`) versus ticker names, then calls Pandas' cross-section method `df.xs()`:

```python
# In pipeline.py (_normalize_columns)
if isinstance(self.data.columns, pd.MultiIndex) and len(self.ticker) == 1:
    price_cols = {'Open', 'High', 'Low', 'Close', 'Adj Close', 'Volume'}
    level_0 = set(self.data.columns.get_level_values(0))
    ticker_level = 1 if price_cols.intersection(level_0) else 0
    level_tickers = self.data.columns.get_level_values(ticker_level)
    target_ticker = self.ticker[0] if self.ticker[0] in level_tickers else level_tickers[0]
    self.data = self.data.xs(target_ticker, axis=1, level=ticker_level).copy()
```

`df.xs(target_ticker, axis=1, level=ticker_level)` slices across column axis `1`, extracts all columns matching `target_ticker` at `ticker_level`, and drops that level—turning a 2-level MultiIndex into standard 1-level columns (`Close`, `High`, `Low`, `Open`, `Volume`). Calling `.copy()` prevents Pandas `SettingWithCopyWarning` when subsequent steps add new columns.

---

### 2.2 `Strategy` Hierarchy (`Trading Strategies Backtesting System/strategy.py`)

All trading rules inherit from `Strategy` and follow a uniform lifecycle contract: `generate_signal()` $\rightarrow$ `execute_trade()` $\rightarrow$ `calculate_return()`.

#### Base Class: `Strategy`
- **`__init__(asset_data, full_data=None, ticker=None)`:** Normalizes both `asset_data` and optional `full_data` via `_extract_single_ticker(...)`.
  - **Why `full_data` exists:** When backtesting only on a 240-day out-of-sample test slice (`test_df`), a 50-day moving average computed strictly inside `test_df` would produce `NaN` for the first 49 days of the test window. Passing `full_data=df_spy` lets the strategy compute rolling indicators across the full historical timeline first, then slice only the dates in `self.data.index`—eliminating cold-start gaps without leaking future test prices into earlier bars.
- **`generate_signal()`:** Placeholder method (`pass`) overridden by each subclass to populate `self.data['signal']` with binary integers: `1` (hold long position) or `0` (stay in cash).
- **`execute_trade()`:** Computes daily position transitions via:
  ```python
  self.data['position'] = self.data['signal'].diff().fillna(self.data['signal'])
  ```
  - `1` (`0 -> 1`): Entry transition (Buy).
  - `-1` (`1 -> 0`): Exit transition (Sell).
  - `0` (`1 -> 1` or `0 -> 0`): Hold current state.
  - `.fillna(self.data['signal'])` ensures that if a strategy starts at `1` on Day 0 (where `.diff()` is `NaN`), Day 0 is properly recorded as a `+1` Buy transition.
- **`calculate_return()` / `calculate_returns()`:** Computes daily asset percentage returns (`Close.pct_change()`) and vectorized strategy returns:
  ```python
  self.data['strategy_returns'] = self.data['asset_returns'] * self.data['signal'].shift(1).fillna(0)
  ```
  Multiplying day $t+1$'s asset return by day $t$'s signal (`shift(1)`) prevents lookahead bias in vectorized return estimation because a signal determined at day $t$'s close can only earn returns starting on day $t+1$.

#### Subclass 1: `MACrossover(Strategy)` — Trend-Following
- **Parameters:** `short_window=20`, `long_window=50`.
- **Rule:** Computes two Simple Moving Averages (**SMA**, the unweighted arithmetic mean of the preceding $N$ closing prices):
  $$\text{SMA}_N(t) = \frac{1}{N}\sum_{k=0}^{N-1} \text{Close}_{t-k}$$
- Emits `1` whenever $\text{SMA}_{20}(t) > \text{SMA}_{50}(t)$ and `0` otherwise (`np.where(short_ma > long_ma, 1, 0)`).
- **Financial behavior:** Captures sustained uptrends, but because moving averages average past prices, signals lag behind sharp reversals (`crossover lag`) and suffer repeated small losses during sideways markets (`whipsaws`).

#### Subclass 2: `RSIMeanReversion(Strategy)` — Momentum Mean Reversion
- **Parameter:** `time_window=14`.
- **Manual NumPy RSI math:** Computes day-over-day closing price changes ($\Delta P_t = \text{Close}_t - \text{Close}_{t-1}$), isolates positive gains and positive loss magnitudes using `np.where`, takes 14-day rolling simple averages of both, and computes:
  $$RS_t = \frac{\text{AvgGain}_{14,t}}{\text{AvgLoss}_{14,t} + 10^{-10}}, \qquad \text{RSI}_t = 100 - \frac{100}{1 + RS_t}$$
  Adding $10^{-10}$ in the denominator prevents division by zero during flat or strictly upward 14-day streaks. Note that this implementation uses 14-day **simple moving averages** of gains/losses rather than Wilder's exponential smoothing.
- **Stateful threshold hysteresis:** Rather than resetting to `0` whenever `RSI` moves between `30` and `70`, `RSIMeanReversion` enters (`1`) when `RSI < 30` (oversold), exits (`0`) when `RSI > 70` (overbought), and maintains its previous state everywhere between `30` and `70`:

```python
# In strategy.py (RSIMeanReversion.generate_signal)
conditions = [rsi < 30, rsi > 70]
choices = [1, 0]
sig = pd.Series(np.select(conditions, choices, default=np.nan), index=source.index)
sig = sig.ffill().fillna(0).astype(int)
```

`np.select` assigns `1` when `rsi < 30`, `0` when `rsi > 70`, and `NaN` in the neutral `[30, 70]` zone; `.ffill()` propagates the most recent `1` or `0` forward across neutral days, and `.fillna(0)` ensures the portfolio begins in cash before the first oversold trigger.

---

### 2.3 `Backtest` Engine (`Trading Strategies Backtesting System/backtester.py`)

`Backtest` takes `asset_data`, a `Strategy` object, and `starting_cash=100000`, and simulates daily discrete share trading.

#### Legacy Daily Simulation Loop (`run()`)

This walkthrough illustrates `same_bar_close_legacy`. Current `next_bar_open` executes at the following open (including gaps), leaves final decisions pending, and carries explicit costs/sizing and calendar annualization. Paper quote execution is a separate mode described in §1.1.
1. Resets state (`current_cash = starting_cash`, `cur_own_stocks = 0`, `money_invested = 0`, `trade_history = {}`, `tot_net_worth = {}`, `trade_profits = []`).
2. Calls `self.strat.generate_signal()`, `self.strat.execute_trade()`, and `self.strat.calculate_return()`, copying any generated columns (such as `signal`, `position`, and indicator series) onto `self.data` if `self.data` is not the exact same object as `self.strat.data`.
3. Iterates chronologically row-by-row over `(index, row)` in `self.data.iterrows()`:
   - **Buy (`pos == 1` and `current_cash >= close_price`):** Allocates maximum affordable whole shares (`new_shares = int(self.current_cash // close_price)`), deducts `cost = new_shares * close_price` from `current_cash`, increments `cur_own_stocks`, sets `money_invested = cost`, and logs a `"Buy"` entry in `self.trade_history[index]`.
   - **Sell (`pos == -1` and `cur_own_stocks > 0`):** Liquidates all owned shares at `close_price` (`proceeds = cur_own_stocks * close_price`), computes realized `profit = proceeds - money_invested`, appends `profit` to `self.trade_profits`, logs `"Sell"` in `self.trade_history[index]`, and resets `cur_own_stocks = 0`, `money_invested = 0`.
   - **Daily Mark-to-Market Valuation:** Updates `self.tot_net_worth[index] = cur_own_stocks * close_price + current_cash` at the end of every trading day.
4. **End-of-Window Open Position Handling:** If shares are still held on the final bar (`cur_own_stocks > 0`), computes `unrealized_profit = (cur_own_stocks * final_close) - money_invested` and appends it to `self.trade_profits` so open-position gains/losses are reflected in Win Rate and Profit Factor.
5. Converts `self.tot_net_worth` into a `pd.Series` preserving the `DatetimeIndex`.

#### Performance Metrics (`cal_metrics()`)

Let $V_t$ denote `tot_net_worth` on day $t$, $V_0 = \text{starting\_cash}$, $r_t = \frac{V_t - V_{t-1}}{V_{t-1}}$ the daily portfolio return, and $P_k$ the profit/loss of trade $k$:

- **Total Return (`"Total returns"`):**
  $$\text{Total Return} = \frac{V_T - V_0}{V_0}$$
- **Annualized Sharpe Ratio (`"Sharpe Ratio"`):** Measures average daily return per unit of daily return volatility, scaled here to a legacy annual year of $252$ trading days (assuming a `0%` risk-free rate). Migrated intraday/weekly/crypto runs use the supplied calendar-derived factor rather than a universal 252:
  $$\text{Sharpe} = \sqrt{252} \cdot \frac{\bar{r}}{\sigma_r}$$
  Returns `0.0` if $\sigma_r = 0$ (e.g., if the strategy stayed in cash the entire period).
- **Maximum Drawdown (`"Max drawdown"`):** Worst percentage decline from any historical equity peak $\text{Peak}_t = \max_{s \le t} V_s$ to a subsequent trough:
  $$\text{Drawdown}_t = \frac{V_t - \text{Peak}_t}{\text{Peak}_t}, \qquad \text{Max Drawdown} = \min_t \text{Drawdown}_t \le 0$$
- **Win Rate (`"Win rate"`):** Fraction of recorded trades with strictly positive profit: $\frac{\text{count}(P_k > 0)}{\text{len}(\text{trade\_profits})}$.
- **Profit Factor (`"Profit factor"`):** Ratio of gross profits on winning trades to gross absolute losses on losing trades:
  $$\text{Profit Factor} = \frac{\sum_{P_k > 0} P_k}{\left|\sum_{P_k < 0} P_k\right|}$$
  Returns `np.inf` when winning trades exist with zero losing trades, and `0.0` when there are no winning trades.
- **Buy & Hold Baseline (`"Baseline score (buy-hold)"`):** $\frac{\text{Close}_T - \text{Close}_0}{\text{Close}_0}$.

`plot_result()` renders a 2-panel Matplotlib figure (equity curve above price curve with green background shading wherever `signal == 1`), and `plot_drawdown()` plots the daily percentage drawdown curve over time.

> [!NOTE]
> **Design Decisions & Simulation Assumptions in `Backtest`**
> 1. **Same-day Close execution vs. vectorized `shift(1)` returns:** Inside `Strategy.calculate_return()`, vectorized strategy returns use `signal.shift(1)` so a signal at day $t$'s close applies to day $t+1$'s price change. Inside `Backtest.run()`, however, trades execute at `row['Close']` on the exact date row where `position` is `+1` or `-1`—modeling **Market-on-Close (MOC)** execution at the closing price that finalized the indicator, after which subsequent days' price moves accrue to the position.
> 2. **Zero-friction assumptions:** `Backtest` does not deduct brokerage commissions, bid-ask spread, or slippage, and allocates integer share counts (`int(cash // Close)`) without fractional shares.
> 3. **Open-position counting in `trade_profits`:** Because any position still open at the end of the simulation appends its mark-to-market unrealized profit to `self.trade_profits`, `len(bt.trade_profits)` counts both closed round-trip trades and any open end-of-window position.

---

### 2.4 Standalone 5-Year Backtest Results (Chapter 2)

Executed across all `1,254` daily `SPY` bars (`2021-09-02` to `2026-09-01`, \$100,000 starting cash) in [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) (Cells 5–6):

| Strategy | Total Return | Sharpe Ratio | Max Drawdown | Win Rate | Profit Factor |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY` baseline) | 79.85% | — | — | — | — |
| Dual MA Crossover (20/50) | 18.54% | 0.3623 | -28.80% | 50.00% | 1.6409 |
| RSI Mean Reversion (14-day, 30/70) | 32.48% | 0.4903 | -18.85% | 76.92% | 3.0821 |

**Technical Interpretation:** Over a strongly appreciating 5-year market (`+79.85%` cumulative `SPY` appreciation), an unconstrained `20/50` moving average crossover entered late after rallies and exited late after corrections (even suffering a `-28.80%` max drawdown during choppy multi-month reversals). `RSIMeanReversion` improved risk-adjusted efficiency (`0.4903` Sharpe, `-18.85%` drawdown, `76.92%` win rate) by entering only after sharp oversold pullbacks (`RSI < 30`) and waiting for overbought strength (`RSI > 70`), though staying in cash during steady low-volatility rallies left substantial upside on the table. This empirical limitation directly motivates Project 2: predicting broader bullish vs. bearish **market regimes**.

---

## 3. Project 2: Feature Engineering & From-Scratch NumPy Logistic Regression

Project 2 frames market direction prediction as a supervised binary classification problem: given quantitative market features observed at market close on day $t$, predict whether the market will be in a **Bullish (`1`)** or **Bearish (`0`)** regime $5$ trading days later.

---

### 3.1 `Pipeline` (`Market_Regime_Prediction/preprocessing_pipeline.py`)

`Pipeline(dataset, ticker=None, feature_set='basic')` converts raw OHLCV time series into clean, chronologically split, standardized feature matrices (2D arrays) and sliding-window sequences (3D arrays).

#### Stationarity & Feature Inventory
Raw closing prices (e.g., \$423 in 2021 vs. \$680+ in 2026) are **non-stationary**: their mean and range drift upward over time. A linear classifier trained on raw dollar prices in 2021–2024 would fail to generalize to higher price levels in 2025–2026. Therefore, `Pipeline` engineers **stationary, scale-invariant** ratios, percentage returns, rolling standard deviations, and bounded oscillators:

| # | Feature | Mathematical Definition | Market Property Captured | `feature_set` |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `ret_5d` | $\frac{\text{Close}_t - \text{Close}_{t-5}}{\text{Close}_{t-5}}$ | 5-day price return momentum | `basic`, `extended` |
| 2 | `vol_20d` | $\text{std}\!\left(r_{t-19:t}\right)$ where $r_k = \frac{\text{Close}_k}{\text{Close}_{k-1}} - 1$ | 20-day realized daily return volatility | `basic`, `extended` |
| 3 | `rsi_14` | $100 - \frac{100}{1 + \text{AvgGain}_{14} / (\text{AvgLoss}_{14} + 10^{-10})}$ | 14-day momentum oscillator in $[0, 100]$ | `basic`, `extended` |
| 4 | `sma50_ratio` | $\frac{\text{Close}_t}{\text{SMA}_{50,t}}$ | Price position relative to 50-day intermediate trend | `basic`, `extended` |
| 5 | `candle_body` | $\frac{\text{Close}_t - \text{Open}_t}{\text{Open}_t}$ | Intraday directional return from open to close | `extended` |
| 6 | `intraday_range` | $\frac{\text{High}_t - \text{Low}_t}{\text{Close}_t}$ | Normalized high-low intraday price dispersion | `extended` |
| 7 | `volume_ratio` | $\frac{\text{Volume}_t}{\text{SMA}_{20}(\text{Volume})_t + 10^{-10}}$ | Relative trading volume expansion vs. 20-day baseline | `extended` |
| 8 | `ret_1d` | $\frac{\text{Close}_t - \text{Close}_{t-1}}{\text{Close}_{t-1}}$ | 1-day daily return | `extended` |
| 9 | `ret_10d` | $\frac{\text{Close}_t - \text{Close}_{t-10}}{\text{Close}_{t-10}}$ | 10-day medium-horizon return | `extended` |
| 10 | `vol_10d` | $\text{std}\!\left(r_{t-9:t}\right)$ | 10-day short-term realized volatility | `extended` |
| 11 | `sma20_ratio` | $\frac{\text{Close}_t}{\text{SMA}_{20,t}}$ | Price position relative to 20-day short-term trend | `extended` |
| 12 | `macd_norm` | $\frac{\text{EMA}_{12}(\text{Close})_t - \text{EMA}_{26}(\text{Close})_t}{\text{Close}_t}$ | Price-normalized MACD (12/26 exponential trend spread) | `extended` |
| 13 | `macd_hist_norm` | $\frac{\text{MACD}_t - \text{EMA}_9(\text{MACD})_t}{\text{Close}_t}$ | Normalized MACD histogram (trend acceleration) | `extended` |
| 14 | `vol_regime` | $\frac{\text{vol}_{10d,t}}{\text{vol}_{20d,t} + 10^{-10}}$ | Short-term vs. medium-term volatility expansion ratio | `extended` |

*(Note: Exponential Moving Averages `EMA` use Pandas `.ewm(span=..., adjust=False).mean()`, which weights recent prices exponentially more heavily than older prices.)*

#### Forward Target Labeling (`generate_target(horizon=5)`)
For each trading day $t$, the pipeline computes `future_close = Close.shift(-5)` ($\text{Close}_{t+5}$) and assigns:
$$y_t = \begin{cases} 1 \text{ (Bullish Regime)} & \text{if } \text{Close}_{t+5} > \text{SMA}_{50,t} \\ 0 \text{ (Bearish Regime)} & \text{otherwise} \end{cases}$$
Lines 131–133 then explicitly restore `NaN` wherever `future_close` or `sma_50` is `NaN` (avoiding accidental `0` labels on unobservable tail rows). `clean_and_prepare()` replaces any `±inf` with `NaN` and drops all rows with missing values across features, `target`, `Close`, and `forward_return`—removing the `49` initial SMA-50 warmup days and `5` tail days, leaving **`1,200` clean trading days** (`2021-11-11` to `2026-08-25`).

> [!IMPORTANT]
> **Design Decision: Why Compare $\text{Close}_{t+5}$ Against $\text{SMA}_{50,t}$ Instead of $\text{Close}_t$?**  
> Short-horizon equity returns (`5` trading days) exhibit strong short-term mean reversion: after a sharp 5-day rally, prices frequently pause or pull back over the next 5 days even during a healthy bull market. Defining the label as $\text{Close}_{t+5} > \text{Close}_t$ therefore correlates *negatively* with positive trend and RSI strength, inverting learned feature weights. Anchoring the target to $\text{SMA}_{50,t}$ asks whether the market remains in an intermediate bullish trend 5 trading days from now, aligning the label cleanly with trend-regime persistence.

#### Chronological Splits & Zero-Leakage Standardization
In time-series machine learning, randomly shuffling rows causes **data leakage** (future observations appear in the training set and autocorrelation lets the model memorize local temporal neighborhoods). The following counts illustrate explicit `legacy_v1`; chronology and Train-only scaling alone do not purge forward-label overlap. Current `purged_v2` additionally removes boundary-crossing labels at every partition and fold. Both teaching split methods preserve chronological order:

1. **`train_test_split_scale(train_ratio=0.8)`** (Core Project 2):
   - Training set: first `80%` (`960` days: `2021-11-11` to `2025-09-10`, `67.40%` Bullish).
   - Test set: final `20%` (`240` days: `2025-09-11` to `2026-08-25`, `80.83%` Bullish).
2. **`train_val_test_split_scale(train_ratio=0.65, val_ratio=0.15)`** (Chapter 6 PyTorch Benchmark):
   - Training set: first `65%` (`780` days).
   - Validation set: next `15%` (`180` days) used for early stopping without touching test data.
   - Test set: final `20%` (`240` days) — **identical dates** to the 80/20 test set so all models compare directly.

**Zero-Leakage Z-Score Standardization:** Each feature column $j$ is centered to mean $0$ and scaled to standard deviation $1$ using **only** training-set statistics ($\mu_{\text{train}, j}$, $\sigma_{\text{train}, j}$):
$$x^{\text{scaled}}_{i,j} = \frac{x_{i,j} - \mu_{\text{train}, j}}{\sigma_{\text{train}, j}}$$
Any zero-variance column ($\sigma_{\text{train}, j} = 0$) is clamped to `1e-10` to prevent division by zero. Computing $\mu$ and $\sigma$ across the full dataset before splitting would leak future volatility and price distributions into training.

#### Sliding-Window 3D Sequence Construction (`create_sequences`)
Tabular models (`LogisticRegression`, `MLP`) read a 2D array of shape `(N, F)` (`N` days $\times$ `F` features), evaluating each day independently. Sequence models (`LSTM`, `GRU`, `1D-CNN`, `Transformer`) require a 3D array of shape `(num_windows, L, F)`, where each sample $i$ is a chronological window of $L = 20$ consecutive trading days $[t - 19, \dots, t]$.

In this legacy contiguous example, if you slice 20-day windows strictly inside `X_va_2d` (`180` rows), you would lose the first `19` days and end up with `161` predictions instead of `180`—misaligning with the 240-day test backtest. `Pipeline.create_sequences(..., prev_features_2d=...)` solves this without leakage by prepending the last `seq_len - 1` (`19`) rows from the end of the **preceding** chronological split:

```python
# In preprocessing_pipeline.py (Pipeline.create_sequences)
if prev_features_2d is not None:
    context = prev_features_2d[-(seq_len - 1):] if seq_len > 1 else np.empty((0, F))
    full_features = np.vstack([context, features_2d])
    trim_target = False
else:
    full_features = features_2d
    trim_target = True

shape = (num_seqs, seq_len, F)
strides = (full_features.strides[0], full_features.strides[0], full_features.strides[1])
X_seq = np.lib.stride_tricks.as_strided(full_features, shape=shape, strides=strides).copy()
```

- `np.lib.stride_tricks.as_strided(...).copy()` constructs all sliding windows in vectorized memory strides rather than a slow Python `for` loop, immediately copying into independent contiguous memory so mutating `X_seq` never aliases `full_features`.
- Current purged runs instead obtain context from contiguous observable feature history, including unlabeled purge-gap rows, transformed with frozen Train state. Do not concatenate only supervised partitions across gaps; `seq_len=1` needs no previous rows.
- Legacy result: `X_tr_3d` has `780 - 20 + 1 = 761` windows (no prior split exists), `X_va_3d` has `180` windows (using 19 trailing training rows), and `X_te_3d` has `240` windows (using 19 trailing validation rows)—aligned 1-to-1 with `ext_test_df` (`240` days).

---

### 3.2 `LogisticRegression` (`Market_Regime_Prediction/LogisticRegression.py`)

`LogisticRegression(learning_rate=0.05, n_epochs=3000, class_weight='balanced')` implements binary linear classification completely from scratch in NumPy.

#### Mathematical Formulation & Implementation

1. **Bias Term & Linear Logit (`fit`, `predict_proba`):**
   Prepends a column of ones (`X_with_bias = np.c_[np.ones((m, 1)), X]`) so weight vector $w \in \mathbb{R}^{n+1}$ stores the intercept/bias $w_0$ followed by feature weights $w_1, \dots, w_n$. Weights are initialized to zeros (`np.zeros((n, 1))`). For each sample, the linear combination $z = X_{\text{bias}} w$ represents the predicted **log-odds** (logit).

2. **Numerically Stable Sigmoid (`sigmoid_`):**
   Maps any real-valued logit $z \in (-\infty, +\infty)$ into a probability $\hat{y} \in (0, 1)$:
   $$\sigma(z) = \frac{1}{1 + e^{-z}}$$
   `np.clip(z, -500, 500)` prevents floating-point overflow in `np.exp(-z)` for large negative $z$.

3. **Inverse-Frequency Balanced Class Weighting (`fit`):**
   Because the training set is imbalanced (`67.40%` Bullish vs. `32.60%` Bearish), an unweighted classifier can achieve low loss mainly by predicting `1` almost everywhere. Setting `class_weight='balanced'` computes class proportions $p_1 = \text{mean}(y = 1)$ and $p_0 = \text{mean}(y = 0)$ and assigns sample weights:
   $$\omega_1 = \frac{0.5}{p_1}, \qquad \omega_0 = \frac{0.5}{p_0}$$
   On `67.40%` Bullish training data, $\omega_1 \approx 0.74$ and $\omega_0 \approx 1.53$—penalizing Bearish (`0`) misclassifications roughly twice as heavily as Bullish (`1`) errors so both classes exert equal total weight ($p_1 \omega_1 = p_0 \omega_0 = 0.5$) in the loss sum.

4. **Weighted Binary Cross-Entropy Loss (`compute_cost`):**
   Measures how far predicted probabilities $\hat{y}_i = \sigma(X_{\text{bias}, i} w)$ are from true binary labels $y_i \in \{0, 1\}$, clipping $\hat{y}_i$ to $[10^{-15}, 1 - 10^{-15}]$ so $\ln(0)$ never yields $-\infty$:
   $$J(w) = -\frac{1}{m}\sum_{i=1}^{m} \omega_i \Big[y_i \ln(\hat{y}_i) + (1 - y_i)\ln(1 - \hat{y}_i)\Big]$$

5. **Gradient & Batch Gradient Descent (`compute_gradient`, `gradient_descent`):**
   Differentiating $J(w)$ with respect to $w$ yields the exact vector gradient:
   $$\nabla_w J(w) = \frac{1}{m} X_{\text{bias}}^\top \big(\omega \odot (\hat{y} - y)\big)$$
   where $\odot$ denotes element-wise multiplication. Each of the `3,000` epochs updates all weights simultaneously in the negative gradient direction:
   ```python
   # In LogisticRegression.py (gradient_descent)
   for i in range(self.epochs):
       grad = self.compute_gradient(X, y)
       self.w = self.w - self.lr * grad
       self.cost_history.append(self.compute_cost(X, y))
   ```

6. **Causal Probability Smoothing & Thresholding (`predict`):**
   Daily indicator fluctuations can flip raw probabilities across a boundary for a single day. `predict(X, threshold=0.22, smooth_window=3)` computes a **causal** 3-day rolling average (using only indices $[ \max(0, i - 2) : i + 1 ]$, never future days $> i$) before applying `probs >= threshold`.

7. **Pure-NumPy Evaluation Metrics:**
   Implements `confusion_matrix` (`[[TN, FP], [FN, TP]]`), `accuracy_test`, `precision_score` ($\frac{TP}{TP + FP}$), `recall_score` ($\frac{TP}{TP + FN}$), `f1_score` ($\frac{2 \cdot \text{Precision} \cdot \text{Recall}}{\text{Precision} + \text{Recall}}$), `baseline_accuracy` ($\text{mean}(y_{\text{true}} = 1)$, i.e., always predicting Bullish), and `evaluate()`.

> [!WARNING]
> **Design Decision & Leakage Caveat: Balanced Class Weights vs. `0.22` / `0.30` Decision Thresholds**  
> Because `class_weight='balanced'` weights Bearish (`0`) samples roughly twice as strongly as Bullish (`1`) samples during training on a `67.40%` Bullish dataset, learned probabilities shift downward compared to an unweighted model. Consequently, the notebook evaluates `predict()` at `threshold=0.22` (for 4F Logistic Regression, LSTM, 1D-CNN, and Transformer) and `threshold=0.30` (for 14F Logistic Regression, MLP, and GRU), whereas `MLHybridStrategy` defaults to `0.50` if passed continuous probabilities.  
> **Important methodological caveat:** In Chapter 3's 80/20 split, there is no separate validation set. Whenever a classification threshold is tuned away from `0.50`, choosing that threshold by inspecting `X_test` results introduces **threshold-selection leakage**; in rigorous production pipelines, thresholds must be calibrated strictly on a held-out validation split (such as Chapter 6's `15%` `val` set) before touching `X_test`.

---

### 3.3 Out-of-Sample Classification Results (Chapter 3)

Evaluated across the `240` test days (`2025-09-11` to `2026-08-25`) in [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) (Cells 9–10):

- **Loss convergence:** Weighted BCE loss declined monotonically from `0.6773` (initial) to `0.3363` (epoch `3,000`).
- **Classification performance vs. naive baseline (`80.83%` Always-Bullish):**
  - **Accuracy:** `83.75%` (`+2.92` percentage points above the Always-Bullish baseline)
  - **Precision:** `86.05%` | **Recall:** `95.36%` | **F1-Score:** `0.9046`
  - **Confusion Matrix:** `TN = 16` (correctly identified Bearish days), `FP = 30`, `FN = 9`, `TP = 185` (`215` Bullish / `25` Bearish predictions).
- **Economic interpretation of learned weights (`clf.w[1:]`):**
  - `sma50_ratio`: **`+2.28`** (strongest positive weight—price strength above the 50-day SMA is the primary predictor of continued bullish regime)
  - `rsi_14`: **`+0.58`** (positive upward momentum weight)
  - `ret_5d`: **`+0.05`** (mild short-term return confirmation)
  - `vol_20d`: **`-0.04`** (negative volatility weight—elevated volatility shifts probability toward bearishness)

---

## 4. System Integration: `MLHybridStrategy`

[`MLHybridStrategy`](Trading%20Strategies%20Backtesting%20System/strategy.py#L120-L184) bridges Project 2's classifier into Project 1's backtester by subclassing `Strategy` and gating a base technical strategy with an aligned array of regime predictions.

### Class Mechanics (`__init__` and `generate_signal`)

- **Defensive input normalization (`__init__`):**
  1. Converts `ml_predictions` to a 1D NumPy array via `np.asarray(ml_predictions).ravel()`.
  2. **Continuous probability safeguard:** If `ml_arr` contains floating-point probabilities strictly inside $(0, 1)$, emits a `UserWarning` and thresholds at `0.5` (`(ml_arr >= 0.5).astype(int)`).
  3. **Length safeguard:** Checks `len(ml_predictions)` against `base_strategy`; if shorter, emits a `UserWarning` and right-aligns predictions onto the end of the backtest period while defaulting leading unmatched days to `0` (cash).

- **Two-Key Gating Logic (`generate_signal`):**

```python
# In strategy.py (MLHybridStrategy.generate_signal)
self.base_strategy.generate_signal()
base_signal = self.base_strategy.data['signal'].values

if 'short_average_close' in self.base_strategy.data.columns:
    fast_trend = (
        self.base_strategy.data['Close'].values
        > self.base_strategy.data['short_average_close'].values
    ).astype(int)
    tech_active = (base_signal == 1) | (fast_trend == 1)
else:
    tech_active = (base_signal == 1)

hybrid_signal = np.where(tech_active & (self.ml_predictions == 1), 1, 0)
```

When `base_strategy` is `MACrossover` (which populates `short_average_close` = `SMA_20`), `MLHybridStrategy` holds a long position (`1`) if and only if **both** conditions are satisfied simultaneously:
1. **Technical Trend Condition:** `MACrossover == 1` (`SMA_20 > SMA_50`) **OR** `Close > SMA_20`.
2. **ML Regime Condition:** `ml_predictions == 1` (classifier predicts Bullish).

> [!NOTE]
> **Design Decision: Why Include `Close > SMA_20` Inside the Technical Condition?**  
> After a market correction, the `20/50` SMA crossover reacts slowly—price must rally for many days before the 20-day average climbs back above the 50-day average. Allowing entry when **either** `SMA_20 > SMA_50` **or** `Close > SMA_20` lets the hybrid strategy re-enter recovery trends promptly once price reclaims its 20-day average, while the strict `AND (ml_predictions == 1)` constraint immediately forces an exit to cash whenever the ML classifier detects a Bearish regime (`0`).

### Out-of-Sample Integration Results (Chapter 4, `240` Test Days: `2025-09-11` to `2026-08-25`)

All strategies begin with \$100,000 cash, using `full_data=df_spy` for indicator warmup before simulating exclusively on `test_df` (Cells 12 & 14):

| Strategy (`240` Out-of-Sample Days) | Final Portfolio | Total Return | Sharpe Ratio | Max Drawdown | Win Rate | Profit Factor | Total Trades\* |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY`) | \$117,755.64 | 17.76% | 1.39 | 8.88% | — | — | 1 |
| Dual MA Crossover (20/50) | \$113,719.77 | 13.72% | 1.27 | 5.05% | 100.0% | `inf` | 2 |
| RSI Mean Reversion (14-day, 30/70) | \$108,915.73 | 8.92% | 1.50 | 4.55% | 100.0% | `inf` | 2 |
| **Hybrid + NumPy `LogisticRegression` (4F)** | **\$116,955.17** | **16.96%** | **1.54** | **4.47%** | **100.0%** | **`inf`** | **3** |

*\*`Total Trades` reports `len(bt.trade_profits)`, which includes the unrealized mark-to-market result of any position open on the final test day.*

**Integration Takeaway:** Filtering `MACrossover` through the 4-feature `LogisticRegression` regime classifier raised return from `13.72%` to `16.96%` (nearly matching Buy & Hold's `17.76%`), lifted the Sharpe Ratio from `1.27` to `1.54` (highest among all four Chapter 4 strategies), and reduced maximum drawdown from `8.88%` (Buy & Hold) and `5.05%` (`MACrossover`) down to `4.47%` by moving into cash during the February–April 2026 pullback (`SPY` dropping from \$682 to \$630).

---

## 5. PyTorch Fundamentals Primer (For Python Beginners)

Before reading [`torch_models.py`](Market_Regime_Prediction/torch_models.py), here are the eight core PyTorch mechanisms used throughout Chapter 6. Each explanation states exactly how PyTorch structures arrays, computes gradients, and updates parameters in memory.

### 1. Tensors, `dtype`, and Shapes
A **`torch.Tensor`** is PyTorch's multi-dimensional numeric array (structurally similar to a `numpy.ndarray`), extended with GPU acceleration support and automatic differentiation tracking. Neural network weights and inputs default to 32-bit floating-point (`torch.float32`, vs. NumPy's default 64-bit `float64`) for faster matrix arithmetic and lower memory usage. Calling `.contiguous()` ensures array elements sit in sequential order in memory so operations like view/flatten/transpose work reliably. Throughout `torch_models.py`, tensor dimensions follow three shapes:
- `(B, F)`: `B` samples (batch size) $\times$ `F` features (e.g., `32 x 14`).
- `(B, L, F)`: `B` samples $\times$ `L` time steps (`seq_len = 20`) $\times$ `F` features (used by `LSTM`, `GRU`, `Transformer`).
- `(B, F, L)`: channels-first permutation required by `nn.Conv1d` (where each feature acts as a 1D signal channel along length `L`).

### 2. Compute Devices (`cpu`, `cuda`, `mps`)
Every tensor and `nn.Module` resides on a specific hardware device: `cpu` (system processor), `cuda` (NVIDIA GPU), or `mps` (Apple Silicon Metal Performance Shaders GPU). PyTorch requires both model parameters and input tensors to live on the same device (`model.to(self.device)` and `batch_x = batch_x.to(self.device)`). Calling `.detach().cpu().numpy()` detaches a tensor from gradient tracking, moves it to system RAM, and converts it back into a NumPy array for Matplotlib or metric functions.

### 3. `Dataset` and `DataLoader`
- **`torch.utils.data.Dataset`:** An abstract class requiring `__len__()` (returns total sample count) and `__getitem__(idx)` (returns the `idx`-th `(X, y)` pair or `X` tensor).
- **`torch.utils.data.DataLoader`:** Wraps a `Dataset` to yield mini-batches of size `batch_size` (e.g., `32` samples per gradient step).
- **Why `shuffle=True` during training does not cause lookahead leakage here:** All 20-day sequence windows `(X_tr_3d[i], y_tr_3d[i])` are built *entirely inside the past training split* before shuffling. Each window is a self-contained `(features_at_t-19..t, label_for_t+5)` sample; shuffling mini-batch order during gradient descent prevents consecutive correlated days from skewing sequential parameter updates, while `val_loader` and inference `DataLoader` strictly keep `shuffle=False` to preserve calendar order.

### 4. `nn.Module`, Layers, and `forward()`
Every PyTorch network subclasses `torch.nn.Module`. Layers assigned inside `__init__` (such as `nn.Linear`, `nn.LSTM`, `nn.Conv1d`) automatically register their learnable weight/bias `Parameter` tensors so `self.model.parameters()` returns all trainable numbers in one collection. Calling `logits = self.model(batch_x)` invokes `forward(batch_x)` automatically while executing any registered hooks and building the dynamic **computation graph** of operations applied to `batch_x`.

### 5. Automatic Differentiation (`autograd`) and the 5-Step Training Loop
In `LogisticRegression.py`, we derived and coded $\nabla_w J(w)$ manually. PyTorch eliminates manual derivative formulas via **reverse-mode automatic differentiation (`autograd`)**: every arithmetic operation in `forward()` records a node in a directed acyclic graph, and calling `loss.backward()` traverses that graph backward via the multivariable chain rule to populate `param.grad` ($\frac{\partial \text{loss}}{\partial \text{param}}$) on every learnable weight.

Inside `DeepRegimeClassifier.fit()`, each mini-batch executes five exact lines:

```python
# In torch_models.py (DeepRegimeClassifier.fit)
optimizer.zero_grad()          # 1. Clear gradients accumulated from the previous batch
logits = self.model(batch_x)   # 2. Forward pass: compute raw output scores (B, 1)
loss = criterion(logits, batch_y)  # 3. Evaluate weighted Binary Cross-Entropy loss
loss.backward()                # 4. Backpropagation: compute d(loss)/d(param) for all weights
optimizer.step()               # 5. Update weights using AdamW
```

- **Why `optimizer.zero_grad()` is mandatory:** PyTorch *adds* (accumulates) new gradients onto `param.grad` by default; failing to zero them before `loss.backward()` would mix gradients across unrelated batches.
- **`torch.optim.AdamW`:** An adaptive gradient optimizer that maintains per-parameter exponential moving averages of both first moments (gradients) and second moments (squared gradients), plus **decoupled weight decay** (`weight_decay`), which shrinks large weights smoothly each step without distorting adaptive learning rates.

### 6. Logits vs. Probabilities (`nn.BCEWithLogitsLoss`)
All five PyTorch models output raw unbounded scores called **logits** ($z \in (-\infty, +\infty)$) rather than probabilities in $(0, 1)$. During training, `nn.BCEWithLogitsLoss(pos_weight=...)` applies sigmoid and Binary Cross-Entropy in one fused formula using the log-sum-exp numerical trick—preventing floating-point underflow/overflow from computing `log(sigmoid(z))` in two separate steps. At inference (`predict_proba`), `torch.sigmoid(logits)` converts raw logits back into probabilities in $[0, 1]$.

### 7. `model.train()` vs. `model.eval()` and `torch.no_grad()`
- `model.train()` activates stochastic `Dropout` (randomly zeroing a fraction `p` of activations) and instructs `BatchNorm1d` to normalize using current mini-batch statistics while updating running averages.
- `model.eval()` disables `Dropout` (passing all activations deterministically scaled) and switches `BatchNorm1d` to its frozen learned running mean/variance.
- `with torch.no_grad():` disables computation-graph recording during validation and inference, reducing RAM/VRAM usage and accelerating forward passes.

### 8. Regularization & Early Stopping
Because `780` training days (`761` windows) is a small sample size for neural networks, three mechanisms prevent **overfitting** (memorizing historical training noise instead of generalizing):
- **Normalization (`LayerNorm` / `BatchNorm1d`):** Re-centers and re-scales intermediate layer activations to stabilize gradient magnitudes.
- **`Dropout(p)` & `weight_decay`:** Randomly zeroes hidden activations during training (`p = 0.20–0.25`) so no single hidden unit dominates, while `weight_decay` penalizes overly large weight magnitudes.
- **Early Stopping (`patience=15`):** After every training epoch, `fit()` computes `epoch_val_loss` on the held-out validation set (`X_va`). Whenever validation loss improves by more than `1e-4`, it saves an in-memory snapshot `copy.deepcopy(self.model.state_dict())`. If `15` consecutive epochs pass without improvement, training halts and `self.model.load_state_dict(best_weights)` restores the lowest-validation-loss checkpoint rather than keeping weights from the final epoch.

---

## 6. Optional Extension: PyTorch Deep Learning Architectures

All neural architectures live in [`Market_Regime_Prediction/torch_models.py`](Market_Regime_Prediction/torch_models.py) and share one unified interface through `DeepRegimeClassifier`.

### 6.1 `RegimeDataset`
Wraps 2D tabular `(N, F)` or 3D sequence `(N, L, F)` inputs (and optional binary targets `(N, 1)`) from NumPy arrays, Pandas DataFrames/Series, or PyTorch Tensors. Each array is copied into an independent, contiguous `float32` tensor (`clone().detach()` / `np.ascontiguousarray(..., dtype=np.float32)`) so mutating external arrays after dataset creation cannot corrupt dataset tensors, and validates `len(self.X) == len(self.y)`.

---

### 6.2 `MLPRegimeNet` — Tabular Multi-Layer Perceptron
Processes single-day feature vectors `(B, 14)` without temporal sequence memory. For `num_layers=2`, `hidden_dim=32`, and `dropout=0.25` (the Chapter 6 notebook configuration), the exact tensor transformation pipeline is:

```text
Input (B, 14)
  -> Linear(14 -> 32) -> LayerNorm(32) -> ReLU -> Dropout(0.25)
  -> Linear(32 -> 16) -> LayerNorm(16) -> ReLU -> Dropout(0.25)
  -> Linear(16 -> 1) -> Output logit (B, 1)
```

- `ReLU(x) = max(0, x)` introduces non-linearity, allowing combinations/interactions across indicators (e.g., high volatility paired with negative MACD) that linear Logistic Regression cannot separate directly.
- Each subsequent hidden layer halves `curr_hidden` (`32 -> 16`), funneling representations into a 1-dimensional logit.

---

### 6.3 `RecurrentRegimeNet` — Sequential `LSTM` and `GRU`
Processes 3D chronological windows `(B, 20, 14)` step-by-step from day $t-19$ through day $t$. Rejects non-3D inputs (`x.ndim != 3`) with an explicit `ValueError`.

- **LSTM (`cell_type='lstm'`):** Maintains two vectors at every time step $t$: a short-term hidden state $h_t \in \mathbb{R}^{32}$ and a long-term cell state $c_t \in \mathbb{R}^{32}$. Three sigmoid-gated matrices (`forget`, `input`, `output` gates) regulate how much prior memory in $c_{t-1}$ is retained, updated with new feature inputs, and exposed as $h_t$.
- **GRU (`cell_type='gru'`):** Streamlines the LSTM into a single hidden state $h_t \in \mathbb{R}^{32}$ controlled by two gates (`update` and `reset` gates), cutting recurrent parameter count by roughly 25%—often reducing overfitting on small datasets (`761` windows).
- **Readout:** `out, _ = self.rnn(x)` yields hidden states for all 20 steps `(B, 20, 32)`; `last_step = out[:, -1, :]` extracts only the final step's summarized representation `(B, 32)`, applies `Dropout(0.20)`, and projects via `Linear(32 -> 1)`. *(Note: PyTorch's internal `rnn_dropout` parameter is active only when `num_layers > 1`, so for `num_layers=1` regularization happens via `self.dropout` before `self.fc` and `AdamW` `weight_decay`.)*

---

### 6.4 `Conv1DRegimeNet` — 1D Temporal Convolutional Network
Scans local multi-day temporal motifs (such as 3-day momentum shifts or volatility spikes) across the 20-day window in parallel using sliding convolutional filters (`kernel_size=3`, `padding=1`):

```text
Input (B, 20, 14)
  -> permute(0, 2, 1) -> (B, 14, 20)                  [14 feature channels over 20 days]
  -> Conv1d(14 -> 32, k=3, pad=1) -> BatchNorm1d(32) -> ReLU   -> (B, 32, 20)
  -> Conv1d(32 -> 64, k=3, pad=1) -> BatchNorm1d(64) -> ReLU   -> (B, 64, 20)
  -> AdaptiveAvgPool1d(1) -> flatten -> (B, 64)       [averages each filter across all 20 days]
  -> Dropout(0.20) -> Linear(64 -> 1) -> Output logit (B, 1)
```

Because `AdaptiveAvgPool1d(1)` averages each of the `64` learned filter maps across the full 20-day window, `Conv1DRegimeNet` emphasizes *whether* a multi-day chart pattern appeared anywhere in the lookback window, making predictions smoother over time than single-day `MLP` outputs.

---

### 6.5 `SinusoidalPositionalEncoding` & `TransformerRegimeNet`
Unlike RNNs (which process days sequentially) or 1D-CNNs (which convolve local 3-day neighborhoods), a **self-attention Transformer** compares every day in the 20-day window directly against every other day in parallel:

1. **Feature Projection & Positional Encoding:** `Linear(14 -> 32)` projects each day into a 32-dimensional embedding space `(B, 20, 32)`. Because self-attention is permutation-equivariant (orderless) on its own, `SinusoidalPositionalEncoding` adds fixed sine/cosine waves at geometric frequencies (Vaswani et al., 2017) so every lookback offset $t-19 \dots t$ has a unique position signature:
   $$PE_{(pos, 2i)} = \sin\!\left(\frac{pos}{10000^{2i / d_{\text{model}}}}\right), \qquad PE_{(pos, 2i+1)} = \cos\!\left(\frac{pos}{10000^{2i / d_{\text{model}}}}\right)$$
2. **Multi-Head Self-Attention (`nn.MultiheadAttention`, `embed_dim=32`, `num_heads=4`):** Splits the 32-dimensional embeddings into 4 heads of dimension $d_k = 8$ each, forming Query ($Q$), Key ($K$), and Value ($V$) projections and computing attention weights:
   $$\text{Attention}(Q, K, V) = \text{softmax}\!\left(\frac{QK^\top}{\sqrt{d_k}}\right)V$$
   Each row of the resulting `(B, 20, 20)` matrix `self.last_attention_weights` (averaged across the 4 heads via `average_attn_weights=True`) sums to `1.0` and shows exactly how strongly each sequence step weights every historical day in the lookback window.
3. **Residual Connections, Normalization, & Readout:** Adds residual skip connections (`x_emb + dropout(attn_out)`), applies `LayerNorm`, passes through a 2-layer feed-forward network (`32 -> 64 -> 32`) with another residual + `LayerNorm`, and extracts the final position `x[:, -1, :]` $\rightarrow$ `Dropout(0.20)` $\rightarrow$ `Linear(32 -> 1)`. *(Note: `__init__` accepts `num_layers` for signature parity, while `forward()` executes a single explicit `MultiheadAttention` block so `need_weights=True` exposes interpretable attention matrices directly.)*

---

### 6.6 `DeepRegimeClassifier` — Unified Wrapper Matching `LogisticRegression`

`DeepRegimeClassifier` wraps all five neural models behind the **exact same public interface** as `LogisticRegression`:
- **Training & Prediction:** `fit(X_train, y_train, X_val=None, y_val=None)`, `predict_proba(X)` $\rightarrow$ `(N, 1)`, `predict(X, threshold=0.22, smooth_window=3)` $\rightarrow$ `(N, 1)`.
- **Device Selection:** Automatically probes Apple Silicon `mps`, then `cuda`, falling back safely to `cpu` (`device` parameter can override).
- **Balanced Loss Equivalence:** When `class_weight='balanced'`, computes `pos_weight_val = n0 / max(n1, 1.0)` on training labels and passes it to `nn.BCEWithLogitsLoss(pos_weight=...)`. Multiplying positive-class log terms by $N_0 / N_1$ produces the exact same class-balance ratio ($\frac{N_0 / N_1}{1} = \frac{0.5 / p_1}{0.5 / p_0}$) as `LogisticRegression`'s `_w1 / _w0`.
- **History & Diagnostics:** Exposes `train_loss_history`, `val_loss_history`, `cost_history` (alias of `train_loss_history`), pure-NumPy `roc_auc_score`, `balanced_accuracy_score`, `log_loss_score`, `evaluate(y_true, y_pred, y_prob=None)`, and `get_attention_weights(X=None, aggregate=None)` for Transformer interpretability.
- **Notebook Hyperparameters (Cell 21):** Uses `AdamW(lr=0.001, weight_decay=1e-3)`, `batch_size=32`, `n_epochs=60`, `patience=15`, `random_state=42`, `class_weight='balanced'`. *(Class defaults when instantiated with no overrides are `n_epochs=100`, `weight_decay=1e-4`.)*

---

### 6.7 Executed Chapter 6 Benchmark Results (`240` Out-of-Sample Test Days)

All five PyTorch models trained on Apple Silicon (`mps`) with early stopping restoring best-validation weights (Cell 21):
- **MLP:** `25` epochs run, best validation epoch `10` (`Val BCE = 0.2288`)
- **LSTM:** `30` epochs run, best validation epoch `15` (`Val BCE = 0.1645`)
- **GRU:** `44` epochs run, best validation epoch `29` (`Val BCE = 0.1470` — lowest validation BCE)
- **1D-CNN:** `27` epochs run, best validation epoch `12` (`Val BCE = 0.2281`)
- **Transformer:** `30` epochs run, best validation epoch `15` (`Val BCE = 0.1833`)

#### Classification Benchmark (Cell 23 — `240` Test Days, `80.83%` Always-Bullish Baseline)

| Model | Threshold | Accuracy | Precision | Recall | F1-Score | ROC-AUC | PR-AP | TN | FP | FN | TP |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `LogisticRegression` (4F, NumPy) | `0.22` | 83.75% | 86.05% | 95.36% | 0.905 | 0.856 | 0.961 | 16 | 30 | 9 | 185 |
| `LogisticRegression` (14F, NumPy) | `0.30` | **85.42%** | 87.68% | 95.36% | **0.914** | 0.876 | 0.968 | 20 | 26 | 9 | 185 |
| `MLP` (PyTorch) | `0.30` | 83.33% | **91.85%** | 87.11% | 0.894 | 0.861 | 0.961 | **31** | **15** | 25 | 169 |
| `LSTM` (PyTorch) | `0.22` | 84.17% | 86.45% | 95.36% | 0.907 | **0.885** | **0.973** | 17 | 29 | 9 | 185 |
| `GRU` (PyTorch) | `0.30` | 83.75% | 91.01% | 88.66% | 0.898 | 0.870 | 0.966 | 29 | 17 | 22 | 172 |
| `1D-CNN` (PyTorch) | `0.22` | 82.08% | 82.97% | **97.94%** | 0.898 | 0.736 | 0.921 | 7 | 39 | **4** | **190** |
| `Transformer` (PyTorch) | `0.22` | 82.50% | 86.54% | 92.78% | 0.896 | 0.852 | 0.960 | 18 | 28 | 14 | 180 |

#### Portfolio Backtesting Benchmark via `MLHybridStrategy` (Cell 27 — \$100,000 Start)

| Strategy / Regime Filter | Final Portfolio | Total Return | Sharpe Ratio | Max Drawdown | Win Rate | Profit Factor | Closed Trades\* |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY`) | \$117,755.64 | 17.76% | 1.39 | 8.88% | — | — | 1 |
| Dual MA (20/50) | \$113,719.77 | 13.72% | 1.27 | 5.05% | 100.0% | `inf` | 2 |
| RSI Mean Reversion | \$108,915.73 | 8.92% | 1.50 | 4.55% | 100.0% | `inf` | 2 |
| `Hybrid + LogisticRegression (4F)` | \$116,955.17 | 16.96% | 1.54 | **4.47%** | 100.0% | `inf` | 3 |
| `Hybrid + LogisticRegression (14F)` | \$116,955.17 | 16.96% | 1.54 | **4.47%** | 100.0% | `inf` | 3 |
| `Hybrid + MLP` | \$107,853.00 | 7.85% | 0.84 | 7.44% | 50.0% | 3.66 | 8 |
| `Hybrid + LSTM` | \$118,387.12 | 18.39% | 1.62 | 4.75% | 100.0% | `inf` | 4 |
| `Hybrid + GRU` | \$119,737.44 | 19.74% | 1.84 | 4.49% | 100.0% | `inf` | 7 |
| **`Hybrid + 1D-CNN`** | **\$122,179.32** | **22.18%** | **1.87** | 5.05% | 100.0% | `inf` | 2 |
| `Hybrid + Transformer` | \$116,234.88 | 16.23% | 1.48 | 5.97% | 60.0% | 16.77 | 5 |

*\*`Closed Trades` column in Cell 27 displays `len(bt.trade_profits)`, which includes any mark-to-market open position at the final bar.*

> [!CAUTION]
> **Critical Benchmark Caveats & Observations**
> 1. **Why `LogisticRegression (4F)` and `(14F)` gave identical backtest metrics (`16.96%`, `1.54` Sharpe, `4.47%` Max DD):** Although `14F` improved classification accuracy (`85.42%` vs `83.75%`, catching `4` additional Bearish days), those differing predictions occurred either when the technical gate `(MACrossover == 1 | Close > SMA_20)` was already `0` or on single-day boundary shifts that did not alter entry/exit transition dates inside `MLHybridStrategy`.
> 2. **Classification metrics vs. trading return (`1D-CNN` vs. `MLP`):** `1D-CNN` scored the lowest `ROC-AUC` (`0.736`), yet produced the highest hybrid return (`22.18%`, `1.87` Sharpe) because its high Bullish recall (`97.94%`, only `2` trades) stayed invested through trending gains while exiting around the major drawdown. Conversely, single-day tabular `MLP` had the highest Bearish specificity (`TN = 31`) yet produced the worst hybrid return (`7.85%`, `0.84` Sharpe, `8` trades) because rapid single-day flips (`FN = 25`) triggered frequent whipsaw exits and re-entries.
> 3. **Exploratory sample size:** Results come from one `240`-day out-of-sample period on one ETF (`SPY`) involving `2` to `8` trades, with classification accuracy `1.25` to `4.59` percentage points above the `80.83%` majority baseline. Treat the PyTorch comparison as exploratory empirical evidence rather than statistically conclusive proof of permanent outperformance.

---

## 7. Visualization & Model Interpretability Suite

[`Market_Regime_Prediction/visualizations.py`](Market_Regime_Prediction/visualizations.py) configures Matplotlib safely for headless environments (`matplotlib.use('Agg')` with a writable `MPLCONFIGDIR` temp directory) and implements ROC and Precision-Recall integration in pure NumPy (`_compute_roc_curve`, `_compute_pr_curve`) without `scikit-learn`.

### Part A: Exploratory Data Analysis (EDA)
1. **`plot_feature_correlation_heatmap(df, feature_names, target_col='target')`:** Computes the Pearson linear correlation matrix across all `14` features and `target`, exposing collinearity clusters (e.g., `ret_5d`, `ret_10d`, `sma20_ratio`, `sma50_ratio`, `rsi_14`) and inverse volatility relationships.
2. **`plot_regime_feature_distributions(df, feature_names, target_col='target')`:** Renders density-normalized histograms comparing feature distributions (with median dashed lines) conditioned on `target == 1` (Bullish, green) vs. `target == 0` (Bearish, red).
3. **`plot_volatility_regime_timeline(df, train_ratio=0.65, val_ratio=0.15)`:** Renders a synchronized 3-panel timeline showing (1) `Close` + `SMA_50` shaded by chronological Train/Val/Test spans, (2) `vol_10d` vs. `vol_20d` volatility clustering, and (3) the ground-truth binary regime target strip.

### Part B: Model Diagnostics & Interpretability
4. **`plot_training_curves_grid(models_dict)`:** Plots Train vs. Validation BCE loss across epochs for every model, marking the minimum-validation-loss early-stopping checkpoint with a vertical dashed line and star marker.
5. **`plot_confusion_matrix_grid(eval_results_dict)`:** Displays row-normalized 2x2 heatmaps (`TN`, `FP`, `FN`, `TP` counts and row percentages) annotated with Accuracy and F1-Score.
6. **`plot_roc_pr_curves(models_probs_dict, y_true)`:** Plots Receiver Operating Characteristic (`FPR` vs. `TPR` with trapezoidal `ROC-AUC`) alongside Precision-Recall curves (`Recall` vs. `Precision` with Average Precision `PR-AP` and the `0.81` prevalence baseline).
7. **`plot_feature_importance_heatmap(models_dict, X_test, y_test, feature_names, metric='f1', n_repeats=5)`:** Computes model-agnostic **Permutation Feature Importance** across both 2D tabular (`(N, F)`) and 3D sequential (`(N, L, F)`) classifiers via `_resolve_model_inputs`. For each feature column `f_idx`, it randomly shuffles feature values across samples (`n_repeats=5` times) while holding all other features fixed and measures the resulting average degradation in F1/Accuracy/AUC or mean absolute probability shift $|\Delta p|$ (`metric='prob_shift'`, used in Cell 25).
8. **`plot_transformer_attention_heatmap(transformer_model, X_sample=None, seq_len=20)`:** Plots the $20 \times 20$ softmax-normalized self-attention weight matrix extracted from `TransformerRegimeNet`. Because classification reads `x[:, -1, :]`, the bottom row (`Query = t`, highlighted in crimson) directly reveals which prior lookback offsets (`t-19` to `t`) received the highest attention weights when forming the regime output.

### Part C: Portfolio & Strategy Analytics
9. **`plot_regime_agreement_barcode(test_dates, close_prices, predictions_dict, y_true=None)`:** Pairs the `240`-day `SPY` close price curve with a stacked horizontal binary heatmap (green = `1` Bullish, red = `0` Bearish) comparing Ground Truth against all seven models—making single-day whipsaws (like `MLP`) vs. smooth regime blocks (`LogisticRegression`, `LSTM`, `1D-CNN`) visually immediate.
10. **`plot_risk_return_frontier(metrics_dict)`:** Plots `Max Drawdown Magnitude (%)` on the x-axis (left = lower risk) against `Total Return (%)` on the y-axis (up = higher return), scaling both bubble size and color by Annualized Sharpe Ratio.

---

## 8. Notebook Walkthrough & Verification Test Suite Summary

### 8.1 `TradingNotebook.ipynb` Chapter Map

[`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) executes all modules end-to-end across `29` cells (Chapters 1–6):

| Chapter | Cells | Topic & Core Modules Used | Key Outputs |
| :--- | :---: | :--- | :--- |
| **Setup & Ch. 1** | `0–3` | Imports & `DataPipeline.fetch_data("SPY_5_years")` | `1,254` daily bars (`2021-09-02` to `2026-09-01`) |
| **Chapter 2** | `4–6` | Standalone `MACrossover` (20/50) & `RSIMeanReversion` (14, 30/70) + `Backtest` | 5-year metrics (`18.54%` MA, `32.48%` RSI vs `79.85%` B&H) |
| **Chapter 3** | `7–10` | `Pipeline` (4F, 80/20) + NumPy `LogisticRegression` training & evaluation | Loss curve, `83.75%` acc, Confusion Matrix, feature weights chart |
| **Chapter 4** | `11–14` | `MLHybridStrategy` vs. Buy & Hold, Dual MA, and RSI on `test_df` (`240` days) | Hybrid `16.96%` return, `1.54` Sharpe, `4.47%` max DD + Figures 3–5 |
| **Chapter 5** | `15` | Written research report synthesizing Project 1, Project 2, and hybrid findings | Complete technical narrative and economic interpretation |
| **Chapter 6** | `16–28` | Optional PyTorch Benchmark (`14F`, 65/15/20, 3D windows, 5 DL models, `visualizations.py`) | Training curves, CM grid, ROC/PR, permutation importance, attention map, barcode, Pareto frontier |

#### Running the Project Locally

```bash
# From repository root after the root quickstart installation and scratch-path setup
# Preserve the original .venv and set DB/cache/plotting paths before any app imports.
source .venv-tv-migration/bin/activate
cd "Trading Strategies Backtesting System"
../.venv-tv-migration/bin/jupyter notebook TradingNotebook.ipynb
```

---

### 8.2 Verification Test Suite Summary (`tests/`)

The original suite inventory below is historical teaching context, not a current release-pass count. Use [root verification guidance](README.md#verification--test-suites) and the current isolation-aware runner for current discovery, phase gates, dual baselines, browser acceptance and five harnesses. Set all four disposable storage variables before imports. The repository includes a multi-layered automated suite:

- **4-Tier Opaque-Box E2E Suite ([`tests/e2e/`](tests/e2e/run_tests.py)):** Total of `89` tests structured around mathematical reference oracles defined in [`test_helpers.py`](tests/e2e/test_helpers.py):
  - **Tier 1 — Feature Coverage ([`test_tier1_features.py`](tests/e2e/test_tier1_features.py), `38` tests):** Verifies all 14 stationary features against mathematical formulas, chronological 65/15/20 splits, zero-leakage Z-score statistics, 3D warmup sequence generation, all PyTorch network forward/shape contracts, and baseline `LogisticRegression`.
  - **Tier 2 — Boundary & Corner Cases ([`test_tier2_boundaries.py`](tests/e2e/test_tier2_boundaries.py), `25` tests):** Tests empty/short inputs (`< 50` days), flat zero-volatility prices, zero-volume safeguards, reversed-level MultiIndex DataFrames, degenerate window lengths (`L = 1`, `L = N`, `L > N`), extreme classification thresholds (`0.0`, `1.0`), and single-class targets.
  - **Tier 3 — Cross-Feature Combinations ([`test_tier3_combinations.py`](tests/e2e/test_tier3_combinations.py), `13` tests):** Tests end-to-end chaining from `Pipeline` $\rightarrow$ `create_sequences` $\rightarrow$ `RegimeDataset` $\rightarrow$ `DeepRegimeClassifier` $\rightarrow$ `MLHybridStrategy` $\rightarrow$ `Backtest`.
  - **Tier 4 — Real-World Scenarios ([`test_tier4_real_world.py`](tests/e2e/test_tier4_real_world.py), `13` tests):** Validates exact 5-year `SPY` (`1,254 -> 1,200` days, `240`-day test window), portfolio metric invariants, headless PNG rendering of all visualizations, and `TradingNotebook.ipynb` cell structure.
- **Milestone Challenge, Stress & Adversarial Suites (`tests/challenge_m1..m4_harness.py`, `test_stress_*.py`, `test_adversarial_*.py`):** Additional targeted suites verifying memory isolation (`RegimeDataset` tensor mutation guards), numerical finite-difference gradient checks verifying `compute_gradient()` against `compute_cost()`, recurrent gate parameter ratios (`75.0%`), 1D/2D/4D tensor rejection guards, self-attention softmax row-sum invariants (`== 1.0`), and extreme data corruption (`Inf`/`NaN`/subnormals).

```bash
# From repository root, with disposable storage paths already exported
# The runner isolates legacy unit/API, four-tier E2E and all five harnesses.
.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --workspace-mode both
# Run phase-specific suites separately; check current flags first.
.venv-tv-migration/bin/python scripts/run_all_tests.py --help
```

---

## 9. Self-Check & Technical Walkthrough Q&A

Use these 11 technical questions to verify your understanding before a presentation, code walkthrough, or technical interview.

<details>
<summary><strong>1. Why does <code>DataPipeline.__init__</code> use <code>isinstance()</code> and why does <code>_normalize_columns()</code> call <code>df.xs()</code>?</strong></summary>

- `isinstance(ticker, str)` checks runtime type membership so callers can pass either a single string (`"SPY"` or `"SPY, QQQ"`) or a `list` (`["SPY"]`); strings are split and wrapped into a list so downstream code always iterates over a uniform `list` structure.
- When a legacy/compatibility frame has a two-level column `MultiIndex` (e.g., `('Close', 'SPY')`), `df.xs(target_ticker, axis=1, level=ticker_level)` takes a cross-section along axis `1`, extracting every OHLCV series belonging to `target_ticker` and dropping the ticker level so `df['Close']` returns a flat `Series`.

</details>

<details>
<summary><strong>2. What is the timing difference between <code>Strategy.calculate_return()</code> and <code>Backtest.run()</code>?</strong></summary>

- `Strategy.calculate_return()` computes vectorized daily returns as `asset_returns * signal.shift(1)`, meaning a signal generated at day $t$'s close earns the percentage return from day $t$ to day $t+1$.
- `Backtest.run()` iterates day-by-day and executes shares at `row['Close']` on the exact day where `position` is `+1` (buy) or `-1` (sell), modeling Market-on-Close execution at the closing price that finalized the indicator, with subsequent days' closing price changes driving mark-to-market equity.

</details>

<details>
<summary><strong>3. Why does <code>RSIMeanReversion</code> use <code>np.select(..., default=np.nan)</code> followed by <code>.ffill().fillna(0)</code> instead of a single <code>np.where(rsi &lt; 30, 1, 0)</code>?</strong></summary>

- A single `np.where(rsi < 30, 1, 0)` would exit to cash (`0`) the very next day as soon as RSI rose from `29` to `31`.
- Using `np.select([rsi < 30, rsi > 70], [1, 0], default=np.nan)` leaves the neutral band `[30, 70]` undefined (`NaN`), so `.ffill()` holds `1` after an oversold entry until RSI climbs above `70` (or holds `0` after an overbought exit until RSI drops below `30`). `.fillna(0)` initializes pre-entry days to cash.

</details>

<details>
<summary><strong>4. Why does <code>Pipeline.generate_target(horizon=5)</code> define Bullish as <code>Close[t+5] &gt; SMA_50[t]</code> instead of <code>Close[t+5] &gt; Close[t]</code>?</strong></summary>

- Over short 5-day horizons, stock index prices exhibit mean reversion—sharp short-term gains often experience temporary 5-day pullbacks even inside strong uptrends. Labeling `Close[t+5] > Close[t]` causes trend and RSI features to take inverted (negative) linear weights.
- Comparing `Close[t+5]` against `SMA_50[t]` measures whether the market stays in an intermediate bullish trend 5 days ahead, keeping trend, momentum, and volatility feature weights economically consistent (`sma50_ratio: +2.28`, `rsi_14: +0.58`, `vol_20d: -0.04`).

</details>

<details>
<summary><strong>5. How does <code>Pipeline</code> prevent data leakage during splitting and scaling?</strong></summary>

- Current `purged_v2` removes labels whose future price window crosses each Train/Val/Tune/Test or fold boundary; `legacy_v1` preserves the historical teaching counts.
- First, splits are strictly chronological (`iloc[:split_idx]`, never random shuffling), ensuring all training dates precede validation and test dates.
- Second, Z-score parameters ($\mu_{\text{train}}$ and $\sigma_{\text{train}}$) are computed exclusively on the training split (`X_train_raw`) and reused unchanged to transform `X_val` and `X_test`. Computing $\mu$ and $\sigma$ over the entire dataset would leak future price distributions into training.

</details>

<details>
<summary><strong>6. How does <code>class_weight='balanced'</code> affect predicted probabilities, and what threshold caveat exists in Chapter 3?</strong></summary>

- With `67.40%` Bullish samples in training, balanced inverse-frequency weights set $\omega_0 = 0.5 / p_0 \approx 1.53$ and $\omega_1 = 0.5 / p_1 \approx 0.74$. Because Bearish errors carry roughly double the penalty per sample, predicted probabilities $P(y=1 \mid X)$ shift downward relative to an unweighted logistic regression.
- The notebook compensates by thresholding smoothed probabilities at `0.22` (or `0.30`). Because Chapter 3's 80/20 split has no separate validation split, choosing a threshold other than `0.50` by evaluating on `X_test` risks threshold-selection leakage; any tuned cutoff should be chosen on a dedicated validation split (such as Chapter 6's `15%` validation slice).

</details>

<details>
<summary><strong>7. Explain the exact boolean gating rule inside <code>MLHybridStrategy.generate_signal()</code>.</strong></summary>

- When `base_strategy` (`MACrossover`) provides `short_average_close` (`SMA_20`), `MLHybridStrategy` computes `tech_active = (base_signal == 1) | (Close > SMA_20)` and sets `hybrid_signal = 1` only where `tech_active & (ml_predictions == 1)`.
- Including `Close > SMA_20` avoids waiting for the slower 20/50 moving average crossover to re-enter after a pullback, while the strict `AND` with `ml_predictions == 1` moves capital to cash whenever the ML classifier predicts a Bearish regime (`0`).

</details>

<details>
<summary><strong>8. How does <code>Pipeline.create_sequences()</code> keep Validation (`180` rows) and Test (`240` rows) lengths unchanged when creating 20-day windows?</strong></summary>

- The displayed 180/240 counts belong to the contiguous `legacy_v1` example. Current purged runs use observable history including unlabeled gaps, never future labels.
- In the teaching example, by passing `prev_features_2d` (e.g., `X_tr_2d` when building `X_va_3d`, and `X_va_2d` when building `X_te_3d`), `create_sequences()` prepends the trailing `seq_len - 1 = 19` rows from the *immediately preceding* historical split before striding 20-day windows. Thus the first validation window uses `[19 last train rows, row 0 of val]`, yielding `180` aligned validation sequences and `240` aligned test sequences without using any future data.

</details>

<details>
<summary><strong>9. In PyTorch, why do the networks return raw logits instead of <code>sigmoid()</code> probabilities, and what do <code>zero_grad()</code>, <code>backward()</code>, and <code>step()</code> do?</strong></summary>

- Returning raw logits lets `nn.BCEWithLogitsLoss` combine the sigmoid transformation and cross-entropy logarithm mathematically using log-sum-exp, preventing numerical overflow/underflow. `torch.sigmoid(logits)` is applied only at inference (`predict_proba`).
- During each mini-batch: `optimizer.zero_grad()` clears old gradient buffers; `loss.backward()` computes partial derivatives $\frac{\partial L}{\partial \theta}$ for every model weight via backpropagation; `optimizer.step()` updates every weight using `AdamW` gradients and `weight_decay`.

</details>

<details>
<summary><strong>10. How do `MLP`, `LSTM`/`GRU`, `1D-CNN`, and `Transformer` process the same market indicators differently?</strong></summary>

- `MLP`: Reads a single day `(B, 14)` independently through dense linear layers + `LayerNorm` + `ReLU` + `Dropout` (no memory of prior days).
- `LSTM` / `GRU`: Reads 20 consecutive days `(B, 20, 14)` sequentially, updating gated recurrent state vectors step-by-step and reading the final state `out[:, -1, :]`.
- `1D-CNN`: Permutes to `(B, 14, 20)` and slides 1D convolutional kernels (`kernel_size=3`) across adjacent days, followed by global `AdaptiveAvgPool1d(1)` across the 20-day span.
- `Transformer`: Adds sinusoidal positional encodings to `(B, 20, 32)` and computes multi-head self-attention weights comparing all pairs of days inside the 20-day window simultaneously, reading out the final step `x[:, -1, :]`.

</details>

<details>
<summary><strong>11. How could `1D-CNN` achieve the highest hybrid return (`22.18%`) and Sharpe (`1.87`) despite having the lowest classification `ROC-AUC` (`0.736`)?</strong></summary>

- `ROC-AUC` evaluates probability ranking across all 240 days uniformly, regardless of whether an error occurs when `tech_active` is active or during a large directional trend.
- On this single 240-day `SPY` window, `1D-CNN` predicted `97.94%` Bullish recall across only `2` total trades—staying invested across almost the entire rally while still sitting out the main correction. Because a few trade transitions drive portfolio return in a 240-day test, high return on `2` trades is noisy and reinforces treating Chapter 6's backtest rankings as exploratory.

</details>

---

## 10. Quick-Reference Technical Glossary

- **`AdamW`:** Adaptive Moment Estimation optimizer with decoupled weight decay; scales per-parameter learning rates using moving averages of gradients and squared gradients while shrinking weights directly each step.
- **Autograd (`loss.backward()`):** PyTorch's reverse-mode automatic differentiation engine that traverses the forward computation graph to compute exact partial derivatives of the loss with respect to every trainable parameter.
- **Backpropagation:** Application of the multivariable chain rule backward through network layers to compute parameter gradients during `loss.backward()`.
- **Backtesting:** Simulating a quantitative trading strategy sequentially on historical market data to measure hypothetical returns, trades, and risk metrics before live capital deployment.
- **`BatchNorm1d`:** Normalization layer used in `Conv1DRegimeNet` that standardizes each channel across the batch and sequence length during training and uses learned running statistics during evaluation.
- **Binary Cross-Entropy (BCE / Log Loss):** Classification loss function $-[y \ln(\hat{y}) + (1-y)\ln(1-\hat{y})]$ that penalizes confident wrong probability predictions logarithmically.
- **Causal Rolling Window:** A rolling average or indicator computed at index $i$ using only observations at indices $\le i$ (never $> i$), guaranteeing zero future information leakage.
- **Confusion Matrix:** A $2 \times 2$ count grid categorizing binary predictions against actual outcomes: True Negatives (`TN`), False Positives (`FP`), False Negatives (`FN`), and True Positives (`TP`).
- **Crossover Lag:** Delay between a price trend reversal and the moment a slower moving average crosses a faster moving average to trigger a signal.
- **Data Leakage:** Contamination of model training, feature scaling, or hyperparameter/threshold tuning with information from outside the training period (especially future validation/test timestamps).
- **`DataLoader` / `Dataset`:** PyTorch abstractions separating indexed data retrieval (`Dataset`) from mini-batch grouping and shuffling (`DataLoader`).
- **Drawdown / Maximum Drawdown:** Percentage drop from the highest cumulative portfolio equity peak observed up to time $t$ to time $t$; Max Drawdown is the worst peak-to-trough percentage decline over the entire simulation.
- **`Dropout`:** Regularization layer that zeros each activation independently with probability `p` during training (`model.train()`) to reduce co-adaptation across neurons.
- **Early Stopping:** Halting gradient-descent training when validation loss fails to improve for `patience` consecutive epochs and restoring the checkpoint with minimum validation loss.
- **EMA (Exponential Moving Average):** Weighted moving average giving exponentially decaying weight to older observations; used to compute MACD (`12/26/9`).
- **Epoch:** One complete pass through the entire training dataset (all batches in `train_loader`, or one full batch in `LogisticRegression.gradient_descent`).
- **F1-Score:** Harmonic mean of Precision and Recall: $\frac{2 \cdot \text{Precision} \cdot \text{Recall}}{\text{Precision} + \text{Recall}}$.
- **Forward-Filling (`.ffill()`):** Propagating the last non-null value forward into subsequent `NaN` entries along an ordered index.
- **Gradient Descent:** Iterative parameter update rule $\theta \leftarrow \theta - \eta \nabla_\theta J(\theta)$ moving weights opposite the loss gradient scaled by learning rate $\eta$.
- **GRU (Gated Recurrent Unit):** Recurrent neural architecture using update and reset gates over a single hidden state vector $h_t$ to process sequential inputs.
- **Inheritance & `super()`:** OOP mechanism where a subclass derives methods/attributes from a parent class and delegates parent initialization via `super().__init__()`.
- **`LayerNorm`:** Normalization layer that standardizes feature activations independently within each single sample (across the hidden dimension) rather than across the mini-batch.
- **Logit:** Unbounded real-valued score $z \in (-\infty, +\infty)$ produced by a linear layer before applying the sigmoid function $\sigma(z)$.
- **LSTM (Long Short-Term Memory):** Recurrent neural architecture maintaining both hidden state $h_t$ and cell state $c_t$ regulated by input, forget, and output gates.
- **MACD (Moving Average Convergence Divergence):** Momentum/trend indicator defined as $\text{EMA}_{12}(\text{Close}) - \text{EMA}_{26}(\text{Close})$; normalized by `Close` in `Pipeline` for price-scale invariance.
- **Mark-to-Market:** Valuing open share holdings at the current day's market closing price (`cur_own_stocks * close_price + current_cash`).
- **`MultiIndex` & `df.xs()`:** Pandas multi-level row/column indexing structure (e.g., `('Close', 'SPY')`), flattened along one level via cross-section extraction `df.xs(key, axis=1, level=...)`.
- **OHLCV:** Standard market bar fields: `Open`, `High`, `Low`, `Close`, and `Volume`.
- **Overfitting:** Fitting random noise or idiosyncratic patterns specific to the training split at the expense of generalization on unseen out-of-sample data.
- **Permutation Feature Importance:** Model-agnostic interpretability method measuring how much a model's output probability or score degrades when one feature column is randomly shuffled across samples.
- **Positional Encoding (Sinusoidal):** Fixed sine/cosine vectors added to sequence embeddings in `TransformerRegimeNet` so self-attention can distinguish chronological step order.
- **Precision & Recall:** Precision is $\frac{TP}{TP + FP}$ (fraction of predicted Bullish days that were truly Bullish); Recall is $\frac{TP}{TP + FN}$ (fraction of truly Bullish days correctly predicted).
- **Profit Factor:** Ratio of total dollar profit from winning trades divided by total absolute dollar loss from losing trades.
- **ROC-AUC & PR-AP:** Threshold-free ranking metrics integrating True Positive Rate vs. False Positive Rate (`ROC-AUC`) and Precision vs. Recall (`PR-AP`) across all probability cutoffs.
- **RSI (Relative Strength Index):** Momentum oscillator scaled to $[0, 100]$ comparing average recent gains against average recent losses over a lookback window (`14` days).
- **Self-Attention:** Mechanism computing pairwise similarity scores between query and key projections of all steps in a sequence, producing softmax weights over value vectors.
- **Sharpe Ratio (Annualized):** Mean daily portfolio return divided by daily return standard deviation, multiplied by the square root of the supplied annualization factor; $\sqrt{252}$ is the legacy daily example, while migrated runs use calendar-derived expected bars.
- **Sigmoid ($\sigma(z)$):** Smooth monotonic function $\frac{1}{1 + e^{-z}}$ mapping real logits to probabilities in $(0, 1)$.
- **SMA (Simple Moving Average):** Equal-weighted mean of the last $N$ prices.
- **Stationarity (in Feature Engineering):** Property of transformed variables (such as percentage returns or price-to-SMA ratios) whose scale and statistical range remain comparable across multi-year price growth.
- **Tensor:** Multi-dimensional numeric array in PyTorch supporting hardware acceleration (`cpu`/`mps`/`cuda`) and autograd graph tracking.
- **Whipsaw:** Rapid consecutive entry and exit signals in a sideways/choppy market that generate repeated small losing trades.
- **Z-Score Standardization:** Linear feature rescaling $z = \frac{x - \mu_{\text{train}}}{\sigma_{\text{train}}}$ producing zero mean and unit variance on the training split.
