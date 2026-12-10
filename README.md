# Quantitative Trading Backtester & ML Market Regime Classifier

**Author:** Jason Pham  
**Asset & Sample:** SPDR S&P 500 ETF Trust (`SPY`), 5 years of daily bars (`2021-09-02` to `2026-09-01`, `1,254` trading days)  
**Tech Stack:** Python 3.12+, NumPy, Pandas, PyTorch, Matplotlib, `yfinance`, Jupyter

An independent quantitative research and machine learning engineering project that pairs an object-oriented trading backtesting engine with a multi-model market regime classification pipeline. The system evaluates standalone technical strategies, trains both a from-scratch NumPy Logistic Regression baseline and five PyTorch deep learning architectures (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`) to predict forward 5-day market regimes, and integrates regime predictions back into the backtester as a dynamic risk filter (`MLHybridStrategy`).

### Key Results (`240`-Day Out-of-Sample Test Window: `2025-09-11` to `2026-08-25`)
- **Regime Classification:** Pure-NumPy `LogisticRegression` (4 features) achieves **83.75% accuracy** (F1 `0.905`) vs. the **80.83%** Always-Bullish baseline; expanding to 14 features lifts NumPy accuracy to **85.42%** (F1 `0.914`).
- **Risk-Adjusted Hybrid Filtering:** Gating `MACrossover` with the 4-feature NumPy regime classifier raises out-of-sample return from **13.72% → 16.96%**, improves annualized Sharpe Ratio from **1.27 → 1.54**, and cuts max drawdown from **5.05% → 4.47%** (nearly half of Buy & Hold's `8.88%` drawdown).
- **Deep Learning Benchmark:** Across five PyTorch architectures evaluated on the exact same 240-day test window through the same `MLHybridStrategy` interface, sequence models (`LSTM`, `GRU`, `1D-CNN`) reach **18.39%–22.18%** hybrid return and **1.62–1.87** Sharpe Ratio.

### System Architecture

1. **Backtesting Engine ([`Trading Strategies Backtesting System/`](Trading%20Strategies%20Backtesting%20System/README.md)):** Object-oriented market data ingestion (`DataPipeline`), rule-based technical strategies (`MACrossover`, `RSIMeanReversion`), daily portfolio simulation (`Backtest`), and risk-adjusted performance analytics.
2. **Market Regime Classifier & Deep Learning Benchmark ([`Market_Regime_Prediction/`](Market_Regime_Prediction/README.md)):** Stationary feature engineering and zero-leakage chronological splitting (`Pipeline`), a from-scratch NumPy `LogisticRegression` classifier, a unified PyTorch neural network benchmark (`DeepRegimeClassifier`), and diagnostic visualizations.
3. **Hybrid Integration (`MLHybridStrategy`):** Bridges regime predictions into the backtesting engine as a two-key trade filter so capital is only deployed when both technical trend rules and the ML regime classifier agree.

```text
Historical OHLCV (SPY, 1,254 days)
        │
        ├── Backtesting Engine: DataPipeline + MACrossover / RSIMeanReversion ──────┐
        │                                                                           ├──> MLHybridStrategy ──> Backtest ──> Metrics & Charts
        └── Regime Classifier: Pipeline + NumPy LogisticRegression & PyTorch Suite ─┘
```

---

## Repository Structure

```text
quant-backtester-regime-classifier/
├── Trading Strategies Backtesting System/   # Backtesting engine, strategies & integrated notebook
│   ├── pipeline.py                          # DataPipeline: yfinance / CSV ingestion, df.xs() normalization
│   ├── strategy.py                          # Strategy base class, MACrossover, RSIMeanReversion, MLHybridStrategy
│   ├── backtester.py                        # Backtest: day-by-day execution, metrics, equity & drawdown plots
│   ├── TradingNotebook.ipynb                # Executed 6-chapter research notebook (backtesting, NumPy ML, PyTorch benchmark)
│   ├── SPY_5_years                          # Cached 5-year daily SPY CSV (1,254 rows; see How to Run)
│   └── README.md                            # Backtesting module documentation
├── Market_Regime_Prediction/                # Feature pipeline, NumPy classifier & PyTorch benchmark
│   ├── preprocessing_pipeline.py            # Pipeline: features, forward target, chronological splits, scaling
│   ├── LogisticRegression.py                # From-scratch NumPy LogisticRegression & evaluation metrics
│   ├── torch_models.py                      # PyTorch architectures (MLP, LSTM, GRU, 1D-CNN, Transformer) & DeepRegimeClassifier
│   ├── visualizations.py                    # Matplotlib diagnostic & comparison plotting helpers
│   └── README.md                            # Regime classification module documentation
├── tests/                                   # Unit, stress, and E2E test suites (tests/e2e/run_tests.py)
├── requirements.txt                         # Python dependencies
└── README.md
```

---

## Module 1: Quantitative Trading Backtesting System

Detailed module documentation is in [`Trading Strategies Backtesting System/README.md`](Trading%20Strategies%20Backtesting%20System/README.md).

### Objectives
- Build a modular, object-oriented Python simulation engine to test systematic trading rules on historical equity data without risking capital.
- Compare trend-following and mean-reversion strategies against passive Buy & Hold using both total return and risk-adjusted metrics.

### Methods
- **Data Ingestion (`DataPipeline` in `pipeline.py`):** Fetches split-adjusted daily OHLCV prices from `yfinance` (`auto_adjust=True`) or reads cached CSV files (`SPY_5_years`). Normalizes string ticker inputs into lists with `isinstance()`, extracts single-ticker tables from MultiIndex DataFrames via `df.xs()`, exposes `interval` / `intervals`, and forward-fills missing bars (`.ffill()`).
- **Strategy Hierarchy (`strategy.py`):** Base class `Strategy` defines `generate_signal()`, `execute_trade()`, and `calculate_returns()` / `calculate_return()` (shifting signals by 1 day for vectorized return alignment):
  - **`MACrossover`:** Long (`1`) when the 20-day Simple Moving Average (`SMA_20`) is above the 50-day Simple Moving Average (`SMA_50`), otherwise cash (`0`).
  - **`RSIMeanReversion`:** Computes the 14-day Relative Strength Index (`RSI`) manually with NumPy using 14-day rolling average gains and losses. Enters (`1`) when `RSI < 30`, exits (`0`) when `RSI > 70`, and holds the prior state in between.
- **Simulation & Metrics (`Backtest` in `backtester.py`):** Starts with `$100,000` cash, converts signal changes (`signal.diff()`) into whole-share Buy/Sell trades at daily `Close`, tracks daily mark-to-market equity (`tot_net_worth`), logs trades (`trade_history`), and computes Total Return, Annualized Sharpe Ratio ($\sqrt{252} \times \mu / \sigma$), Max Drawdown, Win Rate, Profit Factor, and Buy & Hold return (`cal_metrics()`), plus `plot_result()` and `plot_drawdown()`.

### Standalone 5-Year Results (`2021-09-02` to `2026-09-01`, `$100,000` start)
From Chapter 2 of [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb):

| Strategy | Total Return | Sharpe Ratio | Max Drawdown | Win Rate | Profit Factor |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY` baseline) | 79.85% | — | — | — | — |
| Dual MA Crossover (20/50) | 18.54% | 0.3623 | -28.80% | 50.00% | 1.6409 |
| RSI Mean Reversion (14-day, 30/70) | 32.48% | 0.4903 | -18.85% | 76.92% | 3.0821 |

---

## Module 2: ML Market Regime Classifier (From-Scratch NumPy Baseline)

Detailed module documentation is in [`Market_Regime_Prediction/README.md`](Market_Regime_Prediction/README.md).

### Objectives
- Implement binary Logistic Regression **from scratch using only NumPy** (no `scikit-learn`) to classify whether the market regime 5 trading days ahead will be **Bullish (`1`)** or **Bearish (`0`)**.
- Interpret learned feature weights economically and evaluate out-of-sample classification accuracy against an "always bullish" majority-class baseline.

### Methods
- **Feature & Target Pipeline (`Pipeline` in `preprocessing_pipeline.py`):**
  - **Core 4 features (`feature_set='basic'`):** 5-day rolling return (`ret_5d`), 20-day return volatility (`vol_20d`), 14-day RSI (`rsi_14`), and Price-to-50-day-SMA ratio (`sma50_ratio`).
  - **Forward target (`horizon=5`):** `1` if `Close[t+5] > SMA_50[t]`, else `0`. Anchoring the label to `SMA_50[t]` rather than raw 5-day price change prevents short-term mean-reversion noise from inverting trend and momentum weights.
  - **Zero-leakage chronological split:** Drops 54 boundary rows (49 initial SMA-50 warmup + 5 forward-target tail rows), leaving `1,200` clean days (`2021-11-11` to `2026-08-25`), split 80/20 into `960` training days (`67.40%` Bullish) and `240` out-of-sample test days (`2025-09-11` to `2026-08-25`, `80.83%` Bullish). Z-score parameters ($\mu, \sigma$) are fit on training data only.
- **From-Scratch NumPy Model (`LogisticRegression` in `LogisticRegression.py`):**
  - Numerically stable clipped sigmoid (`sigmoid_`), inverse-frequency class weights (`_w1 = 0.5 / p1`, `_w0 = 0.5 / p0` when `class_weight='balanced'`), weighted Binary Cross-Entropy loss (`compute_cost`), and batch gradient descent (`learning_rate=0.05`, `n_epochs=3000`).
  - `predict()` applies a 3-day causal rolling average (`smooth_window=3`) over predicted probabilities before thresholding (`threshold=0.22` by default for 4F). Because balanced weighting penalizes bearish mistakes roughly twice as heavily on a 67.4% bullish training set, predicted probabilities shift downward compared to an unweighted model; see [`Market_Regime_Prediction/README.md`](Market_Regime_Prediction/README.md#decision-thresholds--leakage-note) for a note on threshold selection.
  - All metrics (`accuracy_test`, `precision_score`, `recall_score`, `f1_score`, `confusion_matrix`, `baseline_accuracy`) are implemented in pure NumPy.

### Out-of-Sample Classification Results (`240` test days: `2025-09-11` to `2026-08-25`)
From Chapter 3 of [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb):

- **Loss convergence:** Weighted BCE loss dropped from `0.6773` (initial) to `0.3363` (epoch 3,000).
- **Classification metrics vs. baseline:**
  - Accuracy: **83.75%** (vs. **80.83%** Always-Bullish baseline)
  - Precision: **86.05%** | Recall: **95.36%** | F1-Score: **0.9046**
  - Confusion Matrix: `TN = 16`, `FP = 30`, `FN = 9`, `TP = 185` (`215` Bullish / `25` Bearish predictions)
- **Learned feature weights:** `sma50_ratio` (`+2.28`), `rsi_14` (`+0.58`), `ret_5d` (`+0.05`), `vol_20d` (`-0.04`) — confirming that price strength above the 50-day average and positive momentum drive bullish predictions, while higher volatility tilts bearish.

---

## System Integration: Hybrid ML-Gated Backtesting

The backtesting engine and regime classifier connect inside **`MLHybridStrategy`** ([`strategy.py`](Trading%20Strategies%20Backtesting%20System/strategy.py)) and are evaluated on the exact `240`-day out-of-sample test window (`2025-09-11` to `2026-08-25`) in Chapter 4 of [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb):

1. **Regime Prediction Alignment:** `Pipeline.get_test_dataframe()` returns the unscaled `test_df` (`240` days), and `LogisticRegression.predict(X_test)` outputs an aligned `(240, 1)` binary regime array (`1` = Bullish, `0` = Bearish).
2. **Indicator Warmup Without Training Trades:** `MACrossover` is initialized on `test_df` with `full_data=df_spy`, so its 20-day and 50-day SMAs are warmed up on prior historical bars before Day 1 of the test split, while trading simulation only runs on `test_df`.
3. **Two-Key Gating Rule (`MLHybridStrategy.generate_signal()`):** When `MACrossover` is used as the base strategy (providing `short_average_close` / `SMA_20`), a long position (`signal = 1`) is active **only when both gates hold**:
   - **Technical trend gate:** `MACrossover == 1` **OR** `Close > SMA_20` (allowing faster re-entry after a pullback once price reclaims its 20-day average instead of waiting for the slower 20/50 crossover).
   - **ML regime gate:** `ml_predictions == 1` (classifier predicts Bullish).
   - If either condition fails — notably when the ML model flips Bearish (`0`) — the hybrid exits to cash (`0`). As safeguards, continuous probability inputs are thresholded at `0.5` with a warning, and shorter prediction arrays are right-aligned with leading cash days (`0`).
4. **Daily Execution (`Backtest`):** `Backtest(test_df, strat_hybrid, starting_cash=100000).run()` simulates daily trades from those gated signals and compares the hybrid strategy against standalone strategies on the same 240 days:

| Strategy (Out-of-Sample: 240 Days) | Final Portfolio | Total Return | Sharpe Ratio | Max Drawdown | Total Trades* |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Buy & Hold (`SPY`) | \$117,755.64 | 17.76% | 1.39 | 8.88% | 1 |
| Dual MA Crossover (20/50) | \$113,719.77 | 13.72% | 1.27 | 5.05% | 2 |
| RSI Mean Reversion (14-d, 30/70) | \$108,915.73 | 8.92% | 1.50 | 4.55% | 2 |
| **Hybrid + NumPy `LogisticRegression` (4F)** | **\$116,955.17** | **16.96%** | **1.54** | **4.47%** | **3** |

*\*`Total Trades` reports `len(bt.trade_profits)`, which includes the unrealized mark-to-market result of any position still open at the end of the 240-day window.*

**Key integration takeaway:** Adding the Logistic Regression regime filter improved `MACrossover` return from `13.72%` to `16.96%`, lifted the Sharpe Ratio from `1.27` to `1.54`, and reduced max drawdown from `5.05%` to `4.47%` (nearly half of Buy & Hold's `8.88%` drawdown) by moving into cash during the February–April 2026 pullback.

---

## Deep Learning Regime Benchmark (PyTorch Suite)

To benchmark linear regime classification against non-linear and temporal deep learning architectures, [`torch_models.py`](Market_Regime_Prediction/torch_models.py) and Chapter 6 of [`TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) evaluate five PyTorch models through the exact same `MLHybridStrategy` interface (`DeepRegimeClassifier` exposes the same `fit` / `predict_proba` / `predict` / `evaluate` API as `LogisticRegression`).

- **Expanded setup:** Uses `14` normalized features (`feature_set='extended'`) and a chronological `65% / 15% / 20%` Train / Validation / Test split (`780 / 180 / 240` days), evaluated on the **exact same `240` test days** (`2025-09-11` to `2026-08-25`). Sequence models consume rolling 20-day windows (`20` days per prediction).
- **Models benchmarked:**
  - **MLP:** Feed-forward neural network operating on single-day tabular features.
  - **LSTM / GRU:** Recurrent sequence models reading 20-day windows in chronological order.
  - **1D-CNN:** Temporal convolutional network scanning 20-day windows for local multi-day patterns.
  - **Transformer:** Self-attention encoder learning which days in the 20-day lookback matter most.

| Model (240 Test Days) | Class. Accuracy | F1 | ROC-AUC | Hybrid Return | Hybrid Sharpe | Hybrid Max DD | Total Trades* |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `LogisticRegression` (4F, NumPy) | 83.75% | 0.905 | 0.856 | 16.96% | 1.54 | 4.47% | 3 |
| `LogisticRegression` (14F, NumPy) | **85.42%** | **0.914** | 0.876 | 16.96% | 1.54 | 4.47% | 3 |
| MLP (PyTorch) | 83.33% | 0.894 | 0.861 | 7.85% | 0.84 | 7.44% | 8 |
| LSTM (PyTorch) | 84.17% | 0.907 | **0.885** | 18.39% | 1.62 | 4.75% | 4 |
| GRU (PyTorch) | 83.75% | 0.898 | 0.870 | 19.74% | 1.84 | 4.49% | 7 |
| 1D-CNN (PyTorch) | 82.08% | 0.898 | 0.736 | **22.18%** | **1.87** | 5.05% | 2 |
| Transformer (PyTorch) | 82.50% | 0.896 | 0.852 | 16.23% | 1.48 | 5.97% | 5 |

*Note: `LogisticRegression` (4F) and (14F) produced identical hybrid backtest metrics here because the days where their regime calls differed occurred when the technical gate was inactive or did not alter trade transitions. Because this benchmark spans one 240-day period on one ETF with few trades (and classification accuracy 1.25–4.59 points above the 80.83% majority baseline), treat the deep learning comparison as exploratory rather than statistically conclusive.*

---

## How to Run

1. Create a virtual environment and install dependencies (Python 3.12+ recommended):
   ```bash
   python -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
2. Ensure `Trading Strategies Backtesting System/SPY_5_years` is present locally (or call `DataPipeline(...).download_data()` to fetch historical `SPY` bars from Yahoo Finance).
3. Open [`Trading Strategies Backtesting System/TradingNotebook.ipynb`](Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) in Jupyter (Chapters 1–5 cover data ingestion, standalone strategies, the NumPy regime classifier, and hybrid backtesting; Chapter 6 benchmarks the PyTorch neural architectures).
4. Run the test suite from the repository root:
   ```bash
   python tests/e2e/run_tests.py
   python -m unittest discover -s tests -p "*.py"
   ```

---

## External Sources, References & Credits

- **Historical Market Data:** Daily OHLCV `SPY` data retrieved via Yahoo Finance using the [`yfinance`](https://github.com/ranaroussi/yfinance) library (`auto_adjust=True` for split/dividend adjustment).
- **Technical Indicators:**
  - Relative Strength Index (RSI): Based on J. Welles Wilder Jr., *New Concepts in Technical Trading Systems* (1978), implemented here using 14-day simple moving averages of gains and losses in NumPy.
  - Dual Moving Average Crossover (`20/50` SMA) and MACD (`12/26/9` EMA, Gerald Appel): Standard technical analysis definitions.
- **Machine Learning & Deep Learning Formulations:**
  - Logistic regression hypothesis, sigmoid activation, binary cross-entropy loss, and batch gradient descent follow standard textbook formulations implemented from scratch in NumPy; balanced inverse-frequency class weighting (`0.5 / p_c`) follows the standard balanced class-weight heuristic (analogous to `scikit-learn`'s `'balanced'` weighting).
  - Sinusoidal positional encoding in `SinusoidalPositionalEncoding` (`torch_models.py`) follows Vaswani et al., *"Attention Is All You Need"* (2017).
- **Python Libraries:** Built with [NumPy](https://numpy.org/), [Pandas](https://pandas.pydata.org/), [Matplotlib](https://matplotlib.org/), [PyTorch](https://pytorch.org/), `yfinance`, and [Jupyter](https://jupyter.org/).
