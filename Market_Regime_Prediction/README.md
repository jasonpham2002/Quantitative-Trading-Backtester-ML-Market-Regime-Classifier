# Project 2: ML Market Regime Classifier

This folder contains the **Project 2** modules for the **DATA 3401 Honors Contract**. Its core goal is to predict whether the forward 5-day `SPY` market regime will be **Bullish (`1`)** or **Bearish (`0`)** using a **from-scratch NumPy `LogisticRegression`** model (no `scikit-learn`), and to feed those predictions into Project 1’s [`MLHybridStrategy`](../Trading%20Strategies%20Backtesting%20System/README.md).

An optional PyTorch comparison suite (`torch_models.py` and `visualizations.py`) is also included to compare linear logistic regression against neural network baselines on the exact same test window.

---

## Files

| File | Scope | Purpose |
| :--- | :--- | :--- |
| `preprocessing_pipeline.py` | Core | `Pipeline`: technical feature calculation, forward regime target (`Close[t+5] > SMA_50[t]`), chronological splitting, zero-leakage Z-score scaling, and 3D sequence windowing |
| `LogisticRegression.py` | Core | Pure-NumPy binary logistic regression (clipped sigmoid, class-weighted BCE loss, batch gradient descent, causal smoothing, and NumPy evaluation metrics) |
| `torch_models.py` | Optional Extension | PyTorch comparison models (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`) wrapped in `DeepRegimeClassifier` with the same `fit` / `predict_proba` / `predict` / `evaluate` API |
| `visualizations.py` | Optional Extension | Matplotlib/NumPy diagnostics (correlation heatmaps, training curves, confusion matrices, ROC/PR curves, permutation importance, attention map, regime barcode, risk-return frontier) |

---

## Core Project 2: Pipeline & NumPy Logistic Regression

### Objectives
- Engineer market trend, return, momentum, and volatility features without lookahead leakage.
- Implement Logistic Regression optimization and classification metrics entirely from first principles in NumPy.
- Evaluate whether the classifier beats the naive "always bullish" baseline and improves Project 1's backtester when used as a regime filter.

### Methods (`Pipeline` + `LogisticRegression`)
1. **Features (`feature_set='basic'`):** `ret_5d` (5-day return), `vol_20d` (20-day rolling volatility), `rsi_14` (14-day RSI), and `sma50_ratio` (`Close / SMA_50`).
2. **Target (`horizon=5`):** `1` if `Close[t+5] > SMA_50[t]`, else `0`. Using `SMA_50[t]` as the reference threshold captures sustained market regime shifts instead of short-term 5-day return mean reversion.
3. **Chronological 80/20 Split & Zero-Leakage Scaling (`train_test_split_scale`):** After dropping 54 boundary rows (`49` SMA-50 warmup + `5` forward-target tail rows), `1,200` clean days are split chronologically into `960` training days (`67.40%` Bullish) and `240` out-of-sample test days (`2025-09-11` to `2026-08-25`, `80.83%` Bullish). Mean and standard deviation are fit strictly on the training set.
4. **Pure-NumPy Training:** `LogisticRegression` optimizes weights via batch gradient descent (`learning_rate=0.05`, `n_epochs=3000`) minimizing weighted Binary Cross-Entropy loss. When `class_weight='balanced'`, samples are weighted by `_w1 = 0.5 / p1` and `_w0 = 0.5 / p0` so bearish mistakes are not ignored in an upward-trending dataset.
5. **Smoothing & Decision Threshold:** `predict()` applies a 3-day causal rolling average (`smooth_window=3`) over predicted probabilities to reduce single-day noise before applying the probability cutoff.

#### Decision Thresholds & Leakage Note
Because `class_weight='balanced'` penalizes bearish errors more heavily on a 67.4% bullish training set, predicted probabilities shift downward relative to an unweighted model. In the notebook experiments, `predict()` uses `threshold=0.22` (for 4F LR, LSTM, 1D-CNN, Transformer) and `threshold=0.30` (for 14F LR, MLP, GRU), whereas `MLHybridStrategy` thresholds raw probability inputs at `0.50` by default. Note that in the 80/20 Chapter 3 split there is no separate validation split; in practice, any threshold away from `0.50` should be chosen strictly on a validation split (not tuned on `X_test`) to avoid threshold-selection leakage.

### Core Results (`LogisticRegression` 4F, `240` Test Days)
- **Weighted BCE Loss:** `0.6773` → `0.3363`
- **Accuracy:** **83.75%** vs. **80.83%** Always-Bullish baseline
- **Precision / Recall / F1:** **86.05%** / **95.36%** / **0.9046**
- **Confusion Matrix:** `TN = 16`, `FP = 30`, `FN = 9`, `TP = 185`
- **Learned Weights:** `sma50_ratio` (`+2.28`), `rsi_14` (`+0.58`), `ret_5d` (`+0.05`), `vol_20d` (`-0.04`)
- **Backtest Integration (`MLHybridStrategy`):** **16.96%** return, **1.54** Sharpe, **4.47%** max drawdown (vs. unconstrained `MACrossover`: `13.72%` return, `1.27` Sharpe, `5.05%` max drawdown).

---

## Optional Extension: Simplified PyTorch Benchmark

For comparison in Chapter 6 of [`TradingNotebook.ipynb`](../Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb), `Pipeline(..., feature_set='extended')` computes `14` stationary features (OHLCV candle/volume ratios, 1/5/10-day returns, 10/20-day volatility & vol ratio, 20/50-day SMA ratios, RSI-14, and normalized MACD) on a chronological **65% Train / 15% Validation / 20% Test** split (`780 / 180 / 240` days, keeping the exact same `240` test days). Sequence models use 20-day lookback windows (`create_sequences` with `L-1` prior context rows).

- **Models:** `MLP` (tabular non-linear baseline), `LSTM` and `GRU` (sequential 20-day memory), `1D-CNN` (local multi-day patterns), and `Transformer` (self-attention over the 20-day window).
- **Training:** `DeepRegimeClassifier` uses balanced `BCEWithLogitsLoss(pos_weight=N_0/N_1)` and early stopping on validation loss.

### Comparison on the 240-Day Out-of-Sample Window (`SPY`, `80.83%` Bullish Baseline)

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC | Hybrid Return | Hybrid Sharpe | Hybrid Max DD | Total Trades* |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `LogisticRegression` (4F, NumPy) | 83.75% | 86.05% | 95.36% | 0.905 | 0.856 | 16.96% | 1.54 | 4.47% | 3 |
| `LogisticRegression` (14F, NumPy) | **85.42%** | 87.68% | 95.36% | **0.914** | 0.876 | 16.96% | 1.54 | 4.47% | 3 |
| MLP (PyTorch) | 83.33% | **91.85%** | 87.11% | 0.894 | 0.861 | 7.85% | 0.84 | 7.44% | 8 |
| LSTM (PyTorch) | 84.17% | 86.45% | 95.36% | 0.907 | **0.885** | 18.39% | 1.62 | 4.75% | 4 |
| GRU (PyTorch) | 83.75% | 91.01% | 88.66% | 0.898 | 0.870 | 19.74% | 1.84 | 4.49% | 7 |
| 1D-CNN (PyTorch) | 82.08% | 82.97% | **97.94%** | 0.898 | 0.736 | **22.18%** | **1.87** | 5.05% | 2 |
| Transformer (PyTorch) | 82.50% | 86.54% | 92.78% | 0.896 | 0.852 | 16.23% | 1.48 | 5.97% | 5 |

*\*Includes open mark-to-market positions recorded at the end of the simulation window. Because this is one 240-day test window on a single asset with small trade counts, treat the PyTorch results as exploratory rather than statistically conclusive.*

---

## Usage & Credits

The complete runnable walkthrough is [`../Trading Strategies Backtesting System/TradingNotebook.ipynb`](../Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) (Chapters 3–5 for core NumPy Logistic Regression and hybrid integration; Chapter 6 for the optional PyTorch suite).

- **Credits:** Built with NumPy, Pandas, Matplotlib, and PyTorch. RSI follows Wilder (1978) adapted with a 14-day SMA; MACD follows Appel (`12/26/9` EMA); sinusoidal positional encoding in `torch_models.py` follows Vaswani et al. (2017).
