# ML Market Regime Classifier, Ensembles & Deep Learning Benchmark

This directory contains the stationary feature engineering and chronological splitting pipeline, the from-scratch pure-NumPy `LogisticRegression` classifier, gradient-boosted & bagging tree ensembles plus customizable soft-voting meta-ensembles ([`ensemble_models.py`](ensemble_models.py)), the PyTorch deep learning suite (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`), the separated-set PyTorch & Tree hyperparameter tuner ([`hpo.py`](hpo.py)), and quantitative Matplotlib diagnostic visualizers. Predicted forward 5-day regimes plug into both [`MLHybridStrategy`](../Trading%20Strategies%20Backtesting%20System/README.md) (regime gate) and [`PureMLStrategy`](../Trading%20Strategies%20Backtesting%20System/README.md) (direct hysteresis trading).

---

## Files & Responsibilities

| File | Key Components | Purpose |
| :--- | :--- | :--- |
| [`preprocessing_pipeline.py`](preprocessing_pipeline.py) | `Pipeline` | Computes `basic` (`4`) or `extended` (`14`) stationary market features, constructs forward 5-day regime targets (`Close[t+5] > SMA_50[t]`), enforces chronological splitting (`80/20`, `65/15/20`, `4-way HPO`, and `Walk-Forward CV`), fits zero-leakage Z-score statistics on training slices only (`_fit_transform_arrays`), and builds strided 3D sliding windows (`create_sequences`). |
| [`LogisticRegression.py`](LogisticRegression.py) | `LogisticRegression` | Pure-NumPy binary Logistic Regression from first principles: clipped sigmoid (`sigmoid_`), inverse-frequency class weights (`0.5 / p_c`), weighted Binary Cross-Entropy loss (`compute_cost`), batch gradient descent with optional SSE progress callback, causal rolling probability smoothing (`predict`), and pure-NumPy classification metrics. |
| [`ensemble_models.py`](ensemble_models.py) | `TreeRegimeClassifier`, `SoftVotingRegimeEnsemble` | Unified `XGBoost`, `LightGBM`, and `Random Forest` ensemble classifiers (class-balanced weights, `Val` early stopping, boosting logloss tracking, normalized gain/split importances) plus `SoftVotingRegimeEnsemble` blending `2+` mixed tabular/PyTorch members via `val_auc` or `equal` weights. |
| [`torch_models.py`](torch_models.py) | `RegimeDataset`, `MLPRegimeNet`, `RecurrentRegimeNet`, `Conv1DRegimeNet`, `TransformerRegimeNet`, `DeepRegimeClassifier` | Five PyTorch neural architectures wrapped behind a unified `DeepRegimeClassifier` API matching `LogisticRegression` (`fit`, `predict_proba`, `predict`, `evaluate`), with automatic CPU/MPS/CUDA device placement, balanced `pos_weight`, and validation early stopping. |
| [`hpo.py`](hpo.py) | `sample_trials`, `tune_pytorch_model`, `sample_tree_trials`, `tune_tree_model`, `SEQUENTIAL_MODELS` | Deterministic hyperparameter sampler and evaluator (`6` Quick or `12` Thorough trials; Trial 1 is always the baseline configuration) for both PyTorch and Tree models ranked strictly on the separated `Tune` split (`roc_auc`, `f1_score`, or `log_loss`) so `Test` remains untouched, with cooperative `cancel_event` support. |
| [`visualizations.py`](visualizations.py) | EDA, Diagnostics & Portfolio Plots | Matplotlib helpers for correlation heatmaps, regime distributions, training/val curves, confusion matrix grids, ROC/PR curves, permutation feature importance, Transformer attention maps, regime agreement barcodes, and risk-return frontiers. |

---

## Feature Engineering & Chronological Splits (`Pipeline`)

### Stationary Feature Sets
- **`basic` (`4` features):** `ret_5d` (5-day return), `vol_20d` (20-day return volatility), `rsi_14` (14-day NumPy RSI), and `sma50_ratio` (`Close / SMA_50`).
- **`extended` (`14` features):** Adds intraday candle & range (`candle_body`, `intraday_range`), volume spike (`volume_ratio`), multi-horizon returns (`ret_1d`, `ret_10d`), short volatility & volatility regime (`vol_10d`, `vol_regime`), 20-day trend ratio (`sma20_ratio`), and normalized MACD (`macd_norm`, `macd_hist_norm`).
- **Forward Regime Target (`horizon=5`):** `1` if `Close[t+5] > SMA_50[t]`, else `0`. Anchoring against `SMA_50[t]` avoids short-term 5-day return mean-reversion noise that otherwise inverts momentum weights. Dropping `49` warmup bars and `5` tail rows leaves `1,200` clean rows on the 5-year `SPY` dataset (`2021-11-11` → `2026-08-25`).

### Chronological Split Modes (Zero Leakage)

| Method | Layout | Usage |
| :--- | :--- | :--- |
| `train_test_split_scale(0.8)` | `80%` Train / `20%` Test (`960 / 240` on `SPY`) | NumPy `LogisticRegression` notebooks & standard UI backtests. |
| `train_val_test_split_scale(0.65, 0.15)` | `65%` Train / `15%` Val / `20%` Test (`780 / 180 / 240`) | PyTorch, GBDT (`XGBoost`/`LightGBM`), and `Soft-Voting` validation weighting/early stopping (HPO OFF). |
| `train_val_tune_test_split_scale(0.55, 0.12, 0.13, purge_gap=5)` | `55%` Train / `12%` Early-Stop Val / `13%` Tune / `5d` Purge / `20%` Sealed Test | Separated-set HPO (`enable_hpo=True`) for PyTorch & Tree ensembles: trials fit on `Train`, early-stop on `Val`, rank on `Tune`, and evaluate once on `Test`. |
| `generate_walk_forward_splits(n_folds=4, mode='expanding', purge_gap=5)` | `3–5` sequential folds (`expanding` or `rolling`) with embargo gap before each OOS test slice | Walk-Forward Cross-Validation (`enable_cv=True`), fitting fresh Z-score scalers inside every fold. |

Sequential architectures (`lstm`, `gru`, `cnn1d`, `transformer`) consume 3D strided windows generated by `Pipeline.create_sequences(..., seq_len=L, prev_features_2d=...)`, prepending `L - 1` scaled context rows from the preceding chronological split so validation, tune, and test lengths align 1-to-1 with backtester price bars.

---

## Hyperparameter Tuning & Decision Thresholds

### Separated-Set HPO (`hpo.py`)
When **Tune hyperparameters (separated set)** is enabled in the UI or via `config["params"]["enable_hpo"] = True`:
1. `sample_trials()` (PyTorch: `hidden_dim`, `learning_rate`, `dropout`, `num_layers`, `filters`, `seq_len`) and `sample_tree_trials()` (Trees: `n_estimators`, `max_depth`, `learning_rate`, `subsample`, `colsample_bytree`, `num_leaves`, `min_samples_leaf`) build deterministic configurations where Trial `1` is always the baseline configuration.
2. Each trial trains cleanly on `Train`, early-stops on `Val` (for PyTorch and GBDTs), and scores strictly on the separated `Tune` split by `roc_auc`, `f1_score`, or `log_loss`.
3. Only the winning checkpoint evaluates once on the purged `Test` window, feeds [`Backtest`](../Trading%20Strategies%20Backtesting%20System/README.md), and computes quantitative diagnostics via [`ml_metrics.py`](../Trading%20Strategies%20Backtesting%20System/ml_metrics.py) (native gain share, permutation importance, Rank `IC`, Calibration `ECE`, and train-only feature collinearity).

### Decision Thresholds & Leakage Note
Because `class_weight='balanced'` penalizes Bearish errors roughly twice as heavily on a `67.40%` Bullish `SPY` training slice, predicted probabilities shift downward relative to unweighted logistic regression. Notebook benchmarks evaluate `predict()` at `threshold=0.22` (`4F` LR, `LSTM`, `1D-CNN`, `Transformer`) and `0.30` (`14F` LR, `MLP`, `GRU`), whereas `MLHybridStrategy` defaults to `0.50` when fed raw probabilities. In production or multi-period evaluations, calibrate any threshold away from `0.50` strictly on the validation or tuning split rather than `Test`.

---

## Out-of-Sample Benchmark (`240` `SPY` Test Days: `2025-09-11` → `2026-08-25`)

Always-Bullish baseline accuracy: **`80.83%`**. Results match [`TradingNotebook.ipynb`](../Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) (Chapters 3, 4, and 6).

| Model | Accuracy | Precision | Recall | F1 | ROC-AUC | Hybrid Return | Hybrid Sharpe | Hybrid Max DD | Total Trades\* |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `LogisticRegression` (`4F`, NumPy) | 83.75% | 86.05% | 95.36% | 0.905 | 0.856 | 16.96% | 1.54 | **4.47%** | 3 |
| `LogisticRegression` (`14F`, NumPy) | **85.42%** | 87.68% | 95.36% | **0.914** | 0.876 | 16.96% | 1.54 | **4.47%** | 3 |
| `MLP` (PyTorch) | 83.33% | **91.85%** | 87.11% | 0.894 | 0.861 | 7.85% | 0.84 | 7.44% | 8 |
| `LSTM` (PyTorch) | 84.17% | 86.45% | 95.36% | 0.907 | **0.885** | 18.39% | 1.62 | 4.75% | 4 |
| `GRU` (PyTorch) | 83.75% | 91.01% | 88.66% | 0.898 | 0.870 | 19.74% | 1.84 | 4.49% | 7 |
| `1D-CNN` (PyTorch) | 82.08% | 82.97% | **97.94%** | 0.898 | 0.736 | **22.18%** | **1.87** | 5.05% | 2 |
| `Transformer` (PyTorch) | 82.50% | 86.54% | 92.78% | 0.896 | 0.852 | 16.23% | 1.48 | 5.97% | 5 |

<sub>\*Includes open mark-to-market positions at window close. Because this evaluates one 240-day period on a single asset with small trade counts, treat the deep learning comparison as exploratory.</sub>

---

## Credits

Built with NumPy, Pandas, Matplotlib, and PyTorch. RSI follows Wilder (1978, 14-day SMA variant); MACD follows Appel (`12/26/9` EMA); `SinusoidalPositionalEncoding` follows Vaswani et al. (2017).
