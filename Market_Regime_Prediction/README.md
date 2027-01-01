# ML Market Regime Classifier, Ensembles & Deep Learning Benchmark

This directory contains the stationary feature engineering and chronological splitting pipeline, the from-scratch pure-NumPy `LogisticRegression` classifier, gradient-boosted & bagging tree ensembles plus customizable soft-voting meta-ensembles ([`ensemble_models.py`](ensemble_models.py)), the PyTorch deep learning suite (`MLP`, `LSTM`, `GRU`, `1D-CNN`, `Transformer`), the separated-set PyTorch & Tree hyperparameter tuner ([`hpo.py`](hpo.py)), and quantitative Matplotlib diagnostic visualizers. Predicted forward regimes (default five bars, with mode-specific duration semantics) plug into both [`MLHybridStrategy`](../Trading%20Strategies%20Backtesting%20System/README.md) (regime gate) and [`PureMLStrategy`](../Trading%20Strategies%20Backtesting%20System/README.md) (direct hysteresis trading).

---

## Files & Responsibilities

| File | Key Components | Purpose |
| :--- | :--- | :--- |
| [`preprocessing_pipeline.py`](preprocessing_pipeline.py) | `Pipeline` | Computes ordered `basic` (4), `extended` (14), `macro` (18) or `full_quant` (24) features, constructs mode-aware forward targets, enforces `purged_v2` chronological splitting (`80/20`, `65/15/20`, `4-way HPO`, and `Walk-Forward CV`), fits zero-leakage Z-score statistics on training slices only (`_fit_transform_arrays`), and builds strided 3D sliding windows (`create_sequences`). |
| [`macro_features.py`](macro_features.py), [`fundamental_features.py`](fundamental_features.py) | PIT feature transforms, disclosures and eligibility | Causal macro surprises with strict event cutoffs, assumed reporting lags, reconstructed quarters/currency checks, train-only imputation/winsorization/scaling and saved target-free inference. |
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
- **`macro` (`18` features):** The canonical 14 technical columns plus four macro surprise features. Events must be strictly earlier than each decision cutoff; simultaneous events, exchange-session decay and Train-only surprise scales are explicit.
- **`full_quant` (`24` features):** Adds six fundamental features, with reporting-lag, quarter reconstruction and currency guards. Earnings yield uses split-only Close. ETF/non-equity requests default to a disclosed `macro` fallback; `fixed_width_imputed` and `error` are explicit alternatives. `include_missing_flags` defaults to false and changes schema only when requested.
- **Forward Regime Target (`horizon=5`, daily legacy example):** `1` if `Close[t+5] > SMA_50[t]`, else `0`. Anchoring against `SMA_50[t]` avoids short-term 5-day return mean-reversion noise that otherwise inverts momentum weights. Dropping `49` warmup bars and `5` tail rows leaves `1,200` clean rows on the 5-year `SPY` dataset (`2021-11-11` → `2026-08-25`).

### Split Policies, Lookbacks and Saved Inference

`purged_v2` is the default at Train/Val/Tune/Test, CV and walk-forward boundaries: labels from an earlier partition cannot consume prices from the next. Z-score, imputation, winsorization and macro scales fit only on training data. Test remains sealed during threshold/model selection. `legacy_v1` is explicit compatibility for the frozen notebook/Baseline A; its historical 960/240 and 780/180/240 counts below do not describe purged runs.

| Method | Nominal layout | Use |
| --- | --- | --- |
| `train_test_split_scale(0.8)` | 80% Train / 20% Test, with policy-aware purge | Standard NumPy fitting. |
| `train_val_test_split_scale(0.65, 0.15)` | 65% Train / 15% Val / 20% Test, purged at both boundaries | Early stopping and validation-weighted ensembles. |
| `train_val_tune_test_split_scale(0.55, 0.12, 0.13, purge_gap=5)` | Train / early-stop Val / Tune / sealed Test, with effective purge at every boundary | HPO ranking on Tune only; configured horizon can require a larger gap. |
| `generate_walk_forward_splits(n_folds=4, mode='expanding', purge_gap=5)` | Sequential rolling/expanding folds with per-fold fitting and policy-aware purge | Cross-validation. |

`bar_native` uses observed bar counts; `trading_day_scaled` uses exchange sessions and expected closes; `calendar_time_scaled` uses UTC durations and resolves to observed bars. The compatible field `prediction_horizon_bars` therefore has mode-specific units. Missing expected closes are not replaced by earlier observations. Calendar-derived annualization avoids a universal 252-bar factor.

Sequential models (`lstm`, `gru`, `cnn1d`, `transformer`) use `Pipeline.create_sequences(..., seq_len=L, prev_features_2d=...)`. Context follows contiguous observable feature history, including unlabeled purge-gap rows, using frozen Train transforms. It must not jump over those rows by joining only supervised partitions. `seq_len=1` works without prior context. Saved inference uses fitted summaries and observable inputs without future labels.

### Replay and Point-in-Time Limits

Feature schema is `phase4_quant_v1`; current fitting records `train_only_zscore_winsor_v4`. Complete immutable input manifests pin price, split-only price, fundamentals, calendar, transform settings and dependencies. Supported older transforms replay only when their semantics are reproducible; the two incompatible historical v3 fundamental producers require fail-closed rejection where exact reconstruction is ambiguous. Original manifests and frozen fixtures must not be rewritten to make replay pass.

Fundamental availability uses an assumed lag (default 45 calendar days), not verified historical filing timestamps. Latest revised economic actuals and schedules lack original release vintages. Missingness, reconstruction, currencies and non-equity fallback are disclosed in diagnostics and persisted provenance; these limits are not removed by chronological splitting. See [persisted schemas, retention and rollback](../data/README.md).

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

## Historical Notebook Benchmark (`240` `SPY` Test Days: `2025-09-11` → `2026-08-25`)

These preserved `LEGACY:SPY_5Y` / `legacy_v1` results are not a new purged or TradingView benchmark. Always-Bullish baseline accuracy: **`80.83%`**. Results match [`TradingNotebook.ipynb`](../Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb) (Chapters 3, 4, and 6).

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


## Installation, Verification and Paper Use

Use the [root quickstart](../README.md#quickstart): `.venv-tv-migration`, CPython 3.14.7 / pandas 3.0.3 / PyTorch 2.15.0, and exact `tradingview-rs` source `5794fe4a6f0cfc94383d588f59a389b2ab193389`. Verify [approved wheel provenance](../docs/tradingview-rs/approved_wheels.json); do not replace the source pin with an assumed published version. Set disposable DB/cache/plotting paths before importing app/tests and preserve the original `.venv`.

For prefetched enrichment use `scripts/fetch_data.py --with-fundamentals --with-calendar` with qualified symbols and explicit dates/intervals; see the [complete CLI example](../data/README.md#prefetch-and-explicit-exports). Acquisition requires a network; pinned complete inputs permit offline replay. Reference-aware retention protects saved-run/job/paper dependencies, including fitted-state manifests.

Paper warmup trains once and publishes checksummed immutable artifacts; restart validates rather than retrains. **Unverified corporate-action revisions pause execution and preserve the ledger** until verified event details exist. The pinned binding cannot supply authoritative split/dividend events, so a session may remain paused indefinitely. No live model parity or brokerage execution is implied. Recovery/rollback preserves the DB, cache and models together and is tested on copies, never by dropping ledger tables.

[Phase 4](../docs/tradingview-rs/phase-4-verification-report.md), [Phase 5](../docs/tradingview-rs/phase-5-verification-report.md) and [Phase 6](../docs/tradingview-rs/phase-6-verification-report.md) retain historical, commit-specific verification. Phase 7 release gates, live dataset coverage and measured benchmarks require their own evidence; no fresh green-release result is claimed here.
