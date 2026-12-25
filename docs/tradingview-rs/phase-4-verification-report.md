# Phase 4 Verification Report — ML Leakage Corrections, Lookback Modes, `macro` (18F) & `full_quant` (24F)

- **Branch:** `codex/tradingview-rs-migration`
- **Starting commit:** `d210f4cf3e3a6196582a1c27598925f35949a1bb` (approved Phase 3 code `07be8d3ef32ae0ccd4a349724afb0000c26293f8`)
- **Frozen `v3`:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (unchanged)
- **Upstream `tradingview-rs`:** `/Users/jasonpham/tradingview-rs/tradingview-rs` at `5794fe4a6f0cfc94383d588f59a389b2ab193389` (binding `0.4.7`, read-only, clean)
- **Evidence JSON:** [phase-4-evidence.json](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/phase-4-evidence.json)
- **Status:** Submitted for independent Carbon review (not self-approved; Phase 5+ not implemented; nothing pushed).

## Phase 4 Commits (Local Only)

| SHA | Summary |
| :--- | :--- |
| `b26ee7adef3308651486f2a0d9dbf72dc68ca9d3` | Phase 4: add PIT macro/fundamental features, `purged_v2` splits, and multi-input cache manifests |
| `9aef685511bde36ab2eec771131a60aa1aeb7af4` | Phase 4: wire `purged_v2`, 4/14/18/24 schemas, `val_tune` sweeps, manifests, CLI, API, and UI |
| `ba7ee010ffc9e9c2335b285ab3e12efd0141d44b` | Phase 4: add leakage/quant tests, frozen Baseline B, browser smoke, and `legacy_v1` opt-ins |
| `755273add56b200754c779e1063ceff2d3f4fb76` | Phase 4: reload page before History check in browser smoke harness |

*(Followed by this report/evidence docs commit.)*

## Implemented Scope

1. **Leak-Free `purged_v2` Default & Explicit `legacy_v1` Parity**
   - Default `split_policy="purged_v2"` across all 7 ML split/evaluation paths (`train_test_split_scale`, `train_val_test_split_scale`, `train_val_tune_test_split_scale`, `generate_walk_forward_splits`, inner HPO purging in `engine.py:_inner_hpo_purged_split`, `walk_forward.py`, `sweep.py`), excluding `+15` rows (`3 × 5`) on 4-way HPO at `H=5` while preserving `+5` under explicit `split_policy="legacy_v1"`.
   - Enforces strict `target_ref_ts < first_eval_bar_ts` purging while storing `target_ref_ts` outside `clean_df` (`Pipeline.target_ref_ts` / `get_target_ref_ts()`), keeping `clean_df` strictly numeric for all legacy callers (`np.isinf(clean.values)`).
   - Fits all scalers, winsorization bounds, medians, and per-`(country, indicator)` macro surprise `sigma_train` strictly on Train.
   - Replaces purge-skipping `np.vstack` fallbacks with contiguous `_prior_scaled_context` (`val_prev_ctx` / `tune_prev_ctx`) across `hpo.py`, `ensemble_models.py`, and `engine.py`.
   - Defaults ML parameter sweeps (`sweep.py`) to `sweep_eval_split="val_tune"` (Test sealed) and emits `"In-Test Selection Bias Warning"` when `"test"` is explicitly chosen.
   - Supports all 3 `lookback_mode` values (`bar_native`, `trading_day_scaled`, `calendar_time_scaled`) across all 7 intervals (`1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`), and target-free `Pipeline.prepare_inference_features()` with zero tail drop and bit-for-bit parity on overlapping timestamps.

2. **Exact Ordered 4F / 14F / 18F / 24F Schemas, PIT Macro & Fundamental Inputs**
   - `Market_Regime_Prediction/preprocessing_pipeline.py`: exact ordered `BASIC_FEATURES` (4F), `EXTENDED_FEATURES` (14F), `MACRO_FEATURES` (18F), `FULL_QUANT_FEATURES` (24F); `include_missing_flags=False` default; package-relative import fallback for both `from Market_Regime_Prediction.preprocessing_pipeline import Pipeline` and direct `sys.path` imports.
   - `Market_Regime_Prediction/macro_features.py`: exact 4 macro columns (`macro_high_impact_today`, `macro_days_to_next_high`, `macro_days_since_high`, `macro_surprise_ewm`), strict `event_ts < decision_cutoff_ts(t)` (`16:00 ET` daily / `bar_close - 60s` intraday), simultaneous-event averaging, missing `actual`/`forecast` exclusion (`0.0` prior), train-only per-`(country, indicator)` scaling, session-aware EWM decay (half-life 5 sessions).
   - `Market_Regime_Prediction/fundamental_features.py`: exact 6 fundamental columns (`fund_rev_yoy`, `fund_earnings_yield`, `fund_net_margin`, `fund_roe`, `fund_debt_to_equity`, `fund_fcf_margin`), Branch A sparse + Branch B dense-step value-independent fiscal-period reconstruction (never collapsing `Q2 == Q3`), `fund_rev_yoy` prior-year match in `[t-395d, t-335d]`, strict backward `merge_asof(..., allow_exact_matches=False)` on `point_ts + fundamental_lag_days`, split-only `Close` denominator aligned via `to_interval_frame(...)` for `fund_earnings_yield`, currency mismatch and `total_equity <= 0` guards, unclipped `%/100.0` units, training-fold-only eligibility (`>= 5` quarters, no all-NaN train column), `non_equity_fallback` (`macro` default / `fixed_width_imputed` / `error`), train-only `[p1, p99]` winsorization and median imputation.

3. **Provider, Immutable Multi-Input Cache Manifests, CLI, API, History, UI & Notebook**
   - `Trading Strategies Backtesting System/tv_provider.py`: string-keyed `FUNDAMENTAL_PERIOD_MAP` / `ECONOMIC_IMPORTANCE_MAP`, verified lowercase `VERIFIED_FUNDAMENTAL_SPECS`, explicit TTM rejection for unsupported IDs (`return_on_equity`, `total_debt`, `total_equity`), `ProData -> Data` fallback, adaptive overlapping `<= 60d` economic calendar chunking with subdivision at `>= 500` events, `event.id` dedup, and overlap conflict logging.
   - `Trading Strategies Backtesting System/tv_cache.py`: immutable snapshots/pointers for fundamentals (lag-safe logical key including `fundamental_lag_days`) and year-partitioned economic calendar, composite `write_input_manifest` / `read_input_manifest` / offline `replay_input_manifest`, and multi-kind GC retention (`ohlcv`, `ohlcv_splits`, `fundamentals`, `calendar`).
   - Wired through `engine.py`, `walk_forward.py`, `sweep.py`, `ml_metrics.py`, `visualizations.py`, `scripts/fetch_data.py` (`--with-fundamentals`, `--with-calendar`, `--fundamental-lag-days`, `--calendar-countries`, `--calendar-min-importance`), `TradingNotebook.ipynb` (Chapters 4 & 6 explicit `legacy_v1` + offline-safe Phase 4 Appendix), `web/backend/schemas.py`, `web/backend/history.py` (atomic `snapshot_refs` persistence inside `BEGIN IMMEDIATE`, `schema_version = 1`), and frontend (`backtest.ts`, `App.tsx`, `ConfigSidebar.tsx`, `MlDiagnosticsPanel.tsx`, `ParameterSweepView.tsx`, `WalkForwardView.tsx`, `HistoryCompareView.tsx`).

## Verification Results (on Clean Committed `ba7ee01` + Smoke Fix `755273a`)

| Check | Result |
| :--- | :--- |
| Phase 0 strict (`scripts/run_all_tests.py --phase0-only --strict-phase0`) | **PASS — 68/68 passed, 0 failed, 0 errors, 0 skipped** (`Strict Phase 0 Verdict: PASS`; run with upstream read access) |
| Phase 1 (`scripts/run_all_tests.py --phase1-only`) | **PASS — 47/47 passed, 0 failed, 0 errors, 0 skipped** |
| Phase 2 (`scripts/run_all_tests.py --phase2-only`) | **PASS — 53/53 passed, 0 failed** (includes both `test_baseline_b_offline_deterministic_reproduction` exact `places=8` parity and `test_positive_control_and_34_targeted_negative_mutations`) |
| Phase 3 (`tests/test_intraday_and_calendar.py`) | **PASS — 10/10 passed, 0 failed** |
| Phase 4 (`scripts/run_all_tests.py --phase4-only`) | **PASS — 22/22 passed, 0 failed, 0 errors, 0 skipped** |
| Baseline A dual-venv (`scripts/verify_legacy_baseline.py`) | **PASS — 313 checks, 0 mismatches** in both `.venv-tv-migration` and `.venv` |
| Phase 4 Baseline B (`tests/fixtures/tv_phase4_baseline_b.json`) | **Frozen & verified offline** (`sha256: fbb3eec97905321edb9012d215644e44be4f90ff3ceb957b2e9f4b4107b958ca`); `capture_tv_phase4_baseline_b.py` without `--write` exits `2` |
| Candidate isolated regression (WS-A & WS-B, `ba7ee01`) | `existing_unit_and_api`: **169/169 passed**; `e2e_4tier`: **89/89 passed**; `challenge_m1_harness`: exit `0`; `challenge_m4_harness`: exit `0`; `stress_test_challenger2`: exit `0`; only known pre-existing `challenge_m2_harness` (exit `1`) and `challenge_m3_harness` (exit `1`) failed |
| Frozen `v3` isolated regression (WS-A & WS-B, `5bd22a6`) | WS-A `existing_unit_and_api`: `135/136` (`test_run_backtest_macrossover_spy_baseline`); WS-B `136/136`; `e2e_4tier`: `89/89`; `m1`/`m4`/`stress_test_challenger2`: exit `0`; `m2`/`m3`: exit `1` |
| Frontend typecheck & build (`./node_modules/.bin/tsc --noEmit && ./node_modules/.bin/vite build`) | **PASS — exit `0`**, 0 TS errors, built in `956ms` |
| Bounded live TradingView integration (`tradingview-rs 0.4.7`) | **PASS** — `NASDAQ:AAPL` primary (`208` rows, `cc8e50ef...`) & split-only (`208` rows, `8a1e583d...`) OHLCV; 3 `prodata` `sparse_periodic` fundamentals (`8` rows each, median spacing `91.0d`: `total_revenue` FQ `e118e6fb...`, `earnings_per_share_diluted` TTM `1df1e533...`, `return_on_equity` FQ `db7f6188...`); US 2025 economic calendar (`9` chunks, `2277` unique full-year events / `593` in 90d window `2025-01-01..2025-04-01`, `0` overlap conflicts, `0` subdivisions, `5953f3d3...`); composite `input_manifest_id: 907f9c3e...`; strictly offline `provider=None` replay **`offline_replay_parity: true`** (`served_from: "manifest_replay"`) |
| Phase 4 Playwright browser smoke (`scripts/run_phase4_browser_smoke.py`, `755273a`) | **PASS — 5/5 scenarios**, 0 console errors, 0 page errors (`sidebar_phase4_controls`, `spy_full_quant_fallback_ui`, `aapl_full_quant_24f_and_provenance`, `sweep_val_tune_and_warning_ui`, `history_multi_input_replay`) |
| Phase 3 Playwright browser smoke (`scripts/run_phase3_browser_smoke.py`) | **PASS — 9/9 scenarios**, 0 console errors, 0 page errors |
| Protected 14-file integrity check | **PASS — 14/14 matched** (`docs/tradingview-rs/phase-2-db-integrity-reference.json`: 3 accepted post-migration DB files + 3 retained untracked backups + 8 untouched protected files) |
| Immutable refs & files | `v3` == `5bd22a699ab1e949c88b849160f8eb82bbf6f612`; upstream `tradingview-rs` HEAD == `5794fe4a6f0cfc94383d588f59a389b2ab193389` (clean); `git diff d210f4c -- Market_Regime_Prediction/LogisticRegression.py tests/fixtures/legacy_baselines.json tests/fixtures/tv_daily_baseline_b.json` empty |

## Known Pre-Existing Failures (Kept Strictly Separate)

1. `tests/challenge_m2_harness.py:383`: `SyntaxError: invalid decimal literal` (untouched).
2. `tests/challenge_m3_harness.py:445`: `GRU ROC-AUC 0.8482743164500225 < 0.85` (only explicit `split_policy="legacy_v1"` was added; package-relative import fix unblocked harness execution to this exact pre-existing threshold failure).

## Explicit PIT, Data & UI Limitations

- **Anonymous fundamental depth:** Under TradingView anonymous access, `get_fundamental(..., n_bars=2000)` returned 8 sparse quarterly-like points (`median_spacing_days = 91.0d`), allowing at most 4 YoY comparisons before availability lag; early training folds degrade cleanly to `effective_feature_set="macro"` with explicit `feature_fallback_reason`.
- **Availability lag heuristic:** `fundamental_lag_days=45` is an explicit research heuristic, not SEC EDGAR filing timestamps or unrevised PIT vintages. TradingView also stamps 52/53-week fiscal quarters (e.g., Apple) near calendar quarter-end dates (`-2` to `-4` day offset).
- **Statement currency not exposed in Python binding:** Currency mismatch guard triggers when statement currency metadata is supplied/detected; live anonymous responses omit it.
- **Financial-sector revenue caveat:** Phase 0 Probe 3 noted JPM `total_revenue` diverged from SEC EDGAR (`$469M` unexplained gap in Q4 2024); treat bank/financial `fund_rev_yoy` with caution.
- **Economic calendar revisions:** TradingView exposes latest revised `actual` values and potentially rescheduled event dates without first-release vintages.
- **History tab hydration on out-of-band API runs:** `App.tsx` refreshes SQLite history on initial load and after UI-launched run completion, not automatically on tab switch if a run was submitted directly via `/api/runs` outside the UI (`run_phase4_browser_smoke.py` reloads before opening History in `755273a`).
