# Phase 4 Verification Report — ML Leakage Corrections, Lookback Modes, `macro` (18F) & `full_quant` (24F)

- **Branch:** `codex/tradingview-rs-migration`
- **Starting commit (Phase 4 base):** `d210f4cf3e3a6196582a1c27598925f35949a1bb` (approved Phase 3 code `07be8d3ef32ae0ccd4a349724afb0000c26293f8`)
- **Prior Phase 4 submission audited:** `4945d506bb71c54d39ba1dc3daafa36f3782974a` (parent source commit `755273add56b200754c779e1063ceff2d3f4fb76`)
- **Audit remediation candidate code commit:** `28622784000b7a9c34d632ba814d64fcedfd2829`
- **Frozen `v3`:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (unchanged)
- **Upstream `tradingview-rs`:** `/Users/jasonpham/tradingview-rs/tradingview-rs` at `5794fe4a6f0cfc94383d588f59a389b2ab193389` (binding `0.4.7`, read-only, clean)
- **Evidence JSON:** [phase-4-evidence.json](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/phase-4-evidence.json)
- **Status:** Audit remediation pass complete; submitted for fresh independent Carbon review (not self-approved; Phase 5+ not implemented; nothing pushed).

## Phase 4 Commits (Local Only)

| SHA | Summary |
| :--- | :--- |
| `b26ee7adef3308651486f2a0d9dbf72dc68ca9d3` | Phase 4: add PIT macro/fundamental features, `purged_v2` splits, and multi-input cache manifests |
| `9aef685511bde36ab2eec771131a60aa1aeb7af4` | Phase 4: wire `purged_v2`, 4/14/18/24 schemas, `val_tune` sweeps, manifests, CLI, API, and UI |
| `ba7ee010ffc9e9c2335b285ab3e12efd0141d44b` | Phase 4: add leakage/quant tests, frozen Baseline B, browser smoke, and `legacy_v1` opt-ins |
| `755273add56b200754c779e1063ceff2d3f4fb76` | Phase 4: reload page before History check in browser smoke harness |
| `4945d506bb71c54d39ba1dc3daafa36f3782974a` | docs(phase4): record verification report and evidence (audited baseline for this correction pass) |
| `09fffc1b3540a083f05a335ffd9460853d314ca4` | phase4: remediate Codex and Carbon audit findings (validation, purging, macro cutoffs, replay, GC, UI) |
| `d7beb3ad9897c1ed86a1d8043a8e6c48220e1e1a` | phase4: lazy-import `SnapshotIdentityMismatchError` in `engine.py` for legacy venv parity |
| `28622784000b7a9c34d632ba814d64fcedfd2829` | phase4: guard `basic`/`extended` legacy venv `ex_dates` and fix sweep smoke button label |

*(Followed by this report/evidence docs commit.)*

## Audit Remediation Pass (9 Findings Resolved on Top of `4945d50`)

1. **Codex #1 — Unified Option Resolution, Top-Level `feature_set` Loss & Strict Validation**
   - Paths: `Trading Strategies Backtesting System/pipeline.py` (`resolve_and_validate_phase4_options`, `sync_phase4_options_into_config`), `Trading Strategies Backtesting System/engine.py` (`_extract_phase4_ml_settings`), `Trading Strategies Backtesting System/sweep.py`, `Trading Strategies Backtesting System/walk_forward.py`, `web/backend/schemas.py`, `web/backend/app.py`, `web/backend/jobs.py`.
   - Fixed silent dropping of top-level `feature_set` during `model_dump()` -> `_extract_phase4_ml_settings`; validated unified effective options synchronously across API/job/sweep/WFA/direct paths before creating job/DB state; rejected conflicts between explicit top-level and nested values, negative `fundamental_lag_days`, non-positive `prediction_horizon_bars`, invalid `input_manifest_id`, pin-vs-refresh conflicts, invalid types/aliases, and `split_policy="legacy_v1"` on non-legacy TV datasets while retaining legitimate nested UI values when top-level fields are omitted.
   - Mapped `SnapshotNotFoundError`/`CacheMissError` -> HTTP `404`, `SnapshotIdentityMismatchError`/`AmbiguousSnapshotError`/`CacheCorruptionError` -> HTTP `409`, and `ValueError`/`InvalidSymbolError` -> HTTP `422` on `/api/runs`, `/api/sweeps`, and `/api/wfa`.
   - Regressions: `TestPhase4AuditOptionValidation` (`test_codex_repro_top_level_feature_set_preserved_and_legacy_blocked`, `test_malformed_conflicts_strict_types_and_legitimate_nested_retention`, `test_rejected_requests_zero_side_effects_and_top_level_feature_set_e2e`).

2. **Codex #2 — Independent §9.4 Perturbation Matrix Across All 7 ML Paths**
   - Paths: `tests/test_ml_leakage_and_quant_features.py`.
   - Implemented independent `Val`, `Tune`, and sealed `Test` perturbations across all 7 paths (`train_test`, `train_val_test`, `train_val_tune_test`, outer WFCV, WFA, inner HPO, sweep `val_tune`), verifying boundary invariants including train labels, transform states, early stopping, fixed trials, selection, actual final weights, sequence context, and variable-length `1h` early-close target cutoffs.
   - Regressions: `TestSection94IndependentPerturbationMatrix` (6 test methods covering Paths 1–7 and `1h` early-close invariance).

3. **Carbon P0-1 — Path #7 Inner HPO `Val` Leakage, Coordinate Mismatch, Gap-Skipping `tu_ctx`, & Silent Unpurged Fallback**
   - Paths: `Market_Regime_Prediction/preprocessing_pipeline.py`, `Trading Strategies Backtesting System/engine.py` (`_inner_hpo_purged_split`, `_fit_predict_fold_ml`).
   - Fit full `inner_state` strictly on `inner_train`, enforced contiguous `iv_ctx`/`tu_ctx` (`tu_ctx[-1]` immediately precedes `val_df.index[0]`), ensured coordinate-consistent scaler evaluation (with `standalone_mu`/`standalone_sd` fallback), removed inaccurate `val_clean_positions` guess, and made `_inner_hpo_purged_split` fail closed on insufficient bars under `purged_v2` (never falling back to unpurged `X_tr[:split_t]`).
   - Regressions: `test_inner_hpo_purged_split_and_contiguous_context`, `test_path4_and_path6_wfcv_and_inner_hpo_independent_perturbations`.

4. **Carbon P0-2 — `run_backtest(enable_hpo=True, enable_cv=True)` Future-Fold Leakage via `cv_params`**
   - Paths: `Trading Strategies Backtesting System/engine.py` (`_run_walk_forward_cv`, `run_backtest`).
   - Stopped injecting single-split HPO `cv_params` into `_run_walk_forward_cv` under `purged_v2`; added causal per-fold `enable_hpo` strictly within each fold's pre-test history, with insufficient-rows baseline fallback recorded via `hpo_applied`/`hpo_fallback_reason`.
   - Regression: `test_p0_2_cv_hpo_no_future_fold_leakage`.

5. **Carbon P0-3 — Macro `compute_decision_cutoffs` Post-Close Leaks, `1W`/`FX_24_5` Misalignment, Pre-Window Event Decay & `[0, 1]` Day Scaling**
   - Paths: `Market_Regime_Prediction/macro_features.py`, `Market_Regime_Prediction/preprocessing_pipeline.py`.
   - Delegated `compute_decision_cutoffs` via `_compute_cutoffs_and_spans` to `MarketCalendar` across all 7 intervals, handling early closes (`13:00 ET`), weekly closes via `week_start_dates`, `FX_24_5` `17:00 ET` rollover, `CRYPTO_24_7` UTC midnight, and midnight-UTC daily guard; routed pre-window events before bar 0 into `pre_window_events` with `_elapsed_sessions` decay in `transform_macro_surprise_ewm` (preserving warmup-dropped events identically between `clean_and_prepare()` and `prepare_inference_features()`); scaled `macro_days_to_next_high` and `macro_days_since_high` to `[0, 1]` (`min(days, 30) / 30.0`).
   - Added `ModuleNotFoundError` guard in `preprocessing_pipeline.py` only when `self.feature_set in {"basic", "extended"}` (`2862278`) to preserve legacy `.venv` parity where `exchange_calendars` is absent.
   - Regression: `test_p0_3_macro_cutoffs_early_close_weekly_fx_prewindow_and_scaling`.

6. **Carbon P0-4 — Multi-Input `input_manifest_id` Replay in Sweep/WFA, Identity Validation, Calendar Window Slice, Non-SPY API Defaults & Provisional-Bar Guard**
   - Paths: `Trading Strategies Backtesting System/tv_cache.py` (`replay_input_manifest`), `Trading Strategies Backtesting System/engine.py` (`_resolve_input_manifest_pins`), `Trading Strategies Backtesting System/sweep.py`, `Trading Strategies Backtesting System/walk_forward.py`, `Trading Strategies Backtesting System/pipeline.py`, `web/backend/schemas.py`.
   - Resolved `primary_ohlcv` pins from `input_manifest_id` before loading datasets in `sweep.py` and `walk_forward.py`; validated `(canonical_symbol, interval, adjustment, session_type, snapshot_sha256, replay_manifest_id, fundamental_lag_days)` raising `SnapshotIdentityMismatchError` (`409`); sliced replayed calendar partitions to `[calendar_window_start_utc, calendar_window_end_utc]`; allowed omitted `dataset_id`/`interval`/`adjustment`/`session_type`/`fundamental_lag_days` on manifest-only API requests while rejecting explicit `dataset_id=None` without a manifest; guarded `include_incomplete_last_bar_explicit` drift and tracked `provisional_bar_count`.
   - Also lazy-imported `SnapshotIdentityMismatchError` inside `engine.py` (`d7beb3a`) so legacy `.venv` (no `pyarrow`) stays green.
   - Regression: `test_p0_4_manifest_replay_sweep_wfa_identity_calendar_window_and_api`.

7. **Carbon P1-1 — Atomic Secondary/`input_manifest` Snapshot Validation, Single Manifest Write, GC Retention & Canonical Auxiliary Symbols**
   - Paths: `web/backend/history.py`, `Trading Strategies Backtesting System/tv_cache.py`, `Trading Strategies Backtesting System/engine.py`.
   - Added atomic `kind="input_manifest"` ref inside `BEGIN IMMEDIATE`, validated secondary (`ohlcv_splits`, `fundamentals`, `calendar`) and `input_manifest` files under Level 2 `_snapshots_gc.lock (LOCK_SH)` inside `register_snapshot_reference`, enabled `defer_manifest_write=True` so each ML backtest writes one final enriched `input_manifest` JSON, touched `os.utime` on `write_once=True` reuse, added Level 1 per-key `LOCK_EX` writer locks + `previous_snapshots` tracking on fundamentals/calendar, canonicalized auxiliary symbols via `_resolve_aux_symbol` (`"AAPL"` -> `"NASDAQ:AAPL"`), and extended `prune_unreferenced_snapshots` to prune unreferenced `input_manifests` and protect `keep_latest_per_key` active pointers across all 4 families.
   - Regression: `test_p1_1_atomic_secondary_validation_single_manifest_gc_and_canonical_aux`.

8. **Carbon P1-2 — Frontend Stuck `input_manifest_id` & Sweep/WFA Phase 4 Controls**
   - Paths: `web/frontend/src/types/backtest.ts`, `web/frontend/src/App.tsx`, `web/frontend/src/components/ConfigSidebar.tsx`, `web/frontend/src/components/DynamicParamField.tsx`, `web/frontend/src/components/ParameterSweepView.tsx`, `web/frontend/src/components/WalkForwardView.tsx`, `scripts/run_phase4_browser_smoke.py`.
   - Cleared stuck `input_manifest_id` on config/dataset/interval/history/rerun-latest edits; disabled `legacy_v1` for non-legacy TV datasets in the sidebar; exposed and forwarded `lookback_mode`, `prediction_horizon_bars`, `fundamental_lag_days`, `include_missing_flags`, and `non_equity_fallback` in Sweep & WFA views; updated WFA `purge_gap` floor/cap dynamically (`>= predictionHorizonBars`, up to `60`).
   - Browser smoke scenarios 6–8 added in `scripts/run_phase4_browser_smoke.py` (fixed Sweep button label `"Run parameter sweep"` + `logistic_regression` in `2862278`).

9. **Carbon P2-1 — Non-`bar_native` Explicit `purge_gap`, CV Diagnostic Reporting & WFA `purge_gap <= 60`**
   - Paths: `Market_Regime_Prediction/preprocessing_pipeline.py`, `Trading Strategies Backtesting System/engine.py`, `Trading Strategies Backtesting System/walk_forward.py`, `Trading Strategies Backtesting System/pipeline.py`, `web/backend/schemas.py`.
   - Honored explicit `purge_gap > horizon` across all 3 `lookback_mode`s in all 4 splitters; defaulted `cv_purge_gap = max(..., pred_horizon)` and reported effective purged gap in `ml_diagnostics["cross_validation"]` and fold diagnostics; raised WFA `purge_gap` max from `50` to `60` to match `prediction_horizon_bars <= 60`.
   - Regression: `test_p2_1_explicit_purge_gap_cv_reporting_and_wfa_horizon_60`.

## Core Phase 4 Architecture (Retained Unchanged From Prior Phase 4 Commits)

- Default `split_policy="purged_v2"`, `lookback_mode="bar_native"`, `include_missing_flags=False`, `non_equity_fallback="macro"`, `sweep_eval_split="val_tune"` (Test sealed; `"In-Test Selection Bias Warning"` on `"test"`), explicit `split_policy="legacy_v1"` opt-in for legacy parity.
- Exact ordered `BASIC_FEATURES` (4F), `EXTENDED_FEATURES` (14F), `MACRO_FEATURES` (18F), `FULL_QUANT_FEATURES` (24F); target-free `Pipeline.prepare_inference_features()` with zero tail drop.
- Quarterly fiscal-period reconstruction (`Q2 == Q3` preservation), strict backward `merge_asof(..., allow_exact_matches=False)` with `fundamental_lag_days`, split-only `Close` denominator for `fund_earnings_yield`, currency mismatch & `total_equity <= 0` guards, `tradingview-rs 0.4.7` string-keyed maps, TTM rejection on unsupported IDs, adaptive `<= 60d` calendar chunking.
- CLI flags in `scripts/fetch_data.py` (`--with-fundamentals`, `--with-calendar`, `--fundamental-lag-days`, `--calendar-countries`, `--calendar-min-importance`), `TradingNotebook.ipynb` explicit `legacy_v1` + offline-safe Phase 4 Appendix.

## Verification Results (Audit Remediation Pass — Offline Isolated Temp Storage)

All offline runs executed with disposable `QUANT_RUNS_DB_PATH`, `QUANT_TV_CACHE_ROOT`, and `MPLCONFIGDIR` set before imports; zero writes to production `data/runs.db*`, backups, datasets, fixtures, or upstream `tradingview-rs`.

| Check | Commit | Result |
| :--- | :--- | :--- |
| Phase 4 offline (`scripts/run_all_tests.py --phase4-only`) | `2862278` (also `09fffc1`, `d7beb3a`) | **PASS — 36/36 passed, 0 failed, 0 errors, 0 skipped** (includes `test_frozen_phase4_baseline_b_parity`) |
| Baseline A dual-venv (`scripts/verify_legacy_baseline.py`, clean `git archive` + copied `SPY_5_years` + 6 `data/*.csv`) | `2862278` | **PASS — 313/313 checks, 0 mismatches** in **both** `.venv-tv-migration` and legacy `.venv` |
| Phase 4 Playwright browser smoke (`scripts/run_phase4_browser_smoke.py`) | `2862278` | **PASS — 8/8 scenarios**, 0 console errors, 0 page errors (`sidebar_phase4_controls`, `spy_full_quant_fallback_ui`, `aapl_full_quant_24f_and_provenance` manifest `15eb7da9c6225c3b8e63dbc2eb6bbb7709095c51570451eac02f677785108ef4`, `sweep_val_tune_and_warning_ui`, `history_multi_input_replay`, `replay_then_rerun_clears_manifest_id`, `sweep_phase4_lookback_forwarded`, `wfa_phase4_lookback_and_purge_forwarded`) |
| Phase 3 Playwright browser smoke (`scripts/run_phase3_browser_smoke.py`) | `d7beb3a` | **PASS — 9/9 scenarios**, 0 console errors, 0 page errors |
| Phase 0 strict (`scripts/run_all_tests.py --phase0-only --strict-phase0`) | `09fffc1` | **PASS — 68/68 passed, 0 failed, 0 errors, 0 skipped** (`Strict Phase 0 Verdict: PASS`) |
| Phase 1 (`scripts/run_all_tests.py --phase1-only`) | `09fffc1` | **PASS — 47/47 passed, 0 failed, 0 errors, 0 skipped** |
| Phase 2 (`scripts/run_all_tests.py --phase2-only`) | `09fffc1` | **PASS — 53/53 passed, 0 failed** (pinned offline replay for Phase 2 Baseline B `legacy_v1` check) |
| Phase 3 intraday/calendar (`tests/test_intraday_and_calendar.py`) | `09fffc1` | **PASS — 10/10 passed, 0 failed** |
| Phase 4 Baseline B safety guard (`scripts/capture_tv_phase4_baseline_b.py` without `--write`) | `09fffc1` | **PASS — exit `2`**, SHA-256 unchanged (`fbb3eec97905321edb9012d215644e44be4f90ff3ceb957b2e9f4b4107b958ca`) |
| Candidate isolated regression (`--existing-only --workspace-mode both`) | `09fffc1` | WS-A & WS-B both: `existing_unit_and_api` **183/183** (exit `0`), `e2e_4tier` **89/89** (exit `0`), `challenge_m1_harness` (exit `0`), `challenge_m4_harness` (exit `0`), `stress_test_challenger2` (exit `0`); `regression_delta`: `has_new_regression: false`, `new_regressions: []`, `changed_signatures: []`, `reduced_discovery: []` |
| Frontend typecheck & build (`./node_modules/.bin/tsc --noEmit && ./node_modules/.bin/vite build`) | `09fffc1` | **PASS — exit `0`**, 0 TS errors, built in `1.39s` |
| Protected 14-file integrity check (`docs/tradingview-rs/phase-2-db-integrity-reference.json`) | `2862278` | **PASS — 14/14 matched** (3 accepted post-migration DB files + 3 retained untracked backups + 8 untouched protected files) |
| Immutable refs & files | `2862278` | `v3` == `5bd22a699ab1e949c88b849160f8eb82bbf6f612`; upstream `tradingview-rs` HEAD == `5794fe4a6f0cfc94383d588f59a389b2ab193389` (clean); `git diff 4945d50..2862278` empty for `LogisticRegression.py`, `legacy_baselines.json`, `tv_daily_baseline_b.json`, and `tv_phase4_baseline_b.json` |

*Note on commit delta:* After `09fffc1`, `d7beb3a` (`+4/-1`) and `2862278` (`+16/-7`) only added legacy-`.venv` import guards (`SnapshotIdentityMismatchError` lazy import and `basic`/`extended` `exchange_calendars` guard) plus the browser-smoke button selector fix. `phase4_offline` (`36/36`), dual-venv Baseline A (`313/313` in both venvs), and Phase 4 browser smoke (`8/8`) were re-run at `2862278`; Phase 3 browser smoke (`9/9`) ran at `d7beb3a`; Phases 0–3 unit suites, isolated `183/183` + `89/89` regression, Baseline B write guard, and frontend build ran at `09fffc1`.

*Historical live network evidence:* The bounded live TradingView probe against `tradingview-rs 0.4.7` (recorded in `phase-4-evidence.json` under `historical_live_integration_ba7ee01`) passed on `ba7ee01` (`input_manifest_id: 907f9c3e...`, `offline_replay_parity: true`) and was **not** re-run during this offline audit-remediation pass.

## Known Pre-Existing Failures (Kept Strictly Separate)

1. `tests/challenge_m2_harness.py:383`: `SyntaxError: invalid decimal literal` (untouched).
2. `tests/challenge_m3_harness.py:445`: `GRU ROC-AUC 0.8482743164500225 < 0.85` (only explicit `split_policy="legacy_v1"` was added; package-relative import fix unblocked execution to this exact pre-existing threshold failure).

## Explicit PIT, Data & UI Limitations

- **Live TradingView network probes not re-executed in remediation pass:** All remediation verification was offline with disposable storage and deterministic fixtures/stub providers; prior `ba7ee01` live integration results are preserved separately as historical evidence.
- **Anonymous fundamental depth:** Under TradingView anonymous access, `get_fundamental(..., n_bars=2000)` returned 8 sparse quarterly-like points (`median_spacing_days = 91.0d`), allowing at most 4 YoY comparisons before availability lag; early training folds degrade cleanly to `effective_feature_set="macro"` with explicit `feature_fallback_reason`.
- **Availability lag heuristic:** `fundamental_lag_days=45` is an explicit research heuristic, not SEC EDGAR filing timestamps or unrevised PIT vintages. TradingView also stamps 52/53-week fiscal quarters (e.g., Apple) near calendar quarter-end dates (`-2` to `-4` day offset).
- **Statement currency not exposed in Python binding:** Currency mismatch guard triggers when statement currency metadata is supplied/detected; live anonymous responses omit it.
- **Financial-sector revenue caveat:** Phase 0 Probe 3 noted JPM `total_revenue` diverged from SEC EDGAR (`$469M` unexplained gap in Q4 2024); treat bank/financial `fund_rev_yoy` with caution.
- **Economic calendar revisions:** TradingView exposes latest revised `actual` values and potentially rescheduled event dates without first-release vintages.
- **History tab hydration on out-of-band API runs:** `App.tsx` refreshes SQLite history on initial load and after UI-launched run completion, not automatically on tab switch if a run was submitted directly via `/api/runs` outside the UI (`run_phase4_browser_smoke.py` reloads before opening History).
- **Full candidate regression & Phase 0–3 suites ran at `09fffc1`:** Not re-executed at `2862278`, whose sole source delta after `09fffc1` is the two legacy-`.venv` guards (`+4/-1` in `engine.py`, `basic`/`extended` `ModuleNotFoundError` guard in `preprocessing_pipeline.py`) plus the browser-smoke button selector.
