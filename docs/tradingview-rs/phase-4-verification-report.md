# Phase 4 Verification Report — ML Leakage Corrections, Lookback Modes, `macro` (18F) & `full_quant` (24F)

- **Branch:** `codex/tradingview-rs-migration`
- **Starting commit (Phase 4 base):** `d210f4cf3e3a6196582a1c27598925f35949a1bb` (approved Phase 3 code `07be8d3ef32ae0ccd4a349724afb0000c26293f8`)
- **Prior Phase 4 submissions:** `4945d506bb71c54d39ba1dc3daafa36f3782974a` (parent source `755273add56b200754c779e1063ceff2d3f4fb76`), `0fb6f0bffd85b83825d9eb0debe00e4f6f827240` (parent code `28622784000b7a9c34d632ba814d64fcedfd2829`)
- **Candidate code commit (this pass):** `d144e98375289fcc5ce6f8da465ec91890af493e`
- **Frozen `v3`:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (unchanged)
- **Upstream `tradingview-rs`:** `/Users/jasonpham/tradingview-rs/tradingview-rs` at `5794fe4a6f0cfc94383d588f59a389b2ab193389` (binding `0.4.7`, read-only, clean)
- **Evidence JSON:** [phase-4-evidence.json](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/phase-4-evidence.json)
- **Status:** Targeted Codex blocker remediation pass complete; submitted for fresh independent Carbon review (not self-approved; Phase 5+ not implemented; nothing pushed).

## Phase 4 Commits (Local Only)

| SHA | Summary |
| :--- | :--- |
| `b26ee7adef3308651486f2a0d9dbf72dc68ca9d3` | Phase 4: add PIT macro/fundamental features, `purged_v2` splits, and multi-input cache manifests |
| `9aef685511bde36ab2eec771131a60aa1aeb7af4` | Phase 4: wire `purged_v2`, 4/14/18/24 schemas, `val_tune` sweeps, manifests, CLI, API, and UI |
| `ba7ee010ffc9e9c2335b285ab3e12efd0141d44b` | Phase 4: add leakage/quant tests, frozen Baseline B, browser smoke, and `legacy_v1` opt-ins |
| `755273add56b200754c779e1063ceff2d3f4fb76` | Phase 4: reload page before History check in browser smoke harness |
| `4945d506bb71c54d39ba1dc3daafa36f3782974a` | docs(phase4): record verification report and evidence |
| `09fffc1b3540a083f05a335ffd9460853d314ca4` | phase4: remediate Codex and Carbon audit findings (validation, purging, macro cutoffs, replay, GC, UI) |
| `d7beb3ad9897c1ed86a1d8043a8e6c48220e1e1a` | phase4: lazy-import `SnapshotIdentityMismatchError` in `engine.py` for legacy venv parity |
| `28622784000b7a9c34d632ba814d64fcedfd2829` | phase4: guard `basic`/`extended` legacy venv `ex_dates` and fix sweep smoke button label |
| `0fb6f0bffd85b83825d9eb0debe00e4f6f827240` | phase4: update verification report and evidence for audit remediation |
| `d144e98375289fcc5ce6f8da465ec91890af493e` | phase4: resolve nested `input_manifest_id` before defaults and tighten session perturbation tests |

*(Followed by this report/evidence docs commit.)*

## Targeted Blocker Remediation Pass (On Top of `0fb6f0b`)

1. **Codex-B1 — Nested `params.input_manifest_id` Resolved Before Identity Defaults**
   - Paths: `web/backend/schemas.py` (`_DailyDataOptionsMixin._apply_unified_phase4`), `web/backend/jobs.py` (`_build_job_label`).
   - Moved `resolve_and_validate_phase4_options(...)` ahead of defaulting `dataset_id`/`interval`/`adjustment`/`session_type` so nested `params={"input_manifest_id": ...}` behaves identically to top-level `input_manifest_id`: omitted identity and `fundamental_lag_days` fields remain `None` for manifest inheritance (and survive `model_dump()` -> `model_validate()` round-trips idempotently), while explicit conflicting identity/lag fields are preserved for `SnapshotIdentityMismatchError` (`409`).
   - Added a `dataset_id=None` label guard in `jobs.py:_build_job_label` (`"MANIFEST"` when `input_manifest_id` is set and `cache=None`).
   - Regression: `TestPhase4AuditOptionValidation.test_nested_and_top_level_input_manifest_pin_equivalence_and_replay` verifying `BacktestConfigRequest`, `ParameterSweepRequest`, and `WalkForwardRequest` schema + `model_dump()` revalidation equivalence, negative schema checks, actual offline (`provider=None`) non-SPY (`NASDAQ:AAPL`) replay after `v1 -> v2` pointer advance with non-default `fundamental_lag_days=30` across direct `engine.run_backtest`, `/api/backtest`, `/api/runs` + `/api/history`, `/api/sweeps`, and `/api/wfa` (both top-level and nested pins), plus `409`/`404` negative API checks with zero side effects.

2. **Codex-B2 — Un-Reindexed Session Perturbations, Exact Boundary Assertions & Causal Sweep Warmup**
   - Paths: `tests/test_ml_leakage_and_quant_features.py`, `Trading Strategies Backtesting System/sweep.py`.
   - Added `_assert_perturbed_interval(...)` asserting non-vacuity, exact first/last changed timestamps, exact in-window coverage, zero OHLCV/calendar/fundamental spillover outside `[start_ts, end_ts)`, and explicit zero Tune spill into Sealed Test.
   - Rewrote `test_path5_wfa_and_path7_sweep_independent_perturbations` to index `df = to_session_frame(df_raw, start="2020-01-02")` **once** and perturb `df` directly with zero post-perturbation reindexing (covering Path 5 WFA `logistic_regression` and `xgboost` with `val_ratio > 0`, and Path 7 Sweep `val_tune` independent Val / Tune / Sealed Test perturbations for both `MLHybridStrategy` and `PureMLStrategy` plus non-vacuous `sweep_eval_split="test"` checks).
   - Strengthened all remaining perturbation tests (`test_perturbation_invariance_val_tune_test_never_leak_into_train` tightened to exact `val_df.index[0]`, `test_sweep_val_tune_default_sealed_test_and_warning_on_test`, Paths 1–4 & 6, `test_variable_length_target_cutoffs_1h_early_close_invariance`, and `test_p0_2_cv_hpo_no_future_fold_leakage`) with exact boundary and non-vacuity assertions.
   - Hardened `sweep.py` to slice `warmup_df = full_df.loc[full_df.index <= sim_df.index.max()].copy()` before building per-cell strategies so post-Tune bars are never passed into strategy builders (matching `walk_forward.py`).
   - Zero production leaks surfaced under the tightened un-reindexed §9.4 perturbation matrix.

## Prior Audit Remediation Pass (Retained From `09fffc1..2862278`)

1. **Codex #1 — Unified Option Resolution & Strict Validation** (`pipeline.py`, `engine.py`, `sweep.py`, `walk_forward.py`, `schemas.py`, `app.py`, `jobs.py`) — fixed dropped top-level `feature_set`, blocked `legacy_v1` on new TV datasets, rejected malformed/conflicting/negative lag/zero horizon/invalid manifest/pin-vs-refresh requests with zero side effects and `404`/`409`/`422` mapping.
2. **Codex #2 — Independent §9.4 Perturbation Matrix** (`test_ml_leakage_and_quant_features.py`) — Paths 1–7 independent `Val`/`Tune`/`Sealed Test` perturbations plus variable-length `1h` early-close target cutoffs (further tightened in `d144e98`).
3. **Carbon P0-1 — Path #7 Inner HPO** (`preprocessing_pipeline.py`, `engine.py`) — `inner_state` fit strictly on `inner_train`, contiguous `iv_ctx`/`tu_ctx`, coordinate-consistent OOS evaluation, fail-closed insufficient-bars handling under `purged_v2`.
4. **Carbon P0-2 — `enable_hpo=True, enable_cv=True` Future-Fold Leakage** (`engine.py`) — causal per-fold HPO under `purged_v2` without injecting single-split `cv_params`.
5. **Carbon P0-3 — Macro Cutoffs, Pre-Window Decay & `[0, 1]` Scaling** (`macro_features.py`, `preprocessing_pipeline.py`) — delegated to `MarketCalendar` across all 7 intervals, early closes (`13:00 ET`), `1W` closes, `FX_24_5` `17:00 ET` rollover, `CRYPTO_24_7` UTC midnight, pre-window elapsed-session decay, `[0, 1]` scaling, `basic`/`extended` legacy `.venv` guard.
6. **Carbon P0-4 — Multi-Input Manifest Replay & Identity** (`tv_cache.py`, `engine.py`, `sweep.py`, `walk_forward.py`, `pipeline.py`, `schemas.py`) — primary OHLCV pin resolution in Sweep/WFA, full identity validation (`409`), calendar window slicing, manifest-only non-SPY API requests, provisional-bar guard, lazy `SnapshotIdentityMismatchError` import.
7. **Carbon P1-1 — Atomic Secondary Refs, Single Manifest Write, GC & Canonical Aux** (`history.py`, `tv_cache.py`, `engine.py`) — Level 2 `LOCK_SH` checks, atomic `kind="input_manifest"` refs in `BEGIN IMMEDIATE`, single enriched manifest per backtest, `os.utime` on `write_once=True` reuse, Level 1 `LOCK_EX` writer locks, canonical symbol resolution, GC pruning & `keep_latest_per_key` across all 4 families.
8. **Carbon P1-2 — UI Stuck Manifest & Sweep/WFA Controls** (`backtest.ts`, `App.tsx`, `ConfigSidebar.tsx`, `DynamicParamField.tsx`, `ParameterSweepView.tsx`, `WalkForwardView.tsx`, `run_phase4_browser_smoke.py`) — clears `input_manifest_id` on edits/rerun-latest, disables `legacy_v1` on non-legacy TV datasets, forwards Phase 4 controls in Sweep/WFA with dynamic `purge_gap` up to `60`.
9. **Carbon P2-1 — Non-`bar_native` Explicit `purge_gap`, CV Reporting & WFA Cap** (`preprocessing_pipeline.py`, `engine.py`, `walk_forward.py`, `pipeline.py`, `schemas.py`) — explicit `purge_gap > horizon` across all 3 `lookback_mode`s, horizon-aware `cv_purge_gap` reporting, WFA `purge_gap <= 60`.

## Core Phase 4 Architecture (Retained Unchanged)

- Default `split_policy="purged_v2"`, `lookback_mode="bar_native"`, `include_missing_flags=False`, `non_equity_fallback="macro"`, `sweep_eval_split="val_tune"` (Test sealed; `"In-Test Selection Bias Warning"` on `"test"`), explicit `split_policy="legacy_v1"` opt-in for legacy parity.
- Exact ordered `BASIC_FEATURES` (4F), `EXTENDED_FEATURES` (14F), `MACRO_FEATURES` (18F), `FULL_QUANT_FEATURES` (24F); target-free `Pipeline.prepare_inference_features()` with zero tail drop.
- Quarterly fiscal-period reconstruction (`Q2 == Q3` preservation), strict backward `merge_asof(..., allow_exact_matches=False)` with `fundamental_lag_days`, split-only `Close` denominator for `fund_earnings_yield`, currency mismatch & `total_equity <= 0` guards, `tradingview-rs 0.4.7` string-keyed maps, TTM rejection on unsupported IDs, adaptive `<= 60d` calendar chunking.
- CLI flags in `scripts/fetch_data.py` (`--with-fundamentals`, `--with-calendar`, `--fundamental-lag-days`, `--calendar-countries`, `--calendar-min-importance`), `TradingNotebook.ipynb` explicit `legacy_v1` + offline-safe Phase 4 Appendix.

## Verification Results (All Executed Directly on `d144e98375289fcc5ce6f8da465ec91890af493e`)

All offline runs executed with disposable `QUANT_RUNS_DB_PATH`, `QUANT_TV_CACHE_ROOT`, and `MPLCONFIGDIR` set before imports; zero writes to production `data/runs.db*`, backups, datasets, fixtures, or upstream `tradingview-rs`.

| Check | Commit | Result |
| :--- | :--- | :--- |
| Phase 4 offline (`scripts/run_all_tests.py --phase4-only`) | `d144e98` | **PASS — 37/37 passed, 0 failed, 0 errors, 0 skipped** (includes `test_frozen_phase4_baseline_b_parity`, `test_nested_and_top_level_input_manifest_pin_equivalence_and_replay`, tightened `TestSection94IndependentPerturbationMatrix`) |
| Phase 0 strict (`scripts/run_all_tests.py --phase0-only --strict-phase0`) | `d144e98` | **PASS — 68/68 passed, 0 failed, 0 errors, 0 skipped** (`Strict Phase 0 Verdict (offline_contracts_only): PASS`) |
| Phase 1 (`scripts/run_all_tests.py --phase1-only`) | `d144e98` | **PASS — 47/47 passed, 0 failed, 0 errors, 0 skipped** |
| Phase 2 (`scripts/run_all_tests.py --phase2-only`) | `d144e98` | **PASS — 53/53 passed, 0 failed, 0 errors, 0 skipped** |
| Phase 3 intraday/calendar (`tests/test_intraday_and_calendar.py`) | `d144e98` | **PASS — 10/10 passed, 0 failed** |
| Baseline A dual-venv (`scripts/verify_legacy_baseline.py`, clean `git archive d144e98` + copied `SPY_5_years` + 6 `data/*.csv`) | `d144e98` | **PASS — 313/313 checks, 0 mismatches** in **both** `.venv-tv-migration` and legacy `.venv` |
| Phase 4 Baseline B safety guard (`scripts/capture_tv_phase4_baseline_b.py` without `--write`) | `d144e98` | **PASS — exit `2`**, SHA-256 unchanged (`fbb3eec97905321edb9012d215644e44be4f90ff3ceb957b2e9f4b4107b958ca`) |
| Candidate isolated regression (`scripts/run_all_tests.py --existing-only --workspace-mode both`) | `d144e98` | WS-A & WS-B both: `existing_unit_and_api` **184/184** (exit `0`), `e2e_4tier` **89/89** (exit `0`), `challenge_m1_harness` (exit `0`), `challenge_m4_harness` (exit `0`), `stress_test_challenger2` (exit `0`); `regression_delta`: `has_new_regression: false`, `new_regressions: []`, `changed_signatures: []`, `reduced_discovery: []` (runner exit `1` solely due to known pre-existing M2/M3) |
| Frontend typecheck & build (`./node_modules/.bin/tsc --noEmit && ./node_modules/.bin/vite build`) | `d144e98` | **PASS — exit `0`**, 0 TS errors, built in `795ms` |
| Phase 4 Playwright browser smoke (`scripts/run_phase4_browser_smoke.py`) | `d144e98` | **PASS — 8/8 scenarios**, 0 console errors, 0 page errors (`aapl_full_quant_24f_and_provenance` manifest `15eb7da9c6225c3b8e63dbc2eb6bbb7709095c51570451eac02f677785108ef4`) |
| Phase 3 Playwright browser smoke (`scripts/run_phase3_browser_smoke.py`) | `d144e98` | **PASS — 9/9 scenarios**, 0 console errors, 0 page errors |
| Protected 14-file integrity check (`docs/tradingview-rs/phase-2-db-integrity-reference.json`) | `d144e98` | **PASS — 14/14 matched** (3 accepted post-migration DB files + 3 retained untracked backups + 8 untouched protected files) |
| Immutable refs & files | `d144e98` | `v3` == `5bd22a699ab1e949c88b849160f8eb82bbf6f612`; upstream `tradingview-rs` HEAD == `5794fe4a6f0cfc94383d588f59a389b2ab193389` (clean); `git diff 0fb6f0b..d144e98` empty for `LogisticRegression.py`, `legacy_baselines.json`, `tv_daily_baseline_b.json`, and `tv_phase4_baseline_b.json` |

*Historical live network evidence:* The bounded live TradingView probe against `tradingview-rs 0.4.7` (recorded in `phase-4-evidence.json` under `historical_live_integration_ba7ee01`) passed on `ba7ee01` (`input_manifest_id: 907f9c3e...`, `offline_replay_parity: true`) and was **not** re-run during this offline blocker-remediation pass.

## Known Pre-Existing Failures (Kept Strictly Separate)

1. `tests/challenge_m2_harness.py:383`: `SyntaxError: invalid decimal literal` (`workspace_{A,B}:tests/challenge_m2_harness.py:line383_SyntaxError`, untouched).
2. `tests/challenge_m3_harness.py:445`: `GRU ROC-AUC 0.8482743164500225 < 0.85` (`workspace_{A,B}:tests/challenge_m3_harness.py:GRU_ROC_AUC_LT_0.85`, untouched since prior Phase 4 `legacy_v1` opt-in).

## Explicit PIT, Data & UI Limitations

- **Live TradingView network probes not re-executed in this offline pass:** All blocker-remediation verification used isolated disposable storage and deterministic fixtures/stub providers; prior `ba7ee01` live integration results are preserved separately as historical evidence.
- **Anonymous fundamental depth:** Under TradingView anonymous access, `get_fundamental(..., n_bars=2000)` returned 8 sparse quarterly-like points (`median_spacing_days = 91.0d`), allowing at most 4 YoY comparisons before availability lag; early training folds degrade cleanly to `effective_feature_set="macro"` with explicit `feature_fallback_reason`.
- **Availability lag heuristic:** `fundamental_lag_days=45` is an explicit research heuristic, not SEC EDGAR filing timestamps or unrevised PIT vintages. TradingView also stamps 52/53-week fiscal quarters (e.g., Apple) near calendar quarter-end dates (`-2` to `-4` day offset).
- **Statement currency not exposed in Python binding:** Currency mismatch guard triggers when statement currency metadata is supplied/detected; live anonymous responses omit it.
- **Financial-sector revenue caveat:** Phase 0 Probe 3 noted JPM `total_revenue` diverged from SEC EDGAR (`$469M` unexplained gap in Q4 2024); treat bank/financial `fund_rev_yoy` with caution.
- **Economic calendar revisions:** TradingView exposes latest revised `actual` values and potentially rescheduled event dates without first-release vintages.
- **History tab hydration on out-of-band API runs:** `App.tsx` refreshes SQLite history on initial load and after UI-launched run completion, not automatically on tab switch if a run was submitted directly via `/api/runs` outside the UI (`run_phase4_browser_smoke.py` reloads before opening History).
