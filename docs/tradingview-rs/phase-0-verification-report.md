# Phase 0 Verification Report — Full `tradingview-rs` Migration (QuantBacktester)

> **Date:** 2026-12-21 UTC (2026-12-20 local CST)  
> **Scope:** **Final Targeted Phase 0 Correction Pass ONLY** — zero Phase 1 production modules created (`market_calendar.py`, `tv_provider.py`, `tv_cache.py`, `tv_symbols.py`, `macro_features.py`), zero existing production source code modified, upstream `tradingview-rs` strictly read-only, `.venv/` and `v3` unchanged, checkpoints `0fd45694` and `edf7f6f` preserved intact, no push/merge/rebase/squash/PR.  
> **Supporting Artifacts (repo-relative):** [Synchronized Plan](tradingview_rs_migration_plan.md) · [Approved Wheels](approved_wheels.json) · [Evidence Manifest](phase-0-evidence.json) · [Legacy Baselines](../../tests/fixtures/legacy_baselines.json) · [Synthetic Fixtures](../../tests/fixtures/synthetic_ohlcv.py) · [Migration Env Spec](../../requirements-migration-phase0.txt) · [Readiness Gate](../../scripts/phase0_readiness.py) · [Unified Runner](../../scripts/run_all_tests.py) · [Runner Safety Tests](../../tests/test_runner_safety.py) · [Baseline Capture](../../scripts/capture_legacy_baseline.py) · [Baseline Verifier](../../scripts/verify_legacy_baseline.py) · [Baseline Tests](../../tests/test_legacy_regression_baselines.py) · [Contract Tests](../../tests/test_tv_contract.py) · [Streaming Failure Tests](../../tests/test_streaming_failure_paths.py) · [Probe Script](../../scripts/phase0_probes.py) · [Live Integration Suite](../../tests/test_live_tv_integration.py)

---

## Original Eight-Finding Audit Resolution Table (`F-01` through `F-08`)

| ID | Previous Severity | Root Cause | Files Changed | Actual Correction | Verification Method | Observed Result | Evidence Reference | Remaining Limitations | Final Status |
| :--- | :---: | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`F-01`** | **CRITICAL** | `scripts/run_all_tests.py` defaulted to repo root, touching real `data/runs.db*` via `app.py` import-time `RunHistoryStore()`. | `scripts/run_all_tests.py`, `tests/test_runner_safety.py` | Default `git archive` temp workspaces + SHA-256-verified copied CSVs (zero symlinks/hardlinks, zero `data/runs.db*`); `--no-isolate` refused (exit `2`); `QB_RUNNER_ACTIVE=1` recursion guard; candidate overlay excludes DBs/CSVs/`.env*`. | `tests/test_runner_safety.py` + isolated `frozen-v3` & `candidate` runs + pre/post 11-file SHA-256 check. | `12/12` runner tests pass; all 4 temp workspaces (`frozen-v3` A/B, `candidate` A/B) created disposable DBs & cleaned up; all 11 protected files byte-for-byte identical. | [phase-0-evidence.json](phase-0-evidence.json) (`protected_files_post_completion`, `frozen_v3_regression`, `candidate_regression`) | `test_async_run_lifecycle` itself remains unmodified until Phase 2 (safely isolated by runner today). | **`RESOLVED`** |
| **`F-02`** | **CRITICAL** | Minimal smoke coverage in `0fd45694`; `edf7f6f` left BTCUSD 34-day gap uninvestigated, streaming teardown sequential/non-fault-injected, calendar 2025 unreconstructed, and fundamental period identity uncorroborated against SEC filings. | `scripts/phase0_probes.py`, `tests/test_streaming_failure_paths.py`, `tests/test_live_tv_integration.py` | Reused validated `edf7f6f` Probe 3 (56-call matrix) & Probe 5A (28-row depth/adj/session/drop/ext-poll); added `C-05` BTCUSD 34-day gap + narrow recovery + cross-asset coverage, `C-06` 11 deterministic failure-injection paths + independent live teardown + callback-exception counters, `C-07` 12-month 2025 calendar reconstruction + stability + endpoint check, `C-08` SEC EDGAR XBRL corroboration. | `scripts/phase0_probes.py` (`LIVE_TV_TESTS=1`) + `tests/test_streaming_failure_paths.py` + `tests/test_live_tv_integration.py`. | BTCUSD: exact same 34 launch-era gaps (`2014-12-05..2015-01-18`) on both servers, `0` missing since `2015-01-19`. Calendar 2025: `2,277` unique events (`12/12` mo, `0` conflicts, `391/391` match, `32` CPI / `12` NFP / `8` FOMC). SEC: `34` points corroborated (`<=0.5%`). Streaming: `11/11` mock + live `cb_invocations=18`, `17` post-exc, `0` leaked tasks. | [phase-0-evidence.json](phase-0-evidence.json) (`probe_3..5b`) | Sunday-night UTC US equity close (RTH quotes/partial bars remain for Phases 5–7); >1,024-event drain & 5,000-event sustained load belong to Phase 5. | **`RESOLVED`** |
| **`F-03`** | **HIGH** | `LogisticRegression.evaluate()` omits `ROC-AUC`; `0fd45694` recorded invalid `0.0`. | `scripts/capture_legacy_baseline.py`, `tests/fixtures/legacy_baselines.json`, `tests/test_legacy_regression_baselines.py` | Preserved corrected raw & smoothed ROC-AUC (`_roc_auc_np` vs `sklearn` within `1e-12`) + `profit_factor_status` distinguishing `np.inf` from `NaN`/`0.0`. | Dual-venv `scripts/verify_legacy_baseline.py` + tie-handling & status tests. | 4F: `raw=0.8564545047064097`, `smooth=0.8443523083818916`. 14F: `raw=0.8759524876736889`, `smooth=0.8676602420439266`. `0` mismatches in both venvs. | [legacy_baselines.json](../../tests/fixtures/legacy_baselines.json) | Production `LogisticRegression.evaluate()` unchanged until later phases. | **`RESOLVED`** |
| **`F-04`** | **MEDIUM** | Insufficient Baseline A enforcement; capture script previously hardcoded `captured_from_commit = 5bd22a69`. | `scripts/capture_legacy_baseline.py`, `scripts/verify_legacy_baseline.py`, `tests/test_legacy_regression_baselines.py` | Preserved 313-check read-only verifier; added `inspect_source_provenance()` byte-comparing all 7 production modules against frozen `v3` (`5bd22a69`), refusing `--write` on modified source unless `--allow-modified-source` is passed (never stamps `5bd22a69` falsely). | Dual-venv `verify_legacy_baseline.py` + `test_legacy_regression_baselines.py` (`6/6` pass). | **`313/313` checks, `0` mismatches** in both `.venv` and `.venv-tv-migration`; modified-source refusal (exit `2`) and tagging verified. | [phase-0-evidence.json](phase-0-evidence.json) (`baseline_a_verification`) | Untracked CSVs must still be provisioned manually into fresh clones (§13). | **`RESOLVED`** |
| **`F-05`** | **MEDIUM** | `edf7f6f` wheel provenance only checked presence of a `sha256` field and used `.startswith()` prefix matching. | `docs/tradingview-rs/approved_wheels.json`, `tests/test_tv_contract.py` | Created independent trusted build manifest (`approved_wheels.json`); enforced `is_relative_to()` containment, exact VCS commit / approved local wheel SHA-256, optional on-disk wheel re-hash, PEP 376 `RECORD` digest+size, and manifest `native_ext_sha256`. Added 7 negative/positive provenance tests + 10 candidate-identity tests. | `tests/test_tv_contract.py` (`31/31` passed inside `60/60` offline strict run). | Actual installed `.venv-tv-migration` wheel (`c37a2187...`) and `.so` (`541622e1...`) verified; unrelated checksums, missing checksums, wrong VCS commits, prefix traps, malformed JSON, and tampered `.so` all rejected. | [approved_wheels.json](approved_wheels.json), [test_tv_contract.py](../../tests/test_tv_contract.py) | Cross-platform wheels (`linux manylinux_2_28`, `macos-x86_64`, `win-amd64`) remain `NOT TESTED`. | **`RESOLVED`** |
| **`F-06`** | **HIGH** | `edf7f6f` strict verdict skipped empirical matrix, defaulted to `v3` (hiding candidate regressions), lacked per-file zero-test & 7-dataset hash checks, and `phase0_probes.py` lacked `LIVE_TV_TESTS=1` gating. | `scripts/phase0_readiness.py`, `scripts/run_all_tests.py`, `scripts/phase0_probes.py`, `tests/test_runner_safety.py` | Implemented 6-category requirement-derived `phase0_readiness.py`, `--source-mode {candidate,frozen-v3}` (default `candidate`), safe pending-edit overlay, 7-dataset SHA-256 enforcement, per-file zero-test failure, missing-harness failure, `LIVE_TV_TESTS=1` gate on all probe entry points (exit `2`), truthful exit codes, and `12/12` runner self-tests (incl. 7 readiness negative/positive cases). | `tests/test_runner_safety.py` + `scripts/run_all_tests.py --phase0-only --strict-phase0 --evaluate-readiness`. | Caught real `probe_1` key mismatch (`18/19 FAIL`, exit `1`) before fix; passes **`19/19 PASS` (exit `0`)** after schema alignment! | [phase-0-evidence.json](phase-0-evidence.json) (`full_phase0_readiness`) | Pre-existing `WS-A`/`m2`/`m3` failures remain truthfully reported separately. | **`RESOLVED`** |
| **`F-07`** | **MEDIUM** | Stale text remained in plan (`all 6 live probes`, `remains blocked pending Probe 1`, `directly identifies`, `0–100`, `genuinely working extended-hours`, `Not yet installed`, `have NOT been executed`, `file://`). | `docs/tradingview-rs/tradingview_rs_migration_plan.md` | Directly edited all stale body sections, §4.1, §8 Phase 0, §9.2 (`CoverageReport` gap rule), §9.6 (SEC EDGAR, unclipped `%`, observed 8Q depth, fold-specific eligibility), §10.1 (partial support for polling), §12.1 (6 categories), §14, §15, §16 Checklist, Matrix A (`C-01..C-14`), and repo-relative citations. | Automated regex consistency audit across entire plan. | **`0` stale contradictions found**, `0` `file://` user paths, `0` absolute `/Users` links. | [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md) | Later-phase items remain explicitly marked `Deferred` / `PROPOSED`. | **`RESOLVED`** |
| **`F-08`** | **MEDIUM** | `edf7f6f` queried predetermined `(symbol, exchange)` pairs instead of deriving requests strictly from selected search-result objects. | `scripts/phase0_probes.py`, `tests/test_tv_contract.py`, `tests/test_live_tv_integration.py` | Added `extract_candidate_identity`, `select_exact_candidate` (with `expected_type` disambiguation for `spot` vs `futures`), and `verify_historical_response_identity`; proved FXCM `prefix="FX"` vs `source_id="FXCM"` live; tested 10 offline negative/positive cases + 5 live candidate-to-historical round trips. | `LIVE_TV_TESTS=1` `TestLiveSymbolSearchV3` + `scripts/phase0_probes.py --probes roundtrip` + `TestSymbolSearchIdentityVerification`. | **`5/5` live round trips passed** (`BTCUSD` rank `2` vs misleading rank-`0` `BITSTAMP:BTCUSD`); FXCM `prefix="FX"` returned `3` bars while `source_id="FXCM"` raised `SymbolNotFoundError`; `10/10` offline identity tests pass. | [phase-0-evidence.json](phase-0-evidence.json) (`probe_5a_candidate_roundtrip`) | Production `tv_symbols.py` remains deferred to Phase 1 (must disambiguate `type` & prefer `prefix` over `source_id`). | **`RESOLVED`** |

---

## Final Targeted Correction Matrix (`C-01` through `C-14`)

| ID | Original Deficiency | Actual Change | Positive Test | Negative Test | Observed Result | Evidence Location | Remaining Uncertainty | Owning Phase | Readiness Impact / Status |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: | :--- |
| **`C-01`** | Full empirical probe matrix not evaluated by strict readiness verdict. | Added `scripts/phase0_readiness.py` + `--evaluate-readiness --evidence <path>` separating 6 categories and validating schema/pins/provenance/matrix/limitations. | Valid mock manifest incl. 12 documented `TTM` errors -> `PASS`; live final run `19/19 PASS`. | Missing file, malformed JSON, wrong commit pin, smoke `PASS` + Probe 3 timeout, incomplete matrix, verdict disagreement, initial real `probe_1` key mismatch -> `FAIL` (exit `1`). | `19/19 PASS` (exit `0`), all 5 categories `passed`, 12 verified `TTM` limitations separated. | `scripts/phase0_readiness.py`, [phase-0-evidence.json](phase-0-evidence.json) | None for Phase 0 gate. | Phase 0 | **`RESOLVED`** (unblocks review) |
| **`C-02`** | `_resolve_existing_ref()` defaulted silently to `v3`, risking hidden future candidate regressions. | Replaced with `--source-mode {candidate,frozen-v3}` (default `candidate`, safe pending overlay excluding DBs/CSVs/`.env*`; `frozen-v3` locked to `5bd22a69`). | Both `frozen-v3` and `candidate` ran WS-A/B cleanly (`136/136` WS-B, `89/89` E2E, `0` new regressions). | Candidate advances ahead of `v3` & overlays `test_pending.py` while excluding `.env`; `frozen-v3` rejects `--existing-ref HEAD` (exit `2`). | Exact parity between `frozen-v3` and `candidate`; zero silent `v3` substitution. | `scripts/run_all_tests.py`, [phase-0-evidence.json](phase-0-evidence.json) (`frozen_v3_regression`, `candidate_regression`) | None. | Phase 0–7 | **`RESOLVED`** |
| **`C-03`** | Missing datasets, unchecked dataset hashes, per-file zero-test passes, and `unavailable` harnesses exiting `0`. | Enforced all 7 dataset SHA-256 checksums, `zero_test_files` failure per file, and non-zero failure on missing E2E/harnesses. | Isolated fake repo provisioned with real SHA-256-verified CSVs passes (exit `0`). | Missing dataset (exit `1`), corrupted `SPY_5_years` hash (`provisioning_status='failed'`), missing harness (exit `1`), 1 empty file + 1 passing file (`status='failed'`). | All 4 negative tests fail loudly as required. | `tests/test_runner_safety.py`, `scripts/run_all_tests.py` | None. | Phase 0–7 | **`RESOLVED`** |
| **`C-04`** | `phase0_probes.py` ran network requests without `LIVE_TV_TESTS=1`; unconditional `VERIFIED — LIVE` labels & exit `0`. | Added `require_live_opt_in()` at `main()`, `run_all()`, and every network function; computed per-probe `status` & exit `1` on failure while preserving earlier data. | `LIVE_TV_TESTS=1` probes succeeded cleanly (`exit 0` on rerun). | No `LIVE_TV_TESTS=1` exits `2` (`PermissionError`); sandboxed DNS failure returned `exit 1`; missing `LIVE_TV_TESTS=1` on runner `--include-live --strict-phase0` exits `1`. | Verified truthful exit codes on both blocked and passing paths. | `scripts/phase0_probes.py`, `tests/test_runner_safety.py` | None. | Phase 0 | **`RESOLVED`** |
| **`C-05`** | `COINBASE:BTCUSD` `1D` returned `4,369` bars vs `4,403` calendar days (`is_complete=True`, `end_of_history`) with no gap analysis. | Added `analyze_daily_coverage()` + `run_probe_5a_btcusd_and_cross_asset_coverage()` on `ProData`/`Data`, narrow recovery fetches, `SPY 1D`/`1h`, `BTCUSD 1h`, `EURUSD 1D`. | `AMEX:SPY` `1D` `XNYS`: `1,498/1,498` (`0` missing); `SPY 1h` Thanksgiving `0`, Black Friday `4`, normal `7`; `EURUSD 1D` `+2h` -> `522/523` weekdays (`0` unexpected, only boundary `2024-01-01`). | `BTCUSD` `1D`: identical `34` missing launch-era dates (`2014-12-05..2015-01-18`, longest `20d`) on both servers; narrow fetches recovered `0/20` and `0/1`; `BTCUSD 1h` recent 168h had `1` missing UTC hour (`2026-12-19T17:00Z`). | Permanent upstream exchange-launch gaps (zero missing since `2015-01-19`); `is_complete=True` proved insufficient alone. | [phase-0-evidence.json](phase-0-evidence.json) (`probe_5a_btcusd_and_cross_asset_coverage`), plan §9.2 | Exact historical cause of single `2026-12-19T17:00Z` 1h bar unverified (exchange outage vs feed gap). | Phase 1 / Phase 3 | **`VERIFIED UPSTREAM LIMITATION`** (design updated) |
| **`C-06`** | Sequential teardown could skip bar stop; partial setup didn't inject failure; callback exception had no invocation counters. | Implemented independent `try/except BaseException` teardown (`run_streaming_probe_session`) + `run_callback_exception_probe` + 11 mock failure-injection tests (`tests/test_streaming_failure_paths.py`). | Live 12s `BINANCE:BTCUSDT`: `48` quotes (`24` dup, `14` `<=0`), `111` bars, `0` leaked tasks; `cb_invocations=18`, `first_exc_fired=True`, `17` post-exc, `stop_ok=True`. | All 11 injected paths (bar raise/timeout/cancel, qstop raise/timeout, bstop raise/timeout, iter raise, active cancel, callback exc + direct Python 3.14 `_trampoline.py:L20` `TypeError`, partial `create_task`) pass cleanly. | Independent cleanup & callback survival verified; `_trampoline.py` bug reproduced both live and offline. | `tests/test_streaming_failure_paths.py`, [phase-0-evidence.json](phase-0-evidence.json) (`probe_5b_live_subscriptions`) | Sustained `>1,024`-event drain, `5,000`-event load, reconnect backoff belong to Phase 5. | Phase 5 | **`RESOLVED`** *(verification)* / **`DEFERRED TO OWNING PHASE`** *(prod hub)* |
| **`C-07`** | Monthly calendar reconstruction had not been empirically demonstrated for a full completed year. | Added adaptive overlapping monthly UTC window probe (`1d` overlap, auto-subdividing `>=500` events), conflict check, exact-second endpoint test, shifted half-month stability test. | Reconstructed all 12 months of 2025: **`2,277` unique events**, `0` empty IDs, `53` overlap dups (**`0` conflicts**), `391/391` shifted stability match, `32` CPI / `12` NFP / `8` FOMC (`ECONOMICS:USINTR`). | Single 1Y `2025` call truncated at `695` (`2025-04-17`, missing `1,582` events); `[T-1,T-1]=0`, `[T+1,T+1]=0`, `[T,T]=10` (inclusive endpoints). | Full-year temporal reconstruction verified empirically; DST shift (`19:00Z` EST vs `18:00Z` EDT) confirmed on FOMC. | [phase-0-evidence.json](phase-0-evidence.json) (`probe_4_calendar_2025_reconstruction`) | Cannot prove absolute completeness vs every government release ever published or unrevised first prints. | Phase 4 | **`RESOLVED`** *(empirical)* / **`DEFERRED TO OWNING PHASE`** *(`macro_features.py`)* |
| **`C-08`** | TradingView timestamps (e.g., `2024-12-31`) differed from Apple's fiscal quarter-end (`2024-12-28`) without primary-source corroboration. | Queried live SEC EDGAR XBRL Company Facts (`CIK0000320193` AAPL, `CIK0000019617` JPM) and matched all 8 TV FQ points across revenue, EPS, and equity. | **`34` points corroborated within `0.5%`**: AAPL `Q1 FY25` `$124.3B` end `2024-12-28` (`off=-3d`, filed `2025-01-31`, `34d`); `FY26` equity end `2026-09-26` (`off=-4d`, filed `2026-11-03`, `38d`). JPM equity & EPS `off=0d`, filed `31–45d` (`FY24` `2025-02-14`, `45d`). | JPM `total_revenue` (`$67.45B–$82.55B`) had `0` matches vs net-revenue SEC tags (TradingView reports gross bank revenue); AAPL standalone Q4 flow tags absent in 10-Q/10-K XBRL (derived from 10-K minus 9M). | Proves TV stamps AAPL with calendar quarter-end ts rather than fiscal Saturday end; 45-day lag is heuristic only (not guaranteed filing date). | [phase-0-evidence.json](phase-0-evidence.json) (`probe_3_primary_source_corroboration`) | Restatements/vintage history absent upstream; authenticated depth beyond 8 quarters `NOT TESTED`. | Phase 4 | **`RESOLVED`** *(corroboration)* / **`VERIFIED UPSTREAM LIMITATION`** *(PIT)* |
| **`C-09`** | Misleading `0–100` ROE wording & missing fold-specific fundamental eligibility / all-NaN imputation rules. | Updated plan §4.1, §9.6, and §14 R2: percentage-point units (unclipped, AAPL ROE `136.52%–171.42%`), observed 8Q depth != universal hard cap, training-fold-only eligibility & `full_quant -> macro` fallback (never imputing all-NaN columns). | Verified plan regex audit (`0` stale `0–100` mentions) and AAPL/JPM live values. | N/A (design spec). | Training-fold eligibility, manifest persistence, and non-clipping policy codified for Phase 4. | [tradingview_rs_migration_plan.md §9.6](tradingview_rs_migration_plan.md) | Actual implementation deferred to Phase 4. | Phase 4 | **`DEFERRED TO OWNING PHASE`** *(spec resolved)* |
| **`C-10`** | Local wheel check accepted any `sha256` field and used `.startswith()` prefix check. | Added `docs/tradingview-rs/approved_wheels.json` + `verify_installed_distribution_provenance()` enforcing `is_relative_to()`, exact VCS commit or approved wheel hash, file re-hash, PEP 376 `RECORD`, and `native_ext_sha256`. | Actual `.venv-tv-migration` wheel + synthetic valid build pass (`TestWheelProvenanceEnforcement`). | 6 negative cases (unrelated hash, missing hash, wrong VCS commit, `/venv-evil` prefix trap, malformed/empty JSON, tampered `.so` vs `RECORD` & manifest) all raise `AssertionError`. | Independent provenance enforced with zero self-attestation. | [approved_wheels.json](approved_wheels.json), [test_tv_contract.py](../../tests/test_tv_contract.py) | Linux/Windows/macOS-x86_64 builds not yet added (`NOT TESTED`). | Phase 0 / CI | **`RESOLVED`** |
| **`C-11`** | Search test checked `source_id` anywhere in list and fetched predetermined pairs; FXCM `prefix="FX"` vs `source_id="FXCM"` untested. | Added `extract_candidate_identity`, `select_exact_candidate` (w/ `expected_type`), `verify_historical_response_identity`; tested 5 live round trips + FXCM live both ways + 10 offline unit tests. | **`5/5` live round trips passed** (`BTCUSD` rank `2` w/ `type="spot"` vs rank-`0` `BITSTAMP:BTCUSD`). FXCM `prefix="FX"` -> `ok` (`3` bars, `FX:EURUSD`). | FXCM `source_id="FXCM"` -> `SymbolNotFoundError`! All 10 offline negative/positive cases (wrong pair, unrelated exchange, bare ambiguity, `BTCUSD` vs `BTCUSDT`, rank-0 mismatch, `spot`/`futures`, FXCM conflict, display-vs-canon, `<em>`/slash, mismatched `SymbolInfo.id`) pass. | `prefix` empirically authoritative over `source_id` when they differ; `type` disambiguation required for crypto! | [phase-0-evidence.json](phase-0-evidence.json) (`probe_5a_candidate_roundtrip`), [test_tv_contract.py](../../tests/test_tv_contract.py) | Production `tv_symbols.py` belongs to Phase 1. | **`RESOLVED`** |
| **`C-12`** | Contradictory stale text in plan body, §8 L531, §9.6, §10.1 L979, §12.1, §14, §15, §16. | Edited all body sections, matrices, and Checklist directly; added `C-01..C-14` rows to Matrix A; removed `file://` user paths. | Automated regex audit confirmed `0` stale contradictions across entire 1,360+ line plan. | N/A (document audit). | Plan fully synchronized with empirical reality and Phases 1–7 boundaries. | [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md) | None. | Phase 0 | **`RESOLVED`** |
| **`C-13`** | `capture_legacy_baseline.py` hardcoded `captured_from_commit = 5bd22a69`. | Added `inspect_source_provenance()` byte-comparing all 7 production files against `5bd22a69`, refusing `--write` unless identical or `--allow-modified-source` passed (never stamps `5bd22a69`). | Current repo matches `5bd22a69` (`frozen_v3_equivalent`). | Temp repo with edited `pipeline.py`: refused `--write` (exit `2`); with `--allow-modified-source` stamped actual HEAD & `modified_candidate`. | Silent misattribution prevented. | `scripts/capture_legacy_baseline.py`, `tests/test_legacy_regression_baselines.py` | None. | Phase 0 | **`RESOLVED`** |
| **`C-14`** | Must preserve previously resolved `F-01`, `F-03`, `F-04` without regressing or loosening tolerances. | Preserved DB isolation, exact 4F/14F ROC-AUC values, `profit_factor_status`, and 313 Baseline A checks unchanged. | `.venv` & `.venv-tv-migration` both `313/313` (`0` mismatches); all 11 protected files identical. | Overwrite refusal (exit `2`) + isolation self-tests (`12/12`) pass. | Zero regression across all 3 resolved findings. | [phase-0-evidence.json](phase-0-evidence.json), [legacy_baselines.json](../../tests/fixtures/legacy_baselines.json) | None. | Phase 0 | **`RESOLVED`** |

---

## 1. Executive Summary & Phase 1 Recommendation

- **Final Recommendation:** **`GO FOR PHASE 1 REVIEW`** *(pending your independent audit and explicit Phase 1 authorization — **Phase 1 has NOT started**).*
- **Why Phase 0 passes all §19 criteria on macOS arm64:**
  - All 8 original findings (`F-01`–`F-08`) and all 14 targeted corrections (`C-01`–`C-14`) are verified and accounted for (`C-05`/`C-06`/`C-08`/`C-09` cleanly separate verified Phase 0 findings from documented upstream limits / Phase 1–5 implementation).
  - Final 6-category requirement-derived readiness gate (`scripts/phase0_readiness.py`): **`PASS` (`19/19` checks)** across `frozen_v3_regression`, `candidate_regression`, `phase0_offline_contracts` (`60/60`), `live_integration_smoke` (`5/5`), and `empirical_probe_matrix` (`12` verified `TTM` limitations separated from errors).
  - Baseline A: **`313/313`, `0` mismatches** in both `.venv` and `.venv-tv-migration`. All **11 protected files** byte-for-byte identical.
- **Explicit Categories (A–F):**
  - **A. Current technical blockers (Phase 1):** **None** on macOS arm64.
  - **B. Verified upstream limitations with approved fallback designs:** Observed 8Q anonymous fundamental depth & 3 `TTM` errors (Phase 4 `FQ` + fold-specific fallback); SEC AAPL `-2..-4d` offset & JPM gross revenue & absent currency & unclipped `%` units; economic-calendar `~681–702` event silent truncation (solved via adaptive overlapping monthly chunking); BTCUSD 34 launch-era missing daily dates (`2014-12-05..2015-01-18`); `FX_IDC:EURUSD` `22:00 UTC` Sun–Thu session-open stamping; quote 50% double-dispatch, `<=0` prices, non-monotonic ts, absent `lp_time` flag; `_trampoline.py:L20` Python 3.14 `TypeError`; `subscribe_bars` missing `session_type`/`adjustment` & `Interval.ThreeHours` bug; all 6 PyO3 enums unhashable; FXCM `prefix="FX"` vs `source_id="FXCM"`; crypto `spot` vs `futures` dual search entries.
  - **C. Later-phase acceptance requirements:** `>1,024`-event uninterrupted drain, `5,000`-event sustained load, reconnect/overflow recovery (Phase 5); 10 crash-recovery fault injections & active extended-hours paper trading (Phase 6); 16-scenario Playwright suite & `yfinance` removal & 6-symbol prefetch (Phase 7); Baseline B snapshots (Phases 2, 4, 7).
  - **D. Existing unrelated failures (non-blocking for Phase 1; resolve before Phase 7 green gate):** Workspace A `data/SPY.csv` shadowing (`0.1421 != 0.1854`), `challenge_m2_harness.py` stray `"""` `SyntaxError`, `challenge_m3_harness.py` `GRU ROC-AUC 0.8482743164500225 < 0.85`.
  - **E. Conditions unavailable during current market session:** Live runs occurred Sunday night UTC (`2026-12-21T06:51–06:55Z`, US equities closed); active RTH US-equity WS quotes/partial bars and active-session extended-hours polling remain for Phases 5–7.
  - **F. Unresolved empirical assumptions:** Linux `manylinux_2_28`, `macos-x86_64`, and Windows (`NASM`) wheel builds (`NOT TESTED`); authenticated fundamental depth beyond 8 quarters (`NOT TESTED`, no credentials used); exact cause of single `2026-12-19T17:00Z` missing `COINBASE:BTCUSD` `1h` bar.

---

## 2. Migration Branch, Original Base & Checkpoint History

- **Active Migration Branch:** `codex/tradingview-rs-migration`
- **Immutable `v3` Base:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (untouched)
- **Checkpoint 1 (Preserved):** `0fd45694b2a2d06c6813d9d698de15e6e9fc03d5` *(historical: Probe 1 blocked on missing toolchain, `10/15` offline, `1/5` live, invalid `0.0` ROC-AUC)*
- **Checkpoint 2 (Parent, Preserved):** `edf7f6f0ad1e0802d278bfa073eca8444f3120d1` *(historical: toolchain installed, `25/25` offline, `5/5` live, Probe 3 56-call matrix, Probe 5A 28-row depth/adj/session/drop/ext-poll, `torch==2.15.0`)*
- **Checkpoint 3 (This Final Targeted Pass):** One new local commit on top of `edf7f6f` (`test(data): finalize Phase 0 readiness gates and empirical verification`). No push/merge/rebase/squash/PR.

---

## 3. Both Repository Commit Hashes & Upstream Versions

| Repository | Location | Branch | Exact Commit SHA | Versions | State |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **QuantBacktester** | Repo root | `codex/tradingview-rs-migration` | `v3`: `5bd22a69...` · `0fd45694...` · `edf7f6f0...` | N/A | Only authorized Phase 0 verification files modified |
| **`tradingview-rs`** | External read-only (`/Users/jasonpham/tradingview-rs/tradingview-rs`) | `main` | `5794fe4a6f0cfc94383d588f59a389b2ab193389` | Core `0.5.0` · Python `0.4.7` | Clean, strictly unmodified |

---

## 4. Initial & Final Git State

- **Initial state:** Clean `codex/tradingview-rs-migration` @ `edf7f6f0ad1e0802d278bfa073eca8444f3120d1`; upstream clean on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`.
- **Final state:** One new local commit directly descending from `edf7f6f`; `v3` unchanged; upstream unchanged; zero credentials, raw CSVs, venvs, wheels, or DBs staged.

---

## 5. Complete File-Change Inventory (Final Targeted Pass)

| File | Action | Purpose |
| :--- | :---: | :--- |
| [`docs/tradingview-rs/approved_wheels.json`](approved_wheels.json) | Created (`C-10`) | Independent trusted build manifest for pinned `5794fe4a` macOS arm64 builds. |
| [`scripts/phase0_readiness.py`](../../scripts/phase0_readiness.py) | Created (`C-01`) | 6-category requirement-derived Phase 0 readiness evaluator. |
| [`tests/test_streaming_failure_paths.py`](../../tests/test_streaming_failure_paths.py) | Created (`C-06`) | 11 deterministic mock/failure-injection tests + Python 3.14 `_trampoline.py:L20` repro. |
| [`scripts/capture_legacy_baseline.py`](../../scripts/capture_legacy_baseline.py) | Updated (`C-13`) | Dynamic `inspect_source_provenance()`, modified-source refusal, `_dataset_profile(..., repo_root)`. |
| [`tests/test_legacy_regression_baselines.py`](../../tests/test_legacy_regression_baselines.py) | Updated (`C-13`) | Added source-provenance & modified-source refusal tests (`6/6` total). |
| [`tests/test_tv_contract.py`](../../tests/test_tv_contract.py) | Updated (`C-10`, `C-11`) | Strict `verify_installed_distribution_provenance()` + 7 provenance tests + 10 candidate-identity tests (`31/31`). |
| [`scripts/phase0_probes.py`](../../scripts/phase0_probes.py) | Updated (`C-04`–`C-08`, `C-11`) | `LIVE_TV_TESTS=1` entry-point gate, offline helpers, BTCUSD/cross-asset coverage, candidate round trips + FXCM, 2025 calendar reconstruction, SEC EDGAR corroboration, failure-safe streaming & callback-exception counters. |
| [`tests/test_live_tv_integration.py`](../../tests/test_live_tv_integration.py) | Updated (`C-06`, `C-11`) | Exact typed candidate-to-historical round trips & independent failure-safe teardown (`5/5`). |
| [`scripts/run_all_tests.py`](../../scripts/run_all_tests.py) | Updated (`C-01`–`C-04`) | `--source-mode {candidate,frozen-v3}`, safe pending overlay, 7-dataset SHA-256 enforcement, `zero_test_files`, missing-harness fail, `--evaluate-readiness`, incompatible flag checks. |
| [`tests/test_runner_safety.py`](../../tests/test_runner_safety.py) | Updated (`C-01`–`C-04`) | Expanded to `12/12` positive & negative safety/readiness tests. |
| [`docs/tradingview-rs/tradingview_rs_migration_plan.md`](tradingview_rs_migration_plan.md) | Updated (`C-12`) | Complete body/matrix/checklist synchronization (`0` stale contradictions). |
| [`docs/tradingview-rs/phase-0-evidence.json`](phase-0-evidence.json) | Updated | Schema v3 consolidated manifest preserving `0fd45694` + `edf7f6f` provenance tags (`newly_obtained_final_pass` vs `reused_validated_from_edf7f6f`). |
| [`docs/tradingview-rs/phase-0-verification-report.md`](phase-0-verification-report.md) | Updated | This 26-section report with `F-01..F-08` and `C-01..C-14`. |

---

## 6. Original & Migration Dependency Environments

Reused unchanged from `edf7f6f`: `.venv/` untouched (`CPython 3.14.7`, `pandas 3.0.3`, `torch 2.15.0`, `include-system-site-packages=true`); `.venv-tv-migration/` clean (`CPython 3.14.7`, `pandas 3.0.3`, `torch 2.15.0` pinned down from `2.16.0`, `tradingview-rs 0.4.7`, `pyarrow 26.0.1`, `exchange-calendars 4.13.4`, `playwright 1.66.1`, `maturin 1.16.0`, `httpx 0.29.0`, `websockets 17.4`, `python-dotenv 1.2.4`, `include-system-site-packages=false`, zero `polars`). Full 75-package `pip freeze` retained in [phase-0-evidence.json](phase-0-evidence.json).

---

## 7. Exact Toolchain Installation & Binding Build Procedures

Reused unchanged from `edf7f6f` (`cmake 4.5.1`, `rustup 1.29.4`, `rustc 1.100.1`, `cargo 1.100.1`, Apple `clang 21.0.0`, `perl 5.34.1`, `maturin 1.16.0`, `MACOSX_DEPLOYMENT_TARGET=11.0`, **no** `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`). No unnecessary rebuilds performed.

---

## 8. Wheel Provenance, Installation Source & SHA-256

Independent manifest: [approved_wheels.json](approved_wheels.json). Installed `.venv-tv-migration` wheel (`c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec`, `6,791,885` B) and native extension (`tradingview/_tradingview.abi3.so`, `541622e1721ab1cdbea9eb3b975d72fd67a003ffb3003d377f4b7073ce3f4de7`, `17,294,704` B) verified against BOTH PEP 376 `RECORD` and `approved_wheels.json` (`VERIFIED — OFFLINE RUNTIME`). Clean remote Git pip install wheel (`a6737c5d...`, `direct_url.json` commit `5794fe4a`) reused validated from `edf7f6f`. Linux/macOS-x86_64/Windows builds remain **`NOT TESTED`**.

---

## 9. Frozen `v3` vs. Migration Candidate Regression Inventory (Probe 6 / `C-02`)

Executed in isolated disposable temp workspaces with SHA-256-verified copies of all 7 untracked CSVs (zero symlinks/hardlinks, zero real `runs.db*` access; `disposable_runs_db_created=True`, `cleaned_up=True` on all 4 runs):

| Source Mode | Resolved Commit | Pending Overlay | WS-A Unit (`136`) | WS-B Unit (`136`) | 4-Tier E2E (`89`) | Harnesses (`m1/m2/m3/m4/stress2`) |
| :--- | :--- | :---: | :--- | :--- | :---: | :--- |
| **`frozen-v3`** | `5bd22a699ab1e949c88b849160f8eb82bbf6f612` | No | `135/136` (`1` pre-existing `data/SPY.csv` shadow) | **`136/136` (`0` err)** | **`89/89` pass** | `pass / fail(SyntaxError) / fail(GRU 0.8483) / pass / pass` |
| **`candidate`** | `edf7f6f0...` + safe pending Phase 0 files | Yes (DB/CSV/`.env` excluded) | `135/136` (`1` pre-existing `data/SPY.csv` shadow) | **`136/136` (`0` err)** | **`89/89` pass** | `pass / fail(SyntaxError) / fail(GRU 0.8483) / pass / pass` |

**Result:** **Zero new regressions** introduced on migration candidate relative to frozen `v3`.

---

## 10. Updated Phase 0 Verification Results & 6-Category Readiness Gate

| Command (exact interpreter, mode, expected result) | Result | Scope / Verdict | Evidence Origin |
| :--- | :--- | :--- | :--- |
| `.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0` | exit `0` · **`60/60` pass**, `0` fail/err/skip (`tv_contract=31`, `baseline=6`, `runner=12`, `streaming_fail=11`) | `offline_contracts_only: PASS` | **`newly_obtained_final_pass`** |
| `LIVE_TV_TESTS=1 .venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --include-live --strict-phase0` | exit `0` · offline **`60/60`**, live **`5/5`**, `0` skip | `offline_and_live_smoke_only: PASS` | **`newly_obtained_final_pass`** |
| `.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0 --evaluate-readiness --evidence docs/tradingview-rs/phase-0-evidence.json` | exit `0` · **`19/19` checks passed** | **`full_phase0_readiness: PASS`** | **`newly_obtained_final_pass`** |
| `.venv/bin/python scripts/verify_legacy_baseline.py` | exit `0` · **`313/313`, `0` mismatches** | Baseline A (orig env) | **`newly_obtained_final_pass`** |
| `.venv-tv-migration/bin/python scripts/verify_legacy_baseline.py` | exit `0` · **`313/313`, `0` mismatches** | Baseline A (mig env) | **`newly_obtained_final_pass`** |

---

## 11. Standalone Harness Outcomes With Full Failure Evidence

Identical across frozen `v3` and migration candidate (WS-A & WS-B): `challenge_m1_harness.py` (`0`, pass), `challenge_m2_harness.py` (`1`, pre-existing `SyntaxError` line 3/383), `challenge_m3_harness.py` (`1`, pre-existing `18/19`, `GRU ROC-AUC 0.8482743164500225 < 0.85`), `challenge_m4_harness.py` (`0`, `24/24` pass), `stress_test_challenger2.py` (`0`, `27/27` pass). Full tracebacks archived in [phase-0-evidence.json](phase-0-evidence.json).

---

## 12. Dataset Identities, Checksums, Discovery & Overlap Comparison

Unchanged and re-verified byte-for-byte via 7-dataset SHA-256 enforcement in `scripts/run_all_tests.py`: `LEGACY:SPY_5Y` (`b064ed66...`, `1,254` rows `2021-09-02..2026-09-01`), `data/SPY.csv` (`2adb569c...`, `1,325` rows `2021-09-02..2026-12-11`), `AAPL` (`10944d1f...`), `AMZN` (`dd0587e1...`), `NVDA` (`4038960e...`), `GOOGL` (`f9db90a6...`), `TSLA` (`1f92ea3c...`). `engine.py:202-218` discovery allows `data/SPY.csv` to shadow `LEGACY:SPY_5Y` when present.

---

## 13. Verified Numerical Baselines, Source Provenance & Reproducibility

- **Corrected LR ROC-AUC (`F-03` preserved unchanged):** 4F `raw=0.8564545047064097`, `smooth=0.8443523083818916`; 14F `raw=0.8759524876736889`, `smooth=0.8676602420439266`; `profit_factor_status` distinguishes `np.inf` from `NaN`/`0.0`.
- **Source Provenance Guard (`C-13`):** `capture_legacy_baseline.py` verifies all 7 production files byte-for-byte against `5bd22a69` (`frozen_v3_equivalent`), refuses `--write` on modified source without `--allow-modified-source` (exit `2`), and never hardcodes `5bd22a69` onto modified code.
- **Exact Reproduction Commands (after provisioning the 7 untracked CSVs):**
  - `.venv/bin/python scripts/verify_legacy_baseline.py` *(orig `.venv`, expects `PASS 313 checks, 0 mismatches`)*
  - `.venv-tv-migration/bin/python scripts/verify_legacy_baseline.py` *(mig `.venv`, expects `PASS 313 checks, 0 mismatches`)*
  - `.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --source-mode frozen-v3 --workspace-mode both` *(immutable `5bd22a69`)*
  - `.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --source-mode candidate --workspace-mode both` *(current migration candidate)*
  - `.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0 --evaluate-readiness --evidence docs/tradingview-rs/phase-0-evidence.json` *(full readiness gate, expects `PASS 19/19`)*
  - `LIVE_TV_TESTS=1 .venv-tv-migration/bin/python scripts/phase0_probes.py --probes coverage,roundtrip,calendar2025,sec,streaming --json-out /tmp/probes.json` *(opt-in live probes)*

---

## 14. Primary TradingView Baseline B Capture & Freezing Procedure

Carried unchanged into Phases 2, 4, and 7: fetch `AMEX:SPY` (`1D`, `Dividends`, `Regular`, `drop_incomplete_last_bar=True`) using migrated `tv_provider.py`/`tv_cache.py`, validate OHLCV + expected-session `CoverageReport` + `SymbolInfo`, freeze immutable Parquet snapshot + `tests/fixtures/tv_baseline_b_manifest.json` (`purged_v2`), never auto-regenerate during normal tests, and classify diffs across provider/adjustment/feature/split/regression categories.

---

## 15. Complete Results of All Six Empirical Probes (With Provenance Origin)

| Probe | Category | Provenance Origin | Status | Summary |
| :--- | :--- | :--- | :---: | :--- |
| **Probe 6** | Isolated regression (`frozen-v3` & `candidate`) | **`newly_obtained_final_pass`** | **`VERIFIED — OFFLINE RUNTIME`** *(pre-existing `m2`/`m3`/WS-A)* | Both `frozen-v3` (`5bd22a69`) and `candidate` identical: WS-B **`136/136`**, WS-A `135/136`, E2E **`89/89`**. |
| **Probe 1** | Build, remote pin & wheel manifest | **`reused_validated_from_edf7f6f`** + **`C-10` newly enforced** | **`VERIFIED — OFFLINE RUNTIME` + `LIVE`** | Local wheel (`c37a2187...`) & remote Git install (`a6737c5d...`, `5794fe4a`), PEP 376 `RECORD` + `approved_wheels.json`. |
| **Probe 2** | Offline contracts, provenance, streaming failure injection | **`newly_obtained_final_pass`** | **`VERIFIED — OFFLINE RUNTIME` + `MOCK`** (`60/60`) | 6 unhashable enums, strict mock validator, 7 provenance tests, 10 identity tests, 11 streaming failure-injection tests, `_trampoline.py:L20` repro. |
| **Probe 3** | Fundamentals (`56` calls) + SEC EDGAR corroboration | Matrix: **`reused_validated_from_edf7f6f`** · SEC: **`newly_obtained_final_pass`** | **`VERIFIED — LIVE + PRIMARY SOURCE`** | `44/56` ok + `12` verified `TTM` registry errors; **`34` AAPL/JPM points corroborated within `0.5%`** against SEC XBRL (`AAPL` `-2..-4d` offset, `JPM` gross vs net rev). |
| **Probe 4** | Economic calendar + 2025 reconstruction | **`newly_obtained_final_pass`** | **`VERIFIED — LIVE`** | Single 1Y `695` (`1,582` missed) vs 12 overlapping monthly windows **`2,277` unique** (`0` conflicts, `391/391` match, inclusive `from`/`to`, `32` CPI / `12` NFP / `8` FOMC `ECONOMICS:USINTR`). |
| **Probe 5A** | Historical matrix + BTCUSD/cross-asset coverage + candidate round trips | Matrix: **`reused_validated_from_edf7f6f`** · Coverage/RT: **`newly_obtained_final_pass`** | **`VERIFIED — LIVE`** | `28/28` depth rows (`ProData` ~2× `Data`); BTCUSD 34 launch-era gaps identical both servers (`0` since `2015-01-19`); `SPY` `1,498/1,498`; `FX` `22:00 UTC` Sun–Thu; `5/5` typed round trips; FXCM `prefix="FX"` ok / `source_id="FXCM"` fail. |
| **Probe 5B** | Live WS streaming + callback-exception counters | **`newly_obtained_final_pass`** | **`VERIFIED — LIVE`** | `48` quotes (`24` dups, `14` `<=0`), `111` bars, `cb_invocations=18`, `first_exc_fired=True`, `17` post-exc, `0` leaked tasks, live `_trampoline.py:L20` `TypeError` captured. |

---

## 16. Corrected Binding Contract & Mock-Validation Matrix

Unchanged verified PyO3 `0.4.7` runtime contracts + new strict provenance validator (`verify_installed_distribution_provenance`) & candidate-identity validators (`extract_candidate_identity`, `select_exact_candidate` with `expected_type`, `verify_historical_response_identity`). All 6 enums remain empirically unhashable (`TypeError`); `31/31` tests pass in [test_tv_contract.py](../../tests/test_tv_contract.py).

---

## 17. Historical Coverage, Gap Investigation (`C-05`), Adjustments, Sessions & Candidate Identity (`C-11`)

- **`COINBASE:BTCUSD` `1D` 34-day gap (`VERIFIED — LIVE`):** Both `ProData` and `Data` returned `4,369` bars (`2014-12-01..2026-12-20`, `4,403` inclusive UTC dates, `is_complete=True`, `end_of_history`), missing the **exact same `34` dates** (`only_prodata_missing=[]`, `only_data_missing=[]`), ALL clustered in Coinbase's launch period (`2014`: `22`, `2015`: `12`; ranges `2014-12-05`, `12-07`, `12-09`, `12-11`, `12-13..17`, **`12-19..2015-01-07` (20d)**, `01-09..12`, `01-18`). Narrow recovery fetches recovered **`0/20`** and **`0/1`**. **Zero missing dates from `2015-01-19` through `2026-12-20`!**
- **Cross-asset coverage (`VERIFIED — LIVE`):**
  - `AMEX:SPY` `1D` (`XNYS`, `2021-01-04..2026-12-18`): **`1,498 / 1,498` (`0` missing, `677` authorized closures)**.
  - `AMEX:SPY` `1h` (`2025-11-24..2025-12-05`): normal days `7`, Thanksgiving `2025-11-27 = 0`, Black Friday `2025-11-28 = 4`.
  - `COINBASE:BTCUSD` `1h` (recent 168 bars): `1` missing UTC hour (`2026-12-19T17:00:00Z`).
  - `FX_IDC:EURUSD` `1D` (`2024–2025`): bars stamped `22:00 UTC` **Sun–Thu** (`Mon:105, Tue:105, Wed:105, Thu:104, Sun:104`). Naive UTC shows `105` missing/`104` unexpected; FX session-date `+2h` shows **`522/523` weekdays (`0` unexpected; only `2024-01-01` boundary excluded)**.
- **Candidate-to-historical round trips (`C-11`, `VERIFIED — LIVE`):**
  - `SPY` (rank `0`) -> `AMEX:SPY` (`display_exch="Cboe One"`, `delay=0`, `5` bars); `AAPL` (rank `0`) -> `NASDAQ:AAPL` (`Cboe One`); `BTCUSD` (**rank `2`**, `type="spot"`, rank `0` was misleading `BITSTAMP:BTCUSD`) -> `COINBASE:BTCUSD` (`Coinbase`); `BTCUSDT` (rank `0`, `type="spot"`) -> `BINANCE:BTCUSDT` (`Binance`); `EURUSD` (rank `0`) -> `FX_IDC:EURUSD` (`ICE`).
  - **FXCM test:** `prefix="FX"` -> **`ok` (`3` bars, `FX:EURUSD`, `exchange="FXCM"`)**; `source_id="FXCM"` -> **`SymbolNotFoundError`**.
- **28-row depth, adjustments, 4 sessions, `drop_incomplete_last_bar`, extended-hours polling (`0.274s` partial support only):** Reused validated from `edf7f6f` (`phase-0-evidence.json`).

---

## 18. Fundamental Verification & SEC EDGAR Primary-Source Corroboration (`C-08`, `C-09`)

- **56-call matrix (`reused_validated_from_edf7f6f`):** `44/56` ok (`8` sparse quarterly-like points `2024-12-31..2026-09-30` on both `n_bars=2000` and `5000`; `index` shifted `+3,000`, `0` value mismatches; **observed depth under anonymous config, NOT proved universal hard cap**); `12` failed (`return_on_equity`, `total_debt`, `total_equity` unsupported on `TTM` -> use `FQ`). Percentage-point metrics (`net_margin`, `return_on_equity`) are **NOT clipped to `[0, 100]`** (AAPL ROE `136.52%–171.42%`).
- **SEC EDGAR XBRL Corroboration (`newly_obtained_final_pass`, `34` points within `0.5%`):**
  - `NASDAQ:AAPL` (`CIK0000320193`): `Q1 FY2025`..`Q3 FY2026` revenue & EPS & `FY2025/FY2026` equity match SEC **to the dollar**; TV stamps **calendar quarter-end timestamps (`-2` to `-4` day offset)** vs Apple's actual 52/53-week fiscal Saturday (`2024-12-28`, `2025-03-29`, `2025-06-28`, `2025-09-27`, `2025-12-27`, `2026-03-28`, `2026-06-27`, `2026-09-26`). Filing lag: **`34–38` days** post-period-end (Q4 standalone revenue/EPS absent in standalone 10-Q/10-K XBRL query).
  - `NYSE:JPM` (`CIK0000019617`): `total_equity` (`FY2024`–`Q3 FY2026`) & `EPS` (`Q1 2025`–`Q3 2026`) match with **`0`-day offset** and **`31–45`-day filing lag** (`FY2024` filed `2025-02-14`, `45d`; `FY2025` filed `2026-02-13`, `44d`). `total_revenue` (`$67.45B–$82.55B`) differs from net-revenue SEC tags because TradingView reports bank **gross revenue**.
- **Fold-specific eligibility policy:** Codified in plan §9.6 (training-fold-only eligibility, never train-median imputing all-NaN columns, `full_quant -> macro` fallback + manifest persistence).

---

## 19. Economic Calendar 2025 Reconstruction & Limitations (`C-07`)

- **Reconstructed 2025 (`VERIFIED — LIVE`):** `12` adaptive overlapping monthly UTC windows (`1d` overlap, `0` errors, `0` saturated): **`2,277` unique events** across **all 12 months** (`140..211`/mo; `0` empty IDs; `53` overlap dup hits with **`0` field conflicts**), recovering **`1,582` events** missing from single-call `1y_2025` (`695`, stopped `2025-04-17`).
- **Endpoint & stability checks:** Exact-second `2025-01-15T13:30:00Z` -> `[T,T]=10`, `[T-1,T-1]=0`, `[T+1,T+1]=0`, `[T,T+1]=10`, `[T-1,T]=10` (**strictly inclusive `from`/`to`**). Shifted half-month `2025-05-15..2025-07-15`: **`391` vs `391`, `only_in_shifted=0`, `only_in_monthly=0`, `exact_match=True`**.
- **Key 2025 series:** `32` CPI (`Core Inflation Rate MoM` / `Inflation Rate YoY`), `12` Non-Farm Payrolls (`2025-01-10..2025-12-16`), `8` FOMC decisions (`title="Interest Rate"`, `indicator="FOMC Decision Fed Funds Tgt Rate"`, `ticker="ECONOMICS:USINTR"`, confirming DST shift `19:00Z` EST vs `18:00Z` EDT and rate cuts `4.5 -> 4.25 -> 4.0 -> 3.75`).
- **Limitations:** Does NOT prove absolute completeness vs every government release ever published or unrevised first-release vintages.

---

## 20. Live Streaming, Failure-Injection Matrix & Teardown (`C-06`)

- **Deterministic Failure Injection (`VERIFIED — DETERMINISTIC MOCK / FAILURE INJECTION`, `tests/test_streaming_failure_paths.py`, `11/11` pass):** Verified all 11 paths (bar setup raise/timeout/cancel, qstop raise/timeout, bstop raise/timeout, iterator raise, active cancel, callback-exception counters + direct Python 3.14 `callback_trampoline` `TypeError` repro, exception before 2nd `create_task`) with independent `try/except BaseException` teardown and `0` leaked tasks.
- **Live 12s `BINANCE:BTCUSDT` (`VERIFIED — LIVE`):** `48` quotes (`24` dups = **50% double-dispatch**, `14` zero/negative prices, `10` bid/ask, non-monotonic ts, no `lp_time` flag), `111` bars (`100` distinct), independent teardown `quote_sub=0.002s`, `bar_sub=0.0s`, `0` post-stop callbacks, `0` leaked tasks.
- **Live callback-exception probe (`VERIFIED — LIVE`):** `cb_invocations=18`, `first_exc_fired=True`, `cb_exceptions_raised=1`, `cb_subsequent_invocations_after_exc=17`, `iter_items_after_exc=18`, `subsequent_delivery_observed=True`, `stop_ok=True`, `leaked_python_tasks=0` — live `_trampoline.py:L20` `TypeError` traceback observed in stderr!
- **Extended-hours polling:** Single Sunday-night fetch (`0.274s`) provides **partial empirical support only**; active-session extended-hours paper trading remains gated in Phases 5–7.

---

## 21. Confirmed Upstream Limitations & Unresolved Behavior

Unchanged list + newly confirmed findings: (1) `BTCUSD` `1D` 34 permanent launch-era gaps; (2) `FX_IDC` `1D` `22:00 UTC` Sun–Thu session-open stamping; (3) FXCM `prefix="FX"` vs `source_id="FXCM"`; (4) crypto `spot`/`futures` dual search hits; (5) AAPL `-2..-4d` calendar quarter-end ts offset & JPM gross bank revenue; (6) Python 3.14 `sys.UnraisableHookArgs is None` triggering `_trampoline.py:L20` `TypeError`. Untested items remain explicitly listed in §1 Category F.

---

## 22. Updated Risk Register

`R0` closed; `R1` closed on macOS arm64 (`approved_wheels.json` enforced); `R2` active (SEC EDGAR + fold-specific eligibility); `R7`/`R15` active (callback wrapping + failure-safe teardown verified); `R8` active (monthly overlapping reconstruction empirically verified on 2025); `R14` mitigated (`torch==2.15.0`); `R16` pre-existing `m2`/`m3`/WS-A tracked for Phase 7.

---

## 23. Updated Audit Findings & Original-Scope Traceability Matrices

All `A-01..A-32`, `F-01..F-08`, `P0-04..P0-06`, **`C-01..C-14`**, and Matrix B are fully synchronized in [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md) with `0` stale contradictions.

---

## 24. Remaining Conditions & Phase-Specific Impact

1. Keep `torch==2.15.0` pinned (Phases 1–7).
2. Phase 1 `tv_symbols.py`: filter/disambiguate `type` (`spot`/`futures`), prefer `prefix` over `source_id`, validate returned `SymbolInfo.id` against candidate identity, persist feed display exchange separately.
3. Phase 1/3 `market_calendar.py` & `CoverageReport`: keep pagination completion separate from expected-session coverage; handle `FX_IDC` `22:00 UTC` Sun–Thu session-open date alignment.
4. Phase 4 `macro_features.py`: use adaptive overlapping monthly / `<= 60`-day UTC chunking with `event.id` dedup & conflict logging.
5. Phase 4 `fundamental_features.py`: use `FQ` for ROE/debt/equity, unclipped `/ 100.0` `%` scaling, training-fold-only eligibility & `full_quant -> macro` fallback (never imputing all-NaN columns), disclose calendar quarter-end ts offset & gross-vs-net revenue.
6. Phase 5 `live_manager.py`: wrap all callbacks in `try/except Exception` (`_trampoline.py:L20`), independent teardown, quote dedup/`<=0`/receipt-ts/ambiguous-quote guards, active-session extended-hours verification, `>1,024`-event drain & `5,000`-event sustained load.
7. Phase 7: Linux/Windows CI wheels, 16-scenario Playwright suite, pre-existing `m2`/`m3`/WS-A `SPY.csv` cleanup, `yfinance` removal.

---

## 25. Protection Verification (Original Data, DB, Env, `v3`, Checkpoints & Upstream Source)

All **11 protected files** verified byte-for-byte identical pre-Phase-0 vs post-final-pass in [phase-0-evidence.json](phase-0-evidence.json) (`protected_files_all_identical: true`): `SPY_5_years` (`b064ed66...`), `data/SPY.csv` (`2adb569c...`), `data/{AAPL,AMZN,NVDA,GOOGL,TSLA}.csv`, `data/runs.db*`, `.venv/pyvenv.cfg`. `v3` unchanged at `5bd22a69...`; checkpoints `0fd45694` and `edf7f6f` untouched; upstream `tradingview-rs` clean at `5794fe4a...`.

---

## 26. Exact Proposed Phase 1 Scope & Approval Gate (Not Implemented)

**STOP — awaiting your independent audit and explicit Phase 1 authorization.** Proposed Phase 1 scope (unchanged):
1. `.env.example` + expanded `.gitignore` rules (`data/{snapshots,ohlcv,fundamentals,calendar,locks,paper_models}/`, `data/symbol_cache.json`, `.env`).
2. `Trading Strategies Backtesting System/market_calendar.py` (daily calendars: `XNYS`/`XNAS`, `CRYPTO_24_7`, `FX_24_5` incl. `22:00 UTC` Sun–Thu session-open alignment).
3. `Trading Strategies Backtesting System/tv_symbols.py` (`hl=0`, `type` disambiguation, `prefix`-preferred resolution, returned `SymbolInfo.id` validation, separate feed-display metadata, loop-safe `httpx`).
4. `Trading Strategies Backtesting System/tv_provider.py` (cancellation-safe `ConnectionBudget`, `TokenBucket`, cookie->token refresh, auth-preserving `ProData -> Data`, crypto `Unadjusted` fallback, single outer retry).
5. `Trading Strategies Backtesting System/tv_cache.py` (`fcntl.flock`, write-once `data/snapshots/`, logical-key-verified `.meta.json` v3, 50k->15k protection, separate pagination vs expected-session `CoverageReport`, safe `snapshot_refs` GC).
6. `tests/test_tv_provider_and_cache.py` (offline suite using strict contract mock validators).
