# Phase 1A Verification Record — Readiness Validation & Provenance Prerequisites

> **Date:** 2026-12-21 UTC  
> **Branch:** `codex/tradingview-rs-migration` (parent checkpoint: `ed33788a2bd38ca9dd885ffb09e13d4a6b0b3fdc`, frozen `v3`: `5bd22a699ab1e949c88b849160f8eb82bbf6f612`)  
> **Gate Status:** **`PASS` (18/18 mandatory Phase 1A prerequisites satisfied — authorized to proceed automatically to Phase 1B)**

## 1. Prerequisite Matrix (`A-01`–`A-12`)

| ID | Requirement | Files Changed | Verification & Outcomes | Status |
| :--- | :--- | :--- | :--- | :--- |
| **`A-01`** | Reject non-object JSON roots (`null`, `[]`, numbers, bools, strings, `{}`) & unsupported `schema_version` | `scripts/phase0_readiness.py`, `tests/test_runner_safety.py` | Negative tests reject all 8 bad roots + `1, 2, 99, True, "", "3"` schema versions without skipping validation. | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-02`** | Enforce exact unique experiment identities (56 fundamentals, 28 depth rows, 5 round trips + FXCM, streaming teardown & callback recovery) & restore full-matrix CLI | `scripts/phase0_readiness.py`, `scripts/phase0_probes.py`, `tests/test_runner_safety.py` | Rejects duplicate 56/28 rows, anonymous `{"status":"ok"}` rows, wrong canonical IDs, zero bars, unacknowledged TTM contract changes, missing stops, and zero post-exception callbacks. Restored `run_probe_3_fundamentals_56` & `run_probe_5a_ws_historical_28` under `--probes full_matrix`/`all`. | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-03`** | Enforce `ALLOWED_PROVENANCE_STAGES` and exact commit/checkpoint pins | `scripts/phase0_readiness.py`, `tests/test_runner_safety.py` | Rejects `invented_stage`, missing provenance, wrong version/commit/checkpoint pins. | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-04`** | Require all 5 mandatory categories; distinguish reused live smoke as `historical_evidence_revalidated` | `scripts/phase0_readiness.py`, `tests/test_runner_safety.py` | Missing/un-evaluated category fails verdict; `require_live_smoke=False` emits `historical_evidence_revalidated` (never freshly `passed`). | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-05`** | Preserve exact candidate source fingerprint, `git_tree_sha`, modified/added/deleted/renamed files, and excluded paths | `scripts/run_all_tests.py`, `tests/test_runner_safety.py` | Candidate checkpoint recorded `git_tree_sha=36cf77a8...`, 5 modified file SHA-256s, and `candidate_snapshot_fingerprint=5efb5ecf...`. Rejects missing fingerprints. | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-06`** | Full WS-A/B + E2E + 5-harness regression delta separating known pre-existing failures from new regressions | `scripts/run_all_tests.py`, `scripts/phase0_readiness.py` | Both `frozen-v3` (`5bd22a69`) and `candidate` (`ed33788a` + 1A overlay) reported `has_new_regression: false`, exact 5 known signatures (`WS-A SPY.csv shadow`, `m2 SyntaxError`, `m3 GRU ROC-AUC < 0.85`). | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-07`** | Compute expected sessions independently on empty responses with explicit bounds | `scripts/phase0_probes.py`, `tests/test_runner_safety.py` | Empty `XNYS` `2025-11-24..28` reports `4` expected / `4` missing; Thanksgiving-only reports `0` expected / `closure_only_window=True`; unknown bounds reports `None`. | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-08`** | Compute consecutive missing runs over the ordered expected-session index | `scripts/phase0_probes.py`, `tests/test_runner_safety.py` | Fri+Mon missing = `2` consecutive on `XNYS`, two `1`-session runs on `CRYPTO_24_7`; Wed+Fri across Thanksgiving = `2` on `XNYS`. | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-09`** | DST-aware `America/New_York` `17:00 ET` FX daily session boundary (remove fixed `+2h` hack) | `scripts/phase0_probes.py`, `tests/test_runner_safety.py`, `docs/tradingview-rs/tradingview_rs_migration_plan.md` | Tested winter EST `22:00Z`, summer EDT `21:00Z` & `22:00Z`, spring-forward & fall-back Sundays. | **`IMPLEMENTED AND VERIFIED — OFFLINE`** |
| **`A-10`** | Downgrade unsupported JPM "gross bank revenue" claim to `unresolved_revenue_definition` | `scripts/phase0_probes.py`, `docs/tradingview-rs/tradingview_rs_migration_plan.md` | Q4 2024 JPM supplement (`\$47.566B + \$19.418B = \$66.984B`) vs TV `\$67.453B` (`\$469M` unexplained gap) documented; impacts Phase 4 `fund_rev_yoy` eligibility. | **`IMPLEMENTED AND VERIFIED — LIVE`** |
| **`A-11`** | Vintage-independent SEC filing selection (period-end + earliest filing date, independent of value proximity) | `scripts/phase0_probes.py`, `tests/test_runner_safety.py` | Unit test proves original `10-Q` selected even when `10-Q/A` matches value more closely. Live rerun: `34/48` corroborated against BOTH original & latest filings (`AAPL` rev `6/8`, EPS `6/8`, equity `8/8`; `JPM` rev `0/8` `unresolved_revenue_definition`, EPS `6/8`, equity `8/8`; restatements tracked separately). | **`IMPLEMENTED AND VERIFIED — LIVE`** |
| **`A-12`** | Preserve all prior verified Phase 0 achievements, Baseline A (`313/313`), and 11 protected files | `docs/tradingview-rs/phase-0-evidence.json` (untouched), `docs/tradingview-rs/phase-0-verification-report.md` (untouched) | Baseline A `313/313` (`0` mismatches) in both `.venv` and `.venv-tv-migration`; `11/11` protected files identical; `tradingview-rs` clean at `5794fe4a`. | **`HISTORICAL EVIDENCE REVALIDATED`** |

## 2. Phase 1A Verification Evidence
- **Offline strict suite:** `scripts/run_all_tests.py --phase0-only --strict-phase0` -> exit `0`, **`62/62` passed**, `0` failed/errors/skipped (`test_tv_contract.py`, `test_legacy_regression_baselines.py`, `test_runner_safety.py`, `test_streaming_failure_paths.py`).
- **Vintage-independent SEC probe (`LIVE_TV_TESTS=1`):** `scripts/phase0_probes.py --probes sec` -> exit `0`, `orig=34/48`, `latest=34/48`, `NYSE:JPM total_revenue` = `0/8` (`unresolved_revenue_definition`).
- **Isolated `frozen-v3` (`5bd22a69`) vs `candidate` (`ed33788a` + 1A overlay):**
  - `WS-A`: `135/136` (known `data/SPY.csv` shadow only), `e2e_4tier` passed, `m1`/`m4`/`stress2` passed, `m2` (`SyntaxError`) & `m3` (`GRU ROC-AUC < 0.85`).
  - `WS-B`: `136/136` passed, `e2e_4tier` passed, `m1`/`m4`/`stress2` passed, `m2`/`m3` expected failures.
  - Both `regression_delta.has_new_regression` = `false`; all 4 temp workspaces created disposable DBs and cleaned up (`cleaned_up=True`).
- **Baseline A:** `313/313` checks, `0` mismatches in both `.venv` and `.venv-tv-migration`.
- **Protected files (post-1A):** `11/11` identical (`0` mismatches).
- **Zero Phase 1B production files created prior to commit.**

## 3. Remaining Limitations (Non-Blocking for Phase 1B)
- Pre-existing historical `docs/tradingview-rs/phase-0-evidence.json` is intentionally preserved untouched (predates Phase 1A `candidate_snapshot_fingerprint` & harness-output fields); Phase 1B produces fresh `docs/tradingview-rs/phase-1-evidence.json`.
- Pre-existing `WS-A`, `challenge_m2_harness.py`, and `challenge_m3_harness.py` failures remain preserved and tracked for Phase 7 cleanup.
- Actual production calendar, symbol resolver, provider, and cache modules are implemented in Phase 1B next.

## 4. Phase 1 Hardening Addendum (`H-01`, `H-02`, `H-03` — 2026-12-22 UTC)

An independent audit of checkpoint `d50bce8f` (which followed Phase 1A commit `1c2db8f6`) identified three residual verification gaps affecting `H-01`, `H-02`, and `H-03`. The original historical Phase 1A sections above are preserved unaltered; the subsequent hardening pass closed those gaps as follows:

- **`H-01` (Reproducible 8-category readiness gate):** Phase 1A validated Phase 0 readiness (`evaluate_full_readiness`) but did not yet compose a single reproducible command evaluating preserved Phase 0 evidence alongside Phase 1 live/offline/regression evidence. Commit `6257853` and `e2683ee` added `evaluate_phase1_readiness` and `scripts/run_all_tests.py --evaluate-phase1-readiness`, running Phase 0 (`64/64`) and Phase 1 (`31/31`) deterministic suites fresh and verifying all 8 mandatory categories (`frozen_v3_regression`, `candidate_regression`, `phase0_offline_contracts`, `phase1_offline_contracts`, `live_integration_smoke`, `phase0_empirical_matrix_revalidated`, `phase1_live_and_baseline_verification`, `protected_files_and_provenance`). The default runner also no longer conditionally omits missing Phase 1 test files.
- **`H-02` (Independent candidate fingerprinting & exact M2/M3 signatures):** Commit `6257853` and `4d71c4c` added independent recomputation of `candidate_snapshot_fingerprint` and non-circular `execution_source_fingerprint` (excluding only the 4 self-referential report/evidence/plan docs), live Git commit/tree/ancestry checks using `git status --porcelain=v1 -z` (fixing a leading-space `.strip()` bug found during gate verification), and exact historical signature matchers `match_known_m2_signature` (`line 383`, `SyntaxError: invalid decimal literal`, `threshold=0.0`) and `match_known_m3_signature` (`Ran >= 19 tests`, `FAILED (failures=1)`, `test_16_spy_benchmark_metrics_thresholds`, `GRU ROC-AUC 0.8483 < 0.85`).
- **`H-03` (Empirical probe outcome integrity & malformed JSON guards):** Commit `6257853` replaced count-only completion checks in `scripts/phase0_probes.py` with `evaluate_fundamentals_56_results` (reproduced failure-first against `d50bce8f`, where 56 errors previously returned `passed`) and added strict nested type guards across `scripts/phase0_readiness.py` so malformed objects, arrays, booleans, or non-list `acknowledged_contract_changes` fail safely with diagnostics instead of raising `TypeError`/`AttributeError`.

See [phase-1-verification-report.md](phase-1-verification-report.md) and [phase-1-evidence.json](phase-1-evidence.json) for full post-hardening verification results.


## 5. Final Targeted Phase 1 Correction Addendum (2026-12-22 UTC)

An independent audit of `910a8db2` found nine remaining defects (`F-01`–`F-09`). Sections 1–4 above are preserved unaltered. The final correction pass (`C-01`–`C-06`, commits `9a91e73`, `6ce425a`, `f37d42d`, `01c0e67`, `6727ac4`, `327377e`) affected the Phase 1A requirements as follows:

- **`A-01`–`A-04` (evidence validation):** strengthened by `C-01`. The gate now fails closed on missing/malformed Baseline A, live, protected-file, wheel, depth-matrix, regression and preflight evidence. Malformed nested values (list- or dict-valued `pagination_stop`, symbol, interval, server) return a structured failure instead of raising `TypeError`.
- **`A-05` (candidate fingerprint):** strengthened by `C-01.5`. The live working tree is always reconstructed; `has_pending_modifications=True` no longer suppresses that check. A separate `live_verified_production_fingerprint` binds live evidence to the tested production modules.
- **`A-06` (regression delta):** E2E `SUMMARY` (`89/89`) is now parsed and reconciled, and the M3 failure signature requires the exact AUC `0.8482743164500225`.
- **`A-07`–`A-12`:** unchanged and still satisfied.

Final results on execution candidate `327377ec3dc1664a59ddddc28b7bf8b37e94d884`: Phase 0 offline `65/65`, Phase 1 offline `41/41`, Baseline A `313/313` in both venvs, frozen-vs-candidate `has_new_regression=false`, live `7/7 OK` (on production-identical `6727ac42`), `11/11` protected files unchanged, and `--evaluate-phase1-readiness` **`PASS (27/27 checks)`**. See [phase-1-verification-report.md](phase-1-verification-report.md) (Final Correction Matrix) and [phase-1-evidence.json](phase-1-evidence.json).


## 6. Final Targeted Phase 1 Corrections Addendum (`R-01`–`R-05`, 2026-12-22 UTC)

An independent audit of `2073c0d8` identified four remaining implementation/verification gaps (`R-01`–`R-04`) and one full-scale fixture discrepancy (`R-05`). Sections 1–5 above are preserved unaltered. Commits `97c335d` → `d145226` → `96fcbdf` → `4ea7424` → `a0853e9` → `d818bf0` resolved all five:

- **`R-01` (test identity collection & fresh-live readiness):** `_UNIT_LOADER_SNIPPET` now captures fully qualified `TestCase.id()`s *before* `runner.run(suite)` and records executed/outcome IDs via `_TrackingTextTestResult`; `e2e_4tier` captures all `89` IDs via `--list` + verbose stdout; Path B (`LIVE_TV_TESTS=1 --evaluate-phase1-readiness --include-live`) passes `27/27` with `live_integration_smoke="passed"` (`7/7` live IDs captured directly by the common runner).
- **`R-02` (fail-closed evidence & identity reconciliation):** `_reconcile_unit_summary`, `_evaluate_regression_block`, `frozen_vs_candidate_parity`, and `classify_regression_delta` validate every nested field type before dict/set operations and enforce exact identity parity (`136` unit + `89` E2E IDs). All `18/18` negative mutations fail cleanly with zero uncaught exceptions.
- **`R-03`–`R-05`:** fail-closed GC registry & pointer/relationship validation, runtime `InstrumentIdentity` validation, immediate post-acquisition batch lease ownership (`_prepare_batch_wave` inside `try/finally`), and the combined full-scale `50,000 → 15,000 → 15,010 → 50,005 (REJECT) → 50,010 (clean v4)` fixture (`2.401s`).

See [phase-1-verification-report.md](phase-1-verification-report.md) (`R-01`–`R-05` Final Targeted Corrections Matrix) and [phase-1-evidence.json](phase-1-evidence.json).
