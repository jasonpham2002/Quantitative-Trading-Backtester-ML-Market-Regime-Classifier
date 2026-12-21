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
