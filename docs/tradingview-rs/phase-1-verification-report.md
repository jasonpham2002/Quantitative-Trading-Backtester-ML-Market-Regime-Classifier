# Phase 1 Verification Report — Hardened `tradingview-rs` Data Foundation

> **Date:** 2026-12-22 UTC  
> **Branch:** `codex/tradingview-rs-migration`  
> **Frozen `v3` base:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612`  
> **Upstream pin (read-only):** `tradingview-rs==0.4.7` (Rust core `0.5.0`) @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`  
> **Final tested execution candidate:** `ab4a38c44931b8d9bad3c56a4109234b6504d8e3` (tree `7d7d585457bc9af13a02813941d99d2b9e154cfa`; `R-02A` at `fddd3e2`, `R-03A` at `ab4a38c`; fresh structured live capture & Path B fresh-live readiness directly on `ab4a38c44931b8d9bad3c56a4109234b6504d8e3`)  
> **Execution source fingerprint:** `c003a447afd1b51ad063a2f63cc023ded0025ccba8873bb999c1f0bf36c9e289` (`124` files)  
> **Live-verified production fingerprint:** `2c4c9ce8ac88ceef1eef3c7e10a036e3128210d162f663efc2ae8a9262394e26` (`5` files)  
> **Candidate snapshot fingerprint:** `9bfb293b1ac24b7eb7463851e3886b4e2cb3b4364375f70ee88344744f804ea5`  
> **Final Recommendation:** **`GO FOR INDEPENDENT PHASE 2 READINESS REVIEW`**  
> **Phase 2 started:** `false` (stopped strictly before Phase 2 consumer migration)

Evidence artifacts: [phase-1-evidence.json](phase-1-evidence.json) · [phase-1a-verification-record.md](phase-1a-verification-record.md) · [phase-0-evidence.json](phase-0-evidence.json) · [approved_wheels.json](approved_wheels.json) · [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md)

---

## 1. Executive summary and readiness recommendation

**Recommendation: `GO FOR INDEPENDENT PHASE 2 READINESS REVIEW`.**

### Final Residual Phase 1 Targeted Corrections (`ba0ba465..ab4a38c`, `R-02A` & `R-03A`)

The independent audit of `ba0ba46589eac2aad6613034ee1d1f4f7a724e64` confirmed all major Phase 1 requirements and identified exactly two residual findings: **`R-02A`** (outcome and per-file test identity reconciliation) and **`R-03A`** (trailing-newline SHA-256 acceptance enabling destructive GC). Both were reproduced failure-first against clean `git archive ba0ba465` (`2/2` reproduced, including actual destructive deletion of a referenced historical `v1` Parquet blob and manifest in a disposable temp cache), corrected in two focused commits (`fddd3e2` and `ab4a38c`), and verified across offline suites, dual Baseline A, isolated `frozen-v3` vs `candidate` regressions, fresh bounded live capture & `7/7` runner live suite, **both** unified readiness gates (Path B fresh-live and Path A historical-evidence), and `11/11` unchanged protected files.

- **Path B Fresh-live unified readiness (`LIVE_TV_TESTS=1 --evaluate-phase1-readiness --include-live`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="passed"` (`7/7` mandatory IDs, `51.838s`).
- **Path A Historical-evidence unified readiness (`--evaluate-phase1-readiness`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="historical_evidence_revalidated"`.
- **Phase 0 offline (`ab4a38c`):** `68/68` passed, `0` failed/errors/skipped, full outcome & per-file identity reconciliation.
- **Phase 1 offline (`ab4a38c`):** `47/47` passed, `0` failed/errors/skipped, full outcome & per-file identity reconciliation.
- **Dual Baseline A:** `.venv` `313/313` and `.venv-tv-migration` `313/313`, `0` mismatches.
- **Frozen `v3` (`5bd22a69`) vs Candidate (`ab4a38c`):** WS-A `135/136` (exact known SPY shadow ID), WS-B `136/136`, E2E `89/89` each, M1/M4/stress2 pass, exact M2/M3 known failures, `has_new_regression=false`, `cleaned_up=true`.

### Preserved summary of the previous Phase 1 targeted corrections (`2073c0d8..d818bf07`, `R-01`–`R-05`)

The independent audit of `2073c0d83c3b4e344d484417aec82d22ef640f7a` identified four remaining technical gaps (`R-01`–`R-04`) and one full-scale fixture discrepancy (`R-05`). All five defects were reproduced failure-first against clean `git archive 2073c0d8` (`5/5` reproduced), fixed in six focused local commits (`97c335d` → `d145226` → `96fcbdf` → `4ea7424` → `a0853e9` → `d818bf0`), and verified across offline suites, dual Baseline A, isolated `frozen-v3` vs `candidate` regressions with full test IDs, fresh structured live capture, **both** unified readiness gates (Path B fresh-live and Path A historical-evidence), and `11/11` unchanged protected files.

- **Path B Fresh-live unified readiness (`LIVE_TV_TESTS=1 --evaluate-phase1-readiness --include-live`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="passed"` (`newly_obtained_final_pass`, `7/7` live IDs captured directly by the common runner).
- **Path A Historical-evidence unified readiness (`--evaluate-phase1-readiness`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="historical_evidence_revalidated"`.
- **Phase 0 offline:** `67/67` passed, `0` failed/errors/skipped, `67` unique discovered/executed `TestCase.id()`s.
- **Phase 1 offline:** `45/45` passed, `0` failed/errors/skipped, `45` unique discovered/executed `TestCase.id()`s.
- **Dual Baseline A:** `.venv` `313/313` and `.venv-tv-migration` `313/313`, `0` mismatches, exact 4 ROC-AUCs.
- **Frozen `v3` (`5bd22a69`) vs Candidate (`d818bf07`):** exact `136` unit IDs + `89` E2E IDs matched across both WS-A (`135/136`, known `TestCase.id()` SPY shadow failure) and WS-B (`136/136`), exact M2/M3 signatures, `has_new_regression=false`, `cleaned_up=true`.
- **R-05 Combined Full-Scale Fixture:** `50,000 → 15,000 → 15,010 → 50,005 (REJECT) → 50,010 (clean v4)` in one continuous lifecycle (`2.401s`).

### Preserved summary of the previous correction pass (`910a8db2..327377ec`, historical)

The independent audit of `910a8db284f7615ad2333ef89d27503e5aad3ca8` found nine remaining defects (`F-01`–`F-09`). All nine were reproduced failure-first against a clean `git archive 910a8db2` (`2026-12-22T01:41:37Z`, 9/9 reproduced), corrected at the source in six focused commits, and verified by deterministic regression tests, fresh regression runs, and bounded live verification. See the **Final Correction Matrix** at the end of this report.

- **Readiness gate:** `scripts/run_all_tests.py --evaluate-phase1-readiness` → **`PASS (27/27 checks)`**, exit `0`, `0` blocking failures. The gate now fails closed on missing/malformed Baseline A, live, protected-file, wheel, depth-matrix, regression and preflight evidence (`C-01`).
- **Phase 0 offline contracts:** `65/65` passed, `0` failed/errors/skipped, exit `0`.
- **Phase 1 offline contracts:** `41/41` passed (`test_tv_provider_and_cache.py` `16` + `test_phase1_hardening.py` `25`), `0` failed/errors/skipped, exit `0`.
- **Baseline A dual-venv:** `.venv` `313/313` and `.venv-tv-migration` `313/313`, `0` mismatches, exact ROC-AUCs `0.8564545047064097` / `0.8443523083818916` / `0.8759524876736889` / `0.8676602420439266`.
- **Frozen `v3` vs candidate `327377ec`:** both workspaces WS-A `135/136` (known `data/SPY.csv` shadow), WS-B `136/136`, E2E `89/89`, M1/M4/stress2 pass, exact known M2/M3 signatures (M3 GRU AUC `0.8482743164500225`), `has_new_regression=false`, `cleaned_up=true`.
- **Bounded live verification (`LIVE_TV_TESTS=1`, `6727ac42`):** `7/7 OK` in `46.871s`, `0` skipped; SPY 5Y `1252` rows `PROCEED`, 4 representative assets `PROCEED`, winter/summer FX weeks including Friday-only windows, exact replay everywhere.
- **Protected files:** `11/11` identical to the frozen Phase 0 inventory (`0` mismatches). `v3`, upstream `tradingview-rs`, `.venv/`, and all consumers untouched. Phase 2 not started.

### Preserved summary of the previous hardening pass (`d50bce8f..4d71c4c`, historical)

This targeted Phase 1 completion and hardening pass resolved every finding (`H-01` through `H-14`) from the independent `NO-GO FOR PHASE 2` audit of checkpoint `d50bce8f1b43726daec1138384a016217363353d`. During live verification, the expanded tests also caught and resolved **two genuine cache edge-case bugs** (`e0e717b` and `1539b05`) and **one readiness status-parser bug** (`4d71c4c`).

Key final verified outcomes:
- **Reproducible 8-category readiness gate:** `scripts/run_all_tests.py --evaluate-phase1-readiness` exits **`0`** with **`PASS (26/26 checks)`** on committed candidate `4d71c4c` (`0` blocking failures, `0` skips).
- **Phase 0 offline contracts (`4` files):** `64/64` passed, `0` skipped, `exit=0` (`IMPLEMENTED AND VERIFIED — OFFLINE`).
- **Phase 1 offline contracts (`2` files, incl. `tests/test_phase1_hardening.py`):** `31/31` passed, `0` skipped, `exit=0` (`IMPLEMENTED AND VERIFIED — OFFLINE` + `VERIFIED — DETERMINISTIC FAILURE INJECTION`).
- **Baseline A dual-venv verification:** `313/313` checks, `0` mismatches in both `.venv` and `.venv-tv-migration`; all four exact ROC-AUC values match (`0.8564545047064097`, `0.8443523083818916`, `0.8759524876736889`, `0.8676602420439266`).
- **Isolated `frozen-v3` vs `candidate` regression:** `has_new_regression: false`; WS-B `136/136`, WS-A `135/136` (exact known `data/SPY.csv` shadow failure), E2E 4-tier passed, M1/M4/stress2 passed, exact known M2 (`SyntaxError` line 383) and M3 (`GRU ROC-AUC 0.8483 < 0.85`) signatures matched, all disposable workspaces cleaned up.
- **Bounded live verification (`LIVE_TV_TESTS=1` on `1539b05`):** `tests/test_live_tv_integration.py` **`7/7` OK (`48.878s`, `0` skipped)**; structured SPY 5Y (19 steps incl. 4/4 cross-identity replay rejections, `1252` rows, `PROCEED`), all 4 representative assets (`NASDAQ:AAPL`, `COINBASE:BTCUSD`, `BINANCE:BTCUSDT`, `FX_IDC:EURUSD` — all `PROCEED`, cache-hit `0` extra requests, exact replay match), and completed FX weeks (`winter_2025_01` & `summer_2025_07` — both `passed`, `PROCEED`, exact session mapping).
- **Protected files & boundaries:** `11/11` protected files identical (`0` mismatches); `.venv/` untouched; upstream `tradingview-rs` clean on `main` @ `5794fe4a`; `v3` untouched at `5bd22a69`; zero existing consumer files modified.

---

## 2. Original branch, migration branch and checkpoint ancestry

| Ref / Checkpoint | Full SHA | Role |
| :--- | :--- | :--- |
| `v3` (frozen base) | `5bd22a699ab1e949c88b849160f8eb82bbf6f612` | Untouched original repository state |
| Phase 0 checkpoint 1 | `0fd45694b2a2d06c6813d9d698de15e6e9fc03d5` | Initial Phase 0 checkpoint |
| Phase 0 checkpoint 2 | `edf7f6f0ad1e0802d278bfa073eca8444f3120d1` | Targeted Phase 0 completion checkpoint |
| Phase 0 final checkpoint | `ed33788a2bd38ca9dd885ffb09e13d4a6b0b3fdc` | Final accepted Phase 0 checkpoint |
| Phase 1A checkpoint | `1c2db8f62f333315f6a55fcc09438e8940c99122` | Readiness & provenance prerequisites |
| Phase 1B initial commits | `8d1b69d` → `5ee503f` → `f7c5ae8` → `e712bc6` → `d50bce8f` | Initial Phase 1B foundation (audit starting HEAD: `d50bce8f1b43726daec1138384a016217363353d`) |
| Hardening pass commits | `6257853` → `7ae7d02` → `a24c875` → `1672741` → `e2683ee` → `4897292` → `e0e717b` → `1539b05` → `4d71c4c` | Targeted Phase 1 hardening (`H-01`–`H-14`) |
| Hardening docs commit | `910a8db284f7615ad2333ef89d27503e5aad3ca8` | Previous hardening evidence (audit starting HEAD for final pass) |
| Final correction commits | `9a91e73` → `6ce425a` → `f37d42d` → `01c0e67` → `6727ac4` → `327377e` | Final targeted Phase 1 corrections (`C-01`–`C-06`); execution candidate `327377ec3dc1664a59ddddc28b7bf8b37e94d884` |
| Previous final correction docs | `2073c0d83c3b4e344d484417aec82d22ef640f7a` | Previous Phase 1 verification documentation (audit starting HEAD for `R-01`–`R-05`) |
| `R-01`–`R-05` targeted commits | `97c335d` → `d145226` → `96fcbdf` → `4ea7424` → `a0853e9` → `d818bf0` | Previous targeted Phase 1 corrections; execution candidate `d818bf07a06c423a37e691faeb811948b67c9fe4` |
| Previous `R-01`–`R-05` docs | `ba0ba46589eac2aad6613034ee1d1f4f7a724e64` | Audit starting HEAD for `R-02A` & `R-03A` |
| `R-02A` & `R-03A` commits | `fddd3e2` → `ab4a38c` | Final residual Phase 1 corrections; execution candidate `ab4a38c44931b8d9bad3c56a4109234b6504d8e3` |
| Upstream `tradingview-rs` | `5794fe4a6f0cfc94383d588f59a389b2ab193389` | Read-only upstream checkout on `main` |

All prior Phase 0 and Phase 1 commits were preserved unmodified (no amend, rebase, squash, reset, push, merge, or PR).

### Phase 2A — D-01 Evidence Metadata Reconciliation

During Phase 2A, stale metadata fields in [phase-1-evidence.json](phase-1-evidence.json) left over from documentation commit `475bcd418829fc0af2f728c5c7669e786b8cec12` were reconciled to match the independently verified execution candidate `ab4a38c44931b8d9bad3c56a4109234b6504d8e3` (tree `7d7d585457bc9af13a02813941d99d2b9e154cfa`):

- Top-level `generated_at_utc`: `2026-12-22T04:46:54.601460+00:00` → `2026-12-22T05:28:40.614504+00:00` (with `d01_reconciled_at_utc` recorded separately; original historical capture timestamps preserved).
- `evidence_metadata.candidate_execution_commit`, `evidence_metadata.live_verification_commit`, `phase_1b_live_integration.live_verification_commit`, and `evidence_metadata.production_modules_last_commit` → `ab4a38c44931b8d9bad3c56a4109234b6504d8e3` (verified that `ab4a38c` modified `tv_cache.py` and `tests/test_phase1_hardening.py`).
- `evidence_metadata.evidence_origin_note` rewritten to reflect exact verified execution counts: **Phase 0 offline `68/68`**, **Phase 1 offline `47/47`**, **fresh live integration `7/7`**, **dual Baseline A `313/313`**, and **dual Phase 1 readiness `27/27`**. (Note: the Phase 2 prompt summary inadvertently transposed the Phase 0/Phase 1 labels as "Phase 1 68/68, Phase 0 47/47"; actual verified evidence files record Phase 0 = `68/68` and Phase 1 = `47/47`.)
- Zero executable files modified in the D-01 commit; all fingerprints (`9bfb293b…`, `c003a447…` / 124 files, `2c4c9ce8…` / 5 files) and `11/11` protected files verified unchanged.

---

## 3. Initial and final Git states

- **Starting state (final correction pass):** Branch `codex/tradingview-rs-migration` @ `910a8db284f7615ad2333ef89d27503e5aad3ca8`, clean working tree. (The previous hardening pass started @ `d50bce8f1b43726daec1138384a016217363353d`.)
- **Starting state (hardening pass, historical):** Branch `codex/tradingview-rs-migration` @ `d50bce8f1b43726daec1138384a016217363353d`; `v3` @ `5bd22a699ab1e949c88b849160f8eb82bbf6f612`; upstream `tradingview-rs` clean on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`.
- **Final execution state:** Branch `codex/tradingview-rs-migration` @ `327377ec3dc1664a59ddddc28b7bf8b37e94d884` (plus a separate docs-only commit touching exclusively the 4 self-referential documentation/evidence files, leaving `execution_source_fingerprint` identical).
- **Upstream repository:** Unmodified, clean on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`.
- **Original `v3` branch:** Unmodified @ `5bd22a699ab1e949c88b849160f8eb82bbf6f612`.
- **Zero unauthorized modifications:** No consumer files (`pipeline.py`, `backtester.py`, `strategy.py`, `Market_Regime_Prediction/*`, `web/*`, `scripts/fetch_data.py`, `TradingNotebook.ipynb`), datasets, SQLite files, `.venv/`, or `docs/tradingview-rs/phase-0-*` files were touched.

---

## 4. Complete file-change inventory

**Final correction pass (`910a8db2..327377ec`, 8 files, `+2670/-515`):** `Trading Strategies Backtesting System/tv_cache.py`, `Trading Strategies Backtesting System/tv_provider.py`, `scripts/phase0_readiness.py`, `scripts/phase0_probes.py`, `scripts/run_all_tests.py`, `tests/test_runner_safety.py`, `tests/test_phase1_hardening.py`, `tests/test_live_tv_integration.py`; followed by one docs-only commit for the 4 self-referential docs. `market_calendar.py` and `tv_symbols.py` were not modified in the final pass.

Cumulative files modified/added across the hardening pass (`d50bce8f..4d71c4c`) and final correction pass, with current line counts at `327377ec`:
- Production modules (authorized Phase 1 foundation):
  - `Trading Strategies Backtesting System/market_calendar.py` (`551` lines)
  - `Trading Strategies Backtesting System/tv_symbols.py` (`762` lines)
  - `Trading Strategies Backtesting System/tv_provider.py` (`1705` lines)
  - `Trading Strategies Backtesting System/tv_cache.py` (`3362` lines)
- Verification infrastructure & tests:
  - `scripts/phase0_probes.py`
  - `scripts/phase0_readiness.py` (`2240` lines)
  - `scripts/run_all_tests.py` (`1246` lines)
  - `tests/test_runner_safety.py`
  - `tests/test_tv_provider_and_cache.py`
  - `tests/test_phase1_hardening.py` (new, `2139` lines)
  - `tests/test_live_tv_integration.py`
- Documentation & machine-readable evidence (self-referential doc set excluded from `execution_source_fingerprint`):
  - `docs/tradingview-rs/phase-1-evidence.json`
  - `docs/tradingview-rs/phase-1-verification-report.md`
  - `docs/tradingview-rs/phase-1a-verification-record.md`
  - `docs/tradingview-rs/tradingview_rs_migration_plan.md`

Cumulative `v3..HEAD` contains exclusively the 28 authorized Phase 0/1 new modules, verification scripts/tests, `.env.example`, `.gitignore`, `requirements-migration-phase0.txt`, and `docs/tradingview-rs/*` files.

---

## 5. Environment and binding provenance

| Component | Verified Value | Status |
| :--- | :--- | :--- |
| Migration venv | `.venv-tv-migration/` (`include-system-site-packages=false`) | `VERIFIED — SOURCE` |
| Python | `3.14.7` (macOS arm64, Clang 21.0.0) | `VERIFIED — SOURCE` |
| `tradingview-rs` | `0.4.7` (Rust core `0.5.0`, pinned upstream `5794fe4a`) | `VERIFIED — SOURCE` |
| Approved wheel | `tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl` | `VERIFIED — SOURCE` |
| Wheel SHA-256 | `c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec` | `VERIFIED — SOURCE` |
| `pandas` / `numpy` / `torch` | `3.0.3` / `2.5.5` / `2.15.0` | `VERIFIED — SOURCE` |
| `pyarrow` / `exchange-calendars` | `26.0.1` / `4.13.4` | `VERIFIED — SOURCE` |
| `httpx` / `python-dotenv` | `0.29.0` / `1.2.4` | `VERIFIED — SOURCE` |
| `maturin` / `playwright` | `1.16.0` / `1.66.1` | `VERIFIED — SOURCE` |
| `polars` | **Not installed** (`polars_installed: false`) | `VERIFIED — SOURCE` |
| Original `.venv/` | Untouched (verified via `.venv/pyvenv.cfg` SHA-256 & Baseline A `313/313`) | `VERIFIED — SOURCE` |
| Platform coverage | **Verified:** macOS arm64 · **Untested:** Linux x86_64, Linux aarch64, Windows x86_64 | `NOT TESTED` (other OS) |

---

## 6. Phase 1A correction matrix (`A-01`–`A-12`, independently reassessed)

| ID | Requirement | Independent Reassessment & Evidence | Status |
| :--- | :--- | :--- | :--- |
| `A-01` | Reject non-object JSON roots & invalid `schema_version` | Re-tested in `test_readiness_rejects_non_dict_roots_schemas_duplicates_and_bad_provenance` & `test_evaluate_phase1_readiness_positive_and_negative` (`[]`, `null` roots). | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-02` | Exact unique experiment identities (56 fund, 28 depth, 5 RT + FXCM, streaming) | Re-hardened by `H-03`: `evaluate_fundamentals_56_results` rejects 56-error matrices; nested type guards reject malformed identity types. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-03` | Enforce `ALLOWED_PROVENANCE_STAGES` and exact commit/checkpoint pins | Enforced in both `evaluate_full_readiness` and `evaluate_phase1_readiness` against live repo ancestry. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-04` | Separate mandatory categories & mark reused live evidence honestly | `evaluate_phase1_readiness` evaluates all 8 categories; live/Phase-0/Phase-1A manifest entries are labeled `historical_evidence_revalidated` (never falsely fresh). | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-05` | Candidate source fingerprint & pending overlays | Strengthened by `H-02`: recomputed independently from Git tree + overlays, plus non-circular `execution_source_fingerprint` verified with `git status --porcelain=v1 -z`; `C-01.5` now reconstructs the live working tree unconditionally (`has_pending_modifications=True` never suppresses it). | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-06` | Full WS-A/B + E2E + 5-harness regression delta | Fresh `frozen-v3` (`5bd22a69`) vs `candidate` (`327377ec`) both confirm (E2E `89/89` summary now parsed and reconciled) `has_new_regression: false` with exact M2/M3/WS-A matchers. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-07` | Independent expected-session computation on empty responses | Verified in `tests/test_runner_safety.py` & `tests/test_tv_provider_and_cache.py` across `XNYS`/`CRYPTO_24_7`/`FX_24_5`. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-08` | Consecutive missing runs on ordered expected-session index | Verified across weekend/holiday spans in `market_calendar.py` & `evaluate_coverage`. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-09` | DST-aware `America/New_York` `17:00 ET` FX daily boundary | Verified offline (EST `22:00Z`, EDT `21:00Z`/`22:00Z`, DST switches) and live (winter `2025-01` & summer `2025-07` — TV emits `22:00:00Z` in both seasons). | `IMPLEMENTED AND VERIFIED — LIVE` |
| `A-10` | Downgrade JPM revenue claim to `unresolved_revenue_definition` | Preserved in [phase-1a-verification-record.md](phase-1a-verification-record.md) & `phase-1-evidence.json` (`0/8` JPM rev; deferred to Phase 4 eligibility policy). | `HISTORICAL EVIDENCE REVALIDATED` |
| `A-11` | Vintage-independent SEC filing selection | Revalidated from Phase 1A (`34/48` orig & latest corroborated; `AAPL` rev `6/8`, EPS `6/8`, equity `8/8`; `JPM` rev `0/8`, EPS `6/8`, equity `8/8`). | `HISTORICAL EVIDENCE REVALIDATED` |
| `A-12` | Preserve Phase 0 evidence, Baseline A (`313/313`), 11 protected files | `docs/tradingview-rs/phase-0-*` untouched; Baseline A freshly verified `313/313` in both venvs; `11/11` protected files identical. | `IMPLEMENTED AND VERIFIED — OFFLINE` |

---

## 7. Readiness evaluator and negative verification

`scripts/phase0_readiness.py` + `scripts/run_all_tests.py --evaluate-phase1-readiness` compose one reproducible 8-category gate (`27` checks on the final candidate):

| Category | Status on `327377ec` | Origin |
| :--- | :--- | :--- |
| `frozen_v3_regression` | `passed` | Freshly executed against `5bd22a69` |
| `candidate_regression` | `passed` | Freshly executed against `327377ec` (+ `frozen_vs_candidate_parity`) |
| `phase0_offline_contracts` | `passed` | Freshly executed (`65/65`, `0` skipped) |
| `phase1_offline_contracts` | `passed` | Freshly executed (`41/41`, `0` skipped) |
| `live_integration_smoke` | `historical_evidence_revalidated` | Live `7/7 OK` run on `6727ac42` (`live_verified_production_fingerprint` `4027a5bf…` recomputed identical at `327377ec`) |
| `phase0_empirical_matrix_revalidated` | `historical_evidence_revalidated` | Preserved `phase-0-evidence.json` + live Git ancestry |
| `phase1_live_and_baseline_verification` | `historical_evidence_revalidated` | SPY 5Y, 4 assets, FX weeks incl. Friday-only (`6727ac42`), SEC vintage (Phase 1A), Baseline A `313/313` (fresh on `327377ec`) |
| `protected_files_and_provenance` | `passed` | 4-way frozen 11-file inventory check (Phase 0 ↔ Phase 1 pre ↔ Phase 1 post ↔ disk) + structured `approved_wheels.json` match + mandatory preflight |

Negative tests in `tests/test_runner_safety.py` (`test_h01_h02_h03_hardening_negative_regressions` and `test_evaluate_phase1_readiness_positive_and_negative`) verify rejection of:
- Non-dict JSON roots (`[]`, `null`), malformed nested identity/session/depth/teardown types, non-list `acknowledged_contract_changes`.
- Tampered `candidate_snapshot_fingerprint`, `pending_file_hashes`, `execution_source_fingerprint`, and nonexistent Git commit SHAs.
- Tampered `roc_auc_values`, `spy_5y.cross_identity_replay_rejected = False`, missing `test_phase1_hardening.py` in `per_file_discovered`, and missing Phase 1 file in default runner.
- Non-matching M2 (`line 99`, extra `SyntaxError`) and M3 (`failures=2`, wrong test name, wrong AUC) failure signatures.
- **Bug caught & fixed during gate execution (`4d71c4c`):** `_git_output` stripped leading whitespace from `git status --porcelain`, turning `" M docs/..."` into `"ocs/..."` and falsely failing doc-exclusion checks. Replaced with `git status --porcelain=v1 -z` in both `scripts/phase0_readiness.py` and `tests/test_runner_safety.py`.

**Final correction pass (`C-01`) negative fixtures**, all in `test_evaluate_phase1_readiness_positive_and_negative` and `test_c01_5_doc_dirty_candidate_and_live_source_drift` (`tests/test_runner_safety.py`), each producing a structured `FAIL` verdict and nonzero exit without an uncaught exception:
- `C-01.1` Baseline A: entire `roc_auc_values` removed; any single AUC removed; `NaN`; `inf`; Boolean; wrong value; `checks != 313`; `mismatches != 0`; summary contradicting detailed evidence.
- `C-01.2` Live: only 6 of 7 mandatory tests; any skip/failure/error; count mismatch; missing FX boundary test; SPY cold/hit/refresh request counts wrong; missing cross-identity case; replay mismatch; tampered `live_verified_production_fingerprint`.
- `C-01.3` Protected files: missing, extra, substituted, duplicate/aliased, traversal (`../`), wrong size/hash, wrong metadata type, self-consistent replacement inventory; wheel accepted only via structured manifest fields (substring match in unrelated JSON rejected).
- `C-01.4` Depth-28: `monotonic=False`, inverted/empty UTC bounds, zero bars, duplicate/missing/unknown identities, list- or dict-valued `pagination_stop`/symbol/interval/server (no `TypeError`).
- `C-01.5` Source: uncommitted `tv_provider.py` drift with `has_pending_modifications=True`; doc-only dirt remains valid.
- `C-01.6` Regression: M3 AUC not exactly `0.8482743164500225`; missing E2E `SUMMARY`; E2E `< 89`; extra/unknown harness.
- `C-01.7` Missing `preflight` section.

---

## 8. Frozen versus candidate comparison

| Suite / Metric | Frozen `v3` (`5bd22a69`) | Candidate (`327377ec`) | Delta |
| :--- | :--- | :--- | :--- |
| WS-A unit/API (`136`) | `135/136` (known `data/SPY.csv` shadow) | `135/136` (same exact failure) | `0` new |
| WS-B unit/API (`136`) | `136/136` passed | `136/136` passed | `0` new |
| 4-tier E2E (WS-A & WS-B) | `89/89` each | `89/89` each | `0` new |
| `tests/challenge_m1_harness.py` | `passed` | `passed` | `0` new |
| `tests/challenge_m2_harness.py` | `failed` (`line 383`, `SyntaxError: invalid decimal literal`) | `failed` (exact match) | `0` new |
| `tests/challenge_m3_harness.py` | `failed` (`19 tests`, `failures=1`, `test_16`, `GRU ROC-AUC 0.8483 < 0.85`) | `failed` (exact match) | `0` new |
| `tests/challenge_m4_harness.py` | `passed` | `passed` | `0` new |
| `tests/stress_test_challenger2.py` | `passed` | `passed` | `0` new |
| `regression_delta.has_new_regression` | `false` | `false` | Clean |
| Disposable DB & cleanup | `disposable_runs_db_created=True`, `cleaned_up=True` | `disposable_runs_db_created=True`, `cleaned_up=True` | Clean |

---

## 9. Production architecture and internal interfaces

Four self-contained Phase 1 production modules (zero modifications to existing consumers):
1. `Trading Strategies Backtesting System/market_calendar.py` — Daily market calendars (`XNYS`, `XNAS`, `CRYPTO_24_7`, `FX_24_5`), DST-aware `17:00 ET` FX mapping, `date_range_to_utc_half_open_bounds`, `filter_df_by_session_dates`, naive datetime rejection, early closes & holidays, freshness grace checks.
2. `Trading Strategies Backtesting System/tv_symbols.py` — Canonical `EXCHANGE:SYMBOL` validation, curated mappings, crypto currency separation (`COINBASE:BTCUSD` vs `BINANCE:BTCUSDT`), cached `symbol_search/v3` (`hl=0`), strict offline `resolve_offline`, loop-safe `httpx.AsyncClient` binding, symlink checks & `_fsync_dir`.
3. `Trading Strategies Backtesting System/tv_provider.py` — Pinned `tradingview-rs==0.4.7` adapter, `Interval.ThreeHours` blacklist, crypto `Unadjusted` auto-fallback, `ConnectionBudget` (elastic `acquire_up_to`), process-wide shared `TokenBucket` acquired before slots, single-flight cookie refresh, unified cross-server retry budget (`0 <= max_outer_retries <= 1`), full `async_get_historical_batch` recovery & diagnostics, post-completion cancellation lease lifetime, honest session provenance, and full traceback/log secret redaction.
4. `Trading Strategies Backtesting System/tv_cache.py` — Immutable Parquet snapshots (`snapshots/ohlcv/<sha>.parquet`) + self-hashed replay manifests (`snapshots/manifests/<manifest_id>.json`), logical-key-verified pointers (`ohlcv/<slug>__<hash16>.meta.json` with non-shadowing `__cN` probing), centralized `_validate_candidate_publication`, corporate-action overlap & depth-loss protection, strict zero-network `cache_only=True`, deadlock-free 2-level cross-process GC locking (`_snapshots_gc.lock`), and strict `COMPATIBLE_CACHE_PROVIDER_REVISIONS`.

---

## 10. Daily market calendars

- `XNYS` & `XNAS`: Holiday closures (e.g., Thanksgiving), early closes, weekend exclusion, and `UNEXPECTED_SESSIONS` flagging for spurious weekend bars.
- `CRYPTO_24_7`: Continuous 365-day daily sessions anchored at `00:00Z`.
- `FX_24_5`: DST-aware `America/New_York` `17:00 ET` daily boundary (`date_range_to_utc_half_open_bounds` & `filter_df_by_session_dates`). Monday-only excludes Tuesday `22:00Z`; weekend-only returns `0` bars; start-only and end-only one-sided windows filter cleanly; naive datetimes and inverted date ranges raise loudly.
- **Empirical live finding (`1539b05`):** TradingView `FX_IDC:EURUSD` daily bars emit **`22:00:00Z` in both winter (`2025-01`) and summer (`2025-07`)** (all 5 bars per week), and our `17:00 ET` mapping maps both accurately to Monday–Friday logical session dates (`2025-01-06..10` and `2025-07-07..11`).
- **Two live bugs caught & fixed:**
  - `e0e717b`: Bounded tail and corporate-action revision refreshes to `tail_fetch_end_dt` (`end_date` when specified) so extending a cached Jan FX week to a Jul FX week no longer rejects 376 legitimate post-`end_date` bars as `UNEXPECTED_SESSIONS`.
  - `1539b05`: Resolved weekend/holiday `end_date` cache-hit checks symmetrically to the prior expected session (`exp_end_list[-1]`) so repeated Sunday-bounded `XNAS` and `FX_24_5` queries hit cache with `0` extra requests.

---

## 11. Symbol resolution and canonical identity

- Strict regex validation rejects path traversal, whitespace, and malformed identifiers.
- Bare-symbol curated resolution + cached `symbol_search/v3` (`hl=0`) with TTL, corruption quarantine, ambiguity rejection, and `prefix` vs `source_id` preservation.
- `SymbolResolver.resolve_offline` guarantees zero HTTP traffic for `cache_only=True` and immutable replay (`H-07`), raising `OfflineSymbolUnavailableError` when unmapped/uncached.
- Loop-safe `httpx.AsyncClient` binding verified across **two simultaneously alive distinct event loops**: Loop 1 uses the injected client; Loop 2 creates a fresh call-scoped client (`H-10`).

---

## 12. Historical provider and OHLCV normalization

- Enforces all Phase 1 daily invariants: strictly increasing unique UTC `DatetimeIndex`, finite float64 OHLC, `High >= max(Open, Close)`, `Low <= min(Open, Close)`, `Close > 0`, non-negative `Volume` preserving zero-volume bars (verified live on FX `volume=0.0`) and `NaN`s without forward-filling.
- Enforces `Interval.ThreeHours` blacklist while the upstream mapping bug remains.
- Default `adjustment="dividends"` with automatic `none` (`crypto_unadjusted`) fallback for crypto (`COINBASE:BTCUSD`, `BINANCE:BTCUSDT`).
- Tracks `dropped_rows_upstream`, `dropped_rows_local`, `duplicates_removed`, `is_complete_upstream`, `last_bar_complete_upstream`, `pagination_stop`, and `pages_fetched`.

---

## 13. Authentication, fallback and retry accounting

- Anonymous `DataServer.ProData` by default with auth-preserving `DataServer.Data` fallback and optional env-var authentication (`TV_AUTH_TOKEN` / `TV_COOKIES_JSON`).
- `ProviderConfig` enforces `0 <= max_outer_retries <= 1` (`max_outer_retries=2` raises `ValueError`).
- Unified cross-server retry budget: `prodata` `ConnectionError` → `data` fallback `ConnectionError` performs strictly **`2` total dispatches** (not `4`).
- **Final pass (`C-05.1`, `F-06`):** `async_get_historical_batch` now keeps one per-symbol budget across batch fallback and selective retry. Non-auth fallback + transient failure: strictly `per_symbol_dispatches==2`, `per_symbol_ordinary_retries==1`, `symbol_retries==0` (previously a 3rd `ind:NASDAQ:AAPL` dispatch). Combined auth + fallback: strictly `3` dispatches, `auth_refreshes==1`, `ordinary_retries==1`, `symbol_retries==0`. `max_outer_retries=0` performs no ordinary retry; selective retry runs with `_allow_auth_refresh=False`.
- Concurrent single-flight cookie renewal: two concurrent `async_get_historical` calls hitting `AuthenticationError` trigger strictly **`1` token refresh** (`refresh_calls == 1`) and both succeed.
- Batch recovery (`async_get_historical_batch`): fallback, single-flight auth renewal, conservative transient-only partial retry (`_classify_batch_failure_message`), **no refetching of succeeded symbols**, duplicate deduplication, and `unknown_returned` / `missing` diagnostics.
- **Honest upstream note:** Upstream `crates/tradingview/src/historical/batch.rs` (`retrieve_batch_with`) spawns `max_concurrency.clamp(1, symbol_count)` Tokio workers with a 30s per-symbol timeout and internally retries a symbol once on a fresh connection when a connection drops or fails to open; Python outer retry caps govern outer calls above that Rust layer.
- Full secret redaction (`redact_secrets` + `raise ... from None`) prevents raw secrets from leaking through `str(exc)`, `repr(exc)`, `traceback.format_exc()`, or `logging.exception()` (reproduced failure-first on `d50bce8f` via `__cause__`).

---

## 14. ConnectionBudget, TokenBucket and cancellation

- Elastic `acquire_up_to` / `async_acquire_up_to`: when a persistent stream holds `1` of `4` slots (`max_connections=4`), a 4-wide historical batch progresses immediately at width `<= 3` (reproduced starvation failure-first on `d50bce8f`).
- `max_connections=1` held by stream raises an explicit diagnostic `ProviderTimeoutError` mentioning `max_connections=1`.
- Process-wide shared `TokenBucket` (`get_process_token_bucket`) acquired **before** connection slots: two separate `TradingViewProvider` instances without manual limiter sharing throttle 5 concurrent requests at `rate=12/s, burst=2` in `>= 0.18s`.
- `_run_leased_coro` retains slot leases until the underlying coroutine actually terminates after cancellation (verified deterministically with delayed `CancelledError` cleanup returning `in_use_total` to `0`).
- **Final pass (`C-05.2`/`C-05.3`, `F-07`):** `_dispatch_leased(lease, coro_factory, timeout_sec)` wraps all three dispatch sites (`_refresh_token_from_cookies`, `async_get_historical`, `async_get_historical_batch`), so synchronous failures in `client_factory`, method lookup, or `ensure_future` release the lease (`in_use_total==0`; previously `1`). Wave leases are released in `try/finally`. Cancellation lifetime is verified with an `asyncio.Event`-gated fake coroutine, not timing sleeps.
- **Native boundary (`VERIFIED — SOURCE`):** pinned `pyo3-async-runtimes 0.29.0` (`src/generic.rs:618-685`) wraps Tokio futures in `Cancellable::new_with_cancel_rx`. Python-side cancellation resolves immediately and the Tokio future is dropped asynchronously, so Python cannot await native socket-drop completion. Slot accounting covers the Python awaitable lifetime; native drop timing is a documented limitation, not something a Python mock proves.

---

## 15. Cache identity and immutable storage

- Immutable Parquet blobs: `snapshots/ohlcv/<content_sha256>.parquet` (content-addressed deduplication).
- Immutable self-hashed manifests: `snapshots/manifests/<manifest_id>.json` binding `content_sha256` to logical identity (`canonical_symbol`, `interval`, `effective_adjustment`, `requested_session_type`, `dataset_version`, `instrument`, `fetched_at_utc`, session verification fields, pagination, coverage).
- Identical Parquet bytes published under two distinct logical keys replay independently by manifest without cross-contamination (`H-04`).
- Cross-symbol, cross-adjustment, cross-session, cross-interval, and cross-version replays all raise `SnapshotIdentityMismatchError`.
- **Final pass (`C-02`, `F-03`/`F-09`):** Manifest ownership is now enforced on **every** cache path (normal hits, tail/backfill bases, depth comparisons, replays) through `_load_verified_generation`, which validates the manifest's logical identity *before* reading or quarantining the Parquet blob. A pointer whose `active_snapshot_sha256` was swapped to another symbol's snapshot is rejected (`F-03` previously served AAPL bytes as `AMEX:SPY`), and the valid foreign snapshot is never quarantined. Parquet schema must match exactly (column count, names, order, Arrow types, zero nulls in required columns; `Volume` `NaN`/`0.0` preserved); an extra column (`F-09`) is rejected as `CacheCorruptionError`. Meta and manifest fields are type-checked before hashing/membership (`ALLOWED_REVISION_STATUSES`, `active_manifest_id` required, strict ISO-UTC parsing, `_validate_instrument_dict`).

---

## 16. Atomic publication, locking and corruption recovery

- Atomic write protocol: temp file → `fsync()` → `os.replace()` → `_fsync_dir()`.
- Writer crash simulated right after snapshot/manifest write and before `_write_meta_atomic` preserves the prior active meta pointer and snapshot intact.
- Two-level deadlock-free cross-process lock hierarchy:
  - Writers/readers: `Level 1 per-key LOCK_EX` → `Level 2 _snapshots_gc.lock LOCK_SH`.
  - `prune_unreferenced_snapshots`: `Level 2 _snapshots_gc.lock LOCK_EX` ONLY (never Level 1).
- GC protects both Parquet snapshots and manifests (including manifest-only pinning) and aborts safely on missing/failing reference registry, unreadable meta, or unreadable manifest.
- Verified with both a 3-thread barrier race (writer + aggressive `max_age_days=0` GC + replay reader) and a **4-process `spawn` multiprocessing stress test** (2 writers + 2 aggressive GCs, `0` errors, all snapshots & manifests survive and replay).
- Corruption/filesystem guards: strict `COMPATIBLE_CACHE_PROVIDER_REVISIONS` (rejects `tradingview-rs@99999999`), non-shadowing `__cN` collision probing (corrupt slot 0 does not hide slot 1), and symlink escape rejection inside `snapshots/ohlcv/`.
- **Final pass (`C-04`, `F-05`):** `prune_unreferenced_snapshots` fixed the `prevs[-0:]` bug (`kept_prevs = prevs[-keep_n:] if keep_n > 0 else []`; negative/Boolean `keep_latest_per_key` rejected). With `keep_latest_per_key=0, max_age_days=0`, the superseded v1 snapshot and both unreferenced manifests are actually deleted (previously `0` deleted). Pinning is a bidirectional fixed-point closure (manifest ↔ `content_sha256`), and dedup reuse refreshes `mtime` via `os.utime`. `_ensure_safe_dir` rejects a symlinked `cache_root` or any symlinked ancestor of `snapshots/`, `ohlcv/`, `manifests/`, `meta/`, `locks/`, `corrupt/`; GC returns `aborted_unsafe_cache_directory` and external sentinel files survive (previously deleted).
- `register_snapshot_reference` holds only Level 2 `_snapshots_gc.lock` (`LOCK_SH`) and refuses to register a missing snapshot. A 3-process `spawn` race (GC vs registrar, `fcntl.flock`-guarded JSON registry standing in for Phase 2 SQLite `snapshot_refs`) accepts exactly the two linearizable outcomes: registrar first → reference registered and snapshot intact; GC first → snapshot deleted and registrar raises `SnapshotNotFoundError` with no dangling reference.

---

## 17. Corporate-action refresh and depth protection

- Centralized `_validate_candidate_publication` gates cold misses, backfills, tail appends, and full refreshes; `allow_partial_history=True` never weakens durability.
- Rejected tail append or full refresh leaves prior valid active pointer untouched and returns an empty `DataFrame` with `snapshot_sha256=None` and `prior_unrevised_snapshot_sha256` pointing to the preserved snapshot (reproduced failure-first on `d50bce8f`).
- Exact overlap rule: `>= 50%` missing overlap triggers full refresh (`10/20` triggers, reproduced failure-first on `d50bce8f` where `10/20` returned `WITHIN_TOLERANCE`).
- Volume denominator: `max(|v_c|, |v_f|)` verified at `0.99%` (no trigger), `1.00%` (boundary with `+1e-12` IEEE-754 guard), and `1.01%` (triggers).
- Depth protection detects equal-row-count and greater-row-count earlier-history loss, interior loss, and trailing loss; `_is_consistent_depth_truncation` requires `pagination_stop in ("bar_limit", "max_pages", "no_more_data")` and zero interior/trailing losses.
- True synthetic **`50,000 → 15,000`** depth-truncation test verifies truncated state entry, rejection of pre-truncation requests, tail append persistence keeping truncated state intact, and full recovery clearing truncation state only when full span returns.
- **Final pass (`C-03`, `F-04`/`F-08`):** `_validate_candidate_publication` now checks **all** protected generations (`protected_dfs = [cached_df, trunc_df, …]`). The rapid-diagnosis 100-session fixture (`test_multi_generation_depth_truncation_tail_extension_and_bounded_force_refresh`: `100 → 30 trunc → 40 ext → 105 rejected → 110 recovered`) caught and guards the multi-generation tail-loss defect, and the **R-05 combined full-scale fixture** (`TestR05CombinedFullScaleDepthRecovery.test_combined_full_scale_50000_multi_generation_depth_recovery`) now verifies the exact continuous **`50,000 → 15,000 → 15,010 → 50,005 (REJECT) → 50,010 (clean v4)`** lifecycle (see the R-05 table at the end of this report). Bounded `force_refresh` returns the requested slice with `cache_status="bypass"`, `revision_status="bounded_refresh_not_cached"` and never shrinks the wider durable cache. Truncated provenance is built strictly from the served `eval_manifest` (previously reported the unrevised acquisition's `fetched_at_utc` and `pagination_stop`), with monotonic `truncated_dataset_version`.

---

## 18. CoverageReport thresholds and decision behavior

Deterministically verified in `tests/test_tv_provider_and_cache.py` and `tests/test_phase1_hardening.py`:
- Consecutive missing expected-session gaps: `0, 1, 2, 3, 4, 5, 6`.
- Missing ratios: immediately below `0.01`, exactly `0.01`, immediately above `0.01`, immediately below `0.05`, exactly `0.05`, immediately above `0.05`.
- Dropped-row counts: `0, 1, 2, 3, 4, 5, 6`.
- Dropped-row ratios: immediately below `0.005`, exactly `0.005`, immediately above `0.005`, immediately below `0.02`, exactly `0.02`, immediately above `0.02`.
- All `PaginationStop` values: `reached_from`, `reached_max_bars`, `end_of_history`, `max_pages`, `bar_limit`, `no_more_data`, `timeout`, `connection_closed`, and `None`.
- Precedence strictly enforced: `REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED` (`allow_partial_history=True` never bypasses `REJECT_HARD`).
- Stale open-ended (`end_date=None`) queries emit `END_COVERAGE_SHORTFALL` (`REJECT`, reproduced failure-first on `d50bce8f`); unknown calendars emit `UNKNOWN_CALENDAR_COVERAGE` (`WARN`); unexpected weekend bars on `XNYS` emit `UNEXPECTED_SESSIONS`.
- **Final pass (`C-06`):** `TestC06PaginationMatrixAndRecovery.test_all_9_pagination_stops_behavioral_outcome_matrix` verifies behavior (decision, issues, durable publication) for all 9 `PaginationStop` values × {complete, missing-lead, missing-trail, unknown-calendar} × `allow_partial_history ∈ {False, True}`, including rejection of durable publication for non-terminal stops. `test_recovery_after_controlled_gc_and_dispatch_failures` verifies clean recovery after synchronous factory failure and GC registry failure.

---

## 19. Acquisition provenance and historical replay

- Cache hits and manifest replays preserve original `fetched_at_utc`, `dataset_version`, `original_first_utc`, `original_last_utc`, and `original_row_count` strictly distinct from `accessed_at_utc`.
- **Session provenance (corrected in final pass, `C-03.4`/`F-08`):** for **every** session including `regular`, the provider records `sent_session_type=<requested>`, `effective_session_type=None`, `session_verification_status="unverified_upstream_request_only"`. The previous `regular` → `"verified_daily_regular_contract"` claim was an overclaim: pinned upstream `symbol_init()` sends `"session": s.to_string()` (`utils.rs:327-329`), and neither `SymbolInfo` (`chart/models.rs:343-420`) nor bar models (`models/bar.rs:100-122`) echo the server-applied session. Live SPY and all 4 assets confirm `effective_session_type=null`.
- `replay_snapshot` verified numerically identical (`pd.testing.assert_frame_equal(..., check_freq=False)`) both offline and live across SPY 5Y, 4 representative assets, and winter/summer FX subwindows.

---

## 20. Deterministic test inventory

| Suite / File | Tests | Passed | Skipped | Exit | Key Scope |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `phase0_offline_contracts` (`4` files) | `65` | `65` | `0` | `0` | `test_tv_contract.py`, `test_legacy_regression_baselines.py`, `test_runner_safety.py` (incl. `evaluate_phase1_readiness` pos/neg), `test_streaming_failure_paths.py` |
| `phase1_offline_contracts` (`2` files) | `41` | `41` | `0` | `0` | `test_tv_provider_and_cache.py` (`16` methods) + `test_phase1_hardening.py` (`25` methods covering `H-04`–`H-13` and `C-02`–`C-06`, incl. 4-process MP stress, crash-before-meta, FX extension & Sunday `end_date` regressions) |
| Baseline A (`.venv` & `.venv-tv-migration`) | `313` each | `313` each | `0` | `0` | Immutable legacy `LEGACY:SPY_5Y` regression + 4 exact ROC-AUC checks |
| Existing suites, WS-A (frozen & candidate) | `136` | `135` | `0` | `1` | Known `data/SPY.csv` shadow failure only |
| Existing suites, WS-B (frozen & candidate) | `136` | `136` | `0` | `0` | — |
| 4-tier E2E (each workspace, frozen & candidate) | `89` | `89` | `0` | `0` | `SUMMARY:` line parsed and reconciled |
| Live (`LIVE_TV_TESTS=1`, `6727ac42`) | `7` | `7` | `0` | `0` | All 7 mandatory names, `46.871s` |

**Final-pass failure-first evidence** (clean `git archive 910a8db2`, `2026-12-22T01:41:37Z`, stored under `failure_first_evidence.final_correction_pass_baseline_910a8db2`): `F-01` missing AUC / 6 live tests / substituted protected files / substring wheel / `monotonic=False` all passed, list `pagination_stop` raised `TypeError`; `F-02` uncommitted `tv_provider.py` tamper verified OK; `F-03` pointer SHA swap served AAPL bytes as `AMEX:SPY`; `F-04` recovery Day 1..105 accepted as `clean`, losing the Day 110 tail; `F-05` `keep=0, age=0` deleted `0`, symlinked dir GC deleted external sentinel; `F-06` 3 dispatches (`batch:prodata`, `batch:data`, `ind:NASDAQ:AAPL`); `F-07` `in_use=1` after sync failure; `F-08` truncated hit reported unrevised `fetched_at_utc`/`reached_from`, `regular` claimed `verified_daily_regular_contract`; `F-09` extra Parquet column accepted.

Failure-first evidence captured against clean `git archive d50bce8f` (saved inside [phase-1-evidence.json](phase-1-evidence.json) under `failure_first_evidence`): reproduced `H-03` (56 errors returning `passed`), `H-04` (SPY→AAPL cross-symbol replay), `H-05` (`10/20` `WITHIN_TOLERANCE` + rejected tail overwriting active SHA), `H-06` (FX Monday returning Tuesday `22:00Z` + stale no-end `PROCEED`), `H-07` (`cache_only=True` triggering HTTP search), `H-10` (stream starving 4-wide batch), and `H-11` (raw secret leaking via `__cause__` traceback).

---

## 21. Live integration results

**Final pass live run:** `LIVE_TV_TESTS=1` (anonymous, pinned `tradingview-rs==0.4.7`, disposable temp cache roots only) on `6727ac42`, whose production modules and live test file are byte-identical to `327377ec` (`live_verified_production_fingerprint=4027a5bf…`):
- `tests/test_live_tv_integration.py`: **`Ran 7 tests in 46.871s — OK`** (`0` failures/errors/skips): `test_live_fx_completed_week_boundaries`, `test_live_phase1_spy_5y_and_representative_assets`, `test_probe_3_fundamentals_all_7_ids_aapl_and_jpm`, `test_probe_4_economic_calendar_us_non_empty_1y`, `test_probe_5a_historical_tiers_adjustments_sessions_and_polling`, `test_probe_5b_subscribe_quotes_and_bars_with_companion_iterators`, `test_symbol_search_v3_hl0_clean_vs_hl1_markup`.
- **`AMEX:SPY` 5Y (`2021-12-23..2026-12-20`):** `1252` rows (`2021-12-23T14:30Z..2026-12-18T14:30Z`), `dividends`, sent `regular` / effective `null` / `unverified_upstream_request_only`, `prodata`, `reached_from`, `PROCEED`; requests cold `1` → subwindow hit `1` (`64` rows) → refresh `2`; `snapshot_sha256=091f6cc7cfe37a48fb8599a7fd31690bd89d0b0db3b206faac664d92b127567f`, `manifest_id=7e5c006b0db78e424c2ce07814c5a02d9c65fad6c236153c3f54af114278ad2f`, disk SHA match, exact replay, original `fetched_at_utc=2026-12-22T02:52:36.055567Z` preserved (hit accessed `02:52:36.079186Z`, replay accessed `02:52:36.110292Z`), `dataset_version` `1`→`1`, cross-identity rejections `4/4`.
- **Representative assets (90d to `2026-12-20`):** `NASDAQ:AAPL` `62` rows (`7621d684…`/`95a384d4…`), `COINBASE:BTCUSD` `89` (`none`, `2f627c0a…`/`7a32de8b…`), `BINANCE:BTCUSDT` `89` (`none`, `6680c5b4…`/`b670d377…`), `FX_IDC:EURUSD` `63` (`090fe636…`/`d1c441d4…`); all `PROCEED`, cache hit `0` extra requests, exact replay, `original_provenance_preserved=true`.
- **FX completed weeks:** `winter_2025_01` (`0916c421…`/`4e3c7833…`) and `summer_2025_07` (`5fc91dd4…`/`a8348e0d…`): `PROCEED`, Mon `[2025-01-06]`/`[2025-07-07]`, Tue `[2025-01-07]`/`[2025-07-08]`, **Fri `[2025-01-10]`/`[2025-07-11]`**, Mon–Thu `4`, `5/5` replay matches (`mon/tue/fri/mon_thu/full_week`), `0` unexpected requests.

**Previous hardening-pass live run (historical, superseded):** executed on commit `1539b05` (zero production diff to `4d71c4c`):
- `tests/test_live_tv_integration.py`: **`Ran 7 tests in 48.878s — OK`** (`0` failures, `0` errors, `0` skipped).
- Structured capture (`/tmp/h_live_capture.json`, persisted in [phase-1-evidence.json](phase-1-evidence.json)):
  - **§18.1 `AMEX:SPY` 5Y (`2021-12-23..2026-12-20`):** `1252` rows (`2021-12-23T14:30:00Z..2026-12-18T14:30:00Z`), `dividends`, `regular` (`verified_daily_regular_contract`), `prodata`, `reached_from`, `PROCEED` (`[]` issues), `disk_sha256_matches=true`, `replay_exact_match=true`, `original_provenance_preserved=true`, `dataset_version_cold=1`, `dataset_version_after_refresh=1`, `cross_identity_replay_rejected=true` (`cross_symbol_aapl`, `cross_adjustment_none`, `cross_session_extended`, `cross_interval_1W` all `true`).
  - **§18.2 Representative Assets (`90d` through `2026-12-20`):**

| Symbol | Calendar | Quote CCY | Req → Eff Adj | Rows | Coverage | Cache Hit 0 Extra Reqs | Replay Match |
| :--- | :--- | :--- | :--- | :---: | :---: | :---: | :---: |
| `NASDAQ:AAPL` | `XNAS` | `USD` | `dividends → dividends` | `62` | `PROCEED` | `true` | `true` |
| `COINBASE:BTCUSD` | `CRYPTO_24_7` | `USD` | `dividends → none` (`crypto_unadjusted`) | `89` | `PROCEED` | `true` | `true` |
| `BINANCE:BTCUSDT` | `CRYPTO_24_7` | `USDT` | `dividends → none` (`crypto_unadjusted`) | `89` | `PROCEED` | `true` | `true` |
| `FX_IDC:EURUSD` | `FX_24_5` | `USD` | `dividends → dividends` | `63` | `PROCEED` | `true` | `true` |

  - **§18.3 Completed FX Weeks (`FX_IDC:EURUSD`):**
    - `winter_2025_01` (`2025-01-06..2025-01-10`): `5` bars (`2025-01-05T22:00Z..2025-01-09T22:00Z`, `volume=0.0`), `PROCEED`, Mon-only `['2025-01-06']`, Tue-only `['2025-01-07']`, Mon–Thu `4` sessions, cache hit `0` extra reqs, 4/4 replay matches `true`.
    - `summer_2025_07` (`2025-07-07..2025-07-11`): `5` bars (`2025-07-06T22:00Z..2025-07-10T22:00Z`, `volume=0.0`), `PROCEED`, Mon-only `['2025-07-07']`, Tue-only `['2025-07-08']`, Mon–Thu `4` sessions, cache hit `0` extra reqs, 4/4 replay matches `true`.

---

## 22. Cache hits, request counts, boundaries and replay evidence

- **Final pass (`6727ac42`):** SPY `requests_after_cold_miss=1` → `requests_after_subwindow_hit=1` → `requests_after_force_refresh=2`; original `fetched_at_utc=2026-12-22T02:52:36.055567Z` preserved across hit and replay. All 4 assets and both FX weeks: `cache_hit_zero_extra_reqs=true`, exact replay.

Historical (`1539b05`):

- `AMEX:SPY` 5Y: `requests_after_cold_miss=1` → subwindow hit (`64` rows, `PROCEED`) `requests_after_subwindow_hit=1` → `force_refresh=True` `requests_after_force_refresh=2` (`dataset_version=1`, content-deduplicated).
- `AMEX:SPY` original `fetched_at_utc` (`2026-12-22T01:03:15.880901+00:00`) strictly preserved across hit (`accessed_at_utc=01:03:15.901684Z`) and replay (`accessed_at_utc=01:03:15.931684Z`).
- All 4 representative assets and both FX weeks achieved `cache_hit_zero_extra_reqs=true` and `replay_exact_match=true`.

---

## 23. Existing regression inventory and complete failure signatures

- **Baseline A exact ROC-AUC values:**
  - `basic_raw`: `0.8564545047064097`
  - `basic_smoothed`: `0.8443523083818916`
  - `extended_raw`: `0.8759524876736889`
  - `extended_smoothed`: `0.8676602420439266`
- **Known pre-existing failures (preserved unchanged, exact signatures matched by `phase0_readiness.py`):**
  1. WS-A `test_existing_unit_and_api`: `data/SPY.csv` shadows `SPY_5_years` (`135/136`).
  2. `tests/challenge_m2_harness.py`: `line 383`, `SyntaxError: invalid decimal literal` (`threshold=0.0 (all 1s), threshold=1.0 (all 0s)`).
  3. `tests/challenge_m3_harness.py`: `Ran 19 tests`, `FAILED (failures=1)`, `FAIL: test_16_spy_benchmark_metrics_thresholds`, `GRU ROC-AUC 0.8483 < 0.85` (`0.8482743164500225`).

---

## 24. Protected-file integrity and workspace isolation

All `11/11` protected files verified identical (`0` mismatches) at the start of the final pass (`910a8db2`), after `327377ec`, and from the final docs commit, enforced by the 4-way frozen inventory check (Phase 0 ↔ Phase 1 pre ↔ Phase 1 post ↔ disk); also identical across the earlier `1539b05` and `4d71c4c` checkpoints:
- `Trading Strategies Backtesting System/SPY_5_years` (`115777` bytes, `b064ed66...`)
- `data/SPY.csv` (`122043`), `data/AAPL.csv` (`118423`), `data/AMZN.csv` (`114283`), `data/NVDA.csv` (`119382`), `data/GOOGL.csv` (`521624`), `data/TSLA.csv` (`112524`)
- `data/runs.db` (`18366464`), `data/runs.db-wal` (`4206552`), `data/runs.db-shm` (`32768`)
- `.venv/pyvenv.cfg` (`517`)

All live tests and cache experiments ran strictly inside `tempfile.TemporaryDirectory` roots; zero production cache entries were created in `data/`.

---

## 25. Upstream limitations and unresolved assumptions

1. **12 unsupported TTM fundamental registry combos** (`return_on_equity`, `total_debt`, `total_equity` × `{NASDAQ:AAPL, NYSE:JPM}` × `{2000, 5000}`) — `VERIFIED UPSTREAM LIMITATION`.
2. **`Interval.ThreeHours` mapping defect** — blacklisted in `tv_provider.py` — `VERIFIED UPSTREAM LIMITATION`.
3. **Session verification for all sessions, including `regular`** — upstream sends the requested session but never echoes the applied one (`utils.rs:327-329`, `chart/models.rs:343-420`, `models/bar.rs:100-122`); every result is tagged `unverified_upstream_request_only` with `effective_session_type=None` — `VERIFIED UPSTREAM LIMITATION`.
4. **Rust batch internal retry** (`crates/tradingview/src/historical/batch.rs`) — retries once per symbol on fresh connection inside Tokio worker below Python outer retry cap — `VERIFIED — SOURCE`.
5. **JPM `total_revenue` definition** — `unresolved_revenue_definition` (`0/8` vs SEC supplement); deferred to Phase 4 — `PARTIALLY VERIFIED` (non-blocking for Phase 2).
6. **Non-macOS-arm64 platforms** — Linux/Windows wheels not built or tested — `NOT TESTED` (non-blocking for local macOS arm64 Phase 2).
7. **Native Tokio drop timing on cancellation** — `pyo3-async-runtimes 0.29.0` drops Tokio futures asynchronously after Python cancellation; Python cannot await native socket teardown — `VERIFIED — SOURCE` (documented boundary; Python slot accounting verified deterministically).
8. **`snapshot_refs` SQLite registry** — `register_snapshot_reference` coordination with GC is verified against an `fcntl.flock` JSON registry fixture; the production SQLite `snapshot_refs` table and its consumers are scheduled Phase 2 work — `PREVIOUSLY APPROVED LATER-PHASE WORK`.
9. **Python 3.16 deprecation** — `asyncio.iscoroutinefunction` warnings in `scripts/phase0_probes.py:571,574` (verification script only) — non-blocking.

---

## 26. Complete original scope preservation

All 8 phases (Phases 0–7) and all binding product decisions remain intact in [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md), including full `yfinance` removal by Phase 7, all 7 intervals (`1m, 5m, 15m, 1h, 4h, 1D, 1W`), `basic` 4F / `extended` 14F / `macro` 18F / `full_quant` 24F, `purged_v2` & `legacy_v1`, `include_missing_flags=False`, live WebSockets, full SQLite paper trading, 16 browser scenarios, WAL-safe backups, and Phase 7 six-symbol prefetch. Zero Phase 2+ features were prematurely implemented or removed.

---

## 27. Updated risk register

| Risk | Severity | Mitigation / Status |
| :--- | :---: | :--- |
| Cross-identity snapshot replay | High | **Closed (`H-04`)** — self-hashed manifests + `SnapshotIdentityMismatchError`. |
| Rejected refresh corrupting active pointer | High | **Closed (`H-05`)** — centralized `_validate_candidate_publication` + depth checks. |
| GC deleting active/newly-published snapshots | High | **Closed (`H-08`)** — deadlock-free 2-level `_snapshots_gc.lock` + manifest pinning. |
| Unbounded retries / stream starvation | High | **Closed (`H-09`, `H-10`)** — unified cap `<= 1`, elastic `acquire_up_to`, shared `TokenBucket`. |
| Secret leak via chained exceptions | High | **Closed (`H-11`)** — `redact_secrets` + `raise ... from None`. |
| Weekend/holiday `end_date` cache misses | Medium | **Closed (`1539b05`)** — symmetric prior-session resolution. |
| Tail refresh validating past `end_date` | Medium | **Closed (`e0e717b`)** — `end_utc=tail_fetch_end_dt`. |
| Python 3.16 `asyncio.iscoroutinefunction` deprecation warning | Low | Noted in `scripts/phase0_probes.py:571` (`inspect.iscoroutinefunction` cleanup candidate for later). |
| Non-macOS wheel availability | Low | Documented; local development verified on macOS arm64. |
| Fail-open readiness evidence | High | **Closed (`F-01`/`C-01`)** — mandatory fields fail closed; 40+ negative fixtures. |
| Doc-dirty candidate hides execution drift | High | **Closed (`F-02`/`C-01.5`)** — live working tree always reconstructed. |
| Pointer SHA swap / foreign snapshot served | High | **Closed (`F-03`/`C-02`)** — manifest ownership on every path. |
| Multi-generation tail loss on recovery | High | **Closed (`F-04`/`C-03`)** — all protected generations checked. |
| GC zero-retention no-op / symlinked-dir deletion | High | **Closed (`F-05`/`C-04`)** — fixed slice, `_ensure_safe_dir` containment. |
| Third dispatch after batch fallback | Medium | **Closed (`F-06`/`C-05.1`)** — unified per-symbol budget. |
| Slot leak on synchronous dispatch failure | Medium | **Closed (`F-07`/`C-05.2`)** — `_dispatch_leased`. |
| Session / truncated provenance overclaim | Medium | **Closed (`F-08`/`C-03`)** — honest unverified status; served-manifest provenance. |
| Non-exact Parquet schema accepted | Medium | **Closed (`F-09`/`C-02.2`)** — exact schema enforcement. |
| Native Tokio drop after Python cancel | Low | Open, documented upstream boundary (`pyo3-async-runtimes 0.29.0`). |

---

## 28. Exact reproduction commands

```bash
# 1. Reproducible 8-category Phase 1 readiness gate (runs Phase 0 & 1 offline fresh)
.venv-tv-migration/bin/python scripts/run_all_tests.py \
  --evaluate-phase1-readiness \
  --evidence docs/tradingview-rs/phase-0-evidence.json \
  --phase1-evidence docs/tradingview-rs/phase-1-evidence.json

# 2. Standalone Phase 0 strict offline & Phase 1 offline suites
.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0
.venv-tv-migration/bin/python scripts/run_all_tests.py --phase1-only

# 3. Baseline A dual-venv verification (313/313 each)
.venv/bin/python scripts/verify_legacy_baseline.py
.venv-tv-migration/bin/python scripts/verify_legacy_baseline.py

# 4. Isolated frozen-v3 vs candidate regression comparisons
.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --source-mode frozen-v3 --workspace-mode both
.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --source-mode candidate --workspace-mode both

# 5. Opt-in bounded live verification (disposable temp cache roots only)
LIVE_TV_TESTS=1 .venv-tv-migration/bin/python -m unittest tests/test_live_tv_integration.py -v
```

---

## 29. Rollback procedure and local commit inventory

To revert only the final correction pass, check out `910a8db284f7615ad2333ef89d27503e5aad3ca8` on a separate branch. To revert the entire hardening pass without touching Phase 0/1A/1B history, check out `d50bce8f1b43726daec1138384a016217363353d` on a separate branch (never force-reset `codex/tradingview-rs-migration` or touch `v3`).

| Commit | Subject |
| :--- | :--- |
| `6257853` | `test(data): enforce reproducible readiness and candidate evidence validation` |
| `7ae7d02` | `fix(data): correct logical session filtering and offline symbol resolution` |
| `a24c875` | `fix(provider): bound recovery attempts, prevent starvation, and redact tracebacks` |
| `1672741` | `fix(cache): bind snapshot identity, harden publication, depth, cache-only, GC, and validation` |
| `e2683ee` | `fix(cache): tighten depth-truncation guard and readiness offline execution` |
| `4897292` | `test(data): complete Phase 1 failure injection, concurrency, and acceptance boundaries` |
| `e0e717b` | `fix(cache): bound tail and revision refreshes to requested end_date` |
| `1539b05` | `fix(cache): resolve weekend and holiday end_date cache hits to prior session` |
| `4d71c4c` | `fix(readiness): parse git status --porcelain=v1 -z without stripping leading space` |
| `910a8db` | `docs(data): record corrected Phase 1 verification and readiness evidence` |
| `9a91e73` | `fix(readiness): enforce fail-closed evidence, live source reconstruction, and regression reconciliation` |
| `6ce425a` | `fix(cache): enforce manifest ownership, strict schemas, multi-generation depth, and honest provenance` |
| `f37d42d` | `fix(cache): fix zero-retention GC, manifest protection, containment, and reference coordination` |
| `01c0e67` | `fix(provider): unify per-symbol retry budgets and guarantee exception-safe slot ownership` |
| `6727ac4` | `test(data): add full pagination outcome matrix and C-01 through C-06 regression suites` |
| `327377e` | `test(cache): accept both linearizable outcomes in multiprocess GC/registrar race` |
| *(final docs commit)* | `docs(data): reconcile final Phase 1 correction evidence and readiness verification` |

---

## 30. Proposed Phase 2 scope and remaining approval gates

**Phase 2 has NOT been started.** Upon explicit user approval after independent audit, Phase 2 covers:
- Complete **daily** consumer migration from `yfinance` to `tv_provider.py` + `tv_cache.py` + `tv_symbols.py`: `DataPipeline`, `backtester.py`, `scripts/fetch_data.py` (`--out-dir` & Revision 3 flags), `web/backend/engine.py`, `web/backend/app.py` (symbol-search API), `web/backend/history.py` (WAL-safe backup & `snapshot_refs` SQLite migration + `legacy_unknown` classification for pre-migration runs), React autocomplete, and `TradingNotebook.ipynb`.
- Capture **Baseline B** (primary migrated TradingView regression baseline on freshly fetched `AMEX:SPY`) while preserving **Baseline A** (`LEGACY:SPY_5Y`) intact.
- Keep `yfinance` temporarily solely for isolated legacy comparison until Phase 7 removal.
- Wire `tv_cache.register_snapshot_reference` / `prune_unreferenced_snapshots` to the production SQLite `snapshot_refs` table (WAL-safe migration v1), preserving the verified Level 2 `LOCK_SH` coordination.

---

## Hardening Correction Matrix (`H-01`–`H-14`)

| ID | Severity | Original Defect | Affected Implementation | Actual Correction | Files Changed | Failing Regression Scenario | Negative / Failure-Injection Method | Positive Verification Method | Observed Result | Evidence Reference | Remaining Uncertainty | Readiness Impact | Final Status |
| :--- | :---: | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`H-01`** | P0 | No single reproducible full Phase 1 gate; default runner could skip Phase 1 file | `scripts/run_all_tests.py`, `scripts/phase0_readiness.py` | Added 8-category `evaluate_phase1_readiness` + `--evaluate-phase1-readiness` running Phase 0/1 fresh; removed conditional Phase 1 skip | `scripts/phase0_readiness.py`, `scripts/run_all_tests.py`, `tests/test_runner_safety.py` | Missing Phase 1 file silently skipped; uncomposed Phase 0/1 evidence | Missing `test_phase1_hardening.py`, non-dict `phase1_evidence` (`[]`, `null`) | `--evaluate-phase1-readiness` on committed `4d71c4c` | `PASS (26/26 checks)`, exit `0`; negative cases `FAIL` | `phase-1-evidence.json#full_phase1_readiness` | None | Cleared P0 gate blocker | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| **`H-02`** | P0 | Candidate fingerprint & M2/M3 signatures not independently verified against live Git | `scripts/phase0_readiness.py` | Independent `candidate_snapshot_fingerprint` + non-circular `execution_source_fingerprint` + `porcelain=v1 -z` (`4d71c4c`) + exact M2/M3 matchers | `scripts/phase0_readiness.py`, `tests/test_runner_safety.py` | Tampered fingerprint, unrelated commit, partial M2/M3 strings, dirty-doc slice bug | Tampered `exec_fp`, `pending_file_hashes`, bad commit, non-matching M2/M3 strings | Live repo verification on `4d71c4c` + `test_h01_h02_h03_hardening_negative_regressions` | All tampered cases `FAIL`; clean `4d71c4c` `PASS` (`05010acd...`) | `phase-1-evidence.json#evidence_metadata` | None | Cleared provenance blocker | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| **`H-03`** | P0 | `run_probe_3_fundamentals_56` passed on 56 errors; malformed nested JSON could crash | `scripts/phase0_probes.py`, `scripts/phase0_readiness.py` | `evaluate_fundamentals_56_results` + strict nested type guards (`acknowledged_contract_changes`, identities, teardown) | `scripts/phase0_probes.py`, `scripts/phase0_readiness.py`, `tests/test_runner_safety.py` | 56-error matrix returned `passed` on `d50bce8f` | Failure-first `d50bce8f` repro + 8 malformed JSON mutations | Exact 44 ok + 12 verified unsupported TTM passes | 56-error fails; 8 malformed cases fail cleanly | `phase-1-evidence.json#failure_first_evidence` | None | Cleared probe integrity blocker | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| **`H-04`** | P0 | Content SHA-only replay permitted cross-symbol/adj/session replay | `tv_cache.py` | Self-hashed immutable `snapshots/manifests/<manifest_id>.json` bound to full logical identity | `tv_cache.py`, `tests/test_phase1_hardening.py`, `tests/test_live_tv_integration.py` | SPY SHA replayed as `NASDAQ:AAPL` on `d50bce8f` | Cross-symbol, adj, session, interval, version + shared-bytes distinct keys | Offline `TestH04` + live §18.1 step 19 (4/4 rejected) | All incompatible replays raise `SnapshotIdentityMismatchError` | `phase-1-evidence.json#spy_5y.cross_identity_rejection_details` | None | Cleared replay integrity blocker | `IMPLEMENTED AND VERIFIED — LIVE` |
| **`H-05`** | P0 | Rejected tail append overwrote active SHA; `10/20` overlap missed; depth gaps | `tv_cache.py` | Centralized `_validate_candidate_publication`, `>=50%` overlap, `max(\|v_c\|,\|v_f\|)` vol tol `+1e-12`, depth truncation guard (`e2683ee`), crash-before-meta | `tv_cache.py`, `tests/test_phase1_hardening.py`, `tests/test_tv_provider_and_cache.py` | `d50bce8f`: `10/20` returned `WITHIN_TOLERANCE`; rejected tail overwrote active SHA | Failure-injection crash-before-meta, equal/greater-row depth loss, synthetic `50k→15k` | `TestH05` + `test_all_10_corporate_action_and_50k_to_15k_depth_protection_cases` | Rejected refreshes preserve active SHA & return empty `df` + `None`; `50k→15k` recovers cleanly | `phase-1-evidence.json#hardening_verification_measurements` | None | Cleared data durability blocker | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| **`H-06`** | P1 | FX Monday-only leaked Tuesday `22:00Z`; stale no-end returned `PROCEED`; live tail/weekend bugs | `market_calendar.py`, `tv_cache.py` | Half-open UTC bounds, `filter_df_by_session_dates`, `expect_latest_history=True`, tail `end_utc` (`e0e717b`), prior-session weekend `end_date` (`1539b05`) | `market_calendar.py`, `tv_cache.py`, `tests/test_phase1_hardening.py`, `tests/test_live_tv_integration.py` | `d50bce8f` FX Mon leaked Tue; live Jan→Jul FX rejected; Sun `end_date` missed cache | Naive datetime, inverted range, weekend-only, stale no-end, Jan→Jul extension | Offline `TestH06` + live §18.3 winter `2025-01` & summer `2025-07` | All `PROCEED`, `0` extra reqs, 4/4 replay matches | `phase-1-evidence.json#fx_completed_week_boundaries` | TV FX daily bars emit `22:00Z` year-round (documented) | Cleared FX/window blocker | `IMPLEMENTED AND VERIFIED — LIVE` |
| **`H-07`** | P1 | `cache_only=True` invoked HTTP symbol search before cache check | `tv_symbols.py`, `tv_cache.py` | `resolve_offline` at entry before any I/O; reject contradictory flags (`cache_only+force_refresh`, `replay+force_refresh`) | `tv_symbols.py`, `tv_cache.py`, `tests/test_phase1_hardening.py` | `d50bce8f` triggered `NETWORK_SEARCH_CALLED` on `cache_only=True` | `_FailFastNetworkClient` + contradictory flag calls | `TestH07` zero-network cache hit & clean `CacheMissError` | Zero HTTP/provider calls; contradictions raise `InvalidCacheRequestError` | `tests/test_phase1_hardening.py` | None | Cleared offline safety blocker | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| **`H-08`** | P0 | GC/writer locking lacked 2-level hierarchy and manifest pinning | `tv_cache.py` | Level 1 per-key `LOCK_EX` → Level 2 `_snapshots_gc.lock LOCK_SH`; GC only Level 2 `LOCK_EX`; pins manifests & snapshots | `tv_cache.py`, `tests/test_phase1_hardening.py` | Concurrent GC could race active publications or orphan manifests | Registry error, malformed meta, 3-thread barrier race, 4-process `spawn` stress | Manifest-only pin test + all published snapshots survive & replay | `0` errors; safe aborts; zero lost snapshots/manifests | `tests/test_phase1_hardening.py` | None | Cleared concurrency blocker | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| **`H-09`** | P1 | Unbounded retries / per-server reset / missing batch recovery | `tv_provider.py` | `0 <= max_outer_retries <= 1`, unified cross-server budget (`2` not `4`), single-flight cookie refresh, transient partial retry & diagnostics | `tv_provider.py`, `tests/test_phase1_hardening.py` | `max_outer_retries>1`, concurrent `AuthenticationError`, partial batch failure | `ConnectionError` on both servers, concurrent auth, mixed batch (`ok`/transient/perm/uncertain/dup/unknown) | `TestH09H10` assertions on exact call counts | `refresh_calls==1`, unified dispatches `==2`, SPY never refetched | `phase-1-evidence.json#hardening_verification_measurements` | Rust worker does 1 internal reconnect retry | Cleared retry/auth blocker | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| **`H-10`** | P1 | Stream slot starved 4-wide batch; per-instance pacing; cross-loop AsyncClient | `tv_provider.py`, `tv_symbols.py` | Elastic `acquire_up_to`, `max_connections=1` diagnostic, shared process `TokenBucket`, `_run_leased_coro`, loop-safe `AsyncClient` | `tv_provider.py`, `tv_symbols.py`, `tests/test_phase1_hardening.py` | `d50bce8f` timed out 4-wide batch when stream held 1/4 slots | Stream=1+batch=4, `max_connections=1`, 5-req burst pacing, mid-op cancel, 2 alive loops | Elapsed `>=0.18s`, `in_use_total==0` post-cancel, fresh client in loop 2 | All 5 invariants passed deterministically | `tests/test_phase1_hardening.py` | None | Cleared contention blocker | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| **`H-11`** | P1 | Chained exception leaked raw secret; session overclaim; hit overwrote `fetched_at` | `tv_provider.py`, `tv_cache.py`, `tv_symbols.py` | `redact_secrets` + `raise ... from None`; `effective_session_type=None` when unverified; preserve original `fetched_at_utc` | `tv_provider.py`, `tv_cache.py`, `tv_symbols.py`, `tests/test_phase1_hardening.py` | `d50bce8f` leaked synthetic secret marker via `__cause__` traceback | Secret marker inside `AuthenticationError` checked in `str`/`repr`/`traceback`/`logger.exception` | Extended session provenance check + live SPY hit/replay timestamps | Zero leaks; original `fetched_at_utc` preserved | `phase-1-evidence.json#spy_5y` | None | Cleared security/provenance blocker | `IMPLEMENTED AND VERIFIED — LIVE` |
| **`H-12`** | P1 | Weak `provider_version` prefix check, symlink/collision shadowing gaps | `tv_cache.py`, `tv_symbols.py` | Strict `COMPATIBLE_CACHE_PROVIDER_REVISIONS`, non-shadowing `__cN` probing, symlink escape rejection, `_fsync_dir` | `tv_cache.py`, `tv_symbols.py`, `tests/test_phase1_hardening.py` | Corrupt slot 0, `tradingview-rs@99999999`, symlink outside root | Inject all 3 failure conditions in `test_symlink_escape_corrupt_collision_and_provider_version_compat` | Sibling slot 1 hits cleanly; incompatible/symlink raise `CacheCorruptionError` | All passed deterministically | `tests/test_phase1_hardening.py` | None | Cleared filesystem integrity blocker | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| **`H-13`** | P0 | Incomplete coverage boundary tests & live verification gaps | `tests/test_phase1_hardening.py`, `tests/test_live_tv_integration.py` | Added gaps `0..6`, ratios around `0.01/0.05`, dropped `0..6` & `0.005/0.02`, all 8 `PaginationStop` + `None`, live SPY 19-step + 4 assets + winter/summer FX | `tests/test_phase1_hardening.py`, `tests/test_tv_provider_and_cache.py`, `tests/test_live_tv_integration.py` | Missing boundary & live FX verification | Failure-first `d50bce8f` + live `test_live_fx_completed_week_boundaries` | `31/31` offline + `7/7` live + `/tmp/h_live_capture.json` | All pass (`0` skips) | `phase-1-evidence.json#phase_1b_live_integration` | None | Cleared acceptance blocker | `IMPLEMENTED AND VERIFIED — LIVE` |
| **`H-14`** | P1 | Collapsed report; plan/record/evidence drifted from hardened implementation | `docs/tradingview-rs/*` | Restored full uncollapsed 30-section report, `H-01`–`H-14`, reassessed `A-01`–`A-12` & `B-01`–`B-24`, updated schema-v4 evidence, record addendum, and plan | `phase-1-verification-report.md`, `phase-1-evidence.json`, `phase-1a-verification-record.md`, `tradingview_rs_migration_plan.md` | Previous report collapsed sections & inherited stale labels | Repo-relative links & schema-v4 validation via `--evaluate-phase1-readiness` | Post-commit `--evaluate-phase1-readiness` exits `0` (`PASS 26/26`) | Fully synchronized & reproducible | `docs/tradingview-rs/phase-1-verification-report.md` | None | Cleared documentation blocker | `IMPLEMENTED AND VERIFIED — OFFLINE` |

### Final-pass reassessment of `H-01`–`H-14`

| ID | Final-pass change | Final status |
| :--- | :--- | :--- |
| `H-01` | Gate now `27` checks, fails closed (`C-01`) | `VERIFIED — DETERMINISTIC` |
| `H-02` | Live working-tree reconstruction + live production fingerprint (`C-01.5`) | `VERIFIED — DETERMINISTIC` |
| `H-03` | Depth-28 strict validation shared by collector and gate (`C-01.4`) | `VERIFIED — DETERMINISTIC` |
| `H-04` | Ownership extended to every cache path (`C-02`) | `VERIFIED — LIVE` |
| `H-05` | Multi-generation protection (`C-03`) | `VERIFIED — DETERMINISTIC` |
| `H-06` | Friday-only FX windows added live | `VERIFIED — LIVE` |
| `H-07` | Unchanged | `VERIFIED — DETERMINISTIC` |
| `H-08` | Zero-retention fix, containment, registrar race (`C-04`) | `VERIFIED — DETERMINISTIC` |
| `H-09` | Unified per-symbol batch budget (`C-05.1`) | `VERIFIED — DETERMINISTIC` |
| `H-10` | `_dispatch_leased` sync-failure safety (`C-05.2`) | `VERIFIED — DETERMINISTIC` |
| `H-11` | `regular` overclaim removed; truncated provenance from served manifest (`C-03`) | `VERIFIED — LIVE` |
| `H-12` | Symlinked-parent containment (`C-04`) | `VERIFIED — DETERMINISTIC` |
| `H-13` | 9-stop behavioral matrix, fresh live 7/7 (`C-06`) | `VERIFIED — LIVE` |
| `H-14` | Docs/evidence reconciled; gate `27/27` from final committed checkout | `VERIFIED — DETERMINISTIC` |

---

## Reassessed Phase 1B Acceptance Matrix (`B-01`–`B-24`)

| ID | Phase 1B Requirement | Reassessed Verification Basis | Status |
| :--- | :--- | :--- | :--- |
| `B-01` | Daily calendar `XNYS` holidays/early closes | `TestMarketCalendar` + live `AMEX:SPY` (`1252` rows, `PROCEED`) | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-02` | Daily calendar `XNAS` | `TestMarketCalendar` + live `NASDAQ:AAPL` (`62` rows, `PROCEED`) | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-03` | Daily calendar `CRYPTO_24_7` | `TestMarketCalendar` + live `BTCUSD`/`BTCUSDT` (`89` rows, `PROCEED`) | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-04` | Daily calendar `FX_24_5` DST-aware `17:00 ET` | `TestH06` + live winter `2025-01` & summer `2025-07` (`PROCEED`) | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-05` | Unknown calendar graceful warning | `UNKNOWN_CALENDAR_COVERAGE` (`WARN`) verified in `TestH06` | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `B-06` | Canonical `EXCHANGE:SYMBOL` regex validation | `TestSymbolResolution` rejects traversal/whitespace/malformed inputs | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `B-07` | Crypto `BTCUSD` vs `BTCUSDT` separation | Verified offline & live (`USD` vs `USDT`, distinct caches) | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-08` | Cached `symbol_search/v3` (`hl=0`), TTL, quarantine | `TestSymbolResolution` + live `test_symbol_search_v3_hl0_clean_vs_hl1_markup` | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-09` | Offline `resolve_offline` zero-network guarantee | `TestH07` + `_FailFastNetworkClient` | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-10` | `Interval.ThreeHours` blacklist | `TestProviderAndConcurrency` | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `B-11` | Crypto `dividends → none` auto-fallback | Verified offline & live on `COINBASE:BTCUSD` & `BINANCE:BTCUSDT` | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-12` | OHLCV normalization, zero-volume & `NaN` preservation | Verified offline & live FX `volume=0.0` | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-13` | `ProData` default + auth-preserving `Data` fallback | Verified offline (`TestH09H10`) & live anonymous `prodata` | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-14` | Single-flight cookie refresh & unified retry cap `<= 1` | `TestH09H10` (`refresh_calls==1`, cross-server dispatches `==2`) | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-15` | Elastic `ConnectionBudget` & anti-starvation | `TestH09H10` (stream=1 + batch=4 on cap=4, cap=1 timeout) | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-16` | Shared process-wide `TokenBucket` pacing | `TestH09H10` (2 providers, 5 reqs, `>=0.18s`) | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-17` | Post-completion cancellation & loop-safe `AsyncClient` | `TestH09H10` (delayed cancel + 2 alive event loops) | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-18` | Secret redaction across logs & tracebacks | `TestH11H12` (`str`/`repr`/`traceback`/`logger.exception`) | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-19` | Immutable Parquet + manifest identity binding | `TestH04` + live §18.1 step 19 (4/4 rejected) | `IMPLEMENTED AND VERIFIED — LIVE` |
| `B-20` | Atomic write, `fsync_dir`, `__cN` probing, symlink reject | `TestH11H12` + crash-before-meta injection | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-21` | Corporate-action overlap (`>=50%`) & vol ratio (`1%`) | `TestH05` (10/20 triggers, `0.99%/1.00%/1.01%`) | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-22` | `50,000 → 15,000` depth-truncation & recovery | `TestH05` + `test_all_10_corporate_action_and_50k_to_15k_depth_protection_cases` | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-23` | Deadlock-free 2-level GC + manifest pinning | `TestH08` (3-thread barrier + 4-process `spawn` stress) | `VERIFIED — DETERMINISTIC FAILURE INJECTION` |
| `B-24` | Exhaustive `CoverageReport` thresholds & precedence | `TestCoverageReportBoundaries` + `TestH06` (all gaps/ratios/stops) | `IMPLEMENTED AND VERIFIED — OFFLINE` |

**Final-pass B-matrix notes:** `B-01`–`B-24` remain satisfied at `327377ec`. Strengthened in the final pass: `B-14` (unified per-symbol batch budget, `C-05.1`), `B-17` (`_dispatch_leased` + Event-gated cancellation, `C-05.2`/`C-05.3`), `B-19` (ownership on every path, `C-02`), `B-20` (exact Parquet schema, symlinked-parent containment), `B-22` (multi-generation protection, `C-03`), `B-23` (zero-retention GC fix, bidirectional pinning, registrar race, `C-04`), `B-24` (9-stop behavioral matrix, `C-06`). `B-04` additionally verified live with Friday-only windows.

---

## Final Correction Matrix (`F-01`–`F-09`, `C-01`–`C-06`)

Pre-fix results come from a clean `git archive 910a8db2` executed `2026-12-22T01:41:37Z` (`phase-1-evidence.json#failure_first_evidence.final_correction_pass_baseline_910a8db2`). Post-fix results come from `327377ec` (offline `65/65` + `41/41`) and `6727ac42` (live `7/7`, production-identical).

| ID | Original defect | Applicable requirement | Reproduction | Pre-fix result | Root cause | Actual correction | Source locations | Regression tests | Post-fix result | Evidence location | Remaining limitations | Final classification |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`F-01`** | Readiness gate passed incomplete or malformed evidence | `C-01.1`–`C-01.4`, `C-01.6`, `C-01.7`; `H-01`, `H-03` | Mutated evidence fed to `evaluate_phase1_readiness` at `910a8db2` | Missing `roc_auc_values` passed; 6 live tests passed; substituted protected files passed; substring wheel passed; `monotonic=False` passed; list `pagination_stop` raised `TypeError` | Presence/count-only checks; set membership before type validation; wheel matched by substring | Mandatory Baseline A `313/0/4-AUC` (finite, non-Boolean, embedded checks reconciled); exact 7-test live inventory + structured SPY/asset/FX validation; 4-way frozen 11-file inventory; structured wheel manifest; depth-28 `monotonic is True`, UTC ordering, type guards; tight M3 AUC & E2E `89`; mandatory preflight | `scripts/phase0_readiness.py` (`evaluate_phase1_readiness` L1635, `FROZEN_PROTECTED_FILES_11`, `MANDATORY_LIVE_TEST_NAMES`); `scripts/phase0_probes.py` (`evaluate_depth_28_results` L1915); `scripts/run_all_tests.py` (`classify_regression_delta` L341, E2E `SUMMARY` parser) | `tests/test_runner_safety.py::test_evaluate_phase1_readiness_positive_and_negative` (C-01.1–C-01.4, C-01.6, C-01.7 block) | Every mutation → structured `FAIL`, nonzero exit, no exception; valid evidence `PASS 27/27` | `phase-1-evidence.json#full_phase1_readiness` | None | `VERIFIED — DETERMINISTIC` |
| **`F-02`** | Doc-dirty candidate let uncommitted execution drift pass | `C-01.5`; `H-02` | Uncommitted `tv_provider.py` edit with recorded `has_pending_modifications=True` | `verify_candidate_source_provenance` returned OK, `problems=[]` | Pending-modification flag short-circuited live working-tree reconstruction | Always reconstruct live working tree (`git status --porcelain=v1 -z`, `git hash-object`), compare to recorded execution fingerprint; separate `live_verified_production_fingerprint` | `scripts/phase0_readiness.py` (`compute_live_verified_production_fingerprint` L235, `compute_live_working_tree_execution_fingerprint` L328, `verify_candidate_source_provenance` L490) | `tests/test_runner_safety.py::test_c01_5_doc_dirty_candidate_and_live_source_drift` | Doc-only dirt valid; any execution drift fails | `phase-1-evidence.json#evidence_metadata` | None | `VERIFIED — DETERMINISTIC` |
| **`F-03`** | Pointer SHA swap served a foreign snapshot | `C-02.1`; `H-04` | Rewrite SPY meta `active_snapshot_sha256` to AAPL snapshot | Served AAPL bytes labeled `AMEX:SPY` | Manifest ownership checked only on explicit replay | `_load_verified_generation` validates manifest identity before any Parquet read/quarantine on every path; foreign valid snapshot never quarantined | `tv_cache.py` (`_load_verified_generation` L1510, `_read_and_validate_manifest`, `_validate_meta`) | `tests/test_phase1_hardening.py::TestC02C03OwnershipDepthAndProvenance::test_cross_symbol_pointer_swap_missing_manifest_and_foreign_snapshot_preserved` | Rejected; foreign snapshot preserved | `tests/test_phase1_hardening.py`; live SPY 4/4 cross-identity rejections | None | `VERIFIED — DETERMINISTIC` (+ `VERIFIED — LIVE` replay isolation) |
| **`F-04`** | Recovery fetch lost the extended tail | `C-03.1`, `C-03.2`; `H-05` | 100-session rapid-diagnosis fixture (`100→30→40→105→110`); full-scale `50,000→15,000→15,010→50,005→50,010` verified in `R-05` | Recovery accepted as `clean`, last bar Day 105 (2024-05-31); Day 110 tail lost | Depth check compared only against one generation | Check all protected generations (`protected_dfs`); bounded `force_refresh` (`bypass`, `bounded_refresh_not_cached`) never shrinks durable cache | `tv_cache.py` (`_validate_candidate_publication` L2045) | `TestC02C03OwnershipDepthAndProvenance::test_multi_generation_depth_truncation_tail_extension_and_bounded_force_refresh` (100-session); `TestR05CombinedFullScaleDepthRecovery::test_combined_full_scale_50000_multi_generation_depth_recovery` (50k) | Day 1..105 (`50,005` bars) rejected; Day 1..110 (`50,010` bars) recovers | `phase-1-evidence.json#r05_full_scale_50000_metrics` | None | `VERIFIED — DETERMINISTIC` |
| **`F-05`** | GC zero-retention no-op; GC followed symlinked dir | `C-04.1`–`C-04.3`; `H-08`, `H-12` | `keep_latest_per_key=0, max_age_days=0`; symlinked `snapshots/` parent with external sentinel | `0` snapshots, `0` manifests deleted; GC `ok`, sentinel deleted | `prevs[-0:]` returns full list; no ancestor symlink check | `kept_prevs = prevs[-keep_n:] if keep_n > 0 else []`; bidirectional pin closure; `os.utime` on dedup; `_ensure_safe_dir` on root and all ancestors → `aborted_unsafe_cache_directory` | `tv_cache.py` (`_ensure_safe_dir` L998, `prune_unreferenced_snapshots` L3194, L3291) | `TestC04GCContainmentAndRefCoordination::test_zero_retention_deletion_and_bidirectional_pinning`, `::test_symlink_parent_containment_external_sentinels_untouched` | v1 snapshot + manifests deleted; sentinels untouched | `tests/test_phase1_hardening.py` | None | `VERIFIED — DETERMINISTIC` |
| **`C-04.4`** | GC vs reference registration race | `C-04.4`; `H-08` | 3-process `spawn` race, flock JSON registry | n/a (new coverage) | Registrar previously took no GC-level lock | `register_snapshot_reference` holds Level 2 `LOCK_SH` only; refuses missing snapshots | `tv_cache.py` (`register_snapshot_reference` L3126) | `TestC04GCContainmentAndRefCoordination::test_concurrent_register_snapshot_reference_and_gc_multiprocess` | Only the 2 linearizable outcomes occur; no dangling refs | `tests/test_phase1_hardening.py` | Production SQLite `snapshot_refs` is Phase 2 | `VERIFIED — DETERMINISTIC` |
| **`F-06`** | Third dispatch after batch fallback | `C-05.1`; `H-09` | Batch `prodata` fail → `data` fail → selective retry | Dispatches `batch:prodata`, `batch:data`, `ind:NASDAQ:AAPL` | Selective retry had its own budget | Unified per-symbol budget (`per_symbol_dispatches`, `per_symbol_ordinary_retries`); `_allow_auth_refresh=False` on selective retry | `tv_provider.py` (`async_get_historical_batch`, diagnostics L1429) | `TestH09H10BatchAuthStarvationPacingAndCancel::test_batch_fallback_single_flight_auth_partial_retry_and_retry_cap` | Non-auth: `2` dispatches / `1` ordinary / `0` selective; auth+fallback: `3` / `1` refresh / `1` ordinary | `tests/test_phase1_hardening.py` | Rust worker internal reconnect retry below Python cap | `VERIFIED — DETERMINISTIC` |
| **`F-07`** | Slot leaked on synchronous dispatch failure | `C-05.2`, `C-05.3`; `H-10` | Raise in `client_factory` / method lookup / `ensure_future` | `in_use_total=1` after failure | Lease acquired before sync setup outside `try` | `_dispatch_leased` on all 3 dispatch sites; `try/finally` wave cleanup; Event-gated cancellation test | `tv_provider.py` (`_dispatch_leased` L732) | `TestC04GCContainmentAndRefCoordination::test_c05_sync_dispatch_failure_and_deterministic_event_cancellation` | `in_use_total=0` in all cases | `tests/test_phase1_hardening.py` | Native Tokio drop is asynchronous (`pyo3-async-runtimes 0.29.0`, `VERIFIED — SOURCE`) | `VERIFIED — DETERMINISTIC` |
| **`F-08`** | Truncated provenance and `regular` session overclaimed | `C-03.3`, `C-03.4`; `H-11` | Truncated hit; `regular` fetch | Hit reported unrevised `fetched_at_utc` and `reached_from`; `regular` → `verified_daily_regular_contract` | Provenance built from pointer, not served manifest; unsupported contract claim | Provenance strictly from `eval_manifest` with monotonic `truncated_dataset_version`; `_session_provenance` returns `(None, "unverified_upstream_request_only")` for all sessions | `tv_cache.py`; `tv_provider.py` (`_session_provenance` L1107); upstream `utils.rs:327-329`, `chart/models.rs:343-420`, `models/bar.rs:100-122` | `TestC02C03OwnershipDepthAndProvenance::test_honest_unverified_session_provenance_for_all_sessions`, `::test_multi_generation_depth_truncation_tail_extension_and_bounded_force_refresh` | Honest provenance; live SPY + 4 assets `effective_session_type=null` | `phase-1-evidence.json#spy_5y` | Upstream never echoes applied session | `VERIFIED — LIVE` + `VERIFIED UPSTREAM LIMITATION` |
| **`F-09`** | Extra Parquet column accepted | `C-02.2`; `H-12` | Snapshot with extra column | Accepted | Subset column check | Exact names/order/types/count; zero nulls on required columns; strict meta/manifest typing | `tv_cache.py` (schema validation, `_validate_meta`, `_validate_instrument_dict`, `_parse_iso_utc_strict`) | `TestC02C03OwnershipDepthAndProvenance::test_exact_parquet_schema_and_strict_nested_metadata_validation` | `CacheCorruptionError` | `tests/test_phase1_hardening.py` | None | `VERIFIED — DETERMINISTIC` |
| **`C-01`** | Fail-closed readiness & execution provenance | `F-01`, `F-02` | See rows above | See rows above | See rows above | Commit `9a91e73` | `scripts/phase0_readiness.py`, `scripts/phase0_probes.py`, `scripts/run_all_tests.py` | `tests/test_runner_safety.py` (17 tests) | `65/65`; gate `27/27` | `phase-1-evidence.json` | None | `VERIFIED — DETERMINISTIC` |
| **`C-02`** | Manifest ownership & strict schemas | `F-03`, `F-09` | See rows above | See rows above | See rows above | Commit `6ce425a` | `tv_cache.py` | `TestC02C03OwnershipDepthAndProvenance` | Pass | `tests/test_phase1_hardening.py` | None | `VERIFIED — DETERMINISTIC` |
| **`C-03`** | Multi-generation depth & honest provenance | `F-04`, `F-08` | See rows above | See rows above | See rows above | Commit `6ce425a` | `tv_cache.py`, `tv_provider.py` | `TestC02C03OwnershipDepthAndProvenance` | Pass; live confirmed | `phase-1-evidence.json` | Upstream session echo absent | `VERIFIED — LIVE` |
| **`C-04`** | GC, containment, reference coordination | `F-05` | See rows above | See rows above | See rows above | Commits `f37d42d`, `327377e` | `tv_cache.py` | `TestC04GCContainmentAndRefCoordination` | Pass | `tests/test_phase1_hardening.py` | SQLite `snapshot_refs` is Phase 2 | `VERIFIED — DETERMINISTIC` |
| **`C-05`** | Retry budgets & slot ownership | `F-06`, `F-07` | See rows above | See rows above | See rows above | Commit `01c0e67` | `tv_provider.py` | `TestH09H10…`, `TestC04…::test_c05_sync_dispatch_failure_and_deterministic_event_cancellation` | Pass | `tests/test_phase1_hardening.py` | Native drop boundary | `VERIFIED — DETERMINISTIC` |
| **`C-06`** | Pagination matrix, recovery, live & docs reconciliation | `H-13`, `H-14` | 9 stops × 4 coverage shapes × 2 partial flags; live rerun | n/a (coverage gap) | Previous tests checked enum presence, not behavior | Behavioral matrix + recovery tests; Friday-only FX live; evidence schema v4; docs reconciled | `tests/test_phase1_hardening.py`, `tests/test_live_tv_integration.py`, `docs/tradingview-rs/*` | `TestC06PaginationMatrixAndRecovery` (2 tests); live `7/7` | Pass; live `7/7 OK` | `phase-1-evidence.json#phase_1b_live_integration` | None | `VERIFIED — LIVE` |

---

## Final Targeted Corrections Matrix (`R-01`–`R-05`, `2073c0d8..d818bf07`)

Pre-fix reproductions were executed against a clean `git archive 2073c0d8` (`phase-1-evidence.json#failure_first_evidence.final_targeted_pass_baseline_2073c0d8`). Post-fix results were executed on `d818bf07a06c423a37e691faeb811948b67c9fe4` (fresh structured live capture on production-identical `4ea74243`, fresh Path B live readiness directly on `d818bf07`).

| ID | Original Defect / Discrepancy | Pre-Fix Evidence (`2073c0d8`) | Root Cause | Actual Correction | Affected Source Locations | Regression Tests | Observed Post-Fix Result | Evidence Location | Remaining Limitations | Classification |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`R-01`** | Empty `test_names` inventories & fresh-live Path B readiness gap | `_UNIT_LOADER_SNIPPET` returned `discovered=2, executed=2, test_names=[]`; `2073c0d8` evidence had `0` names across all 6 unit suites (`65/41/136/136/136/136`) | `unittest.TestSuite._cleanup=True` cleared test references before post-run traversal; E2E runner lacked identity extraction | Pre-run recursive `_collect_discovered_ids` + `_TrackingTextTestResult` + `loader_errors`/dup detection + E2E `--list` & verbose stdout ID parsing + Path B `--include-live --evaluate-phase1-readiness` | `scripts/run_all_tests.py`, `scripts/phase0_readiness.py` | `tests/test_runner_safety.py::test_r01_test_identity_collection_all_10_scenarios`, `::test_r01_4_and_r02_4_fresh_live_and_18_negative_mutations` | All 6 offline/regression suites + 4 E2E suites + live `7/7` record full unique `TestCase.id()`s; Path B `PASS (27/27)` (`live_integration_smoke="passed"`); Path A `PASS (27/27)` (`historical_evidence_revalidated`) | `phase-1-evidence.json#fresh_live_phase1_readiness`, `#full_phase1_readiness` | None | `VERIFIED — LIVE` + `VERIFIED — DETERMINISTIC` |
| **`R-02`** | Uncaught exceptions & incomplete reconciliation on malformed nested evidence | `existing_unit_and_api=["not_a_dict"]` → `AttributeError`; `failures=[{"bad":1}]` → `TypeError: unhashable type: 'dict'`; `harness=["bad"]` → `AttributeError` | Dict/set/membership operations ran before nested runtime type validation; parity lacked identity set checks | Added `_is_nonneg_int`, `_validate_test_id_list`, `_reconcile_unit_summary`, strict type guards in `_evaluate_regression_block`, `frozen_vs_candidate_parity`, and `classify_regression_delta`; accepted canonical `TestCase.id()` for known WS-A failure (`a0853e9`) | `scripts/phase0_readiness.py`, `scripts/run_all_tests.py` | `tests/test_runner_safety.py::test_r01_4_and_r02_4_fresh_live_and_18_negative_mutations` (all 18 required mutations) | All 18/18 mutations → structured `FAIL`, clear field diagnostic, zero uncaught exceptions | `phase-1-evidence.json#failure_first_evidence.final_targeted_pass_baseline_2073c0d8` | None | `VERIFIED — DETERMINISTIC` |
| **`R-03`** | Unsafe GC on malformed registry/meta & missing runtime `InstrumentIdentity` validation | Mixed `[valid_sha, "not-a-sha"]` → `ok` (`deleted=1`); bare SHA string → `ok` (deleted referenced orphan); missing `active_manifest_id` → `ok` (`deleted=1`); contradictory `InstrumentIdentity` accepted | Registry filtered invalid SHAs silently; GC skipped full `_validate_meta` & manifest relationship checks; dataclass skipped runtime validation | Added `_validate_reference_registry_response`, full `_validate_meta` + active/truncated/prior/present-historical relationship checks in `prune_unreferenced_snapshots` (no quarantine, Level 2 `LOCK_EX` only); shared `validate_instrument_identity_dict` enforced in `InstrumentIdentity.__post_init__` / `from_dict` / `_validate_instrument_dict` | `Trading Strategies Backtesting System/tv_cache.py`, `Trading Strategies Backtesting System/tv_symbols.py` | `TestR03GCAndInstrumentSafety::test_r03_all_11_gc_abort_and_recovery_fixtures`, `::test_r03_nested_instrument_and_symbol_cache_validation_fixtures` (18/18 fixtures) | All unsafe GC inputs abort with `deleted=[]`, `deleted_manifests=[]`, identical artifacts/pointers, zero quarantine; valid empty registry deletes eligible orphan & `v1` while bidirectional closure preserves `foreign_mid` bound to active `sha_v2` | `tests/test_phase1_hardening.py` | Production SQLite `snapshot_refs` is Phase 2 | `VERIFIED — DETERMINISTIC` |
| **`R-04`** | Post-acquisition batch wave prep could leak `ConnectionBudget` slot | Injected `split_canonical_symbol` error after `async_acquire_up_to` raised with `in_use_total=1` | Wave slicing & `split_canonical_symbol` ran before entering protective `try/finally` | Added `_prepare_batch_wave` called strictly inside immediate `try/finally` after `async_acquire_up_to`; `_start_batch` defined before clearing `active_lease` | `Trading Strategies Backtesting System/tv_provider.py` | `TestR04BatchLeaseOwnership::test_r04_all_8_post_acquisition_lease_ownership_scenarios` | All 8/8 scenarios leave `in_use_total=0` (or `stream=1, historical=0` when stream held); full-budget reacquisition & recovery batch succeed | `tests/test_phase1_hardening.py` | Native Tokio drop timing remains asynchronous (`pyo3-async-runtimes 0.29.0`) | `VERIFIED — DETERMINISTIC` |
| **`R-05`** | Prior report blurred separate 50k and 100-session fixtures | Two separate tests existed (`50,000→15,000` and `100→30→40→105→110`) | No single continuous 50,000-bar 5-generation recovery fixture | Added `TestR05CombinedFullScaleDepthRecovery` executing exact `50,000 → 15,000 → 15,010 → 50,005 (REJECT) → 50,010 (clean v4)`; corrected docstring on 100-session rapid-diagnosis fixture | `tests/test_phase1_hardening.py`, `docs/tradingview-rs/phase-1-verification-report.md` | `TestR05CombinedFullScaleDepthRecovery::test_combined_full_scale_50000_multi_generation_depth_recovery` | Passed in `2.401s` with exact expected counts, versions, rejections, bounded bypass, and prior-generation replays | `phase-1-evidence.json#r05_full_scale_50000_metrics` | None | `VERIFIED — DETERMINISTIC` |

---

## R-05 Exact 5-Generation Full-Scale Historical-Depth Results (`2.401s`, zero live calls)

| Generation | Input Rows | Finalized Rows | Bounds (UTC) | Decision | Revision / Cache Status | Dataset Ver | Content SHA-256 (prefix) | Manifest ID (prefix) | Loss Bars | Calls Δ | Prior Replay |
| :--- | ---: | ---: | :--- | :--- | :--- | :---: | :--- | :--- | ---: | :---: | :---: |
| `Gen1_original_50000_day100` | `50000` | `50000` | `1900-01-01..2036-11-22` | `PROCEED` | `clean` / `miss` | `1` | `adee98bd88c2…` | `4b5874d01ae9…` | `0` | `1` | `True` |
| `Gen2_truncated_15000_day100` | `15000` | `0` | `null` | `REJECT` | `full_refresh_depth_truncated` / `full_refresh` | `2` | `fe475860f412…` | `3d404f29b221…` | `35000` | `1` | `True` (Gen 1) |
| `Gen3_extended_15010_day110` | `25` | `15010` | `1995-10-30..2036-12-02` | `PROCEED` | `full_refresh_depth_truncated` / `tail_append` | `3` | `472afecfc47d…` | `fbd2aa5c40be…` | `35000` | `1` | `True` (Gen 1) |
| `Gen3_cache_hit_15010` | `0` | `15010` | `1995-10-30..2036-12-02` | `PROCEED` | `full_refresh_depth_truncated` / `hit` | `3` | `472afecfc47d…` | `fbd2aa5c40be…` | `35000` | `0` | `True` |
| `Gen4_incomplete_50005_day105_rejected` | `50005` | `0` | `null` | `REJECT` (`HISTORY_DEPTH_LOSS`) | `rejected_incomplete_full_refresh` / `full_refresh` | `1` | `null` | `null` | `0` | `1` | `True` (Gen 3) |
| `Gen4_bounded_bypass_day105_110` | `6` | `6` | `2036-11-27..2036-12-02` | `PROCEED` | `bounded_refresh_not_cached` / `bypass` | `1` | `null` | `null` | `0` | `1` | `True` |
| `Gen5_complete_50010_day110_recovered` | `50010` | `50010` | `1900-01-01..2036-12-02` | `PROCEED` | `clean` / `full_refresh` | `4` | `2967e92bb450…` | `bef77e7014b3…` | `0` | `1` | `True` (Gen 1, 3) |
| `Gen5_cache_hit_50010` | `0` | `50010` | `1900-01-01..2036-12-02` | `PROCEED` | `clean` / `hit` | `4` | `2967e92bb450…` | `bef77e7014b3…` | `0` | `0` | `True` |

---

## Test Identity Reconciliation (`d818bf07`, Path B + Path A)

| Suite | Discovered | Executed | Unique Discovered IDs | Unique Executed IDs | Passed | Failed | Errors | Skipped | Unexpected Diff |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `phase0_offline_contracts` (4 files) | `67` | `67` | `67` | `67` | `67` | `0` | `0` | `0` | None |
| `phase1_offline_contracts` (2 files) | `45` | `45` | `45` | `45` | `45` | `0` | `0` | `0` | None |
| `frozen-v3` WS-A `existing_unit_and_api` | `136` | `136` | `136` | `136` | `135` | `1` | `0` | `0` | Exact known SPY shadow ID |
| `frozen-v3` WS-B `existing_unit_and_api` | `136` | `136` | `136` | `136` | `136` | `0` | `0` | `0` | None |
| `candidate` WS-A `existing_unit_and_api` | `136` | `136` | `136` | `136` | `135` | `1` | `0` | `0` | Exact match to `frozen-v3` |
| `candidate` WS-B `existing_unit_and_api` | `136` | `136` | `136` | `136` | `136` | `0` | `0` | `0` | Exact match to `frozen-v3` |
| `e2e_4tier` (frozen & candidate, WS-A & WS-B) | `89` | `89` | `89` | `89` | `89` | `0` | `0` | `0` | Exact match across all 4 |
| `live_tv_integration` (Path B fresh-live) | `7` | `7` | `7` | `7` | `7` | `0` | `0` | `0` | All 7 mandatory IDs present |

Fresh live structured capture (`4ea74243`, production-identical `live_verified_production_fingerprint=c974ee0802b5d75c2cd6d3a47bfcc261a8e46b19838dd6558886cb9fa5e559cb`):
- `AMEX:SPY` 5Y: `1252` rows (`2021-12-23T14:30:00Z..2026-12-18T14:30:00Z`), `PROCEED`, `prodata`, `reached_from`, `effective_session_type=null`, `unverified_upstream_request_only`, cold `1` → hit `1` → refresh `2`, `sha=091f6cc7cfe3…`, `mid=cef8a4d8bc34…`, `fetched=2026-12-22T04:41:18.892023+00:00`, `4/4` cross-identity rejections `true`.
- Representative assets (`PROCEED`, hit `0` extra reqs, exact replay, `original_provenance_preserved=true`): `NASDAQ:AAPL` (`62`, `dividends`, `mid=2072bacc7cca…`), `COINBASE:BTCUSD` (`89`, `none`, `mid=74cf7783e822…`), `BINANCE:BTCUSDT` (`89`, `none`, `mid=87096727e515…`), `FX_IDC:EURUSD` (`63`, `dividends`, `mid=c36ec9fd8e0f…`).
- FX completed weeks (`5/5` replay matches `mon/tue/fri/mon_thu/full_week`, `0` unexpected reqs): `winter_2025_01` (`mid=e35dab16be4c…`), `summer_2025_07` (`mid=e68d44f22b78…`).

**Both Unified Readiness Verdicts (`d818bf07`, superseded by `ab4a38c` below):**
- **Path B Fresh-live (`LIVE_TV_TESTS=1 --evaluate-phase1-readiness --include-live`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="passed"` (`newly_obtained_final_pass`).
- **Path A Historical-evidence (`--evaluate-phase1-readiness`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="historical_evidence_revalidated"`.

---

## Final Residual Phase 1 Corrections (`R-02A` & `R-03A`, `ba0ba465..ab4a38c`)

Pre-fix reproductions were executed against a clean `git archive ba0ba465` (`phase-1-evidence.json#failure_first_evidence.r02a_r03a_baseline_ba0ba465`). Post-fix results were executed directly on `ab4a38c44931b8d9bad3c56a4109234b6504d8e3` (tree `7d7d585457bc9af13a02813941d99d2b9e154cfa`).

| ID | Priority | Original Defect | Pre-Fix Reproduction (`ba0ba465`) | Root Cause | Actual Correction | Changed Source Locations | Regression Test Identities | Observed Post-Fix Result | Evidence Location | Final Classification |
| :--- | :---: | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`R-02A`** | P1 | Outcome identity lists validated mainly by type/length; per-file discovery IDs not cross-reconciled | Swapped `failed_test_ids`/`passed_test_ids`, unexecuted ID in `passed_test_ids`, swapped `per_file_discovered_ids`, and missing `per_file_discovered_ids` all returned `ok=True, probs=[]` | `_reconcile_unit_summary` treated outcome lists as optional length checks and lacked partition, disjointness, detail-pair, and per-file module/union checks | Added `_FQ_TEST_ID_RE`, `_TEST_FILE_NAME_RE`, `EXPECTED_EXISTING_UNIT_FILES`, `_validate_detail_pairs`, `require_fq=True`, mandatory 6-bucket outcome partition/exclusivity/unexecuted checks, exact correspondence with `failures`/`failures_detail`/`errors_list`/`errors_detail`/`skipped_list`, full `per_file_discovered_ids` validation (`exact_files=True`, counts, `tests.<stem>.` prefix, cross-file uniqueness, union == `discovered_test_ids`), updated all 4 Phase 1 call sites, and added `passed_test_ids`/`failed_test_ids` parity checks | `scripts/phase0_readiness.py` (`fddd3e2`) | `tests/test_runner_safety.py::TestUnifiedRunnerSafety::test_r02a_outcome_and_per_file_identity_reconciliation_all_18_cases` (all 18 cases + Path A/B live mutations + CLI nonzero exit) | All invalid mutations produce structured `FAIL` with diagnostic and zero uncaught exceptions; valid WS-B pass and WS-A known-failure inventories pass; Phase 0 offline `68/68` | `phase-1-evidence.json#failure_first_evidence.r02a_r03a_baseline_ba0ba465`, `#fresh_live_phase1_readiness`, `#full_phase1_readiness` | `VERIFIED — DETERMINISTIC` |
| **`R-03A`** | P0 | `_SHA256_RE` used `^[0-9a-f]{64}$` with `.match()`, accepting trailing `\n` and allowing GC to delete referenced historical snapshots | `_is_sha64(valid+"\n")` returned `True`; `_validate_reference_registry_response([valid+"\n"])` accepted it; `prune_unreferenced_snapshots` returned `status="ok"` and deleted referenced `v1` Parquet blob & manifest (`deleted_count=2`, `deleted_manifests_count=2`, `v1_parquet_exists_after_gc=False`) | Python regex `$` matches immediately before trailing `\n`; direct `.match()` duplicated helper; GC did not pre-validate snapshot stems/symlinks; replay validated after lock acquisition | Tightened `_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z", re.ASCII)` and `_is_sha64` (`len == 64 and fullmatch`); replaced all 5 direct `.match()` calls with `_is_sha64` (zero remaining `.match(` on `_SHA256_RE`); validated manifest envelope ID; moved replay SHA/manifest checks before lock/data access in `_replay_with_manifest` & `get_ohlcv`; pre-validated `snapshots_dir/*.parquet` stems/symlinks before any GC deletion | `Trading Strategies Backtesting System/tv_cache.py` (`ab4a38c`) | `tests/test_phase1_hardening.py::TestR03AStrictSHA256AndDestructiveGCSafety::test_r03a_sha256_22_case_validation_matrix`, `::test_r03a_all_13_gc_replay_and_registration_integration_fixtures` | All 21 malformed SHA inputs rejected (only valid 64 lowercase ASCII hex accepted); all unsafe GC fixtures abort with `deleted=[]`, `deleted_manifests=[]`, intact inventories/hashes/pointers, zero quarantine, and replayable data; valid SHA-only/manifest-only refs protect & empty registry deletes eligible orphan/`v1`; Phase 1 offline `47/47` | `phase-1-evidence.json#failure_first_evidence.r02a_r03a_baseline_ba0ba465`, `#phase_1b_live_integration` | `VERIFIED — LIVE` + `VERIFIED — DETERMINISTIC` |

### Final Test Identity Reconciliation (`ab4a38c`, Path B + Path A)

| Suite | Discovered | Executed | Unique Discovered IDs | Unique Executed IDs | Passed | Failed | Errors | Skipped | Status / Delta |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `phase0_offline_contracts` (4 files) | `68` | `68` | `68` | `68` | `68` | `0` | `0` | `0` | `passed` (exit `0`) |
| `phase1_offline_contracts` (2 files) | `47` | `47` | `47` | `47` | `47` | `0` | `0` | `0` | `passed` (exit `0`) |
| `frozen-v3` WS-A `existing_unit_and_api` | `136` | `136` | `136` | `136` | `135` | `1` | `0` | `0` | Exact known SPY shadow ID |
| `frozen-v3` WS-B `existing_unit_and_api` | `136` | `136` | `136` | `136` | `136` | `0` | `0` | `0` | `passed` |
| `candidate` WS-A `existing_unit_and_api` | `136` | `136` | `136` | `136` | `135` | `1` | `0` | `0` | Exact match to `frozen-v3` |
| `candidate` WS-B `existing_unit_and_api` | `136` | `136` | `136` | `136` | `136` | `0` | `0` | `0` | Exact match to `frozen-v3` |
| `e2e_4tier` (frozen & candidate, WS-A & WS-B) | `89` | `89` | `89` | `89` | `89` | `0` | `0` | `0` | Exact match across all 4 |
| `live_tv_integration` (Path B fresh-live, `51.838s`) | `7` | `7` | `7` | `7` | `7` | `0` | `0` | `0` | All 7 mandatory IDs present |

### Fresh Live Capture (`ab4a38c`, `live_verified_production_fingerprint=2c4c9ce8ac88ceef1eef3c7e10a036e3128210d162f663efc2ae8a9262394e26`)

- **`AMEX:SPY` 5Y (`2021-12-25..2026-12-21`):** `1252` rows (`2021-12-27T14:30:00+00:00..2026-12-21T14:30:00+00:00`), `PROCEED`, `prodata`, `reached_from`, `effective_session_type=null`, `unverified_upstream_request_only`, cold `1` → subwindow hit `1` → refresh `2`, `sha=5ec6c69d960b…`, `mid=504a0524a5bd…`, `original_fetched_at_utc=2026-12-22T05:27:39.885357+00:00`, `original_provenance_preserved=true`, `dataset_version` `1 -> 1`, `4/4` cross-identity rejections `true`.
- **Representative assets (all `PROCEED`, hit `0` extra reqs, exact replay, `original_provenance_preserved=true`):** `NASDAQ:AAPL` (`64`, `XNAS`, `USD`, `dividends`, `sha=1d055ee32af0…`, `mid=6379638dd65a…`), `COINBASE:BTCUSD` (`91`, `CRYPTO_24_7`, `USD`, `none`, `sha=5b2af8d53bfa…`, `mid=4ad01a3c1d97…`), `BINANCE:BTCUSDT` (`91`, `CRYPTO_24_7`, `USDT`, `none`, `sha=7bb12023c077…`, `mid=321dc9da93bb…`), `FX_IDC:EURUSD` (`65`, `FX_24_5`, `USD`, `dividends`, `sha=cbbe1fec9f5c…`, `mid=2d03a9a89cce…`).
- **Completed FX weeks (`FX_IDC:EURUSD`, `5/5` replay matches `mon/tue/fri/mon_thu/full_week`, `0` unexpected reqs):** `winter_2025_01` (`sha=0916c4217e5e…`, `mid=05885c9b2fb2…`), `summer_2025_07` (`sha=823836b64ee7…`, `mid=7241444a7a7b…`).

**Final Unified Readiness Verdicts (`ab4a38c`):**
- **Path B Fresh-live (`LIVE_TV_TESTS=1 --evaluate-phase1-readiness --include-live`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="passed"`.
- **Path A Historical-evidence (`--evaluate-phase1-readiness`):** **`PASS (27/27 checks)`**, exit `0`, `live_integration_smoke="historical_evidence_revalidated"`.
