# Phase 1 Verification Report — Hardened `tradingview-rs` Data Foundation

> **Date:** 2026-12-22 UTC  
> **Branch:** `codex/tradingview-rs-migration`  
> **Frozen `v3` base:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612`  
> **Upstream pin (read-only):** `tradingview-rs==0.4.7` (Rust core `0.5.0`) @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`  
> **Final tested execution candidate:** `4d71c4ccd32adbb1d4f1f1bbec4e4f533d99b952` (production modules last changed at `1539b057d5f1e27fea14588ba91970f5398c07d8`)  
> **Execution source fingerprint:** `05010acd747042ff6e076ed3f25daae4439a98bce63c9135a9d2021273a4def0`  
> **Final Recommendation:** **`GO FOR PHASE 2 REVIEW`**  
> **Phase 2 started:** `false` (stopped strictly before Phase 2 consumer migration)

Evidence artifacts: [phase-1-evidence.json](phase-1-evidence.json) · [phase-1a-verification-record.md](phase-1a-verification-record.md) · [phase-0-evidence.json](phase-0-evidence.json) · [approved_wheels.json](approved_wheels.json) · [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md)

---

## 1. Executive summary and readiness recommendation

**Recommendation: `GO FOR PHASE 2 REVIEW`.**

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
| Upstream `tradingview-rs` | `5794fe4a6f0cfc94383d588f59a389b2ab193389` | Read-only upstream checkout on `main` |

All prior Phase 0 and Phase 1 commits were preserved unmodified (no amend, rebase, squash, reset, push, merge, or PR).

---

## 3. Initial and final Git states

- **Starting state:** Branch `codex/tradingview-rs-migration` @ `d50bce8f1b43726daec1138384a016217363353d`; `v3` @ `5bd22a699ab1e949c88b849160f8eb82bbf6f612`; upstream `tradingview-rs` clean on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`.
- **Final execution state:** Branch `codex/tradingview-rs-migration` @ `4d71c4ccd32adbb1d4f1f1bbec4e4f533d99b952` (plus final docs-only commit updating the 4 self-referential documentation files, leaving `execution_source_fingerprint` identical).
- **Upstream repository:** Unmodified, clean on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`.
- **Original `v3` branch:** Unmodified @ `5bd22a699ab1e949c88b849160f8eb82bbf6f612`.
- **Zero unauthorized modifications:** No consumer files (`pipeline.py`, `backtester.py`, `strategy.py`, `Market_Regime_Prediction/*`, `web/*`, `scripts/fetch_data.py`, `TradingNotebook.ipynb`), datasets, SQLite files, `.venv/`, or `docs/tradingview-rs/phase-0-*` files were touched.

---

## 4. Complete file-change inventory

Files modified/added during this hardening pass (`d50bce8f..4d71c4c`, plus 4 docs committed after):
- Production modules (authorized Phase 1 foundation):
  - `Trading Strategies Backtesting System/market_calendar.py` (`551` lines)
  - `Trading Strategies Backtesting System/tv_symbols.py` (`762` lines)
  - `Trading Strategies Backtesting System/tv_provider.py` (`1642` lines)
  - `Trading Strategies Backtesting System/tv_cache.py` (`2842` lines)
- Verification infrastructure & tests:
  - `scripts/phase0_probes.py`
  - `scripts/phase0_readiness.py` (`1805` lines)
  - `scripts/run_all_tests.py` (`1206` lines)
  - `tests/test_runner_safety.py`
  - `tests/test_tv_provider_and_cache.py`
  - `tests/test_phase1_hardening.py` (new, `1316` lines)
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
| `A-05` | Candidate source fingerprint & pending overlays | Strengthened by `H-02`: recomputed independently from Git tree + overlays, plus non-circular `execution_source_fingerprint` verified with `git status --porcelain=v1 -z`. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-06` | Full WS-A/B + E2E + 5-harness regression delta | Fresh `frozen-v3` (`5bd22a69`) vs `candidate` (`4d71c4c`) both confirm `has_new_regression: false` with exact M2/M3/WS-A matchers. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-07` | Independent expected-session computation on empty responses | Verified in `tests/test_runner_safety.py` & `tests/test_tv_provider_and_cache.py` across `XNYS`/`CRYPTO_24_7`/`FX_24_5`. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-08` | Consecutive missing runs on ordered expected-session index | Verified across weekend/holiday spans in `market_calendar.py` & `evaluate_coverage`. | `IMPLEMENTED AND VERIFIED — OFFLINE` |
| `A-09` | DST-aware `America/New_York` `17:00 ET` FX daily boundary | Verified offline (EST `22:00Z`, EDT `21:00Z`/`22:00Z`, DST switches) and live (winter `2025-01` & summer `2025-07` — TV emits `22:00:00Z` in both seasons). | `IMPLEMENTED AND VERIFIED — LIVE` |
| `A-10` | Downgrade JPM revenue claim to `unresolved_revenue_definition` | Preserved in [phase-1a-verification-record.md](phase-1a-verification-record.md) & `phase-1-evidence.json` (`0/8` JPM rev; deferred to Phase 4 eligibility policy). | `HISTORICAL EVIDENCE REVALIDATED` |
| `A-11` | Vintage-independent SEC filing selection | Revalidated from Phase 1A (`34/48` orig & latest corroborated; `AAPL` rev `6/8`, EPS `6/8`, equity `8/8`; `JPM` rev `0/8`, EPS `6/8`, equity `8/8`). | `HISTORICAL EVIDENCE REVALIDATED` |
| `A-12` | Preserve Phase 0 evidence, Baseline A (`313/313`), 11 protected files | `docs/tradingview-rs/phase-0-*` untouched; Baseline A freshly verified `313/313` in both venvs; `11/11` protected files identical. | `IMPLEMENTED AND VERIFIED — OFFLINE` |

---

## 7. Readiness evaluator and negative verification

`scripts/phase0_readiness.py` + `scripts/run_all_tests.py --evaluate-phase1-readiness` compose one reproducible 8-category gate:

| Category | Status on `4d71c4c` | Origin |
| :--- | :--- | :--- |
| `frozen_v3_regression` | `passed` | Freshly executed against `5bd22a69` |
| `candidate_regression` | `passed` | Freshly executed against `4d71c4c` |
| `phase0_offline_contracts` | `passed` | Freshly executed (`64/64`, `0` skipped) |
| `phase1_offline_contracts` | `passed` | Freshly executed (`31/31`, `0` skipped) |
| `live_integration_smoke` | `historical_evidence_revalidated` | Live `7/7 OK` run on `1539b05` (zero prod diff to `4d71c4c`) |
| `phase0_empirical_matrix_revalidated` | `historical_evidence_revalidated` | Preserved `phase-0-evidence.json` + live Git ancestry |
| `phase1_live_and_baseline_verification` | `historical_evidence_revalidated` | SPY 5Y, 4 assets, FX weeks (`1539b05`), SEC vintage, Baseline A `313/313` |
| `protected_files_and_provenance` | `passed` | Live disk SHA-256 check (`11/11`) + wheel pin + preflight |

Negative tests in `tests/test_runner_safety.py` (`test_h01_h02_h03_hardening_negative_regressions` and `test_evaluate_phase1_readiness_positive_and_negative`) verify rejection of:
- Non-dict JSON roots (`[]`, `null`), malformed nested identity/session/depth/teardown types, non-list `acknowledged_contract_changes`.
- Tampered `candidate_snapshot_fingerprint`, `pending_file_hashes`, `execution_source_fingerprint`, and nonexistent Git commit SHAs.
- Tampered `roc_auc_values`, `spy_5y.cross_identity_replay_rejected = False`, missing `test_phase1_hardening.py` in `per_file_discovered`, and missing Phase 1 file in default runner.
- Non-matching M2 (`line 99`, extra `SyntaxError`) and M3 (`failures=2`, wrong test name, wrong AUC) failure signatures.
- **Bug caught & fixed during gate execution (`4d71c4c`):** `_git_output` stripped leading whitespace from `git status --porcelain`, turning `" M docs/..."` into `"ocs/..."` and falsely failing doc-exclusion checks. Replaced with `git status --porcelain=v1 -z` in both `scripts/phase0_readiness.py` and `tests/test_runner_safety.py`.

---

## 8. Frozen versus candidate comparison

| Suite / Metric | Frozen `v3` (`5bd22a69`) | Candidate (`4d71c4c`) | Delta |
| :--- | :--- | :--- | :--- |
| WS-A unit/API (`136`) | `135/136` (known `data/SPY.csv` shadow) | `135/136` (same exact failure) | `0` new |
| WS-B unit/API (`136`) | `136/136` passed | `136/136` passed | `0` new |
| 4-tier E2E (WS-A & WS-B) | `passed` | `passed` | `0` new |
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

---

## 15. Cache identity and immutable storage

- Immutable Parquet blobs: `snapshots/ohlcv/<content_sha256>.parquet` (content-addressed deduplication).
- Immutable self-hashed manifests: `snapshots/manifests/<manifest_id>.json` binding `content_sha256` to logical identity (`canonical_symbol`, `interval`, `effective_adjustment`, `requested_session_type`, `dataset_version`, `instrument`, `fetched_at_utc`, session verification fields, pagination, coverage).
- Identical Parquet bytes published under two distinct logical keys replay independently by manifest without cross-contamination (`H-04`).
- Cross-symbol, cross-adjustment, cross-session, cross-interval, and cross-version replays all raise `SnapshotIdentityMismatchError`.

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

---

## 17. Corporate-action refresh and depth protection

- Centralized `_validate_candidate_publication` gates cold misses, backfills, tail appends, and full refreshes; `allow_partial_history=True` never weakens durability.
- Rejected tail append or full refresh leaves prior valid active pointer untouched and returns an empty `DataFrame` with `snapshot_sha256=None` and `prior_unrevised_snapshot_sha256` pointing to the preserved snapshot (reproduced failure-first on `d50bce8f`).
- Exact overlap rule: `>= 50%` missing overlap triggers full refresh (`10/20` triggers, reproduced failure-first on `d50bce8f` where `10/20` returned `WITHIN_TOLERANCE`).
- Volume denominator: `max(|v_c|, |v_f|)` verified at `0.99%` (no trigger), `1.00%` (boundary with `+1e-12` IEEE-754 guard), and `1.01%` (triggers).
- Depth protection detects equal-row-count and greater-row-count earlier-history loss, interior loss, and trailing loss; `_is_consistent_depth_truncation` requires `pagination_stop in ("bar_limit", "max_pages", "no_more_data")` and zero interior/trailing losses.
- True synthetic **`50,000 → 15,000`** depth-truncation test verifies truncated state entry, rejection of pre-truncation requests, tail append persistence keeping truncated state intact, and full recovery clearing truncation state only when full span returns.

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

---

## 19. Acquisition provenance and historical replay

- Cache hits and manifest replays preserve original `fetched_at_utc`, `dataset_version`, `original_first_utc`, `original_last_utc`, and `original_row_count` strictly distinct from `accessed_at_utc`.
- Session provenance reports `sent_session_type="extended"`, `effective_session_type=None`, `session_verification_status="unverified_upstream_request_only"` when upstream cannot verify session content.
- `replay_snapshot` verified numerically identical (`pd.testing.assert_frame_equal(..., check_freq=False)`) both offline and live across SPY 5Y, 4 representative assets, and winter/summer FX subwindows.

---

## 20. Deterministic test inventory

| Suite / File | Tests | Passed | Skipped | Exit | Key Scope |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `phase0_offline_contracts` (`4` files) | `64` | `64` | `0` | `0` | `test_tv_contract.py`, `test_legacy_regression_baselines.py`, `test_runner_safety.py` (incl. `evaluate_phase1_readiness` pos/neg), `test_streaming_failure_paths.py` |
| `phase1_offline_contracts` (`2` files) | `31` | `31` | `0` | `0` | `test_tv_provider_and_cache.py` (`16` methods) + `test_phase1_hardening.py` (`15` methods covering `H-04`–`H-13`, incl. 4-process MP stress, crash-before-meta, FX extension & Sunday `end_date` regressions) |
| Baseline A (`.venv` & `.venv-tv-migration`) | `313` each | `313` each | `0` | `0` | Immutable legacy `LEGACY:SPY_5Y` regression + 4 exact ROC-AUC checks |

Failure-first evidence captured against clean `git archive d50bce8f` (saved inside [phase-1-evidence.json](phase-1-evidence.json) under `failure_first_evidence`): reproduced `H-03` (56 errors returning `passed`), `H-04` (SPY→AAPL cross-symbol replay), `H-05` (`10/20` `WITHIN_TOLERANCE` + rejected tail overwriting active SHA), `H-06` (FX Monday returning Tuesday `22:00Z` + stale no-end `PROCEED`), `H-07` (`cache_only=True` triggering HTTP search), `H-10` (stream starving 4-wide batch), and `H-11` (raw secret leaking via `__cause__` traceback).

---

## 21. Live integration results

Executed with `LIVE_TV_TESTS=1` (anonymous access, pinned `tradingview-rs==0.4.7`, disposable temp cache roots ONLY) on commit `1539b05` (zero production diff to `4d71c4c`):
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

All `11/11` protected files verified identical (`0` mismatches) pre-pass, post-`1539b05`, and post-`4d71c4c`:
- `Trading Strategies Backtesting System/SPY_5_years` (`115777` bytes, `b064ed66...`)
- `data/SPY.csv` (`122043`), `data/AAPL.csv` (`118423`), `data/AMZN.csv` (`114283`), `data/NVDA.csv` (`119382`), `data/GOOGL.csv` (`521624`), `data/TSLA.csv` (`112524`)
- `data/runs.db` (`18366464`), `data/runs.db-wal` (`4206552`), `data/runs.db-shm` (`32768`)
- `.venv/pyvenv.cfg` (`517`)

All live tests and cache experiments ran strictly inside `tempfile.TemporaryDirectory` roots; zero production cache entries were created in `data/`.

---

## 25. Upstream limitations and unresolved assumptions

1. **12 unsupported TTM fundamental registry combos** (`return_on_equity`, `total_debt`, `total_equity` × `{NASDAQ:AAPL, NYSE:JPM}` × `{2000, 5000}`) — `VERIFIED UPSTREAM LIMITATION`.
2. **`Interval.ThreeHours` mapping defect** — blacklisted in `tv_provider.py` — `VERIFIED UPSTREAM LIMITATION`.
3. **Extended-hours session verification** — upstream does not echo effective session type; honestly tagged `unverified_upstream_request_only` with `effective_session_type=None` — `VERIFIED UPSTREAM LIMITATION`.
4. **Rust batch internal retry** (`crates/tradingview/src/historical/batch.rs`) — retries once per symbol on fresh connection inside Tokio worker below Python outer retry cap — `VERIFIED — SOURCE`.
5. **JPM `total_revenue` definition** — `unresolved_revenue_definition` (`0/8` vs SEC supplement); deferred to Phase 4 — `PARTIALLY VERIFIED` (non-blocking for Phase 2).
6. **Non-macOS-arm64 platforms** — Linux/Windows wheels not built or tested — `NOT TESTED` (non-blocking for local macOS arm64 Phase 2).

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

To revert the entire hardening pass without touching Phase 0/1A/1B history, check out `d50bce8f1b43726daec1138384a016217363353d` on a separate branch (never force-reset `codex/tradingview-rs-migration` or touch `v3`).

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
| *(docs commit)* | `docs(data): record corrected Phase 1 verification and readiness evidence` |

---

## 30. Proposed Phase 2 scope and remaining approval gates

**Phase 2 has NOT been started.** Upon explicit user approval after independent audit, Phase 2 covers:
- Complete **daily** consumer migration from `yfinance` to `tv_provider.py` + `tv_cache.py` + `tv_symbols.py`: `DataPipeline`, `backtester.py`, `scripts/fetch_data.py` (`--out-dir` & Revision 3 flags), `web/backend/engine.py`, `web/backend/app.py` (symbol-search API), `web/backend/history.py` (WAL-safe backup & `snapshot_refs` SQLite migration + `legacy_unknown` classification for pre-migration runs), React autocomplete, and `TradingNotebook.ipynb`.
- Capture **Baseline B** (primary migrated TradingView regression baseline on freshly fetched `AMEX:SPY`) while preserving **Baseline A** (`LEGACY:SPY_5Y`) intact.
- Keep `yfinance` temporarily solely for isolated legacy comparison until Phase 7 removal.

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
