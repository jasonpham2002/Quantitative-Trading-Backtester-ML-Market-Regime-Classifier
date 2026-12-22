# QuantBacktester — Phase 2 Verification Report (Full Daily `tradingview-rs` Migration)

**Overall Verdict:** `PHASE 2 INCOMPLETE — REVIEW REQUIRED`

> **Reason Phase 2 is honestly marked INCOMPLETE:** Every Phase 2A/2B production feature, source fingerprint, Baseline A (dual venv `313/313`), Baseline B (`AMEX:SPY` `1,254/1,254`), Phase 1 offline (`47/47`), candidate isolated regression (`137/137` WS-A & WS-B, `89/89` E2E, `has_new_regression=false`), frontend build (`tsc` + `vite build`), isolated Playwright Chromium smoke (`7/7`), live integration (`7/7`), bounded live symbol search + engine smoke, and upstream read-only check **PASSED**. However, during the planning turn (`task-2434`), importing unguarded `tests/test_v2_features.py` before commit `0dc5197` added `QUANT_RUNS_DB_PATH` isolation triggered the real additive SQLite Migration v1 (`v1_provenance_and_snapshot_refs`) against `data/runs.db` after creating an intact WAL-safe backup (`data/runs.db.pre_v1.20261222T071633978371Z.bak`, `79/79` rows preserved, zero data loss). Per strict non-overwrite policy, `data/runs.db` was **not** overwritten or restored. Consequently, the fail-closed readiness gate reports **15/18 PASS, 3/18 FAIL**, with all 3 failing checks attributable solely to the `data/runs.db` / `-wal` / `-shm` SHA-256 change.

---

## 1. Executive verdict

- **Verdict:** `PHASE 2 INCOMPLETE — REVIEW REQUIRED` (`BLOCKED` solely on user review/sign-off for the accidental `data/runs.db` v1 migration incident; zero functional/regression failures).
- **Phase 2A (D-01):** `VERIFIED — OFFLINE` — committed separately at `2ff7411afb61d141db0dae476dddb41daa28dd38`, Phase 1 readiness gate `27/27 PASS`.
- **Phase 2B implementation:** `VERIFIED — SOURCE`, `VERIFIED — OFFLINE`, `VERIFIED — LIVE`, `VERIFIED — BROWSER`.
- **Phase 3 started:** **No** (`phase3_started: false`).
- **Protected-file incident:** `BLOCKED` — 8/11 protected files byte-identical to Phase 0; `data/runs.db`, `data/runs.db-wal`, `data/runs.db-shm` changed due to unguarded import-time migration during `task-2434` (`2026-12-22T07:16:33.978371Z`). Full zero-data-loss forensic proof is in Sections 16 and 27.

---

## 2. Starting and ending repository state

| Item | Value | Status |
|---|---|---|
| Primary repository | `/Users/jasonpham/PycharmProjects/QuantBacktester` | `VERIFIED — SOURCE` |
| Active branch | `codex/tradingview-rs-migration` | `VERIFIED — SOURCE` |
| Frozen original branch | `v3` @ `5bd22a699ab1e949c88b849160f8eb82bbf6f612` | `VERIFIED — SOURCE` |
| Starting HEAD (pre-Phase 2) | `475bcd418829fc0af2f728c5c7669e786b8cec12` | `VERIFIED — SOURCE` |
| Final execution candidate SHA | `0dc519756cbb697abc41dc1aaa6b39fd0a318f8f` | `VERIFIED — SOURCE` |
| Final candidate Git tree SHA | `49504b06364a8d90aaf7b68c274ded20ea72cdc9` | `VERIFIED — SOURCE` |
| Upstream repo | `/Users/jasonpham/tradingview-rs/tradingview-rs` (`main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`, clean) | `VERIFIED — SOURCE` |
| Migration venv | `.venv-tv-migration` (CPython `3.14.7`, `tradingview-rs 0.4.7`, no Polars) | `VERIFIED — OFFLINE` |
| Legacy venv | `.venv` (untouched; `.venv/pyvenv.cfg` SHA-256 matches Phase 0) | `VERIFIED — OFFLINE` |
| Untracked working-tree files | `data/runs.db.pre_v1.20261222T071633978371Z.bak`, `-shm`, `-wal` (intentionally preserved, never staged) | `VERIFIED — SOURCE` |

---

## 3. Commit ancestry and complete Phase 2 commit list

All commits sit linearly on `codex/tradingview-rs-migration` descending from frozen `v3` (`5bd22a6`) through Phase 0 (`0fd4569` → `edf7f6f` → `ed33788`), Phase 1 (`1c2db8f` → `d50bce8` → ... → `475bcd4`):

| Commit | Scope |
|---|---|
| `2ff7411afb61d141db0dae476dddb41daa28dd38` | `docs(phase1): reconcile D-01 evidence provenance metadata` (Phase 2A, docs-only) |
| `bbeb948` | `feat(data): migrate DataPipeline and engine daily routing to tradingview-rs` |
| `6e7c8e0` | `feat(data): migrate sweep, walk-forward, fetch_data CLI, and notebook to TradingView` |
| `ccddced` | `feat(history): add SQLite v1 migration, WAL-safe backup, and atomic snapshot_refs` |
| `1ef6728` | `feat(api): add symbol search, health, strict validation, provenance, and SPA containment` |
| `5382762` | `feat(frontend): add TradingView symbol search, daily controls, provenance, and replay UI` |
| `dd49d83` | `test(phase2): add Baseline B fixture, daily migration tests, and Phase 2 readiness gate` |
| `dfa4972` | `fix(phase2): preserve legacy venv Baseline A imports and frozen-v3 math provenance` |
| `0dc519756cbb697abc41dc1aaa6b39fd0a318f8f` | `fix(phase2): align legacy v2 tests to LEGACY:SPY_5Y and isolate Phase 2 suite from existing-only runner` (final execution candidate) |
| *(docs commit)* | `docs(phase2): add Phase 2 verification evidence and report (incomplete due to runs.db incident)` |

No prior Phase 0/1 history was rewritten, rebased, amended, squashed, merged, or pushed.

---

## 4. D-01 original discrepancies and verified corrections

`VERIFIED — OFFLINE` — Commit `2ff7411afb61d141db0dae476dddb41daa28dd38` (docs-only) reconciled stale references in `docs/tradingview-rs/phase-1-evidence.json` and appended an addendum to `docs/tradingview-rs/phase-1-verification-report.md`:

- `generated_at_utc` reconciled from `2026-12-22T04:46:54.601460+00:00` to `2026-12-22T05:28:40.614504+00:00` (with `d01_reconciled_at_utc` recorded separately).
- `evidence_metadata.candidate_execution_commit`, `evidence_metadata.live_verification_commit`, `phase_1b_live_integration.live_verification_commit`, and `evidence_metadata.production_modules_last_commit` updated from stale `d818bf07…` / `96fcbdf2…` to verified Phase 1 execution candidate `ab4a38c44931b8d9bad3c56a4109234b6504d8e3` (tree `7d7d585457bc9af13a02813941d99d2b9e154cfa`).
- `evidence_metadata.evidence_origin_note` updated to reflect actual verified counts: Phase 0 offline `68/68`, Phase 1 offline `47/47`, live `7/7`, dual Baseline A `313/313`, dual readiness `27/27`.

---

## 5. Phase 2A readiness result

`VERIFIED — OFFLINE` — Immediately after committing `2ff7411`, executed:

```bash
.venv-tv-migration/bin/python scripts/run_all_tests.py \
  --evaluate-phase1-readiness \
  --evidence docs/tradingview-rs/phase-0-evidence.json \
  --phase1-evidence docs/tradingview-rs/phase-1-evidence.json
```

Result: **exit `0`**, **`PASS (27/27 checks)`**. All Phase 2A prerequisites passed before Phase 2B edits began.

---

## 6. Architecture preservation

`VERIFIED — SOURCE` — Zero parallel providers, caches, databases, or frameworks were introduced. All four Phase 1 modules (`market_calendar.py`, `tv_symbols.py`, `tv_provider.py`, `tv_cache.py`) are reused directly through shared lazy singletons (`get_shared_resolver`, `get_shared_provider`, `get_shared_cache`) in `Trading Strategies Backtesting System/pipeline.py`. All 5 frozen-v3 math/ML modules (`backtester.py`, `strategy.py`, `preprocessing_pipeline.py`, `LogisticRegression.py`, `ensemble_models.py`) remain byte-for-byte identical to `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (verified by `tests/test_legacy_regression_baselines.py::test_source_provenance_matches_frozen_v3_on_current_repo`).

---

## 7. Historical-data consumer inventory and migration status

| Consumer | Status | Evidence |
|---|---|---|
| `Trading Strategies Backtesting System/pipeline.py` | Migrated to `MarketDataCache` / `TradingViewProvider` (no `yfinance` fallback) | `VERIFIED — OFFLINE`, `VERIFIED — LIVE` |
| `Trading Strategies Backtesting System/engine.py` | Routed through `pipeline.get_shared_cache()` + `load_dataset_with_provenance()`; legacy CSVs isolated under `LEGACY:SPY_5Y` / `LEGACY_CSV:*` | `VERIFIED — OFFLINE`, `VERIFIED — LIVE` |
| `Trading Strategies Backtesting System/sweep.py` | Propagates daily controls, single-snapshot pinning, `data_provenance` | `VERIFIED — OFFLINE` |
| `Trading Strategies Backtesting System/walk_forward.py` | Propagates daily controls, single-snapshot pinning, `data_provenance` | `VERIFIED — OFFLINE` |
| `scripts/fetch_data.py` | Migrated to `MarketDataCache` + `HistoricalBatch`, `--out-dir` safe export; `--with-fundamentals`/`--with-calendar` rejected exit `2` (Phase 4) | `VERIFIED — OFFLINE` |
| `Trading Strategies Backtesting System/TradingNotebook.ipynb` | Ch. 1 updated, Cell 3 preserved (`LEGACY:SPY_5Y`), `tv-phase2-daily-demo` cell added (30 cells, valid JSON) | `VERIFIED — OFFLINE` |
| `web/backend/history.py` | Additive Migration v1, WAL-safe backup, `snapshot_refs`, atomic save/delete | `VERIFIED — OFFLINE` |
| `web/backend/schemas.py`, `jobs.py`, `app.py` | Symbol search, health, daily controls, strict validation, provenance, SPA containment | `VERIFIED — OFFLINE`, `VERIFIED — BROWSER` |
| `web/frontend/src/*` | `SymbolSearchInput`, `ErrorBoundary`, daily controls, provenance badges, replay/re-run UI | `VERIFIED — BROWSER` |
| `scripts/capture_legacy_baseline.py` | Uses `getattr(engine, "LEGACY_SPY_ID", "SPY")` for explicit Baseline A legacy checks | `VERIFIED — OFFLINE` |

---

## 8. Daily data contract and instrument-specific behavior

`VERIFIED — OFFLINE` / `VERIFIED — LIVE`:

- Canonical interval normalized to `"1D"` (`1d`, `1D`, `d`, `D`, `daily`, `day`).
- `Interval.ThreeHours` aliases (`3h`, `3H`, `180`, `180m`) blacklisted with `UnsupportedIntervalError`.
- Adjustment defaults to `"dividends"`; `"unadjusted"` maps to internal `"none"` (crypto automatic `Unadjusted` fallback preserved); public labels convert `"none"` back to `"unadjusted"`.
- Sessions default to `"regular"`, supporting `"extended"`, `"pre_market"`/`"premarket"`, `"post_market"`/`"postmarket"`.
- `drop_incomplete_last_bar=True` by default.
- `to_daily_session_df()` uses `MarketCalendar.utc_to_session_date()` so FX Sunday 22:00 UTC bars map to Monday logical session dates; **never forward-fills `Volume`**.

---

## 9. Dataset identity and legacy compatibility

`VERIFIED — OFFLINE` / `VERIFIED — LIVE`:

- `LEGACY:SPY_5Y` explicitly loads `Trading Strategies Backtesting System/SPY_5_years` (1,254 rows, `legacy_csv`).
- `LEGACY_CSV:<STEM>` explicitly exposes all 6 flat `data/*.csv` files (incl. `LEGACY_CSV:SPY` 1,325 rows, `legacy_csv_local`).
- Bare `"SPY"` routes exclusively to TradingView `AMEX:SPY` with **zero local shadowing** (confirmed live in `p2_live_engine_smoke.json` and offline in `test_distinct_legacy_and_tv_identities_no_shadowing`).
- Read-only compatibility shim `engine._discover_dataset_paths()` exists strictly for `scripts/capture_legacy_baseline.py:387` and is never called by `list_datasets()`, `load_dataset()`, `load_dataset_with_provenance()`, or `run_backtest()`.

---

## 10. DataPipeline public API compatibility

`VERIFIED — OFFLINE` — `DataPipeline.__init__` preserves positional `(start_date, end_date, intervals="1d", ticker="SPY")` plus keyword `interval`, `tickers`, `adjustment`, `session_type`, `drop_incomplete_last_bar`, `allow_partial_history`, `force_refresh`, `cache_only`, `cache`, `provider`, `cache_root`, with alias conflict checks. `download_data()` returns single-ticker OHLCV or multi-ticker `MultiIndex` DataFrame without forward-filling `Volume` and refuses overwriting protected legacy CSVs via `assert_safe_export_path()`. Lazy `TYPE_CHECKING` imports in `pipeline.py` and `engine.py` allow legacy `.venv` (no `exchange_calendars`, `pyarrow`, `tradingview-rs`) to import cleanly for Baseline A verification.

---

## 11. CLI and notebook verification

`VERIFIED — OFFLINE`:

- `scripts/fetch_data.py` tested in `tests/test_phase2_daily_migration.py`: `--tickers`, `--intervals`/`--interval` conflict rejection, `--start`, `--end`, `--adjustment`, `--session`, `--format parquet|csv`, `--out-dir` containment, protected CSV overwrite refusal, `--cache-root`, `--force-refresh`, `--allow-partial-history`, `--include-incomplete-last-bar`, and exit `2` rejection of `--with-fundamentals`/`--with-calendar` (Phase 4).
- `Trading Strategies Backtesting System/TradingNotebook.ipynb`: valid 30-cell JSON; Chapter 1 cell loads `LEGACY:SPY_5Y` cleanly in isolated execution; `tv-phase2-daily-demo` cell demonstrates daily TradingView API.

---

## 12. Backtesting, ML, sweep, and walk-forward integration

`VERIFIED — OFFLINE` — `engine.run_backtest()`, `sweep.run_parameter_sweep()`, and `walk_forward` pin a single snapshot per run via `load_dataset_with_provenance()`, propagate daily controls and injectable `cache=`, and attach `metadata["data_provenance"]`. Concurrent refresh mid-execution verified not to mix snapshots (`test_concurrent_refresh_mid_execution_no_snapshot_mixing`). ML 4F/14F boundary tests (flat price, zero volume, constant return volatility) pass without altering Baseline A formulas.

---

## 13. FastAPI endpoints and request validation

`VERIFIED — OFFLINE` / `VERIFIED — BROWSER` — `web/backend/app.py` provides `create_app(...)` factory honoring `QUANT_RUNS_DB_PATH` and `QUANT_TV_CACHE_ROOT`, plus:

- `GET /api/health` returning `provider="tradingview-rs"`, `tradingview_rs_version="0.4.7"`, `auth_mode`, `data_server`, `feed_delay_note`.
- `GET /api/symbols/search?q=&limit=15` with strict input sanitization and control/HTML stripping.
- `GET /api/datasets` separating `legacy_csv`, `legacy_csv_local`, cached TradingView, and watchlist entries.
- `FiniteFloat` + recursive `_assert_finite_nested` and custom `RequestValidationError` handler returning clean JSON `422` (never `500`) on raw `NaN`/`Infinity`.
- Strict 64-lowercase-hex validation for `snapshot_sha256` and `replay_manifest_id`; duplicate `PortfolioBuildRequest.run_ids` returns `422`.
- Hardened `serve_spa` checking raw path, iterative unquote, component symlink walk, and `is_relative_to()` (`404` on traversal/symlinks).

---

## 14. Asynchronous jobs and cancellation

`VERIFIED — OFFLINE` — `web/backend/jobs.py` injects optional `cache=` into engine/sweep/WFA and `store.save_run(..., cache=...)`. Failed or cancelled runs commit zero history rows and zero `snapshot_refs`.

---

## 15. SQLite migration implementation

`VERIFIED — OFFLINE` (isolated suite) & **unintended live execution noted** (Section 27):

- `web/backend/history.py` honors dynamic `QUANT_RUNS_DB_PATH`, acquires exclusive `<db_dir>/locks/db_migration.lock`, records `schema_migrations`, creates WAL-safe `sqlite3.Connection.backup()` (`<db>.pre_v1.<utc_ts>.bak`) and checks `PRAGMA integrity_check == "ok"` before executing additive Migration v1 inside `BEGIN IMMEDIATE ... COMMIT`.
- Adds 10 provenance columns to `runs` (defaulting legacy rows to `provider='legacy_unknown'`), creates `snapshot_refs` table with `ON DELETE CASCADE` and indexes.
- Verified in `tests/test_phase2_daily_migration.py::TestPhase2SQLiteMigrationAndRetention` (`test_01` through `test_14` ALL passed).

---

## 16. Database backup, rollback, and restoration proof

`VERIFIED — OFFLINE` — All 15 §9.4 SQLite tests passed (except `test_15`, which checks original `data/runs.db` hash):

- Fresh initialization, pre-v1 WAL-safe backup creation, integrity verification, idempotency, concurrent startup serialization, rollback after injected `migration_hook` failure, and `restore_from_backup()` all passed in disposable temp workspaces.
- In the real `data/runs.db` incident (Section 27), the backup mechanism worked as designed: `data/runs.db.pre_v1.20261222T071633978371Z.bak` (`18,366,464` bytes, SHA-256 `8c52ffde65d622f82f5f91f74a7e96ea8361378ac9271b9624dba92074d1c9c4`, `PRAGMA integrity_check == ok`, `79` runs, original 15 columns) was written cleanly prior to migrating `data/runs.db` (`79` runs preserved, `provider='legacy_unknown'`).

---

## 17. Snapshot registration and garbage-collection concurrency

`VERIFIED — OFFLINE` — `test_11_to_14_atomic_snapshot_refs_rollback_gc_race_and_delete` verifies atomic `save_run(..., cache=...)` via `cache.register_snapshot_reference()`, rollback on error, read-only WAL `get_referenced_snapshot_shas()`, GC race safety, and atomic `delete_run()` cascading `snapshot_refs`.

---

## 18. React integration and browser verification

`VERIFIED — BROWSER` — Built `web/frontend/dist` served by isolated uvicorn with disposable temp SQLite DB (seeded with 1 `legacy_unknown` run) and deterministic fake TradingView provider under headless Google Chrome (`playwright` `channel="chrome"`):

- **`scenarios_passed` (7/7):** `health_ok`, `symbol_search_autocomplete`, `backtest_and_provenance`, `history_replay_snapshot`, `history_rerun_latest`, `legacy_unknown_explicit_dataset_prompt`, `missing_snapshot_error`.
- **`page_errors`:** `[]` (zero JS/React errors).
- **`console_errors`:** 1 `404` (`favicon.ico` against isolated dist server; zero API/app errors).
- Confirmed exact behaviors:
  - `Replay Original Snapshot` executed with `served_from="manifest_replay"` and identical `snapshot_sha256` (`2d69fc278ed92ed3072ea1286da0e9cd6e099df6bd91faf4c644cd2b22a4ed9a`). Note: `App.tsx:285` intentionally sets `saveToHistory=false` for replays.
  - `Re-run on Latest Refreshed Data` created a new history row with a distinct `snapshot_sha256` (`2d4084f1d62b252accac0babbbfe549f0b875ee9a9d14bf9ee227c8a9350dc0e`).
  - `legacy_unknown` row displayed inline `Unknown provenance — pick dataset:` selector and completed explicit `AMEX:SPY` re-run (`runs_after: 4`).
  - Missing snapshot (`0 * 64`) failed cleanly with `Snapshot missing: 0000...`.

---

## 19. Legacy Baseline A verification

`VERIFIED — OFFLINE` — Verified on candidate `0dc5197` in BOTH environments:

| Environment | Result | Checks | Mismatches |
|---|---|---|---|
| `.venv` (legacy, untouched) | `PASS` (exit `0`) | `313` | `0` |
| `.venv-tv-migration` | `PASS` (exit `0`) | `313` | `0` |

Exact ROC-AUCs preserved: `basic_raw=0.8564545047064097`, `basic_smoothed=0.8443523083818916`, `extended_raw=0.8759524876736889`, `extended_smoothed=0.8676602420439266`.

---

## 20. TradingView Baseline B acquisition and reproduction

`VERIFIED — LIVE` / `VERIFIED — OFFLINE`:

- Fixture: `tests/fixtures/tv_daily_baseline_b.json` (captured live `2026-12-22T07:01:53.714437+00:00`).
- Canonical symbol: `AMEX:SPY`, interval `1D`, adjustment `dividends`, session `regular`, `coverage_decision="PROCEED"`, `1,254/1,254` exact session dates matching `LEGACY:SPY_5Y`.
- `content_sha256`: `501533bf834258e2cd735804beb9a2e57c1d02f3f423c209662fb5fc92edcca4`
- `snapshot_sha256`: `abd7cf5b3155f48821a2f7f61c690d796f06a1c65fcbedf1b5a12c191d4a52f4`
- `replay_manifest_id`: `79273a0a7583dfb87a25ba7713abbb150ff0208690bb047f543f279db45cba08`
- `split_policy`: `legacy_v1_phase2_pre_purged_v2` (`purged_v2` scheduled for Phase 4).
- Offline deterministic reproduction: `PASS` (`test_baseline_b_offline_deterministic_reproduction`).

---

## 21. Numerical difference classification

`VERIFIED — OFFLINE` — Comparing Baseline B (`AMEX:SPY`) vs Baseline A (`LEGACY:SPY_5Y`):

- `common_session_dates`: `1,254` (`dates_only_in_legacy=[]`, `dates_only_in_tv=[]`).
- `max_close_rel_diff`: `0.005726839431626912`; `median_close_rel_diff`: `0.005717330693979074` (provider data / dividend-adjustment vintage).
- Strategies: `MACrossover` `0.18398` (vs legacy `0.18541`), `RSIMeanReversion` `0.32476`, `MLHybrid_LogReg_Basic` `0.16969` (AUC `0.84570`).
- ML LogReg: `basic_4f` AUC raw `0.8564545047064097` / smoothed `0.8443523083818916` (exact match to Baseline A); `extended_14f` AUC raw `0.8765127745405648` / smoothed `0.8636261766024205`.
- Feature calculation differences: **None**. Genuine implementation regressions: **None** (matched-input parity passes).

---

## 22. Phase 0 and Phase 1 regression results

Executed directly on candidate `0dc5197`:

- **Phase 0 offline (`--phase0-only --strict-phase0`):** `65/68` passed, `3` failed, `0` errors (`exit 1`). **All 3 failures** in `test_runner_safety.py` (`test_evaluate_phase1_readiness_positive_and_negative`, `test_r01_4_and_r02_4_fresh_live_and_18_negative_mutations`, `test_r02a_outcome_and_per_file_identity_reconciliation_all_18_cases`) report the exact same sole reason: `protected_files_11_integrity: disk changed: data/runs.db; disk changed: data/runs.db-shm; disk changed: data/runs.db-wal`. *(Note: on prior commit `dfa4972` immediately before the `task-2434` incident, Phase 0 passed **`68/68`**!)*
- **Phase 1 offline (`--phase1-only`):** **`47/47 PASSED`** (`exit 0`).

---

## 23. Frozen-source and candidate-source regression matrix

`VERIFIED — OFFLINE`:

| Suite | Frozen `v3` (`5bd22a6`) WS-A | Frozen `v3` WS-B | Candidate (`0dc5197`) WS-A | Candidate WS-B |
|---|---|---|---|---|
| `existing_unit_and_api` | `135/136` (SPY shadowing fail) | `136/136` | **`137/137`** | **`137/137`** |
| `e2e_4tier` | `89/89` | `89/89` | **`89/89`** | **`89/89`** |
| `challenge_m1_harness.py` | PASS | PASS | PASS | PASS |
| `challenge_m2_harness.py` | `KNOWN PRE-EXISTING FAILURE` (line 383 SyntaxError) | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` |
| `challenge_m3_harness.py` | `KNOWN PRE-EXISTING FAILURE` (GRU ROC-AUC < 0.85) | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` |
| `challenge_m4_harness.py` | PASS | PASS | PASS | PASS |
| `stress_test_challenger2.py` | PASS | PASS | PASS | PASS |
| `has_new_regression` | `false` | `false` | **`false`** | **`false`** |

Zero new regressions, zero changed signatures, zero reduced discovery.

---

## 24. Phase 2 automated test results

Executed directly on candidate `0dc5197` (`--phase2-only`):

- **`19/20 PASSED`, `1` failed, `0` errors (`exit 1`).**
- Sole failure: `tests.test_phase2_daily_migration.TestPhase2SQLiteMigrationAndRetention.test_15_production_protected_files_intact` → `Protected file mutated: data/runs.db`. *(On prior commit `dfa4972` immediately before the `task-2434` incident, Phase 2 passed **`20/20`**!)*
- All 11 functional anchor tests passed.

---

## 25. Fresh live integration results

`VERIFIED — LIVE` — Executed directly on candidate `0dc5197` (`LIVE_TV_TESTS=1`):

- `scripts/run_all_tests.py --live-only --include-live`: **`7/7 PASSED` (exit `0`)**.
- Bounded live `SymbolResolver.search("SPY", limit=5)` + `engine.run_backtest({"dataset_id": "SPY", start_date="2025-01-01", end_date="2025-06-30"})` in disposable cache: **`PASS`** (`AMEX:SPY`, `provider="tradingview"`, `served_from="provider"`, `snapshot_sha256="35be63f18d55d787e6271da7522174bc2cd16e588b60a129aa2ccc7c5bccfb66"`, `replay_manifest_id="5f53fe8fda64d669a91ce4903f49fdb8721836ff19019ed05fbf8de38247d8bc"`, `total_return=0.05442677027050013`).

---

## 26. Frontend build results

`VERIFIED — OFFLINE` — `cd web/frontend && ./node_modules/.bin/tsc --noEmit && ./node_modules/.bin/vite build` exited **`0`** (`803ms`). Output bundles: `dist/index.html`, `dist/assets/index-B9v8Mq8Z.css`, `dist/assets/index-DLX-IOSZ.js`.

---

## 27. Protected-file integrity and upstream repository verification

**Upstream `tradingview-rs`:** `VERIFIED — SOURCE` — `/Users/jasonpham/tradingview-rs/tradingview-rs` on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`, clean working tree.

**Protected 11 files vs Phase 0 immutable baseline (`docs/tradingview-rs/phase-0-evidence.json`):**

| File | Status | Bytes | SHA-256 (prefix) |
|---|---|---|---|
| `Trading Strategies Backtesting System/SPY_5_years` | `MATCH` | `115,777` | `b064ed66db22` |
| `data/SPY.csv` | `MATCH` | `122,043` | `2adb569c1a52` |
| `data/AAPL.csv` | `MATCH` | `118,423` | `10944d1fe692` |
| `data/NVDA.csv` | `MATCH` | `119,382` | `4038960e12e1` |
| `data/AMZN.csv` | `MATCH` | `114,283` | `dd0587e17eea` |
| `data/GOOGL.csv` | `MATCH` | `521,624` | `f9db90a66d1a` |
| `data/TSLA.csv` | `MATCH` | `112,524` | `1f92ea3c6538` |
| `.venv/pyvenv.cfg` | `MATCH` | `517` | `408a219bbb15` |
| `data/runs.db` | **`MISMATCH`** | `18,366,464` (unchanged size) | `84753203b6c0` (Phase 0: `7f79f4cb495f`) |
| `data/runs.db-wal` | **`MISMATCH`** | `0` | Checkpoint-flushed on clean SQLite close |
| `data/runs.db-shm` | **`MISMATCH`** | `32,768` | Recreated on SQLite open |

**Incident forensic record:**
- **Timestamp:** `2026-12-22T07:16:33.978371+00:00` (migration applied `2026-12-22T07:16:34.004692+00:00`).
- **Cause:** `task-2434` ran `unittest.TestLoader().discover()` which imported `tests/test_v2_features.py` before commit `0dc5197` added `QUANT_RUNS_DB_PATH` isolation; importing `web/backend/app.py` ran `RunHistoryStore(data/runs.db)` and applied additive Migration v1.
- **Data loss:** **None.** Backup `data/runs.db.pre_v1.20261222T071633978371Z.bak` (`18,366,464` bytes, SHA-256 `8c52ffde65d622f82f5f91f74a7e96ea8361378ac9271b9624dba92074d1c9c4`, `integrity=ok`, `79` runs, 15 original columns). Current `data/runs.db` (`integrity=ok`, `79` runs, all `provider='legacy_unknown'`, 25 columns, `schema_migrations=[(1, 'v1_provenance_and_snapshot_refs', ...)]`).
- **Prevention:** Commit `0dc5197` added temp `QUANT_RUNS_DB_PATH` and `QUANT_TV_CACHE_ROOT` guards before importing `web/backend/app.py` in `tests/test_v2_features.py`.

---

## 28. Candidate identity, fingerprints, and evidence attribution

| Field | Value |
|---|---|
| `candidate_execution_commit` | `0dc519756cbb697abc41dc1aaa6b39fd0a318f8f` |
| `candidate_git_tree_sha` | `49504b06364a8d90aaf7b68c274ded20ea72cdc9` |
| `execution_source_fingerprint` | `e46f179dc27e8ffe70ced254eccd2b31b70b290c4d4900293a5a817d08e01e0a` (`134` files; excludes only `phase-2-evidence.json` & `phase-2-verification-report.md`) |
| `production_module_fingerprint` | `ae3aa5cd2240f052c88e2605cbd27b9542e3ad45de51dda85c5e50be366b8bcb` (`13` modules) |
| `live_verification_commit` | `0dc519756cbb697abc41dc1aaa6b39fd0a318f8f` |
| Wheel provenance | `tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl` (`c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec`) |
| Evidence artifact | `docs/tradingview-rs/phase-2-evidence.json` |

---

## 29. Final Phase 2 readiness evaluation

Executed after committing docs:

```bash
.venv-tv-migration/bin/python scripts/run_all_tests.py \
  --evaluate-phase2-readiness \
  --phase2-evidence docs/tradingview-rs/phase-2-evidence.json
```

**Result: `FAIL (15/18 checks)`** — Every functional, fingerprint, D-01, Phase 1, Baseline A (both venvs), Baseline B, regression (`has_new_regression=false`), frontend build, browser smoke (`7/7`), live (`7/7`), upstream repo, and `phase_3_not_started` check **PASSED**. The **only 3 failing checks** are:

1. `phase0_offline_suite` — 3 assertions checking Phase 0 `data/runs.db` / `-wal` / `-shm` hashes (passed `68/68` on `dfa4972` prior to `task-2434`).
2. `phase2_offline_suite_and_anchors` — `test_15_production_protected_files_intact` flagging `data/runs.db` (passed `20/20` on `dfa4972` prior to `task-2434`).
3. `protected_files_11_unchanged` — `data/runs.db`, `data/runs.db-wal`, `data/runs.db-shm` SHA-256 mismatch.

---

## 30. Remaining limitations, known failures, and subsequent-phase scope

- **Action required from user (`BLOCKED`):** Review the `data/runs.db` v1 migration incident (zero data loss; intact backup preserved at `data/runs.db.pre_v1.20261222T071633978371Z.bak`) and choose either to accept the migrated `data/runs.db` state (updating the DB baseline reference for Phase 3+) or direct restoration from backup.
- **`KNOWN PRE-EXISTING FAILURE`:** `tests/challenge_m2_harness.py` (line 383 SyntaxError) and `tests/challenge_m3_harness.py` (GRU ROC-AUC < 0.85) — identical on frozen `v3` and candidate.
- **Minor plan adjustments applied transparently:**
  - `pipeline.py` / `engine.py` lazy `TYPE_CHECKING` imports for `tv_cache` & `market_calendar` so legacy `.venv` verifies Baseline A cleanly.
  - `engine._discover_dataset_paths()` read-only shim strictly for `scripts/capture_legacy_baseline.py:387`.
  - `scripts/capture_legacy_baseline.py:532` uses `getattr(engine, "LEGACY_SPY_ID", "SPY")` so bare `"SPY"` never shadows TradingView.
  - `tests/test_legacy_regression_baselines.py:69` allows only `engine.py` and `pipeline.py` to differ from frozen `v3`.
  - `scripts/run_all_tests.py:753` excludes `PHASE2_OFFLINE_TESTS` from `--existing-only` discovery; `scripts/phase2_readiness.py:364` accepts `>= 136` candidate WS-B tests (`137/137`).
  - `tests/test_v2_features.py` aligned to explicit `LEGACY:SPY_5Y` and temp `QUANT_RUNS_DB_PATH` isolation.
- **`DEFERRED — APPROVED LATER PHASE`:**
  - Phase 3: intraday/weekly intervals, FX session-aware resampling, calendar-aware annualization.
  - Phase 4: 18F/24F macro & fundamentals, economic calendar, `purged_v2`, fold-aware preprocessing.
  - Phase 5: live WebSocket quotes/streaming bars.
  - Phase 6: SQLite-backed paper trading.
  - Phase 7: complete `yfinance` removal, 6-instrument prefetch, full 16-scenario browser matrix, final docs.

**PHASE 2 INCOMPLETE — REVIEW REQUIRED**
