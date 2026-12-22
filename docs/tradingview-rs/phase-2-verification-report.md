# QuantBacktester — Phase 2 Verification Report (Full Daily `tradingview-rs` Migration & Hardening Pass)

**Overall Verdict:** `PHASE 2 CORRECTIONS COMPLETE — READY FOR INDEPENDENT AUDIT BEFORE PHASE 3`

> **Summary:** All ten targeted audit findings (**P2-01 through P2-10**) have been resolved across eight focused commits on `codex/tradingview-rs-migration`, ending at final execution candidate `f18868c7e4551c8bb8f6a0c932edd756655f5762` (Git tree `950af64e028c1530b56013c2acf6ed8564165648`). Every verification gate passes against that candidate: Phase 0 offline (`68/68`), Phase 1 offline (`47/47`), Phase 2 offline (`26/26`), dual Baseline A (`313/313` in both `.venv` and `.venv-tv-migration`), Baseline B (`37/37` frozen values + `1,254`-bar `content_sha256`), frozen-`v3` vs candidate isolated regression (`has_new_regression=false`, candidate WS-A `137/137`, WS-B `137/137`, E2E `89/89`, `disposable_runs_db_created=false`), React/TypeScript build (`tsc --noEmit` + `vite build` in `824ms`), 15-scenario headless Google Chrome verification (`15/15`, `0` page errors), fresh live TradingView integration (`7/7`), bounded live engine smoke + exact offline `manifest_replay` (`replay_total_return_diff=0.0`), upstream `tradingview-rs` read-only cleanliness (`main` @ `5794fe4a`), and the accepted Option 1 post-migration database integrity reference (`DB_REF_OK=True`, `8` untouched protected files + `3` accepted DB files + `3` retained backup files). Phase 3 has **not** been started (`phase3_started: false`).

---

## 1. Executive verdict

- **Verdict:** `PHASE 2 CORRECTIONS COMPLETE — READY FOR INDEPENDENT AUDIT BEFORE PHASE 3`
- **Phase 2A (D-01):** `VERIFIED — OFFLINE` — committed separately at `2ff7411afb61d141db0dae476dddb41daa28dd38`, Phase 1 readiness gate `27/27 PASS`.
- **Phase 2B & Hardening (P2-01..P2-10):** `VERIFIED — SOURCE`, `VERIFIED — OFFLINE`, `VERIFIED — LIVE`, `VERIFIED — BROWSER`.
- **Database incident resolution (Option 1):** User explicitly authorized retaining the migrated `data/runs.db` post-migration state (`PHASE2-INC-20261222-RUNS-DB-MIGRATION-V1`; zero data loss, `79/79` historical rows matched across all `15` original columns) and preserving the intact pre-v1 backup. The original import-time protection violation remains permanently recorded in Sections 16, 27, and `docs/tradingview-rs/phase-2-db-integrity-reference.json`.
- **Phase 3 started:** **No** (`phase3_started: false`).

---

## 2. Starting and ending repository state

| Item | Value | Evidence |
|---|---|---|
| Primary repository | `/Users/jasonpham/PycharmProjects/QuantBacktester` | `VERIFIED — SOURCE` |
| Active branch | `codex/tradingview-rs-migration` | `VERIFIED — SOURCE` |
| Frozen original branch | `v3` @ `5bd22a699ab1e949c88b849160f8eb82bbf6f612` | `VERIFIED — SOURCE` |
| Starting HEAD of hardening pass | `38faa948e7723e654dadbe0dbdbb86cb29d7a114` | `VERIFIED — SOURCE` |
| Final execution candidate SHA | `f18868c7e4551c8bb8f6a0c932edd756655f5762` | `VERIFIED — SOURCE` |
| Final candidate Git tree SHA | `950af64e028c1530b56013c2acf6ed8564165648` | `VERIFIED — SOURCE` |
| Upstream repo | `/Users/jasonpham/tradingview-rs/tradingview-rs` (`main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`, clean) | `VERIFIED — SOURCE` |
| Migration venv | `.venv-tv-migration` (CPython `3.14.7`, `tradingview-rs 0.4.7`, `pandas 3.0.3`, `pyarrow 26.0.1`, `torch 2.15.0`, `exchange-calendars 4.13.4`, `httpx 0.29.0`, `python-dotenv 1.2.4`, `playwright 1.66.1`, `polars_installed=false`) | `VERIFIED — OFFLINE` |
| Legacy venv | `.venv` (untouched; `.venv/pyvenv.cfg` SHA-256 matches Phase 0) | `VERIFIED — OFFLINE` |
| Untracked working-tree files | `data/runs.db.pre_v1.20261222T071633978371Z.bak`, `-shm`, `-wal` (intentionally preserved, never staged) | `VERIFIED — SOURCE` |

---

## 3. Commit ancestry, Phase 2 commit list, and P2-01..P2-10 resolution matrix

All commits sit linearly on `codex/tradingview-rs-migration` descending from frozen `v3` (`5bd22a6`) through Phase 0 (`0fd4569` → `edf7f6f` → `ed33788`), Phase 1 (`1c2db8f` → `d50bce8` → `475bcd4`), Phase 2A (`2ff7411`), prior Phase 2B (`bbeb948` → `6e7c8e0` → `ccddced` → `1ef6728` → `5382762` → `dd49d83` → `dfa4972` → `0dc5197` → `38faa94`), and the 8 new targeted correction commits below. No history was rewritten, rebased, amended, squashed, merged, or pushed.

### P2-01 through P2-10 Resolution Matrix

| Finding | Commit SHA | Implementation Files | Verification & Result | Label |
|---|---|---|---|---|
| **P2-01** Accepted post-migration DB state & integrity reference | `af5e9a0ae72d5d556b926839d51cf5b1f04377cf` | `docs/tradingview-rs/phase-2-db-integrity-reference.json`, `scripts/phase0_readiness.py`, `tests/test_runner_safety.py`, `tests/test_phase2_daily_migration.py` | 79/79 row & 15-col parity on disposable copies; `validate_accepted_db_integrity_reference()` → `ok=True, problems=[]`; Phase 0 `68/68` | `VERIFIED — OFFLINE` |
| **P2-02** Eliminate import-time DB initialization | `ea9211d954faa16eb82c1362e2ee1bc3cb4ae8cb` | `web/backend/app.py`, `web/backend/jobs.py`, API test modules | Lazy lifespan + `create_app(...)`; 9 fresh-subprocess scenarios in `TestP202ImportAndLifecycleIsolation`; candidate WS-A/WS-B `disposable_runs_db_created=False` | `VERIFIED — OFFLINE` |
| **P2-03** Atomic TradingView snapshot persistence & reject bypass | `b3d9d23a0bd5f0bd1e2b4ff630271000e2b4b933` | `Trading Strategies Backtesting System/tv_cache.py`, `Trading Strategies Backtesting System/engine.py`, `web/backend/history.py` | Single `BEGIN IMMEDIATE ... COMMIT` under `LOCK_SH`; `TestP203AtomicSnapshotPersistence` (`17/17` invariant, tamper, & rollback checks PASS) | `VERIFIED — OFFLINE` |
| **P2-04** Cold/warm cache default to TradingView `AMEX:SPY` | `9bf8b3c1ca6050fb3ed2cc6e91ed66e12a1404fa` | `web/frontend/src/App.tsx`, `web/frontend/src/components/ConfigSidebar.tsx` | Playwright scenarios `cold_cache_tv_default`, `warm_cache_tv_default`, `provider_unavailable_no_legacy_fallback` PASS | `VERIFIED — BROWSER` |
| **P2-05** Close `legacy_unknown` Load/replay bypasses & pin clearing | `9bf8b3c1ca6050fb3ed2cc6e91ed66e12a1404fa` | `web/frontend/src/App.tsx`, `web/frontend/src/components/HistoryCompareView.tsx`, `web/frontend/src/components/ConfigSidebar.tsx` | Playwright scenarios `legacy_unknown_load_no_silent_execution`, `legacy_unknown_explicit_dataset_prompt`, `replay_pin_cleared_on_config_change` PASS | `VERIFIED — BROWSER` |
| **P2-06** Hardened fail-closed Phase 2 readiness evaluator | `f18868c7e4551c8bb8f6a0c932edd756655f5762` | `scripts/phase2_readiness.py`, `scripts/run_all_tests.py`, `tests/test_phase2_hardening.py` | Reuses R-02A reconciliation & P2-01 DB ref validator; positive control + all 29 negative mutations + missing DB ref check PASS | `VERIFIED — OFFLINE` |
| **P2-07** All 37 Baseline B values & expanded matched-input parity | `e5361634eb00a2ea69f3b1c58b1706a81950a297` | `tests/test_phase2_daily_migration.py` | `test_baseline_b_offline_deterministic_reproduction` verifies fixture SHA, `content_sha256`, `1,254` bars, & all `37/37` values; expanded parity PASS | `VERIFIED — OFFLINE` |
| **P2-08** Real migrated TradingView notebook execution | `e5361634eb00a2ea69f3b1c58b1706a81950a297` | `tests/test_phase2_daily_migration.py` | `test_notebook_chapter1_cells_execute_in_isolation` executes legacy Ch. 1–4 AND real migrated TV `df_tv_spy` (`1,254` bars, provenance, `MACrossover`, `4F` features) PASS | `VERIFIED — OFFLINE` |
| **P2-09** Deterministic cancellation & first-registration vs GC races | `d88a96c2977ed66851ca866a73af8496710f1ce0`, `f18868c7e4551c8bb8f6a0c932edd756655f5762` | `web/backend/jobs.py`, `web/backend/history.py`, `tests/test_phase2_hardening.py` | `TestP209DeterministicConcurrency`: queued/running/commit-race/provider-fail cancellations + 3 GC interleavings (A: `LOCK_SH` first preserves `v1`; B: ref deleted collects `v1`; C: failed reg collects `v_c`) PASS | `VERIFIED — OFFLINE` |
| **P2-10** Failure-safe offline SQLite `restore_from_backup()` | `bd7d92014fe76965b6b3e32dd786c56e91ed66e1`, `f18868c7e4551c8bb8f6a0c932edd756655f5762` | `web/backend/history.py`, `tests/test_phase2_hardening.py` | Exclusive `db_migration.lock`, `BEGIN EXCLUSIVE` active-user probe, isolated temp candidate, WAL rollback snapshot; `TestP210FailureSafeSQLiteRestore` (all 8 WAL failure stages + corrupt/missing/contended) PASS | `VERIFIED — OFFLINE` |

*(Documentation commit recorded separately so `execution_source_fingerprint` matches both `f18868c7e4551c8bb8f6a0c932edd756655f5762` and `HEAD`.)*

---

## 4. D-01 original discrepancies and verified corrections

`VERIFIED — OFFLINE` — Commit `2ff7411afb61d141db0dae476dddb41daa28dd38` (docs-only) reconciled stale references in `docs/tradingview-rs/phase-1-evidence.json` (`generated_at_utc` → `2026-12-22T05:28:40.614504+00:00`; execution/live/production commit fields → `ab4a38c44931b8d9bad3c56a4109234b6504d8e3`, tree `7d7d585457bc9af13a02813941d99d2b9e154cfa`; reconciled `evidence_origin_note` to `68/68`, `47/47`, `7/7`, `313/313`, `27/27`). D-01 was not reopened.

---

## 5. Phase 2A readiness result

`VERIFIED — OFFLINE` — Immediately after committing `2ff7411`, `scripts/run_all_tests.py --evaluate-phase1-readiness --evidence docs/tradingview-rs/phase-0-evidence.json --phase1-evidence docs/tradingview-rs/phase-1-evidence.json` exited **`0`** with **`PASS (27/27 checks)`**.

---

## 6. Architecture preservation

`VERIFIED — SOURCE` — Zero parallel providers, caches, databases, or frameworks were introduced. The four Phase 1 modules (`market_calendar.py`, `tv_symbols.py`, `tv_provider.py`, `tv_cache.py`) are reused directly via shared lazy singletons in `Trading Strategies Backtesting System/pipeline.py`. All 5 frozen-`v3` math/ML modules (`backtester.py`, `strategy.py`, `preprocessing_pipeline.py`, `LogisticRegression.py`, `ensemble_models.py`) remain byte-for-byte identical to `5bd22a699ab1e949c88b849160f8eb82bbf6f612`.

---

## 7. Historical-data consumer inventory and migration status

| Consumer | Status | Evidence |
|---|---|---|
| `Trading Strategies Backtesting System/pipeline.py` | Migrated to `MarketDataCache` / `TradingViewProvider` (no `yfinance` fallback) | `VERIFIED — OFFLINE`, `VERIFIED — LIVE` |
| `Trading Strategies Backtesting System/engine.py` | Routed via `pipeline.get_shared_cache()` + `load_dataset_with_provenance()`; tags bypass runs with `replayable`/`ephemeral_bypass` | `VERIFIED — OFFLINE`, `VERIFIED — LIVE` |
| `Trading Strategies Backtesting System/sweep.py` | Propagates daily controls, single-snapshot pinning, `data_provenance` | `VERIFIED — OFFLINE` |
| `Trading Strategies Backtesting System/walk_forward.py` | Propagates daily controls, single-snapshot pinning, `data_provenance` | `VERIFIED — OFFLINE` |
| `scripts/fetch_data.py` | Migrated to `MarketDataCache` + `HistoricalBatch`, `--out-dir` safe export; `--with-fundamentals`/`--with-calendar` rejected exit `2` (Phase 4) | `VERIFIED — OFFLINE` |
| `Trading Strategies Backtesting System/TradingNotebook.ipynb` | Ch. 1 preserved (`LEGACY:SPY_5Y`) + real `tv-phase2-daily-demo` cell executed offline against populated cache | `VERIFIED — OFFLINE` |
| `web/backend/history.py` | Additive Migration v1, WAL-safe backup, atomic `save_run()` + `snapshot_refs`, `cancel_event`, failure-safe `restore_from_backup()` | `VERIFIED — OFFLINE` |
| `web/backend/schemas.py`, `jobs.py`, `app.py` | Lazy lifespan `create_app(...)`, `shutdown(wait=True)`, cancellation-vs-commit boundary, strict validation, SPA containment | `VERIFIED — OFFLINE`, `VERIFIED — BROWSER` |
| `web/frontend/src/*` | Always defaults to `AMEX:SPY`, blocks `legacy_unknown` `Load` until explicit dataset selected, clears replay pins/`cache_only` on config change | `VERIFIED — BROWSER` |

---

## 8. Daily data contract and instrument-specific behavior

`VERIFIED — OFFLINE` / `VERIFIED — LIVE` — Canonical interval `"1D"` (`1d`, `1D`, `d`, `D`, `daily`, `day`); `Interval.ThreeHours` blacklisted; adjustment default `"dividends"` with `"unadjusted"` → internal `"none"` and crypto automatic `Unadjusted` fallback; session default `"regular"` (`extended`, `premarket`, `postmarket`); `drop_incomplete_last_bar=True`; FX Sunday 22:00 UTC mapped to Monday logical session via `MarketCalendar.utc_to_session_date()`; `Volume` never forward-filled.

---

## 9. Dataset identity and legacy compatibility

`VERIFIED — OFFLINE` / `VERIFIED — LIVE` — `LEGACY:SPY_5Y` loads `Trading Strategies Backtesting System/SPY_5_years` (`1,254` rows, `legacy_csv`); `LEGACY_CSV:<STEM>` exposes the 6 `data/*.csv` files (`legacy_csv_local`); bare `"SPY"` resolves exclusively to TradingView `AMEX:SPY` with zero local shadowing.

---

## 10. DataPipeline public API compatibility

`VERIFIED — OFFLINE` — `DataPipeline.__init__` preserves positional and keyword aliases, rejects alias conflicts, supports multi-ticker `MultiIndex` DataFrames without forward-filling `Volume`, protects legacy CSVs from overwrite via `assert_safe_export_path()`, and keeps lazy `TYPE_CHECKING` imports so legacy `.venv` verifies Baseline A cleanly.

---

## 11. CLI and notebook verification

`VERIFIED — OFFLINE`:
- `scripts/fetch_data.py` passed all CLI flag, partial failure, alias conflict, `--out-dir` traversal rejection, CSV/Parquet export, and Phase 4 flag rejection (`--with-fundamentals`, `--with-calendar` → exit `2`) tests.
- `Trading Strategies Backtesting System/TradingNotebook.ipynb`: `test_notebook_chapter1_cells_execute_in_isolation` executed Chapter 1 imports (cell 1), legacy `SPY_5Y` (cell 3), real migrated TradingView `AMEX:SPY` acquisition cell (cell 4, `df_tv_spy` `1,254` bars from offline populated cache with full provenance `provider="tradingview"`, `canonical_symbol="AMEX:SPY"`, `snapshot_sha256`, `replay_manifest_id`), legacy Chapters 2–4 cells (`6, 7, 9, 10, 11, 13, 14, 15`), and downstream `MACrossover` + `4F` features on `df_tv_spy`.

---

## 12. Backtesting, ML, sweep, and walk-forward integration

`VERIFIED — OFFLINE` — `engine.run_backtest()`, `sweep.run_parameter_sweep()`, and `walk_forward` pin a single snapshot per run via `load_dataset_with_provenance()`, attach `metadata["data_provenance"]`, mark bypasses with `replayable=False`/`ephemeral_bypass=True`, and prevent mid-execution snapshot mixing (`test_concurrent_refresh_mid_execution_no_snapshot_mixing`). ML `4F`/`14F` boundary tests pass without changing Baseline A math.

---

## 13. FastAPI endpoints, import isolation, and request validation

`VERIFIED — OFFLINE` / `VERIFIED — BROWSER`:
- **P2-02 Lazy Initialization:** Module-level `history_store`, `job_manager`, and caches default to `None` on import. Both module `app` and `create_app(...)` use `@asynccontextmanager` lifespan; explicit injected resources override ambient env vars.
- **9-Scenario Import & Discovery Check (`TestP202ImportAndLifecycleIsolation`):** Fresh subprocess imports of `app` with no env and with unsafe sentinel env, forward and reverse imports of all 5 API test modules, `unittest.TestLoader().discover("tests", pattern="test_*.py")`, and dual isolated `create_app(...)` lifecycles ALL exited `0` with zero sentinel DB/cache writes.
- Candidate isolated regression workspaces WS-A and WS-B both reported `disposable_runs_db_created=False`.
- Existing strict validations (`GET /api/health`, `GET /api/symbols/search`, `FiniteFloat`, `422` on `NaN`/`Infinity`, 64-hex `snapshot_sha256`/`replay_manifest_id`, SPA traversal/symlink `404`) all pass.

---

## 14. Asynchronous jobs and deterministic cancellation

`VERIFIED — OFFLINE` — `BacktestJobManager.shutdown(wait=True)` cleanly joins workers. `save_run(..., cancel_event=cancel_ev)` checks cancellation immediately before SQLite `COMMIT` and raises `PersistenceCancelledError` on race, rolling back the entire transaction.
- `TestP209DeterministicConcurrency::test_deterministic_cancellation_matrix`: verified queued cancellation, running cancellation during provider acquisition, cancellation racing `save_run` immediately before `COMMIT`, provider failure (`ProviderConnectionError`), and forced persistence failure (`PersistenceInvariantError`) — all yield terminal `cancelled`/`failed`, `0` persisted rows, and `0` `snapshot_refs`.

---

## 15. SQLite migration implementation

`VERIFIED — OFFLINE` — Tested exclusively on disposable isolated databases during this pass (`data/runs.db` was never opened for write):
- Exclusive `<db_dir>/locks/db_migration.lock`, `schema_migrations`, WAL-safe `sqlite3.Connection.backup()`, `PRAGMA integrity_check == "ok"`, additive Migration v1 inside `BEGIN IMMEDIATE ... COMMIT` (10 provenance columns + `snapshot_refs` with `ON DELETE CASCADE`).
- `test_01` through `test_14` ALL passed in `TestPhase2SQLiteMigrationAndRetention`.

---

## 16. Failure-safe database backup, rollback, and restoration proof

`VERIFIED — OFFLINE` — `restore_from_backup()` (P2-10) acquires exclusive `locks/db_migration.lock` (`LOCK_EX | LOCK_NB`), probes active writers via `BEGIN EXCLUSIVE`, checks read-only backup integrity, builds an isolated temp candidate (`journal_mode=DELETE`) with parity verification, snapshots any existing target including uncheckpointed WAL pages, performs atomic `os.replace`, cleans sidecars, and automatically rolls back on error at any stage.
- `TestP210FailureSafeSQLiteRestore` (15 scenarios): empty destination, overwrite existing, **all 8 WAL failure-injection stages** (`after_lock`, `after_backup_read`, `after_tmp_create`, `after_backup_exec`, `after_candidate_integrity`, `before_replace`, `during_replace`, `after_replace`) preserving uncheckpointed `wal_only_2`, corrupt backup rejected (`RuntimeError`/`sqlite3.DatabaseError`), missing backup rejected (`FileNotFoundError`), active `BEGIN EXCLUSIVE` user rejected, and concurrent `db_migration.lock` contention rejected — **ALL PASSED**.

---

## 17. Snapshot registration invariants and GC concurrency

`VERIFIED — OFFLINE`:
- **P2-03 (`TestP203AtomicSnapshotPersistence`, 17 scenarios):** `register_snapshot_reference()` accepts `expected_dataset_version` and `register_with_meta_fn(sha, mid, verified_meta)`. `RunHistoryStore.save_run()` unconditionally rejects missing/bad SHA, missing/bad manifest ID, missing/zero/wrong `dataset_version`, `cache_status="bypass"`, missing `cache`, mismatched logical key (`effective_adjustment="splits"`), non-canonical symbol, reused SHA with fabricated manifest, missing `.parquet` file, and injected exceptions before metadata prep / after `runs` insert / after `snapshot_refs` insert — leaving `0` rows and `0` refs. Valid atomic save populates `logical_key_json` and `dataset_version=1` in ONE transaction and replays offline (`served_from="manifest_replay"`). Job persistence failure marks job `status="failed"`.
- **P2-09 First-Registration vs GC Interleavings (`test_first_registration_vs_gc_interleavings`):** Advances `v1 -> v2 -> v3` so `v1` leaves both `active_snapshot_sha256` and `prior_unrevised_snapshot_sha256` and advances synthetic clock past filesystem `mtime`:
  - *Interleaving A:* First registration holds `LOCK_SH` first; GC blocks until `COMMIT`, sees reference, and preserves `v1`.
  - *Interleaving B:* Deleting final reference makes `v1` GC-eligible; GC removes `v1`, and late registration fails cleanly (`0` rows, `0` refs).
  - *Interleaving C:* Failed first registration leaves `0` refs; subsequent GC deletes unreferenced previous snapshot `v_c`.

---

## 18. React integration and 15-scenario browser verification

`VERIFIED — BROWSER` — Built `web/frontend/dist` served by isolated uvicorn + disposable SQLite DB (seeded with 1 `legacy_unknown` run) + deterministic fake TradingView provider in headless Google Chrome (`playwright` `channel="chrome"`), `scripts/run_phase2_browser_smoke.py`:
- **Result:** **`15/15 PASSED`**, **`page_errors: []`** (`1` expected `404` console error for `favicon.ico` on minimal static server).

| # | Scenario | Status | Verified Outcome |
|---|---|---|---|
| 1 | `health_ok` | `PASS` | `provider="tradingview-rs"`, `version="0.4.7"` |
| 2 | `cold_cache_tv_default` | `PASS` | Auto-selected `AMEX:SPY` (`provider="tradingview"`), never `LEGACY:SPY_5Y` |
| 3 | `warm_cache_tv_default` | `PASS` | `served_from="cache"`, `provider_fetches=0` |
| 4 | `provider_unavailable_no_legacy_fallback` | `PASS` | Failed explicitly (`AMEX:SPY`); zero fallback to legacy CSV |
| 5 | `explicit_offline_cache_only_miss` | `PASS` | `NASDAQ:AAPL` cache-only miss failed cleanly |
| 6 | `symbol_search_autocomplete` | `PASS` | Selected `AMEX:SPY` (`TV cached`) |
| 7 | `backtest_and_provenance` | `PASS` | Run `a23d67648390`, `snapshot_sha256=2d69fc278ed9…` |
| 8 | `history_replay_snapshot` | `PASS` | `served_from="manifest_replay"`, exact matching SHA |
| 9 | `history_rerun_latest` | `PASS` | New `snapshot_sha256=2d4084f1d62b…` (`differs=true`) |
| 10 | `missing_snapshot_error` | `PASS` | `0*64` failed with `Snapshot missing: 0000...` |
| 11 | `legacy_unknown_explicit_dataset_prompt` | `PASS` | Inline prompt + explicit `AMEX:SPY` re-run (`runs_after=8`) |
| 12 | `legacy_unknown_load_no_silent_execution` | `PASS` | `Load` triggered `0` jobs; `Cancel` kept `Run backtest` disabled |
| 13 | `replay_pin_cleared_on_config_change` | `PASS` | Switching adjustment to `splits` cleared `cache_only` & replay pin |
| 14 | `explicit_legacy_spy_5y_and_csv_routing` | `PASS` | `LEGACY:SPY_5Y` → `legacy_csv`; `LEGACY_CSV:SPY` → `legacy_csv_local` |
| 15 | `return_from_legacy_to_tradingview` | `PASS` | Returned cleanly to `AMEX:SPY` (`provider="tradingview"`) |

---

## 19. Legacy Baseline A verification

`VERIFIED — OFFLINE` — Verified on candidate `f18868c7e4551c8bb8f6a0c932edd756655f5762` in BOTH environments:

| Environment | Result | Checks | Mismatches |
|---|---|---|---|
| `.venv` (legacy, untouched) | `PASS` (exit `0`) | `313` | `0` |
| `.venv-tv-migration` | `PASS` (exit `0`) | `313` | `0` |

Exact ROC-AUCs verified: `basic_raw=0.8564545047064097`, `basic_smoothed=0.8443523083818916`, `extended_raw=0.8759524876736889`, `extended_smoothed=0.8676602420439266`.

---

## 20. TradingView Baseline B acquisition and 37-value table

`VERIFIED — LIVE` / `VERIFIED — OFFLINE`:
- Fixture: `tests/fixtures/tv_daily_baseline_b.json` (SHA-256 `42440d947a7ff7c3f26ad1f2472cbdedba7b54e66e7bbd6ed9b9139066251be8`).
- Canonical identity: `AMEX:SPY`, `1D`, `dividends`, `regular`, `coverage_decision="PROCEED"`, `1,254` bars.
- `content_sha256`: `501533bf834258e2cd735804beb9a2e57c1d02f3f423c209662fb5fc92edcca4`
- `snapshot_sha256`: `abd7cf5b3155f48821a2f7f61c690d796f06a1c65fcbedf1b5a12c191d4a52f4`
- `replay_manifest_id`: `79273a0a7583dfb87a25ba7713abbb150ff0208690bb047f543f279db45cba08`
- `split_policy`: `legacy_v1_phase2_pre_purged_v2` (`purged_v2` scheduled for Phase 4).

### Complete 37-Value Frozen Baseline B Verification Table

| Group | # | Key | Frozen & Verified Value |
|---|---|---|---|
| `MACrossover_20_50` | 1 | `total_return` | `0.18397870937870045` |
| `MACrossover_20_50` | 2 | `sharpe_ratio` | `0.3599916304984769` |
| `MACrossover_20_50` | 3 | `max_drawdown` | `-0.2885073548519085` |
| `MACrossover_20_50` | 4 | `win_rate` | `0.5` |
| `MACrossover_20_50` | 5 | `total_trades` | `12` |
| `MACrossover_20_50` | 6 | `benchmark_return` | `0.7985108280078024` |
| `RSIMeanReversion_14_30_70` | 7 | `total_return` | `0.3247570750236997` |
| `RSIMeanReversion_14_30_70` | 8 | `sharpe_ratio` | `0.4899786679134728` |
| `RSIMeanReversion_14_30_70` | 9 | `max_drawdown` | `-0.1885652148466043` |
| `RSIMeanReversion_14_30_70` | 10 | `win_rate` | `0.7692307692307693` |
| `RSIMeanReversion_14_30_70` | 11 | `total_trades` | `13` |
| `RSIMeanReversion_14_30_70` | 12 | `benchmark_return` | `0.7985108280078024` |
| `MLHybrid_LogReg_Basic` | 13 | `total_return` | `0.1696927584463` |
| `MLHybrid_LogReg_Basic` | 14 | `sharpe_ratio` | `1.540845664729115` |
| `MLHybrid_LogReg_Basic` | 15 | `max_drawdown` | `-0.04476970592726389` |
| `MLHybrid_LogReg_Basic` | 16 | `total_trades` | `3` |
| `MLHybrid_LogReg_Basic` | 17 | `roc_auc` | `0.8456969968623935` |
| `basic_4f` | 18 | `feature_set` | `"basic"` |
| `basic_4f` | 19 | `feature_count` | `4` |
| `basic_4f` | 20 | `feature_names` | `["ret_5d", "vol_20d", "rsi_14", "sma50_ratio"]` |
| `basic_4f` | 21 | `train_rows` | `960` |
| `basic_4f` | 22 | `test_rows` | `240` |
| `basic_4f` | 23 | `accuracy_raw` | `0.8416666666666667` |
| `basic_4f` | 24 | `accuracy_smoothed` | `0.8375` |
| `basic_4f` | 25 | `roc_auc_raw` | `0.8564545047064097` |
| `basic_4f` | 26 | `roc_auc_smoothed` | `0.8443523083818916` |
| `basic_4f` | 27 | `baseline_accuracy` | `0.8083333333333333` |
| `extended_14f` | 28 | `feature_set` | `"extended"` |
| `extended_14f` | 29 | `feature_count` | `14` |
| `extended_14f` | 30 | `feature_names` | `["candle_body", "intraday_range", "volume_ratio", "ret_1d", "ret_5d", "ret_10d", "vol_10d", "vol_20d", "sma20_ratio", "sma50_ratio", "rsi_14", "macd_norm", "macd_hist_norm", "vol_regime"]` |
| `extended_14f` | 31 | `train_rows` | `960` |
| `extended_14f` | 32 | `test_rows` | `240` |
| `extended_14f` | 33 | `accuracy_raw` | `0.8416666666666667` |
| `extended_14f` | 34 | `accuracy_smoothed` | `0.8416666666666667` |
| `extended_14f` | 35 | `roc_auc_raw` | `0.8765127745405648` |
| `extended_14f` | 36 | `roc_auc_smoothed` | `0.8636261766024205` |
| `extended_14f` | 37 | `baseline_accuracy` | `0.8083333333333333` |

---

## 21. Numerical difference classification

`VERIFIED — OFFLINE` — `1,254/1,254` identical session dates between `AMEX:SPY` and `LEGACY:SPY_5Y`. Differences (`max_close_rel_diff=0.005727`, `MACrossover` `0.18398` vs `0.18541`) arise solely from provider/dividend-adjustment vintage. Matched-input parity passes across OHLCV, `4F`/`14F` features, ordering, target, splits, scaling, RSI, LR, and `MLHybrid`. Zero implementation regressions.

---

## 22. Phase 0 and Phase 1 regression results

Executed directly on final candidate `f18868c7e4551c8bb8f6a0c932edd756655f5762`:
- **Phase 0 offline (`--phase0-only --strict-phase0`):** **`68/68 PASSED`** (`exit=0`, `0` failed, `0` errors, `0` skipped).
- **Phase 1 offline (`--phase1-only`):** **`47/47 PASSED`** (`exit=0`, `0` failed, `0` errors, `0` skipped).

---

## 23. Frozen-source and candidate-source regression matrix

`VERIFIED — OFFLINE`:

| Suite | Frozen `v3` (`5bd22a6`) WS-A | Frozen `v3` WS-B | Candidate (`f18868c`) WS-A | Candidate WS-B |
|---|---|---|---|---|
| `disposable_runs_db_created` | `True` | `True` | **`False`** | **`False`** |
| `cleaned_up` | `True` | `True` | **`True`** | **`True`** |
| `existing_unit_and_api` | `135/136` (SPY shadowing fail) | `136/136` | **`137/137`** | **`137/137`** |
| `e2e_4tier` | `89/89` | `89/89` | **`89/89`** | **`89/89`** |
| `challenge_m1_harness.py` | PASS | PASS | PASS | PASS |
| `challenge_m2_harness.py` | `KNOWN PRE-EXISTING FAILURE` (line 383 SyntaxError) | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` |
| `challenge_m3_harness.py` | `KNOWN PRE-EXISTING FAILURE` (GRU ROC-AUC < 0.85) | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` |
| `challenge_m4_harness.py` | PASS | PASS | PASS | PASS |
| `stress_test_challenger2.py` | PASS | PASS | PASS | PASS |
| `has_new_regression` | `false` | `false` | **`false`** | **`false`** |

---

## 24. Phase 2 automated test results & 29-case negative readiness mutation matrix

Executed directly on final candidate `f18868c7e4551c8bb8f6a0c932edd756655f5762` (`--phase2-only`):
- **`26/26 PASSED`** (`exit=0`, `0` failed, `0` errors, `0` skipped) — `20/20` in `tests/test_phase2_daily_migration.py` and `6/6` in `tests/test_phase2_hardening.py` (all 13 mandatory anchor test IDs passed).

### 29-Case Negative Readiness Mutation Matrix (`TestP206ReadinessHardeningAndMutations`)

All 29 mutations PLUS missing/invalid `db_integrity_reference_path` failed their exact expected check (`PASS`):

| # | Mutation | Expected Failed Check | Result |
|---|---|---|---|
| 1 | `01_bad_tree` | `candidate_commit_tree_and_ancestry` | `FAIL_AS_EXPECTED` |
| 2 | `02_nonexistent_commit` | `candidate_commit_tree_and_ancestry` | `FAIL_AS_EXPECTED` |
| 3 | `03_bad_exec_fp` | `execution_source_fingerprint_and_inventory` | `FAIL_AS_EXPECTED` |
| 4 | `04_missing_exec_inv_item` | `execution_source_fingerprint_and_inventory` | `FAIL_AS_EXPECTED` |
| 5 | `05_extra_exec_inv_item` | `execution_source_fingerprint_and_inventory` | `FAIL_AS_EXPECTED` |
| 6 | `06_bad_exec_count` | `execution_source_fingerprint_and_inventory` | `FAIL_AS_EXPECTED` |
| 7 | `07_bad_prod_fp` | `production_module_fingerprint_match` | `FAIL_AS_EXPECTED` |
| 8 | `08_bad_prod_file_hash` | `production_module_fingerprint_match` | `FAIL_AS_EXPECTED` |
| 9 | `09_bad_wheel_sha` | `upstream_binding_and_wheel_pinned` | `FAIL_AS_EXPECTED` |
| 10 | `10_polars_true` | `upstream_binding_and_wheel_pinned` | `FAIL_AS_EXPECTED` |
| 11 | `11_bad_d01_sha` | `phase_2a_d01_gate_passed` | `FAIL_AS_EXPECTED` |
| 12 | `12_p0_skipped_test` | `phase0_offline_suite` | `FAIL_AS_EXPECTED` |
| 13 | `13_p1_missing_id` | `phase1_offline_suite` | `FAIL_AS_EXPECTED` |
| 14 | `14_p2_dup_id` | `phase2_offline_suite_and_anchors` | `FAIL_AS_EXPECTED` |
| 15 | `15_p2_zero_file` | `phase2_offline_suite_and_anchors` | `FAIL_AS_EXPECTED` |
| 16 | `16_p2_overlap_pass_fail` | `phase2_offline_suite_and_anchors` | `FAIL_AS_EXPECTED` |
| 17 | `17_p2_bad_exit` | `phase2_offline_suite_and_anchors` | `FAIL_AS_EXPECTED` |
| 18 | `18_ba_mismatch` | `baseline_a_legacy_venv` | `FAIL_AS_EXPECTED` |
| 19 | `19_bb_bad_content_sha` | `baseline_b_tv_daily_verified` | `FAIL_AS_EXPECTED` |
| 20 | `20_bb_bad_fixture_sha` | `baseline_b_tv_daily_verified` | `FAIL_AS_EXPECTED` |
| 21 | `21_bb_altered_value` | `baseline_b_tv_daily_verified` | `FAIL_AS_EXPECTED` |
| 22 | `22_bb_incomplete_count` | `baseline_b_tv_daily_verified` | `FAIL_AS_EXPECTED` |
| 23 | `23_reg_contradictory` | `regression_no_new_regressions` | `FAIL_AS_EXPECTED` |
| 24 | `24_browser_page_err` | `isolated_browser_smoke_test` | `FAIL_AS_EXPECTED` |
| 25 | `25_browser_missing_sc` | `isolated_browser_smoke_test` | `FAIL_AS_EXPECTED` |
| 26 | `26_browser_fake_map` | `isolated_browser_smoke_test` | `FAIL_AS_EXPECTED` |
| 27 | `27_live_dup_ids` | `live_tv_integration_7_of_7` | `FAIL_AS_EXPECTED` |
| 28 | `28_live_bad_commit` | `live_tv_integration_7_of_7` | `FAIL_AS_EXPECTED` |
| 29 | `29_upstream_dirty` | `upstream_repo_read_only_clean` | `FAIL_AS_EXPECTED` |
| + | `missing_db_integrity_reference` | `protected_files_11_unchanged` | `FAIL_AS_EXPECTED` |

---

## 25. Fresh live integration and exact offline replay results

`VERIFIED — LIVE` — Executed directly on candidate `f18868c7e4551c8bb8f6a0c932edd756655f5762` (`LIVE_TV_TESTS=1`):
- `scripts/run_all_tests.py --live-only --include-live`: **`7/7 PASSED`** (`exit=0`, `0` failed, `0` errors, `0` skipped).
- Bounded live `SymbolResolver.search("SPY", limit=5)` (`5` hits, top `AMEX:SPY`) + `engine.run_backtest({"dataset_id": "SPY", "start_date": "2024-01-02", "end_date": "2025-06-30"})` + durable `save_run(..., cache=cache)` (`snapshot_refs_persisted=1`) + exact offline `manifest_replay` (`cache_only=True`):
  - `passed: true`
  - `backtest_resolved_symbol: "AMEX:SPY"`
  - `backtest_provider: "tradingview"`
  - `backtest_snapshot_sha256: "232cdad18eb2f765364168b82098f4e62b74d0f477634ef9e250627108344b7a"`
  - `backtest_replay_manifest_id: "c7547d846ca25585b52f136e167f154a1033712ef0d1fbf94ceea07c3123a390"`
  - `backtest_dataset_version: 1`
  - `backtest_total_return: 0.06745718613120014`
  - `offline_replay_served_from: "manifest_replay"`
  - `replay_total_return_diff: 0.0`
  *(Note: the ad-hoc inline Python script invoked `prov.close()` after writing `p2c_live_smoke.json`, raising `AttributeError` because `TradingViewProvider` manages leases statelessly without a `.close()` method; the smoke output and JSON were already completely verified and written.)*

---

## 26. Frontend build results

`VERIFIED — OFFLINE` — `cd web/frontend && ./node_modules/.bin/tsc --noEmit && ./node_modules/.bin/vite build` exited **`0`** (`824ms`). Bundles: `dist/index.html`, `dist/assets/index-B9v8Mq8Z.css`, `dist/assets/index-zcIRHdNw.js`.

---

## 27. Protected-file integrity, incident record, and upstream repository verification

**Upstream `tradingview-rs`:** `VERIFIED — SOURCE` — `/Users/jasonpham/tradingview-rs/tradingview-rs` on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`, clean working tree.

**Protected files & retained backups (`validate_accepted_db_integrity_reference()` → `ok=True, problems=[]`):**

| File | Category | Bytes | SHA-256 | Status |
|---|---|---:|---|---|
| `Trading Strategies Backtesting System/SPY_5_years` | Untouched Phase 0 | `115,777` | `b064ed66db2296ff6d4d8f1751c28d531bf955f110a57da26ea8821352d04237` | `MATCH` |
| `data/SPY.csv` | Untouched Phase 0 | `122,043` | `2adb569c1a52751aa43799cd85ca427f2943af88ceb543102e9cf92e849ea248` | `MATCH` |
| `data/AAPL.csv` | Untouched Phase 0 | `118,423` | `10944d1fe692f4b1dac6891ec9ef0b18966ccc35ed56060d0bc9c0119cc0e07e` | `MATCH` |
| `data/NVDA.csv` | Untouched Phase 0 | `119,382` | `4038960e12e1f3a89727f7830a9129f9c3573c10235eedbd1bbc8efe0a12e890` | `MATCH` |
| `data/AMZN.csv` | Untouched Phase 0 | `114,283` | `dd0587e17eea41a3f8cc08400348cca1c1a65e7e9c0a1c9a26bc9803d776891e` | `MATCH` |
| `data/GOOGL.csv` | Untouched Phase 0 | `521,624` | `f9db90a66d1a976af33d17996a427e334adf07809f8de0927a0213b10a9fe516` | `MATCH` |
| `data/TSLA.csv` | Untouched Phase 0 | `112,524` | `1f92ea3c65381ba8846de4eefbcc49040c50381cf03e4804f501c134fdd0daeb` | `MATCH` |
| `.venv/pyvenv.cfg` | Untouched Phase 0 | `517` | `408a219bbb15862f688619159bdb67d0a9ab3ed15791e3d99955d16dbd319168` | `MATCH` |
| `data/runs.db` | Accepted Option 1 | `18,366,464` | `84753203b6c087b194e0d805e811ac3c39f5400b502b007712e2ea8d277d672c` | `ACCEPTED` |
| `data/runs.db-wal` | Accepted Option 1 | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` | `ACCEPTED` |
| `data/runs.db-shm` | Accepted Option 1 | `32,768` | `fd4c9fda9cd3f9ae7c962b0ddf37232294d55580e1aa165aa06129b8549389eb` | `ACCEPTED` |
| `data/runs.db.pre_v1.20261222T071633978371Z.bak` | Retained Backup | `18,366,464` | `8c52ffde65d622f82f5f91f74a7e96ea8361378ac9271b9624dba92074d1c9c4` | `INTACT` |
| `data/runs.db.pre_v1.20261222T071633978371Z.bak-wal` | Retained Backup | `0` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` | `INTACT` |
| `data/runs.db.pre_v1.20261222T071633978371Z.bak-shm` | Retained Backup | `32,768` | `fd4c9fda9cd3f9ae7c962b0ddf37232294d55580e1aa165aa06129b8549389eb` | `INTACT` |

**Historical Incident Record (`PHASE2-INC-20261222-RUNS-DB-MIGRATION-V1`):**
- On `2026-12-22T07:16:33.978371+00:00`, prior `task-2434` imported unguarded `tests/test_v2_features.py` before P2-02 removed import-time DB initialization, applying additive Migration v1 (`v1_provenance_and_snapshot_refs`) to `data/runs.db` after writing the WAL-safe backup.
- Prior Phase 2 attempt (`0dc519756cbb697abc41dc1aaa6b39fd0a318f8f`, docs `38faa948e7723e654dadbe0dbdbb86cb29d7a114`) scored `15/18` (`PHASE 2 INCOMPLETE — REVIEW REQUIRED`).
- User explicitly chose **Option 1**: retain the migrated `data/runs.db` and preserve all backup artifacts untouched. Independent disposable-copy verification confirmed `backup_integrity_ok=True`, `migrated_integrity_ok=True`, `rows_backup=79`, `rows_migrated=79`, `original_columns_matched=15`, `row_diffs=0`, `field_diffs=0`, `legacy_unknown_count=79`, `snapshot_refs_count=0`.

---

## 28. Candidate identity, fingerprints, and evidence attribution

| Field | Value |
|---|---|
| `candidate_execution_commit` | `f18868c7e4551c8bb8f6a0c932edd756655f5762` |
| `candidate_git_tree_sha` | `950af64e028c1530b56013c2acf6ed8564165648` |
| `execution_source_fingerprint` | `84bc251709df8d48478359d4b8b4f8699e5856c35d4430dc01111e90a8389dac` (`137` files; excludes only `phase-2-evidence.json` & `phase-2-verification-report.md`) |
| `production_module_fingerprint` | `ee93df896cb47db9e3fce6079919571d02f34a635b1b5ce971cc12831e0fd9d4` (`13` modules) |
| `live_verification_commit` | `f18868c7e4551c8bb8f6a0c932edd756655f5762` |
| Wheel provenance | `tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl` (`c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec`) |
| Evidence artifact | `docs/tradingview-rs/phase-2-evidence.json` |
| DB integrity reference | `docs/tradingview-rs/phase-2-db-integrity-reference.json` |

---

## 29. Final Phase 2 readiness evaluation

Executed after committing docs:

```bash
.venv-tv-migration/bin/python scripts/run_all_tests.py \
  --evaluate-phase2-readiness \
  --phase2-evidence docs/tradingview-rs/phase-2-evidence.json \
  --db-integrity-reference docs/tradingview-rs/phase-2-db-integrity-reference.json
```

Evaluates all **18** fail-closed checks: commit/tree/ancestry, execution source fingerprint + `137`-file inventory + clean working tree, `13`-module production fingerprint, pinned upstream binding & wheel without Polars, Phase 2A D-01 gate (`27/27`), strict R-02A Phase 0 (`68/68`), Phase 1 (`47/47`), Phase 2 (`26/26` + 13 anchor IDs), dual Baseline A (`313/313` each + 4 ROC-AUCs), Baseline B (`37/37` values + fixture & content SHAs), independently derived regression delta (`has_new_regression=false`), frontend build (`tsc` + `vite build`), 15-scenario Chrome browser verification (`15/15`, `0` page errors), live TV integration (`7/7` + bounded live smoke + exact offline replay), accepted DB integrity reference (`8` untouched + `3` accepted DB + `3` backups), upstream repo clean, and `phase3_started=false`.

---

## 30. Remaining limitations, known failures, and subsequent-phase scope

- **`KNOWN PRE-EXISTING FAILURE`:** `tests/challenge_m2_harness.py` (line 383 `SyntaxError`) and `tests/challenge_m3_harness.py` (GRU ROC-AUC `< 0.85`) — identical on frozen `v3` and candidate.
- **`DEFERRED — APPROVED LATER PHASE`:**
  - Phase 3: intraday/weekly intervals, FX session-aware resampling, calendar-aware annualization.
  - Phase 4: `18F`/`24F` macro & fundamentals, economic calendar, `purged_v2`, fold-aware preprocessing.
  - Phase 5: live WebSocket quotes/streaming bars.
  - Phase 6: SQLite-backed paper trading.
  - Phase 7: complete `yfinance` removal, 6-instrument prefetch, full 16-scenario browser matrix, final docs.

---

## 31. Final Verdict and Phase 3 Authorization Gate

All ten targeted Phase 2 audit findings (`P2-01` through `P2-10`) are implemented, tested, documented, and verified against final execution candidate `f18868c7e4551c8bb8f6a0c932edd756655f5762`. Work is **stopped strictly before Phase 3** pending independent review and explicit Phase 3 authorization.

**PHASE 2 CORRECTIONS COMPLETE — READY FOR INDEPENDENT AUDIT BEFORE PHASE 3**
