# Phase 2 final verification and independent audit

**Phase 2 is complete. Phase 3 may begin after review.** No Phase 3 work was performed.

The execution candidate is `7ecc7f9f8da59cb8822ec755daef89eb3f290e56` on `codex/tradingview-rs-migration`. This report and [the machine-readable evidence](phase-2-evidence.json) supersede the earlier verdict at `6a315747`. The original 36 sections below are historical. Their candidate IDs, test counts and restore implementation describe the earlier pass.

## Five corrections verified

| Finding | Evidence on the final candidate |
| --- | --- |
| P2-02B | With only a job manager injected, jobs and history use its store and cache across two application lifespans. External ownership survives shutdown. Conflicting objects and paths fail at construction. |
| P2-03B | Snapshot, replay manifest and dataset version pins must match verified provenance. Contradictory local CSV identities and invalid pins leave no run or snapshot reference behind. |
| P2-05B | An uncached NASDAQ:AAPL request fails offline in sweep and walk-forward views with zero provider fetches. Cache hits, cell runs and fold runs remain offline. Replay-only pins stay confined to their backtest. |
| P2-06C | The evaluator checks 21 browser scenarios, including replay identity, both disabled actions, source routing, settings and offline fetch counts. The positive control passes. Negative tests cover contradictory browser fields, live evidence and build artifacts. |
| P2-10D | SQLite copies into the locked destination connection and verifies or rolls back through that connection. Closing a second file descriptor used for syncing released the kernel lock in an intermediate implementation. SQLite now handles file synchronization. A separate process attempts writes at each critical stage. Crash recovery preserves divergent data and startup refuses unresolved journals. |

The independent reproduction used a disposable database. A second process committed a table during replacement and rollback erased it before the final fix. After the fix the same probe reported a locked database during rollback capture, before and during replacement, after sidecar cleanup and before rollback cleanup. The committed tests additionally cover uncheckpointed WAL rows, forced termination and recovery.

## Final verification

| Check | Result |
| --- | --- |
| Offline contracts | Phase 0 passed 68/68, Phase 1 passed 47/47 and Phase 2 passed 53/53. No skips. |
| Baseline A | Both Python environments passed 313 checks each with zero mismatches. |
| Baseline B | The daily fixture reproduced 1,254 bars and 37 values. |
| Isolated candidate | Both workspaces passed 137/137 unit and API tests and 89/89 end-to-end tests. |
| Frozen v3 | Workspace A passed 135/136 and workspace B passed 136/136 unit and API tests. Both passed 89/89 end-to-end tests. |
| Regression comparison | Both regression commands exited 1. The existing M2 syntax error and M3 GRU threshold failure remain. The frozen workspace A SPY failure cleared. No new failures, changed signatures or reduced discovery. |
| Frontend | TypeScript and Vite passed. Vite warned about bundle size. Headless Chrome passed 21/21 with no page or console errors. |
| Live data | All 7 integration tests passed. The AMEX:SPY backtest saved one reference. Offline manifest replay made zero provider calls and matched the live return exactly. Cleanup succeeded. |
| Integrity | All 14 hashes matched before and after the run, including the accepted database, its sidecars and three retained backup files. No production restore was run. The upstream checkout remained clean at `5794fe4a` and v3 remained at `5bd22a69`. |
| Readiness | All 18 checks passed with the explicit accepted database reference. |

To reproduce the final gate from the repository root with the verified frontend build present, run

```sh
.venv-tv-migration/bin/python scripts/run_all_tests.py --evaluate-phase2-readiness --db-integrity-reference docs/tradingview-rs/phase-2-db-integrity-reference.json
```

---

# Historical report from 6a315747

# QuantBacktester — Phase 2 Verification Report (Targeted Follow-Up Correction Pass)

**Overall Verdict:** `PHASE 2 TARGETED CORRECTIONS COMPLETE — READY FOR INDEPENDENT AUDIT BEFORE PHASE 3`

> **Summary:** All seven remaining independent audit findings (**P2-02A**, **P2-03A**, **P2-05A**, **P2-06A/B**, **P2-08A**, **P2-09A**, **P2-10A/B/C**) have been resolved across eight focused commits (`6c889b9..9d7370c`) on `codex/tradingview-rs-migration`, ending at final execution candidate `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` (Git tree `b4674abdfa06a34bf301b86c6617a42c08dfe984`). Every verification gate passes freshly against that candidate: Phase 0 offline (`68/68`), Phase 1 offline (`47/47`), Phase 2 offline (`45/45` — `21/21` in `test_phase2_daily_migration.py` and `24/24` in `test_phase2_hardening.py`, including the unmodified positive control and all 34 negative readiness mutations plus dual legacy/TradingView Chapter 6 notebook execution), dual Baseline A (`313/313`, `0` mismatches in both `.venv` and `.venv-tv-migration`), Baseline B (`37/37` frozen values + `1,254`-bar `content_sha256`), frozen-`v3` vs candidate isolated regressions (`has_new_regression=false`, candidate WS-A `137/137`, WS-B `137/137`, E2E `89/89`, `disposable_runs_db_created=false`), frontend production build (`tsc --noEmit` + `vite build` in `733ms` with verified `dist_artifacts` SHA-256 hashes), 18-scenario headless Google Chrome Playwright verification (`18/18`, `console_errors=[]`, `page_errors=[]`, `exit_code=0`), fresh live TradingView integration (`7/7`), committed bounded live engine smoke + exact offline `manifest_replay` (`cleanup_ok=true`, `snapshot_refs_persisted=1`, `offline_replay_provider_calls=0`, `replay_total_return_diff=0.0`), upstream `tradingview-rs` read-only cleanliness (`main` @ `5794fe4a`), and the accepted Option 1 post-migration database integrity reference (`DB_REF_OK=True`, `8` untouched protected files + `3` accepted DB files + `3` retained backup files). Phase 3 has **not** been started (`phase3_started: false`).

---

## 1. Executive verdict

- **Verdict:** `PHASE 2 TARGETED CORRECTIONS COMPLETE — READY FOR INDEPENDENT AUDIT BEFORE PHASE 3`
- **Phase 2A (D-01):** `VERIFIED — OFFLINE` — committed at `2ff7411afb61d141db0dae476dddb41daa28dd38`, Phase 1 readiness gate `27/27 PASS` (kept closed).
- **Previously resolved findings kept closed:** `D-01`, `P2-01`, `P2-04`, `P2-07`, `R-02A`, `R-03A`, and all prior Phase 0/1 checkpoints.
- **Seven targeted follow-up findings resolved:** `P2-02A`, `P2-03A`, `P2-05A`, `P2-06A/B`, `P2-08A`, `P2-09A`, `P2-10A/B/C` — all `VERIFIED — SOURCE`, `VERIFIED — OFFLINE`, `VERIFIED — BROWSER`, and `VERIFIED — LIVE` as applicable.
- **Database retention decision (Option 1):** User explicitly authorized retaining migrated `data/runs.db` (`PHASE2-INC-20261222-RUNS-DB-MIGRATION-V1`; `79/79` historical rows matched across all `15` original columns) and keeping pre-v1 backups intact and unstaged.
- **Phase 3 started:** **No** (`phase3_started: false`).

---

## 2. Starting and ending repository state

| Item | Value | Evidence |
|---|---|---|
| Primary repository | `/Users/jasonpham/PycharmProjects/QuantBacktester` | `VERIFIED — SOURCE` |
| Active branch | `codex/tradingview-rs-migration` | `VERIFIED — SOURCE` |
| Frozen original branch | `v3` @ `5bd22a699ab1e949c88b849160f8eb82bbf6f612` | `VERIFIED — SOURCE` |
| Prior Phase 2 attempt | Candidate `0dc519756cbb697abc41dc1aaa6b39fd0a318f8f`, tree `49504b06364a8d90aaf7b68c274ded20ea72cdc9`, docs `38faa948e7723e654dadbe0dbdbb86cb29d7a114` (`15/18`) | `VERIFIED — SOURCE` |
| Prior hardening pass | Candidate `f18868c7e4551c8bb8f6a0c932edd756655f5762`, tree `950af64e028c1530b56013c2acf6ed8564165648`, docs `c6989538a10029d8d34404cba2007246628950d3` | `VERIFIED — SOURCE` |
| Starting HEAD of this pass | `c6989538a10029d8d34404cba2007246628950d3` | `VERIFIED — SOURCE` |
| Final execution candidate SHA | `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` | `VERIFIED — SOURCE` |
| Final candidate Git tree SHA | `b4674abdfa06a34bf301b86c6617a42c08dfe984` | `VERIFIED — SOURCE` |
| Upstream repo | `/Users/jasonpham/tradingview-rs/tradingview-rs` (`main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`, clean) | `VERIFIED — SOURCE` |
| Migration venv | `.venv-tv-migration` (CPython `3.14.7`, `tradingview-rs 0.4.7`, `pandas 3.0.3`, `pyarrow 26.0.1`, `torch 2.15.0`, `exchange-calendars 4.13.4`, `httpx 0.29.0`, `python-dotenv 1.2.4`, `playwright 1.66.1`, `polars_installed=false`) | `VERIFIED — OFFLINE` |
| Legacy venv | `.venv` (untouched; `.venv/pyvenv.cfg` SHA-256 matches Phase 0) | `VERIFIED — OFFLINE` |
| Untracked working-tree files | `data/runs.db.pre_v1.20261222T071633978371Z.bak`, `-shm`, `-wal` (intentionally preserved, never staged) | `VERIFIED — SOURCE` |

---

## 3. Seven-finding resolution matrix (`P2-02A` through `P2-10A/B/C`)

| Finding | Commit SHA(s) | Key Files Modified | Verification & Result | Label |
|---|---|---|---|---|
| **P2-02A** App-factory lifecycle, ownership & partial injection | `6c889b9514ed4a64a28399893293d7da1faf389f` | `web/backend/app.py`, `web/backend/history.py`, `tests/test_phase2_hardening.py` | `TestP202AFactoryLifecycleAndOwnership` (`8/8` PASS): partial injection uses isolated per-app temp dir, never touches ambient DB/cache; `job_manager.cache is app.state.tv_cache`; owned resources close on lifespan exit and recreate on re-entry; external resources never closed; startup failure cleans up | `VERIFIED — OFFLINE` |
| **P2-03A** Reject missing, mislabeled & contradictory TradingView provenance | `9a823f541142e25942485f4cfb25cbb5d75fab79` | `web/backend/history.py`, `tests/tv_stub_support.py`, `tests/test_v3_features.py`, `tests/test_ml_ensembles_and_pure_ml.py`, `scripts/run_phase2_browser_smoke.py`, `tests/test_phase2_hardening.py` | `TestP203AStrictProvenancePersistence` (`7/7` PASS) + adapted `test_v3_features` & `test_ml_ensembles_and_pure_ml` (`21/21` combined): zero fallback to `legacy_unknown` for new runs; rejects missing/empty/unknown/typo providers, legacy-vs-TV contradictions, and cross-instrument/alias mismatches | `VERIFIED — OFFLINE` |
| **P2-05A** Block unresolved `legacy_unknown` across Sweep/WFA & preserve data-source settings | `e0f8bd55b41ac187bc80c753ac8ceb315bd3dbeb` | `web/frontend/index.html`, `web/frontend/src/App.tsx`, `web/frontend/src/components/ParameterSweepView.tsx`, `web/frontend/src/components/WalkForwardView.tsx`, `scripts/run_phase2_browser_smoke.py` | `18/18` Chrome Playwright scenarios PASS (`console_errors=[]`, `page_errors=[]`, `exit_code=0`): both buttons `disabled` AND submission handlers guarded; `forbidden_post_count=0` across view navigation; `adjustment`/`session_type`/`drop_incomplete_last_bar`/`allow_partial_history` preserved and stale replay pins cleared | `VERIFIED — BROWSER` |
| **P2-06A/B** Candidate-derived test inventories, behavioral browser/build/live checks & positive control | `fd4f2194c11550871ff1b9b0d1050f15577f8926`, `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` | `scripts/run_phase2_live_smoke.py`, `scripts/phase2_readiness.py`, `tests/test_phase2_hardening.py` | Unmodified positive control PASS (`18/18`) + all 34 negative mutations (29 prior + 4 newly reproduced auditor mutations + missing DB ref) FAIL on their exact expected check; `run_phase2_live_smoke.py` committed and executed cleanly (`exit_code=0`, `cleanup_ok=true`, `offline_replay_provider_calls=0`) | `VERIFIED — OFFLINE`, `VERIFIED — LIVE` |
| **P2-08A** Chapter 6 notebook dual legacy & TradingView execution | `491178b056f4daf1f313c5bb755ea3753d5a66a1` | `tests/test_phase2_daily_migration.py` | `test_notebook_chapter6_workflows_legacy_and_tradingview` PASS: unmodified cells `1, 3, 4, 6, 7, 9, 10, 11, 13, 14, 15, 18, 20, 22, 24, 26, 28` executed offline (`socket.create_connection` blocked, `MPLBACKEND=Agg`, fixed seeds) on BOTH `LEGACY:SPY_5Y` and migrated Baseline B `AMEX:SPY` (`1,254` bars) with finite outputs for all 6 models | `VERIFIED — OFFLINE` |
| **P2-09A** Deterministic GC lock sync & `BacktestJobManager` commit-cancel boundary | `08386e9b39a2b6577c32523381edaf19ededd15b` | `Trading Strategies Backtesting System/tv_cache.py`, `web/backend/history.py`, `web/backend/jobs.py`, `tests/test_phase2_hardening.py` | `TestP209DeterministicConcurrency` PASS (`49/49` combined with Phase 1 suites): 4 GC interleavings × 5 iterations with `_on_before_gc_lock`/`_on_after_gc_lock` + non-blocking `flock(LOCK_EX\|LOCK_NB)` proof; 9+ real `BacktestJobManager` cancel/commit-boundary scenarios with acyclic lock ordering `history._lock -> job.commit_lock` | `VERIFIED — OFFLINE` |
| **P2-10A/B/C** Continuous EXCLUSIVE restore lock, genuine uncheckpointed WAL & `SIGKILL` crash recovery | `6291bb338e56a242492a706c9a410bfadbeaf3bc` | `web/backend/history.py`, `tests/test_phase2_hardening.py` | `TestP210FailureSafeSQLiteRestore` (`4/4` methods, 20+ scenarios) PASS: continuous `PRAGMA locking_mode=EXCLUSIVE` + `BEGIN EXCLUSIVE; COMMIT;` blocks external writers & readers; genuine uncheckpointed WAL precondition proved on copies across 12 failure stages; real subprocess `SIGKILL` across 8 stages + fresh-process `recover_interrupted_restore()` + idempotent repeat | `VERIFIED — OFFLINE` |

---

## 4. Prior Phase 2 commit history (`af5e9a0..c698953`)

All commits descend linearly on `codex/tradingview-rs-migration` from frozen `v3` (`5bd22a69`) with zero rebases, amends, squashes, resets, merges, or pushes:

- `af5e9a0ae72d5d556b926839d51cf5b1f04377cf` — `P2-01` Accepted post-migration DB integrity reference (Option 1).
- `ea9211d954faa16eb82c1362e2ee1bc3cb4ae8cb` — `P2-02` Eliminated import-time DB initialization.
- `b3d9d23a0bd5f0bd1e2b4ff630271000e2b4b933` — `P2-03` Atomic TradingView snapshot persistence invariants.
- `bd7d92014fe76965b6b3e32dd786c6e91ed66e1` — `P2-10` Initial failure-safe SQLite `restore_from_backup()`.
- `9bf8b3c1ca6050fb3ed2cc6e91ed66e12a1404fa` — `P2-04, P2-05` TradingView `AMEX:SPY` default and `legacy_unknown` Load guards.
- `e5361634eb00a2ea69f3b1c58b1706a81950a297` — `P2-07, P2-08` All 37 Baseline B values, matched-input parity, and Ch. 1–4 notebook execution.
- `d88a96c2977ed66851ca866a73af8496710f1ce0` — `P2-09` Initial cancellation-vs-commit boundary.
- `f18868c7e4551c8bb8f6a0c932edd756655f5762` — `P2-06, P2-09, P2-10` Prior readiness hardening & 15-scenario browser harness (docs commit `c6989538a10029d8d34404cba2007246628950d3`).
- `6c889b9..9d7370c` — Eight commits listed in Section 3 resolving `P2-02A` through `P2-10A/B/C`.

*(This verification report and `docs/tradingview-rs/phase-2-evidence.json` are committed in one separate docs-only commit immediately after `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f`, preserving exact execution-source fingerprint binding.)*

---

## 5. D-01 and Phase 2A readiness gate (kept closed)

`VERIFIED — OFFLINE` — Commit `2ff7411afb61d141db0dae476dddb41daa28dd38` reconciled stale metadata in `docs/tradingview-rs/phase-1-evidence.json` against Phase 1 candidate `ab4a38c44931b8d9bad3c56a4109234b6504d8e3` (tree `7d7d585457bc9af13a02813941d99d2b9e154cfa`), passing `--evaluate-phase1-readiness` with **`27/27 PASS` (exit `0`)**. Not reopened.

---

## 6. Architecture preservation

`VERIFIED — SOURCE` — No parallel provider, cache, calendar, database, or framework was introduced. All Phase 1 modules (`market_calendar.py`, `tv_symbols.py`, `tv_provider.py`, `tv_cache.py`) are reused directly. Frozen strategy/ML math modules (`backtester.py`, `strategy.py`, `preprocessing_pipeline.py`, `LogisticRegression.py`, `ensemble_models.py`) remain unchanged.

---

## 7. Historical-data consumer inventory and migration status

| Consumer | Status | Evidence |
|---|---|---|
| `Trading Strategies Backtesting System/pipeline.py` | Migrated to `MarketDataCache` / `TradingViewProvider`; no `yfinance` fallback | `VERIFIED — OFFLINE`, `VERIFIED — LIVE` |
| `Trading Strategies Backtesting System/engine.py` | Single-snapshot provenance via `load_dataset_with_provenance()`, bypass tagging | `VERIFIED — OFFLINE`, `VERIFIED — LIVE` |
| `Trading Strategies Backtesting System/sweep.py` | Daily controls, snapshot pinning, `data_provenance` | `VERIFIED — OFFLINE` |
| `Trading Strategies Backtesting System/walk_forward.py` | Daily controls, snapshot pinning, `data_provenance` | `VERIFIED — OFFLINE` |
| `scripts/fetch_data.py` | `MarketDataCache` + `HistoricalBatch`, safe `--out-dir`, Phase 4 flags rejected exit `2` | `VERIFIED — OFFLINE` |
| `Trading Strategies Backtesting System/TradingNotebook.ipynb` | Ch. 1–4 & Ch. 6 verified offline on both `LEGACY:SPY_5Y` and migrated `AMEX:SPY` | `VERIFIED — OFFLINE` |
| `web/backend/history.py` | Migration v1, strict P2-03A provenance validation, continuous EXCLUSIVE restore lock, durable restore journal & `recover_interrupted_restore()` | `VERIFIED — OFFLINE` |
| `web/backend/app.py`, `jobs.py`, `schemas.py` | P2-02A isolated factory ownership & repeated lifespans; P2-09A commit-cancel boundary & acyclic locking | `VERIFIED — OFFLINE`, `VERIFIED — BROWSER` |
| `web/frontend/src/*` | `AMEX:SPY` default, P2-05A Sweep/WFA `legacy_unknown` guards, preserved data-source settings, favicon data URI | `VERIFIED — BROWSER` |

---

## 8. Daily data contract and instrument-specific behavior

`VERIFIED — OFFLINE` / `VERIFIED — LIVE` — Canonical `"1D"` interval; `Interval.ThreeHours` blacklisted; `"dividends"` default adjustment with crypto `Unadjusted` fallback; `"regular"` default session; `drop_incomplete_last_bar=True`; FX Sunday 22:00 UTC mapped to Monday logical session via `MarketCalendar.utc_to_session_date()`; `Volume` never forward-filled.

---

## 9. Dataset identity and legacy compatibility

`VERIFIED — OFFLINE` / `VERIFIED — LIVE` — `LEGACY:SPY_5Y` (`1,254` rows, `legacy_csv`), `LEGACY_CSV:<STEM>` (`data/*.csv`, `legacy_csv_local`), bare `"SPY"` strictly resolves to TradingView `AMEX:SPY` with zero local CSV shadowing.

---

## 10. DataPipeline public API compatibility

`VERIFIED — OFFLINE` — `DataPipeline.__init__` preserves positional/keyword aliases, rejects alias conflicts, supports multi-ticker `MultiIndex` DataFrames without forward-filling `Volume`, protects legacy CSVs via `assert_safe_export_path()`, and keeps lazy imports so `.venv` passes Baseline A untouched.

---

## 11. CLI and notebook verification (P2-08A)

`VERIFIED — OFFLINE`:
- `scripts/fetch_data.py` passed all CLI, alias conflict, partial failure, `--out-dir` traversal rejection, export, and Phase 4 flag rejection (`--with-fundamentals`, `--with-calendar` → exit `2`) tests.
- `test_notebook_chapter1_cells_execute_in_isolation` executed legacy Ch. 1–4 + real migrated TradingView `AMEX:SPY` cell (`df_tv_spy`, `1,254` bars).

### Cell-by-Cell Chapter 6 Notebook Verification Matrix (`test_notebook_chapter6_workflows_legacy_and_tradingview`)

Executed unmodified with `socket.create_connection` blocked, `MPLBACKEND=Agg`, and fixed random seeds on **both** `LEGACY:SPY_5Y` and migrated Baseline B `AMEX:SPY` (`1,254` bars):

| Cell Index | Notebook Role | Legacy `LEGACY:SPY_5Y` | Migrated TV `AMEX:SPY` | Output Assertion |
|---|---|---|---|---|
| `1` | Imports & setup | `PASS` | `PASS` | Executed unmodified |
| `3` | Legacy data loading | `PASS` | `PASS` | `1,254` rows loaded |
| `4` | Migrated TradingView acquisition | `PASS` (populated cache) | `PASS` (populated cache) | `provider="tradingview"`, `canonical_symbol="AMEX:SPY"` |
| `6, 7, 9, 10, 11, 13, 14, 15` | Ch. 2–4 feature engineering, LR, backtests | `PASS` | `PASS` | Finite metrics & signals |
| `18` | Ch. 6 workflow setup / `LogisticRegression (14F)` | `PASS` | `PASS` | Finite metrics |
| `20` | `MLP` training & evaluation | `PASS` | `PASS` | Finite metrics |
| `22` | `LSTM` training & evaluation | `PASS` | `PASS` | Finite metrics |
| `24` | `GRU` training & evaluation | `PASS` | `PASS` | Finite metrics |
| `26` | `1D-CNN` training & evaluation | `PASS` | `PASS` | Finite metrics |
| `28` | `Transformer` + `master_dl_table` & heatmaps | `PASS` | `PASS` | All 6 models finite in `master_dl_table` |

---

## 12. Backtesting, ML, sweep, and walk-forward integration

`VERIFIED — OFFLINE` — `engine.run_backtest()`, `sweep.run_parameter_sweep()`, and `walk_forward` pin one snapshot per execution via `load_dataset_with_provenance()`, record `metadata["data_provenance"]`, mark bypasses `replayable=False`/`ephemeral_bypass=True`, and prevent mid-execution snapshot mixing.

---

## 13. FastAPI application factory lifecycle, ownership & partial injection (P2-02A)

`VERIFIED — OFFLINE` — `RunHistoryStore.is_closed` property added in `web/backend/history.py`; `create_app()` in `web/backend/app.py` accepts optional `history_store`/`job_manager` kwargs with strict resource isolation:

- **Partial injection isolation:** When one resource is injected and another omitted, missing resources are created inside a per-app temporary directory — never touching ambient `data/runs.db` or shared cache roots.
- **Dependency-ordered construction:** `job_manager.cache is app.state.tv_cache`.
- **Deferred DB creation:** Omitting `db_path`/`history_store` leaves DB creation lazy until lifespan startup; importing `web.backend.app` creates zero DB artifacts.
- **Ownership tracking & repeated lifespans:** Owned resources close cleanly on lifespan exit and recreate on re-entry; externally injected resources are never closed by app shutdown; startup failures unwind already-created owned resources cleanly.
- **Verification:** `TestP202AFactoryLifecycleAndOwnership` (`8/8` PASS) + `TestP202ImportAndLifecycleIsolation` (`9/9` subprocess/discovery scenarios PASS) + candidate WS-A/WS-B `disposable_runs_db_created=False`.

---

## 14. Strict TradingView provenance persistence validation (P2-03A)

`VERIFIED — OFFLINE` — `web/backend/history.py::save_run()` enforces `_ALLOWED_RUN_PROVIDERS`, `_classify_dataset_source()`, and `_check_tv_identity_consistency()`:

- Zero fallback to `legacy_unknown` for new runs.
- Rejects missing/empty provenance, unknown/typo providers, bare symbol with legacy provider, legacy identity with TradingView provenance, snapshot belonging to a different instrument/alias, and incompatible `dataset_version`.
- Persistence rejection marks the job `status="failed"` without emitting a success event.
- Pre-existing historical `legacy_unknown` records remain readable and comparable (tested via direct SQLite insertion in `tests/test_phase2_hardening.py` and `scripts/run_phase2_browser_smoke.py`).
- Shared offline helper `tests/tv_stub_support.py` (`make_stub_cache`, `to_session_frame`) adapts `tests/test_v3_features.py` and `tests/test_ml_ensembles_and_pure_ml.py` cleanly.
- **Verification:** `TestP203AStrictProvenancePersistence` (`7/7` PASS) + `TestP203AtomicSnapshotPersistence` (`17/17` sub-scenarios PASS) + `test_v3_features` + `test_ml_ensembles_and_pure_ml` (`21/21` combined).

---

## 15. Asynchronous jobs & deterministic commit-cancel boundary (P2-09A)

`VERIFIED — OFFLINE` — Added `commit_lock` / `on_committed` hook in `web/backend/history.py` and `commit_lock` / `committed` flag on `BacktestJob` in `web/backend/jobs.py`:

- **Acyclic lock order:** `history._lock -> job.commit_lock` strictly enforced; `cancel()` releases locks before `_persist_job()` and returns `cancel_accepted=True` vs `cancel_accepted=False` accurately.
- **Error boundary:** `PersistenceInvariantError` leaves job `status="failed"` (never falsely `cancelled` or `completed`).
- **Verification:** `TestP209DeterministicConcurrency::test_real_job_manager_cancellation_and_commit_boundaries` (9+ real `BacktestJobManager` scenarios) PASS.

---

## 16. Deterministic GC lock synchronization (P2-09A)

`VERIFIED — OFFLINE` — Added optional `_on_before_gc_lock` / `_on_after_gc_lock` hooks in `Trading Strategies Backtesting System/tv_cache.py::prune_unreferenced_snapshots()`.

- `TestP209DeterministicConcurrency::test_first_registration_vs_gc_interleavings`: executes **4 GC interleavings × 5 iterations** using deterministic barrier hooks and non-blocking `flock(LOCK_EX | LOCK_NB)` assertions proving lock exclusion and zero premature snapshot collection or dangling references.

---

## 17. SQLite Migration v1 implementation

`VERIFIED — OFFLINE` — Verified exclusively against disposable isolated databases (`data/runs.db` was never modified in this pass): exclusive `<db_dir>/locks/db_migration.lock`, `schema_migrations`, WAL-safe `sqlite3.Connection.backup()`, `PRAGMA integrity_check == "ok"`, additive Migration v1 inside `BEGIN IMMEDIATE ... COMMIT` (10 provenance columns + `snapshot_refs` with `ON DELETE CASCADE`).

---

## 18. Continuous EXCLUSIVE restore lock, genuine WAL & `SIGKILL` recovery matrix (P2-10A/B/C)

`VERIFIED — OFFLINE` — `web/backend/history.py` implements `_compute_db_logical_digest()`, `_write_restore_state()` (durable JSON journal: `"preparing" | "rollback_captured" | "replacing" | "verified"`), `_strict_unlink_sidecars()` (raises on `OSError`, never suppresses), `_atomic_copy_replace()`, idempotent `recover_interrupted_restore()`, and `restore_from_backup()` holding continuous **`PRAGMA locking_mode=EXCLUSIVE` + `BEGIN EXCLUSIVE; COMMIT;`** across rollback capture, `PRAGMA journal_mode=DELETE`, AND `os.replace()`.

### 20-Row SQLite Restoration, Uncheckpointed WAL & `SIGKILL` Matrix (`TestP210FailureSafeSQLiteRestore`)

| # | Test Scenario | Mechanism Verified | Expected Outcome | Result |
|---|---|---|---|---|
| 1 | `p210a_late_writer_blocked` | External writer & reader while `EXCLUSIVE` lock held across rollback capture → `os.replace` | Blocked with `OperationalError: database is locked`; zero write loss | `PASS` |
| 2 | `p210b_wal_after_lock` | Genuine uncheckpointed WAL (`wal_only_2` only in `-wal`, proved on copies) | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 3 | `p210b_wal_after_backup_read` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 4 | `p210b_wal_after_tmp_create` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 5 | `p210b_wal_after_backup_exec` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 6 | `p210b_wal_after_candidate_integrity` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 7 | `p210b_wal_before_rollback_capture` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 8 | `p210b_wal_after_rollback_capture` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 9 | `p210b_wal_before_replace` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 10 | `p210b_wal_during_replace` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 11 | `p210b_wal_after_sidecar_cleanup` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 12 | `p210b_wal_after_replace` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 13 | `p210b_wal_before_rollback_cleanup` | Genuine uncheckpointed WAL + failure injection | `RuntimeError`, target retains `{"orig_1", "wal_only_2"}` | `PASS` |
| 14 | `p210c_sigkill_before_rollback_capture` | Real subprocess `os.kill(SIGKILL)` + fresh-process `recover_interrupted_restore()` | `recovered_rollback`/`recovered_pre_replace` → `{"orig_1", "wal_only_2"}`; repeat → `"clean"` | `PASS` |
| 15 | `p210c_sigkill_after_rollback_capture` | Real subprocess `SIGKILL` + fresh recovery + idempotent repeat | `{"orig_1", "wal_only_2"}`; journal deleted; repeat → `"clean"` | `PASS` |
| 16 | `p210c_sigkill_after_candidate_integrity` | Real subprocess `SIGKILL` + fresh recovery + idempotent repeat | `{"orig_1", "wal_only_2"}`; journal deleted; repeat → `"clean"` | `PASS` |
| 17 | `p210c_sigkill_before_replace` | Real subprocess `SIGKILL` + fresh recovery + idempotent repeat | `{"orig_1", "wal_only_2"}`; journal deleted; repeat → `"clean"` | `PASS` |
| 18 | `p210c_sigkill_during_replace` | Real subprocess `SIGKILL` + fresh recovery + idempotent repeat | `{"orig_1", "wal_only_2"}`; journal deleted; repeat → `"clean"` | `PASS` |
| 19 | `p210c_sigkill_after_sidecar_cleanup` | Real subprocess `SIGKILL` + fresh recovery + idempotent repeat | `{"orig_1", "wal_only_2"}`; journal deleted; repeat → `"clean"` | `PASS` |
| 20 | `p210c_sigkill_after_replace` & `before_rollback_cleanup` | Real subprocess `SIGKILL` + fresh recovery + idempotent repeat | `after_replace` → `{"orig_1", "wal_only_2"}`; `before_rollback_cleanup` → `recovered_forward` `{"bak_1", "bak_2"}`; repeat → `"clean"` | `PASS` |

*(Plus empty destination, overwrite existing, corrupt backup, missing backup, active reader/writer contention, and `db_migration.lock` contention covered in `test_all_remaining_restore_matrix_scenarios`.)*

---

## 19. React integration and 18-scenario Chrome browser verification (P2-05A)

`VERIFIED — BROWSER` — Built `web/frontend/dist` served by isolated uvicorn + disposable SQLite DB (seeded directly via SQLite with 1 genuine pre-migration `legacy_unknown` run) + deterministic fake TradingView provider in headless Google Chrome (`playwright` `channel="chrome"`), `scripts/run_phase2_browser_smoke.py`:

- **Command:** `scripts/run_phase2_browser_smoke.py --json-out .../scratch/p2f_browser.json`
- **Candidate commit:** `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f`
- **Result:** **`18/18 PASSED`**, **`exit_code: 0`**, **`console_errors: []`**, **`page_errors: []`** (favicon data URI eliminated prior `/favicon.ico` 404).

| # | Scenario | Status | Key Verified Evidence |
|---|---|---|---|
| 1 | `health_ok` | `PASS` | `provider="tradingview-rs"`, `version="0.4.7"` |
| 2 | `cold_cache_tv_default` | `PASS` | `selected_dataset_id="AMEX:SPY"`, `provider="tradingview"`, `canonical_symbol="AMEX:SPY"` |
| 3 | `warm_cache_tv_default` | `PASS` | `served_from="cache"`, `provider_fetches=0` |
| 4 | `provider_unavailable_no_legacy_fallback` | `PASS` | `status="failed"`, `selected_dataset_id="AMEX:SPY"`, error `"Simulated TradingView upstream outage"` |
| 5 | `explicit_offline_cache_only_miss` | `PASS` | `status="failed"`, `NASDAQ:AAPL` cache-only miss |
| 6 | `symbol_search_autocomplete` | `PASS` | Selected `AMEX:SPY` (`TV cached`) |
| 7 | `backtest_and_provenance` | `PASS` | Run `4f1b7475d371`, `snapshot_sha256="2d69fc278ed92ed3072ea1286da0e9cd6e099df6bd91faf4c644cd2b22a4ed9a"` |
| 8 | `history_replay_snapshot` | `PASS` | `served_from="manifest_replay"`, exact matching SHA |
| 9 | `history_rerun_latest` | `PASS` | `new_snapshot_sha256="2d4084f1d62b252accac0babbbfe549f0b875ee9a9d14bf9ee227c8a9350dc0e"`, `differs=true` |
| 10 | `missing_snapshot_error` | `PASS` | `status="failed"`, `"Snapshot missing: 0000...0000"` |
| 11 | `legacy_unknown_explicit_dataset_prompt` | `PASS` | Inline prompt + explicit `AMEX:SPY` rerun (`runs_after=9`) |
| 12 | `legacy_unknown_load_no_silent_execution` | `PASS` | `no_auto_exec=true`, `cancel_stays_blocked=true` |
| 13 | `legacy_unknown_blocks_sweep_and_wfa_views` | `PASS` | `sweep_disabled=true`, `wfa_disabled=true`, `sweep_dataset_value=""`, `wfa_dataset_value=""` |
| 14 | `view_navigation_preserves_unknown_block_zero_posts` | `PASS` | `forbidden_post_count=0`, `block_persisted_across_views=true` |
| 15 | `replay_pin_cleared_on_config_change` | `PASS` | `served_from_after_change="provider"`, `effective_adjustment="splits"` |
| 16 | `explicit_legacy_spy_5y_and_csv_routing` | `PASS` | `spy_5y_provider="legacy_csv"`, `csv_spy_provider="legacy_csv_local"` |
| 17 | `return_from_legacy_to_tradingview` | `PASS` | `provider="tradingview"` |
| 18 | `sweep_and_wfa_preserve_data_source_settings` | `PASS` | `sweep_adjustment="splits"`, `sweep_session_type="extended"`, `cell_adjustment="splits"`, `cell_session_type="extended"`, `replay_pin_cleared=true` |

---

## 20. Frontend production build and `dist_artifacts` SHA-256 verification

`VERIFIED — OFFLINE` — Executed on candidate `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` in `cwd=web/frontend`:

- **Command:** `cd web/frontend && ./node_modules/.bin/tsc --noEmit && ./node_modules/.bin/vite build`
- **Exit codes:** `tsc_exit_code=0`, `vite_build_exit_code=0` (`733ms`).
- **Verified `dist_artifacts`:**
  - `index.html`: `4ded7f027da6ac04a194c7596c7dcd629b6ad8736b2af457a29b48901d8d066c`
  - `assets/index-B9v8Mq8Z.css`: `aea9cbcd295a587a2a91f325c6cd0c2fe642b93794b5aad85f1dbb8527e732b9`
  - `assets/index-CJon4jIb.js`: `de6831b6795e7b9827f9f1ffb9c4a6a4e91d40f0899af2058562322e5ca470f1`

---

## 21. Legacy Baseline A verification

`VERIFIED — OFFLINE` — Dual-environment verification:

| Environment | Result | Checks | Mismatches |
|---|---|---|---|
| `.venv` (legacy, untouched) | `PASS` (exit `0`) | `313` | `0` |
| `.venv-tv-migration` | `PASS` (exit `0`) | `313` | `0` |

Exact ROC-AUCs from `tests/fixtures/legacy_baselines.json`: `basic_raw=0.8564545047064097`, `basic_smoothed=0.8443523083818916`, `extended_raw=0.8759524876736889`, `extended_smoothed=0.8676602420439266`.

---

## 22. TradingView Baseline B acquisition and 37-value verification

`VERIFIED — LIVE` / `VERIFIED — OFFLINE`:
- Fixture: `tests/fixtures/tv_daily_baseline_b.json` (SHA-256 `42440d947a7ff7c3f26ad1f2472cbdedba7b54e66e7bbd6ed9b9139066251be8`).
- Canonical identity: `AMEX:SPY`, `1D`, `dividends`, `regular`, `coverage_decision="PROCEED"`, `1,254` bars, `split_policy="legacy_v1_phase2_pre_purged_v2"`.
- `content_sha256`: `501533bf834258e2cd735804beb9a2e57c1d02f3f423c209662fb5fc92edcca4`
- `snapshot_sha256`: `abd7cf5b3155f48821a2f7f61c690d796f06a1c65fcbedf1b5a12c191d4a52f4`
- `replay_manifest_id`: `79273a0a7583dfb87a25ba7713abbb150ff0208690bb047f543f279db45cba08`
- **All `37/37` frozen numerical/metadata values verified** (`offline_reproduction_passed=true`) inside `test_baseline_b_offline_deterministic_reproduction` and validated directly by `phase2_readiness.py`.

---

## 23. Numerical difference classification

`VERIFIED — OFFLINE` — `1,254/1,254` identical session dates between `AMEX:SPY` and `LEGACY:SPY_5Y`. Differences (`max_close_rel_diff=0.005727`, `MACrossover` `0.18398` vs `0.18541`) arise solely from provider/dividend-adjustment vintage. Matched-input parity passes across OHLCV, `4F`/`14F` features, ordering, target, splits, scaling, RSI, LR, and `MLHybrid`. Zero implementation regressions.

---

## 24. Phase 0 and Phase 1 offline suites on candidate `9d7370c`

`VERIFIED — OFFLINE` — Executed directly against `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f`:
- **Phase 0 offline (`--phase0-only --strict-phase0`):** **`68/68 PASSED`** (`exit=0`, `0` failed, `0` errors, `0` skipped).
- **Phase 1 offline (`--phase1-only`):** **`47/47 PASSED`** (`exit=0`, `0` failed, `0` errors, `0` skipped).

---

## 25. Frozen-`v3` vs candidate isolated regression matrix

`VERIFIED — OFFLINE`:

| Suite | Frozen `v3` (`5bd22a6`) WS-A | Frozen `v3` WS-B | Candidate (`9d7370c`) WS-A | Candidate WS-B |
|---|---|---|---|---|
| `disposable_runs_db_created` | `True` | `True` | **`False`** | **`False`** |
| `cleaned_up` | `True` | `True` | **`True`** | **`True`** |
| `existing_unit_and_api` | `135/136` (SPY shadowing fail) | `136/136` | **`137/137`** | **`137/137`** |
| `e2e_4tier` | `89/89` | `89/89` | **`89/89`** | **`89/89`** |
| `challenge_m1_harness.py` | PASS | PASS | PASS | PASS |
| `challenge_m2_harness.py` | `KNOWN PRE-EXISTING FAILURE` (line 383 SyntaxError) | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` |
| `challenge_m3_harness.py` | `KNOWN PRE-EXISTING FAILURE` (GRU ROC-AUC `< 0.85`) | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` | `KNOWN PRE-EXISTING FAILURE` |
| `challenge_m4_harness.py` | PASS | PASS | PASS | PASS |
| `stress_test_challenger2.py` | PASS | PASS | PASS | PASS |
| `has_new_regression` | `false` | `false` | **`false`** | **`false`** |

---

## 26. Phase 2 offline suite and anchor verification

`VERIFIED — OFFLINE` — Executed directly on candidate `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` (`--phase2-only`):
- **`45/45 PASSED`** (`exit=0`, `0` failed, `0` errors, `0` skipped).
- Per-file candidate-derived discovery counts: `test_phase2_daily_migration.py: 21`, `test_phase2_hardening.py: 24`.
- All mandatory Phase 2 anchor test IDs passed, including `test_notebook_chapter6_workflows_legacy_and_tradingview`.

---

## 27. Positive-control & 34-case negative readiness mutation matrix (P2-06A/B)

`VERIFIED — OFFLINE` — `TestP206ReadinessHardeningAndMutations::test_positive_control_and_34_targeted_negative_mutations`:
- **Unmodified positive control** (built from live `_discover_candidate_test_ids`, real `web/frontend/dist` SHAs, full 18-scenario browser map, and full live smoke object): **`PASS` (`18/18`, `blocking_failures=[]`)**.
- **All 34 targeted negative mutations** (29 original + 4 newly reproduced auditor mutations + missing DB integrity reference) **failed their exact expected check**:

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
| 30 | `30_browser_stub_and_console_err` *(new)* | `isolated_browser_smoke_test` | `FAIL_AS_EXPECTED` |
| 31 | `31_live_smoke_zero_refs_diff9_exit1` *(new)* | `live_tv_integration_7_of_7` | `FAIL_AS_EXPECTED` |
| 32 | `32_fabricated_consistent_live_id` *(new)* | `live_tv_integration_7_of_7` | `FAIL_AS_EXPECTED` |
| 33 | `33_frontend_echo_skipped` *(new)* | `frontend_tsc_and_vite_build` | `FAIL_AS_EXPECTED` |
| 34 | `missing_db_integrity_reference` | `protected_files_11_unchanged` | `FAIL_AS_EXPECTED` |

---

## 28. Fresh live TradingView integration tests (`7/7`)

`VERIFIED — LIVE` — Executed directly against candidate `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f`:
- **Command:** `LIVE_TV_TESTS=1 MPLCONFIGDIR=/tmp .venv-tv-migration/bin/python scripts/run_all_tests.py --live-only --include-live --json-out .../scratch/p2f_live.json`
- **Result:** **`7/7 PASSED`** (`exit=0`, `discovered=7`, `executed=7`, `passed=7`, `failed=0`, `errors=0`, `skipped=0`).

---

## 29. Committed bounded live engine smoke & exact offline replay (P2-06B)

`VERIFIED — LIVE` — Executed via committed opt-in script `scripts/run_phase2_live_smoke.py --include-live` (`LIVE_TV_TESTS=1`; exits `2` without opt-in flags; closes only `store.close()` with zero `prov.close()` error):

- `commit`: `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f`
- `exit_code`: `0`, `passed`: `true`, `assertions_passed`: `true`, `process_completed`: `true`, `cleanup_ok`: `true`, `cleanup_error`: `null`
- `search_query`: `"SPY"`, `search_hits_count`: `5`, `search_top_symbol`: `"AMEX:SPY"`
- `backtest_resolved_symbol`: `"AMEX:SPY"`, `backtest_provider`: `"tradingview"`, `backtest_dataset_version`: `1`
- `backtest_snapshot_sha256`: `232cdad18eb2f765364168b82098f4e62b74d0f477634ef9e250627108344b7a`
- `backtest_replay_manifest_id`: `558e694399e52ce0c20113abcbe48619f8ca3c17131f9215ba755016b71df3fa`
- `snapshot_refs_persisted`: `1` (exact matching SHA, manifest ID, and `dataset_version=1`)
- `offline_replay_served_from`: `"manifest_replay"`, `offline_replay_provider_calls`: `0`
- `backtest_total_return`: `0.06745718613120014`, `offline_replay_total_return`: `0.06745718613120014`, `replay_total_return_diff`: `0.0`, `offline_replay_matched`: `true`

---

## 30. Protected-file integrity and accepted Option 1 database reference

`VERIFIED — OFFLINE` — `validate_accepted_db_integrity_reference()` returned **`ok=True, problems=[]`**:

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

---

## 31. Historical incident preservation

`PHASE2-INC-20261222-RUNS-DB-MIGRATION-V1` (`2026-12-22T07:16:33.978371+00:00`) remains permanently recorded in `docs/tradingview-rs/phase-2-db-integrity-reference.json` and `docs/tradingview-rs/phase-2-evidence.json` (`historical_prior_phase2_attempt`). User authorized **Option 1** (retain migrated `data/runs.db`, keep backup files untouched and unstaged). Zero production DB mutations occurred during this pass.

---

## 32. Upstream repository verification

`VERIFIED — SOURCE` — `/Users/jasonpham/tradingview-rs/tradingview-rs` on branch `main` at commit `5794fe4a6f0cfc94383d588f59a389b2ab193389` with clean working tree (`tradingview-rs==0.4.7`, Rust core `0.5.0`, wheel `tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl`, SHA-256 `c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec`, no Polars).

---

## 33. Candidate identity, fingerprints, and evidence attribution

| Field | Value |
|---|---|
| `candidate_execution_commit` | `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` |
| `candidate_git_tree_sha` | `b4674abdfa06a34bf301b86c6617a42c08dfe984` |
| `execution_source_fingerprint` | `35ad959149c1250a76f5383fdf3fbfbaf42dad70eaca36b6a00747c7033640d4` (`139` files; excludes only `phase-2-evidence.json` & `phase-2-verification-report.md`) |
| `production_module_fingerprint` | `da3d533e47d0bf32c061edb8f77ef655ebead96c6a7c298344baff28b1906849` (`13` modules) |
| `live_verification_commit` | `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` |
| `browser_smoke_test.candidate_commit` | `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` |
| `frontend_build.candidate_commit` | `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f` |
| Evidence artifact | `docs/tradingview-rs/phase-2-evidence.json` |
| DB integrity reference | `docs/tradingview-rs/phase-2-db-integrity-reference.json` |

---

## 34. Final Phase 2 readiness gate execution

Executed immediately after the docs-only commit:

```bash
MPLCONFIGDIR=/tmp .venv-tv-migration/bin/python scripts/run_all_tests.py \
  --evaluate-phase2-readiness \
  --phase2-evidence docs/tradingview-rs/phase-2-evidence.json \
  --db-integrity-reference docs/tradingview-rs/phase-2-db-integrity-reference.json
```

Evaluates all **18** fail-closed checks: commit/tree/ancestry, execution source fingerprint + `139`-file inventory + clean working tree, `13`-module production fingerprint, pinned upstream binding & wheel without Polars, Phase 2A D-01 gate (`27/27`), strict candidate-derived R-02A Phase 0 (`68/68`), Phase 1 (`47/47`), Phase 2 (`45/45` + anchor IDs incl. dual Ch. 6 notebook), dual Baseline A (`313/313` each + 4 ROC-AUCs), Baseline B (`37/37` values + fixture & content SHAs), independently derived regression delta (`has_new_regression=false`), frontend build (`tsc` + `vite build` + `dist_artifacts` SHAs), 18-scenario behavioral Chrome browser verification (`18/18`, `0` page/console errors), live TV integration (`7/7` candidate-derived IDs + strict committed bounded live smoke + exact offline replay), accepted DB integrity reference (`8` untouched + `3` accepted DB + `3` backups), upstream repo clean, and `phase3_started=false`.

---

## 35. Known pre-existing failures and deferred later-phase scope

- **`KNOWN PRE-EXISTING FAILURE`:** `tests/challenge_m2_harness.py` (line 383 `SyntaxError`) and `tests/challenge_m3_harness.py` (GRU ROC-AUC `0.8482743164500225 < 0.85`) — identical on frozen `v3` and candidate `9d7370c`.
- **`DEFERRED — APPROVED LATER PHASE`:**
  - Phase 3: intraday/weekly intervals, FX session-aware resampling, calendar-aware annualization.
  - Phase 4: `18F`/`24F` macro & fundamentals, economic calendar, `purged_v2`, fold-aware preprocessing.
  - Phase 5: live WebSocket quotes/streaming bars.
  - Phase 6: SQLite-backed paper trading.
  - Phase 7: complete `yfinance` removal, 6-instrument prefetch, full browser matrix closure, final docs.

---

## 36. Final verdict and Phase 3 stop gate

All seven remaining Phase 2 independent audit findings (`P2-02A`, `P2-03A`, `P2-05A`, `P2-06A/B`, `P2-08A`, `P2-09A`, `P2-10A/B/C`) are implemented, verified freshly against final execution candidate `9d7370ca5f9ef27474dfff3e18e7bbe37cac941f`, and bound into `docs/tradingview-rs/phase-2-evidence.json`. Work is **stopped strictly before Phase 3** pending independent review and explicit Phase 3 authorization.

**PHASE 2 TARGETED CORRECTIONS COMPLETE — READY FOR INDEPENDENT AUDIT BEFORE PHASE 3**
