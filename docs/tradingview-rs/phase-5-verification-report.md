# Phase 5 Verification Report — Live Streaming & Closed-Bar Confirmation

- **Branch:** `codex/tradingview-rs-migration`
- **Starting commit (Phase 5 base):** `3371c65cd05822c84ddb619a5c3c9f4ab9de0319` (Phase 4 docs closeout; approved Phase 4 code `26207e08f0e82d24681641ac55791bf464940c91`)
- **Candidate code commit (final approved):** `cc7bee107eaecefdcb3c5cc84169ae509f853d72`
- **Candidate tree SHA:** `273289d7502cc64881b4e8a630eba0c6426bb586`
- **Frozen `v3`:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (unchanged)
- **Upstream `tradingview-rs`:** `/Users/jasonpham/tradingview-rs/tradingview-rs` at `5794fe4a6f0cfc94383d588f59a389b2ab193389` (binding `0.4.7`, read-only, clean)
- **Evidence JSON:** [phase-5-evidence.json](phase-5-evidence.json)
- **Status:** **Dual independent review approval achieved** (`Neon High` frozen `LGTM` on `cc7bee107eaecefdcb3c5cc84169ae509f853d72`; `Astra Medium` frozen `NITS ONLY` on `cc7bee107eaecefdcb3c5cc84169ae509f853d72`). All Round 6 offline, baseline, build, browser, and isolated regression gates passed with zero new regressions. Local only (nothing pushed); Phase 6 (paper trading) not started.

## Dual Independent Review Approval (Freeze-on-Pass)

- **Reviewer 1 — Antigravity `gemini-4-neon`, `thought_level: high` (Round 6, `cc7bee107eaecefdcb3c5cc84169ae509f853d72`):** **`LGTM`** (0 Critical, 0 Important, 0 Minor). Independently executed `tests/test_live_streaming.py` in isolated disposable temp storage (`40/40 passed in 7.110s`). Frozen for Phase 5. Thread: [Phase 5 Follow-up Review R6 — Gemini 4 Neon High](t3-thread://v2/0ec0b204-625d-4c57-ab4a-8c86c3d2eb2e/thread:delegated-task:command%3Amcp%3Aa56b945b-c8d7-4c5c-aa5e-926833060727%3Adelegate-task%3Ap5-review-neon-r6-cc7bee1)
- **Reviewer 2 — Codex `gpt-6.3-astra`, `reasoning_effort: medium` (Round 6, `cc7bee107eaecefdcb3c5cc84169ae509f853d72`):** **`NITS ONLY`** (0 Critical, 0 Important, 1 optional Minor test nit). Independently verified tests 38–40 and the direct `_burst()` overflow reproduction (failing on Round 5 `22194b3`, passing on Round 6 `cc7bee1`). Frozen for Phase 5. Thread: [Phase 5 Follow-up Review R6 — GPT 6.3 Astra Medium](t3-thread://v2/0ec0b204-625d-4c57-ab4a-8c86c3d2eb2e/thread:delegated-task:command%3Amcp%3Aa56b945b-c8d7-4c5c-aa5e-926833060727%3Adelegate-task%3Ap5-review-astra-r6-cc7bee1)

### Independent Review & Remediation History

| Round | Candidate SHA | Reviewer 1 (`gemini-4-neon` High) | Reviewer 2 (`gpt-6.3-astra` Medium) | Remediation Commit(s) |
| :--- | :--- | :--- | :--- | :--- |
| 2 | `8ef5721` | `NEEDS WORK` (4 Critical, 4 Important, 4 Minor) | `NEEDS WORK` (1 Critical, 9 Important, 2 Minor) | `4677fce`, `9378ca2` |
| 4 | `9378ca2` | `NEEDS WORK` (12/12 R2 resolved; 2 Important + 2 Minor new) | `NEEDS WORK` (10/12 fixed, 2/12 partial; 1 Critical + 3 Important + 1 lean nit new) | `22194b3` |
| 5 | `22194b3` | `NEEDS WORK` (4/4 R4 resolved; 1 Important stale `verify_task` + 1 Minor `liveWs.ts`) | `NEEDS WORK` (5/5 R4 resolved; 1 Critical grace remount bypass + 1 Important post-yield overflow stall) | `cc7bee1` |
| 6 | `cc7bee1` | **`LGTM`** (0 findings; **frozen**) | **`NITS ONLY`** (1 optional `test_39` nit; **frozen**) | None (approved closeout) |

## Phase 5 Implemented Scope & Correctness Guarantees

Phase 5 implements live streaming and closed-bar confirmation only, keeping upstream `tradingview-rs 0.4.7` (`5794fe4a`) strictly unmodified and leaving Phase 6 paper trading unstarted (`subscribe_paper` / `unsubscribe_paper` return `NOT_IMPLEMENTED_PHASE6`).

- **Single-worker live ownership & disable flags (`web/backend/live_manager.py`, `web/backend/app.py`):** `LiveOwnerLock` preserves the final lock-path component without `.resolve()` and rejects symlinks via parent-only resolution plus `O_NOFOLLOW` before `ftruncate`. Supports both `QUANT_DISABLE_LIVE` and `QUANT_DISABLE_LIVE_TRADING` (`1`, `true`, `yes`, `on`). Opens zero upstream sockets before subscriber demand and cancels all tasks on shutdown.
- **Multiplexed transport & status (`web/backend/app.py`, `web/backend/schemas.py`):** Exposes `WS /api/live/ws` (`subscribe_quotes`, `unsubscribe_quotes`, `subscribe_bars`, `unsubscribe_bars`), `GET /api/live/quotes/events` (SSE fallback), and `GET /api/live/status` reporting subscriber counts, reconnects, drains, invalid/duplicate counts, delay, and ownership.
- **Upstream subscription sharing & capacity (`web/backend/live_manager.py`, `Trading Strategies Backtesting System/tv_provider.py`):**
  - Enforces `ConnectionBudget(max_connections=4)` with `_max_stream_slots = 3` (1 slot reserved for historical/backfill requests). Fails fast with `STREAM_CAPACITY_EXCEEDED` (WS) / HTTP `429` (SSE).
  - Excludes requested quote symbols and bar keys from idle eviction; rolls back newly opened streams or restores `GRACE_IDLE` outside `start_lock`; tracks `entry.connecting` so concurrent same-symbol subscribers share in-flight setup at maximum capacity; cancels `watchdog_task`/`consumer_task` on idle EOF and rollback teardown.
  - Registers the authoritative callback at subscription creation and drains the companion iterator without redispatching (preventing 1,024-slot Rust `mpsc` stalls). Handles PyO3 `asyncio.Future` `stop()` safely and refreshes auth cookies without losing credentials.
- **Quote validation & bar confirmation state machine (`web/backend/live_manager.py`):**
  - Rejects invalid prices and out-of-order older quotes (`ts < last_quote_ts`) without clearing staleness; deduplicates duplicate callbacks; marks stale feeds.
  - Uses calendar-aligned `get_historical` polling (`live_transport="poll_historical"`) for extended, premarket, and postmarket sessions, preserving retry schedules on unconfirmed newest bars even when an earlier bar advances `last_finalized_bar_ts`.
  - Classifies `bootstrap`, `forming`, `finalized`, and `late_correction` bars; confirms closure by a subsequent bar or verified historical completeness after calendar close (never elapsed time alone), retrying unknown completeness before reporting `UNCONFIRMED_BAR_SKIPPED`.
  - Preserves `BACKFILLING`/`CONNECTING`/`RECONNECTING` across grace-period unsubscribe/remount (restoring `GRACE_IDLE` on completion if still subscriber-less). Tracks `verify_gen` on `verify_task` and cancels stale timers on generation bump and `drain_dead`/`pending_overflow` teardown.
  - Stops overflowing generations immediately on `pending_overflow` to protect `last_finalized_bar_ts`; checks `not ok or drain_dead or entry.pending_overflow` after post-connect yields; recovers full gaps from `last_finalized_bar_ts` on `RECONCILE_OVERFLOW`; coalesces `reconcile_buffer` forming updates without losing finalized bars. `LiveSubscriber.deliver` preserves finalized bars over incoming disposable events.
- **Frontend watchlist & WebSocket proxy (`web/frontend/src/api/liveWs.ts`, `components/LiveWatchlistBar.tsx`, `components/TopBar.tsx`, `App.tsx`, `api/client.ts`, `types/backtest.ts`, `styles/app.css`, `vite.config.ts`):** Enforces `QUALIFIED_SYMBOL_RE` (`EXCHANGE:SYMBOL`) client- and server-side, starts with an empty watchlist (zero upstream sockets on load), surfaces per-symbol `Limit`/`Retry`/`Stale` status, supports SSE fallback, and enables Vite dev WebSocket proxying (`ws: true`).
- **Offline & opt-in live test harnesses (`tests/test_live_streaming.py`, `tests/test_live_tv_integration.py`, `scripts/run_all_tests.py`, `scripts/run_phase5_browser_smoke.py`):** 40 deterministic offline tests (`test_01`–`test_40`, covering 37/100/140 bootstrap bursts, >1,024 uninterrupted events, 5,000-event/5-reconnect recovery, overflow, corrections, polling, capacity/rollback/remount/verify_gen races, and shutdown), 6 browser smoke scenarios including Vite dev `<StrictMode>`, and an opt-in `LIVE_TV_TESTS=1` 5-second live quote/bar smoke.

## Phase 5 Local Commits (`3371c65..cc7bee1`)

| SHA | Summary |
| :--- | :--- |
| `9fe4ed10ad65d1cb426dd193a37a86182dad73fa` | Phase 5: add live streaming hub, multiplexed WS/SSE, watchlist bar, and tests |
| `8ef5721c7c05d9b15c4d5321668d555c12b34c81` | Phase 5: fix bootstrap/reconnect edge cases, extended grace polling, and integration import order |
| `4677fced25eec1e04cfddf1875b04d1966bc9c31` | Phase 5: remediate R2 review findings across lock, provider, hub, watchlist, and tests |
| `9378ca2a2564aebb455fcaf0f2c7eab1217618d5` | Phase 5: preserve poll retries on partial advance, safe batch rollback, and reconnect counter guard |
| `22194b36920c0894aea8cd83f1e0f774bda43865` | Phase 5: fix pending overflow race, backfill EOF, batch rollback/exclusion, and in-flight connect sharing |
| `cc7bee107eaecefdcb3c5cc84169ae509f853d72` | Phase 5: preserve BACKFILLING across grace remount, handle post-yield overflow, and track verify_gen |

**Diff stat (`3371c65..cc7bee1`):** 16 files changed, 7,662 insertions, 12 deletions. Full per-file breakdown is recorded in [phase-5-evidence.json](phase-5-evidence.json).

## Round 6 Verification Results (Executed on `cc7bee107eaecefdcb3c5cc84169ae509f853d72`)

All Round 6 artifacts are stored under `/private/tmp/quant-phase5-round6/`. Every run used `.venv-tv-migration/bin/python` (Python 3.14.7, pandas 3.0.3) with isolated disposable paths for `QUANT_RUNS_DB_PATH`, `QUANT_TV_CACHE_ROOT`, `MPLCONFIGDIR`, and `XDG_CACHE_HOME` (legacy `.venv` untouched except for the read-only Baseline A parity run).

| Gate | Result |
| :--- | :--- |
| Phase 0 strict offline (`--phase0-only`) | PASS — **68/68** (`exit=0`, `30.627s`) |
| Phase 1 offline (`--phase1-only`) | PASS — **47/47** (`exit=0`, `13.777s`) |
| Phase 2 offline (`--phase2-only`) | PASS — **53/53** (`exit=0`, `79.926s`) |
| Phase 3 intraday & calendar (`tests/test_intraday_and_calendar.py`) | PASS — **10/10** (`exit=0`, `2.195s`) |
| Phase 4 offline (`--phase4-only`) | PASS — **200/200** (`exit=0`, `328.799s`) |
| Phase 5 offline (`--phase5-only`) | PASS — **40/40** (`exit=0`, `16.844s`) |
| **Offline suites total** | **418/418 passed, 0 failed, 0 errors, 0 skipped** |
| Baseline A (`.venv-tv-migration`) | PASS — **313/313**, `mismatch_count: 0` (`exit=0`) |
| Baseline A (`.venv`, legacy untouched) | PASS — **313/313**, `mismatch_count: 0` (`exit=0`) |
| Frontend build (`npm --prefix web/frontend run build`, `tsc && vite build`) | PASS — `exit=0` (`1610` modules, `680ms`; existing >500 kB chunk warning retained) |
| Existing regression (`--existing-only --workspace-mode both`) | `has_new_regression: false`; WS-A & WS-B each **347/347** unit/API (`exit=0`), **89/89** `e2e_4tier` (`exit=0`), M1/M3/M4/stress passed (`exit=0`); wrapper `exit=1` solely from pre-existing `tests/challenge_m2_harness.py:line383_SyntaxError` in both workspaces |
| Phase 2 browser regression (`br_p2.json`) | PASS — **21/21** scenarios; 0 page errors, 0 console errors |
| Phase 3 browser regression (`br_p3.json`) | PASS — **9/9** scenarios; 0 page errors, 0 console errors |
| Phase 4 browser regression (`br_p4.json`) | PASS — **15/15** scenarios; 0 page errors, 0 console errors |
| Phase 5 browser smoke (`br_p5.json`) | PASS — **6/6** scenarios (`idle_zero_upstream`, `watchlist_ws_stream_and_filters`, `ws_reconnect_recovery`, `unsubscribe_and_close_cleanup`, `sse_fallback`, `vite_dev_strictmode_ws_proxy` with `active_ws_clients=1`, `upstream_subs_created=1`); 0 page errors, 0 console errors |
| **Browser smokes total** | **51/51 passed, 0 page errors, 0 console errors** |
| Integrity & protected files (`integrity.json`) | PASS — `db_integrity: true`, `db_integrity_errors: []`; `v3` `5bd22a69` unchanged; upstream `5794fe4a` clean; `AGENTS.md` git-excluded; only the 3 retained untracked `data/runs.db.pre_v1.*` backups; `PHASE4-NOTE-20261229-WAL-SIDECAR-CLEAN-CLOSE` preserved |
| Live TradingView smoke (`LIVE_TV_TESTS=1`) | **Skipped separately** pending explicit authorization |

## Known Pre-Existing Failures & Optional Non-Blocking Nits

1. **`tests/challenge_m2_harness.py:383` (`SyntaxError`):** Pre-existing failure observed identically in both `workspace_A` and `workspace_B` (untouched).
2. **`tests/challenge_m3_harness.py` (intermittent `GRU_ROC_AUC_LT_0.85`):** Pre-existing intermittent risk; **passed** in both `workspace_A` (`7.907s`) and `workspace_B` (`8.067s`) during Round 6.
3. **Optional Astra R6 Minor nit (`tests/test_live_streaming.py:2631`, `test_39`):** `loop.call_soon(_burst)` adds an extra scheduling turn so the burst arrives after reconnect completion. Astra independently confirmed calling `_burst()` directly fails on Round 5 (`22194b3`) and passes on Round 6 (`cc7bee1`). Intentionally left unchanged in this documentation-only closeout so the approved, dual-frozen code commit `cc7bee107eaecefdcb3c5cc84169ae509f853d72` remains untouched.

## Explicit Limitations & Rollback

- **Separately skipped live verification:** The opt-in 5-second live TradingView quote/bar smoke ([test_live_tv_integration.py](../../tests/test_live_tv_integration.py), gated by `LIVE_TV_TESTS=1`) was not executed offline. Real-market extended-session polling cadence, upstream WebSocket latency, and rate-limit behavior remain unverified until explicitly authorized.
- **Single-worker constraint:** Live streaming requires `--workers 1` guarded by `live_owner.lock`. Setting `QUANT_DISABLE_LIVE=1` or `QUANT_DISABLE_LIVE_TRADING=1` disables live mode cleanly.
- **Existing frontend bundle warning:** Vite reports `dist/assets/index-4X_m5OGy.js` (`660.34 kB`) exceeding 500 kB after minification; unchanged by Phase 5.
- **No paper trading in Phase 5:** `subscribe_paper` / `unsubscribe_paper` return `NOT_IMPLEMENTED_PHASE6`; no SQLite v2 or paper-trading tables were created.
- **Rollback:** Detach the live router/lifespan hooks in `web/backend/app.py` and `LiveWatchlistBar`/WS wiring in `web/frontend/src/App.tsx` and `web/frontend/src/components/TopBar.tsx`, or revert `3371c65..cc7bee1`. Zero database migrations or production data writes occurred in Phase 5, so historical backtests, runs, jobs, and SQLite v1 remain unaffected.

## Closeout Boundary

This documentation commit closes Phase 5 locally on `codex/tradingview-rs-migration`. Nothing has been pushed, merged, or altered in protected paths. **Execution stops here before Phase 6.**
