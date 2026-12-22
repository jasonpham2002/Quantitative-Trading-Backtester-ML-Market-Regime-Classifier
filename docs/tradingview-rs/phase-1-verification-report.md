# Phase 1 Verification Report — Phase 1A Prerequisites + Phase 1B Data Foundation

> **Date:** 2026-12-22 UTC  
> **Branch:** `codex/tradingview-rs-migration` (frozen `v3`: `5bd22a699ab1e949c88b849160f8eb82bbf6f612`; Phase 0 checkpoints: `0fd45694`, `edf7f6f`, `ed33788a`; Phase 1A commit: `1c2db8f`)  
> **Upstream Dependency:** `/Users/jasonpham/tradingview-rs/tradingview-rs` (`main`, read-only, `5794fe4a6f0cfc94383d588f59a389b2ab193389`, Python binding `0.4.7`, Rust core `0.5.0`)  
> **Artifacts:** [Synchronized Plan](tradingview_rs_migration_plan.md) · [Phase 1A Record](phase-1a-verification-record.md) · [Phase 1 Evidence](phase-1-evidence.json) · [Phase 0 Report (Historical)](phase-0-verification-report.md) · [Approved Wheels](approved_wheels.json)

---

## 1. Executive Summary & Phase 2 Readiness Decision

- **Final Recommendation:** **`GO FOR PHASE 2 REVIEW`** *(pending independent audit and explicit Phase 2 authorization — **Phase 2 has NOT started**).*
- **Phase 1A (Prerequisites):** All 12 audit items (`A-01`–`A-12`) and all 18 gate requirements passed and were committed separately at `1c2db8f` before any Phase 1B production file was created.
- **Phase 1B (Production Foundation):** Implemented `.env.example`, `.gitignore`, `market_calendar.py`, `tv_symbols.py`, `tv_provider.py`, `tv_cache.py`, `tests/test_tv_provider_and_cache.py`, and opt-in live Phase 1 integration tests — with **zero** modifications to existing production consumers, `data/*.csv`, `SPY_5_years`, `data/runs.db*`, `.venv/`, `v3`, or upstream `tradingview-rs`.
- **Headline Results:**
  - Phase 0 offline contracts: **`62/62` passed**, `0` skipped.
  - Phase 1 offline deterministic suite: **`16/16` passed**, `0` skipped (strict `0.4.7` contract mock validators).
  - Bounded live integration (`LIVE_TV_TESTS=1`): **`6/6` passed** (`43.8s`), plus structured 5-year `AMEX:SPY` (`1,253/1,253` sessions, `PROCEED`, `1` cold request → `0` subwindow cache-hit requests, exact replay match, content-deduplicated `force_refresh`) and 4 representative assets (`NASDAQ:AAPL`, `COINBASE:BTCUSD`, `BINANCE:BTCUSDT`, `FX_IDC:EURUSD` — all `PROCEED` with `0` missing leading/interior/trailing sessions).
  - Baseline A: **`313/313` checks, `0` mismatches** in both `.venv` and `.venv-tv-migration`.
  - Isolated `frozen-v3` vs `candidate` full regression: **`has_new_regression: false`** (`WS-B` `136/136`, `e2e_4tier` pass, `m1`/`m4`/`stress2` pass; only the 3 documented pre-existing `v3` failures remain).
  - Protected files: **`11/11` byte-for-byte identical** pre-Phase-0 vs post-Phase-1B.

---

## 2. Branch, Ancestry & Repository Isolation

- Migration branch: `codex/tradingview-rs-migration`
- `v3` (unchanged): `5bd22a699ab1e949c88b849160f8eb82bbf6f612`
- Phase 0 Checkpoint 1: `0fd45694b2a2d06c6813d9d698de15e6e9fc03d5`
- Phase 0 Checkpoint 2: `edf7f6f0ad1e0802d278bfa073eca8444f3120d1`
- Phase 0 Final Checkpoint: `ed33788a2bd38ca9dd885ffb09e13d4a6b0b3fdc`
- Phase 1A Commit: `1c2db8f62f333315f6a55fcc09438e8940c99122`
- Phase 1B Commits: recorded by Git after final documentation commit (§29). No push, merge, rebase, squash, or PR performed.

## 3. Initial & Final Git States (Both Repositories)

- QuantBacktester: started clean on `codex/tradingview-rs-migration` @ `ed33788a`; ends clean after Phase 1B local commits.
- Upstream `/Users/jasonpham/tradingview-rs/tradingview-rs`: strictly read-only, clean on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`.

## 4. Complete Authorized File-Change Inventory

- **Phase 1A (`1c2db8f`):** `scripts/phase0_readiness.py`, `scripts/run_all_tests.py`, `scripts/phase0_probes.py`, `tests/test_runner_safety.py`, `docs/tradingview-rs/tradingview_rs_migration_plan.md`, `docs/tradingview-rs/phase-1a-verification-record.md`.
- **Phase 1B New:** `.env.example`, `Trading Strategies Backtesting System/market_calendar.py`, `Trading Strategies Backtesting System/tv_symbols.py`, `Trading Strategies Backtesting System/tv_provider.py`, `Trading Strategies Backtesting System/tv_cache.py`, `tests/test_tv_provider_and_cache.py`, `docs/tradingview-rs/phase-1-verification-report.md`, `docs/tradingview-rs/phase-1-evidence.json`.
- **Phase 1B Modified:** `.gitignore`, `tests/test_live_tv_integration.py`, `tests/test_runner_safety.py`, `scripts/run_all_tests.py`, `docs/tradingview-rs/tradingview_rs_migration_plan.md`.
- **Zero unauthorized modifications** to `pipeline.py`, `engine.py`, `backtester.py`, `strategy.py`, `Market_Regime_Prediction/*`, `web/*`, `scripts/fetch_data.py`, `TradingNotebook.ipynb`, `requirements.txt`, `requirements-web.txt`, `data/*`, `SPY_5_years`, `phase-0-verification-report.md`, or `phase-0-evidence.json`.

## 5. Environment, Dependencies & Binding Provenance

Verified in `.venv-tv-migration/` (`.venv/` untouched): CPython `3.14.7`, `pandas 3.0.3`, `numpy 2.5.5`, `pyarrow 26.0.1`, `exchange-calendars 4.13.4`, `httpx 0.29.0`, `python-dotenv 1.2.4`, `tradingview-rs 0.4.7` (`5794fe4a`, `approved_wheels.json`), `torch 2.15.0`, `maturin 1.16.0`, **zero `polars`**.

## 6. Phase 1A Correction Matrix (`A-01`–`A-12`)

| ID | Requirement | Correction | Files / Functions | Verification | Positive Evidence | Negative Evidence | Observed Result | Uncertainty | Status | Owning Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **`A-01`** | Invalid evidence roots & schema enforcement | Reject non-`dict`/empty JSON roots & unsupported `schema_version` | `scripts/phase0_readiness.py` | Offline unit | Valid schema `3` passes | `null`, `[]`, `[1,2]`, `"hello"`, `123`, `true`, `false`, `{}`, schema `1,2,99,True,"","3"` rejected | All rejected safely | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 0/1A |
| **`A-02`** | Complete unique experiment identities | Exact Cartesian checks (56 fund, 28 depth, 5 round trips + FXCM, streaming) + restored full-matrix CLI | `scripts/phase0_readiness.py`, `scripts/phase0_probes.py` | Offline unit | Unique 56/28/5/streaming pass | Duplicate 56/28, anonymous rows, wrong IDs, 0 bars, unacked TTM change, missing stop, 0 post-exc callbacks fail | All negative cases caught | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 0/1A |
| **`A-03`** | Provenance & stale-evidence handling | Enforce `ALLOWED_PROVENANCE_STAGES` + all commit/checkpoint pins | `scripts/phase0_readiness.py` | Offline unit | Valid stages pass | `invented_stage`, wrong commit pin rejected | Enforced strictly | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 0/1A |
| **`A-04`** | Mandatory category eval & truthful verdicts | All 5 mandatory categories required; reused smoke = `historical_evidence_revalidated` | `scripts/phase0_readiness.py` | Offline unit | Reused smoke labeled `historical_evidence_revalidated` | Missing category or failing probe fails verdict | Consistent exit/JSON | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 0/1A |
| **`A-05`** | Candidate source fingerprint & pending mods | `collect_source_provenance` (`git_tree_sha`, mod/add/del/rename, exclusions, 64-hex fingerprint) | `scripts/run_all_tests.py` | Offline unit + isolated run | 64-hex fingerprint recorded | Missing fingerprint rejected; `.env` excluded | Reproducible snapshot identity | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1A–7 |
| **`A-06`** | Full regression comparison | `classify_regression_delta` compares WS-A/B + E2E + 5 harnesses & failure signatures | `scripts/run_all_tests.py`, `scripts/phase0_readiness.py` | Isolated `frozen-v3` vs `candidate` | Exact 5 known signatures matched; `has_new_regression: false` | Changed `m2` signature (`ImportError`) & failed E2E rejected | Full parity verified | Pre-existing `m2`/`m3`/`WS-A` tracked | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1A–7 |
| **`A-07`** | Empty response coverage | Compute expected sessions independently of returned bars when bounds known | `scripts/phase0_probes.py` (`analyze_daily_coverage`) | Offline unit | Closure-only Thanksgiving -> `0` expected | Empty `XNYS` Nov 24–28 -> `4` expected, `4` missing; unknown bounds -> `None` | Accurate semantics | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`A-08`** | Consecutive expected-session runs | Iterate ordered `expected_dates` index instead of calendar-day adjacency | `scripts/phase0_probes.py` (`_contiguous_expected_session_runs`) | Offline unit | Fri+Mon missing = `2` on `XNYS`, `1` each on `CRYPTO_24_7` | Wed+Fri across Thanksgiving = `2` on `XNYS` | Exact expected-session gaps | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`A-09`** | FX timestamp & DST separation | DST-aware `America/New_York` `17:00 ET` boundary (removed `+2h` hack) | `scripts/phase0_probes.py`, plan | Offline unit | EST `22:00Z`, EDT `21:00Z`/`22:00Z`, spring-forward & fall-back all map Mon–Fri | Naive UTC flagged separately | DST-safe boundary | None | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1/3 |
| **`A-10`** | JPM revenue classification | Downgraded "gross bank revenue" to `unresolved_revenue_definition` (`\$66.984B` vs `\$67.453B`, `\$469M` gap) | `scripts/phase0_probes.py`, plan §4.1/§9.6/R2 | Live + source audit | Documented cleanly in plan & SEC probe | `0/8` corroborated flagged `unresolved_revenue_definition` | Honest claim status | Impacts Phase 4 `fund_rev_yoy` | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 4 |
| **`A-11`** | SEC filing-vintage selection | `select_sec_filing_vintage` picks period-end + earliest filing independently of value | `scripts/phase0_probes.py` | Offline unit + live rerun | `34/48` corroborated (both orig & latest; restatements tracked separately) | Unit test proves `10-Q` selected even when `10-Q/A` matches value closer | Zero value-proximity bias | PIT vintage unavailable upstream | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 4 |
| **`A-12`** | Preserve prior Phase 0 achievements | Kept `phase-0-*` untouched, wheel manifest, Baseline A (`313/313`), 11 protected files | `docs/tradingview-rs/phase-0-*` | Dual-venv verify + SHA-256 | `313/313` in both venvs; `11/11` files identical | N/A | Zero regression | None | **`HISTORICAL EVIDENCE REVALIDATED`** | Phase 0 |

## 7. Corrected Readiness Evaluator & Negative Test Outcomes

`tests/test_runner_safety.py` (inside `62/62` Phase 0 offline pass) verified all 19+ negative cases across non-object JSON roots, schema versions, provenance stages, duplicate 56/28 matrices, unacknowledged contract changes, anonymous historical rows, wrong round-trip IDs, zero bar counts, streaming callback/stop/iter failures, missing source fingerprints, E2E failure, and changed `m2` failure signature.

## 8. Frozen `v3` Baseline vs Actual Migration Candidate Comparison

Both Phase 1A (`1c2db8f` parent) and Phase 1B (`1c2db8f` + Phase 1B overlay) ran isolated `WS-A` and `WS-B` against frozen `v3` (`5bd22a69`):
- `WS-A`: `135/136` (only known `data/SPY.csv` shadow), `e2e_4tier` pass, `m1`/`m4`/`stress2` pass, `m2` (`SyntaxError`) & `m3` (`GRU ROC-AUC < 0.85`).
- `WS-B`: `136/136` pass, `e2e_4tier` pass, `m1`/`m4`/`stress2` pass, `m2`/`m3` expected failures.
- `new_regressions: []`, `changed_signatures: []`, `reduced_discovery: []`, `has_new_regression: false`. All 4 temp workspaces created disposable DBs and cleaned up.

## 9. Production Architecture & Internal Component Interfaces

Four cohesive modules in `Trading Strategies Backtesting System/` with zero import-time I/O or network calls, injectable storage roots/clocks, zero `polars`, and zero `yfinance`:
- `market_calendar.py`: `MarketCalendar`, `SessionBounds`, `FinalizationDecision`, `get_market_calendar`, `infer_calendar_id`.
- `tv_symbols.py`: `InstrumentIdentity`, `SymbolResolver`, `validate_symbol_input`, `split_canonical_symbol`, `parse_search_candidate`, `verify_returned_symbol_info`, `AmbiguousSymbolError`, `SymbolIdentityMismatchError`.
- `tv_provider.py`: `TradingViewProvider`, `ProviderConfig`, `ConnectionBudget`, `SlotLease`, `TokenBucket`, `HistoricalFetchResult`, `normalize_historical_series`, `redact_secrets`, `_run_sync`.
- `tv_cache.py`: `MarketDataCache`, `CacheResult`, `CoverageReport`, `CoverageIssue`, `DataProvenance`, `SnapshotReferenceProvider`, `evaluate_coverage`, `compare_overlap_for_revision`.

## 10–19. Implementation Summary (Calendars, Symbols, Provider, Concurrency, Cache, Coverage & Replay)

- **Daily Calendars (§10):** `XNYS`, `XNAS` (preserving `XNAS` ID over `XNYS` underlying `exchange_calendars` object), `CRYPTO_24_7`, `FX_24_5` (`Sun 17:00 ET – Fri 17:00 ET`, DST-aware). `evaluate_bar_finalization` uses `close_utc + delay + 5s` when `last_bar_complete=None`, returning `unknown` if delay unavailable.
- **Symbol Resolution (§11):** Safe regex `^[A-Z0-9._-]{1,20}(:[A-Z0-9._!&^-]{1,24})?$`; curated mappings keep `BTC-USD` (`COINBASE:BTCUSD`, `USD`) separate from `BINANCE:BTCUSDT` (`USDT`); `hl=0`, `prefix`-preferred candidate parsing (`FXCM` `prefix="FX"` vs `source_id="FXCM"`), `type` disambiguation, `AmbiguousSymbolError`, `verify_returned_symbol_info` (`"Cboe One"` display stored separately), loop-safe `httpx`, atomic `fcntl.flock` `symbol_cache.json` with `.corrupt/` quarantine.
- **Provider Contracts & Normalization (§12):** Exact `(symbol, exchange)` ordering, `from_timestamp`, `as_dataframe=False`, NO `to_timestamp`/`timeout_secs`, local `end_utc` filter, string-keyed unhashable enums, `3h` blacklisted, intraday/weekly raise `NotImplementedInPhaseError` until Phase 3. Normalized index explicitly `.as_unit("ns")` (`datetime64[ns, UTC]`, fixing a Pandas 3.0.3 `datetime64[s, UTC]` vs Parquet `ns` mismatch caught by our own test!). Zero and `NaN` volume preserved; conflicting duplicate bars & OHLC violations raise `MalformedOHLCVError`.
- **Auth, Server Fallback & Retries (§13):** Optional `TV_AUTH_TOKEN`/`TV_COOKIES_JSON` (anonymous `ProData` default); `ProData -> Data` fallback preserves auth state; cookie refresh creates fresh `TradingViewClient(auth_token=..., server=...)` (never mutates getter-only `auth_token`); `max_outer_retries=1` with bounded backoff/jitter; secrets redacted.
- **ConnectionBudget & TokenBucket (§14):** `threading.Lock` + `threading.Condition` (clamped `1..4`), separate categories (`historical`, `backfill`, `auth`, `search`, `stream`) reserving `>= 1` non-stream slot when `max_connections >= 2`; atomic batch wave reservations; `_AsyncAcquireState` cancels/releases late background-thread grants safely; `TokenBucket` (2.0 req/s, burst 4) releases lock before sleeping; `_run_sync` uses one-shot `ThreadPoolExecutor(max_workers=1)` inside running loops.
- **Cache Schema, Locking & Corruption (§15–§16):** `snapshots/ohlcv/<sha256>.parquet` (`timestamp_utc` ns UTC, `Open/High/Low/Close/Volume` float64, `is_finalized` bool — finalized only), `ohlcv/<slug>__<hash16>[__cN].meta.json` (`cache_schema_version=3`), `locks/`, `.corrupt/`. Full logical-key check on every read/write + collision probing (`NYSE:BRK.B` vs `NYSE:BRK_B` + synthetic hash collision tested). `fsync` + SHA-256 content dedup + `os.replace` under `fcntl.flock`; 4-process `multiprocessing.Pool(4)` stress verified.
- **Corporate-Action Refresh & Depth Protection (§17):** 20-bar overlap, `abs_tol = max(1e-4, 0.5 * tick_size)`, `rel_tol = 1e-5`, `>1%` volume ratio check; all 10 §9.1 cases implemented & tested (incl. consistent depth-truncated refresh keeping original snapshot intact, serving revised post-truncation bars on hits starting on or after the truncated session date, and rejecting queries before the truncated session with `UNRECOVERABLE_PRE_REVISION_HISTORY` `REJECT_HARD`). Additional defects caught & fixed during implementation and pre-commit review: (1) consistent depth truncation vs generic `REJECT` handling unified across both `force_refresh=True` and tail-triggered full refresh (`timeout`/`connection_closed` always reject without mutating metadata even when `allow_partial_history=True`), (2) `force_refresh=True` on shorter subwindows refreshes `min(requested_start, cached_first)` instead of falsely triggering depth shrinkage, (3) calendar-aware `fetch_start_dt` via `date_range_to_utc_bounds` (eliminating `FX_IDC:EURUSD` missing leading session) and weekend-start cache hits, (4) session-date comparison for post-truncation queries so equity hits on `14:30Z` bars are not falsely rejected, and (5) `run_all_tests.py` allows tracked non-secret `.env.example` in candidate overlays and rejects incompatible `--phase1-only` flag combinations.
- **CoverageReport, Provenance & Replay (§18–§19):** Exact 8 `PaginationStop` literals + `None`; `REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED`; strongest rule always wins; `upstream_pagination_complete` strictly separated from `expected_session_coverage_complete`; `replay_snapshot(sha256)` exact round-trip; `prune_unreferenced_snapshots(None)` aborts safely without deleting anything.

## 20. Deterministic Offline Test Inventory

| Suite | Entrypoint | Discovered | Passed | Failed | Errors | Skipped |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| Phase 0 + 1A Offline Contracts | `scripts/run_all_tests.py --phase0-only --strict-phase0` | 62 | 62 | 0 | 0 | 0 |
| Phase 1B Provider/Calendar/Cache/Concurrency | `scripts/run_all_tests.py --phase1-only` | 16 | 16 | 0 | 0 | 0 |
| Baseline A Dual-Venv (`.venv` & `.venv-tv-migration`) | `scripts/verify_legacy_baseline.py` | 313 | 313 | 0 | 0 | 0 |

## 21–22. Bounded Live Integration, Cache-Hit & Replay Evidence

`LIVE_TV_TESTS=1 .venv-tv-migration/bin/python -m unittest tests/test_live_tv_integration.py -v` -> **`6/6` passed (`43.835s`)**. Structured capture (`phase-1-evidence.json`):
- **`AMEX:SPY` 5Y (`2021-12-23..2026-12-22`):** cold miss = `1,253/1,253` sessions (`0` missing interior, `PROCEED`, `1` request, `disk_sha256_matches: true`, `28b77e7477b408fc...`); subwindow cache hit (`251` rows) = **`0` extra network requests** (`requests_after_subwindow_hit: 1`); `replay_exact_match: true`; bounded `force_refresh=True` on shorter subwindow refreshed full span cleanly (`PROCEED`, same SHA-256, `dataset_version: 1` unchanged).
- **Representative Assets (`90d` daily, `5` meta files, `5` deduplicated snapshots):**
  - `NASDAQ:AAPL`: `63` rows, `XNAS`, `USD`, `dividends`, `PROCEED` (`0` missing).
  - `COINBASE:BTCUSD` (from `BTC-USD`): `90` rows, `CRYPTO_24_7`, `USD`, `none` (`crypto_unadjusted`), `PROCEED` (`0` missing).
  - `BINANCE:BTCUSDT`: `90` rows, `CRYPTO_24_7`, `USDT`, `none` (`crypto_unadjusted`), `PROCEED` (`0` missing).
  - `FX_IDC:EURUSD`: `64` rows, `FX_24_5`, `USD`, `PROCEED` (`0` missing interior, `0` missing leading, `0` missing trailing — fixed by calendar-aware `date_range_to_utc_bounds`).

## 23. Phase 1B Acceptance Matrix (`B-01`–`B-24`)

| ID | Requirement | Implementation | Verification | Result | Status | Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **`B-01`** | Daily calendars (`XNYS`/`XNAS`/`CRYPTO_24_7`/`FX_24_5`) | `market_calendar.py` | Offline unit + live | Holidays, early close, DST, empty/gap runs pass | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 (intraday Phase 3) |
| **`B-02`** | Canonical instrument identity | `tv_symbols.py` | Offline + live | Regex rejects `/`, `..`, HTML; `BTCUSD` vs `BTCUSDT` distinct | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 1 |
| **`B-03`** | Search & ambiguity handling | `SymbolResolver` | Offline mock + live | `hl=0`, `prefix`-preferred, `AmbiguousSymbolError`, TTL + quarantine | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 1 |
| **`B-04`** | Historical provider contracts | `tv_provider.py` | Strict contract mocks + live | Exact `0.4.7` kwargs, `3h` blacklisted, `1h` Phase 3 guard | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 1 |
| **`B-05`** | OHLCV normalization | `normalize_historical_series` | Offline + live | `datetime64[ns, UTC]`, `0`/`NaN` vol kept, dup/OHLC guards | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-06`** | Adjustment & session semantics | `tv_provider.py` | Offline + live | Crypto `dividends -> none`, requested vs effective preserved | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 1 |
| **`B-07`** | Auth & server fallback | `TradingViewProvider` | Offline mock | Cookie refresh + auth-preserving `ProData -> Data` + redaction | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-08`** | Retry limits | `TradingViewProvider` | Offline mock | `429` -> exact 2 attempts (`max_outer_retries=1`), partial batch isolated | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-09`** | Cross-thread/loop concurrency | `ConnectionBudget` | Multi-thread/loop mock | Peak observed `<= cap` for caps `1, 2, 4`; 3 nested batches | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-10`** | Cancellation & capacity release | `_AsyncAcquireState`, `SlotLease` | Deterministic async | Cancel/wait/pre-cancel/stream anti-starvation -> `0` leaks | **`VERIFIED — DETERMINISTIC FAILURE INJECTION`** | Phase 1 |
| **`B-11`** | Token-bucket pacing | `TokenBucket` | Deterministic clock | Sleeps outside lock; exact `0.5s` refill pacing | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-12`** | Immutable snapshots | `MarketDataCache` | Offline + live | Write-once SHA-256 Parquet (`ns` UTC, `is_finalized=True`) | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 1 |
| **`B-13`** | Full logical cache-key identity | `MarketDataCache` | Offline unit | `NYSE:BRK.B` vs `BRK_B` + synthetic hash collision (`__c1`) | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-14`** | Cross-process locking & atomicity | `fcntl.flock` + `fsync` + `os.replace` | `multiprocessing.Pool(4)` | 4 processes converged on 1 deduplicated snapshot SHA-256 | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-15`** | Corruption detection & recovery | `_quarantine` + `_validate_meta` | Offline fault inject | Corrupt Parquet/meta quarantined & refetched (`cache_only` raises) | **`VERIFIED — DETERMINISTIC FAILURE INJECTION`** | Phase 1 |
| **`B-16`** | Corporate-action refresh | `compare_overlap_for_revision` | Offline unit | Sub-tol append, full revision refresh, empty/shallow/malformed/vol | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-17`** | Historical-depth protection | `MarketDataCache` | Offline fault inject | `40 -> 15` (50k->15k analog) preserves full prior snap, rejects old region | **`VERIFIED — DETERMINISTIC FAILURE INJECTION`** | Phase 1 |
| **`B-18`** | Exact `CoverageReport` thresholds | `evaluate_coverage` | Offline boundary | `0/1/3/4/5/6` gaps, `1%/5%`, `2/3/5/6` drops, 8 stops+`None`, precedence | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-19`** | Provenance & replay | `DataProvenance`, `replay_snapshot` | Offline + live | Exact `assert_frame_equal` replay on live `AMEX:SPY` 5Y | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 1 |
| **`B-20`** | Reference-aware safe retention | `prune_unreferenced_snapshots` | Offline unit | `None` registry aborts safely; pinned preserved, old orphan deleted | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-21`** | Offline deterministic integration | `tests/test_tv_provider_and_cache.py` | Runner `--phase1-only` | `16/16` passed, `0` skipped, zero network | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-22`** | Bounded live integration | `tests/test_live_tv_integration.py` | `LIVE_TV_TESTS=1` | `6/6` passed (`AMEX:SPY` 5Y + 4 assets, temp cache only) | **`IMPLEMENTED AND VERIFIED — LIVE`** | Phase 1 |
| **`B-23`** | Existing regression preservation | `run_all_tests.py` | Isolated `frozen-v3` vs `candidate` | `has_new_regression: false`; Baseline A `313/313` dual-venv | **`IMPLEMENTED AND VERIFIED — OFFLINE`** | Phase 1 |
| **`B-24`** | Production isolation & scope | Git diff audit | Manual + protected hashes | Zero Phase 2+ consumer edits; `11/11` protected files identical | **`VERIFIED — SOURCE`** | Phase 1 |

## 24. Protected-File Integrity & Workspace Isolation

All **11 protected files** verified byte-for-byte identical pre-Phase-0, post-Phase-1A, and post-Phase-1B (`protected_files_all_identical: true`, `0` mismatches in [phase-1-evidence.json](phase-1-evidence.json)).

## 25. Remaining Limitations & Blockers (Categories A–F)

- **A. Genuine Phase 2 implementation blockers:** **None.**
- **B. Verified upstream limitations (approved fallbacks):** Unhashable PyO3 enums, `Interval.ThreeHours` bug, missing `to_timestamp`/`timeout_secs`, `last_bar_complete=None` gap (closed in `evaluate_bar_finalization`), BTCUSD 34 launch-era daily gaps, `FX_IDC` `22:00 UTC` Sun–Thu labeling, `prefix="FX"` vs `source_id="FXCM"`, crypto `spot`/`futures` dual search hits, fundamental 8Q anonymous observation / 3 `TTM` errors / `unresolved` JPM revenue, calendar ~681–702 silent truncation, quote double-dispatch & `_trampoline.py:L20`.
- **C. Later-phase requirements (correctly deferred):** Consumer cutover & SQLite Migration v1 + `snapshot_refs` (Phase 2); intraday/weekly calendars, annualization & mixed-calendar portfolios (Phase 3); ML `purged_v2`, `macro` 18F, `full_quant` 24F (Phase 4); `LiveMarketHub` & streaming (Phase 5); `PaperTradingEngine` & execution modes (Phase 6); `yfinance` removal, 16-scenario Playwright suite, 6-symbol prefetch (Phase 7).
- **D. Pre-existing unrelated failures (tracked for Phase 7):** `WS-A data/SPY.csv` shadow (`0.1421 != 0.1854`), `challenge_m2_harness.py` `SyntaxError`, `challenge_m3_harness.py` `GRU ROC-AUC 0.848274 < 0.85`.
- **E. Market-session conditions:** Live Phase 1 runs occurred outside active US RTH session; active-session intraday/extended-hours streaming remains for Phases 5–7.
- **F. Unresolved assumptions:** Linux/macOS-x86_64/Windows wheel builds (`NOT TESTED`); authenticated fundamental depth beyond 8Q (`NOT TESTED`); exact cause of single missing `2026-12-19T17:00Z` BTCUSD `1h` bar.

## 26–27. Scope Preservation & Updated Risk Register

Full Phase 0–7 scope preserved intact (`basic` 4F, `extended` 14F, `macro` 18F, `full_quant` 24F, 7 intervals, dual baselines, WS/paper trading, 6-symbol prefetch). Risk `R4` (50k→15k depth shrinkage) is now **mitigated and tested in Phase 1**; `R2` updated to reflect `unresolved` JPM revenue (`A-10`) and vintage-independent SEC selection (`A-11`); `R1`/`R14`/`R16` unchanged.

## 28. Exact Reproduction Commands

```zsh
.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0
.venv-tv-migration/bin/python scripts/run_all_tests.py --phase1-only
LIVE_TV_TESTS=1 .venv-tv-migration/bin/python -m unittest tests/test_live_tv_integration.py -v
.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --source-mode frozen-v3 --workspace-mode both
.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --source-mode candidate --workspace-mode both
.venv/bin/python scripts/verify_legacy_baseline.py && .venv-tv-migration/bin/python scripts/verify_legacy_baseline.py
```

## 29. Rollback Procedure & Commit Structure

Revert Phase 1B commits (leaving Phase 1A `1c2db8f` and Phase 0 `ed33788a` intact) — zero impact on existing runtime consumers, `data/`, or `data/runs.db*`.

## 30. Exact Proposed Phase 2 Scope (STOP — Not Implemented)

1. Migrate daily consumers: `pipeline.py` (preserve constructors, multi-ticker `MultiIndex`, zero Volume `.ffill()`), `engine.py`, `sweep.py`, `walk_forward.py`, `scripts/fetch_data.py` (preserving `--out-dir` & adding Revision 3 CLI flags), `TradingNotebook.ipynb`.
2. Separate `LEGACY:SPY_5Y`, `LEGACY_CSV:*`, and TradingView `AMEX:SPY` in `engine.py` & `/api/datasets`; preserve pre-migration SQLite runs as `provider="legacy_unknown"`.
3. WAL-safe `sqlite3.Connection.backup()` + `PRAGMA integrity_check` + Migration v1 (`runs` provenance columns + `snapshot_refs`).
4. FastAPI & React daily upgrades: `/api/symbols/search`, `/api/health` diagnostics, `SymbolSearchInput.tsx`, `ErrorBoundary.tsx`, `Drop Incomplete Bar` toggle, `FiniteFloat`, duplicate `run_ids` `422`, `serve_spa` traversal containment, `test_async_run_lifecycle` temp DB isolation.
5. Capture & freeze **Baseline B** daily `AMEX:SPY` TradingView immutable Parquet snapshot (alongside immutable Baseline A `LEGACY:SPY_5Y`).
