# Third Revision (With Controlled Phase 0 Amendment) — Full `tradingview-rs` Migration Implementation Plan for QuantBacktester

> [!IMPORTANT]
> **Status:** Phase 0 Completion Pass Executed (`phase-0-verification-report.md`) — Toolchain installed (`cmake 4.5.1`, `rustc 1.100.1`, `cargo 1.100.1`), `tradingview-rs 0.4.7` (`5794fe4a`) built cleanly **without** `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`, Probe 2 offline runtime passed (`25/25` strict offline tests), Baseline A corrected & verified (`313/313` in both `.venv` and `.venv-tv-migration`). Final readiness verdict recorded in `phase-0-verification-report.md`.
>
> **Original Revision 3 artifact preserved unchanged at:** `/Users/jasonpham/.gemini/antigravity/brain/9598f73c-864d-457d-bdd7-d11804afd026/tradingview_rs_migration_plan.md` (external conversation artifact)

## Phase 0 Amendment (Authoritative Corrections Over Revision 3)

This controlled amendment incorporates all binding user decisions and Phase 0 empirical findings without rewriting Revision 3's 8-phase architecture:

1. **Git & Upstream Isolation:** All migration work lives strictly on branch `codex/tradingview-rs-migration` branched from `v3` (`5bd22a699ab1e949c88b849160f8eb82bbf6f612`). `tradingview-rs` (`5794fe4a6f0cfc94383d588f59a389b2ab193389`, core `0.5.0`, binding `0.4.7`) stays **strictly unmodified** (calendar-aligned `get_historical` polling is the approved extended-hours live path). Confirmed `include_missing_flags=False` default (metadata diagnostics only).
2. **Dual Regression Baselines (Phases 2, 4, 7 & Checklist):**
   - **Baseline A (Secondary Compatibility):** Immutable `LEGACY:SPY_5Y` (`Trading Strategies Backtesting System/SPY_5_years`, SHA-256 `b064ed66db2296ff6d4d8f1751c28d531bf955f110a57da26ea8821352d04237`), `legacy_v1` where needed, original tolerances unchanged. Captured in `tests/fixtures/legacy_baselines.json`.
   - **Baseline B (Primary Migrated Regression):** Freshly fetched TradingView `AMEX:SPY` immutable Parquet snapshots (`1D`, `Dividends`, `Regular`, `drop_incomplete_last_bar=True`, explicit date range + SHA-256 + `DataProvenance`), `purged_v2` for migrated ML evaluations, independently verified expected numerical results frozen for deterministic offline CI (mocked `TradingViewClient`). Never auto-regenerated during normal test runs and never weakened to pass. Separates provider shifts, adjustment/calendar shifts, feature changes, leakage/split fixes, and real regressions.
3. **Exact Existing 4F/14F Feature Semantics Preserved (§9.6 corrected below):** `basic` (`ret_5d`, `vol_20d`, `rsi_14`, `sma50_ratio`); `extended` starts with `candle_body`, `intraday_range`, `volume_ratio` (NOT the 4 basic features first); flat-price `rsi_14 = 0.0`, flat `vol_regime = 0.0`, all-zero `volume_ratio = 0.0` preserved verbatim from `preprocessing_pipeline.py`.
4. **Corrected Probe Categories & Chronology:** Probe 6 (isolated Step 0B baseline) runs **first** before any migration install. Probe 1 = env/wheel/remote pin. Probe 2 = offline binding contracts (not behind `LIVE_TV_TESTS=1`). Probes 3, 4, 5A, 5B = live integration (`LIVE_TV_TESTS=1`).
5. **Verified Test Inventory Correction (§12.1):** `tests/test_api_validation.py` does NOT exist in the repo. Actual pre-migration inventory: 10 top-level `tests/test_*.py` files = **`136` unittest methods** (`135/136` pass in Workspace A with `data/SPY.csv` overriding `SPY_5_years`; `136/136` pass in Workspace B without `data/SPY.csv`), 4-tier E2E = **`89/89`**, plus 5 standalone harnesses (`challenge_m1` pass, `challenge_m2` pre-existing `SyntaxError` line 3/383, `challenge_m3` pre-existing `18/19` GRU ROC-AUC `0.8483 < 0.85`, `challenge_m4` `24/24` pass, `stress_test_challenger2` `27/27` pass).
6. **Live `symbol_search/v3` Findings (`VERIFIED — LIVE`):** Use `hl=0` (since `hl=1` injects `<em>` HTML tags into `symbol`/`description`), and resolve canonical WebSocket exchange prefixes from `source_id` / `prefix` rather than display-cased `exchange` (e.g., `EURUSD` returns `exchange="ICE"`, `source_id="FX_IDC"`; `BTCUSD` returns `exchange="Coinbase"`, `source_id="COINBASE"`).
7. **Later-Phase Audit Additions Incorporated Into Acceptance Criteria (Not Implemented in Phase 0):**
   - **Phase 1 (`ConnectionBudget` & cache):** Cancellation-safe acquisition/release (prevent late background-thread slot grants from leaking capacity after cancellation); account for long-lived streams, historical requests, auth, and reconnect/backfill separately so persistent streams cannot starve historical verification/backfill; preserve full logical cache keys, immutable snapshots, 50k->15k truncation guard, and deterministic `CoverageReport` precedence.
   - **Phases 1–4 (Complete Replay Manifest):** Deterministic input manifest mapping every consumed role (primary OHLCV, split-adjusted series, every fundamental metric+period, every calendar partition, adjustment/session settings, `fundamental_lag_days`, feature schema+transform versions, fitted training transforms/imputations); lag-safe cache keys so changing reporting lag never reuses mis-shifted availability timestamps; explicit reproducibility policy for runs including incomplete bars.
   - **Phases 2–4 (Historical & ML Compat):** Preserve CLI `--out-dir`; exact legacy daily 4F/14F ordering & edge cases; explicit FX session/calendar handling alongside equities & crypto; Baseline B (primary) + Baseline A (legacy); distinguish nominal annualization constants from calendar-specific session counts; preserve backend safeguards (`FiniteFloat`, dup portfolio `run_ids`, `serve_spa` containment, DB isolation).
   - **Phase 5 (Streaming):** Test **>1,024 events on a single uninterrupted subscription** (in addition to the 5,000-event reconnect/sustained-load test); explicit recovery on reconciliation buffer overflow without silent finalized-bar loss from bounded deque eviction; verify calendar-aligned historical polling for extended sessions.
   - **Phase 6 (Paper Trading):** Validate quote freshness using **both receipt time and trustworthy market timestamps** (preventing upstream's `lp_time -> Utc::now()` local-clock fallback from authorizing stale fills!); consistent delayed-feed execution clock; skip fills when eligibility cannot be established; reconcile open position qty/cost basis for splits and define dividend accounting without double counting; prevent `STOPPED` sessions from becoming stranded with open positions; prevent forced `DELETE` from silently destroying open positions or accounting history.
   - **Phase 7 (Final Acceptance):** Execute React `<StrictMode>` double-mount tests against a **dev server** AND verify production behavior independently against the **built SPA**; distinguish browser-only subscription cleanup from active server-side paper-session subscriptions; align live prefetch acceptance with documented fundamental unavailability/degraded fallbacks; verify both Baseline B and Baseline A plus complete `yfinance` removal in a clean venv.
8. **Updated Upstream Enum Finding (`VERIFIED — SOURCE`):** In `crates/tradingview-py/src/models/enums.rs`, all 6 PyO3 enums (`Interval`, `FinancialPeriod`, `EconomicImportance`, `DataServer`, `MarketAdjustment`, `SessionType`) use `#[pyclass(eq, eq_int, from_py_object)]` without `hash`. Runtime `hash()` verification remains blocked pending Probe 1 wheel build.

---
>
> **Repositories Re-Verified Directly:**
> - **QuantBacktester:** `/Users/jasonpham/PycharmProjects/QuantBacktester` — branch `v3` (`[.git/HEAD](../../.git/HEAD#L1)`), HEAD `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (`[.git/refs/heads/v3](../../.git/refs/heads/v3#L1)`), `.venv` CPython `3.14.7` (`[pyvenv.cfg](../../.venv/pyvenv.cfg#L3-L5)`), `pandas 3.0.3` (`[METADATA](../../.venv/lib/python3.14/site-packages/pandas-3.0.3.dist-info/METADATA#L1-L3)`).
> - **tradingview-rs:** `/Users/jasonpham/tradingview-rs/tradingview-rs` — branch `main` (`tradingview-rs/.git/HEAD#L1`), HEAD `5794fe4a6f0cfc94383d588f59a389b2ab193389` (`tradingview-rs/.git/refs/heads/main#L1`), cached `refs/remotes/origin/main` also `5794fe4a6f0cfc94383d588f59a389b2ab193389` (`tradingview-rs/.git/packed-refs#L17`), Python binding version `0.4.7` unreleased (`tradingview-rs/crates/tradingview-py/Cargo.toml#L3`, `tradingview-rs/crates/tradingview-py/pyproject.toml#L7`).

---

## Revision Summary (Third Revision)

### 1. What Was Corrected (P0–P1 Defects Resolved)
1. **Verified Python Binding Contract (§4.1 & all examples):** Corrected all 12+ signature discrepancies against `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi`, `tradingview-rs/crates/tradingview-py/python/tradingview/_batch.py`, and `tradingview-rs/crates/tradingview-py/src/client.rs` — removed nonexistent `timeout_secs`, fixed `(symbol, exchange)` argument order on `get_historical`/`get_fundamental`, fixed `n_bars=None` pagination-dependent defaults, fixed `max_concurrency=4` and `HistoricalBatch` (`dict` subclass with `.failed`), fixed `get_economic_calendar(countries=...)` first parameter and `EconomicEvent.ticker`/Unix-second `date`, fixed `subscribe_bars` default `Interval.OneMinute` and `callback=` at creation time, fixed subscription teardown to `await sub.stop()`, fixed enum names (`FinancialPeriod`, `EconomicImportance`), fixed internal streaming channel capacity to `1,024`, separated Rust-internal `parse_user_cookies` from public `TradingViewClient.from_cookies`/`export_cookies`, and distinguished documented/inferred enum non-hashability from runtime verification.
2. **Exact Upstream `PaginationStop` & Exhaustive `CoverageReport` (§9.2):** Replaced all invented aliases (`target_reached`, `server_limit`, `max_bars`, `error`) with the exact 8 upstream string literals (`reached_from`, `reached_max_bars`, `max_pages`, `end_of_history`, `bar_limit`, `no_more_data`, `timeout`, `connection_closed`) + `None`. Closed every threshold gap (`4–5` consecutive missing sessions, `3–5` dropped rows, equality boundaries, intraday within-session gaps, empty results, multiple simultaneous failures) with deterministic `REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED` precedence.
3. **Thread-Safe Cross-Loop Concurrency & Batch Accounting (§5.1, §13):** Replaced the invalid shared `asyncio.Semaphore` with a thread-safe `ConnectionBudget` (`threading.Lock` + `threading.Condition`) counting **actual upstream connections** (including nested `get_historical_batch` worker slots), loop-safe `httpx` client ownership (FastAPI lifespan `AsyncClient` + sync `httpx.Client` for worker threads), upstream `batch.rs` connection reuse & retry-once accounting, and honest cancellation boundaries.
4. **Live Streaming Channel-Drain Resource Leak & Quote Double-Dispatch (§10.1):** Registered `callback=` directly inside `subscribe_bars(..., callback=...)` / `subscribe_quotes(..., callback=...)` (zero registration race), added a mandatory companion iterator drain task (`async for _ in sub: pass`) so Rust's 1,024-slot `mpsc` channel never stalls `tokio::spawn(tx.send)` tasks, kept a single authoritative processing path, removed unsubstantiated ordering guarantees from `call_soon_threadsafe`, documented our newly discovered upstream `QuoteStreamHandler` double-dispatch bug (`tradingview-rs/crates/tradingview/src/live/websocket.rs#L1745-L1748` + `tradingview-rs/crates/tradingview-py/src/streaming.rs#L65-L67`), removed the "exactly 100 bars" bootstrap assumption, and ensured a hard timeout alone never authorizes execution on an unconfirmed bar.
5. **Transactionally Atomic Paper-Trading Recovery (§6.4, §10.2):** Eliminated separate `strategy_state.json`; stored mutable rolling bar ring, indicator/hysteresis state, probability smoothing window, pending decisions, and schema versions inside `paper_sessions.mutable_state_json` updated in the **same SQLite `BEGIN IMMEDIATE` transaction** as cash, positions, fills, and equity. Defined atomic external model artifact publication prior to `RUNNING` and crash recovery across all 10 failure boundaries.
6. **Fundamental Period Reconstruction & Lowercase Case-Sensitive `fund_id`s (§9.6):** Replaced invalid value-equality deduplication (`Q2 == Q3` corruption) with value-independent fiscal-period identity (sparse timestamp/index or verified joint-calendar transitions with explicit metric-level degraded fallback — never manufacturing quarters) and corrected all 7 `fund_id` identifiers to verified lowercase snake_case matching `tradingview-rs/crates/tradingview/src/fundamental/registry.rs#L153-L230`.
7. **Immutable Content-Addressed Snapshots & Safe Corporate-Action Refresh (§9.1, §11.1, §11.3):** Added write-once `data/snapshots/<kind>/<sha256>.parquet` + SQLite `snapshot_refs` so saved runs truly replay exact historical inputs even after dividend revisions, prevented 50k->15k silent depth shrinkage on corporate-action refresh, replaced "mathematically collision-free 12-char hash" claims with full logical-identity verification inside `.meta.json`, and marked pre-migration `SPY` runs as `provider="legacy_unknown"` (never guessing `SPY_5_years` vs `data/SPY.csv`).
8. **ML Partition-Specific Invariance & Split Policy Versioning (§9.4):** Corrected perturbation invariance rules so `Val` perturbations may legitimately affect early stopping and `Tune` perturbations may affect HPO selection while `Test` perturbations leave training/model/selection bit-identical. Introduced explicit `split_policy="purged_v2"` (default, 3-boundary HPO purge = `15` excluded bars at `H=5`) vs `split_policy="legacy_v1"` (opt-in legacy regression matching `test_v2_features.py:L81` `+5` excluded).
9. **Daily Calendar Moved to Phase 1 & Exact Session Semantics (§8, §9.3, §9.5):** Moved daily `market_calendar.py` into Phase 1 so cache freshness and `CoverageReport` have zero forward dependency on Phase 3; clarified defaults for all 7 intervals (`1m`..`1W`) and separated exact `exchange_date` trading-session windows from nominal bar-count approximations.
10. **Full Execution-Mode Propagation Through Friction Stress (§10.3):** Updated `StressMonteCarloPanel.tsx`, `FrictionStressRequest`, and `stress.py` to carry `open`, `timestamp`, `execution_mode`, `annualization_factor`, `fractional_qty_allowed`, and spread assumptions so `next_bar_open` friction stress works accurately on overnight gaps.
11. **SQLite WAL-Safe Backup, Single-Worker Fail-Fast, Accurate Test Inventory & Browser E2E (§11.2, §12, §13):** Switched SQLite migration backup to atomic `sqlite3.Connection.backup()` + `PRAGMA integrity_check`; replaced intermittent multi-worker `503` routing with deterministic single-worker fail-fast startup validation; documented exact test inventory (including all 5 standalone `challenge_m1..4` / `stress_test_challenger2` harnesses without double-counting or claiming unrun tests are green); added a 16-scenario Playwright browser acceptance suite.

### 2. What Original `/grill-me` / V1 Functionality Was Restored
1. **Exact Original ML Feature Schemas (`basic` 4F, `extended` 14F, `macro` 18F, `full_quant` 24F):** Restored `macro_high_impact_today`, `macro_days_to_next_high`, `macro_days_since_high`, `macro_surprise_ewm`, and `fund_rev_yoy`, `fund_earnings_yield`, `fund_net_margin`, `fund_roe`, `fund_debt_to_equity`, `fund_fcf_margin` (using `net_margin` and `free_cash_flow / |total_revenue|`, NOT operating margin or FCF yield!), with default `full_quant -> macro` automatic fallback for non-equities and optional diagnostic flags kept outside core model matrix dimensions by default.
2. **Historical Data, CLI & Environment Config:** Restored crypto `MarketAdjustment.Unadjusted` auto-fallback, `Drop Incomplete Bar` UI toggle, `DataPipeline` multi-ticker `MultiIndex` output, `--intervals` multi-interval CLI flag (+ `--interval` alias), `--max-concurrency`, `--with-fundamentals`, `--with-calendar`, `.env.example`, `DataServer.ProData -> Data` auth-preserving fallback, per-symbol batch errors, and the Phase 7 live prefetch of `AMEX:SPY`, `NASDAQ:AAPL`, `NASDAQ:NVDA`, `NASDAQ:AMZN`, `NASDAQ:GOOGL`, `NASDAQ:TSLA` (`1D`, sample `1h`, fundamentals, US calendar).
3. **Live Dashboard & Paper-Trading Controls:** Restored `DELETE /api/paper/sessions/{session_id}` (with safe open-position & artifact cleanup), combined `Flatten & Stop` (+ separate `pause`/`resume`/`flatten`/`stop`), `subscribe_paper` over shared multiplexed `WS /api/live/ws`, reference-counted upstream subscriptions with 15-second idle grace period, live BUY/SELL chart markers, persistent watchlist, live PnL/signal/`P(Bull)` KPIs & fill blotter, React StrictMode-safe `LiveWsClient`, and root React `ErrorBoundary`.
4. **Backend/Frontend/Test Safeguards:** Restored duplicate `PortfolioBuildRequest.run_ids` rejection, Pydantic `allow_inf_nan=False` finite validation, hardened `serve_spa` path containment, temporary SQLite isolation in `test_async_run_lifecycle`, and full `/api/health` reporting.

### 3. Which Second-Revision Improvements Were Preserved
- Complete 8-phase roadmap (`Phase 0–7`) with all 11 mandatory subsections per phase.
- Preserving Python `3.14.7` and `pandas 3.0.3` with native `series.to_pandas()` (no `pandas<3` downgrade, no `polars` requirement).
- Cookie-to-token refresh creating a new `TradingViewClient(auth_token=...)`.
- Immutable `LEGACY:SPY_5Y` regression fixture separated from TradingView `AMEX:SPY` and legacy `data/*.csv`.
- Cross-process `fcntl.flock` locks + SHA-256 integrity checks + corporate-action overlap revision detection.
- Exact session-bar annualization (`7 × 252 = 1,764` for US equity `1h`, `2 × 252 = 504` for `4h`, `365`/`8,760` for crypto) + dual `date` (ISO-8601 UTC) & `timestamp` (int Unix seconds) API contract.
- Horizon-derived multi-boundary ML purging, `_prior_scaled_context` for sequence models, target-free `prepare_inference_features()`, per-`(country, indicator)` train-only surprise scaling, split-only EPS price denominator, negative-equity & currency checks, and honest PIT disclosures.
- 1-symbol-per-`subscribe_bars` isolation, `UNIQUE(session_id, bar_ts, side)` fill idempotency, `same_bar_close_legacy` / `next_bar_open` / `confirmed_close_live_quote` execution parity, and persisted frozen models/scalers.

### 4. Which Assumptions Still Require Empirical Verification (Gated in Phase 0)
1. PyO3 `abi3-py310` (`pyo3 0.29`) wheel compilation & import under local CPython `3.14.7` (`macOS arm64`) and Linux CI.
2. Remote fetch accessibility of `origin/main` (`5794fe4a`) from a clean environment (local `packed-refs` verified; clean remote clone tested in Phase 0).
3. Runtime hashability of all 6 PyO3 enums (`Interval`, `FinancialPeriod`, `EconomicImportance`, `DataServer`, `MarketAdjustment`, `SessionType`).
4. Live `get_fundamental` (`n_bars=2000` vs `5000`) behavior for all 7 lowercase `fund_id`s on `NASDAQ:AAPL` & `NYSE:JPM`: sparse vs dense output, `FundamentalPoint.timestamp` & `index` semantics, fiscal period boundary detectability when adjacent quarters have equal values, statement currency/unit availability, and 5-year + YoY depth.
5. Live `get_economic_calendar` max date-span limits, pagination behavior, rate limits, and exact release timestamps on US CPI/NFP/FOMC events.
6. Live `DataServer.ProData` vs `DataServer.Data` anonymous feed delay and intraday depth across US equities & crypto, `symbol_search/v3` field coverage, and Python `3.14.7` wheels for `pyarrow` / `exchange-calendars` / Playwright.

### 5. Remaining Limitations That Cannot Be Resolved Through Application-Level Changes Alone
1. **True WebSocket streaming for `Extended` / `PreMarket` / `PostMarket` sessions and `Dividends` adjustment:** `tradingview-rs/crates/tradingview-py/src/client.rs#L612-L615` omits `adjustment` and `session_type` on `subscribe_bars`. Application-level calendar-aligned `get_historical` polling delivers functional extended-hours closed-bar paper trading on unpatched `5794fe4a`, but sub-second extended-hours WS streaming requires a targeted ~15-line upstream patch to `subscribe_bars`.
2. **Mid-pagination / mid-batch cooperative cancellation:** PyO3 `get_historical` and `get_historical_batch` do not expose an internal cancellation token. Application code checks cancellation before slot acquisition and between chunked batch waves, not between internal Rust `request_more_data` pages.
3. **Historical fundamental restatement vintages & economic first-release prints:** TradingView's Pine study and `fin_calendar` endpoints expose latest restated/revised numbers without audited point-in-time vintage history; QuantBacktester mitigates via strict decision cutoffs, configurable lags, and mandatory UI/API research disclosures.
4. **Upstream `QuoteStreamHandler` double-dispatch & drop-newest backpressure, `Interval::ThreeHours -> TwoHours` bug, and silent `notify_error`:** Mitigated cleanly at the application layer (deduplication, non-blocking drain, blacklisting `3h`, EOF + staleness watchdogs), though fixing root causes belongs upstream.
5. **Server-imposed historical depth caps (`bar_limit`):** TradingView caps intraday depth per data server; when a corporate-action revision occurs on an older cache exceeding current server depth, unrevised history older than the server cap cannot be re-adjusted upstream.

---

### Evidence & Claim Classification Legend

- **`[VERIFIED]`** — Directly verified in repository source files, stubs, git refs, or installed package metadata (exact `file://` line citations).
- **`[PROPOSED]`** — Target architecture, schema, algorithm, or API proposed for QuantBacktester.
- **`[ASSUMPTION]`** — Explicit operating/environment assumption.
- **`[UPSTREAM LIMITATION]`** — Verified constraint/defect in `tradingview-rs` or TradingView's upstream protocol.
- **`[REQUIRES EXPERIMENTAL VERIFICATION]`** — Runtime/live-protocol behavior explicitly gated in **Phase 0**.

---

## 1. Executive Summary

This consolidated Third Revision finalizes the migration plan to replace `yfinance` completely across **QuantBacktester** with **`tradingview-rs`** (`0.4.7` unreleased @ `5794fe4a`), resolving every defect surfaced by both independent Codex audits while preserving **100% of the original `/grill-me` product scope**:

1. **Complete `yfinance` removal** across runtime code, dependencies, CLI scripts, notebooks, tests, and documentation — while preserving immutable legacy regression fixtures (`LEGACY:SPY_5Y`) and historical saved-run reproducibility.
2. **Daily, weekly, and intraday historical OHLCV** (`1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`) with explicit `MarketAdjustment` (auto-falling back to `Unadjusted` for crypto), `SessionType`, `Drop Incomplete Bar` toggle, corporate-action revision detection without silent depth shrinkage, exhaustive `CoverageReport` validation, and exchange-calendar-aware annualization.
3. **Canonical `EXCHANGE:SYMBOL` resolution and autocomplete** preserving distinct exchange, base/quote currency, instrument type, and tick metadata without conflating distinct instruments (`BTC-USD` vs `BINANCE:BTCUSDT`).
4. **Content-addressed immutable Parquet snapshots + cross-process locked cache** (`data/snapshots/`, `data/{ohlcv,fundamentals,calendar}/`) so saved runs replay exact historical inputs reliably across processes.
5. **Original ML feature schemas preserved exactly** (`basic` 4F, `extended` 14F, `macro` 18F, `full_quant` 24F) with versioned `purged_v2` multi-boundary split purging, interval/session-aware lookbacks, target-free live inference, value-independent fiscal-period reconstruction, and honest PIT disclosures.
6. **Multiplexed Live WebSocket Hub (`WS /api/live/ws` + SSE) & SQLite-backed Paper-Trading Simulator** with callback-at-creation + channel-drain leak prevention, single-transaction financial+strategy state persistence, persisted frozen models/scalers, full session controls (`Pause`, `Resume`, `Flatten`, `Stop`, `Flatten & Stop`, `Delete`), React StrictMode-safe WS client, root `ErrorBoundary`, and consistent execution semantics (`same_bar_close_legacy`, `next_bar_open`, `confirmed_close_live_quote`).
7. **Anonymous `DataServer.ProData` (auth-preserving fallback `DataServer.Data`) by default** plus optional `.env` auth (`TV_AUTH_TOKEN`, `TV_COOKIES_JSON`; documented in `.env.example`; zero credentials in SQLite/UI; full status & feed delay in `/api/health`).
8. **Deterministic offline unit/API/E2E/standalone/browser verification** cleanly separated from opt-in live tests (`LIVE_TV_TESTS=1`) and Phase 7 live dataset prefetch (`AMEX:SPY`, `NASDAQ:AAPL`, `NASDAQ:NVDA`, `NASDAQ:AMZN`, `NASDAQ:GOOGL`, `NASDAQ:TSLA`).

### Substantiated Guarantees vs. Explicit Boundaries

- **Substantiated by construction & automated tests `[PROPOSED]`:**
  - Zero `yfinance` imports or dependencies after Phase 7 (`test_no_yfinance_guard.py` + clean-venv test run).
  - Zero silent mixing of pre- and post-dividend adjusted prices or silent depth shrinkage inside an active snapshot (validated full replacement before atomic pointer swap; old immutable snapshot preserved).
  - Exact historical dataset replay for all post-migration saved runs via content-addressed `snapshot_sha256` + `snapshot_refs` GC protection.
  - Zero test-set leakage across all 7 ML split/evaluation paths under default `split_policy="purged_v2"` (verified by partition-specific perturbation invariance tests).
  - Bounded live upstream connection count across threads and event loops via `ConnectionBudget`, zero 1,024-item Rust channel stalls via companion iterator drain, atomic single-transaction SQLite financial+mutable-state commits, and idempotent fills via `UNIQUE(session_id, bar_ts, side)`.
- **Explicitly NOT guaranteed (bounded / approximate / disclosed):**
  - Zero-leakage fundamentals & economic calendar (no upstream restatement vintages or EDGAR filing timestamps `[UPSTREAM LIMITATION]`).
  - Lossless live ticks under upstream disconnects or severe bursts (upstream quote channel uses `try_send` drop-newest `[UPSTREAM LIMITATION]`; bounded via non-blocking drain + reconnect backfill).
  - Identical cross-device PyTorch training across MPS/CPU `[ASSUMPTION]` (restart recovery guarantees identical inference by persisting frozen weights/scaler rather than retraining).

---

## 2. Audit Findings and Independent Verification Results

### 2.1 First & Second Codex Audits — Independently Verified Summary

| Finding Area | Audit Finding | Independent Verdict | Exact Source Evidence |
| :--- | :--- | :--- | :--- |
| **PyPI & Version** | `tradingview-rs>=0.4.5` lacks `0.4.6` cookies & `0.4.7` pagination/enums/metadata; local `origin/main` already points to `5794fe4a`. | **CONFIRMED** `[VERIFIED]` | PyPI latest is `0.4.5`; `tradingview-rs/CHANGELOG.md#L8-L28` lists `0.4.6`/`0.4.7` under `[Unreleased]`; `tradingview-rs/crates/tradingview-py/pyproject.toml#L7` = `0.4.7`; `tradingview-rs/.git/packed-refs#L17` confirms `refs/remotes/origin/main` = `5794fe4a`. |
| **Python & Pandas Env** | QuantBacktester runs Python `3.14.7` and `pandas 3.0.3`, not `pandas 2.x`. | **CONFIRMED** `[VERIFIED]` | `[pyvenv.cfg](../../.venv/pyvenv.cfg#L3-L5)` (`3.14.7`); `[METADATA](../../.venv/lib/python3.14/site-packages/pandas-3.0.3.dist-info/METADATA#L1-L3)` (`pandas 3.0.3`). |
| **12+ Binding Signature Discrepancies (Audit 2 §3)** | Revision 2 misstated `timeout_secs`, `(symbol, exchange)`, `n_bars=None`, `max_concurrency=4`, `HistoricalBatch` dict subclass, `get_fundamental` args & `FinancialPeriod`, `get_economic_calendar` arg order, `subscribe_bars` `OneMinute` default, `await stop()`, `EconomicImportance`, channel size `1024`. | **ALL 12 CONFIRMED** `[VERIFIED]` | Directly verified against `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L19-L633`, `tradingview-rs/crates/tradingview-py/python/tradingview/_batch.py#L7-L28`, `tradingview-rs/crates/tradingview-py/src/client.rs#L46-L832`, `tradingview-rs/crates/tradingview-py/src/models/candle.rs#L158-L168`, `tradingview-rs/crates/tradingview-py/src/models/quote.rs#L138-L148`. |
| **Pagination Stop Strings & Coverage Gaps (Audit 2 §4)** | Revision 2 invented `target_reached`/`server_limit`/`max_bars`/`error` and left 4–5 missing session & 3–5 dropped row gaps. | **CONFIRMED** `[VERIFIED]` | Exact 8 strings in `tradingview-rs/crates/tradingview/src/historical/result.rs#L38-L49` and `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L101-L110`. |
| **Shared `asyncio.Semaphore` Across Loops & `batch.rs` Reuse (Audit 2 §5)** | `asyncio.Semaphore` is unsafe across threads/loops; nested batches exceed connection cap; `batch.rs` already reuses connections and retries once. | **CONFIRMED** `[VERIFIED]` | Verified `tradingview-rs/crates/tradingview/src/historical/batch.rs#L193-L353` (`max_concurrency=4`, per-worker reused connection, retry-once on `is_connection_error` at `L308-L317`, `per_symbol_timeout=30s` at `tradingview-rs/crates/tradingview-py/src/client.rs#L478`). |
| **Callback Channel Leak (Audit 2 §6)** | Consuming `BarSubscription` via callback only leaves Rust `mpsc::channel(1024)` undrained, piling up `tokio::spawn(tx.send)` tasks. | **CONFIRMED** `[VERIFIED]` | Verified `tradingview-rs/crates/tradingview-py/src/streaming.rs#L103-L108` and `tradingview-rs/crates/tradingview-py/src/client.rs#L560-L580` (also confirmed `callback=` parameter at creation time eliminates registration race). |
| **Split SQLite + `strategy_state.json` Crash Window (Audit 2 §7)** | Committing SQLite before replacing `strategy_state.json` leaves financial & indicator state inconsistent on crash. | **CONFIRMED** `[VERIFIED]` | Eliminated separate JSON file; mutable state moved into same SQLite `BEGIN IMMEDIATE` transaction. |
| **Fundamental Period Collapsing & Case-Sensitive `fund_id` (Audit 2 §8)** | Collapsing equal adjacent values corrupts `Q2==Q3` quarters; uppercase `TOTAL_REVENUE` fails binary search. | **CONFIRMED** `[VERIFIED]` | Verified `tradingview-rs/crates/tradingview/src/fundamental/registry.rs#L153-L230` (`binary_search_by` exact case-sensitive match against lowercase snake_case `fund_id`s like `"total_revenue_fq"` in `tradingview-rs/crates/tradingview/src/fundamental/tests.rs#L108-L171`). |
| **Overwritten Parquet Loses Saved-Run Reproducibility & 50k->15k Refresh Shrinkage (Audit 2 §§9–10)** | Overwriting Parquet destroys old versions; server cap can shrink refreshed intraday history. | **CONFIRMED** `[VERIFIED]` | Resolved with write-once `data/snapshots/` + `snapshot_refs` + validated full-replacement gate before pointer swap. |
| **ML Perturbation Rules & `test_v2_features.py` `+5` vs `+15` (Audit 2 §11)** | Val/Tune perturbations legitimately affect early stopping / HPO; `test_v2_features.py:L81` asserts `+5` excluded rows. | **CONFIRMED** `[VERIFIED]` | Verified `[torch_models.py](../../Market_Regime_Prediction/torch_models.py#L276)`, `[hpo.py](../../Market_Regime_Prediction/hpo.py#L161-L179)`, and `[test_v2_features.py](../../tests/test_v2_features.py#L81)`. Resolved via partition-specific invariance rules + `split_policy` versioning. |
| **Extended-Session Live Streaming & Friction Stress `Open` Prices (Audit 2 §§13–14)** | `subscribe_bars` lacks `session_type`/`adjustment`; `StressMonteCarloPanel.tsx` & `stress.py` omit `open` for `next_bar_open`. | **CONFIRMED** `[VERIFIED]` | Verified `tradingview-rs/crates/tradingview-py/src/client.rs#L612-L615`, `[StressMonteCarloPanel.tsx](../../web/frontend/src/components/StressMonteCarloPanel.tsx#L108-L112)`, `[stress.py](../../Trading%20Strategies%20Backtesting%20System/stress.py#L270-L284)`. |
| **Missing Original Requirements, WAL Backup, Single-Worker & Standalone Harnesses (Audit 2 §§15–16)** | Original 18F/24F features, CLI flags, `.env.example`, `DELETE`/Flatten&Stop/`subscribe_paper`, `ErrorBoundary`, SPA containment, finite floats, duplicate portfolio IDs, `test_async_run_lifecycle` DB isolation, WAL-safe backup, standalone harnesses & browser tests dropped or weakened. | **CONFIRMED** `[VERIFIED]` | Verified `[app.py](../../web/backend/app.py#L290-L297)`, `[schemas.py](../../web/backend/schemas.py#L21-L124)`, `[test_web_engine_and_api.py](../../tests/test_web_engine_and_api.py#L213-L236)`, `[main.tsx](../../web/frontend/src/main.tsx#L1-L11)`, `[history.py](../../web/backend/history.py#L24)`, and original V1 plan in session transcript. All restored. |

### 2.2 Additional Independent Discoveries From Direct Source Inspection

1. **Upstream `QuoteStreamHandler` Double-Dispatch Bug `[VERIFIED]` `[UPSTREAM LIMITATION]`:** In `tradingview-rs/crates/tradingview/src/live/websocket.rs#L1745-L1748`, `dispatch_message_data` calls `handler.handle_events(event, &message.p)` AND THEN calls `handler.handle_quote_data(&message.p)` for every `OnQuoteData` packet. In `tradingview-rs/crates/tradingview-py/src/streaming.rs#L65-L67`, `QuoteStreamHandler::handle_quote_data` delegates straight back to `self.handle_events(OnQuoteData, message)` — causing **every incoming quote packet to be dispatched twice** to callbacks and pushed twice into the 1,024-slot channel! Our quote coalescer deduplicates `(symbol, timestamp, price, bid, ask, volume)` immediately.
2. **Upstream `Interval::ThreeHours` Silently Maps to `TwoHours` `[VERIFIED]` `[UPSTREAM LIMITATION]`:** `tradingview-rs/crates/tradingview-py/src/models/enums.rs#L89` maps `Interval::ThreeHours => tradingview::models::Interval::TwoHours`. Blacklisted in our adapter.
3. **`QuoteStreamHandler` `try_send` Drops NEWEST Ticks (Contradicting Comment) `[VERIFIED]` `[UPSTREAM LIMITATION]`:** `tradingview-rs/crates/tradingview-py/src/streaming.rs#L59-L60` comments "drop-oldest" but `self.tx.try_send(tick)` drops the newest tick when full (`1,024` capacity).
4. **`TradingViewClient.close()` Is a No-Op & `get_tradingview_token()` Does Not Mutate `auth_token` `[VERIFIED]`:** `tradingview-rs/crates/tradingview-py/src/client.rs#L829-L831`, `tradingview-rs/crates/tradingview-py/src/client.rs#L62-L65`, `tradingview-rs/crates/tradingview-py/src/client.rs#L224-L239`.
5. **`get_fundamental` `n_bars` = `OneDay` Chart `base_bar_count` + Uncached Registry HTTP Fetch `[VERIFIED]` `[UPSTREAM LIMITATION]`:** `tradingview-rs/crates/tradingview/src/fundamental/mod.rs#L112-L113`, `tradingview-rs/crates/tradingview-py/src/client.rs#L674-L686`.
6. **Python `EconomicEvent` Drops Rust Calendar Metadata (`reference_date`, `unit`, `scale`, `currency`, `period`, `category`) `[VERIFIED]` `[UPSTREAM LIMITATION]`:** `tradingview-rs/crates/tradingview/src/client/fin_calendar.rs#L188-L276` vs `tradingview-rs/crates/tradingview-py/src/models/calendar.rs#L10-L31` & `tradingview-rs/crates/tradingview-py/src/client.rs#L773-L785`.
7. **`pd.to_datetime([pt["date"]])` Parses Unix Ints as Nanoseconds (1970) `[VERIFIED]`:** `[portfolio.py](../../Trading%20Strategies%20Backtesting%20System/portfolio.py#L60)`, `[stress.py](../../Trading%20Strategies%20Backtesting%20System/stress.py#L270)`.
8. **Sequence Warmup `np.vstack([X_tr, X_val])` Skips Purged Bars `[VERIFIED]`:** `[engine.py](../../Trading%20Strategies%20Backtesting%20System/engine.py#L1468,L1553,L1575)`, `[hpo.py](../../Market_Regime_Prediction/hpo.py#L114-L121)`, `[ensemble_models.py](../../Market_Regime_Prediction/ensemble_models.py#L476)`.
9. **Vite Dev Proxy Omits `ws: true` `[VERIFIED]`:** `[vite.config.ts](../../web/frontend/vite.config.ts#L8-L13)`.

---

## 3. Corrections to the Original Technical Assumptions

| Topic | Prior Assumption (V1 or Rev 2) | Verified Reality | Third-Revision Design `[PROPOSED]` |
| :--- | :--- | :--- | :--- |
| **Package & Git Pin** | V1: `>=0.4.5`; Rev 2 asked if `5794fe4a` was pushed. | `0.4.5` lacks `0.4.6`/`0.4.7`; local `origin/main` is `5794fe4a` (`tradingview-rs/.git/packed-refs#L17`) `[VERIFIED]`. | Pin Git ref `5794fe4a` (verify remote accessibility in Phase 0) with reproducible local `maturin` wheel fallback; upgrade to `>=0.4.7,<0.5.0` once published. |
| **Python Binding Signatures** | Rev 2 misstated 12+ method/enum/arg signatures. | Directly audited against `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi` & `tradingview-rs/crates/tradingview-py/src/client.rs` `[VERIFIED]`. | Exact binding signatures enforced in §4.1, all examples, and Phase 0 `test_tv_contract.py`. |
| **Pagination Stops** | Rev 2 invented `target_reached`, `server_limit`, `max_bars`, `error`. | Exact 8 strings in `tradingview-rs/crates/tradingview/src/historical/result.rs#L38-L49` + `None` `[VERIFIED]`. | Use exact upstream string literals everywhere + mock schema validator. |
| **Concurrency Coordination** | V1: daemon asyncio loop; Rev 2: shared `asyncio.Semaphore` across `asyncio.run()` threads. | `asyncio.Semaphore` is not thread-safe or cross-loop safe; `batch.rs` reuses connections & retries once `[VERIFIED]`. | Thread-safe `ConnectionBudget` (`threading.Condition`) counting actual upstream connections (including nested batches) + loop-safe `httpx` client ownership. |
| **Callback Channel Drain** | Rev 2 used `add_callback()` after connect without draining `rx`. | `subscribe_bars` accepts `callback=` pre-connect (`client.rs:L560`) AND spawns `tx.send().await` into `1024`-slot channel (`streaming.rs:L106`) `[VERIFIED]`. | Pass `callback=` at creation time + mandatory discard-only companion drain task (`async for _ in sub: pass`) + `await sub.stop()` teardown. |
| **Paper State Atomicity** | Rev 2 wrote `strategy_state.json` after SQLite commit. | Crash between writes splits financial & indicator state. | Persist `mutable_state_json` in the **same SQLite `BEGIN IMMEDIATE` transaction**; publish immutable model artifacts atomically before `RUNNING`. |
| **Fundamental Period Identity & IDs** | Rev 2 collapsed equal consecutive values & used uppercase `TOTAL_REVENUE`. | `Q2==Q3` breaks value-collapsing; `tradingview-rs/crates/tradingview/src/fundamental/registry.rs#L153-L159` is case-sensitive lowercase `[VERIFIED]`. | Lowercase snake_case `fund_id`s + value-independent period identification (verified in Phase 0) + metric-level degraded fallback; exact original 18F/24F schemas restored. |
| **Dataset Reproducibility & Refresh** | Rev 2 overwrote Parquet in place & claimed 12-char collision-free hash. | Overwrite destroys saved-run history; 50k->15k refresh would lose 35k bars. | Write-once `data/snapshots/<kind>/<sha256>.parquet` + `snapshot_refs` + full logical-key verification + full-replacement validation gate before superseding cache pointer. |
| **ML Perturbation & Legacy Split Tests** | Rev 2 claimed Val/Tune perturbation never changes weights; `test_v2_features.py:L81` asserts `+5` excluded rows. | Val early stopping & Tune HPO legitimately depend on Val/Tune; 3-boundary purge excludes `15` rows (`H=5`) `[VERIFIED]`. | Partition-specific invariance rules + `split_policy="purged_v2"` (default) vs `split_policy="legacy_v1"` (opt-in legacy regression only). |
| **Extended Live Sessions & Friction `Open`** | Rev 2 relied on warnings for extended streaming and omitted `open` from friction stress. | `subscribe_bars` hardcodes `Regular` (`client.rs:L612`); `stress.py:L273` only reads `Close` `[VERIFIED]`. | Calendar-aligned `get_historical` polling path for extended-hours paper sessions (+ documented upstream PR); propagate `open`/execution config through `StressMonteCarloPanel` & `stress.py`. |
| **SQLite WAL Backup & Multi-Worker** | Rev 2 used raw file copy & non-owner `503`. | Raw file copy drops WAL frames; round-robin workers cause flaky `503`s. | Atomic `sqlite3.Connection.backup()` + `PRAGMA integrity_check`; deterministic single-worker fail-fast validation on startup. |

---

## 4. Verified `tradingview-rs` Capability and Limitation Matrix

### 4.1 Verified Python Binding Contract (`crates/tradingview-py` @ `5794fe4a`)

> **Canonical Identifier vs. Binding Argument Rule `[VERIFIED]`:**
> QuantBacktester uses canonical `"EXCHANGE:SYMBOL"` strings internally (e.g., `"AMEX:SPY"`, `"NASDAQ:AAPL"`, `"COINBASE:BTCUSD"`). When calling `tradingview-rs`:
> - `get_historical(symbol, exchange, ...)` and `get_fundamental(symbol, exchange, ...)` take **`symbol` FIRST, `exchange` SECOND** (`"SPY", "AMEX"`).
> - `get_historical_batch(symbols, ...)` takes **`Sequence[tuple[str, str]]`** ordered **`(symbol, exchange)`** (`[("SPY", "AMEX"), ("AAPL", "NASDAQ")]`) and returns a `HistoricalBatch` (`dict` subclass) keyed by **`"EXCHANGE:SYMBOL"`** (`batch["AMEX:SPY"]`).
> - `subscribe_quotes(symbols, ...)` and `subscribe_bars(symbols, ...)` take **`Sequence[str]`** formatted as **`"EXCHANGE:SYMBOL"`** (`["AMEX:SPY"]`).

| Public Python API (`__all__`) | Exact Source Citations `[VERIFIED]` | Verified Signature, Defaults & Return Type `[VERIFIED]` | Verified Quirks / Limitations | QuantBacktester Usage Contract `[PROPOSED]` |
| :--- | :--- | :--- | :--- | :--- |
| `TradingViewClient(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L384-L389`, `tradingview-rs/crates/tradingview-py/src/client.rs#L46-L80` | `(auth_token: str \| None = None, *, server: DataServer = DataServer.Data)` — **NO `timeout_secs`**. Read-only properties: `auth_token`, `username`, `is_authenticated`, `server`. | `close()` is an empty no-op (`client.rs:L829-L831`). `auth_token` has getter only (`L62-L65`). | Lightweight config holder; construct fresh client when refreshing token or switching `DataServer.ProData -> Data`. |
| `TradingViewClient.from_cookies(...)` / `export_cookies()` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L426-L467`, `tradingview-rs/crates/tradingview-py/src/client.rs#L174-L218` | `@classmethod from_cookies(cookies_json: str, *, server: DataServer = DataServer.Data) -> TradingViewClient` — **NO `timeout_secs`**. `export_cookies() -> str`. | `parse_user_cookies` (`session.rs:L76`) is Rust-internal, NOT exposed in Python. `from_cookies` raises `ValueError` (malformed JSON) or `AuthenticationError` (empty `session`/`session_signature`); never echoes secrets. | Load `TV_COOKIES_JSON` via `TradingViewClient.from_cookies(json_str, server=...)`; keep cookie client solely for token refresh. |
| `await client.get_tradingview_token()` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L468-L477`, `tradingview-rs/crates/tradingview-py/src/client.rs#L224-L239` | `() -> str` (requires cookie session from `login()`, `authenticate()`, or `from_cookies()`). | **Does NOT mutate `self.auth_token`**; returns fresh token `str` only `[VERIFIED]`. | Capture `token = await cookie_client.get_tradingview_token()`, instantiate `TradingViewClient(auth_token=token, server=active_server)`; re-run on `AuthenticationError`. |
| `await client.get_historical(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L478-L541`, `tradingview-rs/crates/tradingview-py/src/client.rs#L249-L334`, `tradingview-rs/crates/tradingview-py/src/historical.rs#L48-L155` | `(symbol: str, exchange: str, interval: Interval = Interval.OneDay, n_bars: int \| None = None, with_replay: bool = False, as_dataframe: bool = False, *, server: DataServer \| None = None, from_timestamp: int \| None = None, max_bars: int \| None = None, max_pages: int \| None = None, page_size: int = 5000, page_delay: float = 0.5, adjustment: MarketAdjustment \| None = None, session_type: SessionType \| None = None, currency: str \| None = None, allow_partial: bool = False, drop_incomplete_last_bar: bool = False) -> HistoricalSeries \| pl.DataFrame` | `n_bars=None` defaults to `100` (no pagination) or `page_size` capped at `max_bars` (with pagination). No `to_timestamp`. Server defaults when `None`: `Splits` + `Regular`. `as_dataframe=True` calls `to_polars()`. `drop_incomplete_last_bar=True` only pops `last_bar_complete == Some(false)`, NOT `None` (`historical/client.rs:L290-L299`). Validates keywords synchronously (`ValueError`). | Always call with `(symbol, exchange)` split from canonical ID, `as_dataframe=False`, explicit `adjustment` & `session_type`, `drop_incomplete_last_bar` propagated, then normalize via `series.to_pandas()` while inspecting `series.symbol_info`, `pagination_stop`, `dropped_rows`, `last_bar_complete`. |
| `await client.get_historical_df(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L542-L566`, `tradingview-rs/crates/tradingview-py/src/client.rs#L341-L400` | Same as `get_historical` without `as_dataframe` (forces `as_dataframe=True`). | Requires `polars`; drops `symbol_info`, `pagination_stop`, `dropped_rows`, `last_bar_complete`. | Do NOT use in QuantBacktester runtime (contract-tested only). |
| `await client.get_historical_batch(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L567-L597`, `tradingview-rs/crates/tradingview-py/src/client.rs#L410-L496`, `tradingview-rs/crates/tradingview-py/python/tradingview/_batch.py#L7-L28`, `tradingview-rs/crates/tradingview/src/historical/batch.rs#L193-L353` | `(symbols: Sequence[tuple[str, str]], interval: Interval = Interval.OneDay, n_bars: int \| None = None, max_concurrency: int = 4, as_dataframe: bool = False, *, server=None, from_timestamp=None, max_bars=None, max_pages=None, page_size=5000, page_delay=0.5, adjustment=None, session_type=None, currency=None, allow_partial=False, drop_incomplete_last_bar=False) -> HistoricalBatch` | `HistoricalBatch` subclasses `dict[str, Any]` keyed by `"EXCHANGE:SYMBOL"` with `.failed: dict[str, str]` (NO `.results`/`.errors`/`.succeeded`). Workers reuse 1 WS per worker, enforce hardcoded `per_symbol_timeout=30s`, and internally retry `is_connection_error` once (`batch.rs:L308-L317`). | Pass `[(sym, exch), ...]`; acquire `k = min(max_concurrency, len(symbols), budget.max_connections)` slots from `ConnectionBudget` atomically; iterate `batch.items()` and report `batch.failed` per symbol; never blindly retry entire batch. |
| `await client.get_fundamental(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L613-L623`, `tradingview-rs/crates/tradingview-py/src/client.rs#L655-L731`, `tradingview-rs/crates/tradingview/src/fundamental/mod.rs#L88-L120`, `tradingview-rs/crates/tradingview/src/fundamental/registry.rs#L153-L230` | `(symbol: str, exchange: str, fund_id: str, period: FinancialPeriod = FinancialPeriod.FiscalYear, n_bars: int = 20, as_dataframe: bool = False, *, server: DataServer \| None = None) -> FundamentalSeries \| pl.DataFrame` | **VERIFIED — LIVE (Probe 3, `44/56` ok, `12` failed):** `fund_id` is case-sensitive lowercase. Sparse quarterly points (`median_spacing_days = 91.0d`); `net_margin`/`return_on_equity` are percentages (`0–100` scale -> `/ 100.0`). `return_on_equity`, `total_debt`, `total_equity` fail on `TTM` (use `FQ`). `n_bars` sets daily chart `base_bar_count`, yet **anonymous server caps BOTH `n_bars=2000` and `n_bars=5000` at only `8` quarters (`2024-12-31..2026-09-30`, shifting `index` +3,000)** — does NOT cover 5Y+YoY! Statement currency is absent in Python model. | Always pass lowercase `fund_id`, `FQ` for balance-sheet/ROE metrics (`FQ` or `TTM` for revenue/EPS/margin/FCF), `as_dataframe=False`. Apply `/ 100.0` for percent metrics. Retain degraded fallback/train-median imputation + explicit coverage disclosures when 5Y backtests exceed anonymous 8-quarter history. |
| `await client.get_economic_calendar(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L624-L631`, `tradingview-rs/crates/tradingview-py/src/client.rs#L736-L826`, `tradingview-rs/crates/tradingview-py/src/models/calendar.rs#L10-L31` | `(countries: Sequence[str] \| None = None, from_timestamp: int \| None = None, to_timestamp: int \| None = None, min_importance: EconomicImportance = EconomicImportance.Medium, as_dataframe: bool = False) -> list[EconomicEvent] \| pl.DataFrame` | **VERIFIED — LIVE (Probe 4 — CRITICAL TRUNCATION):** Single 1Y (`2025`) silently truncated at `695` events (`2025-01-02..2025-04-17`); single 5Y (`2021..2025`) silently truncated at `681` events (`2021-01-04..2021-04-22`, missing `2,777` events vs yearly chunks which each truncate around `681–702` events / `~3.5` months!). Q1 2025 (`587` events) matched 100% (`0` diffs). Drops Rust `reference_date, unit, scale, currency, period, category`. No revision vintages. | **MUST chunk requests into `<= 60`-day (or monthly) windows with `id` deduplication** — never request 1Y/5Y spans in one call! Normalize surprises per `(country, indicator)`. |
| `await client.subscribe_quotes(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L598-L604`, `tradingview-rs/crates/tradingview-py/src/client.rs#L499-L557`, `tradingview-rs/crates/tradingview-py/src/models/quote.rs#L85-L149`, `tradingview-rs/crates/tradingview-py/src/streaming.rs#L13-L72` | `(symbols: Sequence[str], callback: QuoteCallback \| None = None, *, server: DataServer \| None = None) -> QuoteSubscription` (`__aiter__`, `__anext__`, `add_callback`, `async stop()`) | **VERIFIED — LIVE (Probe 5B, `BINANCE:BTCUSDT` 12s):** `24/48` quotes (exact **50%**) were duplicate tuples (proves double-dispatch bug live!); `6/48` had `price <= 0`; timestamps were **non-monotonic**; `QuoteTick` exposes no `lp_time` provenance flag (`streaming.rs:L41-L45` substitutes `Utc::now()`); **`_trampoline.py:L20` calls `sys.unraisablehook(exc)` incorrectly (`TypeError`) when a callback raises**! | Pass `callback=` wrapped in **`try/except`** at creation time; run companion drain task; discard `price <= 0`/non-finite; treat `bid<=0`/`ask<=0` as `None`; deduplicate identical consecutive quote tuples; clean up via `await sub.stop()`. |
| `await client.subscribe_bars(...)` | `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L605-L612`, `tradingview-rs/crates/tradingview-py/src/client.rs#L560-L649`, `tradingview-rs/crates/tradingview-py/src/models/candle.rs#L105-L169`, `tradingview-rs/crates/tradingview-py/src/streaming.rs#L74-L119` | `(symbols: Sequence[str], interval: Interval = Interval.OneMinute, callback: CandleCallback \| None = None, *, server: DataServer \| None = None) -> BarSubscription` (`__aiter__`, `__anext__`, `add_callback`, `async stop()`) | (1) Sends `create_series(..., 100u64)` emitting snapshot + updates identically (`L634`); (2) stamps ALL series with `symbols[0]` (`L584, streaming.rs:L93`); (3) no `adjustment`/`session_type` params (`L612-L615`); (4) spawns `tokio::spawn(tx.send(candle).await)` into `1024`-slot channel (`streaming.rs:L104-L108`) causing reordering on `rx` AND task pile-up if `rx` is undrained; (5) `notify_error` is no-op (`L118`). | **Strictly 1 symbol per `subscribe_bars([canonical], interval=..., callback=on_candle_cb)`**; companion discard-only drain task prevents 1,024-slot task buildup; filter bootstrap via pre-fetched `bootstrap_cutoff_ts`; use calendar-aligned historical polling for `Extended`/`PreMarket`/`PostMarket`; clean up via `await sub.stop()`. |
| `symbol_info.exchange` on anonymous US equities | Returns `"Cboe One"` (`delay=0`) on `AMEX:SPY` and `NASDAQ:AAPL` anonymous fetches (**`VERIFIED — LIVE` Probe 5A**). | Always persist canonical `EXCHANGE:SYMBOL` from `source_id`/`prefix` (`hl=0`) separately from upstream `symbol_info.exchange` display feed label. | N/A (expected TradingView anonymous feed routing). |
| `tradingview/_trampoline.py:L20` `sys.unraisablehook(exc)` bug | Raises `TypeError: sys.unraisablehook argument type must be UnraisableHookArgs` when any user callback raises (**`VERIFIED — LIVE` Probe 5B**). | Wrap ALL Phase 5 `subscribe_quotes`/`subscribe_bars` callbacks in top-level `try/except Exception` logging errors safely instead of letting exceptions escape to `_trampoline.py`. | Fix `sys.unraisablehook` call signature upstream. |
| `get_economic_calendar` ~681–702 event silent truncation | 1Y/5Y single calls silently truncate after ~3.5 months (**`VERIFIED — LIVE` Probe 4**). | Chunk requests at `<= 60` days (or monthly) and deduplicate on `event.id` in Phase 4 `macro_features.py`. | Expose server-side cursor/truncation flag upstream. |
| **6 Public Enums** | `[__init__.py:L38-L43]`, `[enums.rs:L5-L459]` | `Interval`, `FinancialPeriod` (`FiscalYear`, `FiscalQuarter`, `FiscalHalfYear`, `TrailingTwelveMonths`, `NoAggregation`), `EconomicImportance` (`Low=-1`, `Medium=0`, `High=1`), `DataServer` (`Data`, `ProData`, `WidgetData`, `MobileData`), `MarketAdjustment` (`Splits`, `Dividends`, `Unadjusted`), `SessionType` (`Regular`, `Extended`, `PreMarket`, `PostMarket`). | `Interval.ThreeHours` maps to `TwoHours` (`enums.rs:L89`). **ALL 6 enums empirically raise `TypeError: unhashable type` at runtime (Probe 2)** and cannot be dict keys! | Key all internal lookup tables by normalized strings; blacklist `Interval.ThreeHours`. |
| **8 Public Exceptions** | `tradingview-rs/crates/tradingview-py/src/errors.rs#L8-L31` | `TradingViewError` base + `AuthenticationError`, `SymbolNotFoundError`, `ConnectionError`, `TimeoutError`, `RateLimitError`, `ProtocolError`, `IncompleteHistoryError`. | `QuoteDataStatusError` maps to `RateLimitError` via substring match (`errors.rs:L70-L78`). | Map all 8 explicitly to HTTP status codes & retry classification. |
| **Models & Native Pandas** | `tradingview-rs/crates/tradingview-py/src/models/bar.rs#L204-L209`, `tradingview-rs/crates/tradingview-py/src/models/fundamental.rs#L136-L141`, `tradingview-rs/crates/tradingview-py/src/models/symbol.rs#L8-L169` | `Bar`, `HistoricalSeries` (`.to_pandas()`), `SymbolInfo` (`.tick_size`, `.tick_size_at(price)`, `.delay`, `.market_type`, `.currency_code`, `.timezone`, `.session`), `CandleUpdate`, `QuoteTick`, `FundamentalPoint(timestamp, value, index)`, `FundamentalSeries` (`.to_pandas()`), `EconomicEvent`. | `.to_pandas()` calls `pandas.DataFrame(self.to_dict())` without `polars`. | Use `as_dataframe=False` + `.to_pandas()` + thin UTC/column normalization; verify on `pandas 3.0.3` in Phase 0. |

### 4.2 QuantBacktester Mitigations vs. Targeted Upstream Changes

| Upstream Limitation | QuantBacktester Application-Level Solution `[PROPOSED]` | Targeted Upstream Change in `tradingview-rs` |
| :--- | :--- | :--- |
| `subscribe_bars` lacks `session_type` / `adjustment` | Calendar-aligned `get_historical(..., session_type=..., adjustment=...)` polling transport for `Extended`/`PreMarket`/`PostMarket` paper sessions; session-rollover corporate-action sync for `Dividends`. | **Recommended targeted upstream PR (~15 LOC in `client.rs:L560-L616`):** expose `adjustment` & `session_type` kwargs on `subscribe_bars` -> unlocks native sub-second extended-hours WS streaming. |
| `subscribe_bars` `symbols[0]` misattribution | Strictly 1 symbol per `subscribe_bars([canonical], ...)`. | Map `series_id -> symbol` in `CandleStreamHandler`. |
| `CandleStreamHandler` `1024`-slot channel leak & `tokio::spawn` reordering | Pass `callback=` at creation time + companion discard-only drain task (`async for _ in sub: pass`) + monotonic timestamp guard. | Replace `tokio::spawn(tx.send)` with ordered bounded channel or optional iterator allocation. |
| `QuoteStreamHandler` double-dispatch (`websocket.rs:L1745` + `streaming.rs:L65`) | Deduplicate identical consecutive `(symbol, ts, price, bid, ask, vol)` ticks + drop `price <= 0`. | Remove redundant `handle_quote_data` delegation in `QuoteStreamHandler` & use `Option<f64>` for prices. |
| No internal cancellation token on `get_historical` / `get_historical_batch` | Check `cancel_event` pre-slot, between chunked batch waves, and between retries. | Optional upstream `CancellationToken` bridge in `crates/tradingview-py`. |
| `get_fundamental` uncached registry + `EconomicEvent` omitted fields | Local Parquet caching + per-`(country, indicator)` train-only surprise scaling. | Cache registry per client + expose `reference_date`/`unit`/`scale`/`currency` on Python `EconomicEvent`. |
| `Interval::ThreeHours -> TwoHours` & unhashable enums | String-keyed adapters; blacklist `3h`. | Fix `ThreeHours` conversion & implement `__hash__` on PyO3 enums. |

---

## 5. Revised Architecture with Mermaid Diagrams

### 5.1 Simplified Runtime, Event-Loop & Concurrency Ownership `[PROPOSED]`

1. **Zero Daemon Event-Loop Threads:** FastAPI/Uvicorn owns the main `asyncio` loop for async routes, `WS /api/live/ws`, SSE streams, `LiveMarketHub`, and `PaperTradingEngine`. Sync callers (`DataPipeline`, `engine.py`, `BacktestJobManager` worker threads, `scripts/fetch_data.py`, `TradingNotebook.ipynb`) invoke `_run_sync(coro)`: `asyncio.run(coro)` directly when no loop is active in the caller thread, or a one-shot `ThreadPoolExecutor(max_workers=1)` wrapper only when a loop is already running (Jupyter).
2. **Thread-Safe Multi-Loop `ConnectionBudget` (Replaces Invalid `asyncio.Semaphore`):**
   - Implemented with `threading.Lock` + `threading.Condition` inside `tv_provider.py`, counting **actual upstream WebSocket/HTTP connections** across ALL threads and event loops in the process (`TV_MAX_CONCURRENCY`, default `4`, clamped `1..4`).
   - Single `get_historical` / `get_fundamental` / `get_economic_calendar` acquires `1` slot; `get_historical_batch(symbols, max_concurrency=k)` clamps `k = min(k, len(symbols), budget.max_connections)` and acquires **`k` slots atomically** before entering Rust, releasing all `k` in `finally:`.
   - Async callers acquire via `await asyncio.to_thread(budget.acquire_slots, n, cancel_event=..., timeout=...)` so FastAPI's event loop never blocks!
   - Paired with a `threading.Lock`-protected `TokenBucket` (`TV_MAX_REQ_PER_SEC=2.0`, burst `4`).
3. **Loop-Safe HTTP Client Ownership (`tv_symbols.py`):**
   - FastAPI `lifespan` owns one async `httpx.AsyncClient` bound to Uvicorn's loop (closed on shutdown).
   - Sync/thread-pool callers use a thread-safe synchronous `httpx.Client` (or call-scoped `async with httpx.AsyncClient()`) — NEVER sharing one `httpx.AsyncClient` across multiple event loops!
4. **Deterministic Single-Worker Live Deployment:**
   - Local-first deployment runs `uvicorn web.backend.app:app --workers 1`.
   - FastAPI `lifespan` acquires exclusive non-blocking `fcntl.flock(LOCK_EX | LOCK_NB)` on `data/locks/live_owner.lock`. If a second worker starts (`--workers > 1`) without `QUANT_DISABLE_LIVE_TRADING=1`, startup **fails fast with a clear configuration error** instead of creating intermittent `503` routing bugs.
5. **FastAPI `lifespan` Startup/Shutdown:**
   - Startup: WAL-safe SQLite backup + idempotent migrations -> recover interrupted jobs -> verify `live_owner.lock` -> recover `RUNNING` paper sessions safely (`PAUSED` default after checksum verification & missed-bar indicator reconciliation) -> initialize shared `LiveMarketHub` and `PaperTradingEngine`.
   - Shutdown: signal shutdown -> wait for in-flight atomic SQLite bar commits -> `await sub.stop()` on all active `QuoteSubscription`/`BarSubscription` handles -> cancel & await companion drain tasks -> close WS clients & `httpx.AsyncClient` -> `PRAGMA wal_checkpoint(TRUNCATE)` -> release `live_owner.lock`.

### 5.2 High-Level System Architecture

```mermaid
flowchart TD
    subgraph ClientLayer["Client Interfaces"]
        UI["React 19 + TypeScript Workbench\n(ErrorBoundary, StrictMode-Safe WS, 6 Modes + LiveWatchlistBar)"]
        CLI["CLI Prefetch Script\n(scripts/fetch_data.py)"]
        NB["Research Notebook\n(TradingNotebook.ipynb)"]
    end

    subgraph WebLayer["FastAPI Single-Worker Runtime (web/backend/)"]
        API["REST + Shared WS (/api/live/ws) + SSE\n(app.py, schemas.py, SPA Containment)"]
        JOBS["Background Job Queue\n(jobs.py ThreadPoolExecutor)"]
        HUB["LiveMarketHub\n(live_manager.py: Callback + Channel Drain + 15s Grace)"]
        PAPER["PaperTradingEngine\n(paper_engine.py: Single-Txn SQLite + Frozen Models)"]
    end

    subgraph EngineLayer["Quantitative Core"]
        DP["DataPipeline & Dataset Loader\n(pipeline.py, engine.py)"]
        CAL["Exchange Calendar & Annualization\n(market_calendar.py: Phase 1 Daily, Phase 3 Intraday)"]
        SIM["Backtest, Sweep, WFA, Stress, Regimes, Portfolio\n(Full Execution-Mode Propagation)"]
        ML["ML Pipeline (basic 4F, extended 14F, macro 18F, full_quant 24F)\n(purged_v2 Splits + Target-Free Inference)"]
    end

    subgraph ProviderLayer["TradingView Data & Immutable Snapshot Cache"]
        PROV["TradingViewProvider (tv_provider.py)\nThread-Safe ConnectionBudget + TokenBucket + Auth Refresh"]
        SYM["SymbolResolver (tv_symbols.py)\nCurated Map + Loop-Safe symbol_search/v3"]
        CACHE["Atomic Snapshot Cache (tv_cache.py)\nfcntl.flock + CoverageReport + Safe Refresh Gate"]
        TVRS["tradingview-rs 0.4.7 PyO3\n(Global Tokio Runtime)"]
    end

    subgraph StorageLayer["Local Durable Storage (data/)"]
        SNAP["Immutable Content-Addressed Snapshots\n(data/snapshots/{ohlcv,fundamentals,calendar}/sha256.parquet)"]
        PTR["Cache Pointers & Metadata\n(data/{ohlcv,fundamentals,calendar}/*.meta.json)"]
        SQLITE["SQLite WAL (data/runs.db)\nruns + snapshot_refs + jobs + paper_* + mutable_state_json"]
        MODELS["Immutable Paper Model Artifacts\n(data/paper_models/session_id/manifest.json + weights)"]
        LEGACY["Immutable Legacy Fixture\n(Trading Strategies Backtesting System/SPY_5_years)"]
    end

    UI --> API
    CLI --> DP
    NB --> DP
    API --> JOBS
    API --> HUB
    API --> PAPER
    JOBS --> SIM
    JOBS --> ML
    SIM --> DP
    SIM --> CAL
    ML --> DP
    ML --> CAL
    DP --> SYM
    DP --> CACHE
    DP --> LEGACY
    CACHE --> CAL
    CACHE --> PROV
    CACHE --> SNAP
    CACHE --> PTR
    HUB --> PROV
    HUB --> CAL
    PAPER --> HUB
    PAPER --> ML
    PAPER --> SQLITE
    PAPER --> MODELS
    JOBS --> SQLITE
    PROV --> TVRS
```

### 5.3 Safe Corporate-Action Refresh & Content-Addressed Snapshot Flow

```mermaid
sequenceDiagram
    participant Caller as Engine / CLI / Notebook
    participant Cache as tv_cache.py
    participant Lock as fcntl.flock (data/locks/)
    participant Prov as tv_provider.py (ConnectionBudget)
    participant Snap as data/snapshots/ohlcv/sha256.parquet
    participant Ptr as data/ohlcv/key.meta.json

    Caller->>Cache: get_ohlcv(canonical, interval, adjustment, session, start, end)
    Cache->>Lock: acquire per-key flock
    Cache->>Ptr: read meta.json + verify logical_key + verify snapshot sha256
    alt Cache Missing or Corrupted
        Cache->>Prov: get_historical(symbol, exchange, from_timestamp=fetch_start, ...)
        Prov-->>Cache: HistoricalSeries + SymbolInfo
        Cache->>Cache: evaluate CoverageReport
        Cache->>Snap: write-once sha256.parquet.tmp -> fsync -> os.replace
        Cache->>Ptr: atomic write meta.json pointing to active_snapshot_sha256
    else Cache Fresh (per market_calendar) and Covers [start, end]
        Cache->>Snap: read active_snapshot_sha256 and slice [start, end]
    else Tail Refresh or Earlier Backfill Needed
        Cache->>Prov: get_historical(symbol, exchange, from_timestamp=overlap_or_earlier)
        Prov-->>Cache: HistoricalSeries
        Cache->>Cache: compare adjusted OHLC on overlapping finalized timestamps
        alt Adjustment Revision Detected
            Cache->>Prov: full refresh from earliest cached start
            Prov-->>Cache: replacement HistoricalSeries
            Cache->>Cache: validate replacement covers cached depth (no silent 50k->15k loss)
            alt Replacement Complete and Valid
                Cache->>Snap: write new immutable sha256_v2.parquet (keep v1 intact!)
                Cache->>Ptr: atomic update active_snapshot_sha256 = sha256_v2 (bump dataset_version)
            else Replacement Truncated by Server Cap
                Cache->>Snap: write separate truncated snapshot (keep 50k v1 intact!)
                Cache-->>Caller: return CoverageReport (REJECT old window / WARN in-window)
            end
        else Overlap Matches Within Tolerance
            Cache->>Snap: write merged immutable snapshot sha256_next
            Cache->>Ptr: atomic update active_snapshot_sha256
        end
    end
    Cache->>Lock: release flock
    Cache-->>Caller: DataFrame (UTC) + CoverageReport + DataProvenance(snapshot_sha256)
```

---

## 6. Detailed Data Contracts and Schemas

### 6.1 Canonical Symbol Identity & Logical-Key-Verified Cache Keys `[PROPOSED]`

- **Strict Canonical Input Regex:** `^[A-Z0-9._-]{1,20}(:[A-Z0-9._!&^-]{1,24})?$` (explicitly rejecting `/`, `\`, `..`, whitespace, control chars; validated in Pydantic `_check_ticker` and `tv_symbols.py`).
- **REST Safety:** Symbol queries pass via query params (`GET /api/symbols/search?q=...`) or JSON bodies — never unescaped path segments.
- **Instrument Separation:** `BTC-USD` resolves to `COINBASE:BTCUSD` (`quote_currency="USD"`), NEVER silently aliased to `BINANCE:BTCUSDT` (`quote_currency="USDT"`). Explicit `BINANCE:BTCUSDT` preserves `exchange="BINANCE"`, `quote_currency="USDT"`.
- **Crypto Adjustment Auto-Fallback:** When `instrument.asset_class == "crypto"` (or `SymbolInfo.market_type in {"spot", "swap", "crypto"}` / exchange in `{"BINANCE", "COINBASE", "BYBIT", "OKX", "KRAKEN"}`) and requested `adjustment == "dividends"` (the default), automatically normalize to `MarketAdjustment.Unadjusted` (`"none"`) and record `effective_adjustment="none"`, `adjustment_fallback_reason="crypto_unadjusted"`.
- **Collision-Safe Cache Pointer Naming & Full Identity Verification:**
  - Pointer stem: `{safe_slug}__{sha256(canonical_logical_key_json)[:16]}` (e.g., `AMEX_SPY__1D__dividends__regular__a4f9c210e8b17c03.meta.json`).
  - **No false "mathematically collision-free" claim on a truncated hash:** Every `.meta.json` stores the full `logical_key: {provider, canonical_symbol, interval, adjustment, session_type}`. On every read/write, `tv_cache.py` verifies exact `meta["logical_key"] == requested_logical_key`; if a truncated hash collision ever occurred, it resolves cleanly via deterministic suffix probing (`__c1`, `__c2`)!

### 6.2 Immutable Content-Addressed Snapshots & Metadata Contracts `[PROPOSED]`

#### A. Immutable OHLCV Snapshot (`data/snapshots/ohlcv/<content_sha256>.parquet`) + Pointer (`data/ohlcv/<key>.meta.json`)
- **Parquet Columns:** `timestamp_utc` (`timestamp[ns, tz=UTC]`, strictly increasing, unique), `Open`, `High`, `Low`, `Close` (`float64`, finite, `High >= max(Open, Close)`, `Low <= min(Open, Close)`, `Close > 0`), `Volume` (`float64`, `>= 0`, `NaN` preserved — **NEVER forward-filled**), `is_finalized` (`bool`, always `True` in persisted snapshots; provisional/unknown final bars are NEVER written into finalized snapshots).
- **Pointer Metadata (`data/ohlcv/<key>.meta.json`):**
```json
{
  "cache_schema_version": 3,
  "logical_key": {
    "provider": "tradingview",
    "canonical_symbol": "AMEX:SPY",
    "interval": "1D",
    "adjustment": "dividends",
    "session_type": "regular"
  },
  "provider_version": "tradingview-rs@5794fe4a",
  "data_server": "prodata",
  "instrument": { "...InstrumentIdentity + SymbolInfo..." },
  "dataset_version": 2,
  "active_snapshot_sha256": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
  "previous_snapshots": [
    {
      "dataset_version": 1,
      "snapshot_sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
      "first_bar_utc": "2021-09-02T13:30:00Z",
      "last_finalized_bar_utc": "2026-09-01T13:30:00Z",
      "row_count": 1254,
      "superseded_reason": "corporate_action_adjustment_revision"
    }
  ],
  "row_count": 1255,
  "first_bar_utc": "2021-09-02T13:30:00Z",
  "last_finalized_bar_utc": "2026-09-02T13:30:00Z",
  "pagination_stop": "reached_from",
  "dropped_rows_total": 0,
  "last_bar_complete_at_fetch": true,
  "fetched_at_utc": "2026-12-20T01:00:00Z"
}
```

#### B. Fundamentals Snapshot (`data/snapshots/fundamentals/<sha256>.parquet`) + Pointer (`data/fundamentals/<key>.meta.json`)
- **Logical Key:** `(provider, canonical_symbol, fund_id, period)` where `fund_id` is lowercase snake_case (`total_revenue`, `earnings_per_share_diluted`, `net_margin`, `return_on_equity`, `free_cash_flow`, `total_debt`, `total_equity`) and `period in {"FQ", "TTM", "FY"}`.
- **Columns:** `point_ts_utc` (`timestamp[ns, tz=UTC]`), `point_index` (`int32`), `value` (`float64`), `fiscal_period_id` (`string`, nullable when dense/unverified), `assumed_available_ts_utc` (`timestamp[ns, tz=UTC]`).
- **Metadata:** `cache_schema_version`, `logical_key`, `active_snapshot_sha256`, `statement_currency`, `instrument_currency`, `n_bars_requested`, `output_density` (`"sparse" | "dense_step"`), `period_reconstruction_status` (`"verified_sparse" | "verified_calendar_boundary" | "degraded_unverified"`), `availability_lag_days`, `pit_disclaimer`, `fetched_at_utc`.

#### C. Economic Calendar Snapshot (`data/snapshots/calendar/<sha256>.parquet`) + Pointer (`data/calendar/econ_<country>_<year>.meta.json`)
- **Columns:** `event_id` (`string`), `country` (`string`), `indicator` (`string`), `ticker` (`string`), `title` (`string`), `importance` (`int8`: `-1, 0, 1`), `scheduled_release_ts_utc` (`timestamp[ns, tz=UTC]`), `actual` (`float64`, nullable), `forecast` (`float64`, nullable), `previous` (`float64`, nullable).
- **Metadata:** `cache_schema_version`, `logical_key`, `active_snapshot_sha256`, `fetched_at_utc`, `revision_caveat`.

### 6.3 Dual-Field Time Series, Friction Stress & Pydantic Safeguards `[PROPOSED]`

1. **Dual-Field Time Series Point Contract:** Every bar/equity/trade/regime record includes:
   - `"date": str` — `"YYYY-MM-DD"` (`1D`/`1W`) or `"YYYY-MM-DDTHH:MM:SSZ"` (intraday UTC ISO-8601; parsed safely by `pd.to_datetime(..., utc=True)` without nanosecond corruption).
   - `"timestamp": int` — UTC Unix epoch seconds (native Lightweight Charts v5 `UTCTimestamp`).
   - `"exchange_date": str` — `"YYYY-MM-DD"` in exchange-local timezone.
2. **Updated `FrictionStressRequest` (`web/backend/schemas.py`):**
   - `price_series: list[FrictionBarItem]` (`date: str`, `timestamp: int | None`, `open: FiniteFloat | None`, `close: FiniteFloat`, `signal: int`).
   - `execution_mode: Literal["same_bar_close_legacy", "next_bar_open"] = "same_bar_close_legacy"` (validates that `open` is present and `> 0` for all bars when `execution_mode == "next_bar_open"`, returning `422` otherwise!).
   - `annualization_factor: FiniteFloat = 252.0`, `fractional_qty_allowed: bool = False`, `qty_step: FiniteFloat = 1.0`, `min_order_notional: FiniteFloat = 0.0`, `fallback_half_spread_bps: FiniteFloat = 0.0`.
3. **Restored Pydantic Validation Safeguards (`web/backend/schemas.py`):**
   - Global `FiniteFloat = Annotated[float, Field(allow_inf_nan=False)]` on ALL numeric request fields (`starting_capital`, `commission_pct`, `slippage_bps`, sweep min/max, `train_ratio`, `custom_weights`, `trade_returns`, `daily_returns`, `actual_equity`, `max_bps`, paper-trading capital/friction) — rejecting `NaN`, `inf`, `-inf` with `422`!
   - `PortfolioBuildRequest`: `@field_validator("run_ids")` rejects duplicate IDs (`len(set(v)) != len(v)` -> `422`).
4. **Full `DataProvenance` Block on All Backtest/Sweep/WFA/SavedRun Payloads:** Includes `provider`, `data_server`, `dataset_id`, `canonical_symbol`, `interval`, `adjustment`, `effective_adjustment`, `session_type`, `dataset_version`, `snapshot_sha256`, `fundamentals_snapshot_sha256`, `calendar_snapshot_sha256`, `feature_schema_version`, `split_policy`, `execution_mode`, `calendar_id`, `annualization_factor`, `annualization_basis`, `feed_delay_sec`, `coverage_report`, `pit_disclosures`.

### 6.4 SQLite Schema Extensions (`data/runs.db`, WAL Mode) `[PROPOSED]`

Managed via `schema_migrations(version INTEGER PRIMARY KEY, applied_at REAL, description TEXT)` in `[history.py](../../web/backend/history.py)`:

1. **Migration v1 (`runs` provenance + `snapshot_refs`):**
   - `ALTER TABLE runs ADD COLUMN`: `provider TEXT DEFAULT 'legacy_unknown'`, `canonical_symbol TEXT`, `interval TEXT DEFAULT '1D'`, `adjustment TEXT DEFAULT 'unknown'`, `session_type TEXT DEFAULT 'regular'`, `dataset_version INTEGER`, `snapshot_sha256 TEXT`, `fundamentals_snapshot_sha256 TEXT`, `calendar_snapshot_sha256 TEXT`, `feature_schema_version TEXT`, `split_policy TEXT DEFAULT 'legacy_v1'`, `execution_mode TEXT DEFAULT 'same_bar_close_legacy'`, `provenance_json TEXT`.
   - `CREATE TABLE snapshot_refs (snapshot_sha256 TEXT NOT NULL, kind TEXT NOT NULL, owner_type TEXT NOT NULL, owner_id TEXT NOT NULL, created_at REAL NOT NULL, PRIMARY KEY (snapshot_sha256, kind, owner_type, owner_id))` — prevents cache GC from ever deleting snapshots referenced by saved runs or paper sessions!
2. **Migration v2 (Transactionally Atomic Paper-Trading Tables):**
   - `paper_sessions`: `session_id TEXT PRIMARY KEY`, `label TEXT NOT NULL`, `status TEXT NOT NULL`, `auto_resume INTEGER NOT NULL DEFAULT 0`, `canonical_symbol TEXT NOT NULL`, `interval TEXT NOT NULL`, `adjustment TEXT NOT NULL`, `effective_adjustment TEXT NOT NULL`, `session_type TEXT NOT NULL`, `live_transport TEXT NOT NULL` (`ws_bars | poll_historical`), `execution_mode TEXT NOT NULL`, `strategy TEXT NOT NULL`, `config_json TEXT NOT NULL`, `starting_capital REAL NOT NULL`, `cash REAL NOT NULL`, `position_qty REAL NOT NULL`, `avg_entry_price REAL`, `realized_pnl REAL NOT NULL DEFAULT 0.0`, `total_fees REAL NOT NULL DEFAULT 0.0`, `last_processed_bar_ts INTEGER`, `last_signal INTEGER NOT NULL DEFAULT 0`, `last_ml_prob REAL`, `last_quote_price REAL`, `last_quote_ts INTEGER`, `pending_flatten INTEGER NOT NULL DEFAULT 0`, `state_schema_version INTEGER NOT NULL DEFAULT 1`, **`mutable_state_json TEXT NOT NULL`** (rolling bar ring, indicator/hysteresis state, `prob_smooth_window`, pending decision, feature/model schema versions — updated atomically in the SAME SQLite transaction!), `model_artifact_dir TEXT`, `model_manifest_sha256 TEXT`, `warmup_snapshot_sha256 TEXT`, `error_message TEXT`, `created_at REAL NOT NULL`, `updated_at REAL NOT NULL`.
   - `paper_orders_fills`: `fill_id TEXT PRIMARY KEY`, `session_id TEXT NOT NULL REFERENCES paper_sessions(session_id) ON DELETE CASCADE`, `bar_ts INTEGER NOT NULL`, `decision_ts REAL NOT NULL`, `fill_ts REAL NOT NULL`, `side TEXT NOT NULL` (`BUY | SELL | FLATTEN`), `qty REAL NOT NULL`, `signal_bar_close REAL NOT NULL`, `quote_price REAL NOT NULL`, `bid REAL`, `ask REAL`, `fill_price REAL NOT NULL`, `commission_fee REAL NOT NULL`, `slippage_cost REAL NOT NULL`, `realized_pnl REAL`, `cash_after REAL NOT NULL`, `position_after REAL NOT NULL`, `quote_age_secs REAL`, `reason TEXT`, **`UNIQUE(session_id, bar_ts, side)`**.
   - `paper_equity_points`: `session_id TEXT NOT NULL REFERENCES paper_sessions(session_id) ON DELETE CASCADE`, `ts INTEGER NOT NULL`, `date_iso TEXT NOT NULL`, `equity REAL NOT NULL`, `cash REAL NOT NULL`, `position_qty REAL NOT NULL`, `mark_price REAL NOT NULL`, `drawdown REAL NOT NULL`, `ml_prob REAL`, `signal INTEGER`, `PRIMARY KEY (session_id, ts)`.
   - `paper_events_audit`: `event_id INTEGER PRIMARY KEY AUTOINCREMENT`, `session_id TEXT NOT NULL REFERENCES paper_sessions(session_id) ON DELETE CASCADE`, `ts REAL NOT NULL`, `event_type TEXT NOT NULL`, `detail_json TEXT`.

### 6.5 Immutable Paper-Trading Model Artifacts (`data/paper_models/<session_id>/`) `[PROPOSED]`

- **Strictly immutable after atomic directory publication** (zero mutable state stored outside SQLite!):
  - `manifest.json`: `artifact_schema_version`, `session_id`, `model_type`, `requested_feature_set`, `effective_feature_set`, `feature_schema_version`, `feature_names`, `interval`, `lookback_mode`, `horizon`, `seq_len`, `scaler_mean`, `scaler_std`, `clip_bounds`, `macro_scales`, `trained_window_start_utc`, `trained_window_end_utc`, `warmup_snapshot_sha256`, `weights_file`, `weights_sha256`, `created_at_utc`.
  - Weights file: `.npz` (NumPy `LogisticRegression`), `.pt` (`state_dict` + architecture kwargs for PyTorch `DeepRegimeClassifier`), `.json`/`.joblib` (`XGBoost`/`LightGBM`/`RandomForest` or `members/` for `SoftVotingRegimeEnsemble`).

---

## 7. Complete Repository Impact Matrix

### 7.1 New Files to Introduce `[PROPOSED]`

| New File Path | Phase | Responsibility |
| :--- | :---: | :--- |
| `.env.example` | 1 | Documented non-secret placeholders (`TV_AUTH_TOKEN`, `TV_COOKIES_JSON`, `TV_DATA_SERVER`, `TV_MAX_CONCURRENCY`). |
| `Trading Strategies Backtesting System/market_calendar.py` | 1, 3 | Phase 1: daily exchange calendars (`XNYS`/`XNAS` holidays, early closes, `CRYPTO_24_7`, UTC<->exchange-local date mapping, freshness). Phase 3: intraday session bar enumeration, weekly boundaries, overnight/extended sessions, partial-bar annualization, mixed-market portfolio reconciliation. |
| `Trading Strategies Backtesting System/tv_provider.py` | 1 | `TradingViewProvider`: thread-safe `ConnectionBudget` & `TokenBucket`, cookie->token client recreation, `ProData -> Data` auth-preserving fallback, crypto `Unadjusted` fallback, single-layer retry, error mapping, `_run_sync`, exact binding calls. |
| `Trading Strategies Backtesting System/tv_symbols.py` | 1 | `InstrumentIdentity`, strict canonical regex (no `/`), curated map (distinct `COINBASE:BTCUSD` vs `BINANCE:BTCUSDT`), loop-safe `symbol_search/v3` client + TTL cache + ambiguity handling. |
| `Trading Strategies Backtesting System/tv_cache.py` | 1 | Cross-process `fcntl.flock`, write-once `data/snapshots/` + logical-key-verified `.meta.json`, safe corporate-action overlap revision gate (zero 50k->15k shrinkage), exhaustive `CoverageReport`, snapshot GC respecting `snapshot_refs`. |
| `Market_Regime_Prediction/macro_features.py` | 4 | Economic calendar ingestion, strict `event_ts < decision_cutoff_ts` gating, exact 4 original `macro` features (`macro_high_impact_today`, `macro_days_to_next_high`, `macro_days_since_high`, `macro_surprise_ewm`) with per-`(country, indicator)` train-only scale normalization & PIT disclosures. |
| `Market_Regime_Prediction/fundamental_features.py` | 4 | Lowercase `fund_id` ingestion (`total_revenue`, `earnings_per_share_diluted`, `net_margin`, `return_on_equity`, `free_cash_flow`, `total_debt`, `total_equity`), value-independent period reconstruction, exact 6 original `full_quant` features (`fund_rev_yoy`, `fund_earnings_yield`, `fund_net_margin`, `fund_roe`, `fund_debt_to_equity`, `fund_fcf_margin`), currency/split/equity guards, default `full_quant -> macro` fallback. |
| `web/backend/live_manager.py` | 5 | `LiveMarketHub`: single-worker `live_owner.lock` fail-fast guard, callback-at-creation `subscribe_quotes`/`subscribe_bars` (1 symbol per bar sub), companion discard-only iterator drain tasks, quote double-dispatch dedup, hybrid 3-tier closed-bar detector (non-timeout-only), extended-session calendar-aligned polling transport, reference-counted 15s idle grace period, reconnect + buffered backfill. |
| `web/backend/paper_engine.py` | 6 | `PaperTradingEngine`: startup warmup & atomic immutable model artifact publication, target-free inference, single-transaction SQLite financial+`mutable_state_json` commits, `UNIQUE(session_id, bar_ts, side)` idempotency, execution modes, Pause/Resume/Flatten/Stop/Flatten&Stop/Delete lifecycle, crash recovery. |
| `web/frontend/src/components/SymbolSearchInput.tsx` | 2 | Debounced `/api/symbols/search` autocomplete displaying `EXCHANGE:SYMBOL`, instrument type, currency, description, and ambiguity warnings. |
| `web/frontend/src/components/ErrorBoundary.tsx` | 2 | Root React ErrorBoundary preventing uncaught render crashes from blanking the workbench. |
| `web/frontend/src/components/LiveWatchlistBar.tsx` | 5 | Persistent live quote ticker bar over shared `LiveWsClient` with feed-delay badge. |
| `web/frontend/src/components/LivePaperView.tsx` | 6 | Full `Live & Paper` workbench tab: live candlestick chart + BUY/SELL markers, session launcher, Pause/Resume/Flatten/Stop/Flatten&Stop/Delete controls, live equity/cash/positions/realized & unrealized PnL/fees/signal/`P(Bull)` KPIs, fill blotter, PIT & feed-delay disclosures. |
| `web/frontend/src/api/liveWs.ts` | 5 | Singleton reconnecting multiplexed WebSocket client (`WS /api/live/ws`) with React StrictMode-safe ref-counted mount/unmount cleanup. |
| `tests/fixtures/synthetic_ohlcv.py` & `legacy_baselines.json` | 0 | Deterministic synthetic daily/intraday/crypto/dividend-shift fixtures + pinned SHA-256 & Chapter 2–6 baseline metadata for `LEGACY:SPY_5Y`. |
| `tests/test_tv_contract.py` | 0 | Exact PyO3 binding, signature, enum hashability, `PaginationStop`, `HistoricalBatch`, `to_pandas()` on `pandas 3.0.3`, cookie, and token non-mutation contract tests. |
| `tests/test_tv_provider_and_cache.py` | 1 | `ConnectionBudget` multi-thread/multi-loop/nested-batch concurrency, corporate-action 50k->15k protection, snapshot replay, exhaustive `CoverageReport` thresholds, `fcntl.flock` multi-process, logical-key verification, symbol resolution, crypto `Unadjusted` fallback. |
| `tests/test_intraday_and_calendar.py` | 3 | DST, holidays, early closes, `7×252` US `1h` & `2×252` `4h` & crypto annualization, ISO+Unix round-trips, mixed-calendar portfolios, exact `exchange_date` session windows. |
| `tests/test_ml_leakage_and_quant_features.py` | 4 | Partition-specific perturbation invariance (`Val`/`Tune`/`Test`), `purged_v2` (+15 HPO) vs `legacy_v1` (+5 HPO), sequence `_prior_scaled_context`, exact 18F/24F schemas, `Q2==Q3` period identity, currency/equity/split-EPS guards, target-free inference. |
| `tests/test_live_streaming.py` | 5 | Sustained 5,000-event channel drain test, callback-at-creation race check, quote double-dispatch dedup, bootstrap cutoff without 100-bar assumption, 15s grace cleanup, extended-session polling, non-timeout-only confirmation, reconnect + buffered backfill. |
| `tests/test_paper_trading_and_parity.py` | 6 | All 10 crash-recovery fault-injection boundaries, atomic SQLite financial+`mutable_state_json` rollback, `UNIQUE` fill idempotency, `next_bar_open` overnight-gap & friction stress parity, `DELETE` safety, fractional crypto vs whole-share equity. |
| `tests/e2e_browser/test_workbench_browser.py` | 7 | 16-scenario Playwright browser acceptance test suite against live local FastAPI + built SPA (mocked TradingView backend). |
| `tests/test_no_yfinance_guard.py` & `tests/test_live_tv_integration.py` | 0, 7 | Offline AST/grep zero-`yfinance` CI guard + opt-in `LIVE_TV_TESTS=1` real network smoke suite. |

### 7.2 Existing Files to Modify (Line-Verified Audit)

| Existing File | Verified Hotspots `[VERIFIED]` | Required Changes `[PROPOSED]` | Phase |
| :--- | :--- | :--- | :---: |
| `[requirements.txt](../../requirements.txt)` & `[requirements-web.txt](../../requirements-web.txt)` | Contains `yfinance`; missing `pyarrow`, `httpx`, `python-dotenv`, `websockets`, pinned `tradingview-rs`. | Add pinned `tradingview-rs` (`5794fe4a`) + new deps in Phase 0; keep `pandas>=3.0.0`; remove `yfinance` in Phase 7. | 0, 7 |
| `[.gitignore](../../.gitignore#L27-L28)` | Only top-level `data/*.csv`, `data/*.parquet`. | Ignore `data/snapshots/`, `data/ohlcv/`, `data/fundamentals/`, `data/calendar/`, `data/locks/`, `data/paper_models/`, `data/symbol_cache.json`, `data/runs.db*`, `.env`. | 1 |
| `[SPY_5_years](../../Trading%20Strategies%20Backtesting%20System/SPY_5_years)` | 1,254-row legacy SPY fixture. | **DO NOT MODIFY OR DELETE.** Freeze SHA-256 as `LEGACY:SPY_5Y`. | 0, 1 |
| `[pipeline.py](../../Trading%20Strategies%20Backtesting%20System/pipeline.py#L10,L50,L87)` | `yf.download`, `intervals="1d"`, `ticker="SPY"`, Volume `.ffill()`. | Preserve constructor compat (`ticker`/`tickers`, `interval`/`intervals`, `download_data` args, multi-ticker `MultiIndex` output); delegate to `tv_cache`/`tv_provider`; remove `yfinance` & Volume `.ffill()`. | 2, 3, 7 |
| `[engine.py](../../Trading%20Strategies%20Backtesting%20System/engine.py)` | Volume `.ffill()` (`L194`); `data/SPY.csv` shadowing (`L202-L218`); `strftime` (`L110,119,146,153,260,261,1715-1726,1863-1870,2177-2180`); `252` (`L2127`); unpurged splits (`L1287-1292,L1506-1508,L1639`); `np.vstack` (`L1468,L1553,L1575`). | Separate `LEGACY:SPY_5Y`, `LEGACY_CSV:*`, and TradingView IDs; remove Volume `.ffill()`; integrate `tv_cache` + `market_calendar`; emit `DataProvenance` + dual `date`/`timestamp`; propagate `execution_mode`, `split_policy`, `lookback_mode`, `macro` (18F), `full_quant` (24F), `drop_incomplete_last_bar`. | 2, 3, 4, 6 |
| `[backtester.py](../../Trading%20Strategies%20Backtesting%20System/backtester.py#L117-L267)` | Same-close fill, `np.sqrt(252)` (`L267`), whole-share only. | Add `execution_mode` (`same_bar_close_legacy` vs `next_bar_open` with overnight gap + final-bar pending handling), `annualization_factor`, `fractional_qty_allowed`, `qty_step`, `min_order_notional`, `holding_bars`/`holding_hours`/`holding_days`. | 3, 6 |
| `[strategy.py](../../Trading%20Strategies%20Backtesting%20System/strategy.py)` | Daily window assumptions. | Support session/bar window metadata & deterministic state export/restore for `mutable_state_json`. | 3, 6 |
| `[sweep.py](../../Trading%20Strategies%20Backtesting%20System/sweep.py#L198-L284)`, `[walk_forward.py](../../Trading%20Strategies%20Backtesting%20System/walk_forward.py#L211-L376)`, `[portfolio.py](../../Trading%20Strategies%20Backtesting%20System/portfolio.py#L60-L207)`, `[regimes.py](../../Trading%20Strategies%20Backtesting%20System/regimes.py#L48-L200)`, `[ml_metrics.py](../../Trading%20Strategies%20Backtesting%20System/ml_metrics.py#L127)` | Hardcoded `252`, `strftime`, `pd.to_datetime` int hazard, ML sweep on `test_df`. | Dual `date`/`timestamp`, calendar annualization, `execution_mode` & `DataProvenance` propagation, mixed-calendar portfolio reconciliation, `val_tune` default for ML sweeps, horizon-aware labels. | 2, 3, 4, 6 |
| `[stress.py](../../Trading%20Strategies%20Backtesting%20System/stress.py#L270-L284)` | Only reads `date`, `close`, `signal` (`L270-L273`). | Accept `open`, `timestamp`, `execution_mode`, `annualization_factor`, `fractional_qty_allowed`, `fallback_half_spread_bps`; pass all to `Backtest`; reject missing `open` under `next_bar_open`. | 3, 6 |
| `[TradingNotebook.ipynb](../../Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb#L103-L268)` | Loads `SPY_5_years` via `DataPipeline`. | Preserve Chapter 1–6 on immutable `SPY_5_years` fixture; remove `yfinance` references; add TradingView ingestion example cell. | 2, 7 |
| `[preprocessing_pipeline.py](../../Market_Regime_Prediction/preprocessing_pipeline.py)`, `[hpo.py](../../Market_Regime_Prediction/hpo.py#L114-L121)`, `[ensemble_models.py](../../Market_Regime_Prediction/ensemble_models.py#L476)`, `[LogisticRegression.py](../../Market_Regime_Prediction/LogisticRegression.py)`, `[torch_models.py](../../Market_Regime_Prediction/torch_models.py)`, `[visualizations.py](../../Market_Regime_Prediction/visualizations.py)` | Unpurged splits, `np.vstack` seq ctx, daily-only features, no inference mode or model persistence. | Add `split_policy` (`purged_v2` default, `legacy_v1` opt-in), timestamp-aware horizon purging, `_prior_scaled_context` across HPO/ensemble/engine, `lookback_mode`, exact 18F `macro` & 24F `full_quant`, `prepare_inference_features()`, checksummed artifact save/load. | 4, 6 |
| `[scripts/fetch_data.py](../../scripts/fetch_data.py#L1-L104)` | Calls `yfinance`-backed `DataPipeline`. | Migrate to `tv_provider` + `tv_cache`; support `--tickers`, `--intervals` (multi-value) + `--interval`, `--start`, `--end`, `--adjustment`, `--session`, `--max-concurrency`, `--with-fundamentals`, `--with-calendar`, `--format`, `--force-refresh`, per-symbol batch errors. | 2, 3, 4 |
| `[web/backend/schemas.py](../../web/backend/schemas.py)`, `[app.py](../../web/backend/app.py)`, `[jobs.py](../../web/backend/jobs.py)`, `[history.py](../../web/backend/history.py)` | Missing finite floats, dup portfolio `run_ids`, SPA path traversal (`app.py:L294`), no lifespan, no WS/paper routes, no WAL backup/migrations. | Restore finite validation + dup `run_ids` check + `serve_spa` `.resolve().is_relative_to(...)`; add `lifespan` (WAL-safe backup, migrations, single-worker fail-fast, recovery, clean shutdown); add `/api/symbols/search`, `WS /api/live/ws` (`subscribe_quotes`/`subscribe_bars`/`subscribe_paper`), SSE fallbacks, full `/api/paper/sessions` CRUD + `pause`/`resume`/`flatten`/`stop`/`flatten-and-stop`/`DELETE`. | 2, 3, 5, 6 |
| `[web/frontend/vite.config.ts](../../web/frontend/vite.config.ts#L8-L13)`, `[main.tsx](../../web/frontend/src/main.tsx)`, `[App.tsx](../../web/frontend/src/App.tsx)`, `[api/client.ts](../../web/frontend/src/api/client.ts)`, `[types/backtest.ts](../../web/frontend/src/types/backtest.ts)`, and all UI components (`TopBar`, `ConfigSidebar`, `PriceSignalChart`, `EquityDrawdownCharts`, `TradeLogTable`, `StressMonteCarloPanel`, `MlDiagnosticsPanel`, `RegimeBreakdownPanel`, `ParameterSweepView`, `WalkForwardView`, `PortfolioBuilderView`, `HistoryCompareView`) | Missing `ws: true`, no `ErrorBoundary`, hardcoded `yfinance`/daily labels, `StressMonteCarloPanel` missing `open`/execution config. | Add `ws: true` in `vite.config.ts`; wrap `<App />` in `ErrorBoundary`; add `SymbolSearchInput`, `Drop Incomplete Bar` toggle, `interval`/`adjustment`/`session`/`execution_mode`/`lookback_mode`/`macro`/`full_quant` controls; transmit `open` & execution config in `StressMonteCarloPanel`; add `LiveWatchlistBar` & `LivePaperView`; remove all `yfinance`/hardcoded daily copy. | 2, 3, 4, 5, 6 |
| Existing Tests (`test_web_engine_and_api.py`, `test_v2_features.py`, `test_v3_features.py`, `test_ml_ensembles_and_pure_ml.py`, `tests/e2e/*`, `challenge_m1..4_harness.py`, `stress_test_challenger2.py`) & Docs (`README.md`, `data/README.md`, `web/README.md`, `Trading Strategies Backtesting System/README.md`, `Market_Regime_Prediction/README.md`, `PROJECT_OVERVIEW.md`) | `test_async_run_lifecycle` writes live `runs.db` (`L213`); `yfinance` mocks; legacy `+5` & unpurged assertions; outdated docs. | Isolate `test_async_run_lifecycle` onto temp DB; replace `yfinance` mocks with `tv_provider` mocks; keep legacy regression tolerances intact under `LEGACY:SPY_5Y` + explicit `split_policy="legacy_v1"` while adding new `purged_v2` tests; sync all 6 docs. | 0, 2, 4, 7 |

---

## 8. Sequential Implementation Phases

The migration is organized into **8 independently verifiable phases (Phases 0–7)** covering 100% of the approved scope. Every phase depends strictly on capabilities already introduced by earlier phases, leaves the repository green, and specifies all 11 mandatory delivery gates.

---

### Phase 0 — Repository Verification, Dependencies, Binding Contracts, Experimental Probes & Immutable Baselines

1. **Objective:** Verify clean-environment installation of `tradingview-rs` (`0.4.7` @ `5794fe4a`) on Python `3.14.7` + `pandas 3.0.3` (testing both remote `origin/main` Git pin and reproducible local `maturin` wheel build), run all 6 empirical live-protocol probes, capture exact current baseline test inventory (unit + E2E + all 5 standalone harnesses without double-counting), freeze `LEGACY:SPY_5Y`, and enforce binding contract tests before writing any provider code.
2. **Exact affected files (completed in Phase 0):**
   - **New:** `tests/test_tv_contract.py`, `tests/test_live_tv_integration.py`, `tests/test_legacy_regression_baselines.py`, `tests/test_runner_safety.py`, `tests/fixtures/synthetic_ohlcv.py`, `tests/fixtures/legacy_baselines.json`, `scripts/run_all_tests.py`, `scripts/capture_legacy_baseline.py`, `scripts/verify_legacy_baseline.py`, `scripts/phase0_probes.py`, `requirements-migration-phase0.txt`, `docs/tradingview-rs/{tradingview_rs_migration_plan.md,phase-0-evidence.json,phase-0-verification-report.md}`.
   - **Modified:** `.gitignore` (Phase 0 exclusions only). Original `requirements.txt`, `requirements-web.txt`, and `.venv/` remain **untouched** during Phase 0; production manifests migrate in Phase 1/2/7.
3. **Dependencies:** Clean isolated `.venv-tv-migration/` (CPython `3.14.7`, `pandas 3.0.3`, `include-system-site-packages = false`, zero `polars`); original `.venv/` is **never** modified or rebuilt. Rust stable (`rustup 1.29.4`, `rustc 1.100.1`, `cargo 1.100.1`) + `cmake 4.5.1` + Apple Clang + Perl build `tradingview-rs 0.4.7` (`5794fe4a`) natively with `MACOSX_DEPLOYMENT_TARGET=11.0` and **no** `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`.
4. **Public API changes:** None.
5. **Data contracts:**
   - `tests/fixtures/legacy_baselines.json` (schema v2): SHA-256 of `Trading Strategies Backtesting System/SPY_5_years` (`1,254` rows, `2021-09-02..2026-09-01`) + `data/SPY.csv` + exact Chapter 2–6 metrics + corrected raw & smoothed LogisticRegression ROC-AUC + explicit `profit_factor_status`.
   - Strict mock-validator helpers (`assert_valid_pagination_stop`, `validate_binding_call`, `validate_mock_return`) ensuring downstream mocks match real `tradingview-rs 0.4.7` contracts verbatim.
6. **Failure modes:**
   - `pyo3 0.29.3` (`abi3-py310` in upstream `crates/tradingview-py/Cargo.toml`) compiled natively on CPython `3.14.7` (`macOS arm64`) **without** `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1` (keep flag unused unless an actual build error on another platform requires it).
   - Remote Git URL unreachable/private in CI -> use reproducible local `maturin build --release --locked` wheel build + CI wheel artifact cache.
   - Live probe reveals unexpected `get_fundamental` dense output, depth cap, or missing `fund_id` period -> capture exact results to drive Phase 4's period-reconstruction branch before coding Phase 4.
7. **Backward compatibility requirements:** Zero modifications to existing production code; establish exact pre-migration baseline test pass/fail counts across unit (10 files, `136` tests), E2E (`89`), and all 5 standalone harnesses in isolated disposable workspaces (Probe 6 runs **first**, before migration installs).
8. **Automated tests (corrected probe categories):**
   - **Probe 6 (1st, Step 0B, isolated offline):** `scripts/run_all_tests.py --existing-only --workspace-mode both --existing-ref v3` against unmodified `v3` (`5bd22a69`).
   - **Probe 1 (Step 0D, build + remote pin):** local `maturin` release wheel build AND separate clean-venv remote Git pip install of `5794fe4a`.
   - **Probe 2 (offline — NOT behind `LIVE_TV_TESTS=1`):** `tests/test_tv_contract.py`, `tests/test_legacy_regression_baselines.py`, `tests/test_runner_safety.py` via `scripts/run_all_tests.py --phase0-only --strict-phase0`.
   - **Probes 3, 4, 5A, 5B (opt-in `LIVE_TV_TESTS=1`):** `scripts/phase0_probes.py` and `tests/test_live_tv_integration.py` (never lumped with offline Probes 1, 2, or 6).
9. **Acceptance criteria:**
   - `tradingview-rs` `0.4.7` installs cleanly on Python `3.14.7` + `pandas 3.0.3` with documented reproducible macOS & CI commands.
   - All Phase 0 offline contract tests pass; all 6 live probes have recorded empirical results.
   - Baseline test inventory executed and recorded cleanly (unit, E2E, and 5 standalone harnesses separated).
10. **Rollback strategy:** Uninstall `tradingview-rs` wheel and revert Phase 0 test/fixture files; zero runtime impact.
11. **Definition of done:** Phase 0 contract suite passing, empirical probe findings documented, baseline test report & `LEGACY:SPY_5Y` SHA-256 locked.

---

### Phase 1 — Provider, Symbol Resolution, Daily Calendar Foundation, Historical Ingestion, Cache Integrity & Provenance

1. **Objective:** Build the complete TradingView historical daily data layer (`market_calendar.py` daily foundation, `tv_symbols.py`, `tv_provider.py`, `tv_cache.py`) with thread-safe `ConnectionBudget`, cookie-to-token refresh, auth-preserving `ProData -> Data` fallback, crypto `Unadjusted` auto-fallback, write-once content-addressed Parquet snapshots, safe corporate-action refresh (zero depth shrinkage), exhaustive `CoverageReport`, `.env.example`, and `.gitignore`.
2. **Exact affected files:**
   - **New:** `.env.example`, `Trading Strategies Backtesting System/market_calendar.py` (daily calendars: `XNYS`/`XNAS` holidays & early closes, `CRYPTO_24_7`, baseline `FX_24_5` Sunday 17:00 ET–Friday 17:00 ET session, UTC<->exchange-local date mapping, freshness), `Trading Strategies Backtesting System/tv_symbols.py`, `Trading Strategies Backtesting System/tv_provider.py`, `Trading Strategies Backtesting System/tv_cache.py`, `tests/test_tv_provider_and_cache.py`.
   - **Modified:** `[.gitignore](../../.gitignore#L27-L28)` (exclude `data/snapshots/`, `data/ohlcv/`, `data/fundamentals/`, `data/calendar/`, `data/locks/`, `data/paper_models/`, `data/symbol_cache.json`, `data/runs.db*`, `.env`).
3. **Dependencies:** Phase 0 completed; `pyarrow`, `httpx`, `python-dotenv`, daily calendar package or pure-Python `zoneinfo` calendar table verified in Phase 0.
4. **Public API changes:** New internal Python modules (`TradingViewProvider`, `ConnectionBudget`, `SymbolResolver`, `InstrumentIdentity`, `MarketCalendar`, `MarketDataCache`, `CoverageReport`, `DataProvenance`); no web API breaks yet.
5. **Data contracts:**
   - `InstrumentIdentity` + logical-key-verified cache pointers (§6.1).
   - Write-once `data/snapshots/ohlcv/<sha256>.parquet` + `data/ohlcv/<key>.meta.json` v3 (§6.2A).
   - Exhaustive `CoverageReport` with `REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED` precedence using exact upstream `PaginationStop` literals (§9.2).
6. **Failure modes:**
   - Cookie token expiration -> catch `AuthenticationError`, call `await cookie_client.get_tradingview_token()`, instantiate fresh `TradingViewClient(auth_token=new_token, server=active_server)`, retry once.
   - `DataServer.ProData` connection failure -> fall back to `DataServer.Data` **preserving `auth_token`/cookies**, record `data_server="data"` in provenance.
   - Multi-thread / multi-loop nested batch bursts -> `ConnectionBudget` (`threading.Condition`) atomically reserves `k` connection slots so active upstream connections never exceed `TV_MAX_CONCURRENCY`; **cancellation-safe release** guarantees a late background-thread grant after caller cancellation immediately returns its slot (zero leak); reserves capacity separately for **persistent live streams vs historical/backfill/auth requests** so long-lived streams cannot starve historical verification.
   - Corporate-action revision where server returns truncated depth (50k -> 15k bars) -> preserve original 50k snapshot intact, write truncated series separately, reject queries reaching into unrecoverable unrevised tail (§9.1).
   - Interrupted write / corrupt Parquet / checksum mismatch -> detect via SHA-256 & logical-key verification, quarantine corrupt files to `.corrupt/`, cleanly re-fetch under `fcntl.flock`.
   - Ambiguous bare ticker -> raise structured `AmbiguousSymbolError` with top ranked candidates rather than silently guessing.
7. **Backward compatibility requirements:** Existing `pipeline.py`, `engine.py`, `data/*.csv`, and `SPY_5_years` remain completely untouched in Phase 1.
8. **Automated tests (`tests/test_tv_provider_and_cache.py`):**
   - Multi-thread + multi-event-loop + nested-batch concurrency test (3 simultaneous `get_historical_batch` calls across separate threads/loops + notebook-style running-loop invocation verifying peak concurrent connections `<= max_connections`).
   - Corporate-action revision tests: normal full refresh (old immutable snapshot preserved & replayable!) + 50k->15k truncated refresh protection + empty/insufficient/malformed overlap + sub-tolerance diff.
   - Exhaustive `CoverageReport` boundary tests: exact `4` & `5` consecutive missing sessions, exact `3`, `4`, `5`, `6` dropped rows, exact equality thresholds (`0.01`, `0.05`, `0.005`, `0.02`), empty result, warmup failure even with `allow_partial_history=True`, unknown `last_bar_complete=None`, every exact upstream `PaginationStop` string, and multiple simultaneous issues verifying precedence.
   - Multi-process `fcntl.flock` stress test (`multiprocessing.Pool(4)`), torn-write SHA-256 quarantine recovery, and logical-key collision verification (`NYSE:BRK.B` vs `NYSE:BRK_B`).
   - Symbol resolution tests (`BTC-USD -> COINBASE:BTCUSD`, never `BINANCE:BTCUSDT`; `/` rejected; crypto `dividends -> Unadjusted` auto-fallback; `ProData -> Data` auth-preserving fallback).
9. **Acceptance criteria:** Every test in `test_tv_provider_and_cache.py` passes offline; mocks pass strict binding-contract validation; opt-in live test fetches & caches `AMEX:SPY` daily cleanly.
10. **Rollback strategy:** Delete the 5 new files and revert `.gitignore`; zero impact on existing code.
11. **Definition of done:** All Phase 1 tests pass offline; zero regressions in Phase 0 baseline suites.

---

### Phase 2 — Complete Daily Migration Across Existing Consumers

1. **Objective:** Cut over all daily historical consumers (`DataPipeline`, `engine.py`, `sweep.py`, `walk_forward.py`, `scripts/fetch_data.py`, `TradingNotebook.ipynb`, FastAPI backend, SQLite history, and React frontend) to TradingView daily ingestion, separate `LEGACY:SPY_5Y` / `LEGACY_CSV:*` / `AMEX:SPY`, execute WAL-safe SQLite migration v1 (`runs` provenance + `snapshot_refs`), add `/api/symbols/search`, restore backend/frontend safeguards (`FiniteFloat`, duplicate portfolio `run_ids` rejection, `serve_spa` containment, `Drop Incomplete Bar` UI toggle, `ErrorBoundary`, `test_async_run_lifecycle` temp DB isolation).
2. **Exact affected files:**
   - **New:** `web/frontend/src/components/SymbolSearchInput.tsx`, `web/frontend/src/components/ErrorBoundary.tsx`.
   - **Modified:** `[pipeline.py](../../Trading%20Strategies%20Backtesting%20System/pipeline.py)`, `[engine.py](../../Trading%20Strategies%20Backtesting%20System/engine.py)`, `[sweep.py](../../Trading%20Strategies%20Backtesting%20System/sweep.py)`, `[walk_forward.py](../../Trading%20Strategies%20Backtesting%20System/walk_forward.py)`, `[scripts/fetch_data.py](../../scripts/fetch_data.py)`, `[TradingNotebook.ipynb](../../Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb)`, `[web/backend/schemas.py](../../web/backend/schemas.py)`, `[web/backend/app.py](../../web/backend/app.py)`, `[web/backend/jobs.py](../../web/backend/jobs.py)`, `[web/backend/history.py](../../web/backend/history.py)`, `[web/frontend/src/main.tsx](../../web/frontend/src/main.tsx)`, `[App.tsx](../../web/frontend/src/App.tsx)`, `[api/client.ts](../../web/frontend/src/api/client.ts)`, `[types/backtest.ts](../../web/frontend/src/types/backtest.ts)`, `[ConfigSidebar.tsx](../../web/frontend/src/components/ConfigSidebar.tsx)`, `[TopBar.tsx](../../web/frontend/src/components/TopBar.tsx)`, `[ParameterSweepView.tsx](../../web/frontend/src/components/ParameterSweepView.tsx)`, `[WalkForwardView.tsx](../../web/frontend/src/components/WalkForwardView.tsx)`, `[PortfolioBuilderView.tsx](../../web/frontend/src/components/PortfolioBuilderView.tsx)`, `[HistoryCompareView.tsx](../../web/frontend/src/components/HistoryCompareView.tsx)`, `[tests/test_web_engine_and_api.py](../../tests/test_web_engine_and_api.py)`.
3. **Dependencies:** Phase 1 completed.
4. **Public API changes:**
   - `GET /api/symbols/search?q=<query>&limit=15` -> `list[InstrumentIdentity]`.
   - `GET /api/health` -> adds `provider: "tradingview-rs"`, `tradingview_rs_version`, `auth_mode`, `data_server`, `feed_delay_note`.
   - `GET /api/datasets` -> distinctly lists `LEGACY:SPY_5Y` (readonly), `LEGACY_CSV:*` (readonly), cached TradingView snapshots, and curated TradingView watchlist.
   - `BacktestConfigRequest`, `ParameterSweepRequest` (`[schemas.py:L50](../../web/backend/schemas.py#L50)`), `WalkForwardRequest` (`[schemas.py:L76](../../web/backend/schemas.py#L76)`): canonical regex (no `/`), `adjustment`, `session_type`, `drop_incomplete_last_bar` (default `True`), `allow_partial_history` (default `False`), `snapshot_sha256` (optional exact replay pin), `FiniteFloat` everywhere.
   - `PortfolioBuildRequest`: rejects duplicate `run_ids` (`422`).
   - `DataPipeline.__init__`: preserves `(start_date, end_date, intervals="1d", ticker="SPY", *, interval=None, tickers=None, adjustment="dividends", session_type="regular", drop_incomplete_last_bar=True)` + `download_data(output_path=None, save_csv=True, save_parquet=False)` + multi-ticker `MultiIndex` DataFrame output when `len(tickers) > 1`.
   - `scripts/fetch_data.py`: `--tickers`, `--intervals` (multi-value) + `--interval` alias, `--start`, `--end`, `--adjustment`, `--session`, `--max-concurrency`, `--format parquet|csv`, **`--out-dir`** (preserved verbatim), `--force-refresh`, per-symbol batch error reporting.
5. **Data contracts:**
   - WAL-safe `sqlite3.Connection.backup()` + `PRAGMA integrity_check` before SQLite Migration v1 (`runs` provenance columns + `snapshot_refs`).
   - Pre-migration saved runs tagged `provider="legacy_unknown"` (explicitly NOT guessing `SPY_5_years` vs `data/SPY.csv`!).
   - `BacktestMetadata.data_provenance` emitted on every response.
6. **Failure modes:**
   - Path traversal on SPA fallback (`/%2e%2e/data/runs.db`, `/%2fetc%2fpasswd`) -> rejected with `404` via `.resolve().is_relative_to(FRONTEND_DIST.resolve())`.
   - `NaN`/`Inf` payload floats -> rejected with `422` via `FiniteFloat`.
   - Duplicate `run_ids` in portfolio request -> rejected with `422`.
   - Replaying a saved run whose `snapshot_sha256` differs from current `active_snapshot_sha256` -> offers explicit choice: **Replay Original Snapshot** vs **Re-run on Latest Refreshed Data** (fails loudly if snapshot missing; never silently substitutes).
7. **Backward compatibility requirements:**
   - `DataPipeline(start, end, intervals="1d", ticker="SPY")`, `fetch_data("Trading Strategies Backtesting System/SPY_5_years")`, and multi-ticker `MultiIndex` callers work without breakage and without Volume `.ffill()`.
   - Existing `data/runs.db` runs load, display, and compare verbatim.
8. **Automated tests:**
   - WAL-safe SQLite backup + integrity check + restore + Migration v1 test on a live WAL database with uncheckpointed WAL frames.
   - `serve_spa` traversal rejection test (`/%2e%2e/`, `/%2fetc%2fpasswd`), `FiniteFloat` `422` tests, duplicate portfolio `run_ids` `422` test, and `test_async_run_lifecycle` isolated onto `tempfile.TemporaryDirectory()`.
   - `DataPipeline` constructor/multi-ticker `MultiIndex`/zero-Volume-ffill tests, snapshot replay vs latest re-run tests, and `/api/symbols/search` + `/api/datasets` + `/api/health` mocked API tests.
   - `cd web/frontend && npm run build` exits 0.
9. **Acceptance criteria:** Full daily workbench operates end-to-end on TradingView data; **Baseline A** (`LEGACY:SPY_5Y`) reproduces exact Chapter 2–6 benchmarks with zero tolerance loosening; **Baseline B** (primary migrated `AMEX:SPY` daily TradingView immutable Parquet snapshot + manifest, deterministic offline mocked CI, zero auto-regeneration) is captured and independently verified with diffs classified across (1) provider data, (2) adjustment/calendar, (3) feature calc, (4) leakage/split policy, and (5) regression; zero `yfinance` calls occur on daily paths; zero `"yfinance"` UI copy remains.
10. **Rollback strategy:** Revert Phase 2 commits; SQLite Migration v1 is strictly additive and has a verified pre-migration backup via `sqlite3.Connection.backup()`.
11. **Definition of done:** All Phase 2 tests green; `npm run build` exits 0; zero `data/runs.db` mutation during test runs.

---

### Phase 3 — Intraday & Weekly Support, Extended Calendar Functionality, Annualization & Portfolio Alignment

1. **Objective:** Extend `market_calendar.py` and the full backtesting/analytics/UI stack to support all 7 intervals (`1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`), exact session-bar & partial-bar annualization, DST/holiday/early-close/overnight/extended boundaries, dual-field (`date` ISO + `timestamp` Unix + `exchange_date`) propagation, and mixed-calendar portfolio reconciliation.
2. **Exact affected files:**
   - **New:** `tests/test_intraday_and_calendar.py`.
   - **Modified:** `Trading Strategies Backtesting System/market_calendar.py` (extend from Phase 1 daily foundation to intraday bar enumeration, weekly boundaries, `FX_24_5` Sunday 17:00 ET–Friday 17:00 ET sessions, extended/overnight sessions, partial-bar annualization, mixed-market reconciliation), `[backtester.py](../../Trading%20Strategies%20Backtesting%20System/backtester.py)`, `[strategy.py](../../Trading%20Strategies%20Backtesting%20System/strategy.py)`, `[engine.py](../../Trading%20Strategies%20Backtesting%20System/engine.py)`, `[sweep.py](../../Trading%20Strategies%20Backtesting%20System/sweep.py)`, `[walk_forward.py](../../Trading%20Strategies%20Backtesting%20System/walk_forward.py)`, `[portfolio.py](../../Trading%20Strategies%20Backtesting%20System/portfolio.py)`, `[stress.py](../../Trading%20Strategies%20Backtesting%20System/stress.py)`, `[regimes.py](../../Trading%20Strategies%20Backtesting%20System/regimes.py)`, `[schemas.py](../../web/backend/schemas.py)`, `[PriceSignalChart.tsx](../../web/frontend/src/components/PriceSignalChart.tsx)`, `[EquityDrawdownCharts.tsx](../../web/frontend/src/components/EquityDrawdownCharts.tsx)`, `[TradeLogTable.tsx](../../web/frontend/src/components/TradeLogTable.tsx)`, `[RegimeBreakdownPanel.tsx](../../web/frontend/src/components/RegimeBreakdownPanel.tsx)`, `[StressMonteCarloPanel.tsx](../../web/frontend/src/components/StressMonteCarloPanel.tsx)`, `[PortfolioBuilderView.tsx](../../web/frontend/src/components/PortfolioBuilderView.tsx)`, `[WalkForwardView.tsx](../../web/frontend/src/components/WalkForwardView.tsx)`, `[ParameterSweepView.tsx](../../web/frontend/src/components/ParameterSweepView.tsx)`, `[HistoryCompareView.tsx](../../web/frontend/src/components/HistoryCompareView.tsx)`, `[backtest.ts](../../web/frontend/src/types/backtest.ts)`.
3. **Dependencies:** Phase 2 completed (with daily `market_calendar.py` already in place from Phase 1).
4. **Public API changes:**
   - `interval: Literal["1m", "5m", "15m", "1h", "4h", "1D", "1W"] = "1D"` enabled across `/api/backtest`, `/api/runs`, `/api/sweeps`, `/api/wfa`, `scripts/fetch_data.py --intervals`, and UI controls.
   - `PortfolioBuildRequest`: adds `calendar_reconciliation: Literal["daily_resample", "exact_timestamp_intersection"] = "daily_resample"`.
   - Every time-series object emits `date` (ISO-8601 UTC), `timestamp` (int Unix seconds), and `exchange_date`; trades emit `holding_bars`, `holding_hours`, `holding_days`.
5. **Data contracts:** Dual-field timestamp contract (§6.3), inclusive exchange-local end-of-day expansion for date-only `end_date`, exact session-bar annualization table (§9.3).
6. **Failure modes:**
   - Date-only `end_date` excluding final intraday session -> prevented via exchange-local `23:59:59` -> UTC expansion.
   - `pd.to_datetime([pt["date"]])` receiving Unix ints -> prevented by keeping `date` as UTC ISO-8601 string and `timestamp` as separate int.
   - Mixed-calendar sleeves (`AMEX:SPY` `1D` + `COINBASE:BTCUSD` `1h`) -> reconciled via `daily_resample` end-of-UTC-day NAV sampling with disclosed `365.0` basis, or `422` if `exact_timestamp_intersection` yields `< 5` shared points.
   - DST transitions & half-day early closes -> handled via `zoneinfo.ZoneInfo` and exact early-close schedules (`13:00 ET`).
7. **Backward compatibility requirements:** Daily `1D` runs preserve exact `YYYY-MM-DD` in `"date"` and `252.0` annualization for US equities.
8. **Automated tests (`tests/test_intraday_and_calendar.py`):**
   - US equity `1h` = `7 × 252 = 1,764`, `4h` = `2 × 252 = 504`, `1D` = `252`, `1W` = `52`; Crypto `1m` = `525,600`, `1h` = `8,760`, `1D` = `365`; **FX (`FX_24_5`)** `1D` = `260` (Sunday open–Friday close session boundaries disclosed explicitly). Distinguish nominal annualization constants from actual calendar-specific session counts.
   - March/Nov DST transitions, NYSE holidays, half-day early close (`13:00 ET`), overnight & extended-session boundaries, weekly bar boundaries.
   - Inclusive date-only `end_date` intraday check; ISO + Unix round-trips through `portfolio.py`, `stress.py`, `regimes.py`, `walk_forward.py` (zero `1970-01-01` corruption); mixed-calendar portfolio test.
9. **Acceptance criteria:** Every historical workbench mode works cleanly across all 7 intervals (`1m`..`1W`), with Lightweight Charts displaying intraday timestamps accurately.
10. **Rollback strategy:** Revert Phase 3 commits; Phase 2 daily functionality stays green.
11. **Definition of done:** All Phase 3 tests pass; zero hardcoded `252` or `strftime("%Y-%m-%d")` truncations remain in intraday-reachable code; `npm run build` exits 0.

---

### Phase 4 — ML Leakage Corrections, Interval-Aware Features, `macro` (18F) & `full_quant` (24F) Enrichment

1. **Objective:** Fix forward-label leakage across all 7 ML split/eval paths under versioned `split_policy="purged_v2"` (preserving `legacy_v1` strictly for immutable legacy tests), add interval/session-aware `lookback_mode` semantics, implement exact original **`macro` (18F)** and **`full_quant` (24F)** feature sets using verified lowercase `fund_id`s and value-independent fiscal-period reconstruction, add CLI `--with-fundamentals`/`--with-calendar`, and add target-free `prepare_inference_features()`.
2. **Exact affected files:**
   - **New:** `Market_Regime_Prediction/macro_features.py`, `Market_Regime_Prediction/fundamental_features.py`, `tests/test_ml_leakage_and_quant_features.py`.
   - **Modified:** `[preprocessing_pipeline.py](../../Market_Regime_Prediction/preprocessing_pipeline.py)`, `[hpo.py](../../Market_Regime_Prediction/hpo.py)`, `[ensemble_models.py](../../Market_Regime_Prediction/ensemble_models.py)`, `[visualizations.py](../../Market_Regime_Prediction/visualizations.py)`, `[engine.py](../../Trading%20Strategies%20Backtesting%20System/engine.py)`, `[sweep.py](../../Trading%20Strategies%20Backtesting%20System/sweep.py)`, `[walk_forward.py](../../Trading%20Strategies%20Backtesting%20System/walk_forward.py)`, `[ml_metrics.py](../../Trading%20Strategies%20Backtesting%20System/ml_metrics.py)`, `[scripts/fetch_data.py](../../scripts/fetch_data.py)`, `[schemas.py](../../web/backend/schemas.py)`, `[ConfigSidebar.tsx](../../web/frontend/src/components/ConfigSidebar.tsx)`, `[MlDiagnosticsPanel.tsx](../../web/frontend/src/components/MlDiagnosticsPanel.tsx)`, `[backtest.ts](../../web/frontend/src/types/backtest.ts)`.
3. **Dependencies:** Phase 3 completed; Phase 0 empirical fundamental & economic calendar probe results integrated.
4. **Public API changes:**
   - `feature_set: Literal["basic", "extended", "macro", "full_quant"]` (core dimensions `4`, `14`, `18`, `24`; optional `include_missing_flags: bool = False`, optional `non_equity_fallback: Literal["macro", "fixed_width_imputed"] = "macro"`).
   - `split_policy: Literal["purged_v2", "legacy_v1"] = "purged_v2"`.
   - `lookback_mode: Literal["bar_native", "trading_day_scaled", "calendar_time_scaled"] = "bar_native"` (explicit across all 7 intervals), `prediction_horizon_bars: int = 5`, `fundamental_lag_days: int = 45`.
   - `sweep_eval_split: Literal["val_tune", "test"] = "val_tune"` for ML parameter sweeps (preventing silent test-set selection bias).
   - `Pipeline.prepare_inference_features(...)` (zero target generation / zero tail drop).
   - `scripts/fetch_data.py`: adds `--with-fundamentals` and `--with-calendar`.
5. **Data contracts:**
   - Fundamentals & Economic Calendar immutable snapshots (`data/snapshots/{fundamentals,calendar}/`) referenced via `snapshot_refs` (§6.2B–C) with a **complete deterministic replay input manifest** recording every consumed role (primary OHLCV, split-adjusted series, every fundamental metric+period, every calendar partition, adjustment/session settings, **`fundamental_lag_days`** included in cache keys so changing lag never reuses mis-shifted timestamps, feature schema+transform versions, fitted training transforms/imputations, and explicit incomplete-bar reproducibility policy).
   - Complete 24-feature dictionary (§9.6) + `feature_schema_version` persisted in provenance.
6. **Failure modes:**
   - Identical adjacent quarterly values (`Q2 == Q3`) -> never collapsed by value equality; period identity verified via sparse timestamp/index or joint fiscal-calendar transitions, degrading cleanly to `NaN` + metric availability status if unverified.
   - Uppercase `fund_id` passed -> prevented by lowercase canonical registry constants verified against `registry.rs`.
   - Negative/zero `total_equity` -> `fund_roe` & `fund_debt_to_equity` masked (`NaN`, imputed from train median) + diagnostic flag in metadata (no sign inversion or `±inf`).
   - Statement vs trading currency mismatch -> price-denominated `fund_earnings_yield` masked + diagnostic disclosure; dimensionless ratios preserved.
   - Dividend-adjusted price mixed with split-only EPS -> `fund_earnings_yield` ALWAYS divides `earnings_per_share_diluted (TTM)` by **split-only Close** (`MarketAdjustment.Splits`).
   - Non-equity running `full_quant` -> cleanly falls back to `macro` (18F) by default (`effective_feature_set="macro"` persisted across train & inference).
7. **Backward compatibility requirements:**
   - `basic` (4F) and `extended` (14F) on `1D` preserve exact feature formulas.
   - Legacy tests (`tests/e2e/test_tier3..4`, `test_v2_features.py:L81` `+5` check, `challenge_m1..4_harness.py`) pass with **zero loosened tolerances** by explicitly selecting `LEGACY:SPY_5Y` + `split_policy="legacy_v1"`; default `split_policy="purged_v2"` is never silently disabled for new runs.
8. **Automated tests (`tests/test_ml_leakage_and_quant_features.py`):**
   - Partition-specific perturbation invariance tests (`Val`, `Tune`, `Sealed Test`) across all 7 split/eval mechanisms matching §9.4's exact table!
   - Exact exclusion counts: `purged_v2` 4-way HPO excludes `15` rows (`3 × 5`), while `legacy_v1` reproduces exact `5` rows (`test_v2_features.py:L81`).
   - Timestamp-based purge test under `calendar_time_scaled` / `trading_day_scaled` variable-length horizons.
   - Sequence `_prior_scaled_context` continuity test across purge gaps (HPO, Soft-Voting Ensemble, PyTorch).
   - Exact 18F (`macro`) & 24F (`full_quant`) schema/column-order tests, `Q2==Q3` equal-quarter YoY test, negative/zero equity guard, currency mismatch test, split-only EPS denominator test, non-equity `full_quant -> macro` fallback test, strict `event_ts < decision_cutoff_ts` + simultaneous events + train-only per-`(country, indicator)` surprise scaling test, and target-free `prepare_inference_features()` parity test.
9. **Acceptance criteria:** All Phase 4 tests pass; **Baseline A** legacy regression tests pass with zero loosened assertions (`LEGACY:SPY_5Y`, `legacy_v1`, exact 4F/14F ordering & edge cases); **Baseline B** (`AMEX:SPY`, `purged_v2`, macro/fundamentals where supported) frozen and verified offline without auto-regeneration; PIT disclosures & feature semantics render in `MlDiagnosticsPanel`; `npm run build` exits 0.
10. **Rollback strategy:** Revert Phase 4 commits; Phase 3 technical + `basic`/`extended` ML stays intact.
11. **Definition of done:** All Phase 4 offline suites green; CLI `--with-fundamentals`/`--with-calendar` verified.

---

### Phase 5 — Live Streaming, Closed-Bar Detection, Resource Management & Reconnection

1. **Objective:** Build the multiplexed live streaming hub (`live_manager.py`) with single-worker fail-fast ownership, callback-at-creation subscriptions + mandatory companion channel-drain tasks (eliminating the 1,024-slot Rust task leak), quote double-dispatch deduplication, hybrid 3-tier non-timeout-only closed-bar detection, extended-session calendar-aligned polling fallback, reference-counted 15-second idle grace cleanup, shared `WS /api/live/ws` + SSE transports, React StrictMode-safe `LiveWsClient`, and persistent `LiveWatchlistBar`.
2. **Exact affected files:**
   - **New:** `web/backend/live_manager.py`, `web/frontend/src/api/liveWs.ts`, `web/frontend/src/components/LiveWatchlistBar.tsx`, `tests/test_live_streaming.py`.
   - **Modified:** `[web/backend/app.py](../../web/backend/app.py)` (lifespan startup/shutdown, single-worker fail-fast lock, `WS /api/live/ws`, SSE `/api/live/quotes/events`, `/api/live/status`), `[web/backend/schemas.py](../../web/backend/schemas.py)`, `[web/frontend/vite.config.ts](../../web/frontend/vite.config.ts#L8-L13)` (add `ws: true`), `[web/frontend/src/api/client.ts](../../web/frontend/src/api/client.ts)`, `[App.tsx](../../web/frontend/src/App.tsx)`, `[TopBar.tsx](../../web/frontend/src/components/TopBar.tsx)`.
3. **Dependencies:** Phases 1, 2, 3 completed (`tv_provider.py`, `market_calendar.py`).
4. **Public API changes:**
   - `WS /api/live/ws`: shared multiplexed socket accepting `subscribe_quotes`, `unsubscribe_quotes`, `subscribe_bars`, `unsubscribe_bars` (plus `subscribe_paper`/`unsubscribe_paper` wired in Phase 6).
   - `GET /api/live/quotes/events?symbols=...` (additive SSE fallback).
   - `GET /api/live/status`: active upstream subscriptions, subscriber counts, pending drain tasks, reconnect counts, quote dedup/invalid counts, feed delay, worker lock status.
5. **Data contracts:** Validated `QuoteEvent` (`price > 0`, optional `bid > 0`, `ask > 0`, `is_stale`, `feed_delay_sec`) and `BarEvent` (`event_kind: "bootstrap | forming | finalized | late_correction"`, `is_finalized`, dual `date`/`timestamp`).
6. **Failure modes:**
   - Multi-worker Uvicorn (`--workers > 1`) -> fails fast on `live_owner.lock` acquisition at startup with clear message (`--workers 1` required unless `QUANT_DISABLE_LIVE_TRADING=1`).
   - 1,024-slot Rust channel pile-up -> prevented by companion `_drain_unused_iterator(sub)` discarding `rx` continuously while callback is the sole authoritative processing path.
   - Post-connect callback race -> prevented by passing `callback=` directly into `subscribe_bars(...)` / `subscribe_quotes(...)`.
   - Quote double-dispatch (`websocket.rs:L1745` + `streaming.rs:L65`) & `0.0` price fallback -> deduplicated and filtered (`price <= 0` dropped).
   - Bootstrap burst (`< 100`, `100`, or `> 100` bars) -> filtered against pre-fetched `bootstrap_cutoff_ts` (never assuming `count == 100`!).
   - Extended/PreMarket/PostMarket bar subscription -> routed to calendar-aligned `get_historical(..., session_type=..., drop_incomplete_last_bar=True)` polling transport (cleanly documented alongside optional 15-LOC upstream PR).
   - Historical verification returning `last_bar_complete is None` -> retries verification with backoff; **never executes on a hard wall-clock timeout alone**.
   - Disconnect during streaming -> EOF / open-market staleness watchdog triggers backoff reconnect -> buffers incoming callbacks in bounded `reconcile_buffer` (on **buffer overflow**, mark `RECONCILE_OVERFLOW` and perform a full gap `get_historical(from_timestamp=last_finalized_bar_ts)` recovery rather than silently losing finalized bars from bounded deque eviction!) -> replays buffered bars `> backfill_high_water_ts`.
   - Rapid tab switch / React StrictMode remount -> 15-second idle grace period before calling `await sub.stop()` + cancelling drain task.
7. **Backward compatibility requirements:** Existing historical endpoints untouched; zero upstream sockets opened until first subscriber attaches.
8. **Automated tests (`tests/test_live_streaming.py`):**
   - **Single uninterrupted channel-drain test:** **`> 1,024` events** (e.g., `1,500` events) on **one uninterrupted subscription** proving continuous companion iterator draining prevents Rust `mpsc::channel(1024)` stalling/backpressure, **PLUS separate** `5,000`-event / `5`-reconnect sustained-load test and `reconcile_buffer` overflow recovery test verifying zero silent finalized-bar loss.
   - Bootstrap cutoff test (`37` bars, `100` bars, and `140` bars — zero false closed-bar events).
   - Multi-symbol 1-sub-per-symbol isolation test; quote double-dispatch deduplication & `0.0`/NaN/stale filtering test.
   - Extended-session calendar polling test; `last_bar_complete=None` non-timeout-only confirmation test; late-correction classification test; 15-second grace unsubscribe test; reconnect + buffered backfill gap test; single-worker lock fail-fast test.
9. **Acceptance criteria:** All Phase 5 tests pass; `LiveWatchlistBar` streams cleanly over `WS /api/live/ws` in Vite dev (`ws: true`) and prod build; Ctrl+C shutdown leaves zero leaked tasks.
10. **Rollback strategy:** Unregister live router & remove `LiveWatchlistBar`; historical app unaffected.
11. **Definition of done:** All Phase 5 offline tests green; opt-in `LIVE_TV_TESTS=1` 5-second live quote/bar test passes; `npm run build` exits 0.

---

### Phase 6 — Persistent Paper Trading, Execution Consistency, ML Inference & Full Dashboard

1. **Objective:** Implement the transactionally atomic SQLite paper-trading simulator (`paper_engine.py`), full execution-mode propagation (`same_bar_close_legacy`, `next_bar_open`, `confirmed_close_live_quote`) across ALL 9 consumers (including `StressMonteCarloPanel.tsx` & `stress.py` `open` prices!), persisted frozen model/scaler artifacts (`data/paper_models/`), `subscribe_paper` over shared `WS /api/live/ws` (+ SSE), complete session controls (`Pause`, `Resume`, `Flatten`, `Stop`, `Flatten & Stop`, `DELETE`), and the full `LivePaperView.tsx` dashboard.
2. **Exact affected files:**
   - **New:** `web/backend/paper_engine.py`, `web/frontend/src/components/LivePaperView.tsx`, `tests/test_paper_trading_and_parity.py`.
   - **Modified:** `[backtester.py](../../Trading%20Strategies%20Backtesting%20System/backtester.py)`, `[engine.py](../../Trading%20Strategies%20Backtesting%20System/engine.py)`, `[sweep.py](../../Trading%20Strategies%20Backtesting%20System/sweep.py)`, `[walk_forward.py](../../Trading%20Strategies%20Backtesting%20System/walk_forward.py)`, `[stress.py](../../Trading%20Strategies%20Backtesting%20System/stress.py)`, `[LogisticRegression.py](../../Market_Regime_Prediction/LogisticRegression.py)`, `[ensemble_models.py](../../Market_Regime_Prediction/ensemble_models.py)`, `[torch_models.py](../../Market_Regime_Prediction/torch_models.py)`, `[web/backend/history.py](../../web/backend/history.py)` (Migration v2: atomic `paper_*` tables + `mutable_state_json`), `[web/backend/app.py](../../web/backend/app.py)`, `[web/backend/schemas.py](../../web/backend/schemas.py)`, `[web/backend/live_manager.py](../../web/backend/live_manager.py)` (wire `subscribe_paper`), `[StressMonteCarloPanel.tsx](../../web/frontend/src/components/StressMonteCarloPanel.tsx)`, `[ConfigSidebar.tsx](../../web/frontend/src/components/ConfigSidebar.tsx)`, `[App.tsx](../../web/frontend/src/App.tsx)`, `[TopBar.tsx](../../web/frontend/src/components/TopBar.tsx)`, `[api/client.ts](../../web/frontend/src/api/client.ts)`, `[types/backtest.ts](../../web/frontend/src/types/backtest.ts)`.
3. **Dependencies:** Phases 4 and 5 completed.
4. **Public API changes:**
   - `execution_mode: Literal["same_bar_close_legacy", "next_bar_open"] = "same_bar_close_legacy"` across Backtest, Sweep, WFA, Stress (`FrictionStressRequest` adds `open`, `timestamp`, `execution_mode`, `annualization_factor`, `fractional_qty_allowed`, `fallback_half_spread_bps`), Saved Runs, and Portfolio/Regime metadata.
   - Paper-trading REST + WS/SSE endpoints:
     - `POST /api/paper/sessions` (warmup -> train -> atomic immutable artifact publish -> SQLite `RUNNING` commit -> subscribe)
     - `GET /api/paper/sessions` & `GET /api/paper/sessions/{session_id}`
     - `POST /api/paper/sessions/{session_id}/pause`
     - `POST /api/paper/sessions/{session_id}/resume`
     - `POST /api/paper/sessions/{session_id}/flatten` (close position -> `PAUSED`)
     - `POST /api/paper/sessions/{session_id}/stop` (refuses `409` if `position_qty != 0` unless `flatten_on_stop=true` — prevents `STOPPED` sessions from becoming stranded with open positions!)
     - `POST /api/paper/sessions/{session_id}/flatten-and-stop` (restored combined operation!)
     - `DELETE /api/paper/sessions/{session_id}` (restored safe deletion: returns `409` if `RUNNING` OR `position_qty != 0` — **no `?force=true` bypass** over open positions or accounting history! Explicit flatten/close and archive/export required before deletion; cascades SQLite rows + deletes `data/paper_models/<session_id>/` + releases `snapshot_refs`)
     - `WS /api/live/ws`: `subscribe_paper` / `unsubscribe_paper` emitting `paper_update` frames
     - `GET /api/paper/sessions/{session_id}/events`: additive SSE transport
5. **Data contracts:** SQLite Migration v2 (`paper_sessions` with atomic `mutable_state_json`, `paper_orders_fills` `UNIQUE(session_id, bar_ts, side)`, `paper_equity_points`, `paper_events_audit`) + immutable `data/paper_models/<session_id>/` (§6.4–6.5).
6. **Failure modes:** All 10 crash-recovery & execution failure modes defined in §10.2–10.3 (crash before artifact publish, missing/corrupt artifact checksum, corrupt `mutable_state_json`, SQLite rollback, crash pre/post commit, concurrent recovery, paused session, pending manual flatten, pre-decision/stale/missing quotes, session-rollover corporate actions).
7. **Backward compatibility requirements:** Historical backtests default to `same_bar_close_legacy` (exact legacy parity); `next_bar_open` is opt-in and explicitly tracked in provenance and comparison diffs.
8. **Automated tests (`tests/test_paper_trading_and_parity.py`):**
   - Fault-injection tests for all 10 crash boundaries (verifying zero financial/indicator drift, zero retraining on restart, default `PAUSED` recovery, explicit `auto_resume` option, zero retroactive fills).
   - Duplicate closed-bar replay test (`UNIQUE(session_id, bar_ts, side)` idempotency).
   - Overnight-gap `next_bar_open` tests where `Open[t+1]` differs materially from `Close[t]` across `Backtest`, `sweep.py`, `walk_forward.py`, and `stress.py` (`FrictionStressRequest` missing `open` -> `422`!).
   - Historical `next_bar_open` vs paper `confirmed_close_live_quote` numerical parity test under matching fill/spread assumptions; pre-decision, synthesized-timestamp, & stale quote rejection; skipped-fill position reconciliation; manual `Flatten`, `Flatten & Stop`, `Stop` (`409` when open position remains without flatten), and `DELETE` (`409` guard with zero `?force=true` bypass + clean artifact deletion); fractional crypto (`1e-6` precision, min notional) vs whole-share equity sizing; **split quantity/cost-basis reconciliation (`qty *= ratio`, `avg_entry_price /= ratio`) and cash dividend credit without double-counting against back-adjusted indicator rings**.
9. **Acceptance criteria:** All Phase 6 tests pass; `LivePaperView` renders live chart + BUY/SELL markers + KPIs + fill blotter + all session controls cleanly; `npm run build` exits 0.
10. **Rollback strategy:** Revert Phase 6 commits; SQLite `paper_*` tables are isolated from `runs`/`jobs`.
11. **Definition of done:** All Phase 6 offline tests green; restart-recovery fault injection verified across all 10 boundaries.

---

### Phase 7 — Complete `yfinance` Removal Verification, Dataset Prefetch, Regression Testing, Browser Validation, Performance Benchmarking & Documentation

1. **Objective:** Remove `yfinance` completely from `requirements.txt` and any remaining test/script/notebook/doc references, verify 100% of offline suites (unit, E2E, all 5 standalone harnesses, zero-`yfinance` guard) in a clean `yfinance`-free venv, run the 16-scenario Playwright browser acceptance suite, execute the separate live dataset prefetch (`AMEX:SPY`, `NASDAQ:AAPL`, `NASDAQ:NVDA`, `NASDAQ:AMZN`, `NASDAQ:GOOGL`, `NASDAQ:TSLA`), record performance benchmarks, and update all 6 documentation files.
2. **Exact affected files:**
   - **New:** `tests/test_no_yfinance_guard.py`, `tests/e2e_browser/test_workbench_browser.py`.
   - **Modified:** `[requirements.txt](../../requirements.txt)` (remove `yfinance`), remaining legacy tests referencing `yfinance`, `[README.md](../../README.md)`, `[data/README.md](../../data/README.md)`, `[Trading Strategies Backtesting System/README.md](../../Trading%20Strategies%20Backtesting%20System/README.md)`, `[Market_Regime_Prediction/README.md](../../Market_Regime_Prediction/README.md)`, `[web/README.md](../../web/README.md)`, `[PROJECT_OVERVIEW.md](../../PROJECT_OVERVIEW.md)`, `[TradingNotebook.ipynb](../../Trading%20Strategies%20Backtesting%20System/TradingNotebook.ipynb)`.
3. **Dependencies:** Phases 0–6 completed and green; Playwright (or verified browser test harness from Phase 0).
4. **Public API changes:** None.
5. **Data contracts:** Finalized schemas & snapshot retention documented across all READMEs.
6. **Failure modes:** Stray `yfinance` import in a notebook/harness/test -> caught by `test_no_yfinance_guard.py` + uninstalling `yfinance` in clean venv; UI regression under React StrictMode or page reload -> caught by Playwright browser suite.
7. **Backward compatibility requirements:** `LEGACY:SPY_5Y` regression baselines pass with **zero loosened tolerances**; existing saved `runs.db` records remain inspectable.
8. **Automated tests:**
   - Clean `yfinance`-free venv runs `scripts/run_all_tests.py`:
     1. Standard unit & API suites (`test_*.py` excluding `tests/e2e/` so zero double-counting)
     2. 4-tier E2E suite (`tests/e2e/run_tests.py`, 89 methods)
     3. All 5 standalone harnesses (`challenge_m1_harness.py`, `challenge_m2_harness.py`, `challenge_m3_harness.py`, `challenge_m4_harness.py`, `stress_test_challenger2.py`)
     4. `tests/test_no_yfinance_guard.py`
   - Frontend `cd web/frontend && npm run build` (`tsc && vite build`, exit 0).
   - Browser acceptance suite: `tests/e2e_browser/test_workbench_browser.py` covering all 16 UI/WS/recovery scenarios (§12.3) — running React `<StrictMode>` double-mount checks (Scenario #10) against a **Vite dev server** AND running production verification independently against the **built SPA**.
   - Dual regression enforcement: verify **Baseline B** (primary migrated `AMEX:SPY` + `purged_v2`) AND **Baseline A** (`LEGACY:SPY_5Y` + `legacy_v1`, zero tolerance loosening), plus address pre-existing `challenge_m2_harness.py` / `challenge_m3_harness.py` items prior to final green gate.
   - Separate opt-in live verification: `LIVE_TV_TESTS=1` smoke suite + live CLI prefetch of `AMEX:SPY`, `NASDAQ:AAPL`, `NASDAQ:NVDA`, `NASDAQ:AMZN`, `NASDAQ:GOOGL`, `NASDAQ:TSLA` (`--intervals 1D 1h --with-fundamentals --with-calendar`), aligned with empirically observed fundamental availability/degraded fallbacks.
9. **Acceptance criteria:** Zero `yfinance` anywhere; 100% offline + browser acceptance suites pass; live prefetch populates valid checksummed snapshots under `data/snapshots/`; performance benchmarks & all 6 docs updated cleanly.
10. **Rollback strategy:** Revert Phase 7 commit if a documentation/script fix is needed (all functional phases 0–6 remain self-contained).
11. **Definition of done:** Every item in §16 Final Implementation Checklist checked off and empirically verified.

---

## 9. Historical Data and ML Correctness Guarantees

### 9.1 Safe Corporate-Action Refresh & 5-Year `AMEX:SPY` Dividend Walkthrough `[PROPOSED]`

**Verified upstream behavior:** With `MarketAdjustment.Dividends`, TradingView proportionally back-adjusts historical OHLC prices across cash dividends and splits (`tradingview-rs/docs/history-depth.md#L93-L98`). Because `get_historical` supports `from_timestamp` and **no `to_timestamp`** (`tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L478-L498`), tail refreshes always walk backward from present to `overlap_start`.

**Step-by-step walkthrough for cached 5-year `AMEX:SPY` after a quarterly dividend:**
1. **Before dividend (Day $D-1$):** Pointer `data/ohlcv/AMEX_SPY__1D__dividends__regular__<hash>.meta.json` (`dataset_version=1`) points to write-once snapshot `data/snapshots/ohlcv/<H1>.parquet` (`2021-09-02..D-1`).
2. **After ex-dividend date (Day $D+1$):** Caller requests `AMEX:SPY` through `D+1`. `tv_cache.py` acquires exclusive `fcntl.flock` for that pointer key, verifies `meta["logical_key"]` and `sha256(snapshot_H1) == H1`, and computes `overlap_start` = timestamp of the 20th finalized bar prior to `D-1`.
3. **Overlap fetch (exact verified signature):**
   ```python
   series = await client.get_historical(
       "SPY", "AMEX",
       interval=Interval.OneDay,
       from_timestamp=overlap_start,
       adjustment=MarketAdjustment.Dividends,
       session_type=SessionType.Regular,
       drop_incomplete_last_bar=True,
       as_dataframe=False,
   )
   ```
4. **Overlap adjustment check:** On all overlapping finalized timestamps, compare `Open, High, Low, Close` against `H1`:
   - Tolerance: $\text{abs\_tol} = \max(10^{-4}, 0.5 \times \text{tick\_size})$, $\text{rel\_tol} = 10^{-5}$.
   - Also check volume ratio jump on overlap (`> 1%` change indicates split-adjusted volume revision).
5. **Detection & validated full refresh:** `SPY`'s dividend shifts pre-ex-date adjusted closes (~0.3% / >\$1.50/share $\gg 10^{-5}$), triggering `CORPORATE_ACTION_REVISION_DETECTED`. `tv_cache.py` executes a full refresh `get_historical("SPY", "AMEX", interval=Interval.OneDay, from_timestamp=earliest_start, ...)` and **validates the candidate replacement BEFORE touching the pointer**:
   - Candidate must pass OHLCV invariants (`High >= max(Open, Close)`, `Low <= min(Open, Close)`, `Close > 0`), pass `CoverageReport` without new `REJECT_HARD` errors, AND cover `<= cached.first_bar_utc` (no silent depth shrinkage!).
6. **Immutable snapshot commit:** Write the validated full 5-year adjusted series to write-once `data/snapshots/ohlcv/<H2>.parquet` (leaving `<H1>.parquet` **completely intact!**). Atomically update `.meta.json` (`dataset_version=2`, `active_snapshot_sha256=H2`, recording `H1` in `previous_snapshots`).
7. **Reproducibility:** Saved runs referencing `H1` via `snapshot_refs` continue replaying `<H1>.parquet` bit-for-bit; explicit re-runs on latest data use `<H2>.parquet` with version-change notification.

**Explicit Handling of All 10 Corporate-Action & Overlap Edge Cases:**
1. **50,000-bar intraday cache refreshed when server cap returns only 15,000 bars (depth shrinkage):** NEVER overwrite or delete the 50k snapshot! Preserve the 50k snapshot intact as `prior_unrevised_snapshot_sha256`; write the consistent 15k series as a separate snapshot tagged `revision_status="full_refresh_depth_truncated"`, `history_coverage_loss_bars=35000`; **REJECT (`422`)** requests spanning into the unrecoverable unrevised 35k tail (refusing to stitch mixed adjustment factors!), while permitting requests wholly inside the consistent 15k window with an explicit warning.
2. **Empty overlap** (cache older than server depth or disjoint window): Treat as `OVERLAP_EMPTY`; do NOT merge blindly -> trigger validated full refresh (applying rule #1 if depth shrinks).
3. **Insufficient overlap (`< 5` finalized bars):** Log `OVERLAP_SHALLOW`; still run comparison on available bars; if mismatch or `< 1` bar, trigger full refresh.
4. **Historical adjustments outside the 20-bar overlap window:** We explicitly do **NOT** claim a 20-bar overlap detects every historical restatement (e.g., a retroactive data fix 3 years ago). Users can force a full check via `--force-refresh` / API `force_refresh=True`, and daily caches run an optional periodic full-span audit.
5. **Partial full-refresh result (`pagination_stop in {"bar_limit", "max_pages", "no_more_data", "timeout", "connection_closed"}`):** Never supersede the last-known-good full snapshot with an incomplete replacement; apply rule #1.
6. **Overlap containing malformed or missing rows:** Exclude malformed/dropped rows from comparison; if `>= 50%` of overlap bars are missing/dropped, abort merge and trigger validated full refresh.
7. **Differences below numerical tolerance (`<= max(abs_tol, rel_tol * price)`):** Treated as floating-point/rounding noise; preserve existing finalized overlap bars (`keep="first"` for unchanged finalized bars) and append newly finalized tail bars into a new immutable snapshot.
8. **Multiple corporate actions between refreshes (e.g., split + dividend over 6 months):** Cumulative factor shift still changes all 20 overlap bars -> triggers a single full refresh capturing all actions consistently.
9. **Locally cached older sub-window (`[start, end]` inside `[first_bar_utc, last_finalized_bar_utc]`):** Served directly from `active_snapshot_sha256` with zero network calls unless `force_refresh=True` or cache freshness indicates new finalized sessions should be checked.
10. **Unrecoverable older adjustment history:** Exposed via `CoverageReport` (`UNRECOVERABLE_PRE_REVISION_HISTORY`) rather than silently serving mixed-factor prices.

### 9.2 Exact Upstream `PaginationStop` & Exhaustive Deterministic `CoverageReport` `[PROPOSED]`

**Exact Upstream Values (`tradingview-rs/crates/tradingview/src/historical/result.rs#L38-L49`, `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L101-L110`):**
- `"reached_from"` (`is_complete=True`), `"reached_max_bars"` (`is_complete=True`), `"end_of_history"` (`is_complete=True`), `None` (non-paginated, `is_complete=True`).
- `"max_pages"` (`is_complete=False`), `"bar_limit"` (`is_complete=False`), `"no_more_data"` (`is_complete=False`), `"timeout"` (`is_complete=False`), `"connection_closed"` (`is_complete=False`).
*(Zero invented aliases allowed anywhere in code, schemas, or mock fixtures.)*

**Deterministic Precedence Rule (Evaluating ALL Simultaneous Checks):**
Collect every triggered `CoverageIssue(code, severity)` where `severity in {"WARN", "REJECT_OVERRIDABLE", "REJECT_HARD"}`:
1. Any `REJECT_HARD` -> **`REJECT`** (NEVER overridable even when `allow_partial_history=True`!).
2. Else any `REJECT_OVERRIDABLE` and `allow_partial_history == False` -> **`REJECT`** (`422`).
3. Else any `REJECT_OVERRIDABLE` (with `allow_partial_history == True`) OR any `WARN` -> **`WARN`** (proceeds with full `issues` list in `DataProvenance`).
4. Else -> **`PROCEED`**.

| Check / Code | Exact Deterministic Condition | Severity | Notes |
| :--- | :--- | :---: | :--- |
| `EMPTY_RESULT` | `len(bars) == 0` | **`REJECT_HARD`** | Always rejected. |
| `INSUFFICIENT_WARMUP_OR_ML_MIN_ROWS` | Post-warmup usable rows `< strategy_min_bars` OR `< ml_min_required_rows(split_policy, horizon, seq_len)` | **`REJECT_HARD`** | Never train ML or compute undefined indicators even if `allow_partial_history=True`. |
| `PAGINATION_TRANSPORT_INCOMPLETE` | `pagination_stop in {"timeout", "connection_closed"}` | **`REJECT_OVERRIDABLE`** | Only reachable when `allow_partial=True` was passed to `get_historical`; otherwise upstream raises `TimeoutError`/`ConnectionError`. |
| `PAGINATION_DEPTH_TRUNCATED` | `pagination_stop in {"bar_limit", "max_pages", "no_more_data"}` AND `first_bar_utc > required_start_utc` | **`REJECT_OVERRIDABLE`** | Server depth/page limit hit before requested start. |
| `START_COVERAGE_SHORTFALL` | `first_bar_utc` is `>= 1` expected exchange session after `requested_start_utc` (including `pagination_stop == "end_of_history"` on post-start IPO) | **`REJECT_OVERRIDABLE`** | Never silently shorten a requested backtest. |
| `END_COVERAGE_SHORTFALL` | `last_finalized_bar_utc` is `>= 1` expected finalized session before `min(requested_end_utc, latest_expected_finalized_session_utc)` | **`REJECT_OVERRIDABLE`** | Catches missing trailing finalized sessions. |
| `MISSING_INTERIOR_SESSIONS` *(holidays & official closures excluded via `market_calendar`)* | `missing == 0` -> OK; `missing > 0` and `missing_pct < 0.01` and `max_consec <= 3` -> **`WARN`**; `(max_consec in {4, 5})` OR `(0.01 <= missing_pct < 0.05 and max_consec <= 5)` -> **`REJECT_OVERRIDABLE`**; `(max_consec > 5)` OR `(missing_pct >= 0.05)` -> **`REJECT_HARD`** | **`WARN` / `REJECT_OVERRIDABLE` / `REJECT_HARD`** | Exhaustive across all integers (`0`, `1..3`, `4..5`, `>5`) and exact equality boundaries (`0.01`, `0.05`). Zero synthetic bar/volume fabrication. |
| `MISSING_INTRADAY_BARS_WITHIN_SESSION` *(accounting for early closes)* | Regular session: `missing_bar_pct == 0` -> OK; `0 < pct <= 0.15` -> **`WARN`**; `pct > 0.15` -> **`REJECT_OVERRIDABLE`**. Extended/PreMarket/PostMarket: `pct > 0` -> **`WARN`** (sparse pre/post-market bars are normal). | **`WARN` / `REJECT_OVERRIDABLE`** | Distinguishes session-level gaps from sparse intraday liquidity. |
| `DROPPED_MALFORMED_ROWS` (`series.dropped_rows`) | `dropped == 0` -> OK; `(1 <= dropped <= 2 and ratio < 0.005)` -> **`WARN`**; `(3 <= dropped <= 5 and ratio < 0.02)` OR `(0.005 <= ratio < 0.02 and dropped <= 5)` -> **`REJECT_OVERRIDABLE`**; `(dropped > 5)` OR `(ratio >= 0.02)` -> **`REJECT_HARD`** | **`WARN` / `REJECT_OVERRIDABLE` / `REJECT_HARD`** | Exhaustive across `0`, `1..2`, `3..5`, `>5` and equality boundaries (`0.005`, `0.02`). |
| `UNKNOWN_OR_PROVISIONAL_LAST_BAR` (`series.last_bar_complete`) | `True` -> OK (finalized). `False` -> dropped when `drop_incomplete_last_bar=True`, else **`WARN: PROVISIONAL_FINAL_BAR`** (excluded from finalized snapshot). `None` -> compare against `market_calendar.bar_close_utc + delay + 5s`: if still open -> treat as provisional (`drop` if toggle on, else **`WARN`**); if closed -> finalize with **`WARN: LAST_BAR_COMPLETENESS_INFERRED`**. | **`WARN`** | Closes the upstream gap where `drop_incomplete_last_bar=True` leaves `last_bar_complete=None` untouched (`tradingview-rs/crates/tradingview/src/historical/client.rs#L290-L291`). |
| `UNRECOVERABLE_PRE_REVISION_HISTORY` | Corporate-action refresh truncated by server cap (`50k -> 15k`) and caller requested bars older than replacement start | **`REJECT_HARD`** | Prevents silently mixing pre- and post-dividend prices. |

### 9.3 Time Handling, Exact Session Windows & Defensible Annualization `[PROPOSED]`

- **Internal Representation:** Every DataFrame uses `DatetimeIndex(tz="UTC")`. Date-only `end_date="YYYY-MM-DD"` expands inclusively to `YYYY-MM-DD 23:59:59` in `instrument.exchange_timezone` converted to UTC (so intraday bars for the final trading day are never dropped).
- **Exact Session Bar Annualization Table (Verified `7` `1h` bars for US regular session in `tradingview-rs/docs/history-depth.md#L99-L100`):**

| Interval | US Equities Regular (`XNYS`/`XNAS`, 252 sessions/yr) | US Equities Extended (`04:00–20:00 ET`, 16h, 252 sessions/yr) | 24/7 Crypto (`CRYPTO_24_7`, 365 days/yr) | Partial-Bar & Session Notes |
| :--- | :---: | :---: | :---: | :--- |
| **`1m`** | `390 × 252 = 98,280` | `960 × 252 = 241,920` | `1,440 × 365 = 525,600` | Early close (`13:00 ET`) = `210` bars; CAGR uses elapsed calendar years. |
| **`5m`** | `78 × 252 = 19,656` | `192 × 252 = 48,384` | `288 × 365 = 105,120` | Early close = `42` bars. |
| **`15m`** | `26 × 252 = 6,552` | `64 × 252 = 16,128` | `96 × 365 = 35,040` | Early close = `14` bars. |
| **`1h`** | **`7 × 252 = 1,764`** *(exact, NOT `6.5`)* | `16 × 252 = 4,032` | `24 × 365 = 8,760` | Bar 7 is 30 min (`15:30–16:00 ET`); early close = `4` bars; disclosed in `annualization_basis`. |
| **`4h`** | **`2 × 252 = 504`** *(exact, NOT `1.625`)* | `4 × 252 = 1,008` | `6 × 365 = 2,190` | Bar 2 is 2.5h; early close = `1` bar. |
| **`1D`** | `252.0` | `252.0` | `365.0` | Exact parity with legacy `252.0` for US equities. |
| **`1W`** | `52.0` | `52.0` | `52.0` | Aligned to exchange week boundary. |

- **All 11 Audited Quantitative Calculations:** Sharpe (`sqrt(A)`), Annualized Return (elapsed calendar years `(end_utc - start_utc) / (365.25 * 86400)` for contiguous series; `A / N` for non-contiguous regime slices), Annualized Vol (`sigma * sqrt(A)`), Benchmark Metrics (`engine.py:L2127` uses identical `A`), Covariance/Correlation & Portfolio Rebalancing (mixed-calendar sleeves default to `daily_resample` end-of-UTC-day NAV sampling with explicit `365.0` / `252.0` basis; `union` zero-return fill on closed-market days disclosed; `exact_timestamp_intersection` rejects `< 5` shared timestamps), Regime Classification (`regimes.py` uses `A` and labels bar/day units), Holding Duration (`holding_bars`, `holding_hours`, `holding_days`), WFA (`walk_forward.py` uses `A` & bar purge `>= horizon`), Monte Carlo (`bar_block_bootstrap` + `daily_block_bootstrap` alias), and Friction Stress (`stress.py` uses `A` & `execution_mode`).

### 9.4 ML Leakage Guarantees, Partition-Specific Invariance & Split Policy Versioning `[PROPOSED]`

**Split Policy Versioning (Preserving Immutable Legacy Regression Tests Without Weakening Assertions):**
- **`split_policy = "purged_v2"` (Mandatory default for ALL new runs):** Enforces horizon-derived purging across **every** adjacent partition boundary (`Train -> Val`, `Val -> Tune`, `Tune -> Test`, `Train -> Test`, WF-CV folds, WFA folds, CV inner HPO splits). For bar-native horizon `H`, drops `>= H` rows (`3 × 5 = 15` rows excluded on a 4-way HPO split at `H=5`); for time/session-based horizons, purges every row $i$ whose **actual label target timestamp** `target_ref_ts(i) >= first_eval_bar_ts`!
- **`split_policy = "legacy_v1"` (Explicit opt-in ONLY for legacy regression reproduction):** Preserves original unpurged 80/20 (`960/240`), 65/15/20 (`780/180/240`), and single-boundary 4-way HPO (`+5` excluded, matching `[test_v2_features.py:L81](../../tests/test_v2_features.py#L81)`) on `LEGACY:SPY_5Y`. Never silently enabled on new research runs.
- **ML Parameter Sweeps (`sweep.py`):** Defaults to `sweep_eval_split="val_tune"` (sweeping thresholds/smoothing on separated `Val`/`Tune` rather than sealed `Test`), emitting a prominent `"In-Test Selection Bias Warning"` if a user explicitly selects `test`.
- **Sequence Model Contiguity Across Purge Gaps:** Replace every `np.vstack([X_tr, X_val])` (`[engine.py:L1468,L1553,L1575](../../Trading%20Strategies%20Backtesting%20System/engine.py#L1468)`, `[hpo.py:L114-L121](../../Market_Regime_Prediction/hpo.py#L114-L121)`, `[ensemble_models.py:L476](../../Market_Regime_Prediction/ensemble_models.py#L476)`) with `_prior_scaled_context` — using the true immediately preceding `seq_len - 1` **feature** bars (scaled with `Train`-only stats, zero target usage).

**Correct Partition-Specific Perturbation Invariance Rules (Verified against `torch_models.py:L276`, `hpo.py:L161-L179`, `ensemble_models.py:L499`):**

| Perturbed Partition | MUST Remain Bit-Identical | May Legitimately Change |
| :--- | :--- | :--- |
| **Validation (`Val`)** | `Train` features, `Train` labels, fitted preprocessing stats (`mean`, `std`, winsorization clip bounds, macro surprise scales, train medians) | Early-stopping epoch, validation-AUC ensemble weights, selected model checkpoint weights |
| **Tune (`Tune`)** | `Train` features, `Train` labels, fitted preprocessing stats, `Val` early stopping of identical fixed-param trials | HPO-selected hyperparameters and winning model checkpoint |
| **Sealed Test (`Test`)** | `Train` features/labels, ALL preprocessing stats, `Val` early stopping, `Tune` HPO selection, AND final trained model weights | `Test` predictions and `Test` evaluation metrics only |

### 9.5 Explicit Interval, Lookback Mode & Horizon Semantics `[PROPOSED]`

**Defaults across ALL 7 intervals (`1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`):**
- Default `lookback_mode = "bar_native"` across all 7 intervals (so `1m`/`5m` never blow past TradingView's ~10k–16.5k bar cap trying to build a 19,500-bar 50-day SMA, `1D` matches legacy 100%, and `1W` uses weekly bar counts clearly labeled `"5 bars (5W)"`).
- Users may explicitly switch `lookback_mode` to:
  1. **`bar_native`:** Exact bar counts (`1, 5, 10, 14, 20, 50` bars; horizon `H` bars; purge `>= H` bars). UI/API explicitly displays both bar count and approximate duration (e.g., `"50 bars (~7.1 US sessions)"` on `1h`).
  2. **`trading_day_scaled` (Exact Trading-Session Windows — NOT Fixed 35-Bar Approximations!):** Uses `exchange_date` session indexing from `market_calendar.py` so a 5-trading-day lookback or 5-trading-day prediction target spans **5 exact exchange trading sessions** even across early-close half-days (`4` hourly bars) or trading halts! Warmup requires `>= 50` distinct exchange sessions; purging compares exact `target_ref_ts(i) < first_eval_bar_ts`. *(If a user requests a fixed nominal bar multiplier, it is explicitly labeled `"nominal_bars_per_session"` and never called exact trading days!)*
  3. **`calendar_time_scaled`:** Exact UTC time-duration rolling windows (`24h`, `120h`, `240h`, `480h`, `1200h` via `Series.rolling(pd.Timedelta(...))`, ideal for 24/7 crypto and overnight sessions) with timestamp-based horizon targets (`Close[t + duration]`) and timestamp-based purging (`target_ref_ts(i) < first_eval_bar_ts`).

### 9.6 Complete Feature Dictionary (Restoring Exact 4F / 14F / 18F / 24F Schemas) & Period Reconstruction `[PROPOSED]`

**Fiscal Period Reconstruction Without Value-Collapsing (Fixing `Q2 == Q3` Corruption):**
- **NEVER collapse consecutive equal numeric values** (two consecutive quarters can legitimately both equal `110`, e.g., `Q2 2025 = 110, Q3 2025 = 110`).
- **Phase 0 live probe** determines whether `get_fundamental(..., n_bars=2000)` returns **sparse** points (one `FundamentalPoint(timestamp, value, index)` per distinct fiscal quarter) or **dense** daily step rows:
  - **Branch A (Sparse points):** Each `(point.timestamp, point.index)` directly identifies a distinct fiscal period even when adjacent values are equal. `fund_rev_yoy` matches fiscal quarter `t` against the prior-year quarter in `[t - 395d, t - 335d]` (accommodating 52/53-week non-calendar fiscal years like Apple/retailers).
  - **Branch B (Dense daily step rows):** Reconstruct fiscal boundaries across the synchronized 7-metric multi-study set (`total_revenue_fq`, `free_cash_flow_fq`, `total_equity_fq`, `total_debt_fq`, `net_margin_fq`, `return_on_equity_fq`, `earnings_per_share_diluted_ttm`) using joint timestamp transitions validated against `70..115` day fiscal-quarter cadence. If any metric has a flat span `> 120` days with no corroborated multi-metric period transition, mark `fund_rev_yoy` as **`degraded_period_identity_unverified` (`NaN`)** — NEVER manufacture fake quarters!
- **Phase 0 Probe 3 Live Outcome (`VERIFIED — LIVE`, `44/56` succeeded):** ALL 44 successful series across `NASDAQ:AAPL` & `NYSE:JPM` returned **Branch A (sparse quarterly points, `median_spacing_days = 91.0d`)** — capped anonymously at **`8` quarters (`2024-12-31..2026-09-30`)** for BOTH `n_bars=2000` and `n_bars=5000` (`index` shifted +3,000, zero value mismatches!). `return_on_equity`, `total_debt`, and `total_equity` are **unsupported on `TTM`** (`TradingViewError: not found in registry`); query them strictly with `FQ`. `net_margin` and `return_on_equity` are **percentages (`0–100`)**, confirming `/ 100.0` normalization. Statement currency is NOT exposed in the Python model. Therefore, 5-year ML training spans exceed anonymous fundamental history — Phase 4 & Phase 7 MUST apply train-median imputation / degraded fallback + explicit coverage disclosures when `< 5` quarters or missing early history!
- **Phase 0 Probe 4 Live Outcome (`VERIFIED — LIVE` — CRITICAL):** Single `get_economic_calendar` calls silently truncate around **`681–702` events (~3.5 months)**! Phase 4 `macro_features.py` **MUST** fetch in **`<= 60`-day (or monthly) chunks** and deduplicate by `event.id` to obtain complete 1Y/5Y history without silent gaps.
- **Core vs. Auxiliary Dimensions & Non-Equity Fallback:**
  - Exact core model input dimensions preserved: **`basic` = 4**, **`extended` = 14**, **`macro` = 18**, **`full_quant` = 24**.
  - Diagnostic flags (`equity_nonpositive`, `fund_currency_mismatch`, `macro_missing_surprise`, `period_degraded`) live in diagnostics metadata by default (keeping core dimensions exact); optional `include_missing_flags=True` appends auxiliary indicators when requested.
  - **Restored default non-equity fallback (`non_equity_fallback="macro"`):** When `full_quant` is requested on ETFs (`AMEX:SPY`), crypto, indices, or equities with `< 5` verifiable quarters, automatically fall back to `macro` (18F) and record `effective_feature_set="macro"` + `feature_fallback_reason` (persisted identically in paper-trading model manifests!). Optional `non_equity_fallback="fixed_width_imputed"` available if uniform 24F width is explicitly desired.

**Complete 24-Feature Dictionary (Corrected in Phase 0 Amendment to Match Exact Existing `preprocessing_pipeline.py` 4F/14F Ordering & Edge Cases):**

- **Existing `basic` (4F) exact order:** `['ret_5d', 'vol_20d', 'rsi_14', 'sma50_ratio']`
- **Existing `extended` (14F) exact order:** `['candle_body', 'intraday_range', 'volume_ratio', 'ret_1d', 'ret_5d', 'ret_10d', 'vol_10d', 'vol_20d', 'sma20_ratio', 'sma50_ratio', 'rsi_14', 'macd_norm', 'macd_hist_norm', 'vol_regime']`
- **Existing `extended` edge-case behavior preserved verbatim (`VERIFIED — OFFLINE RUNTIME`):** flat-price `rsi_14 = 0.0`, flat-price `vol_regime = 0.0`, all-zero `volume_ratio = 0.0`. Any future change (e.g., `50.0` / `1.0`) must be separately versioned and compared against Baseline A.
- **Confirmed default:** `include_missing_flags=False` (missingness diagnostics remain in metadata outside the core 18F / 24F model matrices).

| # (in `extended`/`macro`/`full_quant`) | Tier | Exact Feature Name | Formula | Required Inputs | Upstream Source & Verified Lowercase ID | Units | Lookback | Availability Timestamp | Missing-Value Behavior (Legacy Preserved) | Train-Only Transforms | PIT Limitations |
| :-: | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | `extended` (14F) | `candle_body` | `(Close - Open) / Open` | `Open, Close` | `get_historical` OHLCV | Ratio | `1` bar | Bar `t` close | Existing pipeline behavior | Z-score (`Train`) | None |
| 2 | `extended` | `intraday_range` | `(High - Low) / Close` | `High, Low, Close` | `get_historical` OHLCV | Ratio | `1` bar | Bar `t` close | Existing pipeline behavior | Z-score (`Train`) | None |
| 3 | `extended` | `volume_ratio` | `Volume / (SMA(Volume, w20) + 1e-10)` | `Volume` (un-ffilled) | `get_historical` OHLCV | Ratio | `w20` | Bar `t` close | **`0.0` on all-zero volume** (`preprocessing_pipeline.py:L90`) | Z-score (`Train`) | Zero-vol bars preserved |
| 4 | `extended` | `ret_1d` | `(Close[t] - Close[t-w1]) / Close[t-w1]` | `Close` | `get_historical` OHLCV | Ratio | `w1` | Bar `t` close | Warmup drop | Z-score (`Train`) | None |
| 5 | `basic` (1/4) / `extended` | `ret_5d` | `(Close[t] - Close[t-w5]) / Close[t-w5]` | `Close` | `get_historical` OHLCV | Ratio | `w5` (`5` bars / `5` sess / `120h`) | Bar `t` close | Warmup drop | Z-score (`Train` only) | None (price-only) |
| 6 | `extended` | `ret_10d` | `(Close[t] - Close[t-w10]) / Close[t-w10]` | `Close` | `get_historical` OHLCV | Ratio | `w10` | Bar `t` close | Warmup drop | Z-score (`Train`) | None |
| 7 | `extended` | `vol_10d` | `std(ret_1, w10, ddof=1)` | `Close` | `get_historical` OHLCV | Ratio | `w10` | Bar `t` close | `0.0` on flat | Z-score (`Train`) | None |
| 8 | `basic` (2/4) / `extended` | `vol_20d` | `std(ret_1, w20, ddof=1)` | `Close` | `get_historical` OHLCV | Ratio | `w20` | Bar `t` close | Warmup drop; `0.0` on flat | Z-score (`Train`) | None |
| 9 | `extended` | `sma20_ratio` | `Close[t] / SMA(Close, w20)` | `Close` | `get_historical` OHLCV | Ratio | `w20` | Bar `t` close | Warmup drop | Z-score (`Train`) | None |
| 10 | `basic` (4/4) / `extended` | `sma50_ratio` | `Close[t] / SMA(Close, w50)` | `Close` | `get_historical` OHLCV | Ratio | `w50` | Bar `t` close | Warmup drop | Z-score (`Train`) | None |
| 11 | `basic` (3/4) / `extended` | `rsi_14` | `100 - 100 / (1 + SMA(gain, w14) / (SMA(loss, w14) + 1e-10))` | `Close` | `get_historical` OHLCV | `[0, 100]` | `w14` | Bar `t` close | **`0.0` on flat price** (`preprocessing_pipeline.py:L78-L79`) | Z-score (`Train`) | None |
| 12 | `extended` | `macd_norm` | `(EMA_12 - EMA_26) / Close` | `Close` | `get_historical` OHLCV | Ratio | `26` | Bar `t` close | Warmup drop | Z-score (`Train`) | None |
| 13 | `extended` | `macd_hist_norm` | `(MACD - EMA_9(MACD)) / Close` | `Close` | `get_historical` OHLCV | Ratio | `34` | Bar `t` close | Warmup drop | Z-score (`Train`) | None |
| 14 | `extended` | `vol_regime` | `vol_10d / (vol_20d + 1e-10)` | `vol_10d, vol_20d` | Derived OHLCV | Ratio | `w20` | Bar `t` close | **`0.0` on flat volatility** (`preprocessing_pipeline.py:L114`) | Z-score (`Train`) | None |
| 15 | `macro` (18F) | `macro_high_impact_today` | Count (or capped binary/count) of US `EconomicImportance.High` events scheduled on `exchange_date(t)` | `date, importance, country` | `get_economic_calendar(countries=["US"], min_importance=Medium)` | Count (`>=0`) | Same exchange date | Scheduled calendar date (pre-open) | `0.0` if no events | Z-score (`Train`) | Uses TradingView historical schedule (may reflect rescheduled dates — disclosed) |
| 16 | `macro` | `macro_days_to_next_high` | `min(calendar_days_until_next_high_event, 30) / 30.0` | `date, importance` | `get_economic_calendar` | `[0, 1]` | Forward 30d calendar | Scheduled calendar date | `1.0` if none in 30d | Z-score (`Train`) | Retrospective calendar schedule approximation explicitly disclosed |
| 17 | `macro` | `macro_days_since_high` | `min(calendar_days_since_last_high_event, 30) / 30.0` strictly for `event_ts < decision_cutoff_ts(t)` | `date, importance` | `get_economic_calendar` | `[0, 1]` | Backward 30d | `event_ts < decision_cutoff_ts(t)` | `1.0` if none in 30d | Z-score (`Train`) | Strict release-time cutoff (`16:00 ET` daily / `bar_close - 60s` intraday) |
| 18 | `macro` | `macro_surprise_ewm` | Half-life `5`-session EWM of standardized surprises `clip((actual - forecast) / sigma_train(country, indicator), -5, 5)` averaged across simultaneous events strictly with `event_ts < decision_cutoff_ts(t)` | `actual, forecast, country, indicator, date` | `get_economic_calendar` | Dimensionless Z-score | EWM `hl=5` sessions | `event_ts < decision_cutoff_ts(t)` | Events missing `actual`/`forecast` excluded (`0.0` neutral prior) | Per-`(country, indicator)` `sigma_train` fitted on `Train` ONLY + Z-score | TradingView exposes latest revised `actual` without first-release vintages (disclosed) |
| 19 | `full_quant` (24F) | `fund_rev_yoy` | `(rev_q(t) - rev_q(t_prev_yr)) / max(|rev_q(t_prev_yr)|, 1e-6)` where `t_prev_yr` in `[t-395d, t-335d]` | `total_revenue` (`FQ`) | `get_fundamental(sym, exch, "total_revenue", FinancialPeriod.FiscalQuarter)` | Ratio | `4` fiscal quarters (`>=5` distinct periods) | `point_ts + lag_days` (`merge_asof backward, allow_exact=False`) | Train median if `<5` quarters or unverified period identity | Train-only `[p1, p99]` winsorize + Z-score | No SEC filing timestamps or restatement vintages (disclosed) |
| 20 | `full_quant` | `fund_earnings_yield` | `eps_diluted_ttm / Close_splits_only[t]` | `earnings_per_share_diluted` (`TTM`) + `Close` (`MarketAdjustment.Splits`) | `get_fundamental(sym, exch, "earnings_per_share_diluted", FinancialPeriod.TrailingTwelveMonths)` | Ratio (`1/PE`) | `TTM` | `point_ts + lag_days` | Mask `NaN` -> train median if statement currency != trading currency | Train-only `[p1, p99]` winsorize + Z-score | Uses split-only Close for denominator consistency; restatement caveat disclosed |
| 21 | `full_quant` | `fund_net_margin` | `net_margin_fq / 100.0` (normalized if `%` verified in Phase 0) | `net_margin` (`FQ`) | `get_fundamental(sym, exch, "net_margin", FinancialPeriod.FiscalQuarter)` | Ratio | Latest `FQ` | `point_ts + lag_days` | Train median if missing | Train-only `[p1, p99]` winsorize + Z-score | Restatement caveat disclosed |
| 22 | `full_quant` | `fund_roe` | `return_on_equity_fq / 100.0` (masked if `total_equity_fq <= 0`) | `return_on_equity` (`FQ`), `total_equity` (`FQ`) | `get_fundamental(sym, exch, "return_on_equity", FinancialPeriod.FiscalQuarter)` | Ratio | Latest `FQ` | `point_ts + lag_days` | Masked `NaN` -> train median on `equity <= 0` (+ diagnostic flag) | Train-only `[p1, p99]` winsorize + Z-score | Negative-equity sign inversion prevented; restatement caveat disclosed |
| 23 | `full_quant` | `fund_debt_to_equity` | `total_debt_fq / total_equity_fq` (masked if `total_equity_fq <= 0`) | `total_debt` (`FQ`), `total_equity` (`FQ`) | `get_fundamental(sym, exch, "total_debt" & "total_equity", FinancialPeriod.FiscalQuarter)` | Ratio | Latest `FQ` | `point_ts + lag_days` | Masked `NaN` -> train median on `equity <= 0` (+ diagnostic flag) | Train-only `[p1, p99]` winsorize + Z-score | Negative/zero equity guarded; restatement caveat disclosed |
| 24 | `full_quant` | `fund_fcf_margin` | `free_cash_flow_fq / max(|total_revenue_fq|, 1e-6)` | `free_cash_flow` (`FQ`), `total_revenue` (`FQ`) | `get_fundamental(sym, exch, "free_cash_flow" & "total_revenue", FinancialPeriod.FiscalQuarter)` | Ratio | Latest `FQ` | `point_ts + lag_days` | Train median if `|rev| < 1e-6` or missing | Train-only `[p1, p99]` winsorize + Z-score | Currency-invariant dimensionless ratio; restatement caveat disclosed |

- **Target-Free Inference (`Pipeline.prepare_inference_features`):** Executes the exact same ordered causal feature pipeline without calling `generate_target()`, applies the frozen persisted scaler/winsorizer/macro-scale artifact from `manifest.json`, keeps bar `T` intact (zero tail drop), and guarantees identical feature dimensions (`4`/`14`/`18`/`24`) between training and live paper trading!

---

## 10. Live Streaming and Paper-Trading State Machines

### 10.1 Live Stream Connection, Channel-Drain & Bar Finalization State Machine `[PROPOSED]`

```mermaid
stateDiagram-v2
    [*] --> DISCONNECTED
    DISCONNECTED --> CONNECTING : "start_stream(canonical, interval, session_type)"
    CONNECTING --> POLL_STREAMING : "Extended/PreMarket/PostMarket -> calendar-aligned get_historical poll"
    CONNECTING --> BOOTSTRAPPING : "Regular/Crypto -> pre-fetch cutoff_ts + subscribe_bars([sym], cb=on_cb) + start drain_task"
    CONNECTING --> BACKOFF_WAIT : "ConnectionError / TimeoutError"

    BOOTSTRAPPING --> STREAMING : "first candle_ts > bootstrap_cutoff_ts"
    BOOTSTRAPPING --> RECONNECTING : "stream EOF / bootstrap timeout"

    STREAMING --> STREAMING : "forming update (ts == current_ts) -> coalesce in bounded queue"
    STREAMING --> BAR_FINALIZED : "next_bar_ts > current_ts OR (calendar_close_timer + get_historical verified complete)"
    BAR_FINALIZED --> STREAMING : "emit finalized BarEvent + advance high_water_ts"
    STREAMING --> VERIFY_RETRY : "calendar_close_timer fired but last_bar_complete is None"
    VERIFY_RETRY --> BAR_FINALIZED : "retry verified complete or next_bar_ts arrived"
    VERIFY_RETRY --> STREAMING : "max retries reached -> log UNCONFIRMED_BAR_SKIPPED (never blind-execute!)"

    STREAMING --> STALE_WATCHDOG : "no heartbeat during open market > stale_threshold"
    STALE_WATCHDOG --> RECONNECTING : "await sub.stop() + cancel drain_task"
    STREAMING --> RECONNECTING : "upstream EOF"

    RECONNECTING --> BACKOFF_WAIT : "exponential backoff + jitter"
    BACKOFF_WAIT --> CONNECTING : "retry timer elapsed"
    CONNECTING --> BACKFILLING : "reconnected (buffer incoming callbacks in reconcile_buffer)"
    BACKFILLING --> STREAMING : "get_historical backfill committed + reconcile_buffer replayed in order"

    STREAMING --> GRACE_IDLE : "subscriber_count == 0 (start 15s grace timer)"
    GRACE_IDLE --> STREAMING : "new subscriber attaches within 15s"
    GRACE_IDLE --> STOPPED : "15s elapsed -> await sub.stop() + cancel drain_task"
    POLL_STREAMING --> STOPPED : "unsubscribe / shutdown"
    STOPPED --> [*]
```

**Six Concrete Guarantees Built Into `live_manager.py`:**
1. **Zero Callback Registration Race & Zero 1,024-Slot Channel Leak:** Always pass `callback=on_candle_cb` directly into `await client.subscribe_bars([canonical], interval=tv_interval, callback=on_candle_cb, server=...)` (`tradingview-rs/crates/tradingview-py/src/client.rs#L560-L578`) AND immediately spawn a companion discard-only drain task (`async for _ in sub: pass`) so Rust's `mpsc::channel(1024)` never blocks `tokio::spawn(tx.send(candle).await)` (`tradingview-rs/crates/tradingview-py/src/streaming.rs#L104-L108`). The callback is the **sole authoritative event path** (zero double processing!), pushing into a bounded `asyncio.Queue(maxsize=512)` that coalesces forming updates while preserving timestamp transitions.
2. **Honest Ordering & Quote Double-Dispatch Deduplication:** Never claim guaranteed ordering solely from `call_soon_threadsafe`; enforce monotonic `timestamp` checks, deduplication, and late-correction classification in Python. For `subscribe_quotes`, deduplicate identical `(symbol, timestamp, price, bid, ask, volume)` ticks produced by upstream's verified double-dispatch bug (`tradingview-rs/crates/tradingview/src/live/websocket.rs#L1745-L1748` + `tradingview-rs/crates/tradingview-py/src/streaming.rs#L65-L67`) and discard `price <= 0` / non-finite ticks.
3. **Bootstrap Identification Without Assuming 100 Bars:** Before subscribing, fetch `bootstrap_cutoff_ts = last_finalized_bar_ts` via `get_historical(symbol, exchange, interval, n_bars=5, drop_incomplete_last_bar=True)` (maxed with `session.last_processed_bar_ts` on resume). Any incoming candle with `ts <= bootstrap_cutoff_ts` is tagged `bootstrap` regardless of whether TradingView sent `12`, `100`, or `140` snapshot bars.
4. **Non-Timeout-Only 3-Tier Closed-Bar Confirmation:** (Tier 1) Next-bar arrival `bar_ts_new > current_ts` immediately finalizes `current_ts`. (Tier 2) At `market_calendar.bar_close_utc + delay + 15s` (for session closes/early closes/illiquid bars), trigger Tier 3 verification via `get_historical(symbol, exchange, interval, n_bars=5, drop_incomplete_last_bar=True)`. If verification returns `last_bar_complete is None`, retry with bounded backoff (`5s, 15s, 30s`); if still unconfirmed, log `UNCONFIRMED_BAR_SKIPPED` and wait — **a hard wall-clock timeout alone NEVER authorizes execution on an unconfirmed candle!**
5. **Real Operational Path for Extended / PreMarket / PostMarket & Corporate Actions During Live Sessions:**
   - `Regular` equities (`Splits`) and `Unadjusted` crypto use native `subscribe_bars`.
   - `Dividends`-warmed `Regular` sessions run a session-rollover overlap check (`get_historical(..., n_bars=5, adjustment=Dividends)`) at each new `exchange_date`; if a **split** occurred overnight, reconcile open position **atomically inside `BEGIN IMMEDIATE`** (`position_qty *= split_ratio`, `avg_entry_price /= split_ratio`, logging `SPLIT_RECONCILED`); if a **cash dividend** occurred, credit cash dividend to ledger (`DIVIDEND_CREDIT`) **without double-counting** against the refreshed back-adjusted rolling indicator ring (`CORPORATE_ACTION_RECONCILED` — stationary ratio features remain valid without retraining!).
   - `Extended` / `PreMarket` / `PostMarket` sessions use a calendar-aligned `get_historical(..., session_type=..., adjustment=..., drop_incomplete_last_bar=True)` polling transport (`live_transport="poll_historical"`) scheduled at each bar boundary — delivering genuinely working extended-hours paper trading on unpatched `5794fe4a` (while documenting the ~15-LOC upstream `subscribe_bars` patch in Matrix A for future native WS extended-hours streaming).
- **Defensive Callback Wrapping (`_trampoline.py:L20`):** Always wrap `on_candle_cb` and `on_quote_cb` in top-level `try/except Exception` logging safely inside Python — Phase 0 Probe 5B discovered `tradingview/_trampoline.py:L20` invokes `sys.unraisablehook(exc)` with a raw exception (`TypeError`), breaking unhandled callback error reporting!
- **6. Clean Reconnect, Buffered Reconciliation & 15-Second Grace Teardown:** Incoming callbacks during `BACKFILLING` buffer into bounded `reconcile_buffer = deque(maxlen=256)` and replay strictly for `ts > backfill_high_water_ts`. Teardown always executes `await sub.stop()` (`tradingview-rs/crates/tradingview-py/src/models/candle.rs#L158`) followed by cancelling/awaiting the companion drain task (`2s` timeout), honoring the **15-second idle grace period** on ref-count 0 so React StrictMode double-mounts and tab switches never flap upstream sockets!

### 10.2 Transactionally Consistent Paper-Trading State Machine `[PROPOSED]`

```mermaid
stateDiagram-v2
    [*] --> INITIALIZING : "POST /api/paper/sessions"
    INITIALIZING --> WARMING_UP : "SQLite row created"
    INITIALIZING --> FAILED : "invalid config / symbol error"

    WARMING_UP --> TRAINING_AND_PERSISTING : "historical warmup + CoverageReport OK"
    WARMING_UP --> FAILED : "insufficient warmup history"

    TRAINING_AND_PERSISTING --> RUNNING : "atomic immutable artifact dir published -> single SQLite txn sets RUNNING + initial mutable_state_json"
    TRAINING_AND_PERSISTING --> FAILED : "training / artifact write error (cleanup .tmp)"

    RUNNING --> RUNNING : "finalized BarEvent -> target-free inference -> single SQLite BEGIN IMMEDIATE txn (cash + pos + fill + equity + mutable_state_json)"
    RUNNING --> PAUSED : "POST /pause"
    PAUSED --> RUNNING : "POST /resume (backfills indicators into mutable_state_json; zero retroactive fills)"

    RUNNING --> RECOVERING : "server restart detected on lifespan boot"
    RECOVERING --> PAUSED : "artifact SHA-256 verified + missed bars reconciled (safe default)"
    RECOVERING --> RUNNING : "if auto_resume=1 after verification + reconciliation"
    RECOVERING --> FAILED : "missing/corrupt artifact checksum or corrupt mutable_state_json"

    RUNNING --> FLATTENING : "POST /flatten or /flatten-and-stop"
    PAUSED --> FLATTENING : "POST /flatten or /flatten-and-stop"
    FLATTENING --> PAUSED : "POST /flatten succeeded (atomic SQLite txn)"
    FLATTENING --> STOPPED : "POST /flatten-and-stop succeeded (atomic SQLite txn)"

    RUNNING --> STOPPED : "POST /stop"
    PAUSED --> STOPPED : "POST /stop"
    STOPPED --> [*] : "DELETE /api/paper/sessions/{id} (cascades DB + removes artifact dir)"
    FAILED --> [*] : "DELETE /api/paper/sessions/{id}"
```

**Exhaustive Crash-Boundary Reconciliation Guarantees (Zero Split-Brain Between SQLite & Disk):**
- **Immutable vs. Mutable Split:** Model weights & training scaler live in write-once `data/paper_models/<session_id>/` (atomically published from `.tmp/` via `fsync` + `os.replace` BEFORE `status` transitions to `RUNNING`). ALL mutable state (rolling bar ring, indicator/RSI/MA/hysteresis state, `prob_smooth_window`, `last_processed_bar_ts`, `last_signal`, `pending_flatten`, pending decision, schema versions) lives inside `paper_sessions.mutable_state_json`, committed in the **exact same SQLite `BEGIN IMMEDIATE` transaction** as `cash`, `position_qty`, `avg_entry_price`, `realized_pnl`, `total_fees`, `paper_orders_fills` (`UNIQUE(session_id, bar_ts, side)`), and `paper_equity_points`!
- **All 10 Failure Boundaries:**
  1. *Crash before external artifact publication:* Session remains in `TRAINING_AND_PERSISTING`; boot deletes `.tmp/` and marks `FAILED`.
  2. *Missing artifact file or invalid SHA-256 on startup:* Transition to `FAILED` (`ARTIFACT_CHECKSUM_MISMATCH`); never retrain or trade silently.
  3. *Corrupt `mutable_state_json`:* Transition to `FAILED` (`CORRUPT_MUTABLE_STATE`); preserve financial ledger read-only.
  4. *SQLite commit failure mid-bar:* Entire transaction rolls back atomically; in-memory session reloads directly from SQLite (zero drift).
  5. *Crash immediately before commit:* Neither financial state nor `mutable_state_json` advanced; startup reconciles the bar into indicators cleanly without firing stale "live" fills.
  6. *Crash immediately after commit:* Financial state, fill row, equity point, and `mutable_state_json` all committed atomically; `bar_ts <= last_processed_bar_ts` + `UNIQUE(session_id, bar_ts, side)` prevent duplicate execution.
  7. *Concurrent recovery attempts:* Serialized by process-wide `_recovery_lock` + single-worker `live_owner.lock`.
  8. *Previously `PAUSED` session on restart:* Remains `PAUSED` untouched.
  9. *Crash during `pending_flatten == 1`:* Boot transitions to `PAUSED` with `PENDING_FLATTEN_INTERRUPTED` audit event so user explicitly confirms flatten on a fresh live quote (never blind-flattening on stale startup prices).
  10. *Late bar correction after commit:* Never re-executes fills; updates bar OHLCV inside `mutable_state_json` rolling ring and logs `LATE_BAR_CORRECTION`.

### 10.3 Complete Execution-Mode Propagation & Comparability Contract `[PROPOSED]`

| Execution Mode | Signal & Decision Timestamp | Fill Price & Earliest Executable Timestamp | Exact Cost / Spread / Sizing Formulas | Consumers Propagating Mode |
| :--- | :--- | :--- | :--- | :--- |
| **`same_bar_close_legacy`** *(historical default)* | Bar $t$ close | `Close[t]` (same bar close) | `comm = commission_pct / 100.0`, `slip = slippage_bps / 10_000.0`; BUY `Close[t] * (1 + slip)`, SELL `Close[t] * (1 - slip)`, fee `notional * comm` | Backtest, Sweep, WFA, Stress (`stress.py`), Portfolio, Regimes, Monte Carlo, Saved Runs |
| **`next_bar_open`** *(causal historical mode)* | Bar $t$ close | `Open[t+1]` (captures overnight/weekend gaps; signal on final bar $T$ stays `pending_unfilled_final_signal` — never filled at `Close[T]`) | BUY `Open[t+1] * (1 + half_spread + slip)`, SELL `Open[t+1] * (1 - half_spread - slip)` where `half_spread = fallback_half_spread_bps / 10_000.0` | **All 9 consumers** — including updated `StressMonteCarloPanel.tsx` & `FrictionStressRequest` sending `{date, timestamp, open, close, signal}` + `execution_mode` + `annualization_factor` + sizing rules! |
| **`confirmed_close_live_quote`** *(paper trading default)* | Bar $t$ finalized close (`decision_ts >= bar_close_utc`) | **Strict post-decision live quote** (`quote_receipt_ts >= decision_ts`, `exchange_is_open`, `receipt_age <= max_quote_age_secs`; **NO pre-decision `feed_delay_allowance` loophole**! For delayed anonymous feeds, `decision_ts` operates on the consistent delayed-feed clock `bar_close_utc + symbol_info.delay`. Because upstream `streaming.rs:L41-L45` replaces absent `lp_time` with `Utc::now()`, ambiguous/unchanged quotes that cannot establish fresh post-decision market activity are skipped via `AMBIGUOUS_QUOTE_TIMESTAMP_SKIP`!): BUY `ask` (if `>0`, else `last * (1 + half_spread)`), SELL `bid` (if `>0`, else `last * (1 - half_spread)`), plus `slippage_bps` & `commission_pct`. | Equities: whole shares (`qty_step=1.0`, `min_order_notional=0`); Crypto: fractional (`qty_step=1e-6`, `min_order_notional=10.0`). Missing/pre-decision/stale/ambiguous quotes -> `STALE_QUOTE_SKIP` / `AMBIGUOUS_QUOTE_TIMESTAMP_SKIP` audit event (never zero-price fill!); next bar reconciles desired `signal` against actual `position_qty`. | `PaperTradingEngine`, `LivePaperView`, SQLite `paper_orders_fills` (records `signal_bar_close`, `quote_price`, `quote_receipt_ts`, `bid`, `ask`, `fill_price`, `quote_age_secs` for full implementation-shortfall audit) |

> **Honest Comparability Statement:** `next_bar_open` backtests and `confirmed_close_live_quote` paper trading are *structurally aligned* (both decide strictly after bar $t$ close and fill afterward), NOT identical: real live paper runs additionally reflect real-time bid-ask spreads, anonymous feed delay, inter-bar latency, partial liquidity, and session-open order queuing.

---

## 11. Database and Cache Migration Strategy

### 11.1 Legacy Dataset Separation & Unknown Pre-Migration Identity `[PROPOSED]`

| Identity | Physical Location | Provenance Tag | Behavior |
| :--- | :--- | :--- | :--- |
| **`LEGACY:SPY_5Y`** | `[Trading Strategies Backtesting System/SPY_5_years](../../Trading%20Strategies%20Backtesting%20System/SPY_5_years)` (`1,254` rows, `2021-09-02..2026-09-01`) | `provider="legacy_csv"`, SHA-256 verified | **Immutable regression fixture.** Never overwritten; used by `TradingNotebook.ipynb` & legacy regression suites. |
| **`LEGACY_CSV:<STEM>`** | Pre-existing `data/*.csv` (including `data/SPY.csv`, `1,325` rows) | `provider="legacy_csv_local"` | Read-only compatibility; NEVER shadows `LEGACY:SPY_5Y` or TradingView `AMEX:SPY`. |
| **`AMEX:SPY`** *(and canonical `EXCHANGE:SYMBOL`)* | `data/snapshots/ohlcv/<sha256>.parquet` via `data/ohlcv/<key>.meta.json` | `provider="tradingview"`, `dataset_version`, `snapshot_sha256` | Primary TradingView dataset; fully immutable per version. |
| **Pre-migration SQLite `runs` rows** | `data/runs.db` rows written before Migration v1 | `provider="legacy_unknown"`, `canonical_symbol=None`, `snapshot_sha256=None` | **Never assumed to be `SPY_5_years` vs `data/SPY.csv`!** Stored metrics & equity curves preserved read-only; re-running prompts explicit dataset selection (`LEGACY:SPY_5Y` vs `AMEX:SPY`). |

### 11.2 WAL-Safe SQLite Backup, Verification, Migration & Rollback `[PROPOSED]`

Because `data/runs.db` operates in `PRAGMA journal_mode=WAL` (`[history.py:L24](../../web/backend/history.py#L24)`), a raw file copy of `runs.db` alone can silently drop committed frames still residing in `runs.db-wal`!

**Mandatory Pre-Migration Backup & Migration Protocol (`RunHistoryStore._run_migrations`):**
1. Acquire exclusive startup lock (`data/locks/db_migration.lock`) so concurrent startup attempts serialize cleanly.
2. Check if pending migrations exist in `schema_migrations`.
3. If pending migrations exist, perform an **atomic SQLite online backup** using Python's `sqlite3.Connection.backup()`:
   ```python
   backup_path = db_path.with_name(f"runs.db.pre_v{target_ver}.{utc_ts}.bak")
   with sqlite3.connect(str(backup_path)) as dst_conn:
       src_conn.backup(dst_conn)  # Atomically includes committed WAL frames!
       integrity = dst_conn.execute("PRAGMA integrity_check").fetchone()[0]
       if integrity != "ok":
           raise RuntimeError(f"SQLite backup integrity check failed: {integrity}")
   ```
4. Execute each migration inside an explicit `BEGIN IMMEDIATE ... COMMIT` transaction (recording version + timestamp in `schema_migrations`), rolling back cleanly on any SQL error.
5. **Verified Restore & Rollback Procedure:** Automated Phase 2 test writes committed frames into a WAL-mode DB without checkpointing, runs the backup + Migration v1, verifies zero lost rows in the backup, simulates a failed migration rollback, and verifies clean restore from `.bak` via `sqlite3.Connection.backup()` back to target DB.

### 11.3 Content-Addressed Immutable Snapshots, Safe GC, Locking & Freshness `[PROPOSED]`

- **Directory Layout (`data/`):**
  ```text
  data/
  ├── snapshots/
  │   ├── ohlcv/<content_sha256>.parquet          # Write-once immutable snapshots (gitignored)
  │   ├── fundamentals/<content_sha256>.parquet   # Write-once immutable snapshots (gitignored)
  │   └── calendar/<content_sha256>.parquet       # Write-once immutable snapshots (gitignored)
  ├── ohlcv/<slug>__<hash16>.meta.json            # Logical-key-verified latest pointer (gitignored)
  ├── fundamentals/<slug>__<hash16>.meta.json     # Logical-key-verified latest pointer (gitignored)
  ├── calendar/econ_<country>_<year>.meta.json    # Latest calendar pointer (gitignored)
  ├── paper_models/<session_id>/                  # Write-once immutable weights + manifest.json (gitignored)
  ├── locks/                                      # <key>.lock, db_migration.lock, live_owner.lock (gitignored)
  ├── symbol_cache.json                           # TTL-cached symbol_search/v3 results (gitignored)
  └── runs.db (+ -wal/-shm, gitignored)
  ```
- **Atomic Snapshot + Pointer Commit Protocol (under per-key `fcntl.flock`):**
  1. Write Parquet to `data/snapshots/<kind>/.tmp.<pid>.<tid>.parquet`, `fsync()`, compute `sha256`.
  2. If `data/snapshots/<kind>/<sha256>.parquet` already exists (content deduplication!), verify its checksum and discard `.tmp`; else `os.replace(tmp, <sha256>.parquet)`.
  3. Write `<pointer>.meta.json.<pid>.tmp` with `logical_key` and `active_snapshot_sha256`, `fsync()`, `os.replace` onto `<pointer>.meta.json`.
  4. On read: verify `meta["logical_key"] == requested_key`, `cache_schema_version == 3`, and `sha256(snapshot_file) == meta["active_snapshot_sha256"]`; quarantine corrupt files to `.corrupt/` and re-fetch cleanly.
- **Safe Storage Growth & Snapshot Garbage Collection:**
  - `tv_cache.prune_unreferenced_snapshots(history_store, keep_latest_per_key=2, max_age_days=90)` queries SQLite `snapshot_refs` + active `.meta.json` pointers and deletes ONLY unreferenced old snapshots — **never** deleting any OHLCV, fundamental, or calendar snapshot pinned by a saved run or paper session!
- **Market-Schedule-Aware Freshness (Daily from Phase 1, Intraday from Phase 3):** `market_calendar.latest_expected_finalized_bar(canonical, interval, session_type, now_utc)` avoids redundant weekend/after-hours network fetches while keeping active intraday caches current.
- **`.gitignore` Exclusions:** Explicitly ignores `data/snapshots/`, `data/ohlcv/`, `data/fundamentals/`, `data/calendar/`, `data/paper_models/`, `data/locks/`, `data/symbol_cache.json`, `data/runs.db*`, `.env` while keeping `data/README.md`, `.env.example`, and `Trading Strategies Backtesting System/SPY_5_years` tracked.

---


## 12. Testing and Acceptance Matrix

### 12.1 Verified Repository Test Inventory & Unified Runner (Zero Double-Counting)

> [!NOTE]
> Because this task is strictly planning and auditing, **existing test suites have NOT been executed in this session**. We explicitly do NOT claim all existing tests are currently green; Phase 0 executes `scripts/run_all_tests.py` to record exact pre-migration pass/fail baselines.

Inspecting `[QuantBacktester/tests/](../../tests)` and `[TEST_INFRA.md](../../TEST_INFRA.md)` / `[TEST_READY.md](../../TEST_READY.md)` confirms three existing offline Python test categories that naive `unittest discover` either double-counts or misses `[VERIFIED]`, alongside two newly added verification categories `[PROPOSED]`:

| Suite Category | Exact Files / Entrypoint | Discovery & Execution Rule (`scripts/run_all_tests.py`) | Notes |
| :--- | :--- | :--- | :--- |
| **1. Standard Unit & API Suites** | **10 existing** top-level `tests/test_*.py` files (`136` tests; note `test_api_validation.py` does **NOT** exist — API validation belongs in `test_web_engine_and_api.py` or a new Phase 2 file if created), plus Phase 0 offline suites (`test_tv_contract.py`, `test_legacy_regression_baselines.py`, `test_runner_safety.py`) and planned Phase 1–7 suites (`test_tv_provider_and_cache.py`, `test_intraday_and_calendar.py`, `test_ml_leakage_and_quant_features.py`, `test_live_streaming.py`, `test_paper_trading_and_parity.py`, `test_no_yfinance_guard.py`) | Executed by `scripts/run_all_tests.py` inside **disposable isolated workspaces by default** (copied untracked CSVs, zero real `data/runs.db*` access; `--no-isolate` refused when `runs.db` exists). Excludes `tests/e2e/`, Phase 0 suites, and live suites from existing discovery to prevent double-counting. | Verified pre-migration inventory: `135/136` pass in Workspace A (`data/SPY.csv` overrides `SPY_5_years`), `136/136` pass in Workspace B (`SPY_5_years`). `test_async_run_lifecycle` isolated onto temp DB in Phase 2. |
| **2. 4-Tier E2E Suite** | `[tests/e2e/run_tests.py](../../tests/e2e/run_tests.py)` running `test_tier1..4` (`89` test methods `[VERIFIED]`) | Executed once via `python tests/e2e/run_tests.py` | Tier 3–4 legacy SPY numerical baselines explicitly target `LEGACY:SPY_5Y` + `split_policy="legacy_v1"` with **zero loosened tolerances**. |
| **3. Standalone Challenge & Stress Harnesses** | `[tests/challenge_m1_harness.py](../../tests/challenge_m1_harness.py)`, `[tests/challenge_m2_harness.py](../../tests/challenge_m2_harness.py)`, `[tests/challenge_m3_harness.py](../../tests/challenge_m3_harness.py)`, `[tests/challenge_m4_harness.py](../../tests/challenge_m4_harness.py)`, `[tests/stress_test_challenger2.py](../../tests/stress_test_challenger2.py)` `[VERIFIED]` | Executed individually as subprocesses by `scripts/run_all_tests.py` (never matched by `test_*.py`!) | Each harness reports its own exit code & pass/fail summary separately without inflating unit counts. |
| **4. Frontend Type-Check, Build & Browser E2E** | `cd web/frontend && npx tsc --noEmit && npm run build` + `tests/e2e_browser/test_workbench_browser.py` (Playwright) `[PROPOSED]` | Executed after Python suites against local FastAPI (`--workers 1`) + built SPA with deterministic mocked TradingView provider | Verifies real interactive UI behavior, WebSockets, StrictMode, and reload recovery beyond static TypeScript checks. |
| **5. Opt-In Live Integration & Live Prefetch** | `LIVE_TV_TESTS=1 python -m unittest tests/test_live_tv_integration.py` + Phase 7 live prefetch verification script `[PROPOSED]` | **Strictly excluded from deterministic offline CI**; run manually on network-enabled hosts | Keeps offline CI 100% deterministic and insulated from upstream TradingView network flakiness. |

### 12.2 Deterministic Offline Test & Acceptance Matrix `[PROPOSED]`

| Test Domain | Test File(s) | Phase | Mandatory Assertions & Fault Injections |
| :--- | :--- | :--- | :--- |
| **Dependency & PyO3 Binding Contracts + Mock Validator** | `tests/test_tv_contract.py` | 0 | Exact `inspect.signature` & runtime checks for `TradingViewClient` / `from_cookies` (no `timeout_secs`), `export_cookies`, `get_tradingview_token` (non-mutating), `get_historical(symbol, exchange, ...)`, `get_historical_batch` (`max_concurrency=4`, `HistoricalBatch` dict subclass with `.failed`), `get_fundamental(symbol, exchange, fund_id, period=FinancialPeriod.FiscalYear)`, `get_economic_calendar(countries=..., min_importance=EconomicImportance.Medium)`, `subscribe_quotes`/`subscribe_bars` (`Interval.OneMinute`, `callback=`, `await stop()`), all 8 exceptions, all 8 exact `PaginationStop` literals + `None`, enum hashability probe for all 6 enums, `Interval.ThreeHours` blacklist, native `.to_pandas()` on `pandas 3.0.3` with zero `polars`. Strict mock validator rejects invented pagination strings or wrong arg order in downstream unit mocks. |
| **Immutable Legacy Regression Baselines** | `tests/fixtures/legacy_baselines.json`, `tests/e2e/test_tier3..4`, `challenge_m1..4_harness.py` | 0, 2, 4, 7 | SHA-256 verification of `Trading Strategies Backtesting System/SPY_5_years` (`1,254` rows); Chapter 2–6 metrics match original numerical assertions with **zero tolerance loosening** under explicit `LEGACY:SPY_5Y` + `split_policy="legacy_v1"`. |
| **Corporate-Action Revisions & Depth Protection** | `tests/test_tv_provider_and_cache.py` | 1 | Normal SPY dividend adjustment shift -> full refresh creates new immutable snapshot while preserving old snapshot for replay; **50,000-bar cache + 15,000-bar server refresh** -> original 50k snapshot preserved untouched (never overwritten!), truncated series stored separately, deep historical query cleanly rejected; empty overlap, `< 5` bar overlap, malformed overlap rows, sub-tolerance (`< 1e-4`) diff, multiple corporate actions between refreshes, older sub-window revision. |
| **Exhaustive `CoverageReport` Policies** | `tests/test_tv_provider_and_cache.py` | 1 | Every threshold boundary & equality case: `0`, `3`, `4`, `5`, `6` consecutive missing sessions; `0`, `2`, `3`, `4`, `5`, `6` dropped rows; `0.005`, `0.01`, `0.02`, `0.05` ratios; missing first/final session; intraday within-session gaps; holidays/halts excluded from gap count; empty result (`REJECT_HARD`); warmup shortage (`REJECT_HARD` even when `allow_partial_history=True`); `last_bar_complete=None` (`WARN`); every exact upstream `PaginationStop` literal + `None`; simultaneous multi-failure verifying strict `REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED` precedence. |
| **Cache Concurrency, Integrity, Collision & Snapshots** | `tests/test_tv_provider_and_cache.py` | 1, 2 | `multiprocessing.Pool(4)` simultaneous writes under `fcntl.flock`; simulated torn Parquet & `.meta.json` writes -> SHA-256 quarantine + clean re-fetch; logical-key verification separating `NYSE:BRK.B` vs `NYSE:BRK_B`; content-addressed snapshot deduplication; `prune_unreferenced_snapshots` preserves snapshots referenced by `snapshot_refs` and removes only unreferenced stale files; saved-run exact snapshot replay vs explicit latest re-run. |
| **Cross-Thread / Cross-Loop / Nested-Batch Concurrency** | `tests/test_tv_provider_and_cache.py` | 1 | 3 simultaneous `get_historical_batch` calls across separate `ThreadPoolExecutor` threads & independent `asyncio` event loops + notebook-style already-running loop invocation -> asserts peak concurrent upstream connections strictly `<= TV_MAX_CONCURRENCY`, loop-safe `httpx` client cleanup, cancellation before slot acquisition & between batch waves, zero `RuntimeError: bound to a different event loop`. |
| **Symbol Resolution & Auth/Server Fallbacks** | `tests/test_tv_provider_and_cache.py` | 1 | `BTC-USD -> COINBASE:BTCUSD` (never `BINANCE:BTCUSDT`), ambiguous ticker raises `AmbiguousSymbolError`, `/` rejected in both symbol resolver and Pydantic schemas, crypto `dividends -> Unadjusted` auto-fallback, `ProData -> Data` fallback **preserving `auth_token`/cookies**, cookie-to-token refresh instantiating a new `TradingViewClient`. |
| **WAL-Safe SQLite Backup, Migration & Rollback** | `tests/test_web_engine_and_api.py` | 2, 6 | Write committed rows to a WAL-mode SQLite DB without checkpointing (`runs.db-wal` non-empty) -> run `sqlite3.Connection.backup()` + `PRAGMA integrity_check` + Migration v1/v2 -> assert zero lost WAL rows in `.bak`, pre-migration `SPY` rows tagged `provider="legacy_unknown"`, simulated SQL failure rolls back cleanly, restore from `.bak` recovers exact state. |
| **Backend, Frontend & Legacy Pipeline Safeguards** | `tests/test_web_engine_and_api.py` *(planned Phase 2 additions; `test_api_validation.py` does not exist today)* | 2 | `serve_spa` rejects `/%2e%2e/data/runs.db` and `/%2fetc%2fpasswd` with `404`; `FiniteFloat` rejects `NaN`/`Inf`/`-Inf` with `422`; `PortfolioBuildRequest` rejects duplicate `run_ids` with `422`; `test_async_run_lifecycle` runs strictly in `tempfile.TemporaryDirectory()` (never mutates real `data/runs.db`); `DataPipeline` constructor backward compatibility, multi-ticker `MultiIndex` DataFrame output, and **zero Volume `.ffill()`** across CSV/Parquet readers. |
| **Intraday/Weekly Calendars, Annualization & Timestamps** | `tests/test_intraday_and_calendar.py` | 3 | Exact session-bar annualization (`1h` US equity `7×252=1,764`, `4h` `2×252=504`, `1D` `252`, `1W` `52`, crypto `1m` `525,600` / `1h` `8,760` / `1D` `365`), partial-bar & early-close (`13:00 ET`) handling, March/Nov DST transitions, NYSE holidays, overnight & extended sessions, weekly bar boundaries, inclusive date-only `end_date` intraday expansion, dual ISO+Unix timestamp round-trips through `portfolio.py`/`stress.py`/`regimes.py`/`walk_forward.py` (zero `1970-01-01`), mixed-calendar portfolio reconciliation (`daily_resample` + `exact_timestamp_intersection`). |
| **ML Leakage, Perturbation Invariance & Split Versioning** | `tests/test_ml_leakage_and_quant_features.py` | 4 | Partition-specific perturbation invariance across all 7 split/eval mechanisms: perturbing `Sealed Test` yields bit-identical training inputs, scalers, validation early-stop epoch, selected HPO params, and trained weights; perturbing `Val` leaves training inputs/scalers unchanged while permitting early-stop change; perturbing `Tune` leaves training inputs/scalers unchanged while permitting HPO change. Exact exclusion counts: `purged_v2` excludes `15` rows on 4-way HPO (`H=5`), `legacy_v1` excludes `5` (`test_v2_features.py:L81`). Timestamp-based purge under variable-length horizons; `_prior_scaled_context` continuity across purge gaps; `prepare_inference_features()` exact numerical parity without future targets. |
| **Original 18F `macro` & 24F `full_quant` Features + Period Identity** | `tests/test_ml_leakage_and_quant_features.py` | 4 | Exact ordered 18F (`macro`) and 24F (`full_quant`) schemas; optional `include_missing_flags=True` opt-in; **equal adjacent quarters (`Q2 == Q3 = 110`)** preserved cleanly without collapsing and computing exact 4-quarter YoY; degraded metric-level fallback when period identity unverified; lowercase `fund_id` registry validation; negative/zero `total_equity` masked (`NaN` + flag); currency mismatch masks `fund_earnings_yield`; split-only `MarketAdjustment.Splits` price denominator for `fund_earnings_yield`; non-equity `full_quant -> macro` auto-fallback consistent across train & inference; economic calendar strict `event_ts < decision_cutoff_ts`, simultaneous events, train-only per-`(country, indicator)` surprise scaling, revised/missing prints, scheduled-event approximation disclosure. |
| **Live Streaming Channel Drain, Ordering & Reconnect** | `tests/test_live_streaming.py` | 5 | **Single uninterrupted subscription test (`>1,024` events, e.g., `1,500`)** proving continuous companion iterator drain without stalling, **PLUS separate `5,000`-event / `5`-reconnect sustained-load test** and **`reconcile_buffer` overflow recovery test** (no silent finalized-bar loss on deque eviction). Bootstrap cutoff with `37`, `100`, and `140` bars (zero false trades); 1-sub-per-symbol attribution; `QuoteStreamHandler` double-dispatch dedup & `0.0`/NaN/stale/ambiguous rejection; extended-session calendar polling path; `last_bar_complete=None` non-timeout-only retry/skip; late-correction classification; 15-second idle grace timer; single-worker `live_owner.lock` fail-fast. |
| **Paper-Trading Atomic Recovery & Execution Parity** | `tests/test_paper_trading_and_parity.py` | 6 | **All 10 crash-boundary fault injections** (pre-artifact publish, missing/corrupt artifact SHA-256, corrupt `mutable_state_json`, SQLite commit rollback, crash immediately pre-commit, crash immediately post-commit, concurrent recovery, paused session restart, crash during `pending_flatten`, late bar correction) proving zero financial/indicator split-brain and zero retraining/retroactive fills. Duplicate closed-bar replay (`UNIQUE(session_id, bar_ts, side)`). **Overnight-gap `next_bar_open` tests** (`Open[t+1]` materially different from `Close[t]`) across Backtest, Sweep, WFA, and Stress (`FrictionStressRequest` missing `open` -> `422`!). Final-bar pending signal (never filled at `Close[T]`); historical `next_bar_open` vs paper `confirmed_close_live_quote` parity under matched spreads; pre-decision/stale quote skip & next-bar reconciliation; `Pause`, `Resume`, `Flatten`, `Flatten & Stop`, `Stop`, `DELETE` (`409` guard + clean artifact deletion); equity whole-share vs crypto `1e-6`/min-notional sizing; live session-rollover corporate-action reconciliation. |
| **Zero-`yfinance` Enforcement** | `tests/test_no_yfinance_guard.py` | 7 | AST + regex scan across all `.py`, `.ipynb`, `.txt`, `.ts`, `.tsx` files confirming zero `yfinance` imports/dependencies; full `scripts/run_all_tests.py` executed inside a clean venv with `yfinance` completely uninstalled. |

### 12.3 Functional Browser Acceptance Test Suite (16 Mandatory Scenarios) `[PROPOSED]`

Static TypeScript compilation (`tsc --noEmit && npm run build`) does not verify interactive DOM behavior, Lightweight Charts time axes, WebSockets, or React StrictMode lifecycles. Phase 7 executes **`tests/e2e_browser/test_workbench_browser.py`** (using Playwright against the local `--workers 1` FastAPI backend serving the built React SPA with a deterministic mock TradingView provider):

1. **Symbol autocomplete & ambiguous symbol handling:** Typing `SPY` opens `SymbolSearchInput` showing `AMEX:SPY` with exchange/currency metadata; submitting an unresolved ambiguous ticker displays structured candidate selection without silent guessing.
2. **Interval & adjustment selectors:** Selecting `1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W` and `dividends`/`splits`/`unadjusted` dispatches exact fields to `/api/backtest` and renders provenance metadata; selecting a crypto pair displays automatic `unadjusted` behavior.
3. **Session selection:** Switching `regular` / `extended` / `premarket` / `postmarket` propagates accurately in backtest and live paper session creation payloads.
4. **Drop Incomplete Bar toggle:** Toggling `Drop Incomplete Bar` updates request `drop_incomplete_last_bar` and displays provisional-bar warning when disabled.
5. **Intraday chart time rendering:** Running a `1h` backtest renders intraday timestamps cleanly in `PriceSignalChart` and `EquityDrawdownCharts` (no truncated `YYYY-MM-DD` duplicates or `1970-01-01` epochs) and displays `holding_hours` / `holding_bars` in `TradeLogTable`.
6. **Sweep & Walk-Forward configuration propagation:** Running `ParameterSweepView` and `WalkForwardView` propagates `interval`, `adjustment`, `session_type`, `execution_mode`, and `lookback_mode` accurately to `/api/sweeps` and `/api/wfa`.
7. **Portfolio Builder & History Replay:** Selecting duplicate runs is prevented/rejected; mixed-calendar portfolio displays reconciliation mode; clicking Replay on a saved run whose underlying cache refreshed prompts **Replay Original Snapshot** vs **Re-run on Latest Data** and executes the chosen path cleanly.
8. **Live watchlist subscriptions:** Adding/removing symbols in `LiveWatchlistBar` sends `subscribe_quotes`/`unsubscribe_quotes` over the single shared `WS /api/live/ws` and renders real-time price updates (ignoring `0.0` quotes).
9. **WebSocket reconnection:** Simulating backend socket drop triggers exponential-backoff reconnect in `LiveWsClient`, displays reconnecting badge, and automatically resubscribes active watchlist & paper streams upon recovery.
10. **React StrictMode remounts (dev server):** Against a **Vite dev server** with `<StrictMode>` enabled, verifies double-mount produces zero duplicate quote/bar/paper callbacks and zero upstream socket churn within the 15-second grace window. *(Production built-SPA behavior is verified independently in the main Playwright run!)*
11. **Live BUY/SELL chart markers:** Finalized live bars triggering paper buys/sells render real-time BUY/SELL markers on the `LivePaperView` candlestick chart and append rows to the live fill blotter.
12. **Paper session full control lifecycle:** Creates a session, verifies live KPIs (`equity`, `cash`, `position`, `realized/unrealized PnL`, `fees`, `signal`, `P(Bull)`), exercises `Pause`, `Resume`, `Flatten`, `Flatten & Stop`, `Stop`, and `DELETE` (confirming `409` refusal while running/open and successful removal + UI disappearance once stopped).
13. **Server restart recovery:** Restarts the local FastAPI process while a paper session has open equity/fills -> reloads UI -> confirms session recovers cleanly in `PAUSED` state with identical cash, position, fills, and zero duplicate or retroactive trades.
14. **Feed delay, coverage & PIT disclosures:** Confirms feed-delay banner, `CoverageReport` warnings/rejections, corporate-action notices, and ML Point-in-Time / retrospective-schedule disclosures render clearly in `TopBar`, `MlDiagnosticsPanel`, and `LivePaperView`.
15. **Browser refresh with existing paper sessions:** Hard-reloads the browser (`page.reload()`) while active paper sessions exist -> confirms sessions repopulate from `GET /api/paper/sessions` and seamlessly resume live updates via `subscribe_paper`.
16. **Resource cleanup after mode switches & browser disconnect:** Switches between Backtest, Sweep, Portfolio, and Live modes and closes the browser page -> queries `GET /api/live/status` after the 15-second grace interval confirming **browser-only** watchlist/chart subscriber count = `0`, browser-only upstream subscriptions = `0`, and leaked drain tasks = `0`, **while active server-side paper-trading session subscriptions intentionally remain alive** until explicitly paused or stopped!

### 12.4 Opt-In Live Integration & Phase 7 Live Dataset Prefetch Verification `[PROPOSED]`

Strictly decoupled from deterministic offline CI:
1. **Opt-In Live Integration (`LIVE_TV_TESTS=1 python -m unittest tests/test_live_tv_integration.py`):** Verifies live anonymous `DataServer.ProData` fetch, `DataServer.Data` fallback, paginated `AMEX:SPY` daily & hourly retrieval, live `get_fundamental` & `get_economic_calendar` calls, and a 5-second `subscribe_quotes` + `subscribe_bars` + `await stop()` smoke test.
2. **Phase 7 Live Dataset Prefetch Verification:** Executes `scripts/fetch_data.py` to populate the local TradingView Parquet cache & snapshots for all 6 originally agreed core instruments:
   - **`AMEX:SPY`** (`1D` 5-year, sample `1h`, US economic calendar; equity-ETF -> `full_quant` auto-falls back to `macro`)
   - **`NASDAQ:AAPL`**, **`NASDAQ:NVDA`**, **`NASDAQ:AMZN`**, **`NASDAQ:GOOGL`**, **`NASDAQ:TSLA`** (`1D` 5-year, sample `1h`, all 7 lowercase fundamental metrics, US economic calendar)
   - Verification script asserts every fetched dataset has valid `.meta.json` v3, matching snapshot SHA-256, non-empty OHLCV/fundamental/calendar coverage, and zero `NaN` OHLC prices.

---

## 13. Performance and Concurrency Considerations

### 13.1 Thread-Safe Cross-Loop Connection Budget & Nested Batch Accounting `[PROPOSED]`

To fix Revision 2's thread-unsafe `asyncio.Semaphore` without adding an extra background event loop or background broker service:
- **`ConnectionBudget` (`threading.Lock` + `threading.Condition`):** Coordinates **actual upstream TradingView WebSocket connections** across FastAPI's main event loop, `ThreadPoolExecutor` backtest/sweep/WFA threads (`asyncio.run()`), CLI commands, and Jupyter notebooks.
  - Default `TV_MAX_CONCURRENCY = 4` (clamped `1..4`, configurable via `.env` / CLI `--max-concurrency`).
  - A single `get_historical` call acquires `1` slot.
  - A `get_historical_batch(symbols, max_concurrency=k)` call atomically reserves `slots = min(k, len(symbols), max_connections)` before dispatching, ensuring **3 concurrent batches cannot multiply `3 × 3 = 9` upstream connections**! If a caller requests a batch larger than available budget, `TradingViewProvider` chunks it into waves sized to granted slots (checking cooperative cancellation between waves).
  - Synchronous `ThreadPoolExecutor` workers acquire slots directly via `Condition.wait(timeout=...)`; async FastAPI coroutines acquire via `await asyncio.to_thread(budget.acquire_slots, slots, cancel_event=...)` so FastAPI's event loop is **never blocked** while waiting for slots!
- **Upstream `batch.rs` Connection Reuse & Retry Accounting:** Because `tradingview-rs/crates/tradingview/src/historical/batch.rs#L193-L353` already reuses 1 WebSocket per worker, enforces a `30s` per-symbol timeout, and retries `is_connection_error` once internally (`tradingview-rs/crates/tradingview/src/historical/batch.rs#L308-L317`):
  - Outer provider retries are strictly capped (`max_outer_retries = 1`, exponential backoff + jitter) and **never** wrap `get_historical_batch` in blind multi-retry loops (avoiding `2 × 3 = 6×` retry amplification); partial `.failed` symbols are retried individually only for transient errors (`RateLimitError`, `TimeoutError`, `AuthenticationError` after cookie refresh).
  - A thread-safe `TokenBucket` (default `2.0` req/s, burst `4`) paces upstream request starts across threads.
- **Honest Cancellation Boundaries:** Because PyO3 `get_historical` and `get_historical_batch` do not expose an internal cancellation token `[UPSTREAM LIMITATION]`, cooperative cancellation (`threading.Event`) takes effect immediately **before** `ConnectionBudget` acquisition, **before** cache/network dispatch, and **between** chunked batch waves — NOT mid-page inside a running Rust pagination loop.
- **Loop-Safe HTTP Client Lifecycle (`tv_symbols.py`):** Matches §5.1 — FastAPI `lifespan` owns one `httpx.AsyncClient` bound to Uvicorn's event loop (closed cleanly on shutdown), while synchronous/thread-pool/CLI/notebook callers use a thread-safe synchronous `httpx.Client` (or call-scoped `async with httpx.AsyncClient()`), NEVER sharing one `httpx.AsyncClient` across multiple event loops.
- **Per-Process vs. Cross-Process Coordination:** `ConnectionBudget` bounds concurrency within one Python process; cross-process file safety (simultaneous FastAPI + CLI + Jupyter) is guaranteed by per-key OS `fcntl.flock` locks on `data/locks/<key>.lock` and write-once content-addressed snapshots.

### 13.2 Single-Worker Live Ownership & SQLite WAL Concurrency `[PROPOSED]`

- **Deterministic Single-Worker Live Ownership:** Local-first QuantBacktester serves live WebSockets and paper trading in a single Uvicorn worker (`--workers 1`, enforced via exclusive non-blocking `fcntl.flock` on `data/locks/live_owner.lock` at FastAPI lifespan startup). Starting Uvicorn with `--workers > 1` fails fast with a clear diagnostic message rather than producing intermittent `503` responses across random workers; users wanting multi-worker historical-only mode may set `QUANT_DISABLE_LIVE_TRADING=1` explicitly.
- **SQLite WAL Tuning:** `RunHistoryStore` configures `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`, `PRAGMA foreign_keys=ON`, `PRAGMA busy_timeout=5000`. All paper-trading bar commits use `BEGIN IMMEDIATE` (short single-row + fill + equity + `mutable_state_json` writes lasting `< 2 ms`), preventing `SQLITE_BUSY` deadlocks under concurrent reads from UI polling or history comparisons.
- **Live Streaming Memory & Latency Bounds:** Companion discard-only drain tasks keep Rust's `1,024`-slot `mpsc` channels empty; application-side queues are strictly bounded (`maxsize=512`), coalescing forming ticks in-place while preserving finalized bar transitions; 15-second idle grace avoids reconnect churn without holding unused sockets indefinitely.
- **Graceful FastAPI Lifespan Shutdown Sequence:**
  1. Set shutdown event (reject new live subscriptions & cancel queued historical jobs cleanly).
  2. Flush/checkpoint active paper-trading sessions cleanly without opening new fills.
  3. For every active upstream subscription: call `await sub.stop()` (`tradingview-rs/crates/tradingview-py/src/models/candle.rs#L158`, `tradingview-rs/crates/tradingview-py/src/models/quote.rs#L138`), cancel/await companion drain tasks (`2s` timeout), and cancel 15-second grace timers.
  4. Close the lifespan-owned `httpx.AsyncClient` and sync `httpx.Client` instances, run `PRAGMA wal_checkpoint(TRUNCATE)`, and release `data/locks/live_owner.lock`.
  5. Shut down `ThreadPoolExecutor` cleanly.

---

## 14. Risk Register with Severity and Mitigation

| Risk ID | Severity | Description | Classification | Concrete Mitigation & Verification Gate |
| :--- | :--- | :--- | :--- | :--- |
| **R1** | **P0** | PyO3 `0.29` (`abi3-py310`) build/import compatibility under local CPython `3.14.7` (`macOS arm64`) or remote Git `5794fe4a` fetch restrictions in CI | `VERIFIED — OFFLINE RUNTIME` + `VERIFIED — LIVE` *(Linux/Windows CI `NOT TESTED`)* | **Resolved on macOS arm64:** `maturin build --release --locked` AND clean remote Git pip install of `5794fe4a` both succeeded natively **without** `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`. Cache wheels in CI for Linux/Windows (still untested). |
| **R2** | **P0** | Upstream `get_fundamental` anonymous depth cap (**only `8` quarters** on both `n_bars=2000` and `5000`!) + `return_on_equity`/`total_debt`/`total_equity` unsupported on `TTM` + absent statement currency | `VERIFIED — LIVE` / `UPSTREAM LIMITATION` | Verified in **Probe 3** (`44/56` ok). Phase 4 uses `FQ` for balance-sheet/ROE metrics, normalizes `%` metrics `/ 100.0`, keeps value-independent period tracking (never collapsing `Q2==Q3`), and retains train-median/degraded fallback + coverage disclosure when 5Y backtests exceed 8 quarters. |
| **R3** | **P0** | Upstream `CandleStreamHandler` spawns unbounded `tokio::spawn(tx.send)` tasks if 1,024-slot iterator channel is never drained while using callbacks | `VERIFIED — SOURCE` / `UPSTREAM LIMITATION` | Phase 5 registers `callback=` (wrapped in `try/except` to avoid `_trampoline.py:L20` `TypeError`) at subscription creation AND runs a mandatory companion discard-only iterator drain task; verified by single uninterrupted `>1,024`-event drain test + separate `5,000`-event / `5`-reconnect test (`test_live_streaming.py`). |
| **R4** | **P0** | Corporate-action revision detected on a long cached intraday history (`50,000` bars) where TradingView currently serves only `15,000` bars | `[UPSTREAM LIMITATION]` | Phase 1 validates full replacement coverage **before** swapping `.meta.json` pointer; preserves original 50k immutable snapshot untouched, isolates truncated refresh, and rejects queries spanning unrecoverable unrevised history. |
| **R5** | **P0** | Crash between financial SQLite commit and strategy indicator state save causes paper-trading split-brain or duplicate live fills | `[PROPOSED]` | Phase 6 eliminates separate `strategy_state.json`, persisting `mutable_state_json` inside the **same SQLite `BEGIN IMMEDIATE` transaction** as cash, positions, fills (`UNIQUE(session_id, bar_ts, side)`), and equity; verified across all 10 crash-boundary fault injections. |
| **R6** | **P1** | `subscribe_bars` lacks `session_type` and `adjustment` parameters on unpatched `5794fe4a`, blocking extended-hours streaming or dividend-adjusted streams | `[VERIFIED]` / `[UPSTREAM LIMITATION]` | Phase 5–6 route `Extended`/`PreMarket`/`PostMarket` live sessions through calendar-aligned `get_historical` polling (`live_transport="poll_historical"`) and reconcile overnight corporate actions on `Dividends`-warmed regular sessions; targeted ~15-LOC upstream PR documented cleanly if native WS extended-hours ticks are later desired. |
| **R7** | **P1** | `QuoteStreamHandler` dispatches every `OnQuoteData` packet twice (`24/48` live dups!), emits `0.0` prices (`6/48` live), non-monotonic timestamps, absent `lp_time` flag, and `_trampoline.py:L20` `sys.unraisablehook` `TypeError` | `VERIFIED — LIVE` / `UPSTREAM LIMITATION` | Verified in **Probe 5B**. Phase 5 wraps callbacks in `try/except`, deduplicates consecutive quote tuples, drops `price <= 0`/non-finite/pre-decision/stale/ambiguous quotes. |
| **R8** | **P1** | ML fundamentals & economic calendar expose latest restated/revised numbers without PIT vintages, AND **`get_economic_calendar` silently truncates at `~681–702` events (~3.5 months)** | `VERIFIED — LIVE` / `UPSTREAM LIMITATION` | Verified in **Probe 4** (5Y single call missed `2,777+` events!). Phase 4 chunks calendar queries at `<= 60` days with `id` dedup, enforces strict decision cutoffs, `fundamental_lag_days=45`, train-only scaling, split-only EPS denominators, negative-equity guards, and mandatory PIT disclosures. |
| **R14** | **P1** | `torch 2.16.0` macOS arm64 CPU single-sample `nn.LSTM` (`eval()` + `no_grad`, `b=1`) raises `RuntimeError: could not create a primitive` | `VERIFIED — OFFLINE RUNTIME` | Pin `torch==2.15.0` in `requirements-migration-phase0.txt` and `.venv-tv-migration` (matches original `.venv`, passes all single-sample LSTM tests critical for live paper inference). |
| **R9** | **P1** | Raw file copy of WAL-mode `data/runs.db` drops committed WAL frames during schema migration | `[VERIFIED]` | Phase 2 uses atomic `sqlite3.Connection.backup()` + `PRAGMA integrity_check` under `db_migration.lock` before every migration, verified by uncheckpointed-WAL backup & restore test. |
| **R10** | **P1** | Pre-migration SQLite `runs` rows for `SPY` have ambiguous provenance (`SPY_5_years` vs `data/SPY.csv`) | `[VERIFIED]` | Phase 2 tags pre-migration rows `provider="legacy_unknown"` (`snapshot_sha256=None`), preserves stored metrics/equity read-only, and prompts explicit dataset choice on re-run. |
| **R11** | **P2** | `Interval::ThreeHours` maps to `TwoHours` in upstream Rust (`tradingview-rs/crates/tradingview-py/src/models/enums.rs#L89`) | `[VERIFIED]` / `[UPSTREAM LIMITATION]` | `3h` is permanently blacklisted from QuantBacktester's supported interval set (`1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`) and verified by Phase 0 contract test. |
| **R12** | **P2** | Multi-worker Uvicorn launch causes intermittent `503` routing or duplicate live paper execution | `[PROPOSED]` | Phase 5 enforces single-worker fail-fast `live_owner.lock` at lifespan startup (with explicit `QUANT_DISABLE_LIVE_TRADING=1` opt-out for multi-worker historical-only mode). |
| **R13** | **P2** | Browser E2E flakiness on WebSocket timing or Playwright installation on macOS Python `3.14.7` | `[ASSUMPTION]` | Phase 0 verifies Playwright wheel compatibility; Phase 7 browser suite runs exclusively against deterministic mocked TradingView provider with explicit event-driven waits (zero fixed `sleep()` flakiness). |

---

## 15. Dependencies and Unresolved Technical Questions

### 15.1 Reproducible Dependency & Environment Strategy

| Component | Current Verified State | Reproducible macOS & CI Install Strategy |
| :--- | :--- | :--- |
| **Python & Pandas** | CPython `3.14.7`, `pandas 3.0.3` `[VERIFIED]` | **Keep both!** Do NOT downgrade to `pandas<3` or add `polars`. Original `.venv` remains **untouched**; migration work uses clean isolated `.venv-tv-migration/` (`include-system-site-packages = false`). |
| **`tradingview-rs` (`0.4.7`)** | Exact Git commit `5794fe4a6f0cfc94383d588f59a389b2ab193389` verified reachable & installable from `github.com/vnquants/tradingview-rs.git` AND local `maturin` wheel build (`cp310-abi3-macosx_11_0_arm64`, **no** `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`). PyPI/crates.io latest is `0.4.5`. | **Primary pin:** `tradingview-rs @ git+https://github.com/vnquants/tradingview-rs.git@5794fe4a6f0cfc94383d588f59a389b2ab193389#subdirectory=crates/tradingview-py` (`MACOSX_DEPLOYMENT_TARGET=11.0`, Rust stable `rustc 1.100.1`, `cmake 4.5.1`). **Offline wheel fallback:** local `maturin build --release --locked` / CI artifact cache. |
| **New Runtime Packages** | Not yet installed in QuantBacktester | `pyarrow` (Parquet snapshots), `httpx` (symbol search HTTP), `python-dotenv` (`.env` config), `websockets` (Uvicorn/FastAPI WS), `exchange-calendars` (verified for Python `3.14.7` wheels in Phase 0; pure-Python `zoneinfo` + NYSE/NASDAQ holiday/early-close schedule fallback if `exchange-calendars` lacks 3.14 wheels). |
| **Removed Package** | `yfinance>=0.2.40` (`[requirements.txt:L6](../../requirements.txt#L6)`) `[VERIFIED]` | Retained during Phases 0–6 solely for uninterrupted parallel verification; **completely removed** in Phase 7 and enforced by `test_no_yfinance_guard.py` + clean-venv test run. |
| **Browser Test Tooling** | Not yet installed | Playwright (`playwright` + Chromium) verified in Phase 0 (fallback: Node `@playwright/test` inside `web/frontend/` if Python Playwright lacks 3.14 wheels). |

### 15.2 Six Empirical Verification Probes (Corrected Chronology & Categories)

1. **Probe 6 (1st chronologically — Step 0B, isolated offline):** Execute `scripts/run_all_tests.py --existing-only --workspace-mode both --existing-ref v3` against unmodified `QuantBacktester` (`5bd22a69`) in disposable workspaces with copied untracked CSVs.
2. **Probe 1 (Step 0D, build & remote pin):** Build `tradingview-rs 0.4.7` (`5794fe4a`) release wheel locally via `maturin --release --locked` AND test clean-venv remote Git pip install (no `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`), plus `pyarrow`/`exchange-calendars`/Playwright `3.14.7` wheels.
3. **Probe 2 (offline — NOT behind `LIVE_TV_TESTS=1`):** Runtime `hash()` + dict-key checks on all 6 PyO3 enums (all 6 empirically unhashable), signatures, synthetic auth/cookies, strict mock validator, `SymbolInfo`, `HistoricalBatch`, exceptions, and native `.to_pandas()` on `pandas 3.0.3` with zero `polars`.
4. **Probe 3 (`LIVE_TV_TESTS=1`, fundamentals):** All 7 lowercase `fund_id`s × (`NASDAQ:AAPL`, `NYSE:JPM`) × (`FQ`, `TTM`) × (`n_bars=2000`, `5000`).
5. **Probe 4 (`LIVE_TV_TESTS=1`, economic calendar):** US calendar 30d, 1Y, 5Y single, yearly chunks `2021..2025`, Q1 overlap consistency, CPI/NFP/FOMC timestamps & missing values.
6. **Probe 5A & 5B (`LIVE_TV_TESTS=1`, historical, search & streaming):** `ProData` vs `Data` across all 7 intervals, adjustments, sessions, early close, `drop_incomplete_last_bar`, extended-hours polling, `symbol_search/v3` (`hl=0` vs `hl=1` + live `get_historical` check), and bounded `subscribe_quotes` + `subscribe_bars` with simultaneous companion iterator drain & `await stop()`.

### 15.3 Binding User Decisions Recorded (No Open Pre-Phase-0 Questions)

All previously open questions have been explicitly answered and locked:
- **Upstream `tradingview-rs` repository:** Kept **strictly unmodified** (`5794fe4a`); extended-hours paper trading uses calendar-aligned `get_historical` polling (`live_transport="poll_historical"`).
- **`include_missing_flags` default:** Confirmed **`False`** (missingness diagnostics kept in metadata outside default `18F`/`24F` model matrices).
- **Dual regression baselines:** Confirmed **Baseline B** (primary migrated `AMEX:SPY` TradingView snapshot + `purged_v2`) alongside **Baseline A** (immutable `LEGACY:SPY_5Y` + `legacy_v1`).
- **Python & Pandas versions:** Confirmed retaining **CPython `3.14.7` + `pandas 3.0.3`** inside clean `.venv-tv-migration/` (original `.venv/` untouched).

---

## 16. Final Implementation Checklist

- [x] **Phase 0:** Keep original `.venv/` untouched; create clean `.venv-tv-migration/` (CPython `3.14.7`, `pandas 3.0.3`, zero `polars`), install Rust stable + `cmake`, verify `tradingview-rs @ 5794fe4a` local wheel build + remote Git pip install (no `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`), execute isolated Probe 6 first + offline Probe 2 (`--strict-phase0`), execute expanded live Probes 3/4/5A/5B, lock & enforce Baseline A (`tests/test_legacy_regression_baselines.py` + corrected ROC-AUC), harden `scripts/run_all_tests.py` (`tests/test_runner_safety.py`).
- [ ] **Phase 1:** Ship `market_calendar.py` (daily foundation incl. baseline `FX_24_5`), `tv_symbols.py` (`hl=0`, `source_id`/`prefix`), `tv_provider.py` (cancellation-safe `ConnectionBudget` separating streams vs historical/backfill/auth, cookie-to-token refresh, `ProData -> Data`, crypto `Unadjusted`), `tv_cache.py` (write-once `data/snapshots/`, `fcntl.flock`, safe corporate-action refresh with 50k->15k protection, exhaustive `CoverageReport`, full replay manifest foundation), `.env.example`, `.gitignore`; pass `tests/test_tv_provider_and_cache.py`.
- [ ] **Phase 2:** Migrate daily consumers (`DataPipeline` multi-ticker `MultiIndex` & zero Volume `.ffill()`, `engine.py`, `sweep.py`, `walk_forward.py`, `scripts/fetch_data.py` preserving `--out-dir`, `TradingNotebook.ipynb`, FastAPI, SQLite WAL-safe backup + Migration v1 + `legacy_unknown`, React `SymbolSearchInput` & `ErrorBoundary`, `Drop Incomplete Bar` toggle, `FiniteFloat`, dup `run_ids` rejection, `serve_spa` containment, `test_async_run_lifecycle` temp DB isolation); capture & freeze **Baseline B** daily `AMEX:SPY` snapshot; pass Phase 2 tests (incl. **Baseline A**) & `npm run build`.
- [ ] **Phase 3:** Extend `market_calendar.py` (incl. full `FX_24_5`) & entire stack to all 7 intervals (`1m`..`1W`), exact session-bar annualization (distinguished from nominal constants), DST/holiday/early-close/overnight/extended/weekly boundaries, dual ISO+Unix timestamps, mixed-calendar portfolio reconciliation; pass `tests/test_intraday_and_calendar.py` & `npm run build`.
- [ ] **Phase 4:** Implement `split_policy="purged_v2"` (default) vs `legacy_v1` (legacy tests), interval/session `lookback_mode`, exact original `macro` (18F) & `full_quant` (24F) features with lowercase `fund_id`s, lag-safe cache keys, value-independent period reconstruction, `--with-fundamentals`/`--with-calendar`, `prepare_inference_features()`, PIT disclosures; freeze **Baseline B** ML evaluations (`purged_v2`); pass `tests/test_ml_leakage_and_quant_features.py` & **Baseline A** with zero loosened tolerances.
- [ ] **Phase 5:** Ship `live_manager.py` (single-worker fail-fast `live_owner.lock`, callback-at-creation + companion channel drain, quote double-dispatch dedup, non-timeout-only 3-tier bar confirmation, extended-session polling transport, 15s idle grace, buffered reconnect + overflow recovery), shared `WS /api/live/ws` + SSE, `LiveWsClient` (StrictMode-safe), `LiveWatchlistBar`, Vite `ws: true`; pass `tests/test_live_streaming.py` (single uninterrupted `>1,024`-event drain test + separate `5,000`-event sustained-load test + overflow recovery).
- [ ] **Phase 6:** Ship `paper_engine.py`, SQLite Migration v2 (atomic `mutable_state_json` + `UNIQUE(session_id, bar_ts, side)`), immutable `data/paper_models/`, full execution-mode propagation across all 9 consumers (including `StressMonteCarloPanel.tsx` & `stress.py` `open` prices), strict post-decision quote eligibility (no pre-decision loophole, synthesized `lp_time` guard, consistent delayed-feed clock), split qty/cost-basis + non-double-counted dividend reconciliation, full session controls (`Pause`, `Resume`, `Flatten`, `Stop` refusing open pos, `Flatten & Stop`, `DELETE` with no `?force=true` bypass), `subscribe_paper` over `WS /api/live/ws` + SSE, `LivePaperView.tsx`; pass `tests/test_paper_trading_and_parity.py` (all 10 crash boundaries + overnight-gap parity).
- [ ] **Phase 7:** Remove `yfinance` completely, pass `test_no_yfinance_guard.py` and full `scripts/run_all_tests.py` (unit + 89 E2E + all 5 standalone harnesses + **Baseline A** + **Baseline B**) in clean `yfinance`-free venv, pass 16-scenario Playwright browser suite (dev `<StrictMode>` AND built SPA independently; browser disconnect vs persistent paper-session ownership), execute separate live dataset prefetch (`AMEX:SPY`, `NASDAQ:AAPL`, `NASDAQ:NVDA`, `NASDAQ:AMZN`, `NASDAQ:GOOGL`, `NASDAQ:TSLA`, aligned with empirical fundamental availability), record benchmarks, and update all 6 READMEs + `TradingNotebook.ipynb`.

---


## Traceability Matrix A — Second Codex Audit Resolution

> Allowed statuses used strictly below: `Resolved in design`, `Requires Phase 0 experimental verification`, `Requires targeted upstream change`, `Disputed with source evidence`.

| Finding ID | Finding | Independent Verification | Resolution | Affected Section | Implementation Phase | Acceptance Test | Status |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **A-01** | `TradingViewClient` and `from_cookies` claimed nonexistent `timeout_secs` parameter | Confirmed in `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L384-L389`, `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L426-L467`, `tradingview-rs/crates/tradingview-py/src/client.rs#L46-L80`, & `tradingview-rs/crates/tradingview-py/src/client.rs#L174-L218`: only `(auth_token=None, *, server=DataServer.Data)` and `(cookies_json, *, server=DataServer.Data)`. | Removed `timeout_secs` from Section 4.1, architecture, examples, and contract tests; timeouts enforced via `asyncio.wait_for(...)` in `tv_provider.py`. | §4.1, §5, §8, §9.1 | Phase 0, Phase 1 | `tests/test_tv_contract.py` (`inspect.signature` check) | `Resolved in design` |
| **A-02** | `get_historical` omitted `exchange` param and misstated `n_bars=100` default | Confirmed in `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L478-L541` & `tradingview-rs/crates/tradingview-py/src/client.rs#L249-L334`: `(symbol, exchange, interval=Interval.OneDay, n_bars=None, ...)` where `n_bars=None` -> `100` (non-paginated) or `page_size` capped at `max_bars` (paginated). | Updated all signatures and examples (SPY walkthrough, live verification, backfill) to pass explicit `(symbol, exchange)` split from canonical `EXCHANGE:SYMBOL`. | §4.1, §8, §9.1, §10.1 | Phase 0, Phase 1 | `tests/test_tv_contract.py`, `tests/test_tv_provider_and_cache.py` | `Resolved in design` |
| **A-03** | `get_historical_batch` claimed `max_concurrency=5` and `.results/.errors/.succeeded` attributes on `HistoricalBatch` | Confirmed in `tradingview-rs/crates/tradingview-py/python/tradingview/_batch.py#L7-L28`, `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L567-L597`, & `tradingview-rs/crates/tradingview-py/src/client.rs#L410-L496`: `max_concurrency=4`, `HistoricalBatch(dict[str, Any])` keyed by `"EXCHANGE:SYMBOL"` with `.failed: dict[str, str]`. | Corrected signature, dict iteration, and `.failed` partial-error handling throughout provider, CLI, and contract tests. | §4.1, §8, §13.1 | Phase 0, Phase 1 | `tests/test_tv_contract.py`, `tests/test_tv_provider_and_cache.py` | `Resolved in design` |
| **A-04** | `get_fundamental` omitted `exchange`, misnamed `fund_id`, and misnamed enum `FundamentalPeriod` / default `Quarterly` | Confirmed in `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L613-L623`, `tradingview-rs/crates/tradingview-py/src/client.rs#L655-L731`, `tradingview-rs/crates/tradingview-py/src/models/enums.rs#L119-L127`: `(symbol, exchange, fund_id, period=FinancialPeriod.FiscalYear, n_bars=20, as_dataframe=False, *, server=None)`. | Corrected signature and replaced `FundamentalPeriod` with `FinancialPeriod` everywhere. | §4.1, §8, §9.6 | Phase 0, Phase 4 | `tests/test_tv_contract.py`, `tests/test_ml_leakage_and_quant_features.py` | `Resolved in design` |
| **A-05** | `get_economic_calendar` put `from_timestamp` first and misnamed `EconomicImportance` as `MarketType` | Confirmed in `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L624-L631`, `tradingview-rs/crates/tradingview-py/src/client.rs#L736-L826`, & `tradingview-rs/crates/tradingview-py/src/models/calendar.rs#L10-L31`: `(countries=None, from_timestamp=None, to_timestamp=None, min_importance=EconomicImportance.Medium, as_dataframe=False)`; `EconomicEvent.date` is UTC Unix `int` seconds and exposes `.ticker`. | Corrected parameter order, `EconomicImportance` enum, and `EconomicEvent` field schema across provider, macro features, and tests. | §4.1, §6.2C, §9.6 | Phase 0, Phase 4 | `tests/test_tv_contract.py`, `tests/test_ml_leakage_and_quant_features.py` | `Resolved in design` |
| **A-06** | `subscribe_bars` claimed `OneDay` default, `unsubscribe()` cleanup, and `1,000` quote channel capacity | Confirmed in `tradingview-rs/crates/tradingview-py/src/client.rs#L518`, `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L598-L612`, `tradingview-rs/crates/tradingview-py/src/models/candle.rs#L158`, `tradingview-rs/crates/tradingview-py/src/models/quote.rs#L138`: default `Interval.OneMinute`, teardown `await sub.stop()`, capacity `1,024`. | Corrected defaults, teardown calls (`await sub.stop()`), and channel capacity (`1,024`) across streaming hub, shutdown sequence, and tests. | §4.1, §10.1, §13.2 | Phase 0, Phase 5 | `tests/test_tv_contract.py`, `tests/test_live_streaming.py` | `Resolved in design` |
| **A-07** | Public cookie import/parsing and `get_tradingview_token()` state-mutation semantics needed exact verification | Confirmed in `tradingview-rs/crates/tradingview-py/src/session.rs#L76`, `tradingview-rs/crates/tradingview-py/src/client.rs#L62-L65`, & `tradingview-rs/crates/tradingview-py/src/client.rs#L174-L239`: `parse_user_cookies` is Rust-internal (not Python-public); public methods are `TradingViewClient.from_cookies(cookies_json, *, server=...)`, `export_cookies()`, and `get_tradingview_token()` which returns a token string without mutating getter-only `auth_token`. | Documented exact public methods; cookie token refresh instantiates a fresh `TradingViewClient(auth_token=new_token, server=active_server)`. | §4.1, §5.1, §8 | Phase 0, Phase 1 | `tests/test_tv_contract.py`, `tests/test_tv_provider_and_cache.py` | `Resolved in design` |
| **A-08** | Enum hashability claim across PyO3 enums needed distinction between source inference and runtime verification | Confirmed in `enums.rs` AND empirically at runtime in Phase 0 Probe 2 (`tests/test_tv_contract.py`): **ALL 6 enums raise `TypeError: unhashable type`** and fail dict-key insertion! | Key all internal maps strictly by normalized strings; exact runtime assertions enforced in `tests/test_tv_contract.py`. | §4.1, §8, §15.2 | Phase 0 | `tests/test_tv_contract.py` (Probe 2) | `Verified at runtime` |
| **A-09** | Invented `PaginationStop` strings (`target_reached`, `server_limit`, `max_bars`, `error`) replaced real binding values | Confirmed in `tradingview-rs/crates/tradingview/src/historical/result.rs#L38-L49` & `tradingview-rs/crates/tradingview-py/python/tradingview/__init__.pyi#L101-L110`: exact 8 literals are `reached_from`, `reached_max_bars`, `max_pages`, `end_of_history`, `bar_limit`, `no_more_data`, `timeout`, `connection_closed`, plus `None`. | Eliminated invented aliases; `CoverageReport` and all mocks strictly use the exact 8 upstream strings + `None`, enforced by contract mock validator. | §4.1, §9.2, §12.2 | Phase 0, Phase 1 | `tests/test_tv_contract.py`, `tests/test_tv_provider_and_cache.py` | `Resolved in design` |
| **A-10** | `CoverageReport` had undefined threshold gaps (`4–5` missing sessions, `3–5` dropped rows, equality boundaries, intraday gaps, warmup vs `allow_partial_history`, multi-failure precedence) | Confirmed gap in Revision 2 thresholds and missing precedence rules. | Defined closed, mutually consistent intervals covering every boundary (`<=3` / `4..5` / `>=6` sessions; `<=2` / `3..5` / `>=6` dropped rows; exact equality comparisons), intraday within-session gap policy, hard-reject on warmup/empty even when `allow_partial_history=True`, and strict `REJECT_HARD > REJECT_OVERRIDABLE > WARN > PROCEED` precedence. | §9.2, §12.2 | Phase 1 | `tests/test_tv_provider_and_cache.py` | `Resolved in design` |
| **A-11** | Shared `asyncio.Semaphore` across FastAPI, `ThreadPoolExecutor` `asyncio.run()`, and notebooks is thread-unsafe; nested batch concurrency & upstream `batch.rs` retry/reuse unmodeled | Confirmed `asyncio.Semaphore` binds to one loop; confirmed `tradingview-rs/crates/tradingview/src/historical/batch.rs#L193-L353` reuses 1 WS per worker and retries `is_connection_error` once (`L308-L317`). | Replaced `asyncio.Semaphore` with thread-safe `ConnectionBudget` (`threading.Lock` + `threading.Condition`) counting actual upstream connections including nested batch slots, loop-safe `httpx` client ownership (FastAPI lifespan `AsyncClient` + sync `httpx.Client` for worker threads), capped outer retry (`max=1`), and honest pre-slot/between-wave cancellation boundaries. | §5.1, §8, §13.1 | Phase 1 | `tests/test_tv_provider_and_cache.py` (multi-thread/loop/nested-batch/notebook tests) | `Resolved in design` |
| **A-12** | Callback-only streaming leaves Rust's 1,024-slot `mpsc` channel undrained (`tokio::spawn(tx.send)` accumulation), races callback registration, and overclaimed `call_soon_threadsafe` ordering | Confirmed in `tradingview-rs/crates/tradingview-py/src/streaming.rs#L104-L108` & `tradingview-rs/crates/tradingview-py/src/client.rs#L560-L580`. | Pass `callback=` directly into `subscribe_bars`/`subscribe_quotes` at creation, run mandatory companion discard-only iterator drain task, keep single authoritative processing path, enforce explicit Python timestamp ordering/dedup instead of assuming `call_soon_threadsafe` ordering, bound queues, and verify with 5,000-event sustained load test. | §5, §10.1, §12.2, §13.2 | Phase 5 | `tests/test_live_streaming.py` (5,000-event / 5-reconnect test) | `Resolved in design` |
| **A-13** | *(Independent discovery)* Upstream `QuoteStreamHandler` dispatches every `OnQuoteData` packet twice and defaults missing quote prices to `0.0` | Verified directly in `tradingview-rs/crates/tradingview/src/live/websocket.rs#L1745-L1748` & `tradingview-rs/crates/tradingview-py/src/streaming.rs#L30-L67`. | Deduplicate identical consecutive `(symbol, ts, price, bid, ask, volume)` quote tuples and drop `price <= 0` / non-finite ticks in `live_manager.py`. | §2.2, §4.2, §10.1 | Phase 5 | `tests/test_live_streaming.py` | `Resolved in design` |
| **A-14** | Paper-trading committed SQLite financial state separately from `strategy_state.json`, risking crash split-brain | Confirmed two-phase write gap in Revision 2 between SQLite commit and JSON file replace. | Eliminated `strategy_state.json`; persist all mutable indicator/hysteresis/ML-smoothing/rolling-bar state inside `paper_sessions.mutable_state_json` in the **exact same SQLite `BEGIN IMMEDIATE` transaction** as cash, positions, fills, and equity; publish immutable weights atomically before `RUNNING`; specified all 10 crash boundaries. | §6.4, §6.5, §10.2, §12.2 | Phase 6 | `tests/test_paper_trading_and_parity.py` (10 crash-boundary fault injections) | `Resolved in design` |
| **A-15** | Fundamental value-equality collapsing destroys consecutive equal quarters (`Q2 == Q3 = 110`); uppercase `fund_id`s invalid in case-sensitive Rust registry | Verified source (`registry.rs:L153-L230`) AND **live Probe 3** (`44/56` ok, sparse `91.0d` spacing, `%` units confirmed, `roe`/`total_debt`/`total_equity` unsupported on `TTM`, **anonymous 8-quarter cap on both `n_bars=2000` and `5000`**, currency absent). | Corrected all 7 `fund_id`s to lowercase; banned value-equality collapsing; use `FQ` for balance-sheet/ROE metrics; divide `%` metrics by `100.0`; retain train-median/degraded fallback + coverage disclosure for 5Y spans exceeding 8 quarters. | §4.1, §9.6, §12.2, §15.2 | Phase 0, Phase 4 | `tests/test_live_tv_integration.py` (Probe 3), `scripts/phase0_probes.py`, `tests/test_ml_leakage_and_quant_features.py` | `Verified live` *(8-quarter cap & 3-TTM limitations)* |
| **A-16** | Overwriting cached Parquet files prevented genuine replay of saved historical runs | Confirmed Revision 2 stored hashes but replaced Parquet files in-place. | Added write-once content-addressed `data/snapshots/{ohlcv,fundamentals,calendar}/<sha256>.parquet` + SQLite `snapshot_refs` + safe `prune_unreferenced_snapshots` GC + Replay Original vs Re-run Latest UI flow. | §6.2, §6.4, §11.3, §12.2 | Phase 1, Phase 2 | `tests/test_tv_provider_and_cache.py`, `tests/test_web_engine_and_api.py` | `Resolved in design` |
| **A-17** | Pre-migration SQLite `runs` rows for `SPY` were assumed to be `SPY_5_years` despite `data/SPY.csv` existing | Confirmed both `Trading Strategies Backtesting System/SPY_5_years` (`1,254` rows) and `data/SPY.csv` (`1,325` rows) exist with differing prices and overlapping discovery. | Tag pre-migration rows `provider="legacy_unknown"`, `canonical_symbol=None`, `snapshot_sha256=None`; preserve metrics/equity read-only; prompt explicit dataset choice on re-run. | §6.4, §11.1 | Phase 2 | `tests/test_web_engine_and_api.py` | `Resolved in design` |
| **A-18** | Corporate-action full refresh could silently truncate a 50,000-bar intraday cache to 15,000 bars; 12-char hash overclaimed as mathematically collision-free | Confirmed server-capped full refresh risk and hash-collision overclaim in Revision 2. | Validate complete replacement before swapping `.meta.json` pointer; preserve original 50k immutable snapshot untouched, isolate truncated refresh, handle all 10 corporate-action edge cases, and enforce full logical-key equality inside `.meta.json` alongside SHA-256 content hashes. | §6.1, §9.1, §11.3, §12.2 | Phase 1 | `tests/test_tv_provider_and_cache.py` | `Resolved in design` |
| **A-19** | Blanket ML perturbation rule ignored legitimate `Val` early-stopping and `Tune` HPO sensitivity; `test_v2_features.py:L81` expects `+5` excluded vs `+15` under 3-boundary purge | Confirmed in `[torch_models.py](../../Market_Regime_Prediction/torch_models.py)`, `[hpo.py](../../Market_Regime_Prediction/hpo.py)`, and `[test_v2_features.py:L81](../../tests/test_v2_features.py#L81)`. | Adopted exact partition-specific perturbation invariance rules (`Val`, `Tune`, `Sealed Test`), timestamp-aware horizon purging, and explicit versioned `split_policy="purged_v2"` (default, `+15` excluded at `H=5`) vs opt-in `split_policy="legacy_v1"` (for legacy regression suites only). | §9.4, §12.2 | Phase 4 | `tests/test_ml_leakage_and_quant_features.py`, `tests/test_v2_features.py` | `Resolved in design` |
| **A-20** | Unclear lookback defaults across all 7 intervals, conflation of approximate bar counts vs exact trading sessions, and Phase 1 forward dependency on Phase 3 `market_calendar.py` | Confirmed Phase 1 cache freshness & `CoverageReport` depend on daily trading calendars. | Moved daily `market_calendar.py` into Phase 1 (extended to intraday/weekly/mixed-market in Phase 3); explicitly specified defaults for all 7 intervals (`1m`..`1W`) and distinguished exact `exchange_date` trading-session windows from nominal bar-count approximations. | §8, §9.3, §9.5 | Phase 1, Phase 3, Phase 4 | `tests/test_tv_provider_and_cache.py`, `tests/test_intraday_and_calendar.py` | `Resolved in design` |
| **A-21** | `subscribe_bars` lacks `adjustment` and `session_type`, so live WS alone cannot emit `Extended`/`PreMarket`/`PostMarket` or dividend-adjusted bars | Confirmed in `tradingview-rs/crates/tradingview-py/src/client.rs#L612-L615`: `subscribe_bars` does not pass `adjustment`/`session_type`. | Delivered working application-level operational path on unpatched `5794fe4a` via calendar-aligned `get_historical(..., session_type=..., adjustment=..., drop_incomplete_last_bar=True)` polling for extended sessions + session-rollover corporate-action sync for `Dividends`-warmed regular sessions; documented exact ~15-LOC upstream `subscribe_bars` patch required for native sub-second WS extended-hours streaming. | §4.2, §10.1, §14, §15.3 | Phase 5, Phase 6 | `tests/test_live_streaming.py`, `tests/test_paper_trading_and_parity.py` | `Requires targeted upstream change` |
| **A-22** | Live bootstrap assumed 100 bars; missing reconciliation buffering, `last_bar_complete=None` handling, and unsafe hard-timeout bar execution | Confirmed in `tradingview-rs/crates/tradingview-py/src/client.rs#L615` (`100` is merely requested, not guaranteed delivered). | Establish `bootstrap_cutoff_ts` via `get_historical(..., n_bars=5, drop_incomplete_last_bar=True)`; buffer callbacks in bounded `reconcile_buffer` during `BACKFILLING`; retry verification when `last_bar_complete is None` and log `UNCONFIRMED_BAR_SKIPPED` if unresolved (**hard timeout never authorizes execution**). | §10.1, §12.2 | Phase 5 | `tests/test_live_streaming.py` | `Resolved in design` |
| **A-23** | `StressMonteCarloPanel.tsx`, `FrictionStressRequest`, and `stress.py` omit `open` prices and execution config, breaking `next_bar_open` friction stress | Confirmed in `[StressMonteCarloPanel.tsx:L108-L112](../../web/frontend/src/components/StressMonteCarloPanel.tsx#L108-L112)`, `[schemas.py:L117-L124](../../web/backend/schemas.py#L117-L124)`, and `[stress.py:L270-L284](../../Trading%20Strategies%20Backtesting%20System/stress.py#L270-L284)`. | Extended `FrictionStressRequest`, frontend sender, and `stress.py` to carry `open`, `timestamp`, `execution_mode`, `annualization_factor`, `fractional_qty_allowed`, and `fallback_half_spread_bps` (returning `422` if `next_bar_open` omits `open`); added overnight-gap tests across all consumers. | §6.3, §10.3, §12.2 | Phase 6 | `tests/test_paper_trading_and_parity.py` | `Resolved in design` |
| **A-24** | Original 18F `macro` & 24F `full_quant` feature schemas were altered (operating margin / FCF yield / different macro features / removed `full_quant -> macro` fallback) | Confirmed by comparing verbatim V1 plan (`transcript_full.jsonl:L109`) against Revision 2. | Restored exact 4 macro features (`macro_high_impact_today`, `macro_days_to_next_high`, `macro_days_since_high`, `macro_surprise_ewm`) and exact 6 fundamental features (`fund_rev_yoy`, `fund_earnings_yield`, `fund_net_margin`, `fund_roe`, `fund_debt_to_equity`, `fund_fcf_margin`), exact 18F/24F matrix widths, default `full_quant -> macro` fallback, and full 24-feature dictionary while retaining all Revision 2 PIT & normalization safeguards. | §9.6, §12.2, Matrix B | Phase 4 | `tests/test_ml_leakage_and_quant_features.py` | `Resolved in design` |
| **A-25** | Omitted original CLI flags, crypto `Unadjusted` fallback, `Drop Incomplete Bar` UI toggle, `DataPipeline` `MultiIndex`, `.env.example`, `ProData -> Data` auth-preserving fallback, and Phase 7 6-symbol prefetch | Confirmed by comparing verbatim V1 plan against Revision 2. | Restored every item across Phases 1, 2, 4, and 7 with dedicated tests and separate live prefetch verification. | §7, §8, §12.4, Matrix B | Phase 1, Phase 2, Phase 4, Phase 7 | `tests/test_tv_provider_and_cache.py`, `tests/test_web_engine_and_api.py`, Phase 7 prefetch script | `Resolved in design` |
| **A-26** | Omitted live/paper requirements (`DELETE` endpoint, `Flatten & Stop`, `subscribe_paper` over shared `WS /api/live/ws`, 15s grace, BUY/SELL markers, watchlist, StrictMode WS, root `ErrorBoundary`) | Confirmed by comparing verbatim V1 plan against Revision 2; confirmed missing `ErrorBoundary` in `[main.tsx:L1-L11](../../web/frontend/src/main.tsx#L1-L11)`. | Restored every live WS, paper control, UI component, and StrictMode/ErrorBoundary safeguard across Phases 2, 5, and 6 (retaining SSE as additive transport). | §6.4, §7, §8, §10, Matrix B | Phase 2, Phase 5, Phase 6 | `tests/test_live_streaming.py`, `tests/test_paper_trading_and_parity.py`, `tests/e2e_browser/test_workbench_browser.py` | `Resolved in design` |
| **A-27** | Omitted backend/test safeguards (duplicate portfolio `run_ids`, `allow_inf_nan=False`, `serve_spa` containment, `test_async_run_lifecycle` temp DB isolation) | Confirmed in `web/backend/app.py`, `web/backend/schemas.py`, and `tests/test_web_engine_and_api.py` (`test_api_validation.py` does NOT exist). | Restored every safeguard in Phase 2 with dedicated negative tests inside `tests/test_web_engine_and_api.py` (or a new Phase 2 test file if split). | §6.3, §8, §12.2, Matrix B | Phase 2 | `tests/test_web_engine_and_api.py` | `Deferred to Phase 2` |
| **A-28** | Raw file copy of WAL-mode `runs.db` can drop committed WAL frames | Confirmed `PRAGMA journal_mode=WAL` in `[history.py:L24](../../web/backend/history.py#L24)`. | Mandated atomic `sqlite3.Connection.backup()` + `PRAGMA integrity_check` under `db_migration.lock` before every migration + verified restore test on uncheckpointed WAL DB. | §8, §11.2, §12.2 | Phase 2 | `tests/test_web_engine_and_api.py` | `Resolved in design` |
| **A-29** | Multi-worker Uvicorn with lock-owning live worker produces intermittent `503` responses | Confirmed random worker HTTP routing conflicts with single-owner live state. | Adopted deterministic single-worker (`--workers 1`) local-first architecture with fail-fast startup lock `live_owner.lock` (plus `QUANT_DISABLE_LIVE_TRADING=1` opt-out for multi-worker historical-only mode). | §5, §8, §13.2 | Phase 5 | `tests/test_live_streaming.py` | `Resolved in design` |
| **A-30** | Test discovery miscounted suites (`challenge_m1..4_harness.py` & `stress_test_challenger2.py` missed by `test_*.py`) and assumed unverified 225 green tests | Verified all 5 standalone harnesses plus `tests/e2e/run_tests.py` (`89` methods) and top-level `tests/test_*.py` in repo. | Added unified `scripts/run_all_tests.py` running top-level unit/API (`excluding tests/e2e/`), 89 E2E tests, and all 5 standalone harnesses separately without double-counting; explicitly removed any claim that unrun tests pass. | §8, §12.1 | Phase 0, Phase 7 | `scripts/run_all_tests.py` | `Resolved in design` |
| **A-31** | TypeScript build alone does not verify interactive UI, WebSockets, StrictMode, or reload behavior | Confirmed `npm run build` checks compilation only. | Added mandatory 16-scenario Playwright browser acceptance test suite (`tests/e2e_browser/test_workbench_browser.py`) covering every UI/WS/paper/reload workflow. | §8, §12.3 | Phase 0 (tooling), Phase 7 | `tests/e2e_browser/test_workbench_browser.py` | `Resolved in design` |
| **A-32** | Plan asked whether `5794fe4a` was pushed despite cached `origin/main` already matching `5794fe4a` | Confirmed live in Phase 0 Probe 1: `git ls-remote` matches `5794fe4a` on both `jasonpham2002` and `vnquants` GitHub remotes, AND clean-venv `pip install` from `vnquants/tradingview-rs.git@5794fe4a` succeeded natively! | Removed obsolete question; pinned exact Git URL in `requirements-migration-phase0.txt` with local wheel fallback documented. | §8, §15.1, §15.2 | Phase 0 | Phase 0 Probe 1 | `Verified live` |
| **F-01** | Unsafe default unified test runner imported `app.py` against real `data/runs.db*` | Confirmed `RunHistoryStore()` runs at import time (`web/backend/history.py:L11,L17-L74`). | Refactored `scripts/run_all_tests.py` to isolate existing suites in `git archive` temp workspaces with SHA-256-verified copied CSVs and refuse `--no-isolate` when `data/runs.db*` exists. | §8, §12.1 | Phase 0 | `tests/test_runner_safety.py` | `Implemented` (`Verified at runtime`) |
| **F-02** | Minimal live smoke coverage across Probes 3, 4, 5A, 5B | Expanded via `scripts/phase0_probes.py` & `tests/test_live_tv_integration.py` covering full 56-call fundamentals, 1Y/5Y/chunked calendar, 28-call 7-interval `ProData`/`Data` + adj/sessions/early-close/drop/polling, `hl=0`/`hl=1` search, and 12s live quote+bar co-consumption. | Documented critical Probe 3 (8-quarter cap, 3 TTM errors), Probe 4 (~700-event truncation), Probe 5A (`Cboe One` feed), Probe 5B (50% dup quotes, 6 zero prices, `_trampoline.py` bug). | §4.1, §9.6, §14, §15.2 | Phase 0 | `scripts/phase0_probes.py`, `tests/test_live_tv_integration.py` | `Verified live` |
| **F-03** | Invalid `0.0` ROC-AUC baselines recorded for 4F & 14F LogisticRegression | `LogisticRegression.evaluate()` omits ROC-AUC; checkpoint `0fd45694` used `ev.get('ROC-AUC', 0.0)`. | `scripts/capture_legacy_baseline.py` computes raw & smoothed ROC-AUC via `_roc_auc_np` + `sklearn` cross-check (`4F raw=0.856455`, `14F raw=0.875952`), records correction history & `profit_factor_status`. | §8, §12.2 | Phase 0 | `tests/test_legacy_regression_baselines.py` | `Implemented` (`Verified at runtime`) |
| **F-04** | Baseline A lacked automated enforcement & reproducible capture/verify scripts | Checkpoint tests checked only SHA-256, feature order, and 3 edge cases. | Added `scripts/capture_legacy_baseline.py`, `scripts/verify_legacy_baseline.py`, `tests/test_legacy_regression_baselines.py` enforcing 313 checks across both `.venv` and `.venv-tv-migration` (0 mismatches). | §8, §12.2 | Phase 0 | `scripts/verify_legacy_baseline.py`, `tests/test_legacy_regression_baselines.py` | `Implemented` (`Verified at runtime`) |
| **F-05** | Incomplete offline Probe 2 binding contracts & silent enum hashability probe | `test_tv_contract.py` swallowed `TypeError` and validated only 4 invalid kwargs. | Upgraded `tests/test_tv_contract.py` with exact empirical `TypeError` assertions on all 6 enums, `direct_url.json` provenance, broken-ABI vs missing separation, strict `validate_binding_call`/`validate_mock_return`, `SymbolInfo`, `HistoricalBatch`, `to_pandas()` without `polars`, 8 exceptions. | §4.1, §8, §12.2 | Phase 0 | `tests/test_tv_contract.py` | `Implemented` (`Verified at runtime`) |
| **F-06** | Missing strict Phase 0 verdict & runner exit-code safeguards | Optional skips returned exit `0` unconditionally. | Added `--strict-phase0`, preflight checks, timeout capture, recursive guard, incompatible-flag rejection, and strict mandatory-check verdict in `scripts/run_all_tests.py`. | §8, §12.1 | Phase 0 | `tests/test_runner_safety.py`, `--strict-phase0` run | `Implemented` (`Verified at runtime`) |
| **F-07** | Implementation plan body sections contradicted Phase 0 Amendment | Checklist, Matrix A/B, §10.3, §12, §14, §15 still had stale Rev 3 text. | Synchronized Phases 0–7, §4.1, §9.6, §10.1/10.3, §12.1–12.3, §14, §15, §16 Checklist, Matrix A (`A-08`/`A-15`/`A-27`/`A-32` + `F-01..F-08` + `P0-04..P0-06`), Matrix B, and repo-relative links. | Entire plan | Phase 0 | Plan consistency audit | `Resolved in design` |
| **F-08** | `symbol_search/v3` test still sent `hl=1` despite `hl=0` rule | Inconsistency between report and `tests/test_live_tv_integration.py`. | Updated `tests/test_live_tv_integration.py` & `scripts/phase0_probes.py` to test both `hl=0` (clean) and `hl=1` (`<em>` markup) across 5 queries and verify canonical pairs via live `get_historical`. | §4.1, §15.2 | Phase 0 | `tests/test_live_tv_integration.py` | `Verified live` |
| **P0-04** | `get_economic_calendar` ~681–702 event silent truncation | 1Y/5Y single calls stop after ~3.5 months (Probe 4). | Mandate `<= 60`-day / monthly chunked fetch with `id` deduplication in Phase 4 `macro_features.py`. | §4.1, §9.6, §14 R8 | Phase 4 | `tests/test_ml_leakage_and_quant_features.py` | `Deferred to Phase 4` |
| **P0-05** | `torch 2.16.0` macOS arm64 single-sample CPU LSTM primitive error | Reproduced identically on `nn.LSTM(b=1, eval, no_grad)`. | Pin `torch==2.15.0` in `requirements-migration-phase0.txt` and `.venv-tv-migration`. | §14 R14, §15.1 | Phase 0 | `scripts/run_all_tests.py --existing-only` | `Implemented` (`Verified at runtime`) |
| **P0-06** | `tradingview/_trampoline.py:L20` `sys.unraisablehook(exc)` `TypeError` | Observed live in Probe 5B when callback raises. | Wrap all Phase 5 callbacks in top-level `try/except Exception` handlers. | §4.1, §10.1, §14 R7 | Phase 5 | `tests/test_live_streaming.py` | `Deferred to Phase 5` |

---

## Traceability Matrix B — Original Scope Preservation (V1 Plan vs. Third Revision)

| Original Requirement | Original Behavior (V1 Plan) | Third-Revision Behavior | Preserved / Restored / Extended / Changed | Implementation Phase | Acceptance Test |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Complete `yfinance` replacement** | Replace `yfinance` across runtime, CLI, notebook, deps, docs; zero `yfinance` imports remaining. | Identical end-state + immutable `LEGACY:SPY_5Y` regression fixture and AST zero-`yfinance` guard in a clean `yfinance`-free venv. | `Preserved` | Phase 2, Phase 7 | `tests/test_no_yfinance_guard.py`, `scripts/run_all_tests.py` |
| **Historical OHLCV intervals** | `1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W` (blacklisting buggy `3h`). | All 7 intervals preserved verbatim; daily in Phase 1–2, intraday/weekly in Phase 3; `Interval.ThreeHours` explicitly blacklisted. | `Preserved` | Phase 1–3 | `tests/test_tv_contract.py`, `tests/test_intraday_and_calendar.py` |
| **Canonical `EXCHANGE:SYMBOL` resolution & autocomplete** | `symbol_search/v3` HTTP autocomplete + `SymbolSearchInput` resolving canonical tickers. | Preserved + full `InstrumentIdentity` metadata (exchange, base/quote, currency, tick, calendar), never conflating `BTC-USD` vs `BINANCE:BTCUSDT`, structured `AmbiguousSymbolError`. | `Extended` | Phase 1, Phase 2 | `tests/test_tv_provider_and_cache.py`, `tests/e2e_browser/test_workbench_browser.py` (#1) |
| **Symbol validation regex** | Allowed `/` in canonical symbol regex while API rejected path chars. | Reconciled cleanly: `/` rejected in both symbol resolver and Pydantic schemas (`^[A-Z0-9._-]{1,20}(:[A-Z0-9._!&^-]{1,24})?$`). *Justified bug fix preventing route ambiguity.* | `Changed` | Phase 1, Phase 2 | `tests/test_tv_provider_and_cache.py`, `tests/test_web_engine_and_api.py` |
| **Anonymous `ProData` default + `Data` fallback** | Default anonymous `DataServer.ProData`, fallback to `DataServer.Data`, optional `.env` `TV_AUTH_TOKEN`/`TV_COOKIES_JSON` (never in SQLite/UI). | Restored auth-preserving `ProData -> Data` fallback + cookie-to-token refresh creating fresh `TradingViewClient(auth_token=...)` + `.env.example` + `/api/health` reporting. | `Restored` | Phase 1, Phase 2 | `tests/test_tv_provider_and_cache.py`, `tests/test_web_engine_and_api.py` |
| **Adjustment, session & `Drop Incomplete Bar` controls** | `MarketAdjustment` (`dividends`/`splits`/`unadjusted`), crypto auto-fallback to `Unadjusted`, `SessionType` (`regular`/`extended`/`premarket`/`postmarket`), `Drop Incomplete Bar` UI toggle. | All restored verbatim across backend schemas, `tv_provider.py`, `ConfigSidebar.tsx`, and live/paper configs (with extended-hours polling transport in live mode). | `Restored` | Phase 1, Phase 2, Phase 3, Phase 5 | `tests/test_tv_provider_and_cache.py`, `tests/e2e_browser/test_workbench_browser.py` (#2–#4) |
| **Structured Parquet cache** | Local `data/{ohlcv,fundamentals,calendar}/` Parquet cache with metadata. | Extended with write-once content-addressed `data/snapshots/`, `fcntl.flock` cross-process locking, SHA-256 + logical-key verification, corporate-action 50k->15k protection, and `snapshot_refs` safe GC. | `Extended` | Phase 1, Phase 2 | `tests/test_tv_provider_and_cache.py` |
| **Asset-class-aware annualization** | Replaced hardcoded `252` using `390 / interval_minutes` for equities and `365` / `8,760` for crypto. | Extended to exact session-bar counts (`7×252=1,764` US equity `1h`, `2×252=504` `4h`, `252` `1D`, `52` `1W`, crypto `525,600`/`8,760`/`365`) + partial-bar/early-close handling across all 11 calculations. *Justified mathematical fix.* | `Extended` | Phase 1, Phase 3 | `tests/test_intraday_and_calendar.py` |
| **`DataPipeline` compatibility & multi-ticker output** | Preserve constructor (`ticker`/`tickers`, `intervals`/`interval`), `download_data(...)`, multi-ticker `MultiIndex` DataFrame, zero Volume `.ffill()`. | Fully restored across `pipeline.py`, legacy CSV/Parquet readers, and `TradingNotebook.ipynb`. | `Restored` | Phase 2 | `tests/test_web_engine_and_api.py`, `tests/test_tv_provider_and_cache.py` |
| **`scripts/fetch_data.py` CLI flags** | `--tickers`, `--intervals` (multi-value), `--interval`, `--start`, `--end`, `--adjustment`, `--session`, `--max-concurrency`, `--with-fundamentals`, `--with-calendar`, `--format`, **`--out-dir`**, `--force-refresh`, per-symbol batch errors. | Every CLI flag (including `--out-dir`!) and per-symbol `HistoricalBatch.failed` error report restored verbatim (OHLCV flags in Phase 2, `--with-fundamentals`/`--with-calendar` in Phase 4). | `Restored` | Phase 2, Phase 4 | `tests/test_web_engine_and_api.py`, `tests/test_ml_leakage_and_quant_features.py` |
| **ML `basic` (4F) & `extended` (14F) feature sets** | Existing 4-feature `basic` and 14-feature `extended` pipelines. | Preserved verbatim on `1D`, extended with explicit `lookback_mode` semantics for intraday intervals, `split_policy="purged_v2"` default, and `legacy_v1` for legacy regression baselines. | `Extended` | Phase 4 | `tests/test_ml_leakage_and_quant_features.py`, `tests/e2e/test_tier3..4` |
| **ML `macro` (18F) feature set** | 4 exact macro features: `macro_high_impact_today`, `macro_days_to_next_high`, `macro_days_since_high`, `macro_surprise_ewm`. | Restored exact 4 names, order, and 18F matrix width; enhanced with train-only per-`(country, indicator)` surprise scaling, strict `event_ts < decision_cutoff_ts`, simultaneous-event aggregation, and retrospective schedule disclosure. | `Restored` | Phase 4 | `tests/test_ml_leakage_and_quant_features.py` |
| **ML `full_quant` (24F) feature set & non-equity fallback** | 6 exact fundamental features (`fund_rev_yoy`, `fund_earnings_yield`, `fund_net_margin`, `fund_roe`, `fund_debt_to_equity`, `fund_fcf_margin`) from 7 financial series + automatic `full_quant -> macro` fallback for ETFs/crypto/indices. | Restored exact 6 features, 24F core matrix width, verified lowercase `fund_id`s (`total_revenue`, `earnings_per_share_diluted`, `net_margin`, `return_on_equity`, `free_cash_flow`, `total_debt`, `total_equity`), and default `full_quant -> macro` fallback; enhanced with value-independent period identity (`Q2==Q3` safe), split-only EPS price denominator, negative-equity & currency guards, and optional `include_missing_flags` / `fixed_width_imputed`. | `Restored` | Phase 4 | `tests/test_ml_leakage_and_quant_features.py` |
| **Shared multiplexed WebSocket (`WS /api/live/ws`) & 15s grace** | Single shared `WS /api/live/ws` multiplexing quotes, bars, and paper sessions (`subscribe_paper`), ref-counted upstream subs with 15-second unsubscribe grace period, Vite `ws: true`. | Restored verbatim + additive SSE fallback + callback-at-creation + mandatory companion 1,024-slot channel drain + 1-sub-per-symbol isolation + quote double-dispatch deduplication. | `Restored` | Phase 5, Phase 6 | `tests/test_live_streaming.py`, `tests/e2e_browser/test_workbench_browser.py` (#8–#10, #16) |
| **Paper-trading REST endpoints & controls** | `POST/GET /api/paper/sessions`, `GET /{id}`, `/pause`, `/resume`, `/flatten`, `/stop`, `/flatten-and-stop`, `DELETE /api/paper/sessions/{id}`. | Every endpoint restored verbatim (`POST /stop` refuses `409` on open position unless `flatten_on_stop=true`; `DELETE` refuses `409` on `RUNNING` OR open position with **no `?force=true` bypass** + artifact cleanup). | `Restored` | Phase 6 | `tests/test_paper_trading_and_parity.py`, `tests/e2e_browser/test_workbench_browser.py` (#12) |
| **SQLite paper-trading persistence & execution consistency** | Persistent SQLite paper sessions with frozen ML models and live quote execution. | Extended to single-transaction financial + `mutable_state_json` atomic commits, immutable checksummed `data/paper_models/`, 10 crash-recovery boundaries (default `PAUSED` on restart), `UNIQUE(session_id, bar_ts, side)`, and full `same_bar_close_legacy` / `next_bar_open` / `confirmed_close_live_quote` propagation through all 9 consumers (including `StressMonteCarloPanel` & `stress.py`). | `Extended` | Phase 6 | `tests/test_paper_trading_and_parity.py` |
| **Live dashboard UI (`LiveWatchlistBar` & `LivePaperView`)** | Persistent watchlist bar, live chart with BUY/SELL markers, KPIs (equity, cash, positions, realized/unrealized PnL, fees, signal, `P(Bull)`), live fill blotter, StrictMode-safe WS, root `ErrorBoundary`. | Every component, marker, KPI, StrictMode-safe `LiveWsClient`, and root `ErrorBoundary` restored verbatim. | `Restored` | Phase 2, Phase 5, Phase 6 | `tests/e2e_browser/test_workbench_browser.py` (#8–#16) |
| **All historical workbench views & replay** | `ConfigSidebar`, `TopBar`, `PriceSignalChart`, `EquityDrawdownCharts`, `TradeLogTable`, `ParameterSweepView`, `WalkForwardView`, `PortfolioBuilderView`, `HistoryCompareView`, `StressMonteCarloPanel`, `MlDiagnosticsPanel`. | All preserved & extended with intraday timestamps, interval-aware trade holding durations (`holding_bars`/`holding_hours`/`holding_days`), `open` price stress propagation, snapshot replay vs latest re-run, and PIT/coverage/feed-delay disclosures. | `Extended` | Phase 2, Phase 3, Phase 4, Phase 6 | `tests/e2e_browser/test_workbench_browser.py` (#1–#7, #14) |
| **Python / Pandas runtime environment** | V1 assumed `pandas 2.x` and proposed keeping/downgrading `pandas<3`. | Keeps installed Python `3.14.7` and `pandas 3.0.3` natively with `to_pandas()` (zero `polars`). *Justified: matches actual local venv without forcing a breaking downgrade.* | `Changed` | Phase 0 | `tests/test_tv_contract.py` (Probe 2) |
| **Deployment concurrency model** | Unspecified multi-worker live ownership (R2 used lock-owning worker causing intermittent `503`). | Explicit single-worker (`--workers 1`) local-first deployment with fail-fast `live_owner.lock` (`QUANT_DISABLE_LIVE_TRADING=1` opt-out for multi-worker historical-only mode). *Justified: eliminates intermittent 503s without adding distributed broker infrastructure.* | `Changed` | Phase 5 | `tests/test_live_streaming.py` |
| **Backend, SQLite & test safeguards** | Duplicate portfolio `run_ids` rejection, `allow_inf_nan=False`, hardened `serve_spa` containment, `test_async_run_lifecycle` temp DB isolation, `/api/health` feed delay & provider diagnostics, `.env.example`. | All restored verbatim + atomic WAL-safe `sqlite3.Connection.backup()` & `PRAGMA integrity_check` before SQLite migrations. | `Restored` | Phase 1, Phase 2 | `tests/test_web_engine_and_api.py` |
| **Dual regression baselines (A & B)** | User required re-baselining existing tests/data against freshly fetched TradingView data (still mocked in CI). | **Baseline A** (immutable `LEGACY:SPY_5Y`, `legacy_v1`, `tests/test_legacy_regression_baselines.py`, 313 checks) + **Baseline B** (primary migrated `AMEX:SPY` TradingView Parquet snapshot + `purged_v2`, deterministic mocked CI, no auto-regeneration). | `Preserved` | Phase 0 (A), Phase 2/4/7 (B) | `tests/test_legacy_regression_baselines.py`, Phase 2/4/7 Baseline B manifests |
| **FX calendar & session handling** | Support FX alongside equities and crypto. | Explicit `FX_24_5` Sunday 17:00 ET–Friday 17:00 ET session calendar (`1D=260` nominal vs exact session counts) in Phases 1 & 3. | `Extended` | Phase 1, Phase 3 | `tests/test_intraday_and_calendar.py` |
| **Phase 7 live dataset prefetch** | Prefetch `AMEX:SPY`, `NASDAQ:AAPL`, `NASDAQ:NVDA`, `NASDAQ:AMZN`, `NASDAQ:GOOGL`, `NASDAQ:TSLA` (`1D`, sample `1h`, applicable fundamentals, US economic calendar). | Restored verbatim and cleanly separated from deterministic offline CI with snapshot integrity verification. | `Restored` | Phase 7 | Phase 7 live prefetch verification script |
| **Comprehensive automated testing** | Unit, API, E2E, live smoke, and frontend build tests. | Extended with isolation-safe unified non-double-counting runner (`scripts/run_all_tests.py` with `--strict-phase0`, `tests/test_runner_safety.py`), strict binding contract & mock validator, single uninterrupted `>1,024`-event drain test + separate `5,000`-event sustained-load test + overflow recovery, 10 crash-boundary tests, and 16-scenario Playwright browser suite (dev `<StrictMode>` + built SPA). | `Extended` | Phase 0–7 | `scripts/run_all_tests.py`, `tests/test_runner_safety.py`, `tests/e2e_browser/test_workbench_browser.py` |
