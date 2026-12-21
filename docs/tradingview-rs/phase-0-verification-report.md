# Phase 0 Verification Report — Full `tradingview-rs` Migration (QuantBacktester)

> **Date:** 2026-12-20  
> **Scope:** Phase 0 ONLY (no Phase 1 production modules created; no production code modified; `tradingview-rs` kept strictly read-only; `v3` unchanged; no push/merge/PR).  
> **Supporting Artifacts:** [Amended Plan](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/tradingview_rs_migration_plan.md) · [Evidence Manifest](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/phase-0-evidence.json) · [Legacy Baselines](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/fixtures/legacy_baselines.json) · [Synthetic Fixtures](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/fixtures/synthetic_ohlcv.py) · [Migration Env Spec](file:///Users/jasonpham/PycharmProjects/QuantBacktester/requirements-migration-phase0.txt) · [Unified Runner](file:///Users/jasonpham/PycharmProjects/QuantBacktester/scripts/run_all_tests.py) · [Contract Tests](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/test_tv_contract.py) · [Live Smoke Suite](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/test_live_tv_integration.py)

---

## 1. Executive Summary & Phase 1 Recommendation

- **Recommendation:** **`NO-GO / BLOCKED` for Phase 1 start** until a Rust/CMake build toolchain (`rustc`, `cargo`, `cmake`) is installed on this host (or a prebuilt `tradingview-rs 0.4.7` macOS arm64 wheel compiled from `5794fe4a` is supplied) so **Probe 1** completes and **Probes 2 (runtime), 3, 4, 5A (WebSocket), and 5B** execute empirically.
- **What succeeded cleanly:**
  - Git isolation established on `codex/tradingview-rs-migration` from untouched `v3` (`5bd22a69`). **`VERIFIED — OFFLINE RUNTIME`**
  - Step 0B isolated pre-migration baseline executed on disposable copies (Workspaces A & B) with zero impact on real `data/runs.db*` or original CSVs. **`VERIFIED — OFFLINE RUNTIME`**
  - Step 0C verified both `SPY` dataset SHA-256 hashes, proved `data/SPY.csv` overrides `SPY_5_years` causing `1/136` unit-test failure in Workspace A (`136/136` pass in Workspace B), and froze exact 4F/14F ordered features + edge cases (`flat rsi_14=0.0`, `zero volume_ratio=0.0`, `flat vol_regime=0.0`). **`VERIFIED — OFFLINE RUNTIME`**
  - Clean Step 0D `.venv-tv-migration` (CPython `3.14.7`, `pandas 3.0.3`, `include-system-site-packages = false`, **zero `polars`**) installed all non-Rust wheels natively (`pyarrow 26.0.1`, `exchange-calendars 4.13.4`, `playwright 1.66.1`, `maturin 1.16.0`, `httpx 0.29.0`, `websockets 17.4`, `torch 2.16.0`, `scikit-learn 1.10.0`, `xgboost 3.4.1`, `lightgbm 4.7.0`, `fastapi 0.168.3`). **`VERIFIED — OFFLINE RUNTIME`**
  - Remote Git commit `5794fe4a6f0cfc94383d588f59a389b2ab193389` verified reachable on both `jasonpham2002/tradingview-rs` and `vnquants/tradingview-rs`; PyPI and crates.io latest confirmed at `0.4.5`. **`VERIFIED — LIVE`**
  - Live `symbol_search/v3` probe passed across equity (`SPY`, `AAPL`), crypto (`BTCUSD`, `BTCUSDT`), and FX (`EURUSD`), revealing two critical implementation details (`hl=0` avoids `<em>` tags; `source_id`/`prefix` holds canonical exchange prefixes such as `FX_IDC`, `COINBASE`, `BINANCE`). **`VERIFIED — LIVE`**
  - Offline source-level binding contracts & Legacy Baseline A tests passed `10/10` (`5` runtime `tradingview` tests skipped cleanly as `BLOCKED`). **`VERIFIED — OFFLINE RUNTIME`**
- **What is blocked:** `rustc`, `cargo`, `rustup`, and `cmake` are absent on this host, so `tradingview-rs 0.4.7` cannot be compiled from `/tmp/tv_rs_build_src` (normal `maturin build` exited `1`: `Cargo metadata failed. Do you have cargo in your PATH?`). PyPI/crates.io only publish `0.4.5`, which lacks required `0.4.6`/`0.4.7` APIs. **`BLOCKED`**

---

## 2. Migration Branch, Base Branch & Exact Base Commit

- **Active Migration Branch:** `codex/tradingview-rs-migration` **`VERIFIED — OFFLINE RUNTIME`**
- **Base Branch:** `v3` (unchanged; remote tracking `origin/v3`) **`VERIFIED — OFFLINE RUNTIME`**
- **Exact Base Commit:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (`Add ensemble classifiers, PureMLStrategy, and updated README docs`) **`VERIFIED — OFFLINE RUNTIME`**
- **QuantBacktester Origin:** `https://github.com/jasonpham2002/DATA-3401-Honors-Project.git` **`VERIFIED — OFFLINE RUNTIME`**
- **Push / Merge / PR:** None performed.

---

## 3. Both Repository Commit Hashes & Upstream Version Verification

| Repository | Path | Branch | Exact Commit SHA | Core / Binding Version | Working Tree |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **QuantBacktester** | `/Users/jasonpham/PycharmProjects/QuantBacktester` | `codex/tradingview-rs-migration` (from `v3`) | Base `5bd22a699ab1e949c88b849160f8eb82bbf6f612` | N/A | Clean pre-Phase 0; only Phase 0 files post-edit (**`VERIFIED — OFFLINE RUNTIME`**) |
| **`tradingview-rs`** | `/Users/jasonpham/tradingview-rs/tradingview-rs` | `main` | `5794fe4a6f0cfc94383d588f59a389b2ab193389` | Core `0.5.0` ([Cargo.toml:L4](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview/Cargo.toml#L4)); Python `0.4.7` ([Cargo.toml:L3](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview-py/Cargo.toml#L3), [pyproject.toml:L7](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview-py/pyproject.toml#L7)) | Clean, strictly read-only (**`VERIFIED — SOURCE`**) |

- Remote `tradingview-rs` check (`git ls-remote`, **`VERIFIED — LIVE`**):
  - `https://github.com/jasonpham2002/tradingview-rs.git` `HEAD` / `refs/heads/main` = `5794fe4a6f0cfc94383d588f59a389b2ab193389`
  - `https://github.com/vnquants/tradingview-rs.git` `HEAD` / `refs/heads/main` = `5794fe4a6f0cfc94383d588f59a389b2ab193389` (`refs/tags/v0.4.5` = `205773565f8292341108559b32916659aeb4cb41`)
  - PyPI latest = `0.4.5`; crates.io `max_version` = `0.4.5`.

---

## 4. Initial & Final Git Status, Untracked Files & Worktrees

- **Initial QuantBacktester status:** `## v3...origin/v3` at `5bd22a69` — zero staged/unstaged tracked changes. Existing ignored/untracked local items: `Trading Strategies Backtesting System/SPY_5_years`, `data/{SPY,AAPL,NVDA,AMZN,GOOGL,TSLA}.csv`, `data/runs.db*`, `.venv/`, `web/frontend/node_modules/`, `web/frontend/dist/`, `AGENTS.md`, `PROJECT.md`, `TEST_INFRA.md`, `TEST_READY.md`, `.agents/`, `.idea/`, `skills/`, `2026-FALL_2268-DATA-3401-001.pdf`. **`VERIFIED — OFFLINE RUNTIME`**
- **Registered QuantBacktester worktrees:**
  - `/Users/jasonpham/PycharmProjects/QuantBacktester` (`5bd22a6 [v3]` -> switched to `codex/tradingview-rs-migration`)
  - `/Users/jasonpham/.gemini/antigravity/worktrees/DATA-3401-Honors-Project/project_status_review` (`acfe384 [project_status_review]`, untouched)
- **Upstream `tradingview-rs` status (initial & final):** `## main...origin/main` at `5794fe4a` — completely clean, zero modifications, single worktree. **`VERIFIED — OFFLINE RUNTIME`**
- **Final QuantBacktester branch:** `codex/tradingview-rs-migration` (see Section 25 / commit summary in chat for final commit SHA; zero untracked datasets, DBs, `.venv-tv-migration/`, or wheels staged).

---

## 5. Created & Modified Files (Phase 0 Only)

| File | Action | Purpose |
| :--- | :---: | :--- |
| [`.gitignore`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/.gitignore) | Modified | Narrow Phase 0 exclusions only: `.venv-tv-migration/`, `wheels/`, `.phase0-tmp/`. |
| [`requirements-migration-phase0.txt`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/requirements-migration-phase0.txt) | Created | Reproducible pinned Phase 0 non-Rust migration environment spec (documents blocked `tradingview-rs` `5794fe4a` pin; leaves `requirements.txt` untouched). |
| [`tests/fixtures/synthetic_ohlcv.py`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/fixtures/synthetic_ohlcv.py) | Created | Deterministic synthetic daily, intraday (`7` bars/session), 24/7 crypto, dividend-shift, flat-price, zero-volume, and `Q2==Q3` equal-quarter fundamental fixtures. |
| [`tests/fixtures/legacy_baselines.json`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/fixtures/legacy_baselines.json) | Created | Immutable `LEGACY:SPY_5Y` + `data/SPY.csv` hashes, overlap stats, ordered 4F/14F features, edge cases, splits, and deterministic strategy/LR baselines. |
| [`tests/test_tv_contract.py`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/test_tv_contract.py) | Created | Probe 2 offline suite: source-level contract tests (`5794fe4a`), mock validators, Legacy Baseline A checks, and runtime checks (cleanly skipped as `BLOCKED` until wheel exists). |
| [`tests/test_live_tv_integration.py`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/test_live_tv_integration.py) | Created | Opt-in `LIVE_TV_TESTS=1` smoke suite (`symbol_search/v3` HTTP test passing; binding probes cleanly skipped as `BLOCKED`). |
| [`scripts/run_all_tests.py`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/scripts/run_all_tests.py) | Created | Unified non-double-counting runner separating existing unit/API, Phase 0 offline, 4-tier E2E, 5 standalone harnesses, and opt-in live tests. |
| [`docs/tradingview-rs/tradingview_rs_migration_plan.md`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/tradingview_rs_migration_plan.md) | Created | Version-controlled copy of Revision 3 + controlled Phase 0 Amendment (original brain artifact preserved untouched). |
| [`docs/tradingview-rs/phase-0-evidence.json`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/phase-0-evidence.json) | Created | Compact structured evidence manifest (Steps 0A–0E, hashes, Probe 1–5B results). |
| [`docs/tradingview-rs/phase-0-verification-report.md`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/phase-0-verification-report.md) | Created | This 26-section Phase 0 Verification Report. |

Zero Phase 1 production modules (`tv_provider.py`, `tv_cache.py`, `tv_symbols.py`, `market_calendar.py`) and zero existing production source files (`pipeline.py`, `engine.py`, `backtester.py`, `preprocessing_pipeline.py`, `web/`) were created or modified. **`VERIFIED — OFFLINE RUNTIME`**

---

## 6. Original & Migration Dependency Environments

| Item | Original `.venv` (Untouched) | Clean `.venv-tv-migration` (Step 0D) |
| :--- | :--- | :--- |
| **Python / Arch** | CPython `3.14.7`, `arm64`, `macOS-26.5.1` | CPython `3.14.7`, `arm64`, `macOS-26.5.1` |
| **Creation Path** | Stale `DATA-3401-Honors-Project/.venv` | `/Users/jasonpham/PycharmProjects/QuantBacktester/.venv-tv-migration` |
| **`include-system-site-packages`** | `true` (contaminated) | **`false`** (clean) |
| **Core Stack** | `numpy 2.5.1`, `pandas 3.0.3`, `torch 2.15.0`, `scikit-learn 1.9.0`, `xgboost 3.4.1`, `lightgbm 4.7.0`, `matplotlib 3.11.0`, `yfinance 1.7.0`, `duckdb 1.5.4` | `numpy 2.5.5`, `pandas 3.0.3`, `torch 2.16.0`, `scikit-learn 1.10.0`, `xgboost 3.4.1`, `lightgbm 4.7.0`, `matplotlib 3.11.2`, `yfinance 1.9.0` (temp retained) |
| **Web / IO / Test** | `fastapi 0.166.0`, `uvicorn 0.56.0`, `pydantic 2.14.4`, `httpx 0.28.1`, `websockets 17.1`, `python-dotenv 1.2.4` | `fastapi 0.168.3`, `uvicorn 0.58.0`, `pydantic 2.14.4`, `httpx 0.29.0`, `websockets 17.4`, `python-dotenv 1.2.4`, **`pyarrow 26.0.1`**, **`exchange-calendars 4.13.4`**, **`playwright 1.66.1`**, **`maturin 1.16.0`** |
| **`polars`** | NOT INSTALLED | NOT INSTALLED (**`VERIFIED — OFFLINE RUNTIME`**) |
| **`tradingview-rs`** | NOT INSTALLED | NOT INSTALLED (**`BLOCKED`** — missing `rustc`, `cargo`, `cmake`) |
| **Host Build Tools** | `clang` (Apple clang 21.0.0), `gcc`, `perl`, `uv`, `node v26.15.0`, `npm 11.21.3` present; **`rustc`, `cargo`, `maturin` (global), `rustup`, `cmake` NOT FOUND** (**`VERIFIED — OFFLINE RUNTIME`**) | Same |

- **SQLite `data/runs.db` Copy Inspection (Never Opened Original Directly):** `journal_mode=wal`, `runs=79` rows (`AAPL: 1`, `NVDA: 16`, `SPY: 62`), `jobs=50` rows, `PRAGMA integrity_check=ok`. **`VERIFIED — OFFLINE RUNTIME`**
- **Note on existing `requirements.txt`:** `requirements.txt` omits `duckdb` (currently used as Parquet fallback), `httpx`, `python-dotenv`, `websockets`, `pyarrow`, `exchange-calendars`, and `tradingview-rs`. `web/frontend/package.json` uses React `19.0.0`, Vite `6.0.5`, TypeScript `5.7.2`, Lightweight Charts `5.0.0`. **`VERIFIED — SOURCE`**
- **Playwright Browser Binaries:** `~/Library/Caches/ms-playwright` already holds `chromium-1254`, `chromium_headless_shell-1254`, and `ffmpeg-1013`. **`VERIFIED — OFFLINE RUNTIME`**

---

## 7. Exact Tested Build & Installation Procedures

1. Clean venv creation (**succeeded**):
   `/Library/Frameworks/Python.framework/Versions/3.14/bin/python3.14 -m venv /Users/jasonpham/PycharmProjects/QuantBacktester/.venv-tv-migration`
2. Non-Rust dependency install (**succeeded**, exit `0`, 36s, **zero `polars`**):
   `.venv-tv-migration/bin/python -m pip install "numpy>=2.0.0" "pandas==3.0.3" "matplotlib>=3.8.0" "yfinance>=0.2.40" "torch>=2.2.0" "scikit-learn>=1.5.0" "xgboost>=2.1.0" "lightgbm>=4.5.0" "fastapi>=0.115.0" "uvicorn[standard]>=0.32.0" "pydantic>=2.9.0" pyarrow httpx python-dotenv websockets exchange-calendars playwright maturin`
3. Disposable upstream copy (**succeeded**):
   `cp -R /Users/jasonpham/tradingview-rs/tradingview-rs /tmp/tv_rs_build_src && rm -rf /tmp/tv_rs_build_src/.git`
4. Normal supported wheel build WITHOUT `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1` (**`BLOCKED`**, exit `1`):
   `.venv-tv-migration/bin/maturin build --release --manifest-path /tmp/tv_rs_build_src/crates/tradingview-py/Cargo.toml --out /tmp/tv_wheels`
   Stderr: `Cargo metadata failed. Do you have cargo in your PATH? No such file or directory (os error 2)`.
   *(Not retried with `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1` because the failure is missing `cargo`/`rustc`/`cmake`, not a PyO3 version gate.)*

---

## 8. Wheel Provenance, Dependency Pin & SHA-256 Checksums

- **Target Git Pin:** `tradingview-rs @ git+https://github.com/vnquants/tradingview-rs.git@5794fe4a6f0cfc94383d588f59a389b2ab193389#subdirectory=crates/tradingview-py` (also reachable on `jasonpham2002/tradingview-rs`). **`VERIFIED — LIVE`**
- **Built Wheel Filename / SHA-256:** `None` — **`BLOCKED`** (no Rust/CMake toolchain on host).
- **CI/Portability Note:** Upstream [python-wheels.yml](file:///Users/jasonpham/tradingview-rs/tradingview-rs/.github/workflows/python-wheels.yml#L1-L180) confirms macOS arm64 builds use `MACOSX_DEPLOYMENT_TARGET=11.0`, Linux uses `manylinux_2_28` + `clang-devel` (`btls-sys` bindgen), Windows uses NASM, and BoringSSL/`wreq` requires **CMake + Perl + Clang/GCC**. Linux CI and Windows builds are **`NOT TESTED`**.

---

## 9. Original Test Inventory & Pre-Migration Results (Step 0B / Probe 6)

Executed **first** in disposable `git archive v3` copies with copied untracked CSVs (zero symlinks/hardlinks, zero `runs.db*` copied, original `.venv` read-only, `PYTHONDONTWRITEBYTECODE=1`, `MPLBACKEND=Agg`). **Note:** `tests/test_api_validation.py` does NOT exist in the repo; actual discovery yields **10** top-level `tests/test_*.py` files = **`136`** tests (not double-counting `tests/e2e/`).

| Suite | Workspace A (Original Discovery; `data/SPY.csv` overrides `SPY_5_years`) | Workspace B (Controlled `SPY_5_years`; `data/SPY.csv` omitted) | Classification |
| :--- | :--- | :--- | :--- |
| **Top-level Unit & API (`10` files, `136` discovered)** | exit `1` · `136` exec · **`135` pass, `1` fail**, `0` err, `0` skip (`12.49s` inner / `24.81s` total). Failure: `test_run_backtest_macrossover_spy_baseline` (`0.1421 != 0.1854` due to `data/SPY.csv` override!) | exit `0` · `136` exec · **`136` pass, `0` fail**, `0` err, `0` skip (`12.91s` inner / `22.88s` total) | **`VERIFIED — OFFLINE RUNTIME`** |
| **4-Tier E2E (`tests/e2e/run_tests.py`)** | exit `0` · **`89/89` pass**, `0` skip, `0` fail, `0` err (`1.455s` inner / `10.25s` total) | exit `0` · **`89/89` pass**, `0` skip, `0` fail, `0` err (`1.452s` inner / `2.66s` total) | **`VERIFIED — OFFLINE RUNTIME`** |
| **Disposable `data/runs.db` created?** | **`True`** (proves import-time `RunHistoryStore()` + `test_async_run_lifecycle` writes `runs.db`!) | **`True`** | **`VERIFIED — OFFLINE RUNTIME`** |

Per-file top-level counts (identical in A & B): `test_adversarial_m2_challenger3.py` (`14`), `test_adversarial_m2_challenger4.py` (`9`), `test_adversarial_m3_challenger.py` (`11`), `test_adversarial_m4_challenger.py` (`14`), `test_ml_ensembles_and_pure_ml.py` (`5`), `test_stress_m2_challenger2.py` (`29`), `test_stress_m3_challenger2.py` (`25`), `test_v2_features.py` (`7`), `test_v3_features.py` (`9`), `test_web_engine_and_api.py` (`13`). Total = `136` (`136 + 89 = 225` total unittest methods).

---

## 10. Separate Phase 0 Test Inventory & Results

| Suite | Environment | Result | Status |
| :--- | :--- | :--- | :--- |
| `scripts/run_all_tests.py --phase0-only` (`tests/test_tv_contract.py`) | `.venv-tv-migration` (offline, zero `LIVE_TV_TESTS`) | exit `0` · `15` discovered · **`10` passed**, `0` failed, `0` errors, **`5` skipped** (`BLOCKED: tradingview-rs 0.4.7 wheel not installed`) | **`VERIFIED — OFFLINE RUNTIME`** (5 runtime tests **`BLOCKED`**) |
| `LIVE_TV_TESTS=1 unittest tests/test_live_tv_integration.py -v` | `.venv-tv-migration` (network) | exit `0` · `5` discovered · **`1` passed** (`symbol_search/v3`), `0` failed, `0` errors, **`4` skipped** (`BLOCKED: tradingview-rs 0.4.7 wheel not installed`) | **`VERIFIED — LIVE`** (4 binding probes **`BLOCKED`**) |

*(Note: initial `test_tv_contract.py` run failed 1 test on a multiline Rust `m.add(\n "IncompleteHistoryError", ...)` formatting match; regex fixed and re-verified cleanly `10/10` pass.)*

---

## 11. Individual Standalone Harness Outcomes (Step 0B)

| Harness | Workspace A | Workspace B | Cause / Summary | Status |
| :--- | :--- | :--- | :--- | :--- |
| `tests/challenge_m1_harness.py` | exit `0` (`0.284s`) | exit `0` (`0.229s`) | `PASSED: ALL EMPIRICAL CHALLENGE CHECKS PASSED WITH 0 FAILURES!` | **`VERIFIED — OFFLINE RUNTIME`** |
| `tests/challenge_m2_harness.py` | exit `1` (`0.024s`) | exit `1` (`0.024s`) | **Pre-existing `SyntaxError`:** stray `"""` on line 3 closes module docstring prematurely, causing parser failure reported at line 383. | **`FAILED`** (pre-existing) |
| `tests/challenge_m3_harness.py` | exit `1` (`11.026s`) | exit `1` (`11.825s`) | **Pre-existing:** `18/19` passed; `test_16_spy_benchmark_metrics_thresholds` failed (`GRU ROC-AUC 0.8483 < 0.85`). | **`FAILED`** (pre-existing) |
| `tests/challenge_m4_harness.py` | exit `0` (`15.778s`) | exit `0` (`6.504s`) | `Ran 24 tests — OK` | **`VERIFIED — OFFLINE RUNTIME`** |
| `tests/stress_test_challenger2.py` | exit `0` (`0.343s`) | exit `0` (`0.252s`) | `Ran 27 tests — OK` | **`VERIFIED — OFFLINE RUNTIME`** |

---

## 12. Both SPY Dataset Identities, Checksums, Discovery & Overlap Comparison

| Property | `LEGACY:SPY_5Y` (`Trading Strategies Backtesting System/SPY_5_years`) | `data/SPY.csv` |
| :--- | :--- | :--- |
| **Bytes / SHA-256** | `115,777` · `b064ed66db2296ff6d4d8f1751c28d531bf955f110a57da26ea8821352d04237` (exact match!) | `122,043` · `2adb569c1a52751aa43799cd85ca427f2943af88ceb543102e9cf92e849ea248` (exact match!) |
| **Rows / Range / Header** | `1,254` rows · `2021-09-02..2026-09-01` · 3-row MultiIndex header (`Price`/`Ticker`/`Date`) | `1,325` rows · `2021-09-02..2026-12-11` · flat 1-row header |
| **TZ / Nulls / Dups** | Naive (`None`), `0` nulls, `0` duplicates | Naive (`None`), `0` nulls, `0` duplicates |
| **Discovery Precedence** | Loaded first into `found["SPY"]` (`engine.py:202-203`) | Overwrites `found["SPY"]` (`engine.py:205-218`) whenever present! |
| **Overlapping Comparison** | `1,254` overlapping dates (`2021-09-02..2026-09-01`): **ALL `1,254/1,254` Close prices differ** by nearly constant `0.2477%` (`ratio = 0.99752295`, min `$0.8406`, max `$1.9268`, mean `$1.2673`) consistent with a quarterly dividend back-adjustment shift between Sep and Dec 2026 fetches; `1` Volume cell differs. Full stats in [legacy_baselines.json](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/fixtures/legacy_baselines.json). **`VERIFIED — OFFLINE RUNTIME`** |

Other untracked cached CSVs inventoried (`AAPL`, `NVDA`, `AMZN`, `GOOGL`, `TSLA`) — hashes recorded in [phase-0-evidence.json](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/phase-0-evidence.json) and [legacy_baselines.json](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/fixtures/legacy_baselines.json).

---

## 13. Legacy Numerical Baselines, Ordered Features & Edge-Case Fixtures

Captured in [legacy_baselines.json](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/fixtures/legacy_baselines.json) (`atol=1e-10` raw floats, `1e-6` metrics; **`VERIFIED — OFFLINE RUNTIME`**):
- **`basic` (4F) exact order:** `['ret_5d', 'vol_20d', 'rsi_14', 'sma50_ratio']` (`clean_rows=1,200`, `2021-11-11..2026-08-25`).
- **`extended` (14F) exact order:** `['candle_body', 'intraday_range', 'volume_ratio', 'ret_1d', 'ret_5d', 'ret_10d', 'vol_10d', 'vol_20d', 'sma20_ratio', 'sma50_ratio', 'rsi_14', 'macd_norm', 'macd_hist_norm', 'vol_regime']` (matches [preprocessing_pipeline.py:L32-L43](file:///Users/jasonpham/PycharmProjects/QuantBacktester/Market_Regime_Prediction/preprocessing_pipeline.py#L32-L43)).
- **Edge cases preserved verbatim:** flat-price `rsi_14 = 0.0`, flat-price `vol_regime = 0.0`, all-zero `volume_ratio = 0.0`.
- **Splits (`LEGACY:SPY_5Y`):** `80/20` (`960/240`, always-bullish `80.83%`); `65/15/20` (`780/180/240`); 4-way HPO (`+5` excluded); 4-fold expanding WF-CV (`purge_gap=5`).
- **Deterministic Strategies & NumPy LR (`lr=0.05`, `epochs=3000`, `class_weight='balanced'`):**
  - `MACrossover(20,50)` 240d OOS: return `13.72%`, Sharpe `1.273`, MaxDD `-5.05%`, `2` trades (Buy & Hold `17.76%`).
  - `RSIMeanReversion(14,30,70)` 240d OOS: return `8.92%`, Sharpe `1.496`, MaxDD `-4.55%`, `2` trades.
  - `LR 4F + MLHybrid` (`thr=0.22, smooth=3`): acc `83.75%`, F1 `0.905`, hybrid return `16.96%`, Sharpe `1.541`, MaxDD `-4.47%`, `3` trades.
  - `LR 14F + MLHybrid` (`thr=0.30, smooth=3`): acc `85.42%`, F1 `0.914`, hybrid return `16.96%`, Sharpe `1.541`, MaxDD `-4.47%`, `3` trades.
  - Full 5Y `MACrossover(20,50)`: `SPY_5_years` = `18.54%` (Sharpe `0.362`), `data/SPY.csv` same 1,254 dates = `18.38%` (Sharpe `0.360`), `data/SPY.csv` full 1,325 dates = `14.21%` (explaining Workspace A's test failure!).

---

## 14. Primary TradingView Baseline B Capture, Verification & Freezing Procedure

1. **Capture (Phase 2 for daily OHLCV; Phase 4 for `purged_v2`/macro/fundamentals; Phase 7 final refresh):** Fetch `AMEX:SPY` (`1D`, `Dividends`, `Regular`, `drop_incomplete_last_bar=True`) using the actual migrated `tv_provider.py` + `tv_cache.py`, pinned to an explicit `[start_utc, end_utc]` window.
2. **Independent verification:** Validate OHLCV invariants, `CoverageReport == PROCEED` (or disclosed `WARN`), `pagination_stop`, exact `SymbolInfo` metadata, and cross-check representative closes against `LEGACY:SPY_5Y` / corporate-action factor shifts. Compute expected strategy/ML outputs independently using `purged_v2` splits (NOT auto-generated from the test under check!).
3. **Freezing & versioning:** Write immutable Parquet snapshot (`data/snapshots/ohlcv/<sha256>.parquet`) + compact fixture manifest (`tests/fixtures/tv_baseline_b_manifest.json`) recording `provider_version`, `data_server`, `interval`, `adjustment`, `session_type`, `date_range`, `snapshot_sha256`, `feature_schema_version`, `split_policy="purged_v2"`, expected metrics, and tolerances.
4. **Refresh rule:** Never auto-regenerate during CI tests; refresh only via explicit manual script bump when intentionally updating the benchmark window, classifying diffs strictly into (1) provider data, (2) adjustment/calendar, (3) feature calc, (4) leakage/split policy, or (5) implementation regression.

---

## 15. All Six Empirical Probe Reports

| Probe | Category | Chronological Order | Result | Key Evidence |
| :--- | :--- | :---: | :---: | :--- |
| **Probe 6** | Independent isolated baseline | **1st (Step 0B)** | **`VERIFIED — OFFLINE RUNTIME`** (2 pre-existing harness failures) | Workspace A: `135/136` unit, `89/89` E2E, `m1`/`m4`/`stress2` pass, `m2` SyntaxError, `m3` GRU `0.8483<0.85`. Workspace B: `136/136` unit. |
| **Probe 1** | Environment, wheel build & remote pin | 2nd (Step 0D) | **`BLOCKED`** (remote pin & non-Rust deps **`VERIFIED`**) | Remote `5794fe4a` reachable on both forks; PyPI/crates.io = `0.4.5`; `.venv-tv-migration` clean (`pyarrow 26.0.1`, `exchange-calendars 4.13.4`, `playwright 1.66.1`, zero `polars`). Local `maturin build` exited `1`: missing `cargo`/`rustc`/`cmake`. |
| **Probe 2** | Offline PyO3 contract & Pandas | 3rd (Step 0E) | Partial: Source **`VERIFIED — SOURCE`** (`10/10` pass); Runtime **`BLOCKED`** (`5` skipped) | Exact signatures, 8 `PaginationStop` literals, 8 exceptions, `ThreeHours->TwoHours`, double-dispatch, `lp_time` fallback verified in source; runtime `hash()` & `to_pandas()` wait for wheel. |
| **Probe 3** | Live fundamentals | 4th (`LIVE_TV_TESTS=1`) | **`BLOCKED`** | Cannot invoke `get_fundamental` without `0.4.7` wheel; synthetic `Q2==Q3` fixture verified offline. |
| **Probe 4** | Live economic calendar | 5th (`LIVE_TV_TESTS=1`) | **`BLOCKED`** | Cannot invoke `get_economic_calendar` without `0.4.7` wheel. |
| **Probe 5A** | Live historical, servers & search | 6th (`LIVE_TV_TESTS=1`) | `symbol_search/v3` **`VERIFIED — LIVE`**; WS/history **`BLOCKED`** | HTTP `200` across `SPY`, `AAPL`, `BTCUSD`, `BTCUSDT`, `EURUSD`; discovered `hl=0` and `source_id`/`prefix` canonical exchange mapping. |
| **Probe 5B** | Live WS subscription smoke | 7th (`LIVE_TV_TESTS=1`) | **`BLOCKED`** | Cannot invoke `subscribe_quotes`/`subscribe_bars` without `0.4.7` wheel; source defects verified in `websocket.rs` & `streaming.rs`. |

---

## 16. Corrected Binding Contract & Mock-Validation Matrix

- Verified directly against pinned `tradingview-rs @ 5794fe4a` (`__init__.pyi`, `_batch.py`, `client.rs`, `errors.rs`, `enums.rs`, `historical.rs`, `result.rs`, `streaming.rs`, `websocket.rs`, `symbol.rs`, `registry.rs`) via [`tests/test_tv_contract.py`](file:///Users/jasonpham/PycharmProjects/QuantBacktester/tests/test_tv_contract.py): **`VERIFIED — SOURCE`** (`runtime` portion **`BLOCKED`** until wheel installs).
- Confirmed: NO `timeout_secs` anywhere; `(symbol, exchange)` order on `get_historical` & `get_fundamental`; `get_historical_batch` `max_concurrency=4` returning `HistoricalBatch(dict)` with `.failed`; `get_economic_calendar(countries=..., min_importance=EconomicImportance.Medium)`; `subscribe_bars` default `Interval.OneMinute`, `callback=` pre-connect, `await stop()`, `1,024`-slot channels; exact 8 `PaginationStop` literals + `None`; all 8 exception registrations (including multiline `IncompleteHistoryError`); lowercase case-sensitive `fund_id` binary search; `assert_valid_pagination_stop` & `assert_valid_binding_kwargs` reject invented aliases/kwargs.
- **New source nuance:** ALL 6 PyO3 enums in [enums.rs](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview-py/src/models/enums.rs#L5-L401) use `#[pyclass(eq, eq_int, from_py_object)]` without `hash` (contradicting `__init__.pyi`'s `class ...(Enum)` notation for 4 of them); runtime `hash()` probe awaits wheel build.

---

## 17. Historical Depth, Server Tiers, Adjustment, Session & Symbol-Resolution Comparison

- **`symbol_search/v3` (`VERIFIED — LIVE`):**
  - `SPY` (`hl=0`) -> `symbol="SPY"`, `exchange="AMEX"`, `source_id="AMEX"`, `type="fund"`, `typespecs=["etf"]`, `currency_code="USD"`.
  - `AAPL` -> `NASDAQ:AAPL` (`type="stock"`, `currency_code="USD"`, `is_primary_listing`).
  - `BTCUSD` -> `BITSTAMP` / `CRYPTO` / `COINBASE` (`exchange="Coinbase"`, `source_id="COINBASE"`, `type="spot"`, `currency_code="USD"`).
  - `BTCUSDT` -> `BINANCE` / `OKX` / `BYBIT` (`source_id="BINANCE"`, `currency_code="USDT"`).
  - `EURUSD` -> `exchange="ICE"` / **`source_id="FX_IDC"`**, `OANDA`, `FXCM` (`type="forex"`, `currency_code="USD"`).
  - **Key rule:** Always query `hl=0` and construct canonical IDs using `source_id` / `prefix`, never display-cased `exchange`!
- **`ProData` vs `Data` depth across `1m..1W`, adjustments (`Dividends`/`Splits`/`Unadjusted`), `SessionType` (`Regular`/`Extended`/`PreMarket`/`PostMarket`), `drop_incomplete_last_bar`, `last_bar_complete`:** **`BLOCKED`** (requires `0.4.7` wheel).

---

## 18. Fundamental Verification Matrix (Instrument × Metric × Period)

All 7 lowercase `fund_id`s (`total_revenue`, `earnings_per_share_diluted`, `net_margin`, `return_on_equity`, `free_cash_flow`, `total_debt`, `total_equity`) on `NASDAQ:AAPL` & `NYSE:JPM` (`FQ`/`TTM`, `n_bars=2000` vs `5000`):
- Live sparse/dense output, `timestamp`/`index` semantics, units/percentages, statement currency, overlap consistency, 5Y + YoY depth: **`BLOCKED`** (requires `0.4.7` wheel).
- Registry lookup case-sensitivity (`binary_search_by`): **`VERIFIED — SOURCE`** ([registry.rs:L153-L229](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview/src/fundamental/registry.rs#L153-L229)).
- Synthetic equal-quarter `Q2==Q3` fixture: **`VERIFIED — OFFLINE RUNTIME`** (`tests/fixtures/synthetic_ohlcv.py`).
- Fixed 45-day lag disclaimer: never guarantees true SEC EDGAR filing availability or unrevised PIT vintages.

---

## 19. Economic Calendar Findings & Limitations

- Live 1Y / 5Y / chunked US CPI/NFP/FOMC requests & revision inspection: **`BLOCKED`** (requires `0.4.7` wheel).
- Python model drops Rust `reference_date`, `unit`, `scale`, `currency`, `period`, `category` and stores `date` as Unix-second UTC `int`: **`VERIFIED — SOURCE`** (`calendar.rs:L10-L31`, `client.rs:L773-L785`).

---

## 20. Live Streaming, Timestamp Integrity, Teardown & Extended-Hours Polling Findings

- Live 5s `subscribe_quotes` / `subscribe_bars` / `await stop()` / polling smoke test: **`BLOCKED`** (requires `0.4.7` wheel).
- **`UPSTREAM LIMITATION` / `VERIFIED — SOURCE`:**
  - `QuoteStreamHandler` double-dispatches every `OnQuoteData` packet ([websocket.rs:L1745-L1748](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview/src/live/websocket.rs#L1745-L1748) + [streaming.rs:L65-L67](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview-py/src/streaming.rs#L65-L67)).
  - Missing `lp_time` silently substitutes `chrono::Utc::now().timestamp()` ([streaming.rs:L41-L45](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview-py/src/streaming.rs#L41-L45)) — Phase 6 MUST validate freshness using both receipt time and trustworthy market timestamps!
  - `try_send` drops newest (not oldest) on `1,024`-slot channel ([streaming.rs:L59-L60](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview-py/src/streaming.rs#L59-L60)).
  - `subscribe_bars` omits `session_type` & `adjustment` ([client.rs:L612-L615](file:///Users/jasonpham/tradingview-rs/tradingview-rs/crates/tradingview-py/src/client.rs#L612-L615)), hardcodes `100u64`, stamps all series with `symbols[0]`, and spawns `tokio::spawn(tx.send().await)` into `1,024`-slot channel.

---

## 21. Confirmed Upstream Limitations & Experimentally Unresolved Behavior

- **Confirmed (`UPSTREAM LIMITATION` / `VERIFIED — SOURCE`):** `Interval::ThreeHours -> TwoHours` (`enums.rs:L89`); `QuoteStreamHandler` double-dispatch, `lp_time -> Utc::now()`, `0.0` price fallback, `try_send` drop-newest; `subscribe_bars` missing `session_type`/`adjustment` & `symbols[0]` misattribution & `tokio::spawn` channel backpressure; `EconomicEvent` dropped metadata; `get_fundamental` uncached registry fetch & `n_bars` = `OneDay` chart `base_bar_count`; `close()` no-op & non-mutating `get_tradingview_token()`; no mid-pagination cancellation token; `drop_incomplete_last_bar` ignores `last_bar_complete=None` (`historical/client.rs:L290-L299`).
- **Unresolved (`BLOCKED` pending wheel build):** PyO3 `0.29` build compatibility on CPython `3.14.7` (with vs without `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`), runtime hashability of all 6 enums, native `to_pandas()` runtime output, live `get_fundamental` sparse/dense/depth/units/currency, live `get_economic_calendar` span limits/revisions, live `ProData`/`Data` depth & `last_bar_complete`, live `subscribe_quotes`/`subscribe_bars` payloads & teardown, and extended-hours polling viability.

---

## 22. Updated Risk Register

- **NEW P0 — R0 (Host Toolchain Blocker):** Missing `rustc`, `cargo`, `cmake` on macOS host blocks building unreleased `tradingview-rs 0.4.7` (`5794fe4a`). *Mitigation:* Install Rust stable (`rustup`) + `cmake` (e.g., Homebrew) or supply a verified prebuilt `cp310-abi3-macosx_11_0_arm64` wheel, then re-run Probes 1, 2 (runtime), 3, 4, 5A (WS), 5B before Phase 1.
- **NEW P1 — R14 (`symbol_search/v3` HTML & Exchange Prefix):** `hl=1` injects `<em>` tags; `exchange` is display-cased vs canonical `source_id`. *Mitigation:* Query `hl=0`, strip tags defensively, build canonical IDs from `source_id`/`prefix` in Phase 1 `tv_symbols.py`.
- **NEW P1 — R15 (`lp_time` Local-Clock Fabrication):** Upstream substitutes `Utc::now()` when `lp_time` is absent, masking stale quotes. *Mitigation:* Phase 6 validates quote eligibility with both receipt time and trustworthy market timestamps + delayed-feed clock; skips ambiguous fills.
- **NEW P2 — R16 (Pre-existing `challenge_m2_harness.py` & `challenge_m3_harness.py` Failures):** Stray `"""` SyntaxError in `m2`; GRU `0.8483 < 0.85` in `m3`. *Mitigation:* Track separately from migration regressions; fix in explicit maintenance step without weakening thresholds.
- Existing Revision 3 risks `R1–R13` remain active in [amended plan §14](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/tradingview_rs_migration_plan.md).

---

## 23. Updated Audit Findings & Original-Scope Traceability Matrices

All Revision 3 items `A-01..A-32` and Matrix B original-scope items are preserved inside [docs/tradingview-rs/tradingview_rs_migration_plan.md](file:///Users/jasonpham/PycharmProjects/QuantBacktester/docs/tradingview-rs/tradingview_rs_migration_plan.md) with the following Phase 0 Amendment updates:
- **`A-08` (Enum hashability):** Still `BLOCKED` (runtime) — source check confirms all 6 enums lack `hash` in `#[pyclass(...)]`.
- **`A-15` (Fundamentals):** Still `BLOCKED` (live Probe 3).
- **`A-24` (Feature schemas):** Updated to match exact existing `preprocessing_pipeline.py` 4F/14F ordering & edge cases (`flat rsi_14=0.0`, `zero volume_ratio=0.0`, `flat vol_regime=0.0`); `include_missing_flags=False` confirmed.
- **`A-30` (Test inventory):** Updated with exact executed Step 0B counts (`136` top-level across 10 files, `89` E2E, 5 harnesses; noted `test_api_validation.py` does not exist; recorded pre-existing `m2`/`m3` failures & Workspace A `SPY.csv` override).
- **`A-32` (Remote pin):** `5794fe4a` verified reachable live on both `jasonpham2002` and `vnquants` GitHub remotes (`VERIFIED — LIVE`), while wheel build is `BLOCKED` on missing `rustc`/`cargo`/`cmake`.
- **New `P0-01` (Baseline B restored):** Dual regression baselines (A = legacy `SPY_5_years`, B = primary TradingView `AMEX:SPY` + `purged_v2`) incorporated into Phases 2, 4, 7 & Checklist.
- **New `P0-02` (`symbol_search/v3` `hl=0` & `source_id`):** Incorporated from live Probe 5A.
- **New `P0-03` (Later-phase audit refinements):** Phases 1–7 criteria updated per §8 of authorization prompt (cancellation-safe `ConnectionBudget`, full input replay manifest + lag-safe keys, `--out-dir` & FX calendar, `>1,024` uninterrupted stream test & overflow recovery, quote receipt+market-ts validation + split/dividend reconciliation + stop/delete safety, dev StrictMode vs prod SPA Playwright).

---

## 24. Remaining Unresolved Questions & Phase-Specific Impact

1. **Host Rust/CMake provisioning (Blocks Phase 1):** Will you install Rust stable (`rustup`) + `cmake` locally so Probe 1 builds `tradingview-rs 0.4.7`, or supply a prebuilt arm64 wheel built from `5794fe4a`?
2. **PyO3 `0.29` build flag on CPython `3.14.7` (Blocks Phase 1):** Needs empirical test once `cargo`/`rustc`/`cmake` are installed (try normal build first).
3. **Probes 3, 4, 5A (WS), 5B live results (Blocks Phase 1 sign-off / Phase 4 / Phase 5–6):** Fundamental density/units/depth, economic calendar span limits/revisions, `ProData`/`Data` depth & `last_bar_complete`, live WS payloads & extended-hours polling viability.
4. **Pre-existing `challenge_m2_harness.py` / `challenge_m3_harness.py` failures (Non-blocking for Phase 1; clarify before Phase 7 green gate):** Whether to fix the stray `"""` typo in `m2` and investigate `m3` GRU `0.8483` separately.

---

## 25. Protection Verification (Original Data, DB, Env, `v3` & Upstream Source)

Post-Phase 0 SHA-256 verification (executed before final commit — exact match confirmed in final chat summary):
- `Trading Strategies Backtesting System/SPY_5_years` (`b064ed66...`), `data/SPY.csv` (`2adb569c...`), `data/{AAPL,NVDA,AMZN,GOOGL,TSLA}.csv`: untouched, byte-for-byte identical.
- `data/runs.db` (`7f79f4cb...`), `runs.db-wal` (`dc11718b...`), `runs.db-shm` (`1d1022a6...`): untouched, byte-for-byte identical.
- Original `.venv/pyvenv.cfg` (`408a219b...`): untouched.
- Original `v3` branch: unchanged at `5bd22a699ab1e949c88b849160f8eb82bbf6f612`.
- Original Revision 3 brain artifact: untouched.
- Upstream `/Users/jasonpham/tradingview-rs/tradingview-rs`: clean at `5794fe4a6f0cfc94383d588f59a389b2ab193389`.

---

## 26. Exact Proposed Phase 1 Scope (Not Implemented)

**Prerequisites before starting Phase 1:** Install `rustc`, `cargo`, `cmake` (or supply `0.4.7` wheel), complete Probe 1 build + install into `.venv-tv-migration`, and execute Probes 2 (runtime), 3, 4, 5A (WS), and 5B.

Once unblocked and approved, Phase 1 implements **only**:
1. `.env.example` + expanded `.gitignore` rules for `data/{snapshots,ohlcv,fundamentals,calendar,locks,paper_models}/`, `data/symbol_cache.json`, `.env`.
2. `Trading Strategies Backtesting System/market_calendar.py` (daily exchange calendars using verified `exchange-calendars 4.13.4`: `XNYS`/`XNAS` holidays & early closes, `CRYPTO_24_7`, baseline FX session, UTC<->exchange-local mapping, freshness).
3. `Trading Strategies Backtesting System/tv_symbols.py` (`InstrumentIdentity`, canonical regex rejecting `/`, curated map separating `COINBASE:BTCUSD` vs `BINANCE:BTCUSDT`, loop-safe `symbol_search/v3` client using `hl=0` and `source_id`/`prefix` canonical exchange mapping).
4. `Trading Strategies Backtesting System/tv_provider.py` (`TradingViewProvider`, cancellation-safe thread-safe `ConnectionBudget` accounting for streams vs historical/backfill/auth, `TokenBucket`, cookie->token client recreation, auth-preserving `ProData -> Data` fallback, crypto `Unadjusted` fallback, single outer retry, exact error mapping).
5. `Trading Strategies Backtesting System/tv_cache.py` (cross-process `fcntl.flock`, write-once `data/snapshots/` + logical-key-verified `.meta.json` v3, full input replay manifest foundation, 50k->15k truncation safeguard, exhaustive `CoverageReport`, safe GC respecting `snapshot_refs`).
6. `tests/test_tv_provider_and_cache.py` (full offline verification suite).
