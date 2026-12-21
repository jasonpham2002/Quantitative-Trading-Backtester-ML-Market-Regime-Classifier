# Phase 0 Verification Report — Full `tradingview-rs` Migration (QuantBacktester)

> **Date:** 2026-12-21 UTC (2026-12-20 local CST)  
> **Scope:** **Phase 0 Completion Pass ONLY** — zero Phase 1 production modules created (`tv_provider.py`, `tv_cache.py`, `tv_symbols.py`, `market_calendar.py`), zero production source code modified, upstream `tradingview-rs` kept strictly read-only, `v3` unchanged, checkpoint `0fd45694` preserved as parent, no push/merge/PR.  
> **Supporting Artifacts (repo-relative):** [Synchronized Plan](tradingview_rs_migration_plan.md) · [Evidence Manifest](phase-0-evidence.json) · [Legacy Baselines](../../tests/fixtures/legacy_baselines.json) · [Synthetic Fixtures](../../tests/fixtures/synthetic_ohlcv.py) · [Migration Env Spec](../../requirements-migration-phase0.txt) · [Unified Runner](../../scripts/run_all_tests.py) · [Runner Safety Tests](../../tests/test_runner_safety.py) · [Baseline Capture](../../scripts/capture_legacy_baseline.py) · [Baseline Verifier](../../scripts/verify_legacy_baseline.py) · [Baseline Tests](../../tests/test_legacy_regression_baselines.py) · [Contract Tests](../../tests/test_tv_contract.py) · [Live Probe Script](../../scripts/phase0_probes.py) · [Live Integration Suite](../../tests/test_live_tv_integration.py)

---

## Completion-Pass Audit Resolution Table (`F-01` through `F-08`)

| ID | Previous Severity | Root Cause | Files Changed | Actual Correction | Verification Method | Observed Result | Evidence Reference | Remaining Limitations | Final Status |
| :--- | :---: | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`F-01`** | **CRITICAL** | `scripts/run_all_tests.py` defaulted to repo root; importing `web/backend/app.py` calls `RunHistoryStore()` against real `data/runs.db*` at import time (`test_async_run_lifecycle` writes real jobs). | `scripts/run_all_tests.py`, `tests/test_runner_safety.py` | Mutation-capable suites now execute inside fresh `git archive` temp workspaces with SHA-256-verified copied CSVs (zero symlinks/hardlinks, zero `data/runs.db*` copied). `--no-isolate` is refused (exit `2`) when `data/runs.db*` exists or cwd is repo root; recursive guard via `QB_RUNNER_ACTIVE=1`. | `tests/test_runner_safety.py` + full isolated Workspace A & B runs (`--workspace-mode both --existing-ref v3`) + post-run SHA-256 check on all 11 protected files. | `7/7` runner safety tests pass; both temp workspaces created disposable `data/runs.db` and cleaned up; all 11 real protected files byte-for-byte identical. | [phase-0-evidence.json](phase-0-evidence.json) (`protected_files_post_completion`, `probe_6_isolated_baseline_completion_pass`) | Existing `test_async_run_lifecycle` itself remains unchanged until Phase 2 (protected safely by runner isolation today). | **`RESOLVED` (`VERIFIED — OFFLINE RUNTIME`)** |
| **`F-02`** | **CRITICAL** | Initial `tests/test_live_tv_integration.py` was a minimal smoke suite (1 ticker, 1 fundamental ID/period, 30d calendar list check, candle-only streaming). | `scripts/phase0_probes.py`, `tests/test_live_tv_integration.py` | Built & executed full bounded empirical matrix: Probe 3 (`7` IDs × `2` equities × `2` periods × `2` depths = `56` calls); Probe 4 (`30d`, `1Y`, `5Y`, yearly chunks `2021..2025`, Q1 overlap, CPI/NFP/FOMC); Probe 5A (`ProData`/`Data` × `7` intervals, adjustments, sessions, early close, `drop_incomplete_last_bar`, extended polling, `hl=0`/`hl=1` search); Probe 5B (12s quotes+bars with companion iterators & teardown). | `scripts/phase0_probes.py` (exit `0`) + `LIVE_TV_TESTS=1 scripts/run_all_tests.py --phase0-only --include-live --strict-phase0`. | Probe 3: `44/56` ok (`8`-quarter cap; 3 IDs unsupported on `TTM`). Probe 4: `2025` = `695` events (silent ~`681–702` event / ~3.5-month truncation!). Probe 5A: `ProData` ~2× `Data`, all 4 sessions & Black Friday early close & `drop_incomplete_last_bar` confirmed. Probe 5B: `48` quotes (`24` dups, `6` zero prices), `109` bars, `0` leaked tasks. Strict live suite: `5/5` passed. | [phase-0-evidence.json](phase-0-evidence.json) (`probe_3..5b`) | Market closed Sunday night for US equities (used 24/7 `COINBASE:BTCUSD`/`BINANCE:BTCUSDT` for active bar/live streaming); short smoke does not prove `>1,024`-event or long-run stability (Phase 5). | **`RESOLVED` (`VERIFIED — LIVE`)** |
| **`F-03`** | **HIGH** | `LogisticRegression.evaluate(y_true, y_pred)` omits `ROC-AUC`; checkpoint `0fd45694` used `ev.get("ROC-AUC", 0.0)`, recording invalid `0.0` despite TP=`185`. | `scripts/capture_legacy_baseline.py`, `tests/fixtures/legacy_baselines.json`, `tests/test_legacy_regression_baselines.py` | Reproduced 4F (`80/20`) and 14F (`65/15/20`) LR evaluations without touching `LogisticRegression.py`; computed ROC-AUC on both raw and trailing-smoothed probabilities via repo `_roc_auc_np` cross-checked against `sklearn.metrics.roc_auc_score` (`atol=1e-12`); recorded correction history & `profit_factor_status` distinguishing `np.inf` from `NaN`/`0.0`. | `scripts/capture_legacy_baseline.py --write` (in original `.venv`) + `scripts/verify_legacy_baseline.py` in both `.venv` and `.venv-tv-migration` + tie-handling unit test. | 4F: CM `{tn:16, fp:30, fn:9, tp:185}`, `raw=0.856454504706`, `smooth=0.844352308382`. 14F: CM `{tn:20, fp:26, fn:9, tp:185}`, `raw=0.875952487674`, `smooth=0.867660242044`. Cross-check delta `<= 1e-12`. | [legacy_baselines.json](../../tests/fixtures/legacy_baselines.json), [phase-0-evidence.json](phase-0-evidence.json) (`baseline_a_correction_summary`) | `LogisticRegression.evaluate()` itself remains unchanged in Phase 0 (production edits prohibited). | **`RESOLVED` (`VERIFIED — OFFLINE RUNTIME`)** |
| **`F-04`** | **MEDIUM** | Checkpoint enforced only file hash, feature order, and 3 edge cases rather than full frozen Baseline A expectations. | `scripts/capture_legacy_baseline.py`, `scripts/verify_legacy_baseline.py`, `tests/test_legacy_regression_baselines.py` | Built separate explicit capture script (refuses overwrite without `--write`) and read-only verifier/unittest suite enforcing SHA-256s, discovery, overlap diffs, 4F/14F order, first/last raw rows, warmup NaNs, target alignment & 5-row tail, flat/zero-vol/constant-vol edge cases, all 4 splits, strategies, LR, MLHybrid, PureML, and engine outputs. | Executed `verify_legacy_baseline.py` in BOTH `.venv` and `.venv-tv-migration` + `test_legacy_regression_baselines.py` + overwrite-refusal test. | **`313/313` checks, `0` mismatches** in both `.venv` (`numpy 2.5.1`, `sklearn 1.9.0`) and `.venv-tv-migration` (`numpy 2.5.5`, `sklearn 1.10.0`). Overwrite refusal returned exit `2`. | [phase-0-evidence.json](phase-0-evidence.json) (`baseline_a_verification`) | Untracked CSVs must still be provisioned manually into fresh clones (explicit instructions in §13). | **`RESOLVED` (`VERIFIED — OFFLINE RUNTIME`)** |
| **`F-05`** | **MEDIUM** | `tests/test_tv_contract.py` silently swallowed `TypeError` on enum hashing, skipped runtime checks, and only rejected 4 invalid kwargs. | `tests/test_tv_contract.py` | Separated `missing_module` vs `broken_native_binding` (fails immediately); added `direct_url.json` provenance check; replaced silent `try/except` with exact `TypeError` & dict-key assertions for all 6 enums; upgraded strict `validate_binding_call` + `validate_mock_return`; verified synthetic cookies/getter-only `auth_token`, `SymbolInfo`, `HistoricalBatch`, native `to_pandas()` without `polars`, and 8 exception subclasses. | `.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0`. | All `25/25` offline tests passed (`0` skipped, `0` failed). All 6 PyO3 enums empirically confirmed unhashable. | [test_tv_contract.py](../../tests/test_tv_contract.py), [phase-0-evidence.json](phase-0-evidence.json) (`probe_2_offline_contracts_and_strict_runner`) | Local lowercase `fund_id` check confirms syntax; actual registry membership proven separately via live Probe 3. | **`RESOLVED` (`VERIFIED — OFFLINE RUNTIME`)** |
| **`F-06`** | **HIGH** | Initial Phase 0 runner exited `0` despite `5` offline and `4` live skipped tests; lacked strict readiness verdict and unittest timeout capture. | `scripts/run_all_tests.py`, `tests/test_runner_safety.py` | Added `--strict-phase0`, `--workspace-mode`, `--existing-ref`, `--timeout`, preflight binding/source/polars checks, unittest & subprocess timeout capture, incompatible-flag rejection (exit `2`), and requirement-derived `strict_phase0_verdict`. | `tests/test_runner_safety.py` + strict offline & strict live runner invocations. | Self-tests `7/7` pass (missing file, zero tests, skips, broken ABI, timeouts, incompatible flags, recursion, isolation). Strict offline: `25/25 PASS`. Strict live: `25/25 + 5/5 PASS`. | [phase-0-evidence.json](phase-0-evidence.json) (`probe_2_offline_contracts_and_strict_runner`) | Full-repo `--existing-only` intentionally reports pre-existing `m2`/`m3` failures separately from Phase 0 readiness. | **`RESOLVED` (`VERIFIED — OFFLINE RUNTIME`)** |
| **`F-07`** | **MEDIUM** | Opening Phase 0 Amendment left contradictory instructions in body sections, §9.6, §10.3, §12, §14, §15, §16 Checklist, Matrix A, and Matrix B. | `docs/tradingview-rs/tradingview_rs_migration_plan.md` | Directly edited all underlying sections, Checklist, Matrix A (`A-08`/`A-15`/`A-27`/`A-32` + `F-01..F-08` + `P0-04..P0-06`), Matrix B, removed answered §15.3 questions, resolved all 18 contradictions, synced live Probe 3/4/5A/5B & `torch==2.15.0` findings, and converted all repo links to repo-relative Markdown links. | Targeted regex consistency scan (`0` remaining `file:///Users/jasonpham` links, `0` bad bracketed links, zero stale `PYO3_USE_ABI3_FORWARD_COMPATIBILITY` / `force=true` / `.venv rebuild` mandates). | All body sections, matrices, and Checklist synchronized; original brain artifact untouched. | [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md) | Later-phase items properly marked `Deferred to Phase X` (not claimed implemented). | **`RESOLVED` (`Resolved in design`)** |
| **`F-08`** | **MEDIUM** | Report recommended `hl=0`, but checkpoint test still queried `hl=1` producing `<em>` tags in saved evidence. | `tests/test_live_tv_integration.py`, `scripts/phase0_probes.py` | Updated both scripts to query `hl=0` (asserting zero `<em>` tags in `symbol` and `description`) alongside `hl=1` (confirming `<em>` highlighting source), inspect all 9 metadata fields across `SPY`, `AAPL`, `BTCUSD`, `BTCUSDT`, `EURUSD`, and validate canonical `(symbol, exchange)` pairs via live `get_historical`. | `LIVE_TV_TESTS=1` `TestLiveSymbolSearchV3` + `scripts/phase0_probes.py`. | `hl=0` returned zero `<em>` tags on all 5 queries; `hl=1` injected `<em>` tags on all 5; all 5 canonical pairs (`AMEX:SPY`, `NASDAQ:AAPL`, `COINBASE:BTCUSD`, `BINANCE:BTCUSDT`, `FX_IDC:EURUSD`) fetched `5` daily bars live. | [phase-0-evidence.json](phase-0-evidence.json) (`probe_5a_symbol_search_v3_http`) | `symbol_info.exchange` returns `"Cboe One"` for anonymous US equity feeds (must persist canonical `source_id`/`prefix` separately). | **`RESOLVED` (`VERIFIED — LIVE`)** |

---

## 1. Executive Summary & Phase 1 Recommendation

- **Final Recommendation:** **`CONDITIONAL GO FOR PHASE 1 REVIEW`** *(pending your independent audit and explicit Phase 1 authorization — Phase 1 has **NOT** started).*
- **Why Phase 0 is now complete (unblocking Phase 1):**
  - Authorized toolchain installed cleanly (`cmake 4.5.1`, Rust stable `rustc 1.100.1`, `cargo 1.100.1`, zero shell rc edits). **`VERIFIED — OFFLINE RUNTIME`**
  - **Probe 1** succeeded on **both** routes WITHOUT `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`: local `maturin build --release --locked` wheel (`c37a2187...`) AND independent clean-venv remote Git pip install (`a6737c5d...`, `direct_url.json` commit `5794fe4a`). **`VERIFIED — OFFLINE RUNTIME` + `VERIFIED — LIVE`**
  - **Probe 2** strict offline suite (`test_tv_contract.py` + `test_legacy_regression_baselines.py` + `test_runner_safety.py`) passed **`25/25` (`0` skipped)** with **`Strict Phase 0 Verdict: PASS`**. **`VERIFIED — OFFLINE RUNTIME`**
  - **Baseline A** (`LEGACY:SPY_5Y`) ROC-AUC bug fixed and enforced: **`313/313` checks, `0` mismatches** in **both** original `.venv` and `.venv-tv-migration`. **`VERIFIED — OFFLINE RUNTIME`**
  - **Probe 6** isolated Workspace A & B re-run cleanly in `.venv-tv-migration` (after catching and pinning a real **`torch 2.16.0` single-sample CPU LSTM regression** back to **`torch==2.15.0`**): Workspace B = **`136/136` passed (`0` errors)**, Workspace A = **`135/136` (`0` errors)**, E2E = **`89/89`**. **`VERIFIED — OFFLINE RUNTIME`**
  - **Probes 3, 4, 5A, 5B** executed live in full (`scripts/phase0_probes.py` exit `0`, strict live `5/5` passed, `0` skipped) and uncovered **three critical upstream constraints** directly informing Phases 4–5 (8-quarter anonymous fundamental cap + 3 unsupported `TTM` IDs; ~`681–702` event silent economic-calendar truncation; `_trampoline.py:L20` `sys.unraisablehook` bug). **`VERIFIED — LIVE`**
- **Explicit Categories (A–E):**
  - **A. Genuine Phase 1 blockers:** **None** on macOS arm64.
  - **B. Verified upstream limitations with safe architectural fallbacks:** 8-quarter anonymous fundamental cap & 3 unsupported `TTM` IDs (Phase 4 fallback + disclosure); ~`681–702` event economic-calendar truncation (Phase 4 `<= 60`-day chunking + `id` dedup); `QuoteStreamHandler` 50% double-dispatch, `0.0` prices, non-monotonic ts, synthesized `lp_time`, `_trampoline.py:L20` `TypeError` (Phase 5 wrappers & guards); `subscribe_bars` missing `session_type`/`adjustment` (calendar-aligned historical polling verified at `0.274s`); `Interval.ThreeHours -> TwoHours` (blacklisted); all 6 enums unhashable (string keys).
  - **C. Later-phase risks / untested environments:** Linux `manylinux_2_28`, `macos-x86_64`, and Windows (`NASM`) wheel builds are **`NOT TESTED`**; `>1,024`-event uninterrupted drain & `5,000`-event sustained load & 10 crash-recovery fault injections belong to Phases 5–6; **Baseline B** daily/ML snapshots belong to Phases 2, 4, and 7.
  - **D. Pre-existing unrelated project failures (non-blocking for Phase 1; resolve before Phase 7 green gate):** Workspace A `data/SPY.csv` shadowing (`0.1421 != 0.1854`), `challenge_m2_harness.py` stray `"""` `SyntaxError`, `challenge_m3_harness.py` `GRU ROC-AUC 0.8482743164500225 < 0.85`.
  - **E. Conditions not observable during current market session:** Live run occurred Sunday night UTC (`2026-12-21T05:50Z`, US equities closed); active `last_bar_complete=False` and live streaming used 24/7 crypto (`COINBASE:BTCUSD`, `BINANCE:BTCUSDT`). Active US-equity market-hours WS quotes/partial-bar confirmation remain to be observed during RTH in Phase 5/7.

---

## 2. Migration Branch, Original Base & Checkpoint Commit

- **Active Migration Branch:** `codex/tradingview-rs-migration` **`VERIFIED — OFFLINE RUNTIME`**
- **Base Branch (`v3`):** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (untouched) **`VERIFIED — OFFLINE RUNTIME`**
- **Prior Intermediate Checkpoint (Parent Commit, Preserved):** `0fd45694b2a2d06c6813d9d698de15e6e9fc03d5` (`Phase 0: isolated baselines, binding contracts, clean env spec, and verification report`) **`VERIFIED — OFFLINE RUNTIME`**
  - *Historical checkpoint summary:* Probe 1 was `BLOCKED` (missing `rustc`/`cargo`/`cmake`), Probe 2 had `10` pass / `5` skipped, live had `1` pass (`hl=1`) / `4` skipped, and `legacy_baselines.json` recorded invalid `0.0` ROC-AUC for 4F/14F LR. All superseded by this completion pass while preserving `0fd45694` in Git history.
- **Push / Merge / Rebase / Squash / PR:** None performed.

---

## 3. Both Repository Commit Hashes & Upstream Versions

| Repository | Location | Branch | Exact Commit SHA | Versions | State |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **QuantBacktester** | Repo root | `codex/tradingview-rs-migration` (from `v3`) | Base `5bd22a69...` · Parent `0fd45694...` | N/A | Only authorized Phase 0 files modified (**`VERIFIED — OFFLINE RUNTIME`**) |
| **`tradingview-rs`** | External read-only checkout (`/Users/jasonpham/tradingview-rs/tradingview-rs`) | `main` | `5794fe4a6f0cfc94383d588f59a389b2ab193389` | Core `0.5.0` · Python `0.4.7` | Clean, strictly unmodified (**`VERIFIED — SOURCE`**) |

- Remote verification (`git ls-remote`, **`VERIFIED — LIVE`**): `5794fe4a` reachable on both `github.com/jasonpham2002/tradingview-rs.git` and `github.com/vnquants/tradingview-rs.git`; PyPI and crates.io latest remain `0.4.5`.

---

## 4. Initial & Final Git State

- **Initial completion-pass state:** QuantBacktester on `codex/tradingview-rs-migration` @ `0fd45694`, zero staged/unstaged changes; extra worktree `project_status_review` (`acfe384`, untouched). Upstream `tradingview-rs` clean on `main` @ `5794fe4a`. **`VERIFIED — OFFLINE RUNTIME`**
- **Final state:** QuantBacktester receives one new local commit on top of `0fd45694` (`test(data): complete tradingview-rs Phase 0 verification and regression safeguards`); `v3` remains `5bd22a69`; upstream `tradingview-rs` remains clean @ `5794fe4a`; zero credentials, venvs, wheels, DBs, or untracked CSVs staged.

---

## 5. Complete File-Change Inventory (Completion Pass)

| File | Action | Purpose |
| :--- | :---: | :--- |
| [`.gitignore`](../../.gitignore) | Unchanged (from `0fd45694`) | Excludes `.venv-tv-migration/`, `wheels/`, `.phase0-tmp/`. |
| [`requirements-migration-phase0.txt`](../../requirements-migration-phase0.txt) | Updated | Adds verified `tradingview-rs @ git+...5794fe4a` pin, build metadata (no forward-compat flag), and **`torch==2.15.0`** pin. |
| [`scripts/run_all_tests.py`](../../scripts/run_all_tests.py) | Updated (`F-01`, `F-06`) | Default isolated `git archive` temp workspaces with SHA-256-verified copied CSVs, `--no-isolate` refusal, recursive guard, `--strict-phase0`, preflight checks, timeout capture. |
| [`tests/test_runner_safety.py`](../../tests/test_runner_safety.py) | Created (`F-01`, `F-06`) | `7` automated self-tests for isolation, `--no-isolate` refusal, incompatible flags, recursion, strict missing/zero/skipped failure, broken native binding, and timeouts. |
| [`scripts/capture_legacy_baseline.py`](../../scripts/capture_legacy_baseline.py) | Created (`F-03`, `F-04`) | Explicit manual capture script (refuses overwrite without `--write`), real raw & smoothed ROC-AUC cross-checked against `sklearn`, `profit_factor_status` semantics. |
| [`scripts/verify_legacy_baseline.py`](../../scripts/verify_legacy_baseline.py) | Created (`F-04`) | Read-only Baseline A verifier (`313` checks). |
| [`tests/test_legacy_regression_baselines.py`](../../tests/test_legacy_regression_baselines.py) | Created (`F-04`) | Unittest enforcement wrapper, `_roc_auc_np` tie-handling test, `profit_factor_status` test, overwrite-refusal test. |
| [`tests/fixtures/legacy_baselines.json`](../../tests/fixtures/legacy_baselines.json) | Updated (`F-03`) | Schema v2 with corrected 4F/14F ROC-AUC, `confusion_matrix`, `correction_history`, `target_alignment`, and `profit_factor_status`. |
| [`tests/fixtures/synthetic_ohlcv.py`](../../tests/fixtures/synthetic_ohlcv.py) | Unchanged (from `0fd45694`) | Deterministic synthetic daily, intraday, crypto, dividend-shift, flat, zero-volume, and `Q2==Q3` equal-quarter fixtures. |
| [`tests/test_tv_contract.py`](../../tests/test_tv_contract.py) | Updated (`F-05`) | Strict `validate_binding_call`/`validate_mock_return`, `direct_url.json` provenance, broken-ABI vs missing separation, exact unhashable `TypeError` checks for all 6 enums, `SymbolInfo`, `HistoricalBatch`, `to_pandas()` without `polars`, 8 exception subclasses. |
| [`scripts/phase0_probes.py`](../../scripts/phase0_probes.py) | Created (`F-02`, `F-08`) | Reproducible bounded live probe suite covering Probes 3, 4, 5A (search `hl=0`/`hl=1` + 7-interval history/adj/sessions/early-close/drop/polling), and 5B (live streaming). |
| [`tests/test_live_tv_integration.py`](../../tests/test_live_tv_integration.py) | Updated (`F-02`, `F-08`) | Expanded `LIVE_TV_TESTS=1` suite asserting `hl=0` clean vs `hl=1` `<em>`, all 7 `fund_id`s × `AAPL`/`JPM`, non-empty 2025 US calendar, canonical FX + extended polling, non-zero quotes+bars+iterators+zero leaked tasks. |
| [`docs/tradingview-rs/tradingview_rs_migration_plan.md`](tradingview_rs_migration_plan.md) | Updated (`F-07`) | Fully synchronized plan (all 18 contradictions + live Probe 3–5B + `torch==2.15.0` findings + Matrix A `F-01..F-08`/`P0-04..P0-06` + Matrix B + repo-relative links). |
| [`docs/tradingview-rs/phase-0-evidence.json`](phase-0-evidence.json) | Updated | Complete consolidated machine-readable manifest (historical `0fd45694` + all completion-pass data + full `pip freeze` + pre/post protected SHA-256s). |
| [`docs/tradingview-rs/phase-0-verification-report.md`](phase-0-verification-report.md) | Updated | This 26-section report. |

Zero Phase 1 production modules and zero existing production source files were created or modified. **`VERIFIED — OFFLINE RUNTIME`**

---

## 6. Original & Migration Dependency Environments

| Item | Original `.venv` (Untouched) | Clean `.venv-tv-migration` (Verified) |
| :--- | :--- | :--- |
| **Python / Arch** | CPython `3.14.7`, `arm64`, `macOS-26.5.1` | CPython `3.14.7`, `arm64`, `macOS-26.5.1` |
| **`include-system-site-packages`** | `true` (legacy) | **`false`** (clean) |
| **Core Stack** | `numpy 2.5.1`, `pandas 3.0.3`, **`torch 2.15.0`**, `scikit-learn 1.9.0`, `xgboost 3.4.1`, `lightgbm 4.7.0`, `matplotlib 3.11.0`, `yfinance 1.7.0` | `numpy 2.5.5`, `pandas 3.0.3`, **`torch 2.15.0`** *(pinned down from `2.16.0`!)*, `scikit-learn 1.10.0`, `xgboost 3.4.1`, `lightgbm 4.7.0`, `matplotlib 3.11.2`, `yfinance 1.9.0` *(temp until Phase 7)* |
| **Migration Packages** | N/A | **`tradingview-rs 0.4.7`**, `pyarrow 26.0.1`, `exchange-calendars 4.13.4`, `playwright 1.66.1`, `maturin 1.16.0`, `httpx 0.29.0`, `websockets 17.4`, `python-dotenv 1.2.4`, `fastapi 0.168.3`, `uvicorn 0.58.0`, `pydantic 2.14.4` |
| **`polars`** | NOT installed | **NOT installed** (**`VERIFIED — OFFLINE RUNTIME`**) |

- **New `torch 2.16.0` discovery (`VERIFIED — OFFLINE RUNTIME`):** `.venv-tv-migration` initially pulled `torch 2.16.0`, which raises `RuntimeError: could not create a primitive` on macOS arm64 CPU single-sample `nn.LSTM` (`eval()` + `no_grad`, `batch=1`) — causing 3 unit errors + 1 `challenge_m3_harness.py` error. Pinning **`torch==2.15.0`** restored exact parity with `.venv` (`0` errors, critical for single-bar live paper inference!). Full `pip freeze` (76 packages) recorded in [phase-0-evidence.json](phase-0-evidence.json).

---

## 7. Exact Toolchain Installation & Binding Build Procedures

1. **CMake (Homebrew, zero unrelated upgrades):**
   `HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_INSTALLED_DEPENDENTS_CHECK=1 /opt/homebrew/bin/brew install cmake` -> **`cmake version 4.5.1`** (`/opt/homebrew/bin/cmake`).
2. **Rust stable (user-local `rustup`, `--no-modify-path` so shell rc files stay untouched):**
   `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable --no-modify-path` -> **`rustup 1.29.4`**, **`rustc 1.100.1`**, **`cargo 1.100.1`** (`/Users/jasonpham/.cargo/bin`, with `clippy` & `rustfmt`).
3. **Existing prerequisites:** Apple `clang 21.0.0` (`/usr/bin/clang`), `perl 5.34.1` (`/usr/bin/perl`), `maturin 1.16.0` (`.venv-tv-migration/bin/maturin`).
4. **Required build environment:** `PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"` and `MACOSX_DEPLOYMENT_TARGET=11.0`. **`PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1` is NOT needed** (PyO3 `0.29.3` compiles natively on CPython `3.14.7`).
5. **Local pristine wheel build (succeeded, exit `0`, `1m04s`):**
   - `git -C /Users/jasonpham/tradingview-rs/tradingview-rs archive --format=tar 5794fe4a6f0cfc94383d588f59a389b2ab193389 | tar -x -C /tmp/tv_rs_build_src`
   - `MACOSX_DEPLOYMENT_TARGET=11.0 .venv-tv-migration/bin/maturin build --release --locked --manifest-path /tmp/tv_rs_build_src/crates/tradingview-py/Cargo.toml --out /tmp/tv_wheels`
6. **Independent clean-venv remote Git pip install (succeeded, exit `0`, `1m18s`):**
   - `MACOSX_DEPLOYMENT_TARGET=11.0 /tmp/tv_remote_install_venv/bin/python -m pip install "tradingview-rs @ git+https://github.com/vnquants/tradingview-rs.git@5794fe4a6f0cfc94383d588f59a389b2ab193389#subdirectory=crates/tradingview-py"`

---

## 8. Wheel Provenance, Installation Source & SHA-256

| Route | Wheel Filename | Size (B) | SHA-256 | Provenance | Status |
| :--- | :--- | :---: | :--- | :--- | :---: |
| **Local Maturin (`--release --locked`)** | `tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl` | `6,791,885` | `c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec` | `git archive 5794fe4a...` -> installed into `.venv-tv-migration`; `pip check` clean | **`VERIFIED — OFFLINE RUNTIME`** |
| **Clean remote Git `pip install`** | `tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl` | `6,792,370` | `a6737c5d6ab50d2ff19b2f6ee0decfc3d8ac766217967f45aaf85aa25505ba12` | `direct_url.json`: `vcs_info.commit_id = "5794fe4a6f0cfc94383d588f59a389b2ab193389"` | **`VERIFIED — LIVE`** |
| **Linux / macOS-x86_64 / Windows CI** | N/A | N/A | N/A | Not built locally (`manylinux_2_28` + `clang-devel`, Windows `NASM`) | **`NOT TESTED`** |

---

## 9. Original & Repeated Legacy Regression Inventory (Probe 6)

Executed in disposable `git archive v3` workspaces (`--existing-only --workspace-mode both --existing-ref v3`) with SHA-256-verified copied untracked CSVs (zero symlinks/hardlinks, zero `runs.db*` copied):

| Environment | Suite | Workspace A (`data/SPY.csv` overrides `SPY_5_years`) | Workspace B (controlled `SPY_5_years`) | `runs.db` created in temp / cleaned? |
| :--- | :--- | :--- | :--- | :---: |
| **Original `.venv` (`torch 2.15.0`)** | Unit & API (`10` files, `136` tests) | `135/136` pass, `1` fail (`0.1421 != 0.1854`), `0` err | **`136/136` pass, `0` fail, `0` err** | `True` / `True` |
| **Original `.venv` (`torch 2.15.0`)** | 4-Tier E2E | **`89/89` pass** | **`89/89` pass** | — |
| **`.venv-tv-migration` (`torch 2.16.0`, discovery)** | Unit & API (`10` files, `136` tests) | `132/136` pass, `1` fail, **`3` err (`_VF.lstm` bug)** | `133/136` pass, `0` fail, **`3` err (`_VF.lstm` bug)** | `True` / `True` |
| **`.venv-tv-migration` (`torch 2.15.0`, final)** | Unit & API (`10` files, `136` tests) | `135/136` pass, `1` fail (`0.1421 != 0.1854`), **`0` err** | **`136/136` pass, `0` fail, `0` err** | `True` / `True` |
| **`.venv-tv-migration` (`torch 2.15.0`, final)** | 4-Tier E2E | **`89/89` pass** | **`89/89` pass** | — |

*(Note: `tests/test_api_validation.py` does NOT exist in the repo; exact 10 top-level files = `136` tests + `89` E2E = `225` unittest methods, never double-counted.)*

---

## 10. Updated Phase 0 Verification Results

| Command | Result | Strict Verdict | Classification |
| :--- | :--- | :---: | :--- |
| `.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0` | exit `0` · `25` discovered · **`25` passed**, `0` failed, `0` errors, **`0` skipped** | **`PASS`** | **`VERIFIED — OFFLINE RUNTIME`** |
| `LIVE_TV_TESTS=1 .venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --include-live --strict-phase0` | exit `0` · offline **`25/25` pass**, live **`5/5` pass**, **`0` skipped** | **`PASS`** | **`VERIFIED — LIVE`** |
| `.venv/bin/python scripts/verify_legacy_baseline.py` | exit `0` · **`313` checks, `0` mismatches** | — | **`VERIFIED — OFFLINE RUNTIME`** |
| `.venv-tv-migration/bin/python scripts/verify_legacy_baseline.py` | exit `0` · **`313` checks, `0` mismatches** | — | **`VERIFIED — OFFLINE RUNTIME`** |

---

## 11. Standalone Harness Outcomes With Full Failure Evidence

Identical across both `.venv` and `.venv-tv-migration` (`torch==2.15.0`), Workspaces A & B:

| Harness | Exit | Status | Full Failure Evidence (Where Failing) |
| :--- | :---: | :---: | :--- |
| `tests/challenge_m1_harness.py` | `0` | **`VERIFIED — OFFLINE RUNTIME`** | `PASSED: ALL EMPIRICAL CHALLENGE CHECKS PASSED WITH 0 FAILURES!` |
| `tests/challenge_m2_harness.py` | `1` | **`FAILED`** *(pre-existing)* | `File ".../tests/challenge_m2_harness.py", line 383`: `SyntaxError: invalid decimal literal` (stray `"""` on line 3 closes docstring prematurely). |
| `tests/challenge_m3_harness.py` | `1` | **`FAILED`** *(pre-existing)* | `18/19` passed. Failing assertion in `test_16_spy_benchmark_metrics_thresholds` (`line 445`): **`AssertionError: 0.8482743164500225 not greater than or equal to 0.85 : GRU ROC-AUC 0.8483 < 0.85`** (in `.venv-tv-migration` `torch 2.15.0` & `.venv`; exact full traceback archived in [phase-0-evidence.json](phase-0-evidence.json)). *(Under `torch 2.16.0` before pinning, 1 additional `_VF.lstm` `RuntimeError` occurred.)* |
| `tests/challenge_m4_harness.py` | `0` | **`VERIFIED — OFFLINE RUNTIME`** | `Ran 24 tests — OK` |
| `tests/stress_test_challenger2.py` | `0` | **`VERIFIED — OFFLINE RUNTIME`** | `Ran 27 tests — OK` |

---

## 12. Dataset Identities, Checksums, Discovery & Overlap Comparison

- **`LEGACY:SPY_5Y`** (`Trading Strategies Backtesting System/SPY_5_years`): `115,777` B, SHA-256 `b064ed66db2296ff6d4d8f1751c28d531bf955f110a57da26ea8821352d04237`, `1,254` rows (`2021-09-02..2026-09-01`), 3-row MultiIndex header, `0` nulls, `0` duplicates.
- **`data/SPY.csv`**: `122,043` B, SHA-256 `2adb569c1a52751aa43799cd85ca427f2943af88ceb543102e9cf92e849ea248`, `1,325` rows (`2021-09-02..2026-12-11`), flat header, `0` nulls, `0` duplicates.
- **Discovery precedence (`engine.py:202-218`):** `data/SPY.csv` overwrites `found["SPY"]` whenever present.
- **Overlap (`1,254` shared dates):** **All `1,254/1,254` Close prices differ** by nearly constant `0.2477%` (ratio `0.99752295`, mean `\$1.2673`); `1` Volume cell differs. All 5 other cached CSVs (`AAPL`, `NVDA`, `AMZN`, `GOOGL`, `TSLA`) verified untouched in [phase-0-evidence.json](phase-0-evidence.json).

---

## 13. Verified Numerical Baselines, Corrected ROC-AUC, Feature Alignment & Reproducibility

- **Corrected LogisticRegression ROC-AUC (`F-03` — `VERIFIED — OFFLINE RUNTIME`):**
  - Checkpoint `0fd45694` erroneously recorded `0.0` because `LogisticRegression.evaluate()` returns no `"ROC-AUC"` key (`ev.get("ROC-AUC", 0.0)`).
  - **4F `basic` (`80/20`, `thr=0.22`, `smooth=3`):** CM `{tn: 16, fp: 30, fn: 9, tp: 185}`, Acc `0.8375`, Prec `0.860465`, Rec `0.953608`, F1 `0.904645`, Always-Bullish `0.808333`, **`roc_auc_raw = 0.856454504706`**, **`roc_auc_smoothed = 0.844352308382`** (`_roc_auc_np` == `sklearn.metrics.roc_auc_score` within `1e-12`).
  - **14F `extended` (`65/15/20`, `thr=0.30`, `smooth=3`):** CM `{tn: 20, fp: 26, fn: 9, tp: 185}`, Acc `0.854167`, Prec `0.876777`, Rec `0.953608`, F1 `0.913580`, **`roc_auc_raw = 0.875952487674`**, **`roc_auc_smoothed = 0.867660242044`** (`_roc_auc_np` == `sklearn` within `1e-12`).
- **`profit_factor: null` policy:** Explicitly tagged via `profit_factor_status` (`positive_infinity_no_losing_trades` when `Backtest.cal_metrics()` yields `np.inf`, distinct from `undefined_nan`, `zero_no_winning_trades`, and `finite`).
- **Ordered features & edge cases:** `basic` (4F) = `['ret_5d', 'vol_20d', 'rsi_14', 'sma50_ratio']`; `extended` (14F) starts `['candle_body', 'intraday_range', 'volume_ratio', ...]`; flat `rsi_14 = 0.0`, flat/constant-return `vol_regime = 0.0`, zero-vol `volume_ratio = 0.0`; target `horizon=5` (`1,249` non-null, `5` trailing `NaN`).
- **Safe reproduction commands (untracked CSVs must be copied into `Trading Strategies Backtesting System/SPY_5_years` and `data/{SPY,AAPL,NVDA,AMZN,GOOGL,TSLA}.csv` first):**
  - `.venv-tv-migration/bin/python scripts/verify_legacy_baseline.py`
  - `.venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --strict-phase0`
  - `LIVE_TV_TESTS=1 .venv-tv-migration/bin/python scripts/run_all_tests.py --phase0-only --include-live --strict-phase0`
  - `.venv-tv-migration/bin/python scripts/run_all_tests.py --existing-only --workspace-mode both --existing-ref v3`

---

## 14. Primary TradingView Baseline B Capture & Freezing Procedure

1. **Capture (Phase 2 daily; Phase 4 `purged_v2`/macro/fundamentals; Phase 7 refresh):** Fetch `AMEX:SPY` (`1D`, `Dividends`, `Regular`, `drop_incomplete_last_bar=True`) using actual migrated `tv_provider.py` + `tv_cache.py` pinned to explicit `[start_utc, end_utc]`.
2. **Independent verification:** Check OHLCV invariants, `CoverageReport`, `pagination_stop`, `SymbolInfo`, and cross-check closes against `LEGACY:SPY_5Y`. Compute expected metrics independently using `purged_v2` (never auto-regenerated during normal test runs).
3. **Freeze & version:** Immutable Parquet snapshot (`data/snapshots/ohlcv/<sha256>.parquet`) + `tests/fixtures/tv_baseline_b_manifest.json` storing provenance, SHA-256, feature schema version, `split_policy="purged_v2"`, expected metrics, and tolerances.
4. **Diff classification:** (1) provider data, (2) adjustment/calendar, (3) feature calculation, (4) leakage/split fix, (5) implementation regression.

---

## 15. Complete Results of All Six Empirical Probes

| Probe | Category | Order | Final Status | Summary |
| :--- | :--- | :---: | :---: | :--- |
| **Probe 6** | Isolated pre-migration baseline | 1st (Step 0B) | **`VERIFIED — OFFLINE RUNTIME`** *(2 pre-existing harness fails)* | `.venv` & `.venv-tv-migration` (`torch==2.15.0`) match identically: WS-A `135/136`, WS-B `136/136`, E2E `89/89`, `m1`/`m4`/`stress2` pass, `m2` SyntaxError, `m3` GRU `0.848274 < 0.85`. |
| **Probe 1** | Toolchain, wheel & remote pin | 2nd (Step 0D) | **`VERIFIED — OFFLINE RUNTIME` + `LIVE`** | Local wheel (`c37a2187...`) & clean remote Git install (`a6737c5d...`, `5794fe4a`) both succeeded **without** `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`. |
| **Probe 2** | Offline PyO3 contract & Pandas | 3rd (Step 0E) | **`VERIFIED — OFFLINE RUNTIME`** (`25/25`) | All 6 enums unhashable (`TypeError`), strict mock validator, `SymbolInfo`, `HistoricalBatch`, synthetic cookies, native `to_pandas()` on `pandas 3.0.3` with zero `polars`. |
| **Probe 3** | Live fundamentals (`56` calls) | 4th (`LIVE_TV_TESTS=1`) | **`VERIFIED — LIVE`** *(critical depth & TTM limits)* | `44/56` ok, `12` failed (`roe`/`total_debt`/`total_equity` unsupported on `TTM`). Sparse `91.0d` spacing, `%` units confirmed, **anonymous `8`-quarter cap** on both `n_bars=2000` & `5000`, currency absent. |
| **Probe 4** | Live economic calendar | 5th (`LIVE_TV_TESTS=1`) | **`VERIFIED — LIVE`** *(critical truncation limit)* | Non-empty (`2025`: `695`, `30d`: `222`, `Q1 2025`: `587` exact overlap), CPI/NFP/FOMC verified (`08:30`/`14:00 ET`). **Silent truncation at `~681–702` events (~3.5 months)** on 1Y/5Y single calls! |
| **Probe 5A** | Historical, servers, sessions, search | 6th (`LIVE_TV_TESTS=1`) | **`VERIFIED — LIVE`** | `hl=0` clean vs `hl=1` `<em>`; 5 canonical IDs fetched live (`Cboe One` on anonymous equities); `ProData` ~2× `Data`; div/splits/unadj, all 4 sessions, Black Friday `4`-bar early close, `drop_incomplete_last_bar`, and `0.274s` extended polling all verified! |
| **Probe 5B** | Live WS streaming (`12s`) | 7th (`LIVE_TV_TESTS=1`) | **`VERIFIED — LIVE`** *(confirmed quirks)* | `48` quotes (`24` dups = **50% double-dispatch**, `6` zero prices, non-monotonic ts, `10` bid/ask), `109` bars (`101` distinct = 100 bootstrap + 1 roll), clean `stop()` (`0.003s`/`0.0s`), `0` post-stop callbacks, `0` leaked tasks, `_trampoline.py:L20` exception bug discovered. |

---

## 16. Corrected Binding Contract & Mock-Validation Matrix

Verified empirically at runtime (`tests/test_tv_contract.py`, `25/25` strict offline):
- `TradingViewClient.__init__` exposes `(*args, **kwargs)` at runtime under PyO3 (`__init__.pyi` enforces `(auth_token=None, *, server=DataServer.Data)`).
- `from_cookies(cookies_json, *, server=...)`: `server` keyword-only; `is_authenticated` is `False` until token refresh; bad JSON -> `ValueError`; empty session -> `AuthenticationError`.
- Anonymous `export_cookies()` & `await get_tradingview_token()` raise `AuthenticationError` (note: calling `get_tradingview_token()` *outside* a running event loop raises `RuntimeError: no running event loop` immediately in `pyo3_async_runtimes`).
- Getter-only `auth_token` raises `AttributeError` on assignment.
- **All 6 enums (`Interval`, `FinancialPeriod`, `EconomicImportance`, `DataServer`, `MarketAdjustment`, `SessionType`) empirically raise `TypeError: unhashable type` and cannot be dict keys.**
- All 8 exception classes inherit from `TradingViewError`.
- `HistoricalSeries.to_pandas()` yields `RangeIndex` + `['timestamp'(int64), 'open', 'high', 'low', 'close', 'volume'(float64)]`, preserving `0.0` volume, `NaN` volume, and duplicate timestamps without `polars`.
- `FundamentalSeries.to_pandas()` yields `RangeIndex` + `['symbol', 'exchange', 'fund_id', 'period', 'timestamp', 'value', 'index']`, preserving equal consecutive values.
- Strict validators `validate_binding_call`, `validate_mock_return`, and `assert_valid_pagination_stop` reject arbitrary unsupported kwargs, missing mandatory args, keyword-only positional misuse, duplicate bindings, invalid enum types, blacklisted `Interval.ThreeHours`, invented `PaginationStop` strings, and invalid batch shapes.

---

## 17. Historical Depth, Server Tiers, Adjustment, Session & Symbol-Resolution Results

- **Bounded `max_pages=2 × page_size=5000` comparison (`VERIFIED — LIVE`, exact rows in [phase-0-evidence.json](phase-0-evidence.json)):**
  - `AMEX:SPY` `ProData`: `1m=11,130` (`2026-11-09..12-18`, `bar_limit`), `5m=10,182` (`2026-06-15..`), `15m=10,118` (`2025-06-02..`), `1h=10,453` (`2021-01-04..`), `4h=10,027` (`2007-01-03..`), `1D=8,531` (`1993-01-29..`, `end_of_history`), `1W=1,769` (`1993-01-25..`, `end_of_history`).
  - `AMEX:SPY` `Data`: `1m=5,850`, `5m=5,346`, `15m=5,292`, `1h=5,194` (`2024-01-02..`), `4h=5,500`, `1D=8,531`, `1W=1,769` (`ProData` ~`2×` intraday depth!).
  - `COINBASE:BTCUSD` `ProData`: `1m=10,302`, `5m=10,125`, `15m=10,672`, `1h=14,999` (`max_pages`), `4h=10,890` (`2022-01-01..`), `1D=4,369` (`2014-12-01..`, `end_of_history`), `1W=627` (`end_of_history`). `Data`: ~`5.8–8.5k` intraday.
  - All 5 canonical validation calls (`AMEX:SPY`, `NASDAQ:AAPL`, `COINBASE:BTCUSD`, `BINANCE:BTCUSDT`, `FX_IDC:EURUSD`) returned `delay_sec=0`; note anonymous `symbol_info.exchange` reported `"Cboe One"` for SPY/AAPL (display feed label, NOT canonical prefix).
- **Adjustments (`500` daily bars):** `AMEX:SPY` `499/500` bars differ `Dividends` (`577.877`) vs `Splits`/`Unadjusted` (`591.15`); `NASDAQ:AAPL` `474/500` differ (`252.465` vs `254.49`); `COINBASE:BTCUSD` identical (`116,492.51`, 1 bar differed due to live roll between requests).
- **Sessions (`AMEX:SPY` `15m`):** `regular` `09:30–15:45 ET` (`26` distinct times); `extended` `04:00–19:45 ET` (`64`); `premarket` `04:00–09:15 ET` (`22`); `postmarket` `16:00–19:45 ET` (`16`).
- **Holidays & Early Close (`AMEX:SPY` `1h`):** Thanksgiving `2025-11-27` = `0` bars; Black Friday `2025-11-28` = `4` bars (`09:30, 10:30, 11:30, 12:30 ET`).
- **`drop_incomplete_last_bar`:** `COINBASE:BTCUSD` `1m`/`1h`: `False` -> `len=5, last_bar_complete=False`; `True` -> `len=4, last_bar_complete=True`. `AMEX:SPY` `1D` (Sunday night closed): both `len=5, True`.
- **Extended-hours polling:** `0.274s` latency, `last_et=2026-12-18T19:55:00-05:00`, `last_bar_complete=True`.
- **Symbol search (`hl=0` vs `hl=1`):** `hl=0` returns **zero `<em>` tags** on all 5 queries; `hl=1` injects `<em>` tags on all 5. Always use `hl=0` + `source_id`/`prefix` (`EURUSD` -> `source_id="FX_IDC"`, `exchange="ICE"`).

---

## 18. Fundamental Verification Matrix (Instrument × Metric × Period × Depth)

`NASDAQ:AAPL` & `NYSE:JPM` × 7 lowercase `fund_id`s × (`FQ`, `TTM`) × (`n_bars=2000`, `5000`) = **`56` calls (`44` ok, `12` failed)** (`VERIFIED — LIVE`):

| `fund_id` | `FQ` (`2000` & `5000`) | `TTM` (`2000` & `5000`) | Observed Range (`AAPL` / `JPM`, `FQ`) | Units / Notes |
| :--- | :---: | :---: | :--- | :--- |
| `total_revenue` | OK (`n=8`) | OK (`n=8`) | `\$94.0B–\$143.8B` / `\$67.5B–\$82.5B` | Currency USD *(not exposed on model)* |
| `earnings_per_share_diluted` | OK (`n=8`) | OK (`n=8`) | `\$1.57–\$2.84` / `\$4.63–\$7.70` | Per-share currency *(split-only denominator)* |
| `net_margin` | OK (`n=8`) | OK (`n=8`) | `24.92–29.28` / `28.34–36.67` | **Percentage (`0–100` -> `/ 100.0`)** |
| `return_on_equity` | OK (`n=8`) | **`FAIL`** *(registry not found)* | `136.52–171.42` / `16.06–17.93` | **Percentage (`0–100` -> `/ 100.0`)**; use `FQ` only |
| `free_cash_flow` | OK (`n=8`) | OK (`n=8`) | `\$20.9B–\$51.6B` / `-\$32.5B–\$52.2B` | Currency *(not exposed on model)* |
| `total_debt` | OK (`n=8`) | **`FAIL`** *(registry not found)* | `\$84.3B–\$112.4B` / `\$787.4B–\$1.28T` | Use `FQ` only |
| `total_equity` | OK (`n=8`) | **`FAIL`** *(registry not found)* | `\$65.8B–\$112.1B` / `\$344.8B–\$374.6B` | Use `FQ` only |

- **Critical Depth Finding (`VERIFIED — LIVE`):** ALL `44` successful series returned **sparse quarterly points (`median_spacing_days = 91.0d`) capped at `8` quarters (`2024-12-31..2026-09-30`)** for BOTH `n_bars=2000` and `n_bars=5000` (`index` shifted `+3,000`, e.g., `1506 -> 4506`, **zero value mismatches**). Does NOT cover 5Y+YoY anonymously — Phase 4/7 must apply train-median fallback + explicit coverage disclosure! Fixed 45-day lag remains a heuristic, NOT guaranteed SEC filing date or unrevised PIT vintage.

---

## 19. Economic Calendar Findings & Historical Information Limitations

- **Schema (`10` keys, `VERIFIED — LIVE`):** `['actual', 'country', 'date', 'forecast', 'id', 'importance', 'indicator', 'previous', 'ticker', 'title']` (Unix-second UTC `int`; omits Rust `reference_date`, `unit`, `scale`, `currency`, `period`, `category`).
- **CRITICAL Truncation Finding (`VERIFIED — LIVE`):**
  - `short_30d`: `222` events (`2026-11-23..2026-12-18`).
  - `overlap_q1_2025`: `587` events (`2025-01-02..2025-03-31`) — **100% match (`0` diffs)** with Q1 slice of `1y_2025`!
  - `1y_2025`: **`695` events**, **silently truncated at `2025-04-17`**!
  - `5y_single_2021_2025`: **`681` events**, **silently truncated at `2021-04-22`** (missed **`2,777`** events relative to yearly chunks, which themselves each truncated at `681–702` events / ~3.5 months!).
- **Design impact:** Phase 4 `macro_features.py` **MUST** chunk requests into **`<= 60`-day (or monthly) windows** with `event.id` deduplication.
- **Representative events verified (`2025`):** Core CPI (`2025-01-15T13:30Z` = `08:30 EST`, `High`), NFP (`2025-01-10T13:30Z`, `actual=237`, `forecast=160`), FOMC (`2025-01-29T19:00Z` = `14:00 EST`, `actual=4.5`, `forecast=null`, `2025-03-19T18:00Z` = `14:00 EDT` confirming DST shift!). Simultaneous releases common (`160` timestamps in `1y_2025`). Retrospective schedules & revised actuals disclosed honestly.

---

## 20. Live Streaming, Timestamp Integrity, Teardown & Extended-Hours Polling Findings

- **12s Live `BINANCE:BTCUSDT` Probe (`VERIFIED — LIVE`):**
  - Quotes: `48` callback / `48` iterator (**exact `24` duplicate tuples = 50% double-dispatch proved live!**); **`6` zero/negative prices**; `10/48` with bid/ask; **`timestamps_monotonic = false`**; `recv - ts` `0.018..1.309s`.
  - Bars (`1m`): `109` callback / `109` iterator (`101` distinct timestamps = 100 bootstrap + 1 live minute roll).
  - Teardown: `quote_stop_sec = 0.003s`, `bar_stop_sec = 0.0s`, both iterators terminated cleanly, `0` post-stop callbacks after 1s, `0` leaked Python tasks (`tasks_before=1, tasks_after=1`).
- **`lp_time` Provenance (`UPSTREAM LIMITATION`):** `QuoteTick` exposes only integer `timestamp` — Python cannot distinguish genuine market timestamps from upstream's `Utc::now()` fallback (`streaming.rs:L41-L45`). Phase 6 requires strict post-decision `quote_receipt_ts >= decision_ts`, exchange-open verification, and skipping ambiguous unchanged quotes.
- **New `_trampoline.py:L20` Bug (`UPSTREAM LIMITATION`, `VERIFIED — LIVE`):** When a Python callback raises, `tradingview/_trampoline.py:L20` calls `sys.unraisablehook(exc)` with a raw exception (`TypeError: sys.unraisablehook argument type must be UnraisableHookArgs`). Phase 5 must wrap every callback in top-level `try/except Exception`.
- **Extended-hours polling:** `0.274s` latency verified via `get_historical(..., SessionType.Extended, MarketAdjustment.Dividends, drop_incomplete_last_bar=True)`. *(Short 12s smoke does NOT prove `>1,024` uninterrupted events or sustained reconnect safety — Phase 5 gates.)*

---

## 21. Confirmed Upstream Limitations & Unresolved Behavior

- **Confirmed (`UPSTREAM LIMITATION`):**
  1. `Interval::ThreeHours -> TwoHours` (`enums.rs:L89`).
  2. All 6 PyO3 enums unhashable (`TypeError`).
  3. `QuoteStreamHandler` 50% double-dispatch, `0.0` price fallback, `lp_time -> Utc::now()`, `try_send` drop-newest.
  4. `subscribe_bars` omits `session_type`/`adjustment`, stamps `symbols[0]`, `1,024`-slot channel `tokio::spawn` leak risk.
  5. **`tradingview/_trampoline.py:L20`** `sys.unraisablehook(exc)` `TypeError` on callback exception + `asyncio.iscoroutinefunction` Py 3.16 deprecation warning.
  6. **Anonymous `get_fundamental` capped at `8` quarters** (both `n_bars=2000`/`5000`); `roe`/`total_debt`/`total_equity` unsupported on `TTM`; statement currency absent; uncached HTTP registry fetch.
  7. **`get_economic_calendar` silent truncation at `~681–702` events (~3.5 months)**; drops `reference_date`/`unit`/`scale`/`currency`/`period`/`category`.
  8. `drop_incomplete_last_bar=True` ignores `last_bar_complete=None`; `close()` no-op; non-mutating `get_tradingview_token()`; no mid-pagination cancellation token.
- **Unresolved (`NOT TESTED`):** Linux/Windows/macOS-x86_64 wheel builds; authenticated `ProData`/`Data` fundamental depth beyond 8 quarters (no credentials used in Phase 0); active RTH US-equity streaming ticks & partial-bar behavior (market closed Sunday night).

---

## 22. Updated Risk Register

- **`R0` (Old P0 Toolchain Blocker):** **CLOSED** (`cmake 4.5.1` + Rust `1.100.1` installed; Probe 1 verified both routes).
- **`R1` (P0 PyO3 `0.29` / `3.14.7`):** **CLOSED on macOS arm64** (no forward-compat flag); Linux/Windows CI remains `NOT TESTED`.
- **`R2` (P0 Fundamentals `8`-quarter cap & 3 `TTM` errors):** Active (`VERIFIED — LIVE`) -> Phase 4 `FQ` + `/ 100.0` + degraded fallback + coverage disclosure.
- **`R8` (P1 Economic Calendar ~`681–702` silent truncation + no PIT vintages):** Active (`VERIFIED — LIVE`) -> Phase 4 `<= 60`-day chunking + `id` dedup + disclosures.
- **`R7`/`R15` (P1 Quote double-dispatch, `0.0` prices, `lp_time` fallback, `_trampoline.py:L20`):** Active (`VERIFIED — LIVE`) -> Phase 5 `try/except` wrappers, dedup, filtering; Phase 6 receipt-ts + ambiguous-quote skip.
- **`R14` (NEW P1 `torch 2.16.0` macOS arm64 single-sample LSTM primitive bug):** **MITIGATED** by pinning `torch==2.15.0` in `.venv-tv-migration` and `requirements-migration-phase0.txt`.
- **`R16` (P2 Pre-existing `m2`/`m3`/WS-A `SPY.csv` failures):** Tracked separately for resolution prior to Phase 7 green gate.
- All other Revision 3 risks (`R3–R6`, `R9–R13`) remain tracked in [tradingview_rs_migration_plan.md §14](tradingview_rs_migration_plan.md).

---

## 23. Updated Audit Findings & Original-Scope Traceability Matrices

All Revision 3 items **`A-01..A-32`**, completion-pass items **`F-01..F-08`**, new Phase 0 findings **`P0-04..P0-06`**, and **Matrix B** (including `--out-dir`, `FX_24_5`, Dual Baselines A & B, and strict paper-trading guards) are synchronized directly inside [tradingview_rs_migration_plan.md](tradingview_rs_migration_plan.md). Key updates: `A-08` -> `Verified at runtime`, `A-15` -> `Verified live` (8Q/3-TTM limits), `A-27` -> `Deferred to Phase 2` (`test_web_engine_and_api.py`), `A-32` -> `Verified live`.

---

## 24. Remaining Blockers, Conditions & Phase-Specific Impact

- **Phase 1 blockers:** **None** on macOS arm64.
- **Conditions carried forward:**
  1. Keep `torch==2.15.0` pinned (Phase 1–7) until upstream PyTorch fixes single-sample CPU LSTM on macOS arm64.
  2. Enforce `<= 60`-day / monthly chunking + `id` dedup for `get_economic_calendar` (Phase 4).
  3. Account for the `8`-quarter anonymous fundamental cap and 3 unsupported `TTM` IDs in ML training/coverage disclosures (Phase 4 & Phase 7 prefetch).
  4. Wrap all streaming callbacks in top-level `try/except Exception` (Phase 5 `_trampoline.py` guard).
  5. Test active US-equity RTH quotes/bars once market opens (Phase 5/7) and verify Linux/Windows wheel builds in CI when configured.
  6. Address pre-existing `challenge_m2_harness.py` / `challenge_m3_harness.py` / WS-A `SPY.csv` shadowing before Phase 7 green gate.

---

## 25. Protection Verification (Original Data, DB, Env, `v3` & Upstream Source)

All **11 protected files** verified byte-for-byte identical pre-Phase-0 vs post-completion in [phase-0-evidence.json](phase-0-evidence.json) (`protected_files_all_identical: true`):
- `Trading Strategies Backtesting System/SPY_5_years` (`115,777` B, `b064ed66...`), `data/SPY.csv` (`122,043` B, `2adb569c...`), `data/{AAPL,AMZN,NVDA,GOOGL,TSLA}.csv`: unchanged.
- `data/runs.db` (`18,366,464` B, `7f79f4cb...`), `data/runs.db-wal` (`4,206,552` B, `dc11718b...`), `data/runs.db-shm` (`32,768` B, `1d1022a6...`): unchanged.
- `.venv/pyvenv.cfg` (`517` B, `408a219b...`): unchanged.
- `v3` branch: unchanged at `5bd22a699ab1e949c88b849160f8eb82bbf6f612`.
- Original Revision 3 brain artifact: untouched.
- Upstream `/Users/jasonpham/tradingview-rs/tradingview-rs`: clean on `main` @ `5794fe4a6f0cfc94383d588f59a389b2ab193389`.

---

## 26. Exact Proposed Phase 1 Scope & Approval Gate (Not Implemented)

**STOP — awaiting your explicit authorization before starting Phase 1.** Once authorized, Phase 1 implements **only**:
1. `.env.example` + expanded `.gitignore` rules for `data/{snapshots,ohlcv,fundamentals,calendar,locks,paper_models}/`, `data/symbol_cache.json`, `.env`.
2. `Trading Strategies Backtesting System/market_calendar.py` (daily exchange calendars using `exchange-calendars 4.13.4`: `XNYS`/`XNAS` holidays & early closes, `CRYPTO_24_7`, baseline `FX_24_5` Sunday 17:00 ET–Friday 17:00 ET, UTC<->exchange-local mapping, freshness).
3. `Trading Strategies Backtesting System/tv_symbols.py` (`InstrumentIdentity`, strict canonical regex rejecting `/`, curated map separating `COINBASE:BTCUSD` vs `BINANCE:BTCUSDT`, loop-safe `symbol_search/v3` client using `hl=0` and `source_id`/`prefix` canonical exchange mapping).
4. `Trading Strategies Backtesting System/tv_provider.py` (`TradingViewProvider`, cancellation-safe thread-safe `ConnectionBudget` separating stream vs historical/backfill/auth capacity, `TokenBucket`, cookie->token client recreation, auth-preserving `ProData -> Data` fallback, crypto `Unadjusted` fallback, single outer retry, exact error mapping).
5. `Trading Strategies Backtesting System/tv_cache.py` (cross-process `fcntl.flock`, write-once `data/snapshots/` + logical-key-verified `.meta.json` v3, full replay input manifest foundation, 50k->15k truncation safeguard, exhaustive `CoverageReport`, safe GC respecting `snapshot_refs`).
6. `tests/test_tv_provider_and_cache.py` (comprehensive offline verification suite using strict contract mock validators).
