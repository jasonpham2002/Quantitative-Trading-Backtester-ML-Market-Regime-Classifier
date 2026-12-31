# Phase 6 verification — persistent paper trading and execution consistency

**Local code candidate** `a9e52ed793eb1f859d7cdae8a03cf2224420676e` on `codex/tradingview-rs-migration`, based on Phase 5 closeout `7513125292e128553384b2c1f8889b496197485d`. See [machine-readable evidence](phase-6-evidence.json) for the source fingerprint, per-file counts, exit codes and local log hashes.

## Behavior and operating limits

- SQLite v2 adds isolated paper tables. Warmup and one-time training publish checksummed model artifacts before subscription. Each execution commits mutable state, fills, balance and equity together. The session, bar and side identify a fill. Startup defaults to paused recovery. An interrupted flatten requires explicit reconfirmation.
- Use the Live & Paper dashboard or the session API to start, inspect, pause, resume, flatten, stop, flatten and stop, export or safely delete. A manual flatten leaves the session paused. Deletion archives the ledger and refuses active or exposed sessions. The dashboard merges bounded updates from the shared WebSocket or session SSE. Explicit detail and export read the full ledger.
- Historical defaults retain legacy close execution. Next-open execution uses the following open across gaps and leaves the final signal pending. Paper execution uses an eligible post-decision quote after a confirmed close. Execution prices can differ. Tests match executable prices, fees, spread and sizing to compare the two engines.
- **Corporate actions** — The pinned TradingView binding supplies adjusted history without authoritative split or dividend events. An unexplained revision pauses execution before a financial change, including an overnight order or manual exit. The ledger stays intact. Resume requires verified event details. No adjustment is guessed from a price ratio. With this binding a held session can remain paused indefinitely. Synthetic verified events exercise split and dividend handling offline.
- No live integration, brokerage orders, production migration, push or Phase 7 work. The frontend build carries a nonblocking chunk-size warning. The paper browser suite uses mocked REST, WS and SSE. Offline API, provider, ledger and inference tests verify backend behavior independently.

## Independent review

Jason authorized Codex-only execution with Sol High executors and one Astra High reviewer. The first pass froze immediately. There was no second reviewer.

| Candidate | Astra High verdict | Follow-up |
| --- | --- | --- |
| `c6378a1` | NEEDS WORK | Added rollover checks before execution, retryable recovery, accounting validation, crypto REST and sizing fixes, timestamp and mark checks, inference disclosures, bounded updates and chart anchors. Restored the zero-capital historical contract found by the broader suite. |
| `ea86188` | NEEDS WORK | Protected the opening boundary, cleared interrupted intent, handled bootstrap and forming events, validated equity peaks, superseded expired marks and aligned affordable lots. Included the persisted sizing guards from `ce2f2d1`. |
| `477ff71` | NEEDS WORK | Made emergency pauses independent of snapshot availability, reconciled marks using actual calendar closes and corrected exact minimum-notional rounding. |
| `a9e52ed` | **LGTM, frozen** | Reviewer passed 90/90 tests and additional checks for snapshot interruption and mark ordering. No remaining findings. |

## Verification


All results below belong to the approved code SHA. The migration environment used Python 3.14.7. SQLite, cache and plotting directories were disposable. The gate log directory is machine-local and may expire. The committed evidence retains commands, counts and hashes. Superseded runs are excluded.

| Check | Result |
| --- | --- |
| Phase 0–6 offline suites | 508/508 passed, respectively 68, 47, 53, 10, 200, 40 and 90. No offline skips. |
| Browser suites for Phases 2–6 | 77/77 passed, respectively 21, 9, 15, 6 and 26. No page or console errors. |
| Legacy Baseline A | 313/313 comparisons in each environment |
| Baseline B | Phase 2 and Phase 4 frozen parity passed. The no-write guard refused capture with expected exit 2. |
| Archived probes | Three version replays, four gap replays and the ambiguous v3 identical-state rejection passed using copies of Round 17 inputs. |
| Isolated regression A and B | Each passed 347/347 unit/API tests, 89/89 tests across four E2E tiers and four of five harnesses. |
| Regression comparison | No new failures, changed signatures or reduced discovery. The wrapper exited 1 solely for the pre-existing M2 line 383 SyntaxError in both workspaces. The intermittent M3 GRU threshold failure did not recur. |
| Protected files | Phase 2 integrity reference and Phase 0 protected identities passed. The authorized idle sidecars remained absent. The three pre-v1 backup files remain untracked. |

**Verdict** — Phase 6 closed locally. The M2 harness still blocks an entirely green release. Phase 7 remains unstarted.

## Rollback

Stop the live worker and retain the database, backups, pinned cache, paper models and archives together. Revert the Phase 6 code on a separate recovery branch to the Phase 5 base. Verify historical runs and jobs on a disposable copy before switching versions. If the prior application requires v1, use the verified pre-v2 backup on a separate path and keep the v2 ledger for recovery. Do not drop paper tables or overwrite the production database.
