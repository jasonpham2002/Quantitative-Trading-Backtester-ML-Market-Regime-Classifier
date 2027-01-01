# Phase 7 verification — 31 December 2026

**Passed on the verified macOS arm64 environment.** The approved code is `da23bff1680553768ccd56124acb469ca82b13fd` on `codex/tradingview-rs-migration`. The Phase 6 base is `42a5b1f81f2230207d6e53c774013f6f8d636d7c`. This closeout changes documentation only. No push, production migration or release was performed.

## Review and scope

Jason requested Codex only, with Sol 6.1 High executors and one independent Astra 6.3 High reviewer. The isolated review returned NEEDS WORK on `d8ed96a`. The correction review returned **LGTM** with no nits. Approval froze immediately at the code SHA above.

The correction disables conflicting selections when spot and futures share a canonical ID. It verifies the configured cache and the entire calendar acquisition window, including 2027. Browser checks require a fresh matching paper update and a visible timestamp change after reload. They measure the shared equity/drawdown axis and the primary price axis separately.

The cutover removed the former dependency from active code, manifests, notebook and six operational documents. The guard names the dependency to detect its return. Historical plans, prior reports and frozen evidence retain their provenance. Legacy CSV inputs remain available.

## Final verification

The [evidence JSON](phase-7-evidence.json) records the source tree, commands, environment, log hashes, per-suite counts, reviewer decision and snapshot hashes. Temporary logs are local. Earlier runs interrupted by edits, timeouts or superseded commits are excluded. The final candidate used a separate Python 3.14.7 environment with pandas 3.0.3, Torch 2.15.0 and the approved tradingview-rs 0.4.7 wheel from `5794fe4a6f0cfc94383d588f59a389b2ab193389`. The retired package was absent and pip check passed.

| Gate | Result |
| --- | --- |
| Default offline runner | 652/652 unit and API checks, 89/89 four-tier E2E checks, five of five harnesses |
| Independent phase runs 0 through 6 | 69, 47, 53, 10, 200, 40 and 90 passed respectively, zero skips |
| Existing suites in isolated A and B | Each passed 353/353 unit and API tests, 89/89 E2E tests and all five harnesses. No regression, changed signature or reduced discovery |
| Baselines | A passed 313/313 comparisons in each environment. Frozen B parity passed in Phases 2 and 4. The no-write capture guard returned the expected exit 2 |
| Replay | Compatibility v1–v3, gap v1–v3 including late v3, and identical-state parity passed |
| Frontend | Production build passed with a chunk-size warning. All 16 acceptance scenarios passed, including 31 supplemental checks across production and Vite StrictMode with no unexpected errors |
| Historical browser suites | Phases 2–6 passed 21, 9, 15, 6 and 26 checks respectively |
| Separate live integration | 8/8 passed, including quote and bar streaming |

Counts overlap across verification runs. The default runner counts Phases 3 and 4 within the 353 existing tests and adds 299 checks from the other offline groups. Browser tests use synthetic provider inputs and real local transports. The live suite was run separately.

## Local datasets and performance

The CLI populated the local cache under `data` during implementation. The final candidate repeated both CLI windows with cache reuse enabled and verified the stored generations. AMEX:SPY and NASDAQ:AAPL, NVDA, AMZN, GOOGL and TSLA each covered 1,254 daily bars from 2021-12-31 and 151 hourly bars from 2026-11-30 through 2026-12-30. All 22 price generations passed metadata, checksum, session and finite OHLC checks. The five equities supplied 35 fundamental series. SPY followed the ETF macro fallback. Seven US calendar partitions covered the extended 2021–2027 window. Verification took 1.31 seconds. Generated data stays local.

The [benchmark](../../scripts/benchmark_phase7.py) measured 200 isolated paper transactions. Median was 0.217 ms, p95 was 0.275 ms and maximum was 0.452 ms. All finished under 2 ms. Eight workers competing for 80 reservations reached four concurrent slots and released all of them. The simulated 5,000-event, five-reconnect test took 3.90 seconds. These measurements describe this machine and workload.

## Limits and rollback

M2 now explicitly uses its original legacy split. M3 keeps automatic device selection and the 0.85 threshold. The Apple GPU passed. A separate forced CPU diagnostic scored 0.84827 and failed. Exact refitting checks repeatability on the chosen backend. CPU portability remains unresolved.

The binding lacks authoritative split and dividend events. Unverified revisions pause paper trading and preserve the ledger. Live verification does not establish future feed availability.

Protected identities matched the Phase 2 reference and Phase 0 inventory. The two idle sidecars remain absent under PHASE4-NOTE-20261229-WAL-SIDECAR-CLEAN-CLOSE. The three pre-v1 backup files remain untracked. Frozen v3 and upstream remain pinned. Tests used disposable databases and caches.

For rollback, revert Phase 7 commits newest first on a separate branch back to the Phase 6 tree. Keep the environments, snapshots, paper artifacts, database and backups intact. No database downgrade is needed for this phase.
