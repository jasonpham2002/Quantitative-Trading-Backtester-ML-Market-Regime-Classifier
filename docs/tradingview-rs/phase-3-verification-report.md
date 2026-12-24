# Phase 3 verification

The execution candidate is `07be8d3ef32ae0ccd4a349724afb0000c26293f8` on `codex/tradingview-rs-migration`. The [recorded results](phase-3-evidence.json) cover the candidate before the documentation commit. Phase 4 has not started.

## Acceptance checks

| Area | Result |
| --- | --- |
| Phase 2 prerequisite | 18/18 readiness checks passed on the starting commit `26e63d3` with the accepted database reference. The Phase 2 gate is tied to that source snapshot. |
| Compatibility | Phase 0, 1 and 2 offline suites passed 68/68, 47/47 and 53/53. Both Python environments reproduced all 313 legacy checks with zero mismatches. |
| Phase 3 | 10/10 interval and calendar tests and 31/31 provider contract tests passed with the pinned upstream checkout present. |
| Historical workflows | Independent crypto fixtures exercised all seven intervals through the engine, API, offline manifest replay, sweeps and walk-forward analysis. The one-minute sample retained 1,440 distinct points, 72 trades and 648 stitched walk-forward points. |
| Browser | The production build and all 21 previous and 9 new browser scenarios passed. No unexpected console or page errors occurred. The negative portfolio case returned HTTP 422 as expected. |
| Live | The pinned provider returned 22 distinct ordered SPY timestamps for each supported interval. Seven integration tests passed. A separate daily backtest replayed with zero provider calls and zero difference in total return. |
| Isolated comparison | Both candidate workspaces passed 147/147 unit and API tests and 89/89 end-to-end tests. Frozen v3 passed 135/136 and 136/136 unit and API tests respectively and 89/89 end-to-end tests in both. |
| Protected state | The 8 protected inputs, 3 accepted database files and 3 retained backup files matched their original hashes. No production restore or migration ran. The upstream checkout stayed clean at `5794fe4a`. |

## Decisions and limits

- The public daily and weekly date strings keep their date-only format. Intraday strings use UTC ISO timestamps. Integer timestamps are seconds. Daily equity dates with a known exchange session use the session close when converting a logical trading date to an instant.
- Annualization uses the nominal session factors in section 9.3 of the [migration plan](tradingview_rs_migration_plan.md). Elapsed time determines contiguous annualized returns. Regime slices use the nominal factor divided by bar count. An unrepresentable compounded return is null. Non-daily stress requests require the source run's factor.
- Daily portfolio resampling uses the last NAV of the UTC day. Union alignment carries closed-market NAV forward. Exact alignment needs at least five shared instants. Mixed-frequency exact portfolios use the coarsest interval and the limiting nominal session. The factor is a disclosed convention, not a forecast of how often market holidays or missing bars will overlap.
- The December 24 early close returned 210 one-minute bars in one SPY session. December 21–24 returned 25 hourly bars and 7 four-hour bars across four sessions. Four weekly samples covered November 30 through December 24. All four slices replayed offline.
- Browser runs used disposable storage and a deterministic provider. Bounded live requests checked actual provider behavior separately. Upstream history limits still apply.
- The isolated regression commands exited 1 on the known M2 line 383 syntax error and M3 GRU threshold failure. Neither signature changed. The frozen workspace A SPY failure cleared. Vite warned about a bundle over 500 kB.

## Reproduction

Use the migration environment and temporary database and cache paths. Run `python -m unittest tests.test_intraday_and_calendar tests.test_tv_contract` and the separate `--phase0-only --strict-phase0`, `--phase1-only` and `--phase2-only` modes of `scripts/run_all_tests.py`. Run `scripts/verify_legacy_baseline.py` in both environments. Compare `--existing-only --workspace-mode both` with each of `--source-mode frozen-v3` and `--source-mode candidate`. Build with `npm run build` in `web/frontend`, then run `scripts/run_phase2_browser_smoke.py` and `scripts/run_phase3_browser_smoke.py`. Network verification requires `LIVE_TV_TESTS=1` with `--include-live --live-only` on the runner and `--include-live` on `scripts/run_phase2_live_smoke.py`.
