# Market Data, Replay Inputs and Local Ledgers (`data/`)

Historical acquisition uses [`TradingViewProvider`](../Trading%20Strategies%20Backtesting%20System/tv_provider.py) and [`MarketDataCache`](../Trading%20Strategies%20Backtesting%20System/tv_cache.py). The [installation guide](../README.md#prerequisites-and-binding-pin) and [wheel manifest](../docs/tradingview-rs/approved_wheels.json) specify `tradingview-rs 0.4.7` at source `5794fe4a6f0cfc94383d588f59a389b2ab193389`. Preserve the original `.venv`; `.venv-tv-migration` is the verified migration environment. Local evidence does not establish other platform builds or current live availability.

## Dataset Identities and Storage

| Identity | Storage | Meaning |
| --- | --- | --- |
| `LEGACY:SPY_5Y` | `Trading Strategies Backtesting System/SPY_5_years` | Frozen 1,254-row research fixture and Baseline A input; never overwritten. |
| `LEGACY_CSV:<STEM>` | Existing top-level `data/*.csv` / `*.parquet` | Explicit local compatibility inputs; `LEGACY_CSV:SPY` differs from the frozen fixture. |
| `EXCHANGE:SYMBOL`, e.g. `AMEX:SPY` | Immutable cache snapshots and manifests | TradingView identity, interval, adjustment, session and dataset version; never silently substituted with a legacy CSV. |
| Pre-v1 saved runs | SQLite, `provider=legacy_unknown` | Stored results remain inspectable; unknown source identity cannot support an assumed exact replay. |

Bare symbols go through resolution; ambiguous exchanges require a choice. Qualified symbols preserve exchange and quote-currency identity. Supported intervals are `1m`, `5m`, `15m`, `1h`, `4h`, `1D`, `1W`; `3h` is rejected. Date-only ends include the exchange-local session date; explicit timestamps retain their instant.

The implemented cache root defaults to **`data/tv_cache/`**, overridden by `QUANT_TV_CACHE_ROOT`. Paths below are relative to that root, even where the migration plan uses `data/` schematically:

```text
tv_cache/
├── snapshots/ohlcv/<content_sha256>.parquet
├── snapshots/manifests/<manifest_id>.json
├── snapshots/fundamentals/<sha256>.parquet
├── snapshots/calendar/<sha256>.parquet
├── snapshots/input_manifests/<manifest_id>.json
├── ohlcv/<logical-key-slug>__<digest>.meta.json
├── fundamentals/<logical-key-slug>__<digest>.meta.json
├── calendar/<partition>.meta.json
├── locks/
├── .corrupt/
└── symbol_cache.json
```

The OHLCV logical key is `(provider, canonical_symbol, interval, adjustment, session_type)`. Pointer files retain the full key and dataset version; truncated filename digests are not a substitute for identity validation. Snapshots and manifests are immutable, atomically published and checksummed. Latest requests may refresh; pinned replay verifies ownership and bytes without acquiring substitute history.

## Persisted and API Schemas

| Artifact | Contract |
| --- | --- |
| OHLCV Parquet (cache schema `3`) | Exact ordered columns: `timestamp_utc` (`timestamp[ns, UTC]`), `Open`, `High`, `Low`, `Close`, `Volume` (`float64`), `is_finalized` (`bool`). Unique increasing timestamps, finite valid prices, positive Close, consistent OHLC bounds; Volume is nonnegative or missing and never forward-filled. Persisted bars are finalized. |
| Price replay manifest (schema `1`) | Binds content hash to full logical identity, instrument, provider revision, dataset version, fetch time, requested/effective adjustments, requested/sent session, coverage and revision state. Identical price bytes can belong to distinct identities; a content hash alone is insufficient. |
| Fundamentals Parquet | `timestamp`, `point_ts_utc`, `raw_index`, `point_index` (`int32`), nullable `value`, `fund_id`, `period`, `fundamental_lag_days`, `assumed_available_ts_utc`, nullable string `fiscal_period_id`; immutable ownership metadata binds the partition. |
| Economic-calendar Parquet | `event_ts_utc`, matching `scheduled_release_ts_utc`, Unix `timestamp`, `country`, `importance` (`int8`), `event_id`, `indicator`, `ticker`, `title`, nullable `actual`, `forecast`, `previous`, plus ownership metadata. |
| Composite input manifest | `input_manifest_v1` pins price, split-only price, fundamental/calendar dependencies and fitted transforms; feature schema `phase4_quant_v1`. Current fitting uses `train_only_zscore_winsor_v4`; older supported versions preserve their declared semantics or reject ambiguous replay. |
| API time series | `date` (daily/weekly exchange date or intraday UTC ISO), Unix-second `timestamp`, and `exchange_date`. Calendar-derived annualization and instrument/feed-delay provenance accompany results. |

The upstream binding does not echo an applied session: `sent_session_type` describes the request, `effective_session_type` remains unknown and `session_verification_status=unverified_upstream_request_only`. Crypto can fall back from dividend adjustment to unadjusted prices, with an explicit reason. Rejected coverage or corrupt/identity-mismatched inputs must not be bypassed as a cache miss. `--allow-partial-history` permits only recoverable depth shortfalls, not arbitrary invalid data.

Fundamental acquisition uses seven lowercase IDs: `total_revenue` FQ, `earnings_per_share_diluted` TTM, `net_margin` FQ, `return_on_equity` FQ, `free_cash_flow` FQ, `total_debt` FQ, `total_equity` FQ. Availability varies. ETF/other non-equity `full_quant` requests default to disclosed macro fallback. A default 45-day assumed reporting lag and latest revised economic actuals are **not** original point-in-time vintages. Currency, quarter reconstruction and eligibility limitations remain in `pit_disclosures`; earnings yield uses split-only Close.

## Prefetch and Explicit Exports

From the repository root after [installation](../README.md#quickstart), set a dedicated cache path before acquisition:

```bash
.venv-tv-migration/bin/python scripts/fetch_data.py \
  --tickers AMEX:SPY NASDAQ:AAPL NASDAQ:NVDA NASDAQ:AMZN NASDAQ:GOOGL NASDAQ:TSLA \
  --start 2021-09-02 --end 2026-09-01 --intervals 1D 1h \
  --adjustment dividends --session regular \
  --with-fundamentals --with-calendar --calendar-countries US \
  --calendar-min-importance medium --format parquet --out-dir ./exports --json
```

This command makes network requests; it is not an offline test or a verified coverage claim. Inspect `succeeded`, `failed`, per-metric statuses, row counts and snapshot/replay IDs. Exit `0` means no reported acquisition failures, `1` indicates partial/total acquisition failure, and parser validation uses `2`; successful exports survive partial failures. Use `--interval` for a single interval or `--intervals` for several. `--max-concurrency` is capped at four. `--cache-root` overrides cache storage; omitting `--out-dir` only populates the cache. CSV/Parquet exports are ordinary copies, not replay manifests. Protected legacy files cannot be overwritten.

`--force-refresh` reacquires rather than serving a cache hit. Incomplete trailing bars are excluded by default; `--include-incomplete-last-bar` opts out. `--fundamental-lag-days` configures the assumed lag. Calendar acquisition includes the same prior/forward context as the engine but exports only the requested window. Neither pagination nor an example date range establishes complete historical coverage; inspect the coverage report.

## SQLite, Paper Models and Retention

`QUANT_RUNS_DB_PATH` selects the database (default `data/runs.db`). [`RunHistoryStore`](../web/backend/history.py) uses WAL and migration locks. v1 adds provenance and `snapshot_refs` to runs/jobs, keeping older saved results inspectable. v2 is opt-in on paper-engine use and adds `paper_sessions`, `paper_orders_fills`, `paper_equity_points`, `paper_events_audit`, `paper_snapshot_refs`; ordinary historical startup does not enable v2. A WAL-safe, integrity-checked SQLite online backup precedes each pending migration. Do not copy just an active main DB file: committed frames may still be in WAL.

Paper financial balances, mutable feature/indicator state, fills, equity and audit events commit transactionally. `UNIQUE(session_id, bar_ts, side)` prevents duplicate fills. Checksummed model artifacts live beside the chosen DB under `paper_models/<session_id>/`; deletion first writes and verifies a content-addressed full-ledger JSON under `paper_archives/`, then removes session artifacts and records. Only flat STOPPED/FAILED sessions without pending flatten can be deleted. There is no force bypass or automatic ledger/archive retention purge.

Cache GC uses `prune_unreferenced_snapshots`: defaults retain the active generation plus two prior generations per key and protect recent unreferenced artifacts for 90 days. Saved runs, retained completed jobs, paper sessions and their transitive input-manifest dependencies remain pinned beyond age limits. GC validates identities, manifests and the reference registry under the shared/exclusive GC lock and aborts on unsafe/corrupt reference graphs. Use its dry-run mode and the complete store registry; never delete cache files by glob. Historical jobs retain the newest 50 terminal records; expiring a job removes that root, while independent History/paper references remain protected. Saved runs have explicit deletion, not the terminal-job limit.

## Recovery and Rollback

1. Stop the worker before a restore or version change. Keep a WAL-safe verified database backup, immutable cache/input manifests, paper models and archives together. Preserve pre-v1/pre-v2 backups, protected CSVs and the original `.venv`. Do not alter a production ledger during test verification.
2. At startup, interrupted historical jobs become failed. Paper recovery validates model/state checksums, defaults to PAUSED (`auto_resume` is explicit opt-in), and never retrains a saved model or retroactively fills missed decisions. Interrupted initialization becomes FAILED; interrupted flatten requires explicit reconfirmation. Use the dashboard/detail API to inspect the reason before resume.
3. **Unverified corporate-action revisions pause and preserve the ledger before execution.** The pinned binding lacks authoritative split/dividend events. Verified event details are required for reconciliation; ratio guessing, forced exits, automatic ledger rewriting or synthetic live events are not recovery options. A held session may remain paused indefinitely. Offline synthetic-event tests do not establish a live event source.
4. For rollback, work on a separate recovery branch and a disposable copied workspace first. Restore with the verified SQLite backup/restore helpers, not raw live-file replacement. A prior application requiring v1 must use a separate verified pre-v2 DB path; retain the v2 ledger and artifacts for recovery. Do not drop paper tables. A documentation-only Phase 7 rollback needs only its documentation changes reverted; detach live routes/watchlist for the Phase 5 feature rollback and follow the [Phase 6 rollback report](../docs/tradingview-rs/phase-6-verification-report.md#rollback) for paper code.

Set `QUANT_RUNS_DB_PATH`, `QUANT_TV_CACHE_ROOT`, `MPLCONFIGDIR` and `XDG_CACHE_HOME` to unique disposable paths **before any app/test import**. Test storage is separate from persistent operating storage. The [Phase 5](../docs/tradingview-rs/phase-5-verification-report.md) and [Phase 6](../docs/tradingview-rs/phase-6-verification-report.md) reports preserve commit-specific evidence; final release, live prefetch and benchmark verification are separate gates, not implied by these instructions.
