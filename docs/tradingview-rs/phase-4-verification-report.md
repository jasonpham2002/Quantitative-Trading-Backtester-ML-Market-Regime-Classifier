# Phase 4 Verification Report — ML Leakage Corrections, Lookback Modes, `macro` (18F) & `full_quant` (24F)

- **Branch:** `codex/tradingview-rs-migration`
- **Starting commit (Phase 4 base):** `d210f4cf3e3a6196582a1c27598925f35949a1bb` (approved Phase 3 code `07be8d3ef32ae0ccd4a349724afb0000c26293f8`)
- **Prior Phase 4 submissions:** `4945d506bb71c54d39ba1dc3daafa36f3782974a` (parent source `755273add56b200754c779e1063ceff2d3f4fb76`), `0fb6f0bffd85b83825d9eb0debe00e4f6f827240` (parent code `28622784000b7a9c34d632ba814d64fcedfd2829`)
- **Candidate code commit (final approved):** `26207e08f0e82d24681641ac55791bf464940c91`
- **Prior audited Phase 4 pass:** `0e4fcdeb5e01fddf1960ab03716eadb2d710d9cc` (report/evidence preserved in `historical_0e4fcdeb_verification_summary`)
- **Frozen `v3`:** `5bd22a699ab1e949c88b849160f8eb82bbf6f612` (unchanged)
- **Upstream `tradingview-rs`:** `/Users/jasonpham/tradingview-rs/tradingview-rs` at `5794fe4a6f0cfc94383d588f59a389b2ab193389` (binding `0.4.7`, read-only, clean)
- **Evidence JSON:** [phase-4-evidence.json](phase-4-evidence.json)
- **Status:** **Dual independent review approval achieved** (`Neon High` frozen `NITS ONLY` / `Ship` on `6eb7d1d3f0766b419bd15680b41df6307c1799ad`; `Astra Medium` `NITS ONLY` / `Ship` on `26207e08f0e82d24681641ac55791bf464940c91`). All Round 48 offline, baseline, browser, and isolated regression gates green on `26207e08f0e82d24681641ac55791bf464940c91`. Local only (nothing pushed); Phase 5+ not started.

## Final Dual-Approved Closeout (Rounds 13–48 through `26207e0`)

### Dual Independent Review Approval (Freeze-on-Pass)
- **Reviewer 1 — Neon High (`gemini-4-neon`, `thought_level: high`, Round 45, `6eb7d1d`):** **`NITS ONLY`** (`Verdict: Ship.`, 0 Critical, 0 Important, 4 optional Minor nits). Frozen out of subsequent rounds upon passing.
- **Reviewer 2 — Astra Medium (`gpt-6.3-astra`, `reasoningEffort: medium`, Round 48, `9048cbc..26207e0`):** **`NITS ONLY`** (`Ponytail verdict — Ship.`, Ready to merge, 0 Critical, 0 Important, 1 optional Minor Node portability nit). Verified final follow-up diffs without contradicting Neon's accepted architecture.

### Summary of Hardening Landed Between `0e4fcdeb` and `26207e0`
- **Persistence, replay & manifest invariants:** Strict JSON/bigint/finite-numeric validation across `save_run`, `upsert_job`, and API schemas; exact integer `starting_capital` equality; calendar-window UTC/ISO/year-filter replay bounds; unconditional legacy SHA verification; full `metrics` and WFA `stitched_metrics` contracts; complete manifest/config/fitted-summary reconciliation.
- **ML split boundaries, sequences & hyperparameters:** Sealed Test isolation; dynamic `_resolve_val_ctx` for `seq_len >= 62` under `purged_v2` (and single-split guard); `seq_len=1` support; HPO fold sequence isolation; active `train_ratio`/`val_ratio` bounds (`0 < tr < 1`, `0 < vr < 1`, post-clamp `tr + vr < 0.95`); short-fold WFA HPO `None` fallback normalization aligned between `engine.py` and `history.py`; sweep integer/number axis bounds (`< 2^53` span), invalid hybrid cell exclusion, zero-score ranking, and inactive `PureMLStrategy` `threshold` handling; retained strict explicit `None` rejection for all six unconditional ML settings (`enable_hpo`, `enable_cv`, `hpo_budget`, `hpo_metric`, `cv_mode`, `ensemble_weighting`).
- **Unified `ml_diagnostics` persistence validation:** Shared `_validate_ml_diagnostics_dict` across `save_run` and completed `upsert_job` enforcing required `classification` and `confusion_matrix` fields, nullable `list[str]` `pit_disclosures` (also checked on `data_provenance`), and required nested `hpo` (`best_score`, `best_trial_id`, `n_trials`, `metric`, `budget`, `trials[]`) and `cross_validation` (`mode`, `n_folds`, `purge_gap`, `summary`, `folds[]`) fields.
- **Job lifecycle concurrency & monotonic frontend state:** Immutable `replace(job)` snapshot on `cancel()`, `_broadcast_global_locked` atomic summary refresh + FIFO broadcast under `self._lock` with SQLite eviction fallback, `_finish_error` terminal guard, SQLite terminal-status monotonicity in `_upsert_job_record` (preserving `PersistenceInvariantError` for `completed` downgrades), and pure monotonic `mergeJobSummary`/`mergeJobUpdate`/`mergeJobList` in `web/frontend/src/utils/jobState.ts` wired across all four `setJobs` sites in `web/frontend/src/App.tsx`.
- **Clean-close idle WAL sidecar note:** Documented user-authorized `PHASE4-NOTE-20261229-WAL-SIDECAR-CLEAN-CLOSE` in `docs/tradingview-rs/phase-2-db-integrity-reference.json` with narrow `IDLE_WAL_SIDECAR_PATHS` handling in `scripts/phase0_readiness.py` and `tests/test_runner_safety.py`; `data/runs.db`, the 3 backups, and the 8 untouched files remain strictly hashed.
- **Isolated regression coverage:** Portable `fake_repo` WAL integrity test covering all 5 sidecar cases with zero live-repo writes, deterministic cancel/broadcast/eviction race tests, HPO/CV/classification/disclosure persistence rejection tests, `seq_len=65` `val_ctx` tests, and `test_r48_frontend_job_state_merge_and_app_wiring`.

## Historical Astra Remediation of `1fb52eb`

1. **Composite graphs:** Shared validation binds primary/split acquisition identity, fundamental role/issuer/lag/logical keys, immutable auxiliary ownership, calendar partition identities, composite digests and exact reference lists. Creation, reads/replay, atomic persistence and reference GC use it. Invalid creation preserves payload bytes, persistence invokes no callback, and retained malformed graphs abort GC before deletion.
2. **CLI calendar context:** Engine and CLI share the prior 60-day/forward 45-day acquisition bounds. CLI caches the adjacent partitions needed by offline backtests while preserving requested export dates/instants. The 2023 fixture exports 18 events; offline and online consume 20 events with equal metrics and no input warning.
3. **Raw response schema:** Blank economic-event IDs are rejected. Raw point objects require a value attribute, including explicit null. Nonempty fundamental DataFrames require timestamp/value fields and consistent supplied symbol/exchange/canonical-symbol/metric/period columns. Genuine nullable observations and empty controls remain valid; initial and refresh faults preserve healthy bytes.
4. **Five observed quarters:** Revenue YoY remains unknown until each causal prefix contains at least five distinct reconstructed quarters, even if a prior-year timestamp match already exists. Missing flags remain set and the frozen Train median is used until the fifth observation is available.
5. **CLI failure reporting:** Partial/total fundamental failures populate accurate statuses and failed entries with nonzero exit. Successful OHLCV and individual fundamental exports survive. Calendar acquisition failure also retains successful OHLCV exports and returns structured failure.
6. **Bounded chunking:** Overlap must be smaller than the effective capped calendar chunk span before dispatch. Equal/greater overlap makes zero requests; a valid one-day chunk with zero overlap dispatches exactly twice for a one-day-plus-five-second request.

All eight new methods fail against the exact `1fb52eb` archive (16 assertion failures including subtests, zero errors) and pass on this candidate. The preceding 90 methods remain green. Actual archived v1/v2 18F and v3 24F backtest, sweep, WFA and saved inference results reproduce exactly, with original manifest bytes/IDs unchanged. Frozen fixtures, assertions and tolerances are unchanged. The adjacent missing point-value attribute also failed on 238f781 and now passes; explicit null values remain supported. Two draft test setup mistakes (reading Parquet as CSV and omitting positive-control fundamental data) were corrected before the exact-file fail-before proof and committed gates.

## Historical Astra Remediation of `f0e7d7c`

1. **Release-time session decay:** New `train_only_zscore_winsor_v3` keeps release timestamps separately from bar eligibility. Only truly simultaneous events average. The signal decays between releases and from the last release to the decision cutoff by actual exchange sessions, excluding weekends and holidays. Monday/Friday and opposite-sign weekly releases, separate intraday releases, Good Friday pre-window zeros, exact-cutoff exclusion and fitted/inference parity are checked. Strict `< cutoff` and Train-only sigma fitting remain intact.
2. **Calendar window ownership:** Every raw normalized record must belong to its actual dispatched chunk before subdivision, deduplication, final filtering or publication. Wrong-year and in-year/wrong-chunk faults preserve existing cache bytes. Inclusive overlap bounds, legitimate duplicate events across adjacent chunks and genuine empty responses pass.
3. **Native fundamental identity:** Symbol, exchange, metric and period are checked before normalization or empty publication, using the pinned Rust client's request-echo contract. Initial/refresh and empty/nonempty mismatches preserve healthy bytes. All five native `FinancialPeriod` representations and existing metadata-free point/DataFrame fallback controls are handled; existing metric/period restrictions remain intact.
4. **Configured errors:** Backtest HTTP 422 and sweep/WFA insufficient-data errors describe the configured horizon and its mode-specific units, plus lookback mode. Horizon 60 is verified in all three modes; the static five-day horizon and fifty-day warmup claims are removed from these paths.

All six new methods fail against the exact `f0e7d7c` archive (11 assertions including subtests, zero errors) and pass under this candidate. All preceding 84 Phase 4 methods remain green. Genuine archived `b0d365c` v1 and `f0e7d7c` v2 runs match exactly across backtest, sweep, WFA, original manifest bytes/IDs and all 851 × 18 saved inference values. Historical computations remain explicit and disclosed; latest fitting uses v3. Frozen fixtures, baseline assertions and tolerances are unchanged.

## Historical Astra Remediation of `b0d365c`

This records the earlier v2 pass. Subsequent review found its weekly grouping and holiday-counting defects; v3 corrects those as recorded above. The earlier ordinary-session tests and v1 replay results remain historical evidence.

1. **Elapsed-session decay and versioning:** Current v2 transforms apply elapsed-session decay once, then add the release impulse. Zero releases preserve the same five-session half-life as no releases. The pre-window path uses the same rule; same-session intraday updates do not add time decay, and simultaneous mapped events retain averaging. Train-only scale fitting and strict release cutoffs remain intact. Latest fits record `train_only_zscore_winsor_v2`; saved v1 fitted states and pinned v1 manifests explicitly retain their historical computation for exact replay, with a PIT disclosure. Unknown transform versions fail explicitly. A run and complete Train matrix generated by the actual archived `b0d365c` code replay bit-for-bit under this candidate, including metrics, equity, manifest ID and original bytes.
2. **NaT and malformed containers:** The raw timestamp guard rejects pandas NaT explicitly, including a genuine installed-binding event carrying `-(2**63)`. Fundamental responses require supported point collections or a DataFrame fallback, and calendar responses require event collections; `None` and other malformed response containers cannot become empty published snapshots. Initial/refresh fault matrices preserve healthy bytes. Genuine native typed empty points/events and nullable observations remain supported.
3. **Mode-specific horizon semantics:** The existing field name `prediction_horizon_bars` remains compatible. API metadata and diagnostics add mode units, duration descriptions and duration seconds where meaningful. Sidebar, diagnostics, sweep/WFA forms and results display bars with nominal duration, trading sessions with variable calendar duration, or calendar days with minimum UTC duration and next-observed-bar resolution. Hourly target-reference tests demonstrate different bar spans for the same configured H. A new browser scenario switches all three modes across forms and submits them, checking posted-result metadata and visible descriptions. Numeric controls expose the duration text through accessible descriptions.

All five new methods pass. Against the exact prior `b0d365c` archive, four methods fail through five assertions; the new compatibility-API test errors because that source lacks the explicit legacy-version constant. The separate genuine archived-run probe establishes old-version parity directly. All 79 prior Phase 4 methods remain green. Frozen Baseline B uses an empty macro calendar, so its strict existing parity remains unchanged; nonempty-calendar v2 correctness is established by the new mathematical tests, not by that frozen baseline. No fixture, parity assertion or tolerance was changed. The first draft browser locator used an exact tab label and was corrected to the existing matching convention before committed gates.

## Historical Astra Remediation of `990d828`

1. **Raw fundamental time coordinates:** Point and DataFrame fallback paths require integer nonboolean Unix seconds within the nanosecond timestamp representation. Missing, Boolean, nonintegral, string/container, nonfinite and out-of-range values raise before conversion or deduplication/publication. DataFrame validation reads the original typed column so iterrows upcasts cannot reject valid integer data. Both initial-fetch and refresh matrices leave cache payloads unchanged; real binding inputs, nullable observations, future timestamps and genuine empty results remain supported.
2. **Raw calendar coordinates and importance:** Dates use the shared timestamp guard. Importance accepts genuine pinned-binding enums, integer -1/0/1 and existing named levels, while malformed/missing/Boolean/nonintegral/out-of-domain inputs raise instead of becoming medium. Every returned row validates before chunk subdivision, deduplication and window filtering. A malformed date therefore cannot silently replace a healthy year with an empty partition. True empty calendar results remain publishable and readable offline.
3. **Retained derived source and result graphs:** The read-only reference registry includes input-manifest pins in History and retained completed-job configurations, top-level and nested, alongside result provenance. Existing records gain protection without rewriting configs or changing SQLite schema. The existing shared GC lock covers both source/result validation and atomic persistence. The actual saved configs for changed backtest, sweep and WFA jobs are resubmitted unchanged after a 91-day GC and preserve metrics and result-manifest IDs. Tests verify source/result ownership through History deletion and job expiry. An independent exact-source probe with no job rows confirms an existing nested-pin History config alone protects both graphs and releases them on deletion.

Five new test methods pass. Against the exact prior `990d828` archive, the four defect regressions fail with 70 assertions and 19 old conversion/range errors across subtests; the typed-input/nullable/empty-result control passes on both versions. All 74 prior Phase 4 methods remain green. The initial precommit API test used an integer-axis default for fractional thresholds; its test fixture now explicitly specifies numeric axes, without changing production behavior or any existing assertions/fixtures.

## Historical Astra Remediation of `7aa089f`

1. **Settings and fitted provenance:** Pinned API requests preserve unspecified controls through schema/model-dump round trips; direct and API runs inherit recorded feature set, split policy, lookback, horizon, flags, lag and fallback. Explicit false/default values remain overrides. An inherited horizon is validated against WFA purge settings before job creation. Exact replay retains its original metrics, 19-feature schema and manifest ID; legitimate changed or cross-mode analyses write immutable manifests matching actual settings and fitted states. Original bytes are preserved. History and completed-job persistence reject contradictory fitted summaries; History also validates explicit config settings.
2. **Retained-job GC protection:** The existing read-only reference provider reads completed retained job provenance in addition to History references. Existing saved sweep/WFA jobs gain protection immediately, without SQLite schema changes or a backfill. Input-manifest closure protects primary/split snapshots and manifests plus fundamental/calendar partitions. New completed TradingView results validate and commit under the shared GC lock. Tests remove all disposable active pointers, advance 91 days, verify every dependency survives and replay works, then expire jobs through the existing 50-record policy and verify their roots and unreferenced artifacts are released. Independent History references remain protected.
3. **Fundamental and raw-client validation:** Both acquisition and stored reads require nullable real nonboolean fundamental values. Invalid refreshes preserve healthy bytes. Raw client normalization rejects Boolean actuals/fundamentals and structured IDs before coercion, consistent with the pinned binding's declared types. Nullable controls and actual installed-binding EconomicEvent/FundamentalPoint objects pass. A separate exact-source probe writes correctly hashed/owned Boolean Parquet in disposable storage and verifies rejection through both real offline and explicit pinned read paths without mutation.

All six new regression methods fail against the exact prior `7aa089f` archive: 15 assertion failures across five methods, plus one error because the prior source lacks the extracted SQL helper used to test lock coverage. The separate GC test independently reproduces missing retained-job roots. All six and the prior 68 Phase 4 methods pass on this source. Frozen fixtures and historical live evidence are unchanged.

## Historical Astra Remediation of `03c8916`

1. **Calendar scalar schema and publication:** Incoming and stored calendar frames require nonempty string IDs/country/indicator, string ticker/title, integral nonboolean timestamps and importance, and real nonboolean actual/forecast/previous values. Legitimate `None`/`NA`/`NaN` observations remain valid. The shared validator exercises downstream sorting/deduplication before publication. Faulted initial fetches publish nothing; faulted refreshes leave healthy snapshot/pointer bytes unchanged and subsequent offline reads usable.
2. **Durable multi-input replay:** Manifest write failures raise and leave jobs failed with no successful result/history. History refuses incomplete new multi-input rows. The common engine pin resolver and synchronous job submission reject macro/full_quant primary-only pins with HTTP 409 before job creation across runs, sweeps and WFA. Old incomplete records remain readable; their exact-replay button and handler are disabled. The browser verifies latest reruns clear pins, succeed and save a new manifest. Advancing calendar actuals changes an unpinned latest control but preserves complete-manifest backtest metrics/equity, sweep cells and WFA folds/stitched metrics exactly. Primary-only basic/extended replay still works.
3. **Saved diagnostics and provenance:** Explicit nonpositive-equity boolean/counts distinguish zero/negative equity from missing observations, preserving NaN masks and core feature dimensions. Basic/extended set schema, transform and split provenance before returning. Actual persisted/read-back backtest histories and sweep/WFA job results retain PIT disclosures and missingness diagnostics, including the new equity flag. These descriptive diagnostics remain outside train-only fitted transform states.

All five new regression methods fail against the exact prior `03c8916` archive (18 assertion failures and 18 downstream TypeErrors, including repeated reads of the poisoned old calendar, across subtests) and pass on this source. The prior 63 Phase 4 methods remain green. Frozen fixtures and historical live evidence are unchanged.

## Historical Astra Remediation of `43f1727`

1. **Expected session closes:** Intraday `trading_day_scaled` targets and close-based lookbacks use the calendar's expected final bar. A truncated July 11 cannot flip the July 1 labels by substituting an earlier price; target/reference remain unknown. Prior-session features match the absence of that session's close. Legitimate early closes and DST are verified across equity session modes, FX and crypto. No missing prices are fabricated, and the finalized partial-window backtest is covered.
2. **Normalized calendar schema and counts:** Both incoming and persisted frames require the complete normalized calendar schema, including surprise inputs. `NaN`/missing numeric values remain valid. Acquisition counts must be integral and internally consistent before initial/refresh publication; existing payloads survive rejection. New pointers retain raw-event counts, and persisted reads validate available count metadata. Older well-formed pointers lacking that newly stored count remain readable.
3. **Persisted inference:** Actual JSON-roundtripped single/sweep/CV/WFA summaries directly drive target-free inference without external key remapping. Existing `mean`/`std` names remain supported alongside internal aliases. New summaries include missing-flag/fallback metadata, and older summaries remain compatible. Shape/order, version, finite-scaler and complete-transform checks reject malformed states. Both 24F and optional-flag schemas are exercised.

All four new regression methods fail on a disposable archive of `43f17276d7e11945acb2e722f3a78d0d05d1590f` using the exact committed test file (66 reported failures including subtests, zero errors). All four and the preceding 59 methods pass on this candidate. Two in-memory test generators now use calendar-correct closing timestamps; assertions, tolerances and all frozen fixtures are unchanged.

## Historical Astra Remediation of `34d6826`

1. **Observable history and supervised samples:** Macro EWM uses all observable events, even when their associated rows lack future labels. Sequence windows and prior context use a separate feature-valid history; supervised samples are selected after transformation. The missing-November-10 reproduction now matches target-free inference exactly for `1D` and `1h`, across single splits, four-way splits and CV folds. Train-only fitting and purging remain intact.
2. **Sequence callers and the ensemble boundary:** Observable coordinates survive HPO slicing, soft-voting conversion and permutation diagnostics. Real LSTM, HPO, ensemble, backtest/CV and WFA fits/predictions are checked against independent inference windows. At the beginning of available feature history, ensemble predictions preserve left padding and 1-to-1 row alignment using only the first known row; stale or future context cannot alter that padding.
3. **Retained auxiliary generations:** Before any GC deletion, all present fundamental/calendar snapshots named in pointer history are validated for ownership and content, including entries outside the retained suffix. Misbound histories abort without changing payload bytes. Valid generations remain protected by retention, and already-pruned generations are allowed.
4. **Incoming provider results:** Both cache writers verify returned identity/partition metadata, counts and contents before stamping requested ownership or publishing snapshots/pointers. Initial-fetch and refresh faults preserve active pointers and history. Tests inject genuine JPM results into AAPL requests, wrong-year calendar results, plausible headers with wrong rows, invalid counts and malformed timestamps. These are fault-injection checks, not observed live provider incidents.

All five new regression methods fail on a disposable archive of `34d68264b4cf599249572764a8fc698fcee2b167` using the exact committed test file (13 reported failures including subtests, zero errors). All five and the preceding 54 Phase 4 methods pass on the current candidate. Frozen fixtures and historical live evidence are unchanged.

## Historical Astra Remediation of `fb5cd7e`

1. **Auxiliary ownership and contents:** Fundamental and calendar snapshots bind their identity in immutable Parquet metadata. Cache reads, pinned replay and GC share ownership/content validation. Valid hashes pointing to the wrong metric, symbol, year, country or importance are rejected even when pointer counts look plausible. Tests also forge matching identity headers around incompatible rows, check row-count mismatches, and compare every cache file byte before/after aborted GC. Corruption is propagated rather than converted into unavailable inputs.
2. **Missing exchange sessions:** `purged_v2` daily and intraday `trading_day_scaled` windows use the expected exchange calendar. Removing July 6, 2022 preserves the July 1 five-session target on July 11 and the July 11 five-session return. When the target session itself is absent, label/reference stay unknown. No synthetic OHLCV rows or filled prices are returned. Non-session input rows remain unknown; legacy and weekly contracts are preserved.
3. **Causal fiscal periods:** A short timestamp gap cannot create an additional sparse quarter. Dense rows use explicit period markers or synchronized joint study transitions across all seven metric prefixes, each validated against 70..115-day cadence. The actual provider-column shape with daily raw indices produces exactly the same Train matrix as explicit fiscal markers; equal revenue quarters survive. Single-study noise and uncorroborated flat spans fail closed. Future marker changes preserve Train matrices and eligibility.
4. **Actual selected CV transforms:** The main-backtest CV path records each selected fold's requested/effective schema, fallback, eligibility and complete fitted transforms in diagnostics and the input manifest. The real XGBoost/HPO test selects 18F/24F/24F across three folds, compares stored means/stds and eligibility to the selected states, and checks identical offline replay diagnostics and metrics.

All seven new regression methods fail against a disposable archive of `fb5cd7ea3f191f001991bc6e9636bfdc449fdccc` using the exact committed test file (50 reported failures including subtests, zero errors), and pass on this candidate. The previous 47 Phase 4 methods also pass. The short intraday interval test generator now uses actual exchange sessions instead of business weekdays containing holidays, retaining its session counts, assertions and tolerances; frozen fixtures are unchanged.

## Historical Astra Remediation of `0b1fc7f`

1. **Causal fundamental eligibility:** Revenue period density and identity are evaluated on availability prefixes. A fold consults only its available training prefix. Adding 25 daily revenue timestamps entirely in Sealed Test preserves Train schema, matrices, labels, macro scales, winsorization bounds, medians and Z-score values. Direct Pipeline, WFA and sweep checks cover these values; WFA and sweep also compare actual fitted logistic weights.
2. **Split-only primary replay:** When the pinned primary is already split-adjusted and no secondary split role exists, replay reuses that primary Close. Tests disable the provider, advance the pointer, and compare all backtest metrics/equity points, sweep cells and WFA stitched metrics.
3. **GC preflight:** All relevant fundamental/calendar pointers are validated before any family is deleted. Invalid syntax, empty pointers, bad active hashes and bad histories abort without changing any cache file bytes; valid positive control deletes an orphan. The preflight retains the existing Level 2 exclusive locking order.
4. **Selected HPO schema:** WFA reports and persists the selected model's inner transform state when HPO refits. The real XGBoost test exercises an outer `full_quant` / inner `macro` fold and compares the stored schema, means, standard deviations and full macro scales against the selected state.
5. **Weekly session scaling:** `trading_day_scaled` windows and horizons use actual exchange sessions, including holidays. For July 1, 2022, July 8 is only four sessions later; a five-session target selects the first available weekly observation on July 15. Lag cutoffs select the last observation at/before the requested session boundary. Weekly sampling limits are disclosed; `bar_native` formulas remain unchanged.
6. **Currency and full fitted provenance:** Unknown/mismatched statement currency defaults to `macro` (or errors when strict fallback is requested). Reporting currency comes only from consistent actual fundamental metadata; it is never inferred from ticker or trading currency. The instrument's verified `quote_currency` supplies trading currency. Synthetic 24F fixtures explicitly supply reporting currency. All three modes persist complete macro scales, fundamental transforms, eligibility, ordered columns, means/stds and versions. Pinned replay also restores top-level `feature_schema_version` and `split_policy`.

All seven new regression methods fail on a disposable archive of `0b1fc7fa7125b2c43ae8c17a1aa1cfe0e1e0750c` (nine reported failures including currency subtests, zero errors) and pass on the corrected code. The archive uses the exact committed regression file. Original frozen fixtures and historical live evidence remain unchanged. No assertion tolerance was loosened.

## Historical Carbon Remediation of `d358acf`

- Resumed the interrupted edits on `d358acf6ffdd64c28fefd079dcd7528c3586bb07` without resetting, changing branch, or touching the protected database/backups. Code and tests are committed locally as `fec3b4d61ff3a6f24d14c641e676fd8e27bdd137`.
- Canonicalized nested snapshot/replay/input pins, dataset version and transport flags at the shared backend resolver. Legitimate nested inputs survive normalization; conflicting explicit fields, including null pins, fail closed. Model dumps revalidate idempotently and persist no stale nested transport or horizon aliases.
- Added shared UI normalization for all seven Phase 4 fields. Verified real browser POSTs after old History Load/edit/Replay/Rerun Latest, model auto-feature changes, `full_quant -> macro`, strategy changes, sweep-cell launches and WFA-fold launches. Sweep/WFA derived Cache Only now includes input-manifest pins in its exclusion. WFA returns canonical `base_params` and launches a fold from its training start so it retains the feature configuration and sufficient warmup history.
- Persisted exact UTC ISO-8601 primary/split-series bounds for intraday manifests, preserving daily date-only behavior. Offline replay after pointer advance matches bars and metrics across direct calls, synchronous API, jobs, sweeps and WFA, including non-midnight partial days, early closes, DST, extended-session UTC rollover and overnight FX. Old date-only manifests remain readable.
- Rejected every `provisional_bar_included=True` manifest synchronously with HTTP 409 before queued jobs or SQLite writes, even when its policy marker is missing or contradictory. Tests check both nested/top-level pins, persisted job count, history count and finalized positive controls.
- Recomputed all 14 protected identities against the accepted Phase 2 reference, corrected only the erroneous AMZN hash in the evidence, and verified all five frozen fixture hashes plus `v3` and upstream HEAD unchanged.

## Phase 4 Commits (Local Only)

| SHA | Summary |
| :--- | :--- |
| `b26ee7adef3308651486f2a0d9dbf72dc68ca9d3` | Phase 4: add PIT macro/fundamental features, `purged_v2` splits, and multi-input cache manifests |
| `9aef685511bde36ab2eec771131a60aa1aeb7af4` | Phase 4: wire `purged_v2`, 4/14/18/24 schemas, `val_tune` sweeps, manifests, CLI, API, and UI |
| `ba7ee010ffc9e9c2335b285ab3e12efd0141d44b` | Phase 4: add leakage/quant tests, frozen Baseline B, browser smoke, and `legacy_v1` opt-ins |
| `755273add56b200754c779e1063ceff2d3f4fb76` | Phase 4: reload page before History check in browser smoke harness |
| `4945d506bb71c54d39ba1dc3daafa36f3782974a` | docs(phase4): record verification report and evidence |
| `09fffc1b3540a083f05a335ffd9460853d314ca4` | phase4: remediate Codex and Carbon audit findings (validation, purging, macro cutoffs, replay, GC, UI) |
| `d7beb3ad9897c1ed86a1d8043a8e6c48220e1e1a` | phase4: lazy-import `SnapshotIdentityMismatchError` in `engine.py` for legacy venv parity |
| `28622784000b7a9c34d632ba814d64fcedfd2829` | phase4: guard `basic`/`extended` legacy venv `ex_dates` and fix sweep smoke button label |
| `0fb6f0bffd85b83825d9eb0debe00e4f6f827240` | phase4: update verification report and evidence for audit remediation |
| `d144e98375289fcc5ce6f8da465ec91890af493e` | phase4: resolve nested `input_manifest_id` before defaults and tighten session perturbation tests |
| `d358acf6ffdd64c28fefd079dcd7528c3586bb07` | phase4: record nested manifest pin and perturbation verification evidence |
| `fec3b4d61ff3a6f24d14c641e676fd8e27bdd137` | phase4: normalize replay configs and preserve exact intraday windows |
| `0b1fc7fa7125b2c43ae8c17a1aa1cfe0e1e0750c` | docs(phase4): record exact-commit remediation evidence |
| `09321862dd786728e252d2d81dba183a1e4e23f4` | phase4: fix causal eligibility, replay, GC and fitted provenance |
| `fb5cd7ea3f191f001991bc6e9636bfdc449fdccc` | docs(phase4): record exact-source Astra remediation evidence |
| `58a5095b0c533d1eab8c5a7f2c94ed1bfe4105af` | phase4: validate auxiliary ownership and preserve session and CV provenance |
| `3fbaeb87ecd722d583be750b63ac64056178e74f` | phase4: corroborate provider dense quarters and normalize GC paths |
| `34d68264b4cf599249572764a8fc698fcee2b167` | docs(phase4): record ownership session and CV remediation evidence |
| `6db334af070520f1e30ee5a883a9058317b881c0` | phase4: preserve observable history and validate auxiliary publication |
| `43f17276d7e11945acb2e722f3a78d0d05d1590f` | docs(phase4): record observable history and publication verification |
| `91dca9bba3e5710bcb121744ced79fa16937b560` | phase4: require session closes and restore persisted inference states |
| `03c8916a64a01ee3e556ee27212f0d41b416bb05` | docs(phase4): record session close and saved inference verification |
| `10f116c61d6a5712fe380ac0d39776c21077d8db` | phase4: require durable replay inputs and preserve diagnostics |
| `7aa089f38292fb83456850006c610be2e814f436` | docs(phase4): record durable replay and diagnostics verification |
| `0f7fa2cf6030588e47a0d5b2946a3b6c3d2172e6` | phase4: inherit replay settings and protect retained job inputs |
| `990d82896ac26430737261d7965c786919775fee` | docs(phase4): record replay settings and retained job verification |
| `d8d58897d2588c88c544a299d005e8004756afbe` | phase4: reject raw coordinate faults and retain source manifests |
| `b0d365c3b0a0516abdb1425c30364c9bf4490421` | docs(phase4): record raw coordinate and source lifetime verification |
| `f0e7d7cc0311694095138c39f79e314fa2b5b77c` | phase4: version elapsed macro decay and clarify horizon semantics |
| `1fb52ebeed5ef6a1c5bb515f46823d57b5b5180a` | phase4: preserve release-time decay and validate raw ownership |
| `238f78196da83f05b79ea314d7751d4a4cd2a2ab` | phase4: validate composite graphs and complete auxiliary CLI contracts |
| `0e4fcdeb5e01fddf1960ab03716eadb2d710d9cc` | phase4: distinguish missing fundamental values from explicit nulls |
| `758c13ad344cbed701967fb21b268439baa7b280` | docs(phase4): record composite graph and auxiliary contract verification |
| `e6cc7bc2fea1dc02a20e7be3813b89f17b21c351` .. `4114f31141f6c4a39d4387f12073777eb59d06c7` | Rounds 13–40: versioned fundamental/replay semantics, strict ISO/UTC/calendar bounds, exact capital/metrics contracts, bigint-safe errors, and persistence parity (full 69-commit list in `phase-4-evidence.json`) |
| `813150d7c7fba565886b0f1897e373ab4ed6773c` | phase4: persist jobs before publication and bound request integers |
| `0b051851d3911dbb454b86c83ee82f99cc34ca7d` | Phase 4: close executor failures, validate and rank sweep cells, guard numeric persistence |
| `38e326030d3b732444be47f07209d386d03eb4ce` | Phase 4: align sequence defaults, ignore inactive hybrid settings and reject unsafe sweep bounds |
| `6930f754fc17cef77a1a3621cda4d7f1addd31c6` | Phase 4: align tuned and fallback folds, bound queries and publish only persisted results |
| `6eb7d1d3f0766b419bd15680b41df6307c1799ad` | Phase 4: guard terminal job status, unify diagnostics validation, fix long-seq val_ctx, ratios/fallbacks and document clean-close WAL sidecars (Neon High frozen `NITS ONLY`) |
| `e8ef7594b4168d244a6e3872ac6da1907179133a` | Phase 4: guard global SSE/cancel responses against stale status, validate HPO/CV diagnostics and isolate WAL sidecar test |
| `9048cbc54c50a5aa895c82fd348b2cf3ef7b3a7f` | Phase 4: make cancel summary refresh and broadcast atomic under lock and guard frontend terminal job state |
| `26207e08f0e82d24681641ac55791bf464940c91` | Phase 4: preserve terminal job status across frontend snapshots and init loads and synchronize eviction test (Astra Medium `NITS ONLY` — final approved code commit) |

*(Followed by the Round 48 closeout docs commit.)*

## Targeted Blocker Remediation Pass (On Top of `0fb6f0b`)

1. **Codex-B1 — Nested `params.input_manifest_id` Resolved Before Identity Defaults**
   - Paths: `web/backend/schemas.py` (`_DailyDataOptionsMixin._apply_unified_phase4`), `web/backend/jobs.py` (`_build_job_label`).
   - Moved `resolve_and_validate_phase4_options(...)` ahead of defaulting `dataset_id`/`interval`/`adjustment`/`session_type` so nested `params={"input_manifest_id": ...}` behaves identically to top-level `input_manifest_id`: omitted identity and `fundamental_lag_days` fields remain `None` for manifest inheritance (and survive `model_dump()` -> `model_validate()` round-trips idempotently), while explicit conflicting identity/lag fields are preserved for `SnapshotIdentityMismatchError` (`409`).
   - Added a `dataset_id=None` label guard in `jobs.py:_build_job_label` (`"MANIFEST"` when `input_manifest_id` is set and `cache=None`).
   - Regression: `TestPhase4AuditOptionValidation.test_nested_and_top_level_input_manifest_pin_equivalence_and_replay` verifying `BacktestConfigRequest`, `ParameterSweepRequest`, and `WalkForwardRequest` schema + `model_dump()` revalidation equivalence, negative schema checks, actual offline (`provider=None`) non-SPY (`NASDAQ:AAPL`) replay after `v1 -> v2` pointer advance with non-default `fundamental_lag_days=30` across direct `engine.run_backtest`, `/api/backtest`, `/api/runs` + `/api/history`, `/api/sweeps`, and `/api/wfa` (both top-level and nested pins), plus `409`/`404` negative API checks with zero side effects.

2. **Codex-B2 — Un-Reindexed Session Perturbations, Exact Boundary Assertions & Causal Sweep Warmup**
   - Paths: `tests/test_ml_leakage_and_quant_features.py`, `Trading Strategies Backtesting System/sweep.py`.
   - Added `_assert_perturbed_interval(...)` asserting non-vacuity, exact first/last changed timestamps, exact in-window coverage, zero OHLCV/calendar/fundamental spillover outside `[start_ts, end_ts)`, and explicit zero Tune spill into Sealed Test.
   - Rewrote `test_path5_wfa_and_path7_sweep_independent_perturbations` to index `df = to_session_frame(df_raw, start="2020-01-02")` **once** and perturb `df` directly with zero post-perturbation reindexing (covering Path 5 WFA `logistic_regression` and `xgboost` with `val_ratio > 0`, and Path 7 Sweep `val_tune` independent Val / Tune / Sealed Test perturbations for both `MLHybridStrategy` and `PureMLStrategy` plus non-vacuous `sweep_eval_split="test"` checks).
   - Strengthened all remaining perturbation tests (`test_perturbation_invariance_val_tune_test_never_leak_into_train` tightened to exact `val_df.index[0]`, `test_sweep_val_tune_default_sealed_test_and_warning_on_test`, Paths 1–4 & 6, `test_variable_length_target_cutoffs_1h_early_close_invariance`, and `test_p0_2_cv_hpo_no_future_fold_leakage`) with exact boundary and non-vacuity assertions.
   - Hardened `sweep.py` to slice `warmup_df = full_df.loc[full_df.index <= sim_df.index.max()].copy()` before building per-cell strategies so post-Tune bars are never passed into strategy builders (matching `walk_forward.py`).
   - Zero production leaks surfaced under the tightened un-reindexed §9.4 perturbation matrix.

## Prior Audit Remediation Pass (Retained From `09fffc1..2862278`)

1. **Codex #1 — Unified Option Resolution & Strict Validation** (`pipeline.py`, `engine.py`, `sweep.py`, `walk_forward.py`, `schemas.py`, `app.py`, `jobs.py`) — fixed dropped top-level `feature_set`, blocked `legacy_v1` on new TV datasets, rejected malformed/conflicting/negative lag/zero horizon/invalid manifest/pin-vs-refresh requests with zero side effects and `404`/`409`/`422` mapping.
2. **Codex #2 — Independent §9.4 Perturbation Matrix** (`test_ml_leakage_and_quant_features.py`) — Paths 1–7 independent `Val`/`Tune`/`Sealed Test` perturbations plus variable-length `1h` early-close target cutoffs (further tightened in `d144e98`).
3. **Carbon P0-1 — Path #7 Inner HPO** (`preprocessing_pipeline.py`, `engine.py`) — `inner_state` fit strictly on `inner_train`, contiguous `iv_ctx`/`tu_ctx`, coordinate-consistent OOS evaluation, fail-closed insufficient-bars handling under `purged_v2`.
4. **Carbon P0-2 — `enable_hpo=True, enable_cv=True` Future-Fold Leakage** (`engine.py`) — causal per-fold HPO under `purged_v2` without injecting single-split `cv_params`.
5. **Carbon P0-3 — Macro Cutoffs, Pre-Window Decay & `[0, 1]` Scaling** (`macro_features.py`, `preprocessing_pipeline.py`) — delegated to `MarketCalendar` across all 7 intervals, early closes (`13:00 ET`), `1W` closes, `FX_24_5` `17:00 ET` rollover, `CRYPTO_24_7` UTC midnight, pre-window elapsed-session decay, `[0, 1]` scaling, `basic`/`extended` legacy `.venv` guard.
6. **Carbon P0-4 — Multi-Input Manifest Replay & Identity** (`tv_cache.py`, `engine.py`, `sweep.py`, `walk_forward.py`, `pipeline.py`, `schemas.py`) — primary OHLCV pin resolution in Sweep/WFA, full identity validation (`409`), calendar window slicing, manifest-only non-SPY API requests, provisional-bar guard, lazy `SnapshotIdentityMismatchError` import.
7. **Carbon P1-1 — Atomic Secondary Refs, Single Manifest Write, GC & Canonical Aux** (`history.py`, `tv_cache.py`, `engine.py`) — Level 2 `LOCK_SH` checks, atomic `kind="input_manifest"` refs in `BEGIN IMMEDIATE`, single enriched manifest per backtest, `os.utime` on `write_once=True` reuse, Level 1 `LOCK_EX` writer locks, canonical symbol resolution, GC pruning & `keep_latest_per_key` across all 4 families.
8. **Carbon P1-2 — UI Stuck Manifest & Sweep/WFA Controls** (`backtest.ts`, `App.tsx`, `ConfigSidebar.tsx`, `DynamicParamField.tsx`, `ParameterSweepView.tsx`, `WalkForwardView.tsx`, `run_phase4_browser_smoke.py`) — clears `input_manifest_id` on edits/rerun-latest, disables `legacy_v1` on non-legacy TV datasets, forwards Phase 4 controls in Sweep/WFA with dynamic `purge_gap` up to `60`.
9. **Carbon P2-1 — Non-`bar_native` Explicit `purge_gap`, CV Reporting & WFA Cap** (`preprocessing_pipeline.py`, `engine.py`, `walk_forward.py`, `pipeline.py`, `schemas.py`) — explicit `purge_gap > horizon` across all 3 `lookback_mode`s, horizon-aware `cv_purge_gap` reporting, WFA `purge_gap <= 60`.

## Core Phase 4 Architecture (Retained Unchanged)

- Default `split_policy="purged_v2"`, `lookback_mode="bar_native"`, `include_missing_flags=False`, `non_equity_fallback="macro"`, `sweep_eval_split="val_tune"` (Test sealed; `"In-Test Selection Bias Warning"` on `"test"`), explicit `split_policy="legacy_v1"` opt-in for legacy parity.
- Exact ordered `BASIC_FEATURES` (4F), `EXTENDED_FEATURES` (14F), `MACRO_FEATURES` (18F), `FULL_QUANT_FEATURES` (24F); target-free `Pipeline.prepare_inference_features()` with zero tail drop.
- Quarterly fiscal-period reconstruction (`Q2 == Q3` preservation), strict backward `merge_asof(..., allow_exact_matches=False)` with `fundamental_lag_days`, split-only `Close` denominator for `fund_earnings_yield`, currency mismatch & `total_equity <= 0` guards, `tradingview-rs 0.4.7` string-keyed maps, TTM rejection on unsupported IDs, adaptive `<= 60d` calendar chunking.
- CLI flags in `scripts/fetch_data.py` (`--with-fundamentals`, `--with-calendar`, `--fundamental-lag-days`, `--calendar-countries`, `--calendar-min-importance`), `TradingNotebook.ipynb` explicit `legacy_v1` + offline-safe Phase 4 Appendix.

## Verification Results (Executed Directly on `26207e08f0e82d24681641ac55791bf464940c91`)

Counts are per gate; overlapping gates are not summed. Every application/test import used disposable `QUANT_RUNS_DB_PATH`, `QUANT_TV_CACHE_ROOT`, and `MPLCONFIGDIR`. Main execution used `.venv-tv-migration/bin/python`; the separately named legacy baseline check also ran in `.venv`. Full commands and timestamps are recorded in `phase-4-evidence.json`; raw logs are at `/private/tmp/quant-phase4-round48`.

| Gate | Result |
| :--- | :--- |
| Phase 0 strict offline | PASS — 68/68 |
| Phase 1 offline | PASS — 47/47 |
| Phase 2 offline | PASS — 53/53 |
| Phase 3 intraday/calendar | PASS — 10/10 |
| Phase 4 offline, including CLI flags and frozen Baseline B parity | PASS — 200/200, zero failures/errors/skips |
| Baseline A, migration and legacy environments | PASS — 313/313 checks each, zero mismatches |
| Phase 4 Baseline B no-write safety guard | PASS — expected exit 2; fixture SHA-256 unchanged |
| Archived version & gap replay probes (`compat_v1..v3`, `gap_v1..v3_late`, `v3_identical_state`) | PASS — 8/8 exit 0 |
| Candidate regression, WS-A and WS-B | 347/347 unit/API and `e2e_4tier` exit 0 in each; M1, M4 and stress pass; only the known M2 syntax failure and M3 GRU ROC-AUC < 0.85 failure remain |
| Regression delta | No new regressions, changed signatures or reduced discovery (`has_new_regression: false`) |
| Frontend `npm run build` (`tsc && vite build`) | PASS; existing bundle-size warning retained |
| Phase 2 browser regression | PASS — 21/21 scenarios; zero console/page errors |
| Phase 3 browser regression | PASS — 9/9 scenarios; zero console/page errors |
| Phase 4 browser | PASS — 15/15 scenarios; zero console/page errors |
| Protected files | PASS — `validate_accepted_db_integrity_reference` returned `True []` (`data/runs.db`, 3 backups, and 8 untouched files exact SHA-256/bytes; 2 absent idle WAL sidecars documented under `PHASE4-NOTE-20261229-WAL-SIDECAR-CLEAN-CLOSE`) |
| Frozen fixtures and refs | All 5 fixture hashes unchanged; `v3` `5bd22a699ab1e949c88b849160f8eb82bbf6f612` and clean upstream `5794fe4a6f0cfc94383d588f59a389b2ab193389` unchanged |

All Round 48 gates were executed on clean committed `26207e08f0e82d24681641ac55791bf464940c91` with zero pending source modifications (`live_tv_integration` remains excluded/skipped in offline CI). Prior `0e4fcdeb` results are preserved under `historical_0e4fcdeb_verification_summary` in `phase-4-evidence.json`.

## Known Pre-Existing Failures (Kept Strictly Separate)

1. `tests/challenge_m2_harness.py:383`: `SyntaxError: invalid decimal literal` (`workspace_{A,B}:tests/challenge_m2_harness.py:line383_SyntaxError`, untouched).
2. Historical `tests/challenge_m3_harness.py:445`: `GRU ROC-AUC 0.8482743164500225 < 0.85` (`workspace_{A,B}:tests/challenge_m3_harness.py:GRU_ROC_AUC_LT_0.85`, untouched since prior Phase 4 `legacy_v1` opt-in).

## Explicit PIT, Data & UI Limitations

- **Live TradingView network probes not re-executed in this offline pass:** All blocker-remediation verification used isolated disposable storage and deterministic fixtures/stub providers; prior `ba7ee01` live integration results are preserved separately as historical evidence.
- **Anonymous fundamental depth:** Under TradingView anonymous access, `get_fundamental(..., n_bars=2000)` returned 8 sparse quarterly-like points (`median_spacing_days = 91.0d`), allowing at most 4 YoY comparisons before availability lag; early training folds degrade cleanly to `effective_feature_set="macro"` with explicit `feature_fallback_reason`.
- **Availability lag heuristic:** `fundamental_lag_days=45` is an explicit research heuristic, not SEC EDGAR filing timestamps or unrevised PIT vintages. TradingView also stamps 52/53-week fiscal quarters (e.g., Apple) near calendar quarter-end dates (`-2` to `-4` day offset).
- **Statement currency not exposed in Python binding:** Live Python responses omit reporting currency, so the corrected default degrades `full_quant` to `macro` unless verified reporting metadata is actually supplied. The 24F checks use explicit synthetic metadata; neither ticker nor quote currency is used to invent statement currency. Historical live 24F results belong to the earlier permissive policy and are not current eligibility evidence.
- **Financial-sector revenue caveat:** Phase 0 Probe 3 noted JPM `total_revenue` diverged from SEC EDGAR (`$469M` unexplained gap in Q4 2024); treat bank/financial `fund_rev_yoy` with caution.
- **Economic calendar revisions:** TradingView exposes latest revised `actual` values and potentially rescheduled event dates without first-release vintages.
- **History tab hydration on out-of-band API runs:** `App.tsx` refreshes SQLite history on initial load and after UI-launched run completion, not automatically on tab switch if a run was submitted directly via `/api/runs` outside the UI (`run_phase4_browser_smoke.py` reloads before opening History).
- **Old intraday manifests:** Date-only bounds retain their original coarse window semantics; the original missing times cannot be reconstructed. New manifests preserve exact observed bounds.
- **Build warning:** Vite still warns about the existing bundle exceeding 500 kB; no bundle refactor was included in this correctness pass.

- **Weekly sampling:** Exact session cutoffs operate on the available weekly observations; daily closes inside a weekly candle cannot be reconstructed. The selected target can therefore span more sessions than requested, and its actual observation timestamp is recorded.
- **Short-fold HPO:** The pre-existing minimum-length condition can skip HPO on short WFA folds; this pass preserves that behavior and reports the actual selected transform state.

- **Legacy auxiliary snapshots:** Older Parquet files without immutable ownership metadata are rejected on reads, refresh and pinned replay; an active pointer to one makes GC abort before deletion. Their bytes remain untouched. No unverified in-place migration was attempted.
- **Missing target sessions:** Missing prices remain unknown and may reduce usable session-based warmup/training history; a longer input window can be required.
- **Dense period evidence:** Uncorroborated seven-metric transitions fail closed to `macro`; a single study or daily row index never proves quarterly identity.

- **Sequence boundary:** Without earlier observable feature history, ensemble left padding repeats only the first known feature row. Missing prices and non-finite core feature rows are not filled.
- **Provider fault evidence:** No live provider misrouting was observed; initial/refresh rejection was verified by deliberate fault injection.

- **Session completion:** A finalized individual intraday bar does not imply the expected session-closing bar is present. Missing closes remain unknown; interior coverage still uses the existing diagnostics.
- **Saved inference:** Use one fitted state with a compatible configured pipeline; select a CV/WFA fold leaf explicitly. Malformed or unsupported states are rejected.

- **Incomplete historical inputs:** Multi-input records without a durable input manifest remain readable but exact replay is blocked. Re-run on Latest creates a complete new record; old history and protected cache bytes are preserved.

- **Derived provenance:** Explicit preprocessing changes and cross-mode refits can produce a new input-manifest ID. Omitted Phase 4 settings inherit the source manifest. Completed retained jobs are GC roots until expiry; History retention remains independent.

- **Source-config lifetime:** Source and result input manifests are independent GC roots while referenced by retained configs/results. History deletion and job expiry release their own roots; existing configs are never silently rewritten.

- **Macro transform versions:** Exact v1/v2 replay intentionally retains historical computations. Fresh v3 fitting preserves release timestamps and correct session counts; historical metrics must not be relabeled as v3.
- **Horizon durations:** Native-bar duration is nominal; session gaps and partial bars vary. Session-mode calendar duration varies, and calendar-time targets resolve to the next observed bar at/after the configured UTC duration.

- **Current M3 outcome:** Round 48 observed the known preexisting `GRU_ROC_AUC_LT_0.85` signature in both `workspace_A` and `workspace_B` (classified in `regression_delta.known_preexisting_failures`, `has_new_regression: false`; assertions/harness unchanged).
- **Node native TS import in tests (Astra Round 48 minor nit):** `test_r48_frontend_job_state_merge_and_app_wiring` executes `web/frontend/src/utils/jobState.ts` via Node native TypeScript type-stripping (verified on Node 26.15.0); older Node 18+ installations require type stripping enabled or compiling via `tsc`.

- **Manifest consistency:** A matching self-hash cannot make a contradictory role graph valid; invalid graphs fail at creation, replay, persistence and reference GC.
- **CLI acquisition versus export:** The cache stores the macro context needed by offline runs. Calendar exports retain requested bounds, and partial auxiliary failures leave successful exports available.
