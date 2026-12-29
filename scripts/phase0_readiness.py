#!/usr/bin/env python3
"""Requirement-derived Phase 0/1A readiness evaluator (C-01, C-04, A-01..A-06).

Separates the 6 distinct verification categories cleanly:
  1. frozen_v3_regression
  2. candidate_regression
  3. phase0_offline_contracts
  4. live_integration_smoke
  5. empirical_probe_matrix
  6. final_phase0_readiness

Derives PASS/FAIL strictly from individual mandatory requirements, exact unique
experiment identities, valid schema/provenance, and source fingerprints — never
from aggregate counts or subprocess exit codes alone.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
from pathlib import Path
import re
import subprocess
from typing import Any

EXPECTED_TV_RS_VERSION = "0.4.7"
EXPECTED_TV_RS_COMMIT = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
EXPECTED_FROZEN_V3_COMMIT = "5bd22a699ab1e949c88b849160f8eb82bbf6f612"
EXPECTED_CHECKPOINT_0FD45694 = "0fd45694b2a2d06c6813d9d698de15e6e9fc03d5"
EXPECTED_CHECKPOINT_EDF7F6F = "edf7f6f0ad1e0802d278bfa073eca8444f3120d1"
EXPECTED_CHECKPOINT_ED33788A = "ed33788a2bd38ca9dd885ffb09e13d4a6b0b3fdc"
EXPECTED_CHECKPOINT_1C2DB8F = "1c2db8f62f333315f6a55fcc09438e8940c99122"
EXPECTED_WHEEL_FILENAME = "tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl"
EXPECTED_WHEEL_SHA256 = "c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec"

EXPECTED_BASELINE_A_AUC: dict[str, float] = {
    "basic_raw": 0.8564545047064097,
    "basic_smoothed": 0.8443523083818916,
    "extended_raw": 0.8759524876736889,
    "extended_smoothed": 0.8676602420439266,
}

FROZEN_PROTECTED_FILES_11: frozenset[str] = frozenset(
    {
        "Trading Strategies Backtesting System/SPY_5_years",
        "data/SPY.csv",
        "data/AAPL.csv",
        "data/AMZN.csv",
        "data/NVDA.csv",
        "data/GOOGL.csv",
        "data/TSLA.csv",
        "data/runs.db",
        "data/runs.db-wal",
        "data/runs.db-shm",
        ".venv/pyvenv.cfg",
    }
)
PRODUCTION_LIVE_FP_FILES: tuple[str, ...] = (
    "Trading Strategies Backtesting System/market_calendar.py",
    "Trading Strategies Backtesting System/tv_symbols.py",
    "Trading Strategies Backtesting System/tv_provider.py",
    "Trading Strategies Backtesting System/tv_cache.py",
    "tests/test_live_tv_integration.py",
)
EXPECTED_LIVE_TEST_MIN = 7
MANDATORY_LIVE_TEST_IDS: frozenset[str] = frozenset(
    {
        "tests.test_live_tv_integration.TestLivePhase1ProviderAndCache.test_live_fx_completed_week_boundaries",
        "tests.test_live_tv_integration.TestLivePhase1ProviderAndCache.test_live_phase1_spy_5y_and_representative_assets",
        "tests.test_live_tv_integration.TestLiveSymbolSearchV3.test_symbol_search_v3_hl0_clean_vs_hl1_markup",
        "tests.test_live_tv_integration.TestLiveTradingViewBindings.test_probe_3_fundamentals_all_7_ids_aapl_and_jpm",
        "tests.test_live_tv_integration.TestLiveTradingViewBindings.test_probe_4_economic_calendar_us_non_empty_1y",
        "tests.test_live_tv_integration.TestLiveTradingViewBindings.test_probe_5a_historical_tiers_adjustments_sessions_and_polling",
        "tests.test_live_tv_integration.TestLiveTradingViewBindings.test_probe_5b_subscribe_quotes_and_bars_with_companion_iterators",
    }
)
MANDATORY_PHASE0_ANCHOR_TEST_IDS: frozenset[str] = frozenset(
    {
        "tests.test_tv_contract.TestSymbolSearchIdentityVerification.test_01_wrong_exchange_pair_rejected",
        "tests.test_legacy_regression_baselines.TestLegacyBaselineAEnforcement.test_all_frozen_legacy_baseline_checks_pass",
        "tests.test_runner_safety.TestUnifiedRunnerSafety.test_c01_5_doc_dirty_candidate_and_live_source_drift",
        "tests.test_streaming_failure_paths.TestStreamingFailurePaths.test_01_bar_setup_raises_cleans_up_quote_sub",
    }
)
MANDATORY_PHASE1_ANCHOR_TEST_IDS: frozenset[str] = frozenset(
    {
        "tests.test_tv_provider_and_cache.TestCacheIntegrityCorporateActionsAndGC.test_all_10_corporate_action_and_50k_to_15k_depth_protection_cases",
        "tests.test_phase1_hardening.TestC02C03OwnershipDepthAndProvenance.test_cross_symbol_pointer_swap_missing_manifest_and_foreign_snapshot_preserved",
    }
)
MANDATORY_LIVE_TEST_NAMES: frozenset[str] = frozenset(
    {
        "test_live_fx_completed_week_boundaries",
        "test_live_phase1_spy_5y_and_representative_assets",
        "test_symbol_search_v3_hl0_clean_vs_hl1_markup",
        "test_probe_3_fundamentals_all_7_ids_aapl_and_jpm",
        "test_probe_4_economic_calendar_us_non_empty_1y",
        "test_probe_5a_historical_tiers_adjustments_sessions_and_polling",
        "test_probe_5b_subscribe_quotes_and_bars_with_companion_iterators",
    }
)
EXPECTED_M3_REFERENCE_AUC = 0.8482743164500225
EXPECTED_E2E_MIN_TESTS = 89

SELF_REFERENTIAL_DOC_EXCLUSIONS: frozenset[str] = frozenset(
    {
        "docs/tradingview-rs/phase-1-evidence.json",
        "docs/tradingview-rs/phase-1-verification-report.md",
        "docs/tradingview-rs/phase-1a-verification-record.md",
        "docs/tradingview-rs/tradingview_rs_migration_plan.md",
    }
)
MANDATORY_PHASE1_FILES: tuple[str, ...] = (
    "Trading Strategies Backtesting System/market_calendar.py",
    "Trading Strategies Backtesting System/tv_symbols.py",
    "Trading Strategies Backtesting System/tv_provider.py",
    "Trading Strategies Backtesting System/tv_cache.py",
    "tests/test_tv_provider_and_cache.py",
    "tests/test_phase1_hardening.py",
    "scripts/phase0_readiness.py",
    "scripts/run_all_tests.py",
)
PHASE1_MANDATORY_CATEGORIES: tuple[str, ...] = (
    "frozen_v3_regression",
    "candidate_regression",
    "phase0_offline_contracts",
    "phase1_offline_contracts",
    "live_integration_smoke",
    "phase0_empirical_matrix_revalidated",
    "phase1_live_and_baseline_verification",
    "protected_files_and_provenance",
)

SUPPORTED_SCHEMA_VERSIONS: frozenset[int] = frozenset({3, 4})
ALLOWED_PROVENANCE_STAGES: frozenset[str] = frozenset(
    {
        "newly_obtained_final_pass",
        "reused_validated_from_edf7f6f",
        "phase1a_reverified",
        "historical_evidence_revalidated",
    }
)
ACCEPTABLE_CATEGORY_STATUSES: frozenset[str] = frozenset(
    {"passed", "historical_evidence_revalidated"}
)
MANDATORY_CATEGORIES: tuple[str, ...] = (
    "frozen_v3_regression",
    "candidate_regression",
    "phase0_offline_contracts",
    "live_integration_smoke",
    "empirical_probe_matrix",
)

EXPECTED_FUND_IDS: tuple[str, ...] = (
    "total_revenue",
    "earnings_per_share_diluted",
    "net_margin",
    "return_on_equity",
    "free_cash_flow",
    "total_debt",
    "total_equity",
)
EXPECTED_FUND_SYMBOLS: tuple[str, ...] = ("NASDAQ:AAPL", "NYSE:JPM")
EXPECTED_FUND_PERIODS: tuple[str, ...] = ("FQ", "TTM")
EXPECTED_FUND_N_BARS: tuple[int, ...] = (2000, 5000)

KNOWN_UNSUPPORTED_TTM_FUND_IDS: frozenset[str] = frozenset(
    {"return_on_equity", "total_debt", "total_equity"}
)

EXPECTED_DEPTH_SERVERS: tuple[str, ...] = ("prodata", "data")
EXPECTED_DEPTH_SYMBOLS: tuple[str, ...] = ("AMEX:SPY", "COINBASE:BTCUSD")
EXPECTED_DEPTH_INTERVALS: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h", "1D", "1W")

EXPECTED_PAGINATION_STOPS: frozenset[str] = frozenset(
    {
        "reached_from",
        "reached_max_bars",
        "max_pages",
        "end_of_history",
        "bar_limit",
        "no_more_data",
        "timeout",
        "connection_closed",
    }
)

EXPECTED_ROUNDTRIP_CANONICALS: tuple[str, ...] = (
    "AMEX:SPY",
    "NASDAQ:AAPL",
    "COINBASE:BTCUSD",
    "BINANCE:BTCUSDT",
    "FX_IDC:EURUSD",
)
EXPECTED_SPY_SESSIONS: frozenset[str] = frozenset(
    {"regular", "extended", "premarket", "postmarket"}
)

EXPECTED_STANDALONE_HARNESSES: tuple[str, ...] = (
    "tests/challenge_m1_harness.py",
    "tests/challenge_m2_harness.py",
    "tests/challenge_m3_harness.py",
    "tests/challenge_m4_harness.py",
    "tests/stress_test_challenger2.py",
)
EXPECTED_EXISTING_UNIT_FILES: tuple[str, ...] = (
    "test_adversarial_m2_challenger3.py",
    "test_adversarial_m2_challenger4.py",
    "test_adversarial_m3_challenger.py",
    "test_adversarial_m4_challenger.py",
    "test_ml_ensembles_and_pure_ml.py",
    "test_stress_m2_challenger2.py",
    "test_stress_m3_challenger2.py",
    "test_v2_features.py",
    "test_v3_features.py",
    "test_web_engine_and_api.py",
)
KNOWN_PREEXISTING_WSA_FAILURE = (
    "test_run_backtest_macrossover_spy_baseline "
    "(tests.test_web_engine_and_api.TestEngineFacade.test_run_backtest_macrossover_spy_baseline)"
)
KNOWN_PREEXISTING_WSA_FAILURE_ID = (
    "tests.test_web_engine_and_api.TestEngineFacade.test_run_backtest_macrossover_spy_baseline"
)
KNOWN_PREEXISTING_WSA_FAILURE_ACCEPTED: frozenset[str] = frozenset(
    {KNOWN_PREEXISTING_WSA_FAILURE, KNOWN_PREEXISTING_WSA_FAILURE_ID}
)
KNOWN_PREEXISTING_FAILED_HARNESSES: frozenset[str] = frozenset(
    {"tests/challenge_m2_harness.py", "tests/challenge_m3_harness.py"}
)
_HEX40_RE = re.compile(r"\A[0-9a-f]{40}\Z", re.ASCII)
_HEX64_RE = re.compile(r"\A[0-9a-f]{64}\Z", re.ASCII)
_FQ_TEST_ID_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){2,}\Z", re.ASCII)
_TEST_FILE_NAME_RE = re.compile(r"\Atest_[A-Za-z0-9_]+\.py\Z", re.ASCII)


def _is_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_nonneg_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def _validate_test_id_list(
    val: Any,
    label: str,
    probs: list[str],
    *,
    allow_empty: bool = False,
    reject_duplicates: bool = True,
    require_fq: bool = False,
) -> list[str] | None:
    if not isinstance(val, list):
        probs.append(f"{label} must be list of str, got {type(val).__name__}")
        return None
    out: list[str] = []
    for idx, item in enumerate(val):
        if not isinstance(item, str) or not item.strip():
            probs.append(f"{label}[{idx}] must be non-empty str, got {type(item).__name__}")
            return None
        if require_fq and not _FQ_TEST_ID_RE.fullmatch(item):
            probs.append(f"{label}[{idx}] is not a valid fully qualified test ID: {item!r}")
            return None
        out.append(item)
    if not allow_empty and len(out) == 0:
        probs.append(f"{label} must not be empty")
        return None
    if reject_duplicates and len(set(out)) != len(out):
        seen: set[str] = set()
        dups: list[str] = []
        for x in out:
            if x in seen and x not in dups:
                dups.append(x)
            seen.add(x)
        probs.append(f"{label} contains duplicate test IDs: {dups[:5]}")
        return None
    return out


def _validate_detail_pairs(
    val: Any,
    label: str,
    probs: list[str],
    *,
    require_nonempty_detail: bool,
) -> list[str] | None:
    """Validates runner detail pairs like failures_detail/errors_detail/skipped_list (R-02A)."""
    if not isinstance(val, list):
        probs.append(f"{label} must be list of [test_id, detail] pairs, got {type(val).__name__}")
        return None
    ids: list[str] = []
    seen: set[str] = set()
    for idx, entry in enumerate(val):
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            probs.append(f"{label}[{idx}] must be a 2-element [test_id, detail] pair")
            return None
        tid, detail = entry[0], entry[1]
        if not isinstance(tid, str) or not _FQ_TEST_ID_RE.fullmatch(tid):
            probs.append(f"{label}[{idx}][0] is not a valid fully qualified test ID: {tid!r}")
            return None
        if not isinstance(detail, str) or (require_nonempty_detail and not detail.strip()):
            probs.append(f"{label}[{idx}][1] must be {'non-empty ' if require_nonempty_detail else ''}str")
            return None
        if tid in seen:
            probs.append(f"{label} contains duplicate test ID: {tid!r}")
            return None
        seen.add(tid)
        ids.append(tid)
    return ids


def _reconcile_unit_summary(
    sm: Any,
    status: Any,
    *,
    label: str,
    min_files: tuple[str, ...] | None = None,
    exact_files: bool = False,
    mandatory_ids: frozenset[str] | None = None,
    min_discovered: int = 1,
    allow_failures: bool = False,
    expected_failure_set: frozenset[str] | None = None,
    require_identities: bool = True,
    require_per_file: bool = True,
) -> tuple[bool, list[str], dict[str, list[str]]]:
    """Strictly reconciles counts, per-file discovery, failures, outcome partitions, and test IDs (R-01, R-02, R-02A)."""
    probs: list[str] = []
    ids_out: dict[str, list[str]] = {}
    if not isinstance(sm, dict):
        return False, [f"{label} summary must be dict, got {type(sm).__name__}"], ids_out

    disc = sm.get("discovered")
    exec_c = sm.get("executed")
    pas_c = sm.get("passed")
    fld_c = sm.get("failed")
    err_c = sm.get("errors")
    skp_c = sm.get("skipped")
    for k_name, v_val in (
        ("discovered", disc),
        ("executed", exec_c),
        ("passed", pas_c),
        ("failed", fld_c),
        ("errors", err_c),
        ("skipped", skp_c),
    ):
        if not _is_nonneg_int(v_val):
            probs.append(f"{label}.{k_name} must be non-negative int (not bool), got {v_val!r}")
    if probs:
        return False, probs, ids_out

    assert isinstance(disc, int) and isinstance(exec_c, int) and isinstance(pas_c, int)
    assert isinstance(fld_c, int) and isinstance(err_c, int) and isinstance(skp_c, int)

    if disc < min_discovered:
        probs.append(f"{label}.discovered={disc} < {min_discovered}")
    if exec_c != disc:
        probs.append(f"{label}.executed={exec_c} != discovered={disc}")
    if pas_c + fld_c + err_c + skp_c != exec_c:
        probs.append(f"{label} count mismatch: {pas_c}+{fld_c}+{err_c}+{skp_c} != {exec_c}")
    if err_c != 0:
        probs.append(f"{label}.errors={err_c} (must be 0)")
    if skp_c != 0:
        probs.append(f"{label}.skipped={skp_c} (must be 0)")
    if "expected_failures" in sm:
        exp_f = sm.get("expected_failures")
        if not _is_nonneg_int(exp_f) or exp_f != 0:
            probs.append(f"{label}.expected_failures={exp_f!r} (must be 0)")
    if "unexpected_successes" in sm:
        unexp = sm.get("unexpected_successes")
        if not _is_nonneg_int(unexp) or unexp != 0:
            probs.append(f"{label}.unexpected_successes={unexp!r} (must be 0)")

    for list_k in ("missing_files", "zero_test_files", "loader_errors", "duplicate_discovered_test_ids", "duplicate_executed_test_ids"):
        if list_k in sm:
            lv = sm.get(list_k)
            if not isinstance(lv, list):
                probs.append(f"{label}.{list_k} must be list, got {type(lv).__name__}")
            elif lv:
                probs.append(f"{label}.{list_k} non-empty: {lv[:5]}")

    pf_valid: dict[str, int] | None = None
    if require_per_file or min_files is not None or "per_file_discovered" in sm:
        pf = sm.get("per_file_discovered")
        if not isinstance(pf, dict):
            probs.append(f"{label}.per_file_discovered must be dict, got {type(pf).__name__}")
        else:
            pf_total = 0
            pf_ok = True
            for fk, fv in pf.items():
                if not isinstance(fk, str) or not _TEST_FILE_NAME_RE.fullmatch(fk):
                    probs.append(f"{label}.per_file_discovered invalid file key {fk!r}")
                    pf_ok = False
                elif not _is_nonneg_int(fv):
                    probs.append(f"{label}.per_file_discovered[{fk!r}]={fv!r} invalid")
                    pf_ok = False
                elif fv == 0:
                    probs.append(f"{label}.per_file_discovered[{fk!r}] discovered 0 tests")
                    pf_ok = False
                else:
                    pf_total += fv
            if min_files is not None:
                absent = [mf for mf in min_files if not (_is_nonneg_int(pf.get(mf)) and pf[mf] > 0)]
                if absent:
                    probs.append(f"{label} missing mandatory test file(s): {absent}")
                    pf_ok = False
                if exact_files:
                    extra_files = sorted(k for k in pf.keys() if not isinstance(k, str) or k not in set(min_files))
                    if extra_files:
                        probs.append(f"{label} unexpected extra test file(s) in per_file_discovered: {extra_files}")
                        pf_ok = False
            if pf_ok and pf_total != disc:
                probs.append(f"{label}.per_file_discovered sum={pf_total} != discovered={disc}")
                pf_ok = False
            if pf_ok:
                pf_valid = dict(pf)

    fails = sm.get("failures", [])
    fails_valid: list[str] | None = None
    if not isinstance(fails, list):
        probs.append(f"{label}.failures must be list, got {type(fails).__name__}")
    else:
        bad_f = [i for i, x in enumerate(fails) if not isinstance(x, str) or not x.strip()]
        if bad_f:
            probs.append(f"{label}.failures contains non-string entry at index {bad_f[:3]}")
        elif len(set(fails)) != len(fails):
            probs.append(f"{label}.failures contains duplicate entries")
        elif len(fails) != fld_c:
            probs.append(f"{label}.failures len={len(fails)} != failed={fld_c}")
        elif allow_failures:
            if expected_failure_set is not None:
                unexpected = [f for f in fails if f not in expected_failure_set]
                if unexpected:
                    probs.append(f"{label} unexpected failure(s): {unexpected[:5]}")
                if fld_c != 1 or len(fails) != 1:
                    probs.append(f"{label} expected exactly 1 known failure, got {fld_c}")
            fails_valid = list(fails)
        elif fld_c != 0 or fails:
            probs.append(f"{label} unexpected failures: {fails[:5]}")
        else:
            fails_valid = list(fails)

    if allow_failures:
        if fld_c == 0 and status != "passed":
            probs.append(f"{label} status={status!r} contradicts failed=0")
        if fld_c > 0 and status != "failed":
            probs.append(f"{label} status={status!r} contradicts failed={fld_c}")
    elif status != "passed":
        probs.append(f"{label} status={status!r} (expected 'passed')")

    if require_identities:
        d_ids = _validate_test_id_list(sm.get("discovered_test_ids"), f"{label}.discovered_test_ids", probs, require_fq=True)
        e_ids = _validate_test_id_list(sm.get("executed_test_ids"), f"{label}.executed_test_ids", probs, require_fq=True)
        sd: set[str] | None = None
        se: set[str] | None = None
        if d_ids is not None:
            ids_out["discovered_test_ids"] = d_ids
            sd = set(d_ids)
            if len(d_ids) != disc:
                probs.append(f"{label}.discovered_test_ids len={len(d_ids)} != discovered={disc}")
        if e_ids is not None:
            ids_out["executed_test_ids"] = e_ids
            se = set(e_ids)
            if len(e_ids) != exec_c:
                probs.append(f"{label}.executed_test_ids len={len(e_ids)} != executed={exec_c}")
        if sd is not None and se is not None:
            if sd != se:
                missing_e = sorted(sd - se)[:5]
                extra_e = sorted(se - sd)[:5]
                probs.append(f"{label} discovered/executed ID mismatch: missing={missing_e} extra={extra_e}")
            if mandatory_ids is not None:
                missing_m = sorted(mandatory_ids - se)
                if missing_m:
                    probs.append(f"{label} missing mandatory test ID(s): {missing_m[:5]}")

        # R-02A: Require complete outcome identity inventories (missing key -> FAIL!)
        outcome_specs: tuple[tuple[str, int, bool], ...] = (
            ("passed_test_ids", pas_c, pas_c == 0),
            ("failed_test_ids", fld_c, fld_c == 0),
            ("errored_test_ids", err_c, err_c == 0),
            ("skipped_test_ids", skp_c, skp_c == 0),
            ("expected_failure_test_ids", 0, True),
            ("unexpected_success_test_ids", 0, True),
        )
        outcome_sets: dict[str, set[str]] = {}
        outcome_lists: dict[str, list[str]] = {}
        for okey, exp_len, allow_emp in outcome_specs:
            if okey not in sm:
                probs.append(f"{label} missing required outcome inventory {okey}")
                continue
            oids = _validate_test_id_list(
                sm.get(okey),
                f"{label}.{okey}",
                probs,
                allow_empty=allow_emp,
                reject_duplicates=True,
                require_fq=True,
            )
            if oids is None:
                continue
            outcome_lists[okey] = oids
            outcome_sets[okey] = set(oids)
            if len(oids) != exp_len:
                probs.append(f"{label}.{okey} len={len(oids)} != expected count={exp_len}")

        if "passed_test_ids" in outcome_lists:
            ids_out["passed_test_ids"] = outcome_lists["passed_test_ids"]
        if "failed_test_ids" in outcome_lists:
            ids_out["failed_test_ids"] = outcome_lists["failed_test_ids"]

        # Unexecuted IDs in any outcome inventory
        if se is not None:
            for okey, oset in outcome_sets.items():
                unexec = sorted(oset - se)
                if unexec:
                    probs.append(f"{label}.{okey} contains unexecuted test ID(s): {unexec[:5]}")

        # Mutually exclusive outcomes cannot overlap
        o_keys_present = list(outcome_sets.keys())
        for i in range(len(o_keys_present)):
            for j in range(i + 1, len(o_keys_present)):
                ka, kb = o_keys_present[i], o_keys_present[j]
                overlap = sorted(outcome_sets[ka] & outcome_sets[kb])
                if overlap:
                    probs.append(f"{label} overlapping outcome IDs between {ka} and {kb}: {overlap[:5]}")

        # Complete terminal outcome partition check
        if se is not None and len(outcome_sets) == len(outcome_specs):
            union_all: set[str] = set()
            for oset in outcome_sets.values():
                union_all |= oset
            omitted = sorted(se - union_all)
            if omitted:
                probs.append(f"{label} executed test ID(s) omitted from terminal outcomes: {omitted[:5]}")
            total_o = sum(len(v) for v in outcome_lists.values())
            if total_o != exec_c:
                probs.append(f"{label} terminal outcome identity count sum={total_o} != executed={exec_c}")

        # Correspondence between failed_test_ids, failures, and failures_detail
        sf = outcome_sets.get("failed_test_ids")
        if sf is not None:
            if allow_failures and expected_failure_set is not None:
                bad_fid = sorted(sf - expected_failure_set)
                if bad_fid:
                    probs.append(f"{label}.failed_test_ids unexpected failure ID(s): {bad_fid[:5]}")
            if fails_valid is not None and set(fails_valid) != sf:
                probs.append(
                    f"{label}.failed_test_ids disagrees with failures "
                    f"(failed_test_ids={sorted(sf)[:3]} failures={sorted(set(fails_valid))[:3]})"
                )
        if "failures_detail" not in sm:
            probs.append(f"{label} missing required failures_detail")
        else:
            fd_ids = _validate_detail_pairs(
                sm.get("failures_detail"),
                f"{label}.failures_detail",
                probs,
                require_nonempty_detail=True,
            )
            if fd_ids is not None and sf is not None and set(fd_ids) != sf:
                probs.append(
                    f"{label}.failures_detail IDs disagree with failed_test_ids "
                    f"(detail={sorted(set(fd_ids))[:3]} failed_test_ids={sorted(sf)[:3]})"
                )

        # Correspondence between errored_test_ids, errors_list, and errors_detail
        ser = outcome_sets.get("errored_test_ids")
        if "errors_list" not in sm:
            probs.append(f"{label} missing required errors_list")
        else:
            el_ids = _validate_test_id_list(
                sm.get("errors_list"),
                f"{label}.errors_list",
                probs,
                allow_empty=(err_c == 0),
                reject_duplicates=True,
                require_fq=True,
            )
            if el_ids is not None and ser is not None and set(el_ids) != ser:
                probs.append(f"{label}.errors_list disagrees with errored_test_ids")
        if "errors_detail" not in sm:
            probs.append(f"{label} missing required errors_detail")
        else:
            ed_ids = _validate_detail_pairs(
                sm.get("errors_detail"),
                f"{label}.errors_detail",
                probs,
                require_nonempty_detail=True,
            )
            if ed_ids is not None and ser is not None and set(ed_ids) != ser:
                probs.append(f"{label}.errors_detail IDs disagree with errored_test_ids")

        # Correspondence between skipped_test_ids and skipped_list
        ssk = outcome_sets.get("skipped_test_ids")
        if "skipped_list" not in sm:
            probs.append(f"{label} missing required skipped_list")
        else:
            skd_ids = _validate_detail_pairs(
                sm.get("skipped_list"),
                f"{label}.skipped_list",
                probs,
                require_nonempty_detail=False,
            )
            if skd_ids is not None and ssk is not None and set(skd_ids) != ssk:
                probs.append(f"{label}.skipped_list IDs disagree with skipped_test_ids")

        # R-02A: Per-file discovery identity reconciliation
        if require_per_file:
            pf_ids_raw = sm.get("per_file_discovered_ids")
            if not isinstance(pf_ids_raw, dict):
                probs.append(f"{label}.per_file_discovered_ids must be dict, got {type(pf_ids_raw).__name__}")
            elif pf_valid is not None:
                if set(pf_ids_raw.keys()) != set(pf_valid.keys()):
                    missing_fk = sorted(set(pf_valid.keys()) - set(pf_ids_raw.keys()))
                    extra_fk = sorted(set(pf_ids_raw.keys()) - set(pf_valid.keys()))
                    probs.append(
                        f"{label}.per_file_discovered_ids keys mismatch per_file_discovered "
                        f"(missing={missing_fk[:5]} extra={extra_fk[:5]})"
                    )
                seen_across_files: dict[str, str] = {}
                union_pf: set[str] = set()
                pf_ids_all_ok = True
                for fk, exp_cnt in pf_valid.items():
                    if fk not in pf_ids_raw:
                        pf_ids_all_ok = False
                        continue
                    flist = _validate_test_id_list(
                        pf_ids_raw.get(fk),
                        f"{label}.per_file_discovered_ids[{fk!r}]",
                        probs,
                        allow_empty=False,
                        reject_duplicates=True,
                        require_fq=True,
                    )
                    if flist is None:
                        pf_ids_all_ok = False
                        continue
                    if len(flist) != exp_cnt:
                        probs.append(
                            f"{label}.per_file_discovered_ids[{fk!r}] len={len(flist)} != per_file_discovered[{fk!r}]={exp_cnt}"
                        )
                        pf_ids_all_ok = False
                    expected_prefix = f"tests.{fk[:-3]}."
                    for tid in flist:
                        if not tid.startswith(expected_prefix):
                            probs.append(
                                f"{label}.per_file_discovered_ids[{fk!r}] contains ID belonging to wrong module: {tid!r} (expected prefix {expected_prefix!r})"
                            )
                            pf_ids_all_ok = False
                            break
                    for tid in flist:
                        prev_fk = seen_across_files.get(tid)
                        if prev_fk is not None:
                            probs.append(
                                f"{label}.per_file_discovered_ids duplicates ID across files {prev_fk!r} and {fk!r}: {tid!r}"
                            )
                            pf_ids_all_ok = False
                        else:
                            seen_across_files[tid] = fk
                        union_pf.add(tid)
                if pf_ids_all_ok and sd is not None and union_pf != sd:
                    missing_d = sorted(sd - union_pf)[:5]
                    extra_d = sorted(union_pf - sd)[:5]
                    probs.append(
                        f"{label}.per_file_discovered_ids union mismatch vs discovered_test_ids "
                        f"(missing={missing_d} extra={extra_d})"
                    )

    return (len(probs) == 0), probs, ids_out


def _is_hex40(val: Any) -> bool:
    return isinstance(val, str) and bool(_HEX40_RE.match(val))


def _is_hex64(val: Any) -> bool:
    return isinstance(val, str) and bool(_HEX64_RE.match(val))


def _is_str_list(val: Any) -> bool:
    return isinstance(val, list) and all(isinstance(x, str) for x in val)


_M3_RAN_RE = re.compile(r"Ran\s+(\d+)\s+tests?")
_M3_FAILED_RE = re.compile(r"FAILED\s+\(([^)]+)\)")
_M3_AUC_RE = re.compile(r"GRU ROC-AUC\s+([0-9]+\.[0-9]+)\s*<\s*0\.85")
_M3_ASSERT_FLOAT_RE = re.compile(r"AssertionError:\s*([0-9]+\.[0-9]+)\s+not greater than or equal to\s+0\.85")


def _parse_iso_utc(val: Any) -> dt.datetime | None:
    if not isinstance(val, str) or not val.strip():
        return None
    try:
        s = val.strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        parsed = dt.datetime.fromisoformat(s)
        if parsed.tzinfo is None:
            return None
        return parsed.astimezone(dt.timezone.utc)
    except Exception:
        return None


def _is_finite_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


def compute_live_verified_production_fingerprint(repo_root: Path) -> dict[str, Any]:
    """Hashes the 4 Phase 1 production modules + live test file + pinned binding/commit (C-01.2)."""
    entries: dict[str, str] = {
        "tradingview_rs_version": EXPECTED_TV_RS_VERSION,
        "pinned_upstream_commit": EXPECTED_TV_RS_COMMIT,
    }
    missing: list[str] = []
    for rel in PRODUCTION_LIVE_FP_FILES:
        fp = repo_root / rel
        if not fp.is_file() or fp.is_symlink():
            missing.append(rel)
            continue
        entries[rel] = hashlib.sha256(fp.read_bytes()).hexdigest()
    if missing:
        return {"ok": False, "error": f"missing production live-fp file(s): {missing}", "live_verified_production_fingerprint": None}
    digest = hashlib.sha256(json.dumps(entries, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    return {"ok": True, "live_verified_production_fingerprint": digest, "files": list(PRODUCTION_LIVE_FP_FILES)}


def _parse_git_status_porcelain_z(repo_root: Path) -> tuple[bool, list[dict[str, Any]], str | None]:
    """Parses `git status --porcelain=v1 -z --untracked-files=all` accurately (spaces, renames, deletes, untracked)."""
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "status", "--porcelain=v1", "-z", "--untracked-files=all"],
            capture_output=True, check=False, timeout=15,
        )
    except Exception as exc:
        return False, [], f"git status failed: {type(exc).__name__}: {exc}"
    if proc.returncode != 0:
        return False, [], f"git status exit={proc.returncode}: {proc.stderr.decode('utf-8', errors='replace')[:200]}"
    tokens = [t.decode("utf-8", errors="replace") for t in proc.stdout.split(b"\0") if t]
    items: list[dict[str, Any]] = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if len(tok) < 4:
            i += 1
            continue
        xy = tok[:2]
        path1 = tok[3:]
        if ("R" in xy or "C" in xy) and i + 1 < len(tokens):
            path2 = tokens[i + 1]
            # In porcelain v1 -z, renamed entry is: XY <new_path>\0<old_path>\0
            items.append({"xy": xy, "path": path1, "orig_path": path2})
            i += 2
        else:
            items.append({"xy": xy, "path": path1, "orig_path": None})
            i += 1
    return True, items, None


def _git_hash_object(repo_root: Path, rel: str) -> str | None:
    fp = repo_root / rel
    if not fp.is_file() or fp.is_symlink():
        return None
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "hash-object", "--", rel],
            capture_output=True, text=True, check=False, timeout=15,
        )
        if proc.returncode == 0 and _is_hex40(proc.stdout.strip()):
            return proc.stdout.strip()
    except Exception:
        return None
    return None


def _git_ls_tree_entries(repo_root: Path, resolved_sha: str) -> tuple[bool, dict[str, str], str | None]:
    """Reads `git ls-tree -r -z --full-tree` safely so paths with spaces/quotes are never mangled."""
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "ls-tree", "-r", "-z", "--full-tree", resolved_sha],
            capture_output=True, check=False, timeout=15,
        )
    except Exception as exc:
        return False, {}, f"git ls-tree failed for {resolved_sha}: {type(exc).__name__}: {exc}"
    if proc.returncode != 0:
        return False, {}, f"git ls-tree failed for {resolved_sha}"
    entries: dict[str, str] = {}
    for raw_rec in proc.stdout.split(b"\0"):
        if not raw_rec or b"\t" not in raw_rec:
            continue
        meta_b, path_b = raw_rec.split(b"\t", 1)
        parts = meta_b.decode("utf-8", errors="replace").split()
        if len(parts) < 3 or parts[1] != "blob":
            continue
        path_part = path_b.decode("utf-8", errors="replace")
        if path_part in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            continue
        entries[path_part] = f"blob:{parts[2]}"
    return True, entries, None


def compute_live_working_tree_execution_fingerprint(repo_root: Path) -> dict[str, Any]:
    """Reconstructs actual LIVE working-tree execution-source fingerprint (staged, unstaged, untracked, deletions, renames)."""
    rc_h, head_sha = _git_output(repo_root, ["rev-parse", "HEAD"])
    if rc_h != 0 or not _is_hex40(head_sha):
        return {"ok": False, "error": f"git rev-parse HEAD failed in {repo_root}", "execution_source_fingerprint": None}
    ok_lt, entries, lt_err = _git_ls_tree_entries(repo_root, head_sha)
    if not ok_lt:
        return {"ok": False, "error": lt_err or f"git ls-tree failed for {head_sha}", "execution_source_fingerprint": None}

    ok_st, status_items, st_err = _parse_git_status_porcelain_z(repo_root)
    if not ok_st:
        return {"ok": False, "error": st_err or "git status failed", "execution_source_fingerprint": None}

    dirty_exec_paths: list[str] = []
    for item in status_items:
        xy = item["xy"]
        rel = item["path"]
        orig = item["orig_path"]
        if orig and orig not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            entries.pop(orig, None)
            dirty_exec_paths.append(orig)
        if rel in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            continue
        dirty_exec_paths.append(rel)
        # Deleted in working tree (or deleted in index and absent on disk)
        fp = repo_root / rel
        if ("D" in xy and not fp.exists()) or not fp.exists():
            entries.pop(rel, None)
            continue
        blob = _git_hash_object(repo_root, rel)
        if blob is None:
            return {"ok": False, "error": f"git hash-object failed for {rel}", "execution_source_fingerprint": None}
        entries[rel] = f"blob:{blob}"

    canonical = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return {
        "ok": True,
        "execution_source_fingerprint": hashlib.sha256(canonical).hexdigest(),
        "execution_file_count": len(entries),
        "dirty_execution_paths": sorted(set(dirty_exec_paths)),
        "excluded_self_referential_docs": sorted(SELF_REFERENTIAL_DOC_EXCLUSIONS),
        "file_keys_present": set(entries.keys()),
    }


def match_known_m2_signature(stderr_tail: str, stdout_tail: str = "") -> tuple[bool, str]:
    """Matches ONLY the exact historical challenge_m2_harness.py line-383 docstring SyntaxError."""
    combined = f"{stderr_tail or ''}\n{stdout_tail or ''}"
    if not combined.strip():
        return False, "missing diagnostic output for challenge_m2_harness.py"
    required_fragments = (
        "challenge_m2_harness.py",
        "line 383",
        "SyntaxError: invalid decimal literal",
        "threshold=0.0",
    )
    missing = [f for f in required_fragments if f not in combined]
    if missing:
        return False, f"m2 signature mismatch (missing {missing})"
    # Reject additional SyntaxError/Traceback blocks beyond the single known error
    if combined.count("SyntaxError:") > 1:
        return False, "multiple SyntaxError entries in challenge_m2_harness.py"
    if "ImportError" in combined or "ModuleNotFoundError" in combined:
        return False, "unexpected import error in challenge_m2_harness.py"
    return True, "matched_known_m2_line383_syntax_error"


def match_known_m3_signature(stderr_tail: str, stdout_tail: str = "") -> tuple[bool, str]:
    """Matches ONLY the exact historical challenge_m3_harness.py single GRU ROC-AUC < 0.85 failure."""
    combined = f"{stderr_tail or ''}\n{stdout_tail or ''}"
    if not combined.strip():
        return False, "missing diagnostic output for challenge_m3_harness.py"
    ran_m = _M3_RAN_RE.search(combined)
    if not ran_m or int(ran_m.group(1)) < 19:
        return False, f"m3 missing expected 'Ran >= 19 tests' summary"
    fail_m = _M3_FAILED_RE.search(combined)
    if not fail_m:
        return False, "m3 missing unittest FAILED (...) summary"
    summary_inner = fail_m.group(1).strip()
    if summary_inner != "failures=1":
        return False, f"m3 expected strictly 'failures=1' (0 errors), got {summary_inner!r}"
    if "FAIL: test_16_spy_benchmark_metrics_thresholds" not in combined:
        return False, "m3 failing test is not test_16_spy_benchmark_metrics_thresholds"
    auc_m = _M3_AUC_RE.search(combined)
    if not auc_m:
        return False, "m3 missing 'GRU ROC-AUC <val> < 0.85' failure text"
    val = float(auc_m.group(1))
    # C-01.6: Tighten M3 AUC matching to frozen reference 0.8482743164500225 (never arbitrary [0.840, 0.850)!)
    if abs(val - EXPECTED_M3_REFERENCE_AUC) > 0.0005:
        return False, f"m3 GRU ROC-AUC={val} deviates from frozen reference {EXPECTED_M3_REFERENCE_AUC:.7f} (>0.0005)"
    full_m = _M3_ASSERT_FLOAT_RE.search(combined)
    if full_m:
        full_val = float(full_m.group(1))
        if abs(full_val - EXPECTED_M3_REFERENCE_AUC) > 1e-4:
            return False, f"m3 AssertionError float {full_val} deviates from frozen reference {EXPECTED_M3_REFERENCE_AUC:.7f} (>1e-4)"
    return True, f"matched_known_m3_gru_auc_{val:.4f}_ref_{EXPECTED_M3_REFERENCE_AUC:.7f}"


def _git_output(repo_root: Path, args: list[str]) -> tuple[int, str]:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), *args],
            capture_output=True, text=True, check=False, timeout=15,
        )
        return proc.returncode, proc.stdout.strip()
    except Exception:
        return 1, ""


def compute_execution_source_fingerprint_for_repo(
    repo_root: Path,
    resolved_sha: str,
    *,
    modified_files: dict[str, str] | None = None,
    added_files: dict[str, str] | None = None,
    deleted_files: list[str] | None = None,
    renamed_files: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """Computes a reproducible 64-hex SHA-256 over ALL execution-affecting tracked+pending files.

    Excludes ONLY the four explicitly documented self-referential report/evidence/plan docs so
    a final documentation-only commit never invalidates verified execution provenance.
    """
    ok_lt, entries, lt_err = _git_ls_tree_entries(repo_root, resolved_sha)
    if not ok_lt:
        return {"ok": False, "error": lt_err or f"git ls-tree failed for {resolved_sha}", "execution_source_fingerprint": None, "execution_file_count": 0, "file_hashes": {}}

    # Apply pending overlay changes (use exact git blob hash when repo_root has the file so
    # clean-commit & dirty-working-tree fingerprints match identically for equal execution bytes!)
    for rel, sha in (modified_files or {}).items():
        if rel not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            blob = _git_hash_object(repo_root, rel) if (repo_root / rel).is_file() else None
            entries[rel] = f"blob:{blob}" if blob else f"sha256:{sha}"
    for rel, sha in (added_files or {}).items():
        if rel not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            blob = _git_hash_object(repo_root, rel) if (repo_root / rel).is_file() else None
            entries[rel] = f"blob:{blob}" if blob else f"sha256:{sha}"
    for rel in (deleted_files or []):
        entries.pop(rel, None)
    for rn in (renamed_files or []):
        if isinstance(rn, dict):
            old_p = rn.get("from")
            new_p = rn.get("to")
            if isinstance(old_p, str):
                entries.pop(old_p, None)
            if isinstance(new_p, str) and new_p not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
                blob = _git_hash_object(repo_root, new_p) if (repo_root / new_p).is_file() else None
                entries[new_p] = f"blob:{blob}" if blob else f"sha256:{rn.get('sha256', '')}"

    # When computing for a clean committed repo snapshot directly, store blob IDs cleanly so
    # git ls-tree matches identically before and after a documentation-only commit!
    canonical = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode("utf-8")
    fp = hashlib.sha256(canonical).hexdigest()
    return {
        "ok": True,
        "execution_source_fingerprint": fp,
        "execution_file_count": len(entries),
        "excluded_self_referential_docs": sorted(SELF_REFERENTIAL_DOC_EXCLUSIONS),
        "file_keys_present": set(entries.keys()),
    }


def verify_candidate_source_provenance(
    block: dict[str, Any],
    *,
    repo_root: Path | None = None,
) -> tuple[bool, list[str], dict[str, Any]]:
    """Independently recomputes and validates candidate commit, tree, overlay, and execution fingerprints."""
    problems: list[str] = []
    details: dict[str, Any] = {}
    sp = block.get("source_provenance") if isinstance(block.get("source_provenance"), dict) else block
    sha = block.get("resolved_commit_sha") or sp.get("resolved_commit_sha")
    tree_sha = sp.get("git_tree_sha")
    recorded_snap_fp = sp.get("candidate_snapshot_fingerprint")
    recorded_exec_fp = sp.get("execution_source_fingerprint")

    if not _is_hex40(sha):
        problems.append(f"invalid candidate resolved_commit_sha={sha!r}")
    if not _is_hex40(tree_sha):
        problems.append(f"invalid candidate git_tree_sha={tree_sha!r}")
    if not _is_hex64(recorded_snap_fp):
        problems.append("missing or invalid 64-hex candidate_snapshot_fingerprint")

    mod_map = sp.get("modified_files") if isinstance(sp.get("modified_files"), dict) else {}
    add_map = sp.get("added_files") if isinstance(sp.get("added_files"), dict) else {}
    del_list = sp.get("deleted_files") if isinstance(sp.get("deleted_files"), list) else []
    ren_list = sp.get("renamed_files") if isinstance(sp.get("renamed_files"), list) else []

    if sp.get("has_pending_modifications") is True:
        pfh = sp.get("pending_file_hashes")
        if not (isinstance(pfh, dict) and len(pfh) > 0):
            problems.append("has_pending_modifications=True but pending_file_hashes is empty")
        else:
            for k, v in mod_map.items():
                if not _is_hex64(v) or pfh.get(k) != v:
                    problems.append(f"modified file hash mismatch for {k!r}")
            for k, v in add_map.items():
                if not _is_hex64(v) or pfh.get(k) != v:
                    problems.append(f"added file hash mismatch for {k!r}")

    # Recompute candidate_snapshot_fingerprint independently!
    fp_payload = {
        "git_tree_sha": tree_sha,
        "modified_files": dict(sorted(mod_map.items())),
        "added_files": dict(sorted(add_map.items())),
        "deleted_files": sorted(x for x in del_list if isinstance(x, str)),
        "renamed_files": sorted(
            (r for r in ren_list if isinstance(r, dict)),
            key=lambda r: (str(r.get("from", "")), str(r.get("to", ""))),
        ),
    }
    recomputed_snap_fp = hashlib.sha256(
        json.dumps(fp_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    details["recomputed_candidate_snapshot_fingerprint"] = recomputed_snap_fp
    if _is_hex64(recorded_snap_fp) and recomputed_snap_fp != recorded_snap_fp:
        problems.append(
            f"candidate_snapshot_fingerprint mismatch: recorded={recorded_snap_fp[:12]} recomputed={recomputed_snap_fp[:12]}"
        )

    if not _is_hex64(recorded_exec_fp):
        problems.append("missing or invalid 64-hex execution_source_fingerprint")

    if repo_root is not None and _is_hex40(sha):
        rc_cat, _ = _git_output(repo_root, ["cat-file", "-t", f"{sha}^{{commit}}"])
        if rc_cat != 0:
            problems.append(f"candidate commit {sha} does not exist in {repo_root}")
        else:
            rc_tree, actual_tree = _git_output(repo_root, ["rev-parse", f"{sha}^{{tree}}"])
            if rc_tree != 0 or actual_tree != tree_sha:
                problems.append(f"git_tree_sha mismatch for {sha[:8]}: recorded={tree_sha!r} actual={actual_tree!r}")
            rc_anc, _ = _git_output(repo_root, ["merge-base", "--is-ancestor", sha, "HEAD"])
            if rc_anc != 0:
                problems.append(f"candidate commit {sha[:8]} is not an ancestor of current HEAD")
            else:
                # Verify any commits between tested candidate SHA and HEAD touch ONLY exact 4 self-referential docs!
                rc_d, diff_names = _git_output(repo_root, ["diff", "--name-only", f"{sha}..HEAD"])
                if rc_d != 0:
                    problems.append(f"git diff failed for {sha[:8]}..HEAD")
                elif diff_names.strip():
                    changed_after = [ln.strip() for ln in diff_names.splitlines() if ln.strip()]
                    non_doc = [p for p in changed_after if p not in SELF_REFERENTIAL_DOC_EXCLUSIONS]
                    if non_doc:
                        problems.append(f"execution-affecting file(s) changed after tested candidate {sha[:8]}: {non_doc[:5]}")

            # C-01.5: ALWAYS reconstruct actual LIVE working-tree execution-source fingerprint —
            # NEVER let has_pending_modifications=True suppress working-tree verification!
            live_wt = compute_live_working_tree_execution_fingerprint(repo_root)
            if not live_wt["ok"]:
                problems.append(live_wt.get("error", "failed to reconstruct live working-tree execution_source_fingerprint"))
            else:
                details["recomputed_execution_source_fingerprint"] = live_wt["execution_source_fingerprint"]
                details["execution_file_count"] = live_wt["execution_file_count"]
                # Verify recorded pending overlays against actual disk bytes when sha == HEAD and still dirty
                rc_cur_h, cur_head_sha = _git_output(repo_root, ["rev-parse", "HEAD"])
                if sp.get("has_pending_modifications") is True and rc_cur_h == 0 and cur_head_sha == sha:
                    dirty_set = set(live_wt.get("dirty_execution_paths") or [])
                    for overlay_map in (mod_map, add_map):
                        for rel, rec_sha in overlay_map.items():
                            if rel in SELF_REFERENTIAL_DOC_EXCLUSIONS or rel not in dirty_set:
                                continue
                            fp_o = repo_root / rel
                            if not fp_o.is_file() or fp_o.is_symlink():
                                problems.append(f"recorded pending overlay missing/symlink on disk: {rel}")
                            else:
                                act_sha = hashlib.sha256(fp_o.read_bytes()).hexdigest()
                                if act_sha != rec_sha:
                                    problems.append(f"recorded pending overlay SHA-256 mismatch for {rel}: recorded={str(rec_sha)[:12]} disk={act_sha[:12]}")
                if _is_hex64(recorded_exec_fp) and recorded_exec_fp != live_wt["execution_source_fingerprint"]:
                    problems.append(
                        f"execution_source_fingerprint mismatch (live working tree drifted): "
                        f"recorded={recorded_exec_fp[:12]} live={live_wt['execution_source_fingerprint'][:12]} "
                        f"dirty_exec={live_wt.get('dirty_execution_paths', [])[:5]}"
                    )
                present_keys: set[str] = live_wt["file_keys_present"]
                missing_mand = [mf for mf in MANDATORY_PHASE1_FILES if mf not in present_keys]
                if missing_mand:
                    problems.append(f"mandatory Phase 1 file(s) missing from fingerprinted source: {missing_mand}")

    return (not problems), problems, details


def _valid_provenance(block: Any) -> bool:
    if not isinstance(block, dict):
        return False
    stage = block.get("provenance_stage")
    return isinstance(stage, str) and stage in ALLOWED_PROVENANCE_STAGES


def _check_entry(
    req_id: str,
    passed: bool,
    detail: str,
    *,
    category: str,
    provenance_stage: str | None = None,
    upstream_limitation: bool = False,
    historical_revalidated: bool = False,
) -> dict[str, Any]:
    if not passed:
        status = "failed"
    elif upstream_limitation:
        status = "completed_with_verified_upstream_limitation"
    elif historical_revalidated:
        status = "historical_evidence_revalidated"
    else:
        status = "passed"
    return {
        "requirement_id": req_id,
        "category": category,
        "status": status,
        "passed": bool(passed),
        "detail": detail,
        "provenance_stage": provenance_stage,
    }


def _evaluate_probe_3_fundamentals(ev: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    p3 = ev.get("probe_3_fundamentals")
    if not isinstance(p3, dict):
        return (
            _check_entry(
                "probe_3_fundamentals_56",
                False,
                "Missing or invalid probe_3_fundamentals object",
                category="empirical_probe_matrix",
            ),
            [],
        )
    if not _valid_provenance(p3):
        return (
            _check_entry(
                "probe_3_fundamentals_56",
                False,
                f"Invalid or missing provenance_stage={p3.get('provenance_stage')!r}",
                category="empirical_probe_matrix",
                provenance_stage=p3.get("provenance_stage"),
            ),
            [],
        )
    matrix = p3.get("matrix")
    if not isinstance(matrix, list):
        return (
            _check_entry(
                "probe_3_fundamentals_56",
                False,
                "probe_3_fundamentals.matrix must be a list",
                category="empirical_probe_matrix",
                provenance_stage=p3.get("provenance_stage"),
            ),
            [],
        )

    expected_keys = {
        (sym, fid, per, nb)
        for sym in EXPECTED_FUND_SYMBOLS
        for fid in EXPECTED_FUND_IDS
        for per in EXPECTED_FUND_PERIODS
        for nb in EXPECTED_FUND_N_BARS
    }
    expected_unsupported = {
        (sym, fid, "TTM", nb)
        for sym in EXPECTED_FUND_SYMBOLS
        for fid in KNOWN_UNSUPPORTED_TTM_FUND_IDS
        for nb in EXPECTED_FUND_N_BARS
    }
    ev_meta = ev.get("evidence_metadata") if isinstance(ev.get("evidence_metadata"), dict) else {}
    raw_acked = ev_meta.get("acknowledged_contract_changes")
    if raw_acked is not None and not _is_str_list(raw_acked):
        return (
            _check_entry(
                "probe_3_fundamentals_56",
                False,
                f"evidence_metadata.acknowledged_contract_changes must be a list[str], got {type(raw_acked).__name__}",
                category="empirical_probe_matrix",
                provenance_stage=p3.get("provenance_stage"),
            ),
            [],
        )
    acked_changes = set(raw_acked) if raw_acked is not None else set()

    seen_keys: set[tuple[Any, ...]] = set()
    duplicates: list[str] = []
    unexpected_keys: list[str] = []
    ok_rows = 0
    verified_limits: list[str] = []
    contract_changes: list[str] = []
    unexpected_errors: list[str] = []

    for row in matrix:
        if not isinstance(row, dict):
            unexpected_errors.append(f"non-dict row: {row!r}")
            continue
        sym = row.get("symbol")
        fid = row.get("fund_id")
        per = row.get("period")
        nb = row.get("n_bars")
        if not (isinstance(sym, str) and isinstance(fid, str) and isinstance(per, str) and _is_int(nb)):
            unexpected_errors.append(f"malformed identity types: sym={sym!r} fid={fid!r} per={per!r} n_bars={nb!r}")
            continue
        key = (sym, fid, per, nb)
        if key in seen_keys:
            duplicates.append(f"{sym}:{fid}:{per}:{nb}")
            continue
        seen_keys.add(key)
        if key not in expected_keys:
            unexpected_keys.append(f"{sym}:{fid}:{per}:{nb}")
            continue

        st = row.get("status")
        pc = row.get("point_count", 0)
        if st == "ok" and _is_int(pc) and pc > 0:
            ok_rows += 1
            if key in expected_unsupported:
                change_id = f"{sym}:{fid}:{per}:{nb}"
                if change_id not in acked_changes:
                    contract_changes.append(
                        f"{change_id} (previously unsupported TTM now returned {pc} points; requires contract review)"
                    )
        elif (
            st == "error"
            and key in expected_unsupported
            and row.get("error_type") == "TradingViewError"
            and "not found in registry" in str(row.get("error_msg", "")).lower()
        ):
            verified_limits.append(f"{sym}:{fid}:{per}:{nb} -> TradingViewError (not found in registry)")
        else:
            unexpected_errors.append(
                f"{sym}:{fid}:{per}:{nb} status={st!r} points={pc!r} err={row.get('error_type')}:{row.get('error_msg')}"
            )

    missing_keys = sorted(f"{s}:{f}:{p}:{n}" for (s, f, p, n) in (expected_keys - seen_keys))
    problems: list[str] = []
    if duplicates:
        problems.append(f"duplicates({len(duplicates)}): {duplicates[:3]}")
    if missing_keys:
        problems.append(f"missing({len(missing_keys)}): {missing_keys[:3]}")
    if unexpected_keys:
        problems.append(f"unexpected({len(unexpected_keys)}): {unexpected_keys[:3]}")
    if contract_changes:
        problems.append(f"unacknowledged_contract_change({len(contract_changes)}): {contract_changes[:3]}")
    if unexpected_errors:
        problems.append(f"unexpected_errors({len(unexpected_errors)}): {unexpected_errors[:3]}")

    if problems:
        return (
            _check_entry(
                "probe_3_fundamentals_56",
                False,
                "; ".join(problems),
                category="empirical_probe_matrix",
                provenance_stage=p3.get("provenance_stage"),
            ),
            verified_limits,
        )
    return (
        _check_entry(
            "probe_3_fundamentals_56",
            len(seen_keys) == 56 and (ok_rows + len(verified_limits) == 56),
            f"56 unique combos verified: {ok_rows}/56 ok + {len(verified_limits)}/56 verified unsupported TTM registry combinations",
            category="empirical_probe_matrix",
            provenance_stage=p3.get("provenance_stage"),
            upstream_limitation=bool(verified_limits),
        ),
        verified_limits,
    )


def _evaluate_probe_5a_depth_28(ev: dict[str, Any]) -> dict[str, Any]:
    p5a = ev.get("probe_5a_ws_historical")
    if not isinstance(p5a, dict):
        return _check_entry("probe_5a_depth_matrix_28", False, "Missing probe_5a_ws_historical object", category="empirical_probe_matrix")
    if not _valid_provenance(p5a):
        return _check_entry(
            "probe_5a_depth_matrix_28", False,
            f"Invalid or missing provenance_stage={p5a.get('provenance_stage')!r}",
            category="empirical_probe_matrix",
            provenance_stage=p5a.get("provenance_stage"),
        )
    dm = p5a.get("depth_matrix_bounded_2pages")
    if not isinstance(dm, list):
        return _check_entry(
            "probe_5a_depth_matrix_28", False,
            "depth_matrix_bounded_2pages must be a list",
            category="empirical_probe_matrix",
            provenance_stage=p5a.get("provenance_stage"),
        )

    expected = {
        (srv, sym, iv)
        for srv in EXPECTED_DEPTH_SERVERS
        for sym in EXPECTED_DEPTH_SYMBOLS
        for iv in EXPECTED_DEPTH_INTERVALS
    }
    seen: set[tuple[str, str, str]] = set()
    problems: list[str] = []
    for i, row in enumerate(dm):
        if not isinstance(row, dict):
            problems.append(f"row[{i}] non-dict")
            continue
        srv = row.get("server")
        sym = row.get("symbol")
        iv = row.get("interval")
        if not (isinstance(srv, str) and isinstance(sym, str) and isinstance(iv, str)):
            problems.append(f"row[{i}] missing identity fields (anonymous row)")
            continue
        key = (srv.lower(), sym, iv)
        if key in seen:
            problems.append(f"duplicate {key}")
            continue
        seen.add(key)
        if key not in expected:
            problems.append(f"unexpected {key}")
            continue
        if row.get("status") != "ok":
            problems.append(f"{key} status={row.get('status')!r}")
        bars = row.get("bars")
        if not (_is_int(bars) and bars > 0):
            problems.append(f"{key} invalid bars={bars!r}")
        first_dt = _parse_iso_utc(row.get("first_utc"))
        last_dt = _parse_iso_utc(row.get("last_utc"))
        if first_dt is None:
            problems.append(f"{key} invalid/missing UTC first_utc={row.get('first_utc')!r}")
        if last_dt is None:
            problems.append(f"{key} invalid/missing UTC last_utc={row.get('last_utc')!r}")
        if first_dt is not None and last_dt is not None and first_dt > last_dt:
            problems.append(f"{key} chronological violation first_utc > last_utc")
        ps = row.get("pagination_stop")
        if ps is not None and (not isinstance(ps, str) or ps not in EXPECTED_PAGINATION_STOPS):
            problems.append(f"{key} invalid pagination_stop={ps!r}")
        if not isinstance(row.get("is_complete"), bool):
            problems.append(f"{key} missing bool is_complete")
        if row.get("monotonic") is not True:
            problems.append(f"{key} monotonic must be True, got {row.get('monotonic')!r}")
        dr = row.get("dropped_rows")
        if not (_is_int(dr) and dr >= 0):
            problems.append(f"{key} invalid dropped_rows={dr!r}")

    missing = sorted(expected - seen)
    if missing:
        problems.append(f"missing({len(missing)}): {missing[:3]}")

    return _check_entry(
        "probe_5a_depth_matrix_28",
        not problems and len(seen) == 28,
        f"28 unique (server, symbol, interval) rows validated" if not problems else "; ".join(problems[:5]),
        category="empirical_probe_matrix",
        provenance_stage=p5a.get("provenance_stage"),
    )


def _evaluate_probe_5a_other_experiments(ev: dict[str, Any]) -> dict[str, Any]:
    p5a = ev.get("probe_5a_ws_historical")
    if not isinstance(p5a, dict):
        return _check_entry("probe_5a_adj_sessions_early_drop_poll", False, "Missing probe_5a_ws_historical", category="empirical_probe_matrix")
    problems: list[str] = []

    adj = p5a.get("adjustment_price_verification")
    if not isinstance(adj, list) or not any(
        isinstance(r, dict)
        and r.get("symbol") == "AMEX:SPY"
        and _is_int(r.get("overlap_bars")) and r["overlap_bars"] > 0
        and _is_int(r.get("bars_diff_div_vs_splits")) and r["bars_diff_div_vs_splits"] > 0
        for r in adj
    ):
        problems.append("adjustment_price_verification missing valid AMEX:SPY dividends vs splits diff")

    sess = p5a.get("session_hour_verification_spy_15m")
    if not isinstance(sess, list):
        problems.append("session_hour_verification_spy_15m missing")
    else:
        seen_sess = {
            r["session"]
            for r in sess
            if isinstance(r, dict)
            and isinstance(r.get("session"), str)
            and r.get("status") == "ok"
            and _is_int(r.get("bars"))
            and r["bars"] > 0
        }
        missing_sess = sorted(EXPECTED_SPY_SESSIONS - seen_sess)
        if missing_sess:
            problems.append(f"missing ok SPY 15m sessions: {missing_sess}")

    ec = p5a.get("early_close_verification_spy_1h")
    if not (
        isinstance(ec, dict)
        and ec.get("status") == "ok"
        and ec.get("thanksgiving_2025_11_27_bars") == 0
        and ec.get("black_friday_2025_11_28_bars") == 4
    ):
        problems.append("early_close_verification_spy_1h missing or unexpected Thanksgiving/Black Friday counts")

    drop_v = p5a.get("drop_incomplete_last_bar_verification")
    if not (isinstance(drop_v, list) and len(drop_v) >= 1 and all(isinstance(r, dict) and _is_int(r.get("keep_len")) and _is_int(r.get("drop_len")) for r in drop_v)):
        problems.append("drop_incomplete_last_bar_verification missing or malformed")

    ext_p = p5a.get("extended_hours_polling_probe")
    if not (
        isinstance(ext_p, dict)
        and ext_p.get("status") == "ok"
        and _is_int(ext_p.get("bars")) and ext_p["bars"] > 0
        and isinstance(ext_p.get("latency_sec"), (int, float)) and not isinstance(ext_p.get("latency_sec"), bool) and ext_p["latency_sec"] >= 0
    ):
        problems.append("extended_hours_polling_probe missing or invalid")

    return _check_entry(
        "probe_5a_adj_sessions_early_drop_poll",
        not problems,
        "adjustments, 4 sessions, early-close, drop_incomplete, and extended polling validated" if not problems else "; ".join(problems),
        category="empirical_probe_matrix",
        provenance_stage=p5a.get("provenance_stage"),
    )


def _evaluate_probe_5a_roundtrips(ev: dict[str, Any]) -> dict[str, Any]:
    rt = ev.get("probe_5a_candidate_roundtrip")
    if not isinstance(rt, dict):
        return _check_entry("probe_5a_candidate_roundtrips_5", False, "Missing probe_5a_candidate_roundtrip", category="empirical_probe_matrix")
    if not _valid_provenance(rt):
        return _check_entry(
            "probe_5a_candidate_roundtrips_5", False,
            f"Invalid or missing provenance_stage={rt.get('provenance_stage')!r}",
            category="empirical_probe_matrix",
            provenance_stage=rt.get("provenance_stage"),
        )
    rts = rt.get("candidate_to_historical_roundtrips")
    if not isinstance(rts, list):
        return _check_entry(
            "probe_5a_candidate_roundtrips_5", False,
            "candidate_to_historical_roundtrips must be a list",
            category="empirical_probe_matrix",
            provenance_stage=rt.get("provenance_stage"),
        )

    expected_set = set(EXPECTED_ROUNDTRIP_CANONICALS)
    seen: set[str] = set()
    problems: list[str] = []
    if rt.get("status") != "passed":
        problems.append(f"probe status={rt.get('status')!r}")

    for i, item in enumerate(rts):
        if not isinstance(item, dict):
            problems.append(f"row[{i}] non-dict")
            continue
        exp_c = item.get("expected_canonical")
        if not isinstance(exp_c, str):
            problems.append(f"row[{i}] missing expected_canonical")
            continue
        if exp_c in seen:
            problems.append(f"duplicate canonical {exp_c}")
            continue
        seen.add(exp_c)
        if exp_c not in expected_set:
            problems.append(f"unexpected canonical {exp_c}")
            continue
        sel = item.get("selection")
        der = item.get("derived_request")
        hv = item.get("historical_verification")
        if not (isinstance(sel, dict) and sel.get("status") == "ok"):
            problems.append(f"{exp_c} selection invalid")
            continue
        sel_obj = sel.get("selected")
        if not (isinstance(sel_obj, dict) and sel_obj.get("canonical_id") == exp_c):
            problems.append(f"{exp_c} selection.selected.canonical_id mismatch")
        if not (isinstance(der, dict) and der.get("derived_canonical_id") == exp_c):
            problems.append(f"{exp_c} derived_request mismatch")
        if not (isinstance(hv, dict) and hv.get("status") == "ok"):
            problems.append(f"{exp_c} historical_verification not ok")
            continue
        if hv.get("returned_symbol_info_id") != exp_c:
            problems.append(f"{exp_c} returned_symbol_info_id={hv.get('returned_symbol_info_id')!r}")
        if not (_is_int(hv.get("bars_count")) and hv["bars_count"] > 0):
            problems.append(f"{exp_c} invalid bars_count={hv.get('bars_count')!r}")
        if not isinstance(sel_obj.get("currency_code"), str) or not sel_obj.get("currency_code"):
            problems.append(f"{exp_c} missing selected currency_code")
        if not isinstance(sel_obj.get("type"), str) or not sel_obj.get("type"):
            problems.append(f"{exp_c} missing selected type")

    missing = sorted(expected_set - seen)
    if missing:
        problems.append(f"missing canonicals: {missing}")

    fxcm = rt.get("fxcm_prefix_vs_source_id_probe")
    if not isinstance(fxcm, dict) or not fxcm.get("found_candidate"):
        problems.append("missing fxcm_prefix_vs_source_id_probe")
    else:
        atts = fxcm.get("get_historical_attempts")
        if not isinstance(atts, dict):
            problems.append("fxcm get_historical_attempts missing or not a dict")
        else:
            if not (isinstance(atts.get("prefix_FX"), dict) and atts["prefix_FX"].get("status") == "ok"):
                problems.append("fxcm prefix_FX attempt did not succeed")
            if not (isinstance(atts.get("source_id_FXCM"), dict) and atts["source_id_FXCM"].get("status") == "error"):
                problems.append("fxcm source_id_FXCM attempt missing expected error record")

    return _check_entry(
        "probe_5a_candidate_roundtrips_5",
        not problems and len(seen) == 5,
        "5 unique canonical round trips + FXCM prefix/source_id proof validated" if not problems else "; ".join(problems[:5]),
        category="empirical_probe_matrix",
        provenance_stage=rt.get("provenance_stage"),
    )


def _evaluate_probe_5b_streaming(ev: dict[str, Any]) -> dict[str, Any]:
    p5b = ev.get("probe_5b_live_subscriptions")
    if not isinstance(p5b, dict):
        return _check_entry("probe_5b_live_streaming", False, "Missing probe_5b_live_subscriptions", category="empirical_probe_matrix")
    if not _valid_provenance(p5b):
        return _check_entry(
            "probe_5b_live_streaming", False,
            f"Invalid or missing provenance_stage={p5b.get('provenance_stage')!r}",
            category="empirical_probe_matrix",
            provenance_stage=p5b.get("provenance_stage"),
        )
    problems: list[str] = []
    if p5b.get("status") != "passed":
        problems.append(f"status={p5b.get('status')!r}")
    for cnt_key in ("quote_callback_count", "quote_iterator_count", "bar_callback_count", "bar_iterator_count"):
        v = p5b.get(cnt_key)
        if not (_is_int(v) and v > 0):
            problems.append(f"{cnt_key}={v!r} (expected > 0)")

    td = p5b.get("teardown_and_cleanup")
    if not isinstance(td, dict):
        problems.append("missing teardown_and_cleanup")
    else:
        acq = td.get("resources_acquired")
        att = td.get("stop_attempted")
        comp = td.get("stop_completed")
        if not (_is_str_list(acq) and {"quote_sub", "bar_sub"}.issubset(set(acq))):
            problems.append(f"resources_acquired missing expected subs: {acq!r}")
        else:
            if not (_is_str_list(att) and set(acq).issubset(set(att))):
                problems.append(f"stop_attempted {att!r} missing acquired resources {acq!r}")
            if not (_is_str_list(comp) and set(acq).issubset(set(comp))):
                problems.append(f"stop_completed {comp!r} missing acquired resources {acq!r}")
        if td.get("setup_error") is not None:
            problems.append(f"setup_error={td.get('setup_error')!r}")
        if td.get("runtime_error") is not None:
            problems.append(f"runtime_error={td.get('runtime_error')!r}")
        if td.get("stop_errors"):
            problems.append(f"stop_errors={td.get('stop_errors')!r}")
        if td.get("iter_errors"):
            problems.append(f"iter_errors={td.get('iter_errors')!r}")
        for post_k in ("quote_callbacks_after_stop", "bar_callbacks_after_stop"):
            pv = td.get(post_k)
            if not (_is_int(pv) and pv == 0):
                problems.append(f"{post_k}={pv!r} (expected 0)")
        lt = td.get("leaked_python_tasks")
        if not (_is_int(lt) and lt == 0):
            problems.append(f"leaked_python_tasks={lt!r} (expected 0)")

    cb_ex = p5b.get("callback_exception_probe")
    if not isinstance(cb_ex, dict):
        problems.append("missing callback_exception_probe")
    else:
        if not (_is_int(cb_ex.get("cb_invocations")) and cb_ex["cb_invocations"] > 0):
            problems.append(f"cb_invocations={cb_ex.get('cb_invocations')!r}")
        if cb_ex.get("first_exc_fired") is not True:
            problems.append(f"first_exc_fired={cb_ex.get('first_exc_fired')!r}")
        if not (_is_int(cb_ex.get("cb_exceptions_raised")) and cb_ex["cb_exceptions_raised"] >= 1):
            problems.append(f"cb_exceptions_raised={cb_ex.get('cb_exceptions_raised')!r}")
        if not (_is_int(cb_ex.get("cb_subsequent_invocations_after_exc")) and cb_ex["cb_subsequent_invocations_after_exc"] > 0):
            problems.append(
                f"cb_subsequent_invocations_after_exc={cb_ex.get('cb_subsequent_invocations_after_exc')!r} (must be > 0)"
            )
        if cb_ex.get("stop_ok") is not True:
            problems.append(f"callback_exception_probe.stop_ok={cb_ex.get('stop_ok')!r}")
        if cb_ex.get("iter_error") is not None:
            problems.append(f"callback_exception_probe.iter_error={cb_ex.get('iter_error')!r}")
        if not (_is_int(cb_ex.get("leaked_python_tasks")) and cb_ex["leaked_python_tasks"] == 0):
            problems.append(f"callback_exception_probe.leaked_python_tasks={cb_ex.get('leaked_python_tasks')!r}")

    return _check_entry(
        "probe_5b_live_streaming",
        not problems,
        "streaming callbacks, iterators, independent teardown, callback exception recovery & 0 leaks validated"
        if not problems
        else "; ".join(problems[:5]),
        category="empirical_probe_matrix",
        provenance_stage=p5b.get("provenance_stage"),
    )


def _evaluate_regression_block(
    block: Any,
    *,
    req_id: str,
    category: str,
    is_frozen_v3: bool,
    repo_root: Path | None = None,
    require_exact_signatures: bool = False,
) -> dict[str, Any]:
    if not isinstance(block, dict):
        return _check_entry(req_id, False, f"Missing or invalid {category} object", category=category)
    if not _valid_provenance(block):
        return _check_entry(
            req_id, False,
            f"Invalid or missing provenance_stage={block.get('provenance_stage')!r}",
            category=category,
            provenance_stage=block.get("provenance_stage"),
        )

    problems: list[str] = []
    sha = block.get("resolved_commit_sha")
    if is_frozen_v3:
        if sha != EXPECTED_FROZEN_V3_COMMIT:
            problems.append(f"resolved_commit_sha={sha!r} != frozen v3 {EXPECTED_FROZEN_V3_COMMIT}")
    else:
        if block.get("source_mode") != "candidate":
            problems.append(f"source_mode={block.get('source_mode')!r} != 'candidate'")
        ok_prov, prov_probs, _prov_det = verify_candidate_source_provenance(block, repo_root=repo_root)
        if not ok_prov:
            problems.extend(prov_probs)

    ws_map = block.get("isolated_workspaces")
    if not isinstance(ws_map, dict):
        problems.append("missing isolated_workspaces dict")
        return _check_entry(req_id, False, "; ".join(problems), category=category, provenance_stage=block.get("provenance_stage"))

    for ws_key in ("workspace_A", "workspace_B"):
        ws = ws_map.get(ws_key)
        if not isinstance(ws, dict):
            problems.append(f"missing {ws_key}")
            continue
        meta = ws.get("meta") if isinstance(ws.get("meta"), dict) else ws
        if ws.get("status") != "executed":
            problems.append(f"{ws_key}.status={ws.get('status')!r}")
        if meta.get("cleaned_up") is not True:
            problems.append(f"{ws_key}.cleaned_up={meta.get('cleaned_up')!r}")
        if meta.get("missing_datasets"):
            problems.append(f"{ws_key} missing_datasets={meta.get('missing_datasets')}")
        if meta.get("dataset_hash_mismatches"):
            problems.append(f"{ws_key} dataset_hash_mismatches={meta.get('dataset_hash_mismatches')}")

        unit = ws.get("existing_unit_and_api")
        if not isinstance(unit, dict):
            problems.append(f"{ws_key} missing or malformed existing_unit_and_api ({type(unit).__name__})")
        else:
            sm = unit.get("summary") if isinstance(unit.get("summary"), dict) else unit
            if require_exact_signatures:
                ok_u, u_probs, _u_ids = _reconcile_unit_summary(
                    sm,
                    unit.get("status"),
                    label=f"{ws_key}.existing_unit_and_api",
                    min_files=EXPECTED_EXISTING_UNIT_FILES,
                    exact_files=True,
                    min_discovered=136,
                    allow_failures=(ws_key == "workspace_A"),
                    expected_failure_set=KNOWN_PREEXISTING_WSA_FAILURE_ACCEPTED if ws_key == "workspace_A" else None,
                    require_identities=True,
                    require_per_file=True,
                )
                if not ok_u:
                    problems.extend(u_probs)
            else:
                disc = sm.get("discovered")
                exec_c = sm.get("executed", disc)
                pas_c = sm.get("passed")
                fld_c = sm.get("failed")
                err_c = sm.get("errors")
                skp_c = sm.get("skipped", 0)
                if not (_is_int(disc) and disc >= 136):
                    problems.append(f"{ws_key} unit discovered={disc!r} (< 136)")
                if not (_is_int(exec_c) and exec_c == disc):
                    problems.append(f"{ws_key} unit executed={exec_c!r} != discovered={disc!r}")
                if not (_is_int(pas_c) and _is_int(fld_c) and _is_int(err_c) and _is_int(skp_c)):
                    problems.append(f"{ws_key} unit counts must be ints")
                else:
                    if pas_c + fld_c + err_c + skp_c != exec_c:
                        problems.append(f"{ws_key} unit count mismatch: {pas_c}+{fld_c}+{err_c}+{skp_c} != {exec_c}")
                    if err_c != 0:
                        problems.append(f"{ws_key} unit errors={err_c!r}")
                    if skp_c != 0:
                        problems.append(f"{ws_key} unit skipped={skp_c!r}")
                fails = sm.get("failures")
                if not isinstance(fails, list):
                    problems.append(f"{ws_key} unit failures must be a list")
                elif ws_key == "workspace_B":
                    if unit.get("status") != "passed" or fld_c != 0 or len(fails) != 0:
                        problems.append(f"workspace_B unit status={unit.get('status')!r} failed={fld_c!r}")
                else:
                    if fails:
                        unexpected_wsa = [f for f in fails if not isinstance(f, str) or f not in KNOWN_PREEXISTING_WSA_FAILURE_ACCEPTED]
                        if unexpected_wsa:
                            problems.append(f"workspace_A unexpected failure(s): {unexpected_wsa}")
                        if len(fails) != 1 or fld_c != 1:
                            problems.append(f"workspace_A expected 1 known failure, got len={len(fails)} failed={fld_c!r}")
                    elif unit.get("status") != "passed":
                        problems.append(f"workspace_A unit status={unit.get('status')!r} without known failure detail")

        e2e = ws.get("e2e_4tier")
        if not (isinstance(e2e, dict) and e2e.get("status") == "passed"):
            problems.append(f"{ws_key} e2e_4tier status={None if not isinstance(e2e, dict) else e2e.get('status')!r}")
        elif require_exact_signatures:
            esm = e2e.get("summary")
            if not isinstance(esm, dict):
                problems.append(f"{ws_key} e2e_4tier missing or malformed summary counts")
            else:
                ed, ee, ep, es, ef, er = (esm.get(k) for k in ("discovered", "executed", "passed", "skipped", "failed", "errors"))
                if not all(_is_nonneg_int(x) for x in (ed, ee, ep, es, ef, er)):
                    problems.append(f"{ws_key} e2e_4tier summary counts must be non-negative ints")
                elif ed < EXPECTED_E2E_MIN_TESTS or ee != ed or ep != ed or es != 0 or ef != 0 or er != 0:
                    problems.append(f"{ws_key} e2e_4tier reconciliation failed: {esm}")
                else:
                    e_probs: list[str] = []
                    e_disc_ids = _validate_test_id_list(esm.get("discovered_test_ids"), f"{ws_key}.e2e_4tier.discovered_test_ids", e_probs)
                    e_exec_ids = _validate_test_id_list(esm.get("executed_test_ids"), f"{ws_key}.e2e_4tier.executed_test_ids", e_probs)
                    if e_disc_ids is not None and len(e_disc_ids) != ed:
                        e_probs.append(f"{ws_key}.e2e_4tier.discovered_test_ids len={len(e_disc_ids)} != {ed}")
                    if e_exec_ids is not None and len(e_exec_ids) != ee:
                        e_probs.append(f"{ws_key}.e2e_4tier.executed_test_ids len={len(e_exec_ids)} != {ee}")
                    if e_disc_ids is not None and e_exec_ids is not None and set(e_disc_ids) != set(e_exec_ids):
                        e_probs.append(f"{ws_key}.e2e_4tier discovered/executed ID mismatch")
                    if e_probs:
                        problems.extend(e_probs)

        harnesses = ws.get("standalone_harnesses")
        if not isinstance(harnesses, dict):
            problems.append(f"{ws_key} missing standalone_harnesses")
        else:
            extra_h = sorted(set(harnesses.keys()) - set(EXPECTED_STANDALONE_HARNESSES))
            if extra_h:
                problems.append(f"{ws_key} unexpected standalone harness entries: {extra_h}")
            for h_name in EXPECTED_STANDALONE_HARNESSES:
                h_res = harnesses.get(h_name)
                if not isinstance(h_res, dict):
                    problems.append(f"{ws_key} missing harness {h_name}")
                    continue
                hst = h_res.get("status")
                if h_name in KNOWN_PREEXISTING_FAILED_HARNESSES:
                    if hst not in ("failed", "passed"):
                        problems.append(f"{ws_key} {h_name} status={hst!r} (unavailable/timeout disallowed)")
                    elif hst == "failed":
                        stderr_s = str(h_res.get("stderr_tail") or "")
                        stdout_s = str(h_res.get("stdout_tail") or "")
                        if require_exact_signatures or (stderr_s.strip() or stdout_s.strip()):
                            if h_name == "tests/challenge_m2_harness.py":
                                ok_sig, sig_msg = match_known_m2_signature(stderr_s, stdout_s)
                                if not ok_sig:
                                    problems.append(f"{ws_key} {sig_msg}")
                            elif h_name == "tests/challenge_m3_harness.py":
                                ok_sig, sig_msg = match_known_m3_signature(stderr_s, stdout_s)
                                if not ok_sig:
                                    problems.append(f"{ws_key} {sig_msg}")
                else:
                    if hst != "passed":
                        problems.append(f"{ws_key} {h_name} status={hst!r}")

    # C-01.6: Require regression_delta.has_new_regression is False when required
    if require_exact_signatures:
        rd = block.get("regression_delta")
        if not isinstance(rd, dict) or rd.get("has_new_regression") is not False:
            problems.append(f"regression_delta.has_new_regression must be False, got {rd!r}")

    wsb_entry = ws_map.get("workspace_B")
    wsb_raw = wsb_entry.get("existing_unit_and_api") if isinstance(wsb_entry, dict) else None
    wsb_sm = (wsb_raw.get("summary") if isinstance(wsb_raw.get("summary"), dict) else wsb_raw) if isinstance(wsb_raw, dict) else {}
    return _check_entry(
        req_id,
        not problems,
        f"commit={sha} WS-A/B unit+E2E+5 harnesses verified (WS-B {wsb_sm.get('passed')}/{wsb_sm.get('discovered')})"
        if not problems
        else "; ".join(problems[:5]),
        category=category,
        provenance_stage=block.get("provenance_stage"),
    )


def evaluate_full_readiness(
    *,
    runner_results: dict[str, Any],
    evidence_path: Path | None,
    require_live_smoke: bool = False,
) -> dict[str, Any]:
    """Evaluates all 6 distinct verification categories and returns an internally consistent verdict."""
    checks: list[dict[str, Any]] = []
    verified_limitations: list[str] = []
    market_session_conditions: list[str] = []
    unresolved_assumptions: list[str] = []
    blocking_failures: list[str] = []

    def _add(entry: dict[str, Any]) -> None:
        checks.append(entry)
        if not entry["passed"]:
            blocking_failures.append(f"{entry['requirement_id']}: {entry['detail']}")

    if not isinstance(runner_results, dict):
        runner_results = {}
        _add(_check_entry("runner_results_valid", False, "runner_results must be a dict", category="phase0_offline_contracts"))

    # ── Category 3: Phase 0 offline contracts (from current live runner_results) ──
    preflight = runner_results.get("preflight") if isinstance(runner_results.get("preflight"), dict) else {}
    tv_info = preflight.get("tradingview") if isinstance(preflight.get("tradingview"), dict) else {}
    upstream = preflight.get("upstream_source") if isinstance(preflight.get("upstream_source"), dict) else {}
    suites = runner_results.get("suites") if isinstance(runner_results.get("suites"), dict) else {}

    _add(_check_entry(
        "preflight_tradingview_binding",
        tv_info.get("status") == "installed_ok" and tv_info.get("version") == EXPECTED_TV_RS_VERSION,
        f"status={tv_info.get('status')!r} version={tv_info.get('version')!r} err={tv_info.get('error')}",
        category="phase0_offline_contracts",
    ))
    _add(_check_entry(
        "preflight_no_polars",
        tv_info.get("polars_installed") is False,
        f"polars_installed={tv_info.get('polars_installed')!r}",
        category="phase0_offline_contracts",
    ))
    _add(_check_entry(
        "preflight_upstream_pin",
        bool(upstream.get("exists") and upstream.get("matches_pin")),
        f"exists={upstream.get('exists')} head={upstream.get('head_commit')} pin={EXPECTED_TV_RS_COMMIT}",
        category="phase0_offline_contracts",
    ))

    p0_off = suites.get("phase0_offline_contracts")
    if not isinstance(p0_off, dict):
        _add(_check_entry("offline_contract_suite", False, "phase0_offline_contracts did not execute", category="phase0_offline_contracts"))
    else:
        sm = p0_off.get("summary") if isinstance(p0_off.get("summary"), dict) else {}
        missing = sm.get("missing_files") or []
        zero_files = sm.get("zero_test_files") or []
        ok_off = (
            p0_off.get("status") == "passed"
            and not missing
            and not zero_files
            and _is_int(sm.get("discovered")) and sm["discovered"] > 0
            and _is_int(sm.get("passed")) and sm["passed"] == sm["discovered"]
            and sm.get("skipped", 0) == 0
            and sm.get("failed", 0) == 0
            and sm.get("errors", 0) == 0
        )
        _add(_check_entry(
            "offline_contract_suite", ok_off,
            f"status={p0_off.get('status')!r} disc={sm.get('discovered')} pass={sm.get('passed')} "
            f"fail={sm.get('failed')} err={sm.get('errors')} skip={sm.get('skipped')} "
            f"missing={missing} zero_test_files={zero_files}",
            category="phase0_offline_contracts",
            provenance_stage="newly_obtained_final_pass",
        ))

    # ── Category 4: Live integration smoke (fresh OR explicitly labeled historical evidence) ──
    live_entry = suites.get("live_tv_integration")
    if require_live_smoke:
        live_smoke_passed = False
        if isinstance(live_entry, dict):
            lsm = live_entry.get("summary") if isinstance(live_entry.get("summary"), dict) else {}
            live_smoke_passed = (
                live_entry.get("status") == "passed"
                and not (lsm.get("missing_files") or [])
                and not (lsm.get("zero_test_files") or [])
                and _is_int(lsm.get("discovered")) and lsm["discovered"] > 0
                and _is_int(lsm.get("passed")) and lsm["passed"] == lsm["discovered"]
                and lsm.get("skipped", 0) == 0
                and lsm.get("failed", 0) == 0
                and lsm.get("errors", 0) == 0
            )
        _add(_check_entry(
            "live_integration_smoke", live_smoke_passed,
            f"status={None if not isinstance(live_entry, dict) else live_entry.get('status')!r}",
            category="live_integration_smoke",
            provenance_stage="newly_obtained_final_pass" if live_smoke_passed else None,
        ))

    # ── Categories 1, 2, 4 (revalidated), 5: Strict Evidence Manifest Validation ──
    ev: Any = None
    if evidence_path is None or not evidence_path.is_file():
        _add(_check_entry(
            "evidence_manifest_present", False,
            f"Missing empirical evidence file: {evidence_path}",
            category="empirical_probe_matrix",
        ))
    else:
        try:
            ev = json.loads(evidence_path.read_text(encoding="utf-8"))
        except Exception as exc:
            _add(_check_entry(
                "evidence_manifest_valid_json", False,
                f"Malformed evidence JSON: {type(exc).__name__}: {exc}",
                category="empirical_probe_matrix",
            ))
            ev = None
        else:
            # A-01: Explicitly reject ANY non-object JSON root or empty object!
            if not isinstance(ev, dict):
                _add(_check_entry(
                    "evidence_manifest_root_object", False,
                    f"Evidence JSON root must be a non-empty object, got {type(ev).__name__}",
                    category="empirical_probe_matrix",
                ))
                ev = None
            elif not ev:
                _add(_check_entry(
                    "evidence_manifest_root_object", False,
                    "Evidence JSON root object is empty ({})",
                    category="empirical_probe_matrix",
                ))
                ev = None

    if isinstance(ev, dict):
        ev_meta = ev.get("evidence_metadata")
        if not isinstance(ev_meta, dict):
            _add(_check_entry(
                "evidence_schema_and_pin_match", False,
                "Missing or invalid evidence_metadata object",
                category="empirical_probe_matrix",
            ))
        else:
            sv = ev_meta.get("schema_version")
            ev_ver = ev_meta.get("tradingview_rs_version")
            ev_pin = ev_meta.get("pinned_upstream_commit")
            ev_v3 = ev_meta.get("frozen_v3_commit")
            ev_cp1 = ev_meta.get("checkpoint_0fd45694")
            ev_cp2 = ev_meta.get("checkpoint_edf7f6f")
            schema_ok = _is_int(sv) and sv in SUPPORTED_SCHEMA_VERSIONS
            pins_ok = (
                schema_ok
                and ev_ver == EXPECTED_TV_RS_VERSION
                and ev_pin == EXPECTED_TV_RS_COMMIT
                and ev_v3 == EXPECTED_FROZEN_V3_COMMIT
                and ev_cp1 == EXPECTED_CHECKPOINT_0FD45694
                and ev_cp2 == EXPECTED_CHECKPOINT_EDF7F6F
            )
            _add(_check_entry(
                "evidence_schema_and_pin_match",
                pins_ok,
                f"schema={sv!r} (supported={sorted(SUPPORTED_SCHEMA_VERSIONS)}) tv_version={ev_ver!r} "
                f"commit={ev_pin!r} v3={ev_v3!r}",
                category="empirical_probe_matrix",
            ))

        # Protected files
        pf_post = ev.get("protected_files_post_completion")
        pf_post_keys_ok = isinstance(pf_post, dict) and set(pf_post.keys()) == FROZEN_PROTECTED_FILES_11
        _add(_check_entry(
            "protected_files_unchanged",
            ev.get("protected_files_all_identical") is True and pf_post_keys_ok,
            f"all_identical={ev.get('protected_files_all_identical')!r} count={len(pf_post) if isinstance(pf_post, dict) else 0} keys_ok={pf_post_keys_ok}",
            category="empirical_probe_matrix",
            provenance_stage="newly_obtained_final_pass",
        ))

        # Probe 1: Local wheel + remote git build
        p1 = ev.get("probe_1_environment_and_build") if isinstance(ev.get("probe_1_environment_and_build"), dict) else {}
        loc_w = p1.get("local_wheel_build") if isinstance(p1.get("local_wheel_build"), dict) else {}
        rem_w = p1.get("remote_git_pin_install") if isinstance(p1.get("remote_git_pin_install"), dict) else {}
        _add(_check_entry(
            "probe_1_local_and_remote_build",
            _valid_provenance(p1)
            and _is_hex64(loc_w.get("sha256"))
            and _is_hex64(rem_w.get("sha256"))
            and rem_w.get("direct_url_commit_id") == EXPECTED_TV_RS_COMMIT,
            f"prov={p1.get('provenance_stage')!r} local_sha={str(loc_w.get('sha256'))[:12]} "
            f"remote_sha={str(rem_w.get('sha256'))[:12]} commit={rem_w.get('direct_url_commit_id')}",
            category="empirical_probe_matrix",
            provenance_stage=p1.get("provenance_stage"),
        ))

        # Probe 3: Full 56-call unique matrix + SEC primary-source corroboration
        p3_check, p3_limits = _evaluate_probe_3_fundamentals(ev)
        _add(p3_check)
        verified_limitations.extend(p3_limits)

        sec = ev.get("probe_3_primary_source_corroboration") if isinstance(ev.get("probe_3_primary_source_corroboration"), dict) else {}
        sec_ok = (
            _valid_provenance(sec)
            and sec.get("status") == "passed"
            and _is_int(sec.get("total_points_corroborated_within_0_5pct"))
            and sec["total_points_corroborated_within_0_5pct"] >= 4
        )
        _add(_check_entry(
            "probe_3_sec_corroboration", sec_ok,
            f"prov={sec.get('provenance_stage')!r} status={sec.get('status')!r} corroborated_points={sec.get('total_points_corroborated_within_0_5pct')}",
            category="empirical_probe_matrix",
            provenance_stage=sec.get("provenance_stage"),
        ))

        # Probe 4: 2025 calendar monthly reconstruction + stability + endpoint check
        p4_rec = ev.get("probe_4_calendar_2025_reconstruction") if isinstance(ev.get("probe_4_calendar_2025_reconstruction"), dict) else {}
        p4_single = p4_rec.get("single_1y_2025_comparison") if isinstance(p4_rec.get("single_1y_2025_comparison"), dict) else {}
        p4_stab = p4_rec.get("shifted_boundary_stability_check") if isinstance(p4_rec.get("shifted_boundary_stability_check"), dict) else {}
        p4_ok = (
            _valid_provenance(p4_rec)
            and p4_rec.get("status") == "passed"
            and p4_rec.get("all_12_months_represented") is True
            and _is_int(p4_rec.get("reconstructed_2025_unique_events"))
            and _is_int(p4_single.get("event_count"))
            and p4_rec["reconstructed_2025_unique_events"] > p4_single["event_count"]
            and p4_stab.get("exact_match") is True
        )
        _add(_check_entry(
            "probe_4_calendar_2025_reconstruction", p4_ok,
            f"prov={p4_rec.get('provenance_stage')!r} status={p4_rec.get('status')!r} unique_2025={p4_rec.get('reconstructed_2025_unique_events')} "
            f"all_12={p4_rec.get('all_12_months_represented')} stability={p4_stab.get('exact_match')}",
            category="empirical_probe_matrix",
            provenance_stage=p4_rec.get("provenance_stage"),
        ))

        # Probe 5A: 28 unique depth rows + adj/session/early/drop/poll + BTCUSD coverage + 5 unique round trips
        _add(_evaluate_probe_5a_depth_28(ev))
        _add(_evaluate_probe_5a_other_experiments(ev))

        cov = ev.get("probe_5a_btcusd_and_cross_asset_coverage") if isinstance(ev.get("probe_5a_btcusd_and_cross_asset_coverage"), dict) else {}
        btc_pro = ((cov.get("btcusd_1d_servers") or {}).get("prodata") or {}) if isinstance(cov.get("btcusd_1d_servers"), dict) else {}
        btc_dat = ((cov.get("btcusd_1d_servers") or {}).get("data") or {}) if isinstance(cov.get("btcusd_1d_servers"), dict) else {}
        cov_ok = (
            _valid_provenance(cov)
            and cov.get("status") == "passed"
            and btc_pro.get("status") == "ok"
            and btc_dat.get("status") == "ok"
            and isinstance(cov.get("cross_asset_coverage"), dict) and len(cov["cross_asset_coverage"]) >= 3
        )
        _add(_check_entry(
            "probe_5a_coverage_and_btcusd_gap", cov_ok,
            f"prov={cov.get('provenance_stage')!r} status={cov.get('status')!r} "
            f"pro_missing={(btc_pro.get('coverage_full_observed') or {}).get('missing_dates_count')} "
            f"dat_missing={(btc_dat.get('coverage_full_observed') or {}).get('missing_dates_count')}",
            category="empirical_probe_matrix",
            provenance_stage=cov.get("provenance_stage"),
        ))

        _add(_evaluate_probe_5a_roundtrips(ev))
        _add(_evaluate_probe_5b_streaming(ev))

        # Live smoke evidence recorded in manifest (distinctly labeled historical_evidence_revalidated!)
        if not require_live_smoke:
            ls_ev = ev.get("live_integration_smoke_final_pass") if isinstance(ev.get("live_integration_smoke_final_pass"), dict) else {}
            lsm = ls_ev.get("summary") if isinstance(ls_ev.get("summary"), dict) else {}
            ls_ok = (
                _valid_provenance(ls_ev)
                and ls_ev.get("status") == "passed"
                and _is_int(lsm.get("discovered")) and lsm["discovered"] >= 5
                and _is_int(lsm.get("passed")) and lsm["passed"] == lsm["discovered"]
                and lsm.get("failed", 0) == 0
                and lsm.get("errors", 0) == 0
                and lsm.get("skipped", 0) == 0
            )
            _add(_check_entry(
                "evidence_live_smoke_suite", ls_ok,
                f"historical evidence (not freshly executed in this offline run): prov={ls_ev.get('provenance_stage')!r} "
                f"status={ls_ev.get('status')!r} pass={lsm.get('passed')}/{lsm.get('discovered')} skip={lsm.get('skipped')}",
                category="live_integration_smoke",
                provenance_stage=ls_ev.get("provenance_stage"),
                historical_revalidated=True,
            ))

        # Baseline A: 313/313 checks in BOTH venvs
        ba = ev.get("baseline_a_verification") if isinstance(ev.get("baseline_a_verification"), dict) else {}
        orig_ba = ba.get("original_venv") if isinstance(ba.get("original_venv"), dict) else {}
        mig_ba = ba.get("migration_venv") if isinstance(ba.get("migration_venv"), dict) else {}
        _add(_check_entry(
            "baseline_a_dual_venv",
            _valid_provenance(ba)
            and orig_ba.get("passed") is True and mig_ba.get("passed") is True
            and _is_int(orig_ba.get("checks")) and orig_ba["checks"] >= 313
            and _is_int(mig_ba.get("checks")) and mig_ba["checks"] >= 313,
            f"prov={ba.get('provenance_stage')!r} orig={orig_ba.get('passed')}({orig_ba.get('checks')}) mig={mig_ba.get('passed')}({mig_ba.get('checks')})",
            category="empirical_probe_matrix",
            provenance_stage=ba.get("provenance_stage"),
        ))

        # Category 1 & 2: Full WS-A/B + E2E + 5 harnesses + source fingerprint!
        _add(_evaluate_regression_block(
            ev.get("frozen_v3_regression"),
            req_id="frozen_v3_regression_full",
            category="frozen_v3_regression",
            is_frozen_v3=True,
        ))
        _add(_evaluate_regression_block(
            ev.get("candidate_regression"),
            req_id="candidate_regression_full",
            category="candidate_regression",
            is_frozen_v3=False,
        ))

        raw_limits = ev.get("verified_upstream_limitations")
        if isinstance(raw_limits, list):
            for item in raw_limits:
                if item not in verified_limitations:
                    verified_limitations.append(item)
        raw_msc = ev.get("market_session_conditions")
        if isinstance(raw_msc, list):
            market_session_conditions.extend(raw_msc)
        raw_ua = ev.get("unresolved_assumptions")
        if isinstance(raw_ua, list):
            unresolved_assumptions.extend(raw_ua)

    # Ensure EVERY mandatory category is explicitly evaluated and acceptable (A-04)
    categories_summary: dict[str, str] = {}
    for cat in MANDATORY_CATEGORIES:
        cat_checks = [c for c in checks if c["category"] == cat]
        if not cat_checks:
            categories_summary[cat] = "not_evaluated"
            blocking_failures.append(f"category_{cat}: not_evaluated (mandatory category missing)")
        elif not all(c["passed"] for c in cat_checks):
            categories_summary[cat] = "failed"
        elif any(c["status"] == "historical_evidence_revalidated" for c in cat_checks):
            categories_summary[cat] = "historical_evidence_revalidated"
        else:
            categories_summary[cat] = "passed"

    all_cats_ok = all(categories_summary[c] in ACCEPTABLE_CATEGORY_STATUSES for c in MANDATORY_CATEGORIES)
    passed = (len(blocking_failures) == 0) and all_cats_ok

    return {
        "verdict_scope": "full_phase0_readiness",
        "passed": passed,
        "verdict": "PASS" if passed else "FAIL",
        "categories": categories_summary,
        "checks_total": len(checks),
        "checks_passed": sum(1 for c in checks if c["passed"]),
        "checks_failed": len(blocking_failures),
        "blocking_failures": blocking_failures,
        "verified_upstream_limitations_count": len(verified_limitations),
        "verified_upstream_limitations": verified_limitations,
        "market_session_conditions": market_session_conditions,
        "unresolved_assumptions": unresolved_assumptions,
        "checks": checks,
    }


def _load_json_dict(path: Path | None, label: str) -> tuple[dict[str, Any] | None, str | None]:
    if path is None or not path.is_file():
        return None, f"Missing {label}: {path}"
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return None, f"Malformed {label} JSON: {type(exc).__name__}: {exc}"
    if not isinstance(obj, dict) or not obj:
        return None, f"{label} root must be a non-empty JSON object, got {type(obj).__name__}"
    return obj, None


APPROVED_DB_EXCEPTION_PATHS: tuple[str, ...] = (
    "data/runs.db",
    "data/runs.db-wal",
    "data/runs.db-shm",
)
IDLE_WAL_SIDECAR_PATHS: tuple[str, ...] = (
    "data/runs.db-wal",
    "data/runs.db-shm",
)
EXPECTED_BACKUP_PATHS: tuple[str, ...] = (
    "data/runs.db.pre_v1.20261222T071633978371Z.bak",
    "data/runs.db.pre_v1.20261222T071633978371Z.bak-wal",
    "data/runs.db.pre_v1.20261222T071633978371Z.bak-shm",
)


def validate_accepted_db_integrity_reference(
    ref_path: Path,
    phase0_protected: dict[str, Any],
    repo_root: Path,
) -> tuple[bool, list[str], dict[str, Any]]:
    """Validates an explicit, narrowly scoped post-migration DB integrity exception reference (P2-01).

    Rejects missing, malformed, broadened, or altered exception records. Enforces:
      - Exact 3 approved exception paths: data/runs.db, data/runs.db-wal, data/runs.db-shm.
      - Exact original Phase 0 identity correspondence.
      - Exact 8 untouched protected files matching Phase 0 SHA-256 & byte size on disk.
      - Exact 3 accepted post-migration DB files matching SHA-256 & byte size on disk.
      - Exact 3 retained backup files matching SHA-256 & byte size on disk.
      - Valid 79-record bidirectional historical parity record with zero diffs.
    """
    probs: list[str] = []
    if not isinstance(ref_path, Path) or not ref_path.is_file() or ref_path.is_symlink():
        return False, [f"db integrity reference missing or symlink: {ref_path}"], {}
    root_res = repo_root.resolve()
    try:
        if not ref_path.resolve().is_relative_to(root_res):
            return False, [f"db integrity reference escapes repo root: {ref_path}"], {}
    except Exception as exc:
        return False, [f"db integrity reference path error: {exc}"], {}
    ref_obj, err = _load_json_dict(ref_path, "phase-2-db-integrity-reference.json")
    if ref_obj is None:
        return False, [err or "invalid db integrity reference JSON"], {}

    if ref_obj.get("schema_version") != 1:
        probs.append(f"bad schema_version: {ref_obj.get('schema_version')!r}")
    if ref_obj.get("user_decision") != "retain_migrated_database":
        probs.append(f"unexpected user_decision: {ref_obj.get('user_decision')!r}")
    if ref_obj.get("migration_version") != 1:
        probs.append(f"unexpected migration_version: {ref_obj.get('migration_version')!r}")
    if not isinstance(ref_obj.get("incident_id"), str) or not ref_obj.get("incident_id"):
        probs.append("missing incident_id")
    if not isinstance(ref_obj.get("incident_timestamp_utc"), str) or not ref_obj.get("incident_timestamp_utc"):
        probs.append("missing incident_timestamp_utc")

    exc_paths = ref_obj.get("approved_exception_paths")
    if not isinstance(exc_paths, list) or tuple(exc_paths) != APPROVED_DB_EXCEPTION_PATHS:
        probs.append(f"approved_exception_paths must be exactly {list(APPROVED_DB_EXCEPTION_PATHS)}, got {exc_paths!r}")

    wal_note = ref_obj.get("wal_sidecar_clean_close_note")
    allow_absent_sidecars = False
    if wal_note is not None:
        if not isinstance(wal_note, dict):
            probs.append("wal_sidecar_clean_close_note must be an object")
        else:
            note_ok = True
            if not isinstance(wal_note.get("event_id"), str) or not wal_note["event_id"].strip():
                probs.append("wal_sidecar_clean_close_note missing non-empty event_id")
                note_ok = False
            if not isinstance(wal_note.get("recorded_at_utc"), str) or not wal_note["recorded_at_utc"].strip():
                probs.append("wal_sidecar_clean_close_note missing non-empty recorded_at_utc")
                note_ok = False
            if not isinstance(wal_note.get("allow_absent_idle_wal_sidecars"), bool):
                probs.append("wal_sidecar_clean_close_note.allow_absent_idle_wal_sidecars must be a boolean")
                note_ok = False
            sidecar_paths = wal_note.get("allowed_absent_sidecar_paths")
            if not isinstance(sidecar_paths, list) or tuple(sidecar_paths) != IDLE_WAL_SIDECAR_PATHS:
                probs.append(
                    f"wal_sidecar_clean_close_note.allowed_absent_sidecar_paths must be exactly {list(IDLE_WAL_SIDECAR_PATHS)}, got {sidecar_paths!r}"
                )
                note_ok = False
            if note_ok:
                allow_absent_sidecars = bool(wal_note["allow_absent_idle_wal_sidecars"])

    def _norm_entry(m: Any, expected_keys: set[str], label: str) -> dict[str, tuple[str, int]] | None:
        if not isinstance(m, dict) or set(m.keys()) != expected_keys:
            probs.append(f"{label} keys mismatch")
            return None
        out: dict[str, tuple[str, int]] = {}
        for rel, info in m.items():
            if not isinstance(rel, str) or ".." in Path(rel).parts or rel.startswith("/"):
                probs.append(f"{label} unsafe path: {rel!r}")
                return None
            if not isinstance(info, dict) or not _is_hex64(info.get("sha256")):
                probs.append(f"{label} invalid sha256 for {rel!r}")
                return None
            sz = info.get("bytes", info.get("size_bytes"))
            if not _is_int(sz) or sz < 0:
                probs.append(f"{label} invalid bytes for {rel!r}")
                return None
            out[rel] = (info["sha256"], int(sz))
        return out

    exc_set = set(APPROVED_DB_EXCEPTION_PATHS)
    untouched_keys = FROZEN_PROTECTED_FILES_11 - exc_set
    p0_norm = _norm_entry(phase0_protected, FROZEN_PROTECTED_FILES_11, "phase0_protected")
    orig3 = _norm_entry(ref_obj.get("original_phase0_identities"), exc_set, "original_phase0_identities")
    acc3 = _norm_entry(ref_obj.get("accepted_post_migration_identities"), exc_set, "accepted_post_migration_identities")
    bak3 = _norm_entry(ref_obj.get("retained_backup_identities"), set(EXPECTED_BACKUP_PATHS), "retained_backup_identities")
    unt8 = _norm_entry(ref_obj.get("untouched_protected_files_8"), untouched_keys, "untouched_protected_files_8")

    if p0_norm is not None and orig3 is not None:
        for k in exc_set:
            if orig3[k] != p0_norm[k]:
                probs.append(f"original_phase0_identities mismatch vs Phase 0 for {k}")
    if p0_norm is not None and unt8 is not None:
        for k in untouched_keys:
            if unt8[k] != p0_norm[k]:
                probs.append(f"untouched_protected_files_8 mismatch vs Phase 0 for {k}")

    parity = ref_obj.get("historical_parity_verification")
    if not isinstance(parity, dict):
        probs.append("missing historical_parity_verification")
    else:
        for bkey in ("verified_on_disposable_copies", "backup_integrity_ok", "migrated_integrity_ok", "json_columns_exact_match"):
            if parity.get(bkey) is not True:
                probs.append(f"historical_parity_verification.{bkey}={parity.get(bkey)!r}")
        for ikey, exp_val in (
            ("rows_backup", 79),
            ("rows_migrated", 79),
            ("original_columns_matched", 15),
            ("row_diffs", 0),
            ("field_diffs", 0),
            ("legacy_unknown_count", 79),
        ):
            if parity.get(ikey) != exp_val:
                probs.append(f"historical_parity_verification.{ikey}={parity.get(ikey)!r} != {exp_val!r}")

    # Verify actual disk state for all 11 protected files + 3 backup files
    def _check_disk(
        mapping: dict[str, tuple[str, int]] | None,
        label: str,
        *,
        allowed_absent: set[str] | None = None,
    ) -> None:
        if mapping is None:
            return
        for rel, (exp_sha, exp_sz) in sorted(mapping.items()):
            fp = repo_root / rel
            if fp.is_symlink():
                probs.append(f"{label} disk missing/symlink: {rel}")
                continue
            if not fp.exists():
                if allowed_absent and rel in allowed_absent:
                    continue
                probs.append(f"{label} disk missing/symlink: {rel}")
                continue
            if not fp.is_file():
                probs.append(f"{label} disk missing/symlink: {rel}")
                continue
            if not fp.resolve().is_relative_to(root_res):
                probs.append(f"{label} disk path escape: {rel}")
                continue
            raw_b = fp.read_bytes()
            if hashlib.sha256(raw_b).hexdigest() != exp_sha or len(raw_b) != exp_sz:
                probs.append(f"{label} disk changed: {rel}")

    _check_disk(unt8, "untouched_8")
    _check_disk(
        acc3,
        "accepted_db_3",
        allowed_absent=(set(IDLE_WAL_SIDECAR_PATHS) if allow_absent_sidecars else None),
    )
    _check_disk(bak3, "retained_backup_3")

    return (len(probs) == 0), probs, ref_obj


def evaluate_phase1_readiness(
    *,
    runner_results: dict[str, Any] | None,
    phase0_evidence_path: Path | None,
    phase1_evidence_path: Path | None,
    repo_root: Path | None = None,
    require_live_smoke: bool = False,
    db_integrity_reference_path: Path | None = None,
) -> dict[str, Any]:
    """Unified, reproducible Phase 1 readiness gate evaluating all 8 mandatory categories (H-01, H-02, H-03)."""
    checks: list[dict[str, Any]] = []
    blocking_failures: list[str] = []
    verified_limitations: list[str] = []

    def _add(entry: dict[str, Any]) -> None:
        checks.append(entry)
        if not entry["passed"]:
            blocking_failures.append(f"{entry['requirement_id']}: {entry['detail']}")

    rr = runner_results if isinstance(runner_results, dict) else {}
    ev0, ev0_err = _load_json_dict(phase0_evidence_path, "phase-0-evidence.json")
    ev1, ev1_err = _load_json_dict(phase1_evidence_path, "phase-1-evidence.json")
    if ev0_err:
        _add(_check_entry("phase0_evidence_valid", False, ev0_err, category="phase0_empirical_matrix_revalidated"))
    if ev1_err:
        _add(_check_entry("phase1_evidence_valid", False, ev1_err, category="phase1_live_and_baseline_verification"))

    # ── Category 8: Protected files, binding & wheel provenance (C-01.3, C-01.7) ──
    preflight = rr.get("preflight") if isinstance(rr.get("preflight"), dict) else {}
    tv_info = preflight.get("tradingview") if isinstance(preflight.get("tradingview"), dict) else {}
    upstream = preflight.get("upstream_source") if isinstance(preflight.get("upstream_source"), dict) else {}
    # C-01.7: NEVER silently skip missing preflight objects!
    _add(_check_entry(
        "preflight_tradingview_binding",
        bool(tv_info) and tv_info.get("status") == "installed_ok" and tv_info.get("version") == EXPECTED_TV_RS_VERSION,
        f"status={tv_info.get('status')!r} version={tv_info.get('version')!r}",
        category="protected_files_and_provenance",
    ))
    _add(_check_entry(
        "preflight_no_polars",
        bool(tv_info) and tv_info.get("polars_installed") is False,
        f"polars_installed={tv_info.get('polars_installed')!r}",
        category="protected_files_and_provenance",
    ))
    _add(_check_entry(
        "preflight_upstream_pin",
        bool(upstream) and upstream.get("exists") is True and upstream.get("matches_pin") is True,
        f"exists={upstream.get('exists')} head={upstream.get('head_commit')}",
        category="protected_files_and_provenance",
    ))

    if isinstance(ev1, dict):
        meta1 = ev1.get("evidence_metadata") if isinstance(ev1.get("evidence_metadata"), dict) else {}
        sv1 = meta1.get("schema_version")
        pins1_ok = (
            _is_int(sv1) and sv1 in SUPPORTED_SCHEMA_VERSIONS
            and meta1.get("tradingview_rs_version") == EXPECTED_TV_RS_VERSION
            and meta1.get("pinned_upstream_commit") == EXPECTED_TV_RS_COMMIT
            and meta1.get("frozen_v3_commit") == EXPECTED_FROZEN_V3_COMMIT
            and meta1.get("checkpoint_0fd45694") == EXPECTED_CHECKPOINT_0FD45694
            and meta1.get("checkpoint_edf7f6f") == EXPECTED_CHECKPOINT_EDF7F6F
            and meta1.get("checkpoint_ed33788a") == EXPECTED_CHECKPOINT_ED33788A
            and meta1.get("phase_1a_commit") == EXPECTED_CHECKPOINT_1C2DB8F
        )
        _add(_check_entry(
            "phase1_evidence_schema_and_pins", pins1_ok,
            f"schema={sv1!r} tv={meta1.get('tradingview_rs_version')!r} pin={meta1.get('pinned_upstream_commit')!r}",
            category="protected_files_and_provenance",
        ))

        # C-01.3: Exact 4-way protected-file verification against frozen Phase 0 inventory!
        pf_frozen = (ev0.get("protected_files_pre_phase0") if isinstance(ev0, dict) else None)
        pf_pre1 = ev1.get("protected_files_pre_phase1b_original")
        pf_post1 = ev1.get("protected_files_post_phase1b")
        pf_probs: list[str] = []

        def _valid_pf_map(m: Any, label: str, *, allow_bytes_key: bool = False) -> dict[str, tuple[str, int]] | None:
            if not isinstance(m, dict):
                pf_probs.append(f"{label} missing or not dict")
                return None
            keys = set(m.keys())
            if keys != FROZEN_PROTECTED_FILES_11:
                pf_probs.append(f"{label} path mismatch: missing={sorted(FROZEN_PROTECTED_FILES_11 - keys)[:3]} extra={sorted(keys - FROZEN_PROTECTED_FILES_11)[:3]}")
                return None
            norm: dict[str, tuple[str, int]] = {}
            for rel, info in m.items():
                if not isinstance(rel, str) or ".." in Path(rel).parts or rel.startswith("/"):
                    pf_probs.append(f"{label} unsafe path {rel!r}")
                    return None
                if not isinstance(info, dict) or not _is_hex64(info.get("sha256")):
                    pf_probs.append(f"{label} malformed entry {rel!r}")
                    return None
                sz_val = info.get("size_bytes")
                if sz_val is None and allow_bytes_key:
                    sz_val = info.get("bytes")
                if not _is_int(sz_val) or sz_val < 0:
                    pf_probs.append(f"{label} malformed size for {rel!r}")
                    return None
                norm[rel] = (info["sha256"], int(sz_val))
            return norm

        n_frz = _valid_pf_map(pf_frozen, "phase0_frozen", allow_bytes_key=True)
        n_pre = _valid_pf_map(pf_pre1, "phase1_pre", allow_bytes_key=True)
        n_post = _valid_pf_map(pf_post1, "phase1_post", allow_bytes_key=True)
        if ev1.get("protected_files_all_identical") is not True:
            pf_probs.append(f"protected_files_all_identical={ev1.get('protected_files_all_identical')!r}")
        if n_frz is not None and n_pre is not None and n_pre != n_frz:
            pf_probs.append("phase1_pre differs from frozen phase0 inventory")
        if n_frz is not None and n_post is not None and n_post != n_frz:
            pf_probs.append("phase1_post differs from frozen phase0 inventory")
        if n_frz is not None and repo_root is not None:
            if db_integrity_reference_path is not None:
                ok_ref, ref_probs, _ = validate_accepted_db_integrity_reference(
                    db_integrity_reference_path, pf_frozen, repo_root
                )
                if not ok_ref:
                    pf_probs.extend(ref_probs)
            else:
                root_res = repo_root.resolve()
                for rel, (exp_sha, exp_sz) in sorted(n_frz.items()):
                    fp = repo_root / rel
                    if fp.is_symlink() or not fp.is_file():
                        pf_probs.append(f"disk missing/symlink: {rel}")
                        continue
                    if not fp.resolve().is_relative_to(root_res):
                        pf_probs.append(f"disk path escape: {rel}")
                        continue
                    raw_b = fp.read_bytes()
                    if hashlib.sha256(raw_b).hexdigest() != exp_sha or len(raw_b) != exp_sz:
                        pf_probs.append(f"disk changed: {rel}")
        _add(_check_entry(
            "protected_files_11_integrity",
            not pf_probs,
            (
                "11/11 protected files verified under explicit accepted post-migration DB integrity reference (8 untouched + 3 accepted DB + 3 backups)"
                if (not pf_probs and db_integrity_reference_path is not None)
                else ("11/11 frozen protected files match across Phase 0, Phase 1 pre/post, and disk" if not pf_probs else "; ".join(pf_probs[:5]))
            ),
            category="protected_files_and_provenance",
        ))

        # C-01.3: Structured approved_wheels.json manifest validation (no substring checks!)
        if repo_root is not None:
            wp = repo_root / "docs" / "tradingview-rs" / "approved_wheels.json"
            w_obj, w_err = _load_json_dict(wp, "approved_wheels.json")
            w_ok = False
            w_det = w_err or "structured wheel manifest mismatch"
            if w_obj is not None:
                builds = w_obj.get("approved_builds")
                if (
                    w_obj.get("package_name") == "tradingview-rs"
                    and w_obj.get("expected_version") == EXPECTED_TV_RS_VERSION
                    and w_obj.get("pinned_commit") == EXPECTED_TV_RS_COMMIT
                    and isinstance(builds, list)
                ):
                    for b in builds:
                        if (
                            isinstance(b, dict)
                            and b.get("wheel_filename") == EXPECTED_WHEEL_FILENAME
                            and b.get("wheel_sha256") == EXPECTED_WHEEL_SHA256
                            and b.get("source_commit") == EXPECTED_TV_RS_COMMIT
                            and b.get("platform") == "macosx_11_0_arm64"
                            and b.get("python_abi") == "cp310-abi3"
                        ):
                            w_ok = True
                            w_det = f"structured build matched: {b.get('build_id')!r} sha256={EXPECTED_WHEEL_SHA256[:12]}..."
                            break
            _add(_check_entry("approved_wheel_manifest_pin", w_ok, w_det, category="protected_files_and_provenance"))
        else:
            _add(_check_entry("approved_wheel_manifest_pin", False, "repo_root required to validate approved_wheels.json", category="protected_files_and_provenance"))

    # ── Category 6: Revalidated Phase 0 empirical matrix (from preserved phase-0-evidence.json) ──
    if isinstance(ev0, dict):
        ev0_meta = ev0.get("evidence_metadata") if isinstance(ev0.get("evidence_metadata"), dict) else {}
        sv0 = ev0_meta.get("schema_version")
        _add(_check_entry(
            "phase0_evidence_schema_and_pins",
            _is_int(sv0) and sv0 in SUPPORTED_SCHEMA_VERSIONS
            and ev0_meta.get("tradingview_rs_version") == EXPECTED_TV_RS_VERSION
            and ev0_meta.get("pinned_upstream_commit") == EXPECTED_TV_RS_COMMIT
            and ev0_meta.get("frozen_v3_commit") == EXPECTED_FROZEN_V3_COMMIT,
            f"schema={sv0!r} pin={ev0_meta.get('pinned_upstream_commit')!r}",
            category="phase0_empirical_matrix_revalidated",
            provenance_stage="historical_evidence_revalidated",
            historical_revalidated=True,
        ))
        p3_chk, p3_lim = _evaluate_probe_3_fundamentals(ev0)
        p3_chk["category"] = "phase0_empirical_matrix_revalidated"
        _add(p3_chk)
        verified_limitations.extend(p3_lim)

        for chk in (
            _evaluate_probe_5a_depth_28(ev0),
            _evaluate_probe_5a_other_experiments(ev0),
            _evaluate_probe_5a_roundtrips(ev0),
            _evaluate_probe_5b_streaming(ev0),
        ):
            chk["category"] = "phase0_empirical_matrix_revalidated"
            if chk["passed"]:
                chk["status"] = "historical_evidence_revalidated"
            _add(chk)

        p4_rec = ev0.get("probe_4_calendar_2025_reconstruction") if isinstance(ev0.get("probe_4_calendar_2025_reconstruction"), dict) else {}
        p4_s = p4_rec.get("single_1y_2025_comparison") if isinstance(p4_rec.get("single_1y_2025_comparison"), dict) else {}
        p4_st = p4_rec.get("shifted_boundary_stability_check") if isinstance(p4_rec.get("shifted_boundary_stability_check"), dict) else {}
        _add(_check_entry(
            "probe_4_calendar_2025_revalidated",
            _valid_provenance(p4_rec) and p4_rec.get("status") == "passed"
            and p4_rec.get("all_12_months_represented") is True
            and _is_int(p4_rec.get("reconstructed_2025_unique_events"))
            and _is_int(p4_s.get("event_count"))
            and p4_rec["reconstructed_2025_unique_events"] > p4_s["event_count"]
            and p4_st.get("exact_match") is True,
            f"unique_2025={p4_rec.get('reconstructed_2025_unique_events')} all_12={p4_rec.get('all_12_months_represented')}",
            category="phase0_empirical_matrix_revalidated",
            provenance_stage=p4_rec.get("provenance_stage"),
            historical_revalidated=True,
        ))
        if repo_root is not None:
            for cp_name, cp_sha in (
                ("checkpoint_edf7f6f", EXPECTED_CHECKPOINT_EDF7F6F),
                ("checkpoint_ed33788a", EXPECTED_CHECKPOINT_ED33788A),
                ("phase_1a_commit", EXPECTED_CHECKPOINT_1C2DB8F),
            ):
                rc_anc, _ = _git_output(repo_root, ["merge-base", "--is-ancestor", cp_sha, "HEAD"])
                _add(_check_entry(
                    f"git_ancestry_{cp_name}", rc_anc == 0,
                    f"{cp_sha[:8]} ancestor of HEAD: {rc_anc == 0}",
                    category="phase0_empirical_matrix_revalidated",
                    historical_revalidated=True,
                ))

    # ── Categories 3 & 4: Phase 0 & Phase 1 Offline Suites (fresh runner OR verified manifest) ──
    suites = rr.get("suites") if isinstance(rr.get("suites"), dict) else {}
    p1_off_ev = (ev1 or {}).get("phase_1b_offline_verification") if isinstance(ev1, dict) else {}
    p1_off_ev = p1_off_ev if isinstance(p1_off_ev, dict) else {}

    def _eval_unit_suite(
        suite_key: str,
        ev_block: Any,
        req_id: str,
        cat: str,
        min_files: tuple[str, ...],
        mandatory_ids: frozenset[str],
    ) -> None:
        live_s = suites.get(suite_key)
        is_hist = False
        if isinstance(live_s, dict) and live_s.get("status") not in (None, "skipped"):
            sm = live_s.get("summary")
            st = live_s.get("status")
        elif isinstance(ev_block, dict):
            sm = ev_block.get("summary") if isinstance(ev_block.get("summary"), dict) else ev_block
            st = ev_block.get("status")
            if st is None and isinstance(sm, dict):
                st = "passed" if (sm.get("failed") == 0 and sm.get("errors") == 0 and sm.get("skipped") == 0 and _is_int(sm.get("passed")) and sm["passed"] > 0) else "failed"
            is_hist = True
        else:
            _add(_check_entry(req_id, False, f"Missing suite {suite_key}", category=cat))
            return
        ok, u_probs, _ids = _reconcile_unit_summary(
            sm,
            st,
            label=suite_key,
            min_files=min_files,
            exact_files=True,
            mandatory_ids=mandatory_ids,
            min_discovered=len(min_files),
            allow_failures=False,
            require_identities=True,
            require_per_file=True,
        )
        sm_d = sm if isinstance(sm, dict) else {}
        _add(_check_entry(
            req_id, ok,
            f"status={st!r} pass={sm_d.get('passed')}/{sm_d.get('discovered')} skip={sm_d.get('skipped')} ids={len(_ids.get('executed_test_ids', []))}"
            if ok
            else "; ".join(u_probs[:5]),
            category=cat,
            provenance_stage="historical_evidence_revalidated" if is_hist else "newly_obtained_final_pass",
            historical_revalidated=is_hist,
        ))

    _eval_unit_suite(
        "phase0_offline_contracts",
        p1_off_ev.get("phase0_offline_contracts"),
        "phase0_offline_suite",
        "phase0_offline_contracts",
        ("test_tv_contract.py", "test_legacy_regression_baselines.py", "test_runner_safety.py", "test_streaming_failure_paths.py"),
        MANDATORY_PHASE0_ANCHOR_TEST_IDS,
    )
    _eval_unit_suite(
        "phase1_offline_contracts",
        p1_off_ev.get("phase1_offline_contracts"),
        "phase1_offline_suite",
        "phase1_offline_contracts",
        ("test_tv_provider_and_cache.py", "test_phase1_hardening.py"),
        MANDATORY_PHASE1_ANCHOR_TEST_IDS,
    )

    # ── Category 5: Live Integration Smoke (R-01.4: Path A historical + Path B fresh-live, exact TestCase IDs) ──
    live_entry = suites.get("live_tv_integration")
    p1_live_ev = (ev1 or {}).get("phase_1b_live_integration") if isinstance(ev1, dict) else {}
    p1_live_ev = p1_live_ev if isinstance(p1_live_ev, dict) else {}
    meta1_live = (ev1 or {}).get("evidence_metadata") if isinstance(ev1, dict) and isinstance(ev1.get("evidence_metadata"), dict) else {}
    live_fp_ok = True
    live_fp_note = ""
    if repo_root is not None:
        rec_lfp = meta1_live.get("live_verified_production_fingerprint")
        cur_lfp_res = compute_live_verified_production_fingerprint(repo_root)
        if not _is_hex64(rec_lfp) or not cur_lfp_res["ok"] or rec_lfp != cur_lfp_res["live_verified_production_fingerprint"]:
            live_fp_ok = False
            live_fp_note = f" live_verified_production_fingerprint mismatch (recorded={str(rec_lfp)[:12]} current={str(cur_lfp_res.get('live_verified_production_fingerprint'))[:12]})"

    if require_live_smoke or (isinstance(live_entry, dict) and live_entry.get("status") not in (None, "skipped")):
        if not isinstance(live_entry, dict):
            _add(_check_entry(
                "live_integration_smoke", False,
                "live_tv_integration entry missing or not dict",
                category="live_integration_smoke",
            ))
        else:
            lsm = live_entry.get("summary")
            ok_ls, ls_probs, ls_ids = _reconcile_unit_summary(
                lsm,
                live_entry.get("status"),
                label="live_tv_integration",
                min_files=("test_live_tv_integration.py",),
                exact_files=True,
                mandatory_ids=MANDATORY_LIVE_TEST_IDS,
                min_discovered=EXPECTED_LIVE_TEST_MIN,
                allow_failures=False,
                require_identities=True,
                require_per_file=True,
            )
            lsm_d = lsm if isinstance(lsm, dict) else {}
            _add(_check_entry(
                "live_integration_smoke", ok_ls,
                f"fresh live: status={live_entry.get('status')!r} pass={lsm_d.get('passed')}/{lsm_d.get('discovered')} "
                f"skip={lsm_d.get('skipped')} ids={len(ls_ids.get('executed_test_ids', []))}"
                if ok_ls
                else "; ".join(ls_probs[:5]),
                category="live_integration_smoke",
                provenance_stage="newly_obtained_final_pass" if ok_ls else None,
            ))
    else:
        ut_live = p1_live_ev.get("unittest_live_tv_integration")
        if not isinstance(ut_live, dict):
            _add(_check_entry(
                "live_integration_smoke", False,
                "historical unittest_live_tv_integration missing or not dict",
                category="live_integration_smoke",
            ))
        else:
            ok_lh, lh_probs, lh_ids = _reconcile_unit_summary(
                ut_live,
                ut_live.get("status"),
                label="unittest_live_tv_integration",
                min_files=("test_live_tv_integration.py",),
                exact_files=True,
                mandatory_ids=MANDATORY_LIVE_TEST_IDS,
                min_discovered=EXPECTED_LIVE_TEST_MIN,
                allow_failures=False,
                require_identities=True,
                require_per_file=True,
            )
            if not live_fp_ok:
                ok_lh = False
                lh_probs.append(live_fp_note.strip())
            _add(_check_entry(
                "live_integration_smoke", ok_lh,
                f"revalidated live manifest: status={ut_live.get('status')!r} pass={ut_live.get('passed')}/{ut_live.get('discovered')} "
                f"skip={ut_live.get('skipped')} ids={len(lh_ids.get('executed_test_ids', []))}{live_fp_note}"
                if ok_lh
                else "; ".join(lh_probs[:5]),
                category="live_integration_smoke",
                provenance_stage="historical_evidence_revalidated" if ok_lh else None,
                historical_revalidated=ok_lh,
            ))

    # ── Category 7: Phase 1 Live Assets, FX Boundaries, Replay Rejection, SEC & Baseline A (C-01.1, C-01.2) ──
    if isinstance(ev1, dict):
        p1a_sum = ev1.get("phase_1a_summary") if isinstance(ev1.get("phase_1a_summary"), dict) else {}
        sec1a = p1a_sum.get("sec_vintage_independent_corroboration") if isinstance(p1a_sum.get("sec_vintage_independent_corroboration"), dict) else {}
        _add(_check_entry(
            "phase1a_sec_vintage_independent",
            sec1a.get("status") == "passed" and _is_int(sec1a.get("total_original_corroborated")) and sec1a["total_original_corroborated"] >= 30,
            f"status={sec1a.get('status')!r} orig={sec1a.get('total_original_corroborated')} latest={sec1a.get('total_latest_corroborated')}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="historical_evidence_revalidated",
            historical_revalidated=True,
        ))

        # C-01.1: Fail closed if roc_auc_values missing, partial, non-finite, bool, wrong value, or checks!=313
        ba = p1_off_ev.get("baseline_a_dual_venv") if isinstance(p1_off_ev.get("baseline_a_dual_venv"), dict) else {}
        ob = ba.get("original_venv") if isinstance(ba.get("original_venv"), dict) else {}
        mb = ba.get("migration_venv") if isinstance(ba.get("migration_venv"), dict) else {}
        recorded_auc = ba.get("roc_auc_values")
        auc_probs: list[str] = []
        if not isinstance(recorded_auc, dict):
            auc_probs.append("missing roc_auc_values dict")
        else:
            missing_ak = sorted(set(EXPECTED_BASELINE_A_AUC.keys()) - set(recorded_auc.keys()))
            if missing_ak:
                auc_probs.append(f"missing AUC keys: {missing_ak}")
            for k, exp_v in EXPECTED_BASELINE_A_AUC.items():
                got = recorded_auc.get(k)
                if not _is_finite_number(got) or abs(float(got) - exp_v) > 1e-12:
                    auc_probs.append(f"bad AUC {k}={got!r} (expected {exp_v})")
        for env_lbl, env_d in (("orig", ob), ("mig", mb)):
            if "exit_code" in env_d and env_d.get("exit_code") != 0:
                auc_probs.append(f"{env_lbl} exit_code={env_d.get('exit_code')!r}")
            emb_auc = env_d.get("roc_auc_values")
            if emb_auc is not None:
                if not isinstance(emb_auc, dict):
                    auc_probs.append(f"{env_lbl} roc_auc_values must be dict")
                else:
                    for k, exp_v in EXPECTED_BASELINE_A_AUC.items():
                        got_e = emb_auc.get(k)
                        if not _is_finite_number(got_e) or abs(float(got_e) - exp_v) > 1e-12:
                            auc_probs.append(f"{env_lbl} bad embedded AUC {k}={got_e!r}")
        ba_ok = (
            ob.get("passed") is True and mb.get("passed") is True
            and _is_int(ob.get("checks")) and ob["checks"] == 313
            and _is_int(mb.get("checks")) and mb["checks"] == 313
            and _is_int(ob.get("mismatches")) and ob["mismatches"] == 0
            and _is_int(mb.get("mismatches")) and mb["mismatches"] == 0
            and not auc_probs
        )
        _add(_check_entry(
            "baseline_a_dual_venv_313",
            ba_ok,
            f"orig={ob.get('passed')}({ob.get('checks')},m={ob.get('mismatches')}) "
            f"mig={mb.get('passed')}({mb.get('checks')},m={mb.get('mismatches')})"
            + ("" if not auc_probs else f" auc_errors={auc_probs}"),
            category="phase1_live_and_baseline_verification",
            provenance_stage="newly_obtained_final_pass" if ba_ok else None,
        ))

        struct = p1_live_ev.get("structured_spy_and_representative_assets") if isinstance(p1_live_ev.get("structured_spy_and_representative_assets"), dict) else {}
        spy = struct.get("spy_5y") if isinstance(struct.get("spy_5y"), dict) else {}
        rej_det = spy.get("cross_identity_rejection_details") if isinstance(spy.get("cross_identity_rejection_details"), dict) else {}
        req_rej_keys = ("cross_symbol_aapl", "cross_adjustment_none", "cross_session_extended", "cross_interval_1W")
        all_rej_ok = all(rej_det.get(rk) is True for rk in req_rej_keys)
        spy_ok = (
            live_fp_ok
            and spy.get("canonical_symbol") == "AMEX:SPY"
            and isinstance(spy.get("requested_start_date"), str) and isinstance(spy.get("requested_end_date"), str)
            and _is_int(spy.get("rows")) and spy["rows"] > 1000
            and spy.get("requests_after_cold_miss") == 1
            and spy.get("requests_after_subwindow_hit") == 1
            and spy.get("requests_after_force_refresh") == 2
            and spy.get("replay_exact_match") is True
            and spy.get("disk_sha256_matches") is True
            and _is_hex64(spy.get("snapshot_sha256"))
            and _is_hex64(spy.get("replay_manifest_id"))
            and spy.get("original_provenance_preserved") is True
            and _parse_iso_utc(spy.get("original_fetched_at_utc")) is not None
            and spy.get("dataset_version_cold") == 1
            and _is_int(spy.get("dataset_version_after_refresh")) and spy["dataset_version_after_refresh"] >= 1
            and spy.get("coverage_decision_cold") == "PROCEED"
            and spy.get("refresh_coverage_decision") == "PROCEED"
            and spy.get("cross_identity_replay_rejected") is True
            and all_rej_ok
        )
        _add(_check_entry(
            "phase1b_live_spy_5y_and_replay_isolation", spy_ok,
            f"rows={spy.get('rows')} cold={spy.get('coverage_decision_cold')} hit_reqs={spy.get('requests_after_subwindow_hit')} "
            f"ref_reqs={spy.get('requests_after_force_refresh')} replay={spy.get('replay_exact_match')} "
            f"all_4_rej={all_rej_ok}{live_fp_note}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="historical_evidence_revalidated" if spy_ok else None,
            historical_revalidated=spy_ok,
        ))

        reps = struct.get("representative_assets") if isinstance(struct.get("representative_assets"), list) else []
        exp_rep_adj = {
            "NASDAQ:AAPL": "dividends",
            "COINBASE:BTCUSD": "none",
            "BINANCE:BTCUSDT": "none",
            "FX_IDC:EURUSD": "dividends",
        }
        seen_reps: list[str] = []
        rep_probs: list[str] = []
        for r in reps:
            if not isinstance(r, dict) or not isinstance(r.get("canonical_symbol"), str):
                rep_probs.append("malformed representative asset row")
                continue
            cs = r["canonical_symbol"]
            if cs in seen_reps:
                rep_probs.append(f"duplicate {cs}")
                continue
            seen_reps.append(cs)
            if cs not in exp_rep_adj:
                rep_probs.append(f"unexpected {cs}")
                continue
            if not (
                r.get("matches_expected") is True
                and _is_int(r.get("rows")) and r["rows"] > 20
                and r.get("coverage_decision") == "PROCEED"
                and r.get("cache_hit_zero_extra_reqs") is True
                and r.get("replay_exact_match") is True
                and r.get("effective_adjustment") == exp_rep_adj[cs]
                and _is_hex64(r.get("snapshot_sha256"))
                and _is_hex64(r.get("replay_manifest_id"))
                and r.get("original_provenance_preserved") is True
                and _parse_iso_utc(r.get("original_fetched_at_utc")) is not None
            ):
                rep_probs.append(f"incomplete/invalid {cs}")
        reps_ok = live_fp_ok and set(seen_reps) == set(exp_rep_adj.keys()) and not rep_probs
        _add(_check_entry(
            "phase1b_live_4_representative_assets", reps_ok,
            f"verified_proceed={sorted(seen_reps)} probs={rep_probs[:4]}{live_fp_note}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="historical_evidence_revalidated" if reps_ok else None,
            historical_revalidated=reps_ok,
        ))

        fx_b = struct.get("fx_completed_week_boundaries") if isinstance(struct.get("fx_completed_week_boundaries"), dict) else {}
        seasons = fx_b.get("seasons") if isinstance(fx_b.get("seasons"), dict) else {}
        fx_probs: list[str] = []
        if fx_b.get("status") != "passed" or fx_b.get("winter_passed") is not True or fx_b.get("summer_passed") is not True:
            fx_probs.append("fx summary flags not passed")
        for s_name, exp_mon, exp_tue, exp_fri, exp_mth in (
            ("winter_2025_01", ["2025-01-06"], ["2025-01-07"], ["2025-01-10"], ["2025-01-06", "2025-01-07", "2025-01-08", "2025-01-09"]),
            ("summer_2025_07", ["2025-07-07"], ["2025-07-08"], ["2025-07-11"], ["2025-07-07", "2025-07-08", "2025-07-09", "2025-07-10"]),
        ):
            sd = seasons.get(s_name)
            if not isinstance(sd, dict):
                fx_probs.append(f"missing season {s_name}")
                continue
            rm = sd.get("replay_matches") if isinstance(sd.get("replay_matches"), dict) else {}
            if not (
                sd.get("passed") is True
                and sd.get("coverage_decision") == "PROCEED"
                and sd.get("cache_hit_zero_extra_reqs") is True
                and isinstance(sd.get("full_week_bars"), list) and len(sd["full_week_bars"]) == 5
                and sd.get("monday_only_sessions") == exp_mon
                and sd.get("tuesday_only_sessions") == exp_tue
                and sd.get("friday_only_sessions") == exp_fri
                and sd.get("mon_thu_sessions") == exp_mth
                and all(rm.get(k) is True for k in ("mon", "tue", "fri", "mon_thu", "full_week"))
            ):
                fx_probs.append(f"invalid season evidence {s_name}")
        fx_ok = live_fp_ok and not fx_probs
        _add(_check_entry(
            "phase1b_live_fx_completed_weeks", fx_ok,
            f"status={fx_b.get('status')!r} probs={fx_probs[:4]}{live_fp_note}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="historical_evidence_revalidated" if fx_ok else None,
            historical_revalidated=fx_ok,
        ))

        # ── Categories 1 & 2: Frozen v3 + Candidate Regressions (exact M2/M3/WS-A + live fingerprint!) ──
        reg_cmp = ev1.get("phase_1b_regression_comparison") if isinstance(ev1.get("phase_1b_regression_comparison"), dict) else {}
        fv3 = reg_cmp.get("frozen_v3")
        if isinstance(fv3, dict) and "provenance_stage" not in fv3:
            fv3 = {**fv3, "provenance_stage": "newly_obtained_final_pass"}
        _add(_evaluate_regression_block(
            fv3,
            req_id="frozen_v3_regression_full",
            category="frozen_v3_regression",
            is_frozen_v3=True,
            repo_root=repo_root,
            require_exact_signatures=True,
        ))
        cand_b = reg_cmp.get("candidate")
        if isinstance(cand_b, dict) and "provenance_stage" not in cand_b:
            cand_b = {**cand_b, "provenance_stage": "newly_obtained_final_pass"}
        if isinstance(cand_b, dict):
            sp_c = cand_b.get("source_provenance") if isinstance(cand_b.get("source_provenance"), dict) else {}
            if "source_mode" not in cand_b and sp_c.get("source_mode"):
                cand_b = {**cand_b, "source_mode": sp_c["source_mode"]}
            if "resolved_commit_sha" not in cand_b and sp_c.get("resolved_commit_sha"):
                cand_b = {**cand_b, "resolved_commit_sha": sp_c["resolved_commit_sha"]}
        _add(_evaluate_regression_block(
            cand_b,
            req_id="candidate_regression_full",
            category="candidate_regression",
            is_frozen_v3=False,
            repo_root=repo_root,
            require_exact_signatures=True,
        ))
        # Explicit cross-comparison parity check between frozen v3 and candidate (R-02.1, R-02.3: fully type-safe!)
        parity_probs: list[str] = []
        if isinstance(fv3, dict) and isinstance(cand_b, dict):
            fw = fv3.get("isolated_workspaces")
            cw = cand_b.get("isolated_workspaces")
            if not isinstance(fw, dict):
                parity_probs.append("frozen_v3.isolated_workspaces must be dict")
            if not isinstance(cw, dict):
                parity_probs.append("candidate.isolated_workspaces must be dict")
            if isinstance(fw, dict) and isinstance(cw, dict):
                for wk in ("workspace_A", "workspace_B"):
                    f_ws, c_ws = fw.get(wk), cw.get(wk)
                    if not isinstance(f_ws, dict) or not isinstance(c_ws, dict):
                        parity_probs.append(f"{wk} missing or not dict in parity comparison")
                        continue
                    f_unit = f_ws.get("existing_unit_and_api")
                    c_unit = c_ws.get("existing_unit_and_api")
                    if not isinstance(f_unit, dict) or not isinstance(c_unit, dict):
                        parity_probs.append(f"{wk} existing_unit_and_api must be dict")
                        continue
                    fu = f_unit.get("summary") if isinstance(f_unit.get("summary"), dict) else f_unit
                    cu = c_unit.get("summary") if isinstance(c_unit.get("summary"), dict) else c_unit
                    if not isinstance(fu, dict) or not isinstance(cu, dict):
                        parity_probs.append(f"{wk} existing_unit_and_api.summary must be dict")
                        continue
                    if _is_nonneg_int(fu.get("passed")) and _is_nonneg_int(cu.get("passed")) and cu["passed"] < fu["passed"]:
                        parity_probs.append(f"{wk} candidate unit passed {cu['passed']} < frozen {fu['passed']}")
                    ff_list = _validate_test_id_list(fu.get("failures", []), f"{wk}.frozen.failures", parity_probs, allow_empty=True, reject_duplicates=False)
                    cf_list = _validate_test_id_list(cu.get("failures", []), f"{wk}.candidate.failures", parity_probs, allow_empty=True, reject_duplicates=False)
                    if ff_list is not None and cf_list is not None:
                        new_f = sorted(set(cf_list) - set(ff_list))
                        if new_f:
                            parity_probs.append(f"{wk} candidate introduced new unit failure(s): {new_f[:5]}")
                    f_disc = _validate_test_id_list(fu.get("discovered_test_ids"), f"{wk}.frozen.discovered_test_ids", parity_probs)
                    c_disc = _validate_test_id_list(cu.get("discovered_test_ids"), f"{wk}.candidate.discovered_test_ids", parity_probs)
                    if f_disc is not None and c_disc is not None and set(c_disc) != set(f_disc):
                        parity_probs.append(f"{wk} unit discovered_test_ids mismatch vs frozen (missing={sorted(set(f_disc)-set(c_disc))[:3]} extra={sorted(set(c_disc)-set(f_disc))[:3]})")
                    f_exec = _validate_test_id_list(fu.get("executed_test_ids"), f"{wk}.frozen.executed_test_ids", parity_probs, require_fq=True)
                    c_exec = _validate_test_id_list(cu.get("executed_test_ids"), f"{wk}.candidate.executed_test_ids", parity_probs, require_fq=True)
                    if f_exec is not None and c_exec is not None and set(c_exec) != set(f_exec):
                        parity_probs.append(f"{wk} unit executed_test_ids mismatch vs frozen")
                    f_fids = _validate_test_id_list(fu.get("failed_test_ids"), f"{wk}.frozen.failed_test_ids", parity_probs, allow_empty=(wk == "workspace_B"), require_fq=True)
                    c_fids = _validate_test_id_list(cu.get("failed_test_ids"), f"{wk}.candidate.failed_test_ids", parity_probs, allow_empty=(wk == "workspace_B"), require_fq=True)
                    if f_fids is not None and c_fids is not None:
                        new_fids = sorted(set(c_fids) - set(f_fids))
                        if new_fids:
                            parity_probs.append(f"{wk} candidate introduced new failed_test_ids vs frozen: {new_fids[:5]}")
                    f_pids = _validate_test_id_list(fu.get("passed_test_ids"), f"{wk}.frozen.passed_test_ids", parity_probs, allow_empty=False, require_fq=True)
                    c_pids = _validate_test_id_list(cu.get("passed_test_ids"), f"{wk}.candidate.passed_test_ids", parity_probs, allow_empty=False, require_fq=True)
                    if f_pids is not None and c_pids is not None:
                        lost_pids = sorted(set(f_pids) - set(c_pids))
                        if lost_pids:
                            parity_probs.append(f"{wk} candidate lost previously passing test IDs vs frozen: {lost_pids[:5]}")

                    f_e2e = f_ws.get("e2e_4tier")
                    c_e2e = c_ws.get("e2e_4tier")
                    if not isinstance(f_e2e, dict) or not isinstance(c_e2e, dict):
                        parity_probs.append(f"{wk} e2e_4tier must be dict")
                    else:
                        fe = f_e2e.get("summary")
                        ce = c_e2e.get("summary")
                        if not isinstance(fe, dict) or not isinstance(ce, dict):
                            parity_probs.append(f"{wk} e2e_4tier.summary must be dict")
                        else:
                            if _is_nonneg_int(fe.get("passed")) and _is_nonneg_int(ce.get("passed")) and ce["passed"] < fe["passed"]:
                                parity_probs.append(f"{wk} candidate E2E passed {ce['passed']} < frozen {fe['passed']}")
                            fe_ids = _validate_test_id_list(fe.get("executed_test_ids"), f"{wk}.frozen.e2e.executed_test_ids", parity_probs)
                            ce_ids = _validate_test_id_list(ce.get("executed_test_ids"), f"{wk}.candidate.e2e.executed_test_ids", parity_probs)
                            if fe_ids is not None and ce_ids is not None and set(ce_ids) != set(fe_ids):
                                parity_probs.append(f"{wk} E2E executed_test_ids mismatch vs frozen")

                    fh = f_ws.get("standalone_harnesses")
                    ch = c_ws.get("standalone_harnesses")
                    if not isinstance(fh, dict) or not isinstance(ch, dict):
                        parity_probs.append(f"{wk} standalone_harnesses must be dict")
                    else:
                        extra_ch = sorted(set(ch.keys()) - set(EXPECTED_STANDALONE_HARNESSES))
                        if extra_ch:
                            parity_probs.append(f"{wk} candidate unexpected harness(es): {extra_ch}")
                        for hn in EXPECTED_STANDALONE_HARNESSES:
                            fh_e, ch_e = fh.get(hn), ch.get(hn)
                            if not isinstance(fh_e, dict) or not isinstance(ch_e, dict):
                                parity_probs.append(f"{wk} harness {hn} must be dict")
                                continue
                            if fh_e.get("status") == "passed" and ch_e.get("status") != "passed":
                                parity_probs.append(f"{wk} {hn} regressed from passed to {ch_e.get('status')!r}")
        else:
            parity_probs.append("frozen_v3 or candidate block missing")
        _add(_check_entry(
            "frozen_vs_candidate_parity",
            not parity_probs,
            "zero new unit, E2E, or harness regressions vs frozen v3" if not parity_probs else "; ".join(parity_probs[:5]),
            category="candidate_regression",
            provenance_stage="newly_obtained_final_pass" if not parity_probs else None,
        ))

    categories_summary: dict[str, str] = {}
    for cat in PHASE1_MANDATORY_CATEGORIES:
        cat_checks = [c for c in checks if c["category"] == cat]
        if not cat_checks:
            categories_summary[cat] = "not_evaluated"
            blocking_failures.append(f"category_{cat}: not_evaluated (mandatory category missing)")
        elif not all(c["passed"] for c in cat_checks):
            categories_summary[cat] = "failed"
        elif any(c["status"] == "historical_evidence_revalidated" for c in cat_checks):
            categories_summary[cat] = "historical_evidence_revalidated"
        else:
            categories_summary[cat] = "passed"

    all_cats_ok = all(categories_summary[c] in ACCEPTABLE_CATEGORY_STATUSES for c in PHASE1_MANDATORY_CATEGORIES)
    passed = (len(blocking_failures) == 0) and all_cats_ok
    return {
        "verdict_scope": "full_phase1_readiness",
        "passed": passed,
        "verdict": "PASS" if passed else "FAIL",
        "categories": categories_summary,
        "checks_total": len(checks),
        "checks_passed": sum(1 for c in checks if c["passed"]),
        "checks_failed": len(blocking_failures),
        "blocking_failures": blocking_failures,
        "verified_upstream_limitations_count": len(verified_limitations),
        "verified_upstream_limitations": verified_limitations,
        "checks": checks,
    }
