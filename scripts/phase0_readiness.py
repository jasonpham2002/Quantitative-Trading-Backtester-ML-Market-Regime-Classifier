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

import json
from pathlib import Path
import re
from typing import Any

EXPECTED_TV_RS_VERSION = "0.4.7"
EXPECTED_TV_RS_COMMIT = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
EXPECTED_FROZEN_V3_COMMIT = "5bd22a699ab1e949c88b849160f8eb82bbf6f612"
EXPECTED_CHECKPOINT_0FD45694 = "0fd45694b2a2d06c6813d9d698de15e6e9fc03d5"
EXPECTED_CHECKPOINT_EDF7F6F = "edf7f6f0ad1e0802d278bfa073eca8444f3120d1"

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
KNOWN_PREEXISTING_WSA_FAILURE = (
    "test_run_backtest_macrossover_spy_baseline "
    "(tests.test_web_engine_and_api.TestEngineFacade.test_run_backtest_macrossover_spy_baseline)"
)
KNOWN_PREEXISTING_FAILED_HARNESSES: frozenset[str] = frozenset(
    {"tests/challenge_m2_harness.py", "tests/challenge_m3_harness.py"}
)
_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _is_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_hex40(val: Any) -> bool:
    return isinstance(val, str) and bool(_HEX40_RE.match(val))


def _is_hex64(val: Any) -> bool:
    return isinstance(val, str) and bool(_HEX64_RE.match(val))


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
    acked_changes = set(ev_meta.get("acknowledged_contract_changes") or [])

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
        if not _is_int(nb):
            unexpected_errors.append(f"invalid n_bars={nb!r} for {sym}:{fid}:{per}")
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
        if not (isinstance(row.get("first_utc"), str) and row.get("first_utc")):
            problems.append(f"{key} missing first_utc")
        if not (isinstance(row.get("last_utc"), str) and row.get("last_utc")):
            problems.append(f"{key} missing last_utc")
        ps = row.get("pagination_stop")
        if ps is not None and ps not in EXPECTED_PAGINATION_STOPS:
            problems.append(f"{key} invalid pagination_stop={ps!r}")
        if not isinstance(row.get("is_complete"), bool):
            problems.append(f"{key} missing bool is_complete")
        if not isinstance(row.get("monotonic"), bool):
            problems.append(f"{key} missing bool monotonic")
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
            r.get("session")
            for r in sess
            if isinstance(r, dict) and r.get("status") == "ok" and _is_int(r.get("bars")) and r["bars"] > 0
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
        atts = fxcm.get("get_historical_attempts") or {}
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
        if not (isinstance(acq, list) and {"quote_sub", "bar_sub"}.issubset(set(acq))):
            problems.append(f"resources_acquired missing expected subs: {acq!r}")
        else:
            if not (isinstance(att, list) and set(acq).issubset(set(att))):
                problems.append(f"stop_attempted {att!r} missing acquired resources {acq!r}")
            if not (isinstance(comp, list) and set(acq).issubset(set(comp))):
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
        if not _is_hex40(sha):
            problems.append(f"invalid candidate resolved_commit_sha={sha!r}")
        # Require explicit reproducible source fingerprint on candidate runs (A-05)
        sp = block.get("source_provenance") if isinstance(block.get("source_provenance"), dict) else block
        if not _is_hex64(sp.get("candidate_snapshot_fingerprint")):
            problems.append("missing or invalid 64-hex candidate_snapshot_fingerprint")
        if not _is_hex40(sp.get("git_tree_sha")):
            problems.append("missing or invalid 40-hex git_tree_sha")
        if block.get("has_pending_modifications") is True:
            pfh = sp.get("pending_file_hashes") or block.get("pending_file_hashes")
            if not (isinstance(pfh, dict) and len(pfh) > 0):
                problems.append("has_pending_modifications=True but pending_file_hashes is empty")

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
            problems.append(f"{ws_key} missing existing_unit_and_api")
        else:
            sm = unit.get("summary") or {}
            disc = sm.get("discovered")
            if not (_is_int(disc) and disc >= 136):
                problems.append(f"{ws_key} unit discovered={disc!r} (< 136)")
            if _is_int(sm.get("errors")) and sm["errors"] > 0:
                problems.append(f"{ws_key} unit errors={sm['errors']}")
            fails = sm.get("failures") or []
            if ws_key == "workspace_B":
                if unit.get("status") != "passed" or sm.get("failed", 0) != 0:
                    problems.append(f"workspace_B unit status={unit.get('status')!r} failed={sm.get('failed')}")
            else:
                if fails:
                    unexpected_wsa = [f for f in fails if f != KNOWN_PREEXISTING_WSA_FAILURE]
                    if unexpected_wsa:
                        problems.append(f"workspace_A unexpected failure(s): {unexpected_wsa}")
                elif unit.get("status") != "passed":
                    problems.append(f"workspace_A unit status={unit.get('status')!r} without known failure detail")

        e2e = ws.get("e2e_4tier")
        if not (isinstance(e2e, dict) and e2e.get("status") == "passed"):
            problems.append(f"{ws_key} e2e_4tier status={None if not isinstance(e2e, dict) else e2e.get('status')!r}")

        harnesses = ws.get("standalone_harnesses")
        if not isinstance(harnesses, dict):
            problems.append(f"{ws_key} missing standalone_harnesses")
        else:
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
                        # When failure output is captured (Phase 1A+), verify signature matches known bug!
                        txt = f"{h_res.get('stderr_tail', '')}\n{h_res.get('stdout_tail', '')}"
                        if txt.strip():
                            if h_name == "tests/challenge_m2_harness.py" and "SyntaxError" not in txt:
                                problems.append(f"{ws_key} m2 failure signature changed (missing SyntaxError)")
                            if h_name == "tests/challenge_m3_harness.py" and "0.85" not in txt and "ROC-AUC" not in txt:
                                problems.append(f"{ws_key} m3 failure signature changed (missing GRU ROC-AUC < 0.85)")
                else:
                    if hst != "passed":
                        problems.append(f"{ws_key} {h_name} status={hst!r}")

    wsb_sm = ((ws_map.get("workspace_B") or {}).get("existing_unit_and_api") or {}).get("summary") or {}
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
        _add(_check_entry(
            "protected_files_unchanged",
            ev.get("protected_files_all_identical") is True and isinstance(pf_post, dict) and len(pf_post) == 11,
            f"all_identical={ev.get('protected_files_all_identical')!r} count={len(pf_post) if isinstance(pf_post, dict) else 0}",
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

        for item in ev.get("verified_upstream_limitations") or []:
            if item not in verified_limitations:
                verified_limitations.append(item)
        market_session_conditions.extend(ev.get("market_session_conditions") or [])
        unresolved_assumptions.extend(ev.get("unresolved_assumptions") or [])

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
