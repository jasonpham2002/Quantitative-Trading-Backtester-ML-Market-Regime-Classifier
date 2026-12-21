#!/usr/bin/env python3
"""Requirement-derived Phase 0 readiness evaluator (C-01, C-04).

Separates the 6 distinct verification categories cleanly:
  1. frozen_v3_regression
  2. candidate_regression
  3. phase0_offline_contracts
  4. live_integration_smoke
  5. empirical_probe_matrix
  6. final_phase0_readiness

Derives PASS/FAIL strictly from individual mandatory requirements and evidence provenance —
never from an aggregate subprocess exit code alone. Distinguishes verified upstream
limitations (e.g. the 12 documented TTM registry-missing fundamental combinations) from
unexpected transport failures, stale/incomplete evidence, or missing mandatory probes.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

EXPECTED_TV_RS_VERSION = "0.4.7"
EXPECTED_TV_RS_COMMIT = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
EXPECTED_FROZEN_V3_COMMIT = "5bd22a699ab1e949c88b849160f8eb82bbf6f612"

KNOWN_UNSUPPORTED_TTM_FUND_IDS: frozenset[str] = frozenset(
    {"return_on_equity", "total_debt", "total_equity"}
)
ALLOWED_PROVENANCE_STAGES: frozenset[str] = frozenset(
    {"newly_obtained_final_pass", "reused_validated_from_edf7f6f"}
)


def _check_entry(
    req_id: str,
    passed: bool,
    detail: str,
    *,
    category: str,
    provenance_stage: str | None = None,
    upstream_limitation: bool = False,
) -> dict[str, Any]:
    return {
        "requirement_id": req_id,
        "category": category,
        "status": (
            "completed_with_verified_upstream_limitation"
            if (passed and upstream_limitation)
            else ("passed" if passed else "failed")
        ),
        "passed": bool(passed),
        "detail": detail,
        "provenance_stage": provenance_stage,
    }


def _evaluate_probe_3_fundamentals(ev: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    p3 = ev.get("probe_3_fundamentals")
    if not isinstance(p3, dict):
        return (
            _check_entry("probe_3_fundamentals_56", False, "Missing probe_3_fundamentals object", category="empirical_probe_matrix"),
            [],
        )
    matrix = p3.get("matrix")
    if not isinstance(matrix, list) or len(matrix) != 56:
        return (
            _check_entry(
                "probe_3_fundamentals_56", False,
                f"Expected 56 combinations in probe_3_fundamentals.matrix, got {0 if not isinstance(matrix, list) else len(matrix)}",
                category="empirical_probe_matrix",
            ),
            [],
        )
    ok_rows = 0
    verified_limits: list[str] = []
    unexpected_errors: list[str] = []
    for row in matrix:
        st = row.get("status")
        sym = row.get("symbol")
        fid = row.get("fund_id")
        per = row.get("period")
        nb = row.get("n_bars")
        if st == "ok" and int(row.get("point_count", 0)) > 0:
            ok_rows += 1
        elif (
            st == "error"
            and per == "TTM"
            and fid in KNOWN_UNSUPPORTED_TTM_FUND_IDS
            and "not found in registry" in str(row.get("error_msg", "")).lower()
            and row.get("error_type") == "TradingViewError"
        ):
            verified_limits.append(f"{sym}:{fid}:{per}:{nb} -> TradingViewError (not found in registry)")
        else:
            unexpected_errors.append(
                f"{sym}:{fid}:{per}:{nb} status={st!r} err={row.get('error_type')}:{row.get('error_msg')}"
            )

    if unexpected_errors:
        return (
            _check_entry(
                "probe_3_fundamentals_56", False,
                f"Unexpected fundamental error(s) ({len(unexpected_errors)}): {unexpected_errors[:3]}",
                category="empirical_probe_matrix",
                provenance_stage=p3.get("provenance_stage"),
            ),
            verified_limits,
        )
    return (
        _check_entry(
            "probe_3_fundamentals_56",
            ok_rows == 44 and len(verified_limits) == 12,
            f"44/56 ok + {len(verified_limits)}/12 verified unsupported TTM registry combinations (zero unexpected errors)",
            category="empirical_probe_matrix",
            provenance_stage=p3.get("provenance_stage"),
            upstream_limitation=bool(verified_limits),
        ),
        verified_limits,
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

    # ── Category 3: Phase 0 offline contracts (from current live runner_results) ──
    preflight = runner_results.get("preflight") or {}
    tv_info = preflight.get("tradingview") or {}
    upstream = preflight.get("upstream_source") or {}
    suites = runner_results.get("suites") or {}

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
        sm = p0_off.get("summary") or {}
        missing = sm.get("missing_files") or []
        zero_files = sm.get("zero_test_files") or []
        ok_off = (
            p0_off.get("status") == "passed"
            and not missing
            and not zero_files
            and int(sm.get("discovered", 0)) > 0
            and int(sm.get("skipped", 0)) == 0
            and int(sm.get("failed", 0)) == 0
            and int(sm.get("errors", 0)) == 0
        )
        _add(_check_entry(
            "offline_contract_suite", ok_off,
            f"status={p0_off.get('status')!r} disc={sm.get('discovered')} pass={sm.get('passed')} "
            f"fail={sm.get('failed')} err={sm.get('errors')} skip={sm.get('skipped')} "
            f"missing={missing} zero_test_files={zero_files}",
            category="phase0_offline_contracts",
            provenance_stage="newly_obtained_final_pass",
        ))

    # ── Category 4: Live integration smoke (tracked distinctly from empirical matrix) ──
    live_entry = suites.get("live_tv_integration")
    live_smoke_passed = False
    if isinstance(live_entry, dict):
        lsm = live_entry.get("summary") or {}
        live_smoke_passed = (
            live_entry.get("status") == "passed"
            and not (lsm.get("missing_files") or [])
            and not (lsm.get("zero_test_files") or [])
            and int(lsm.get("discovered", 0)) > 0
            and int(lsm.get("skipped", 0)) == 0
            and int(lsm.get("failed", 0)) == 0
            and int(lsm.get("errors", 0)) == 0
        )
    if require_live_smoke:
        _add(_check_entry(
            "live_integration_smoke", live_smoke_passed,
            f"status={None if not isinstance(live_entry, dict) else live_entry.get('status')!r}",
            category="live_integration_smoke",
            provenance_stage="newly_obtained_final_pass" if live_smoke_passed else None,
        ))
    else:
        checks.append(_check_entry(
            "live_integration_smoke", True,
            f"Not required in this offline readiness evaluation invocation (suite status={None if not isinstance(live_entry, dict) else live_entry.get('status')!r}); evaluated separately via evidence manifest.",
            category="live_integration_smoke",
        ))

    # ── Categories 1, 2, 5: Evidence manifest validation ──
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
            ev = None
            _add(_check_entry(
                "evidence_manifest_valid_json", False,
                f"Malformed evidence JSON: {type(exc).__name__}: {exc}",
                category="empirical_probe_matrix",
            ))
        if isinstance(ev, dict):
            ev_meta = ev.get("evidence_metadata") or {}
            ev_ver = ev_meta.get("tradingview_rs_version")
            ev_pin = ev_meta.get("pinned_upstream_commit")
            _add(_check_entry(
                "evidence_schema_and_pin_match",
                ev_ver == EXPECTED_TV_RS_VERSION and ev_pin == EXPECTED_TV_RS_COMMIT and bool(ev_meta.get("schema_version")),
                f"schema={ev_meta.get('schema_version')!r} tv_version={ev_ver!r} commit={ev_pin!r}",
                category="empirical_probe_matrix",
            ))

            # Protected files
            _add(_check_entry(
                "protected_files_unchanged",
                ev.get("protected_files_all_identical") is True and len(ev.get("protected_files_post_completion") or {}) == 11,
                f"all_identical={ev.get('protected_files_all_identical')!r} count={len(ev.get('protected_files_post_completion') or {})}",
                category="empirical_probe_matrix",
                provenance_stage="newly_obtained_final_pass",
            ))

            # Probe 1: Local wheel + remote git build
            p1 = ev.get("probe_1_environment_and_build") or {}
            loc_w = p1.get("local_wheel_build") or {}
            rem_w = p1.get("remote_git_pin_install") or {}
            _add(_check_entry(
                "probe_1_local_and_remote_build",
                bool(loc_w.get("sha256") and rem_w.get("sha256") and rem_w.get("direct_url_commit_id") == EXPECTED_TV_RS_COMMIT),
                f"local_sha={str(loc_w.get('sha256'))[:12]} remote_sha={str(rem_w.get('sha256'))[:12]} commit={rem_w.get('direct_url_commit_id')}",
                category="empirical_probe_matrix",
                provenance_stage=p1.get("provenance_stage"),
            ))

            # Probe 3: Full 56-call matrix + SEC primary-source corroboration
            p3_check, p3_limits = _evaluate_probe_3_fundamentals(ev)
            _add(p3_check)
            verified_limitations.extend(p3_limits)

            sec = ev.get("probe_3_primary_source_corroboration") or {}
            sec_ok = (
                isinstance(sec, dict)
                and sec.get("status") == "passed"
                and int(sec.get("total_points_corroborated_within_0_5pct", 0)) >= 4
            )
            _add(_check_entry(
                "probe_3_sec_corroboration", sec_ok,
                f"status={sec.get('status')!r} corroborated_points={sec.get('total_points_corroborated_within_0_5pct')}",
                category="empirical_probe_matrix",
                provenance_stage=sec.get("provenance_stage"),
            ))

            # Probe 4: 2025 calendar monthly reconstruction + stability + endpoint check
            p4_rec = ev.get("probe_4_calendar_2025_reconstruction") or {}
            p4_ok = (
                isinstance(p4_rec, dict)
                and p4_rec.get("status") == "passed"
                and p4_rec.get("all_12_months_represented") is True
                and int(p4_rec.get("reconstructed_2025_unique_events", 0)) > int((p4_rec.get("single_1y_2025_comparison") or {}).get("event_count", 0))
                and (p4_rec.get("shifted_boundary_stability_check") or {}).get("exact_match") is True
            )
            _add(_check_entry(
                "probe_4_calendar_2025_reconstruction", p4_ok,
                f"status={p4_rec.get('status')!r} unique_2025={p4_rec.get('reconstructed_2025_unique_events')} "
                f"all_12={p4_rec.get('all_12_months_represented')} stability={(p4_rec.get('shifted_boundary_stability_check') or {}).get('exact_match')}",
                category="empirical_probe_matrix",
                provenance_stage=p4_rec.get("provenance_stage"),
            ))

            # Probe 5A: Historical depth matrix + BTCUSD/cross-asset coverage + candidate round trips
            p5a_hist = ev.get("probe_5a_ws_historical") or {}
            dm = p5a_hist.get("depth_matrix_bounded_2pages") or []
            _add(_check_entry(
                "probe_5a_depth_matrix_28",
                len(dm) == 28 and all(r.get("status") == "ok" for r in dm),
                f"rows={len(dm)} ok={sum(1 for r in dm if r.get('status') == 'ok')}",
                category="empirical_probe_matrix",
                provenance_stage=p5a_hist.get("provenance_stage"),
            ))

            cov = ev.get("probe_5a_btcusd_and_cross_asset_coverage") or {}
            btc_pro = ((cov.get("btcusd_1d_servers") or {}).get("prodata") or {})
            btc_dat = ((cov.get("btcusd_1d_servers") or {}).get("data") or {})
            cov_ok = (
                isinstance(cov, dict)
                and cov.get("status") == "passed"
                and btc_pro.get("status") == "ok"
                and btc_dat.get("status") == "ok"
                and bool(cov.get("cross_asset_coverage"))
            )
            _add(_check_entry(
                "probe_5a_coverage_and_btcusd_gap", cov_ok,
                f"status={cov.get('status')!r} pro_missing={(btc_pro.get('coverage_full_observed') or {}).get('missing_dates_count')} "
                f"dat_missing={(btc_dat.get('coverage_full_observed') or {}).get('missing_dates_count')}",
                category="empirical_probe_matrix",
                provenance_stage=cov.get("provenance_stage"),
            ))

            rt = ev.get("probe_5a_candidate_roundtrip") or {}
            rts = rt.get("candidate_to_historical_roundtrips") or []
            rt_ok = (
                isinstance(rt, dict)
                and rt.get("status") == "passed"
                and len(rts) == 5
                and all(
                    x.get("selection", {}).get("status") == "ok"
                    and (x.get("historical_verification") or {}).get("status") == "ok"
                    for x in rts
                )
            )
            _add(_check_entry(
                "probe_5a_candidate_roundtrips_5", rt_ok,
                f"status={rt.get('status')!r} ok={sum(1 for x in rts if (x.get('historical_verification') or {}).get('status') == 'ok')}/5",
                category="empirical_probe_matrix",
                provenance_stage=rt.get("provenance_stage"),
            ))

            # Probe 5B: Live streaming + callback-exception counters + failure-safe teardown
            p5b = ev.get("probe_5b_live_subscriptions") or {}
            cb_ex = p5b.get("callback_exception_probe") or {}
            td_rep = p5b.get("teardown_and_cleanup") or {}
            p5b_ok = (
                isinstance(p5b, dict)
                and p5b.get("status") == "passed"
                and int(p5b.get("quote_callback_count", 0)) > 0
                and int(p5b.get("quote_iterator_count", 0)) > 0
                and int(p5b.get("bar_callback_count", 0)) > 0
                and int(p5b.get("bar_iterator_count", 0)) > 0
                and int(td_rep.get("leaked_python_tasks", 1)) == 0
                and bool(cb_ex.get("cb_invocations", 0) > 0 and cb_ex.get("first_exc_fired") is True)
            )
            _add(_check_entry(
                "probe_5b_live_streaming", p5b_ok,
                f"status={p5b.get('status')!r} q={p5b.get('quote_callback_count')} b={p5b.get('bar_callback_count')} "
                f"cb_exc_fired={cb_ex.get('first_exc_fired')} cb_after_exc={cb_ex.get('cb_subsequent_invocations_after_exc')} "
                f"leaked={td_rep.get('leaked_python_tasks')}",
                category="empirical_probe_matrix",
                provenance_stage=p5b.get("provenance_stage"),
            ))

            # Live smoke evidence recorded in manifest (distinct from empirical matrix!)
            ls_ev = ev.get("live_integration_smoke_final_pass") or {}
            if not require_live_smoke:
                _add(_check_entry(
                    "evidence_live_smoke_suite",
                    ls_ev.get("status") == "passed" and int((ls_ev.get("summary") or {}).get("skipped", 1)) == 0,
                    f"status={ls_ev.get('status')!r} disc={(ls_ev.get('summary') or {}).get('discovered')} "
                    f"pass={(ls_ev.get('summary') or {}).get('passed')} skip={(ls_ev.get('summary') or {}).get('skipped')}",
                    category="live_integration_smoke",
                    provenance_stage=ls_ev.get("provenance_stage"),
                ))

            # Baseline A: 313/313 checks in BOTH venvs
            ba = ev.get("baseline_a_verification") or {}
            orig_ba = ba.get("original_venv") or {}
            mig_ba = ba.get("migration_venv") or {}
            _add(_check_entry(
                "baseline_a_dual_venv",
                bool(orig_ba.get("passed") and mig_ba.get("passed") and int(orig_ba.get("checks", 0)) >= 313 and int(mig_ba.get("checks", 0)) >= 313),
                f"orig={orig_ba.get('passed')}({orig_ba.get('checks')}) mig={mig_ba.get('passed')}({mig_ba.get('checks')})",
                category="empirical_probe_matrix",
                provenance_stage=ba.get("provenance_stage"),
            ))

            # Category 1: Frozen v3 regression
            fv3 = ev.get("frozen_v3_regression") or {}
            fv3_wsb = ((fv3.get("isolated_workspaces") or {}).get("workspace_B") or {})
            fv3_unit = (fv3_wsb.get("existing_unit_and_api") or {}).get("summary") or {}
            fv3_ok = (
                fv3.get("resolved_commit_sha") == EXPECTED_FROZEN_V3_COMMIT
                and fv3_wsb.get("existing_unit_and_api", {}).get("status") == "passed"
                and int(fv3_unit.get("failed", 1)) == 0
                and int(fv3_unit.get("errors", 1)) == 0
            )
            _add(_check_entry(
                "frozen_v3_regression_ws_b", fv3_ok,
                f"commit={fv3.get('resolved_commit_sha')} ws_b={fv3_unit.get('passed')}/{fv3_unit.get('discovered')} "
                f"(pre-existing WS-A/m2/m3 disclosed separately)",
                category="frozen_v3_regression",
                provenance_stage=fv3.get("provenance_stage"),
            ))

            # Category 2: Candidate regression (distinct from frozen v3!)
            cand = ev.get("candidate_regression") or {}
            cand_wsb = ((cand.get("isolated_workspaces") or {}).get("workspace_B") or {})
            cand_unit = (cand_wsb.get("existing_unit_and_api") or {}).get("summary") or {}
            cand_ok = (
                cand.get("source_mode") == "candidate"
                and bool(cand.get("resolved_commit_sha"))
                and cand_wsb.get("existing_unit_and_api", {}).get("status") == "passed"
                and int(cand_unit.get("failed", 1)) == 0
                and int(cand_unit.get("errors", 1)) == 0
            )
            _add(_check_entry(
                "candidate_regression_ws_b", cand_ok,
                f"mode={cand.get('source_mode')!r} commit={cand.get('resolved_commit_sha')} "
                f"pending={cand.get('has_pending_modifications')} ws_b={cand_unit.get('passed')}/{cand_unit.get('discovered')}",
                category="candidate_regression",
                provenance_stage=cand.get("provenance_stage"),
            ))

            # Carry forward documented non-blocking conditions honestly
            for item in ev.get("verified_upstream_limitations") or []:
                if item not in verified_limitations:
                    verified_limitations.append(item)
            market_session_conditions.extend(ev.get("market_session_conditions") or [])
            unresolved_assumptions.extend(ev.get("unresolved_assumptions") or [])

    passed = len(blocking_failures) == 0
    categories_summary: dict[str, str] = {}
    for cat in ("frozen_v3_regression", "candidate_regression", "phase0_offline_contracts", "live_integration_smoke", "empirical_probe_matrix"):
        cat_checks = [c for c in checks if c["category"] == cat]
        if not cat_checks:
            categories_summary[cat] = "not_evaluated"
        elif all(c["passed"] for c in cat_checks):
            categories_summary[cat] = "passed"
        else:
            categories_summary[cat] = "failed"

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
