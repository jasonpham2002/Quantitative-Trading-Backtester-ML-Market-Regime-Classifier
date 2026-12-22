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

import hashlib
import json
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


def _is_str_list(val: Any) -> bool:
    return isinstance(val, list) and all(isinstance(x, str) for x in val)


_M3_RAN_RE = re.compile(r"Ran\s+(\d+)\s+tests?")
_M3_FAILED_RE = re.compile(r"FAILED\s+\(([^)]+)\)")
_M3_AUC_RE = re.compile(r"GRU ROC-AUC\s+([0-9]+\.[0-9]+)\s*<\s*0\.85")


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
    if not (0.840 <= val < 0.850):
        return False, f"m3 GRU ROC-AUC={val} outside expected historical range [0.840, 0.850)"
    return True, f"matched_known_m3_gru_auc_{val:.4f}_lt_0.85"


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
    rc, raw = _git_output(repo_root, ["ls-tree", "-r", "--full-tree", resolved_sha])
    if rc != 0:
        return {"ok": False, "error": f"git ls-tree failed for {resolved_sha}", "execution_source_fingerprint": None, "execution_file_count": 0, "file_hashes": {}}

    entries: dict[str, str] = {}
    for line in raw.splitlines():
        if "\t" not in line:
            continue
        meta_part, path_part = line.split("\t", 1)
        parts = meta_part.split()
        if len(parts) < 3 or parts[1] != "blob":
            continue
        if path_part in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            continue
        entries[path_part] = f"blob:{parts[2]}"

    # Apply pending overlay changes with actual SHA-256 file hashes
    for rel, sha in (modified_files or {}).items():
        if rel not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            entries[rel] = f"sha256:{sha}"
    for rel, sha in (added_files or {}).items():
        if rel not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
            entries[rel] = f"sha256:{sha}"
    for rel in (deleted_files or []):
        entries.pop(rel, None)
    for rn in (renamed_files or []):
        if isinstance(rn, dict):
            old_p = rn.get("from")
            new_p = rn.get("to")
            if isinstance(old_p, str):
                entries.pop(old_p, None)
            if isinstance(new_p, str) and new_p not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
                entries[new_p] = f"sha256:{rn.get('sha256', '')}"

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
                # Verify any commits between tested candidate SHA and HEAD touch ONLY self-referential docs!
                rc_d, diff_names = _git_output(repo_root, ["diff", "--name-only", f"{sha}..HEAD"])
                if rc_d == 0 and diff_names.strip():
                    changed_after = [ln.strip() for ln in diff_names.splitlines() if ln.strip()]
                    non_doc = [p for p in changed_after if p not in SELF_REFERENTIAL_DOC_EXCLUSIONS]
                    if non_doc:
                        problems.append(f"execution-affecting file(s) changed after tested candidate {sha[:8]}: {non_doc[:5]}")

            # Check live working-tree execution files have no uncommitted drift vs tested candidate
            st_proc = subprocess.run(
                ["git", "-C", str(repo_root), "status", "--porcelain=v1", "-z"],
                capture_output=True, check=False, timeout=15,
            )
            if st_proc.returncode == 0 and st_proc.stdout and sp.get("has_pending_modifications") is not True:
                tokens = [t.decode("utf-8", errors="replace") for t in st_proc.stdout.split(b"\0") if t]
                dirty_exec: list[str] = []
                i_tok = 0
                while i_tok < len(tokens):
                    tok = tokens[i_tok]
                    xy = tok[:2]
                    rel_p = tok[3:]
                    if ("R" in xy or "C" in xy) and i_tok + 1 < len(tokens):
                        rel_p = tokens[i_tok + 1]
                        i_tok += 2
                    else:
                        i_tok += 1
                    if rel_p and rel_p not in SELF_REFERENTIAL_DOC_EXCLUSIONS:
                        dirty_exec.append(rel_p)
                if dirty_exec:
                    problems.append(f"uncommitted execution-affecting changes after clean candidate run: {dirty_exec[:5]}")

            # Recompute execution_source_fingerprint from repo!
            live_exec = compute_execution_source_fingerprint_for_repo(
                repo_root, sha,
                modified_files=mod_map, added_files=add_map,
                deleted_files=del_list, renamed_files=ren_list,
            )
            if not live_exec["ok"]:
                problems.append(live_exec.get("error", "failed to compute live execution_source_fingerprint"))
            else:
                details["recomputed_execution_source_fingerprint"] = live_exec["execution_source_fingerprint"]
                details["execution_file_count"] = live_exec["execution_file_count"]
                if recorded_exec_fp is not None:
                    if not _is_hex64(recorded_exec_fp) or recorded_exec_fp != live_exec["execution_source_fingerprint"]:
                        problems.append(
                            f"execution_source_fingerprint mismatch: recorded={str(recorded_exec_fp)[:12]} "
                            f"recomputed={live_exec['execution_source_fingerprint'][:12]}"
                        )
                present_keys: set[str] = live_exec["file_keys_present"]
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
            problems.append(f"{ws_key} missing existing_unit_and_api")
        else:
            sm = unit.get("summary") if isinstance(unit.get("summary"), dict) else unit
            disc = sm.get("discovered")
            if not (_is_int(disc) and disc >= 136):
                problems.append(f"{ws_key} unit discovered={disc!r} (< 136)")
            errs = sm.get("errors")
            if not (_is_int(errs) and errs == 0):
                problems.append(f"{ws_key} unit errors={errs!r}")
            fails = sm.get("failures")
            if not isinstance(fails, list):
                problems.append(f"{ws_key} unit failures must be a list")
            elif ws_key == "workspace_B":
                if unit.get("status") != "passed" or sm.get("failed", 0) != 0 or len(fails) != 0:
                    problems.append(f"workspace_B unit status={unit.get('status')!r} failed={sm.get('failed')}")
            else:
                if fails:
                    unexpected_wsa = [f for f in fails if f != KNOWN_PREEXISTING_WSA_FAILURE]
                    if unexpected_wsa:
                        problems.append(f"workspace_A unexpected failure(s): {unexpected_wsa}")
                    if len(fails) != 1:
                        problems.append(f"workspace_A expected 1 known failure, got {len(fails)}")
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

    wsb_raw = (ws_map.get("workspace_B") or {}).get("existing_unit_and_api") or {}
    wsb_sm = wsb_raw.get("summary") if isinstance(wsb_raw.get("summary"), dict) else wsb_raw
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


def evaluate_phase1_readiness(
    *,
    runner_results: dict[str, Any] | None,
    phase0_evidence_path: Path | None,
    phase1_evidence_path: Path | None,
    repo_root: Path | None = None,
    require_live_smoke: bool = False,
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

    # ── Category 8: Protected files, binding & wheel provenance ──
    preflight = rr.get("preflight") if isinstance(rr.get("preflight"), dict) else {}
    tv_info = preflight.get("tradingview") if isinstance(preflight.get("tradingview"), dict) else {}
    upstream = preflight.get("upstream_source") if isinstance(preflight.get("upstream_source"), dict) else {}
    if tv_info:
        _add(_check_entry(
            "preflight_tradingview_binding",
            tv_info.get("status") == "installed_ok" and tv_info.get("version") == EXPECTED_TV_RS_VERSION,
            f"status={tv_info.get('status')!r} version={tv_info.get('version')!r}",
            category="protected_files_and_provenance",
        ))
        _add(_check_entry(
            "preflight_no_polars",
            tv_info.get("polars_installed") is False,
            f"polars_installed={tv_info.get('polars_installed')!r}",
            category="protected_files_and_provenance",
        ))
    if upstream:
        _add(_check_entry(
            "preflight_upstream_pin",
            bool(upstream.get("exists") and upstream.get("matches_pin")),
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
        pf_final = ev1.get("protected_files_post_phase1b") if isinstance(ev1.get("protected_files_post_phase1b"), dict) else {}
        pf_ok = ev1.get("protected_files_all_identical") is True and len(pf_final) == 11
        if pf_ok and repo_root is not None:
            mism = []
            for rel, info in pf_final.items():
                if not isinstance(info, dict) or not _is_hex64(info.get("sha256")) or not _is_int(info.get("size_bytes")):
                    mism.append(f"malformed:{rel}")
                    continue
                fp = repo_root / rel
                if not fp.is_file():
                    mism.append(f"missing:{rel}")
                    continue
                raw_b = fp.read_bytes()
                if hashlib.sha256(raw_b).hexdigest() != info["sha256"] or len(raw_b) != info["size_bytes"]:
                    mism.append(f"changed:{rel}")
            if mism:
                pf_ok = False
                pf_detail = f"disk protected-file mismatches: {mism}"
            else:
                pf_detail = "11/11 protected files verified identical on disk"
        else:
            pf_detail = f"all_identical={ev1.get('protected_files_all_identical')!r} count={len(pf_final)}"
        _add(_check_entry("protected_files_11_integrity", pf_ok, pf_detail, category="protected_files_and_provenance"))

        # Check wheel manifest provenance when repo_root available
        if repo_root is not None:
            wp = repo_root / "docs" / "tradingview-rs" / "approved_wheels.json"
            w_obj, w_err = _load_json_dict(wp, "approved_wheels.json")
            w_ok = False
            if w_obj is not None:
                wheels_blob = json.dumps(w_obj)
                w_ok = EXPECTED_WHEEL_FILENAME in wheels_blob and EXPECTED_WHEEL_SHA256 in wheels_blob
            _add(_check_entry(
                "approved_wheel_manifest_pin", w_ok,
                w_err or f"wheel={EXPECTED_WHEEL_FILENAME} sha256={EXPECTED_WHEEL_SHA256[:12]}...",
                category="protected_files_and_provenance",
            ))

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

    def _eval_unit_suite(suite_key: str, ev_block: Any, req_id: str, cat: str, min_files: tuple[str, ...]) -> None:
        live_s = suites.get(suite_key)
        is_hist = False
        if isinstance(live_s, dict) and live_s.get("status") not in (None, "skipped"):
            sm = live_s.get("summary") if isinstance(live_s.get("summary"), dict) else {}
            st = live_s.get("status")
        elif isinstance(ev_block, dict):
            sm = ev_block.get("summary") if isinstance(ev_block.get("summary"), dict) else ev_block
            st = "passed" if (sm.get("failed", 1) == 0 and sm.get("errors", 1) == 0 and sm.get("skipped", 1) == 0 and _is_int(sm.get("passed")) and sm["passed"] > 0) else "failed"
            is_hist = True
        else:
            _add(_check_entry(req_id, False, f"Missing suite {suite_key}", category=cat))
            return
        per_file = sm.get("per_file_discovered") if isinstance(sm.get("per_file_discovered"), dict) else {}
        missing_f = sm.get("missing_files") if isinstance(sm.get("missing_files"), list) else []
        zero_f = sm.get("zero_test_files") if isinstance(sm.get("zero_test_files"), list) else []
        absent_mand = [mf for mf in min_files if not (_is_int(per_file.get(mf)) and per_file[mf] > 0)]
        ok = (
            st == "passed"
            and not missing_f
            and not zero_f
            and not absent_mand
            and _is_int(sm.get("discovered")) and sm["discovered"] > 0
            and _is_int(sm.get("passed")) and sm["passed"] == sm["discovered"]
            and sm.get("failed", 0) == 0
            and sm.get("errors", 0) == 0
            and sm.get("skipped", 0) == 0
        )
        _add(_check_entry(
            req_id, ok,
            f"status={st!r} pass={sm.get('passed')}/{sm.get('discovered')} skip={sm.get('skipped')} "
            f"missing={missing_f} zero={zero_f} absent_mand={absent_mand}",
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
    )
    _eval_unit_suite(
        "phase1_offline_contracts",
        p1_off_ev.get("phase1_offline_contracts"),
        "phase1_offline_suite",
        "phase1_offline_contracts",
        ("test_tv_provider_and_cache.py", "test_phase1_hardening.py"),
    )

    # ── Category 5: Live Integration Smoke ──
    live_entry = suites.get("live_tv_integration")
    p1_live_ev = (ev1 or {}).get("phase_1b_live_integration") if isinstance(ev1, dict) else {}
    p1_live_ev = p1_live_ev if isinstance(p1_live_ev, dict) else {}
    if require_live_smoke or (isinstance(live_entry, dict) and live_entry.get("status") not in (None, "skipped")):
        lsm = (live_entry or {}).get("summary") if isinstance(live_entry, dict) and isinstance(live_entry.get("summary"), dict) else {}
        ok_ls = (
            isinstance(live_entry, dict)
            and live_entry.get("status") == "passed"
            and not (lsm.get("missing_files") or [])
            and not (lsm.get("zero_test_files") or [])
            and _is_int(lsm.get("discovered")) and lsm["discovered"] >= 6
            and _is_int(lsm.get("passed")) and lsm["passed"] == lsm["discovered"]
            and lsm.get("skipped", 0) == 0 and lsm.get("failed", 0) == 0 and lsm.get("errors", 0) == 0
        )
        _add(_check_entry(
            "live_integration_smoke", ok_ls,
            f"status={None if not isinstance(live_entry, dict) else live_entry.get('status')!r} pass={lsm.get('passed')}/{lsm.get('discovered')}",
            category="live_integration_smoke",
            provenance_stage="newly_obtained_final_pass" if ok_ls else None,
        ))
    else:
        ut_live = p1_live_ev.get("unittest_live_tv_integration") if isinstance(p1_live_ev.get("unittest_live_tv_integration"), dict) else {}
        ok_lh = ut_live.get("status") == "passed" and _is_int(ut_live.get("tests_run")) and ut_live["tests_run"] >= 6
        _add(_check_entry(
            "live_integration_smoke", ok_lh,
            f"revalidated live manifest: status={ut_live.get('status')!r} tests_run={ut_live.get('tests_run')}",
            category="live_integration_smoke",
            provenance_stage="historical_evidence_revalidated" if ok_lh else None,
            historical_revalidated=ok_lh,
        ))

    # ── Category 7: Phase 1 Live Assets, FX Boundaries, Replay Rejection, SEC & Baseline A ──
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

        ba = p1_off_ev.get("baseline_a_dual_venv") if isinstance(p1_off_ev.get("baseline_a_dual_venv"), dict) else {}
        ob = ba.get("original_venv") if isinstance(ba.get("original_venv"), dict) else {}
        mb = ba.get("migration_venv") if isinstance(ba.get("migration_venv"), dict) else {}
        auc_ok = True
        recorded_auc = ba.get("roc_auc_values")
        if isinstance(recorded_auc, dict):
            for k, exp_v in EXPECTED_BASELINE_A_AUC.items():
                got = recorded_auc.get(k)
                if not (isinstance(got, (int, float)) and not isinstance(got, bool) and abs(got - exp_v) <= 1e-12):
                    auc_ok = False
        _add(_check_entry(
            "baseline_a_dual_venv_313",
            ob.get("passed") is True and mb.get("passed") is True
            and _is_int(ob.get("checks")) and ob["checks"] >= 313
            and _is_int(mb.get("checks")) and mb["checks"] >= 313
            and auc_ok,
            f"orig={ob.get('passed')}({ob.get('checks')}) mig={mb.get('passed')}({mb.get('checks')}) auc_ok={auc_ok}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="newly_obtained_final_pass",
        ))

        struct = p1_live_ev.get("structured_spy_and_representative_assets") if isinstance(p1_live_ev.get("structured_spy_and_representative_assets"), dict) else {}
        spy = struct.get("spy_5y") if isinstance(struct.get("spy_5y"), dict) else {}
        spy_ok = (
            spy.get("canonical_symbol") == "AMEX:SPY"
            and _is_int(spy.get("rows")) and spy["rows"] > 1000
            and spy.get("requests_after_cold_miss") == 1
            and spy.get("requests_after_subwindow_hit") == 1
            and spy.get("replay_exact_match") is True
            and spy.get("disk_sha256_matches") is True
            and spy.get("coverage_decision_cold") == "PROCEED"
            and spy.get("cross_identity_replay_rejected") is True
        )
        _add(_check_entry(
            "phase1b_live_spy_5y_and_replay_isolation", spy_ok,
            f"rows={spy.get('rows')} cold={spy.get('coverage_decision_cold')} hit_reqs={spy.get('requests_after_subwindow_hit')} "
            f"replay={spy.get('replay_exact_match')} cross_id_rejected={spy.get('cross_identity_replay_rejected')}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="newly_obtained_final_pass" if spy_ok else None,
        ))

        reps = struct.get("representative_assets") if isinstance(struct.get("representative_assets"), list) else []
        seen_reps = {
            r.get("canonical_symbol")
            for r in reps
            if isinstance(r, dict)
            and isinstance(r.get("canonical_symbol"), str)
            and r.get("matches_expected") is True
            and _is_int(r.get("rows")) and r["rows"] > 20
            and r.get("coverage_decision") == "PROCEED"
        }
        exp_reps = {"NASDAQ:AAPL", "COINBASE:BTCUSD", "BINANCE:BTCUSDT", "FX_IDC:EURUSD"}
        _add(_check_entry(
            "phase1b_live_4_representative_assets", seen_reps == exp_reps,
            f"verified_proceed={sorted(seen_reps)} expected={sorted(exp_reps)}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="newly_obtained_final_pass" if seen_reps == exp_reps else None,
        ))

        fx_b = struct.get("fx_completed_week_boundaries") if isinstance(struct.get("fx_completed_week_boundaries"), dict) else {}
        fx_ok = fx_b.get("status") == "passed" and fx_b.get("winter_passed") is True and fx_b.get("summer_passed") is True
        _add(_check_entry(
            "phase1b_live_fx_completed_weeks", fx_ok,
            f"status={fx_b.get('status')!r} winter={fx_b.get('winter_passed')} summer={fx_b.get('summer_passed')}",
            category="phase1_live_and_baseline_verification",
            provenance_stage="newly_obtained_final_pass" if fx_ok else None,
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
