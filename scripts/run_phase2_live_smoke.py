#!/usr/bin/env python3
"""Committed, explicitly opted-in bounded live TradingView engine smoke & exact replay verifier.

Requires BOTH ``--include-live`` AND ``LIVE_TV_TESTS=1`` (exits 2 otherwise).
Runs strictly against disposable temp SQLite DBs and disposable temp MarketDataCaches;
NEVER touches production data/runs.db*, backups, or CSV datasets.
"""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
BACKEND_DIR = REPO_ROOT / "web" / "backend"


def main() -> int:
    ap = argparse.ArgumentParser(description="Bounded live TradingView engine smoke + exact offline replay.")
    ap.add_argument("--include-live", action="store_true", help="Explicit opt-in flag required for live network calls.")
    ap.add_argument("--json-out", type=Path, default=None, help="Optional JSON output path.")
    args = ap.parse_args()

    if not args.include_live or os.environ.get("LIVE_TV_TESTS") != "1":
        sys.stderr.write(
            "REFUSED: bounded live smoke requires BOTH --include-live AND LIVE_TV_TESTS=1.\n"
        )
        return 2

    for p in (str(REPO_ROOT), str(BACKTEST_DIR), str(BACKEND_DIR)):
        if p not in sys.path:
            sys.path.insert(0, p)

    import engine
    from history import RunHistoryStore
    from tv_cache import MarketDataCache
    from tv_provider import TradingViewProvider
    from tv_symbols import SymbolResolver

    cand_sha = subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True).strip()
    tv_version = importlib.metadata.version("tradingview-rs")
    if tv_version != "0.4.7":
        raise RuntimeError(f"Expected tradingview-rs==0.4.7, got {tv_version!r}")

    out: dict[str, Any] = {
        "command": " ".join(sys.argv),
        "commit": cand_sha,
        "tradingview_rs_version": tv_version,
        "passed": False,
        "assertions_passed": False,
        "process_completed": False,
        "cleanup_ok": False,
        "cleanup_error": None,
        "exit_code": 1,
    }
    store = None
    try:
        with tempfile.TemporaryDirectory(prefix="qb_p2_live_smoke_") as td:
            cache_root = Path(td) / "tv_cache"
            db_path = Path(td) / "runs.db"

            resolver = SymbolResolver()
            hits = resolver.search("SPY", limit=5)
            resolved_spy = resolver.resolve("SPY")

            prov = TradingViewProvider()
            cache = MarketDataCache(cache_root=cache_root, provider=prov)
            store = RunHistoryStore(db_path)

            bt = engine.run_backtest(
                {
                    "dataset_id": "SPY",
                    "start_date": "2024-01-02",
                    "end_date": "2025-06-30",
                    "strategy": "MACrossover",
                    "params": {"short_window": 20, "long_window": 50},
                },
                cache=cache,
            )
            bt_d = bt.to_dict()
            bprov = bt_d["metadata"]["data_provenance"]
            live_tr = float(bt_d["metrics"]["total_return"])

            store.save_run(
                "live-smoke-1",
                {
                    "dataset_id": "SPY",
                    "start_date": "2024-01-02",
                    "end_date": "2025-06-30",
                    "strategy": "MACrossover",
                    "params": {"short_window": 20, "long_window": 50},
                },
                bt_d,
                cache=cache,
            )
            refs = store.list_snapshot_refs("live-smoke-1")
            saved_run = store.get_run("live-smoke-1")

            # Count any accidental provider call during offline manifest_replay!
            replay_calls = {"n": 0}
            orig_get_hist = prov.get_historical

            def _counting_get_hist(*a: Any, **kw: Any) -> Any:
                replay_calls["n"] += 1
                return orig_get_hist(*a, **kw)

            prov.get_historical = _counting_get_hist  # type: ignore[method-assign]
            try:
                rep = engine.run_backtest(
                    {
                        "dataset_id": bprov["canonical_symbol"],
                        "start_date": "2024-01-02",
                        "end_date": "2025-06-30",
                        "strategy": "MACrossover",
                        "params": {"short_window": 20, "long_window": 50},
                        "cache_only": True,
                        "snapshot_sha256": bprov["snapshot_sha256"],
                        "replay_manifest_id": bprov["replay_manifest_id"],
                    },
                    cache=cache,
                )
            finally:
                prov.get_historical = orig_get_hist  # type: ignore[method-assign]

            rep_d = rep.to_dict()
            rprov = rep_d["metadata"]["data_provenance"]
            replay_tr = float(rep_d["metrics"]["total_return"])
            tr_diff = abs(live_tr - replay_tr) if (math.isfinite(live_tr) and math.isfinite(replay_tr)) else float("inf")

            ref_match = (
                len(refs) == 1
                and refs[0]["snapshot_sha256"] == bprov["snapshot_sha256"]
                and refs[0]["replay_manifest_id"] == bprov["replay_manifest_id"]
                and int(refs[0]["dataset_version"]) == int(bprov["dataset_version"])
                and saved_run is not None
                and saved_run["snapshot_sha256"] == bprov["snapshot_sha256"]
                and saved_run["replay_manifest_id"] == bprov["replay_manifest_id"]
            )
            assertions_ok = bool(
                len(hits) >= 1
                and hits[0].canonical_symbol == "AMEX:SPY"
                and resolved_spy.canonical_symbol == "AMEX:SPY"
                and bprov["provider"] == "tradingview"
                and bprov["canonical_symbol"] == "AMEX:SPY"
                and ref_match
                and rprov["served_from"] == "manifest_replay"
                and rprov["snapshot_sha256"] == bprov["snapshot_sha256"]
                and rprov["replay_manifest_id"] == bprov["replay_manifest_id"]
                and replay_calls["n"] == 0
                and math.isfinite(live_tr)
                and math.isfinite(replay_tr)
                and tr_diff <= 1e-12
            )

            out.update(
                {
                    "search_query": "SPY",
                    "search_hits_count": len(hits),
                    "search_top_symbol": hits[0].canonical_symbol if hits else None,
                    "resolved_canonical_symbol": resolved_spy.canonical_symbol,
                    "backtest_resolved_symbol": bprov["canonical_symbol"],
                    "backtest_provider": bprov["provider"],
                    "backtest_snapshot_sha256": bprov["snapshot_sha256"],
                    "backtest_replay_manifest_id": bprov["replay_manifest_id"],
                    "backtest_dataset_version": int(bprov["dataset_version"]),
                    "backtest_total_return": live_tr,
                    "snapshot_refs_persisted": len(refs),
                    "persisted_ref_snapshot_sha256": refs[0]["snapshot_sha256"] if refs else None,
                    "persisted_ref_replay_manifest_id": refs[0]["replay_manifest_id"] if refs else None,
                    "persisted_ref_dataset_version": int(refs[0]["dataset_version"]) if refs and refs[0]["dataset_version"] is not None else None,
                    "offline_replay_served_from": rprov["served_from"],
                    "offline_replay_snapshot_sha256": rprov["snapshot_sha256"],
                    "offline_replay_replay_manifest_id": rprov["replay_manifest_id"],
                    "offline_replay_provider_calls": replay_calls["n"],
                    "offline_replay_total_return": replay_tr,
                    "replay_total_return_diff": tr_diff,
                    "offline_replay_matched": assertions_ok,
                    "assertions_passed": assertions_ok,
                }
            )
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        try:
            if store is not None:
                store.close()
            out["cleanup_ok"] = True
            out["cleanup_error"] = None
        except Exception as c_exc:
            out["cleanup_ok"] = False
            out["cleanup_error"] = f"{type(c_exc).__name__}: {c_exc}"

    out["process_completed"] = True
    out["passed"] = bool(out["assertions_passed"] and out["cleanup_ok"] and "error" not in out)
    out["exit_code"] = 0 if out["passed"] else 1

    txt = json.dumps(out, indent=2)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(txt + "\n", encoding="utf-8")
    print(txt)
    return int(out["exit_code"])


if __name__ == "__main__":
    raise SystemExit(main())
