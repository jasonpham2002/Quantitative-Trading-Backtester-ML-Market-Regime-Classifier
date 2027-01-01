#!/usr/bin/env python3
"""Reproducible isolated Playwright Chromium browser harness for Phase 2 (21 scenarios).

Covers the 7 original smoke scenarios PLUS all P2-04/P2-05/P2-05B scenarios:
  1.  health_ok
  2.  cold_cache_tv_default
  3.  warm_cache_tv_default
  4.  provider_unavailable_no_legacy_fallback
  5.  explicit_offline_cache_only_miss
  6.  symbol_search_autocomplete
  7.  backtest_and_provenance
  8.  history_replay_snapshot
  9.  history_rerun_latest
  10. missing_snapshot_error
  11. legacy_unknown_explicit_dataset_prompt
  12. legacy_unknown_load_no_silent_execution
  13. replay_pin_cleared_on_config_change
  14. explicit_legacy_spy_5y_and_csv_routing
  15. return_from_legacy_to_tradingview
  16. legacy_unknown_blocks_sweep_and_wfa_views
  17. view_navigation_preserves_unknown_block_zero_posts
  18. sweep_and_wfa_preserve_data_source_settings
  19. offline_cache_only_propagates_to_sweep_and_wfa_miss
  20. replay_pin_cache_only_not_propagated_to_sweep_or_wfa
  21. offline_cache_only_hit_sweep_wfa_and_derived_launches

Runs strictly against disposable temp SQLite DBs, disposable temp MarketDataCaches,
deterministic fake TradingView provider/resolver, and real built web/frontend/dist.
NEVER touches production data/runs.db*, data/*.csv, SPY_5_years, or real TV cache.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import urllib.request

import numpy as np
import pandas as pd
import uvicorn
from playwright.sync_api import sync_playwright

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
BACKEND_DIR = REPO_ROOT / "web" / "backend"
FRONTEND_DIST = REPO_ROOT / "web" / "frontend" / "dist"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_spy_df(cal, start: str, end: str, *, scale: float = 1.0) -> pd.DataFrame:
    sessions = cal.expected_sessions(start, end)
    n = len(sessions)
    trend = np.linspace(400.0, 490.0, n)
    wave = 10.0 * np.sin(np.linspace(0, 6 * np.pi, n))
    close = (trend + wave) * scale
    ts = [pd.Timestamp(f"{s}T21:00:00Z") for s in sessions]
    return pd.DataFrame(
        {
            "Open": close * 0.998,
            "High": close * 1.007,
            "Low": close * 0.993,
            "Close": close,
            "Volume": np.full(n, 50_000_000.0),
        },
        index=pd.DatetimeIndex(ts, tz="UTC", name="timestamp_utc"),
    )


def _launch_browser(pw):
    try:
        return pw.chromium.launch(headless=True, channel="chrome")
    except Exception:
        fallback_exec = (
            "/Users/jasonpham/Library/Caches/ms-playwright/chromium-1254/"
            "chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing"
        )
        return pw.chromium.launch(headless=True, executable_path=fallback_exec)


def _seed_legacy_unknown_row(store, *, run_id: str, label: str, config: dict, result_dict: dict) -> None:
    """Inserts a genuine pre-migration style (provider='legacy_unknown') history row.

    New executions can never be persisted this way (save_run rejects missing provenance), so the
    historical record is written directly with the 15 original columns only.
    """
    meta = result_dict["metadata"]
    eq = result_dict["equity_curve"]
    con = sqlite3.connect(str(store.db_path))
    try:
        con.execute(
            "INSERT INTO runs (run_id, created_at, label, ticker, dataset_id, strategy, strategy_label, "
            "effective_start, effective_end, simulated_days, config_json, metrics_json, metadata_json, "
            "ml_summary_json, equity_series_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                run_id,
                time.time(),
                label,
                str(meta["ticker"]),
                str(config["dataset_id"]),
                str(config["strategy"]),
                str(meta["strategy_label"]),
                str(meta["effective_start_date"]),
                str(meta["effective_end_date"]),
                int(meta["simulated_days"]),
                json.dumps(config),
                json.dumps(result_dict["metrics"]),
                json.dumps(meta),
                None,
                json.dumps(eq),
            ),
        )
        con.commit()
    finally:
        con.close()


def _make_env(td: Path, cal, *, fail_provider: bool = False, prewarm: bool = False, seed_legacy: bool = False):
    from tv_cache import MarketDataCache
    from tv_provider import HistoricalFetchResult, ProviderConnectionError
    from tv_symbols import InstrumentIdentity
    import app as web_app

    db_path = td / "runs.db"
    cache_root = td / "tv_cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    spy_ident = InstrumentIdentity(
        canonical_symbol="AMEX:SPY",
        provider_symbol="SPY",
        provider_exchange="AMEX",
        display_exchange="NYSE Arca",
        asset_class="etf",
        instrument_type="fund",
        quote_currency="USD",
        calendar_id="XNYS",
    )
    aapl_ident = InstrumentIdentity(
        canonical_symbol="NASDAQ:AAPL",
        provider_symbol="AAPL",
        provider_exchange="NASDAQ",
        display_exchange="NASDAQ",
        asset_class="equity",
        instrument_type="stock",
        quote_currency="USD",
        calendar_id="XNYS",
    )

    class _FakeResolver:
        def resolve(self, raw: str, **kwargs: Any) -> InstrumentIdentity:
            return aapl_ident if "AAPL" in str(raw).upper() else spy_ident

        def resolve_offline(self, raw: str, **kwargs: Any) -> InstrumentIdentity:
            return self.resolve(raw)

        def search(self, query: str, limit: int = 15, **kwargs: Any) -> list[InstrumentIdentity]:
            q = str(query).strip().upper()
            items = [spy_ident, aapl_ident]
            hits = [x for x in items if q in x.canonical_symbol or q in x.provider_symbol]
            return (hits or items)[:limit]

    state: dict[str, Any] = {"scale": 1.0, "fetch_count": 0, "fail": fail_provider}
    fixed_clock = dt.datetime.fromisoformat("2025-07-01T00:00:00+00:00")

    class _FakeProvider:
        def __init__(self, resolver):
            self.resolver = resolver

        def _resolve_effective_adjustment(self, ident, req_adj: str):
            if getattr(ident, "asset_class", None) == "crypto" and req_adj != "none":
                return "none", "crypto_unadjusted_only"
            return req_adj, None

        def get_historical(
            self,
            symbol_or_ident: Any,
            *,
            interval: str = "1D",
            start_date: str | None = None,
            end_date: str | None = None,
            adjustment: str = "dividends",
            session_type: str = "regular",
            drop_incomplete_last_bar: bool = True,
            **kwargs: Any,
        ) -> HistoricalFetchResult:
            state["fetch_count"] += 1
            if state["fail"]:
                raise ProviderConnectionError("Simulated TradingView upstream outage")
            ident = self.resolver.resolve(
                symbol_or_ident.canonical_symbol if hasattr(symbol_or_ident, "canonical_symbol") else str(symbol_or_ident)
            )
            s = start_date or "2024-01-02"
            e = end_date or "2025-06-30"
            df = _make_spy_df(cal, s, e, scale=state["scale"])
            eff_adj, adj_reason = self._resolve_effective_adjustment(ident, adjustment)
            return HistoricalFetchResult(
                df=df,
                identity=ident,
                interval=interval,
                requested_adjustment=adjustment,
                effective_adjustment=eff_adj,
                adjustment_fallback_reason=adj_reason,
                requested_session_type=session_type,
                effective_session_type=session_type,
                data_server="prodata",
                pagination_stop="reached_from",
                pages_fetched=1,
                dropped_rows_upstream=0,
                dropped_rows_local=0,
                duplicates_removed=0,
                is_complete_upstream=True,
                last_bar_complete_upstream=True,
                feed_delay_sec=None,
                fetched_at_utc="2025-07-01T00:00:00+00:00",
                retry_attempts=0,
                raw_symbol_info={"id": ident.canonical_symbol, "exchange": ident.provider_exchange},
            )

    resolver = _FakeResolver()
    provider = _FakeProvider(resolver)
    cache = MarketDataCache(cache_root=cache_root, provider=provider, clock_fn=lambda: fixed_clock)
    if prewarm:
        cache.get_ohlcv("AMEX:SPY", interval="1D", start_date="2024-01-02", end_date="2025-06-30")
        state["fetch_count"] = 0

    fastapi_app = web_app.create_app(
        db_path=db_path,
        cache_root=cache_root,
        cache=cache,
        resolver=resolver,
        frontend_dist=FRONTEND_DIST,
    )

    legacy_run_id = "legacy-seed-001"
    if seed_legacy:
        store = fastapi_app.state.history_store
        _seed_legacy_unknown_row(
            store,
            run_id=legacy_run_id,
            label="Seeded Legacy Unknown Run",
            config={
                "dataset_id": "SPY",
                "strategy": "MACrossover",
                "starting_capital": 100000.0,
                "commission_pct": 0.0,
                "slippage_bps": 0.0,
                "params": {"short_window": 20, "long_window": 50},
            },
            result_dict={
                "metrics": {
                    "total_return": 0.1234,
                    "sharpe_ratio": 0.95,
                    "max_drawdown": -0.10,
                    "win_rate": 0.55,
                    "profit_factor": 1.4,
                    "total_trades": 5,
                    "buy_hold": 0.15,
                    "final_equity": 112340.0,
                },
                "equity_curve": [
                    {"date": "2024-01-02", "equity": 100000.0, "benchmark_equity": 100000.0, "drawdown": 0.0},
                    {"date": "2024-06-28", "equity": 112340.0, "benchmark_equity": 115000.0, "drawdown": -0.02},
                ],
                "trades": [],
                "metadata": {
                    "ticker": "SPY",
                    "strategy_label": "MA Crossover",
                    "effective_start_date": "2024-01-02",
                    "effective_end_date": "2024-06-28",
                    "simulated_days": 2,
                },
            },
        )
        con = sqlite3.connect(str(db_path))
        con.execute(
            "UPDATE runs SET provider = 'legacy_unknown', canonical_symbol = NULL, snapshot_sha256 = NULL, replay_manifest_id = NULL WHERE run_id = ?",
            (legacy_run_id,),
        )
        con.commit()
        con.close()

    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(fastapi_app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{port}"
    for _ in range(50):
        try:
            with urllib.request.urlopen(f"{base_url}/api/health", timeout=1) as resp:
                if resp.status == 200:
                    break
        except Exception:
            time.sleep(0.1)

    return server, thread, fastapi_app, base_url, state, legacy_run_id


def _stop_env(server, thread, fastapi_app) -> None:
    try:
        server.should_exit = True
        thread.join(timeout=5)
    finally:
        jm = fastapi_app.state.job_manager
        if jm is not None:
            jm.shutdown(wait=True)
        st = fastapi_app.state.history_store
        if st is not None:
            st.close()


def _wait_new_terminal_job(page, base_url: str, seen_ids: set[str], max_loops: int = 80) -> dict[str, Any]:
    for _ in range(max_loops):
        jobs = page.request.get(f"{base_url}/api/jobs").json()["jobs"]
        new_jobs = [j for j in jobs if j["job_id"] not in seen_ids]
        if new_jobs and new_jobs[0]["status"] in ("completed", "failed", "cancelled"):
            return new_jobs[0]
        page.wait_for_timeout(150)
    raise AssertionError("Timed out waiting for new terminal job")


def main() -> int:
    ap = argparse.ArgumentParser(description="Run isolated Phase 2 15-scenario Playwright browser verification.")
    ap.add_argument("--json-out", type=Path, default=None)
    args = ap.parse_args()

    for p in (str(REPO_ROOT), str(BACKTEST_DIR), str(BACKEND_DIR)):
        if p not in sys.path:
            sys.path.insert(0, p)

    from market_calendar import get_market_calendar
    cal = get_market_calendar("XNYS")

    cand_sha = subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True).strip()
    scenarios: dict[str, Any] = {}
    page_errors: list[str] = []
    console_errors: list[str] = []

    with tempfile.TemporaryDirectory(prefix="qb_p2_br_main_") as td_main, \
         tempfile.TemporaryDirectory(prefix="qb_p2_br_warm_") as td_warm, \
         tempfile.TemporaryDirectory(prefix="qb_p2_br_down_") as td_down:

        with sync_playwright() as pw:
            browser = _launch_browser(pw)
            try:
                # ── Env 1: Cold TV cache + legacy files present + seeded legacy_unknown row ──
                s1, t1, app1, url1, st1, leg_id = _make_env(Path(td_main), cal, fail_provider=False, prewarm=False, seed_legacy=True)
                try:
                    ctx = browser.new_context(viewport={"width": 1440, "height": 900})
                    ctx.route(lambda url: not url.startswith(("http://127.0.0.1:", "http://localhost:")),
                               lambda route: route.fulfill(status=200, body=""))
                    page = ctx.new_page()
                    page.on("pageerror", lambda err: page_errors.append(str(err)))
                    page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
                    posted_exec: list[dict[str, Any]] = []
                    def _record_post(req):
                        if req.method == "POST" and any(p in req.url for p in ("/api/runs", "/api/sweeps", "/api/wfa", "/api/backtest")):
                            posted_exec.append({"url": req.url, "body": req.post_data})
                    page.on("request", _record_post)

                    page.goto(url1, wait_until="networkidle")

                    # 1. health_ok
                    hj = page.request.get(f"{url1}/api/health").json()
                    assert hj["provider"] == "tradingview-rs" and hj["tradingview_rs_version"] == "0.4.7"
                    scenarios["health_ok"] = {"passed": True, "provider": hj["provider"], "version": hj["tradingview_rs_version"]}

                    # 2. cold_cache_tv_default (MUST auto-select AMEX:SPY, NEVER LEGACY:SPY_5Y!)
                    for _ in range(60):
                        jobs0 = page.request.get(f"{url1}/api/jobs").json()["jobs"]
                        if jobs0 and jobs0[0]["status"] in ("completed", "failed"):
                            break
                        page.wait_for_timeout(150)
                    sel_val = page.locator("#dataset-select").input_value()
                    init_job_detail = page.request.get(f"{url1}/api/jobs/{jobs0[0]['job_id']}").json()
                    init_prov = (init_job_detail.get("result") or {}).get("metadata", {}).get("data_provenance", {})
                    assert sel_val == "AMEX:SPY", f"Cold cache defaulted to {sel_val}, expected AMEX:SPY"
                    assert init_prov.get("provider") == "tradingview", f"Cold init provider was {init_prov}"
                    assert init_prov.get("canonical_symbol") == "AMEX:SPY"
                    scenarios["cold_cache_tv_default"] = {
                        "passed": True,
                        "selected_dataset_id": sel_val,
                        "provider": init_prov.get("provider"),
                        "canonical_symbol": init_prov.get("canonical_symbol"),
                    }

                    # 5. explicit_offline_cache_only_miss (different uncached symbol NASDAQ:AAPL)
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.locator("#dataset-select").select_option("NASDAQ:AAPL")
                    page.locator("#cache-only-toggle").check()
                    fetch_pre_bt_miss = st1["fetch_count"]
                    page.get_by_role("button", name="Run backtest").click()
                    off_job = _wait_new_terminal_job(page, url1, seen)
                    assert off_job["status"] == "failed", f"Expected cache-only miss failure, got {off_job}"
                    assert "cache" in (off_job.get("error") or "").lower()
                    assert st1["fetch_count"] - fetch_pre_bt_miss == 0, "Offline backtest miss triggered provider fetch!"
                    scenarios["explicit_offline_cache_only_miss"] = {"passed": True, "status": off_job["status"], "error": off_job["error"]}

                    # 19. offline_cache_only_propagates_to_sweep_and_wfa_miss (P2-05B)
                    fetch_pre_off_sw = st1["fetch_count"]
                    posts_pre_off_sw = len(posted_exec)
                    page.get_by_role("button", name="Parameter sweep").click()
                    assert page.locator("#sweep-cache-only").is_checked(), "Sweep offline toggle must inherit explicit cache_only!"
                    page.locator("#x-steps").fill("2")
                    page.locator("#y-steps").fill("2")
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run parameter sweep").click()
                    off_sw_job = _wait_new_terminal_job(page, url1, seen)
                    assert off_sw_job["status"] == "failed", f"Expected offline sweep miss failure, got {off_sw_job}"
                    assert "cache" in (off_sw_job.get("error") or "").lower()
                    off_sw_post = json.loads(posted_exec[posts_pre_off_sw]["body"])
                    assert off_sw_post.get("dataset_id") == "NASDAQ:AAPL" and off_sw_post.get("cache_only") is True, off_sw_post
                    sw_miss_fetch_delta = st1["fetch_count"] - fetch_pre_off_sw
                    assert sw_miss_fetch_delta == 0, f"Offline sweep miss triggered {sw_miss_fetch_delta} provider fetches!"

                    fetch_pre_off_wfa = st1["fetch_count"]
                    posts_pre_off_wfa = len(posted_exec)
                    page.get_by_role("button", name="Walk-forward").click()
                    assert page.locator("#wfa-cache-only").is_checked(), "WFA offline toggle must inherit explicit cache_only!"
                    page.locator("#wfa-folds").fill("3")
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run walk-forward").click()
                    off_wfa_job = _wait_new_terminal_job(page, url1, seen)
                    assert off_wfa_job["status"] == "failed", f"Expected offline WFA miss failure, got {off_wfa_job}"
                    assert "cache" in (off_wfa_job.get("error") or "").lower()
                    off_wfa_post = json.loads(posted_exec[posts_pre_off_wfa]["body"])
                    assert off_wfa_post.get("dataset_id") == "NASDAQ:AAPL" and off_wfa_post.get("cache_only") is True, off_wfa_post
                    wfa_miss_fetch_delta = st1["fetch_count"] - fetch_pre_off_wfa
                    assert wfa_miss_fetch_delta == 0, f"Offline WFA miss triggered {wfa_miss_fetch_delta} provider fetches!"
                    page.get_by_role("button", name="Backtest").click()
                    page.locator("#cache-only-toggle").uncheck()
                    scenarios["offline_cache_only_propagates_to_sweep_and_wfa_miss"] = {
                        "passed": True,
                        "sweep_dataset_id": off_sw_post.get("dataset_id"),
                        "sweep_cache_only": off_sw_post.get("cache_only"),
                        "sweep_status": off_sw_job["status"],
                        "sweep_provider_fetch_delta": sw_miss_fetch_delta,
                        "wfa_dataset_id": off_wfa_post.get("dataset_id"),
                        "wfa_cache_only": off_wfa_post.get("cache_only"),
                        "wfa_status": off_wfa_job["status"],
                        "wfa_provider_fetch_delta": wfa_miss_fetch_delta,
                    }

                    # 6. symbol_search_autocomplete
                    si = page.locator("#symbol-search-input")
                    si.fill("AMEX:SPY")
                    page.locator('[role="listbox"] [role="option"]').first.wait_for(state="visible", timeout=10000)
                    opt_txt = page.locator('[role="listbox"] [role="option"]').filter(has_text="AMEX:SPY").first.inner_text()
                    page.locator('[role="listbox"] [role="option"]').filter(has_text="AMEX:SPY").first.click()
                    scenarios["symbol_search_autocomplete"] = {"passed": True, "selected": opt_txt.strip()}

                    # 7. backtest_and_provenance
                    page.locator('input[type="date"]').first.fill("2024-01-02")
                    page.locator('input[type="date"]').nth(1).fill("2025-06-30")
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run backtest").click()
                    bt_job = _wait_new_terminal_job(page, url1, seen)
                    assert bt_job["status"] == "completed", f"Backtest failed: {bt_job}"
                    tv_runs = [r for r in page.request.get(f"{url1}/api/history").json()["runs"] if r.get("provider") == "tradingview"]
                    assert len(tv_runs) >= 1
                    orig_run = tv_runs[0]
                    orig_snap = orig_run["snapshot_sha256"]
                    assert orig_snap and len(orig_snap) == 64
                    scenarios["backtest_and_provenance"] = {
                        "passed": True,
                        "run_id": orig_run["run_id"],
                        "snapshot_sha256": orig_snap,
                        "canonical_symbol": orig_run["canonical_symbol"],
                    }

                    # 8. history_replay_snapshot
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="History").click()
                    page.locator(".history-item").filter(has_text="tradingview").first.get_by_role("button", name="Replay Original Snapshot").click()
                    rep_job = _wait_new_terminal_job(page, url1, seen)
                    assert rep_job["status"] == "completed"
                    rep_det = page.request.get(f"{url1}/api/jobs/{rep_job['job_id']}").json()
                    rep_prov = rep_det["result"]["metadata"]["data_provenance"]
                    assert rep_prov["snapshot_sha256"] == orig_snap and rep_prov["served_from"] == "manifest_replay"
                    scenarios["history_replay_snapshot"] = {
                        "passed": True,
                        "served_from": rep_prov["served_from"],
                        "snapshot_sha256": rep_prov["snapshot_sha256"],
                    }

                    # 20. replay_pin_cache_only_not_propagated_to_sweep_or_wfa (distinguish temporary replay pin)
                    assert page.locator("#cache-only-toggle").is_checked(), "Replay should keep Backtest cache-only checked"
                    page.get_by_role("button", name="Parameter sweep").click()
                    sweep_checked_on_replay = page.locator("#sweep-cache-only").is_checked()
                    assert not sweep_checked_on_replay, "Temporary replay cache_only pin MUST NOT propagate to Sweep!"
                    page.get_by_role("button", name="Walk-forward").click()
                    wfa_checked_on_replay = page.locator("#wfa-cache-only").is_checked()
                    assert not wfa_checked_on_replay, "Temporary replay cache_only pin MUST NOT propagate to WFA!"
                    page.get_by_role("button", name="Backtest").click()
                    backtest_still_pinned = page.locator("#cache-only-toggle").is_checked()
                    assert backtest_still_pinned, "Returning to Backtest should preserve replay pin until changed"
                    scenarios["replay_pin_cache_only_not_propagated_to_sweep_or_wfa"] = {
                        "passed": True,
                        "sweep_cache_only_checked": sweep_checked_on_replay,
                        "wfa_cache_only_checked": wfa_checked_on_replay,
                        "backtest_replay_pin_preserved": backtest_still_pinned,
                    }

                    # 13. replay_pin_cleared_on_config_change (incompatible adjustment change clears replay pin & cache_only)
                    assert page.locator("#cache-only-toggle").is_checked()
                    page.locator("#adjustment-select").select_option("splits")
                    assert not page.locator("#cache-only-toggle").is_checked(), "Replay cache_only pin should clear on adjustment change"
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run backtest").click()
                    pin_job = _wait_new_terminal_job(page, url1, seen)
                    assert pin_job["status"] == "completed"
                    pin_det = page.request.get(f"{url1}/api/jobs/{pin_job['job_id']}").json()
                    pin_prov = pin_det["result"]["metadata"]["data_provenance"]
                    assert pin_prov["served_from"] != "manifest_replay"
                    assert pin_prov["effective_adjustment_public"] == "splits"
                    scenarios["replay_pin_cleared_on_config_change"] = {
                        "passed": True,
                        "served_from_after_change": pin_prov["served_from"],
                        "effective_adjustment": pin_prov["effective_adjustment_public"],
                    }

                    # 9. history_rerun_latest (new scale -> new snapshot SHA)
                    st1["scale"] = 1.05
                    runs_before = len(page.request.get(f"{url1}/api/history").json()["runs"])
                    page.get_by_role("button", name="History").click()
                    page.locator(".history-item").filter(has_text=orig_run["run_id"][:0] + "tradingview").first.get_by_role("button", name="Re-run on Latest Refreshed Data").click()
                    for _ in range(60):
                        hr = page.request.get(f"{url1}/api/history").json()["runs"]
                        if len(hr) > runs_before:
                            break
                        page.wait_for_timeout(150)
                    assert len(hr) > runs_before
                    new_snap = hr[0]["snapshot_sha256"]
                    assert new_snap != orig_snap
                    scenarios["history_rerun_latest"] = {"passed": True, "new_snapshot_sha256": new_snap, "differs": True}

                    # 10. missing_snapshot_error
                    bad_r = page.request.post(
                        f"{url1}/api/runs",
                        data={
                            "dataset_id": "AMEX:SPY",
                            "strategy": "MACrossover",
                            "start_date": "2024-01-02",
                            "end_date": "2025-06-30",
                            "snapshot_sha256": "0" * 64,
                            "params": {"short_window": 20, "long_window": 50},
                        },
                    )
                    bad_rid = bad_r.json()["run_id"]
                    bad_st = {}
                    for _ in range(40):
                        bad_st = page.request.get(f"{url1}/api/runs/{bad_rid}").json()
                        if bad_st["status"] in ("failed", "completed", "cancelled"):
                            break
                        page.wait_for_timeout(150)
                    assert bad_st["status"] == "failed" and "snapshot" in (bad_st.get("error") or "").lower()
                    scenarios["missing_snapshot_error"] = {"passed": True, "status": bad_st["status"], "error": bad_st["error"]}

                    # 12. legacy_unknown_load_no_silent_execution (Load -> no job, blocked, Cancel stays blocked)
                    page.get_by_role("button", name="History").click()
                    leg_card = page.locator(".history-item").filter(has_text="Seeded Legacy Unknown Run").first
                    jobs_before_load = len(page.request.get(f"{url1}/api/jobs").json()["jobs"])
                    posts_before_block = len(posted_exec)
                    leg_card.get_by_role("button", name="Load").click()
                    page.wait_for_timeout(350)
                    assert len(page.request.get(f"{url1}/api/jobs").json()["jobs"]) == jobs_before_load, "Load silently executed!"
                    assert page.get_by_role("button", name="Run backtest").is_disabled()
                    page.get_by_role("button", name="Cancel").click()
                    assert page.get_by_role("button", name="Run backtest").is_disabled(), "Cancel unblocked unknown run!"
                    scenarios["legacy_unknown_load_no_silent_execution"] = {"passed": True, "no_auto_exec": True, "cancel_stays_blocked": True}

                    # 16. legacy_unknown_blocks_sweep_and_wfa_views (P2-05A reproduced bypass closed!)
                    page.get_by_role("button", name="Parameter sweep").click()
                    assert page.get_by_role("button", name="Run parameter sweep").is_disabled(), "Sweep button MUST be disabled while unresolved!"
                    assert page.locator("#sweep-dataset").input_value() == "", "Sweep MUST show unresolved placeholder, not bare SPY!"
                    page.get_by_role("button", name="Walk-forward").click()
                    assert page.get_by_role("button", name="Run walk-forward").is_disabled(), "Walk-forward button MUST be disabled while unresolved!"
                    assert page.locator("#wfa-dataset").input_value() == "", "WFA MUST show unresolved placeholder, not bare SPY!"
                    scenarios["legacy_unknown_blocks_sweep_and_wfa_views"] = {
                        "passed": True,
                        "sweep_disabled": True,
                        "wfa_disabled": True,
                        "sweep_dataset_value": "",
                        "wfa_dataset_value": "",
                    }

                    # 17. view_navigation_preserves_unknown_block_zero_posts
                    page.get_by_role("button", name="Backtest").click()
                    assert page.get_by_role("button", name="Run backtest").is_disabled(), "Navigating back unblocked Backtest!"
                    page.get_by_role("button", name="Parameter sweep").click()
                    assert page.get_by_role("button", name="Run parameter sweep").is_disabled(), "Navigating back unblocked Sweep!"
                    page.get_by_role("button", name="Walk-forward").click()
                    assert page.get_by_role("button", name="Run walk-forward").is_disabled(), "Navigating back unblocked WFA!"
                    page.get_by_role("button", name="Backtest").click()
                    forbidden_posts = len(posted_exec) - posts_before_block
                    assert forbidden_posts == 0, f"Forbidden execution POSTs emitted while blocked: {posted_exec[posts_before_block:]}"
                    scenarios["view_navigation_preserves_unknown_block_zero_posts"] = {
                        "passed": True,
                        "forbidden_post_count": forbidden_posts,
                        "block_persisted_across_views": True,
                    }

                    # Now explicitly select LEGACY:SPY_5Y via dropdown and confirm execution works
                    page.locator("#dataset-select").select_option("LEGACY:SPY_5Y")
                    assert not page.get_by_role("button", name="Run backtest").is_disabled()

                    # 14. explicit_legacy_spy_5y_and_csv_routing
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run backtest").click()
                    l1_job = _wait_new_terminal_job(page, url1, seen)
                    l1_prov = page.request.get(f"{url1}/api/jobs/{l1_job['job_id']}").json()["result"]["metadata"]["data_provenance"]
                    assert l1_prov["provider"] == "legacy_csv" and l1_prov["dataset_id"] == "LEGACY:SPY_5Y"
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.locator("#dataset-select").select_option("LEGACY_CSV:SPY")
                    page.get_by_role("button", name="Run backtest").click()
                    l2_job = _wait_new_terminal_job(page, url1, seen)
                    l2_prov = page.request.get(f"{url1}/api/jobs/{l2_job['job_id']}").json()["result"]["metadata"]["data_provenance"]
                    assert l2_prov["provider"] == "legacy_csv_local" and l2_prov["dataset_id"] == "LEGACY_CSV:SPY"
                    scenarios["explicit_legacy_spy_5y_and_csv_routing"] = {
                        "passed": True,
                        "spy_5y_provider": l1_prov["provider"],
                        "csv_spy_provider": l2_prov["provider"],
                    }

                    # 15. return_from_legacy_to_tradingview
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.locator("#dataset-select").select_option("AMEX:SPY")
                    page.get_by_role("button", name="Run backtest").click()
                    ret_job = _wait_new_terminal_job(page, url1, seen)
                    ret_prov = page.request.get(f"{url1}/api/jobs/{ret_job['job_id']}").json()["result"]["metadata"]["data_provenance"]
                    assert ret_prov["provider"] == "tradingview" and ret_prov["canonical_symbol"] == "AMEX:SPY"
                    scenarios["return_from_legacy_to_tradingview"] = {"passed": True, "provider": ret_prov["provider"]}

                    # 18. sweep_and_wfa_preserve_data_source_settings (non-default adjustment='splits' & session='extended')
                    page.locator("#adjustment-select").select_option("splits")
                    page.locator("#session-select").select_option("extended")
                    posts_pre_sw = len(posted_exec)
                    page.get_by_role("button", name="Parameter sweep").click()
                    page.locator("#x-steps").fill("2")
                    page.locator("#y-steps").fill("2")
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run parameter sweep").click()
                    sw_job = _wait_new_terminal_job(page, url1, seen)
                    assert sw_job["status"] == "completed", f"Sweep failed: {sw_job}"
                    sw_post = json.loads(posted_exec[posts_pre_sw]["body"])
                    assert sw_post["adjustment"] == "splits" and sw_post["session_type"] == "extended", sw_post
                    # Click a sweep cell -> verify launched backtest preserves splits + extended!
                    posts_pre_cell = len(posted_exec)
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.locator(".sweep-cell:not(:disabled)").first.click()
                    cell_job = _wait_new_terminal_job(page, url1, seen)
                    assert cell_job["status"] == "completed", f"Sweep cell launch failed: {cell_job}"
                    cell_post = json.loads(posted_exec[posts_pre_cell]["body"])
                    assert cell_post["adjustment"] == "splits" and cell_post["session_type"] == "extended", cell_post
                    assert not cell_post.get("snapshot_sha256") and not cell_post.get("replay_manifest_id")
                    # Run WFA with non-default splits + extended and verify fold launch preserves both!
                    posts_pre_wfa = len(posted_exec)
                    page.get_by_role("button", name="Walk-forward").click()
                    page.locator("#wfa-folds").fill("3")
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run walk-forward").click()
                    wfa_job = _wait_new_terminal_job(page, url1, seen)
                    assert wfa_job["status"] == "completed", f"WFA failed: {wfa_job}"
                    wfa_post = json.loads(posted_exec[posts_pre_wfa]["body"])
                    assert wfa_post["adjustment"] == "splits" and wfa_post["session_type"] == "extended", wfa_post
                    posts_pre_fold = len(posted_exec)
                    seen = {j["job_id"] for j in page.request.get(f"{url1}/api/jobs").json()["jobs"]}
                    page.locator("tr.sweep-row-click").first.click()
                    fold_job = _wait_new_terminal_job(page, url1, seen)
                    assert fold_job["status"] == "completed", f"WFA fold launch failed: {fold_job}"
                    fold_post = json.loads(posted_exec[posts_pre_fold]["body"])
                    assert fold_post["adjustment"] == "splits" and fold_post["session_type"] == "extended", fold_post
                    assert not fold_post.get("snapshot_sha256") and not fold_post.get("replay_manifest_id")
                    scenarios["sweep_and_wfa_preserve_data_source_settings"] = {
                        "passed": True,
                        "sweep_adjustment": sw_post["adjustment"],
                        "sweep_session_type": sw_post["session_type"],
                        "cell_adjustment": cell_post["adjustment"],
                        "cell_session_type": cell_post["session_type"],
                        "wfa_adjustment": wfa_post["adjustment"],
                        "wfa_session_type": wfa_post["session_type"],
                        "fold_adjustment": fold_post["adjustment"],
                        "fold_session_type": fold_post["session_type"],
                        "replay_pin_cleared": True,
                    }

                    # 11. legacy_unknown_explicit_dataset_prompt (via Re-run on Latest Refreshed Data)
                    runs_pre_leg = len(page.request.get(f"{url1}/api/history").json()["runs"])
                    page.get_by_role("button", name="History").click()
                    leg_card2 = page.locator(".history-item").filter(has_text="Seeded Legacy Unknown Run").first
                    leg_card2.get_by_role("button", name="Re-run on Latest Refreshed Data").click()
                    leg_card2.locator("text=Unknown provenance").wait_for(state="visible", timeout=5000)
                    leg_card2.locator('select[aria-label="Select explicit dataset for legacy run"]').select_option("AMEX:SPY")
                    leg_card2.get_by_role("button", name="Confirm Re-run").click()
                    for _ in range(60):
                        hr2 = page.request.get(f"{url1}/api/history").json()["runs"]
                        if len(hr2) > runs_pre_leg:
                            break
                        page.wait_for_timeout(150)
                    assert len(hr2) > runs_pre_leg
                    scenarios["legacy_unknown_explicit_dataset_prompt"] = {"passed": True, "runs_after": len(hr2)}
                    ctx.close()
                finally:
                    _stop_env(s1, t1, app1)

                # ── Env 2: Warm TV SPY cache default ──
                s2, t2, app2, url2, st2, _ = _make_env(Path(td_warm), cal, fail_provider=False, prewarm=True, seed_legacy=False)
                try:
                    ctx2 = browser.new_context(viewport={"width": 1440, "height": 900})
                    ctx2.route(lambda url: not url.startswith(("http://127.0.0.1:", "http://localhost:")),
                               lambda route: route.fulfill(status=200, body=""))
                    page2 = ctx2.new_page()
                    page2.on("pageerror", lambda err: page_errors.append(str(err)))
                    posted_warm: list[dict[str, Any]] = []
                    def _record_warm_post(req):
                        if req.method == "POST" and any(p in req.url for p in ("/api/runs", "/api/sweeps", "/api/wfa", "/api/backtest")):
                            posted_warm.append({"url": req.url, "body": req.post_data})
                    page2.on("request", _record_warm_post)
                    page2.goto(url2, wait_until="networkidle")
                    for _ in range(60):
                        jw = page2.request.get(f"{url2}/api/jobs").json()["jobs"]
                        if jw and jw[0]["status"] in ("completed", "failed"):
                            break
                        page2.wait_for_timeout(150)
                    assert page2.locator("#dataset-select").input_value() == "AMEX:SPY"
                    wd = page2.request.get(f"{url2}/api/jobs/{jw[0]['job_id']}").json()
                    wprov = wd["result"]["metadata"]["data_provenance"]
                    assert wprov["provider"] == "tradingview" and wprov["served_from"] == "cache" and st2["fetch_count"] == 0
                    scenarios["warm_cache_tv_default"] = {"passed": True, "served_from": wprov["served_from"], "provider_fetches": st2["fetch_count"]}

                    # 21. offline_cache_only_hit_sweep_wfa_and_derived_launches (P2-05B)
                    page2.locator("#cache-only-toggle").check()
                    fetch_pre_hit = st2["fetch_count"]
                    posts_pre_hsw = len(posted_warm)
                    page2.get_by_role("button", name="Parameter sweep").click()
                    assert page2.locator("#sweep-cache-only").is_checked(), "Sweep must inherit explicit offline cache_only on hit!"
                    page2.locator("#x-steps").fill("2")
                    page2.locator("#y-steps").fill("2")
                    seen2 = {j["job_id"] for j in page2.request.get(f"{url2}/api/jobs").json()["jobs"]}
                    page2.get_by_role("button", name="Run parameter sweep").click()
                    hsw_job = _wait_new_terminal_job(page2, url2, seen2)
                    assert hsw_job["status"] == "completed", f"Offline sweep hit failed: {hsw_job}"
                    hsw_post = json.loads(posted_warm[posts_pre_hsw]["body"])
                    assert hsw_post.get("cache_only") is True and hsw_post.get("dataset_id") == "AMEX:SPY", hsw_post
                    assert st2["fetch_count"] - fetch_pre_hit == 0

                    posts_pre_hcell = len(posted_warm)
                    seen2 = {j["job_id"] for j in page2.request.get(f"{url2}/api/jobs").json()["jobs"]}
                    page2.locator(".sweep-cell:not(:disabled)").first.click()
                    hcell_job = _wait_new_terminal_job(page2, url2, seen2)
                    assert hcell_job["status"] == "completed", f"Offline sweep cell launch failed: {hcell_job}"
                    hcell_post = json.loads(posted_warm[posts_pre_hcell]["body"])
                    assert hcell_post.get("cache_only") is True and not hcell_post.get("force_refresh"), hcell_post
                    assert not hcell_post.get("snapshot_sha256") and not hcell_post.get("replay_manifest_id")
                    assert page2.locator("#cache-only-toggle").is_checked()
                    hcell_prov = page2.request.get(f"{url2}/api/jobs/{hcell_job['job_id']}").json()["result"]["metadata"]["data_provenance"]
                    assert hcell_prov.get("served_from") == "cache", hcell_prov

                    posts_pre_hwfa = len(posted_warm)
                    page2.get_by_role("button", name="Walk-forward").click()
                    assert page2.locator("#wfa-cache-only").is_checked(), "WFA must inherit explicit offline cache_only on hit!"
                    page2.locator("#wfa-folds").fill("3")
                    seen2 = {j["job_id"] for j in page2.request.get(f"{url2}/api/jobs").json()["jobs"]}
                    page2.get_by_role("button", name="Run walk-forward").click()
                    hwfa_job = _wait_new_terminal_job(page2, url2, seen2)
                    assert hwfa_job["status"] == "completed", f"Offline WFA hit failed: {hwfa_job}"
                    hwfa_post = json.loads(posted_warm[posts_pre_hwfa]["body"])
                    assert hwfa_post.get("cache_only") is True and hwfa_post.get("dataset_id") == "AMEX:SPY", hwfa_post

                    posts_pre_hfold = len(posted_warm)
                    seen2 = {j["job_id"] for j in page2.request.get(f"{url2}/api/jobs").json()["jobs"]}
                    page2.locator("tr.sweep-row-click").first.click()
                    hfold_job = _wait_new_terminal_job(page2, url2, seen2)
                    assert hfold_job["status"] == "completed", f"Offline WFA fold launch failed: {hfold_job}"
                    hfold_post = json.loads(posted_warm[posts_pre_hfold]["body"])
                    assert hfold_post.get("cache_only") is True and not hfold_post.get("force_refresh"), hfold_post
                    assert not hfold_post.get("snapshot_sha256") and not hfold_post.get("replay_manifest_id")
                    assert page2.locator("#cache-only-toggle").is_checked()
                    hfold_prov = page2.request.get(f"{url2}/api/jobs/{hfold_job['job_id']}").json()["result"]["metadata"]["data_provenance"]
                    assert hfold_prov.get("served_from") == "cache", hfold_prov

                    hit_fetch_delta = st2["fetch_count"] - fetch_pre_hit
                    assert hit_fetch_delta == 0, f"Offline hit flow triggered {hit_fetch_delta} provider fetches!"
                    scenarios["offline_cache_only_hit_sweep_wfa_and_derived_launches"] = {
                        "passed": True,
                        "sweep_cache_only": hsw_post.get("cache_only"),
                        "cell_cache_only": hcell_post.get("cache_only"),
                        "cell_served_from": hcell_prov.get("served_from"),
                        "wfa_cache_only": hwfa_post.get("cache_only"),
                        "fold_cache_only": hfold_post.get("cache_only"),
                        "fold_served_from": hfold_prov.get("served_from"),
                        "provider_fetch_delta": hit_fetch_delta,
                    }
                    ctx2.close()
                finally:
                    _stop_env(s2, t2, app2)

                # ── Env 3: Provider unavailable on cold cache (NO silent legacy fallback!) ──
                s3, t3, app3, url3, _, _ = _make_env(Path(td_down), cal, fail_provider=True, prewarm=False, seed_legacy=False)
                try:
                    ctx3 = browser.new_context(viewport={"width": 1440, "height": 900})
                    ctx3.route(lambda url: not url.startswith(("http://127.0.0.1:", "http://localhost:")),
                               lambda route: route.fulfill(status=200, body=""))
                    page3 = ctx3.new_page()
                    page3.on("pageerror", lambda err: page_errors.append(str(err)))
                    page3.goto(url3, wait_until="networkidle")
                    for _ in range(60):
                        jd = page3.request.get(f"{url3}/api/jobs").json()["jobs"]
                        if jd and jd[0]["status"] in ("completed", "failed"):
                            break
                        page3.wait_for_timeout(150)
                    assert jd[0]["status"] == "failed"
                    assert page3.locator("#dataset-select").input_value() == "AMEX:SPY"
                    assert len(page3.request.get(f"{url3}/api/history").json()["runs"]) == 0
                    scenarios["provider_unavailable_no_legacy_fallback"] = {
                        "passed": True,
                        "status": jd[0]["status"],
                        "selected_dataset_id": page3.locator("#dataset-select").input_value(),
                        "error": jd[0]["error"],
                    }
                    ctx3.close()
                finally:
                    _stop_env(s3, t3, app3)
            finally:
                browser.close()

    scenarios_passed = sorted(k for k, v in scenarios.items() if v.get("passed"))
    all_ok = len(scenarios_passed) == 21 and not page_errors and not console_errors
    out = {
        "candidate_commit": cand_sha,
        "command": " ".join(sys.argv),
        "exit_code": 0 if all_ok else 1,
        "browser": "Google Chrome (Playwright channel=chrome, headless)",
        "passed": all_ok,
        "scenarios_count": len(scenarios_passed),
        "scenarios_passed": scenarios_passed,
        "scenarios": scenarios,
        "console_errors": console_errors,
        "page_errors": page_errors,
    }
    txt = json.dumps(out, indent=2)
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(txt + "\n", encoding="utf-8")
    print(txt)
    return 0 if out["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
