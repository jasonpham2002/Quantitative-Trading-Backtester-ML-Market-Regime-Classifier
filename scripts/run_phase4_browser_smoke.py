#!/usr/bin/env python3
"""Reproducible isolated Playwright Chromium browser smoke harness for Phase 4.

Exercises:
  1. ML strategy sidebar renders Phase 4 controls: feature_set (4/14/18/24),
     split_policy (purged_v2/legacy_v1), lookback_mode, prediction_horizon_bars,
     fundamental_lag_days, non_equity_fallback, include_missing_flags.
  2. Running full_quant on AMEX:SPY (non-equity ETF) displays fallback badge
     (full_quant -> macro), purged_v2 purge summary, and PIT disclosures.
  3. Running full_quant on NASDAQ:AAPL (seeded equity + split OHLCV + fundamentals + calendar)
     displays 24F diagnostics, multi-input provenance badges (fund + cal SHAs), and PIT disclosures.
  4. Parameter Sweep ML mode defaults to val_tune (Test sealed), and switching to test
     displays 'In-Test Selection Bias Warning'.
  5. History replay replays the pinned multi-input NASDAQ:AAPL snapshot cleanly with 0 console/page errors.

Runs strictly against disposable temp SQLite DB, disposable temp MarketDataCache,
deterministic fake provider, and real built web/frontend/dist.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

import numpy as np
import pandas as pd
import uvicorn
from playwright.sync_api import sync_playwright

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
BACKEND_DIR = REPO_ROOT / "web" / "backend"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
TESTS_DIR = REPO_ROOT / "tests"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _launch_browser(pw):
    try:
        return pw.chromium.launch(headless=True, channel="chrome")
    except Exception:
        fallback_exec = (
            "/Users/jasonpham/Library/Caches/ms-playwright/chromium-1254/"
            "chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing"
        )
        return pw.chromium.launch(headless=True, executable_path=fallback_exec)


def _make_daily(n: int = 650, seed: int = 42, start: str = "2020-01-02") -> pd.DataFrame:
    from tv_stub_support import to_session_frame
    rng = np.random.default_rng(seed)
    idx = pd.bdate_range(start=start, periods=n, tz="UTC")
    rets = rng.normal(0.0006, 0.011, size=n)
    close = 120.0 * np.exp(np.cumsum(rets))
    open_p = close * (1.0 + rng.normal(0.0, 0.002, size=n))
    high = np.maximum(open_p, close) * 1.008
    low = np.minimum(open_p, close) * 0.992
    vol = rng.integers(1_000_000, 4_000_000, size=n).astype(float)
    raw = pd.DataFrame({"Open": open_p, "High": high, "Low": low, "Close": close, "Volume": vol}, index=idx)
    return to_session_frame(raw, start=start)


def _make_funds(start_date: str = "2020-03-31", n_q: int = 16) -> dict[str, pd.DataFrame]:
    q_dates = pd.date_range(start=start_date, periods=n_q, freq="QE", tz="UTC")
    ts_arr = (q_dates.as_unit("ns").asi8 // 10**9).astype("int64")
    rev = np.array([90.0 + 4.0 * i for i in range(n_q)], dtype="float64")
    eps = np.array([5.0 + 0.2 * i for i in range(n_q)], dtype="float64")
    nm = np.array([22.0 + 0.4 * i for i in range(n_q)], dtype="float64")
    roe = np.array([145.0 + 1.0 * i for i in range(n_q)], dtype="float64")
    fcf = rev * 0.24
    debt = np.array([90.0 + 1.5 * i for i in range(n_q)], dtype="float64")
    eq = np.array([65.0 + 2.5 * i for i in range(n_q)], dtype="float64")

    def _f(fid: str, period: str, vals: np.ndarray) -> pd.DataFrame:
        frame = pd.DataFrame({
            "timestamp": ts_arr,
            "point_ts_utc": q_dates.as_unit("ns"),
            "value": vals,
            "raw_index": np.arange(n_q, dtype="int64"),
            "fund_id": fid,
            "period": period,
        })
        # Explicit reporting-currency metadata for this synthetic fixture only.
        frame.attrs["statement_currency"] = "USD"
        return frame

    return {
        "total_revenue": _f("total_revenue", "FQ", rev),
        "earnings_per_share_diluted": _f("earnings_per_share_diluted", "TTM", eps),
        "net_margin": _f("net_margin", "FQ", nm),
        "return_on_equity": _f("return_on_equity", "FQ", roe),
        "free_cash_flow": _f("free_cash_flow", "FQ", fcf),
        "total_debt": _f("total_debt", "FQ", debt),
        "total_equity": _f("total_equity", "FQ", eq),
    }


def _make_cal(start_date: str = "2020-01-10", n_ev: int = 55) -> pd.DataFrame:
    dates = pd.date_range(start=start_date, periods=n_ev, freq="21D", tz="UTC") + pd.Timedelta(hours=13, minutes=30)
    rows = []
    for i, ts in enumerate(dates):
        rows.append({
            "event_id": f"ev_{i}",
            "event_ts_utc": ts,
            "timestamp": int(ts.timestamp()),
            "country": "US",
            "indicator": "CPI" if i % 2 == 0 else "NFP",
            "ticker": "USCPI" if i % 2 == 0 else "USNFP",
            "title": "CPI YoY" if i % 2 == 0 else "Nonfarm Payrolls",
            "importance": 1 if i % 2 == 0 else 0,
            "actual": 3.0 + (i % 4) * 0.1,
            "forecast": 3.0,
            "previous": 2.9,
        })
    df = pd.DataFrame(rows)
    df["event_ts_utc"] = pd.to_datetime(df["event_ts_utc"], utc=True).dt.as_unit("ns")
    return df


def _wait_new_terminal_job(page, url: str, seen_ids: set[str], timeout_iters: int = 120):
    for _ in range(timeout_iters):
        jobs = page.request.get(f"{url}/api/jobs").json()["jobs"]
        for j in jobs:
            if j["job_id"] not in seen_ids and j["status"] in ("completed", "failed", "cancelled"):
                return j
        page.wait_for_timeout(150)
    raise AssertionError("Timed out waiting for job completion")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()

    td_obj = tempfile.TemporaryDirectory(prefix="qb_p4_br_")
    td = Path(td_obj.name)
    os.environ["QUANT_RUNS_DB_PATH"] = str(td / "runs.db")
    os.environ["QUANT_TV_CACHE_ROOT"] = str(td / "tv_cache")
    os.environ["MPLCONFIGDIR"] = str(td / "mpl")

    for p in (str(BACKTEST_DIR), str(BACKEND_DIR), str(ML_DIR), str(TESTS_DIR)):
        if p not in sys.path:
            sys.path.insert(0, p)

    import app as web_app
    from tv_stub_support import make_stub_cache

    spy_df = _make_daily(650, seed=19, start="2020-01-02")
    aapl_df = _make_daily(650, seed=23, start="2020-01-02")
    aapl_splits = aapl_df.copy()
    aapl_splits[["Open", "High", "Low", "Close"]] *= 1.12
    funds = {"NASDAQ:AAPL": _make_funds()}
    cal = _make_cal()
    s_date = spy_df.index.min().strftime("%Y-%m-%d")
    e_date = spy_df.index.max().strftime("%Y-%m-%d")

    cache = make_stub_cache(
        td / "tv_cache",
        {"AMEX:SPY": spy_df, "NASDAQ:AAPL": aapl_df},
        split_frames={"NASDAQ:AAPL": aapl_splits},
        fundamentals=funds,
        calendar_df=cal,
    )
    fastapi_app = web_app.create_app(db_path=td / "runs.db", cache=cache)
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    server = uvicorn.Server(uvicorn.Config(fastapi_app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(50):
        if server.started:
            break
        time.sleep(0.1)

    scenarios: dict[str, Any] = {}
    page_errors: list[str] = []
    console_errors: list[str] = []
    try:
        with sync_playwright() as pw:
            browser = _launch_browser(pw)
            try:
                ctx = browser.new_context(viewport={"width": 1440, "height": 960})
                ctx.route(lambda url: not url.startswith(("http://127.0.0.1:", "http://localhost:")),
                           lambda route: route.fulfill(status=200, body=""))
                page = ctx.new_page()
                page.on("pageerror", lambda err: page_errors.append(str(err)))
                page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)

                page.goto(url, wait_until="networkidle")
                # Wait for initial auto-run
                for _ in range(80):
                    jobs0 = page.request.get(f"{url}/api/jobs").json()["jobs"]
                    if jobs0 and jobs0[0]["status"] in ("completed", "failed"):
                        break
                    page.wait_for_timeout(150)

                # 1. Switch to MLHybridStrategy -> verify Phase 4 sidebar controls appear
                page.locator("#strategy-select").select_option("MLHybridStrategy")
                page.wait_for_timeout(200)
                body_txt = page.locator("aside.sidebar").inner_text()
                for lbl in ("Feature set", "Split policy", "Lookback mode", "Prediction horizon"):
                    assert lbl.lower() in body_txt.lower(), f"Missing sidebar control '{lbl}'"
                scenarios["sidebar_phase4_controls"] = {"passed": True}

                # 2. Run full_quant on AMEX:SPY (non-equity fallback -> macro)
                page.locator("#param-feature_set").select_option("full_quant")
                page.locator("#param-split_policy").select_option("purged_v2")
                page.locator("#param-n_epochs").fill("150") if page.locator("#param-n_epochs").count() > 0 else None
                page.locator('input[type="date"]').first.fill(s_date)
                page.locator('input[type="date"]').nth(1).fill(e_date)
                seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run backtest").click()
                j_spy = _wait_new_terminal_job(page, url, seen)
                assert j_spy["status"] == "completed", j_spy
                det_spy = page.request.get(f"{url}/api/jobs/{j_spy['job_id']}").json()["result"]
                md_spy = det_spy["ml_diagnostics"]
                assert md_spy["requested_feature_set"] == "full_quant"
                assert md_spy["effective_feature_set"] == "macro"
                assert md_spy["feature_fallback_reason"]
                page.wait_for_timeout(300)
                ml_tab = page.get_by_role("tab", name="ML Diagnostics")
                if ml_tab.count() > 0:
                    ml_tab.first.click()
                    page.wait_for_timeout(250)
                assert "fallback" in page.content().lower()
                assert "purged_v2" in page.content().lower()
                assert "point-in-time" in page.content().lower()
                scenarios["spy_full_quant_fallback_ui"] = {
                    "passed": True,
                    "requested": md_spy["requested_feature_set"],
                    "effective": md_spy["effective_feature_set"],
                    "reason": md_spy["feature_fallback_reason"],
                }

                # 3. Run full_quant on NASDAQ:AAPL (24F + fund/cal provenance badges!)
                page.locator("#dataset-select").select_option("NASDAQ:AAPL") if page.locator("#dataset-select").count() > 0 else None
                # Also trigger via direct API run saved to history to guarantee NASDAQ:AAPL multi-input run
                r_aapl = page.request.post(
                    f"{url}/api/runs",
                    data=json.dumps({
                        "dataset_id": "NASDAQ:AAPL",
                        "strategy": "MLHybridStrategy",
                        "start_date": s_date,
                        "end_date": e_date,
                        "save_to_history": True,
                        "params": {
                            "model_type": "logistic_regression",
                            "feature_set": "full_quant",
                            "split_policy": "purged_v2",
                            "lookback_mode": "bar_native",
                            "prediction_horizon_bars": 5,
                            "fundamental_lag_days": 45,
                            "n_epochs": 200,
                        },
                    }),
                    headers={"Content-Type": "application/json"},
                )
                assert r_aapl.status == 200
                j_aapl_id = r_aapl.json()["run_id"]
                j_aapl = _wait_new_terminal_job(page, url, seen | {j_spy["job_id"]})
                assert j_aapl["status"] == "completed", j_aapl
                det_aapl = page.request.get(f"{url}/api/jobs/{j_aapl_id}").json()["result"]
                md_aapl = det_aapl["ml_diagnostics"]
                assert md_aapl["effective_feature_set"] == "full_quant"
                assert md_aapl["feature_count"] == 24
                assert md_aapl["fundamentals_snapshot_sha256"]
                assert md_aapl["calendar_snapshot_sha256"]
                assert md_aapl["input_manifest_id"]
                scenarios["aapl_full_quant_24f_and_provenance"] = {
                    "passed": True,
                    "feature_count": 24,
                    "input_manifest_id": md_aapl["input_manifest_id"],
                }

                # 4. Sweep view: ML defaults to val_tune, switching to test renders In-Test Selection Bias Warning
                page.get_by_role("tab", name="Parameter Sweep").click() if page.get_by_role("tab", name="Parameter Sweep").count() > 0 else page.get_by_role("button", name="Sweep").first.click()
                page.wait_for_timeout(200)
                page.locator("#sweep-strategy").select_option("MLHybridStrategy")
                page.wait_for_timeout(200)
                assert page.locator("#sweep-eval-split").input_value() == "val_tune"
                page.locator("#sweep-eval-split").select_option("test")
                page.wait_for_timeout(150)
                assert "in-test selection bias warning" in page.content().lower()
                scenarios["sweep_val_tune_and_warning_ui"] = {"passed": True}

                # 5. History view: reload to hydrate persisted SQLite history + Replay Original Snapshot
                page.reload(wait_until="networkidle")
                page.get_by_role("button", name="History").first.click()
                page.wait_for_timeout(400)
                h_txt = page.content().lower()
                assert "purged_v2" in h_txt
                assert "fund " in h_txt
                assert "cal " in h_txt
                seen_h = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                replay_btns = page.get_by_role("button", name="Replay Original Snapshot")
                assert replay_btns.count() > 0
                replay_btns.first.click()
                j_rep = _wait_new_terminal_job(page, url, seen_h)
                assert j_rep["status"] == "completed", j_rep
                det_rep = page.request.get(f"{url}/api/jobs/{j_rep['job_id']}").json()["result"]
                assert det_rep["metrics"]["total_return"] == det_aapl["metrics"]["total_return"]
                scenarios["history_multi_input_replay"] = {"passed": True}

                # 6. Stuck input_manifest_id clear verification:
                #    (a) Replay -> Re-run on Latest sends input_manifest_id=None and force_refresh=True!
                #    (b) Replay -> change dataset on Backtest sends input_manifest_id=None!
                captured_runs: list[dict[str, Any]] = []
                def _cap_runs(route, request):
                    if request.method == "POST":
                        try:
                            captured_runs.append(json.loads(request.post_data or "{}"))
                        except Exception:
                            pass
                    route.continue_()
                page.route("**/api/runs", _cap_runs)
                page.get_by_role("button", name="History").first.click()
                page.wait_for_timeout(300)
                rerun_btns = page.get_by_role("button", name="Re-run on Latest Refreshed Data")
                assert rerun_btns.count() > 0
                seen_rr = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                rerun_btns.first.click()
                j_rr = _wait_new_terminal_job(page, url, seen_rr)
                assert j_rr["status"] == "completed", j_rr
                assert captured_runs, "Expected captured POST /api/runs for Re-run on Latest"
                assert captured_runs[-1].get("input_manifest_id") is None, captured_runs[-1]
                assert captured_runs[-1].get("force_refresh") is True, captured_runs[-1]

                # (b) Replay again, then switch dataset on Backtest -> input_manifest_id cleared to None
                page.get_by_role("button", name="History").first.click()
                page.wait_for_timeout(300)
                replay_btns2 = page.get_by_role("button", name="Replay Original Snapshot")
                assert replay_btns2.count() > 0
                seen_rp2 = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                replay_btns2.first.click()
                j_rp2 = _wait_new_terminal_job(page, url, seen_rp2)
                assert j_rp2["status"] == "completed", j_rp2
                assert captured_runs[-1].get("input_manifest_id") == md_aapl["input_manifest_id"], captured_runs[-1]

                page.get_by_role("button", name="Backtest").first.click()
                page.wait_for_timeout(200)
                if page.locator("#dataset-select").count() > 0:
                    page.locator("#dataset-select").select_option("AMEX:SPY")
                    page.wait_for_timeout(150)
                else:
                    page.locator('input[type="date"]').first.fill(s_date)
                    page.wait_for_timeout(150)
                seen_ed = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run backtest").click()
                j_ed = _wait_new_terminal_job(page, url, seen_ed)
                assert j_ed["status"] == "completed", j_ed
                assert captured_runs[-1].get("input_manifest_id") is None, captured_runs[-1]
                page.unroute("**/api/runs", _cap_runs)
                scenarios["replay_then_rerun_clears_manifest_id"] = {"passed": True}

                # 7. Sweep UI forwards lookback_mode="trading_day_scaled"
                captured_sw: list[dict[str, Any]] = []
                def _cap_sw(route, request):
                    if request.method == "POST":
                        try:
                            captured_sw.append(json.loads(request.post_data or "{}"))
                        except Exception:
                            pass
                    route.continue_()
                page.route("**/api/sweeps", _cap_sw)
                page.get_by_role("button", name="Sweep").first.click()
                page.wait_for_timeout(200)
                page.locator("#sweep-strategy").select_option("MLHybridStrategy")
                page.wait_for_timeout(150)
                page.locator("#sweep-ml-model").select_option("logistic_regression")
                page.locator("#sweep-lookback-mode").select_option("trading_day_scaled")
                page.locator("#sweep-eval-split").select_option("val_tune")
                seen_sw = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run parameter sweep").click()
                j_sw = _wait_new_terminal_job(page, url, seen_sw)
                assert j_sw["status"] == "completed", j_sw
                assert captured_sw and captured_sw[-1].get("lookback_mode") == "trading_day_scaled", captured_sw
                page.unroute("**/api/sweeps", _cap_sw)
                scenarios["sweep_phase4_lookback_forwarded"] = {"passed": True}

                # 8. WFA UI forwards lookback_mode="calendar_time_scaled" & raises purge >= prediction_horizon_bars (8)
                captured_wfa: list[dict[str, Any]] = []
                def _cap_wfa(route, request):
                    if request.method == "POST":
                        try:
                            captured_wfa.append(json.loads(request.post_data or "{}"))
                        except Exception:
                            pass
                    route.continue_()
                page.route("**/api/wfa", _cap_wfa)
                page.get_by_role("button", name="Walk-Forward").first.click()
                page.wait_for_timeout(200)
                page.locator("#wfa-strategy").select_option("MLHybridStrategy")
                page.wait_for_timeout(150)
                page.locator("#wfa-ml-model").select_option("logistic_regression")
                page.locator("#wfa-lookback-mode").select_option("calendar_time_scaled")
                page.locator("#wfa-prediction-horizon").fill("8")
                page.wait_for_timeout(150)
                assert int(page.locator("#wfa-purge").input_value()) >= 8
                seen_wf = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run walk-forward").click()
                j_wf = _wait_new_terminal_job(page, url, seen_wf)
                assert j_wf["status"] == "completed", j_wf
                assert captured_wfa and captured_wfa[-1].get("lookback_mode") == "calendar_time_scaled", captured_wfa
                assert captured_wfa[-1].get("prediction_horizon_bars") == 8, captured_wfa
                page.unroute("**/api/wfa", _cap_wfa)
                scenarios["wfa_phase4_lookback_and_purge_forwarded"] = {"passed": True}

                # 9 & 10. Seed a legacy saved NASDAQ:AAPL record containing nested replay pins,
                # cache_only, force_refresh, target_horizon, AND explicit top-level Phase 4 fields.
                import sqlite3
                legacy_run_id = "legacy_nested_pin_ui_test"
                src_hist = page.request.get(f"{url}/api/history/{j_aapl_id}").json()
                con = sqlite3.connect(str(td / "runs.db"))
                try:
                    row_vals = con.execute("SELECT * FROM runs WHERE run_id = ?", (j_aapl_id,)).fetchone()
                    col_names = [d[0] for d in con.execute("SELECT * FROM runs WHERE run_id = ?", (j_aapl_id,)).description]
                    row_dict = dict(zip(col_names, row_vals))
                    row_dict["run_id"] = legacy_run_id
                    row_dict["label"] = "LEGACY_NESTED_PIN_RECORD"
                    cfg_patched = json.loads(row_dict["config_json"])
                    cfg_patched["feature_set"] = "basic"
                    cfg_patched["split_policy"] = "purged_v2"
                    cfg_patched["lookback_mode"] = "bar_native"
                    cfg_patched["prediction_horizon_bars"] = 5
                    cfg_patched["fundamental_lag_days"] = 45
                    cfg_patched["include_missing_flags"] = False
                    cfg_patched["non_equity_fallback"] = "macro"
                    cfg_patched["params"] = {
                        **cfg_patched.get("params", {}),
                        "feature_set": "basic",
                        "model_type": "logistic_regression",
                        "snapshot_sha256": src_hist["snapshot_sha256"],
                        "replay_manifest_id": src_hist["replay_manifest_id"],
                        "input_manifest_id": src_hist["input_manifest_id"],
                        "expected_dataset_version": src_hist["dataset_version"],
                        "cache_only": True,
                        "force_refresh": False,
                        "target_horizon": 5,
                    }
                    row_dict["config_json"] = json.dumps(cfg_patched)
                    row_dict["created_at"] = float(row_dict["created_at"]) + 10.0
                    cols_sql = ", ".join(col_names)
                    qmarks = ", ".join("?" for _ in col_names)
                    con.execute(f"INSERT INTO runs ({cols_sql}) VALUES ({qmarks})", [row_dict[c] for c in col_names])
                    con.commit()
                finally:
                    con.close()

                nested_pin_keys = (
                    "snapshot_sha256", "replay_manifest_id", "input_manifest_id",
                    "expected_dataset_version", "cache_only", "force_refresh", "target_horizon",
                    "sweep_eval_split",
                )
                cap_9: list[dict[str, Any]] = []
                def _cap_9(route, request):
                    if request.method == "POST":
                        try:
                            cap_9.append(json.loads(request.post_data or "{}"))
                        except Exception:
                            pass
                    route.continue_()
                page.route("**/api/runs", _cap_9)

                # Scenario 9: Rerun latest, Replay original, and strategy switch on seeded legacy nested-pin record
                page.reload(wait_until="networkidle")
                page.get_by_role("button", name="History").first.click()
                page.wait_for_timeout(350)
                leg_card = page.locator(".history-item", has_text="LEGACY_NESTED_PIN_RECORD").first
                assert leg_card.count() == 1

                seen_s9a = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                leg_card.get_by_role("button", name="Re-run on Latest Refreshed Data").click()
                j_s9a = _wait_new_terminal_job(page, url, seen_s9a)
                assert j_s9a["status"] == "completed", j_s9a
                p9a = cap_9[-1]
                assert p9a.get("force_refresh") is True, p9a
                assert p9a.get("cache_only") is False, p9a
                for k_null in ("snapshot_sha256", "replay_manifest_id", "input_manifest_id", "expected_dataset_version"):
                    assert p9a.get(k_null) is None, (k_null, p9a)
                for k_drop in nested_pin_keys:
                    assert k_drop not in (p9a.get("params") or {}), (k_drop, p9a)

                page.get_by_role("button", name="History").first.click()
                page.wait_for_timeout(300)
                leg_card2 = page.locator(".history-item", has_text="LEGACY_NESTED_PIN_RECORD").first
                seen_s9b = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                leg_card2.get_by_role("button", name="Replay Original Snapshot").click()
                j_s9b = _wait_new_terminal_job(page, url, seen_s9b)
                assert j_s9b["status"] == "completed", j_s9b
                p9b = cap_9[-1]
                assert p9b.get("cache_only") is True and p9b.get("force_refresh") is False, p9b
                assert p9b.get("input_manifest_id") == src_hist["input_manifest_id"], p9b
                for k_drop in nested_pin_keys:
                    assert k_drop not in (p9b.get("params") or {}), (k_drop, p9b)

                # Confirm derivedCacheOnly stays false in Sweep & WFA when Backtest has input_manifest_id pin + cache_only=True
                page.get_by_role("button", name="Sweep").first.click()
                page.wait_for_timeout(200)
                assert not page.locator("#sweep-cache-only").is_checked(), "Sweep derivedCacheOnly leaked True during manifest replay"
                page.get_by_role("button", name="Walk-Forward").first.click()
                page.wait_for_timeout(200)
                assert not page.locator("#wfa-cache-only").is_checked(), "WFA derivedCacheOnly leaked True during manifest replay"

                # Run 2x2 Sweep & click heatmap cell -> handleCellClick -> onLaunchCell -> handleLaunchFromParams
                page.get_by_role("button", name="Sweep").first.click()
                page.wait_for_timeout(200)
                page.locator("#x-steps").fill("2")
                page.locator("#y-steps").fill("2")
                seen_sw9 = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run parameter sweep").click()
                j_sw9 = _wait_new_terminal_job(page, url, seen_sw9)
                assert j_sw9["status"] == "completed", j_sw9
                page.wait_for_selector(".sweep-cell:not(.sweep-cell--invalid)", timeout=15000)
                seen_cell9 = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.locator(".sweep-cell:not(.sweep-cell--invalid)").first.click()
                j_cell9 = _wait_new_terminal_job(page, url, seen_cell9)
                assert j_cell9["status"] == "completed", j_cell9
                p_cell9 = cap_9[-1]
                assert p_cell9.get("input_manifest_id") is None, p_cell9
                assert p_cell9.get("cache_only") is False, p_cell9
                assert p_cell9.get("force_refresh") is False, p_cell9
                for k_drop in nested_pin_keys:
                    assert k_drop not in (p_cell9.get("params") or {}), (k_drop, p_cell9)

                page.get_by_role("button", name="Walk-Forward").first.click()
                page.locator("#wfa-ml-model").select_option("logistic_regression")
                page.locator("#wfa-feature-set").select_option("macro")
                page.locator("#wfa-lookback-mode").select_option("calendar_time_scaled")
                page.locator("#wfa-prediction-horizon").fill("8")
                page.locator("#wfa-fundamental-lag").fill("60")
                page.locator("#wfa-include-missing-flags").check()
                page.locator("#wfa-non-equity-fallback").select_option("error")
                page.locator("#wfa-folds").fill("3")
                seen_fold_wfa = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run walk-forward").click()
                fold_wfa_job = _wait_new_terminal_job(page, url, seen_fold_wfa)
                assert fold_wfa_job["status"] == "completed", fold_wfa_job
                page.wait_for_selector(".sweep-row-click")
                seen_fold_run = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.locator(".sweep-row-click").first.click()
                fold_run_job = _wait_new_terminal_job(page, url, seen_fold_run)
                assert fold_run_job["status"] == "completed", fold_run_job
                p_fold = cap_9[-1]
                assert p_fold.get("input_manifest_id") is None and not p_fold.get("force_refresh"), p_fold
                for k, v in {
                    "feature_set": "macro", "split_policy": "purged_v2", "lookback_mode": "calendar_time_scaled",
                    "prediction_horizon_bars": 8, "fundamental_lag_days": 60,
                    "include_missing_flags": True, "non_equity_fallback": "error",
                }.items():
                    assert p_fold[k] == p_fold["params"][k] == v, (k, p_fold)
                for k_drop in nested_pin_keys:
                    assert k_drop not in p_fold["params"], (k_drop, p_fold)
                scenarios["sweep_cell_and_wfa_fold_clear_saved_pins"] = {
                    "passed": True, "cell_posted_config": p_cell9, "fold_posted_config": p_fold,
                }

                page.get_by_role("button", name="Backtest").first.click()
                page.wait_for_timeout(200)
                page.locator("#strategy-select").select_option("MACrossover")
                page.wait_for_timeout(150)
                seen_s9c = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run backtest").click()
                j_s9c = _wait_new_terminal_job(page, url, seen_s9c)
                assert j_s9c["status"] == "completed", j_s9c
                p9c = cap_9[-1]
                assert p9c.get("input_manifest_id") is None and p9c.get("cache_only") is False, p9c
                for k_ml in ("feature_set", "split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days", "include_missing_flags", "non_equity_fallback"):
                    assert p9c.get(k_ml) is None, (k_ml, p9c)
                scenarios["nested_pin_saved_history_rerun_replay_and_strategy_switch"] = {"passed": True}

                # Scenario 10: History Load -> Sidebar model auto-switch + Phase 4 edits -> synchronized POST + Sweep/WFA hydration
                page.get_by_role("button", name="History").first.click()
                page.wait_for_timeout(300)
                leg_card3 = page.locator(".history-item", has_text="LEGACY_NESTED_PIN_RECORD").first
                leg_card3.get_by_role("button", name="Load").click()
                page.wait_for_timeout(250)

                page.locator("#param-model_type").select_option("xgboost")
                page.wait_for_timeout(150)
                assert page.locator("#param-feature_set").input_value() == "extended"
                seen_auto = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run backtest").click()
                assert _wait_new_terminal_job(page, url, seen_auto)["status"] == "completed"
                auto_payload = cap_9[-1]
                assert auto_payload["feature_set"] == auto_payload["params"]["feature_set"] == "extended", auto_payload
                scenarios["model_auto_feature_posted_config"] = {"passed": True, "posted_config": auto_payload}

                page.locator("#param-feature_set").select_option("full_quant")
                page.wait_for_timeout(150)
                page.locator("#param-lookback_mode").select_option("trading_day_scaled")
                page.locator("#param-prediction_horizon_bars").fill("8")
                page.locator("#param-fundamental_lag_days").fill("60")
                page.locator("#param-non_equity_fallback").select_option("error")
                page.locator("#param-include_missing_flags").click()
                page.wait_for_timeout(150)

                seen_s10 = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run backtest").click()
                j_s10 = _wait_new_terminal_job(page, url, seen_s10)
                assert j_s10["status"] == "completed", j_s10
                p10 = cap_9[-1]
                expected_sync = {
                    "feature_set": "full_quant",
                    "split_policy": "purged_v2",
                    "lookback_mode": "trading_day_scaled",
                    "prediction_horizon_bars": 8,
                    "fundamental_lag_days": 60,
                    "include_missing_flags": True,
                    "non_equity_fallback": "error",
                }
                for k, v in expected_sync.items():
                    assert p10.get(k) == v, f"top {k}: {p10.get(k)} != {v}"
                    assert p10["params"].get(k) == v, f"params {k}: {p10['params'].get(k)} != {v}"
                for k_drop in nested_pin_keys:
                    assert k_drop not in p10["params"], (k_drop, p10)
                det_s10 = page.request.get(f"{url}/api/jobs/{j_s10['job_id']}").json()["result"]["ml_diagnostics"]
                assert det_s10["effective_feature_set"] == "full_quant", det_s10
                assert det_s10["lookback_mode"] == "trading_day_scaled", det_s10
                assert det_s10["prediction_horizon_bars"] == 8, det_s10
                assert det_s10["fundamental_lag_days"] == 60, det_s10
                assert det_s10["include_missing_flags"] is True, det_s10

                # Confirm Sweep & WFA hydrate Phase 4 fields from loaded/edited Backtest config
                page.get_by_role("button", name="Sweep").first.click()
                page.wait_for_timeout(200)
                assert page.locator("#sweep-lookback-mode").input_value() == "trading_day_scaled"
                assert page.locator("#sweep-feature-set").input_value() == "full_quant"
                page.get_by_role("button", name="Walk-Forward").first.click()
                page.wait_for_timeout(200)
                assert page.locator("#wfa-lookback-mode").input_value() == "trading_day_scaled"
                assert page.locator("#wfa-feature-set").input_value() == "full_quant"
                assert int(page.locator("#wfa-purge").input_value()) >= 8
                scenarios["history_load_then_sidebar_phase4_edits_and_model_switch"] = {"passed": True, "posted_config": p10}

                page.get_by_role("button", name="Backtest").first.click()
                page.locator("#param-feature_set").select_option("macro")
                seen_macro = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                page.get_by_role("button", name="Run backtest").click()
                assert _wait_new_terminal_job(page, url, seen_macro)["status"] == "completed"
                macro_payload = cap_9[-1]
                for k, v in {**expected_sync, "feature_set": "macro"}.items():
                    assert macro_payload[k] == macro_payload["params"][k] == v, (k, macro_payload)
                scenarios["full_quant_to_macro_posted_config"] = {"passed": True, "posted_config": macro_payload}

                # Old multi-input records without a durable manifest must offer latest only.
                con = sqlite3.connect(str(td / "runs.db"))
                try:
                    row = con.execute("SELECT * FROM runs WHERE run_id = ?", (j_aapl_id,))
                    columns = [d[0] for d in row.description]
                    old = dict(zip(columns, row.fetchone()))
                    old.update(run_id="incomplete_inputs_ui_test", label="INCOMPLETE_INPUTS_RECORD", created_at=float(old["created_at"]) + 20)
                    for key in ("provenance_json", "metadata_json", "config_json"):
                        doc = json.loads(old[key])
                        doc.pop("input_manifest_id", None)
                        if isinstance(doc.get("data_provenance"), dict):
                            doc["data_provenance"].pop("input_manifest_id", None)
                        if isinstance(doc.get("params"), dict):
                            doc["params"].pop("input_manifest_id", None)
                        old[key] = json.dumps(doc)
                    con.execute(f"INSERT INTO runs ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})", [old[k] for k in columns])
                    con.commit()
                finally:
                    con.close()
                page.reload(wait_until="networkidle")
                page.get_by_role("button", name="History").first.click()
                old_card = page.locator(".history-item", has_text="INCOMPLETE_INPUTS_RECORD").first
                assert old_card.get_by_role("button", name="Replay Original Snapshot").is_disabled()
                seen_old = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                old_card.get_by_role("button", name="Re-run on Latest Refreshed Data").click()
                latest_job = _wait_new_terminal_job(page, url, seen_old)
                assert latest_job["status"] == "completed", latest_job
                latest_payload = cap_9[-1]
                for key in ("input_manifest_id", "snapshot_sha256", "replay_manifest_id", "expected_dataset_version"):
                    assert latest_payload.get(key) is None, latest_payload
                    assert key not in latest_payload["params"], latest_payload
                saved_latest = page.request.get(f"{url}/api/history/{latest_job['job_id']}").json()
                assert saved_latest["input_manifest_id"]
                assert len(saved_latest["data_provenance"]["pit_disclosures"]) >= 2
                assert saved_latest["feature_schema_version"] == "phase4_quant_v1"
                assert saved_latest["split_policy"] == "purged_v2"
                scenarios["incomplete_saved_inputs_block_exact_replay_allow_latest"] = {"passed": True, "posted_config": latest_payload}
                page.unroute("**/api/runs", _cap_9)
                # Mode changes update units/duration before submission; results retain their own semantics.
                page.get_by_role("button", name="Backtest").first.click()
                page.locator("#param-prediction_horizon_bars").fill("5")
                page.locator("#param-lookback_mode").select_option("bar_native")
                page.locator("#interval-select").select_option("1h")
                assert "5h nominal" in page.locator("#param-prediction_horizon_bars-help").inner_text()
                page.locator("#interval-select").select_option("1D")
                horizon_modes = {}
                for mode, unit, duration in (("bar_native", "bars", "sessions approximately"), ("trading_day_scaled", "trading sessions", "calendar duration varies"), ("calendar_time_scaled", "calendar days", "120h minimum")):
                    page.locator("#param-lookback_mode").select_option(mode)
                    assert unit in page.locator('label[for="param-prediction_horizon_bars"]').inner_text()
                    description = page.locator("#param-prediction_horizon_bars-help").inner_text()
                    assert duration in description, description
                    for tab, prefix in (("Sweep", "sweep"), ("Walk-Forward", "wfa")):
                        page.get_by_role("button", name=tab).first.click()
                        assert mode == page.locator(f"#{prefix}-lookback-mode").input_value()
                        assert unit in page.locator(f'label[for="{prefix}-prediction-horizon"]').inner_text()
                        assert duration in page.locator(f"#{prefix}-horizon-description").inner_text()
                    page.get_by_role("button", name="Backtest").first.click()
                    seen_mode = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run backtest").click()
                    mode_job = _wait_new_terminal_job(page, url, seen_mode)
                    assert mode_job["status"] == "completed", mode_job
                    detail = page.request.get(f"{url}/api/jobs/{mode_job['job_id']}").json()["result"]
                    assert detail["metadata"]["prediction_horizon_unit"] == unit
                    assert detail["ml_diagnostics"]["prediction_horizon_description"] == description
                    assert description in page.locator("body").inner_text()
                    horizon_modes[mode] = {"unit": unit, "description": description}
                scenarios["mode_specific_horizon_units_duration_and_metadata"] = {"passed": True, "modes": horizon_modes}
            finally:
                browser.close()
    finally:
        server.should_exit = True
        thread.join(timeout=5)
        try:
            fastapi_app.state.job_manager.shutdown(wait=True)
            fastapi_app.state.history_store.close()
        except Exception:
            pass
        td_obj.cleanup()

    out = {
        "passed": len(page_errors) == 0 and len(console_errors) == 0,
        "scenarios": scenarios,
        "page_errors": page_errors,
        "console_errors": console_errors,
    }
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(out, indent=2))
    return 0 if out["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
