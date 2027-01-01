#!/usr/bin/env python3
"""Reproducible isolated Playwright Chromium browser smoke harness for Phase 3.

Exercises:
  1. 1h equity backtest (intraday PriceSignalChart & EquityDrawdownCharts, range buttons)
  2. 1h TradeLogTable holding_bars/holding_hours & RegimeBreakdownPanel bar units
  3. 1h StressMonteCarloPanel bar_block_bootstrap & friction stress (next_bar_open)
  4. extended session switch on 1h
  5. 15m backtest
  6. 1W backtest
  7. Sweep & WFA derived launches preserving interval='1h' and execution_mode='next_bar_open'
  8. Mixed-calendar PortfolioBuilderView (AMEX:SPY 1D + COINBASE:BTCUSD 1h):
     - daily_resample + union succeeds with mixed badge & A=365
     - offset hourly anchors under exact_timestamp_intersection fail cleanly (HTTP 422 / banner)
  9. HistoryCompareView overlaying 1h + 1D runs with zero console/page errors

Runs strictly against disposable temp SQLite DBs, disposable temp MarketDataCaches,
deterministic multi-interval fake provider/resolver, and real built web/frontend/dist.
NEVER touches production data/runs.db*, data/*.csv, SPY_5_years, or real TV cache.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path
import socket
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


def _launch_browser(pw):
    try:
        return pw.chromium.launch(headless=True, channel="chrome")
    except Exception:
        fallback_exec = (
            "/Users/jasonpham/Library/Caches/ms-playwright/chromium-1254/"
            "chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing"
        )
        return pw.chromium.launch(headless=True, executable_path=fallback_exec)


def _synthetic_ohlcv(timestamps: list[dt.datetime], *, base: float, amp: float, drift: float, seed: int) -> pd.DataFrame:
    n = len(timestamps)
    rng = np.random.default_rng(seed)
    t = np.linspace(0, 8 * np.pi, max(n, 1))
    close = np.maximum(base + drift * np.arange(n) + amp * np.sin(t) + rng.normal(0, 0.12, n), 1.0)
    opn = np.roll(close, 1)
    opn[0] = close[0] * 0.998
    high = np.maximum(opn, close) * 1.005
    low = np.minimum(opn, close) * 0.995
    vol = np.full(n, 250_000.0)
    idx = pd.DatetimeIndex([pd.Timestamp(x).tz_convert("UTC") for x in timestamps], tz="UTC", name="timestamp_utc")
    return pd.DataFrame({"Open": opn, "High": high, "Low": low, "Close": close, "Volume": vol}, index=idx)


def _build_env(td: Path):
    from market_calendar import get_market_calendar
    from tv_cache import MarketDataCache
    from tv_provider import HistoricalFetchResult
    from tv_symbols import InstrumentIdentity
    import app as web_app

    db_path = td / "runs.db"
    cache_root = td / "tv_cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    fixed_clock = dt.datetime.fromisoformat("2025-07-10T00:00:00+00:00")

    spy = InstrumentIdentity(
        canonical_symbol="AMEX:SPY",
        provider_symbol="SPY",
        provider_exchange="AMEX",
        display_exchange="NYSE Arca",
        asset_class="etf",
        instrument_type="fund",
        quote_currency="USD",
        calendar_id="XNYS",
    )
    btc = InstrumentIdentity(
        canonical_symbol="COINBASE:BTCUSD",
        provider_symbol="BTCUSD",
        provider_exchange="COINBASE",
        display_exchange="Coinbase",
        asset_class="crypto",
        instrument_type="spot",
        quote_currency="USD",
        calendar_id="CRYPTO_24_7",
    )

    class _FakeResolver:
        def resolve(self, raw: str, **kwargs: Any) -> InstrumentIdentity:
            return btc if "BTC" in str(raw).upper() else spy

        def resolve_offline(self, raw: str, **kwargs: Any) -> InstrumentIdentity:
            return self.resolve(raw)

        def search(self, query: str, limit: int = 15, **kwargs: Any) -> list[InstrumentIdentity]:
            q = str(query).strip().upper()
            items = [spy, btc]
            hits = [x for x in items if q in x.canonical_symbol or q in x.provider_symbol]
            return (hits or items)[:limit]

    class _FakeProvider:
        def __init__(self, resolver):
            self.resolver = resolver

        def _resolve_effective_adjustment(self, ident, req_adj: str):
            if ident.asset_class == "crypto" and req_adj != "none":
                return "none", "crypto_unadjusted_only"
            return req_adj, None

        def get_historical(
            self,
            symbol_or_ident: Any,
            *,
            interval: str = "1D",
            start_date: str | None = None,
            end_date: str | None = None,
            start_utc: dt.datetime | None = None,
            end_utc: dt.datetime | None = None,
            adjustment: str = "dividends",
            session_type: str = "regular",
            drop_incomplete_last_bar: bool = True,
            **kwargs: Any,
        ) -> HistoricalFetchResult:
            from market_calendar import ET, UTC
            raw_sym = symbol_or_ident.canonical_symbol if hasattr(symbol_or_ident, "canonical_symbol") else str(symbol_or_ident)
            ident = self.resolver.resolve(raw_sym)
            cal = get_market_calendar(ident.calendar_id)
            if start_date is None and start_utc is not None:
                start_date = start_utc.astimezone(ET if ident.calendar_id in {"XNYS", "XNAS", "FX_24_5"} else UTC).date().isoformat()
            if end_date is None and end_utc is not None:
                end_date = end_utc.astimezone(ET if ident.calendar_id in {"XNYS", "XNAS", "FX_24_5"} else UTC).date().isoformat()
            s = (start_date or "2025-01-02")[:10]
            e = (end_date or "2025-07-09")[:10]
            if interval == "15m":
                s = (start_date or "2025-06-02")[:10]
                e = (end_date or "2025-07-09")[:10]
            elif interval == "1W":
                s = (start_date or "2024-01-01")[:10]
                e = (end_date or "2025-07-09")[:10]
            if interval == "1D":
                sessions = cal.expected_sessions(s, e)
                if ident.calendar_id == "CRYPTO_24_7":
                    ts = [dt.datetime.fromisoformat(f"{d}T00:00:00+00:00") for d in sessions]
                else:
                    ts = [cal.session_bounds(d).close_utc for d in sessions]
            elif interval == "1W":
                ts = [w[0] for w in cal.expected_weeks(s, e)]
            else:
                ts = [b[0] for b in cal.expected_bars(s, e, interval=interval, session_type=session_type)]
            is_crypto = ident.calendar_id == "CRYPTO_24_7"
            df = _synthetic_ohlcv(
                ts,
                base=90000.0 if is_crypto else 420.0,
                amp=2800.0 if is_crypto else 12.0,
                drift=2.0 if is_crypto else 0.08,
                seed=77 if is_crypto else 19,
            )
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
                feed_delay_sec=0,
                fetched_at_utc="2025-07-10T00:00:00+00:00",
                retry_attempts=0,
                raw_symbol_info={"id": ident.canonical_symbol, "exchange": ident.provider_exchange},
            )

    resolver = _FakeResolver()
    provider = _FakeProvider(resolver)
    cache = MarketDataCache(cache_root=cache_root, provider=provider, clock_fn=lambda: fixed_clock)
    fastapi_app = web_app.create_app(
        db_path=db_path,
        cache_root=cache_root,
        cache=cache,
        resolver=resolver,
        frontend_dist=FRONTEND_DIST,
    )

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
    return server, thread, fastapi_app, base_url


def _wait_new_terminal_job(page, base_url: str, seen_ids: set[str], max_loops: int = 80) -> dict[str, Any]:
    for _ in range(max_loops):
        jobs = page.request.get(f"{base_url}/api/jobs").json()["jobs"]
        new_jobs = [j for j in jobs if j["job_id"] not in seen_ids]
        if new_jobs and new_jobs[0]["status"] in ("completed", "failed", "cancelled"):
            return new_jobs[0]
        page.wait_for_timeout(150)
    raise AssertionError("Timed out waiting for new terminal job")


def main() -> int:
    ap = argparse.ArgumentParser(description="Run isolated Phase 3 Playwright browser smoke verification.")
    ap.add_argument("--json-out", type=Path, default=None)
    args = ap.parse_args()

    for p in (str(REPO_ROOT), str(BACKTEST_DIR), str(BACKEND_DIR)):
        if p not in sys.path:
            sys.path.insert(0, p)

    cand_sha = subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True).strip()
    scenarios: dict[str, Any] = {}
    page_errors: list[str] = []
    console_errors: list[str] = []
    posted_exec: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory(prefix="qb_p3_br_") as td:
        server, thread, fastapi_app, url = _build_env(Path(td))
        try:
            with sync_playwright() as pw:
                browser = _launch_browser(pw)
                try:
                    ctx = browser.new_context(viewport={"width": 1440, "height": 900})
                    ctx.route(lambda url: not url.startswith(("http://127.0.0.1:", "http://localhost:")),
                               lambda route: route.fulfill(status=200, body=""))
                    page = ctx.new_page()
                    page.add_init_script("""
                      window.__chartAxisText = [];
                      const original = CanvasRenderingContext2D.prototype.fillText;
                      CanvasRenderingContext2D.prototype.fillText = function(text, ...args) {
                        const panel = this.canvas.closest('.panel');
                        window.__chartAxisText.push({text:String(text), owner:panel?.getAttribute('aria-label'),
                          primary:this.canvas.closest('.chart-container') === panel?.querySelector('.chart-container')});
                        return original.call(this, text, ...args);
                      };
                    """)
                    page.on("pageerror", lambda err: page_errors.append(str(err)))
                    expected_rejection = False
                    def _on_console(m):
                        if m.type == "error":
                            # Ignore expected HTTP 422 response log from negative exact_timestamp_intersection test
                            if expected_rejection and "422" in m.text and m.location.get("url", "").endswith("/api/portfolio/build"):
                                return
                            console_errors.append(m.text)
                    page.on("console", _on_console)
                    page.on(
                        "request",
                        lambda req: posted_exec.append({"url": req.url, "body": req.post_data})
                        if req.method == "POST" and any(k in req.url for k in ("/api/runs", "/api/sweeps", "/api/wfa", "/api/backtest", "/api/portfolio/build", "/api/stress/"))
                        else None,
                    )

                    page.goto(url, wait_until="networkidle")
                    # Wait for initial default 1D SPY backtest to complete
                    for _ in range(60):
                        jobs0 = page.request.get(f"{url}/api/jobs").json()["jobs"]
                        if jobs0 and jobs0[0]["status"] in ("completed", "failed"):
                            break
                        page.wait_for_timeout(150)
                    assert jobs0[0]["status"] == "completed", jobs0[0]

                    # 1. Switch to 1h + next_bar_open + regular and run backtest
                    page.locator("#interval-select").select_option("1h")
                    page.locator("#execution-mode-select").select_option("next_bar_open")
                    page.locator('input[type="date"]').first.fill("2025-01-02")
                    page.locator('input[type="date"]').nth(1).fill("2025-04-30")
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.evaluate("window.__chartAxisText = []")
                    page.get_by_role("button", name="Run backtest").click()
                    j1h = _wait_new_terminal_job(page, url, seen)
                    assert j1h["status"] == "completed", j1h
                    det1h = page.request.get(f"{url}/api/jobs/{j1h['job_id']}").json()["result"]
                    assert det1h["metadata"]["interval"] == "1h"
                    assert det1h["metadata"]["annualization_factor"] == 1764.0
                    assert det1h["metadata"]["execution_mode"] == "next_bar_open"
                    timestamps = [point["timestamp"] for point in det1h["equity_curve"]]
                    dates = [point["date"] for point in det1h["equity_curve"]]
                    assert timestamps == sorted(set(timestamps)), "Intraday timestamps collide or are unsorted"
                    assert len(dates) == len(set(dates)) and all("T" in date and not date.startswith("1970") for date in dates)
                    # Exercise range buttons on intraday equity chart
                    for btn_lbl in ("1M", "3M", "1Y", "ALL"):
                        rb = page.get_by_role("button", name=btn_lbl, exact=True)
                        if rb.count() > 0:
                            rb.first.click()
                    scenarios["intraday_1h_backtest_and_ranges"] = {"passed": True, "bars": len(det1h["equity_curve"])}

                    # 2. Check TradeLogTable holding_bars/holding_hours, Price & trade signals canvas & RegimeBreakdownPanel bar units
                    page.get_by_role("tab", name="Trade log").click()
                    page.wait_for_timeout(150)
                    tbl_txt = page.locator("table.trade-table").first.inner_text()
                    assert det1h["trades"], "Fixture must produce trades to verify holding units"
                    assert all(t.get("holding_bars") is not None and t.get("holding_hours") is not None for t in det1h["trades"])
                    assert "Hold" in tbl_txt and "b (" in tbl_txt, tbl_txt[:400]
                    page.get_by_role("tab", name="Price & trade signals").click()
                    page.wait_for_timeout(300)
                    assert page.locator(".main-canvas canvas").count() >= 1
                    axis_labels = {}
                    # Equity uses its lower shared axis; price must not borrow labels from RSI/ML subcharts.
                    for owner, primary in (("Equity and drawdown charts", False), ("Detailed backtest workbench", True)):
                        page.wait_for_function("""([owner, primary]) => window.__chartAxisText.some(
                          draw => draw.owner === owner && draw.primary === primary && /\\d{2}:\\d{2}/.test(draw.text))""",
                                               arg=[owner, primary])
                        labels = page.evaluate("""([owner, primary]) => window.__chartAxisText.filter(
                          draw => draw.owner === owner && draw.primary === primary).map(draw => draw.text)""", [owner, primary])
                        assert not any("1970" in text for text in labels), (owner, labels)
                        axis_labels[owner] = sorted({text for text in labels if ":" in text})
                    page.get_by_role("tab", name="Regime breakdown").click()
                    page.wait_for_timeout(150)
                    reg_txt = page.locator(".main-canvas").inner_text()
                    assert "A = 1764" in reg_txt or "bars" in reg_txt.lower()
                    scenarios["trade_log_and_regime_bar_units"] = {"passed": True, "intraday_axis_labels": axis_labels}

                    # 3. Stress & Monte Carlo (bar_block_bootstrap + friction stress)
                    page.get_by_role("tab", name="Stress & Monte Carlo").click()
                    page.wait_for_timeout(150)
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Simulate", exact=True).click()
                    jmc = _wait_new_terminal_job(page, url, seen)
                    assert jmc["status"] == "completed", jmc
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Stress test", exact=True).click()
                    jfr = _wait_new_terminal_job(page, url, seen)
                    assert jfr["status"] == "completed", jfr
                    scenarios["stress_mc_and_friction_1h"] = {"passed": True}

                    # 4. Extended session switch on 1h
                    page.locator("#session-select").select_option("extended")
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run backtest").click()
                    jext = _wait_new_terminal_job(page, url, seen)
                    assert jext["status"] == "completed", jext
                    det_ext = page.request.get(f"{url}/api/jobs/{jext['job_id']}").json()["result"]
                    assert det_ext["metadata"]["annualization_factor"] == 4032.0
                    page.locator("#session-select").select_option("regular")
                    scenarios["extended_session_1h"] = {"passed": True, "annualization_factor": det_ext["metadata"]["annualization_factor"]}

                    # 5. 15m backtest
                    page.locator("#interval-select").select_option("15m")
                    page.locator('input[type="date"]').first.fill("2025-02-10")
                    page.locator('input[type="date"]').nth(1).fill("2025-03-14")
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run backtest").click()
                    j15m = _wait_new_terminal_job(page, url, seen)
                    assert j15m["status"] == "completed", j15m
                    assert page.request.get(f"{url}/api/jobs/{j15m['job_id']}").json()["result"]["metadata"]["interval"] == "15m"
                    scenarios["intraday_15m_backtest"] = {"passed": True}

                    # 6. 1W backtest
                    page.locator("#interval-select").select_option("1W")
                    page.locator('input[type="date"]').first.fill("2024-01-01")
                    page.locator('input[type="date"]').nth(1).fill("2025-06-30")
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run backtest").click()
                    j1w = _wait_new_terminal_job(page, url, seen)
                    assert j1w["status"] == "completed", j1w
                    assert page.request.get(f"{url}/api/jobs/{j1w['job_id']}").json()["result"]["metadata"]["interval"] == "1W"
                    scenarios["weekly_1w_backtest"] = {"passed": True}

                    # 7. Sweep & WFA derived launches preserve 1h + next_bar_open
                    page.locator("#interval-select").select_option("1h")
                    page.locator('input[type="date"]').first.fill("2025-01-02")
                    page.locator('input[type="date"]').nth(1).fill("2025-04-30")
                    page.get_by_role("button", name="Parameter sweep").click()
                    assert page.locator("#sweep-interval").input_value() == "1h"
                    assert page.locator("#sweep-exec").input_value() == "next_bar_open"
                    page.locator("#x-steps").fill("2")
                    page.locator("#y-steps").fill("2")
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run parameter sweep").click()
                    jsw = _wait_new_terminal_job(page, url, seen)
                    assert jsw["status"] == "completed", jsw
                    posts_pre_cell = len(posted_exec)
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.locator(".sweep-cell:not(:disabled)").first.click()
                    jcell = _wait_new_terminal_job(page, url, seen)
                    assert jcell["status"] == "completed", jcell
                    cell_post = json.loads(posted_exec[posts_pre_cell]["body"])
                    assert cell_post["interval"] == "1h" and cell_post["execution_mode"] == "next_bar_open", cell_post

                    page.get_by_role("button", name="Walk-forward").click()
                    assert page.locator("#wfa-interval").input_value() == "1h"
                    assert page.locator("#wfa-exec").input_value() == "next_bar_open"
                    page.locator("#wfa-folds").fill("3")
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Run walk-forward").click()
                    jwfa = _wait_new_terminal_job(page, url, seen)
                    assert jwfa["status"] == "completed", jwfa
                    posts_pre_fold = len(posted_exec)
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.locator("tr.sweep-row-click").first.click()
                    jfold = _wait_new_terminal_job(page, url, seen)
                    assert jfold["status"] == "completed", jfold
                    fold_post = json.loads(posted_exec[posts_pre_fold]["body"])
                    assert fold_post["interval"] == "1h" and fold_post["execution_mode"] == "next_bar_open", fold_post
                    scenarios["sweep_and_wfa_preserve_interval_and_exec"] = {"passed": True}

                    # 8. Seed AMEX:SPY 1D + COINBASE:BTCUSD 1h saved runs via API and test mixed-calendar PortfolioBuilderView
                    for _payload in (
                        {
                            "dataset_id": "AMEX:SPY",
                            "strategy": "MACrossover",
                            "interval": "1D",
                            "start_date": "2025-01-02",
                            "end_date": "2025-04-30",
                            "params": {"short_window": 5, "long_window": 15},
                        },
                        {
                            "dataset_id": "COINBASE:BTCUSD",
                            "strategy": "MACrossover",
                            "interval": "1h",
                            "start_date": "2025-01-02",
                            "end_date": "2025-04-30",
                            "params": {"short_window": 10, "long_window": 30},
                        },
                    ):
                        _resp = page.request.post(f"{url}/api/runs", data=_payload)
                        assert _resp.status == 200
                        _jid = _resp.json()["run_id"]
                        for _ in range(80):
                            st = page.request.get(f"{url}/api/jobs/{_jid}").json()
                            if st["status"] in ("completed", "failed"):
                                break
                            page.wait_for_timeout(150)
                        assert st["status"] == "completed", st
                    # Reload history via fresh navigation then open Portfolio tab
                    page.goto(url, wait_until="networkidle")
                    page.get_by_role("button", name="Portfolio").click()
                    page.wait_for_timeout(300)
                    # Uncheck pre-selected items and select SPY 1D (initial default run) + BTCUSD 1h
                    checkboxes = page.locator(".history-list input[type='checkbox']")
                    cnt = checkboxes.count()
                    for i in range(cnt):
                        if checkboxes.nth(i).is_checked():
                            checkboxes.nth(i).uncheck()
                    page.locator(".history-item").filter(has_text="BTCUSD").first.locator("input[type='checkbox']").check()
                    page.locator(".history-item").filter(has_text="SPY").filter(has_text="1D").first.locator("input[type='checkbox']").check()
                    page.locator("#port-align").select_option("union")
                    page.locator("#port-recon").select_option("daily_resample")
                    seen = {j["job_id"] for j in page.request.get(f"{url}/api/jobs").json()["jobs"]}
                    page.get_by_role("button", name="Build portfolio").click()
                    jp_ok = _wait_new_terminal_job(page, url, seen)
                    assert jp_ok["status"] == "completed", jp_ok
                    p_txt = page.locator(".main-canvas").inner_text()
                    assert "A=365" in p_txt and "mixed calendars" in p_txt.lower(), p_txt[:400]
                    portfolio_payload = json.loads(next(post["body"] for post in reversed(posted_exec)
                                                        if "/api/portfolio/build" in post["url"]))
                    assert len(portfolio_payload["run_ids"]) == len(set(portfolio_payload["run_ids"])) == 2
                    duplicate = {**portfolio_payload, "run_ids": [portfolio_payload["run_ids"][0]] * 2}
                    duplicate_response = page.request.post(f"{url}/api/portfolio/build", data=duplicate)
                    assert duplicate_response.status == 422, duplicate_response.text()
                    assert "Duplicate run_ids" in duplicate_response.text()

                    # SPY hourly bars start on :30 and BTC on :00, so no timestamps overlap.
                    page.locator(".history-item").filter(has_text="SPY").filter(has_text="1D").first.locator("input[type='checkbox']").uncheck()
                    page.locator(".history-item").filter(has_text="SPY").filter(has_text="1h").first.locator("input[type='checkbox']").check()
                    page.locator("#port-align").select_option("intersection")
                    page.locator("#port-recon").select_option("exact_timestamp_intersection")
                    expected_rejection = True
                    with page.expect_response("**/api/portfolio/build") as response:
                        page.get_by_role("button", name="Build portfolio").click()
                    assert response.value.status == 422, response.value.status
                    page.locator(".validation-banner").wait_for(state="visible", timeout=5000)
                    expected_rejection = False
                    scenarios["mixed_calendar_portfolio_reconciliation"] = {"passed": True, "offset_status": response.value.status,
                                                                            "duplicate_status": duplicate_response.status}

                    # 9. HistoryCompareView overlaying 1h + 1D runs
                    page.get_by_role("button", name="History").click()
                    page.wait_for_timeout(300)
                    h_boxes = page.locator(".history-list input[type='checkbox']")
                    for i in range(h_boxes.count()):
                        if h_boxes.nth(i).is_checked():
                            h_boxes.nth(i).uncheck()
                    page.locator(".history-item").filter(has_text="1h").first.locator("input[type='checkbox']").check()
                    page.locator(".history-item").filter(has_text="1D").first.locator("input[type='checkbox']").check()
                    page.wait_for_timeout(400)
                    assert page.locator(".chart-container canvas").count() >= 1
                    scenarios["history_compare_mixed_interval_overlay"] = {"passed": True}
                    ctx.close()
                finally:
                    browser.close()
        finally:
            server.should_exit = True
            thread.join(timeout=5)
            jm = getattr(fastapi_app.state, "job_manager", None)
            if jm is not None:
                jm.shutdown(wait=True)
            st_store = getattr(fastapi_app.state, "history_store", None)
            if st_store is not None:
                st_store.close()

    scenarios_passed = sorted(k for k, v in scenarios.items() if v.get("passed"))
    all_ok = len(scenarios_passed) == 9 and not page_errors and not console_errors
    out = {
        "candidate_commit": cand_sha,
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
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
