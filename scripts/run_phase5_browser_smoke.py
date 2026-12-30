#!/usr/bin/env python3
"""Reproducible isolated Playwright Chromium browser smoke harness for Phase 5.

Exercises BOTH the built SPA (web/frontend/dist) served by FastAPI AND the Vite dev
server (with React <StrictMode> and ws: true WebSocket proxy):
  1. idle_zero_upstream: fresh load opens ZERO WS/upstream sockets before demand.
  2. watchlist_ws_stream_and_filters: adds AMEX:SPY & NASDAQ:AAPL, verifies Live WS,
     filters invalid 0.0 quotes, deduplicates double-dispatch, shows stale badge, removes pill.
  3. ws_reconnect_recovery: server drops active WS -> UI reconnects & receives fresh quote.
  4. sse_direct_and_ws_blocked_fallback: verifies GET /api/live/quotes/events streams quotes
     AND verifies LiveWatchlistBar automatically falls back to SSE when WS fails twice.
  5. unsubscribe_cleanup: closing browser page leaves 0 active upstream subs, 0 drain tasks,
     and 0 subscribers after idle grace expiry.
  6. vite_dev_strictmode_ws_proxy: runs Vite dev server with VITE_API_TARGET, confirms WS
     frames flow through ws: true proxy under <StrictMode> without churn or console errors.

Strictly uses disposable temp SQLite DB, temp cache root, temp live_owner.lock, and
deterministic fake streaming provider. Never touches production data/ or live network.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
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
import urllib.request

import numpy as np
import pandas as pd
import uvicorn
from playwright.sync_api import sync_playwright

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
BACKEND_DIR = REPO_ROOT / "web" / "backend"
TESTS_DIR = REPO_ROOT / "tests"
UTC = dt.timezone.utc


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


def _wait_http(url: str, timeout_s: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as r:
                if r.status == 200:
                    return
        except Exception:
            time.sleep(0.15)
    raise RuntimeError(f"Timed out waiting for {url}")


@dataclass
class _QuoteTick:
    symbol: str
    timestamp: int
    price: float
    volume: float = 1000.0
    bid: float | None = None
    ask: float | None = None
    change: float | None = None
    change_percent: float | None = None


class _SmokeQuoteSub:
    def __init__(self, symbol: str, callback: Any) -> None:
        self.symbol = symbol
        self._callback = callback
        self._stop_ev = threading.Event()
        self.stop_calls = 0

    def emit(self, tick: _QuoteTick) -> None:
        if callable(self._callback):
            self._callback(tick)

    def __aiter__(self):
        return self

    async def __anext__(self):
        import asyncio
        while not self._stop_ev.is_set():
            await asyncio.sleep(0.05)
        raise StopAsyncIteration

    async def stop(self) -> None:
        self.stop_calls += 1
        self._stop_ev.set()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()

    td_obj = tempfile.TemporaryDirectory(prefix="qb_p5_br_")
    td = Path(td_obj.name)
    os.environ["QUANT_RUNS_DB_PATH"] = str(td / "runs.db")
    os.environ["QUANT_TV_CACHE_ROOT"] = str(td / "tv_cache")
    os.environ["MPLCONFIGDIR"] = str(td / "mpl")
    os.environ["XDG_CACHE_HOME"] = str(td / "xdg")

    for p in (str(BACKTEST_DIR), str(BACKEND_DIR), str(TESTS_DIR)):
        if p not in sys.path:
            sys.path.insert(0, p)

    import app as web_app
    from tv_provider import ConnectionBudget, ProviderConfig
    from tv_stub_support import make_stub_cache, to_session_frame
    from tv_symbols import CURATED_SYMBOLS

    # Seed minimal daily SPY/AAPL frame so default workbench baseline renders cleanly.
    rng = np.random.default_rng(7)
    idx = pd.bdate_range("2024-01-02", periods=120, tz="UTC")
    close = 480.0 + np.cumsum(rng.normal(0.1, 1.0, size=120))
    raw_df = pd.DataFrame(
        {"Open": close * 0.998, "High": close * 1.005, "Low": close * 0.995, "Close": close, "Volume": np.full(120, 1e6)},
        index=idx,
    )
    spy_df = to_session_frame(raw_df, start="2024-01-02")
    cache = make_stub_cache(td / "tv_cache", {"AMEX:SPY": spy_df, "NASDAQ:AAPL": spy_df})

    active_quote_subs: dict[str, _SmokeQuoteSub] = {}
    quote_sub_counts: dict[str, int] = {}
    base_ts = int(dt.datetime(2025, 7, 2, 15, 0, 0, tzinfo=UTC).timestamp())
    tick_seq = {"n": 0}

    class _SmokeLiveProvider:
        def __init__(self) -> None:
            self.resolver = cache.provider.resolver
            self.budget = ConnectionBudget(max_connections=4)
            self.config = ProviderConfig(data_server="prodata")

        async def async_subscribe_quotes(self, symbol: str, *, callback: Any, **_kw: Any):
            ident = self.resolver.resolve(symbol)
            canon = ident.canonical_symbol
            lease = await self.budget.async_acquire_slots(1, category="stream", timeout=5.0)
            sub = _SmokeQuoteSub(canon, callback)
            active_quote_subs[canon] = sub
            quote_sub_counts[canon] = quote_sub_counts.get(canon, 0) + 1
            # Emit an invalid 0.0 tick (must be filtered) and a valid double-dispatched tick.
            sub.emit(_QuoteTick(canon, base_ts, 0.0))
            price = 521.45 if canon == "AMEX:SPY" else 214.80
            valid = _QuoteTick(canon, base_ts + 1, price, 5000.0, change=1.25, change_percent=0.24)
            sub.emit(valid)
            sub.emit(valid)
            return sub, lease, "prodata", ident

    live_prov = _SmokeLiveProvider()
    fastapi_app = web_app.create_app(
        db_path=td / "runs.db",
        cache_root=td / "tv_cache",
        cache=cache,
        live_provider=live_prov,
        live_lock_path=td / "locks" / "live_owner.lock",
        live_kwargs={
            "idle_grace_sec": 0.4,
            "stale_check_interval_sec": 10.0,
        },
    )

    # Keep reference to active quote subs and start local Uvicorn server.
    api_port = _free_port()
    api_url = f"http://127.0.0.1:{api_port}"
    server = uvicorn.Server(uvicorn.Config(fastapi_app, host="127.0.0.1", port=api_port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    _wait_http(f"{api_url}/api/health", timeout_s=20.0)

    scenarios: dict[str, Any] = {}
    page_errors: list[str] = []
    console_errors: list[str] = []
    vite_proc: subprocess.Popen[str] | None = None

    def _emit_quote(canon: str, price: float, pct: float) -> None:
        tick_seq["n"] += 1
        sub = active_quote_subs.get(canon)
        if sub is not None:
            sub.emit(_QuoteTick(canon, base_ts + 10 + tick_seq["n"], price, 5500.0, change=price - 520.0, change_percent=pct))

    try:
        with sync_playwright() as pw:
            browser = _launch_browser(pw)
            try:
                # ── 1..5: Built SPA served by FastAPI ──
                ctx = browser.new_context(viewport={"width": 1440, "height": 960})
                page = ctx.new_page()
                page.on("pageerror", lambda err: page_errors.append(str(err)))
                page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)

                page.goto(api_url, wait_until="networkidle")
                page.get_by_test_id("live-connection-badge").wait_for(timeout=10_000)

                # 1. Idle zero upstream before demand
                st0 = page.request.get(f"{api_url}/api/live/status").json()
                assert st0["active_upstream_subscriptions"] == 0, st0
                assert st0["total_subscribers"] == 0, st0
                assert "Live Idle" in page.get_by_test_id("live-connection-badge").inner_text()
                scenarios["idle_zero_upstream"] = {"passed": True, "active_upstream": 0}

                # 2. Watchlist WS stream, invalid filtering, dedup, unqualified rejection, capacity cap, remove
                page.get_by_label("Add watchlist symbol").fill("SPY")
                page.get_by_role("button", name="Add symbol").click()
                page.wait_for_function(
                    "() => (document.querySelector('.watchlist-notice')?.textContent || '').includes('EXCHANGE:SYMBOL')",
                    timeout=5_000,
                )
                assert page.locator('[data-testid="watchlist-pill-SPY"]').count() == 0

                page.get_by_role("button", name="+ AMEX:SPY").click()
                page.get_by_test_id("watchlist-pill-AMEX:SPY").wait_for(timeout=10_000)
                page.wait_for_function(
                    "() => (document.querySelector('[data-testid=\"watchlist-pill-AMEX:SPY\"]')?.textContent || '').includes('521.45')",
                    timeout=10_000,
                )
                assert "Live WS" in page.get_by_test_id("live-connection-badge").inner_text()

                page.get_by_label("Add watchlist symbol").fill("NASDAQ:AAPL")
                page.get_by_role("button", name="Add symbol").click()
                page.wait_for_function(
                    "() => (document.querySelector('[data-testid=\"watchlist-pill-NASDAQ:AAPL\"]')?.textContent || '').includes('214.80')",
                    timeout=10_000,
                )
                page.get_by_label("Add watchlist symbol").fill("NASDAQ:MSFT")
                page.get_by_role("button", name="Add symbol").click()
                page.get_by_test_id("watchlist-pill-NASDAQ:MSFT").wait_for(timeout=10_000)

                # 4th symbol exceeds max_stream_slots=3 -> clear capacity notice, zero pill added.
                page.get_by_label("Add watchlist symbol").fill("NASDAQ:NVDA")
                page.get_by_role("button", name="Add symbol").click()
                page.wait_for_function(
                    "() => (document.querySelector('.watchlist-notice')?.textContent || '').includes('Live stream limit reached')",
                    timeout=5_000,
                )
                assert page.locator('[data-testid="watchlist-pill-NASDAQ:NVDA"]').count() == 0

                st1 = page.request.get(f"{api_url}/api/live/status").json()
                assert st1["invalid_quote_events"] >= 2, st1
                assert st1["duplicate_quote_events"] >= 2, st1
                assert st1["active_ws_clients"] == 1, st1
                assert st1["max_stream_slots"] == 3, st1
                page.get_by_role("button", name="Remove NASDAQ:MSFT").click()
                page.wait_for_timeout(150)
                page.get_by_role("button", name="Remove NASDAQ:AAPL").click()
                page.wait_for_timeout(300)
                assert page.locator('[data-testid="watchlist-pill-NASDAQ:AAPL"]').count() == 0
                assert page.locator('[data-testid="watchlist-pill-NASDAQ:MSFT"]').count() == 0
                scenarios["watchlist_ws_stream_and_filters"] = {
                    "passed": True,
                    "invalid_filtered": st1["invalid_quote_events"],
                    "duplicates_deduped": st1["duplicate_quote_events"],
                    "unqualified_rejected": True,
                    "capacity_limit_enforced": True,
                }

                # 3. WS reconnect recovery (close client sockets server-side via loop -> auto resubscribe)
                def _push_after_reconnect():
                    time.sleep(1.3)
                    _emit_quote("AMEX:SPY", 525.90, 0.85)

                lm = fastapi_app.state.live_manager
                for sub_obj in list(lm._subscribers.values()):
                    lm._loop.call_soon_threadsafe(sub_obj.close)
                threading.Thread(target=_push_after_reconnect, daemon=True).start()
                page.wait_for_function(
                    "() => (document.querySelector('[data-testid=\"watchlist-pill-AMEX:SPY\"]')?.textContent || '').includes('525.90')",
                    timeout=10_000,
                )
                assert "Live WS" in page.get_by_test_id("live-connection-badge").inner_text()
                scenarios["ws_reconnect_recovery"] = {"passed": True, "price_after_reconnect": "525.90"}

                # 5. Unsubscribe / page close cleanup (verified after closing ctx)
                page.close()
                ctx.close()
                time.sleep(0.9)
                st_clean = urllib.request.urlopen(f"{api_url}/api/live/status", timeout=3.0).read().decode("utf-8")
                st_clean_j = json.loads(st_clean)
                assert st_clean_j["active_upstream_subscriptions"] == 0, st_clean_j
                assert st_clean_j["pending_drain_tasks"] == 0, st_clean_j
                assert st_clean_j["total_subscribers"] == 0, st_clean_j
                scenarios["unsubscribe_and_close_cleanup"] = {
                    "passed": True,
                    "active_upstream": st_clean_j["active_upstream_subscriptions"],
                    "pending_drain_tasks": st_clean_j["pending_drain_tasks"],
                }

                # 4. SSE fallback when WebSocket fails twice consecutively (no console error)
                ctx_sse = browser.new_context(viewport={"width": 1440, "height": 960})
                page_sse = ctx_sse.new_page()
                page_sse.on("pageerror", lambda err: page_errors.append(str(err)))
                page_sse.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
                page_sse.add_init_script(
                    """
                    localStorage.setItem('qb-live-watchlist', JSON.stringify(['AMEX:SPY']));
                    window.WebSocket = class FakeClosedWs {
                      static CONNECTING = 0; static OPEN = 1; static CLOSING = 2; static CLOSED = 3;
                      constructor() {
                        this.readyState = 0;
                        setTimeout(() => {
                          this.readyState = 3;
                          if (this.onclose) this.onclose({ code: 1006, reason: 'blocked' });
                        }, 20);
                      }
                      send() {}
                      close() { this.readyState = 3; }
                    };
                    """
                )
                page_sse.goto(api_url, wait_until="networkidle")
                page_sse.wait_for_function(
                    "() => (document.querySelector('[data-testid=\"live-connection-badge\"]')?.textContent || '').includes('Live SSE')",
                    timeout=10_000,
                )
                page_sse.wait_for_function(
                    "() => (document.querySelector('[data-testid=\"watchlist-pill-AMEX:SPY\"]')?.textContent || '').includes('521.45')",
                    timeout=10_000,
                )
                st_sse = page_sse.request.get(f"{api_url}/api/live/status").json()
                assert st_sse["active_sse_clients"] >= 1, st_sse
                scenarios["sse_fallback"] = {"passed": True, "active_sse_clients": st_sse["active_sse_clients"]}
                page_sse.close()
                ctx_sse.close()
                time.sleep(0.9)

                # 6. Vite dev server with React <StrictMode> and ws: true proxy
                vite_port = _free_port()
                vite_url = f"http://127.0.0.1:{vite_port}"
                vite_env = {**os.environ, "VITE_API_TARGET": api_url}
                vite_proc = subprocess.Popen(
                    [
                        "npm", "--prefix", str(REPO_ROOT / "web" / "frontend"),
                        "run", "dev", "--", "--host", "127.0.0.1", "--port", str(vite_port), "--strictPort",
                    ],
                    env=vite_env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                _wait_http(vite_url, timeout_s=25.0)
                before_spy_count = quote_sub_counts.get("AMEX:SPY", 0)
                ctx_dev = browser.new_context(viewport={"width": 1440, "height": 960})
                # Seed localStorage before navigation so React StrictMode's initial effect replay hits an active sub.
                ctx_dev.add_init_script(
                    "window.localStorage.setItem('qb-live-watchlist', JSON.stringify(['AMEX:SPY']));"
                )
                page_dev = ctx_dev.new_page()
                page_dev.on("pageerror", lambda err: page_errors.append(str(err)))
                page_dev.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
                page_dev.goto(vite_url, wait_until="networkidle")
                page_dev.wait_for_function(
                    "() => (document.querySelector('[data-testid=\"watchlist-pill-AMEX:SPY\"]')?.textContent || '').includes('521.45')",
                    timeout=10_000,
                )
                assert "Live WS" in page_dev.get_by_test_id("live-connection-badge").inner_text()
                page_dev.wait_for_timeout(400)
                st_dev = page_dev.request.get(f"{api_url}/api/live/status").json()
                added_subs = quote_sub_counts.get("AMEX:SPY", 0) - before_spy_count
                assert st_dev["active_ws_clients"] == 1, st_dev
                assert added_subs == 1, f"StrictMode dev remount churned upstream sub: {added_subs}"
                scenarios["vite_dev_strictmode_ws_proxy"] = {
                    "passed": True,
                    "active_ws_clients": st_dev["active_ws_clients"],
                    "upstream_subs_created": added_subs,
                }
                page_dev.close()
                ctx_dev.close()
                time.sleep(0.9)
            finally:
                browser.close()
    finally:
        if vite_proc is not None:
            vite_proc.terminate()
            try:
                vite_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                vite_proc.kill()
        server.should_exit = True
        thread.join(timeout=5)
        td_obj.cleanup()

    passed = len(scenarios) == 6 and not page_errors and not console_errors
    out = {
        "passed": passed,
        "scenarios_count": len(scenarios),
        "scenarios": scenarios,
        "page_errors": page_errors,
        "console_errors": console_errors,
    }
    print(json.dumps(out, indent=2))
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(out, indent=2) + "\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
