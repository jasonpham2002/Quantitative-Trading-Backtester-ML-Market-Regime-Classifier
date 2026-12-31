#!/usr/bin/env python3
"""Phase 7 browser acceptance: existing real historical gates + missing UI/live gates.

Run with .venv-tv-migration/bin/python tests/e2e_browser/test_workbench_browser.py
--json-out PATH. All storage is disposable. Market data is synthetic; built-SPA
and Vite/StrictMode runs are independent, with real loopback REST/WS and a real
process restart. A failed or missing subcheck never counts as scenario coverage.
"""
from __future__ import annotations

import argparse
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import traceback
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from playwright.sync_api import expect, sync_playwright
from run_phase5_browser_smoke import _free_port, _launch_browser, _wait_http
from run_phase6_browser_smoke import _open_page, _session

INSTRUMENT = """
(() => {
  const state = window.__acceptance = {sockets:[], sent:[], received:[], drawn:[]};
  const Native = window.WebSocket;
  window.WebSocket = class extends Native {
    constructor(...args) {
      super(...args);
      if (String(args[0]).includes('/api/live/ws')) {
        state.sockets.push(this);
        this.addEventListener('message', event => state.received.push(JSON.parse(event.data)));
      }
    }
    send(data) {
      if (this.url.includes('/api/live/ws')) state.sent.push(JSON.parse(data));
      return super.send(data);
    }
  };
  const nativeFillText = CanvasRenderingContext2D.prototype.fillText;
  CanvasRenderingContext2D.prototype.fillText = function(text, ...args) {
    state.drawn.push({text:String(text), region:this.canvas.closest('[aria-label]')?.getAttribute('aria-label')});
    return nativeFillText.call(this, text, ...args);
  };
})();
"""


def _record(results, key, work):
    try:
        detail = work() or {}
        results[key] = dict(passed=True, **detail)
        print(f"PASS {key}", flush=True)
    except Exception as exc:
        results[key] = dict(passed=False, failure=f"{type(exc).__name__}: {exc}", traceback=traceback.format_exc())
        print(f"FAIL {key}: {type(exc).__name__}: {exc}", flush=True)


def _stop(process):
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def _offline_context(browser, errors, expected_errors, outage):
    context = browser.new_context(viewport=dict(width=1560, height=1100), accept_downloads=True)
    context.route("**/*", lambda route: route.continue_() if urlparse(route.request.url).hostname in {"localhost", "127.0.0.1"}
                  else route.fulfill(status=200, body=""))
    context.add_init_script(INSTRUMENT)
    page = context.new_page()
    page.on("pageerror", lambda error: errors.append(str(error)))
    def console(message):
        if message.type != "error":
            return
        expected = outage[0] and (("WebSocket connection" in message.text and "/api/live/ws" in message.text)
                                  or "ERR_INCOMPLETE_CHUNKED_ENCODING" in message.text)
        (expected_errors if expected else errors).append(message.text)
    context.on("console", console)
    return context, page


def _post(page, api, path, payload=None):
    response = page.request.post(api + path, data=payload or {})
    assert response.ok, (path, response.status, response.text())
    return response.json()


def _status(page, api):
    return page.request.get(api + "/__test/status").json()


def _wait(page, work, *, timeout=10):
    deadline = time.monotonic() + timeout
    result = None
    while time.monotonic() < deadline:
        result = work()
        if result:
            return result
        page.wait_for_timeout(100)
    raise AssertionError(f"Condition not reached in {timeout}s; last result={result!r}")


def _contracts(browser, url):
    """DOM/request contracts supplement, rather than replace, real historical gates."""
    results, errors, captured = {}, [], {}
    sessions = {"restored": _session()}
    context, page = _open_page(browser, url, sessions, captured, errors)
    page.set_default_timeout(5000)
    try:
        def symbols():
            def route_search(route):
                route.fulfill(json=dict(results=[dict(canonical_symbol=symbol, provider_symbol="SPY",
                                                       provider_exchange=symbol.split(":")[0], display_exchange="NYSE Arca",
                                                       instrument_type="fund", asset_class="etf", quote_currency="USD")
                                                 for symbol in ("AMEX:SPY", "LSE:SPY")]))
            page.route("**/api/symbols/search?*", route_search)
            search = page.get_by_role("combobox", name="Search TradingView symbols or legacy datasets", exact=True)
            search.fill("SPY")
            remote = page.get_by_role("option").filter(has_text="NYSE Arca").filter(has_text="AMEX:SPY")
            expect(remote).to_be_visible()
            assert "USD" in remote.inner_text(), "Symbol autocomplete omits quote currency"
            # Submit an unresolved ticker and require structured choices, never an inferred exchange.
            attempts = []
            def reject_ambiguous(route):
                attempts.append(route.request.post_data_json)
                route.fulfill(status=422, json=dict(detail=dict(
                    message="Ambiguous symbol SPY", candidates=[dict(canonical_symbol=s, provider_symbol="SPY",
                        provider_exchange=s.split(":")[0], asset_class="etf", quote_currency="USD") for s in ("AMEX:SPY", "LSE:SPY")] + [
                            dict(canonical_symbol="COINBASE:BTCUSD", provider_symbol="BTCUSD",
                                 provider_exchange="COINBASE", asset_class="crypto", instrument_type=kind)
                            for kind in ("spot", "futures")])))
            page.route("**/api/runs", reject_ambiguous)
            search.press("Enter")
            assert not attempts, "Typing or selecting an unresolved symbol automatically submitted a run"
            with page.expect_response(lambda r: urlparse(r.url).path == "/api/runs" and r.status == 422):
                page.get_by_role("button", name="Run backtest", exact=True).click()
            expect(page.get_by_role("button", name="Run backtest", exact=True)).to_be_enabled()
            expect(page.get_by_role("option").filter(has_text="LSE:SPY").first).to_be_visible()
            page.wait_for_timeout(300)
            for kind in ("spot", "futures"):
                expect(page.get_by_role("option").filter(has_text="COINBASE:BTCUSD").filter(has_text=kind)).to_be_disabled()
            assert len(attempts) == 1 and attempts[0]["dataset_id"] == "SPY", attempts
            # The intentionally rejected POST is the only expected browser HTTP error here.
            expected = "Failed to load resource: the server responded with a status of 422 (Unprocessable Entity)"
            if expected in errors:
                errors.remove(expected)
            page.unroute("**/api/runs")
            before_selection = len(captured.get("/api/runs", []))
            page.get_by_role("option").filter(has_text="LSE:SPY").first.click()
            expect(page.get_by_role("listbox")).not_to_be_visible()
            page.wait_for_timeout(300)
            assert len(captured.get("/api/runs", [])) == before_selection, "Candidate selection automatically submitted a run"
            with page.expect_response(lambda r: urlparse(r.url).path == "/api/runs" and r.request.method == "POST"):
                page.get_by_role("button", name="Run backtest", exact=True).click()
            assert captured["/api/runs"][-1]["dataset_id"] == "LSE:SPY"
            expect(page.get_by_role("button", name="Run backtest", exact=True)).to_be_enabled()
            page.unroute("**/api/symbols/search?*")
            return dict(exchange_and_currency=True, unresolved_candidates=True, automatic_submissions=0)
        _record(results, "1_symbol_ambiguity", symbols)
        page.unroute("**/api/runs")
        page.unroute("**/api/symbols/search?*")
        page.locator("#symbol-search-input").fill("AMEX:SPY")
        page.locator("#symbol-search-input").press("Enter")

        def selectors():
            matrix = []
            for interval in ("1m", "5m", "15m", "1h", "4h", "1D", "1W"):
                for adjustment in ("dividends", "splits", "unadjusted"):
                    page.locator("#interval-select").select_option(interval)
                    page.locator("#adjustment-select").select_option(adjustment)
                    with page.expect_response(lambda r: urlparse(r.url).path == "/api/runs" and r.request.method == "POST"):
                        page.get_by_role("button", name="Run backtest", exact=True).click()
                    body = captured["/api/runs"][-1]
                    assert (body["interval"], body["adjustment"]) == (interval, adjustment), body
                    expect(page.get_by_role("button", name="Run backtest", exact=True)).to_be_enabled()
                    matrix.append([interval, adjustment])
            search = page.locator("#symbol-search-input")
            page.locator("#adjustment-select").select_option("dividends")
            search.fill("BTCUSD")
            page.get_by_role("option").filter(has_text="COINBASE:BTCUSD").click()
            expect(page.get_by_label("Crypto adjustment", exact=True)).to_be_visible()
            expect(page.get_by_label("Crypto adjustment", exact=True)).to_contain_text("automatically uses unadjusted")
            expect(page.get_by_role("listbox")).not_to_be_visible()
            search.fill("AMEX:SPY")
            search.press("Enter")
            return dict(request_matrix=matrix, crypto_unadjusted=True)
        _record(results, "2_interval_adjustment_matrix", selectors)

        def session_types():
            tested = []
            for session_type in ("regular", "extended", "premarket", "postmarket"):
                page.locator("#session-select").select_option(session_type)
                with page.expect_response(lambda r: urlparse(r.url).path == "/api/runs" and r.request.method == "POST"):
                    page.get_by_role("button", name="Run backtest", exact=True).click()
                assert captured["/api/runs"][-1]["session_type"] == session_type
                expect(page.get_by_role("button", name="Run backtest", exact=True)).to_be_enabled()
                page.get_by_role("button", name="Live & Paper", exact=True).click()
                with page.expect_response(lambda r: urlparse(r.url).path == "/api/paper/sessions" and r.request.method == "POST"):
                    page.get_by_role("button", name="Start paper session", exact=True).click()
                assert captured["/api/paper/sessions"][-1]["session_type"] == session_type
                expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
                page.get_by_role("button", name="Backtest", exact=True).click()
                tested.append(session_type)
            return dict(backtest_and_paper=tested)
        _record(results, "3_session_types", session_types)

        def incomplete():
            for drop in (False, True):
                page.locator("#drop-incomplete-toggle").set_checked(drop)
                with page.expect_response(lambda r: urlparse(r.url).path == "/api/runs" and r.request.method == "POST"):
                    page.get_by_role("button", name="Run backtest", exact=True).click()
                assert captured["/api/runs"][-1]["drop_incomplete_last_bar"] is drop
                expect(page.get_by_role("button", name="Run backtest", exact=True)).to_be_enabled()
                if not drop:
                    assert "provisional" in page.locator("aside").inner_text().lower(), "Missing provisional-bar warning"
        _record(results, "4_incomplete_toggle", incomplete)

        def historical_disclosures():
            page.evaluate("""window.__historicalResult.metadata.data_provenance = {
              provider:'tradingview',canonical_symbol:'AMEX:SPY',feed_delay_sec:900,
              effective_adjustment_public:'splits',requested_session_type:'regular',
              warnings:['Corporate-action revision; incomplete coverage'],
              coverage_report:{decision:'WARN',issues:[{code:'MISSING_BARS',message:'Incomplete coverage'}]}
            }""")
            with page.expect_response(lambda r: urlparse(r.url).path == "/api/runs" and r.request.method == "POST"):
                page.get_by_role("button", name="Run backtest", exact=True).click()
            provenance = page.get_by_label("Data provenance", exact=True)
            expect(provenance).to_contain_text("Corporate-action revision; incomplete coverage")
            expect(provenance).to_contain_text("Synthetic delayed feed")
            expect(page.locator("header [title]").filter(has=page.get_by_text("Source", exact=True))).to_have_attribute("title", re.compile("Synthetic delayed feed"))
            page.route("**/api/runs", lambda route: route.fulfill(status=422, json=dict(detail="Coverage rejected: MISSING_BARS")))
            with page.expect_response(lambda r: urlparse(r.url).path == "/api/runs" and r.status == 422):
                page.get_by_role("button", name="Run backtest", exact=True).click()
            expect(page.get_by_role("alert").filter(has_text="Coverage rejected: MISSING_BARS")).to_be_visible()
            expected = "Failed to load resource: the server responded with a status of 422 (Unprocessable Entity)"
            if expected in errors:
                errors.remove(expected)
            page.unroute("**/api/runs")
        _record(results, "14_historical_disclosures", historical_disclosures)
        page.unroute("**/api/runs")

        def propagation():
            page.locator("#interval-select").select_option("1h")
            page.locator("#session-select").select_option("extended")
            page.locator("#adjustment-select").select_option("splits")
            page.locator("#execution-mode-select").select_option("next_bar_open")
            for nav, button, endpoint in (("Parameter sweep", "Run parameter sweep", "/api/sweeps"),
                                          ("Walk-forward", "Run walk-forward", "/api/wfa")):
                page.get_by_role("button", name=nav, exact=True).click()
                with page.expect_response(lambda r: urlparse(r.url).path == endpoint and r.request.method == "POST"):
                    page.get_by_role("button", name=button, exact=True).click()
                body = captured[endpoint][-1]
                for field, value in dict(interval="1h", session_type="extended", adjustment="splits",
                                          execution_mode="next_bar_open", lookback_mode="bar_native").items():
                    assert body[field] == value, body
            return dict(fields=["interval", "session_type", "adjustment", "execution_mode", "lookback_mode"])
        _record(results, "6_sweep_wfa_all_fields", propagation)
    finally:
        context.close()
    return dict(checks=results, errors=errors, passed=all(x["passed"] for x in results.values()) and not errors)


class _Backend:
    def __init__(self, root, env):
        self.root, self.env = root, env
        self.port = _free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.process = None
        self.log = (root / "backend.log").open("a")

    def start(self):
        self.process = subprocess.Popen([sys.executable, str(Path(__file__).with_name("offline_live_server.py")),
                                         "--root", str(self.root), "--port", str(self.port)],
                                        cwd=ROOT, env=self.env, stdout=self.log, stderr=subprocess.STDOUT)
        _wait_http(self.url + "/api/health", timeout_s=45)

    def close(self):
        _stop(self.process)
        self.log.close()


def _live(browser, backend, url, mode, output):
    results, errors, expected_errors, outage = {}, [], [], [False]
    context, page = _offline_context(browser, errors, expected_errors, outage)
    page.set_default_timeout(10000)
    api = backend.url
    sid = None
    try:
        page.goto(url, wait_until="networkidle")
        assert _status(page, api)["live"]["active_upstream_subscriptions"] == 0
        def real_ambiguity():
            search = page.locator("#symbol-search-input")
            search.fill("SPY")
            search.press("Enter")
            page.get_by_role("button", name="Run backtest", exact=True).click()
            choices = page.get_by_role("listbox", name="Ambiguous symbol candidates", exact=True)
            expect(choices).to_be_visible(timeout=30000)
            expect(choices).to_contain_text("LSE:SPY")
            choices.get_by_role("option").filter(has_text="AMEX:SPY").click()
            expect(choices).not_to_be_visible()
            return dict(transport="real REST/job/SSE", structured_candidates=True)
        _record(results, "1_real_backend_ambiguity", real_ambiguity)
        page.get_by_role("button", name="Live & Paper", exact=True).click()
        page.locator("#interval-select").select_option("1m")
        page.get_by_label("Session label", exact=True).fill(mode + " acceptance")
        with page.expect_response(lambda r: urlparse(r.url).path == "/api/paper/sessions" and r.request.method == "POST") as response:
            page.get_by_role("button", name="Start paper session", exact=True).click()
        session = response.value.json()
        sid = session["session_id"]
        assert session["status"] == "RUNNING", session
        expect(page.get_by_test_id("paper-transport")).to_have_text("Live WS")

        def detail():
            return page.request.get(api + f"/api/paper/sessions/{sid}").json()

        def quote(symbol, price, timestamp, duplicate=False):
            return _post(page, api, "/__test/emit", dict(kind="quote", clock=timestamp, duplicate=duplicate,
                         event=dict(symbol=symbol, price=price, timestamp=timestamp, timestamp_trusted=True, volume=1000)))

        def live_bar(timestamp, price, clock):
            _post(page, api, "/__test/emit", dict(kind="bar", clock=clock,
                  event=dict(symbol="AMEX:SPY", timestamp=timestamp, open=price, high=price+1,
                             low=price-1, close=price, volume=100)))

        def watchlist():
            page.get_by_role("button", name="+ AMEX:SPY", exact=True).click()
            _wait(page, lambda: any(frame.get("action") == "subscribe_quotes" for frame in page.evaluate("window.__acceptance.sent")))
            now = int(_status(page, api)["clock"]) + 1
            quote("AMEX:SPY", 0, now)
            quote("AMEX:SPY", 123.45, now+1, duplicate=True)
            expect(page.get_by_test_id("watchlist-pill-AMEX:SPY")).to_contain_text("123.45")
            received = page.evaluate("window.__acceptance.received.filter(f=>f.type==='quote'&&f.price===123.45)")
            assert len(received) == 1, received
            assert _status(page, api)["live"]["active_ws_clients"] == 1
            page.get_by_role("button", name="Remove AMEX:SPY", exact=True).click()
            _wait(page, lambda: any(f.get("action") == "unsubscribe_quotes" for f in page.evaluate("window.__acceptance.sent")))
            stats = _status(page, api)["live"]
            assert stats["invalid_quote_events"] >= 1 and stats["duplicate_quote_events"] >= 1, stats
            return dict(single_ws=True, invalid_filtered=True, duplicate_deliveries=0)
        _record(results, "8_live_watchlist", watchlist)

        def reconnect():
            page.get_by_role("button", name="+ AMEX:SPY", exact=True).click()
            before = len(page.evaluate("window.__acceptance.sent.filter(f=>f.action==='subscribe_paper')"))
            _post(page, api, "/__test/drop")
            expect(page.get_by_test_id("paper-transport")).to_have_text("Reconnecting")
            _wait(page, lambda: len(page.evaluate("window.__acceptance.sent.filter(f=>f.action==='subscribe_paper')")) > before)
            expect(page.get_by_test_id("paper-transport")).to_have_text("Live WS")
            now = int(_status(page, api)["clock"]) + 1
            quote("AMEX:SPY", 124.45, now)
            expect(page.get_by_test_id("watchlist-pill-AMEX:SPY")).to_contain_text("124.45")
            assert _status(page, api)["live"]["active_ws_clients"] == 1
            return dict(watchlist_and_paper_resubscribed=True)
        _record(results, "9_ws_reconnect", reconnect)

        def strictmode():
            assert mode == "vite_strictmode"
            before = _status(page, api)["counters"]
            before_bar_frames = page.evaluate("window.__acceptance.sent.filter(f=>f.action==='subscribe_bars').length")
            page.evaluate("""async sid => {
              const ReactModule = await import('/node_modules/.vite/deps/react.js');
              const React = ReactModule.default ?? ReactModule;
              const DomModule = await import('/node_modules/.vite/deps/react-dom_client.js');
              const createRoot = DomModule.createRoot ?? DomModule.default.createRoot;
              const {liveWsClient} = await import('/src/api/liveWs.ts');
              window.__probe = {mounts:0, cleanups:0, quotes:[], bars:[], paper:[]};
              function Probe() {
                React.useEffect(() => {
                  window.__probe.mounts++;
                  const stops = [liveWsClient.subscribeQuotes('AMEX:SPY', e=>window.__probe.quotes.push(e)),
                    liveWsClient.subscribeBars('AMEX:SPY','1m','regular',e=>window.__probe.bars.push(e)),
                    liveWsClient.subscribePaper(sid,e=>window.__probe.paper.push(e))];
                  return () => {window.__probe.cleanups++; stops.forEach(stop=>stop());};
                }, []);
                return null;
              }
              const host = document.createElement('div'); document.body.append(host);
              window.__probeRoot = createRoot(host);
              window.__probeRoot.render(React.createElement(React.StrictMode,null,React.createElement(Probe)));
            }""", sid)
            page.wait_for_function("window.__probe.mounts===2 && window.__probe.cleanups===1")
            page.evaluate("window.__probe.paper=[]")
            now = int(_status(page, api)["clock"]) + 1
            quote("AMEX:SPY", 234.56, now, duplicate=True)
            _post(page, api, "/__test/emit", dict(kind="bar", clock=now,
                  event=dict(symbol="AMEX:SPY", timestamp=int(dt.datetime(2026,12,29,15,59,tzinfo=dt.timezone.utc).timestamp()),
                             open=100, high=101, low=99, close=100, volume=100)))
            page.wait_for_function("window.__probe.quotes.length===1 && window.__probe.bars.length===1")
            page.wait_for_function("window.__probe.paper.length===1")
            page.evaluate("window.__probeRoot.unmount()")
            page.wait_for_timeout(500)
            mid = _status(page, api)["counters"]
            assert mid["stopped"] == before["stopped"], (before, mid)
            probe = page.evaluate("window.__probe")
            assert probe["mounts"] == 2 and probe["cleanups"] == 2
            assert len(probe["paper"]) == 1, probe
            assert mid["quote_created"] == before["quote_created"], (before, mid)
            assert mid["bar_created"] - before["bar_created"] in (0, 1), (before, mid)
            assert page.evaluate("window.__acceptance.sent.filter(f=>f.action==='subscribe_bars').length") - before_bar_frames == 1
            return dict(effect_mounts=2, effect_cleanups=2, quote_callbacks=1, bar_callbacks=1, paper_callbacks=1,
                        upstream_created=dict(quote=mid["quote_created"]-before["quote_created"],
                                              bar=mid["bar_created"]-before["bar_created"]), grace_seconds=15)
        if mode == "vite_strictmode":
            try:
                _record(results, "10_strictmode_quote_bar_paper", strictmode)
            finally:
                page.evaluate("window.__probeRoot?.unmount()")

        base = int(dt.datetime(2026,12,29,15,59,tzinfo=dt.timezone.utc).timestamp())
        def buy_sell():
            live_bar(base, 101, base+65)
            live_bar(base+60, 99, base+65)
            quote("AMEX:SPY", 101, base+66)
            _wait(page, lambda: len(detail()["fills"]) == 1)
            expect(page.get_by_role("region", name="Paper fill blotter").get_by_text("BUY", exact=True)).to_be_visible()
            page.get_by_role("region", name="Paper price and fills").scroll_into_view_if_needed()
            page.wait_for_function("window.__acceptance.drawn.some(d=>d.text==='BUY'&&d.region==='Paper price and fills')")
            live_bar(base+120, 101, base+125)
            quote("AMEX:SPY", 99, base+126)
            _wait(page, lambda: len(detail()["fills"]) == 2)
            expect(page.get_by_role("region", name="Paper fill blotter").get_by_text("SELL", exact=True)).to_be_visible()
            page.wait_for_function("window.__acceptance.drawn.some(d=>d.text==='SELL'&&d.region==='Paper price and fills')")
            assert [fill["side"] for fill in detail()["fills"]] == ["BUY", "SELL"]
            return dict(finalized_bars=True, canvas_labels=["BUY", "SELL"], ledger_fills=2)
        _record(results, "11_live_markers", buy_sell)

        def refresh():
            before = copy.deepcopy(detail())
            page.reload(wait_until="networkidle")
            page.get_by_role("button", name="Live & Paper", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
            expect(page.get_by_label("Active paper session")).to_have_value(sid)
            expect(page.get_by_test_id("paper-transport")).to_have_text("Live WS")
            _wait(page, lambda: any(frame.get("action") == "subscribe_paper" and frame.get("session_id") == sid
                                   for frame in page.evaluate("window.__acceptance.sent")))
            assert detail()["fills"] == before["fills"]
            disclosure = page.get_by_role("region", name="Paper feed and point in time disclosures")
            visible_before = disclosure.inner_text()
            page.evaluate("window.__acceptance.received = []")
            now = int(_status(page, api)["clock"]) + 1
            quote("AMEX:SPY", 111.11, now)
            _wait(page, lambda: any(frame.get("type") == "paper_update" and frame.get("session_id") == sid
                                   and frame.get("session", {}).get("last_quote_price") == 111.11
                                   and frame.get("session", {}).get("last_quote_ts") == now
                                   for frame in page.evaluate("window.__acceptance.received")))
            quote_time = dt.datetime.fromtimestamp(now, dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            expect(disclosure).to_contain_text(f"Last quote: {quote_time}")
            assert disclosure.inner_text() != visible_before
            expect(page.get_by_role("region", name="Paper fill blotter").get_by_text("BUY", exact=True)).to_be_visible()
            return dict(list_reloaded=True, paper_resubscribed=True, fills_unchanged=True,
                        fresh_paper_update=True, visible_last_quote=quote_time)
        _record(results, "15_browser_refresh", refresh)

        def cleanup():
            page.get_by_label("Add watchlist symbol").fill("NASDAQ:AAPL")
            page.get_by_role("button", name="Add symbol", exact=True).click()
            _wait(page, lambda: _status(page, api)["live"]["active_quote_subscriptions"] >= 2)
            # The pinned provider reserves one of four slots for history; free the watchlist slot for chart demand.
            page.get_by_role("button", name="Remove NASDAQ:AAPL", exact=True).click()
            page.wait_for_timeout(300)
            # Direct chart demand shares the actual browser socket and has no server paper owner.
            page.evaluate("""() => window.__acceptance.sockets.find(s=>s.readyState===1).send(JSON.stringify({
              action:'subscribe_bars',symbol:'NASDAQ:AAPL',interval:'1m',session_type:'regular'}))""")
            _wait(page, lambda: _status(page, api)["live"]["active_bar_subscriptions"] >= 2)
            for mode_name in ("Backtest", "Parameter sweep", "Portfolio", "Live & Paper"):
                page.get_by_role("button", name=mode_name, exact=True).click()
            control = context.new_page()
            page.close()
            started = time.monotonic()
            # Keep the real 15s grace, rather than a shorter test setting.
            _wait(control, lambda: _status(control, api)["live"]["active_ws_clients"] == 0)
            control.wait_for_timeout(15500)
            status = _status(control, api)["live"]
            assert status["total_subscribers"] == 1, status
            assert status["active_upstream_subscriptions"] == 2, status
            assert status["pending_drain_tasks"] == 2, status
            assert {stream["symbol"] for stream in status["quote_streams"] + status["bar_streams"]} == {"AMEX:SPY"}, status
            assert all(stream["subscriber_count"] == 1 for stream in status["quote_streams"] + status["bar_streams"]), status
            # Transfer the remaining scenario work to a new actual browser page.
            return dict(real_elapsed_seconds=time.monotonic()-started, browser_subscribers=0,
                        browser_only_upstreams=0, leaked_drains=0, paper_subscribers=1, paper_upstreams=2)
        _record(results, "16_browser_disconnect_cleanup", cleanup)
        if page.is_closed():
            page = context.new_page()
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.goto(url, wait_until="networkidle")
            page.get_by_role("button", name="Live & Paper", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")

        def restart():
            # Keep an actual open position, persisted fills, and cash across a fresh OS process.
            live_bar(base+180, 99, base+185)
            quote("AMEX:SPY", 101, base+186)
            _wait(page, lambda: detail()["position_qty"] > 0)
            before = detail()
            pid = _status(page, api)["pid"]
            outage[0] = True
            _stop(backend.process)
            assert backend.process.poll() is not None
            backend.start()
            after_status = _status(page, api)
            assert after_status["pid"] != pid
            assert after_status["counters"]["warmups"] == 0, after_status
            page.reload(wait_until="networkidle")
            page.get_by_role("button", name="Live & Paper", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("PAUSED")
            expect(page.get_by_test_id("paper-transport")).to_have_text("Live WS")
            page.wait_for_timeout(500)
            outage[0] = False
            after = detail()
            for field in ("cash", "position_qty", "avg_entry_price", "realized_pnl", "total_fees", "fills"):
                assert before[field] == after[field], (field, before[field], after[field])
            return dict(old_pid=pid, new_pid=after_status["pid"], status="PAUSED", preserved_fields=["cash", "position_qty", "fills"], retraining=0)
        _record(results, "13_server_process_restart", restart)

        def disclosures():
            region = page.get_by_role("region", name="Paper feed and point in time disclosures")
            for text in ("historical revisions", "corporate-action", "OFFLINE_COVERAGE_WARNING", "Offline PIT fixture"):
                expect(region).to_contain_text(text)
            expect(region).to_contain_text("Feed delay: 900 seconds")
            expect(page.locator("header").get_by_text("WS", exact=True)).to_be_visible()
            expect(page.locator("header .topbar__right [title]").filter(has=page.get_by_text("WS", exact=True))).to_have_attribute("title", re.compile("delay", re.I))
        _record(results, "14_live_disclosures", disclosures)

        def lifecycle():
            for metric in ("Equity", "Cash", "Position", "Realized PnL", "Unrealized PnL", "Fees", "Signal", "P(Bull)"):
                expect(page.get_by_role("region", name="Paper session metrics").get_by_text(metric, exact=True)).to_be_visible()
            assert detail()["position_qty"] > 0
            assert page.request.delete(api + f"/api/paper/sessions/{sid}").status == 409
            expect(page.get_by_role("button", name="Delete session", exact=True)).to_be_disabled()
            page.get_by_role("button", name="Resume", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
            page.get_by_role("button", name="Pause", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("PAUSED")
            page.get_by_role("button", name="Resume", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
            page.get_by_role("button", name="Flatten", exact=True).click()
            now = int(_status(page, api)["clock"]) + 1000
            quote("AMEX:SPY", 102, now)
            expect(page.get_by_test_id("paper-status")).to_have_text("PAUSED")
            assert detail()["position_qty"] == 0
            page.get_by_role("button", name="Flatten & Stop", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("STOPPED")
            with page.expect_download() as download:
                page.get_by_role("button", name="Export ledger", exact=True).click()
            download.value.save_as(output / f"{mode}-ledger.json")
            page.once("dialog", lambda dialog: dialog.accept())
            page.get_by_role("button", name="Delete session", exact=True).click()
            expect(page.get_by_label("Active paper session")).to_have_value("")
            assert page.request.get(api + f"/api/paper/sessions/{sid}").status == 404
            # Independent flat session verifies Stop rather than conflating it with Flatten & Stop.
            page.get_by_role("button", name="Start paper session", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
            page.get_by_role("button", name="Stop", exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text("STOPPED")
            return dict(actions=["Pause", "Resume", "Flatten", "Flatten & Stop", "Stop", "DELETE"], unsafe_delete_status=409)
        _record(results, "12_paper_control_lifecycle", lifecycle)
    except Exception as exc:
        results["setup_or_continuation"] = dict(passed=False, failure=f"{type(exc).__name__}: {exc}", traceback=traceback.format_exc())
    finally:
        context.close()
    return dict(checks=results, errors=errors, expected_restart_errors=expected_errors,
                passed=all(x["passed"] for x in results.values()) and not errors)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--json-out", type=Path, required=True)
    parser.add_argument("--supplement-only", action="store_true", help="Develop missing checks without repeating historical gates; cannot report full acceptance")
    args = parser.parse_args()
    args.json_out = args.json_out.resolve()
    args.json_out.parent.mkdir(parents=True, exist_ok=True)
    output = dict(passed=False, historical={}, modes={}, limitations=["Offline synthetic providers and deterministic paper strategy; no live TradingView integration."])
    output["candidate_sha"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    output["source_diff_sha256"] = hashlib.sha256(subprocess.check_output(["git", "diff", "--binary"], cwd=ROOT)).hexdigest()
    with tempfile.TemporaryDirectory(prefix="qb-phase7-browser-") as directory:
        root = Path(directory)
        env = dict(os.environ, QUANT_RUNS_DB_PATH=str(root / "imports.db"), QUANT_TV_CACHE_ROOT=str(root / "imports-cache"),
                   MPLCONFIGDIR=str(root / "mpl"), XDG_CACHE_HOME=str(root / "xdg"))
        if not args.supplement_only:
            for phase in (2, 3, 4, 6):
                path = args.json_out.with_name(f"{args.json_out.stem}-phase{phase}.json")
                command = [sys.executable, str(ROOT / f"scripts/run_phase{phase}_browser_smoke.py"), "--json-out", str(path)]
                with path.with_suffix(".log").open("w") as log:
                    completed = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
                evidence = json.loads(path.read_text()) if path.exists() else {}
                output["historical"][str(phase)] = dict(exit_code=completed.returncode, passed=completed.returncode == 0 and evidence.get("passed") is True,
                                                        evidence_path=str(path), scenarios_count=evidence.get("scenarios_count"))
        try:
            with sync_playwright() as pw:
                browser = _launch_browser(pw)
                try:
                    for mode in ("production", "vite_strictmode"):
                        state = root / mode
                        state.mkdir()
                        backend = _Backend(state, env)
                        vite = None
                        try:
                            backend.start()
                            url = backend.url
                            if mode == "vite_strictmode":
                                port = _free_port()
                                url = f"http://127.0.0.1:{port}"
                                with (state / "vite.log").open("w") as log:
                                    vite = subprocess.Popen(["npm", "--prefix", str(ROOT / "web/frontend"), "run", "dev", "--",
                                                             "--host", "127.0.0.1", "--port", str(port), "--strictPort"],
                                                            env=dict(env, VITE_API_TARGET=backend.url), stdout=log, stderr=subprocess.STDOUT)
                                _wait_http(url, timeout_s=30)
                            output["modes"][mode] = dict(contracts=_contracts(browser, url), live=_live(browser, backend, url, mode, args.json_out.parent))
                        finally:
                            _stop(vite)
                            backend.close()
                            for log_path in (state / "backend.log", state / "vite.log"):
                                if log_path.exists():
                                    args.json_out.with_name(f"{args.json_out.stem}-{mode}-{log_path.name}").write_text(log_path.read_text())
                finally:
                    browser.close()
        except Exception as exc:
            output["failure"] = f"{type(exc).__name__}: {exc}"
            output["traceback"] = traceback.format_exc()
    output["supplement_passed"] = len(output["modes"]) == 2 and all(section["passed"] for mode in output["modes"].values() for section in mode.values())
    required = {
        1: [("contracts", "1_symbol_ambiguity"), ("live", "1_real_backend_ambiguity")], 2: [("contracts", "2_interval_adjustment_matrix")],
        3: [("contracts", "3_session_types")], 4: [("contracts", "4_incomplete_toggle")],
        5: [], 6: [("contracts", "6_sweep_wfa_all_fields")], 7: [],
        8: [("live", "8_live_watchlist")], 9: [("live", "9_ws_reconnect")],
        10: [("live", "10_strictmode_quote_bar_paper")], 11: [("live", "11_live_markers")],
        12: [("live", "12_paper_control_lifecycle")], 13: [("live", "13_server_process_restart")],
        14: [("contracts", "14_historical_disclosures"), ("live", "14_live_disclosures")],
        15: [("live", "15_browser_refresh")], 16: [("live", "16_browser_disconnect_cleanup")],
    }
    historical_requirements = {
        2: [(2, "backtest_and_provenance")],
        5: [(3, "intraday_1h_backtest_and_ranges"), (3, "trade_log_and_regime_bar_units")],
        6: [(4, "sweep_phase4_lookback_forwarded"), (4, "wfa_phase4_lookback_and_purge_forwarded")],
        7: [(3, "mixed_calendar_portfolio_reconciliation"), (2, "history_replay_snapshot"), (2, "history_rerun_latest")],
        14: [(4, "spy_full_quant_fallback_ui"), (4, "aapl_full_quant_24f_and_provenance")],
    }
    output["scenarios"] = {}
    for number, checks in required.items():
        evidence = {}
        for mode in (("vite_strictmode",) if number == 10 else ("production", "vite_strictmode")):
            for section, key in checks:
                evidence[f"{mode}/{section}/{key}"] = output["modes"].get(mode, {}).get(section, {}).get("checks", {}).get(key, {}).get("passed") is True
        for phase, key in historical_requirements.get(number, []):
            gate = output["historical"].get(str(phase), {})
            path = gate.get("evidence_path")
            historical = json.loads(Path(path).read_text()) if path and Path(path).exists() else {}
            evidence[f"phase{phase}/{key}"] = gate.get("passed") is True and historical.get("scenarios", {}).get(key, {}).get("passed") is True
        output["scenarios"][str(number)] = dict(passed=bool(evidence) and all(evidence.values()), evidence=evidence)
    output["scenarios_count"] = len(output["scenarios"])
    output["scenarios_passed"] = sum(item["passed"] for item in output["scenarios"].values())
    output["passed"] = (not args.supplement_only and output["supplement_passed"] and output["scenarios_passed"] == 16
                        and len(output["historical"]) == 4 and all(x["passed"] for x in output["historical"].values()))
    text = json.dumps(output, indent=2) + "\n"
    args.json_out.write_text(text)
    print(text)
    return 0 if output["passed"] or (args.supplement_only and output["supplement_passed"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
