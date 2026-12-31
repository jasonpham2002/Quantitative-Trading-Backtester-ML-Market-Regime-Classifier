#!/usr/bin/env python3
"""Offline Phase 6 UI contract checks against the built SPA and Vite StrictMode.

REST and market transports are mocked in Chromium. No app import, SQLite access,
live provider, production data, or external network is needed. Backend financial
correctness and real proxy routing remain separate gates.
"""
from __future__ import annotations

import argparse
import copy
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
from urllib.parse import parse_qs, urlparse

from playwright.sync_api import expect, sync_playwright

from run_phase5_browser_smoke import _free_port, _launch_browser, _wait_http

ROOT = Path(__file__).resolve().parent.parent
TS = 1780320600
SIZING = dict(fractional_qty_allowed=True, qty_step=0.001, min_order_notional=10, fallback_half_spread_bps=2)


def _session(sid="restored", status="PAUSED"):
    bars = [dict(timestamp=TS + i * 60, open=100+i, high=102+i, low=99+i, close=101+i, volume=100) for i in range(4)]
    return dict(
        session_id=sid, label="Restored session", status=status, canonical_symbol="AMEX:SPY",
        interval="1m", strategy="MACrossover", session_type="regular", adjustment="splits",
        effective_adjustment="splits", live_transport="ws_bars", execution_mode="confirmed_close_live_quote",
        auto_resume=False, starting_capital=100000, cash=100000, position_qty=0,
        avg_entry_price=None, realized_pnl=0, total_fees=0, last_signal=0, last_ml_prob=0.6,
        last_quote_price=104, last_quote_ts=TS+240, pending_flatten=False,
        created_at=TS, updated_at=TS, bars=bars, fills=[], events=[],
        equity_points=[dict(ts=b["timestamp"], date_iso=_iso(b["timestamp"]), equity=100000,
                            cash=100000, position_qty=0, mark_price=b["close"], drawdown=0,
                            ml_prob=0.6, signal=0) for b in bars],
        feed_delay_sec=900,
        data_provenance=dict(provider="tradingview", canonical_symbol="AMEX:SPY",
                             feed_delay_sec=900, warnings=["Synthetic PIT disclosure"]),
    )


def _iso(ts):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ts, timezone.utc).isoformat().replace("+00:00", "Z")


def _historical_result():
    detail = _session()
    metrics = {key: 0 for key in (
        "total_return annualized_return sharpe_ratio max_drawdown win_rate profit_factor "
        "total_trades closed_trades open_positions winning_trades losing_trades net_profit total_fees "
        "benchmark_return benchmark_sharpe benchmark_max_drawdown alpha avg_trade_pnl best_trade_pnl worst_trade_pnl"
    ).split()}
    metrics.update(starting_capital=100000, final_equity=100000, profit_factor_infinite=False)
    curve = [dict(**bar, date=_iso(bar["timestamp"]), equity=100000, benchmark_equity=100000,
                  drawdown=0, benchmark_drawdown=0, signal=1 if i == 0 else 0, position=0)
             for i, bar in enumerate(detail["bars"])]
    return dict(metrics=metrics, equity_curve=curve, trades=[], ml_diagnostics=None, regime_breakdown=None,
                metadata=dict(dataset_id="AMEX:SPY", ticker="AMEX:SPY", strategy="MACrossover",
                              strategy_label="MA crossover", interval="1m", execution_mode="next_bar_open",
                              starting_capital=100000, commission_pct=0, slippage_bps=0, runtime_ms=1,
                              params={}, annualization_factor=98280, annualization_basis="session bars",
                              **SIZING))


MOCK_TRANSPORTS = """
(() => {
  const NativeWebSocket = window.WebSocket;
  const state = window.__paperMock = { sockets: [], sources: [], frames: [], blocked: false };
  class FakeWs extends EventTarget {
    static CONNECTING=0; static OPEN=1; static CLOSING=2; static CLOSED=3;
    constructor(url, protocols) {
      super();
      if (!String(url).includes('/api/live/ws')) return new NativeWebSocket(url, protocols);
      this.url=String(url); this.readyState=0;
      state.sockets.push(this);
      setTimeout(() => {
        if (this.readyState !== 0) return;
        if (state.blocked) this.close(1006);
        else { this.readyState=1; this.onopen?.(new Event('open')); this.dispatchEvent(new Event('open')); }
      }, 15);
    }
    send(data) { state.frames.push(JSON.parse(data)); }
    close(code=1000) {
      if (this.readyState===3) return;
      this.readyState=3;
      this.onclose?.({code}); this.dispatchEvent(new Event('close'));
    }
  }
  class FakeEs extends EventTarget {
    static CONNECTING=0; static OPEN=1; static CLOSED=2;
    constructor(url) {
      super(); this.url=String(url); this.readyState=0;
      state.sources.push(this);
      setTimeout(() => {
        if (this.readyState===2) return;
        this.readyState=1; this.onopen?.(new Event('open'));
        if (this.url.startsWith('/api/runs/')) {
          this.dispatchEvent(new MessageEvent('complete', {data:JSON.stringify({result:window.__historicalResult})}));
        } else if (this.url.startsWith('/api/paper/sessions/')) {
          this.onmessage?.(new MessageEvent('message', {data:JSON.stringify({
            type:'paper_update', session_id:window.__paperFixture.session_id, session:window.__paperFixture
          })}));
        }
      }, 20);
    }
    close() { this.readyState=2; }
  }
  state.emit = (frame) => state.sockets.filter(s=>s.readyState===1).forEach(s=>s.onmessage?.({data:JSON.stringify(frame)}));
  state.emitSse = (frame) => state.sources.filter(s=>s.readyState===1 && s.url.startsWith('/api/paper/sessions/')).forEach(s=>s.onmessage?.({data:JSON.stringify(frame)}));
  window.WebSocket=FakeWs; window.EventSource=FakeEs;
})();
"""


def _install_routes(page, sessions, captured):
    def route_api(route):
        request = route.request
        parsed = urlparse(request.url)
        path, method = parsed.path, request.method
        body = request.post_data_json if request.post_data else None
        if method == "POST":
            captured.setdefault(path, []).append(body)
        value = {}
        if path == "/api/health":
            value = dict(status="ok", provider="tradingview", tradingview_rs_version="offline",
                         auth_mode="anonymous", data_server="fake", feed_delay_note="Synthetic delayed feed",
                         live_enabled=True, max_stream_slots=3)
        elif path == "/api/datasets":
            value = {"datasets": [dict(id="AMEX:SPY", ticker="SPY", name="SPY", filename=None,
                                      format="parquet", cached=True, source="tradingview", rows=4,
                                      start_date="2026-06-01", end_date="2026-06-02")]}
        elif path == "/api/strategies":
            value = {"strategies": [dict(id="MACrossover", name="MA crossover", category="Technical",
                                        description="Offline strategy", params=[])]}
        elif path == "/api/sweeps/schemas":
            value = {"sweeps": [dict(strategy="MACrossover", default_x="short_window", default_y="long_window",
                                    axes=[dict(name=key, label=key, type="integer", min=2 if i == 0 else 8,
                                               max=4 if i == 0 else 12, steps=2, bound_min=1, bound_max=100)
                                          for i, key in enumerate(["short_window", "long_window"])])]}
        elif path == "/api/history":
            value = {"runs": []}
        elif path == "/api/jobs":
            value = {"jobs": []}
        elif path == "/api/symbols/search":
            query = parse_qs(parsed.query).get("q", ["AMEX:SPY"])[0]
            symbol = "COINBASE:BTCUSD" if "BTC" in query else "AMEX:SPY"
            value = {"results": [dict(canonical_symbol=symbol, provider_symbol=symbol.split(":")[1],
                                     provider_exchange=symbol.split(":")[0], asset_class="crypto" if "BTC" in symbol else "equity")]}
        elif path in {"/api/runs", "/api/sweeps", "/api/wfa", "/api/stress/friction", "/api/stress/monte-carlo"}:
            value = {"run_id": "offline-job"}
        elif path == "/api/paper/sessions":
            if method == "POST":
                sid = f"created-{len(captured[path])}"
                detail = _session(sid, "RUNNING")
                detail.update(label=body["label"], canonical_symbol=body["canonical_symbol"],
                              updated_at=TS+len(captured[path]), config=body)
                sessions[sid] = detail
                value = detail
            else:
                value = list(sessions.values())
        elif path.startswith("/api/paper/sessions/"):
            parts = path.split("/")
            sid = parts[4]
            detail = sessions[sid]
            if method == "DELETE":
                assert detail["status"] in {"STOPPED", "FAILED"} and detail["position_qty"] == 0
                del sessions[sid]
                route.fulfill(status=204)
                return
            if method == "POST":
                action = parts[5]
                if detail.get("error_message") == "CORPORATE_ACTION_RECONCILIATION_REQUIRED":
                    route.fulfill(status=409, json={"detail": "CORPORATE_ACTION_RECONCILIATION_REQUIRED"})
                    return
                if action == "stop" and detail["position_qty"] != 0:
                    route.fulfill(status=409, json={"detail": "Open position: flatten before stopping."})
                    return
                if action == "pause":
                    detail["status"] = "PAUSED"
                elif action == "resume":
                    detail["status"] = "RUNNING"
                elif action in {"flatten", "flatten-and-stop"}:
                    detail["status"] = "STOPPED" if action == "flatten-and-stop" else "PAUSED"
                    detail["position_qty"] = 0
                    detail["cash"] = 100010
                elif action == "stop":
                    detail["status"] = "STOPPED"
                detail["updated_at"] += 1
            value = detail
        else:
            raise AssertionError(f"Unexpected offline API request: {method} {path}")
        route.fulfill(status=200, json=value)
    page.route(lambda url: urlparse(url).path.startswith("/api/"), route_api)


def _open_page(browser, url, sessions, captured, errors, *, blocked=False):
    context = browser.new_context(viewport={"width": 1560, "height": 1000}, accept_downloads=True)
    # Keep the page's optional web fonts and any other remote assets offline.
    context.route("**/*", lambda route: route.continue_() if urlparse(route.request.url).hostname in {"127.0.0.1", "localhost"}
                  else route.fulfill(status=200, body=""))
    context.add_init_script("window.__historicalResult="+json.dumps(_historical_result())+";window.__paperFixture="+json.dumps(sessions["restored"])+";")
    context.add_init_script(MOCK_TRANSPORTS)
    if blocked:
        context.add_init_script("window.__blockPaperWs=true;")
    page = context.new_page()
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("console", lambda msg: errors.append(msg.text) if msg.type == "error" and "409 (Conflict)" not in msg.text else None)
    _install_routes(page, sessions, captured)
    page.goto(url, wait_until="networkidle")
    # The switch is applied before paper demand (there are no live sockets while idle).
    if blocked:
        page.evaluate("window.__paperMock.blocked=true")
    expect(page.get_by_role("button", name="Live & Paper", exact=True)).to_be_visible()
    return context, page


def _run(browser, url, mode, output_dir):
    sessions = {"restored": _session()}
    captured, errors, checks = {}, [], {}
    context, page = _open_page(browser, url, sessions, captured, errors)
    try:
        assert page.evaluate("window.__paperMock.sockets.length") == 0
        checks["no_live_demand_on_load"] = True

        page.get_by_label("Execution", exact=True).select_option("next_bar_open")
        page.get_by_label("Fractional quantities allowed").check()
        for name, value in (("Quantity step", "0.001"), ("Minimum order notional", "10"), ("Fallback half spread (bps)", "2")):
            page.get_by_label(name, exact=True).fill(value)
        page.get_by_role("button", name="Run backtest", exact=True).click()
        expect(page.get_by_role("button", name="Run backtest", exact=True)).to_be_enabled()
        assert captured["/api/runs"][-1]["execution_mode"] == "next_bar_open"
        for field, expected in SIZING.items():
            assert captured["/api/runs"][-1][field] == expected

        for nav, button, endpoint in (
            ("Parameter sweep", "Run parameter sweep", "/api/sweeps"),
            ("Walk-forward", "Run walk-forward", "/api/wfa"),
        ):
            page.get_by_role("button", name=nav, exact=True).click()
            with page.expect_response(lambda response: urlparse(response.url).path == endpoint and response.request.method == "POST"):
                page.get_by_role("button", name=button, exact=True).click()
            assert captured[endpoint][-1]["execution_mode"] == "next_bar_open"
            for field, expected in SIZING.items():
                assert captured[endpoint][-1][field] == expected
        page.get_by_role("button", name="Backtest", exact=True).click()
        page.get_by_role("tab", name="Stress & Monte Carlo", exact=True).click()
        with page.expect_response(lambda response: urlparse(response.url).path == "/api/stress/friction" and response.request.method == "POST"):
            page.get_by_role("button", name="Stress test", exact=True).click()
        with page.expect_response(lambda response: urlparse(response.url).path == "/api/stress/monte-carlo" and response.request.method == "POST"):
            page.get_by_role("button", name="Simulate", exact=True).click()
        stress = captured["/api/stress/friction"][-1]
        assert stress["execution_mode"] == "next_bar_open" and stress["annualization_factor"] == 98280
        assert all(bar["open"] > 0 and bar["timestamp"] >= TS for bar in stress["price_series"])
        for field, expected in SIZING.items():
            assert stress[field] == expected
        assert captured["/api/stress/monte-carlo"][-1]["execution_mode"] == "next_bar_open"
        checks["historical_sweep_wfa_stress_mc_propagation"] = True

        page.get_by_role("button", name="Live & Paper", exact=True).click()
        expect(page.get_by_test_id("paper-status")).to_have_text("PAUSED")
        expect(page.get_by_test_id("paper-transport")).to_have_text("Live WS")
        assert page.evaluate("window.__paperMock.frames.filter(f=>f.action==='subscribe_paper'&&f.session_id==='restored').length") == 1
        page.get_by_label("Session label", exact=True).fill("Browser lifecycle")
        page.get_by_role("button", name="Start paper session", exact=True).click()
        expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
        request = captured["/api/paper/sessions"][-1]
        assert request["canonical_symbol"] == "AMEX:SPY" and request["adjustment"] == "splits"
        assert not request["fractional_qty_allowed"] and request["qty_step"] == 1
        assert request["execution_mode"] == "confirmed_close_live_quote" and request["auto_resume"] is False
        assert request["max_quote_age_secs"] == 5 and "config" not in request
        sid = "created-1"
        detail = sessions[sid]
        detail.update(position_qty=10, cash=98960, avg_entry_price=104, last_signal=1, updated_at=TS+10)
        detail["fills"].append(dict(fill_id="buy-1", bar_ts=TS+180, decision_ts=TS+240, fill_ts=TS+241,
                                   side="BUY", qty=10, signal_bar_close=104, quote_price=104, fill_price=104,
                                   commission_fee=0, slippage_cost=0, cash_after=98960, position_after=10, quote_age_secs=0.1))
        frame = dict(type="paper_update", session_id=sid, session=detail)
        page.evaluate("frame=>window.__paperMock.emit(frame)", frame)
        expect(page.get_by_role("region", name="Paper fill blotter").get_by_text("BUY", exact=True)).to_be_visible()
        expect(page.get_by_role("button", name="Delete session", exact=True)).to_be_disabled()
        assert page.get_by_role("region", name="Paper price and fills").locator("canvas").count() > 0
        for metric in ["Equity", "Cash", "Position", "Realized PnL", "Unrealized PnL", "Fees", "Signal", "P(Bull)"]:
            expect(page.get_by_role("region", name="Paper session metrics").get_by_text(metric, exact=True)).to_be_visible()
        expect(page.get_by_text("Synthetic PIT disclosure", exact=True)).to_be_visible()
        expect(page.get_by_text("The pinned TradingView binding does not provide authoritative corporate-action events. Unexplained revisions pause the session and preserve the ledger until verified.", exact=True)).to_be_visible()
        recent = dict(detail, recent=True, fills=[], bars=[], events=[], equity_points=[], updated_at=TS+10.5)
        page.evaluate("frame=>window.__paperMock.emit(frame)", dict(frame, session=recent))
        expect(page.get_by_role("region", name="Paper fill blotter").get_by_text("BUY", exact=True)).to_be_visible()
        checks["flat_creation_chart_fills_kpis_disclosures"] = True

        # Updates for another session and superseded snapshots must not replace this ledger.
        old = copy.deepcopy(detail)
        old.update(updated_at=TS, cash=1, position_qty=0)
        page.evaluate("frame=>window.__paperMock.emit(frame)", dict(type="paper_update", session_id=sid, session=old))
        page.evaluate("frame=>window.__paperMock.emit(frame)", dict(type="paper_update", session_id="other", session=old))
        expect(page.get_by_role("region", name="Paper session metrics").get_by_text("$98,960.00", exact=True)).to_be_visible()
        checks["session_isolation_and_snapshot_ordering"] = True

        # An unexplained revision must preserve the open ledger and block financial actions.
        frozen_ledger = copy.deepcopy(detail)
        detail.update(status="PAUSED", error_message="CORPORATE_ACTION_RECONCILIATION_REQUIRED", updated_at=TS+11)
        page.evaluate("frame=>window.__paperMock.emit(frame)", frame)
        expect(page.get_by_test_id("paper-status")).to_have_text("PAUSED")
        expect(page.get_by_role("main").get_by_role("alert")).to_have_text("CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        expect(page.get_by_text("An unexplained historical revision paused this session.", exact=False)).to_be_visible()
        for action in ("Flatten", "Flatten & Stop", "Stop"):
            expect(page.get_by_role("button", name=action, exact=True)).to_be_disabled()
        expect(page.get_by_role("button", name="Resume", exact=True)).to_be_enabled()
        expect(page.get_by_role("button", name="Delete session", exact=True)).to_be_disabled()
        with page.expect_download() as paused_download:
            page.get_by_role("button", name="Export ledger", exact=True).click()
        paused_path = output_dir / f"{mode}-reconciliation-ledger.json"
        paused_download.value.save_as(paused_path)
        paused_ledger = json.loads(paused_path.read_text())
        for field in ("cash", "position_qty", "avg_entry_price", "realized_pnl", "total_fees", "fills", "equity_points"):
            assert paused_ledger[field] == frozen_ledger[field]
        assert not any(path.endswith(("/flatten", "/flatten-and-stop", "/stop")) for path in captured)
        with page.expect_response(lambda response: urlparse(response.url).path == f"/api/paper/sessions/{sid}/resume" and response.request.method == "POST"):
            page.get_by_role("button", name="Resume", exact=True).click()
        expect(page.get_by_role("main").locator(":scope > .panel").first.get_by_role("alert")).to_have_text("CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        expect(page.get_by_test_id("paper-status")).to_have_text("PAUSED")
        for action in ("Flatten", "Flatten & Stop", "Stop"):
            expect(page.get_by_role("button", name=action, exact=True)).to_be_disabled()
        for field in ("cash", "position_qty", "avg_entry_price", "realized_pnl", "total_fees", "fills", "equity_points"):
            assert detail[field] == frozen_ledger[field]
        checks["corporate_action_pause_preserves_ledger_and_blocks_financial_actions"] = True
        detail.update(status="RUNNING", error_message=None, updated_at=TS+12)
        page.evaluate("frame=>window.__paperMock.emit(frame)", frame)
        expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")

        page.get_by_role("button", name="Stop", exact=True).click()
        expect(page.get_by_role("main").get_by_role("alert")).to_have_text("Open position: flatten before stopping.")
        for action, status in (("Pause", "PAUSED"), ("Resume", "RUNNING"), ("Flatten", "PAUSED")):
            page.get_by_role("button", name=action, exact=True).click()
            expect(page.get_by_test_id("paper-status")).to_have_text(status)
        expect(page.get_by_role("button", name="Delete session", exact=True)).to_be_disabled()
        checks["pause_resume_flatten_and_409"] = True

        # Disconnect recovers one paper subscription, sharing the socket with the watchlist.
        page.get_by_role("button", name="+ AMEX:SPY", exact=True).click()
        count = page.evaluate("window.__paperMock.frames.filter(f=>f.action==='subscribe_paper').length")
        page.evaluate("window.__paperMock.sockets.filter(s=>s.readyState===1).forEach(s=>s.close(1006))")
        page.wait_for_function("n=>window.__paperMock.frames.filter(f=>f.action==='subscribe_paper').length>n", arg=count)
        assert page.evaluate("window.__paperMock.sockets.filter(s=>s.readyState===1).length") == 1
        assert page.evaluate("window.__paperMock.frames.some(f=>f.action==='subscribe_quotes')")
        page.get_by_role("button", name="Remove AMEX:SPY", exact=True).click()
        checks["shared_ws_reconnect_resubscribe"] = True

        before = copy.deepcopy(sessions[sid])
        page.reload(wait_until="networkidle")
        page.get_by_role("button", name="Live & Paper", exact=True).click()
        expect(page.get_by_test_id("paper-status")).to_have_text("PAUSED")
        expect(page.get_by_label("Active paper session")).to_have_value(sid)
        assert sessions[sid] == before
        checks["refresh_restores_selected_session_ledger"] = True

        page.get_by_role("button", name="Stop", exact=True).click()
        expect(page.get_by_test_id("paper-status")).to_have_text("STOPPED")
        with page.expect_download() as download:
            page.get_by_role("button", name="Export ledger", exact=True).click()
        export_path = output_dir / f"{mode}-ledger.json"
        download.value.save_as(export_path)
        assert json.loads(export_path.read_text())["session_id"] == sid
        page.once("dialog", lambda dialog: dialog.accept())
        page.get_by_role("button", name="Delete session", exact=True).click()
        expect(page.get_by_label("Active paper session")).to_have_value("restored")
        assert sid not in sessions
        checks["export_stop_safe_delete_204"] = True

        page.get_by_role("button", name="Resume", exact=True).click()
        expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
        page.get_by_role("button", name="Flatten & Stop", exact=True).click()
        expect(page.get_by_test_id("paper-status")).to_have_text("STOPPED")
        checks["flatten_and_stop"] = True

        # Resolved crypto must override inherited historical whole-share defaults.
        page.get_by_label("Quantity step").fill("1")
        page.get_by_label("Minimum order notional").fill("0")
        page.get_by_label("Fractional quantities allowed").uncheck()
        symbol_search = page.get_by_role("combobox", name="Search TradingView symbols or legacy datasets", exact=True)
        symbol_search.fill("COINBASE:BTCUSD")
        symbol_search.press("Enter")
        page.get_by_role("button", name="Start paper session", exact=True).click()
        expect(page.get_by_test_id("paper-status")).to_have_text("RUNNING")
        crypto = captured["/api/paper/sessions"][-1]
        assert crypto["canonical_symbol"] == "COINBASE:BTCUSD" and crypto["adjustment"] == "unadjusted"
        assert crypto["fractional_qty_allowed"] and crypto["qty_step"] == 0.000001 and crypto["min_order_notional"] == 10
        page.get_by_label("Quantity step").fill("0.003")
        page.get_by_label("Minimum order notional").fill("250")
        with page.expect_response(lambda r: urlparse(r.url).path == "/api/paper/sessions" and r.request.method == "POST"):
            page.get_by_role("button", name="Start paper session", exact=True).click()
        custom = captured["/api/paper/sessions"][-1]
        assert custom["qty_step"] == 0.003 and custom["min_order_notional"] == 250
        checks["crypto_adjustment_and_sizing"] = True

        page.get_by_role("button", name="Backtest", exact=True).click()
        page.wait_for_function("()=>window.__paperMock.sockets.every(s=>s.readyState===3)")
        assert page.evaluate("window.__paperMock.frames.some(f=>f.action==='unsubscribe_paper')")
        checks["mode_switch_subscription_cleanup"] = True
    finally:
        context.close()

    # Independent context proves default-event SSE fallback and cleanup when WS fails.
    sessions["restored"]["status"] = "PAUSED"
    ctx_sse, page_sse = _open_page(browser, url, sessions, captured, errors, blocked=True)
    try:
        page_sse.get_by_role("button", name="Live & Paper", exact=True).click()
        expect(page_sse.get_by_test_id("paper-transport")).to_have_text("Live SSE", timeout=10000)
        fresh = copy.deepcopy(sessions["restored"])
        fresh.update(status="RUNNING", cash=123456, updated_at=TS+100)
        page_sse.evaluate("frame=>window.__paperMock.emitSse(frame)", dict(type="paper_update", session_id="restored", session=fresh))
        expect(page_sse.get_by_test_id("paper-status")).to_have_text("RUNNING")
        cash_card = page_sse.get_by_role("region", name="Paper session metrics").locator(".kpi-card").filter(has=page_sse.get_by_text("Cash", exact=True))
        expect(cash_card.get_by_text("$123,456.00", exact=True)).to_be_visible()
        page_sse.get_by_role("button", name="Backtest", exact=True).click()
        page_sse.wait_for_function("()=>window.__paperMock.sources.filter(s=>s.url.startsWith('/api/paper/')).every(s=>s.readyState===2)")
        checks["default_event_sse_fallback_and_cleanup"] = True
    finally:
        ctx_sse.close()
    return dict(passed=all(checks.values()) and not errors, scenarios=checks, scenarios_count=len(checks), errors=errors)


class _QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *_args):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args()
    output = {"passed": False, "modes": {}, "limitations": ["Mocked REST/WS/SSE; backend financial correctness and real proxy routing are separate gates."]}
    with tempfile.TemporaryDirectory(prefix="qb-phase6-browser-") as root:
        temp = Path(root)
        env = dict(os.environ, QUANT_RUNS_DB_PATH=str(temp/"runs.db"),
                   QUANT_TV_CACHE_ROOT=str(temp/"cache"), MPLCONFIGDIR=str(temp/"mpl"), XDG_CACHE_HOME=str(temp/"xdg"))
        server = ThreadingHTTPServer(("127.0.0.1", 0), partial(_QuietHandler, directory=str(ROOT/"web/frontend/dist")))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        vite = None
        try:
            with sync_playwright() as pw:
                browser = _launch_browser(pw)
                try:
                    output["modes"]["production"] = _run(browser, f"http://127.0.0.1:{server.server_port}", "production", temp)
                    port = _free_port()
                    with (temp/"vite.log").open("w") as log:
                        vite = subprocess.Popen(["npm", "--prefix", str(ROOT/"web/frontend"), "run", "dev", "--",
                                                 "--host", "127.0.0.1", "--port", str(port), "--strictPort"],
                                                env=env, stdout=log, stderr=subprocess.STDOUT)
                        _wait_http(f"http://127.0.0.1:{port}")
                        output["modes"]["vite_strictmode"] = _run(browser, f"http://127.0.0.1:{port}", "vite", temp)
                finally:
                    browser.close()
            output["passed"] = all(value["passed"] for value in output["modes"].values()) and len(output["modes"]) == 2
        except Exception as exc:
            output["failure"] = f"{type(exc).__name__}: {exc}"
        finally:
            if vite is not None:
                vite.terminate()
                try:
                    vite.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    vite.kill()
                    vite.wait(timeout=5)
            server.shutdown()
            server.server_close()
    output["scenarios_count"] = sum(value["scenarios_count"] for value in output["modes"].values())
    text = json.dumps(output, indent=2)+"\n"
    print(text)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(text)
    return 0 if output["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
