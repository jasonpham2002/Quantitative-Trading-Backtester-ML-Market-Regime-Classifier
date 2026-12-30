"""Offline paper API boundary tests. The engine suite exercises the real ledger."""
import asyncio
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import sys
from types import SimpleNamespace

from fastapi.testclient import TestClient

from tests.test_live_streaming import web_app, _FakeLiveProvider


class PaperApiTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.app = web_app.create_app(
            db_path=root / "runs.db", cache_root=root / "cache",
            live_provider=_FakeLiveProvider(max_connections=4),
            live_lock_path=root / "owner.lock",
        )
        self.client = self.enterContext(TestClient(self.app))
        self.url = "/api/paper/sessions"

    def test_invalid_requests_never_migrate_or_subscribe(self):
        self.assertEqual(self.client.get(self.url).json(), [])
        for overrides in [
            {"canonical_symbol": "SPY"}, {"dataset_id": "NASDAQ:AAPL"},
            {"execution_mode": "next_bar_open"}, {"max_quote_age_secs": 0},
            {"auto_resume": "true"}, {"allow_partial_history": True},
            {"cache_only": True}, {"split_policy": "legacy_v1"},
        ]:
            result = self.client.post(self.url, json={"canonical_symbol": "AMEX:SPY", **overrides})
            self.assertEqual(result.status_code, 422, result.text)
        self.assertEqual(self.app.state.history_store.get_schema_version(), 1)
        self.assertEqual(self.client.get("/api/live/status").json()["active_upstream_subscriptions"], 0)

    def test_quote_timestamp_change_alone_is_not_market_activity(self):
        with self.client.websocket_connect("/api/live/ws") as ws:
            ws.send_json({"action": "subscribe_quotes", "symbols": ["AMEX:SPY"]})
            self.assertEqual(ws.receive_json()["symbols"], ["AMEX:SPY"])
            source = self.app.state.live_manager.provider.quote_subs[0][1]
            for i, (price, provenance, active) in enumerate([
                (10, None, False), (10, None, False), (11, False, False), (12, None, True),
            ]):
                source.push_sync_callback_only({
                    "symbol": "AMEX:SPY", "timestamp": 1750000000 + i,
                    "price": price, "timestamp_trusted": provenance,
                })
                quote = ws.receive_json()
                self.assertFalse(quote["timestamp_trusted"])
                self.assertEqual(quote["market_activity"], active)

    def test_paper_streams_and_controls(self):
        class Engine:
            def __init__(self, store, live, publish, *, cache):
                self.publish = publish

            async def create(self, config):
                self.row = dict(session_id="abc", status="RUNNING", **config)
                return self.row

            def detail(self, sid):
                if sid != "abc":
                    raise web_app.HTTPException(404, "missing")
                return self.row

            def list_sessions(self):
                return [self.row]

            async def action(self, sid, action, flatten_on_stop):
                self.row = dict(self.detail(sid), action=action, flatten_on_stop=flatten_on_stop)
                self.publish(self.row)
                return self.row

            async def delete(self, sid):
                self.detail(sid)

            async def shutdown(self):
                pass

        with patch.dict(sys.modules, paper_engine=SimpleNamespace(PaperTradingEngine=Engine)):
            result = self.client.post(self.url, json={"canonical_symbol": "NASDAQ:MSFT"})
        self.assertEqual(result.status_code, 200, result.text)
        self.assertEqual(result.json()["execution_mode"], "confirmed_close_live_quote")
        self.assertEqual(result.json()["dataset_id"], "NASDAQ:MSFT")
        url = self.url + "/abc"
        self.assertEqual(self.client.get(self.url).json(), [self.client.get(url).json()])
        with self.client.websocket_connect("/api/live/ws") as ws:
            ws.send_json({"action": "subscribe_paper", "session_id": "abc"})
            self.assertEqual(ws.receive_json()["session"], result.json())
            for action in ("pause", "resume", "flatten", "flatten-and-stop", "stop"):
                response = self.client.post(url + "/" + action)
                self.assertEqual(ws.receive_json()["session"]["action"], action)
                self.assertEqual(response.json()["action"], action)
            ws.send_json({"action": "unsubscribe_paper", "session_id": "abc"})
            ws.send_json({"action": "ping"})
            self.assertEqual(ws.receive_json()["type"], "pong")
            self.client.post(url + "/stop?flatten_on_stop=true")
            ws.send_json({"action": "ping"})
            self.assertEqual(ws.receive_json()["type"], "pong")

        async def check_sse():
            endpoint = next(r.endpoint for r in self.app.routes if r.name == "paper_events")
            response = await endpoint("abc")
            stream = response.body_iterator
            try:
                event = json.loads((await anext(stream)).removeprefix("data: "))
                self.assertTrue(event["session"]["flatten_on_stop"])
                await self.app.state.paper_engine.action("abc", "pause", False)
                self.assertEqual(json.loads((await anext(stream))[6:])["session"]["action"], "pause")
            finally:
                await stream.aclose()

        asyncio.run(check_sse())
        self.assertEqual(self.client.delete(url).status_code, 204)

    def test_service_with_real_strategy_ledger_and_live_hub(self):
        import pandas as pd
        from tests.tv_stub_support import make_stub_cache, to_session_frame

        prices = pd.Series(range(100, 220), dtype=float)
        frame = to_session_frame(pd.DataFrame({
            "Open": prices, "High": prices + 1, "Low": prices - 1, "Close": prices, "Volume": 1000.,
        }))
        cache = make_stub_cache(self.app.state.tv_cache.cache_root, {"NASDAQ:AAPL": frame})
        with patch.object(self.app.state.tv_cache, "get_ohlcv", side_effect=cache.get_ohlcv):
            result = self.client.post(self.url, json={
                "canonical_symbol": "NASDAQ:AAPL", "interval": "1D",
                "end_date": frame.index[-1].isoformat(), "adjustment": "splits",
            })
            self.assertEqual(result.status_code, 200, result.text[:500])
            row = result.json()
            self.assertEqual(row["status"], "RUNNING", row.get("error_message"))
            self.assertEqual(self.app.state.history_store.get_schema_version(), 2)
            self.assertEqual(self.app.state.live_manager.provider.hist_calls[-1]["adjustment"], "splits")
            url = self.url + "/" + row["session_id"]
            self.assertEqual(self.client.delete(url + "?force=true").status_code, 409)
            with self.client.websocket_connect("/api/live/ws") as ws:
                ws.send_json({"action": "subscribe_paper", "session_id": row["session_id"]})
                self.assertEqual(ws.receive_json()["session"]["status"], "RUNNING")
                self.assertEqual(self.client.post(url + "/pause").status_code, 200)
                self.assertEqual(ws.receive_json()["session"]["status"], "PAUSED")
            self.assertEqual(self.client.post(url + "/stop").json()["status"], "STOPPED")
            self.assertEqual(self.client.delete(url).status_code, 204)
            self.assertEqual(self.client.get(url).status_code, 404)
