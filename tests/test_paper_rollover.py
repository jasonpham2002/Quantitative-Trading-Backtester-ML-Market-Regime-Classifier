"""Offline regressions for reconciliation before paper execution and marks."""
import copy
import datetime as dt
import json
import unittest
from unittest.mock import AsyncMock

from tests import test_paper_trading_and_parity as fixtures
from fastapi import HTTPException


class RolloverTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.PaperTests.asyncSetUp
    _warmup = fixtures.PaperTests._warmup
    _decide = fixtures.PaperTests._decide
    create = fixtures.PaperTests.create
    close_bar = fixtures.PaperTests.close_bar
    quote = fixtures.PaperTests.quote
    restart = fixtures.PaperTests.restart

    async def holding(self, **config):
        sid = await self.create(**config)
        await self.close_bar(sid)
        await self.quote(sid)
        return sid

    def state(self, sid):
        return json.loads(self.engine._row(sid)["mutable_state_json"])

    def assert_ledger(self, before, after):
        for key in ("cash", "position_qty", "avg_entry_price", "fills", "equity_points", "bars", "last_quote_price"):
            self.assertEqual(after[key], before[key], key)

    async def test_overnight_sell_quote_checks_revision_before_fill_or_mark(self):
        sid = await self.holding()
        row = self.engine._row(sid)
        state = self.state(sid)
        state["pending_decision"] = {"signal": 0, "decision_ts": self.clock,
                                     "market_decision_ts": self.clock, "bar_ts": int(self.clock),
                                     "close": 100, "flatten": False}
        with self.store.paper_transaction() as conn:
            self.engine._save(conn, row, state)
        before = self.engine.detail(sid)
        self.clock += 86400
        self.reconcile.side_effect = ValueError("CORPORATE_ACTION_RECONCILIATION_REQUIRED: missing 2:1 event")
        await self.quote(sid, price=50)
        after = self.engine.detail(sid)
        self.assertEqual(after["status"], "PAUSED")
        self.assertEqual(after["error_message"], "CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        self.assert_ledger(before, after)
        await self.restart()
        self.reconcile.side_effect = lambda config, state, provider: copy.deepcopy(state)
        with self.assertRaises(HTTPException):
            await self.engine.action(sid, "resume")
        self.assert_ledger(before, self.engine.detail(sid))

    async def test_paused_overnight_flatten_checks_revision_before_attachment(self):
        sid = await self.holding()
        await self.engine.action(sid, "pause")
        before = self.engine.detail(sid)
        self.clock += 86400
        self.reconcile.side_effect = ValueError("CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        with self.assertRaises(HTTPException):
            await self.engine.action(sid, "flatten-and-stop")
        after = self.engine.detail(sid)
        self.assertEqual(after["status"], "PAUSED")
        self.assertFalse(after["pending_flatten"])
        self.assertNotIn(sid, self.engine._subscriptions)
        self.assert_ledger(before, after)

    async def test_rollover_forming_bar_checks_revision(self):
        sid = await self.holding()
        before = self.engine.detail(sid)
        self.clock += 86400
        self.reconcile.side_effect = ValueError("CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        await self.engine.process_event(sid, fixtures.bar(self.clock - 1, close=50, is_finalized=False, event_kind="forming"))
        self.assertEqual(self.engine.detail(sid)["status"], "PAUSED")
        self.assert_ledger(before, self.engine.detail(sid))

    async def test_recovery_timeout_is_paused_and_explicit_resume_retries(self):
        sid = await self.holding(auto_resume=True)
        before = self.engine.detail(sid)
        self.reconcile.side_effect = TimeoutError("temporary history timeout")
        await self.restart()
        self.assertEqual(self.engine.detail(sid)["status"], "PAUSED")
        self.assert_ledger(before, self.engine.detail(sid))
        self.reconcile.side_effect = lambda config, state, provider: copy.deepcopy(state)
        self.assertEqual((await self.engine.action(sid, "resume"))["status"], "RUNNING")

    async def test_recovery_attach_failure_is_paused_and_retryable(self):
        sid = await self.holding(auto_resume=True)
        self.hub.subscribe_quotes = AsyncMock(side_effect=ConnectionError("offline"))
        await self.restart()
        self.assertEqual(self.engine.detail(sid)["status"], "PAUSED")
        self.assertNotIn(sid, self.engine._subscriptions)
        self.hub.subscribe_quotes.side_effect = None
        self.assertEqual((await self.engine.action(sid, "resume"))["status"], "RUNNING")

    async def test_resume_timeout_is_paused_and_reports_retryable_conflict(self):
        sid = await self.holding()
        await self.engine.action(sid, "pause")
        self.reconcile.side_effect = TimeoutError("offline")
        with self.assertRaises(HTTPException) as caught:
            await self.engine.action(sid, "resume")
        self.assertEqual(caught.exception.status_code, 409)
        self.assertEqual(self.engine.detail(sid)["status"], "PAUSED")

    async def test_flatten_attach_failure_clears_intent_and_requires_reconfirmation(self):
        sid = await self.holding()
        await self.engine.action(sid, "pause")
        self.hub.subscribe_quotes = AsyncMock(side_effect=ConnectionError("offline"))
        with self.assertRaises(HTTPException) as caught:
            await self.engine.action(sid, "flatten-and-stop")
        self.assertEqual(caught.exception.status_code, 503)
        after = self.engine.detail(sid)
        self.assertEqual(after["status"], "PAUSED")
        self.assertFalse(after["pending_flatten"])
        self.assertNotIn("pending_decision", self.state(sid))
        self.assertNotIn("flatten_stop", self.state(sid))
        self.assertIn("PENDING_FLATTEN_INTERRUPTED", [e["event_type"] for e in after["events"]])
        self.hub.subscribe_quotes.side_effect = None
        await self.engine.action(sid, "resume")
        await self.quote(sid)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)

    async def test_premarket_tick_received_after_open_cannot_fill_regular_flatten(self):
        sid = await self.holding()
        self.clock = dt.datetime(2026, 12, 29, 14, 29, 57, tzinfo=fixtures.UTC).timestamp()
        await self.engine.action(sid, "flatten")
        self.clock += 4
        await self.quote(sid, timestamp=self.clock - 3)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)
        self.assertEqual(self.engine.detail(sid)["status"], "FLATTENING")

    async def test_stale_quote_cannot_change_marks_or_equity_peak(self):
        sid = await self.holding()
        before = self.engine.detail(sid)
        peak = self.state(sid)["equity_peak"]
        for invalid in ({"is_stale": True}, {"timestamp": self.clock - 100},
                        {"timestamp_trusted": False}, {"bid": 901, "ask": 899}):
            with self.subTest(invalid=invalid):
                await self.quote(sid, price=900, **invalid)
                self.assert_ledger(before, self.engine.detail(sid))
                self.assertEqual(self.state(sid)["equity_peak"], peak)

    async def test_verified_rollover_sell_uses_reconciled_share_quantity(self):
        sid = await self.holding()
        row, state = self.engine._row(sid), self.state(sid)
        state["pending_decision"] = {"signal": 0, "decision_ts": self.clock,
                                     "market_decision_ts": self.clock, "bar_ts": int(self.clock),
                                     "close": 100, "flatten": False}
        with self.store.paper_transaction() as conn:
            self.engine._save(conn, row, state)
        self.clock += 86400
        self.reconcile.side_effect = lambda config, state, provider: dict(
            copy.deepcopy(state), corporate_actions=[{"id": "overnight-split", "timestamp": int(self.clock - 60), "split_ratio": 2}])
        await self.quote(sid, price=50)
        after = self.engine.detail(sid)
        self.assertEqual(after["fills"][-1]["qty"], 20)
        self.assertEqual(after["cash"], 1000)
        self.assertEqual(after["position_qty"], 0)
        self.assertEqual(after["realized_pnl"], 0)
        await self.quote(sid, price=50)
        self.assertEqual(self.reconcile.await_count, 1)

    async def test_macro_rollover_keeps_verified_actions_until_ledger_commit(self):
        sid = await self.holding(feature_set="macro")
        count = self.reconcile.await_count
        self.clock += 86400
        calls = []
        def reconcile(config, state, provider):
            calls.append(config["end_date"])
            return dict(copy.deepcopy(state), corporate_actions=[
                {"id": "overnight-split", "timestamp": int(self.clock - 120), "split_ratio": 2}])
        self.reconcile.side_effect = reconcile
        await self.engine.process_event(sid, fixtures.bar(self.clock - 61, close=50))
        after = self.engine.detail(sid)
        self.assertEqual(after["position_qty"], 20)
        self.assertEqual(after["last_quote_price"], 50)
        self.assertEqual(self.reconcile.await_count - count, 1)
        self.assertEqual(calls, [dt.datetime.fromtimestamp(int(self.clock - 61), fixtures.UTC).isoformat()])

    async def test_live_rollover_timeout_holds_ledger_until_explicit_retry(self):
        sid = await self.holding()
        before = self.engine.detail(sid)
        self.clock += 86400
        self.reconcile.side_effect = TimeoutError("offline")
        await self.quote(sid, price=50)
        after = self.engine.detail(sid)
        self.assertEqual(after["status"], "PAUSED")
        self.assert_ledger(before, after)
        self.reconcile.side_effect = lambda config, state, provider: copy.deepcopy(state)
        self.assertEqual((await self.engine.action(sid, "resume"))["status"], "RUNNING")

    async def test_verified_split_adjusts_existing_mark_in_same_commit(self):
        sid = await self.holding()
        before = self.engine.detail(sid)
        await self.engine.action(sid, "pause")
        self.reconcile.side_effect = lambda config, state, provider: dict(
            copy.deepcopy(state), corporate_actions=[{"id": "split", "timestamp": int(self.clock), "split_ratio": 2}])
        after = await self.engine.action(sid, "resume")
        self.assertEqual(after["position_qty"], before["position_qty"] * 2)
        self.assertEqual(after["last_quote_price"], before["last_quote_price"] / 2)
        self.assertEqual(after["equity"], before["equity"])
        self.assertNotIn(sid, self.engine._quotes)
        await self.engine.action(sid, "pause")
        again = await self.engine.action(sid, "resume")
        self.assertEqual(again["last_quote_price"], after["last_quote_price"])


if __name__ == "__main__":
    unittest.main()
