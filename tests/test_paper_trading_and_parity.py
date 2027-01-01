"""Offline Phase 6 ledger, lifecycle, execution and ten crash-boundary checks."""
from __future__ import annotations

import asyncio
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
_ISOLATION = tempfile.TemporaryDirectory(prefix="quant-paper-import-")
for key, suffix in (("QUANT_RUNS_DB_PATH", "runs.db"), ("QUANT_TV_CACHE_ROOT", "cache"),
                    ("MPLCONFIGDIR", "mpl"), ("XDG_CACHE_HOME", "xdg")):
    os.environ.setdefault(key, str(Path(_ISOLATION.name) / suffix))
for directory in (ROOT, ROOT / "web/backend", ROOT / "Trading Strategies Backtesting System"):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

from fastapi import HTTPException
from history import RunHistoryStore
from live_manager import LiveSubscriber
import paper_engine
import paper_strategy
from paper_engine import PaperTradingEngine
from tv_symbols import InstrumentIdentity

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 29, 16, 0, 1, tzinfo=UTC).timestamp()


def bar(timestamp, close=100, **extra):
    return {"type": "bar", "symbol": "NASDAQ:AAPL", "interval": "1m", "session_type": "regular",
            "timestamp": int(timestamp), "open": close, "high": close, "low": close, "close": close,
            "volume": 100, "event_kind": "finalized", "is_finalized": True, "feed_delay_sec": 0, **extra}


class Crash(BaseException):
    pass


class Hub:
    def __init__(self):
        self.provider = object()
        self.subscribers = {}
        self.attachments = []

    async def _resolve_symbol(self, symbol):
        exchange, ticker = symbol.split(":")
        crypto = exchange == "BINANCE"
        return InstrumentIdentity(symbol, ticker, exchange, asset_class="crypto" if crypto else "equity",
                                  calendar_id="CRYPTO_24_7" if crypto else "XNAS", feed_delay_sec=0)

    def register_subscriber(self, *, kind):
        sub = LiveSubscriber(str(len(self.attachments)), kind)
        self.subscribers[sub.subscriber_id] = sub
        self.attachments.append(sub)
        return sub

    async def subscribe_quotes(self, sid, symbols):
        return symbols

    async def subscribe_bars(self, sid, symbol, interval, session_type, *, adjustment):
        self.adjustment = adjustment
        return {"live_transport": "ws_stream"}

    async def unsubscribe_all(self, sid):
        sub = self.subscribers.pop(sid, None)
        if sub:
            sub.close()


class PaperTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="quant-paper-test-")
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.store = RunHistoryStore(self.path / "runs.db")
        self.addCleanup(self.store.close)
        self.hub = Hub()
        self.updates = []
        self.engine = PaperTradingEngine(self.store, self.hub, self.updates.append)
        self.addAsyncCleanup(self.engine.shutdown)
        self.clock = NOW
        self.time_patch = patch.object(paper_engine.time, "time", side_effect=lambda: self.clock)
        self.time_patch.start()
        self.addCleanup(self.time_patch.stop)
        self.warmup = AsyncMock(side_effect=self._warmup)
        self.reconcile = AsyncMock(side_effect=lambda config, state, provider: copy.deepcopy(state))
        self.patches = [patch.object(paper_strategy, "warmup", self.warmup),
                        patch.object(paper_strategy, "reconcile", self.reconcile),
                        patch.object(paper_strategy, "decide", side_effect=self._decide)]
        for item in self.patches:
            item.start()
            self.addCleanup(item.stop)
        self.signal = 1

    async def _warmup(self, config, provider):
        initial = bar(NOW - 121)
        initial["symbol"] = config["canonical_symbol"]
        return {"bars": [initial], "session_date": "2026-12-29", "strategy_last_ts": initial["timestamp"]}, {"weights.bin": b"frozen-model"}, ["a" * 64]

    def _decide(self, config, state, artifacts, current):
        self.assertEqual(artifacts["weights.bin"], b"frozen-model")
        self.assertTrue(all(b["timestamp"] < current["timestamp"] for b in state["bars"]))
        state["bars"].append(current)
        state["strategy_last_ts"] = current["timestamp"]
        return self.signal

    async def create(self, **config):
        result = await self.engine.create({"canonical_symbol": "NASDAQ:AAPL", "interval": "1m",
                                           "starting_capital": 1000, **config})
        self.assertEqual(result["status"], "RUNNING", result)
        return result["session_id"]

    async def close_bar(self, sid, **extra):
        await self.engine.process_event(sid, bar(NOW - 61, **extra))

    async def quote(self, sid, **extra):
        self.clock += .01
        quote = {"type": "quote", "symbol": self.engine.detail(sid)["canonical_symbol"], "timestamp": self.clock,
                 "received_at_utc": dt.datetime.fromtimestamp(self.clock, UTC).isoformat(), "price": 100,
                 "timestamp_trusted": True, "feed_delay_sec": 0, **extra}
        await self.engine.process_event(sid, quote)

    async def restart(self):
        await self.engine.shutdown()
        # Use a fresh SQLite connection as a real process restart would.
        self.store.close()
        self.store = RunHistoryStore(self.path / "runs.db")
        self.addCleanup(self.store.close)
        self.engine = PaperTradingEngine(self.store, self.hub, self.updates.append)
        self.addAsyncCleanup(self.engine.shutdown)
        await self.engine.recover()

    async def test_quote_updates_are_bounded_and_full_detail_is_preserved(self):
        sid = await self.create()
        with self.store.paper_transaction() as conn:
            conn.executemany("INSERT INTO paper_equity_points VALUES(?,?,?,?,?,?,?,?,?,?)",
                             ((sid, i, "date", 1000, 1000, 0, 100, 0, None, 0) for i in range(23400)))
        await self.quote(sid)
        update = self.updates[-1]
        self.assertLess(len(json.dumps(update)), 100000)
        self.assertEqual(update["equity_points"][-1]["ts"], int(self.clock))
        self.assertEqual(len(self.engine.detail(sid)["equity_points"]), 23401)
        self.engine.has_listeners = lambda _: False
        with patch.object(self.engine, "detail") as detail:
            self.engine._notify(sid)
            detail.assert_not_called()

    async def test_v2_is_opt_in_atomic_and_idempotent(self):
        self.assertEqual(self.store.get_schema_version(), 2)
        self.assertTrue(self.store.last_backup_path.exists())
        backup = self.store.last_backup_path
        self.store.ensure_paper_schema()
        self.assertEqual(self.store.last_backup_path, backup)
        historical = RunHistoryStore(self.path / "historical.db")
        try:
            self.assertEqual(historical.get_schema_version(), 1)
            historical._migration_hook = lambda conn, stage: (_ for _ in ()).throw(RuntimeError("rollback"))
            with self.assertRaises(RuntimeError):
                historical.ensure_paper_schema()
            self.assertEqual(historical.get_schema_version(), 1)
            self.assertFalse(historical.paper_rows("SELECT name FROM sqlite_master WHERE name='paper_sessions'"))
        finally:
            historical.close()

    async def test_crash_1_before_artifact_publication(self):
        self.engine._fault = lambda stage: (_ for _ in ()).throw(Crash()) if stage == "before_artifact_publish" else None
        with self.assertRaises(Crash):
            await self.engine.create({"canonical_symbol": "NASDAQ:AAPL", "interval": "1m"})
        sid = self.engine.list_sessions()[0]["session_id"]
        self.assertTrue((self.engine.root / (sid + ".tmp")).exists())
        await self.restart()
        self.assertEqual(self.engine.detail(sid)["status"], "FAILED")
        self.assertFalse((self.engine.root / (sid + ".tmp")).exists())
        self.assertEqual(self.warmup.await_count, 1)

    async def test_crash_2_missing_or_corrupt_artifacts_fail_closed(self):
        for corrupt in (False, True):
            sid = await self.create()
            weight = self.engine.root / sid / "weights.bin"
            if corrupt:
                weight.write_bytes(b"corrupt")
            else:
                weight.unlink()
            await self.restart()
            detail = self.engine.detail(sid)
            self.assertEqual((detail["status"], detail["error_message"]), ("FAILED", "ARTIFACT_CHECKSUM_MISMATCH"))
            self.assertEqual(detail["cash"], 1000)
        self.assertEqual(self.warmup.await_count, 2)

    async def test_crash_3_corrupt_mutable_state_preserves_ledger(self):
        sid = await self.create()
        await self.close_bar(sid)
        await self.quote(sid)
        before = self.engine.detail(sid)
        with self.store.paper_transaction() as conn:
            conn.execute("UPDATE paper_sessions SET mutable_state_json='bad' WHERE session_id=?", (sid,))
        await self.restart()
        after = self.engine.detail(sid)
        self.assertEqual(after["error_message"], "CORRUPT_MUTABLE_STATE")
        self.assertEqual(after["fills"], before["fills"])
        self.assertEqual(after["cash"], before["cash"])

    async def test_corrupt_bar_does_not_prevent_other_sessions_recovering(self):
        sid = await self.create()
        healthy = await self.create()
        with self.store.paper_transaction() as conn:
            conn.execute("UPDATE paper_sessions SET mutable_state_json=? WHERE session_id=?",
                         ('{"bars":[{}]}', sid))
        await self.restart()
        self.assertEqual(self.engine.detail(sid)["error_message"], "CORRUPT_MUTABLE_STATE")
        self.assertEqual(self.engine.detail(healthy)["status"], "PAUSED")

    async def test_crash_4_sqlite_failure_rolls_back_everything(self):
        sid = await self.create()
        await self.close_bar(sid)
        before = self.engine.detail(sid)
        with self.store.paper_transaction() as conn:
            conn.execute("CREATE TRIGGER reject_paper_update BEFORE UPDATE ON paper_sessions BEGIN SELECT RAISE(ABORT,'injected'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            await self.quote(sid)
        self.assertEqual(self.engine.detail(sid), before)
        with self.store.paper_transaction() as conn:
            conn.execute("DROP TRIGGER reject_paper_update")
        await self.quote(sid)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)

    async def test_crash_5_pre_commit_recovery_advances_indicators_without_fills(self):
        sid = await self.create()
        before = self.engine.detail(sid)
        self.engine._fault = lambda stage: (_ for _ in ()).throw(Crash()) if stage == "before_bar_commit" else None
        with self.assertRaises(Crash):
            await self.close_bar(sid)
        self.assertEqual(self.engine.detail(sid), before)
        def reconcile(config, state, provider):
            state = copy.deepcopy(state)
            state["bars"].append(bar(NOW - 61))
            return state
        self.reconcile.side_effect = reconcile
        await self.restart()
        after = self.engine.detail(sid)
        self.assertEqual(after["last_processed_bar_ts"], int(NOW - 61))
        self.assertEqual(after["status"], "PAUSED")
        self.assertEqual(after["fills"], [])
        self.assertEqual(self.warmup.await_count, 1)

    async def test_crash_6_post_commit_replay_cannot_duplicate_fill(self):
        sid = await self.create()
        await self.close_bar(sid)
        self.engine._fault = lambda stage: (_ for _ in ()).throw(Crash()) if stage == "after_bar_commit" else None
        with self.assertRaises(Crash):
            await self.quote(sid)
        before = self.engine.detail(sid)
        self.assertEqual(len(before["fills"]), 1)
        await self.restart()
        await self.engine.action(sid, "resume")
        await self.close_bar(sid)
        await self.quote(sid)
        after = self.engine.detail(sid)
        self.assertEqual(after["fills"], before["fills"])
        self.assertEqual(after["cash"], before["cash"])

    async def test_crash_7_concurrent_recovery_serialized(self):
        sid = await self.create(auto_resume=True)
        await self.engine.shutdown()
        self.engine = PaperTradingEngine(self.store, self.hub, self.updates.append)
        self.addAsyncCleanup(self.engine.shutdown)
        async def slow(config, state, provider):
            await asyncio.sleep(0)
            return copy.deepcopy(state)
        self.reconcile.side_effect = slow
        await asyncio.gather(self.engine.recover(), self.engine.recover())
        self.assertEqual(self.reconcile.await_count, 1)
        self.assertEqual(self.engine.detail(sid)["status"], "RUNNING")
        self.assertEqual(len(self.hub.subscribers), 1)

    async def test_crash_8_paused_session_untouched(self):
        sid = await self.create(auto_resume=True)
        await self.engine.action(sid, "pause")
        before = self.engine.detail(sid)
        await self.restart()
        self.assertEqual(self.engine.detail(sid), before)
        self.assertEqual(self.reconcile.await_count, 0)

    async def test_crash_9_pending_flatten_requires_explicit_confirmation(self):
        sid = await self.create()
        await self.close_bar(sid)
        await self.quote(sid)
        await self.engine.action(sid, "flatten")
        self.assertEqual(self.engine.detail(sid)["status"], "FLATTENING")
        await self.restart()
        detail = self.engine.detail(sid)
        self.assertEqual(detail["status"], "PAUSED")
        self.assertFalse(detail["pending_flatten"])
        self.assertGreater(detail["position_qty"], 0)
        self.assertIn("PENDING_FLATTEN_INTERRUPTED", [e["event_type"] for e in detail["events"]])
        await self.quote(sid)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)

    async def test_crash_10_late_correction_updates_bars_without_reexecution(self):
        sid = await self.create()
        await self.close_bar(sid)
        await self.quote(sid)
        before = self.engine.detail(sid)
        await self.close_bar(sid, close=105, event_kind="late_correction", is_finalized=False)
        after = self.engine.detail(sid)
        self.assertEqual(after["fills"], before["fills"])
        self.assertEqual(after["last_processed_bar_ts"], before["last_processed_bar_ts"])
        self.assertEqual(after["bars"][-1]["close"], 105)
        self.assertEqual(after["events"][-1]["event_type"], "LATE_BAR_CORRECTION")

    async def test_quote_eligibility_rejects_predecision_stale_ambiguous_and_crossed(self):
        sid = await self.create()
        await self.close_bar(sid)
        for quote in ({"received_at_utc": NOW - 1}, {"timestamp": NOW - 60},
                      {"timestamp_trusted": False}, {"timestamp_trusted": False, "market_activity": True, "timestamp": NOW - 60}, {"is_stale": True}, {"bid": 102, "ask": 101}):
            await self.quote(sid, **quote)
            self.assertEqual(self.engine.detail(sid)["fills"], [])
        await self.quote(sid)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)

    async def test_unknown_feed_delay_grants_no_time_allowance(self):
        sid = await self.create()
        await self.close_bar(sid, feed_delay_sec=None)
        await self.quote(sid, timestamp=NOW - 900, feed_delay_sec=None)
        self.assertFalse(self.engine.detail(sid)["fills"])
        await self.quote(sid, feed_delay_sec=None)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)

    async def test_delayed_clock_and_proven_activity(self):
        sid = await self.create()
        self.clock = NOW + 900
        await self.close_bar(sid, feed_delay_sec=900)
        await self.quote(sid, timestamp=self.clock - 900, feed_delay_sec=900, timestamp_trusted=False, market_activity=False)
        self.assertFalse(self.engine.detail(sid)["fills"])
        await self.quote(sid, timestamp=self.clock - 900, feed_delay_sec=900, timestamp_trusted=False, market_activity=True)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)
        await self.engine.action(sid, "flatten-and-stop")
        await self.quote(sid, timestamp=self.clock - 900, feed_delay_sec=900)
        self.assertEqual(self.engine.detail(sid)["status"], "STOPPED")

    async def test_session_closed_and_invalid_quotes_never_fill(self):
        sid = await self.create()
        await self.close_bar(sid)
        for price in (0, -1, float("nan"), float("inf")):
            await self.quote(sid, price=price)
            self.assertFalse(self.engine.detail(sid)["fills"])
        self.clock = dt.datetime(2026, 12, 29, 22, tzinfo=UTC).timestamp()
        await self.quote(sid)
        self.assertFalse(self.engine.detail(sid)["fills"])

    async def test_lifecycle_safe_delete_durable_archive_and_snapshot_release(self):
        sid = await self.create()
        self.assertIn("a" * 64, self.store.get_referenced_snapshot_shas())
        with self.assertRaises(HTTPException) as error:
            await self.engine.delete(sid)
        self.assertEqual(error.exception.status_code, 409)
        await self.close_bar(sid)
        await self.quote(sid)
        for operation in (lambda: self.engine.action(sid, "stop"), lambda: self.engine.delete(sid)):
            with self.assertRaises(HTTPException) as error:
                await operation()
            self.assertEqual(error.exception.status_code, 409)
        await self.engine.action(sid, "flatten")
        await self.quote(sid, price=110)
        self.assertEqual(self.engine.detail(sid)["status"], "PAUSED")
        self.assertEqual(self.engine.detail(sid)["position_qty"], 0)
        await self.engine.action(sid, "stop")
        result = await self.engine.delete(sid)
        archive = Path(result["archive_path"])
        self.assertEqual(hashlib.sha256(archive.read_bytes()).hexdigest(), result["archive_sha256"])
        self.assertEqual(len(json.loads(archive.read_text())["fills"]), 2)
        self.assertFalse((self.engine.root / sid).exists())
        self.assertNotIn("a" * 64, self.store.get_referenced_snapshot_shas())
        for table in ("paper_orders_fills", "paper_equity_points", "paper_events_audit"):
            self.assertEqual(self.store.paper_rows(f"SELECT * FROM {table} WHERE session_id=?", (sid,)), [])

    async def test_archive_failure_preserves_session_and_artifacts(self):
        sid = await self.create()
        await self.engine.action(sid, "stop")
        with patch.object(paper_engine.os, "fsync", side_effect=OSError("disk failure")):
            with self.assertRaises(OSError):
                await self.engine.delete(sid)
        self.assertEqual(self.engine.detail(sid)["status"], "STOPPED")
        self.assertTrue((self.engine.root / sid / "manifest.json").exists())

    async def test_quote_first_rollover_persists_gap_without_replaying_old_session(self):
        sid = await self.create()
        await self.close_bar(sid)
        await self.quote(sid)
        self.clock += 86400
        gap = bar(self.clock - 61)
        self.reconcile.side_effect = lambda cfg, state, provider: dict(state, bars=state["bars"] + [gap])
        await self.quote(sid)
        self.assertEqual(self.engine.detail(sid)["last_processed_bar_ts"], gap["timestamp"])
        await self.close_bar(sid, event_kind="late_correction", is_finalized=False)
        await self.quote(sid)
        self.assertEqual(self.reconcile.await_count, 1)
        self.assertEqual(len(self.engine.detail(sid)["fills"]), 1)

    async def test_initial_attachment_can_retry_with_frozen_artifacts(self):
        with patch.object(self.hub, "subscribe_quotes", side_effect=TimeoutError):
            detail = await self.engine.create({"canonical_symbol": "NASDAQ:AAPL"})
        self.assertEqual(detail["status"], "PAUSED")
        result = await self.engine.action(detail["session_id"], "resume")
        self.assertEqual(result["status"], "RUNNING")
        self.assertEqual(self.warmup.await_count, 1)

    async def test_preopen_flatten_rechecks_revision_on_opening_quote(self):
        sid = await self.create()
        await self.close_bar(sid)
        await self.quote(sid)
        await self.engine.action(sid, "pause")
        self.clock = dt.datetime(2026, 12, 30, 14, 29, 57, tzinfo=UTC).timestamp()
        before = await self.engine.action(sid, "flatten-and-stop")
        self.reconcile.side_effect = ValueError("CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        self.clock += 4
        await self.quote(sid, price=50)
        after = self.engine.detail(sid)
        self.assertEqual(after["status"], "PAUSED")
        self.assertFalse(after["pending_flatten"])
        for key in ("fills", "equity_points", "position_qty", "cash"):
            self.assertEqual(after[key], before[key])

    async def test_consumer_interruption_clears_flatten_intent(self):
        for overflow in (True, False):
            sid = await self.create()
            await self.close_bar(sid)
            await self.quote(sid)
            await self.engine.action(sid, "flatten-and-stop")
            sub = self.engine._subscriptions[sid]
            task = self.engine._tasks[sid]
            await asyncio.sleep(0)
            for _ in range(513 if overflow else 1):
                sub.deliver(bar(self.clock, close=-1))
            await asyncio.wait_for(task, 2)
            detail = self.engine.detail(sid)
            self.assertEqual(detail["status"], "PAUSED")
            self.assertFalse(detail["pending_flatten"])
            self.assertIn("PENDING_FLATTEN_INTERRUPTED", [e["event_type"] for e in detail["events"]])
            await self.engine.action(sid, "resume")
            await self.quote(sid)
            self.assertEqual(self.engine.detail(sid)["position_qty"], 10)

    async def test_covered_bootstrap_and_unchanged_forming_do_no_io(self):
        sid = await self.create()
        with patch.object(self.engine, "_transaction", wraps=self.engine._transaction) as tx:
            await self.engine.process_event(sid, bar(NOW - 86400, event_kind="bootstrap", is_finalized=False))
            await self.engine.process_event(sid, bar(NOW, event_kind="forming", is_finalized=False))
            self.reconcile.assert_not_awaited()
            tx.assert_not_called()

    async def test_new_close_replaces_expired_mark(self):
        sid = await self.create()
        await self.close_bar(sid)
        await self.quote(sid)
        self.clock += 60
        await self.engine.process_event(sid, bar(NOW - 1, close=120))
        detail = self.engine.detail(sid)
        self.assertEqual(detail["equity"], 1200)
        self.assertEqual(detail["equity_points"][-1]["equity"], 1200)

    async def test_corrupt_peak_cannot_auto_resume(self):
        sid = await self.create(auto_resume=True)
        row = self.engine._row(sid)
        state = self.engine._state(row)
        state["equity_peak"] = "bad"
        with self.store.paper_transaction() as conn:
            self.engine._save(conn, row, state)
        await self.restart()
        self.assertEqual(self.engine.detail(sid)["error_message"], "CORRUPT_MUTABLE_STATE")

    async def test_interrupt_retains_existing_pins_when_snapshot_is_missing(self):
        for restart in (False, True):
            sid = await self.create()
            await self.close_bar(sid)
            await self.quote(sid)
            await self.engine.action(sid, "flatten-and-stop")
            with patch.object(PaperTradingEngine, "_transaction", side_effect=FileNotFoundError):
                if restart:
                    await self.restart()
                else:
                    sub = self.engine._subscriptions[sid]
                    task = self.engine._tasks[sid]
                    for _ in range(513):
                        sub.deliver(bar(NOW))
                    await asyncio.wait_for(task, 2)
            detail = self.engine.detail(sid)
            self.assertEqual(detail["status"], "PAUSED")
            self.assertFalse(detail["pending_flatten"])
            self.assertEqual(detail["position_qty"], 10)
            self.assertIn("PENDING_FLATTEN_INTERRUPTED", [e["event_type"] for e in detail["events"]])

    async def test_reconciled_close_replaces_quote_inside_bar(self):
        for restart in (False, True):
            sid = await self.create()
            await self.close_bar(sid)
            await self.quote(sid)
            ts = int(self.clock // 60 * 60)
            self.clock += 60
            self.reconcile.side_effect = lambda cfg, state, provider: dict(state, bars=state["bars"] + [bar(ts, 120)])
            if restart:
                await self.restart()
            else:
                await self.engine.action(sid, "pause")
                await self.engine.action(sid, "resume")
            self.assertEqual(self.engine.detail(sid)["equity"], 1200)
            await self.engine.action(sid, "pause")

    async def test_live_revision_pauses_before_decision(self):
        sid = await self.create()
        await self.close_bar(sid)
        await self.quote(sid)
        before = self.engine.detail(sid)
        self.reconcile.side_effect = ValueError("CORPORATE_ACTION_RECONCILIATION_REQUIRED: missing details")
        self.clock += 86400
        await self.engine.process_event(sid, bar(NOW + 86400 - 61))
        after = self.engine.detail(sid)
        self.assertEqual(after["status"], "PAUSED")
        self.assertEqual(after["error_message"], "CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        for key in ("cash", "position_qty", "avg_entry_price", "fills", "equity_points", "bars"):
            self.assertEqual(after[key], before[key])

    async def test_unverified_revision_preserves_ledger_across_restart(self):
        sid = await self.create(auto_resume=True)
        await self.close_bar(sid)
        await self.quote(sid)
        before = self.engine.detail(sid)
        self.reconcile.side_effect = ValueError("CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        await self.restart()
        row = self.engine.detail(sid)
        self.assertEqual(row["status"], "PAUSED")
        self.assertEqual(row["error_message"], "CORPORATE_ACTION_RECONCILIATION_REQUIRED")
        for action in ("resume", "flatten", "flatten-and-stop"):
            with self.assertRaises(HTTPException) as caught:
                await self.engine.action(sid, action)
            self.assertEqual(caught.exception.status_code, 409)
        self.reconcile.side_effect = lambda config, state, provider: state
        with self.assertRaises(HTTPException):
            await self.engine.action(sid, "resume")
        for key in ("cash", "position_qty", "avg_entry_price", "fills", "equity_points", "bars"):
            self.assertEqual(self.engine.detail(sid)[key], before[key])
        self.reconcile.side_effect = lambda config, state, provider: dict(
            state, corporate_actions=[{"id": "split", "timestamp": int(NOW), "split_ratio": 2}])
        restored = await self.engine.action(sid, "resume")
        self.assertEqual(restored["position_qty"], before["position_qty"] * 2)
        self.assertIsNone(restored["error_message"])

    async def test_corporate_split_dividend_applied_once_atomically(self):
        sid = await self.create(adjustment="dividends")
        await self.close_bar(sid)
        await self.quote(sid)
        before = self.engine.detail(sid)
        await self.engine.action(sid, "pause")
        def reconcile(config, state, provider):
            state = copy.deepcopy(state)
            state["corporate_actions"] = [{"id": "split-dividend", "timestamp": int(NOW), "split_ratio": 2, "dividend_per_share": 1}]
            return state
        self.reconcile.side_effect = reconcile
        after = await self.engine.action(sid, "resume")
        self.assertEqual(after["position_qty"], 2 * before["position_qty"])
        self.assertEqual(after["avg_entry_price"], before["avg_entry_price"] / 2)
        self.assertEqual(after["cash"], before["cash"] + after["position_qty"])
        await self.engine.action(sid, "pause")
        repeated = await self.engine.action(sid, "resume")
        self.assertEqual(repeated["cash"], after["cash"])
        self.assertEqual(repeated["position_qty"], after["position_qty"])

    async def test_cash_cost_and_size_match_controlled_historical_fills(self):
        sid = await self.create(commission_pct=1, slippage_bps=10, fallback_half_spread_bps=20)
        await self.close_bar(sid)
        await self.quote(sid, price=100)
        buy = self.engine.detail(sid)["fills"][0]
        expected_buy = 100 * 1.002 * 1.001
        qty = int(1000 / (expected_buy * 1.01))
        self.assertEqual(buy["qty"], qty)
        self.assertAlmostEqual(buy["fill_price"], expected_buy)
        self.assertAlmostEqual(buy["cash_after"], 1000 - qty * expected_buy * 1.01)
        await self.engine.action(sid, "flatten-and-stop")
        await self.quote(sid, price=110)
        result = self.engine.detail(sid)
        manual = result["fills"][-1]
        self.assertEqual(manual["chart_ts"], result["bars"][-1]["timestamp"])
        self.assertNotEqual(manual["bar_ts"], manual["chart_ts"])
        expected_sell = 110 * .998 * .999
        expected_final = 1000 - qty * expected_buy * 1.01 + qty * expected_sell * .99
        self.assertAlmostEqual(result["cash"], expected_final)
        self.assertAlmostEqual(result["realized_pnl"], expected_final - 1000)
        self.assertEqual(result["status"], "STOPPED")

    async def test_crypto_fractional_step_and_minimum_notional(self):
        sid = await self.create(canonical_symbol="BINANCE:BTCUSDT", starting_capital=100)
        await self.close_bar(sid, symbol="BINANCE:BTCUSDT")
        await self.quote(sid, price=30000)
        fill = self.engine.detail(sid)["fills"][0]
        self.assertAlmostEqual(fill["qty"], .003333)
        sid2 = await self.create(canonical_symbol="BINANCE:BTCUSDT", starting_capital=9)
        await self.close_bar(sid2, symbol="BINANCE:BTCUSDT")
        await self.quote(sid2, price=30000)
        self.assertFalse(self.engine.detail(sid2)["fills"])

    async def test_queue_consumption_isolation_and_shutdown(self):
        sid = await self.create()
        sub = self.engine._subscriptions[sid]
        sub.deliver(bar(NOW - 61, symbol="NASDAQ:NVDA"))
        sub.deliver(bar(NOW - 61))
        await asyncio.sleep(0)
        self.assertEqual(self.engine.detail(sid)["last_processed_bar_ts"], int(NOW - 61))
        await self.engine.shutdown()
        self.assertFalse(self.engine._tasks)
        self.assertFalse(self.hub.subscribers)


if __name__ == "__main__":
    unittest.main()
