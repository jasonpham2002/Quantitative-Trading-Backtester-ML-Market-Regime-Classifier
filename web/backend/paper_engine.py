"""Persistent paper simulation. Mutable strategy and financial state share one commit."""
from __future__ import annotations

import asyncio
from bisect import bisect_right
import copy
from contextlib import contextmanager
import fcntl
import datetime as dt
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import shutil
import time
import uuid

from fastapi import HTTPException

if __package__:
    from .history import RunHistoryStore
    from .live_manager import _resolve_calendar
else:
    from history import RunHistoryStore
    from live_manager import _resolve_calendar

log = logging.getLogger(__name__)
UTC = dt.timezone.utc
_recovery_lock = asyncio.Lock()
_REVISION = "CORPORATE_ACTION_RECONCILIATION_REQUIRED"


def _json(value):
    return json.dumps(value, allow_nan=False, separators=(",", ":"), sort_keys=True)


def _number(value, *, positive=False):
    if isinstance(value, bool):
        raise ValueError("Boolean is not a price or quantity")
    result = float(value)
    if not math.isfinite(result) or (positive and result <= 0):
        raise ValueError("Invalid numeric value")
    return result


def _feed_delay(event):
    # Unknown delay grants no extra time to an old quote.
    value = event.get("feed_delay_sec")
    return 0 if value is None else max(0, _number(value))


def _timestamp(value):
    if isinstance(value, str):
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("Timestamp must include timezone")
        return parsed.timestamp()
    return _number(value)


def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class PaperTradingEngine:
    def __init__(self, store: RunHistoryStore, live_manager, on_update, *, cache=None):
        self.store = store
        self.live_manager = live_manager
        self.provider = cache if cache is not None else live_manager.provider
        self.cache = cache
        self.on_update = on_update
        self.has_listeners = lambda sid: True
        self.root = store.db_path.parent / "paper_models"
        self._locks = {}
        self._subscriptions = {}
        self._tasks = {}
        self._quotes = {}
        self._identities = {}
        self._closed = False
        self._recovered = False
        store.ensure_paper_schema()

    def _fault(self, stage):
        """Fault-injection seam; production has no injected failures."""

    def _lock(self, sid):
        return self._locks.setdefault(sid, asyncio.Lock())

    def _row(self, sid):
        rows = self.store.paper_rows("SELECT * FROM paper_sessions WHERE session_id=?", (sid,))
        if not rows:
            raise HTTPException(404, "Paper session not found")
        return rows[0]

    def list_sessions(self):
        return [self._present(row) for row in self.store.paper_rows(
            "SELECT * FROM paper_sessions ORDER BY created_at DESC")]

    @staticmethod
    def _mark(row, state):
        latest_bar = max(state.get("last_bar_close_ts", 0), row["last_processed_bar_ts"] or 0)
        if row["last_quote_price"] and (row["last_quote_ts"] or 0) >= latest_bar:
            return row["last_quote_price"]
        return state["bars"][-1]["close"] if state.get("bars") else 0

    def _present(self, row):
        row = dict(row)
        row["config"] = json.loads(row.pop("config_json"))
        try:
            state = json.loads(row.pop("mutable_state_json"))
        except (ValueError, TypeError):
            state = {}
        row["bars"] = state.get("bars", []) if isinstance(state, dict) else []
        if row["error_message"] == "CORRUPT_MUTABLE_STATE":
            row["bars"] = []
        if isinstance(state, dict):
            row["data_provenance"] = state.get("data_provenance")
            row["pit_disclosures"] = state.get("pit_disclosures", [])
        row["auto_resume"] = bool(row["auto_resume"])
        row["pending_flatten"] = bool(row["pending_flatten"])
        mark = self._mark(row, state) if row["bars"] else row["last_quote_price"] or 0
        row["equity"] = row["cash"] + row["position_qty"] * mark
        row["unrealized_pnl"] = row["position_qty"] * (mark - (row["avg_entry_price"] or mark))
        row["total_return_pct"] = (row["equity"] / row["starting_capital"] - 1) * 100
        return row

    def detail(self, session_id, *, recent=False):
        result = self._present(self._row(session_id))
        for key, table, order in (("fills", "paper_orders_fills", "fill_ts DESC, fill_id"),
                                  ("equity_points", "paper_equity_points", "ts"),
                                  ("events", "paper_events_audit", "event_id")):
            limit = " LIMIT 32" if recent else ""
            rows = self.store.paper_rows(
                f"SELECT * FROM {table} WHERE session_id=? ORDER BY {order} DESC{limit}", (session_id,))
            result[key] = rows[::-1]
        # Manual orders have a unique microsecond identity independent of the plotted bar.
        timestamps = [b["timestamp"] for b in result["bars"]]
        for fill in result["fills"]:
            if fill["reason"] == "manual_flatten":
                idx = bisect_right(timestamps, fill["decision_ts"]) - 1
                if idx >= 0:
                    fill["chart_ts"] = timestamps[idx]
        if recent:
            result["recent"] = True
            result["bars"] = result["bars"][-32:]
        return result

    def _notify(self, sid):
        try:
            if self.has_listeners(sid):
                self.on_update(self.detail(sid, recent=True))
        except Exception:
            log.exception("Paper update delivery failed")

    def _event(self, conn, sid, kind, detail=None):
        conn.execute("INSERT INTO paper_events_audit(session_id,ts,event_type,detail_json) VALUES(?,?,?,?)",
                     (sid, time.time(), kind, _json(detail or {})))

    def _save(self, conn, row, state):
        row["updated_at"] = time.time()
        for key in ("last_processed_bar_ts", "last_signal", "last_ml_prob", "pending_flatten", "state_schema_version"):
            state[key] = row[key]
        row["mutable_state_json"] = _json(state)
        provenance = state.get("data_provenance") or {}
        references = list(provenance.get("snapshot_refs") or ())
        for key, kind in (("snapshot_sha256", "ohlcv"), ("replay_manifest_id", "ohlcv"), ("input_manifest_id", "input_manifest")):
            if provenance.get(key):
                references.append({"kind": kind, "snapshot_sha256": provenance[key]})
        for ref in references:
            for sha in (ref.get("snapshot_sha256"), ref.get("replay_manifest_id")):
                if sha:
                    if not isinstance(sha, str) or len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha):
                        raise ValueError("Invalid paper snapshot reference")
                    conn.execute("INSERT OR IGNORE INTO paper_snapshot_refs VALUES(?,?,?)", (row["session_id"], ref["kind"], sha))
        cols = [key for key in row if key != "session_id"]
        conn.execute("UPDATE paper_sessions SET " + ",".join(f"{key}=?" for key in cols) +
                     " WHERE session_id=?", tuple(row[key] for key in cols) + (row["session_id"],))

    def _state(self, row):
        state = json.loads(row["mutable_state_json"])
        if row["state_schema_version"] != 1 or not isinstance(state, dict) or not isinstance(state.get("bars"), list) or not state["bars"]:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        # Reject non-finite values as well as syntactically broken JSON.
        _json(state)
        for key in ("last_processed_bar_ts", "last_signal", "last_ml_prob", "pending_flatten", "state_schema_version"):
            if key not in state or state[key] != row[key]:
                raise ValueError("CORRUPT_MUTABLE_STATE")
        if type(state["state_schema_version"]) is not int or type(state["last_signal"]) is not int or state["last_signal"] not in {0, 1}:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        if type(state["pending_flatten"]) is not int or state["pending_flatten"] not in (0, 1) or (state["last_ml_prob"] is not None and not 0 <= _number(state["last_ml_prob"]) <= 1):
            raise ValueError("CORRUPT_MUTABLE_STATE")
        config = json.loads(row["config_json"])
        for key in ("canonical_symbol", "interval", "adjustment", "session_type", "execution_mode", "strategy", "starting_capital"):
            if config[key] != row[key]:
                raise ValueError("CORRUPT_MUTABLE_STATE")
        if config.get("effective_adjustment", row["effective_adjustment"]) != row["effective_adjustment"]:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        for key, maximum in (("commission_pct", 5), ("slippage_bps", 500), ("fallback_half_spread_bps", 500), ("max_quote_age_secs", 60)):
            if not 0 <= _number(config[key], positive=key == "max_quote_age_secs") <= maximum:
                raise ValueError("CORRUPT_MUTABLE_STATE")
        if "fractional_qty_allowed" in config and type(config["fractional_qty_allowed"]) is not bool:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        if "qty_step" in config:
            step = _number(config["qty_step"], positive=True)
            if not config.get("fractional_qty_allowed", False) and not step.is_integer():
                raise ValueError("CORRUPT_MUTABLE_STATE")
        if "min_order_notional" in config and _number(config["min_order_notional"]) < 0:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        _number(row["starting_capital"], positive=True)
        for key in ("cash", "position_qty", "total_fees"):
            if _number(row[key]) < 0:
                raise ValueError("CORRUPT_MUTABLE_STATE")
        _number(row["realized_pnl"])
        close_ts = state.get("last_bar_close_ts", 0)
        if not isinstance(close_ts, (int, float)) or _number(close_ts) < 0:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        peak = state.get("equity_peak", row["starting_capital"])
        if not isinstance(peak, (int, float)) or _number(peak) < 0:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        if row["position_qty"]:
            _number(row["avg_entry_price"], positive=True)
            if not 0 <= _number(state["entry_commission"]) <= row["total_fees"]:
                raise ValueError("CORRUPT_MUTABLE_STATE")
        elif row["avg_entry_price"] is not None or state.get("entry_commission", 0) != 0:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        for bar in state["bars"]:
            stamp = _number(bar["timestamp"])
            if stamp < 0 or not stamp.is_integer():
                raise ValueError("CORRUPT_MUTABLE_STATE")
            for key in ("open", "high", "low", "close"):
                _number(bar[key], positive=True)
            if not bar["low"] <= min(bar["open"], bar["close"]) <= max(bar["open"], bar["close"]) <= bar["high"]:
                raise ValueError("CORRUPT_MUTABLE_STATE")
            if bar["volume"] is not None and _number(bar["volume"]) < 0:
                raise ValueError("CORRUPT_MUTABLE_STATE")
        stamps = [int(bar["timestamp"]) for bar in state["bars"]]
        if stamps != sorted(set(stamps)) or stamps[-1] != row["last_processed_bar_ts"]:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        strategy_ts = _number(state["strategy_last_ts"])
        if not strategy_ts.is_integer() or not 0 <= strategy_ts <= stamps[-1]:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        pending = state.get("pending_decision")
        if pending is not None:
            if not isinstance(pending, dict) or type(pending.get("signal")) is not int or pending["signal"] not in {0, 1} or type(pending.get("flatten")) is not bool:
                raise ValueError("CORRUPT_MUTABLE_STATE")
            for key in ("decision_ts", "market_decision_ts", "bar_ts", "close"):
                _number(pending[key], positive=True)
            if pending["flatten"] != bool(row["pending_flatten"]) or (pending["flatten"] and (pending["signal"] != 0 or type(state.get("flatten_stop")) is not bool)):
                raise ValueError("CORRUPT_MUTABLE_STATE")
        elif row["pending_flatten"]:
            raise ValueError("CORRUPT_MUTABLE_STATE")
        return state

    @contextmanager
    def _transaction(self, state):
        """Keep snapshot validation, reference registration and ledger commit safe from GC."""
        provenance = state.get("data_provenance") or {}
        lock = None
        cache = self.cache
        try:
            if provenance.get("snapshot_sha256") and provenance.get("replay_manifest_id"):
                if cache is None:
                    from pipeline import get_shared_cache
                    cache = get_shared_cache(provider=self.live_manager.provider)
                lock = cache._open_gc_lock(fcntl.LOCK_SH)
                cache.register_snapshot_reference(
                    snapshot_sha256=provenance["snapshot_sha256"],
                    replay_manifest_id=provenance["replay_manifest_id"],
                    extra_refs=provenance.get("snapshot_refs") or (),
                    input_manifest_id=provenance.get("input_manifest_id"),
                    register_fn=lambda *_: None,
                )
            with self.store.paper_transaction() as conn:
                yield conn
        finally:
            if lock is not None:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                lock.close()

    def _artifact_path(self, sid):
        path = self.root / sid
        if self.root.is_symlink() or path.is_symlink() or path.parent.resolve() != self.root.resolve():
            raise ValueError("Unsafe artifact directory")
        return path

    def _publish(self, sid, artifacts, state, config):
        self.root.mkdir(parents=True, exist_ok=True)
        final = self._artifact_path(sid)
        temp = self.root / (sid + ".tmp")
        temp.mkdir()
        try:
            hashes = {}
            for name, data in artifacts.items():
                relative = Path(name)
                if relative.is_absolute() or ".." in relative.parts or name == "manifest.json":
                    raise ValueError("Unsafe artifact name")
                target = temp / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                with target.open("xb") as fh:
                    fh.write(data)
                    fh.flush()
                    os.fsync(fh.fileno())
                hashes[name] = hashlib.sha256(data).hexdigest()
            manifest = {"artifact_schema_version": 1, "session_id": sid, "files": hashes,
                        "strategy": config["strategy"], "interval": config["interval"],
                        "warmup_snapshot_sha256": state.get("warmup_snapshot_sha256"),
                        "created_at_utc": dt.datetime.now(UTC).isoformat()}
            body = _json(manifest).encode()
            with (temp / "manifest.json").open("xb") as fh:
                fh.write(body)
                fh.flush()
                os.fsync(fh.fileno())
            for directory, _, _ in os.walk(temp, topdown=False):
                _fsync_dir(directory)
            self._fault("before_artifact_publish")
            os.replace(temp, final)
            _fsync_dir(self.root)
            self._fault("after_artifact_publish")
            return str(final), hashlib.sha256(body).hexdigest()
        except Exception:
            shutil.rmtree(temp, ignore_errors=True)
            raise

    def _artifacts(self, row):
        path = self._artifact_path(row["session_id"])
        if str(path) != row["model_artifact_dir"]:
            raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
        body = (path / "manifest.json").read_bytes()
        if hashlib.sha256(body).hexdigest() != row["model_manifest_sha256"]:
            raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
        manifest = json.loads(body)
        if manifest["artifact_schema_version"] != 1 or manifest["session_id"] != row["session_id"]:
            raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
        artifacts = {}
        for name, sha in manifest["files"].items():
            target = path / name
            if target.is_symlink() or not target.resolve().is_relative_to(path.resolve()):
                raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
            data = target.read_bytes()
            if hashlib.sha256(data).hexdigest() != sha:
                raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
            artifacts[name] = data
        return artifacts

    async def create(self, config):
        from tv_provider import normalize_adjustment, resolve_effective_adjustment
        from tv_symbols import is_crypto_identity

        if __package__:
            from . import paper_strategy
        else:
            import paper_strategy
        if self._closed:
            raise HTTPException(503, "Paper engine is shutting down")
        config = copy.deepcopy(config)
        symbol = config.get("canonical_symbol")
        if not isinstance(symbol, str) or ":" not in symbol:
            raise HTTPException(422, "Paper sessions require a canonical EXCHANGE:SYMBOL")
        ident = await self.live_manager._resolve_symbol(symbol)
        config["canonical_symbol"] = ident.canonical_symbol
        config.setdefault("interval", "1m")
        config.setdefault("session_type", "regular")
        config.setdefault("adjustment", "splits")
        config.setdefault("strategy", "MACrossover")
        config.setdefault("execution_mode", "confirmed_close_live_quote")
        if config["execution_mode"] != "confirmed_close_live_quote":
            raise HTTPException(422, "Paper execution requires a supported live adjustment and confirmed quotes")
        try:
            config["adjustment"] = normalize_adjustment(config["adjustment"])
            config["effective_adjustment"], _ = resolve_effective_adjustment(ident, config["adjustment"])
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        crypto = is_crypto_identity(ident)
        config.setdefault("fractional_qty_allowed", crypto)
        config.setdefault("qty_step", 1e-6 if crypto else 1.0)
        config.setdefault("min_order_notional", 10.0 if crypto else 0.0)
        try:
            fractional = config["fractional_qty_allowed"]
            step = config["qty_step"] = _number(config["qty_step"], positive=True)
            minimum = config["min_order_notional"] = _number(config["min_order_notional"])
            if type(fractional) is not bool or (fractional and not crypto) or (not fractional and not step.is_integer()) or minimum < 0 or (crypto and step < 1e-6):
                raise ValueError("Invalid sizing for this asset")
            if crypto:
                config["min_order_notional"] = max(10.0, minimum)
        except (ValueError, TypeError, OverflowError) as exc:
            raise HTTPException(422, "Invalid paper quantity step, fractional sizing or minimum notional") from exc
        for key, default in (("starting_capital", 100000), ("commission_pct", 0), ("slippage_bps", 0),
                             ("fallback_half_spread_bps", 0), ("max_quote_age_secs", 5)):
            try:
                config[key] = _number(config.get(key, default), positive=key in {"starting_capital", "max_quote_age_secs"})
                if config[key] < 0 or (key == "max_quote_age_secs" and config[key] > 60) or (key == "commission_pct" and config[key] > 5) or (key in {"slippage_bps", "fallback_half_spread_bps"} and config[key] > 500):
                    raise ValueError()
            except (ValueError, TypeError, OverflowError):
                raise HTTPException(422, f"Invalid {key}") from None
        sid = uuid.uuid4().hex
        self._identities[sid] = ident
        now = time.time()
        row = dict(session_id=sid, label=config.get("label") or symbol, status="INITIALIZING",
                   auto_resume=int(bool(config.get("auto_resume", False))), canonical_symbol=ident.canonical_symbol,
                   interval=config["interval"], adjustment=config["adjustment"], effective_adjustment=config["effective_adjustment"],
                   session_type=config["session_type"], live_transport="poll_historical" if config["session_type"] != "regular" else "ws_bars",
                   execution_mode=config["execution_mode"], strategy=config["strategy"], config_json=_json(config),
                   starting_capital=config["starting_capital"], cash=config["starting_capital"], position_qty=0,
                   avg_entry_price=None, realized_pnl=0, total_fees=0, last_processed_bar_ts=None, last_signal=0,
                   last_ml_prob=None, last_quote_price=None, last_quote_ts=None, pending_flatten=0,
                   state_schema_version=1, mutable_state_json=_json({"bars": []}), model_artifact_dir=None,
                   model_manifest_sha256=None, warmup_snapshot_sha256=None, error_message=None,
                   created_at=now, updated_at=now)
        with self.store.paper_transaction() as conn:
            conn.execute("INSERT INTO paper_sessions (" + ",".join(row) + ") VALUES (" +
                         ",".join("?" for _ in row) + ")", tuple(row.values()))
        try:
            self._status(sid, "WARMING_UP")
            state, artifacts, snapshots = await paper_strategy.warmup(config, self.provider)
            self._status(sid, "TRAINING_AND_PERSISTING")
            row = self._row(sid)
            row["model_artifact_dir"], row["model_manifest_sha256"] = self._publish(sid, artifacts, state, config)
            row["warmup_snapshot_sha256"] = state.get("warmup_snapshot_sha256") or (snapshots[0] if snapshots else None)
            row["last_processed_bar_ts"] = max((int(b["timestamp"]) for b in state["bars"]), default=None)
            row["status"] = "RUNNING"
            with self._transaction(state) as conn:
                self._save(conn, row, state)
                for snapshot in snapshots:
                    # Strategy supplies content IDs; pin all namespaces conservatively.
                    sha = snapshot.get("snapshot_sha256") if isinstance(snapshot, dict) else snapshot
                    kinds = [snapshot["kind"]] if isinstance(snapshot, dict) else ["ohlcv", "calendar", "fundamentals", "input_manifest"]
                    if not isinstance(sha, str) or len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha):
                        raise ValueError("Invalid warmup snapshot ID")
                    for kind in kinds:
                        conn.execute("INSERT OR IGNORE INTO paper_snapshot_refs VALUES(?,?,?)", (sid, kind, sha))
                self._event(conn, sid, "RUNNING")
        except Exception as exc:
            self._status(sid, "FAILED", type(exc).__name__)
        else:
            try:
                await self._attach(sid)
            except Exception:
                self._pause_execution(row, state, "SUBSCRIPTION_FAILED")
        self._notify(sid)
        return self.detail(sid)

    def _status(self, sid, status, error=None):
        with self.store.paper_transaction() as conn:
            conn.execute("UPDATE paper_sessions SET status=?,error_message=?,updated_at=? WHERE session_id=?",
                         (status, error, time.time(), sid))
            self._event(conn, sid, status, {"error": error} if error else None)

    async def _attach(self, sid):
        if sid in self._subscriptions:
            return
        row = self._row(sid)
        subscriber = self.live_manager.register_subscriber(kind="paper")
        self._subscriptions[sid] = subscriber
        try:
            await self.live_manager.subscribe_quotes(subscriber.subscriber_id, [row["canonical_symbol"]])
            await self.live_manager.subscribe_bars(subscriber.subscriber_id, row["canonical_symbol"], row["interval"], row["session_type"], adjustment=row["effective_adjustment"])
            self._tasks[sid] = asyncio.create_task(self._consume(sid, subscriber))
        except BaseException:
            await self._detach(sid)
            raise

    async def _detach(self, sid):
        task = self._tasks.pop(sid, None)
        if task and task is not asyncio.current_task():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        subscriber = self._subscriptions.pop(sid, None)
        if subscriber:
            await self.live_manager.unsubscribe_all(subscriber.subscriber_id)
        self._quotes.pop(sid, None)

    async def _consume(self, sid, subscriber):
        error = None
        try:
            while not self._closed:
                event = await subscriber.queue.get()
                if event is None:
                    error = "LIVE_STREAM_CLOSED"
                    break
                if subscriber.dropped_slow_events:
                    # A lost finalized bar requires explicit reconcile, never silent trading across a gap.
                    error = "LIVE_EVENT_OVERFLOW"
                    break
                await self.process_event(sid, event)
                if self._row(sid)["status"] not in {"RUNNING", "FLATTENING"}:
                    break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error = "LIVE_PROCESSING_" + type(exc).__name__
        finally:
            try:
                if error:
                    async with self._lock(sid):
                        row = self._row(sid)
                        if row["status"] in {"RUNNING", "FLATTENING"}:
                            self._pause_execution(row, self._state(row), error)
                            self._notify(sid)
            finally:
                await self._detach(sid)

    async def _identity(self, row):
        sid = row["session_id"]
        if sid not in self._identities:
            self._identities[sid] = await self.live_manager._resolve_symbol(row["canonical_symbol"])
        return self._identities[sid]

    def _corporate_actions(self, conn, row, state):
        applied = state.setdefault("applied_corporate_actions", [])
        for action in state.get("corporate_actions", []):
            aid = str(action["id"])
            if aid in applied:
                continue
            ratio = _number(action.get("split_ratio", 1), positive=True)
            dividend = _number(action.get("dividend_per_share", 0))
            if dividend < 0:
                raise ValueError("Invalid dividend")
            row["position_qty"] *= ratio
            if row["avg_entry_price"] is not None:
                row["avg_entry_price"] /= ratio
            if ratio != 1:
                if row["last_quote_price"] is not None:
                    row["last_quote_price"] /= ratio
                # The cached tick is on the old share basis and cannot authorize a fill.
                self._quotes.pop(row["session_id"], None)
            # Price history affects indicators only. Credit each verified event once.
            row["cash"] += row["position_qty"] * dividend
            applied.append(aid)
            if ratio != 1:
                self._event(conn, row["session_id"], "SPLIT_RECONCILED", action)
            if dividend:
                self._event(conn, row["session_id"], "DIVIDEND_CREDIT", action)
            self._event(conn, row["session_id"], "CORPORATE_ACTION_RECONCILED", action)

    async def _reconcile(self, row, state, *, cutoff=None):
        if __package__:
            from . import paper_strategy
        else:
            import paper_strategy
        config = json.loads(row["config_json"])
        if cutoff is not None:
            config["end_date"] = dt.datetime.fromtimestamp(cutoff, UTC).isoformat()
        checked_at = time.time()
        result = await paper_strategy.reconcile(config, copy.deepcopy(state), self.provider)
        if row["error_message"] == _REVISION and not any(
            str(action["id"]) not in state.get("applied_corporate_actions", [])
            for action in result.get("corporate_actions", [])
        ):
            raise ValueError(_REVISION)
        result.pop("pending_decision", None)
        result.pop("flatten_stop", None)
        ident = await self._identity(row)
        market_ts = cutoff if cutoff is not None else checked_at - max(0, getattr(ident, "feed_delay_sec", 0) or 0)
        calendar = _resolve_calendar(ident)
        result["last_bar_close_ts"] = calendar.bar_close_utc(
            result["bars"][-1]["timestamp"], row["interval"], row["session_type"],
            provider_hint=ident.provider_exchange,
        ).timestamp()
        instant = dt.datetime.fromtimestamp(market_ts, UTC)
        session = calendar.utc_to_session_date(instant, provider_hint=ident.provider_exchange)
        # A pre-open refresh cannot verify the opening share basis.
        if calendar.is_session(session) and instant >= calendar.session_window_bounds(session, row["session_type"]).open_utc:
            result["session_date"] = session
        return result

    def _pause_execution(self, row, state, error):
        interrupted = row["pending_flatten"] or row["status"] == "FLATTENING"
        row["status"], row["pending_flatten"] = "PAUSED", 0
        row["error_message"] = _REVISION if row["error_message"] == _REVISION or str(error).startswith(_REVISION) else str(error)
        state.pop("pending_decision", None)
        state.pop("flatten_stop", None)
        # Pausing must remain possible even if a previously pinned file is unavailable.
        with self.store.paper_transaction() as conn:
            if interrupted:
                self._event(conn, row["session_id"], "PENDING_FLATTEN_INTERRUPTED")
            self._save(conn, row, state)
            self._event(conn, row["session_id"], "PAUSED", {"error": row["error_message"]})

    async def _rollover(self, row, state, cutoff):
        ident = await self._identity(row)
        session = _resolve_calendar(ident).utc_to_session_date(
            dt.datetime.fromtimestamp(cutoff, UTC), provider_hint=ident.provider_exchange)
        if state.get("session_date") is not None and session <= state["session_date"]:
            return state
        pending = state.get("pending_decision")
        flatten_stop = state.get("flatten_stop")
        result = await self._reconcile(row, state, cutoff=cutoff)
        if pending is not None:
            result["pending_decision"] = pending
        if flatten_stop is not None:
            result["flatten_stop"] = flatten_stop
        return result

    async def recover(self):
        async with _recovery_lock:
            if self._recovered:
                return
            self._recovered = True
            for summary in self.store.paper_rows("SELECT session_id FROM paper_sessions"):
                sid = summary["session_id"]
                async with self._lock(sid):
                    row = self._row(sid)
                    if row["status"] in {"STOPPED", "FAILED"}:
                        continue
                    if row["status"] in {"INITIALIZING", "WARMING_UP", "TRAINING_AND_PERSISTING"}:
                        temp = self.root / (sid + ".tmp")
                        if not temp.is_symlink():
                            shutil.rmtree(temp, ignore_errors=True)
                        self._status(sid, "FAILED", "INTERRUPTED_INITIALIZATION")
                        continue
                    try:
                        self._artifacts(row)
                    except Exception:
                        self._status(sid, "FAILED", "ARTIFACT_CHECKSUM_MISMATCH")
                        continue
                    try:
                        state = self._state(row)
                    except Exception:
                        self._status(sid, "FAILED", "CORRUPT_MUTABLE_STATE")
                        continue
                    if row["pending_flatten"] or row["status"] == "FLATTENING":
                        self._pause_execution(row, state, "PENDING_FLATTEN_INTERRUPTED")
                    elif row["status"] != "PAUSED":
                        self._status(sid, "RECOVERING")
                        try:
                            state = await self._reconcile(row, state)
                            row["last_processed_bar_ts"] = max((int(b["timestamp"]) for b in state["bars"]), default=row["last_processed_bar_ts"])
                            row["status"] = "RUNNING" if row["auto_resume"] else "PAUSED"
                            row["error_message"] = None
                            with self._transaction(state) as conn:
                                self._corporate_actions(conn, row, state)
                                self._save(conn, row, state)
                                self._event(conn, sid, "RECOVERY_COMPLETE")
                            if row["status"] == "RUNNING":
                                try:
                                    await self._attach(sid)
                                except Exception:
                                    self._pause_execution(row, state, "SUBSCRIPTION_FAILED")
                        except Exception as exc:
                            row = self._row(sid)
                            self._pause_execution(row, self._state(row),
                                                  _REVISION if str(exc).startswith(_REVISION) else "RECONCILIATION_FAILED")
                    self._notify(sid)

    async def shutdown(self):
        self._closed = True
        for sid in list(self._subscriptions):
            await self._detach(sid)

    async def action(self, session_id, action, flatten_on_stop=False):
        sid = session_id
        async with self._lock(sid):
            row = self._row(sid)
            if row["status"] not in {"RUNNING", "PAUSED", "FLATTENING"}:
                raise HTTPException(409, "Session cannot perform this action in its current state")
            state = self._state(row)
            if row["error_message"] == _REVISION and action != "resume":
                raise HTTPException(409, _REVISION)
            if action == "stop" and flatten_on_stop:
                action = "flatten-and-stop"
            if action == "pause":
                row["status"] = "PAUSED"
                row["pending_flatten"] = 0
                state.pop("pending_decision", None)
                state.pop("flatten_stop", None)
            elif action == "resume":
                if row["status"] != "PAUSED":
                    raise HTTPException(409, "Only paused sessions can resume")
                self._artifacts(row)
                try:
                    state = await self._reconcile(row, state)
                except Exception as exc:
                    self._pause_execution(row, state, _REVISION if str(exc).startswith(_REVISION) else "RECONCILIATION_FAILED")
                    self._notify(sid)
                    raise HTTPException(409, row["error_message"]) from exc
                row["error_message"] = None
                row["last_processed_bar_ts"] = max((int(b["timestamp"]) for b in state["bars"]), default=row["last_processed_bar_ts"])
                row["status"] = "RUNNING"
            elif action in {"flatten", "flatten-and-stop"}:
                if row["status"] == "FLATTENING":
                    raise HTTPException(409, "Flatten already pending")
                try:
                    state = await self._reconcile(row, state)
                except Exception as exc:
                    self._pause_execution(row, state, _REVISION if str(exc).startswith(_REVISION) else "RECONCILIATION_FAILED")
                    self._notify(sid)
                    raise HTTPException(409, row["error_message"]) from exc
                row["error_message"] = None
                row["last_processed_bar_ts"] = max((int(b["timestamp"]) for b in state["bars"]), default=row["last_processed_bar_ts"])
                state["flatten_stop"] = action == "flatten-and-stop"
                if row["position_qty"]:
                    row["status"], row["pending_flatten"] = "FLATTENING", 1
                    state["pending_decision"] = {"signal": 0, "decision_ts": time.time(), "market_decision_ts": time.time() - max(0, _number((self._quotes.get(sid) or {}).get("feed_delay_sec", getattr(await self._identity(row), "feed_delay_sec", 0)) or 0)),
                                                  "bar_ts": int(time.time() * 1000000), "close": row["last_quote_price"] or row["avg_entry_price"],
                                                  "flatten": True}
                else:
                    row["status"] = "STOPPED" if state["flatten_stop"] else "PAUSED"
                    row["pending_flatten"] = 0
            elif action == "stop":
                if row["position_qty"] or row["pending_flatten"]:
                    raise HTTPException(409, "Flatten the open position before stopping")
                row["status"] = "STOPPED"
                state.pop("pending_decision", None)
            else:
                raise HTTPException(422, "Unknown paper action")
            transaction = self.store.paper_transaction() if action in {"pause", "stop"} else self._transaction(state)
            with transaction as conn:
                self._corporate_actions(conn, row, state)
                self._save(conn, row, state)
                self._event(conn, sid, action.upper())
            if row["status"] in {"RUNNING", "FLATTENING"}:
                try:
                    await self._attach(sid)
                except Exception:
                    self._pause_execution(row, state, "SUBSCRIPTION_FAILED")
                    self._notify(sid)
                    raise HTTPException(503, "Could not subscribe to live feed") from None
            else:
                await self._detach(sid)
        self._notify(sid)
        return self.detail(sid)

    async def delete(self, session_id):
        sid = session_id
        async with self._lock(sid):
            row = self._row(sid)
            if row["status"] not in {"STOPPED", "FAILED"} or row["position_qty"] or row["pending_flatten"]:
                raise HTTPException(409, "Stop and flatten the session before deletion")
            path = self._artifact_path(sid)
            await self._detach(sid)
            archive_root = self.store.db_path.parent / "paper_archives"
            if archive_root.is_symlink():
                raise HTTPException(409, "Unsafe paper archive directory")
            archive_root.mkdir(parents=True, exist_ok=True)
            archive_data = _json(self.detail(sid)).encode()
            archive_sha = hashlib.sha256(archive_data).hexdigest()
            archive = archive_root / (sid + "." + archive_sha + ".json")
            if not archive.exists():
                temp = archive_root / (sid + "." + uuid.uuid4().hex + ".tmp")
                with temp.open("xb") as fh:
                    fh.write(archive_data)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(temp, archive)
                _fsync_dir(archive_root)
            if archive.is_symlink() or hashlib.sha256(archive.read_bytes()).hexdigest() != archive_sha:
                raise HTTPException(409, "Paper ledger archive verification failed")
            # Durable archive precedes artifact and database deletion.
            if path.exists():
                shutil.rmtree(path)
            with self.store.paper_transaction() as conn:
                conn.execute("DELETE FROM paper_sessions WHERE session_id=?", (sid,))
            self._identities.pop(sid, None)
        return {"deleted": True, "session_id": sid, "archive_path": str(archive), "archive_sha256": archive_sha}

    async def process_event(self, session_id, event):
        if __package__:
            from . import paper_strategy
        else:
            import paper_strategy
        sid = session_id
        async with self._lock(sid):
            row = self._row(sid)
            if row["status"] not in {"RUNNING", "FLATTENING"} or event.get("symbol") != row["canonical_symbol"]:
                return
            state = self._state(row)
            config = json.loads(row["config_json"])
            ident = await self._identity(row)
            calendar = _resolve_calendar(ident)
            kind = event.get("type")
            if kind == "quote":
                reason = self._quote_skip_reason(row, event, calendar, ident)
                if reason:
                    with self.store.paper_transaction() as conn:
                        self._event(conn, sid, reason)
                    return
                ts = _timestamp(event["timestamp"])
            elif kind == "bar":
                if event.get("interval") != row["interval"] or event.get("session_type", "regular") != row["session_type"]:
                    return
                ts = int(_timestamp(event["timestamp"]))
                if event.get("event_kind") != "late_correction" and ts <= row["last_processed_bar_ts"]:
                    return
                bar = {key: event[key] for key in ("timestamp", "open", "high", "low", "close", "volume")}
                for key in ("open", "high", "low", "close"):
                    bar[key] = _number(bar[key], positive=True)
                if not bar["low"] <= min(bar["open"], bar["close"]) <= max(bar["open"], bar["close"]) <= bar["high"]:
                    raise ValueError("Invalid OHLC bar")
            else:
                return
            original_state = state
            try:
                state = await self._rollover(row, state, ts)
            except Exception as exc:
                self._pause_execution(row, state, _REVISION if str(exc).startswith(_REVISION) else "RECONCILIATION_FAILED")
                self._notify(sid)
                return
            if kind == "bar":
                if event.get("event_kind") == "late_correction":
                    for idx, old in enumerate(state["bars"]):
                        if int(old["timestamp"]) == ts:
                            state["bars"][idx] = bar
                            break
                    with self._transaction(state) as conn:
                        self._corporate_actions(conn, row, state)
                        row["last_processed_bar_ts"] = max(int(b["timestamp"]) for b in state["bars"])
                        self._save(conn, row, state)
                        self._event(conn, sid, "LATE_BAR_CORRECTION", {"timestamp": ts})
                    self._notify(sid)
                    return
                if not event.get("is_finalized") or row["status"] != "RUNNING":
                    if state is original_state:
                        return
                    with self._transaction(state) as conn:
                        self._corporate_actions(conn, row, state)
                        row["last_processed_bar_ts"] = max(int(b["timestamp"]) for b in state["bars"])
                        self._save(conn, row, state)
                    return
                feature_set = config.get("feature_set") or config.get("params", {}).get("feature_set", "basic")
                if state is original_state and feature_set in {"macro", "full_quant"}:
                    # Reconcile only up to the decision bar; later historical rows must never leak into inference.
                    try:
                        state = await self._reconcile(row, state, cutoff=ts)
                    except Exception as exc:
                        self._pause_execution(row, self._state(row), _REVISION if str(exc).startswith(_REVISION) else "RECONCILIATION_FAILED")
                        self._notify(sid)
                        return
                state["bars"] = [b for b in state["bars"] if int(b["timestamp"]) < ts]
                artifacts = self._artifacts(row)
                signal = int(paper_strategy.decide(config, state, artifacts, bar))
                if signal not in {0, 1}:
                    raise ValueError("Paper strategy must return long/flat signal")
                close_ts = calendar.bar_close_utc(ts, row["interval"], row["session_type"], provider_hint=ident.provider_exchange).timestamp()
                delay = _feed_delay(event)
                decision = max(time.time(), close_ts + delay)
                if decision > time.time() + 1:
                    raise ValueError("Finalized bar closes in the future")
                state["last_bar_close_ts"] = close_ts
                row["last_processed_bar_ts"], row["last_signal"] = ts, signal
                row["last_ml_prob"] = state.get("last_ml_prob")
                state["pending_decision"] = {"signal": signal, "decision_ts": decision,
                                              "market_decision_ts": max(close_ts, decision - delay), "bar_ts": ts,
                                              "close": bar["close"], "flatten": False}
            # Existing references are already pinned. Only refreshed inputs need the GC lock.
            transaction = self.store.paper_transaction() if state is original_state else self._transaction(state)
            with transaction as conn:
                self._corporate_actions(conn, row, state)
                if kind == "quote":
                    row["last_quote_price"] = _number(event["price"], positive=True)
                    row["last_quote_ts"] = int(ts)
                    row["last_processed_bar_ts"] = max((int(b["timestamp"]) for b in state["bars"]), default=row["last_processed_bar_ts"])
                self._try_fill(conn, row, state, event if kind == "quote" else self._quotes.get(sid), calendar, ident)
                self._equity(conn, row, state)
                self._save(conn, row, state)
                self._fault("before_bar_commit")
            if kind == "quote" and row["status"] in {"RUNNING", "FLATTENING"}:
                self._quotes[sid] = copy.deepcopy(event)
            self._fault("after_bar_commit")
        self._notify(sid)

    def _quote_skip_reason(self, row, quote, calendar, ident, pending=None):
        reason = "STALE_QUOTE_SKIP"
        try:
            if not quote or quote.get("is_stale"):
                raise ValueError()
            now = time.time()
            received = _timestamp(quote["received_at_utc"])
            market_ts = _timestamp(quote["timestamp"])
            delay = _feed_delay(quote)
            max_age = json.loads(row["config_json"])["max_quote_age_secs"]
            if not 0 <= now - received <= max_age or not 0 <= now - delay - market_ts <= max_age:
                raise ValueError()
            if not quote.get("timestamp_trusted"):
                reason = "AMBIGUOUS_QUOTE_TIMESTAMP_SKIP"
                if not quote.get("market_activity"):
                    raise ValueError()
            if pending and (received < pending["decision_ts"] or market_ts < pending["market_decision_ts"]):
                raise ValueError()
            market_now = dt.datetime.fromtimestamp(now - delay, UTC)
            market_tick = dt.datetime.fromtimestamp(market_ts, UTC)
            session = calendar.utc_to_session_date(market_now, provider_hint=ident.provider_exchange)
            bounds = calendar.session_window_bounds(session, row["session_type"])
            if not (bounds.open_utc <= market_now < bounds.close_utc and
                    bounds.open_utc <= market_tick < bounds.close_utc):
                raise ValueError()
            _number(quote["price"], positive=True)
            bid, ask = quote.get("bid"), quote.get("ask")
            bid = _number(bid, positive=True) if bid is not None else None
            ask = _number(ask, positive=True) if ask is not None else None
            if bid is not None and ask is not None and bid > ask:
                raise ValueError()
        except (KeyError, ValueError, TypeError, OverflowError):
            return reason
        return None

    def _try_fill(self, conn, row, state, quote, calendar, ident):
        pending = state.get("pending_decision")
        if not pending or bool(row["position_qty"]) == bool(pending["signal"]):
            state.pop("pending_decision", None)
            return
        sid = row["session_id"]
        config = json.loads(row["config_json"])
        reason = self._quote_skip_reason(row, quote, calendar, ident, pending)
        if reason:
            self._event(conn, sid, reason)
            return
        now = time.time()
        received = _timestamp(quote["received_at_utc"])
        age = now - received
        price = _number(quote["price"], positive=True)
        bid = _number(quote["bid"], positive=True) if quote.get("bid") is not None else None
        ask = _number(quote["ask"], positive=True) if quote.get("ask") is not None else None
        buying = bool(pending["signal"])
        side = "BUY" if buying else ("FLATTEN" if pending["flatten"] else "SELL")
        if conn.execute("SELECT 1 FROM paper_orders_fills WHERE session_id=? AND bar_ts=? AND side=?", (sid, pending["bar_ts"], side)).fetchone():
            state.pop("pending_decision", None)
            return
        half_spread = config["fallback_half_spread_bps"] / 10000
        slip = config["slippage_bps"] / 10000
        comm = config["commission_pct"] / 100
        executable = (ask or price * (1 + half_spread)) if buying else (bid or price * (1 - half_spread))
        fill_price = executable * (1 + slip if buying else 1 - slip)
        qty = row["position_qty"]
        realized = None
        if buying:
            from backtester import compute_affordable_buy
            from tv_symbols import is_crypto_identity

            crypto = is_crypto_identity(ident)
            step = config.get("qty_step", 1e-6 if crypto else 1.0)
            qty, fee, _, remaining_cash = compute_affordable_buy(
                row["cash"], fill_price, comm, step,
                config.get("min_order_notional", 10.0 if crypto else 0.0),
            )
            if qty <= 0:
                self._event(conn, sid, "INSUFFICIENT_ORDER_NOTIONAL")
                state.pop("pending_decision", None)
                return
            row["cash"] = remaining_cash
            row["position_qty"] = qty
            row["avg_entry_price"] = fill_price
            state["entry_commission"] = fee
        else:
            fee = qty * fill_price * comm
            realized = qty * (fill_price - row["avg_entry_price"]) - fee - state.pop("entry_commission")
            row["realized_pnl"] += realized
            row["cash"] += qty * fill_price - fee
            row["position_qty"], row["avg_entry_price"] = 0, None
        row["total_fees"] += fee
        conn.execute("""INSERT INTO paper_orders_fills VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                     (uuid.uuid4().hex, sid, pending["bar_ts"], pending["decision_ts"], now, side, qty,
                      pending["close"], price, received, bid, ask, fill_price, fee,
                      abs(fill_price - executable) * qty, realized, row["cash"], row["position_qty"], age,
                      "manual_flatten" if pending["flatten"] else "strategy"))
        state.pop("pending_decision", None)
        if pending["flatten"]:
            row["pending_flatten"] = 0
            row["status"] = "STOPPED" if state.pop("flatten_stop", False) else "PAUSED"
        self._event(conn, sid, "FILL", {"side": side, "qty": qty})

    def _equity(self, conn, row, state):
        if not state["bars"]:
            return
        mark = self._mark(row, state)
        equity = row["cash"] + row["position_qty"] * mark
        peak = max(state.get("equity_peak", row["starting_capital"]), equity)
        state["equity_peak"] = peak
        ts = max(row["last_processed_bar_ts"] or 0, int(time.time()))
        conn.execute("INSERT OR REPLACE INTO paper_equity_points VALUES(?,?,?,?,?,?,?,?,?,?)",
                     (row["session_id"], ts, dt.datetime.fromtimestamp(ts, UTC).isoformat(), equity,
                      row["cash"], row["position_qty"], mark, equity / peak - 1 if peak else 0,
                      row["last_ml_prob"], row["last_signal"]))
