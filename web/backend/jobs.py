from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
import sys
import threading
import time
from typing import Any
import uuid

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
if str(BACKTEST_DIR) not in sys.path:
    sys.path.insert(0, str(BACKTEST_DIR))

from engine import run_backtest
from sweep import run_parameter_sweep
from history import RunHistoryStore


@dataclass
class BacktestJob:
    run_id: str
    config: dict[str, Any]
    kind: str = "backtest"
    status: str = "queued"
    created_at: float = field(default_factory=time.time)
    events: list[dict[str, Any]] = field(default_factory=list)
    result: dict[str, Any] | None = None
    error: str | None = None


class BacktestJobManager:
    """Thread-pooled backtest & sweep runner with real-time progress history for SSE streaming."""

    def __init__(self, max_workers: int = 2, max_retained: int = 25, history_store: RunHistoryStore | None = None):
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        self._lock = threading.Lock()
        self._jobs: dict[str, BacktestJob] = {}
        self._max_retained = max_retained
        self._subscribers: dict[str, list[tuple[asyncio.AbstractEventLoop, asyncio.Queue]]] = {}
        self.history_store = history_store

    def submit(self, config: dict[str, Any], kind: str = "backtest") -> str:
        run_id = uuid.uuid4().hex[:12]
        job = BacktestJob(
            run_id=run_id,
            config=config,
            kind=kind,
            status="queued",
            events=[{"stage": "queued", "percent": 2, "message": f"Queued {kind} job..."}],
        )
        with self._lock:
            self._jobs[run_id] = job
            self._prune_locked()
        self._executor.submit(self._execute, run_id)
        return run_id

    def _prune_locked(self) -> None:
        if len(self._jobs) <= self._max_retained:
            return
        finished = [
            (jid, j.created_at)
            for jid, j in self._jobs.items()
            if j.status in {"completed", "failed"}
        ]
        finished.sort(key=lambda item: item[1])
        while len(self._jobs) > self._max_retained and finished:
            old_id, _ = finished.pop(0)
            self._jobs.pop(old_id, None)
            self._subscribers.pop(old_id, None)

    def _push_event(self, run_id: str, event_type: str, payload: dict[str, Any]) -> None:
        item = {"type": event_type, **payload}
        with self._lock:
            job = self._jobs.get(run_id)
            if job is not None:
                job.events.append(item)
            subs = list(self._subscribers.get(run_id, []))
        for loop, queue in subs:
            try:
                loop.call_soon_threadsafe(queue.put_nowait, item)
            except Exception:
                pass

    def _execute(self, run_id: str) -> None:
        with self._lock:
            job = self._jobs.get(run_id)
            if job is None:
                return
            job.status = "running"
            config = dict(job.config)
            kind = job.kind

        def on_progress(payload: dict[str, Any]) -> None:
            self._push_event(run_id, "progress", payload)

        try:
            if kind == "sweep":
                res_dict = run_parameter_sweep(config, progress_cb=on_progress)
                history_id = None
            else:
                res = run_backtest(config, progress_cb=on_progress)
                res_dict = res.to_dict()
                history_id = None
                if self.history_store is not None and config.get("save_to_history", True):
                    history_id = self.history_store.save_run(
                        run_id=run_id,
                        config=config,
                        result_dict=res_dict,
                        label=config.get("run_label"),
                    )

            with self._lock:
                job = self._jobs.get(run_id)
                if job is not None:
                    job.status = "completed"
                    job.result = res_dict
            self._push_event(
                run_id,
                "complete",
                {
                    "stage": "complete",
                    "percent": 100,
                    "message": "Sweep complete" if kind == "sweep" else "Backtest complete",
                    "history_id": history_id,
                    "result": res_dict,
                },
            )
        except Exception as exc:
            err_msg = str(exc)
            with self._lock:
                job = self._jobs.get(run_id)
                if job is not None:
                    job.status = "failed"
                    job.error = err_msg
            self._push_event(
                run_id,
                "error",
                {
                    "stage": "error",
                    "percent": 100,
                    "message": err_msg,
                    "error": err_msg,
                },
            )

    def get_job(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(run_id)
            if job is None:
                return None
            return {
                "run_id": job.run_id,
                "kind": job.kind,
                "status": job.status,
                "latest_event": job.events[-1] if job.events else None,
                "result": job.result,
                "error": job.error,
            }

    async def stream_events(self, run_id: str):
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue()

        with self._lock:
            job = self._jobs.get(run_id)
            if job is None:
                return
            backlog = list(job.events)
            status = job.status
            result = job.result
            error = job.error
            if status in {"queued", "running"}:
                self._subscribers.setdefault(run_id, []).append((loop, queue))

        try:
            for item in backlog:
                ev_type = item.get("type", "progress")
                yield ev_type, item

            if status == "completed":
                if not any(b.get("type") == "complete" for b in backlog):
                    yield "complete", {"stage": "complete", "percent": 100, "result": result}
                return
            if status == "failed":
                if not any(b.get("type") == "error" for b in backlog):
                    yield "error", {"stage": "error", "percent": 100, "error": error, "message": error}
                return

            while True:
                item = await queue.get()
                ev_type = item.get("type", "progress")
                yield ev_type, item
                if ev_type in {"complete", "error"}:
                    break
        finally:
            with self._lock:
                subs = self._subscribers.get(run_id, [])
                self._subscribers[run_id] = [pair for pair in subs if pair[1] is not queue]
