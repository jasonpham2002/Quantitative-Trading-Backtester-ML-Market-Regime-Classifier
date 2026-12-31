from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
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

from engine import JobCancelledError, _resolve_input_manifest_pins, run_backtest, validate_strategy_params
from pipeline import resolve_and_validate_phase4_options, sync_phase4_options_into_config
from portfolio import run_portfolio_simulation
from stress import run_friction_stress, run_monte_carlo
from sweep import run_parameter_sweep, validate_sweep_axes
from tv_symbols import AmbiguousSymbolError
from walk_forward import run_walk_forward_analysis
from history import PersistenceCancelledError, PersistenceInvariantError, RunHistoryStore


def _build_job_label(kind: str, config: dict[str, Any]) -> str:
    if config.get("label"):
        return str(config["label"])
    ticker = str(config.get("dataset_id") or ("MANIFEST" if config.get("input_manifest_id") else "SPY")).upper()
    strat = str(config.get("strategy", ""))
    params = config.get("params") or {}
    model_tag = f" ({params['model_type']})" if strat in {"MLHybridStrategy", "PureMLStrategy"} and params.get("model_type") else ""
    if kind == "backtest":
        return f"{ticker} · {strat or 'Backtest'}{model_tag}"
    if kind == "sweep":
        return f"{ticker} · Sweep ({strat}{model_tag})"
    if kind == "wfa":
        folds = config.get("n_folds", 5)
        return f"{ticker} · WFA ({folds} folds)"
    if kind == "monte_carlo":
        n_sims = config.get("n_simulations", 2000)
        return f"Monte Carlo ({n_sims:,}x)"
    if kind == "friction":
        return f"Friction Stress (0–{config.get('max_bps', 100)} bps)"
    if kind == "portfolio":
        n_s = len(config.get("run_ids") or [])
        return f"Portfolio ({n_s} sleeves)"
    return f"{kind}"


@dataclass
class BacktestJob:
    run_id: str
    config: dict[str, Any]
    kind: str = "backtest"
    label: str = ""
    status: str = "queued"
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    finished_at: float | None = None
    progress_pct: int = 2
    message: str = "Queued..."
    events: list[dict[str, Any]] = field(default_factory=list)
    result: dict[str, Any] | None = None
    error: str | None = None
    candidates: list[dict[str, Any]] = field(default_factory=list)
    cancel_event: threading.Event = field(default_factory=threading.Event)
    commit_lock: threading.Lock = field(default_factory=threading.Lock)
    committed: bool = False
    _last_global_emit_ts: float = 0.0
    _last_global_emit_pct: int = -1

    def to_summary(self) -> dict[str, Any]:
        return {
            "job_id": self.run_id,
            "run_id": self.run_id,
            "kind": self.kind,
            "label": self.label,
            "status": self.status,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "progress_pct": self.progress_pct,
            "message": self.message,
            "error": self.error,
        }


class BacktestJobManager:
    """Thread-pooled persistent task queue with cancellation and global/per-job SSE streaming."""

    def __init__(
        self,
        max_workers: int = 3,
        max_retained: int = 50,
        history_store: RunHistoryStore | None = None,
        cache: Any = None,
    ):
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        self._lock = threading.Lock()
        self._jobs: dict[str, BacktestJob] = {}
        self._max_retained = max_retained
        self._subscribers: dict[str, list[tuple[asyncio.AbstractEventLoop, asyncio.Queue]]] = {}
        self._global_subscribers: list[tuple[asyncio.AbstractEventLoop, asyncio.Queue]] = []
        self.history_store = history_store
        self.cache = cache

    def shutdown(self, wait: bool = True) -> None:
        """Cleanly terminates the background worker pool without affecting completed DB state."""
        try:
            self._executor.shutdown(wait=wait)
        except Exception:
            pass

    def submit(self, config: dict[str, Any], kind: str = "backtest") -> str:
        eff_config = dict(config)
        if kind in {"backtest", "sweep", "wfa"}:
            raw_params = eff_config.get("params")
            if raw_params is not None and not isinstance(raw_params, dict):
                raise ValueError("Config params must be a dictionary.")
            if kind == "sweep":
                validate_sweep_axes(
                    str(eff_config.get("strategy", "MACrossover")),
                    eff_config.get("x_axis"),
                    eff_config.get("y_axis"),
                    raw_params or {},
                )
            resolved = resolve_and_validate_phase4_options(
                eff_config,
                raw_params or {},
                is_sweep=(kind == "sweep"),
                is_wfa=(kind == "wfa"),
            )
            eff_config = sync_phase4_options_into_config(
                eff_config,
                resolved,
                is_sweep=(kind == "sweep"),
            )
            pin_info = _resolve_input_manifest_pins(
                config=eff_config,
                phase4_opts=resolved,
                cache=self.cache,
            )
            eff_config = sync_phase4_options_into_config(eff_config, resolved, is_sweep=(kind == "sweep"))
            eff_config["dataset_id"] = pin_info["dataset_id"]
            eff_config["interval"] = pin_info["interval"]
            eff_config["adjustment"] = pin_info["adjustment"]
            eff_config["session_type"] = pin_info["session_type"]
            if pin_info.get("start_date") is not None:
                eff_config["start_date"] = pin_info["start_date"]
            if pin_info.get("end_date") is not None:
                eff_config["end_date"] = pin_info["end_date"]
            if pin_info.get("fundamental_lag_days") is not None:
                eff_config["fundamental_lag_days"] = pin_info["fundamental_lag_days"]
                if eff_config.get("strategy") in {"MLHybridStrategy", "PureMLStrategy"}:
                    eff_config["params"]["fundamental_lag_days"] = pin_info["fundamental_lag_days"]
            resolve_and_validate_phase4_options(eff_config, eff_config.get("params") or {}, is_sweep=(kind == "sweep"), is_wfa=(kind == "wfa"))
            validate_strategy_params(
                str(eff_config.get("strategy", "MACrossover")),
                eff_config.get("params"),
                kind=kind,
                swept_axes=((eff_config["x_axis"]["name"], eff_config["y_axis"]["name"]) if kind == "sweep" else ()),
                sweep_eval_split=resolved.get("sweep_eval_split", "val_tune"),
            )
        run_id = uuid.uuid4().hex[:12]
        label = _build_job_label(kind, eff_config)
        job = BacktestJob(
            run_id=run_id,
            config=eff_config,
            kind=kind,
            label=label,
            status="queued",
            progress_pct=2,
            message=f"Queued {kind} job...",
            events=[{"stage": "queued", "percent": 2, "message": f"Queued {kind} job..."}],
        )
        self._persist_job(job)
        with self._lock:
            self._jobs[run_id] = job
            self._prune_locked()
        self._broadcast_global("job_update", job.to_summary())
        try:
            self._executor.submit(self._execute, run_id)
        except RuntimeError:
            self._finish_error(run_id, "failed", "Job executor unavailable.")
        return run_id

    def _persist_job(self, job: BacktestJob, include_result: bool = False) -> None:
        if self.history_store is None:
            return
        # Keep stored job config lean for stress tests with large price arrays if needed
        self.history_store.upsert_job(
            cache=self.cache,
            job_id=job.run_id,
            kind=job.kind,
            label=job.label,
            status=job.status,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            progress_pct=job.progress_pct,
            message=job.message,
            error=job.error,
            config=job.config,
            result=job.result if include_result else None,
        )

    def _prune_locked(self) -> None:
        if len(self._jobs) <= self._max_retained:
            return
        finished = [
            (jid, j.created_at)
            for jid, j in self._jobs.items()
            if j.status in {"completed", "failed", "cancelled"}
        ]
        finished.sort(key=lambda item: item[1])
        while len(self._jobs) > self._max_retained and finished:
            old_id, _ = finished.pop(0)
            self._jobs.pop(old_id, None)
            self._subscribers.pop(old_id, None)

    def _broadcast_global_locked(self, event_type: str, summary: dict[str, Any]) -> None:
        job_id = summary.get("job_id") or summary.get("run_id")
        cur = self._jobs.get(job_id) if job_id is not None else None
        if (
            cur is not None
            and cur.status in {"completed", "failed", "cancelled"}
            and summary.get("status") in {"queued", "running"}
        ):
            return
        item = {"type": event_type, "job": summary}
        for loop, queue in list(self._global_subscribers):
            try:
                loop.call_soon_threadsafe(queue.put_nowait, item)
            except Exception:
                pass

    def _broadcast_global(self, event_type: str, summary: dict[str, Any]) -> None:
        with self._lock:
            self._broadcast_global_locked(event_type, summary)

    def _push_event(self, run_id: str, event_type: str, payload: dict[str, Any]) -> None:
        item = {"type": event_type, **payload}
        emit_global: dict[str, Any] | None = None
        now = time.time()

        with self._lock:
            job = self._jobs.get(run_id)
            if job is not None:
                job.events.append(item)
                pct = int(payload.get("percent", job.progress_pct))
                msg = str(payload.get("message", job.message))
                job.progress_pct = pct
                job.message = msg
                if event_type in {"complete", "error"} or (
                    pct - job._last_global_emit_pct >= 8 and now - job._last_global_emit_ts >= 0.2
                ):
                    job._last_global_emit_pct = pct
                    job._last_global_emit_ts = now
                    emit_global = job.to_summary()
                if emit_global is not None:
                    self._broadcast_global_locked("job_update", emit_global)
            subs = list(self._subscribers.get(run_id, []))

        for loop, queue in subs:
            try:
                loop.call_soon_threadsafe(queue.put_nowait, item)
            except Exception:
                pass

    def cancel(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return None
            c_lock = job.commit_lock

        summary: dict[str, Any] | None = None
        push_err = False
        accepted = False
        # Strictly acyclic lock ordering: job.commit_lock -> self._lock; NEVER call _persist_job under commit_lock!
        with c_lock:
            with self._lock:
                job = self._jobs.get(job_id)
                if job is None:
                    return None
                if job.committed or job.status in {"completed", "failed", "cancelled"}:
                    return {"cancel_accepted": False, **job.to_summary()}
                accepted = True
                job.cancel_event.set()
                if job.status == "queued":
                    job.status = "cancelled"
                    job.error = "Cancelled by user."
                    job.message = "Cancelled by user."
                    job.finished_at = time.time()
                    job.progress_pct = 100
                    push_err = True
                else:
                    job.message = "Cancelling..."
                summary = job.to_summary()
                persist_snapshot = replace(job)

        if persist_snapshot is not None:
            self._persist_job(persist_snapshot)
        if push_err:
            self._push_event(
                job_id,
                "error",
                {"stage": "cancelled", "percent": 100, "message": "Cancelled by user.", "error": "Cancelled by user."},
            )
        elif summary is not None:
            with self._lock:
                cur = self._jobs.get(job_id)
                if cur is not None:
                    summary = cur.to_summary()
                    if cur.status in {"queued", "running"}:
                        self._broadcast_global_locked("job_update", summary)
                else:
                    summary = None
            if summary is None and self.history_store is not None:
                persisted = self.history_store.get_job_record(job_id)
                if persisted is not None:
                    summary = {
                        "job_id": persisted["job_id"],
                        "run_id": persisted["run_id"],
                        "kind": persisted["kind"],
                        "label": persisted["label"],
                        "status": persisted["status"],
                        "created_at": persisted["created_at"],
                        "started_at": persisted["started_at"],
                        "finished_at": persisted["finished_at"],
                        "progress_pct": persisted["progress_pct"],
                        "message": persisted["message"],
                        "error": persisted["error"],
                    }
        return {"cancel_accepted": accepted, **(summary or {})}

    def _execute(self, run_id: str) -> None:
        with self._lock:
            job = self._jobs.get(run_id)
            if job is None or job.status == "cancelled" or job.cancel_event.is_set():
                if job is not None and job.status != "cancelled":
                    job.status = "cancelled"
                    job.error = "Cancelled by user."
                    job.finished_at = time.time()
                    self._persist_job(job)
                return
            job.status = "running"
            job.started_at = time.time()
            job.message = f"Running {job.kind}..."
            config = dict(job.config)
            kind = job.kind
            cancel_ev = job.cancel_event
            start_summary = job.to_summary()

        self._broadcast_global("job_update", start_summary)

        def on_progress(payload: dict[str, Any]) -> None:
            self._push_event(run_id, "progress", payload)

        try:
            history_id = None
            if kind == "sweep":
                res_dict = run_parameter_sweep(
                    config,
                    progress_cb=on_progress,
                    cancel_event=cancel_ev,
                    cache=self.cache,
                )
            elif kind == "wfa":
                res_dict = run_walk_forward_analysis(
                    config,
                    progress_cb=on_progress,
                    cancel_event=cancel_ev,
                    cache=self.cache,
                )
            elif kind == "monte_carlo":
                res_dict = run_monte_carlo(config, progress_cb=on_progress, cancel_event=cancel_ev)
            elif kind == "friction":
                res_dict = run_friction_stress(config, progress_cb=on_progress, cancel_event=cancel_ev)
            elif kind == "portfolio":
                if self.history_store is None:
                    raise RuntimeError("History store unavailable for portfolio sleeves.")
                sleeves = []
                for rid in config.get("run_ids") or []:
                    item = self.history_store.get_run(rid)
                    if item is None:
                        raise ValueError(f"Saved run '{rid}' not found.")
                    meta = item.get("metadata") or {}
                    prov = item.get("data_provenance") or {}
                    sleeves.append({
                        **item,
                        "execution_mode": item.get("execution_mode") or meta.get("execution_mode") or prov.get("execution_mode") or (item.get("config") or {}).get("execution_mode") or "same_bar_close_legacy",
                        "interval": item.get("interval") or meta.get("interval") or prov.get("interval") or "1D",
                        "calendar_id": meta.get("calendar_id") or prov.get("calendar_id") or "XNYS",
                        "session_type": item.get("session_type") or meta.get("session_type") or prov.get("requested_session_type") or "regular",
                    })
                res_dict = run_portfolio_simulation(sleeves, config)
            else:
                res = run_backtest(
                    config,
                    progress_cb=on_progress,
                    cancel_event=cancel_ev,
                    cache=self.cache,
                )
                res_dict = res.to_dict()
                if cancel_ev.is_set():
                    raise JobCancelledError("Job cancelled by user.")
                if self.history_store is not None and config.get("save_to_history", True):
                    with self._lock:
                        _j_ref = self._jobs.get(run_id)
                        _j_clock = _j_ref.commit_lock if _j_ref is not None else None

                    def _mark_committed() -> None:
                        if _j_ref is not None:
                            _j_ref.committed = True

                    history_id = self.history_store.save_run(
                        run_id=run_id,
                        config=config,
                        result_dict=res_dict,
                        label=config.get("run_label"),
                        cache=self.cache,
                        cancel_event=cancel_ev,
                        commit_lock=_j_clock,
                        on_committed=_mark_committed,
                    )

            with self._lock:
                job = self._jobs.get(run_id)
                if job is not None:
                    if cancel_ev.is_set() and not job.committed and history_id is None:
                        raise JobCancelledError("Cancelled by user.")
                    completed = replace(job, committed=True, status="completed", finished_at=time.time(),
                                        progress_pct=100, message="Complete", result=res_dict)
                    self._persist_job(completed, include_result=True)
                    self._jobs[run_id] = completed

            self._push_event(
                run_id,
                "complete",
                {
                    "stage": "complete",
                    "percent": 100,
                    "message": "Complete",
                    "history_id": history_id,
                    "result": res_dict,
                },
            )
        except Exception as exc:
            if isinstance(exc, PersistenceInvariantError):
                is_cancelled = False
            else:
                is_cancelled = isinstance(exc, (JobCancelledError, PersistenceCancelledError)) or cancel_ev.is_set()
            err_msg = "Cancelled by user." if is_cancelled else str(exc)
            new_status = "cancelled" if is_cancelled else "failed"

            candidates = exc.candidates if isinstance(exc, AmbiguousSymbolError) and not is_cancelled else []
            self._finish_error(run_id, new_status, err_msg, candidates)

    def _finish_error(self, run_id: str, new_status: str, err_msg: str,
                      candidates: list[dict[str, Any]] | None = None) -> None:
        with self._lock:
            job = self._jobs.get(run_id)
            if job is not None:
                if job.status in {"completed", "failed", "cancelled"}:
                    return
                job.status = new_status
                job.finished_at = time.time()
                job.progress_pct = 100
                job.message = err_msg
                job.error = err_msg
                job.candidates = candidates or []
                self._persist_job(job)

        self._push_event(
            run_id,
            "error",
            {
                "stage": new_status,
                "percent": 100,
                "message": err_msg,
                "error": err_msg,
                **({"candidates": candidates} if candidates else {}),
            },
        )

    def list_jobs(self, limit: int = 40) -> list[dict[str, Any]]:
        merged: dict[str, dict[str, Any]] = {}
        if self.history_store is not None:
            for item in self.history_store.list_jobs(limit=limit):
                merged[item["job_id"]] = item
        with self._lock:
            for j in self._jobs.values():
                merged[j.run_id] = j.to_summary()
        items = sorted(merged.values(), key=lambda x: x["created_at"], reverse=True)
        return items[:limit]

    def get_job(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(run_id)
            if job is not None:
                return {
                    "run_id": job.run_id,
                    "job_id": job.run_id,
                    "kind": job.kind,
                    "label": job.label,
                    "status": job.status,
                    "created_at": job.created_at,
                    "started_at": job.started_at,
                    "finished_at": job.finished_at,
                    "progress_pct": job.progress_pct,
                    "message": job.message,
                    "latest_event": job.events[-1] if job.events else None,
                    "config": job.config,
                    "result": job.result,
                    "error": job.error,
                    **({"candidates": job.candidates} if job.candidates else {}),
                }
        if self.history_store is not None:
            return self.history_store.get_job_record(run_id)
        return None

    async def stream_events(self, run_id: str):
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue()

        with self._lock:
            job = self._jobs.get(run_id)
            if job is None:
                if self.history_store is not None:
                    persisted = self.history_store.get_job_record(run_id)
                    if persisted is not None:
                        if persisted["status"] == "completed":
                            yield "complete", {"stage": "complete", "percent": 100, "result": persisted["result"]}
                        else:
                            yield "error", {"stage": persisted["status"], "percent": 100, "error": persisted["error"], "message": persisted["error"]}
                return
            backlog = list(job.events)
            status = job.status
            result = job.result
            error = job.error
            candidates = job.candidates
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
            if status in {"failed", "cancelled"}:
                if not any(b.get("type") == "error" for b in backlog):
                    yield "error", {"stage": status, "percent": 100, "error": error, "message": error,
                                    **({"candidates": candidates} if candidates else {})}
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

    async def stream_all_jobs(self):
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue()
        with self._lock:
            self._global_subscribers.append((loop, queue))

        try:
            yield "jobs_snapshot", {"jobs": self.list_jobs(limit=40)}
            while True:
                item = await queue.get()
                yield item.get("type", "job_update"), {"job": item.get("job")}
        finally:
            with self._lock:
                self._global_subscribers = [pair for pair in self._global_subscribers if pair[1] is not queue]
