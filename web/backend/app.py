from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import importlib.metadata
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import threading
from typing import Any, Literal
from urllib.parse import unquote

# Set before importing torch so XGBoost/LightGBM + PyTorch coexist on macOS arm64.
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")
os.environ.setdefault("OMP_NUM_THREADS", "1")

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
import math
from pydantic import ValidationError
import torch

BACKEND_DIR = Path(__file__).resolve().parent
REPO_ROOT = BACKEND_DIR.parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
FRONTEND_DIST = REPO_ROOT / "web" / "frontend" / "dist"

for _p in (str(BACKEND_DIR), str(BACKTEST_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, str(_p))

from engine import get_strategy_schemas, list_datasets, run_backtest  # noqa: E402
from history import RunHistoryStore  # noqa: E402
from jobs import BacktestJobManager  # noqa: E402
from live_manager import (  # noqa: E402
    LiveCapacityExceededError,
    LiveDisabledError,
    LiveMarketHub,
    is_live_disabled,
)
from pipeline import get_shared_cache, get_shared_resolver  # noqa: E402
from schemas import (  # noqa: E402
    BacktestConfigRequest,
    CompareRunsRequest,
    FrictionStressRequest,
    LiveWsCommand,
    MonteCarloRequest,
    ParameterSweepRequest,
    PaperSessionRequest,
    PortfolioBuildRequest,
    UpdateRunLabelRequest,
    WalkForwardRequest,
)
from sweep import get_sweep_schemas, validate_sweep_axes  # noqa: E402
from tv_cache import (  # noqa: E402
    AmbiguousSnapshotError,
    CacheCorruptionError,
    CacheMissError,
    SnapshotIdentityMismatchError,
    SnapshotNotFoundError,
)
from tv_provider import (  # noqa: E402
    ProviderConfig,
    ProviderError,
    ProviderTimeoutError,
    UnsupportedIntervalError,
    redact_secrets,
)
from tv_symbols import (  # noqa: E402
    AmbiguousSymbolError,
    InvalidSymbolError,
    SymbolResolver,
    SymbolResolutionError,
    validate_symbol_input,
)

_SEARCH_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_SEARCH_HTML_RE = re.compile(r"<[^>]+>")


def _get_tv_rs_version() -> str:
    try:
        return importlib.metadata.version("tradingview-rs")
    except Exception:
        return "unknown"


def _is_unsafe_raw_path(raw_path: str) -> bool:
    """Detects encoded traversal, absolute escapes, backslashes, or null bytes before routing."""
    cur = raw_path
    for _ in range(3):
        low = cur.lower()
        if "\x00" in cur or "\\" in cur or "%2f" in low or "%5c" in low or "%00" in low:
            return True
        if "/../" in cur or cur.endswith("/..") or cur.startswith("../") or cur == "..":
            return True
        nxt = unquote(cur)
        if nxt == cur:
            break
        cur = nxt
    return False


def _resolve_safe_dist_file(dist_root: Path, full_path: str) -> Path | None:
    """Resolves a requested static asset strictly inside ``dist_root`` (blocks symlinks & traversal)."""
    if not full_path or "\x00" in full_path or "\\" in full_path:
        return None
    if full_path.startswith("/") or full_path.startswith("."):
        return None
    parts = Path(full_path).parts
    if any(p in ("..", ".") for p in parts):
        return None
    root_resolved = dist_root.resolve()
    # Walk path components to reject symlinks escaping dist_root
    cur = root_resolved
    for part in parts:
        cur = cur / part
        if cur.is_symlink():
            try:
                target = cur.resolve(strict=True)
            except OSError:
                return None
            if not target.is_relative_to(root_resolved):
                return None
    try:
        resolved = (root_resolved / full_path).resolve(strict=False)
    except OSError:
        return None
    if not resolved.is_relative_to(root_resolved):
        return None
    if resolved.exists() and resolved.is_file():
        return resolved
    return None


def _sanitize_validation_errors(obj):
    if isinstance(obj, float) and not math.isfinite(obj):
        return str(obj)
    if isinstance(obj, Exception):
        return str(obj)
    if isinstance(obj, dict):
        return {str(k): _sanitize_validation_errors(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_validation_errors(v) for v in obj]
    if isinstance(obj, (str, int, bool)) or obj is None:
        return obj
    return str(obj)


def _configure_app_routes(
    fastapi_app: FastAPI,
    *,
    get_store,
    get_jm,
    get_cache,
    get_resolver,
    get_live_mgr,
    get_max_stream_slots,
    dist_dir: Path,
) -> None:
    @fastapi_app.exception_handler(RequestValidationError)
    async def _validation_exception_handler(request: Request, exc: RequestValidationError):
        return JSONResponse(
            status_code=422,
            content={"detail": _sanitize_validation_errors(exc.errors())},
        )
    @fastapi_app.get("/api/health")
    def health():
        device = "mps" if (hasattr(torch.backends, "mps") and torch.backends.mps.is_available()) else "cpu"
        cfg = ProviderConfig.from_env()
        auth_mode = cfg.auth_mode
        disabled, _reason = is_live_disabled()
        feed_note = (
            "Anonymous TradingView mode may serve delayed exchange quotes (typically 15m for select equities); "
            "daily settled historical bars are unaffected after session close."
            if auth_mode == "anonymous"
            else "Authenticated TradingView session configured via environment variables (entitlements depend on account plan)."
        )
        return {
            "status": "ok",
            "torch_device": device,
            "provider": "tradingview-rs",
            "tradingview_rs_version": _get_tv_rs_version(),
            "auth_mode": auth_mode,
            "data_server": cfg.data_server,
            "feed_delay_note": feed_note,
            "live_enabled": not disabled,
            "max_stream_slots": get_max_stream_slots(),
        }

    @fastapi_app.get("/api/symbols/search")
    def api_symbol_search(
        q: str = Query(..., min_length=1, max_length=64),
        limit: int = Query(default=15, ge=1, le=50),
    ):
        cleaned = q.strip()
        if (
            not cleaned
            or _SEARCH_CONTROL_RE.search(cleaned)
            or _SEARCH_HTML_RE.search(cleaned)
            or "/" in cleaned
            or "\\" in cleaned
            or ".." in cleaned
        ):
            raise HTTPException(status_code=422, detail="Invalid symbol search query.")
        try:
            resolver: SymbolResolver = get_resolver()
            results = resolver.search(cleaned, limit=limit)
            return {
                "query": cleaned,
                "results": [ident.to_dict() for ident in results[:limit]],
            }
        except InvalidSymbolError as exc:
            raise HTTPException(status_code=422, detail=redact_secrets(str(exc))) from exc
        except (SymbolResolutionError, ProviderError) as exc:
            raise HTTPException(status_code=503, detail=redact_secrets(str(exc))) from exc
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Symbol search unavailable: {redact_secrets(type(exc).__name__)}") from exc

    @fastapi_app.get("/api/datasets")
    def api_datasets():
        return {"datasets": list_datasets(cache=get_cache())}

    @fastapi_app.get("/api/strategies")
    def api_strategies():
        return {"strategies": get_strategy_schemas()}

    @fastapi_app.post("/api/backtest")
    def api_backtest(request: BacktestConfigRequest):
        try:
            result = run_backtest(request.model_dump(), cache=get_cache())
            return result.to_dict()
        except (SnapshotNotFoundError, CacheMissError) as exc:
            raise HTTPException(status_code=404, detail=redact_secrets(str(exc))) from exc
        except (SnapshotIdentityMismatchError, AmbiguousSnapshotError, CacheCorruptionError) as exc:
            raise HTTPException(status_code=409, detail=redact_secrets(str(exc))) from exc
        except AmbiguousSymbolError as exc:
            raise HTTPException(status_code=422, detail={
                "message": redact_secrets(str(exc)), "candidates": exc.candidates,
            }) from exc
        except (ValueError, InvalidSymbolError) as exc:
            raise HTTPException(status_code=422, detail=redact_secrets(str(exc))) from exc
        except ProviderError as exc:
            raise HTTPException(status_code=502, detail=redact_secrets(str(exc))) from exc
        except Exception as exc:
            raise HTTPException(status_code=500, detail=redact_secrets(str(exc))) from exc

    @fastapi_app.post("/api/runs")
    def api_create_run(request: BacktestConfigRequest):
        try:
            run_id = get_jm().submit(request.model_dump(), kind="backtest")
        except (SnapshotNotFoundError, CacheMissError) as exc:
            raise HTTPException(status_code=404, detail=redact_secrets(str(exc))) from exc
        except (SnapshotIdentityMismatchError, AmbiguousSnapshotError, CacheCorruptionError) as exc:
            raise HTTPException(status_code=409, detail=redact_secrets(str(exc))) from exc
        except (ValueError, InvalidSymbolError) as exc:
            raise HTTPException(status_code=422, detail=redact_secrets(str(exc))) from exc
        return {"run_id": run_id}

    @fastapi_app.get("/api/runs/{run_id}")
    def api_get_run(run_id: str):
        job = get_jm().get_job(run_id)
        if job is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found.")
        return job

    @fastapi_app.get("/api/runs/{run_id}/events")
    async def api_stream_run_events(run_id: str):
        job = get_jm().get_job(run_id)
        if job is None:
            raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found.")

        async def event_generator():
            async for ev_type, payload in get_jm().stream_events(run_id):
                data_json = json.dumps(payload, allow_nan=False)
                yield f"event: {ev_type}\ndata: {data_json}\n\n"

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @fastapi_app.get("/api/sweeps/schemas")
    def api_sweep_schemas():
        return {"sweeps": get_sweep_schemas()}

    @fastapi_app.post("/api/sweeps")
    def api_create_sweep(request: ParameterSweepRequest):
        if request.x_axis.name == request.y_axis.name:
            raise HTTPException(status_code=422, detail="Axis X and Axis Y must be different parameters.")
        if request.x_axis.min >= request.x_axis.max or request.y_axis.min >= request.y_axis.max:
            raise HTTPException(status_code=422, detail="Axis min must be strictly less than max.")
        try:
            validate_sweep_axes(request.strategy, request.x_axis.model_dump(), request.y_axis.model_dump(), request.params)
            run_id = get_jm().submit(request.model_dump(), kind="sweep")
        except (SnapshotNotFoundError, CacheMissError) as exc:
            raise HTTPException(status_code=404, detail=redact_secrets(str(exc))) from exc
        except (SnapshotIdentityMismatchError, AmbiguousSnapshotError, CacheCorruptionError) as exc:
            raise HTTPException(status_code=409, detail=redact_secrets(str(exc))) from exc
        except (ValueError, InvalidSymbolError) as exc:
            raise HTTPException(status_code=422, detail=redact_secrets(str(exc))) from exc
        return {"run_id": run_id}

    @fastapi_app.get("/api/sweeps/{run_id}")
    def api_get_sweep(run_id: str):
        return api_get_run(run_id)

    @fastapi_app.get("/api/sweeps/{run_id}/events")
    async def api_stream_sweep_events(run_id: str):
        return await api_stream_run_events(run_id)

    @fastapi_app.get("/api/history")
    def api_list_history(limit: int = Query(default=100, ge=1, le=1000)):
        return {"runs": get_store().list_runs(limit=limit)}

    @fastapi_app.get("/api/history/{run_id}")
    def api_get_history_run(run_id: str):
        item = get_store().get_run(run_id)
        if item is None:
            raise HTTPException(status_code=404, detail=f"Saved run '{run_id}' not found.")
        return item

    @fastapi_app.post("/api/history/compare")
    def api_compare_history_runs(request: CompareRunsRequest):
        try:
            return get_store().get_runs_for_comparison(request.run_ids)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=f"Saved run '{exc.args[0]}' not found.") from exc

    @fastapi_app.patch("/api/history/{run_id}")
    def api_update_history_label(run_id: str, request: UpdateRunLabelRequest):
        try:
            updated = get_store().update_label(run_id, request.label)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if not updated:
            raise HTTPException(status_code=404, detail=f"Saved run '{run_id}' not found.")
        return {"run_id": run_id, "label": request.label.strip()}

    @fastapi_app.delete("/api/history/{run_id}")
    def api_delete_history_run(run_id: str):
        deleted = get_store().delete_run(run_id)
        if not deleted:
            raise HTTPException(status_code=404, detail=f"Saved run '{run_id}' not found.")
        return {"deleted": True, "run_id": run_id}

    @fastapi_app.post("/api/wfa")
    def api_create_wfa(request: WalkForwardRequest):
        try:
            run_id = get_jm().submit(request.model_dump(), kind="wfa")
        except (SnapshotNotFoundError, CacheMissError) as exc:
            raise HTTPException(status_code=404, detail=redact_secrets(str(exc))) from exc
        except (SnapshotIdentityMismatchError, AmbiguousSnapshotError, CacheCorruptionError) as exc:
            raise HTTPException(status_code=409, detail=redact_secrets(str(exc))) from exc
        except (ValueError, InvalidSymbolError) as exc:
            raise HTTPException(status_code=422, detail=redact_secrets(str(exc))) from exc
        return {"run_id": run_id}

    @fastapi_app.get("/api/wfa/{job_id}")
    def api_get_wfa(job_id: str):
        return api_get_run(job_id)

    @fastapi_app.get("/api/wfa/{job_id}/events")
    async def api_stream_wfa_events(job_id: str):
        return await api_stream_run_events(job_id)

    @fastapi_app.post("/api/stress/monte-carlo")
    def api_create_monte_carlo(request: MonteCarloRequest):
        if request.method in {"trade_bootstrap", "trade_permutation"} and len(request.trade_returns) == 0:
            raise HTTPException(status_code=422, detail="No trade returns provided; use Bar Block Bootstrap instead.")
        run_id = get_jm().submit(request.model_dump(), kind="monte_carlo")
        return {"run_id": run_id}

    @fastapi_app.post("/api/stress/friction")
    def api_create_friction_stress(request: FrictionStressRequest):
        run_id = get_jm().submit(request.model_dump(), kind="friction")
        return {"run_id": run_id}

    @fastapi_app.post("/api/portfolio/build")
    def api_create_portfolio(request: PortfolioBuildRequest):
        if request.weighting == "custom":
            if not request.custom_weights or len(request.custom_weights) != len(request.run_ids):
                raise HTTPException(status_code=422, detail="Custom weights length must match selected runs.")
            if any(w < 0 for w in request.custom_weights) or sum(request.custom_weights) <= 0:
                raise HTTPException(status_code=422, detail="Custom weights must be non-negative and sum to > 0.")
        # Synchronously validate sleeve presence & alignment (>= 5 shared points) so HTTP 422 fires immediately!
        from portfolio import align_portfolio_sleeves
        store = get_store()
        sleeves = []
        for rid in request.run_ids:
            item = store.get_run(rid)
            if item is None:
                raise HTTPException(status_code=422, detail=f"Saved run '{rid}' not found.")
            meta = item.get("metadata") or {}
            prov = item.get("data_provenance") or {}
            sleeves.append({
                **item,
                "execution_mode": item.get("execution_mode") or meta.get("execution_mode") or prov.get("execution_mode") or (item.get("config") or {}).get("execution_mode") or "same_bar_close_legacy",
                "interval": item.get("interval") or meta.get("interval") or prov.get("interval") or "1D",
                "calendar_id": meta.get("calendar_id") or prov.get("calendar_id") or "XNYS",
                "session_type": item.get("session_type") or meta.get("session_type") or prov.get("requested_session_type") or "regular",
            })
        try:
            align_portfolio_sleeves(sleeves, request.model_dump())
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        run_id = get_jm().submit(request.model_dump(), kind="portfolio")
        return {"run_id": run_id}

    @fastapi_app.get("/api/jobs")
    def api_list_jobs(limit: int = Query(default=40, ge=1, le=500)):
        return {"jobs": get_jm().list_jobs(limit=limit)}

    @fastapi_app.get("/api/jobs/events")
    async def api_stream_all_jobs():
        async def event_generator():
            async for ev_type, payload in get_jm().stream_all_jobs():
                data_json = json.dumps(payload, allow_nan=False)
                yield f"event: {ev_type}\ndata: {data_json}\n\n"

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @fastapi_app.get("/api/jobs/{job_id}")
    def api_get_job(job_id: str):
        return api_get_run(job_id)

    @fastapi_app.get("/api/jobs/{job_id}/events")
    async def api_stream_job_events(job_id: str):
        return await api_stream_run_events(job_id)

    @fastapi_app.post("/api/jobs/{job_id}/cancel")
    def api_cancel_job(job_id: str):
        summary = get_jm().cancel(job_id)
        if summary is None:
            raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")
        return summary

    paper_listeners = {}
    fastapi_app.state.paper_engine = None

    def publish_paper(detail):
        sid = detail["session_id"]
        frame = {"type": "paper_update", "session_id": sid, "session": detail}
        for listener in paper_listeners.get(sid, ()):
            listener(frame)

    def paper_engine(*, create=False):
        engine = fastapi_app.state.paper_engine
        if engine is None:
            if not get_live_mgr().live_enabled:
                raise HTTPException(503, "Live streaming is disabled.")
            if not create:
                raise HTTPException(404, "Paper session not found.")
            from paper_engine import PaperTradingEngine
            engine = PaperTradingEngine(get_store(), get_live_mgr(), publish_paper, cache=get_cache())
            engine.has_listeners = lambda sid: bool(paper_listeners.get(sid))
            fastapi_app.state.paper_engine = engine
        return engine

    async def recover_paper():
        if get_live_mgr().live_enabled and get_store().get_schema_version() >= 2:
            await paper_engine(create=True).recover()

    async def shutdown_paper():
        engine = fastapi_app.state.paper_engine
        fastapi_app.state.paper_engine = None
        paper_listeners.clear()
        if engine is not None:
            await engine.shutdown()

    fastapi_app.state.recover_paper = recover_paper
    fastapi_app.state.shutdown_paper = shutdown_paper

    @fastapi_app.post("/api/paper/sessions")
    async def create_paper(request: PaperSessionRequest):
        await get_live_mgr().start()
        try:
            return await paper_engine(create=True).create(request.model_dump())
        except (InvalidSymbolError, ValueError) as exc:
            raise HTTPException(422, redact_secrets(str(exc))) from exc
        except (SymbolResolutionError, ProviderError) as exc:
            raise HTTPException(503, redact_secrets(str(exc))) from exc

    @fastapi_app.get("/api/paper/sessions")
    async def list_paper():
        if fastapi_app.state.paper_engine is None and get_live_mgr().live_enabled:
            return []
        return paper_engine().list_sessions()

    @fastapi_app.get("/api/paper/sessions/{session_id}")
    async def get_paper(session_id: str):
        return paper_engine().detail(session_id)

    @fastapi_app.post("/api/paper/sessions/{session_id}/{action}")
    async def control_paper(session_id: str, action: Literal["pause", "resume", "stop", "flatten", "flatten-and-stop"],
                            flatten_on_stop: bool = False):
        return await paper_engine().action(session_id, action, flatten_on_stop=flatten_on_stop)

    @fastapi_app.delete("/api/paper/sessions/{session_id}", status_code=204)
    async def delete_paper(session_id: str):
        await paper_engine().delete(session_id)

    def detach_paper(sid, listener):
        listeners = paper_listeners.get(sid)
        if listeners:
            listeners.discard(listener)
            if not listeners:
                del paper_listeners[sid]

    @fastapi_app.get("/api/paper/sessions/{session_id}/events")
    async def paper_events(session_id: str):
        paper_engine().detail(session_id)

        async def stream():
            queue = asyncio.Queue(maxsize=1)

            def push(frame):
                if queue.full():
                    queue.get_nowait()
                queue.put_nowait(frame)

            paper_listeners.setdefault(session_id, set()).add(push)
            try:
                push({"type": "paper_update", "session_id": session_id, "session": paper_engine().detail(session_id)})
                while True:
                    try:
                        frame = await asyncio.wait_for(queue.get(), timeout=15)
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
                        continue
                    yield f"data: {json.dumps(frame, allow_nan=False)}\n\n"
            finally:
                detach_paper(session_id, push)

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    @fastapi_app.get("/api/live/status")
    def api_live_status():
        return get_live_mgr().get_status()

    @fastapi_app.get("/api/live/quotes/events")
    async def api_live_quotes_sse(
        request: Request,
        symbols: str = Query(..., min_length=1, max_length=512),
    ):
        lm: LiveMarketHub = get_live_mgr()
        if not lm.live_enabled:
            raise HTTPException(status_code=503, detail=lm.disabled_reason or "Live streaming is disabled.")
        raw_parts = [s.strip() for s in symbols.split(",") if s.strip()]
        if not raw_parts or len(raw_parts) > 20:
            raise HTTPException(status_code=422, detail="Provide between 1 and 20 comma-separated symbols.")
        cleaned: list[str] = []
        seen: set[str] = set()
        for part in raw_parts:
            try:
                norm = validate_symbol_input(part)
            except InvalidSymbolError as exc:
                raise HTTPException(status_code=422, detail=redact_secrets(str(exc))) from exc
            if norm not in seen:
                seen.add(norm)
                cleaned.append(norm)

        await lm.start()
        sub = lm.register_subscriber(kind="sse")
        try:
            canons = await lm.subscribe_quotes(sub.subscriber_id, cleaned)
        except AmbiguousSymbolError as exc:
            await lm.unsubscribe_all(sub.subscriber_id)
            raise HTTPException(
                status_code=422,
                detail={"message": redact_secrets(str(exc)), "candidates": exc.candidates},
            ) from exc
        except (InvalidSymbolError, ValueError) as exc:
            await lm.unsubscribe_all(sub.subscriber_id)
            raise HTTPException(status_code=422, detail=redact_secrets(str(exc))) from exc
        except LiveCapacityExceededError as exc:
            await lm.unsubscribe_all(sub.subscriber_id)
            raise HTTPException(status_code=429, detail=redact_secrets(str(exc))) from exc
        except LiveDisabledError as exc:
            await lm.unsubscribe_all(sub.subscriber_id)
            raise HTTPException(status_code=503, detail=redact_secrets(str(exc))) from exc
        except Exception as exc:
            await lm.unsubscribe_all(sub.subscriber_id)
            raise HTTPException(status_code=502, detail=redact_secrets(f"{type(exc).__name__}: {exc}")) from exc

        async def _event_gen():
            try:
                init_json = json.dumps({"type": "subscribed", "stream": "quotes", "symbols": canons}, allow_nan=False)
                yield f"event: subscribed\ndata: {init_json}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        item = await asyncio.wait_for(sub.queue.get(), timeout=15.0)
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
                        continue
                    if item is None:
                        break
                    ev_name = str(item.get("type") or "message")
                    yield f"event: {ev_name}\ndata: {json.dumps(item, allow_nan=False)}\n\n"
            finally:
                await lm.unsubscribe_all(sub.subscriber_id)

        return StreamingResponse(
            _event_gen(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    @fastapi_app.websocket("/api/live/ws")
    async def api_live_ws(websocket: WebSocket):
        await websocket.accept()
        lm: LiveMarketHub = get_live_mgr()
        if not lm.live_enabled:
            await websocket.send_text(
                json.dumps(
                    {
                        "type": "error",
                        "code": "LIVE_DISABLED",
                        "detail": lm.disabled_reason or "Live streaming is disabled.",
                    },
                    allow_nan=False,
                )
            )
            await websocket.close(code=1008)
            return

        await lm.start()
        sub = lm.register_subscriber(kind="ws")
        watched_paper = set()

        async def _sender_loop() -> None:
            while True:
                item = await sub.queue.get()
                if item is None:
                    try:
                        await websocket.close(code=1012)
                    except Exception:
                        pass
                    return
                await websocket.send_text(json.dumps(item, allow_nan=False))

        sender_task = asyncio.create_task(_sender_loop())
        try:
            while True:
                raw_text = await websocket.receive_text()
                try:
                    payload = json.loads(raw_text)
                except ValueError:
                    sub.deliver({"type": "error", "code": "INVALID_JSON", "detail": "WebSocket frame must be valid JSON."})
                    continue
                if not isinstance(payload, dict):
                    sub.deliver({"type": "error", "code": "INVALID_COMMAND", "detail": "Command payload must be a JSON object."})
                    continue
                try:
                    cmd = LiveWsCommand.model_validate(payload)
                except ValidationError as exc:
                    sub.deliver(
                        {
                            "type": "error",
                            "code": "VALIDATION_ERROR",
                            "detail": _sanitize_validation_errors(exc.errors()),
                        }
                    )
                    continue

                action = cmd.action
                if action == "ping":
                    sub.deliver({"type": "pong"})
                    continue
                if action in ("subscribe_paper", "unsubscribe_paper"):
                    sid = cmd.session_id
                    if not sid:
                        sub.deliver({"type": "error", "code": "VALIDATION_ERROR", "detail": "session_id is required"})
                    elif action == "unsubscribe_paper":
                        watched_paper.discard(sid)
                        detach_paper(sid, sub.deliver)
                    else:
                        try:
                            detail = paper_engine().detail(sid)
                        except HTTPException as exc:
                            sub.deliver({"type": "error", "code": "PAPER_NOT_FOUND", "detail": exc.detail, "session_id": sid})
                            continue
                        watched_paper.add(sid)
                        paper_listeners.setdefault(sid, set()).add(sub.deliver)
                        sub.deliver({"type": "paper_update", "session_id": sid, "session": detail})
                    continue

                try:
                    if action == "subscribe_quotes":
                        if not cmd.symbols:
                            sub.deliver({"type": "error", "code": "VALIDATION_ERROR", "detail": "symbols must be a non-empty list."})
                            continue
                        canons = await lm.subscribe_quotes(sub.subscriber_id, cmd.symbols)
                        sub.deliver({"type": "subscribed", "stream": "quotes", "symbols": canons})
                    elif action == "unsubscribe_quotes":
                        removed = await lm.unsubscribe_quotes(sub.subscriber_id, cmd.symbols)
                        sub.deliver({"type": "unsubscribed", "stream": "quotes", "symbols": removed})
                    elif action == "subscribe_bars":
                        if not cmd.symbol:
                            sub.deliver({"type": "error", "code": "VALIDATION_ERROR", "detail": "symbol is required for subscribe_bars."})
                            continue
                        info = await lm.subscribe_bars(
                            sub.subscriber_id,
                            cmd.symbol,
                            interval=cmd.interval or "1m",
                            session_type=cmd.session_type or "regular",
                        )
                        sub.deliver({"type": "subscribed", "stream": "bars", **info})
                    elif action == "unsubscribe_bars":
                        if not cmd.symbol:
                            sub.deliver({"type": "error", "code": "VALIDATION_ERROR", "detail": "symbol is required for unsubscribe_bars."})
                            continue
                        removed_ok = await lm.unsubscribe_bars(
                            sub.subscriber_id,
                            cmd.symbol,
                            interval=cmd.interval or "1m",
                            session_type=cmd.session_type or "regular",
                        )
                        sub.deliver(
                            {
                                "type": "unsubscribed",
                                "stream": "bars",
                                "symbol": cmd.symbol,
                                "interval": cmd.interval or "1m",
                                "session_type": cmd.session_type or "regular",
                                "removed": removed_ok,
                            }
                        )
                except AmbiguousSymbolError as exc:
                    sub.deliver(
                        {
                            "type": "error",
                            "code": "AMBIGUOUS_SYMBOL",
                            "action": action,
                            "detail": redact_secrets(str(exc)),
                            "candidates": exc.candidates,
                        }
                    )
                except (InvalidSymbolError, UnsupportedIntervalError, ValueError) as exc:
                    sub.deliver({"type": "error", "code": "VALIDATION_ERROR", "action": action, "detail": redact_secrets(str(exc))})
                except ProviderTimeoutError as exc:
                    sub.deliver({"type": "error", "code": "PROVIDER_TIMEOUT", "action": action, "detail": redact_secrets(str(exc))})
                except (ProviderError, SymbolResolutionError) as exc:
                    sub.deliver({"type": "error", "code": "PROVIDER_ERROR", "action": action, "detail": redact_secrets(str(exc))})
                except LiveCapacityExceededError as exc:
                    sub.deliver(
                        {
                            "type": "error",
                            "code": "STREAM_CAPACITY_EXCEEDED",
                            "action": action,
                            "symbol": exc.symbol,
                            "max_stream_slots": exc.max_stream_slots,
                            "in_use_stream_slots": exc.in_use_stream_slots,
                            "detail": redact_secrets(str(exc)),
                        }
                    )
                except LiveDisabledError as exc:
                    sub.deliver({"type": "error", "code": "LIVE_DISABLED", "action": action, "detail": redact_secrets(str(exc))})
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            for sid in watched_paper:
                detach_paper(sid, sub.deliver)
            await lm.unsubscribe_all(sub.subscriber_id)
            sender_task.cancel()
            try:
                await sender_task
            except (asyncio.CancelledError, Exception):
                pass

    if dist_dir.exists() and (dist_dir / "index.html").exists():
        assets_dir = dist_dir / "assets"
        if assets_dir.exists():
            fastapi_app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

        @fastapi_app.get("/{full_path:path}")
        def serve_spa(full_path: str, request: Request):
            raw_bytes = request.scope.get("raw_path") or b""
            raw_str = raw_bytes.decode("latin-1", errors="ignore") if raw_bytes else full_path
            if _is_unsafe_raw_path(raw_str) or _is_unsafe_raw_path(full_path):
                raise HTTPException(status_code=404, detail="Not found")
            if full_path.startswith("api/") or full_path == "api":
                raise HTTPException(status_code=404, detail="API endpoint not found")
            if full_path:
                safe_file = _resolve_safe_dist_file(dist_dir, full_path)
                if safe_file is not None:
                    return FileResponse(str(safe_file))
                # Any dotted asset request that didn't resolve safely returns 404 (never index.html)
                if "." in Path(full_path).name:
                    raise HTTPException(status_code=404, detail="Not found")
            return FileResponse(str(dist_dir / "index.html"))


def _compute_max_stream_slots_from_budget(budget: Any) -> int | None:
    if budget is None:
        return None
    val = getattr(budget, "_max_stream_slots", None)
    if val is not None:
        return max(1, int(val))
    mc = getattr(budget, "max_connections", None)
    if mc is not None:
        clamped = max(1, min(4, int(mc)))
        return max(1, clamped - 1) if clamped >= 2 else 1
    return None


def _default_max_stream_slots(live_mgr: Any = None, live_provider: Any = None) -> int:
    if live_mgr is not None:
        val = _compute_max_stream_slots_from_budget(getattr(getattr(live_mgr, "provider", None), "budget", None))
        if val is not None:
            return val
    if live_provider is not None:
        val = _compute_max_stream_slots_from_budget(getattr(live_provider, "budget", None))
        if val is not None:
            return val
    cfg = ProviderConfig.from_env()
    clamped = max(1, min(4, int(cfg.max_concurrency)))
    return max(1, clamped - 1) if clamped >= 2 else 1


def _resolve_default_live_lock_path() -> Path:
    env_lock = os.environ.get("QUANT_LIVE_LOCK_PATH", "").strip()
    if env_lock:
        # Preserve final path component so LiveOwnerLock's symlink/O_NOFOLLOW checks cannot be bypassed.
        return Path(env_lock).expanduser()
    env_cache = os.environ.get("QUANT_TV_CACHE_ROOT", "").strip()
    if env_cache:
        return Path(env_cache).expanduser().resolve() / "locks" / "live_owner.lock"
    env_db = os.environ.get("QUANT_RUNS_DB_PATH", "").strip()
    if env_db:
        return Path(env_db).expanduser().resolve().parent / "locks" / "live_owner.lock"
    return REPO_ROOT / "data" / "locks" / "live_owner.lock"


def create_app(
    *,
    db_path: Path | str | None = None,
    cache_root: Path | str | None = None,
    cache=None,
    resolver: SymbolResolver | None = None,
    history_store: RunHistoryStore | None = None,
    job_manager: BacktestJobManager | None = None,
    live_manager: LiveMarketHub | None = None,
    live_provider: Any = None,
    live_lock_path: Path | str | None = None,
    live_kwargs: dict[str, Any] | None = None,
    frontend_dist: Path | str | None = None,
) -> FastAPI:
    """Factory creating a FastAPI app instance with consistent resource resolution and ownership.

    * Zero injected resources: fully lazy; ambient env/default DB + cache are used only at
      lifespan startup (or first request), never at factory time.
    * Any injected resource (partial or full): ambient ``QUANT_RUNS_DB_PATH`` / ``QUANT_TV_CACHE_ROOT``
      are NEVER consulted; omitted DB/cache locations fall back to a per-app disposable directory.
    * Ownership follows what the factory actually creates: owned stores / job managers are closed at
      lifespan exit (and recreated on re-entry); externally injected ones are never closed.
    """
    if job_manager is not None:
        jm_store = getattr(job_manager, "history_store", None)
        jm_cache = getattr(job_manager, "cache", None)
        if jm_store is None:
            raise ValueError(
                "Injected job_manager must provide a non-None history_store so jobs and history share storage."
            )
        if jm_cache is None:
            raise ValueError(
                "Injected job_manager must provide a non-None cache so jobs and app routes share cache state."
            )
        if history_store is not None and history_store is not jm_store:
            raise ValueError("Injected history_store contradicts job_manager.history_store.")
        if cache is not None and cache is not jm_cache:
            raise ValueError("Injected cache contradicts job_manager.cache.")
        eff_store = jm_store
        eff_cache = jm_cache
    else:
        eff_store = history_store
        eff_cache = cache

    if db_path is not None and eff_store is not None:
        store_db = getattr(eff_store, "db_path", None)
        if store_db is None or Path(db_path).expanduser().resolve() != Path(store_db).expanduser().resolve():
            raise ValueError(
                f"Injected db_path ({Path(db_path).expanduser().resolve()}) contradicts store db_path ({store_db!r})."
            )
    if cache_root is not None and eff_cache is not None:
        c_root = getattr(eff_cache, "cache_root", None)
        if c_root is None or Path(cache_root).expanduser().resolve() != Path(c_root).expanduser().resolve():
            raise ValueError(
                f"Injected cache_root ({Path(cache_root).expanduser().resolve()}) contradicts cache_root ({c_root!r})."
            )

    runtime_lock = threading.RLock()
    explicit_mode = any(
        v is not None
        for v in (
            db_path,
            cache_root,
            cache,
            resolver,
            history_store,
            job_manager,
            live_manager,
            live_provider,
            live_lock_path,
            live_kwargs,
        )
    )
    dist_dir = Path(frontend_dist).resolve() if frontend_dist is not None else FRONTEND_DIST
    iso_holder: dict[str, Any] = {"td": None}

    def _iso_dir() -> Path:
        if iso_holder["td"] is None:
            iso_holder["td"] = tempfile.TemporaryDirectory(prefix="qb_app_iso_")
            new_app.state._iso_tmp = iso_holder["td"]
        return Path(iso_holder["td"].name)

    def _effective_cache_root() -> Path | None:
        if cache_root is not None:
            return Path(cache_root).resolve()
        if eff_cache is not None:
            croot = getattr(eff_cache, "cache_root", None)
            if croot is not None:
                return Path(croot).expanduser().resolve()
        if explicit_mode:
            return _iso_dir() / "tv_cache"
        return None

    def _effective_db_path() -> Path | None:
        if db_path is not None:
            return Path(db_path).resolve()
        if explicit_mode:
            return _iso_dir() / "runs.db"
        return None

    def _effective_live_lock_path() -> Path:
        if live_lock_path is not None:
            # Preserve final path component so LiveOwnerLock rejects symlinked lock files.
            return Path(live_lock_path).expanduser()
        if explicit_mode:
            eff_cr = _effective_cache_root()
            assert eff_cr is not None
            return eff_cr / "locks" / "live_owner.lock"
        return _resolve_default_live_lock_path()

    state_rt: dict[str, Any] = {
        "cache": eff_cache,
        "resolver": resolver,
        "store": eff_store,
        "jm": job_manager,
        "live_mgr": live_manager,
        "owns_store": False,
        "owns_jm": False,
        "owns_live": False,
    }

    def _publish() -> None:
        new_app.state.history_store = state_rt["store"]
        new_app.state.job_manager = state_rt["jm"]
        new_app.state.tv_cache = state_rt["cache"]
        new_app.state.tv_resolver = state_rt["resolver"]
        new_app.state.live_manager = state_rt["live_mgr"]

    def _ensure_rt() -> dict[str, Any]:
        with runtime_lock:
            created_store = None
            created_jm = None
            created_live = None
            try:
                if state_rt["cache"] is None:
                    state_rt["cache"] = get_shared_cache(_effective_cache_root())
                if state_rt["resolver"] is None:
                    prov_resolver = getattr(getattr(state_rt["cache"], "provider", None), "resolver", None)
                    live_prov_resolver = getattr(live_provider, "resolver", None)
                    if eff_cache is not None and prov_resolver is not None:
                        state_rt["resolver"] = prov_resolver
                    elif live_prov_resolver is not None:
                        state_rt["resolver"] = live_prov_resolver
                    else:
                        state_rt["resolver"] = get_shared_resolver(_effective_cache_root())
                st = state_rt["store"]
                if st is not None and state_rt["owns_store"] and st.is_closed:
                    # Owned store was closed externally: drop it (and its owned manager) and recreate.
                    if state_rt["jm"] is not None and state_rt["owns_jm"]:
                        state_rt["jm"].shutdown(wait=True)
                        state_rt["jm"] = None
                    state_rt["store"] = None
                if state_rt["store"] is None:
                    created_store = RunHistoryStore(db_path=_effective_db_path())
                    state_rt["store"] = created_store
                    state_rt["owns_store"] = True
                if state_rt["jm"] is None:
                    created_jm = BacktestJobManager(history_store=state_rt["store"], cache=state_rt["cache"])
                    state_rt["jm"] = created_jm
                    state_rt["owns_jm"] = True
                if state_rt["live_mgr"] is None:
                    prov = live_provider if live_provider is not None else getattr(state_rt["cache"], "provider", None)
                    created_live = LiveMarketHub(
                        prov,
                        resolver=state_rt["resolver"],
                        lock_path=_effective_live_lock_path(),
                        **(dict(live_kwargs) if live_kwargs else {}),
                    )
                    state_rt["live_mgr"] = created_live
                    state_rt["owns_live"] = True
            except Exception:
                if created_live is not None:
                    state_rt["live_mgr"] = None
                    state_rt["owns_live"] = False
                if created_jm is not None:
                    try:
                        created_jm.shutdown(wait=True)
                    except Exception:
                        pass
                    state_rt["jm"] = None
                if created_store is not None:
                    try:
                        created_store.close()
                    except Exception:
                        pass
                    state_rt["store"] = None
                _publish()
                raise
            _publish()
            return state_rt

    @asynccontextmanager
    async def _lifespan(_app: FastAPI):
        rt = _ensure_rt()
        live_ref = rt["live_mgr"]
        try:
            if live_ref is not None:
                await live_ref.start()
        except Exception:
            with runtime_lock:
                if state_rt["live_mgr"] is not None and state_rt["owns_live"]:
                    state_rt["live_mgr"] = None
                    state_rt["owns_live"] = False
                if state_rt["jm"] is not None and state_rt["owns_jm"]:
                    state_rt["jm"].shutdown(wait=True)
                    state_rt["jm"] = None
                    state_rt["owns_jm"] = False
                if state_rt["store"] is not None and state_rt["owns_store"]:
                    state_rt["store"].close()
                    state_rt["store"] = None
                    state_rt["owns_store"] = False
                _publish()
            raise
        try:
            await _app.state.recover_paper()
            yield
        finally:
            await _app.state.shutdown_paper()
            with runtime_lock:
                live_ref = state_rt["live_mgr"]
                jm_ref = state_rt["jm"]
                st_ref = state_rt["store"]
                owns_live = state_rt["owns_live"]
            if live_ref is not None and owns_live:
                await live_ref.shutdown()
            with runtime_lock:
                if owns_live and state_rt["live_mgr"] is live_ref:
                    state_rt["live_mgr"] = None
                    state_rt["owns_live"] = False
                if jm_ref is not None and state_rt["owns_jm"]:
                    jm_ref.shutdown(wait=True)
                    state_rt["jm"] = None
                    state_rt["owns_jm"] = False
                if st_ref is not None and state_rt["owns_store"]:
                    st_ref.close()
                    state_rt["store"] = None
                    state_rt["owns_store"] = False
                _publish()

    new_app = FastAPI(title="Quant Backtester API", version="3.0.0", lifespan=_lifespan)
    new_app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://localhost:5173",
            "http://127.0.0.1:5173",
            "http://localhost:8000",
            "http://127.0.0.1:8000",
            "http://localhost:8001",
            "http://127.0.0.1:8001",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    _publish()

    def _get(key: str):
        with runtime_lock:
            cur = state_rt[key]
            if cur is None or (key == "store" and state_rt["owns_store"] and cur.is_closed):
                return _ensure_rt()[key]
            return cur

    _configure_app_routes(
        new_app,
        get_store=lambda: _get("store"),
        get_jm=lambda: _get("jm"),
        get_cache=lambda: _get("cache"),
        get_resolver=lambda: _get("resolver"),
        get_live_mgr=lambda: _get("live_mgr"),
        get_max_stream_slots=lambda: _default_max_stream_slots(state_rt["live_mgr"], live_provider),
        dist_dir=dist_dir,
    )
    # Callers that pass a DB location, store, or job manager expect consistent app.state immediately.
    if db_path is not None or eff_store is not None:
        _ensure_rt()
    return new_app


# Module-level default runtime placeholders — strictly lazy (ZERO DB/cache writes at import time! P2-02)
_DEFAULT_RUNTIME_LOCK = threading.Lock()
tv_cache: Any = None
tv_resolver: Any = None
history_store: Any = None
job_manager: Any = None
live_manager: Any = None


def _ensure_default_runtime() -> None:
    global tv_cache, tv_resolver, history_store, job_manager, live_manager
    with _DEFAULT_RUNTIME_LOCK:
        if tv_cache is None:
            tv_cache = get_shared_cache()
        if tv_resolver is None:
            tv_resolver = get_shared_resolver()
        if history_store is None:
            history_store = RunHistoryStore()
        if job_manager is None:
            job_manager = BacktestJobManager(history_store=history_store, cache=tv_cache)
        if live_manager is None:
            live_manager = LiveMarketHub(
                getattr(tv_cache, "provider", None),
                resolver=tv_resolver,
                lock_path=_resolve_default_live_lock_path(),
            )


def _get_default_store():
    if history_store is not None:
        return history_store
    _ensure_default_runtime()
    return history_store


def _get_default_jm():
    if job_manager is not None:
        return job_manager
    _ensure_default_runtime()
    return job_manager


def _get_default_cache():
    if tv_cache is not None:
        return tv_cache
    _ensure_default_runtime()
    return tv_cache


def _get_default_resolver():
    if tv_resolver is not None:
        return tv_resolver
    _ensure_default_runtime()
    return tv_resolver


def _get_default_live_mgr():
    if live_manager is not None:
        return live_manager
    _ensure_default_runtime()
    return live_manager


@asynccontextmanager
async def _default_lifespan(_app: FastAPI):
    global history_store, job_manager, live_manager
    _ensure_default_runtime()
    try:
        if live_manager is not None:
            await live_manager.start()
    except Exception:
        with _DEFAULT_RUNTIME_LOCK:
            live_manager = None
            if job_manager is not None:
                job_manager.shutdown(wait=True)
                job_manager = None
            if history_store is not None:
                history_store.close()
                history_store = None
        raise
    try:
        await _app.state.recover_paper()
        yield
    finally:
        await _app.state.shutdown_paper()
        with _DEFAULT_RUNTIME_LOCK:
            lm_ref = live_manager
            live_manager = None
        if lm_ref is not None:
            await lm_ref.shutdown()
        with _DEFAULT_RUNTIME_LOCK:
            if job_manager is not None:
                job_manager.shutdown(wait=True)
                job_manager = None
            if history_store is not None:
                history_store.close()
                history_store = None


app = FastAPI(title="Quant Backtester API", version="3.0.0", lifespan=_default_lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:8000",
        "http://127.0.0.1:8000",
        "http://localhost:8001",
        "http://127.0.0.1:8001",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Dynamic lazy lookups so tests patching app.history_store / app.job_manager keep working without touching prod DB.
_configure_app_routes(
    app,
    get_store=_get_default_store,
    get_jm=_get_default_jm,
    get_cache=_get_default_cache,
    get_resolver=_get_default_resolver,
    get_live_mgr=_get_default_live_mgr,
    get_max_stream_slots=lambda: _default_max_stream_slots(live_manager, getattr(tv_cache, "provider", None)),
    dist_dir=FRONTEND_DIST,
)
