from __future__ import annotations

import json
import os
from pathlib import Path
import sys

# Set before importing torch so XGBoost/LightGBM + PyTorch coexist on macOS arm64.
os.environ.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")
os.environ.setdefault("OMP_NUM_THREADS", "1")

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
import torch

BACKEND_DIR = Path(__file__).resolve().parent
REPO_ROOT = BACKEND_DIR.parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
FRONTEND_DIST = REPO_ROOT / "web" / "frontend" / "dist"

for _p in (str(BACKEND_DIR), str(BACKTEST_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, str(_p))

from engine import get_strategy_schemas, list_datasets, run_backtest
from sweep import get_sweep_schemas
from history import RunHistoryStore
from jobs import BacktestJobManager
from schemas import (
    BacktestConfigRequest,
    CompareRunsRequest,
    FrictionStressRequest,
    MonteCarloRequest,
    ParameterSweepRequest,
    PortfolioBuildRequest,
    UpdateRunLabelRequest,
    WalkForwardRequest,
)

app = FastAPI(title="Quant Backtester API", version="3.0.0")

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

history_store = RunHistoryStore()
job_manager = BacktestJobManager(history_store=history_store)


@app.get("/api/health")
def health():
    device = "mps" if (hasattr(torch.backends, "mps") and torch.backends.mps.is_available()) else "cpu"
    return {"status": "ok", "torch_device": device}


@app.get("/api/datasets")
def api_datasets():
    return {"datasets": list_datasets()}


@app.get("/api/strategies")
def api_strategies():
    return {"strategies": get_strategy_schemas()}


@app.post("/api/backtest")
def api_backtest(request: BacktestConfigRequest):
    try:
        result = run_backtest(request.model_dump())
        return result.to_dict()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/runs")
def api_create_run(request: BacktestConfigRequest):
    run_id = job_manager.submit(request.model_dump(), kind="backtest")
    return {"run_id": run_id}


@app.get("/api/runs/{run_id}")
def api_get_run(run_id: str):
    job = job_manager.get_job(run_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found.")
    return job


@app.get("/api/runs/{run_id}/events")
async def api_stream_run_events(run_id: str):
    job = job_manager.get_job(run_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found.")

    async def event_generator():
        async for ev_type, payload in job_manager.stream_events(run_id):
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


# --- Parameter Sweep Endpoints ---


@app.get("/api/sweeps/schemas")
def api_sweep_schemas():
    return {"sweeps": get_sweep_schemas()}


@app.post("/api/sweeps")
def api_create_sweep(request: ParameterSweepRequest):
    if request.x_axis.name == request.y_axis.name:
        raise HTTPException(status_code=422, detail="Axis X and Axis Y must be different parameters.")
    if request.x_axis.min >= request.x_axis.max or request.y_axis.min >= request.y_axis.max:
        raise HTTPException(status_code=422, detail="Axis min must be strictly less than max.")
    run_id = job_manager.submit(request.model_dump(), kind="sweep")
    return {"run_id": run_id}


@app.get("/api/sweeps/{run_id}")
def api_get_sweep(run_id: str):
    return api_get_run(run_id)


@app.get("/api/sweeps/{run_id}/events")
async def api_stream_sweep_events(run_id: str):
    return await api_stream_run_events(run_id)


# --- Run History & Comparison Endpoints ---


@app.get("/api/history")
def api_list_history(limit: int = 100):
    return {"runs": history_store.list_runs(limit=limit)}


@app.get("/api/history/{run_id}")
def api_get_history_run(run_id: str):
    item = history_store.get_run(run_id)
    if item is None:
        raise HTTPException(status_code=404, detail=f"Saved run '{run_id}' not found.")
    return item


@app.post("/api/history/compare")
def api_compare_history_runs(request: CompareRunsRequest):
    try:
        return history_store.get_runs_for_comparison(request.run_ids)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=f"Saved run '{exc.args[0]}' not found.") from exc


@app.patch("/api/history/{run_id}")
def api_update_history_label(run_id: str, request: UpdateRunLabelRequest):
    try:
        updated = history_store.update_label(run_id, request.label)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not updated:
        raise HTTPException(status_code=404, detail=f"Saved run '{run_id}' not found.")
    return {"run_id": run_id, "label": request.label.strip()}


@app.delete("/api/history/{run_id}")
def api_delete_history_run(run_id: str):
    deleted = history_store.delete_run(run_id)
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Saved run '{run_id}' not found.")
    return {"deleted": True, "run_id": run_id}


# --- Walk-Forward, Stress & Portfolio Endpoints ---


@app.post("/api/wfa")
def api_create_wfa(request: WalkForwardRequest):
    run_id = job_manager.submit(request.model_dump(), kind="wfa")
    return {"run_id": run_id}


@app.get("/api/wfa/{job_id}")
def api_get_wfa(job_id: str):
    return api_get_run(job_id)


@app.get("/api/wfa/{job_id}/events")
async def api_stream_wfa_events(job_id: str):
    return await api_stream_run_events(job_id)


@app.post("/api/stress/monte-carlo")
def api_create_monte_carlo(request: MonteCarloRequest):
    if request.method in {"trade_bootstrap", "trade_permutation"} and len(request.trade_returns) == 0:
        raise HTTPException(status_code=422, detail="No trade returns provided; use Daily Block Bootstrap instead.")
    run_id = job_manager.submit(request.model_dump(), kind="monte_carlo")
    return {"run_id": run_id}


@app.post("/api/stress/friction")
def api_create_friction_stress(request: FrictionStressRequest):
    run_id = job_manager.submit(request.model_dump(), kind="friction")
    return {"run_id": run_id}


@app.post("/api/portfolio/build")
def api_create_portfolio(request: PortfolioBuildRequest):
    if request.weighting == "custom":
        if not request.custom_weights or len(request.custom_weights) != len(request.run_ids):
            raise HTTPException(status_code=422, detail="Custom weights length must match selected runs.")
        if any(w < 0 for w in request.custom_weights) or sum(request.custom_weights) <= 0:
            raise HTTPException(status_code=422, detail="Custom weights must be non-negative and sum to > 0.")
    run_id = job_manager.submit(request.model_dump(), kind="portfolio")
    return {"run_id": run_id}


# --- Unified Background Job Queue Endpoints ---


@app.get("/api/jobs")
def api_list_jobs(limit: int = 40):
    return {"jobs": job_manager.list_jobs(limit=limit)}


@app.get("/api/jobs/events")
async def api_stream_all_jobs():
    async def event_generator():
        async for ev_type, payload in job_manager.stream_all_jobs():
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


@app.get("/api/jobs/{job_id}")
def api_get_job(job_id: str):
    return api_get_run(job_id)


@app.get("/api/jobs/{job_id}/events")
async def api_stream_job_events(job_id: str):
    return await api_stream_run_events(job_id)


@app.post("/api/jobs/{job_id}/cancel")
def api_cancel_job(job_id: str):
    summary = job_manager.cancel(job_id)
    if summary is None:
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found.")
    return summary


if FRONTEND_DIST.exists() and (FRONTEND_DIST / "index.html").exists():
    assets_dir = FRONTEND_DIST / "assets"
    if assets_dir.exists():
        app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

    @app.get("/{full_path:path}")
    def serve_spa(full_path: str):
        if full_path.startswith("api/"):
            raise HTTPException(status_code=404, detail="API endpoint not found")
        candidate = FRONTEND_DIST / full_path
        if full_path and candidate.exists() and candidate.is_file():
            return FileResponse(str(candidate))
        return FileResponse(str(FRONTEND_DIST / "index.html"))
