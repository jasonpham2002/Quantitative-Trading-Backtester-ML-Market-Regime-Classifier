from __future__ import annotations

import json
from pathlib import Path
import sys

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
        sys.path.insert(0, _p)

from engine import get_strategy_schemas, list_datasets, run_backtest
from jobs import BacktestJobManager
from schemas import BacktestConfigRequest

app = FastAPI(title="Quant Backtester API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:8000",
        "http://127.0.0.1:8000",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

job_manager = BacktestJobManager()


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
    run_id = job_manager.submit(request.model_dump())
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
