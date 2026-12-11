from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_DB_PATH = REPO_ROOT / "data" / "runs.db"


class RunHistoryStore:
    """Thread-safe SQLite store for completed backtest runs and multi-run comparison."""

    def __init__(self, db_path: Path | str = DEFAULT_DB_PATH):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY,
                    created_at REAL NOT NULL,
                    label TEXT NOT NULL,
                    ticker TEXT NOT NULL,
                    dataset_id TEXT NOT NULL,
                    strategy TEXT NOT NULL,
                    strategy_label TEXT NOT NULL,
                    effective_start TEXT NOT NULL,
                    effective_end TEXT NOT NULL,
                    simulated_days INTEGER NOT NULL,
                    config_json TEXT NOT NULL,
                    metrics_json TEXT NOT NULL,
                    metadata_json TEXT NOT NULL,
                    ml_summary_json TEXT,
                    equity_series_json TEXT NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    started_at REAL,
                    finished_at REAL,
                    progress_pct INTEGER NOT NULL DEFAULT 0,
                    message TEXT NOT NULL DEFAULT '',
                    error TEXT,
                    config_json TEXT NOT NULL,
                    result_json TEXT
                )
                """
            )
            self._conn.execute(
                """
                UPDATE jobs
                SET status = 'cancelled',
                    error = COALESCE(error, 'Interrupted by server restart'),
                    finished_at = COALESCE(finished_at, ?)
                WHERE status IN ('queued', 'running')
                """,
                (time.time(),),
            )
            self._conn.commit()

    def save_run(
        self,
        run_id: str,
        config: dict[str, Any],
        result_dict: dict[str, Any],
        label: str | None = None,
    ) -> str:
        meta = result_dict.get("metadata") or {}
        metrics = result_dict.get("metrics") or {}
        ml_diag = result_dict.get("ml_diagnostics")

        ml_summary = None
        if ml_diag:
            cls = ml_diag.get("classification") or {}
            cv = ml_diag.get("cross_validation") or {}
            hpo = ml_diag.get("hpo") or {}
            ml_summary = {
                "model_label": ml_diag.get("model_label"),
                "model_type": ml_diag.get("model_type"),
                "accuracy": cls.get("accuracy"),
                "f1_score": cls.get("f1_score"),
                "roc_auc": cls.get("roc_auc"),
                "cv_enabled": bool(cv),
                "cv_mean_sharpe": ((cv.get("summary") or {}).get("sharpe_ratio") or {}).get("mean") if cv else None,
                "hpo_enabled": bool(hpo),
                "hpo_best_score": hpo.get("best_score") if hpo else None,
            }

        compact_eq = [
            {
                "date": pt["date"],
                "equity": pt["equity"],
                "drawdown": pt["drawdown"],
                "benchmark_equity": pt["benchmark_equity"],
                "close": pt.get("close"),
                "signal": pt.get("signal"),
            }
            for pt in (result_dict.get("equity_curve") or [])
        ]

        ticker = str(meta.get("ticker") or config.get("dataset_id", "SPY"))
        strat_label = str(meta.get("strategy_label") or meta.get("strategy") or config.get("strategy", ""))
        auto_label = label.strip() if label and label.strip() else f"{ticker} · {strat_label}"

        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO runs (
                    run_id, created_at, label, ticker, dataset_id, strategy, strategy_label,
                    effective_start, effective_end, simulated_days,
                    config_json, metrics_json, metadata_json, ml_summary_json, equity_series_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    time.time(),
                    auto_label,
                    ticker,
                    str(meta.get("dataset_id") or config.get("dataset_id", ticker)),
                    str(meta.get("strategy") or config.get("strategy", "")),
                    strat_label,
                    str(meta.get("effective_start_date") or ""),
                    str(meta.get("effective_end_date") or ""),
                    int(meta.get("simulated_days") or 0),
                    json.dumps(config, allow_nan=False),
                    json.dumps(metrics, allow_nan=False),
                    json.dumps(meta, allow_nan=False),
                    json.dumps(ml_summary, allow_nan=False) if ml_summary is not None else None,
                    json.dumps(compact_eq, allow_nan=False),
                ),
            )
            self._conn.commit()
        return run_id

    def list_runs(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT run_id, created_at, label, ticker, dataset_id, strategy, strategy_label,
                       effective_start, effective_end, simulated_days,
                       config_json, metrics_json, metadata_json, ml_summary_json
                FROM runs
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()

        return [
            {
                "run_id": r["run_id"],
                "created_at": r["created_at"],
                "label": r["label"],
                "ticker": r["ticker"],
                "dataset_id": r["dataset_id"],
                "strategy": r["strategy"],
                "strategy_label": r["strategy_label"],
                "effective_start": r["effective_start"],
                "effective_end": r["effective_end"],
                "simulated_days": r["simulated_days"],
                "config": json.loads(r["config_json"]),
                "metrics": json.loads(r["metrics_json"]),
                "metadata": json.loads(r["metadata_json"]),
                "ml_summary": json.loads(r["ml_summary_json"]) if r["ml_summary_json"] else None,
            }
            for r in rows
        ]

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            r = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if r is None:
            return None
        return {
            "run_id": r["run_id"],
            "created_at": r["created_at"],
            "label": r["label"],
            "ticker": r["ticker"],
            "dataset_id": r["dataset_id"],
            "strategy": r["strategy"],
            "strategy_label": r["strategy_label"],
            "effective_start": r["effective_start"],
            "effective_end": r["effective_end"],
            "simulated_days": r["simulated_days"],
            "config": json.loads(r["config_json"]),
            "metrics": json.loads(r["metrics_json"]),
            "metadata": json.loads(r["metadata_json"]),
            "ml_summary": json.loads(r["ml_summary_json"]) if r["ml_summary_json"] else None,
            "equity_series": json.loads(r["equity_series_json"]),
        }

    def get_runs_for_comparison(self, run_ids: list[str]) -> dict[str, Any]:
        runs = []
        for rid in run_ids:
            item = self.get_run(rid)
            if item is None:
                raise KeyError(rid)
            eq = item["equity_series"]
            start_cap = float(item["metrics"].get("starting_capital") or (eq[0]["equity"] if eq else 100_000.0))
            item["normalized_series"] = [
                {
                    "date": pt["date"],
                    "equity": pt["equity"],
                    "return_pct": ((pt["equity"] - start_cap) / start_cap) * 100.0 if start_cap > 0 else 0.0,
                    "drawdown_pct": pt["drawdown"] * 100.0,
                }
                for pt in eq
            ]
            runs.append(item)

        # Collect union of parameter keys across selected runs for clean side-by-side diff
        param_keys: list[str] = []
        seen: set[str] = set()
        for r in runs:
            for k in (r["metadata"].get("params") or {}).keys():
                if k not in seen:
                    seen.add(k)
                    param_keys.append(k)

        param_rows = []
        for k in param_keys:
            vals = [(r["metadata"].get("params") or {}).get(k) for r in runs]
            differs = len({json.dumps(v, sort_keys=True) for v in vals}) > 1
            param_rows.append({"key": k, "values": vals, "differs": differs})

        return {"runs": runs, "param_diff": param_rows}

    def update_label(self, run_id: str, label: str) -> bool:
        cleaned = label.strip()
        if not cleaned:
            raise ValueError("Run label cannot be empty.")
        with self._lock:
            cur = self._conn.execute("UPDATE runs SET label = ? WHERE run_id = ?", (cleaned, run_id))
            self._conn.commit()
            return cur.rowcount > 0

    def delete_run(self, run_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM runs WHERE run_id = ?", (run_id,))
            self._conn.commit()
            return cur.rowcount > 0

    def upsert_job(
        self,
        *,
        job_id: str,
        kind: str,
        label: str,
        status: str,
        created_at: float,
        started_at: float | None = None,
        finished_at: float | None = None,
        progress_pct: int = 0,
        message: str = "",
        error: str | None = None,
        config: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO jobs (
                    job_id, kind, label, status, created_at, started_at, finished_at,
                    progress_pct, message, error, config_json, result_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(job_id) DO UPDATE SET
                    status = excluded.status,
                    started_at = COALESCE(excluded.started_at, jobs.started_at),
                    finished_at = COALESCE(excluded.finished_at, jobs.finished_at),
                    progress_pct = excluded.progress_pct,
                    message = excluded.message,
                    error = excluded.error,
                    result_json = COALESCE(excluded.result_json, jobs.result_json)
                """,
                (
                    job_id,
                    kind,
                    label,
                    status,
                    created_at,
                    started_at,
                    finished_at,
                    int(progress_pct),
                    str(message or ""),
                    error,
                    json.dumps(config or {}, allow_nan=False),
                    json.dumps(result, allow_nan=False) if result is not None else None,
                ),
            )
            self._conn.execute(
                """
                DELETE FROM jobs
                WHERE job_id IN (
                    SELECT job_id FROM jobs
                    WHERE status IN ('completed', 'failed', 'cancelled')
                    ORDER BY created_at DESC
                    LIMIT -1 OFFSET 50
                )
                """
            )
            self._conn.commit()

    def list_jobs(self, limit: int = 40) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT job_id, kind, label, status, created_at, started_at, finished_at,
                       progress_pct, message, error
                FROM jobs
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [
            {
                "job_id": r["job_id"],
                "run_id": r["job_id"],
                "kind": r["kind"],
                "label": r["label"],
                "status": r["status"],
                "created_at": r["created_at"],
                "started_at": r["started_at"],
                "finished_at": r["finished_at"],
                "progress_pct": r["progress_pct"],
                "message": r["message"],
                "error": r["error"],
            }
            for r in rows
        ]

    def get_job_record(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            r = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if r is None:
            return None
        return {
            "run_id": r["job_id"],
            "job_id": r["job_id"],
            "kind": r["kind"],
            "label": r["label"],
            "status": r["status"],
            "created_at": r["created_at"],
            "started_at": r["started_at"],
            "finished_at": r["finished_at"],
            "progress_pct": r["progress_pct"],
            "message": r["message"],
            "latest_event": {"stage": r["status"], "percent": r["progress_pct"], "message": r["message"]},
            "config": json.loads(r["config_json"]) if r["config_json"] else {},
            "result": json.loads(r["result_json"]) if r["result_json"] else None,
            "error": r["error"],
        }
