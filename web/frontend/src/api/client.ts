import type {
  BacktestConfig,
  BacktestResultPayload,
  CompareRunsResponse,
  DatasetInfo,
  ProgressState,
  SavedRunSummary,
  StrategySchema,
  SweepRequest,
  SweepResultPayload,
  SweepSchema,
} from "../types/backtest";

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  if (!res.ok) {
    let message = `Request failed (${res.status})`;
    try {
      const body = await res.json();
      if (body && typeof body.detail === "string") {
        message = body.detail;
      }
    } catch {
      // ignore non-json error bodies
    }
    throw new Error(message);
  }
  return res.json() as Promise<T>;
}

export async function getDatasets(): Promise<DatasetInfo[]> {
  const data = await fetchJson<{ datasets: DatasetInfo[] }>("/api/datasets");
  return data.datasets;
}

export async function getStrategies(): Promise<StrategySchema[]> {
  const data = await fetchJson<{ strategies: StrategySchema[] }>("/api/strategies");
  return data.strategies;
}

export async function getSweepSchemas(): Promise<SweepSchema[]> {
  const data = await fetchJson<{ sweeps: SweepSchema[] }>("/api/sweeps/schemas");
  return data.sweeps;
}

async function streamJob<TResult>(
  postUrl: string,
  jobUrlPrefix: string,
  body: unknown,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<TResult> {
  const { run_id } = await fetchJson<{ run_id: string }>(postUrl, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal,
  });

  return new Promise<TResult>((resolve, reject) => {
    let settled = false;
    const es = new EventSource(`${jobUrlPrefix}/${run_id}/events`);

    const cleanup = () => {
      es.close();
      signal?.removeEventListener("abort", onAbort);
    };

    const onAbort = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(new DOMException("Job cancelled", "AbortError"));
    };

    signal?.addEventListener("abort", onAbort);

    es.addEventListener("progress", (ev: MessageEvent) => {
      try {
        onProgress(JSON.parse(ev.data) as ProgressState);
      } catch {
        // ignore malformed progress frame
      }
    });

    es.addEventListener("complete", (ev: MessageEvent) => {
      if (settled) return;
      settled = true;
      cleanup();
      try {
        const payload = JSON.parse(ev.data) as { result: TResult; message?: string };
        onProgress({ stage: "complete", percent: 100, message: payload.message || "Complete" });
        resolve(payload.result);
      } catch (err) {
        reject(err instanceof Error ? err : new Error("Failed to parse job result"));
      }
    });

    es.addEventListener("error", (ev: Event) => {
      if (settled) return;
      const msgEv = ev as MessageEvent;
      if (typeof msgEv.data === "string" && msgEv.data.length > 0) {
        settled = true;
        cleanup();
        try {
          const payload = JSON.parse(msgEv.data) as { error?: string; message?: string };
          reject(new Error(payload.error || payload.message || "Job failed"));
        } catch {
          reject(new Error("Job failed"));
        }
        return;
      }

      es.close();
      fetchJson<{ status: string; result?: TResult; error?: string }>(`${jobUrlPrefix}/${run_id}`)
        .then((job) => {
          if (settled) return;
          settled = true;
          cleanup();
          if (job.status === "completed" && job.result) {
            resolve(job.result);
          } else {
            reject(new Error(job.error || "Connection to stream lost"));
          }
        })
        .catch((err) => {
          if (settled) return;
          settled = true;
          cleanup();
          reject(err instanceof Error ? err : new Error("Stream failed"));
        });
    });
  });
}

export function runBacktestStream(
  config: BacktestConfig,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<BacktestResultPayload> {
  return streamJob<BacktestResultPayload>("/api/runs", "/api/runs", config, onProgress, signal);
}

export function runSweepStream(
  request: SweepRequest,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<SweepResultPayload> {
  return streamJob<SweepResultPayload>("/api/sweeps", "/api/sweeps", request, onProgress, signal);
}

export async function getHistory(limit = 100): Promise<SavedRunSummary[]> {
  const data = await fetchJson<{ runs: SavedRunSummary[] }>(`/api/history?limit=${limit}`);
  return data.runs;
}

export async function compareHistoryRuns(runIds: string[]): Promise<CompareRunsResponse> {
  return fetchJson<CompareRunsResponse>("/api/history/compare", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ run_ids: runIds }),
  });
}

export async function updateHistoryLabel(runId: string, label: string): Promise<void> {
  await fetchJson(`/api/history/${runId}`, {
    method: "PATCH",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ label }),
  });
}

export async function deleteHistoryRun(runId: string): Promise<void> {
  await fetchJson(`/api/history/${runId}`, { method: "DELETE" });
}
