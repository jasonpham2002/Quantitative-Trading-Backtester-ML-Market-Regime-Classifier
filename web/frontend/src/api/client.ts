import type {
  BacktestConfig,
  BacktestResultPayload,
  DatasetInfo,
  ProgressState,
  StrategySchema,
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

export async function runBacktestStream(
  config: BacktestConfig,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<BacktestResultPayload> {
  const { run_id } = await fetchJson<{ run_id: string }>("/api/runs", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(config),
    signal,
  });

  return new Promise<BacktestResultPayload>((resolve, reject) => {
    let settled = false;
    const es = new EventSource(`/api/runs/${run_id}/events`);

    const cleanup = () => {
      es.close();
      signal?.removeEventListener("abort", onAbort);
    };

    const onAbort = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(new DOMException("Backtest run cancelled", "AbortError"));
    };

    signal?.addEventListener("abort", onAbort);

    es.addEventListener("progress", (ev: MessageEvent) => {
      try {
        const data = JSON.parse(ev.data) as ProgressState;
        onProgress(data);
      } catch {
        // ignore malformed progress frame
      }
    });

    es.addEventListener("complete", (ev: MessageEvent) => {
      if (settled) return;
      settled = true;
      cleanup();
      try {
        const payload = JSON.parse(ev.data) as { result: BacktestResultPayload };
        onProgress({ stage: "complete", percent: 100, message: "Backtest complete" });
        resolve(payload.result);
      } catch (err) {
        reject(err instanceof Error ? err : new Error("Failed to parse backtest result"));
      }
    });

    es.addEventListener("error", (ev: Event) => {
      if (settled) return;
      // Custom server error event carries JSON data
      const msgEv = ev as MessageEvent;
      if (typeof msgEv.data === "string" && msgEv.data.length > 0) {
        settled = true;
        cleanup();
        try {
          const payload = JSON.parse(msgEv.data) as { error?: string; message?: string };
          reject(new Error(payload.error || payload.message || "Backtest failed"));
        } catch {
          reject(new Error("Backtest failed"));
        }
        return;
      }

      // Network drop fallback: poll /api/runs/{run_id} once before failing
      es.close();
      fetchJson<{
        status: string;
        result?: BacktestResultPayload;
        error?: string;
      }>(`/api/runs/${run_id}`)
        .then((job) => {
          if (settled) return;
          settled = true;
          cleanup();
          if (job.status === "completed" && job.result) {
            resolve(job.result);
          } else {
            reject(new Error(job.error || "Connection to backtest stream lost"));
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
