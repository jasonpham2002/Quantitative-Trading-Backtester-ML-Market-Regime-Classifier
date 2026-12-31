import type {
  BacktestConfig,
  BacktestResultPayload,
  CompareRunsResponse,
  DatasetInfo,
  FrictionStressRequest,
  FrictionStressResultPayload,
  HealthInfo,
  InstrumentIdentity,
  JobDetail,
  JobSummary,
  LiveQuoteEvent,
  LiveStatusResponse,
  LiveStreamStatusEvent,
  MonteCarloRequest,
  MonteCarloResultPayload,
  PortfolioBuildRequest,
  PortfolioResultPayload,
  ProgressState,
  PaperAction,
  PaperSession,
  PaperSessionDetail,
  PaperSessionRequest,
  PaperUpdateEvent,
  SavedRunSummary,
  StrategySchema,
  SweepRequest,
  SweepResultPayload,
  SweepSchema,
  WalkForwardRequest,
  WalkForwardResultPayload,
} from "../types/backtest";

export class AmbiguousSymbolError extends Error {
  constructor(message: string, public candidates: InstrumentIdentity[]) {
    super(message);
    this.name = "AmbiguousSymbolError";
  }
}

function responseError(body: unknown, fallback: string): Error {
  if (!body || typeof body !== "object") return new Error(fallback);
  const payload = body as Record<string, unknown>;
  const detail = payload.detail ?? payload;
  if (typeof detail === "string") return new Error(detail);
  if (!detail || typeof detail !== "object") return new Error(fallback);
  const data = detail as Record<string, unknown>;
  const message = typeof data.error === "string" ? data.error
    : typeof data.message === "string" ? data.message : fallback;
  const candidates = Array.isArray(data.candidates) ? data.candidates.filter(
    (item): item is InstrumentIdentity => item != null && typeof item === "object"
      && typeof item.canonical_symbol === "string"
      && /^[A-Z0-9._-]{1,20}:[A-Z0-9._!&^-]{1,24}$/.test(item.canonical_symbol)
      && typeof item.provider_symbol === "string" && typeof item.provider_exchange === "string"
      && typeof item.asset_class === "string"
      && (item.display_exchange == null || typeof item.display_exchange === "string")
      && (item.instrument_type == null || typeof item.instrument_type === "string")
      && (item.quote_currency == null || typeof item.quote_currency === "string")
  ) : [];
  return candidates.length ? new AmbiguousSymbolError(message, candidates) : new Error(message);
}

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  if (!res.ok) {
    let error = new Error(`Request failed (${res.status})`);
    try {
      error = responseError(await res.json(), error.message);
    } catch {
      // ignore non-json error bodies
    }
    throw error;
  }
  return res.status === 204 ? undefined as T : res.json() as Promise<T>;
}

export function getPaperSessions(): Promise<PaperSession[]> {
  return fetchJson("/api/paper/sessions");
}

export function getPaperSession(sessionId: string): Promise<PaperSessionDetail> {
  return fetchJson(`/api/paper/sessions/${encodeURIComponent(sessionId)}`);
}

export function createPaperSession(request: PaperSessionRequest): Promise<PaperSessionDetail> {
  return fetchJson("/api/paper/sessions", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(request),
  });
}

export function paperSessionAction(sessionId: string, action: PaperAction): Promise<PaperSessionDetail> {
  return fetchJson(`/api/paper/sessions/${encodeURIComponent(sessionId)}/${action}`, { method: "POST" });
}

export function deletePaperSession(sessionId: string): Promise<void> {
  return fetchJson(`/api/paper/sessions/${encodeURIComponent(sessionId)}`, { method: "DELETE" });
}

export function subscribePaperSse(
  sessionId: string,
  onUpdate: (event: PaperUpdateEvent) => void,
  onState: (connected: boolean) => void
): () => void {
  const es = new EventSource(`/api/paper/sessions/${encodeURIComponent(sessionId)}/events`);
  es.onopen = () => onState(true);
  es.onmessage = (ev: MessageEvent) => {
    let event: PaperUpdateEvent;
    try {
      event = JSON.parse(ev.data) as PaperUpdateEvent;
    } catch {
      return;
    }
    if (event.type === "paper_update" && event.session_id === sessionId && event.session?.session_id === sessionId) {
      onUpdate(event);
    }
  };
  es.onerror = () => onState(false);
  return () => es.close();
}

export async function getHealth(): Promise<HealthInfo> {
  return fetchJson<HealthInfo>("/api/health");
}

export async function searchSymbols(
  query: string,
  limit = 15,
  signal?: AbortSignal
): Promise<InstrumentIdentity[]> {
  const params = new URLSearchParams({ q: query, limit: String(limit) });
  const data = await fetchJson<{ query: string; results: InstrumentIdentity[] }>(
    `/api/symbols/search?${params.toString()}`,
    { signal }
  );
  return data.results;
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
          reject(responseError(JSON.parse(msgEv.data), "Job failed"));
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
            reject(responseError(job, "Connection to stream lost"));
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

export function runWalkForwardStream(
  request: WalkForwardRequest,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<WalkForwardResultPayload> {
  return streamJob<WalkForwardResultPayload>("/api/wfa", "/api/wfa", request, onProgress, signal);
}

export function runMonteCarloStream(
  request: MonteCarloRequest,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<MonteCarloResultPayload> {
  return streamJob<MonteCarloResultPayload>("/api/stress/monte-carlo", "/api/jobs", request, onProgress, signal);
}

export function runFrictionStressStream(
  request: FrictionStressRequest,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<FrictionStressResultPayload> {
  return streamJob<FrictionStressResultPayload>("/api/stress/friction", "/api/jobs", request, onProgress, signal);
}

export function runPortfolioStream(
  request: PortfolioBuildRequest,
  onProgress: (progress: ProgressState) => void,
  signal?: AbortSignal
): Promise<PortfolioResultPayload> {
  return streamJob<PortfolioResultPayload>("/api/portfolio/build", "/api/jobs", request, onProgress, signal);
}

export async function getJobs(limit = 40): Promise<JobSummary[]> {
  const data = await fetchJson<{ jobs: JobSummary[] }>(`/api/jobs?limit=${limit}`);
  return data.jobs;
}

export async function getJobDetail(jobId: string): Promise<JobDetail> {
  return fetchJson<JobDetail>(`/api/jobs/${jobId}`);
}

export async function cancelJob(jobId: string): Promise<JobSummary> {
  return fetchJson<JobSummary>(`/api/jobs/${jobId}/cancel`, { method: "POST" });
}

export function subscribeJobsStream(
  onSnapshot: (jobs: JobSummary[]) => void,
  onJobUpdate: (job: JobSummary) => void
): () => void {
  const es = new EventSource("/api/jobs/events");
  es.addEventListener("jobs_snapshot", (ev: MessageEvent) => {
    try {
      const payload = JSON.parse(ev.data) as { jobs: JobSummary[] };
      onSnapshot(payload.jobs || []);
    } catch {
      // ignore malformed snapshot
    }
  });
  es.addEventListener("job_update", (ev: MessageEvent) => {
    try {
      const payload = JSON.parse(ev.data) as { job: JobSummary };
      if (payload.job) onJobUpdate(payload.job);
    } catch {
      // ignore malformed update
    }
  });
  return () => es.close();
}

export async function getLiveStatus(): Promise<LiveStatusResponse> {
  return fetchJson<LiveStatusResponse>("/api/live/status");
}

export function subscribeLiveQuotesSse(
  symbols: string[],
  handlers: {
    onQuote: (quote: LiveQuoteEvent) => void;
    onStatus?: (ev: LiveStreamStatusEvent) => void;
    onError?: (message: string) => void;
    onOpen?: () => void;
  }
): () => void {
  const clean = Array.from(new Set(symbols.map((s) => s.trim().toUpperCase()).filter(Boolean)));
  if (clean.length === 0) {
    return () => {};
  }
  const params = new URLSearchParams({ symbols: clean.join(",") });
  const es = new EventSource(`/api/live/quotes/events?${params.toString()}`);

  es.onopen = () => {
    handlers.onOpen?.();
  };

  es.addEventListener("quote", (ev: MessageEvent) => {
    try {
      const q = JSON.parse(ev.data) as LiveQuoteEvent;
      if (q && typeof q.price === "number" && Number.isFinite(q.price) && q.price > 0) {
        handlers.onQuote(q);
      }
    } catch {
      // ignore malformed quote frame
    }
  });

  es.addEventListener("stream_status", (ev: MessageEvent) => {
    try {
      handlers.onStatus?.(JSON.parse(ev.data) as LiveStreamStatusEvent);
    } catch {
      // ignore malformed status frame
    }
  });

  es.onerror = () => {
    handlers.onError?.("SSE quote stream interrupted; retrying...");
  };

  return () => es.close();
}
