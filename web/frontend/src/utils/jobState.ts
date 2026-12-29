import type { JobSummary } from "../types/backtest";

const TERMINAL_JOB_STATUSES = new Set<JobSummary["status"]>([
  "completed",
  "failed",
  "cancelled",
]);

export function mergeJobSummary(existing: JobSummary, incoming: JobSummary): JobSummary {
  if (TERMINAL_JOB_STATUSES.has(existing.status) && !TERMINAL_JOB_STATUSES.has(incoming.status)) {
    return existing;
  }
  return incoming;
}

export function mergeJobUpdate(
  prev: JobSummary[],
  incoming: JobSummary,
  limit = 40
): JobSummary[] {
  const idx = prev.findIndex((j) => j.job_id === incoming.job_id);
  if (idx === -1) return [incoming, ...prev].slice(0, limit);
  const next = [...prev];
  next[idx] = mergeJobSummary(next[idx], incoming);
  return next;
}

export function mergeJobList(
  prev: JobSummary[],
  incomingList: JobSummary[],
  limit = 40
): JobSummary[] {
  const prevById = new Map(prev.map((j) => [j.job_id, j]));
  const seen = new Set<string>();
  const merged: JobSummary[] = [];
  for (const inc of incomingList) {
    if (seen.has(inc.job_id)) continue;
    seen.add(inc.job_id);
    const existing = prevById.get(inc.job_id);
    merged.push(existing ? mergeJobSummary(existing, inc) : inc);
  }
  for (const existing of prev) {
    if (!seen.has(existing.job_id)) {
      merged.push(existing);
    }
  }
  merged.sort((a, b) => b.created_at - a.created_at);
  return merged.slice(0, limit);
}
