import { useEffect } from "react";
import { ArrowUpRight, CheckCircle2, Clock, Loader2, Square, X, XCircle } from "lucide-react";
import type { JobKind, JobStatus, JobSummary } from "../types/backtest";

interface JobsDrawerProps {
  isOpen: boolean;
  onClose: () => void;
  jobs: JobSummary[];
  onCancelJob: (jobId: string) => void;
  onOpenJob: (job: JobSummary) => void;
}

const KIND_LABELS: Record<JobKind, string> = {
  backtest: "Backtest",
  sweep: "Sweep",
  wfa: "Walk-Forward",
  monte_carlo: "Monte Carlo",
  friction: "Friction",
  portfolio: "Portfolio",
};

function formatElapsed(created: number, finished: number | null): string {
  const end = finished ?? Date.now() / 1000;
  const sec = Math.max(0, Math.round(end - created));
  if (sec < 60) return `${sec}s`;
  return `${Math.floor(sec / 60)}m ${sec % 60}s`;
}

function StatusIcon({ status }: { status: JobStatus }) {
  if (status === "running" || status === "queued") {
    return <Loader2 size={14} className="spin" style={{ color: "var(--action)" }} />;
  }
  if (status === "completed") {
    return <CheckCircle2 size={14} style={{ color: "var(--pos)" }} />;
  }
  if (status === "cancelled") {
    return <Square size={13} style={{ color: "var(--warn)" }} />;
  }
  return <XCircle size={14} style={{ color: "var(--neg)" }} />;
}

export function JobsDrawer({
  isOpen,
  onClose,
  jobs,
  onCancelJob,
  onOpenJob,
}: JobsDrawerProps) {
  useEffect(() => {
    if (!isOpen) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onClose();
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [isOpen, onClose]);

  if (!isOpen) return null;

  const activeCount = jobs.filter((j) => j.status === "running" || j.status === "queued").length;

  return (
    <div className="jobs-backdrop" onClick={onClose} role="presentation">
      <aside
        className="jobs-drawer"
        aria-label="Background jobs queue"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="jobs-drawer__header">
          <div>
            <h2 className="jobs-drawer__title">Background jobs</h2>
            <p className="field__hint" style={{ marginTop: 2 }}>
              {activeCount > 0 ? `${activeCount} active` : "All workers idle"} · Persisted in SQLite
            </p>
          </div>
          <button
            type="button"
            className="mini-btn"
            onClick={onClose}
            aria-label="Close jobs drawer"
          >
            <X size={14} />
          </button>
        </div>

        <div className="jobs-drawer__list">
          {jobs.length === 0 ? (
            <div className="empty-state" style={{ padding: "28px 12px" }}>
              No background jobs recorded yet.
            </div>
          ) : (
            jobs.map((job) => {
              const isActive = job.status === "running" || job.status === "queued";
              return (
                <div key={job.job_id} className="job-card">
                  <div className="job-card__top">
                    <div className="job-card__title-row">
                      <StatusIcon status={job.status} />
                      <span className="badge badge--neutral">
                        {KIND_LABELS[job.kind] ?? job.kind}
                      </span>
                      <strong className="job-card__label" title={job.label}>
                        {job.label}
                      </strong>
                    </div>
                    <span className="field__hint mono" style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                      <Clock size={11} />
                      {formatElapsed(job.created_at, job.finished_at)}
                    </span>
                  </div>

                  <p className="job-card__msg mono" title={job.error || job.message}>
                    {job.error || job.message || job.status}
                  </p>

                  {isActive && (
                    <div className="progress-track" style={{ marginTop: 6 }}>
                      <div
                        className="progress-fill"
                        style={{ width: `${Math.max(4, Math.min(100, job.progress_pct))}%` }}
                      />
                    </div>
                  )}

                  <div className="job-card__actions">
                    <span className={`badge ${job.status === "completed" ? "badge--pos" : job.status === "failed" ? "badge--neg" : "badge--neutral"}`}>
                      {job.status} · {job.progress_pct}%
                    </span>

                    <div style={{ display: "flex", gap: 6 }}>
                      {isActive && (
                        <button
                          type="button"
                          className="mini-btn mini-btn--danger"
                          onClick={() => onCancelJob(job.job_id)}
                        >
                          <Square size={11} />
                          <span>Cancel</span>
                        </button>
                      )}
                      {job.status === "completed" && (
                        <button
                          type="button"
                          className="mini-btn"
                          onClick={() => {
                            onOpenJob(job);
                            onClose();
                          }}
                        >
                          <ArrowUpRight size={12} />
                          <span>Open</span>
                        </button>
                      )}
                    </div>
                  </div>
                </div>
              );
            })
          )}
        </div>
      </aside>
    </div>
  );
}
