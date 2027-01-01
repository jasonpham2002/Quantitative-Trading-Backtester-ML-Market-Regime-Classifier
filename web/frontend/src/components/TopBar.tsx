import {
  Activity,
  Briefcase,
  GitBranch,
  Grid3x3,
  History,
  Layers,
  LineChart,
  Loader2,
  Moon,
  PanelLeft,
  Radio,
  Sun,
} from "lucide-react";
import type { AppMode, BacktestMetadata, HealthInfo, LiveConnectionState, ThemeMode } from "../types/backtest";

interface TopBarProps {
  theme: ThemeMode;
  onToggleTheme: () => void;
  activeMode: AppMode;
  onSelectMode: (mode: AppMode) => void;
  historyCount: number;
  activeJobsCount: number;
  totalJobsCount: number;
  onOpenJobs: () => void;
  metadata: BacktestMetadata | null;
  health?: HealthInfo | null;
  liveState?: LiveConnectionState;
  liveTransport?: "ws" | "sse" | "idle";
  sidebarOpen: boolean;
  onToggleSidebar: () => void;
}

export function TopBar({
  theme,
  onToggleTheme,
  activeMode,
  onSelectMode,
  historyCount,
  activeJobsCount,
  totalJobsCount,
  onOpenJobs,
  metadata,
  health,
  liveState = "idle",
  liveTransport = "idle",
  sidebarOpen,
  onToggleSidebar,
}: TopBarProps) {
  return (
    <header className="topbar">
      <div className="topbar__left">
        {(activeMode === "backtest" || activeMode === "paper") && (
          <button
            type="button"
            className="icon-btn mobile-sidebar-toggle"
            onClick={onToggleSidebar}
            aria-expanded={sidebarOpen}
            aria-label="Toggle configuration sidebar"
          >
            <PanelLeft size={16} />
            <span>Config</span>
          </button>
        )}

        <div className="brand-mark" aria-hidden="true">
          <Activity size={16} strokeWidth={2.2} />
        </div>
        <h1 className="topbar__title">Quant Backtester</h1>

        <nav className="mode-nav" aria-label="Workspace modes">
          <button
            type="button"
            className={`mode-tab ${activeMode === "backtest" ? "mode-tab--active" : ""}`}
            onClick={() => onSelectMode("backtest")}
          >
            <LineChart size={14} />
            <span>Backtest</span>
          </button>
          <button
            type="button"
            className={`mode-tab ${activeMode === "sweep" ? "mode-tab--active" : ""}`}
            onClick={() => onSelectMode("sweep")}
          >
            <Grid3x3 size={14} />
            <span>Parameter sweep</span>
          </button>
          <button
            type="button"
            className={`mode-tab ${activeMode === "wfa" ? "mode-tab--active" : ""}`}
            onClick={() => onSelectMode("wfa")}
          >
            <GitBranch size={14} />
            <span>Walk-forward</span>
          </button>
          <button
            type="button"
            className={`mode-tab ${activeMode === "portfolio" ? "mode-tab--active" : ""}`}
            onClick={() => onSelectMode("portfolio")}
          >
            <Briefcase size={14} />
            <span>Portfolio</span>
          </button>
          <button type="button" className={`mode-tab ${activeMode === "paper" ? "mode-tab--active" : ""}`}
            onClick={() => onSelectMode("paper")}>
            <Radio size={14} /><span>Live &amp; Paper</span>
          </button>
          <button
            type="button"
            className={`mode-tab ${activeMode === "history" ? "mode-tab--active" : ""}`}
            onClick={() => onSelectMode("history")}
          >
            <History size={14} />
            <span>History</span>
            <span className="tab-count">{historyCount}</span>
          </button>
        </nav>

        {activeMode === "backtest" && metadata && (
          <div className="topbar__meta" aria-label="Active simulation context">
            <span className="meta-pill">
              <span className="meta-pill__label">Asset</span>
              <span className="mono">{metadata.ticker}</span>
            </span>
            {metadata.interval && (
              <span
                className="meta-pill"
                title={metadata.annualization_basis || `Nominal ${metadata.annualization_factor ?? "unknown"} bars/yr`}
              >
                <span className="meta-pill__label">TF</span>
                <span className="mono">{metadata.interval}</span>
              </span>
            )}
            <span className="meta-pill meta-pill--hide-md" title="Historical fill model">
              <span className="meta-pill__label">Execution</span>
              <span className="mono">{metadata.execution_mode === "next_bar_open" ? "Next bar open" : "Close (legacy)"}</span>
            </span>
            {metadata.data_provenance && (
              <span
                className="meta-pill meta-pill--hide-md"
                title={[
                  `Provider: ${metadata.data_provenance.provider}`,
                  metadata.data_provenance.served_from ? `Served from: ${metadata.data_provenance.served_from}` : null,
                  metadata.data_provenance.snapshot_sha256 ? `Snapshot: ${metadata.data_provenance.snapshot_sha256}` : null,
                  metadata.data_provenance.fetched_at_utc ? `Fetched: ${metadata.data_provenance.fetched_at_utc}` : null,
                  health?.feed_delay_note || null,
                ].filter(Boolean).join("\n")}
              >
                <span className="meta-pill__label">Source</span>
                <span className="mono">
                  {metadata.data_provenance.provider === "tradingview"
                    ? `TV · ${metadata.data_provenance.served_from === "manifest_replay" ? "replay" : metadata.data_provenance.cache_status || "live"}`
                    : metadata.data_provenance.provider}
                </span>
              </span>
            )}
            <span className="meta-pill meta-pill--hide-md">
              <span className="meta-pill__label">Engine</span>
              <span className="mono">{metadata.runtime_ms.toFixed(0)} ms</span>
            </span>
          </div>
        )}
      </div>

      <div className="topbar__right" style={{ display: "flex", alignItems: "center", gap: 6 }}>
        {liveState !== "idle" && (
          <span
            className="meta-pill meta-pill--hide-md"
            title={health?.feed_delay_note || "Live market data stream status"}
          >
            <Radio size={12} style={{ color: liveState === "connected" ? "var(--pos)" : liveState === "disabled" ? "var(--muted)" : "var(--warn)" }} />
            <span className="mono">
              {liveState === "connected"
                ? (liveTransport === "sse" ? "SSE" : "WS")
                : liveState === "disabled"
                  ? "Off"
                  : liveState}
            </span>
          </span>
        )}
        <button
          type="button"
          className="icon-btn"
          onClick={onOpenJobs}
          aria-label="Open background jobs queue"
        >
          {activeJobsCount > 0 ? <Loader2 size={14} className="spin" style={{ color: "var(--action)" }} /> : <Layers size={14} />}
          <span>Jobs</span>
          <span className="tab-count">{activeJobsCount > 0 ? activeJobsCount : totalJobsCount}</span>
        </button>

        <button
          type="button"
          className="icon-btn"
          onClick={onToggleTheme}
          aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} mode`}
        >
          {theme === "dark" ? <Sun size={15} /> : <Moon size={15} />}
          <span className="topbar__theme-text">{theme === "dark" ? "Light mode" : "Dark mode"}</span>
        </button>
      </div>
    </header>
  );
}
