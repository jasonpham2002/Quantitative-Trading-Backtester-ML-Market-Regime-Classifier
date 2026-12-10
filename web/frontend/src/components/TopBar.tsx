import { Activity, Grid3x3, History, LineChart, Moon, PanelLeft, Sun } from "lucide-react";
import type { AppMode, BacktestMetadata, ThemeMode } from "../types/backtest";

interface TopBarProps {
  theme: ThemeMode;
  onToggleTheme: () => void;
  activeMode: AppMode;
  onSelectMode: (mode: AppMode) => void;
  historyCount: number;
  metadata: BacktestMetadata | null;
  sidebarOpen: boolean;
  onToggleSidebar: () => void;
}

export function TopBar({
  theme,
  onToggleTheme,
  activeMode,
  onSelectMode,
  historyCount,
  metadata,
  sidebarOpen,
  onToggleSidebar,
}: TopBarProps) {
  return (
    <header className="topbar">
      <div className="topbar__left">
        {activeMode === "backtest" && (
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
            className={`mode-tab ${activeMode === "history" ? "mode-tab--active" : ""}`}
            onClick={() => onSelectMode("history")}
          >
            <History size={14} />
            <span>History &amp; compare</span>
            <span className="tab-count">{historyCount}</span>
          </button>
        </nav>

        {activeMode === "backtest" && metadata && (
          <div className="topbar__meta" aria-label="Active simulation context">
            <span className="meta-pill">
              <span className="meta-pill__label">Asset</span>
              <span className="mono">{metadata.ticker}</span>
            </span>
            <span className="meta-pill meta-pill--hide-md">
              <span className="meta-pill__label">Window</span>
              <span className="mono">
                {metadata.effective_start_date} → {metadata.effective_end_date} ({metadata.simulated_days}d)
              </span>
            </span>
            <span className="meta-pill meta-pill--hide-md">
              <span className="meta-pill__label">Engine</span>
              <span className="mono">{metadata.runtime_ms.toFixed(0)} ms</span>
            </span>
          </div>
        )}
      </div>

      <div className="topbar__right">
        <button
          type="button"
          className="icon-btn"
          onClick={onToggleTheme}
          aria-label={`Switch to ${theme === "dark" ? "light" : "dark"} mode`}
        >
          {theme === "dark" ? <Sun size={15} /> : <Moon size={15} />}
          <span>{theme === "dark" ? "Light mode" : "Dark mode"}</span>
        </button>
      </div>
    </header>
  );
}
