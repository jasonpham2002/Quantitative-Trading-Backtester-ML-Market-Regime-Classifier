import { useEffect, useMemo, useRef, useState } from "react";
import { ArrowUpRight, Check, Pencil, RefreshCw, RotateCcw, Trash2 } from "lucide-react";
import {
  ColorType,
  CrosshairMode,
  LineSeries,
  createChart,
  type IChartApi,
} from "lightweight-charts";
import { compareHistoryRuns, deleteHistoryRun, updateHistoryLabel } from "../api/client";
import type {
  CompareRunsResponse,
  DatasetInfo,
  SavedRunSummary,
  ThemeMode,
} from "../types/backtest";
import { isIntradayInterval, toChartTime } from "../utils/chartTime";

interface HistoryCompareViewProps {
  runs: SavedRunSummary[];
  datasets: DatasetInfo[];
  theme: ThemeMode;
  onRefreshHistory: () => Promise<void>;
  onLoadConfig: (run: SavedRunSummary) => void;
  onReplaySnapshot?: (run: SavedRunSummary) => void;
  onRerunLatest?: (run: SavedRunSummary, explicitDatasetId?: string) => void;
}

// Distinct non-violet palette for up to 4 overlaid strategies
const SERIES_COLORS = ["#3b82f6", "#10b981", "#f59e0b", "#ec4899"];

export function HistoryCompareView({
  runs,
  datasets,
  theme,
  onRefreshHistory,
  onLoadConfig,
  onReplaySnapshot,
  onRerunLatest,
}: HistoryCompareViewProps) {
  const [selectedIds, setSelectedIds] = useState<string[]>([]);
  const [compareData, setCompareData] = useState<CompareRunsResponse | null>(null);
  const [chartUnit, setChartUnit] = useState<"return_pct" | "equity">("return_pct");
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editValue, setEditValue] = useState("");
  const [search, setSearch] = useState("");
  const [unknownPromptRunId, setUnknownPromptRunId] = useState<string | null>(null);
  const [explicitDatasetChoice, setExplicitDatasetChoice] = useState<string>("AMEX:SPY");

  const chartElRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);

  // Auto-select top 2 saved runs when entering view if none selected
  useEffect(() => {
    const validSet = new Set(runs.map((r) => r.run_id));
    setSelectedIds((prev) => {
      const kept = prev.filter((id) => validSet.has(id));
      if (kept.length >= 2) return kept;
      return runs.slice(0, Math.min(2, runs.length)).map((r) => r.run_id);
    });
  }, [runs]);

  useEffect(() => {
    if (selectedIds.length < 2) {
      setCompareData(null);
      return;
    }
    let active = true;
    compareHistoryRuns(selectedIds)
      .then((res) => {
        if (active) setCompareData(res);
      })
      .catch(() => {
        if (active) setCompareData(null);
      });
    return () => {
      active = false;
    };
  }, [selectedIds]);

  useEffect(() => {
    const el = chartElRef.current;
    if (!el || !compareData || compareData.runs.length < 2) return;

    const isLight = theme === "light";
    const text = isLight ? "#526071" : "#8a96a6";
    const grid = isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(232, 240, 250, 0.06)";
    const border = isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(232, 240, 250, 0.12)";

    const anyIntraday = compareData.runs.some(
      (r) =>
        isIntradayInterval(r.interval) ||
        r.normalized_series.some((pt) => pt.date.includes("T"))
    );

    const chart = createChart(el, {
      height: 290,
      width: el.clientWidth || 720,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: border },
      timeScale: { borderColor: border, timeVisible: anyIntraday, secondsVisible: false },
      crosshair: { mode: CrosshairMode.Normal },
    });

    compareData.runs.forEach((run, idx) => {
      const series = chart.addSeries(LineSeries, {
        color: SERIES_COLORS[idx % SERIES_COLORS.length],
        lineWidth: 2,
        lastValueVisible: false,
        priceLineVisible: false,
        priceFormat: {
          type: "custom",
          formatter: (val: number) =>
            chartUnit === "return_pct"
              ? `${val >= 0 ? "+" : ""}${val.toFixed(1)}%`
              : `$${Math.round(val).toLocaleString()}`,
        },
      });
      series.setData(
        run.normalized_series.map((pt) => ({
          time: toChartTime(pt, anyIntraday),
          value: chartUnit === "return_pct" ? pt.return_pct : pt.equity,
        }))
      );
    });

    const maxLen = Math.max(0, ...compareData.runs.map((r) => r.normalized_series.length));
    if (maxLen > 0) {
      chart.timeScale().setVisibleLogicalRange({ from: -2, to: maxLen + 14 });
    } else {
      chart.timeScale().fitContent();
    }
    chartRef.current = chart;

    const obs = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    obs.observe(el);

    return () => {
      obs.disconnect();
      chart.remove();
      chartRef.current = null;
    };
  }, [compareData, chartUnit, theme]);

  const toggleSelect = (runId: string) => {
    setSelectedIds((prev) => {
      if (prev.includes(runId)) return prev.filter((id) => id !== runId);
      if (prev.length >= 4) return [...prev.slice(1), runId];
      return [...prev, runId];
    });
  };

  const handleSaveLabel = async (runId: string) => {
    if (!editValue.trim()) return;
    await updateHistoryLabel(runId, editValue.trim());
    setEditingId(null);
    await onRefreshHistory();
  };

  const handleDelete = async (runId: string) => {
    await deleteHistoryRun(runId);
    setSelectedIds((prev) => prev.filter((id) => id !== runId));
    await onRefreshHistory();
  };

  const filteredRuns = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return runs;
    return runs.filter((r) =>
      `${r.label} ${r.ticker} ${r.strategy_label}`.toLowerCase().includes(q)
    );
  }, [runs, search]);

  const bestIndexFor = (
    values: Array<number | null>,
    higherIsBetter = true
  ): number => {
    let bestIdx = -1;
    let bestVal = higherIsBetter ? -Infinity : Infinity;
    values.forEach((v, idx) => {
      if (v == null || !Number.isFinite(v)) return;
      if ((higherIsBetter && v > bestVal) || (!higherIsBetter && v < bestVal)) {
        bestVal = v;
        bestIdx = idx;
      }
    });
    return bestIdx;
  };

  return (
    <div className="main-canvas">
      <div className="history-layout">
        {/* Left: Saved Runs List */}
        <section className="panel">
          <div className="panel__header">
            <h2 className="panel__title">Saved runs ({runs.length})</h2>
            <span className="field__hint">Select 2–4 to compare</span>
          </div>
          <div className="table-toolbar">
            <input
              type="search"
              className="search-input"
              style={{ width: "100%" }}
              placeholder="Filter saved runs..."
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </div>

          {filteredRuns.length === 0 ? (
            <div className="empty-state">
              No saved runs yet. Click <strong>Run backtest</strong> in the Backtest tab to save a
              run to local SQLite history.
            </div>
          ) : (
            <div className="history-list">
              {filteredRuns.map((run) => {
                const isSelected = selectedIds.includes(run.run_id);
                const colorIdx = selectedIds.indexOf(run.run_id);
                const retPct = run.metrics.total_return * 100;
                return (
                  <div
                    key={run.run_id}
                    className={`history-item ${isSelected ? "history-item--selected" : ""}`}
                  >
                    <div className="history-item__top">
                      <div className="history-item__title-row">
                        <input
                          type="checkbox"
                          checked={isSelected}
                          aria-label={`Select ${run.label} for comparison`}
                          onChange={() => toggleSelect(run.run_id)}
                        />
                        {isSelected && (
                          <span
                            className="legend-swatch"
                            style={{
                              width: 10,
                              height: 10,
                              borderRadius: 2,
                              background: SERIES_COLORS[colorIdx % SERIES_COLORS.length],
                              flexShrink: 0,
                            }}
                          />
                        )}
                        {editingId === run.run_id ? (
                          <input
                            type="text"
                            className="input"
                            style={{ height: 26, fontSize: 12.5 }}
                            value={editValue}
                            onChange={(e) => setEditValue(e.target.value)}
                            onKeyDown={(e) => {
                              if (e.key === "Enter") void handleSaveLabel(run.run_id);
                            }}
                          />
                        ) : (
                          <strong
                            style={{
                              fontSize: 13,
                              whiteSpace: "nowrap",
                              overflow: "hidden",
                              textOverflow: "ellipsis",
                            }}
                          >
                            {run.label}
                          </strong>
                        )}
                      </div>

                      <div className="history-item__actions">
                        {editingId === run.run_id ? (
                          <button
                            type="button"
                            className="mini-btn"
                            aria-label="Save run label"
                            onClick={() => void handleSaveLabel(run.run_id)}
                          >
                            <Check size={12} />
                          </button>
                        ) : (
                          <button
                            type="button"
                            className="mini-btn"
                            aria-label={`Rename ${run.label}`}
                            onClick={() => {
                              setEditingId(run.run_id);
                              setEditValue(run.label);
                            }}
                          >
                            <Pencil size={12} />
                          </button>
                        )}
                        <button
                          type="button"
                          className="mini-btn"
                          title="Load this configuration in Backtest"
                          onClick={() => onLoadConfig(run)}
                        >
                          <ArrowUpRight size={12} />
                          <span>Load</span>
                        </button>
                        <button
                          type="button"
                          className="mini-btn mini-btn--danger"
                          aria-label={`Delete ${run.label}`}
                          onClick={() => void handleDelete(run.run_id)}
                        >
                          <Trash2 size={12} />
                        </button>
                      </div>
                    </div>

                    {(() => {
                      const prov = run.data_provenance ?? run.metadata?.data_provenance ?? null;
                      const provider = run.provider ?? prov?.provider ?? "legacy_unknown";
                      const snapSha = run.snapshot_sha256 ?? prov?.snapshot_sha256 ?? null;
                      const manifestId = run.replay_manifest_id ?? prov?.replay_manifest_id ?? null;
                      const canReplay = provider === "tradingview" && Boolean(snapSha && manifestId);
                      const isUnknown = provider === "legacy_unknown";
                      return (
                        <div style={{ display: "flex", flexDirection: "column", gap: 4, marginTop: 4 }}>
                          <div className="legend-row mono" style={{ fontSize: 11, justifyContent: "space-between", flexWrap: "wrap", gap: 4 }}>
                            <span className={`badge ${isUnknown ? "badge--warn" : "badge--neutral"}`}>
                              {provider}
                              {run.canonical_symbol ? ` · ${run.canonical_symbol}` : ""}
                              {" · "}
                              {run.interval || "1D"}
                            </span>
                            {snapSha && (
                              <span style={{ opacity: 0.72 }} title={`Snapshot SHA-256: ${snapSha}`}>
                                snap {snapSha.slice(0, 8)}
                                {run.dataset_version ? ` v${run.dataset_version}` : ""}
                                {run.split_policy ? ` · ${run.split_policy}` : ""}
                                {run.fundamentals_snapshot_sha256 ? ` · fund ${run.fundamentals_snapshot_sha256.slice(0, 6)}` : ""}
                                {run.calendar_snapshot_sha256 ? ` · cal ${run.calendar_snapshot_sha256.slice(0, 6)}` : ""}
                              </span>
                            )}
                          </div>
                          <div style={{ display: "flex", gap: 6, flexWrap: "wrap" }}>
                            {onReplaySnapshot && (
                              <button
                                type="button"
                                className="mini-btn"
                                disabled={!canReplay}
                                title={
                                  canReplay
                                    ? "Replay exact pinned immutable snapshot (zero refresh)"
                                    : "Original immutable TradingView snapshot unavailable for this run"
                                }
                                onClick={() => onReplaySnapshot(run)}
                              >
                                <RotateCcw size={11} />
                                <span>Replay Original Snapshot</span>
                              </button>
                            )}
                            {onRerunLatest && (
                              <button
                                type="button"
                                className="mini-btn"
                                title={
                                  isUnknown
                                    ? "Select an explicit dataset before re-running this legacy_unknown record"
                                    : "Re-run on latest refreshed data and record new provenance"
                                }
                                onClick={() => {
                                  if (isUnknown) {
                                    setUnknownPromptRunId(run.run_id);
                                    setExplicitDatasetChoice(datasets.find((d) => d.id === "AMEX:SPY")?.id ?? datasets[0]?.id ?? "AMEX:SPY");
                                  } else {
                                    onRerunLatest(run);
                                  }
                                }}
                              >
                                <RefreshCw size={11} />
                                <span>Re-run on Latest Refreshed Data</span>
                              </button>
                            )}
                          </div>
                          {isUnknown && unknownPromptRunId === run.run_id && onRerunLatest && (
                            <div style={{ display: "flex", gap: 6, alignItems: "center", flexWrap: "wrap", paddingTop: 2 }}>
                              <span style={{ fontSize: 11, color: "var(--warn, #f59e0b)" }}>
                                Unknown provenance — pick dataset:
                              </span>
                              <select
                                aria-label="Select explicit dataset for legacy run"
                                className="select"
                                style={{ height: 26, fontSize: 11.5, width: "auto" }}
                                value={explicitDatasetChoice}
                                onChange={(e) => setExplicitDatasetChoice(e.target.value)}
                              >
                                {datasets.map((d) => (
                                  <option key={d.id} value={d.id}>{d.id}</option>
                                ))}
                              </select>
                              <button
                                type="button"
                                className="mini-btn"
                                onClick={() => {
                                  setUnknownPromptRunId(null);
                                  onRerunLatest(run, explicitDatasetChoice);
                                }}
                              >
                                Confirm Re-run
                              </button>
                              <button
                                type="button"
                                className="mini-btn"
                                onClick={() => setUnknownPromptRunId(null)}
                              >
                                Cancel
                              </button>
                            </div>
                          )}
                        </div>
                      );
                    })()}

                    <div className="legend-row mono" style={{ fontSize: 12, justifyContent: "space-between" }}>
                      <span style={{ color: "var(--muted)" }}>
                        {run.effective_start} → {run.effective_end}
                      </span>
                      <span>
                        <strong style={{ color: retPct >= 0 ? "var(--pos)" : "var(--neg)" }}>
                          {retPct >= 0 ? "+" : ""}
                          {retPct.toFixed(2)}%
                        </strong>{" "}
                        · SR {run.metrics.sharpe_ratio.toFixed(2)} · DD{" "}
                        {(run.metrics.max_drawdown * 100).toFixed(1)}%
                      </span>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </section>

        {/* Right: Multi-Run Overlaid Chart & Diff Matrix */}
        <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
          <section className="panel">
            <div className="panel__header">
              <div className="panel__title-group">
                <h2 className="panel__title">Side-by-side equity comparison</h2>
                {compareData && (
                  <div className="legend-row">
                    {compareData.runs.map((r, i) => (
                      <span key={r.run_id} className="legend-item">
                        <span
                          className="legend-swatch"
                          style={{ background: SERIES_COLORS[i % SERIES_COLORS.length] }}
                        />
                        <span>{r.label}</span>
                      </span>
                    ))}
                  </div>
                )}
              </div>

              <div className="range-group" role="group" aria-label="Comparison chart unit">
                <button
                  type="button"
                  className={`range-btn ${chartUnit === "return_pct" ? "range-btn--active" : ""}`}
                  onClick={() => setChartUnit("return_pct")}
                >
                  Return (%)
                </button>
                <button
                  type="button"
                  className={`range-btn ${chartUnit === "equity" ? "range-btn--active" : ""}`}
                  onClick={() => setChartUnit("equity")}
                >
                  Equity ($)
                </button>
              </div>
            </div>

            {!compareData || compareData.runs.length < 2 ? (
              <div className="empty-state">
                Select at least <strong>2 saved runs</strong> from the list on the left to overlay
                their equity curves and compare KPIs + parameters side-by-side.
              </div>
            ) : (
              <div className="chart-container" ref={chartElRef} />
            )}
          </section>

          {compareData && compareData.runs.length >= 2 && (
            <section className="panel">
              <div className="panel__header">
                <h3 className="panel__title">Metrics &amp; parameter diff</h3>
              </div>
              <div className="table-wrap" style={{ maxHeight: 460 }}>
                <table className="trade-table">
                  <thead>
                    <tr>
                      <th>Metric / Parameter</th>
                      {compareData.runs.map((r, idx) => (
                        <th key={r.run_id} className="num">
                          <span
                            className="legend-swatch"
                            style={{
                              background: SERIES_COLORS[idx % SERIES_COLORS.length],
                              marginRight: 6,
                              verticalAlign: "middle",
                            }}
                          />
                          {r.label}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {(
                      [
                        {
                          label: "Total return",
                          vals: compareData.runs.map((r) => r.metrics.total_return),
                          fmt: (v: number | null) =>
                            v == null ? "—" : `${v >= 0 ? "+" : ""}${(v * 100).toFixed(2)}%`,
                          higher: true,
                        },
                        {
                          label: "Sharpe ratio",
                          vals: compareData.runs.map((r) => r.metrics.sharpe_ratio),
                          fmt: (v: number | null) => (v == null ? "—" : v.toFixed(2)),
                          higher: true,
                        },
                        {
                          label: "Max drawdown",
                          vals: compareData.runs.map((r) => r.metrics.max_drawdown),
                          fmt: (v: number | null) => (v == null ? "—" : `${(v * 100).toFixed(2)}%`),
                          higher: true, // less negative is higher
                        },
                        {
                          label: "Win rate",
                          vals: compareData.runs.map((r) => r.metrics.win_rate),
                          fmt: (v: number | null) => (v == null ? "—" : `${(v * 100).toFixed(1)}%`),
                          higher: true,
                        },
                        {
                          label: "Profit factor",
                          vals: compareData.runs.map((r) =>
                            r.metrics.profit_factor_infinite ? 999999 : r.metrics.profit_factor
                          ),
                          fmt: (v: number | null) =>
                            v == null ? "—" : v >= 999999 ? "∞" : v.toFixed(2),
                          higher: true,
                        },
                        {
                          label: "Total trades",
                          vals: compareData.runs.map((r) => r.metrics.total_trades),
                          fmt: (v: number | null) => (v == null ? "—" : String(v)),
                          higher: true,
                        },
                        {
                          label: "Total fees",
                          vals: compareData.runs.map((r) => r.metrics.total_fees),
                          fmt: (v: number | null) => (v == null ? "—" : `$${v.toFixed(2)}`),
                          higher: false,
                        },
                      ] as const
                    ).map((row) => {
                      const bestIdx = bestIndexFor(row.vals, row.higher);
                      return (
                        <tr key={row.label}>
                          <td>
                            <strong>{row.label}</strong>
                          </td>
                          {row.vals.map((v, i) => (
                            <td key={i} className="num">
                              {i === bestIdx ? (
                                <span className="badge badge--pos">{row.fmt(v)}</span>
                              ) : (
                                row.fmt(v)
                              )}
                            </td>
                          ))}
                        </tr>
                      );
                    })}

                    {compareData.param_diff.map((pd) => (
                      <tr key={pd.key}>
                        <td className="mono" style={{ color: "var(--muted)" }}>
                          {pd.key}{" "}
                          {pd.differs && <span className="badge badge--warn">diff</span>}
                        </td>
                        {pd.values.map((v, i) => (
                          <td key={i} className="num">
                            {v == null ? "—" : String(v)}
                          </td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          )}
        </div>
      </div>
    </div>
  );
}
