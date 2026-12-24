import { useEffect, useMemo, useRef, useState } from "react";
import {
  ColorType,
  LineSeries,
  createChart,
  type IChartApi,
} from "lightweight-charts";
import { ChevronDown, ChevronRight, Loader2, Play, Plus } from "lucide-react";
import { runBacktestStream, runPortfolioStream } from "../api/client";
import type {
  BacktestConfig,
  CalendarReconciliationMode,
  DatasetInfo,
  PortfolioBuildRequest,
  PortfolioResultPayload,
  ProgressState,
  SavedRunSummary,
  ThemeMode,
} from "../types/backtest";
import { isIntradayInterval, toChartTime } from "../utils/chartTime";

interface PortfolioBuilderViewProps {
  runs: SavedRunSummary[];
  datasets: DatasetInfo[];
  theme: ThemeMode;
  portfolioResult: PortfolioResultPayload | null;
  onPortfolioResult: (res: PortfolioResultPayload) => void;
  onRefreshHistory: () => Promise<void>;
}

const SLEEVE_COLORS = ["#3b82f6", "#f59e0b", "#06b6d4", "#f97316", "#94a3b8", "#ec4899"];

function corrCellBg(val: number): string {
  const v = Math.max(-1, Math.min(1, val));
  if (v >= 0) {
    return `rgba(16, 185, 129, ${(0.10 + 0.45 * v).toFixed(2)})`;
  }
  return `rgba(239, 68, 68, ${(0.10 + 0.45 * Math.abs(v)).toFixed(2)})`;
}

export function PortfolioBuilderView({
  runs,
  datasets,
  theme,
  portfolioResult,
  onPortfolioResult,
  onRefreshHistory,
}: PortfolioBuilderViewProps) {
  const [selectedIds, setSelectedIds] = useState<string[]>(() =>
    runs.slice(0, 2).map((r) => r.run_id)
  );
  const [weighting, setWeighting] = useState<PortfolioBuildRequest["weighting"]>("equal");
  const [rebalance, setRebalance] = useState<PortfolioBuildRequest["rebalance"]>("monthly");
  const [alignment, setAlignment] = useState<PortfolioBuildRequest["alignment"]>("intersection");
  const [calendarReconciliation, setCalendarReconciliation] =
    useState<CalendarReconciliationMode>("daily_resample");
  const [startingCapital, setStartingCapital] = useState(100_000);
  const [customWeights, setCustomWeights] = useState<Record<string, number>>({});

  const [quickOpen, setQuickOpen] = useState(false);
  const [quickTicker, setQuickTicker] = useState("NASDAQ:QQQ");
  const [quickStrategy, setQuickStrategy] = useState<BacktestConfig["strategy"]>("MACrossover");
  const [quickAdding, setQuickAdding] = useState(false);

  const [isRunning, setIsRunning] = useState(false);
  const [progress, setProgress] = useState<ProgressState | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [chartMode, setChartMode] = useState<"return_pct" | "equity">("return_pct");

  const chartHostRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);

  useEffect(() => {
    setSelectedIds((prev) => {
      const validSet = new Set(runs.map((r) => r.run_id));
      const kept = prev.filter((id) => validSet.has(id));
      if (kept.length >= 2) return kept;
      return runs.slice(0, Math.min(2, runs.length)).map((r) => r.run_id);
    });
  }, [runs]);

  const toggleRun = (id: string) => {
    setError(null);
    setSelectedIds((prev) => {
      if (prev.includes(id)) return prev.filter((x) => x !== id);
      if (prev.length >= 6) return prev;
      return [...prev, id];
    });
  };

  const resolvedCustomWeights = useMemo(() => {
    if (selectedIds.length === 0) return [];
    const raw = selectedIds.map((id) => customWeights[id] ?? Math.round(100 / selectedIds.length));
    return raw;
  }, [selectedIds, customWeights]);

  const customSum = resolvedCustomWeights.reduce((acc, v) => acc + v, 0);

  const handleQuickAdd = async () => {
    setQuickAdding(true);
    setError(null);
    try {
      const stratParams: Record<string, number | string | boolean> =
        quickStrategy === "MACrossover"
          ? { short_window: 20, long_window: 50 }
          : quickStrategy === "RSIMeanReversion"
          ? { time_window: 14, oversold: 30, overbought: 70 }
          : quickStrategy === "PureMLStrategy"
          ? { model_type: "xgboost", feature_set: "extended", entry_threshold: 0.45, exit_threshold: 0.35, smooth_window: 3 }
          : { base_strategy: "MACrossover", model_type: "logistic_regression" };

      await runBacktestStream(
        {
          dataset_id: quickTicker,
          strategy: quickStrategy,
          start_date: null,
          end_date: null,
          starting_capital: startingCapital,
          commission_pct: 0,
          slippage_bps: 0,
          params: stratParams,
          save_to_history: true,
        },
        () => {}
      );
      await onRefreshHistory();
      setQuickOpen(false);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to run quick sleeve");
    } finally {
      setQuickAdding(false);
    }
  };

  const handleBuild = async () => {
    if (selectedIds.length < 2) {
      setError("Select between 2 and 6 saved runs to build a portfolio.");
      return;
    }
    setIsRunning(true);
    setError(null);
    setProgress({ stage: "queued", percent: 5, message: "Combining portfolio sleeves..." });
    try {
      const res = await runPortfolioStream(
        {
          run_ids: selectedIds,
          weighting,
          custom_weights: weighting === "custom" ? resolvedCustomWeights : null,
          rebalance,
          alignment,
          calendar_reconciliation: calendarReconciliation,
          starting_capital: startingCapital,
          label: `Portfolio (${selectedIds.length} sleeves · ${weighting})`,
        },
        (p) => setProgress(p)
      );
      onPortfolioResult(res);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Portfolio build failed");
    } finally {
      setIsRunning(false);
    }
  };

  useEffect(() => {
    const host = chartHostRef.current;
    if (!host || !portfolioResult || portfolioResult.series.length === 0) return;
    const isDark = theme === "dark";
    const isIntraday =
      isIntradayInterval(portfolioResult.metadata.effective_interval) ||
      portfolioResult.series.some((pt) => pt.date.includes("T"));

    const chart = createChart(host, {
      width: Math.max(320, host.clientWidth),
      height: 290,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: isDark ? "#8a96a6" : "#526071",
        fontFamily: "JetBrains Mono, monospace",
        fontSize: 11,
      },
      grid: {
        vertLines: { color: isDark ? "rgba(232,240,250,0.06)" : "rgba(15,23,42,0.06)" },
        horzLines: { color: isDark ? "rgba(232,240,250,0.06)" : "rgba(15,23,42,0.06)" },
      },
      rightPriceScale: {
        borderColor: isDark ? "rgba(232,240,250,0.12)" : "rgba(15,23,42,0.12)",
        scaleMargins: { top: 0.14, bottom: 0.12 },
      },
      timeScale: {
        borderColor: isDark ? "rgba(232,240,250,0.12)" : "rgba(15,23,42,0.12)",
        timeVisible: isIntraday,
        secondsVisible: false,
        rightOffset: 3,
      },
      crosshair: {
        horzLine: { labelVisible: false },
      },
    });
    chartRef.current = chart;

    const portLine = chart.addSeries(LineSeries, {
      color: isDark ? "#10b981" : "#059669",
      lineWidth: 3,
      priceFormat: {
        type: "custom",
        formatter: (v: number) =>
          chartMode === "return_pct" ? `${v >= 0 ? "+" : ""}${v.toFixed(1)}%` : `$${Math.round(v).toLocaleString()}`,
      },
    });

    portLine.setData(
      portfolioResult.series.map((pt) => ({
        time: toChartTime(pt, isIntraday),
        value: chartMode === "return_pct" ? pt.portfolio_return_pct : pt.portfolio_equity,
      }))
    );

    const startCap = portfolioResult.metadata.starting_capital;
    portfolioResult.sleeves.forEach((s, idx) => {
      const sLine = chart.addSeries(LineSeries, {
        color: SLEEVE_COLORS[idx % SLEEVE_COLORS.length],
        lineWidth: 1,
        priceLineVisible: false,
        lastValueVisible: false,
      });
      sLine.setData(
        portfolioResult.series.map((pt) => {
          const pct = pt.sleeves[s.run_id] ?? 0;
          return {
            time: toChartTime(pt, isIntraday),
            value: chartMode === "return_pct" ? pct : startCap * (1 + pct / 100),
          };
        })
      );
    });

    chart.timeScale().setVisibleLogicalRange({
      from: -2,
      to: portfolioResult.series.length + 14,
    });

    const obs = new ResizeObserver((entries) => {
      for (const e of entries) {
        chart.applyOptions({ width: Math.max(320, Math.floor(e.contentRect.width)) });
      }
    });
    obs.observe(host);
    return () => {
      obs.disconnect();
      chart.remove();
      chartRef.current = null;
    };
  }, [portfolioResult, chartMode, theme]);

  return (
    <div className="history-layout">
      <aside className="panel" style={{ padding: 14, alignSelf: "start" }}>
        <div className="panel__header" style={{ marginBottom: 8 }}>
          <h2 className="panel__title">Portfolio sleeves ({selectedIds.length}/6)</h2>
          <button
            type="button"
            className="mini-btn"
            onClick={() => setQuickOpen((v) => !v)}
          >
            {quickOpen ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
            <Plus size={12} />
            <span>Quick-run</span>
          </button>
        </div>

        {quickOpen && (
          <div className="panel" style={{ padding: 10, marginBottom: 10, background: "var(--bg-elevated)" }}>
            <div className="field-row">
              <div className="field">
                <label className="field__label" htmlFor="p-q-tkr">Ticker</label>
                <select id="p-q-tkr" className="select" value={quickTicker} onChange={(e) => setQuickTicker(e.target.value)}>
                  {datasets.map((d) => (
                    <option key={d.id} value={d.id}>{d.ticker}</option>
                  ))}
                </select>
              </div>
              <div className="field">
                <label className="field__label" htmlFor="p-q-strat">Strategy</label>
                <select id="p-q-strat" className="select" value={quickStrategy} onChange={(e) => setQuickStrategy(e.target.value as BacktestConfig["strategy"])}>
                  <option value="MACrossover">Dual MA</option>
                  <option value="RSIMeanReversion">RSI</option>
                  <option value="MLHybridStrategy">ML Hybrid</option>
                  <option value="PureMLStrategy">Pure ML (XGBoost)</option>
                </select>
              </div>
            </div>
            <button
              type="button"
              className="mini-btn v3-run-mini"
              style={{ width: "100%", justifyContent: "center", marginTop: 8 }}
              disabled={quickAdding}
              onClick={() => void handleQuickAdd()}
            >
              {quickAdding ? <Loader2 size={12} className="spin" /> : <Play size={12} />}
              <span>{quickAdding ? "Running..." : "Run & save sleeve"}</span>
            </button>
          </div>
        )}

        <div className="history-list" style={{ maxHeight: 270, overflowY: "auto", marginBottom: 12 }}>
          {runs.length === 0 ? (
            <div className="empty-state" style={{ padding: 16 }}>No saved runs yet.</div>
          ) : (
            runs.map((r) => {
              const checked = selectedIds.includes(r.run_id);
              const sIdx = selectedIds.indexOf(r.run_id);
              return (
                <div
                  key={r.run_id}
                  className={`history-item ${checked ? "history-item--selected" : ""}`}
                >
                  <label className="history-item__check">
                    <input
                      type="checkbox"
                      checked={checked}
                      onChange={() => toggleRun(r.run_id)}
                    />
                    {checked && (
                      <span
                        className="legend-swatch"
                        style={{ background: SLEEVE_COLORS[sIdx % SLEEVE_COLORS.length] }}
                      />
                    )}
                    <div className="history-item__meta">
                      <span className="history-item__title">
                        {r.label}{" "}
                        <span className="badge badge--neutral" style={{ marginLeft: 4, fontSize: 10 }}>
                          {r.interval || "1D"}
                        </span>
                      </span>
                      <span className="history-item__sub mono">
                        {(r.metrics.total_return * 100).toFixed(1)}% · SR {r.metrics.sharpe_ratio.toFixed(2)} · {r.effective_start.slice(2)}..{r.effective_end.slice(2)}
                      </span>
                    </div>
                  </label>
                </div>
              );
            })
          )}
        </div>

        <div className="field-row" style={{ marginBottom: 8 }}>
          <div className="field">
            <label className="field__label" htmlFor="port-weight">Weighting</label>
            <select id="port-weight" className="select" value={weighting} onChange={(e) => setWeighting(e.target.value as PortfolioBuildRequest["weighting"])}>
              <option value="equal">Equal weight</option>
              <option value="inverse_vol">Inverse volatility</option>
              <option value="custom">Custom weights</option>
            </select>
          </div>
          <div className="field">
            <label className="field__label" htmlFor="port-rebal">Rebalance</label>
            <select id="port-rebal" className="select" value={rebalance} onChange={(e) => setRebalance(e.target.value as PortfolioBuildRequest["rebalance"])}>
              <option value="monthly">Monthly</option>
              <option value="quarterly">Quarterly</option>
              <option value="daily">Daily</option>
              <option value="none">Buy &amp; Drift</option>
            </select>
          </div>
        </div>

        <div className="field-row" style={{ marginBottom: 10 }}>
          <div className="field">
            <label className="field__label" htmlFor="port-align">Date alignment</label>
            <select id="port-align" className="select" value={alignment} onChange={(e) => setAlignment(e.target.value as "intersection" | "union")}>
              <option value="intersection">Overlap only</option>
              <option value="union">Full union</option>
            </select>
          </div>
          <div className="field">
            <label className="field__label" htmlFor="port-cap">Capital ($)</label>
            <input id="port-cap" className="input" type="number" min={1000} step={5000} value={startingCapital} onChange={(e) => setStartingCapital(Number(e.target.value) || 100000)} />
          </div>
        </div>

        <div className="field" style={{ marginBottom: 10 }}>
          <label className="field__label" htmlFor="port-recon">Calendar reconciliation</label>
          <select
            id="port-recon"
            className="select"
            value={calendarReconciliation}
            onChange={(e) => setCalendarReconciliation(e.target.value as CalendarReconciliationMode)}
          >
            <option value="daily_resample">Daily UTC resample (mixed calendars)</option>
            <option value="exact_timestamp_intersection">Exact timestamp intersection</option>
          </select>
        </div>

        {weighting === "custom" && selectedIds.length >= 2 && (
          <div className="panel" style={{ padding: 10, marginBottom: 10, background: "var(--bg-elevated)" }}>
            <div className="panel__header" style={{ marginBottom: 6 }}>
              <span className="field__label">Relative weights</span>
              <span className="field__hint mono">Sum: {customSum} (auto-norm)</span>
            </div>
            {selectedIds.map((id) => {
              const r = runs.find((x) => x.run_id === id);
              const val = customWeights[id] ?? Math.round(100 / selectedIds.length);
              return (
                <div key={id} className="v3-custom-w-row">
                  <span className="mono" style={{ fontSize: 11.5, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                    {r?.label ?? id}
                  </span>
                  <input
                    className="input"
                    type="number"
                    min={0}
                    max={100}
                    value={val}
                    onChange={(e) =>
                      setCustomWeights((prev) => ({ ...prev, [id]: Math.max(0, Number(e.target.value) || 0) }))
                    }
                    style={{ height: 26, padding: "2px 6px", width: 64 }}
                  />
                </div>
              );
            })}
          </div>
        )}

        <button
          type="button"
          className="btn-primary"
          disabled={isRunning || selectedIds.length < 2}
          onClick={() => void handleBuild()}
        >
          {isRunning ? <Loader2 size={15} className="spin" /> : <Play size={15} />}
          <span>{isRunning ? "Building..." : "Build portfolio"}</span>
        </button>

        {progress && isRunning && (
          <div style={{ marginTop: 8 }}>
            <div className="progress-track">
              <div className="progress-fill" style={{ width: `${progress.percent}%` }} />
            </div>
          </div>
        )}
        {error && <div className="validation-banner">{error}</div>}
      </aside>

      <main className="main-canvas">
        {portfolioResult ? (
          <>
            <section className="kpi-strip" aria-label="Portfolio KPIs">
              <div className="kpi-card">
                <div className="kpi-card__label">Portfolio return</div>
                <div className={`kpi-card__value ${portfolioResult.metrics.total_return >= 0 ? "kpi-card__value--pos" : "kpi-card__value--neg"}`}>
                  {(portfolioResult.metrics.total_return * 100).toFixed(2)}%
                </div>
                <div className="kpi-card__sub mono">
                  ${Math.round(portfolioResult.metrics.final_equity).toLocaleString()}
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Portfolio Sharpe</div>
                <div className="kpi-card__value">{portfolioResult.metrics.sharpe_ratio.toFixed(2)}</div>
                <div className="kpi-card__sub mono">{portfolioResult.metadata.rebalance} rebal</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Max drawdown</div>
                <div className="kpi-card__value kpi-card__value--neg">
                  {(portfolioResult.metrics.max_drawdown * 100).toFixed(2)}%
                </div>
                <div className="kpi-card__sub mono">
                  Saved {(portfolioResult.metrics.dd_reduction * 100).toFixed(1)}% vs avg
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Annualized vol</div>
                <div className="kpi-card__value">{(portfolioResult.metrics.annualized_vol * 100).toFixed(2)}%</div>
                <div className="kpi-card__sub mono">
                  {portfolioResult.metadata.simulated_bars ?? portfolioResult.metadata.simulated_days}{" "}
                  {portfolioResult.metadata.unit_label ?? "days"}
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Diversification</div>
                <div className={`kpi-card__value ${portfolioResult.metrics.diversification_ratio >= 1.05 ? "kpi-card__value--pos" : ""}`}>
                  {portfolioResult.metrics.diversification_ratio.toFixed(2)}x
                </div>
                <div className="kpi-card__sub mono">Vol reduction</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Avg pairwise corr</div>
                <div className="kpi-card__value">{portfolioResult.metrics.avg_pairwise_corr.toFixed(2)}</div>
                <div className="kpi-card__sub mono">{portfolioResult.metadata.n_sleeves} sleeves</div>
              </div>
            </section>

            <section className="panel" style={{ padding: 14 }}>
              <div className="panel__header">
                <div className="panel__title-group">
                  <h3 className="panel__title">Combined portfolio vs. individual sleeves</h3>
                  <span className="badge badge--neutral">
                    {portfolioResult.metadata.start_date} &rarr; {portfolioResult.metadata.end_date}
                  </span>
                  {portfolioResult.metadata.calendar_reconciliation && (
                    <span
                      className="badge badge--neutral mono"
                      title={portfolioResult.metadata.closed_day_policy ?? undefined}
                    >
                      {portfolioResult.metadata.calendar_reconciliation === "daily_resample"
                        ? "UTC daily resample"
                        : "exact intersection"}
                    </span>
                  )}
                  {portfolioResult.metadata.mixed_calendar_detected && (
                    <span
                      className="badge badge--warn mono"
                      title={portfolioResult.metadata.closed_day_policy ?? undefined}
                    >
                      mixed calendars · zero-return closed days
                    </span>
                  )}
                  {portfolioResult.metadata.annualization_factor != null && (
                    <span
                      className="badge badge--neutral mono"
                      title={portfolioResult.metadata.annualization_basis ?? undefined}
                    >
                      A={portfolioResult.metadata.annualization_factor}
                    </span>
                  )}
                </div>
                <div className="range-group">
                  <button type="button" className={`range-btn ${chartMode === "return_pct" ? "range-btn--active" : ""}`} onClick={() => setChartMode("return_pct")}>
                    Return (%)
                  </button>
                  <button type="button" className={`range-btn ${chartMode === "equity" ? "range-btn--active" : ""}`} onClick={() => setChartMode("equity")}>
                    Equity ($)
                  </button>
                </div>
              </div>
              <div ref={chartHostRef} style={{ width: "100%" }} />
            </section>

            <div className="ml-two-col">
              <section className="panel" style={{ padding: 14 }}>
                <h3 className="sidebar-section__title" style={{ marginBottom: 10 }}>
                  Strategy return correlation matrix
                </h3>
                <div
                  className="v3-corr-matrix"
                  style={{
                    gridTemplateColumns: `90px repeat(${portfolioResult.correlation.labels.length}, minmax(44px, 1fr))`,
                  }}
                >
                  <div />
                  {portfolioResult.correlation.labels.map((lbl, i) => (
                    <div key={`ch-${i}`} className="v3-corr-head mono" title={lbl}>
                      S{i + 1}
                    </div>
                  ))}
                  {portfolioResult.correlation.matrix.map((row, rIdx) => (
                    <FragmentRow key={`cr-${rIdx}`} label={`S${rIdx + 1}: ${portfolioResult.correlation.labels[rIdx]}`} row={row} />
                  ))}
                </div>
              </section>

              <section className="panel" style={{ padding: 14 }}>
                <h3 className="sidebar-section__title" style={{ marginBottom: 10 }}>
                  Sleeve weights &amp; risk contribution
                </h3>
                <div className="table-wrap">
                  <table className="trade-table trade-table--compact">
                    <thead>
                      <tr>
                        <th>Sleeve</th>
                        <th className="num">Wt</th>
                        <th className="num">Ret</th>
                        <th className="num">SR</th>
                        <th className="num">Risk %</th>
                      </tr>
                    </thead>
                    <tbody>
                      {portfolioResult.sleeves.map((s, idx) => (
                        <tr key={s.run_id}>
                          <td title={s.label}>
                            <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                              <span className="legend-swatch" style={{ background: SLEEVE_COLORS[idx % SLEEVE_COLORS.length] }} />
                              <strong>S{idx + 1}</strong> {s.ticker}{" "}
                              <span className="badge badge--neutral mono" style={{ fontSize: 10 }}>
                                {s.interval || "1D"}
                              </span>
                            </span>
                          </td>
                          <td className="num">{(s.weight * 100).toFixed(1)}%</td>
                          <td className="num">
                            <span className={`badge ${s.total_return >= 0 ? "badge--pos" : "badge--neg"}`}>
                              {(s.total_return * 100).toFixed(1)}%
                            </span>
                          </td>
                          <td className="num">{s.sharpe_ratio.toFixed(2)}</td>
                          <td className="num">{(s.risk_contribution_pct * 100).toFixed(1)}%</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </section>
            </div>
          </>
        ) : (
          <section className="panel">
            <div className="empty-state">
              Select 2–6 saved backtest runs on the left (or click <strong>Quick-run</strong> to add a new strategy) and click <strong>Build portfolio</strong>.
            </div>
          </section>
        )}
      </main>
    </div>
  );
}

function FragmentRow({ label, row }: { label: string; row: number[] }) {
  return (
    <>
      <div className="v3-corr-rowlbl mono" title={label}>
        {label.slice(0, 12)}
      </div>
      {row.map((val, cIdx) => (
        <div
          key={cIdx}
          className="v3-corr-cell mono"
          style={{ background: corrCellBg(val) }}
          title={`${label} corr: ${val.toFixed(3)}`}
        >
          {val.toFixed(2)}
        </div>
      ))}
    </>
  );
}
