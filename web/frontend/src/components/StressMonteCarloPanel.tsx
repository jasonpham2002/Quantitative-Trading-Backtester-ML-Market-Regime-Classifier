import { Fragment, useMemo, useState } from "react";
import { Loader2, Play, TriangleAlert } from "lucide-react";
import { runFrictionStressStream, runMonteCarloStream } from "../api/client";
import type {
  BacktestResultPayload,
  FrictionStressResultPayload,
  MonteCarloMethod,
  MonteCarloResultPayload,
  ProgressState,
  ThemeMode,
} from "../types/backtest";

interface StressMonteCarloPanelProps {
  result: BacktestResultPayload;
  theme: ThemeMode;
  mcResult: MonteCarloResultPayload | null;
  frictionResult: FrictionStressResultPayload | null;
  onMcResult: (res: MonteCarloResultPayload) => void;
  onFrictionResult: (res: FrictionStressResultPayload) => void;
}

function fmtUsd(v: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 0,
  }).format(v);
}

function lerpColor(t: number, isGood: boolean): string {
  const c = Math.max(0, Math.min(1, t));
  if (isGood) {
    return `rgba(16, 185, 129, ${(0.12 + 0.42 * c).toFixed(2)})`;
  }
  return `rgba(239, 68, 68, ${(0.12 + 0.42 * c).toFixed(2)})`;
}

export function StressMonteCarloPanel({
  result,
  theme,
  mcResult,
  frictionResult,
  onMcResult,
  onFrictionResult,
}: StressMonteCarloPanelProps) {
  const tradeCount = result.trades.length;
  const [mcMethod, setMcMethod] = useState<MonteCarloMethod>(
    tradeCount < 10 ? "bar_block_bootstrap" : "trade_bootstrap"
  );
  const [nSims, setNSims] = useState(2000);
  const [blockSize, setBlockSize] = useState(5);
  const [mcSeed, setMcSeed] = useState(42);
  const [mcRunning, setMcRunning] = useState(false);
  const [mcProgress, setMcProgress] = useState<ProgressState | null>(null);
  const [mcError, setMcError] = useState<string | null>(null);
  const [fanHover, setFanHover] = useState<number | null>(null);

  const [maxBps, setMaxBps] = useState(100);
  const [frRunning, setFrRunning] = useState(false);
  const [frProgress, setFrProgress] = useState<ProgressState | null>(null);
  const [frError, setFrError] = useState<string | null>(null);
  const [frMetric, setFrMetric] = useState<"total_return" | "sharpe_ratio">("total_return");
  const [frHover, setFrHover] = useState<number | null>(null);

  const gridLine = theme === "dark" ? "rgba(232,240,250,0.08)" : "rgba(15,23,42,0.08)";
  const textCol = theme === "dark" ? "#8a96a6" : "#526071";
  const actualCol = theme === "dark" ? "#edf2f7" : "#0f172a";

  const handleRunMc = async () => {
    setMcRunning(true);
    setMcError(null);
    setMcProgress({ stage: "queued", percent: 4, message: "Submitting Monte Carlo..." });
    try {
      const tradeReturns = result.trades.map((t) => t.return_pct);
      const eq = result.equity_curve;
      const barReturns: number[] = [];
      for (let i = 1; i < eq.length; i++) {
        const prev = eq[i - 1].equity;
        barReturns.push(prev > 0 ? (eq[i].equity - prev) / prev : 0);
      }
      const res = await runMonteCarloStream(
        {
          method: mcMethod,
          execution_mode: result.metadata.execution_mode ?? "same_bar_close_legacy",
          n_simulations: nSims,
          block_size: blockSize,
          seed: mcSeed,
          starting_capital: result.metadata.starting_capital,
          trade_returns: tradeReturns,
          daily_returns: barReturns,
          bar_returns: barReturns,
          actual_equity: eq.map((p) => p.equity),
          interval: result.metadata.interval ?? "1D",
          annualization_factor: result.metadata.annualization_factor,
          annualization_basis: result.metadata.annualization_basis,
          label: `${result.metadata.ticker} · Monte Carlo (${nSims.toLocaleString()}x)`,
        },
        (p) => setMcProgress(p)
      );
      onMcResult(res);
    } catch (err) {
      setMcError(err instanceof Error ? err.message : "Monte Carlo failed");
    } finally {
      setMcRunning(false);
    }
  };

  const handleRunFriction = async () => {
    setFrRunning(true);
    setFrError(null);
    setFrProgress({ stage: "queued", percent: 4, message: "Submitting friction sweep..." });
    try {
      const priceSeries = result.equity_curve.map((p) => ({
        date: p.date,
        timestamp: p.timestamp,
        exchange_date: p.exchange_date,
        open: p.open,
        close: p.close,
        signal: p.signal,
      }));
      const res = await runFrictionStressStream(
        {
          price_series: priceSeries,
          starting_capital: result.metadata.starting_capital,
          max_bps: maxBps,
          steps: 21,
          interval: result.metadata.interval ?? "1D",
          execution_mode: result.metadata.execution_mode ?? "same_bar_close_legacy",
          fractional_qty_allowed: result.metadata.fractional_qty_allowed,
          qty_step: result.metadata.qty_step,
          min_order_notional: result.metadata.min_order_notional,
          fallback_half_spread_bps: result.metadata.fallback_half_spread_bps,
          annualization_factor: result.metadata.annualization_factor,
          annualization_basis: result.metadata.annualization_basis ?? null,
          label: `${result.metadata.ticker} · Friction Stress (0–${maxBps} bps)`,
        },
        (p) => setFrProgress(p)
      );
      onFrictionResult(res);
    } catch (err) {
      setFrError(err instanceof Error ? err.message : "Friction stress failed");
    } finally {
      setFrRunning(false);
    }
  };

  // Fan SVG coordinates
  const fanSvg = useMemo(() => {
    if (!mcResult || mcResult.fan_curves.length < 2) return null;
    const pts = mcResult.fan_curves;
    const W = 620;
    const H = 220;
    const padL = 56;
    const padR = 14;
    const padT = 14;
    const padB = 26;
    const vals = pts.flatMap((p) => [p.p5, p.p95, p.actual]);
    const minY = Math.min(...vals);
    const maxY = Math.max(...vals);
    const spanY = Math.max(1, maxY - minY);
    const maxStep = Math.max(1, pts[pts.length - 1].step);
    const xOf = (s: number) => padL + (s / maxStep) * (W - padL - padR);
    const yOf = (v: number) => padT + ((maxY - v) / spanY) * (H - padT - padB);

    const polyBand = (lowKey: "p5" | "p25", highKey: "p95" | "p75") => {
      const top = pts.map((p) => `${xOf(p.step).toFixed(1)},${yOf(p[highKey]).toFixed(1)}`);
      const bot = [...pts].reverse().map((p) => `${xOf(p.step).toFixed(1)},${yOf(p[lowKey]).toFixed(1)}`);
      return [...top, ...bot].join(" ");
    };
    const linePts = (k: "p50" | "actual") =>
      pts.map((p) => `${xOf(p.step).toFixed(1)},${yOf(p[k]).toFixed(1)}`).join(" ");

    const yTicks = [minY, minY + spanY * 0.5, maxY].map((v) => ({ v, y: yOf(v) }));
    return { W, H, padL, padR, padT, padB, xOf, yOf, polyBand, linePts, yTicks, pts };
  }, [mcResult]);

  // Friction Decay SVG coordinates
  const frSvg = useMemo(() => {
    if (!frictionResult || frictionResult.decay_curve.length < 2) return null;
    const pts = frictionResult.decay_curve;
    const W = 620;
    const H = 200;
    const padL = 52;
    const padR = 46;
    const padT = 14;
    const padB = 26;
    const rets = pts.map((p) => p.total_return * 100);
    const srs = pts.map((p) => p.sharpe_ratio);
    const minR = Math.min(0, ...rets);
    const maxR = Math.max(5, ...rets);
    const spanR = Math.max(1, maxR - minR);
    const minS = Math.min(0, ...srs);
    const maxS = Math.max(0.5, ...srs);
    const spanS = Math.max(0.2, maxS - minS);
    const maxX = Math.max(1, pts[pts.length - 1].cost_bps);

    const xOf = (bps: number) => padL + (bps / maxX) * (W - padL - padR);
    const yRet = (r: number) => padT + ((maxR - r) / spanR) * (H - padT - padB);
    const ySr = (s: number) => padT + ((maxS - s) / spanS) * (H - padT - padB);

    const retLine = pts.map((p) => `${xOf(p.cost_bps).toFixed(1)},${yRet(p.total_return * 100).toFixed(1)}`).join(" ");
    const srLine = pts.map((p) => `${xOf(p.cost_bps).toFixed(1)},${ySr(p.sharpe_ratio).toFixed(1)}`).join(" ");
    const zeroRetY = yRet(0);

    return { W, H, padL, padR, padT, padB, xOf, yRet, ySr, retLine, srLine, zeroRetY, minR, maxR, minS, maxS, pts };
  }, [frictionResult]);

  const frMatrixBounds = useMemo(() => {
    if (!frictionResult) return { min: 0, max: 1 };
    const vals = frictionResult.matrix.cells.map((c) => c[frMetric]);
    return { min: Math.min(...vals), max: Math.max(...vals) };
  }, [frictionResult, frMetric]);

  return (
    <div className="ml-panel">
      {/* 1. Monte Carlo Risk Simulator */}
      <div className="panel" style={{ padding: 14 }}>
        <div className="panel__header">
          <div className="panel__title-group">
            <h3 className="panel__title">Monte Carlo tail-risk simulator</h3>
            {mcResult && (
              <span className="badge badge--neutral">
                {mcResult.metadata.n_simulations.toLocaleString()} paths · {mcResult.metadata.runtime_ms.toFixed(0)} ms
              </span>
            )}
          </div>

          <div className="v3-inline-controls">
            <select
              className="select v3-compact-input"
              value={mcMethod}
              onChange={(e) => setMcMethod(e.target.value as MonteCarloMethod)}
              aria-label="Monte Carlo resampling method"
            >
              <option value="trade_bootstrap">Trade bootstrap</option>
              <option value="trade_permutation">Trade permutation</option>
              <option value="bar_block_bootstrap">Bar block bootstrap</option>
            </select>
            <select
              className="select v3-compact-input"
              value={nSims}
              onChange={(e) => setNSims(Number(e.target.value))}
              aria-label="Simulation paths"
            >
              <option value={500}>500 sims</option>
              <option value={2000}>2,000 sims</option>
              <option value={5000}>5,000 sims</option>
              <option value={10000}>10,000 sims</option>
            </select>
            {(mcMethod === "bar_block_bootstrap" || mcMethod === "daily_block_bootstrap") && (
              <input
                className="input v3-compact-num"
                type="number"
                min={2}
                max={30}
                value={blockSize}
                onChange={(e) => setBlockSize(Math.max(2, Math.min(30, Number(e.target.value) || 5)))}
                title="Block size (bars)"
                aria-label="Block size bars"
              />
            )}
            <input
              className="input v3-compact-num"
              type="number"
              value={mcSeed}
              onChange={(e) => setMcSeed(Number(e.target.value) || 42)}
              title="Random seed"
              aria-label="Random seed"
            />
            <button
              type="button"
              className="mini-btn v3-run-mini"
              disabled={mcRunning}
              onClick={() => void handleRunMc()}
            >
              {mcRunning ? <Loader2 size={12} className="spin" /> : <Play size={12} />}
              <span>{mcRunning ? "Running..." : "Simulate"}</span>
            </button>
          </div>
        </div>

        {tradeCount < 10 && mcMethod !== "bar_block_bootstrap" && mcMethod !== "daily_block_bootstrap" && (
          <div className="v3-warn-banner">
            <TriangleAlert size={14} />
            <span>
              Only {tradeCount} simulated trades; Trade {mcMethod === "trade_permutation" ? "permutation" : "bootstrap"} has narrow variance.{" "}
              <button
                type="button"
                className="v3-link-btn"
                onClick={() => setMcMethod("bar_block_bootstrap")}
              >
                Use Bar Block Bootstrap
              </button>
            </span>
          </div>
        )}

        {mcRunning && mcProgress && (
          <div style={{ marginBottom: 10 }}>
            <div className="progress-track">
              <div className="progress-fill" style={{ width: `${mcProgress.percent}%` }} />
            </div>
            <div className="progress-text" style={{ textAlign: "left" }}>{mcProgress.message}</div>
          </div>
        )}
        {mcError && <div className="validation-banner" style={{ marginBottom: 10 }}>{mcError}</div>}

        {mcResult ? (
          <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
            <div className="kpi-strip">
              <div className="kpi-card">
                <div className="kpi-card__label">Median final</div>
                <div className="kpi-card__value kpi-card__value--pos" style={{ fontSize: 16 }}>
                  {fmtUsd(mcResult.summary.median_final_equity)}
                </div>
                <div className="kpi-card__sub mono">P50 terminal</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">5th pct equity</div>
                <div className="kpi-card__value" style={{ fontSize: 16 }}>
                  {fmtUsd(mcResult.summary.p5_final_equity)}
                </div>
                <div className="kpi-card__sub mono">P95 {fmtUsd(mcResult.summary.p95_final_equity)}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">VaR (95%)</div>
                <div className={`kpi-card__value ${mcResult.summary.var_95_return < 0 ? "kpi-card__value--neg" : ""}`} style={{ fontSize: 16 }}>
                  {(mcResult.summary.var_95_return * 100).toFixed(2)}%
                </div>
                <div className="kpi-card__sub mono">5% tail cutoff</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">CVaR (95%)</div>
                <div className={`kpi-card__value ${mcResult.summary.cvar_95_return < 0 ? "kpi-card__value--neg" : ""}`} style={{ fontSize: 16 }}>
                  {(mcResult.summary.cvar_95_return * 100).toFixed(2)}%
                </div>
                <div className="kpi-card__sub mono">Expected shortfall</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Worst 5% DD</div>
                <div className="kpi-card__value kpi-card__value--neg" style={{ fontSize: 16 }}>
                  {(mcResult.summary.p95_max_drawdown * 100).toFixed(2)}%
                </div>
                <div className="kpi-card__sub mono">Med {(mcResult.summary.median_max_drawdown * 100).toFixed(1)}%</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Prob. of loss</div>
                <div className="kpi-card__value" style={{ fontSize: 16 }}>
                  {(mcResult.summary.prob_loss * 100).toFixed(1)}%
                </div>
                <div className="kpi-card__sub mono">DD &le; -20%: {(mcResult.summary.prob_dd_20 * 100).toFixed(1)}%</div>
              </div>
            </div>

            {fanSvg && (
              <div className="v3-two-col-charts">
                <div className="panel" style={{ padding: 12 }}>
                  <div className="panel__header" style={{ marginBottom: 6 }}>
                    <span className="sidebar-section__title">Percentile equity fan (P5–P95)</span>
                    <span className="field__hint mono">
                      {fanHover !== null && fanSvg.pts[fanHover]
                        ? `Step ${fanSvg.pts[fanHover].step} · P50 ${fmtUsd(fanSvg.pts[fanHover].p50)} · P5 ${fmtUsd(fanSvg.pts[fanHover].p5)}`
                        : "Green dashed = Actual"}
                    </span>
                  </div>
                  <svg
                    viewBox={`0 0 ${fanSvg.W} ${fanSvg.H}`}
                    style={{ width: "100%", height: "auto", display: "block" }}
                    onMouseLeave={() => setFanHover(null)}
                    onMouseMove={(e) => {
                      const rect = e.currentTarget.getBoundingClientRect();
                      const relX = ((e.clientX - rect.left) / rect.width) * fanSvg.W;
                      const frac = Math.max(0, Math.min(1, (relX - fanSvg.padL) / (fanSvg.W - fanSvg.padL - fanSvg.padR)));
                      setFanHover(Math.round(frac * (fanSvg.pts.length - 1)));
                    }}
                  >
                    {fanSvg.yTicks.map((tk, i) => (
                      <g key={i}>
                        <line x1={fanSvg.padL} y1={tk.y} x2={fanSvg.W - fanSvg.padR} y2={tk.y} stroke={gridLine} />
                        <text x={fanSvg.padL - 6} y={tk.y + 4} textAnchor="end" fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                          ${Math.round(tk.v / 1000)}k
                        </text>
                      </g>
                    ))}
                    <polygon points={fanSvg.polyBand("p5", "p95")} fill="rgba(59,130,246,0.16)" />
                    <polygon points={fanSvg.polyBand("p25", "p75")} fill="rgba(59,130,246,0.28)" />
                    <polyline fill="none" stroke="var(--action)" strokeWidth={2} points={fanSvg.linePts("p50")} />
                    <polyline fill="none" stroke="var(--pos)" strokeWidth={1.6} strokeDasharray="4 3" points={fanSvg.linePts("actual")} />
                    {fanHover !== null && fanSvg.pts[fanHover] && (
                      <line
                        x1={fanSvg.xOf(fanSvg.pts[fanHover].step)}
                        y1={fanSvg.padT}
                        x2={fanSvg.xOf(fanSvg.pts[fanHover].step)}
                        y2={fanSvg.H - fanSvg.padB}
                        stroke={actualCol}
                        strokeDasharray="3 3"
                        strokeWidth={1}
                      />
                    )}
                    <text x={fanSvg.padL} y={fanSvg.H - 6} fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                      Step 0
                    </text>
                    <text x={fanSvg.W - fanSvg.padR} y={fanSvg.H - 6} textAnchor="end" fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                      Step {fanSvg.pts[fanSvg.pts.length - 1].step}
                    </text>
                  </svg>
                </div>

                <div className="panel" style={{ padding: 12 }}>
                  <div className="panel__header" style={{ marginBottom: 6 }}>
                    <span className="sidebar-section__title">Max drawdown distribution</span>
                    <span className="field__hint mono">
                      Actual {(mcResult.summary.actual_max_drawdown * 100).toFixed(1)}%
                    </span>
                  </div>
                  <svg viewBox="0 0 620 220" style={{ width: "100%", height: "auto", display: "block" }}>
                    {(() => {
                      const bins = mcResult.drawdown_histogram;
                      const maxCnt = Math.max(1, ...bins.map((b) => b.count));
                      const padL = 36;
                      const padR = 12;
                      const padT = 14;
                      const padB = 26;
                      const plotW = 620 - padL - padR;
                      const plotH = 220 - padT - padB;
                      const barW = plotW / Math.max(1, bins.length);
                      return (
                        <g>
                          {[0, 0.5, 1].map((t, i) => (
                            <line key={i} x1={padL} y1={padT + t * plotH} x2={620 - padR} y2={padT + t * plotH} stroke={gridLine} />
                          ))}
                          {bins.map((b, i) => {
                            const h = (b.count / maxCnt) * plotH;
                            const x = padL + i * barW + 2;
                            const y = padT + (plotH - h);
                            const isTail = b.bin_end <= mcResult.summary.p95_max_drawdown * 100;
                            return (
                              <rect
                                key={i}
                                x={x}
                                y={y}
                                width={Math.max(4, barW - 4)}
                                height={Math.max(1, h)}
                                rx={2}
                                fill={isTail ? "var(--neg)" : "var(--action)"}
                                opacity={isTail ? 0.85 : 0.72}
                              >
                                <title>{`${b.bin_start.toFixed(1)}% to ${b.bin_end.toFixed(1)}%: ${b.count} paths (${(b.pct * 100).toFixed(1)}%)`}</title>
                              </rect>
                            );
                          })}
                          <text x={padL} y={220 - 6} fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                            {bins[0]?.bin_start.toFixed(1)}%
                          </text>
                          <text x={620 - padR} y={220 - 6} textAnchor="end" fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                            {bins[bins.length - 1]?.bin_end.toFixed(1)}%
                          </text>
                        </g>
                      );
                    })()}
                  </svg>
                </div>
              </div>
            )}
          </div>
        ) : (
          <p className="field__hint">
            Click <strong>Simulate</strong> to run 500–10,000 bootstrap or block-bootstrap paths in the background queue.
          </p>
        )}
      </div>

      {/* 2. Friction Stress-Testing */}
      <div className="panel" style={{ padding: 14 }}>
        <div className="panel__header">
          <div className="panel__title-group">
            <h3 className="panel__title">Friction stress-testing</h3>
            {frictionResult && (
              <>
                <span className={`badge ${frictionResult.breakeven.zero_return.status === "negative_at_zero" ? "badge--neg" : "badge--pos"}`}>
                  0% Return BE:{" "}
                  {frictionResult.breakeven.zero_return.bps !== null
                    ? `${frictionResult.breakeven.zero_return.bps} bps`
                    : frictionResult.breakeven.zero_return.status === "survives_max"
                    ? `> ${maxBps} bps`
                    : "N/A"}
                </span>
                <span className={`badge ${frictionResult.breakeven.zero_alpha.status === "negative_at_zero" ? "badge--neg" : "badge--neutral"}`}>
                  0 Alpha BE:{" "}
                  {frictionResult.breakeven.zero_alpha.bps !== null
                    ? `${frictionResult.breakeven.zero_alpha.bps} bps`
                    : frictionResult.breakeven.zero_alpha.status === "survives_max"
                    ? `> ${maxBps} bps`
                    : "N/A"}
                </span>
              </>
            )}
          </div>

          <div className="v3-inline-controls">
            <select
              className="select v3-compact-input"
              value={maxBps}
              onChange={(e) => setMaxBps(Number(e.target.value))}
              aria-label="Maximum one-way friction in basis points"
            >
              <option value={50}>0–50 bps</option>
              <option value={100}>0–100 bps</option>
              <option value={200}>0–200 bps</option>
            </select>
            <button
              type="button"
              className="mini-btn v3-run-mini"
              disabled={frRunning}
              onClick={() => void handleRunFriction()}
            >
              {frRunning ? <Loader2 size={12} className="spin" /> : <Play size={12} />}
              <span>{frRunning ? "Testing..." : "Stress test"}</span>
            </button>
          </div>
        </div>

        {frRunning && frProgress && (
          <div style={{ marginBottom: 10 }}>
            <div className="progress-track">
              <div className="progress-fill" style={{ width: `${frProgress.percent}%` }} />
            </div>
            <div className="progress-text" style={{ textAlign: "left" }}>{frProgress.message}</div>
          </div>
        )}
        {frError && <div className="validation-banner" style={{ marginBottom: 10 }}>{frError}</div>}

        {frictionResult && frSvg ? (
          <div className="v3-two-col-charts">
            <div className="panel" style={{ padding: 12 }}>
              <div className="panel__header" style={{ marginBottom: 6 }}>
                <span className="sidebar-section__title">Return &amp; Sharpe decay vs. cost (bps)</span>
                <span className="field__hint mono">
                  {frHover !== null && frSvg.pts[frHover]
                    ? `${frSvg.pts[frHover].cost_bps} bps · ${(frSvg.pts[frHover].total_return * 100).toFixed(2)}% · SR ${frSvg.pts[frHover].sharpe_ratio.toFixed(2)}`
                    : "Green = Return %, Blue = Sharpe"}
                </span>
              </div>
              <svg
                viewBox={`0 0 ${frSvg.W} ${frSvg.H}`}
                style={{ width: "100%", height: "auto", display: "block" }}
                onMouseLeave={() => setFrHover(null)}
                onMouseMove={(e) => {
                  const rect = e.currentTarget.getBoundingClientRect();
                  const relX = ((e.clientX - rect.left) / rect.width) * frSvg.W;
                  const frac = Math.max(0, Math.min(1, (relX - frSvg.padL) / (frSvg.W - frSvg.padL - frSvg.padR)));
                  setFrHover(Math.round(frac * (frSvg.pts.length - 1)));
                }}
              >
                <line x1={frSvg.padL} y1={frSvg.zeroRetY} x2={frSvg.W - frSvg.padR} y2={frSvg.zeroRetY} stroke={gridLine} strokeDasharray="3 3" />
                <text x={frSvg.padL - 6} y={frSvg.yRet(frSvg.maxR) + 4} textAnchor="end" fill="var(--pos)" fontSize={10} fontFamily="JetBrains Mono, monospace">
                  {frSvg.maxR.toFixed(1)}%
                </text>
                <text x={frSvg.padL - 6} y={frSvg.yRet(frSvg.minR)} textAnchor="end" fill="var(--neg)" fontSize={10} fontFamily="JetBrains Mono, monospace">
                  {frSvg.minR.toFixed(1)}%
                </text>
                <text x={frSvg.W - frSvg.padR + 6} y={frSvg.ySr(frSvg.maxS) + 4} fill="var(--action)" fontSize={10} fontFamily="JetBrains Mono, monospace">
                  {frSvg.maxS.toFixed(2)}
                </text>
                <text x={frSvg.W - frSvg.padR + 6} y={frSvg.ySr(frSvg.minS)} fill="var(--action)" fontSize={10} fontFamily="JetBrains Mono, monospace">
                  {frSvg.minS.toFixed(2)}
                </text>
                <polyline fill="none" stroke="var(--pos)" strokeWidth={2.2} points={frSvg.retLine} />
                <polyline fill="none" stroke="var(--action)" strokeWidth={1.8} strokeDasharray="4 2" points={frSvg.srLine} />
                {frictionResult.breakeven.zero_return.bps !== null && (
                  <line
                    x1={frSvg.xOf(frictionResult.breakeven.zero_return.bps)}
                    y1={frSvg.padT}
                    x2={frSvg.xOf(frictionResult.breakeven.zero_return.bps)}
                    y2={frSvg.H - frSvg.padB}
                    stroke="var(--neg)"
                    strokeDasharray="3 2"
                    strokeWidth={1.5}
                  />
                )}
                {frHover !== null && frSvg.pts[frHover] && (
                  <line
                    x1={frSvg.xOf(frSvg.pts[frHover].cost_bps)}
                    y1={frSvg.padT}
                    x2={frSvg.xOf(frSvg.pts[frHover].cost_bps)}
                    y2={frSvg.H - frSvg.padB}
                    stroke={actualCol}
                    strokeDasharray="2 2"
                    strokeWidth={1}
                  />
                )}
                <text x={frSvg.padL} y={frSvg.H - 6} fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                  0 bps
                </text>
                <text x={frSvg.W - frSvg.padR} y={frSvg.H - 6} textAnchor="end" fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                  {frSvg.pts[frSvg.pts.length - 1].cost_bps} bps
                </text>
              </svg>
            </div>

            <div className="panel" style={{ padding: 12 }}>
              <div className="panel__header" style={{ marginBottom: 8 }}>
                <span className="sidebar-section__title">Commission % x Slippage bps</span>
                <div className="range-group">
                  <button
                    type="button"
                    className={`range-btn ${frMetric === "total_return" ? "range-btn--active" : ""}`}
                    onClick={() => setFrMetric("total_return")}
                  >
                    Return
                  </button>
                  <button
                    type="button"
                    className={`range-btn ${frMetric === "sharpe_ratio" ? "range-btn--active" : ""}`}
                    onClick={() => setFrMetric("sharpe_ratio")}
                  >
                    Sharpe
                  </button>
                </div>
              </div>

              <div className="v3-friction-grid">
                <div className="v3-fg-corner mono">Slip \ Comm</div>
                {frictionResult.matrix.commissions_pct.map((c) => (
                  <div key={c} className="v3-fg-head mono">
                    {c}%
                  </div>
                ))}
                {frictionResult.matrix.slippages_bps.map((slip, si) => (
                  <Fragment key={`sl-${slip}`}>
                    <div className="v3-fg-head mono">
                      {slip} bps
                    </div>
                    {frictionResult.matrix.commissions_pct.map((_, ci) => {
                      const cell = frictionResult.matrix.cells.find(
                        (item) => item.slip_idx === si && item.comm_idx === ci
                      );
                      const rawVal = cell ? cell[frMetric] : 0;
                      const norm =
                        frMatrixBounds.max > frMatrixBounds.min
                          ? (rawVal - frMatrixBounds.min) / (frMatrixBounds.max - frMatrixBounds.min)
                          : 0.5;
                      const label =
                        frMetric === "total_return"
                          ? `${(rawVal * 100).toFixed(1)}%`
                          : rawVal.toFixed(2);
                      return (
                        <div
                          key={`${si}-${ci}`}
                          className="v3-fg-cell mono"
                          style={{ background: lerpColor(rawVal < 0 ? 1 - norm : norm, rawVal >= 0) }}
                          title={`Comm ${cell?.commission_pct}% · Slip ${cell?.slippage_bps} bps · Fees ${fmtUsd(cell?.total_fees ?? 0)}`}
                        >
                          {label}
                        </div>
                      );
                    })}
                  </Fragment>
                ))}
              </div>
            </div>
          </div>
        ) : (
          <p className="field__hint">
            Re-simulate the active strategy&apos;s signals across <code>0–{maxBps} bps</code> to pinpoint the exact cost breakeven.
          </p>
        )}
      </div>
    </div>
  );
}
