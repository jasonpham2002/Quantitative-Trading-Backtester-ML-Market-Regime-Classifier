import { useMemo, useState } from "react";
import type { RegimeBreakdown, RegimeRow } from "../types/backtest";

interface RegimeBreakdownPanelProps {
  regimes: RegimeBreakdown | null | undefined;
}

const QUAD_COLORS: Record<string, string> = {
  "Bull-Quiet": "#10b981",
  "Bull-Volatile": "#f59e0b",
  "Bear-Quiet": "#64748b",
  "Bear-Volatile": "#ef4444",
};

function fmtPct(v: number, digits = 2, signed = true): string {
  const pct = v * 100;
  const sign = signed && pct > 0 ? "+" : "";
  return `${sign}${pct.toFixed(digits)}%`;
}

function RegimeTable({ title, rows, unitLabel }: { title: string; rows: RegimeRow[]; unitLabel: string }) {
  return (
    <div className="panel" style={{ padding: 14 }}>
      <h4 className="sidebar-section__title" style={{ marginBottom: 10 }}>
        {title}
      </h4>
      <div className="table-wrap">
        <table className="trade-table trade-table--compact">
          <thead>
            <tr>
              <th>Regime</th>
              <th className="num">{unitLabel === "bars" ? "Bars" : unitLabel === "weeks" ? "Weeks" : "Days"}</th>
              <th className="num">Share</th>
              <th className="num">Expo</th>
              <th className="num">Return</th>
              <th className="num">SR</th>
              <th className="num">Max DD</th>
              <th className="num">Alpha</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.regime}>
                <td>
                  <strong>{r.regime}</strong>
                </td>
                <td className="num">{r.bars ?? r.days}</td>
                <td className="num">{(r.pct_of_period * 100).toFixed(1)}%</td>
                <td className="num">{(r.exposure_pct * 100).toFixed(0)}%</td>
                <td className="num">
                  <span className={`badge ${r.cumulative_return >= 0 ? "badge--pos" : "badge--neg"}`}>
                    {fmtPct(r.cumulative_return, 1)}
                  </span>
                </td>
                <td className="num">{r.sharpe_ratio.toFixed(2)}</td>
                <td className="num" style={{ color: "var(--neg)" }}>
                  {(r.max_drawdown * 100).toFixed(1)}%
                </td>
                <td
                  className="num"
                  style={{ color: r.alpha >= 0 ? "var(--pos)" : "var(--neg)" }}
                >
                  {fmtPct(r.alpha, 1)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export function RegimeBreakdownPanel({ regimes }: RegimeBreakdownPanelProps) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const sampledTimeline = useMemo(() => {
    if (!regimes?.timeline?.length) return [];
    const tl = regimes.timeline;
    if (tl.length <= 240) return tl;
    const step = tl.length / 240;
    return Array.from({ length: 240 }, (_, i) => tl[Math.min(tl.length - 1, Math.floor(i * step))]);
  }, [regimes]);

  if (!regimes) {
    return (
      <div className="empty-state">
        Run a backtest (minimum 5 trading days) to view volatility and trend regime performance.
      </div>
    );
  }

  const hoverPoint = hoverIdx !== null ? sampledTimeline[hoverIdx] : null;
  const unitLabel = regimes.unit_label || "days";
  const unitShort = unitLabel === "bars" ? "b" : unitLabel === "weeks" ? "w" : "d";
  const totalCount = regimes.total_bars ?? regimes.total_days;

  return (
    <div className="ml-panel">
      {/* Regime Timeline Ribbon */}
      <div className="panel" style={{ padding: 14 }}>
        <div className="panel__header" style={{ marginBottom: 8 }}>
          <div className="panel__title-group">
            <h3 className="panel__title">Market regime timeline</h3>
            <span className="badge badge--neutral">
              Vol median: {(regimes.vol_threshold_ann * 100).toFixed(1)}% ann.
            </span>
            <span className="badge badge--neutral">
              {regimes.used_er_fallback ? "Trend: Kaufman ER proxy" : `ADX(14) >= ${regimes.adx_threshold}`}
            </span>
            {regimes.annualization_factor && (
              <span
                className="badge badge--neutral"
                title={regimes.annualization_basis || `Nominal ${regimes.annualization_factor} bars/yr`}
              >
                A = {regimes.annualization_factor}
              </span>
            )}
          </div>
          <span className="field__hint mono">
            {hoverPoint
              ? `${hoverPoint.date} · ${hoverPoint.quadrant} · ${hoverPoint.trend_regime}`
              : `${totalCount} ${unitLabel === "bars" ? "bars" : unitLabel === "weeks" ? "weeks" : "trading days"}`}
          </span>
        </div>

        <div
          className="regime-ribbon"
          onMouseLeave={() => setHoverIdx(null)}
          role="img"
          aria-label="Market regime classification timeline"
        >
          {sampledTimeline.map((pt, idx) => (
            <div
              key={`${pt.date}-${idx}`}
              className="regime-ribbon__seg"
              style={{ background: QUAD_COLORS[pt.quadrant] ?? "#64748b" }}
              onMouseEnter={() => setHoverIdx(idx)}
            />
          ))}
        </div>

        <div className="legend-row" style={{ marginTop: 8 }}>
          {Object.entries(QUAD_COLORS).map(([label, color]) => (
            <span key={label} className="legend-item">
              <span className="legend-swatch" style={{ background: color }} />
              {label}
            </span>
          ))}
        </div>
      </div>

      {/* 4-Quadrant Matrix */}
      <div className="panel" style={{ padding: 14 }}>
        <h4 className="sidebar-section__title" style={{ marginBottom: 10 }}>
          Four-quadrant market environment matrix (Trend x Volatility)
        </h4>
        <div className="v3-quad-grid">
          {regimes.quadrants.map((q) => (
            <div key={q.regime} className="v3-quad-card">
              <div className="v3-quad-card__top">
                <span className="v3-quad-card__name">
                  <span
                    className="legend-swatch"
                    style={{ background: QUAD_COLORS[q.regime] ?? "#64748b" }}
                  />
                  {q.regime}
                </span>
                <span className="field__hint mono">
                  {q.bars ?? q.days}{unitShort} ({(q.pct_of_period * 100).toFixed(0)}%)
                </span>
              </div>

              <div className="v3-quad-card__stats">
                <div>
                  <div className="kpi-card__label">Return</div>
                  <div
                    className={`mono ${q.cumulative_return >= 0 ? "kpi-card__value--pos" : "kpi-card__value--neg"}`}
                    style={{ fontSize: 16, fontWeight: 600 }}
                  >
                    {fmtPct(q.cumulative_return, 2)}
                  </div>
                </div>
                <div>
                  <div className="kpi-card__label">Sharpe</div>
                  <div className="mono" style={{ fontSize: 16, fontWeight: 600 }}>
                    {q.sharpe_ratio.toFixed(2)}
                  </div>
                </div>
                <div>
                  <div className="kpi-card__label">Exposure</div>
                  <div className="mono" style={{ fontSize: 14 }}>
                    {(q.exposure_pct * 100).toFixed(0)}%
                  </div>
                </div>
                <div>
                  <div className="kpi-card__label">Alpha vs B&amp;H</div>
                  <div
                    className="mono"
                    style={{
                      fontSize: 14,
                      color: q.alpha >= 0 ? "var(--pos)" : "var(--neg)",
                    }}
                  >
                    {fmtPct(q.alpha, 2)}
                  </div>
                </div>
              </div>
            </div>
          ))}
        </div>
      </div>

      {/* Dual-axis Breakdown Tables */}
      <RegimeTable
        title={`Volatility environment breakdown (20-${unitLabel === "bars" ? "bar" : unitLabel === "weeks" ? "wk" : "d"} realized vol vs. median)`}
        rows={regimes.volatility}
        unitLabel={unitLabel}
      />
      <RegimeTable
        title="Trend structure breakdown (ADX-14 & Close vs. SMA-50)"
        rows={regimes.trend}
        unitLabel={unitLabel}
      />
    </div>
  );
}
