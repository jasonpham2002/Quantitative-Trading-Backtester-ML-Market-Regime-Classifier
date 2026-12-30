import { useEffect, useMemo, useRef, useState } from "react";
import {
  AreaSeries,
  ColorType,
  CrosshairMode,
  LineSeries,
  LineStyle,
  createChart,
  type IChartApi,
  type ISeriesApi,
  type LogicalRange,
  type MouseEventParams,
  type Time,
} from "lightweight-charts";
import type { EquityPoint, ThemeMode } from "../types/backtest";
import { chartTimeKey, formatChartTimestamp, isIntradayInterval, parseTimeMs, toChartTime } from "../utils/chartTime";

interface EquityDrawdownChartsProps {
  equityCurve: EquityPoint[];
  startingCapital: number;
  strategyLabel: string;
  theme: ThemeMode;
  interval?: string;
  benchmarkAvailable?: boolean;
}

type RangeKey = "1M" | "3M" | "1Y" | "ALL";

interface HoverReadout {
  date: string;
  equity: number;
  benchmark: number;
  drawdownPct: number;
}

function getThemeColors(theme: ThemeMode) {
  if (theme === "light") {
    return {
      text: "#526071",
      grid: "rgba(15, 23, 42, 0.06)",
      border: "rgba(15, 23, 42, 0.14)",
      crosshair: "rgba(15, 23, 42, 0.30)",
      equityLine: "#059669",
      equityTop: "rgba(5, 150, 105, 0.24)",
      equityBottom: "rgba(5, 150, 105, 0.02)",
      benchLine: "#64748b",
      ddLine: "#dc2626",
      ddTop: "rgba(220, 38, 38, 0.04)",
      ddBottom: "rgba(220, 38, 38, 0.28)",
      capitalLine: "rgba(15, 23, 42, 0.24)",
    };
  }
  return {
    text: "#8a96a6",
    grid: "rgba(232, 240, 250, 0.06)",
    border: "rgba(232, 240, 250, 0.12)",
    crosshair: "rgba(232, 240, 250, 0.28)",
    equityLine: "#10b981",
    equityTop: "rgba(16, 185, 129, 0.25)",
    equityBottom: "rgba(16, 185, 129, 0.01)",
    benchLine: "#94a3b8",
    ddLine: "#ef4444",
    ddTop: "rgba(239, 68, 68, 0.03)",
    ddBottom: "rgba(239, 68, 68, 0.28)",
    capitalLine: "rgba(232, 240, 250, 0.20)",
  };
}

function formatUsdCompact(v: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 0,
  }).format(v);
}

export function EquityDrawdownCharts({
  equityCurve,
  startingCapital,
  strategyLabel,
  theme,
  interval,
  benchmarkAvailable = true,
}: EquityDrawdownChartsProps) {
  const isIntraday = isIntradayInterval(interval) || equityCurve.some((p) => p.date.includes("T"));
  const eqContainerRef = useRef<HTMLDivElement | null>(null);
  const ddContainerRef = useRef<HTMLDivElement | null>(null);
  const eqChartRef = useRef<IChartApi | null>(null);
  const ddChartRef = useRef<IChartApi | null>(null);
  const eqSeriesRef = useRef<ISeriesApi<"Area"> | null>(null);
  const benchSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const ddSeriesRef = useRef<ISeriesApi<"Area"> | null>(null);
  const syncingRef = useRef(false);

  const [showBenchmark, setShowBenchmark] = useState(benchmarkAvailable);
  const [activeRange, setActiveRange] = useState<RangeKey>("ALL");
  const [hover, setHover] = useState<HoverReadout | null>(null);

  const lookupMap = useMemo(() => {
    const map = new Map<string, EquityPoint>();
    for (const pt of equityCurve) {
      map.set(chartTimeKey(toChartTime(pt, isIntraday)), pt);
    }
    return map;
  }, [equityCurve, isIntraday]);

  const latestPoint = equityCurve.length > 0 ? equityCurve[equityCurve.length - 1] : null;
  const displayReadout: HoverReadout | null = hover
    ? hover
    : latestPoint
    ? {
        date: formatChartTimestamp(latestPoint, isIntraday),
        equity: latestPoint.equity,
        benchmark: latestPoint.benchmark_equity,
        drawdownPct: latestPoint.drawdown * 100,
      }
    : null;

  // Initialize charts once
  useEffect(() => {
    const eqEl = eqContainerRef.current;
    const ddEl = ddContainerRef.current;
    if (!eqEl || !ddEl) return;

    const colors = getThemeColors(theme);

    const eqChart = createChart(eqEl, {
      height: 275,
      width: eqEl.clientWidth || 800,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: colors.text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: {
        vertLines: { color: colors.grid },
        horzLines: { color: colors.grid },
      },
      rightPriceScale: {
        borderColor: colors.border,
        scaleMargins: { top: 0.16, bottom: 0.16 },
      },
      timeScale: {
        borderColor: colors.border,
        visible: false,
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: { color: colors.crosshair, width: 1, style: LineStyle.Dashed },
        horzLine: { color: colors.crosshair, width: 1, style: LineStyle.Dashed, labelVisible: false },
      },
    });

    const ddChart = createChart(ddEl, {
      height: 128,
      width: ddEl.clientWidth || 800,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: colors.text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: {
        vertLines: { color: colors.grid },
        horzLines: { color: colors.grid },
      },
      rightPriceScale: {
        borderColor: colors.border,
        scaleMargins: { top: 0.14, bottom: 0.14 },
      },
      timeScale: {
        borderColor: colors.border,
        timeVisible: false,
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: { color: colors.crosshair, width: 1, style: LineStyle.Dashed },
        horzLine: { color: colors.crosshair, width: 1, style: LineStyle.Dashed, labelVisible: false },
      },
    });

    const eqSeries = eqChart.addSeries(AreaSeries, {
      lineColor: colors.equityLine,
      topColor: colors.equityTop,
      bottomColor: colors.equityBottom,
      lineWidth: 2,
      lastValueVisible: false,
      priceLineVisible: false,
      priceFormat: {
        type: "custom",
        formatter: (price: number) => formatUsdCompact(price),
      },
    });

    const benchSeries = eqChart.addSeries(LineSeries, {
      color: colors.benchLine,
      lineWidth: 1.5 as 1 | 2 | 3 | 4,
      lineStyle: LineStyle.Dashed,
      lastValueVisible: false,
      priceLineVisible: false,
      priceFormat: {
        type: "custom",
        formatter: (price: number) => formatUsdCompact(price),
      },
    });

    const ddSeries = ddChart.addSeries(AreaSeries, {
      lineColor: colors.ddLine,
      topColor: colors.ddTop,
      bottomColor: colors.ddBottom,
      lineWidth: 1.5 as 1 | 2 | 3 | 4,
      invertFilledArea: true,
      lastValueVisible: false,
      priceLineVisible: false,
      priceFormat: {
        type: "custom",
        formatter: (price: number) => `${price.toFixed(1)}%`,
      },
    });

    eqChartRef.current = eqChart;
    ddChartRef.current = ddChart;
    eqSeriesRef.current = eqSeries;
    benchSeriesRef.current = benchSeries;
    ddSeriesRef.current = ddSeries;

    // Sync visible logical range bidirectionally
    const onEqRange = (range: LogicalRange | null) => {
      if (syncingRef.current || !range) return;
      syncingRef.current = true;
      ddChart.timeScale().setVisibleLogicalRange(range);
      syncingRef.current = false;
    };
    const onDdRange = (range: LogicalRange | null) => {
      if (syncingRef.current || !range) return;
      syncingRef.current = true;
      eqChart.timeScale().setVisibleLogicalRange(range);
      syncingRef.current = false;
    };

    eqChart.timeScale().subscribeVisibleLogicalRangeChange(onEqRange);
    ddChart.timeScale().subscribeVisibleLogicalRangeChange(onDdRange);

    const observer = new ResizeObserver(() => {
      if (eqEl.clientWidth > 0) {
        eqChart.applyOptions({ width: eqEl.clientWidth });
      }
      if (ddEl.clientWidth > 0) {
        ddChart.applyOptions({ width: ddEl.clientWidth });
      }
    });
    observer.observe(eqEl);

    return () => {
      observer.disconnect();
      eqChart.timeScale().unsubscribeVisibleLogicalRangeChange(onEqRange);
      ddChart.timeScale().unsubscribeVisibleLogicalRangeChange(onDdRange);
      eqChart.remove();
      ddChart.remove();
      eqChartRef.current = null;
      ddChartRef.current = null;
      eqSeriesRef.current = null;
      benchSeriesRef.current = null;
      ddSeriesRef.current = null;
    };
  }, []);

  // Apply theme updates cleanly
  useEffect(() => {
    const eqChart = eqChartRef.current;
    const ddChart = ddChartRef.current;
    const eqSeries = eqSeriesRef.current;
    const benchSeries = benchSeriesRef.current;
    const ddSeries = ddSeriesRef.current;
    if (!eqChart || !ddChart || !eqSeries || !benchSeries || !ddSeries) return;

    const colors = getThemeColors(theme);
    const sharedOpts = {
      layout: { textColor: colors.text },
      grid: {
        vertLines: { color: colors.grid },
        horzLines: { color: colors.grid },
      },
      rightPriceScale: { borderColor: colors.border },
      timeScale: { borderColor: colors.border },
      crosshair: {
        vertLine: { color: colors.crosshair },
        horzLine: { color: colors.crosshair },
      },
    };
    eqChart.applyOptions(sharedOpts);
    ddChart.applyOptions(sharedOpts);
    eqSeries.applyOptions({
      lineColor: colors.equityLine,
      topColor: colors.equityTop,
      bottomColor: colors.equityBottom,
    });
    benchSeries.applyOptions({ color: colors.benchLine });
    ddSeries.applyOptions({
      lineColor: colors.ddLine,
      topColor: colors.ddTop,
      bottomColor: colors.ddBottom,
    });
  }, [theme]);

  // Update series data and crosshair readout
  useEffect(() => {
    const eqChart = eqChartRef.current;
    const ddChart = ddChartRef.current;
    const eqSeries = eqSeriesRef.current;
    const benchSeries = benchSeriesRef.current;
    const ddSeries = ddSeriesRef.current;
    if (!eqChart || !ddChart || !eqSeries || !benchSeries || !ddSeries) return;

    if (equityCurve.length === 0) {
      eqSeries.setData([]);
      benchSeries.setData([]);
      ddSeries.setData([]);
      return;
    }

    ddChart.applyOptions({ timeScale: { timeVisible: isIntraday, secondsVisible: false } });
    eqChart.applyOptions({ timeScale: { timeVisible: isIntraday, secondsVisible: false, visible: false } });

    eqSeries.setData(
      equityCurve.map((pt) => ({ time: toChartTime(pt, isIntraday), value: pt.equity }))
    );
    benchSeries.setData(
      equityCurve.map((pt) => ({ time: toChartTime(pt, isIntraday), value: pt.benchmark_equity }))
    );
    ddSeries.setData(
      equityCurve.map((pt) => ({ time: toChartTime(pt, isIntraday), value: pt.drawdown * 100 }))
    );

    benchSeries.applyOptions({ visible: showBenchmark });

    eqChart.timeScale().fitContent();
    ddChart.timeScale().fitContent();
    setActiveRange("ALL");
    setHover(null);

    const handleEqCrosshair = (param: MouseEventParams<Time>) => {
      if (!param.time) {
        setHover(null);
        ddChart.clearCrosshairPosition();
        return;
      }
      const pt = lookupMap.get(chartTimeKey(param.time));
      if (pt) {
        setHover({
          date: formatChartTimestamp(pt, isIntraday),
          equity: pt.equity,
          benchmark: pt.benchmark_equity,
          drawdownPct: pt.drawdown * 100,
        });
        ddChart.setCrosshairPosition(pt.drawdown * 100, param.time, ddSeries);
      }
    };

    const handleDdCrosshair = (param: MouseEventParams<Time>) => {
      if (!param.time) {
        setHover(null);
        eqChart.clearCrosshairPosition();
        return;
      }
      const pt = lookupMap.get(chartTimeKey(param.time));
      if (pt) {
        setHover({
          date: formatChartTimestamp(pt, isIntraday),
          equity: pt.equity,
          benchmark: pt.benchmark_equity,
          drawdownPct: pt.drawdown * 100,
        });
        eqChart.setCrosshairPosition(pt.equity, param.time, eqSeries);
      }
    };

    eqChart.subscribeCrosshairMove(handleEqCrosshair);
    ddChart.subscribeCrosshairMove(handleDdCrosshair);

    return () => {
      eqChart.unsubscribeCrosshairMove(handleEqCrosshair);
      ddChart.unsubscribeCrosshairMove(handleDdCrosshair);
    };
  }, [equityCurve, lookupMap, startingCapital, isIntraday]);

  useEffect(() => {
    if (benchSeriesRef.current) {
      benchSeriesRef.current.applyOptions({ visible: showBenchmark });
    }
  }, [showBenchmark]);

  const applyRange = (key: RangeKey) => {
    setActiveRange(key);
    const eqChart = eqChartRef.current;
    const ddChart = ddChartRef.current;
    if (!eqChart || !ddChart || equityCurve.length === 0) return;

    if (key === "ALL") {
      syncingRef.current = true;
      eqChart.timeScale().fitContent();
      ddChart.timeScale().fitContent();
      syncingRef.current = false;
      return;
    }

    const lastPt = equityCurve[equityCurve.length - 1];
    const firstPt = equityCurve[0];
    const endMs = parseTimeMs(lastPt.date, lastPt.timestamp);
    if (!Number.isFinite(endMs)) return;
    const dt = new Date(endMs);
    if (key === "1M") dt.setUTCMonth(dt.getUTCMonth() - 1);
    else if (key === "3M") dt.setUTCMonth(dt.getUTCMonth() - 3);
    else if (key === "1Y") dt.setUTCFullYear(dt.getUTCFullYear() - 1);

    const firstMs = parseTimeMs(firstPt.date, firstPt.timestamp);
    const clampedMs = Number.isFinite(firstMs) ? Math.max(dt.getTime(), firstMs) : dt.getTime();
    const fromDate = toChartTime(
      { date: new Date(clampedMs).toISOString().slice(0, 10), timestamp: Math.floor(clampedMs / 1000) },
      isIntraday
    );
    const toDate = toChartTime(lastPt, isIntraday);

    syncingRef.current = true;
    eqChart.timeScale().setVisibleRange({ from: fromDate, to: toDate });
    ddChart.timeScale().setVisibleRange({ from: fromDate, to: toDate });
    syncingRef.current = false;
  };

  return (
    <section className="panel" aria-label="Equity and drawdown charts">
      <div className="panel__header">
        <div className="panel__title-group">
          <h2 className="panel__title">Strategy equity &amp; drawdown</h2>
          <div className="legend-row">
            <span className="legend-item">
              <span className="legend-swatch" style={{ background: "var(--pos)" }} />
              <span>{strategyLabel}</span>
            </span>
            {showBenchmark && (
              <span className="legend-item">
                <span
                  className="legend-swatch"
                  style={{
                    background: "transparent",
                    borderTop: "2px dashed var(--bench)",
                    height: 0,
                  }}
                />
                <span>Buy &amp; Hold</span>
              </span>
            )}
            <span className="legend-item">
              <span className="legend-swatch" style={{ background: "var(--neg)" }} />
              <span>Drawdown</span>
            </span>
          </div>
        </div>

        <div className="chart-controls">
          {displayReadout && (
            <div className="legend-row mono" style={{ fontSize: 13 }}>
              <span style={{ color: "var(--muted)" }}>{displayReadout.date}</span>
              <span style={{ color: "var(--pos)" }}>
                {formatUsdCompact(displayReadout.equity)}
              </span>
              {showBenchmark && (
                <span style={{ color: "var(--bench)" }}>
                  B&amp;H {formatUsdCompact(displayReadout.benchmark)}
                </span>
              )}
              <span style={{ color: "var(--neg)" }}>
                DD {displayReadout.drawdownPct.toFixed(2)}%
              </span>
            </div>
          )}

          {benchmarkAvailable && <button
            type="button"
            className={`toggle-chip ${showBenchmark ? "toggle-chip--active" : ""}`}
            onClick={() => setShowBenchmark((v) => !v)}
            aria-pressed={showBenchmark}
          >
            <span>Buy &amp; Hold</span>
          </button>}

          <div className="range-group" role="group" aria-label="Chart zoom range">
            {(["1M", "3M", "1Y", "ALL"] as const).map((key) => (
              <button
                key={key}
                type="button"
                className={`range-btn ${activeRange === key ? "range-btn--active" : ""}`}
                onClick={() => applyRange(key)}
              >
                {key}
              </button>
            ))}
          </div>
        </div>
      </div>

      <div className="chart-stack">
        <div className="chart-container" ref={eqContainerRef} />
        <div className="chart-subbar">
          <span>Drawdown severity (%)</span>
          <span className="mono">Initial capital: {formatUsdCompact(startingCapital)}</span>
        </div>
        <div className="chart-container" ref={ddContainerRef} />
      </div>
    </section>
  );
}
