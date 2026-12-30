import { useEffect, useMemo, useRef, useState } from "react";
import {
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  HistogramSeries,
  LineSeries,
  LineStyle,
  createChart,
  createSeriesMarkers,
  type IChartApi,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type LogicalRange,
  type MouseEventParams,
  type SeriesMarker,
  type Time,
} from "lightweight-charts";
import type { EquityPoint, ThemeMode } from "../types/backtest";
import { chartTimeKey, formatChartTimestamp, isIntradayInterval, toChartTime } from "../utils/chartTime";

interface PriceSignalChartProps {
  equityCurve: EquityPoint[];
  theme: ThemeMode;
  interval?: string;
  oversold?: number;
  overbought?: number;
  mlThreshold?: number;
  mlEntryThreshold?: number;
  mlExitThreshold?: number;
  tradeMarkers?: Array<{ timestamp: number; side: "BUY" | "SELL" | "FLATTEN" }>;
}

interface OhlcReadout {
  date: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  mlProb?: number | null;
}

function formatVol(v: number): string {
  if (v >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`;
  if (v >= 1_000) return `${(v / 1_000).toFixed(0)}K`;
  return String(Math.round(v));
}

export function PriceSignalChart({
  equityCurve,
  theme,
  interval,
  oversold = 30,
  overbought = 70,
  mlThreshold = 0.22,
  mlEntryThreshold,
  mlExitThreshold,
  tradeMarkers,
}: PriceSignalChartProps) {
  const isIntraday = isIntradayInterval(interval) || equityCurve.some((p) => p.date.includes("T"));
  const [chartType, setChartType] = useState<"candles" | "line">("candles");
  const [showVolume, setShowVolume] = useState(true);
  const [hover, setHover] = useState<OhlcReadout | null>(null);

  const priceElRef = useRef<HTMLDivElement | null>(null);
  const rsiElRef = useRef<HTMLDivElement | null>(null);
  const mlElRef = useRef<HTMLDivElement | null>(null);

  const priceChartRef = useRef<IChartApi | null>(null);
  const candleSeriesRef = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const closeSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const volumeSeriesRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const shortMaSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const longMaSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const candleMarkersRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const lineMarkersRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);

  const rsiChartRef = useRef<IChartApi | null>(null);
  const rsiSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const mlChartRef = useRef<IChartApi | null>(null);
  const mlSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);

  const hasMa = equityCurve.some((p) => p.short_ma != null && p.long_ma != null);
  const hasRsi = equityCurve.some((p) => p.rsi != null);
  const hasMl = equityCurve.some((p) => p.ml_prob != null);
  const hasVol = equityCurve.some((p) => (p.volume ?? 0) > 0);

  const lookupMap = useMemo(() => {
    const map = new Map<string, EquityPoint>();
    for (const pt of equityCurve) {
      map.set(chartTimeKey(toChartTime(pt, isIntraday)), pt);
    }
    return map;
  }, [equityCurve, isIntraday]);

  const latest = equityCurve.length ? equityCurve[equityCurve.length - 1] : null;
  const readout: OhlcReadout | null = hover
    ? hover
    : latest
    ? {
        date: formatChartTimestamp(latest, isIntraday),
        open: latest.open ?? latest.close,
        high: latest.high ?? latest.close,
        low: latest.low ?? latest.close,
        close: latest.close,
        volume: latest.volume ?? 0,
        mlProb: latest.ml_prob,
      }
    : null;

  useEffect(() => {
    const el = priceElRef.current;
    if (!el) return;

    const isLight = theme === "light";
    const text = isLight ? "#526071" : "#8a96a6";
    const grid = isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(232, 240, 250, 0.06)";
    const border = isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(232, 240, 250, 0.12)";

    const chart = createChart(el, {
      height: 320,
      width: el.clientWidth || 800,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: border, scaleMargins: { top: 0.12, bottom: 0.2 } },
      timeScale: { borderColor: border, rightOffset: 3 },
      crosshair: { mode: CrosshairMode.Normal, horzLine: { labelVisible: false } },
    });

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: isLight ? "#059669" : "#10b981",
      downColor: isLight ? "#dc2626" : "#ef4444",
      borderUpColor: isLight ? "#059669" : "#10b981",
      borderDownColor: isLight ? "#dc2626" : "#ef4444",
      wickUpColor: isLight ? "#059669" : "#10b981",
      wickDownColor: isLight ? "#dc2626" : "#ef4444",
      lastValueVisible: false,
      priceLineVisible: false,
      priceFormat: { type: "custom", formatter: (p: number) => `$${p.toFixed(2)}` },
    });

    const closeSeries = chart.addSeries(LineSeries, {
      color: isLight ? "#111827" : "#e2e8f0",
      lineWidth: 2,
      lastValueVisible: false,
      priceLineVisible: false,
      priceFormat: { type: "custom", formatter: (p: number) => `$${p.toFixed(2)}` },
    });

    const volumeSeries = chart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "volume",
      lastValueVisible: false,
      priceLineVisible: false,
    });
    chart.priceScale("volume").applyOptions({
      scaleMargins: { top: 0.82, bottom: 0 },
    });

    const shortMaSeries = chart.addSeries(LineSeries, {
      color: isLight ? "#2563eb" : "#3b82f6",
      lineWidth: 1.5 as 1 | 2 | 3 | 4,
      lastValueVisible: false,
      priceLineVisible: false,
    });
    const longMaSeries = chart.addSeries(LineSeries, {
      color: isLight ? "#d97706" : "#f59e0b",
      lineWidth: 1.5 as 1 | 2 | 3 | 4,
      lastValueVisible: false,
      priceLineVisible: false,
    });

    candleMarkersRef.current = createSeriesMarkers(candleSeries, []);
    lineMarkersRef.current = createSeriesMarkers(closeSeries, []);

    priceChartRef.current = chart;
    candleSeriesRef.current = candleSeries;
    closeSeriesRef.current = closeSeries;
    volumeSeriesRef.current = volumeSeries;
    shortMaSeriesRef.current = shortMaSeries;
    longMaSeriesRef.current = longMaSeries;

    const obs = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    obs.observe(el);

    return () => {
      obs.disconnect();
      chart.remove();
      priceChartRef.current = null;
      candleSeriesRef.current = null;
      closeSeriesRef.current = null;
      volumeSeriesRef.current = null;
      shortMaSeriesRef.current = null;
      longMaSeriesRef.current = null;
      candleMarkersRef.current = null;
      lineMarkersRef.current = null;
    };
  }, []);

  // Optional RSI subchart
  useEffect(() => {
    const el = rsiElRef.current;
    if (!hasRsi || !el) return;

    const isLight = theme === "light";
    const text = isLight ? "#526071" : "#8a96a6";
    const grid = isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(232, 240, 250, 0.06)";
    const border = isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(232, 240, 250, 0.12)";

    const chart = createChart(el, {
      height: 120,
      width: el.clientWidth || 800,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: border, scaleMargins: { top: 0.14, bottom: 0.14 } },
      timeScale: { borderColor: border },
    });

    const rsiSeries = chart.addSeries(LineSeries, {
      color: isLight ? "#2563eb" : "#3b82f6",
      lineWidth: 1.5 as 1 | 2 | 3 | 4,
      lastValueVisible: false,
      priceLineVisible: false,
    });
    rsiSeries.createPriceLine({
      price: oversold,
      color: isLight ? "#059669" : "#10b981",
      lineWidth: 1,
      lineStyle: LineStyle.Dashed,
      axisLabelVisible: false,
    });
    rsiSeries.createPriceLine({
      price: overbought,
      color: isLight ? "#dc2626" : "#ef4444",
      lineWidth: 1,
      lineStyle: LineStyle.Dashed,
      axisLabelVisible: false,
    });

    rsiChartRef.current = chart;
    rsiSeriesRef.current = rsiSeries;

    const obs = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    obs.observe(el);

    return () => {
      obs.disconnect();
      chart.remove();
      rsiChartRef.current = null;
      rsiSeriesRef.current = null;
    };
  }, [hasRsi, oversold, overbought]);

  // Optional ML Probability subchart
  useEffect(() => {
    const el = mlElRef.current;
    if (!hasMl || !el) return;

    const isLight = theme === "light";
    const text = isLight ? "#526071" : "#8a96a6";
    const grid = isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(232, 240, 250, 0.06)";
    const border = isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(232, 240, 250, 0.12)";

    const chart = createChart(el, {
      height: 120,
      width: el.clientWidth || 800,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: border, scaleMargins: { top: 0.14, bottom: 0.14 } },
      timeScale: { borderColor: border },
    });

    const mlSeries = chart.addSeries(LineSeries, {
      color: isLight ? "#059669" : "#10b981",
      lineWidth: 1.5 as 1 | 2 | 3 | 4,
      lastValueVisible: false,
      priceLineVisible: false,
      priceFormat: { type: "custom", formatter: (p: number) => `${(p * 100).toFixed(0)}%` },
    });
    if (mlEntryThreshold != null && mlExitThreshold != null && Math.abs(mlEntryThreshold - mlExitThreshold) > 1e-6) {
      mlSeries.createPriceLine({
        price: mlEntryThreshold,
        color: isLight ? "#059669" : "#10b981",
        lineWidth: 1,
        lineStyle: LineStyle.Dashed,
        axisLabelVisible: false,
      });
      mlSeries.createPriceLine({
        price: mlExitThreshold,
        color: isLight ? "#dc2626" : "#ef4444",
        lineWidth: 1,
        lineStyle: LineStyle.Dashed,
        axisLabelVisible: false,
      });
    } else {
      mlSeries.createPriceLine({
        price: mlEntryThreshold ?? mlThreshold,
        color: isLight ? "#d97706" : "#f59e0b",
        lineWidth: 1,
        lineStyle: LineStyle.Dashed,
        axisLabelVisible: false,
      });
    }

    mlChartRef.current = chart;
    mlSeriesRef.current = mlSeries;

    const obs = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    obs.observe(el);

    return () => {
      obs.disconnect();
      chart.remove();
      mlChartRef.current = null;
      mlSeriesRef.current = null;
    };
  }, [hasMl, mlThreshold, mlEntryThreshold, mlExitThreshold]);

  // Apply theme updates cleanly
  useEffect(() => {
    const isLight = theme === "light";
    const text = isLight ? "#526071" : "#8a96a6";
    const grid = isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(232, 240, 250, 0.06)";
    const border = isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(232, 240, 250, 0.12)";
    const shared = {
      layout: { textColor: text },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: border },
      timeScale: { borderColor: border },
    };

    if (priceChartRef.current && closeSeriesRef.current && candleSeriesRef.current) {
      priceChartRef.current.applyOptions(shared);
      closeSeriesRef.current.applyOptions({ color: isLight ? "#111827" : "#e2e8f0" });
      candleSeriesRef.current.applyOptions({
        upColor: isLight ? "#059669" : "#10b981",
        downColor: isLight ? "#dc2626" : "#ef4444",
        borderUpColor: isLight ? "#059669" : "#10b981",
        borderDownColor: isLight ? "#dc2626" : "#ef4444",
        wickUpColor: isLight ? "#059669" : "#10b981",
        wickDownColor: isLight ? "#dc2626" : "#ef4444",
      });
    }
    if (rsiChartRef.current) rsiChartRef.current.applyOptions(shared);
    if (mlChartRef.current) mlChartRef.current.applyOptions(shared);
  }, [theme]);

  // Update data, markers, visibility toggles, and range sync
  useEffect(() => {
    const priceChart = priceChartRef.current;
    const candleSeries = candleSeriesRef.current;
    const closeSeries = closeSeriesRef.current;
    const volumeSeries = volumeSeriesRef.current;
    const shortSeries = shortMaSeriesRef.current;
    const longSeries = longMaSeriesRef.current;
    const candleMarkers = candleMarkersRef.current;
    const lineMarkers = lineMarkersRef.current;
    if (
      !priceChart ||
      !candleSeries ||
      !closeSeries ||
      !volumeSeries ||
      !shortSeries ||
      !longSeries ||
      !candleMarkers ||
      !lineMarkers
    ) {
      return;
    }

    priceChart.applyOptions({ timeScale: { timeVisible: isIntraday, secondsVisible: false } });
    if (rsiChartRef.current) {
      rsiChartRef.current.applyOptions({ timeScale: { timeVisible: isIntraday, secondsVisible: false } });
    }
    if (mlChartRef.current) {
      mlChartRef.current.applyOptions({ timeScale: { timeVisible: isIntraday, secondsVisible: false } });
    }

    candleSeries.setData(
      equityCurve.map((pt) => ({
        time: toChartTime(pt, isIntraday),
        open: pt.open ?? pt.close,
        high: pt.high ?? pt.close,
        low: pt.low ?? pt.close,
        close: pt.close,
      }))
    );
    closeSeries.setData(equityCurve.map((pt) => ({ time: toChartTime(pt, isIntraday), value: pt.close })));

    volumeSeries.setData(
      equityCurve.map((pt) => {
        const up = pt.close >= (pt.open ?? pt.close);
        return {
          time: toChartTime(pt, isIntraday),
          value: pt.volume ?? 0,
          color: up ? "rgba(16, 185, 129, 0.28)" : "rgba(239, 68, 68, 0.28)",
        };
      })
    );

    if (hasMa) {
      shortSeries.setData(
        equityCurve
          .filter((pt) => pt.short_ma != null)
          .map((pt) => ({ time: toChartTime(pt, isIntraday), value: Number(pt.short_ma) }))
      );
      longSeries.setData(
        equityCurve
          .filter((pt) => pt.long_ma != null)
          .map((pt) => ({ time: toChartTime(pt, isIntraday), value: Number(pt.long_ma) }))
      );
    } else {
      shortSeries.setData([]);
      longSeries.setData([]);
    }

    const markers: SeriesMarker<Time>[] = [];
    if (tradeMarkers) {
      const byTimestamp = new Map(equityCurve.map((pt) => [pt.timestamp, pt]));
      for (const fill of [...tradeMarkers].sort((a, b) => a.timestamp - b.timestamp)) {
        const point = byTimestamp.get(fill.timestamp);
        if (!point) continue;
        const buy = fill.side === "BUY";
        markers.push({
          time: toChartTime(point, isIntraday),
          position: buy ? "belowBar" : "aboveBar",
          color: buy ? "#10b981" : "#ef4444",
          shape: buy ? "arrowUp" : "arrowDown",
          text: buy ? "BUY" : "SELL",
        });
      }
    }
    for (const pt of equityCurve) {
      if (tradeMarkers) break;
      if (pt.position === 1) {
        markers.push({
          time: toChartTime(pt, isIntraday),
          position: "belowBar",
          color: "#10b981",
          shape: "arrowUp",
          text: "BUY",
        });
      } else if (pt.position === -1) {
        markers.push({
          time: toChartTime(pt, isIntraday),
          position: "aboveBar",
          color: "#ef4444",
          shape: "arrowDown",
          text: "SELL",
        });
      }
    }
    candleMarkers.setMarkers(markers);
    lineMarkers.setMarkers(markers);

    const fitWithPad = (chart: IChartApi, count: number) => {
      if (count > 0) {
        chart.timeScale().setVisibleLogicalRange({ from: -2, to: count + 14 });
      }
    };

    candleSeries.applyOptions({ visible: chartType === "candles" });
    closeSeries.applyOptions({ visible: chartType === "line" });
    volumeSeries.applyOptions({ visible: showVolume && hasVol });
    fitWithPad(priceChart, equityCurve.length);

    if (hasRsi && rsiSeriesRef.current && rsiChartRef.current) {
      const rsiPts = equityCurve
        .filter((pt) => pt.rsi != null)
        .map((pt) => ({ time: toChartTime(pt, isIntraday), value: Number(pt.rsi) }));
      rsiSeriesRef.current.setData(rsiPts);
      fitWithPad(rsiChartRef.current, rsiPts.length);
    }

    if (hasMl && mlSeriesRef.current && mlChartRef.current) {
      const mlPts = equityCurve
        .filter((pt) => pt.ml_prob != null)
        .map((pt) => ({ time: toChartTime(pt, isIntraday), value: Number(pt.ml_prob) }));
      mlSeriesRef.current.setData(mlPts);
      fitWithPad(mlChartRef.current, mlPts.length);
    }

    const onCrosshair = (param: MouseEventParams<Time>) => {
      if (!param.time) {
        setHover(null);
        return;
      }
      const pt = lookupMap.get(chartTimeKey(param.time));
      if (pt) {
        setHover({
          date: formatChartTimestamp(pt, isIntraday),
          open: pt.open ?? pt.close,
          high: pt.high ?? pt.close,
          low: pt.low ?? pt.close,
          close: pt.close,
          volume: pt.volume ?? 0,
          mlProb: pt.ml_prob,
        });
      }
    };

    const syncSubcharts = (range: LogicalRange | null) => {
      if (!range) return;
      if (rsiChartRef.current) rsiChartRef.current.timeScale().setVisibleLogicalRange(range);
      if (mlChartRef.current) mlChartRef.current.timeScale().setVisibleLogicalRange(range);
    };

    priceChart.subscribeCrosshairMove(onCrosshair);
    priceChart.timeScale().subscribeVisibleLogicalRangeChange(syncSubcharts);

    return () => {
      priceChart.unsubscribeCrosshairMove(onCrosshair);
      priceChart.timeScale().unsubscribeVisibleLogicalRangeChange(syncSubcharts);
    };
  }, [equityCurve, hasMa, hasRsi, hasMl, hasVol, chartType, showVolume, lookupMap, isIntraday, tradeMarkers]);

  return (
    <div>
      <div className="table-toolbar">
        <div className="legend-row">
          {readout && (
            <div className="legend-row mono" style={{ fontSize: 12.5 }}>
              <span style={{ color: "var(--muted)" }}>{readout.date}</span>
              <span>O ${readout.open.toFixed(2)}</span>
              <span>H ${readout.high.toFixed(2)}</span>
              <span>L ${readout.low.toFixed(2)}</span>
              <span>C ${readout.close.toFixed(2)}</span>
              {readout.volume > 0 && <span style={{ color: "var(--muted)" }}>Vol {formatVol(readout.volume)}</span>}
              {readout.mlProb != null && (
                <span style={{ color: "var(--pos)" }}>P(Bull) {(readout.mlProb * 100).toFixed(1)}%</span>
              )}
            </div>
          )}
          {hasMa && (
            <>
              <span className="legend-item">
                <span className="legend-swatch" style={{ background: "var(--action)" }} />
                <span>Short SMA</span>
              </span>
              <span className="legend-item">
                <span className="legend-swatch" style={{ background: "var(--warn)" }} />
                <span>Long SMA</span>
              </span>
            </>
          )}
          <span className="legend-item" style={{ color: "var(--pos)" }}>
            ▲ Buy
          </span>
          <span className="legend-item" style={{ color: "var(--neg)" }}>
            ▼ Sell
          </span>
        </div>

        <div className="chart-controls">
          <div className="range-group" role="group" aria-label="Price series display">
            <button
              type="button"
              className={`range-btn ${chartType === "candles" ? "range-btn--active" : ""}`}
              onClick={() => setChartType("candles")}
            >
              Candles
            </button>
            <button
              type="button"
              className={`range-btn ${chartType === "line" ? "range-btn--active" : ""}`}
              onClick={() => setChartType("line")}
            >
              Line
            </button>
          </div>

          {hasVol && (
            <button
              type="button"
              className={`toggle-chip ${showVolume ? "toggle-chip--active" : ""}`}
              aria-pressed={showVolume}
              onClick={() => setShowVolume((v) => !v)}
            >
              Volume
            </button>
          )}
        </div>
      </div>

      <div className="chart-container" ref={priceElRef} />

      {hasRsi && (
        <>
          <div className="chart-subbar">
            <span>Relative Strength Index (RSI)</span>
            <span className="mono">
              Oversold {oversold} · Overbought {overbought}
            </span>
          </div>
          <div className="chart-container" ref={rsiElRef} />
        </>
      )}

      {hasMl && (
        <>
          <div className="chart-subbar">
            <span>ML Regime Bullish Probability</span>
            <span className="mono">
              {mlEntryThreshold != null && mlExitThreshold != null
                ? `Entry ${(mlEntryThreshold * 100).toFixed(0)}% · Exit ${(mlExitThreshold * 100).toFixed(0)}%`
                : `Threshold ${(mlThreshold * 100).toFixed(0)}%`}
            </span>
          </div>
          <div className="chart-container" ref={mlElRef} />
        </>
      )}
    </div>
  );
}
