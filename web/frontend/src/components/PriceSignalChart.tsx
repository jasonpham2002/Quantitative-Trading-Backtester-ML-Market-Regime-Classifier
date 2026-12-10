import { useEffect, useRef } from "react";
import {
  ColorType,
  CrosshairMode,
  LineSeries,
  LineStyle,
  createChart,
  createSeriesMarkers,
  type IChartApi,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type SeriesMarker,
  type Time,
} from "lightweight-charts";
import type { EquityPoint, ThemeMode } from "../types/backtest";

interface PriceSignalChartProps {
  equityCurve: EquityPoint[];
  theme: ThemeMode;
  oversold?: number;
  overbought?: number;
}

export function PriceSignalChart({
  equityCurve,
  theme,
  oversold = 30,
  overbought = 70,
}: PriceSignalChartProps) {
  const priceElRef = useRef<HTMLDivElement | null>(null);
  const rsiElRef = useRef<HTMLDivElement | null>(null);
  const priceChartRef = useRef<IChartApi | null>(null);
  const rsiChartRef = useRef<IChartApi | null>(null);
  const closeSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const shortMaSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const longMaSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);
  const markersApiRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const rsiSeriesRef = useRef<ISeriesApi<"Line"> | null>(null);

  const hasMa = equityCurve.some((p) => p.short_ma != null && p.long_ma != null);
  const hasRsi = equityCurve.some((p) => p.rsi != null);

  useEffect(() => {
    const el = priceElRef.current;
    if (!el) return;

    const isLight = theme === "light";
    const text = isLight ? "#526071" : "#8a96a6";
    const grid = isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(232, 240, 250, 0.06)";
    const border = isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(232, 240, 250, 0.12)";

    const chart = createChart(el, {
      height: 290,
      width: el.clientWidth || 800,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: border, scaleMargins: { top: 0.14, bottom: 0.12 } },
      timeScale: { borderColor: border },
      crosshair: { mode: CrosshairMode.Normal },
    });

    const closeSeries = chart.addSeries(LineSeries, {
      color: isLight ? "#111827" : "#e2e8f0",
      lineWidth: 2,
      lastValueVisible: false,
      priceLineVisible: false,
      priceFormat: { type: "custom", formatter: (p: number) => `$${p.toFixed(2)}` },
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

    const markersApi = createSeriesMarkers(closeSeries, []);

    priceChartRef.current = chart;
    closeSeriesRef.current = closeSeries;
    shortMaSeriesRef.current = shortMaSeries;
    longMaSeriesRef.current = longMaSeries;
    markersApiRef.current = markersApi;

    const obs = new ResizeObserver(() => {
      if (el.clientWidth > 0) chart.applyOptions({ width: el.clientWidth });
    });
    obs.observe(el);

    return () => {
      obs.disconnect();
      chart.remove();
      priceChartRef.current = null;
      closeSeriesRef.current = null;
      shortMaSeriesRef.current = null;
      longMaSeriesRef.current = null;
      markersApiRef.current = null;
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
      height: 130,
      width: el.clientWidth || 800,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: text,
        fontFamily: '"JetBrains Mono", monospace',
        fontSize: 11,
        attributionLogo: false,
      },
      grid: { vertLines: { color: grid }, horzLines: { color: grid } },
      rightPriceScale: { borderColor: border, scaleMargins: { top: 0.16, bottom: 0.16 } },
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
      title: `Oversold ${oversold}`,
    });
    rsiSeries.createPriceLine({
      price: overbought,
      color: isLight ? "#dc2626" : "#ef4444",
      lineWidth: 1,
      lineStyle: LineStyle.Dashed,
      axisLabelVisible: false,
      title: `Overbought ${overbought}`,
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

  useEffect(() => {
    const isLight = theme === "light";
    const text = isLight ? "#526071" : "#8a96a6";
    const grid = isLight ? "rgba(15, 23, 42, 0.06)" : "rgba(232, 240, 250, 0.06)";
    const border = isLight ? "rgba(15, 23, 42, 0.14)" : "rgba(232, 240, 250, 0.12)";
    if (priceChartRef.current && closeSeriesRef.current) {
      priceChartRef.current.applyOptions({
        layout: { textColor: text },
        grid: { vertLines: { color: grid }, horzLines: { color: grid } },
        rightPriceScale: { borderColor: border },
        timeScale: { borderColor: border },
      });
      closeSeriesRef.current.applyOptions({ color: isLight ? "#111827" : "#e2e8f0" });
    }
    if (rsiChartRef.current) {
      rsiChartRef.current.applyOptions({
        layout: { textColor: text },
        grid: { vertLines: { color: grid }, horzLines: { color: grid } },
        rightPriceScale: { borderColor: border },
        timeScale: { borderColor: border },
      });
    }
  }, [theme]);

  useEffect(() => {
    const closeSeries = closeSeriesRef.current;
    const shortSeries = shortMaSeriesRef.current;
    const longSeries = longMaSeriesRef.current;
    const markersApi = markersApiRef.current;
    const priceChart = priceChartRef.current;
    if (!closeSeries || !shortSeries || !longSeries || !markersApi || !priceChart) return;

    closeSeries.setData(
      equityCurve.map((pt) => ({ time: pt.date as Time, value: pt.close }))
    );

    if (hasMa) {
      shortSeries.setData(
        equityCurve
          .filter((pt) => pt.short_ma != null)
          .map((pt) => ({ time: pt.date as Time, value: Number(pt.short_ma) }))
      );
      longSeries.setData(
        equityCurve
          .filter((pt) => pt.long_ma != null)
          .map((pt) => ({ time: pt.date as Time, value: Number(pt.long_ma) }))
      );
    } else {
      shortSeries.setData([]);
      longSeries.setData([]);
    }

    const markers: SeriesMarker<Time>[] = [];
    for (const pt of equityCurve) {
      if (pt.position === 1) {
        markers.push({
          time: pt.date as Time,
          position: "belowBar",
          color: "#10b981",
          shape: "arrowUp",
          text: "BUY",
        });
      } else if (pt.position === -1) {
        markers.push({
          time: pt.date as Time,
          position: "aboveBar",
          color: "#ef4444",
          shape: "arrowDown",
          text: "SELL",
        });
      }
    }
    markersApi.setMarkers(markers);
    priceChart.timeScale().fitContent();

    if (hasRsi && rsiSeriesRef.current && rsiChartRef.current) {
      rsiSeriesRef.current.setData(
        equityCurve
          .filter((pt) => pt.rsi != null)
          .map((pt) => ({ time: pt.date as Time, value: Number(pt.rsi) }))
      );
      rsiChartRef.current.timeScale().fitContent();
    }
  }, [equityCurve, hasMa, hasRsi]);

  return (
    <div>
      <div className="table-toolbar">
        <div className="legend-row">
          <span className="legend-item">
            <span className="legend-swatch" style={{ background: "var(--ink)" }} />
            <span>Close price</span>
          </span>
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
            ▲ Buy entry
          </span>
          <span className="legend-item" style={{ color: "var(--neg)" }}>
            ▼ Sell exit
          </span>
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
    </div>
  );
}
