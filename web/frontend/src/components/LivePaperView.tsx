import { useCallback, useEffect, useMemo, useState } from "react";
import {
  createPaperSession, deletePaperSession, getPaperSession, getPaperSessions,
  paperSessionAction, searchSymbols, subscribePaperSse,
} from "../api/client";
import { liveWsClient } from "../api/liveWs";
import type {
  BacktestConfig, DatasetInfo, EquityPoint, HealthInfo, PaperAction,
  PaperSession, PaperSessionDetail, PaperUpdateEvent, StrategySchema, ThemeMode,
} from "../types/backtest";
import { syncPhase4Fields, unpinConfig } from "../utils/phase4Config";
import { ConfigSidebar } from "./ConfigSidebar";
import { EquityDrawdownCharts } from "./EquityDrawdownCharts";
import { PriceSignalChart } from "./PriceSignalChart";

interface Props {
  datasets: DatasetInfo[];
  strategies: StrategySchema[];
  baseConfig: BacktestConfig;
  theme: ThemeMode;
  health: HealthInfo | null;
  sidebarOpen: boolean;
  onCloseSidebar: () => void;
}

const money = (value: number | null | undefined) => value != null && Number.isFinite(value)
  ? value.toLocaleString("en-US", { style: "currency", currency: "USD", maximumFractionDigits: 2 }) : "—";
const time = (ts: number | null | undefined) => ts == null ? "—" : new Date(ts * 1000).toISOString();
const actions: Array<[PaperAction, string]> = [
  ["pause", "Pause"], ["resume", "Resume"], ["flatten", "Flatten"],
  ["stop", "Stop"], ["flatten-and-stop", "Flatten & Stop"],
];

// Historical sizing may be incompatible with the selected paper instrument.
const automaticSizing = { fractional_qty_allowed: undefined, qty_step: undefined, min_order_notional: undefined };

function mergeRecent<T>(previous: T[], incoming: T[], key: (row: T) => string | number) {
  const rows = new Map(previous.map((row) => [key(row), row]));
  for (const row of incoming) rows.set(key(row), row);
  return Array.from(rows.values());
}

export function LivePaperView({ datasets, strategies, baseConfig, theme, health, sidebarOpen, onCloseSidebar }: Props) {
  const [config, setConfig] = useState<BacktestConfig>(() => ({
    ...unpinConfig(baseConfig, { preserveExplicitCacheOnly: false, forceRefresh: false }),
    ...automaticSizing,
    adjustment: baseConfig.adjustment === "dividends" ? "splits" : (baseConfig.adjustment ?? "splits"),
  }));
  const [label, setLabel] = useState("");
  const [autoResume, setAutoResume] = useState(false);
  const [maxQuoteAge, setMaxQuoteAge] = useState(5);
  const [sessions, setSessions] = useState<PaperSession[]>([]);
  const [details, setDetails] = useState<Record<string, PaperSessionDetail>>({});
  const [selectedId, setSelectedId] = useState(() => localStorage.getItem("qb-paper-session") ?? "");
  const [busy, setBusy] = useState(false);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [transport, setTransport] = useState("Connecting");
  const [exportedRevision, setExportedRevision] = useState<Record<string, number>>({});
  const session = details[selectedId];

  const receive = useCallback((detail: PaperSessionDetail) => {
    setDetails((prev) => {
      const old = prev[detail.session_id];
      if (old && old.updated_at > detail.updated_at) return prev;
      const next = old && detail.recent ? {
        ...detail,
        bars: mergeRecent(old.bars, detail.bars, (b) => b.timestamp),
        fills: mergeRecent(old.fills, detail.fills, (f) => f.fill_id),
        equity_points: mergeRecent(old.equity_points, detail.equity_points, (p) => p.ts),
        events: mergeRecent(old.events, detail.events, (e) => e.event_id),
      } : detail;
      return { ...prev, [detail.session_id]: next };
    });
    setSessions((prev) => {
      const old = prev.find((s) => s.session_id === detail.session_id);
      if (old && old.updated_at > detail.updated_at) return prev;
      return old ? prev.map((s) => s.session_id === detail.session_id ? detail : s) : [...prev, detail];
    });
  }, []);

  const refresh = useCallback(async () => {
    setLoading(true);
    try {
      const list = await getPaperSessions();
      setSessions((prev) => list.map((item) => {
        const old = prev.find((s) => s.session_id === item.session_id);
        return old && old.updated_at > item.updated_at ? old : item;
      }));
      setSelectedId((prev) => list.some((s) => s.session_id === prev) ? prev : (list[0]?.session_id ?? ""));
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Could not load paper sessions");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => { void refresh(); }, [refresh]);
  useEffect(() => {
    if (selectedId) localStorage.setItem("qb-paper-session", selectedId);
    else localStorage.removeItem("qb-paper-session");
  }, [selectedId]);

  useEffect(() => {
    if (!selectedId) return;
    let active = true;
    let stopSse: (() => void) | undefined;
    const onUpdate = (event: PaperUpdateEvent) => { if (active) receive(event.session); };
    const stopPaper = liveWsClient.subscribePaper(selectedId, onUpdate);
    const stopState = liveWsClient.onStateChange((state, failures) => {
      if (!active) return;
      if (state === "connected") {
        stopSse?.();
        stopSse = undefined;
        setTransport("Live WS");
      } else if (failures >= 2 || state === "disabled") {
        if (!stopSse) {
          setTransport("SSE connecting");
          stopSse = subscribePaperSse(selectedId, onUpdate, (connected) => {
            if (active) setTransport(connected ? "Live SSE" : "SSE reconnecting");
          });
        }
      } else if (!stopSse) {
        setTransport(state === "reconnecting" ? "Reconnecting" : "Connecting");
      }
    });
    getPaperSession(selectedId).then((detail) => {
      if (active) receive(detail);
    }).catch((err) => { if (active) setError(err instanceof Error ? err.message : "Could not load paper session"); });
    return () => { active = false; stopPaper(); stopState(); stopSse?.(); };
  }, [selectedId, receive]);

  const create = async () => {
    setBusy(true);
    setError(null);
    try {
      if (!Number.isFinite(maxQuoteAge) || maxQuoteAge <= 0) throw new Error("Maximum quote age must be greater than zero.");
      const identities = await searchSymbols(config.dataset_id);
      const identity = identities.find((i) => i.canonical_symbol === config.dataset_id);
      if (!identity) throw new Error("Select a resolved, exchange-qualified live instrument before starting.");
      const crypto = identity.asset_class.toLowerCase() === "crypto";
      const request = syncPhase4Fields(unpinConfig(config, { preserveExplicitCacheOnly: false, forceRefresh: false }));
      const detail = await createPaperSession({
        ...request,
        canonical_symbol: identity.canonical_symbol,
        adjustment: crypto ? "unadjusted" : request.adjustment,
        fractional_qty_allowed: config.fractional_qty_allowed ?? crypto,
        qty_step: config.qty_step ?? (crypto ? 0.000001 : 1),
        min_order_notional: config.min_order_notional ?? (crypto ? 10 : 0),
        fallback_half_spread_bps: config.fallback_half_spread_bps ?? 0,
        execution_mode: "confirmed_close_live_quote",
        label: label.trim() || `${config.dataset_id} · ${config.strategy}`,
        auto_resume: autoResume,
        max_quote_age_secs: maxQuoteAge,
      });
      receive(detail);
      setSelectedId(detail.session_id);
      onCloseSidebar();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Could not start paper session");
    } finally { setBusy(false); }
  };

  const act = async (action: PaperAction) => {
    if (!session) return;
    setBusy(true);
    setError(null);
    try { receive(await paperSessionAction(session.session_id, action)); }
    catch (err) { setError(err instanceof Error ? err.message : "Paper action failed"); }
    finally { setBusy(false); }
  };

  const exportLedger = async () => {
    if (!session) return;
    let ledger: PaperSessionDetail;
    try { ledger = await getPaperSession(session.session_id); }
    catch { setError("Could not fetch the complete ledger for export."); return; }
    const url = URL.createObjectURL(new Blob([JSON.stringify(ledger, null, 2)], { type: "application/json" }));
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `paper-${session.session_id}.json`;
    anchor.click();
    window.setTimeout(() => URL.revokeObjectURL(url), 1000);
    setExportedRevision((prev) => ({ ...prev, [session.session_id]: ledger.updated_at }));
  };

  const remove = async () => {
    if (!session || !window.confirm(`Delete "${session.label}" and its ledger and model artifacts? Keep your exported ledger.`)) return;
    setBusy(true);
    setError(null);
    try {
      await deletePaperSession(session.session_id);
      setSessions((prev) => prev.filter((s) => s.session_id !== session.session_id));
      setDetails((prev) => { const next = { ...prev }; delete next[session.session_id]; return next; });
      setSelectedId("");
      await refresh();
    } catch (err) { setError(err instanceof Error ? err.message : "Could not delete paper session"); }
    finally { setBusy(false); }
  };

  const chartBars = useMemo<EquityPoint[]>(() => {
    if (!session) return [];
    const equity = new Map(session.equity_points.map((point) => [point.ts, point]));
    return [...new Map(session.bars.map((bar) => [bar.timestamp, bar])).values()]
      .sort((a, b) => a.timestamp - b.timestamp).map((bar) => {
        const point = equity.get(bar.timestamp);
        return {
          ...bar, volume: bar.volume ?? 0, date: time(bar.timestamp),
          equity: point?.equity ?? session.starting_capital, benchmark_equity: 0,
          drawdown: point?.drawdown ?? 0, benchmark_drawdown: 0,
          signal: point?.signal ?? 0, position: 0, ml_prob: point?.ml_prob,
        };
      });
  }, [session]);
  const equityCurve = useMemo<EquityPoint[]>(() => session
    ? [...new Map(session.equity_points.map((point) => [point.ts, point])).values()]
      .sort((a, b) => a.ts - b.ts).map((point) => ({
        date: point.date_iso, timestamp: point.ts, equity: point.equity, drawdown: point.drawdown,
        benchmark_equity: 0, benchmark_drawdown: 0, close: point.mark_price,
        signal: point.signal ?? 0, position: 0, ml_prob: point.ml_prob,
      })) : [], [session]);
  const markers = useMemo(() => session?.fills.map((fill) => ({ timestamp: fill.chart_ts ?? fill.bar_ts, side: fill.side })) ?? [], [session]);
  const latest = equityCurve[equityCurve.length - 1];
  const mark = session?.last_quote_price ?? latest?.close;
  const equity = session?.equity ?? (session?.position_qty === 0 ? session.cash
    : session && mark != null ? session.cash + session.position_qty * mark : latest?.equity);
  const unrealized = session?.unrealized_pnl ?? (session?.position_qty === 0 ? 0
    : session && mark != null && session.avg_entry_price != null ? session.position_qty * (mark - session.avg_entry_price) : null);
  const live = session?.status === "RUNNING" || session?.status === "PAUSED";
  const reconciliationRequired = session?.error_message === "CORPORATE_ACTION_RECONCILIATION_REQUIRED";
  const deleteSafe = session && ["STOPPED", "FAILED"].includes(session.status) && session.position_qty === 0 && !session.pending_flatten;
  const exported = session && exportedRevision[session.session_id] === session.updated_at;

  return (
    <div className="workspace-body">
      <ConfigSidebar datasets={datasets} strategies={strategies} config={config}
        onChangeConfig={(update) => setConfig((prev) => {
          const next = syncPhase4Fields(update(prev));
          return next.dataset_id === prev.dataset_id ? next : { ...next, ...automaticSizing };
        })}
        onSelectStrategy={(strategy) => {
          const schema = strategies.find((s) => s.id === strategy);
          setConfig((prev) => syncPhase4Fields({ ...prev, strategy,
            feature_set: undefined, split_policy: undefined, lookback_mode: undefined,
            prediction_horizon_bars: undefined, fundamental_lag_days: undefined,
            include_missing_flags: undefined, non_equity_fallback: undefined,
            params: Object.fromEntries((schema?.params ?? []).map((p) => [p.name, p.default])) }));
        }}
        onRun={() => void create()} isRunning={busy} progress={null} errorMessage={error}
        health={health} isOpen={sidebarOpen} onClose={onCloseSidebar} paperMode>
        <section className="sidebar-section">
          <h2 className="sidebar-section__title">New paper session</h2>
          <p className="field__hint">Simulated trades only. Dates define warmup history. A frozen model is trained once before subscribing.</p>
          <label className="field"><span className="field__label">Session label</span>
            <input className="input" value={label} onChange={(e) => setLabel(e.target.value)} maxLength={200} /></label>
          <label className="field"><span className="field__label">Maximum quote age (seconds)</span>
            <input className="input" type="number" min={0.001} step="any" value={maxQuoteAge}
              onChange={(e) => setMaxQuoteAge(Number(e.target.value))} /></label>
          <label className="toggle-field"><input type="checkbox" checked={autoResume}
            onChange={(e) => setAutoResume(e.target.checked)} />Resume automatically after verified recovery</label>
          <p className="field__hint">Recovery defaults to Paused. Changing symbols resets sizing. Equities use whole shares. Crypto defaults to unadjusted prices, a 0.000001 step and a minimum order of 10.</p>
        </section>
      </ConfigSidebar>
      <main className="main-canvas" aria-label="Live and paper trading">
        <section className="panel">
          <div className="panel__header">
            <h2 className="panel__title">Paper sessions</h2>
            <button className="mini-btn" disabled={loading || busy} onClick={() => void refresh()}>Refresh sessions</button>
          </div>
          <label className="field"><span className="field__label">Active paper session</span>
            <select className="select" value={selectedId} onChange={(e) => { setSelectedId(e.target.value); setError(null); }}>
              <option value="">{loading ? "Loading sessions..." : "Select a session"}</option>
              {sessions.map((s) => <option key={s.session_id} value={s.session_id}>{s.label} · {s.canonical_symbol} · {s.status}</option>)}
            </select></label>
          {error && <div className="validation-banner" role="alert">{error}</div>}
          {!loading && sessions.length === 0 && <p className="empty-state">No paper sessions yet. Configure warmup and start a paper session.</p>}
        </section>
        {session && <>
          <section className="panel" aria-label="Paper session controls">
            <div className="panel__header">
              <h2 className="panel__title">{session.label}</h2>
              <span className="badge badge--neutral" data-testid="paper-status">{session.status}</span>
              <span className="badge badge--neutral" data-testid="paper-transport">{transport}</span>
            </div>
            <p className="field__hint">{session.canonical_symbol} · {session.interval} · {session.session_type} · {session.effective_adjustment} · {session.live_transport} · Confirmed close + live quote</p>
            <div className="v3-inline-controls">
              {actions.map(([action, title]) => {
                const enabled = action === "pause" ? session.status === "RUNNING"
                  : action === "resume" ? session.status === "PAUSED" : live && !reconciliationRequired;
                return <button key={action} className="mini-btn" disabled={busy || !enabled}
                  onClick={() => void act(action)}>{title}</button>;
              })}
              <button className="mini-btn" onClick={exportLedger} disabled={busy}>Export ledger</button>
              <button className="mini-btn" onClick={() => void remove()} disabled={busy || !deleteSafe || !exported}
                title={!deleteSafe ? "Stop and flatten before deleting." : !exported ? "Export the current ledger before deleting." : "Permanently delete the exported session."}>Delete session</button>
            </div>
            <p className="field__hint">Flatten leaves Paused. Stop refuses open positions; use Flatten &amp; Stop. Export the current ledger before deletion.</p>
            {session.pending_flatten ? <div role="status" className="validation-banner">Flatten pending: waiting for an eligible fresh quote.</div> : null}
            {session.error_message && <div role="alert" className="validation-banner">{session.error_message}</div>}
            {reconciliationRequired && <p className="validation-banner" role="status">An unexplained historical revision paused this session. The ledger is preserved until the revision is verified. Flatten, Flatten &amp; Stop and Stop are unavailable during reconciliation. Resume retries verification.</p>}
          </section>
          <section className="kpi-strip" aria-label="Paper session metrics">
            {[
              ["Equity", money(equity)], ["Cash", money(session.cash)], ["Position", session.position_qty.toLocaleString("en-US", { maximumFractionDigits: 8 })],
              ["Realized PnL", money(session.realized_pnl)], ["Unrealized PnL", money(unrealized)], ["Fees", money(session.total_fees)],
              ["Signal", session.last_signal > 0 ? "Long" : session.last_signal < 0 ? "Exit" : "Flat"],
              ["P(Bull)", session.last_ml_prob == null ? "—" : `${(session.last_ml_prob * 100).toFixed(1)}%`],
            ].map(([name, value]) => <div className="kpi-card" key={name}><div className="kpi-card__label">{name}</div><div className="kpi-card__value" style={{ fontSize: 18 }}>{value}</div></div>)}
          </section>
          <section className="panel" aria-label="Paper price and fills">
            <div className="panel__header"><h2 className="panel__title">Live price &amp; fills</h2></div>
            <PriceSignalChart equityCurve={chartBars} theme={theme} interval={session.interval} tradeMarkers={markers} />
            {chartBars.length === 0 && <p className="empty-state">Waiting for price bars.</p>}
          </section>
          <EquityDrawdownCharts key={selectedId} equityCurve={equityCurve} startingCapital={session.starting_capital}
            strategyLabel={session.strategy} theme={theme} interval={session.interval} benchmarkAvailable={false} />
          <section className="panel" aria-label="Paper fill blotter">
            <div className="panel__header"><h2 className="panel__title">Fill blotter</h2><span>{session.fills.length} fills</span></div>
            <div className="table-wrap"><table className="trade-table"><thead><tr>
              {["Time (UTC)", "Side", "Quantity", "Signal close", "Quote", "Fill", "Commission", "Slippage", "Quote age", "Realized PnL"].map((h) => <th key={h}>{h}</th>)}
            </tr></thead><tbody>{session.fills.map((f) => <tr key={f.fill_id}>
              <td className="mono">{time(f.fill_ts)}</td><td>{f.side}</td><td>{f.qty}</td>
              <td>{money(f.signal_bar_close)}</td><td>{money(f.quote_price)}</td><td>{money(f.fill_price)}</td>
              <td>{money(f.commission_fee)}</td><td>{money(f.slippage_cost)}</td><td>{f.quote_age_secs == null ? "—" : `${f.quote_age_secs.toFixed(2)}s`}</td><td>{money(f.realized_pnl)}</td>
            </tr>)}</tbody></table></div>
            {!session.fills.length && <p className="empty-state">No fills. Missing, stale or ambiguous quotes are skipped.</p>}
          </section>
          <section className="panel" aria-label="Paper feed and point in time disclosures">
            <h2 className="panel__title">Feed &amp; point-in-time disclosures</h2>
            <p className="field__hint">{health?.feed_delay_note || "Market data can be delayed."} Feed delay: {session.feed_delay_sec ?? session.data_provenance?.feed_delay_sec ?? "unknown"} seconds. Last quote: {time(session.last_quote_ts)}.</p>
            <p className="field__hint">Fills require a fresh post-decision quote during an open session. Paper and historical fills are comparable only with matching price, spread, costs and sizing assumptions.</p>
            <p className="field__hint">Lagged fundamentals and release schedules can contain historical revisions or retrospective timestamps. Frozen warmup inputs do not guarantee unrevised point-in-time observations.</p>
            <p className="field__hint">The pinned TradingView binding does not provide authoritative corporate-action events. Unexplained revisions pause the session and preserve the ledger until verified.</p>
            {[...(session.pit_disclosures ?? []), ...(session.data_provenance?.warnings ?? [])].map((note, i) => <p className="field__hint" key={i}>{note}</p>)}
            {session.data_provenance?.coverage_report?.issues?.map((issue, i) => <div className="validation-banner" key={i}>{issue.code}: {issue.message}</div>)}
            <details><summary>Input provenance</summary><pre style={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{JSON.stringify(session.data_provenance ?? {}, null, 2)}</pre></details>
          </section>
          <section className="panel" aria-label="Paper audit events">
            <h2 className="panel__title">Session audit</h2>
            <div className="table-wrap"><table className="trade-table"><thead><tr><th>Time (UTC)</th><th>Event</th><th>Details</th></tr></thead>
              <tbody>{session.events.map((e) => <tr key={e.event_id}><td>{time(e.ts)}</td><td>{e.event_type}</td><td>{e.detail_json}</td></tr>)}</tbody></table></div>
          </section>
        </>}
      </main>
    </div>
  );
}
