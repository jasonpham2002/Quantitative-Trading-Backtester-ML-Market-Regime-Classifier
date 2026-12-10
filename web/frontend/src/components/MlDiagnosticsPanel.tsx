import { useMemo, useState } from "react";
import type { MlDiagnostics, ThemeMode } from "../types/backtest";

interface MlDiagnosticsPanelProps {
  diagnostics: MlDiagnostics | null;
  theme: ThemeMode;
}

function LossConvergenceChart({
  lossHistory,
  theme,
}: {
  lossHistory: MlDiagnostics["loss_history"];
  theme: ThemeMode;
}) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const chart = useMemo(() => {
    const W = 640;
    const H = 200;
    const padL = 48;
    const padR = 16;
    const padT = 14;
    const padB = 28;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;

    const allVals: number[] = [];
    for (const pt of lossHistory) {
      allVals.push(pt.train_loss);
      if (pt.val_loss !== null) allVals.push(pt.val_loss);
    }
    const rawMin = allVals.length ? Math.min(...allVals) : 0;
    const rawMax = allVals.length ? Math.max(...allVals) : 1;
    const span = Math.max(0.02, rawMax - rawMin);
    const yMin = Math.max(0, rawMin - span * 0.08);
    const yMax = rawMax + span * 0.08;

    const minEp = lossHistory[0]?.epoch ?? 1;
    const maxEp = lossHistory[lossHistory.length - 1]?.epoch ?? 1;
    const epSpan = Math.max(1, maxEp - minEp);

    const xOf = (ep: number) => padL + ((ep - minEp) / epSpan) * plotW;
    const yOf = (val: number) => padT + (1 - (val - yMin) / (yMax - yMin)) * plotH;

    const trainPoints = lossHistory
      .map((pt) => `${xOf(pt.epoch).toFixed(1)},${yOf(pt.train_loss).toFixed(1)}`)
      .join(" ");
    const valPoints = lossHistory
      .filter((pt) => pt.val_loss !== null)
      .map((pt) => `${xOf(pt.epoch).toFixed(1)},${yOf(Number(pt.val_loss)).toFixed(1)}`)
      .join(" ");

    const yTicks = [0, 0.25, 0.5, 0.75, 1].map((t) => {
      const val = yMin + t * (yMax - yMin);
      return { val, y: yOf(val) };
    });

    const xTickEpochs = Array.from(
      new Set([
        minEp,
        Math.round(minEp + epSpan * 0.25),
        Math.round(minEp + epSpan * 0.5),
        Math.round(minEp + epSpan * 0.75),
        maxEp,
      ])
    );
    const xTicks = xTickEpochs.map((ep) => ({ ep, x: xOf(ep) }));

    return { W, H, padL, padR, padT, padB, plotW, plotH, xOf, yOf, trainPoints, valPoints, yTicks, xTicks };
  }, [lossHistory]);

  if (lossHistory.length === 0) {
    return <div className="empty-state">No loss history recorded.</div>;
  }

  const activePt =
    hoverIdx !== null && lossHistory[hoverIdx]
      ? lossHistory[hoverIdx]
      : lossHistory[lossHistory.length - 1];

  const isLight = theme === "light";
  const gridColor = isLight ? "rgba(15, 23, 42, 0.08)" : "rgba(232, 240, 250, 0.08)";
  const textColor = isLight ? "#526071" : "#8a96a6";
  const trainStroke = isLight ? "#2563eb" : "#3b82f6";
  const valStroke = isLight ? "#d97706" : "#f59e0b";

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
      <div className="mono" style={{ fontSize: 12.5, color: "var(--muted)", display: "flex", gap: 14, flexWrap: "wrap" }}>
        <span>Epoch {activePt.epoch}</span>
        <span style={{ color: "var(--action)" }}>Train {activePt.train_loss.toFixed(4)}</span>
        {activePt.val_loss !== null && (
          <span style={{ color: "var(--warn)" }}>Val {activePt.val_loss.toFixed(4)}</span>
        )}
      </div>

      <svg
        viewBox={`0 0 ${chart.W} ${chart.H}`}
        style={{ width: "100%", height: "auto", display: "block" }}
        role="img"
        aria-label="Training and validation loss convergence chart"
        onMouseLeave={() => setHoverIdx(null)}
        onMouseMove={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          const relX = ((e.clientX - rect.left) / rect.width) * chart.W;
          const clamped = Math.max(chart.padL, Math.min(chart.W - chart.padR, relX));
          const ratio = (clamped - chart.padL) / Math.max(1, chart.plotW);
          const idx = Math.min(
            lossHistory.length - 1,
            Math.max(0, Math.round(ratio * (lossHistory.length - 1)))
          );
          setHoverIdx(idx);
        }}
      >
        {chart.yTicks.map((tk, i) => (
          <g key={i}>
            <line
              x1={chart.padL}
              y1={tk.y}
              x2={chart.W - chart.padR}
              y2={tk.y}
              stroke={gridColor}
              strokeWidth={1}
            />
            <text
              x={chart.padL - 6}
              y={tk.y + 4}
              textAnchor="end"
              fill={textColor}
              fontSize={11}
              fontFamily="JetBrains Mono, monospace"
            >
              {tk.val.toFixed(2)}
            </text>
          </g>
        ))}

        {chart.xTicks.map((tk, i) => (
          <text
            key={i}
            x={tk.x}
            y={chart.H - 6}
            textAnchor={i === 0 ? "start" : i === chart.xTicks.length - 1 ? "end" : "middle"}
            fill={textColor}
            fontSize={11}
            fontFamily="JetBrains Mono, monospace"
          >
            E{tk.ep}
          </text>
        ))}

        <polyline
          fill="none"
          stroke={trainStroke}
          strokeWidth={2}
          strokeLinejoin="round"
          strokeLinecap="round"
          points={chart.trainPoints}
        />

        {chart.valPoints && (
          <polyline
            fill="none"
            stroke={valStroke}
            strokeWidth={2}
            strokeLinejoin="round"
            strokeLinecap="round"
            points={chart.valPoints}
          />
        )}

        {hoverIdx !== null && lossHistory[hoverIdx] && (
          <g>
            <line
              x1={chart.xOf(lossHistory[hoverIdx].epoch)}
              y1={chart.padT}
              x2={chart.xOf(lossHistory[hoverIdx].epoch)}
              y2={chart.H - chart.padB}
              stroke={textColor}
              strokeDasharray="3 3"
              strokeWidth={1}
            />
            <circle
              cx={chart.xOf(lossHistory[hoverIdx].epoch)}
              cy={chart.yOf(lossHistory[hoverIdx].train_loss)}
              r={3.5}
              fill={trainStroke}
            />
            {lossHistory[hoverIdx].val_loss !== null && (
              <circle
                cx={chart.xOf(lossHistory[hoverIdx].epoch)}
                cy={chart.yOf(Number(lossHistory[hoverIdx].val_loss))}
                r={3.5}
                fill={valStroke}
              />
            )}
          </g>
        )}
      </svg>
    </div>
  );
}

export function MlDiagnosticsPanel({ diagnostics, theme }: MlDiagnosticsPanelProps) {
  if (!diagnostics) {
    return (
      <div className="empty-state">
        Select <strong>ML Regime Hybrid</strong> in the left sidebar and run a backtest to inspect
        out-of-sample classification accuracy, Walk-Forward CV, PyTorch hyperparameter tuning, and
        training convergence.
      </div>
    );
  }

  const { split, classification, confusion_matrix: cm, feature_weights, hpo, cross_validation: cv } =
    diagnostics;
  const tuneDays = split.tune_days ?? 0;
  const totalDays = Math.max(1, split.train_days + split.val_days + tuneDays + split.test_days);
  const trainWidth = (split.train_days / totalDays) * 100;
  const valWidth = (split.val_days / totalDays) * 100;
  const tuneWidth = (tuneDays / totalDays) * 100;
  const testWidth = (split.test_days / totalDays) * 100;

  const accDelta = (classification.accuracy - classification.baseline_accuracy) * 100;
  const maxWeight = feature_weights
    ? Math.max(0.0001, ...feature_weights.map((fw) => Math.abs(fw.weight)))
    : 1;

  return (
    <div className="ml-panel">
      {/* Chronological Split Boundary */}
      <div className="ml-split-bar">
        <div className="sidebar-section__head">
          <span className="sidebar-section__title">
            {diagnostics.model_label} · {diagnostics.feature_count} features · {diagnostics.device}
          </span>
          <span className="field__hint mono">
            {classification.bullish_predictions} Bullish / {classification.bearish_predictions} Bearish
            test signals
          </span>
        </div>

        <div className="ml-split-track" aria-label="Chronological data split">
          <div className="ml-split-seg--train" style={{ width: `${trainWidth}%` }} />
          {split.val_days > 0 && (
            <div className="ml-split-seg--val" style={{ width: `${valWidth}%` }} />
          )}
          {tuneDays > 0 && (
            <div className="ml-split-seg--tune" style={{ width: `${tuneWidth}%` }} />
          )}
          <div className="ml-split-seg--test" style={{ width: `${testWidth}%` }} />
        </div>

        <div className="ml-split-legend mono">
          <span>
            <strong style={{ color: "var(--action)" }}>Train:</strong> {split.train_days}d (
            {split.train_start} → {split.train_end})
          </span>
          {split.val_days > 0 && (
            <span>
              <strong style={{ color: "var(--warn)" }}>Val:</strong> {split.val_days}d (
              {split.val_start} → {split.val_end})
            </span>
          )}
          {tuneDays > 0 && (
            <span>
              <strong style={{ color: "#0ea5e9" }}>Tune (HPO):</strong> {tuneDays}d (
              {split.tune_start} → {split.tune_end} · purge {split.purge_gap ?? 5}d)
            </span>
          )}
          <span>
            <strong style={{ color: "var(--pos)" }}>Test (Sealed):</strong> {split.test_days}d (
            {split.test_start} → {split.test_end})
          </span>
        </div>
      </div>

      {/* Classification Metrics Strip */}
      <div className="ml-kpi-grid">
        <div className="kpi-card">
          <div className="kpi-card__label">Test accuracy</div>
          <div
            className={`kpi-card__value ${
              accDelta >= 0 ? "kpi-card__value--pos" : "kpi-card__value--neg"
            }`}
          >
            {(classification.accuracy * 100).toFixed(2)}%
          </div>
          <div className="kpi-card__sub mono">
            {accDelta >= 0 ? "+" : ""}
            {accDelta.toFixed(2)}pp vs base
          </div>
        </div>

        <div className="kpi-card">
          <div className="kpi-card__label">Always-bullish base</div>
          <div className="kpi-card__value">
            {(classification.baseline_accuracy * 100).toFixed(2)}%
          </div>
          <div className="kpi-card__sub">Majority class</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-card__label">Precision</div>
          <div className="kpi-card__value">{(classification.precision * 100).toFixed(2)}%</div>
          <div className="kpi-card__sub">TP / (TP + FP)</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-card__label">Recall</div>
          <div className="kpi-card__value">{(classification.recall * 100).toFixed(2)}%</div>
          <div className="kpi-card__sub">TP / (TP + FN)</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-card__label">F1 score</div>
          <div className="kpi-card__value">{classification.f1_score.toFixed(3)}</div>
          <div className="kpi-card__sub">Harmonic mean</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-card__label">ROC-AUC</div>
          <div className="kpi-card__value">{classification.roc_auc.toFixed(3)}</div>
          <div className="kpi-card__sub">Separability</div>
        </div>
      </div>

      {/* Confusion Matrix + Loss Curve */}
      <div className="ml-two-col">
        <div className="panel" style={{ padding: 14 }}>
          <h3 className="sidebar-section__title" style={{ marginBottom: 12 }}>
            Confusion matrix (out-of-sample)
          </h3>
          <div className="cm-grid">
            <div className="cm-cell cm-cell--good">
              <span className="cm-cell__label">True Negative (TN)</span>
              <span className="cm-cell__val">{cm.tn}</span>
            </div>
            <div className="cm-cell cm-cell--bad">
              <span className="cm-cell__label">False Positive (FP)</span>
              <span className="cm-cell__val">{cm.fp}</span>
            </div>
            <div className="cm-cell cm-cell--bad">
              <span className="cm-cell__label">False Negative (FN)</span>
              <span className="cm-cell__val">{cm.fn}</span>
            </div>
            <div className="cm-cell cm-cell--good">
              <span className="cm-cell__label">True Positive (TP)</span>
              <span className="cm-cell__val">{cm.tp}</span>
            </div>
          </div>
        </div>

        <div className="panel" style={{ padding: 14 }}>
          <div className="sidebar-section__head" style={{ marginBottom: 6 }}>
            <h3 className="sidebar-section__title">Loss convergence</h3>
            <div className="legend-row">
              <span className="legend-item">
                <span className="legend-swatch" style={{ background: "var(--action)" }} />
                <span>Train loss</span>
              </span>
              {split.val_days > 0 && (
                <span className="legend-item">
                  <span className="legend-swatch" style={{ background: "var(--warn)" }} />
                  <span>Val loss</span>
                </span>
              )}
            </div>
          </div>
          <LossConvergenceChart lossHistory={diagnostics.loss_history} theme={theme} />
        </div>
      </div>

      {/* PyTorch Hyperparameter Tuning Leaderboard (Separated Set) */}
      {hpo && hpo.enabled && (
        <div className="panel">
          <div className="panel__header">
            <div className="panel__title-group">
              <h3 className="panel__title">PyTorch hyperparameter tuning (separated Tune set)</h3>
              <span className="badge badge--pos">
                Best Trial #{hpo.best_trial_id} · {hpo.metric} {hpo.best_score.toFixed(4)}
              </span>
            </div>
            <span className="field__hint mono">
              {hpo.n_trials} trials ({hpo.budget}) · Test set untouched
            </span>
          </div>
          <div className="table-wrap">
            <table className="trade-table trade-table--compact">
              <thead>
                <tr>
                  <th className="num">Trial</th>
                  <th className="num">Hid</th>
                  <th className="num">LR</th>
                  <th className="num">Drop</th>
                  <th className="num">Lyr</th>
                  <th className="num">Seq</th>
                  <th className="num">AUC</th>
                  <th className="num">F1</th>
                  <th className="num">Loss</th>
                  <th className="num">Ep</th>
                  <th className="num">Time</th>
                </tr>
              </thead>
              <tbody>
                {hpo.trials.map((tr) => (
                  <tr key={tr.trial_id}>
                    <td className="num">
                      {tr.is_best ? (
                        <span className="badge badge--pos">#{tr.trial_id} Best</span>
                      ) : (
                        `#${tr.trial_id}`
                      )}
                    </td>
                    <td className="num">{tr.hidden_dim}</td>
                    <td className="num">{tr.learning_rate}</td>
                    <td className="num">{tr.dropout}</td>
                    <td className="num">{tr.num_layers}</td>
                    <td className="num">{tr.seq_len ?? "—"}</td>
                    <td className="num">{tr.tune_roc_auc.toFixed(3)}</td>
                    <td className="num">{tr.tune_f1.toFixed(3)}</td>
                    <td className="num">{tr.tune_log_loss.toFixed(4)}</td>
                    <td className="num">{tr.epochs_run}</td>
                    <td className="num">{tr.duration_ms.toFixed(0)} ms</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Walk-Forward Cross-Validation */}
      {cv && (
        <div className="panel">
          <div className="panel__header">
            <div className="panel__title-group">
              <h3 className="panel__title">
                Walk-forward cross-validation ({cv.n_folds} {cv.mode} folds)
              </h3>
              <span className="badge badge--neutral">Purge gap: {cv.purge_gap}d</span>
            </div>
            <div className="legend-row mono" style={{ fontSize: 12.5 }}>
              <span>
                Mean Acc:{" "}
                <strong style={{ color: "var(--pos)" }}>
                  {(cv.summary.accuracy.mean * 100).toFixed(1)}% ±{" "}
                  {(cv.summary.accuracy.std * 100).toFixed(1)}%
                </strong>
              </span>
              <span>
                Mean Sharpe:{" "}
                <strong style={{ color: "var(--ink)" }}>
                  {cv.summary.sharpe_ratio.mean.toFixed(2)} ±{" "}
                  {cv.summary.sharpe_ratio.std.toFixed(2)}
                </strong>
              </span>
              <span>
                Mean Return:{" "}
                <strong style={{ color: cv.summary.total_return.mean >= 0 ? "var(--pos)" : "var(--neg)" }}>
                  {(cv.summary.total_return.mean * 100).toFixed(2)}%
                </strong>
              </span>
            </div>
          </div>

          <div className="table-wrap">
            <table className="trade-table trade-table--compact">
              <thead>
                <tr>
                  <th className="num">#</th>
                  <th>Train</th>
                  <th>Test</th>
                  <th className="num">Acc</th>
                  <th className="num">F1</th>
                  <th className="num">AUC</th>
                  <th className="num">Return</th>
                  <th className="num">SR</th>
                  <th className="num">Max DD</th>
                  <th className="num">Trades</th>
                </tr>
              </thead>
              <tbody>
                {cv.folds.map((f) => (
                  <tr key={f.fold}>
                    <td className="num">#{f.fold}</td>
                    <td className="mono" title={`${f.train_start} → ${f.train_end} (${f.train_days}d)`}>
                      {f.train_start.slice(2, 7)}..{f.train_end.slice(2, 7)}
                    </td>
                    <td className="mono" title={`${f.test_start} → ${f.test_end} (${f.test_days}d)`}>
                      {f.test_start.slice(2, 7)}..{f.test_end.slice(2, 7)}
                    </td>
                    <td className="num" title={`Baseline: ${(f.baseline_accuracy * 100).toFixed(1)}%`}>
                      {(f.accuracy * 100).toFixed(1)}%
                    </td>
                    <td className="num">{f.f1_score.toFixed(2)}</td>
                    <td className="num">{f.roc_auc.toFixed(2)}</td>
                    <td className="num">
                      <span
                        className={`badge ${f.total_return >= 0 ? "badge--pos" : "badge--neg"}`}
                      >
                        {f.total_return >= 0 ? "+" : ""}
                        {(f.total_return * 100).toFixed(1)}%
                      </span>
                    </td>
                    <td className="num">{f.sharpe_ratio.toFixed(2)}</td>
                    <td className="num" style={{ color: "var(--neg)" }}>
                      {(f.max_drawdown * 100).toFixed(1)}%
                    </td>
                    <td className="num">{f.total_trades}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Feature Weights (Logistic Regression) */}
      {feature_weights && feature_weights.length > 0 && (
        <div className="panel" style={{ padding: 14 }}>
          <h3 className="sidebar-section__title" style={{ marginBottom: 12 }}>
            Learned standardized feature weights (Logistic Regression)
          </h3>
          <div className="weights-list">
            {feature_weights.map((fw) => {
              const pct = (Math.abs(fw.weight) / maxWeight) * 100;
              const isPos = fw.weight >= 0;
              return (
                <div key={fw.feature} className="weight-row">
                  <span className="mono" style={{ color: "var(--ink-secondary)" }}>
                    {fw.feature}
                  </span>
                  <div className="weight-bar-track">
                    <div
                      className="weight-bar-fill"
                      style={{
                        width: `${Math.max(2, pct)}%`,
                        background: isPos ? "var(--pos)" : "var(--neg)",
                      }}
                    />
                  </div>
                  <span
                    className="mono"
                    style={{
                      textAlign: "right",
                      color: isPos ? "var(--pos)" : "var(--neg)",
                    }}
                  >
                    {isPos ? "+" : ""}
                    {fw.weight.toFixed(3)}
                  </span>
                </div>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}
