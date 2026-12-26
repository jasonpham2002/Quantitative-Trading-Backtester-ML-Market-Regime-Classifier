import { Fragment, useMemo, useState } from "react";
import type { MlDiagnostics, ThemeMode } from "../types/backtest";
import { predictionHorizonDescription } from "../utils/phase4Config";

function fcorrBg(r: number): string {
  const v = Math.max(-1, Math.min(1, r));
  if (v >= 0) {
    return `rgba(16, 185, 129, ${(0.08 + 0.52 * v).toFixed(2)})`;
  }
  return `rgba(239, 68, 68, ${(0.08 + 0.52 * Math.abs(v)).toFixed(2)})`;
}

function shortFeatLabel(name: string): string {
  return name
    .replace("_norm", "")
    .replace("intraday_range", "range")
    .replace("candle_body", "body")
    .replace("volume_ratio", "volR")
    .replace("vol_regime", "volRg")
    .replace("sma50_ratio", "sma50")
    .replace("sma20_ratio", "sma20")
    .replace("macd_hist", "mHist");
}

interface MlDiagnosticsPanelProps {
  diagnostics: MlDiagnostics | null;
  theme: ThemeMode;
}

function LossConvergenceChart({
  lossHistory,
  theme,
  stepLabel = "Epoch",
  tickPrefix = "E",
}: {
  lossHistory: MlDiagnostics["loss_history"];
  theme: ThemeMode;
  stepLabel?: string;
  tickPrefix?: string;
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
        <span>{stepLabel} {activePt.epoch}</span>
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
            {tickPrefix}{tk.ep}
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
  const [corrHover, setCorrHover] = useState<{ i: number; j: number } | null>(null);

  if (!diagnostics) {
    return (
      <div className="empty-state">
        Select <strong>ML Regime Hybrid</strong> in the left sidebar and run a backtest to inspect
        out-of-sample classification accuracy, Walk-Forward CV, PyTorch hyperparameter tuning, and
        training convergence.
      </div>
    );
  }

  const {
    split,
    classification,
    confusion_matrix: cm,
    feature_weights,
    native_importance: nativeImp,
    ensemble_summary: ensembleSummary,
    feature_correlation: featCorr,
    quant_metrics: qm,
    permutation_importance: permImp,
    hpo,
    cross_validation: cv,
  } = diagnostics;
  const isBoosting = diagnostics.model_type === "xgboost" || diagnostics.model_type === "lightgbm";
  const isTreeHpo = hpo?.hpo_family === "tree";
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

        {/* Phase 4 Split Policy, Lookback, Fallback & Multi-Input Provenance Badges */}
        <div className="legend-row mono" style={{ fontSize: 11, gap: 6, flexWrap: "wrap", marginBottom: 6 }}>
          <span className="badge badge--neutral">
            split: {diagnostics.split_policy ?? split.split_policy ?? "purged_v2"}
          </span>
          <span className="badge badge--neutral">
            lookback: {diagnostics.lookback_mode ?? "bar_native"}
          </span>
          <span className="badge badge--neutral">
            {diagnostics.prediction_horizon_description ?? predictionHorizonDescription(diagnostics.prediction_horizon_bars ?? 5, diagnostics.lookback_mode, diagnostics.interval)}
          </span>
          {diagnostics.requested_feature_set && (
            <span
              className={`badge ${
                diagnostics.feature_fallback_reason ? "badge--warn" : "badge--pos"
              }`}
              title={diagnostics.feature_fallback_reason ?? undefined}
            >
              {diagnostics.requested_feature_set === (diagnostics.effective_feature_set ?? diagnostics.feature_set)
                ? `features: ${diagnostics.effective_feature_set ?? diagnostics.feature_set}`
                : `fallback: ${diagnostics.requested_feature_set} -> ${diagnostics.effective_feature_set}`}
            </span>
          )}
          {diagnostics.fundamentals_snapshot_sha256 && (
            <span className="badge badge--neutral" title={diagnostics.fundamentals_snapshot_sha256}>
              fund {diagnostics.fundamentals_snapshot_sha256.slice(0, 8)}
            </span>
          )}
          {diagnostics.calendar_snapshot_sha256 && (
            <span className="badge badge--neutral" title={diagnostics.calendar_snapshot_sha256}>
              cal {diagnostics.calendar_snapshot_sha256.slice(0, 8)}
            </span>
          )}
        </div>

        {diagnostics.feature_fallback_reason && (
          <div
            className="validation-banner"
            style={{ marginBottom: 8, fontSize: 11.5 }}
            role="status"
          >
            <strong>Feature fallback applied:</strong>{" "}
            <span className="mono">{diagnostics.requested_feature_set}</span> &rarr;{" "}
            <span className="mono">{diagnostics.effective_feature_set}</span> ({diagnostics.feature_fallback_reason})
          </div>
        )}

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

        {diagnostics.purge_summary && (diagnostics.purge_summary.total_purged_rows ?? 0) > 0 && (
          <div className="field__hint mono" style={{ marginTop: 4, fontSize: 11 }}>
            Purged total: {diagnostics.purge_summary.total_purged_rows} row(s)
            {diagnostics.purge_summary.purged_train_to_val ? ` · tr→val ${diagnostics.purge_summary.purged_train_to_val}` : ""}
            {diagnostics.purge_summary.purged_val_to_tune ? ` · val→tune ${diagnostics.purge_summary.purged_val_to_tune}` : ""}
            {diagnostics.purge_summary.purged_tune_to_test ? ` · tune→test ${diagnostics.purge_summary.purged_tune_to_test}` : ""}
            {diagnostics.purge_summary.purged_val_to_test ? ` · val→test ${diagnostics.purge_summary.purged_val_to_test}` : ""}
            {diagnostics.purge_summary.purged_train_to_test ? ` · tr→test ${diagnostics.purge_summary.purged_train_to_test}` : ""}
          </div>
        )}

        {diagnostics.pit_disclosures && diagnostics.pit_disclosures.length > 0 && (
          <details style={{ marginTop: 8, fontSize: 11.5 }}>
            <summary style={{ cursor: "pointer", fontWeight: 600, color: "var(--muted)" }}>
              Point-in-time &amp; data disclosures ({diagnostics.pit_disclosures.length})
            </summary>
            <ul style={{ margin: "6px 0 0 18px", padding: 0, display: "flex", flexDirection: "column", gap: 4 }}>
              {diagnostics.pit_disclosures.map((note, idx) => (
                <li key={idx} style={{ color: "var(--muted)", lineHeight: 1.4 }}>
                  {note}
                </li>
              ))}
            </ul>
          </details>
        )}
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
          <LossConvergenceChart
            lossHistory={diagnostics.loss_history}
            theme={theme}
            stepLabel={isBoosting ? "Round" : "Epoch"}
            tickPrefix={isBoosting ? "R" : "E"}
          />
        </div>
      </div>

      {/* Soft-Voting Meta-Ensemble Breakdown */}
      {ensembleSummary && (
        <div className="panel">
          <div className="panel__header">
            <div className="panel__title-group">
              <h3 className="panel__title">Soft-Voting Meta-Ensemble member breakdown</h3>
              <span className="badge badge--pos">
                {ensembleSummary.weighting === "val_auc" ? "Val-AUC weighted" : "Equal weighted"}
              </span>
            </div>
            <div className="legend-row mono" style={{ fontSize: 12 }}>
              <span>Agreement: <strong>{(ensembleSummary.agreement_rate * 100).toFixed(1)}%</strong></span>
              <span>Pairwise corr: <strong>{ensembleSummary.pairwise_prob_corr.toFixed(2)}</strong></span>
            </div>
          </div>
          <div className="table-wrap">
            <table className="trade-table trade-table--compact">
              <thead>
                <tr>
                  <th>Member</th>
                  <th className="num">Weight</th>
                  <th className="num">Val AUC</th>
                  <th className="num">Test AUC</th>
                  <th className="num">Test Acc</th>
                  <th className="num">Test F1</th>
                </tr>
              </thead>
              <tbody>
                {ensembleSummary.members.map((mem) => (
                  <tr key={mem.model_type}>
                    <td>{mem.label}</td>
                    <td className="num mono">{(mem.weight * 100).toFixed(1)}%</td>
                    <td className="num mono">{mem.val_auc.toFixed(3)}</td>
                    <td className="num mono">{mem.test_auc.toFixed(3)}</td>
                    <td className="num mono">{(mem.test_accuracy * 100).toFixed(1)}%</td>
                    <td className="num mono">{mem.test_f1.toFixed(3)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Hyperparameter Tuning Leaderboard (Separated Set) */}
      {hpo && hpo.enabled && (
        <div className="panel">
          <div className="panel__header">
            <div className="panel__title-group">
              <h3 className="panel__title">
                {isTreeHpo ? "Tree ensemble" : "PyTorch"} hyperparameter tuning (separated Tune set)
              </h3>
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
                {isTreeHpo ? (
                  <tr>
                    <th className="num">Trial</th>
                    <th className="num">Trees</th>
                    <th className="num">Depth</th>
                    <th className="num">LR</th>
                    <th className="num">Sub</th>
                    <th className="num">Col</th>
                    <th className="num">Leaves/Leaf</th>
                    <th className="num">AUC</th>
                    <th className="num">F1</th>
                    <th className="num">Loss</th>
                    <th className="num">Time</th>
                  </tr>
                ) : (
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
                )}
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
                    {isTreeHpo ? (
                      <>
                        <td className="num">{tr.best_iteration ?? tr.n_estimators ?? "—"}</td>
                        <td className="num">{tr.max_depth ?? "—"}</td>
                        <td className="num">{tr.learning_rate}</td>
                        <td className="num">{tr.subsample ?? "—"}</td>
                        <td className="num">{tr.colsample_bytree ?? "—"}</td>
                        <td className="num">{tr.num_leaves ?? tr.min_samples_leaf ?? "—"}</td>
                      </>
                    ) : (
                      <>
                        <td className="num">{tr.hidden_dim ?? "—"}</td>
                        <td className="num">{tr.learning_rate}</td>
                        <td className="num">{tr.dropout ?? "—"}</td>
                        <td className="num">{tr.num_layers ?? "—"}</td>
                        <td className="num">{tr.seq_len ?? "—"}</td>
                      </>
                    )}
                    <td className="num">{tr.tune_roc_auc.toFixed(3)}</td>
                    <td className="num">{tr.tune_f1.toFixed(3)}</td>
                    <td className="num">{tr.tune_log_loss.toFixed(4)}</td>
                    {!isTreeHpo && <td className="num">{tr.epochs_run}</td>}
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

      {/* Quant Researcher Diagnostics Strip */}
      {qm && (
        <div className="panel" style={{ padding: 14 }}>
          <div className="panel__header" style={{ marginBottom: 10 }}>
            <div className="panel__title-group">
              <h3 className="panel__title">Quant researcher model diagnostics</h3>
              <span className="badge badge--neutral">Out-of-sample test set</span>
            </div>
            <span className="field__hint mono">
              Q5–Q1 Spread: {(qm.q5_minus_q1_spread * 100 >= 0 ? "+" : "")}
              {(qm.q5_minus_q1_spread * 100).toFixed(2)}%
            </span>
          </div>

          <div className="v3-quant-kpi-grid">
            <div className="kpi-card">
              <div className="kpi-card__label">Spearman IC</div>
              <div className={`kpi-card__value ${qm.spearman_ic > 0 ? "kpi-card__value--pos" : qm.spearman_ic < 0 ? "kpi-card__value--neg" : ""}`} style={{ fontSize: 16 }}>
                {qm.spearman_ic >= 0 ? "+" : ""}
                {qm.spearman_ic.toFixed(3)}
              </div>
              <div className="kpi-card__sub mono">t = {qm.ic_t_stat.toFixed(2)}</div>
            </div>
            <div className="kpi-card">
              <div className="kpi-card__label">Matthews MCC</div>
              <div className={`kpi-card__value ${qm.mcc >= 0.2 ? "kpi-card__value--pos" : ""}`} style={{ fontSize: 16 }}>
                {qm.mcc.toFixed(3)}
              </div>
              <div className="kpi-card__sub mono">Imbalance-safe</div>
            </div>
            <div className="kpi-card">
              <div className="kpi-card__label">Balanced acc</div>
              <div className="kpi-card__value" style={{ fontSize: 16 }}>
                {(qm.balanced_accuracy * 100).toFixed(1)}%
              </div>
              <div className="kpi-card__sub mono">(TPR + TNR) / 2</div>
            </div>
            <div className="kpi-card">
              <div className="kpi-card__label">PR-AUC</div>
              <div className="kpi-card__value" style={{ fontSize: 16 }}>
                {qm.pr_auc.toFixed(3)}
              </div>
              <div className="kpi-card__sub mono">Precision-Recall</div>
            </div>
            <div className="kpi-card">
              <div className="kpi-card__label">Brier score</div>
              <div className="kpi-card__value" style={{ fontSize: 16 }}>
                {qm.brier_score.toFixed(4)}
              </div>
              <div className="kpi-card__sub mono">Lower better</div>
            </div>
            <div className="kpi-card">
              <div className="kpi-card__label">Log loss</div>
              <div className="kpi-card__value" style={{ fontSize: 16 }}>
                {qm.log_loss.toFixed(4)}
              </div>
              <div className="kpi-card__sub mono">ECE {(qm.ece * 100).toFixed(1)}%</div>
            </div>
            <div className="kpi-card">
              <div className="kpi-card__label">Signal flip rate</div>
              <div className="kpi-card__value" style={{ fontSize: 16 }}>
                {(qm.flip_rate * 100).toFixed(1)}%
              </div>
              <div className="kpi-card__sub mono">Regime turnover</div>
            </div>
            <div className="kpi-card">
              <div className="kpi-card__label">Avg streak</div>
              <div className="kpi-card__value" style={{ fontSize: 16 }}>
                {qm.avg_regime_streak.toFixed(1)}d
              </div>
              <div className="kpi-card__sub mono">Mean regime hold</div>
            </div>
          </div>
        </div>
      )}

      {/* Probability Quintiles & Calibration Curve */}
      {qm && (qm.quintiles.length > 0 || qm.calibration_bins.length > 0) && (
        <div className="v3-two-col-charts">
          <div className="panel" style={{ padding: 12 }}>
            <div className="panel__header" style={{ marginBottom: 6 }}>
              <span className="sidebar-section__title">Prob. quintile 5d forward return</span>
              <span className="field__hint mono">
                Q5–Q1: {(qm.q5_minus_q1_spread * 100 >= 0 ? "+" : "")}
                {(qm.q5_minus_q1_spread * 100).toFixed(2)}%
              </span>
            </div>
            <svg viewBox="0 0 310 155" style={{ width: "100%", height: "auto", display: "block" }}>
              {(() => {
                const qs = qm.quintiles;
                if (qs.length === 0) return null;
                const vals = qs.map((q) => q.mean_fwd_return * 100);
                const minY = Math.min(0, ...vals);
                const maxY = Math.max(0.2, ...vals);
                const span = Math.max(0.2, maxY - minY);
                const padL = 38;
                const padR = 10;
                const padT = 12;
                const padB = 24;
                const plotW = 310 - padL - padR;
                const plotH = 155 - padT - padB;
                const yOf = (v: number) => padT + ((maxY - v) / span) * plotH;
                const zeroY = yOf(0);
                const stepW = plotW / qs.length;
                const barW = Math.min(34, stepW * 0.56);
                const txt = theme === "dark" ? "#8a96a6" : "#526071";
                const gCol = theme === "dark" ? "rgba(232,240,250,0.08)" : "rgba(15,23,42,0.08)";
                return (
                  <g>
                    <line x1={padL} y1={zeroY} x2={310 - padR} y2={zeroY} stroke={gCol} />
                    <text x={padL - 4} y={yOf(maxY) + 4} textAnchor="end" fill={txt} fontSize={9.5} fontFamily="JetBrains Mono, monospace">
                      {maxY.toFixed(1)}%
                    </text>
                    <text x={padL - 4} y={yOf(minY)} textAnchor="end" fill={txt} fontSize={9.5} fontFamily="JetBrains Mono, monospace">
                      {minY.toFixed(1)}%
                    </text>
                    {qs.map((q, i) => {
                      const val = q.mean_fwd_return * 100;
                      const cx = padL + i * stepW + stepW / 2;
                      const yTop = val >= 0 ? yOf(val) : zeroY;
                      const h = Math.abs(yOf(val) - zeroY);
                      return (
                        <g key={q.bucket}>
                          <rect
                            x={cx - barW / 2}
                            y={yTop}
                            width={barW}
                            height={Math.max(2, h)}
                            rx={2}
                            fill={val >= 0 ? "var(--pos)" : "var(--neg)"}
                            opacity={0.85}
                          >
                            <title>{`${q.bucket} (n=${q.count}): mean fwd ${val.toFixed(2)}%, bull ${(q.bullish_rate * 100).toFixed(0)}%`}</title>
                          </rect>
                          <text x={cx} y={155 - 6} textAnchor="middle" fill={txt} fontSize={10} fontFamily="JetBrains Mono, monospace">
                            {q.bucket}
                          </text>
                        </g>
                      );
                    })}
                  </g>
                );
              })()}
            </svg>
          </div>

          <div className="panel" style={{ padding: 12 }}>
            <div className="panel__header" style={{ marginBottom: 6 }}>
              <span className="sidebar-section__title">Probability calibration curve</span>
              <span className="field__hint mono">ECE {(qm.ece * 100).toFixed(1)}%</span>
            </div>
            <svg viewBox="0 0 310 155" style={{ width: "100%", height: "auto", display: "block" }}>
              {(() => {
                const bins = qm.calibration_bins;
                const padL = 38;
                const padR = 14;
                const padT = 12;
                const padB = 24;
                const plotW = 310 - padL - padR;
                const plotH = 155 - padT - padB;
                const xOf = (p: number) => padL + Math.max(0, Math.min(1, p)) * plotW;
                const yOf = (r: number) => padT + (1 - Math.max(0, Math.min(1, r))) * plotH;
                const txt = theme === "dark" ? "#8a96a6" : "#526071";
                const gCol = theme === "dark" ? "rgba(232,240,250,0.08)" : "rgba(15,23,42,0.08)";
                const linePts = bins.map((b) => `${xOf(b.mean_pred_prob).toFixed(1)},${yOf(b.empirical_bull_rate).toFixed(1)}`).join(" ");
                return (
                  <g>
                    {[0, 0.5, 1].map((v) => (
                      <line key={v} x1={padL} y1={yOf(v)} x2={310 - padR} y2={yOf(v)} stroke={gCol} />
                    ))}
                    <line x1={xOf(0)} y1={yOf(0)} x2={xOf(1)} y2={yOf(1)} stroke={txt} strokeDasharray="3 3" opacity={0.6} />
                    <polyline fill="none" stroke="var(--action)" strokeWidth={2} points={linePts} />
                    {bins.map((b, i) => (
                      <circle
                        key={i}
                        cx={xOf(b.mean_pred_prob)}
                        cy={yOf(b.empirical_bull_rate)}
                        r={3.5}
                        fill="var(--action)"
                      >
                        <title>{`${b.bin_label} (n=${b.count}): Pred ${(b.mean_pred_prob * 100).toFixed(0)}% vs Empirical ${(b.empirical_bull_rate * 100).toFixed(0)}%`}</title>
                      </circle>
                    ))}
                    <text x={padL - 4} y={yOf(1) + 4} textAnchor="end" fill={txt} fontSize={9.5} fontFamily="JetBrains Mono, monospace">100%</text>
                    <text x={padL - 4} y={yOf(0)} textAnchor="end" fill={txt} fontSize={9.5} fontFamily="JetBrains Mono, monospace">0%</text>
                    <text x={padL} y={155 - 6} fill={txt} fontSize={9.5} fontFamily="JetBrains Mono, monospace">0.0</text>
                    <text x={310 - padR} y={155 - 6} textAnchor="end" fill={txt} fontSize={9.5} fontFamily="JetBrains Mono, monospace">1.0</text>
                  </g>
                );
              })()}
            </svg>
          </div>
        </div>
      )}

      {/* Feature Correlation Heatmap (Train Split Only) */}
      {featCorr && featCorr.labels.length > 0 && (
        <div className="panel" style={{ padding: 14 }}>
          <div className="panel__header" style={{ marginBottom: 8 }}>
            <div className="panel__title-group">
              <h3 className="panel__title">Feature correlation heatmap (Train split)</h3>
              <span className="badge badge--neutral">{featCorr.labels.length}x{featCorr.labels.length}</span>
            </div>
            <span className="field__hint mono">
              {corrHover
                ? `${featCorr.labels[corrHover.i]} × ${featCorr.labels[corrHover.j]}: r = ${featCorr.matrix[corrHover.i][corrHover.j].toFixed(2)}`
                : "Hover cell for exact Pearson r"}
            </span>
          </div>

          <div
            className="v3-fcorr-grid"
            style={{
              gridTemplateColumns: `76px repeat(${featCorr.labels.length}, minmax(0, 1fr))`,
            }}
            onMouseLeave={() => setCorrHover(null)}
          >
            <div />
            {featCorr.labels.map((lbl, cIdx) => (
              <div key={`fc-h-${cIdx}`} className="v3-fcorr-head mono" title={lbl}>
                {featCorr.labels.length > 8 ? `F${cIdx + 1}` : shortFeatLabel(lbl)}
              </div>
            ))}
            {featCorr.matrix.map((row, rIdx) => (
              <Fragment key={`fc-r-${rIdx}`}>
                <div className="v3-fcorr-rowlbl mono" title={featCorr.labels[rIdx]}>
                  {featCorr.labels.length > 8
                    ? `${rIdx < featCorr.labels.length - 1 ? `F${rIdx + 1}` : "TGT"} ${shortFeatLabel(featCorr.labels[rIdx])}`
                    : shortFeatLabel(featCorr.labels[rIdx])}
                </div>
                {row.map((val, cIdx) => (
                  <div
                    key={`fc-c-${rIdx}-${cIdx}`}
                    className="v3-fcorr-cell mono"
                    style={{ background: fcorrBg(val) }}
                    onMouseEnter={() => setCorrHover({ i: rIdx, j: cIdx })}
                    title={`${featCorr.labels[rIdx]} × ${featCorr.labels[cIdx]}: ${val.toFixed(3)}`}
                  >
                    {featCorr.labels.length <= 7 ? val.toFixed(2) : ""}
                  </div>
                ))}
              </Fragment>
            ))}
          </div>

          {featCorr.high_collinearity_pairs.length > 0 && (
            <div className="v3-collinear-row">
              <span className="field__hint">Collinear (|r| &ge; 0.75):</span>
              {featCorr.high_collinearity_pairs.slice(0, 5).map((p) => (
                <span key={`${p.feature_a}-${p.feature_b}`} className="badge badge--neutral mono">
                  {p.feature_a} ~ {p.feature_b} ({p.corr.toFixed(2)})
                </span>
              ))}
            </div>
          )}
        </div>
      )}

      {/* Native Tree Feature Importance */}
      {nativeImp && nativeImp.length > 0 && (
        <div className="panel" style={{ padding: 14 }}>
          <div className="panel__header" style={{ marginBottom: 10 }}>
            <h3 className="panel__title">Native feature importance ({diagnostics.model_label})</h3>
            <span className="badge badge--neutral">Gain / Split Share</span>
          </div>
          <div className="weights-list">
            {(() => {
              const maxImp = Math.max(0.0001, ...nativeImp.map((p) => p.importance));
              return nativeImp.slice(0, 14).map((item) => {
                const pct = (item.importance / maxImp) * 100;
                return (
                  <div key={item.feature} className="weight-row">
                    <span className="mono" style={{ color: "var(--ink-secondary)" }}>
                      {item.feature}
                    </span>
                    <div className="weight-bar-track">
                      <div
                        className="weight-bar-fill"
                        style={{
                          width: `${Math.max(2, pct)}%`,
                          background: "var(--pos)",
                        }}
                      />
                    </div>
                    <span className="mono" style={{ textAlign: "right", color: "var(--pos)" }}>
                      {(item.importance * 100).toFixed(1)}%
                    </span>
                  </div>
                );
              });
            })()}
          </div>
        </div>
      )}

      {/* Out-of-Sample Permutation Feature Importance */}
      {permImp && permImp.length > 0 && (
        <div className="panel" style={{ padding: 14 }}>
          <div className="panel__header" style={{ marginBottom: 10 }}>
            <h3 className="panel__title">Permutation feature importance ({diagnostics.model_label})</h3>
            <span className="badge badge--neutral">&Delta; ROC-AUC (5 shuffles)</span>
          </div>
          <div className="weights-list">
            {(() => {
              const maxImp = Math.max(0.0001, ...permImp.map((p) => Math.abs(p.auc_drop)));
              return permImp.slice(0, 10).map((item) => {
                const pct = (Math.abs(item.auc_drop) / maxImp) * 100;
                const isPos = item.auc_drop >= 0;
                return (
                  <div key={item.feature} className="weight-row">
                    <span className="mono" style={{ color: "var(--ink-secondary)" }} title={`Prob shift: ${item.prob_shift.toFixed(4)}`}>
                      {item.feature}
                    </span>
                    <div className="weight-bar-track">
                      <div
                        className="weight-bar-fill"
                        style={{
                          width: `${Math.max(2, pct)}%`,
                          background: isPos ? "var(--action)" : "var(--bench)",
                        }}
                      />
                    </div>
                    <span className="mono" style={{ textAlign: "right", color: isPos ? "var(--pos)" : "var(--muted)" }}>
                      {isPos ? "+" : ""}
                      {item.auc_drop.toFixed(4)}
                    </span>
                  </div>
                );
              });
            })()}
          </div>
        </div>
      )}
    </div>
  );
}
