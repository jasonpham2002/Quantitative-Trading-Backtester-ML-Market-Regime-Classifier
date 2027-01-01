import type { ParamValue, StrategyParamSchema } from "../types/backtest";

interface DynamicParamFieldProps {
  param: StrategyParamSchema;
  value: ParamValue;
  onChange: (name: string, next: ParamValue) => void;
  disabled?: boolean;
  disabledNote?: string;
  hint?: string;
}

export function DynamicParamField({
  param,
  value,
  onChange,
  disabled = false,
  disabledNote,
  hint,
}: DynamicParamFieldProps) {
  const inputId = `param-${param.name}`;

  if (param.type === "boolean") {
    const checked = Boolean(value);
    return (
      <div className={`toggle-row ${disabled ? "field--disabled" : ""}`}>
        <label className="field__label" htmlFor={inputId}>
          {param.label}
        </label>
        <button
          id={inputId}
          type="button"
          role="switch"
          aria-checked={checked}
          disabled={disabled}
          className={`switch-btn ${checked ? "switch-btn--on" : ""}`}
          onClick={() => onChange(param.name, !checked)}
        >
          <span className="switch-thumb" />
        </button>
      </div>
    );
  }

  if (param.type === "multiselect" && param.options) {
    const selected = Array.isArray(value)
      ? value.map(String)
      : Array.isArray(param.default)
      ? param.default.map(String)
      : [];
    const toggleOpt = (optVal: string) => {
      if (disabled) return;
      const exists = selected.includes(optVal);
      const next = exists ? selected.filter((v) => v !== optVal) : [...selected, optVal];
      onChange(param.name, next);
    };
    return (
      <div className={`field ${disabled ? "field--disabled" : ""}`}>
        <div className="field__label-row">
          <label className="field__label">{param.label}</label>
          <span className="field__hint mono">{selected.length} selected</span>
        </div>
        <div className="multiselect-grid" role="group" aria-label={param.label}>
          {param.options.map((opt) => {
            const checked = selected.includes(opt.value);
            return (
              <label
                key={opt.value}
                className={`multiselect-chip ${checked ? "multiselect-chip--active" : ""}`}
              >
                <input
                  type="checkbox"
                  checked={checked}
                  disabled={disabled}
                  onChange={() => toggleOpt(opt.value)}
                />
                <span>{opt.label}</span>
              </label>
            );
          })}
        </div>
        {selected.length < 2 && (
          <span className="field__hint" style={{ color: "var(--neg)" }}>
            Select at least 2 member models.
          </span>
        )}
      </div>
    );
  }

  if (param.type === "select" && param.options) {
    return (
      <div className={`field ${disabled ? "field--disabled" : ""}`}>
        <label className="field__label" htmlFor={inputId}>
          {param.label}
        </label>
        <select
          id={inputId}
          className="select"
          disabled={disabled}
          value={String(value)}
          onChange={(e) => onChange(param.name, e.target.value)}
        >
          {param.options.map((opt) => (
            <option key={opt.value} value={opt.value} disabled={Boolean(opt.disabled)}>
              {opt.label}
            </option>
          ))}
        </select>
      </div>
    );
  }

  const numVal = typeof value === "number" ? value : Number(value);
  const min = param.min ?? 0;
  const max = param.max ?? 100;
  const step = param.step ?? 1;

  const handleNumericChange = (raw: string) => {
    const parsed = param.type === "integer" ? parseInt(raw, 10) : parseFloat(raw);
    if (!Number.isNaN(parsed)) {
      onChange(param.name, parsed);
    }
  };

  return (
    <div className={`field ${disabled ? "field--disabled" : ""}`}>
      <div className="field__label-row">
        <label className="field__label" htmlFor={inputId}>
          {param.label}
        </label>
        {disabled && disabledNote && (
          <span className="field__hint" style={{ fontSize: 12 }}>
            {disabledNote}
          </span>
        )}
      </div>
      <div className="slider-pair">
        <input
          type="range"
          aria-describedby={hint ? `${inputId}-help` : undefined}
          className="slider"
          aria-label={`${param.label} slider`}
          disabled={disabled}
          min={min}
          max={max}
          step={step}
          value={Number.isFinite(numVal) ? numVal : Number(param.default)}
          onChange={(e) => handleNumericChange(e.target.value)}
        />
        <input
          id={inputId}
          type="number"
          aria-describedby={hint ? `${inputId}-help` : undefined}
          className="input input--mono"
          disabled={disabled}
          min={min}
          max={max}
          step={step}
          value={Number.isFinite(numVal) ? numVal : Number(param.default)}
          onChange={(e) => handleNumericChange(e.target.value)}
        />
      </div>
      {hint && <span id={`${inputId}-help`} className="field__hint">{hint}</span>}
    </div>
  );
}
