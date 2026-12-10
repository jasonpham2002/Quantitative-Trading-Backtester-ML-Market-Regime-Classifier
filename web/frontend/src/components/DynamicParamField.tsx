import type { StrategyParamSchema } from "../types/backtest";

interface DynamicParamFieldProps {
  param: StrategyParamSchema;
  value: number | string | boolean;
  onChange: (name: string, next: number | string | boolean) => void;
  disabled?: boolean;
  disabledNote?: string;
}

export function DynamicParamField({
  param,
  value,
  onChange,
  disabled = false,
  disabledNote,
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
            <option key={opt.value} value={opt.value}>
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
          className="input input--mono"
          disabled={disabled}
          min={min}
          max={max}
          step={step}
          value={Number.isFinite(numVal) ? numVal : Number(param.default)}
          onChange={(e) => handleNumericChange(e.target.value)}
        />
      </div>
    </div>
  );
}
