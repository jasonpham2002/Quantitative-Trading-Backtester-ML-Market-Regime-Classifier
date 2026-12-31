"""Provider-backed paper warmup, frozen models and target-free decisions.

The engine owns artifact publication and the SQLite transaction. These functions
never create fills, write the ledger, open streams or retrain a recovered session.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import io
import json
import math
from pathlib import Path
import sys
from typing import Any

import joblib
import numpy as np
import pandas as pd

_ROOT = Path(__file__).resolve().parents[2]
for _path in (_ROOT / "Trading Strategies Backtesting System", _ROOT / "Market_Regime_Prediction"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

import engine
from ensemble_models import ENSEMBLE_MODELS, SEQUENTIAL_MODELS, TORCH_MODELS
from LogisticRegression import LogisticRegression
from market_calendar import get_market_calendar
from pipeline import get_shared_cache, resolve_and_validate_phase4_options, to_interval_frame
from preprocessing_pipeline import FEATURE_SCHEMA_VERSION, Pipeline, TRANSFORM_VERSION
from tv_cache import MarketDataCache
from tv_symbols import split_canonical_symbol, validate_symbol_input

_FIELDS = ("open", "high", "low", "close", "volume")
_SCHEMA = "paper_strategy_v1"


def _json(value: Any) -> bytes:
    return json.dumps(engine._sanitize_value(value), sort_keys=True, allow_nan=False).encode()


def _options(config: dict) -> tuple[str, dict, dict]:
    symbol = validate_symbol_input(config.get("canonical_symbol") or config.get("dataset_id"))
    split_canonical_symbol(symbol)
    strategy = config.get("strategy", "MACrossover")
    if strategy not in {"MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"}:
        raise ValueError(f"Unsupported paper strategy {strategy!r}")
    params = dict(config.get("params") or {})
    engine.validate_strategy_params(strategy, params, kind="backtest")
    options = resolve_and_validate_phase4_options(config, params)
    if any(options.get(key) for key in ("snapshot_sha256", "replay_manifest_id", "input_manifest_id")):
        raise ValueError("Paper sessions require current provider data, not historical replay pins")
    return symbol, params, options


def _identity(config: dict, symbol: str, params: dict, options: dict) -> dict:
    return {"symbol": symbol, "strategy": config.get("strategy", "MACrossover"), "params": params,
            "interval": config.get("interval") or "1D", "adjustment": config.get("adjustment") or "splits",
            "session_type": config.get("session_type") or "regular",
            **{key: options[key] for key in ("feature_set", "split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days", "include_missing_flags", "non_equity_fallback")}}


def _cache(provider: Any) -> MarketDataCache:
    return provider if isinstance(provider, MarketDataCache) else get_shared_cache(provider=provider)


def _bar(raw: dict) -> dict:
    timestamp = raw.get("timestamp")
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, np.integer)) or timestamp < 0:
        raise ValueError("Paper bar timestamp must be a nonnegative integer UTC second")
    result = {"timestamp": int(timestamp)}
    for field in _FIELDS:
        value = raw.get(field)
        if field == "volume" and (value is None or pd.isna(value)):
            result[field] = None
        elif isinstance(value, bool) or not isinstance(value, (int, float, np.number)) or not math.isfinite(value):
            raise ValueError(f"Invalid paper bar {field}")
        else:
            result[field] = float(value)
    if any(result[field] <= 0 for field in _FIELDS[:4]):
        raise ValueError("Paper OHLC prices must be positive")
    if result["high"] < max(result["open"], result["close"], result["low"]) or result["low"] > min(result["open"], result["close"]):
        raise ValueError("Invalid paper OHLC bounds")
    if result["volume"] is not None and result["volume"] < 0:
        raise ValueError("Paper volume cannot be negative")
    return result


def _records(frame: pd.DataFrame) -> list[dict]:
    return [_bar({"timestamp": int(pd.Timestamp(ts).timestamp()), **{name: row[name.title()] for name in _FIELDS}})
            for ts, row in frame.iterrows()]


def _frame(bars: list[dict], config: dict, calendar_id: str) -> pd.DataFrame:
    validated = [_bar(bar) for bar in bars]
    stamps = [bar["timestamp"] for bar in validated]
    if not stamps or stamps != sorted(set(stamps)):
        raise ValueError("Paper bars must be nonempty, ordered and unique")
    frame = pd.DataFrame([{name.title(): bar[name] for name in _FIELDS} for bar in validated],
                         index=pd.to_datetime(stamps, unit="s", utc=True))
    return to_interval_frame(frame, interval=config.get("interval") or "1D", calendar_id=calendar_id)


def _fetch(config: dict, provider: Any, *, start: str | None = None, refresh: bool = False):
    symbol, params, _ = _options(config)
    base = params.get("base_strategy", config.get("strategy", "MACrossover"))
    minimum = int(params.get("time_window", 14)) + 1 if base == "RSIMeanReversion" else int(params.get("long_window", 50))
    if config.get("strategy") in {"PureMLStrategy", "MLHybridStrategy"}:
        minimum = max(minimum, 150)
    result = _cache(provider).get_ohlcv(
        symbol, interval=config.get("interval") or "1D", start_date=start or config.get("start_date"),
        end_date=config.get("end_date"),
        adjustment=config.get("adjustment") or "splits", session_type=config.get("session_type") or "regular",
        drop_incomplete_last_bar=True, allow_partial_history=bool(config.get("allow_partial_history", False)),
        force_refresh=refresh, min_required_rows=minimum,
    )
    if result.coverage.decision == "REJECT" or not result.provenance.finalized_only:
        raise ValueError("Paper warmup requires accepted finalized historical coverage")
    return result


def _feature_inputs(config: dict, result, frame: pd.DataFrame, provider: Any, *, refresh: bool) -> tuple[dict, dict, dict]:
    symbol, params, options = _options(config)
    model_type = params.get("model_type", "xgboost" if config["strategy"] == "PureMLStrategy" else "logistic_regression")
    feature_set = options["feature_set"] or ("basic" if model_type == "logistic_regression" else "extended")
    provenance = result.provenance.to_dict()
    calendar, funds, split_close, metadata = engine._prepare_phase4_ml_inputs(
        dataset_id=symbol, ticker=symbol, window_df=frame, full_df=frame, data_provenance=provenance,
        feature_set=feature_set, interval=config.get("interval") or "1D",
        adjustment=config.get("adjustment") or "splits", session_type=config.get("session_type") or "regular",
        phase4_cfg=options, cache=_cache(provider), force_refresh=refresh,
        drop_incomplete_last_bar=True, defer_manifest_write=True,
    )
    def encode(value):
        return None if value is None else value.to_json(orient="table", date_format="iso", double_precision=15)
    inputs = {"calendar": encode(calendar), "fundamentals": {key: encode(df) for key, df in (funds or {}).items()},
              "split_close": encode(split_close.to_frame("Close")) if split_close is not None else None}
    kwargs = {"ticker": symbol, "feature_set": feature_set, "transform_version": TRANSFORM_VERSION,
              "interval": config.get("interval") or "1D", "calendar_id": provenance["calendar_id"],
              "session_type": config.get("session_type") or "regular",
              **{key: options[key] for key in ("split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days", "include_missing_flags", "non_equity_fallback")},
              **{key: metadata.get(key) for key in ("asset_class", "trading_currency", "statement_currency")}}
    return inputs, kwargs, {"provenance": provenance, "metadata": metadata}


def _pipeline(frame: pd.DataFrame, kwargs: dict, inputs: dict) -> Pipeline:
    def decode(value):
        return None if value is None else pd.read_json(io.StringIO(value), orient="table")
    split = decode(inputs.get("split_close"))
    return Pipeline(frame, **kwargs, calendar_df=decode(inputs.get("calendar")),
                    fundamental_series={key: decode(value) for key, value in inputs.get("fundamentals", {}).items()} or None,
                    split_adjusted_close=split["Close"] if split is not None else None)


def _save_model(model: Any, model_type: str, artifacts: dict[str, bytes], prefix: str = "weights") -> dict:
    buffer = io.BytesIO()
    if model_type == "logistic_regression":
        np.savez(buffer, w=model.w)
        name = prefix + ".npz"
    elif model_type in TORCH_MODELS:
        import torch
        keys = ("model_name", "input_dim", "seq_len", "hidden_dim", "num_layers", "dropout", "batch_size", "nhead", "dim_feedforward", "filters", "cell_type")
        torch.save({"architecture": {key: getattr(model, key) for key in keys},
                    "state_dict": {key: value.detach().cpu() for key, value in model.model.state_dict().items()}}, buffer)
        name = prefix + ".pt"
    elif model_type in ENSEMBLE_MODELS:
        members = []
        for index, member in enumerate(model.fitted_members):
            members.append({**{key: value for key, value in member.items() if key != "model"},
                            "artifact": _save_model(member["model"], member["model_type"], artifacts, f"{prefix}_member_{index}")})
        return {"model_type": model_type, "members": members, "weighting": model.weighting}
    else:
        joblib.dump(model, buffer)
        name = prefix + ".joblib"
    artifacts[name] = buffer.getvalue()
    return {"model_type": model_type, "file": name, "sha256": hashlib.sha256(artifacts[name]).hexdigest()}


def _load_model(spec: dict, artifacts: dict[str, bytes]):
    model_type = spec["model_type"]
    if model_type in ENSEMBLE_MODELS:
        from ensemble_models import SoftVotingRegimeEnsemble
        model = SoftVotingRegimeEnsemble([member["model_type"] for member in spec["members"]], weighting=spec["weighting"])
        model.fitted_members = [{**{key: value for key, value in member.items() if key != "artifact"},
                                 "model": _load_model(member["artifact"], artifacts)} for member in spec["members"]]
        model.is_fitted = True
        return model
    raw = artifacts[spec["file"]]
    if hashlib.sha256(raw).hexdigest() != spec["sha256"]:
        raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
    buffer = io.BytesIO(raw)
    if model_type == "logistic_regression":
        model = LogisticRegression()
        with np.load(buffer, allow_pickle=False) as archive:
            model.w = archive["w"]
        if model.w.ndim != 2 or model.w.shape[1] != 1 or not np.isfinite(model.w).all():
            raise ValueError("Invalid frozen logistic weights")
        return model
    if model_type in TORCH_MODELS:
        import torch
        from torch_models import DeepRegimeClassifier
        saved = torch.load(buffer, map_location="cpu", weights_only=True)
        model = DeepRegimeClassifier(**saved["architecture"], device="cpu")
        model.model = model._build_model().to(model.device)
        model.model.load_state_dict(saved["state_dict"], strict=True)
        model.model.eval()
        model.is_fitted = True
        return model
    # Only locally published, checksum-verified files reach this trusted loader.
    return joblib.load(buffer)


def _warmup(config: dict, provider: Any) -> tuple[dict, dict[str, bytes], list[str]]:
    symbol, params, options = _options(config)
    result = _fetch(config, provider)
    bars = _records(result.df)
    calendar_id = result.provenance.calendar_id
    frame = _frame(bars, config, calendar_id)
    state = {"strategy_schema_version": _SCHEMA, "bars": bars, "calendar_id": calendar_id,
             "warmup_end_date": config.get("end_date"),
             "strategy_last_ts": bars[-1]["timestamp"], "last_processed_bar_ts": bars[-1]["timestamp"],
             "last_signal": 0, "prob_smooth_window": [], "corporate_actions": [],
             "warmup_snapshot_sha256": result.provenance.snapshot_sha256,
             "data_provenance": result.provenance.to_dict()}
    manifest = {"artifact_schema_version": _SCHEMA, "canonical_symbol": symbol,
                "inference_identity": _identity(config, symbol, params, options),
                "strategy": config.get("strategy", "MACrossover"), "params": params,
                "interval": config.get("interval") or "1D", "lookback_mode": options["lookback_mode"],
                "trained_window_start_utc": pd.Timestamp(result.df.index[0]).isoformat(),
                "trained_window_end_utc": pd.Timestamp(result.df.index[-1]).isoformat(),
                "warmup_snapshot_sha256": result.provenance.snapshot_sha256,
                "created_at_utc": pd.Timestamp.now(tz="UTC").isoformat()}
    artifacts = {}
    snapshots = [result.provenance.snapshot_sha256]
    if manifest["strategy"] in {"PureMLStrategy", "MLHybridStrategy"}:
        inputs, kwargs, context = _feature_inputs(config, result, frame, provider, refresh=False)
        pipe = _pipeline(frame, kwargs, inputs)
        pipe.generate_features()
        pipe.generate_target(horizon=options["prediction_horizon_bars"])
        clean = pipe.clean_and_prepare()
        effective = engine.resolve_effective_ml_params(manifest["strategy"], params)
        model_type = effective["model_type"]
        minimum = 120 if effective["enable_hpo"] else (80 if model_type in engine.VAL_SPLIT_MODELS else 50)
        if len(clean) < minimum:
            raise ValueError(f"INSUFFICIENT_WARMUP_OR_ML_MIN_ROWS: {len(clean)} < {minimum}")
        trained = engine._fit_regime_model_split(
            ml_pipe=pipe, strategy_id=manifest["strategy"], model_type=model_type, feature_set=kwargs["feature_set"], params=params,
            eval_threshold=float(params.get("entry_threshold", .45) if manifest["strategy"] == "PureMLStrategy" else params.get("threshold", .22)),
            smooth_window=int(params.get("smooth_window", 3)), train_ratio=effective["train_ratio"], val_ratio=effective.get("val_ratio", .15),
            enable_hpo=effective["enable_hpo"], hpo_budget=params.get("hpo_budget", "quick"), hpo_metric=params.get("hpo_metric", "roc_auc"),
            compute_diagnostics=False,
        )
        engine._record_phase4_fitted_transforms(context["provenance"], context["metadata"], [pipe.fitted_transform_state],
                                                cache=_cache(provider), ml_pipe=pipe)
        manifest.update(model=_save_model(trained["model"], model_type, artifacts), pipeline_kwargs=kwargs,
                        fitted_state=pipe.fitted_transform_state, feature_schema_version=FEATURE_SCHEMA_VERSION,
                        feature_names=pipe.feature_names, requested_feature_set=pipe.requested_feature_set,
                        effective_feature_set=pipe.effective_feature_set, horizon=options["prediction_horizon_bars"],
                        resolved_params=trained["resolved_ml_params"])
        manifest.update(model_type=model_type, scaler_mean=pipe.fitted_transform_state["mean_"],
                        scaler_std=pipe.fitted_transform_state["std_"],
                        macro_scales=pipe.fitted_transform_state.get("macro_scale_state"),
                        clip_bounds=(pipe.fitted_transform_state.get("fund_transform_state") or {}).get("winsor_bounds"),
                        seq_len=int(getattr(trained["model"], "seq_len", 1)),
                        weights_file=manifest["model"].get("file"), weights_sha256=manifest["model"].get("sha256"),
                        trained_window_start_utc=pipe.train_df.index[0].isoformat(),
                        trained_window_end_utc=pipe.train_df.index[-1].isoformat())
        state.update(feature_inputs=inputs, feature_context_asof_ts=int(pd.Timestamp.now(tz="UTC").timestamp()),
                     data_provenance=context["provenance"], pit_disclosures=pipe.pit_disclosures)
        snapshots.extend(ref["snapshot_sha256"] for ref in context["metadata"].get("snapshot_refs", []))
        if context["metadata"].get("input_manifest_id"):
            snapshots.append(context["metadata"]["input_manifest_id"])
    artifacts["strategy_manifest.json"] = _json(manifest)
    state["strategy_manifest_sha256"] = hashlib.sha256(artifacts["strategy_manifest.json"]).hexdigest()
    return state, artifacts, list(dict.fromkeys(sha for sha in snapshots if sha))


async def warmup(config: dict, provider: Any) -> tuple[dict, dict[str, bytes], list[str]]:
    return await asyncio.to_thread(_warmup, config, provider)


def _reconcile(config: dict, state: dict, provider: Any) -> dict:
    _options(config)
    if state.get("strategy_schema_version") != _SCHEMA:
        raise ValueError("CORRUPT_MUTABLE_STATE: unsupported strategy schema")
    previous = [_bar(bar) for bar in state["bars"]]
    start = pd.Timestamp(previous[0]["timestamp"], unit="s", tz="UTC").isoformat()
    config = {**config, "end_date": config.get("end_date") if config.get("end_date") != state.get("warmup_end_date") else None}
    result = _fetch(config, provider, start=start, refresh=True)
    incoming = _records(result.df)
    by_ts = {bar["timestamp"]: bar for bar in incoming}
    overlap = [bar for bar in previous if bar["timestamp"] in by_ts]
    cutoff = int(pd.Timestamp(config["end_date"]).timestamp()) if config.get("end_date") else None
    required_previous = [bar for bar in previous if cutoff is None or bar["timestamp"] <= cutoff]
    if not overlap or any(bar["timestamp"] not in by_ts for bar in required_previous):
        raise ValueError("RECONCILIATION_COVERAGE_LOSS")
    revised = any(any(not math.isclose(bar[key], by_ts[bar["timestamp"]][key], rel_tol=1e-8, abs_tol=1e-10)
                      for key in _FIELDS[:4]) for bar in overlap)
    actions = []
    source = provider.provider if isinstance(provider, MarketDataCache) else provider
    if hasattr(source, "get_corporate_actions"):
        actions = source.get_corporate_actions(config.get("canonical_symbol") or config["dataset_id"],
                                                 start_utc=pd.Timestamp(previous[-1]["timestamp"], unit="s", tz="UTC").to_pydatetime())
        if not isinstance(actions, list):
            raise ValueError("Invalid corporate-action response")
        for action in actions:
            if not isinstance(action, dict) or not isinstance(action.get("id"), str) or not action["id"].strip():
                raise ValueError("Invalid corporate-action identity")
            if isinstance(action.get("timestamp"), bool) or not isinstance(action.get("timestamp"), int):
                raise ValueError("Invalid corporate-action timestamp")
            for key, default in (("split_ratio", 1.), ("dividend_per_share", 0.)):
                value = action.get(key, default)
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0 or (key == "split_ratio" and value == 0):
                    raise ValueError(f"Invalid corporate-action {key}")
        actions = [{"id": action["id"], "timestamp": action["timestamp"], "split_ratio": action.get("split_ratio", 1.),
                    "dividend_per_share": action.get("dividend_per_share", 0.)} for action in actions
                   if previous[-1]["timestamp"] < action["timestamp"] <= (cutoff or incoming[-1]["timestamp"])
                   and action["id"] not in state.get("applied_corporate_actions", [])
                   and (action.get("split_ratio", 1.) != 1. or action.get("dividend_per_share", 0.) > 0)]
    if revised and not actions:
        raise ValueError("CORPORATE_ACTION_RECONCILIATION_REQUIRED: revised OHLCV lacks authoritative split/dividend details")
    # Never splice refreshed adjusted prices into an unrevised historical prefix.
    if revised and incoming[0]["timestamp"] > previous[0]["timestamp"]:
        raise ValueError("RECONCILIATION_COVERAGE_LOSS")
    merged = {bar["timestamp"]: bar for bar in previous}
    merged.update(by_ts)
    updated = copy.deepcopy(state)
    updated.update(bars=[merged[ts] for ts in sorted(merged)], corporate_actions=actions,
                   last_processed_bar_ts=incoming[-1]["timestamp"], data_provenance=result.provenance.to_dict())
    if config.get("strategy") in {"PureMLStrategy", "MLHybridStrategy"}:
        frame = _frame(updated["bars"], config, result.provenance.calendar_id)
        inputs, _, context = _feature_inputs(config, result, frame, provider, refresh=True)
        updated.update(feature_inputs=inputs, feature_context_asof_ts=int(pd.Timestamp.now(tz="UTC").timestamp()),
                       data_provenance=context["provenance"])
    return updated


async def reconcile(config: dict, state: dict, provider: Any) -> dict:
    return await asyncio.to_thread(_reconcile, config, state, provider)


def decide(config: dict, state: dict, artifacts: dict[str, bytes], bar: dict) -> int:
    symbol, params, options = _options(config)
    raw_manifest = artifacts["strategy_manifest.json"]
    if state.get("strategy_schema_version") != _SCHEMA or hashlib.sha256(raw_manifest).hexdigest() != state.get("strategy_manifest_sha256"):
        raise ValueError("ARTIFACT_CHECKSUM_MISMATCH")
    manifest = json.loads(raw_manifest)
    if manifest["inference_identity"] != _identity(config, symbol, params, options):
        raise ValueError("Frozen paper strategy/config identity mismatch")
    current = _bar(bar)
    updated = copy.deepcopy(state)
    bars = {item["timestamp"]: item for item in updated["bars"]}
    bars[current["timestamp"]] = current
    updated["bars"] = [bars[ts] for ts in sorted(bars)]
    if current["timestamp"] <= state["strategy_last_ts"]:
        state.update(bars=updated["bars"])
        return int(state["last_signal"])
    frame = _frame([item for item in updated["bars"] if item["timestamp"] <= current["timestamp"]], config, state["calendar_id"])
    strategy = manifest["strategy"]
    if strategy in {"MACrossover", "RSIMeanReversion"}:
        technical, _ = engine._build_base_strategy(strategy, frame, frame, symbol, params)
        signal = int(technical.generate_signal().iloc[-1])
    else:
        close_ts = get_market_calendar(state["calendar_id"]).bar_close_utc(current["timestamp"], manifest["interval"],
                                                                                 config.get("session_type") or "regular").timestamp()
        if manifest["requested_feature_set"] in {"macro", "full_quant"} and close_ts > state["feature_context_asof_ts"]:
            raise ValueError("FEATURE_CONTEXT_REFRESH_REQUIRED: await reconcile before enriched inference")
        pipe = _pipeline(frame, manifest["pipeline_kwargs"], state["feature_inputs"])
        features, infer_df, _ = pipe.prepare_inference_features(fitted_state=manifest["fitted_state"])
        if infer_df.empty or infer_df.index[-1] != frame.index[-1]:
            raise ValueError("INSUFFICIENT_INFERENCE_FEATURES")
        model = _load_model(manifest["model"], artifacts)
        model_type = manifest["model"]["model_type"]
        sequence_length = int(getattr(model, "seq_len", 1))
        if model_type in SEQUENTIAL_MODELS:
            features = Pipeline.create_sequences(features, seq_len=sequence_length)
            infer_df = infer_df.iloc[sequence_length - 1:]
        elif model_type in ENSEMBLE_MODELS:
            sequence_length = max([int(member.get("seq_len") or 1) for member in model.fitted_members])
            if len(features) < sequence_length:
                raise ValueError("INSUFFICIENT_INFERENCE_CONTEXT")
            context, features = features[:sequence_length-1], features[sequence_length-1:]
            infer_df = infer_df.iloc[sequence_length-1:]
        if model_type in ENSEMBLE_MODELS:
            probs = np.asarray(model.predict_proba(features, prev_ctx_2d=context)).ravel()
        else:
            probs = np.asarray(model.predict_proba(features)).ravel()
        if len(probs) != len(infer_df) or not np.isfinite(probs).all() or ((probs < 0) | (probs > 1)).any():
            raise ValueError("Invalid frozen-model probability output")
        smooth_window = int(params.get("smooth_window", 3))
        smooth = pd.Series(probs, index=infer_df.index).rolling(smooth_window, min_periods=1).mean()
        old_ts = pd.Timestamp(state["strategy_last_ts"], unit="s", tz="UTC")
        cutoff = to_interval_frame(pd.DataFrame({"Close": [1.]}, index=pd.DatetimeIndex([old_ts])),
                                   interval=config.get("interval") or "1D", calendar_id=state["calendar_id"]).index[0]
        signal = int(state["last_signal"])
        if strategy == "PureMLStrategy":
            for probability in smooth.loc[smooth.index > cutoff]:
                if probability >= float(params.get("entry_threshold", .45)):
                    signal = 1
                elif probability <= float(params.get("exit_threshold", .35)):
                    signal = 0
        else:
            technical, _ = engine._build_base_strategy(params.get("base_strategy", "MACrossover"), frame, frame, symbol, params)
            technical.generate_signal()
            active = technical.data["signal"].iloc[-1] == 1
            if "short_average_close" in technical.data:
                active |= technical.data["Close"].iloc[-1] > technical.data["short_average_close"].iloc[-1]
            signal = int(active and smooth.iloc[-1] >= float(params.get("threshold", .22)))
        updated.update(last_ml_prob=float(probs[-1]), ml_prob_smooth=float(smooth.iloc[-1]), prob_smooth_window=probs[-smooth_window:].tolist())
    updated.update(last_signal=signal, strategy_last_ts=current["timestamp"])
    state.clear()
    state.update(updated)
    return signal
