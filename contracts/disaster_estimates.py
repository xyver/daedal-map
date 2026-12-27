"""Comparable reported estimates. No implied confidence levels or automatic source preference."""
from copy import deepcopy
import json
import math


def estimate_columns(field):
    return {suffix: f"{field}_{suffix}" for suffix in ("min", "max", "status", "source_count", "estimates_json")}


def summarize(field, observations, *, primary_source, event_id, scope, unit):
    """Materialize already reviewed same-event evidence. One current estimate per source."""
    values = {}
    if not all((field, event_id, scope, unit, primary_source)):
        raise ValueError("Missing estimate identity or source policy")
    details = []
    for item in observations:
        source = item["source"]
        if (not source or source in values or not item.get("citation") or item.get("approved") is not True
                or (item["event_id"], item["scope"], item["unit"]) != (event_id, scope, unit)):
            raise ValueError("Unreviewed, duplicate or incomparable evidence")
        state, value = item["state"], item["value"]
        if state == "reported":
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError("Expected a finite numeric estimate")
        elif state not in ("unknown", "missing") or value is not None:
            raise ValueError("Invalid estimate state")
        values[source] = value
        details.append({k: item[k] for k in ("source", "citation", "state", "value", "scope", "unit", "approximate")
                        if k in item})
    if primary_source not in values:
        raise ValueError("Primary source must be explicit")
    numbers = [v for v in values.values() if v is not None]
    state = ("conflicting" if len(set(numbers)) > 1 else "agreed" if len(numbers) > 1
             else "single" if numbers else "unknown" if any(d["state"] == "unknown" for d in details) else "missing")
    cols = estimate_columns(field)
    primary = next(d for d in details if d["source"] == primary_source)
    return {field: values[primary_source], field + "_value_state": primary["state"],
            cols["min"]: min(numbers, default=None), cols["max"]: max(numbers, default=None),
            cols["status"]: state, cols["source_count"]: len(numbers),
            cols["estimates_json"]: json.dumps({"primary_source": primary_source, "observations": details})}


def validate_estimates(meta, columns):
    rules = meta.get("disaster_results", {})
    for field, policy in rules.get("estimates", {}).items():
        names = estimate_columns(field)
        metrics = meta["metrics"]
        if (not policy.get("scope") or not policy.get("primary_policy")
                or not {field, *names.values(), field + "_value_state"} <= set(columns)
                or rules.get("value_state_columns", {}).get(field) != field + "_value_state"
                or names["estimates_json"] in metrics or field not in metrics):
            raise ValueError(f"Incomplete estimate declaration for {field}")
        for name in ("min", "max", "source_count", "status"):
            metric = metrics.get(names[name], {})
            expected = {"string", "text"} if name == "status" else {"integer", "number"}
            if metric.get("value_type") not in expected or (
                name in ("min", "max") and metric.get("unit") != metrics[field].get("unit")
            ):
                raise ValueError(f"Invalid estimate metric {names[name]}")

def declare_estimates(metadata, field, *, scope, primary_policy):
    """Build opt-in numeric filters and detail metadata for materialized estimates."""
    meta = deepcopy(metadata)
    base = meta["metrics"][field]
    rules = meta["disaster_results"]
    names = estimate_columns(field)
    if not scope or not primary_policy or set(names.values()).intersection(meta["metrics"]):
        raise ValueError("Incomplete or conflicting estimate declaration")
    rules.setdefault("estimates", {})[field] = dict(scope=scope, primary_policy=primary_policy)
    rules.setdefault("value_state_columns", {})[field] = field + "_value_state"
    for suffix, label in (("min", "Lowest estimate"), ("max", "Highest estimate"),
                          ("status", "Estimate agreement"), ("source_count", "Numeric sources")):
        name = names[suffix]
        kind = {"status": "string", "source_count": "integer"}.get(suffix, base.get("value_type", "number"))
        unit = {"status": "label", "source_count": "sources"}.get(suffix, base.get("unit"))
        meta["metrics"][name] = dict(name=label + " for " + base.get("name", field),
                                     unit=unit, value_type=kind, scope_note=scope)
        meta.setdefault("filterable_fields", []).append(name)
        if suffix != "status":
            meta.setdefault("sortable_fields", []).append(name)
    return meta
