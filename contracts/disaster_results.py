"""Shared interpretation rules for disaster source fields and geographic summaries."""

import math

# NRCan NFDB point shapefile metadata, CAUSE, p. 22.
# https://cwfis.cfs.nrcan.gc.ca/downloads/nfdb/fire_pnt/current_version/NFDB_point_shapefile_metadata.pdf
FIRE_CAUSES = {"U": "Unknown", "N": "Natural (lightning)", "L": "Lightning", "H": "Human",
               "H-PB": "Prescribed burn (human)", "RE": "Reburn (check original cause)"}

EVENT_TYPES = {
    "earthquakes": "earthquake", "floods": "flood", "hurricanes": "hurricane",
    "tornadoes": "tornado", "tsunamis": "tsunami", "volcanoes": "volcano", "wildfires": "wildfire",
}
DISASTER_PACKS = set(EVENT_TYPES)

# NOAA NCEI Global Historical Tsunami Database, event field definitions.
# https://www.ngdc.noaa.gov/hazel/view/hazards/tsunami/event-data
TSUNAMI_CAUSES = dict(enumerate((
    "Unknown", "Earthquake", "Questionable Earthquake", "Earthquake and Landslide",
    "Volcano and Earthquake", "Volcano, Earthquake, and Landslide", "Volcano",
    "Volcano and Landslide", "Landslide", "Meteorological", "Explosion", "Astronomical Tide",
)))

# Source declarations are the compatibility layer for packs built before the
# shared result contract. New builds carry these definitions in source metadata.
SCOPE_NOTES = {
    "place_count": "An event may count in more than one place or level.",
    "direct_assignment": "Deaths, injuries and max_scale are direct assignments. A parent zero can hide casualties. Use state_segment fields for state impacts.",
    "state_segment": "Reconciled state impacts apply to the reported state only.",
    "origin_max": "Maximum for the exact origin location and year. It does not measure the strongest shaking across a region.",
    "reporting_area": "U.S. totals include reporting states and territories. Reports use start year. The latest year is partial.",
    "wind_exposure": "Wind thresholds and estimated proximity can overlap. Keep them separate.",
    "affected_area": "Origin and affected-area counts can include the same event.",
    "reviewed": "Reviewed origin and affected counts can overlap. Keep annual and rolling windows separate.",
    "coverage": "Keep one series, member, basis, role, scope, level, boundary view and window. Rolling counts sum annual counts. Missing years are unknown.",
    "reviewed_subset": "Reviewed counts are a subset. Missing means unavailable.",
    "hazard_deaths": "Deaths attributed to this hazard. Do not add them to a combined toll.",
    "earthquake_deaths": "Deaths attributed to the earthquake. Excludes tsunami deaths. Use reported_total_deaths for the combined toll when reported.",
    "combined_deaths": "Reported total can include linked hazards. Do not sum linked tolls.",
}

COVERAGE = dict(coverage_events="coverage", coverage_observations="coverage", years_with_records="coverage")
SCOPES = {
    **{pack + "_coverage": dict(COVERAGE) for pack in DISASTER_PACKS},
    **{name + "_aggregates": {"event_count": "place_count"}
       for name in ("tsunami", "flood", "volcano")},
    "earthquake_aggregates": dict(event_count="place_count", origin_max_magnitude="origin_max",
                                  origin_max_noaa_intensity="origin_max"),
    "tornado_aggregates": dict(event_count="place_count", deaths="direct_assignment",
        injuries="direct_assignment", max_scale="direct_assignment", state_segment_deaths="state_segment",
        state_segment_injuries="state_segment", state_segment_events_with_impacts="state_segment"),
    "hurricane_aggregates": dict(event_count="place_count", wind34_event_count="wind_exposure",
        wind64_event_count="wind_exposure", estimated_proximity_event_count="wind_exposure"),
    "wildfire_aggregates": dict(event_count="place_count", affected_area_event_count="affected_area"),
    "noaa_flood_aggregates": {"event_count": "reporting_area", **{
        "reported_" + name + suffix: "reporting_area" for suffix in ("", "_event_count")
        for name in ("direct_deaths", "indirect_deaths", "direct_injuries", "indirect_injuries",
                     "property_damage_usd", "crop_damage_usd")}},
    **{f"wildfire_reviewed_{period}": {f"wildfire_reviewed_{period}_{suffix}": "reviewed"
        for suffix in ("count", "affected_count")} for period in ("annual", "10y", "20y")},
    **{name: dict(reported_deaths="hazard_deaths", reported_total_deaths="combined_deaths")
       for name in ("earthquakes_events", "tsunamis_events")},
}
SCOPES["wildfires_coverage"]["coverage_reviewed_events"] = "reviewed_subset"
SCOPES["earthquakes_events"]["reported_deaths"] = "earthquake_deaths"

CODES = {
    "tsunamis_events": {"cause_code": {"label": "cause_label",
                        "values": {str(k): v for k, v in TSUNAMI_CAUSES.items()}}},
    **{source: {"cnfdb_cause_code": {"label": "cnfdb_cause_label", "values": FIRE_CAUSES}}
       for source in ("wildfires_events", "wildfire_reviewed_events")},
}
EVIDENCE = {
    "tsunamis_events": {"max_water_height_m": {
        "count": "reported_runups", "aliases": ["runup_count"],
        "message": "A reported height has zero catalogued runups. Check source evidence before ranking it as a measured runup.",
    }},
}
AGGREGATE_ROLES = {"aggregate", "aggregates", "reviewed_count_projection"}
EVENT_ROLES = {"events", "reviewed_event_projection", "scoped_impact_observations"}

# Ordered source labels and missing-value sentinels for legacy 1.2.2 releases.
WIND_NOTE = ("Peak wind uses the reported max_wind_source. Agency methods and averaging periods can differ. "
             "Do not rank storms across sources without verifying comparable measurements. "
             "Category comes from USA_SSHS and may differ from the reported peak wind.")


LEGACY_MEASURES = {
    "hurricanes": {"max_category": {
        "order": ["TS", "Cat1", "Cat2", "Cat3", "Cat4", "Cat5"],
        "note": WIND_NOTE,
    }},
    "tornadoes": {"max_scale": {"missing": -9}},
    "tornado_aggregates": {"max_scale": {"missing": -9}},
}


def measure_rules(source, metadata=None):
    stored = (metadata or {}).get("disaster_results")
    rules = result_contract(source, metadata) if stored is not None else {}
    measures = rules.get("measures", LEGACY_MEASURES.get(source, {}))
    if not isinstance(measures, dict):
        raise ValueError(f"{source}: invalid measures")
    for field, rule in measures.items():
        if not isinstance(field, str) or not field or not isinstance(rule, dict):
            raise ValueError(f"{source}: invalid measure")
        labels, missing = rule.get("order"), rule.get("missing")
        if ("order" in rule) == ("missing" in rule) or set(rule) - {"order", "missing", "note"}:
            raise ValueError(f"{source}: expected one order or missing value for {field}")
        if "order" in rule and not (
            isinstance(labels, list) and labels
            and all(isinstance(v, str) and v.strip() and "\x00" not in v for v in labels)
            and len(set(labels)) == len(labels)
        ):
            raise ValueError(f"{source}: invalid order for {field}")
        if "missing" in rule and not (type(missing) is int or type(missing) is float and math.isfinite(missing)):
            raise ValueError(f"{source}: invalid missing value for {field}")
        if "note" in rule and not isinstance(rule["note"], str):
            raise ValueError(f"{source}: invalid note for {field}")
    if source == "hurricanes" and "max_category" in measures:
        measures = {**measures, "max_category": {**measures["max_category"], "note": WIND_NOTE}}
    return measures


def result_contract(source, metadata=None):
    stored = (metadata or {}).get("disaster_results")
    if stored is not None:
        if (not isinstance(stored, dict) or stored.get("version") != 1 or stored.get("source_id") != source
                or any(not isinstance(stored.get(k), dict) for k in ("codes", "scopes", "evidence"))):
            raise ValueError(f"{source}: incompatible disaster result contract")
        return stored
    return {"version": 1, "source_id": source, "scopes": SCOPES.get(source, {}),
            "measures": LEGACY_MEASURES.get(source, {}),
            "codes": CODES.get(source, {}), "evidence": EVIDENCE.get(source, {})}


def scope_note(source, field, metadata=None):
    if source == "hurricanes" and field == "max_wind_kt":
        return WIND_NOTE
    rules = result_contract(source, metadata)
    if field in rules["codes"]:
        return "Source code. Read " + rules["codes"][field]["label"] + " alongside the original value."
    measure = measure_rules(source, metadata).get(field, {})
    notes = [SCOPE_NOTES.get(rules["scopes"].get(field)), measure.get("note")]
    if "order" in measure:
        notes.append("Ascending order is " + " < ".join(measure["order"]) + ".")
    if "missing" in measure:
        notes.append(f"{measure['missing']} means unknown and is unranked.")
    return " ".join(filter(None, notes)) or None


def validate_source(meta, columns):
    """Reject new ambiguous aggregates, missing evidence and undocumented code metrics."""
    from .disaster_estimates import validate_estimates
    validate_estimates(meta, columns)
    source = meta["source_id"]
    rules = result_contract(source, meta)
    metrics = meta["metrics"]
    if meta.get("source_role") not in AGGREGATE_ROLES | EVENT_ROLES:
        raise ValueError(f"{source}: unclassified source role")
    if meta["source_role"] in AGGREGATE_ROLES:
        unknown = set(metrics) - rules["scopes"].keys()
        if unknown:
            raise ValueError(f"{source}: unclassified aggregate fields {sorted(unknown)}")
    if set(rules["scopes"].values()) - SCOPE_NOTES.keys():
        raise ValueError(f"{source}: unknown measurement scope")
    for field, info in metrics.items():
        if (field.endswith("_code") or info.get("unit") == "code") and field not in rules["codes"]:
            raise ValueError(f"{source}: missing codebook for {field}")
    reserved = set(columns) | set(metrics)
    states = rules.get("value_state_columns", {})
    if not isinstance(states, dict) or any(
        field not in columns or not isinstance(column, str) or column not in columns
        or column == field or column in metrics for field, column in states.items()
    ) or len(set(states.values())) != len(states):
        raise ValueError(f"{source}: invalid value state columns")
    for field, rule in measure_rules(source, meta).items():
        if field not in columns or ("missing" in rule and "source_" + field in reserved):
            raise ValueError(f"{source}: missing column or conflicting raw field for {field}")
        if "missing" in rule:
            reserved.add("source_" + field)
    for field, code in rules["codes"].items():
        if (field not in columns or not isinstance(code.get("values"), dict) or not code["values"]
                or not code.get("label") or code["label"] in reserved
                or any(not isinstance(v, str) or not v.strip() for v in code["values"].values())):
            raise ValueError(f"{source}: invalid codebook for {field}")
        reserved.add(code["label"])
    for field, rule in rules["evidence"].items():
        if field not in columns or rule.get("count") not in columns or not rule.get("message"):
            raise ValueError(f"{source}: missing supporting observation field for {field}")
    return rules


def supporting_columns(rules, metrics):
    return ([rule["count"] for field, rule in rules["evidence"].items() if field in metrics]
            + [col for field, col in rules.get("value_state_columns", {}).items() if field in metrics])


def annotate_disaster_rows(source_id, rows, warnings, *, aggregate=False, metrics=(), ranked=False, metadata=None):
    if not rows:
        return
    rules = result_contract(source_id, metadata)
    fields = set(metrics) or set().union(*(r.keys() for r in rows)) - {"loc_id", "year"}

    def note(code, message):
        if not any(isinstance(w, dict) and w.get("code") == code for w in warnings):
            warnings.append({"code": code, "message": message})

    if source_id == "hurricanes" and "max_wind_kt" in fields and "max_category" not in fields:
        note("wind_comparability", WIND_NOTE)
    if source_id == "tornadoes" and any(str(r.get("event_id", ""))[:3] != str(r.get("loc_id", ""))[:3]
                                       for r in rows if r.get("event_id") and r.get("loc_id")
                                       and str(r["event_id"])[3:4] == "-"):
        note("event_identifier_geography", "Event ID prefixes can differ from the assigned country. Use loc_id and source_state for geography.")
    measures = measure_rules(source_id, metadata)
    state_columns = rules.get("value_state_columns", {})
    state_fields = sorted(fields - set(state_columns.values()))
    for row in rows:
        for field in state_fields:
            state = row.pop(state_columns[field], None) if field in state_columns else None
            if state is not None:
                if state not in ("reported", "unknown", "missing") or (state == "reported") != (row.get(field) is not None):
                    raise ValueError(f"{source_id}: inconsistent value state for {field}")
                if state != "reported":
                    row.setdefault("value_states", {})[field] = state
            elif row.get(field) is None and (field in row or metrics):
                row.setdefault("value_states", {}).setdefault(field, "missing")
    for field in sorted(fields & measures.keys()):
        measure = measures[field]
        if measure.get("note"):
            note("disaster_ordinal", measure["note"])
        sentinel = measure.get("missing")
        if sentinel is not None:
            for row in rows:
                if row.get(field) == sentinel:
                    row.setdefault("source_" + field, sentinel)
                    row[field] = None
                    row.setdefault("value_states", {})[field] = "unknown"
                    note("unknown_disaster_rating", f"{field} uses {sentinel} for unknown values. They are unranked.")
    if aggregate or (metadata or {}).get("source_role") in AGGREGATE_ROLES:
        unknown = fields - rules["scopes"].keys()
        if unknown:
            note("unverified_disaster_rollup", "Parent totals are unverified for " + ", ".join(sorted(unknown)) + ".")
        scopes = {rules["scopes"][f] for f in fields if f in rules["scopes"]}
        context = [SCOPE_NOTES[s] for s in sorted(scopes - {"place_count"}) if s in SCOPE_NOTES]
        if context or len(rows) > 1:
            note("disaster_aggregate_scope", " ".join(context + ["Do not sum overlapping locations or levels."]))
        return

    for field, code in rules["codes"].items():
        for row in rows:
            value = row.get(field)
            if value is None:
                continue
            key = str(int(value) if isinstance(value, float) and value.is_integer() else value).strip().upper()
            if key in code["values"]:
                label = code["values"][key]
                row.setdefault(code["label"], label)
                if label.strip().casefold() == "unknown":
                    row.setdefault("value_states", {})[field] = "unknown"
            else:
                note("unmapped_disaster_code", f"Unrecognized {field}. The original source code is retained.")
    for field in metrics:
        if field.endswith("_code") and field not in rules["codes"]:
            note("unmapped_disaster_code", f"{field} is a source code. Its meaning has not been verified.")
    for field, rule in rules["evidence"].items():
        keys = [rule["count"], *rule.get("aliases", [])]
        if any(r.get(field) is not None and next((r[k] for k in keys if k in r), None) == 0 for r in rows):
            note("disaster_measurement_without_observations", rule["message"])
    impact_fields = {f for f in (metrics or set().union(*(r.keys() for r in rows)))
                     if any(term in f.split("_") for term in ("deaths", "injuries", "fatalities", "damage"))
                     and not f.endswith(("_category", "_count"))}
    if impact_fields and (ranked or any(r.get(f) is None for r in rows for f in impact_fields)):
        note("disaster_impact_reporting", "Zero is a recorded value. Unknown is explicit. Missing means no value was supplied here. Rankings reflect reported values. "
             "Linked events can share losses. Do not add their totals.")
    elif ranked and any(r.get(f) is None for r in rows for f in metrics):
        note("incomplete_disaster_ranking", "Rows with missing measurements are unranked. Missing does not mean zero.")
