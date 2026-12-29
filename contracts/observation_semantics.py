"""Shared metadata contracts for discovery and query consumers."""

# Compatibility facts for immutable catalogs that predate metric.top_code.
ACS_SUMMARIES = {"usa_census_acs1_county_summary", "usa_census_acs5_county_summary",
                 "usa_census_acs5_tract_summary"}
_ACS_CODES = {
    "median_household_income": ("B19013", 250000, "USD"),
    "median_home_value": ("B25077", 2000000, "USD"),
    "median_gross_rent": ("B25064", 3500, "USD per month"),
}


def top_code(source_id, metric, record):
    """A publisher code must be declared for this measure. Never infer it from magnitude."""
    rule = record.get("top_code") if isinstance(record, dict) else None
    if isinstance(rule, dict) and all(type(rule.get(k)) in (int, float) for k in ("value", "lower_bound_inclusive")):
        return rule
    if source_id in ACS_SUMMARIES and metric in _ACS_CODES:
        table, lower, unit = _ACS_CODES[metric]
        return dict(table_id=table, value=lower + 1, lower_bound_inclusive=lower,
                    unit=unit, display=f"${lower:,} or more")


def annotate_bounds(source_id, rows, metrics, records):
    warnings = []
    for metric in metrics:
        rule = top_code(source_id, metric, records.get(metric))
        if not rule:
            continue
        count = 0
        lower = rule["lower_bound_inclusive"]
        display = rule.get("display") or f"{lower} or more"
        for row in rows:
            if metric in (row.get("row_annotations") or {}):
                continue
            if row.get(metric) != rule["value"]:
                continue
            table = (row.get("row_dimensions") or {}).get("table_id")
            if rule.get("table_id") and rule["table_id"] != table:
                continue
            row.setdefault("row_annotations", {})[metric] = dict(
                code="top_coded", lower_bound_inclusive=lower, display=display,
                unit=rule.get("unit"), exact=False)
            count += 1
        if count:
            warnings.append(dict(code="top_coded", metric=metric, rows_on_page=count,
                                 message=f"{metric} uses {rule['value']} for {display}. "
                                         "Do not average or rank these as exact values."))
    return warnings


def region_depths(filters):
    """Return requested administrative depths for hierarchical loc_id products."""
    locations = filters.get("region_ids") or []
    equals = filters.get("equals")
    if isinstance(equals, dict) and equals.get("loc_id"):
        locations = [equals["loc_id"]]
    if not isinstance(locations, list) or not all(isinstance(loc, str) for loc in locations):
        return None
    return {loc.count("-") for loc in locations}


def supports_metrics(source, metrics):
    return set(metrics) <= set(source.get("metric_ids") or source.get("metrics") or {})


def period_warnings(rows, years, dollar_metrics):
    """Use observed years on the returned page, never infer observations from a requested range."""
    observed = set()
    dollars = set()
    for row in rows:
        year = str(row.get("year") or row.get("timestamp") or "")[:4]
        if year.isdigit():
            observed.add(int(year))
            if any(row.get(k) is not None for k in dollar_metrics):
                dollars.add(int(year))
    ordered = sorted(observed)
    notes = []
    if type(years) is int and years > 1 and any(b - a < years for a, b in zip(ordered, ordered[1:])):
        notes.append(dict(code="overlapping_periods", period_years=years, message=(
            f"These {years}-year estimates use the period end year. Consecutive periods share {years-1} years. "
            f"Use periods at least {years} years apart to avoid overlap.")))
    if len(dollars) > 1:
        notes.append(dict(code="reference_year_dollars", message=(
            "Amounts use each release's reference-year dollars. Adjust to a common price year before comparing.")))
    return notes


def year_of(value):
    text = str(value or "")[:4]
    return int(text) if text.isdigit() else None


def covers_request(source, metrics, filters):
    """Use explicit hierarchy and year contracts. Unspecified dimensions stay unconstrained."""
    rule = source.get("source_selection") or {}
    depths = region_depths(filters)
    if rule.get("region_depths") is not None and depths and not depths <= set(rule["region_depths"]):
        return False
    time = filters.get("time") or {}
    if not isinstance(time, dict):
        return True
    start = year_of(time.get("start", time.get("value")))
    end = year_of(time.get("end", time.get("value")))
    intervals = [source.get("temporal_coverage") or {}]
    for metric in metrics:
        record = (source.get("metrics") or {}).get(metric) if isinstance(source.get("metrics"), dict) else None
        if not isinstance(record, dict):
            continue
        years = record.get("years")
        if isinstance(years, list) and years:
            intervals.append({"start": years[0], "end": years[-1]})
        discrete = record.get("observation_years")
        if discrete and start and start == end and start not in map(year_of, discrete):
            return False
    for interval in intervals:
        lo, hi = year_of(interval.get("start")), year_of(interval.get("end"))
        if (lo and start and start < lo) or (hi and end and end > hi):
            return False
    return True


def measure_rows(source_id, metadata):
    """Publisher's long-format measure keys and null annotations, keyed by public metric."""
    declared = metadata.get("measure_rows")
    if isinstance(declared, dict):
        return declared
    if source_id not in ACS_SUMMARIES:
        return {}
    rules = {}
    for field in ("population", "housing_units", "median_household_income", "median_home_value",
                  "median_gross_rent", "per_capita_income"):
        key = "total_population" if field == "population" else field
        rules[field] = {"key": key, "symbol": "estimate_sentinel_code"}
        rules[field + "_moe"] = {"key": key, "symbol": "moe_sentinel_code", "ignore": ["0"]}
    return {"column": "metric", "fields": rules}


def measure_plan(source_id, metadata, metrics, columns):
    config = measure_rows(source_id, metadata)
    key = config.get("column")
    rules = config.get("fields") or {}
    if not metrics or key not in columns or not set(metrics) <= rules.keys():
        return None
    selected = {field: rules[field] for field in metrics}
    if any(rule.get("symbol") not in columns or not rule.get("key") for rule in selected.values()):
        return None
    keys = sorted({rule["key"] for rule in selected.values()})
    return key, keys, selected


def measure_symbols(plan, row, shaped):
    key, _, fields = plan
    result = {}
    for metric, rule in fields.items():
        code = row.get(rule["symbol"])
        if (row.get(key) == rule["key"] and shaped.get(metric) is None and code is not None
                and str(code).strip() and str(code).strip() not in rule.get("ignore", [])):
            result[metric] = str(code).strip()
    return result


def estimate_periods(metadata, metric, record):
    """Prefer publisher metadata. Restrict legacy rules to a verified release."""
    periods = record.get("estimate_projection")
    if isinstance(periods, dict) and periods:
        return periods
    # UN WPP 2024 methodology p.10. January 1 is the base stock.
    if metadata.get("source_archive_sha256") == "286ac36bb1415e2e1ade03acfef0a29f0e4c087e2f78e38c48f50c5df89082bc":
        stock = metric == "TPopulation1Jan"
        return dict(estimate_through=2024 if stock else 2023,
                    first_projected_year=2025 if stock else 2024,
                    last_projected_year=2101 if stock else 2100)
    return {}


def validate_max_age(time):
    if "max_age" in time and (
        type(time["max_age"]) is not int or time["max_age"] < 0
        or "value" not in time or "start" in time or "end" in time
        or time.get("fallback", "previous") != "previous"
    ):
        raise ValueError("Use a nonnegative integer time.max_age with one time.value and previous fallback.")


def earliest_period(requested, age):
    from datetime import date
    if len(requested) == 4:
        return f"{max(1, int(requested) - age):04d}"
    if len(requested) == 7:
        year, month = map(int, requested.split("-"))
        y, m = divmod(max(12, year * 12 + month - 1 - age), 12)
        return f"{y:04d}-{m + 1:02d}"
    return date.fromordinal(max(1, date.fromisoformat(requested).toordinal() - age)).isoformat()


def previous_observation(requested, actual, loc_id):
    """Keep the requested period separate from the period used in the answer."""
    from datetime import date
    if len(requested) == 4:
        age, unit = int(requested) - int(actual), "year"
    elif len(requested) == 7:
        age = (int(requested[:4]) - int(actual[:4])) * 12 + int(requested[5:]) - int(actual[5:])
        unit = "month"
    else:
        age, unit = (date.fromisoformat(requested) - date.fromisoformat(actual)).days, "day"
    return {"age": age, "age_unit": unit, "code": "previous_available", "requested_time": requested, "observed_time": actual,
            "loc_id": loc_id,
            "message": f"{requested} was unavailable for {loc_id}. The closest earlier match is {actual} "
                       f"({age} {unit}{'s' if age != 1 else ''} earlier). "
                       "Report both dates."}
