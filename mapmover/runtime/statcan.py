"""Canada Census routing and reference periods, independent of source order."""

PROVINCES = set("AB BC MB NB NL NS NT NU ON PE QC SK YT".split())


def choose_source(sources, metrics, filters):
    """Use the published directory. Avoid opening every table for one query."""
    from contracts.observation_semantics import covers_request, region_depths, supports_metrics
    levels = region_depths(filters)
    if levels is None:
        return None, []
    if not levels and not any(filters.get(key) for key in ("equals", "in")):
        levels = {0}
    candidates = [s for s in sources if supports_metrics(s, metrics)]
    # Hosted compact directories may omit geographic_levels. The published
    # StatCan source suffix encodes the same level for core and detail tables.
    same_level = []
    if len(levels) == 1:
        level = next(iter(levels))
        for source in candidates:
            sid = source["source_id"]
            suffix = sid.rsplit("_", 1)[-1]
            if suffix.startswith("a") and suffix[1:].isdigit():
                matches = int(suffix[1:]) == level
            else:
                matches = source.get("geographic_levels") == [level]
            if matches:
                same_level.append(sid)
    if len(same_level) > 1:
        compatible = [s["source_id"] for s in candidates if s["source_id"] in same_level
                      and covers_request(s, metrics, filters)]
        if compatible:
            same_level = compatible
    if len(levels) == 1 and len(same_level) == 1:
        return same_level[0], same_level
    if len(levels) == 1 and levels <= {0, 1} and "july_population_estimate" in metrics:
        preferred = f"can_census_17100005_a{next(iter(levels))}"
        if preferred in same_level:
            return preferred, same_level
    return None, same_level or [s["source_id"] for s in candidates]


def census_years(source_id, record, available):
    # Historical series report bounds. Household income and counts alternate within one table.
    years = record.get("years")
    if source_id.startswith("can_census_98") and isinstance(years, list) and all(type(y) is int for y in years):
        if years and available and not source_id.startswith("can_census_98100057_"):
            return sorted(year for year in available if min(years) <= year <= max(years))
        if source_id.startswith("can_census_98100017_"):
            return []
        return sorted(set(years))
    return []


def row_year(row):
    return str(row.get("year") or row.get("timestamp") or "")[:4]


def coverage(metadata, rows, missing, metrics, time):
    sid = metadata["source_id"]
    warnings = []
    level = metadata.get("geographic_level")
    if sid.startswith(("can_census_17100005_", "can_census_17100152_")) and level in ("admin_0", "admin_1"):
        warnings.append(dict(code="estimate_series_revision", message=(
            "17-10-0005 and 17-10-0152 both use 2021 boundaries. Estimates can differ by release. "
            "Use 17-10-0005 for national and provincial July estimates and 17-10-0152 for division comparisons.")))
    if sid.startswith("can_census_98100017_") and any(
            row.get("loc_id") in {"CAN-NT", "CAN-NU"} and row_year(row) == "2001" for row in rows):
        warnings.append(dict(code="territorial_boundary_change", message=(
            "Nunavut separated from the Northwest Territories on April 1, 1999. "
            "The 1996 to 2001 change crosses this split and cannot be interpreted as population loss alone.")))
    requested = time.get("value")
    gaps = {}

    for field in metrics:
        years = census_years(sid, metadata.get("metrics", {}).get(field, {}), metadata.get("available_years"))
        if years and ((requested is not None and str(requested) not in map(str, years)) or
                      any(row_year(row) and row_year(row) not in map(str, years) for row in rows)):
            gaps[field] = years
    if gaps:
        warnings.append(dict(code="metric_reference_years", available_years=gaps,
                             message="These metrics are only reported in the listed years. Other years are unavailable."))
    for loc in missing:
        parts = loc.split("-")
        if parts[0] != "CAN" or (len(parts) > 1 and parts[1] not in PROVINCES):
            warnings.append(dict(code="unrecognized_canadian_region", region_ids=[loc],
                                 message="Check the Canadian province or territory code."))
        elif level and level != f"admin_{len(parts)-1}":
            warnings.append(dict(code="geography_level_mismatch", region_ids=[loc],
                                 message=f"This source reports {level}. Check the table level and region ID."))
        elif not gaps and level in ("admin_3", "admin_4") and metadata.get("geometry_source_year") == 2021:
            tool = "resolve_deep_point" if level == "admin_4" else "resolve_point"
            warnings.append(dict(code="boundary_edition_coverage", region_ids=[loc], tool=tool,
                                 geometry_source_year=2021, as_of="2021-05-11",
                                 message=f"No matching row. Check filters and years. For a point use {tool} "
                                         "with as_of=2021-05-11 to check the census boundary ID."))
        elif not gaps:
            warnings.append(dict(code="no_matching_observations", region_ids=[loc],
                                 message="Check the selected table, filters and observation years."))
    return warnings
