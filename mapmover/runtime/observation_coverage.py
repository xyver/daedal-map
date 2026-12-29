"""Source edition, publisher symbols and coverage for dataset query consumers."""
import re


def boundary_year(metadata):
    year = metadata.get("geometry_source_year")
    if isinstance(year, int) and 1000 <= year <= 9999:
        return year
    # Legacy StatCan manifests record the edition separately from observation
    # years only in the source description. Never infer it from the query year.
    if metadata.get("pack_id") == "can_census":
        match = re.search(r"on (\d{4}) boundaries\.$", metadata.get("description") or "")
        if match:
            return int(match[1])
    return None


def coverage_warnings(metadata, rows, regions, *, complete, metrics=(), time=None):
    warnings = []
    symbols = sorted({symbol for row in rows for symbol in row.get("metric_symbols", {}).values()})
    if symbols:
        meanings = metadata.get("symbol_legend") or {}
        if metadata.get("pack_id") == "can_census":
            meanings = {"..": "not available for this reference period", "...": "not applicable",
                        "x": "suppressed for confidentiality", "F": "too unreliable to be published",
                        "E": "use with caution", **meanings}
        warnings.append(dict(code="publisher_symbols", symbols={s: meanings.get(s, "see source notes") for s in symbols},
                             message="See metric_symbols on individual rows. A flagged null is not zero."))
    source = metadata.get("source_id", "")
    if str(source).startswith("can_census_98100254_"):
        from contracts.metric_scope import metric_scope
        warnings.append(dict(code="restricted_population", message=metric_scope(source, None)))
    levels = metadata.get("max_admin_level_by_country")
    if levels is None and metadata.get("source_id") in {
        "wildfire_reviewed_annual", "wildfire_reviewed_10y", "wildfire_reviewed_20y"
    } and not any(str(row.get("loc_id") or "").startswith("CAN-")
                  and str(row["loc_id"]).count("-") >= 2 for row in rows):
        # Compatibility for the published GLOBAL-bound aggregate. Future packs
        # supply measured coverage in metadata and supersede this exception.
        levels = {"CAN": 1}
    for country, depth in (levels if isinstance(levels, dict) else {}).items():
        if not isinstance(depth, int) or depth < 0:
            continue
        requested = [region for region in regions if region.startswith(country + "-")
                     and region.count("-") > depth]
        if requested:
            warnings.append(dict(code="geographic_resolution_limit", region_ids=requested,
                                 max_admin_level=depth, country=country,
                                 message=f"This source covers {country} only through Admin {depth}. "
                                         "Finer counts are unavailable. Do not interpret missing areas as zero."))
    if str(source).startswith("can_census_"):
        from .statcan import coverage
        covered = set()
        for row in rows:
            loc = row.get("loc_id")
            while loc:
                covered.add(loc)
                loc = loc.rpartition("-")[0]
        missing = sorted(set(regions) - covered) if complete else []
        warnings.extend(coverage(metadata, rows, missing, metrics, time or {}))
        if metadata.get("geographic_level") in ("admin_0", "admin_1") or "july_population_estimate" not in metadata.get("metrics", {}):
            return warnings
        complete = False
    year = boundary_year(metadata)
    if year:
        if metadata.get("overlapping_editions") or (metadata.get("pack_id") == "can_census"
                and "july_population_estimate" in metadata.get("metrics", {})
                and metadata.get("geographic_level") in {"admin_0", "admin_1", "admin_2", "admin_3"}):
            warnings.append(dict(code="overlapping_boundary_editions", geometry_source_year=year,
                                 message=f"This series uses {year} boundaries. Other editions can report different "
                                         "estimates for the same place and year. Use one edition throughout."))
        if complete and regions:
            returned = {str(row.get("loc_id") or "") for row in rows}
            covered = set()
            for loc in returned:
                while loc:
                    covered.add(loc)
                    loc = loc.rpartition("-")[0]
            missing = sorted(set(regions) - covered)
            if missing:
                warnings.append(dict(code="boundary_edition_coverage", region_ids=missing,
                                     geometry_source_year=year, tool="resolve_point", as_of=str(year),
                                     message=f"No matching observations for these IDs. This table uses {year} "
                                             f"boundaries. Retry the original point with as_of={year} at "
                                             f"{metadata.get('geographic_level')}, then query the returned ID. "
                                             "Filters or missing observations can also explain an empty result."))
    return warnings


def wildfire_bounds(spec, regions):
    """Report observed coverage independently of the requested time slice."""
    from ..api_query_runtime import _expand_hierarchical_prefixes_for_spec, get_source_parquet_path
    from ..queries.datasets import annual_region_bounds

    ids = _expand_hierarchical_prefixes_for_spec(spec, list(dict.fromkeys(regions)))
    return [
        dict(loc_id=loc, first_observed_year=int(lo), last_observed_year=int(hi),
             observed_year_count=int(count), last_year_completeness="unverified")
        for loc, lo, hi, count in annual_region_bounds(get_source_parquet_path(spec), ids)
    ]


def exact_region_warning(regions, rows, aliases, *, complete):
    """Compare requested IDs to stored keys only for exact, fully read queries."""
    if not complete or not regions:
        return []
    returned = {row.get("loc_id") for row in rows}
    missing = sorted({loc for loc in regions if (aliases or {}).get(loc, loc) not in returned})
    if not missing:
        return []
    return [dict(code="requested_regions_without_rows", region_ids=missing,
                 message="These requested places have no matching rows for this selection. Absence does not mean zero.")]


def selected_year_notes(rows, metrics, years, time, regions):
    """Only call on complete annual results. Count requested cells, not intervening years."""
    wanted = {int(y) for y in years}
    for key, lower in (("start", True), ("end", False), ("value", None)):
        if time.get(key) is not None:
            bound = int(str(time[key])[:4])
            if lower is None:
                wanted.intersection_update({bound})
            elif lower:
                wanted = {y for y in wanted if y >= bound}
            else:
                wanted = {y for y in wanted if y <= bound}
    places = {r["loc_id"] for r in rows if r.get("loc_id")}
    places.update(regions or ())
    examples, count = [], 0
    for metric in metrics:
        observed = {}
        for row in rows:
            if row.get("year") is not None and (row.get(metric) is not None or metric in (row.get("metric_symbols") or {})):
                observed.setdefault(row.get("loc_id"), set()).add(int(row["year"]))
        for loc in sorted(places):
            missing = wanted - observed.get(loc, set())
            count += len(missing)
            if missing and len(examples) < 10:
                examples.append(dict(loc_id=loc, metric=metric, years=sorted(missing)[:20], count=len(missing)))
    if not count:
        return []
    return [dict(code="missing_selected_years", missing_count=count, examples=examples,
                 message=f"{count} requested place, metric and year combinations have no observation under these filters. "
                         "Do not treat gaps as zero. Publisher symbols are reported separately.")]


# UN SDG Series/SH_STA_MORT/Attributes, Nature code list. Keep the raw code too.
_SDG_NATURE = {"C": "Country data", "CA": "Country adjusted data", "E": "Estimated data",
               "G": "Global monitoring data", "M": "Modeled data", "N": "Non-relevant",
               "NA": "Data nature not available"}


def observation_notes(metadata, rows, metrics, *, ranked=False, annual=False, complete=False):
    """Report comparability using the source contract and the actual returned observations."""
    from contracts.observation_semantics import estimate_periods, year_of
    notes = []
    records = metadata.get("metrics") or {}
    if not isinstance(records, dict):
        return notes
    dimensions = metadata.get("dimensions") or {}
    if ranked and isinstance(dimensions, dict):
        mixed = {}
        totals = {}
        for key, definition in dimensions.items():
            if not isinstance(definition, dict) or not definition.get("return_in_rows"):
                continue
            values = {(row.get("row_dimensions") or {}).get(key) for row in rows
                      if isinstance((row.get("row_dimensions") or {}).get(key), (str, int, float, type(None)))}
            if len(values) < 2:
                continue
            mixed[key] = sorted(str(v) for v in values if v is not None)[:8]
            total = definition.get("total_value")
            if total is None and len(metrics) == 1:
                metric_info = records.get(metrics[0])
                if isinstance(metric_info, dict):
                    total = (metric_info.get("headline_filter") or {}).get(key)
            if total is not None:
                totals[key] = total
            elif key in ("dim_location", "dim_sex"):
                code = "ALLAREA" if key == "dim_location" else "BOTHSEX"
                if code in values:
                    totals[key] = code
        if mixed:
            notes.append(dict(code="mixed_ranking_dimensions", dimensions=mixed, suggested_equals=totals,
                              message="This ranks rows across different groups. A place can appear more than once. "
                                      "Filter each varying dimension to one comparable group with filters.equals. "
                                      "A subgroup is not a substitute for a missing total."))
    projected = set()
    gaps = []
    for metric in metrics:
        record = records.get(metric)
        if not isinstance(record, dict):
            continue
        wdi_modeled = record.get("wdi_code") == "SH.STA.MMRT"
        if wdi_modeled or metadata.get("pack_id") == "un_sdg":
            for row in rows:
                if row.get(metric) is None:
                    continue
                nature = (row.get("row_dimensions") or {}).get("dim_nature")
                status = "modeled estimate" if wdi_modeled else _SDG_NATURE.get(nature)
                if status:
                    row.setdefault("metric_status", {})[metric] = status
        periods = estimate_periods(metadata, metric, record)
        if not periods and not (annual and complete):
            continue
        years = {}
        for row in rows:
            year = year_of(row.get("year") or row.get("timestamp"))
            if year is None or row.get(metric) is None:
                continue
            if periods:
                kind = None
                estimate_end = periods.get("estimate_through")
                first = periods.get("first_projected_year")
                last = periods.get("last_projected_year") or 9999
                if isinstance(estimate_end, int) and year <= estimate_end:
                    kind = "estimate"
                elif isinstance(first, int) and isinstance(last, int) and first <= year <= last:
                    kind = "projection"
                    projected.add(metric)
                if kind:
                    row.setdefault("metric_status", {})[metric] = kind
            if annual and complete and row.get("loc_id"):
                years.setdefault(row["loc_id"], set()).add(year)
        for loc, observed in years.items():
            ordered = sorted(observed)
            for left, right in zip(ordered, ordered[1:]):
                if right > left + 1 and len(gaps) < 10:
                    gaps.append(dict(metric=metric, loc_id=loc, first_missing_year=left+1, last_missing_year=right-1))
    if projected:
        notes.append(dict(code="projected_values", metrics=sorted(projected),
                          message="Some values are projections. Check metric_status for each year and metric."))
    if gaps:
        notes.append(dict(code="observation_year_gaps", examples=gaps,
                          message="Some years between returned observations have no value for these filters. Do not assume zero or interpolate silently."))
    return notes
