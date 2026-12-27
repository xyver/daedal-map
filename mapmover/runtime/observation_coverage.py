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
