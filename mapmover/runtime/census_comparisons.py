"""Census comparison context from documented transfers, independent of shape revisions."""

import logging
import re
from collections import defaultdict

from contracts.census_discovery import ACS_GAP, SF2000
from .reference_graph import administrative_events
from contracts.observation_semantics import (
    ACS_SUMMARIES, annotate_bounds, covers_request, period_warnings, region_depths, supports_metrics, year_of as _year,
)


SUMMARY_METRICS = {"population", "housing_units", "median_household_income", "per_capita_income",
                   "median_home_value", "median_gross_rent"}


def _row_notes(source_id, rows, warnings):
    tables = set()
    for row in rows:
        dims = row.get("row_dimensions") or {}
        if "_tract" in source_id:
            match = re.fullmatch(r"USA-[A-Z]{2}-\d{3}-(\d{4})(\d{2})", row.get("loc_id") or "")
            if match:
                number, suffix = match.groups()
                label = str(int(number)) + ("" if suffix == "00" else "." + suffix)
                row.setdefault("loc_name", "Census Tract " + label)
        table = dims.get("table_id")
        if table:
            tables.add(table)
    warnings.extend(annotate_bounds(source_id, rows, sorted(SUMMARY_METRICS), {}))
    if source_id.endswith("_summary") and tables:
        warnings.append({"code": "one_row_per_table",
                         "message": "Each ACS table has its own row. Nulls for other tables are expected. "
                                    "Join by loc_id, period and boundary edition before comparing measures."})


def _ended_areas(events, ids, end):
    groups = defaultdict(list)
    for event in events:
        loc = event["source_loc_id"]
        last = event.get("last_observed")
        if loc in ids and last and end and end > last:
            groups[loc].append(event)
    for loc, group in groups.items():
        first = group[0]
        last = first["last_observed"]
        statistical = first["relationship_type"] == "statistical_crosswalk"
        targets = [{"loc_id": e["target_loc_id"], "name": e["target_name"]} for e in group]
        yield {
            "code": "geography_discontinued", "loc_id": loc, "last_boundary_year": last,
            "relationship": first["relationship_subtype"], "source_url": first["source_release"],
            "date_kind": first["date_kind"], "event_date": first["valid_from"],
            "statistical_crosswalk" if statistical else "successors": targets,
            "message": f"{first['source_name']} last appears in the {last} boundary edition. "
                       "Metric availability covers the source and may extend beyond this area. "
                       + ("Planning regions overlap the former county. Do not splice their totals into this series."
                          if statistical else "Review the successor areas before continuing this series."),
        }


def comparison_warnings(source_id, rows, time, requested_ids=()):
    warnings = []
    start = _year(time.get("start", time.get("value")))
    end = _year(time.get("end", time.get("value")))
    if source_id.startswith("usa_census_acs1_") and start and end and start <= 2020 <= end:
        warnings.append({"code": "acs1_standard_release_missing", "year": 2020, "message": ACS_GAP})
    _row_notes(source_id, rows, warnings)
    if source_id.startswith("usa_census_acs"):
        warnings.extend(period_warnings(rows, 5 if "_acs5_" in source_id else 1,
                                        ("median_household_income", "per_capita_income",
                                         "median_home_value", "median_gross_rent")))
        if (not rows and source_id.startswith("usa_census_acs1_county") and
                any(re.fullmatch(r"USA-[A-Z]{2}-[0-9]{3}", loc) for loc in requested_ids)
                and not (start == end == 2020)):
            warnings.append(dict(code="acs1_county_coverage", message=(
                "Standard ACS 1-year estimates generally cover areas with at least 65,000 people. "
                "Check the ACS 5-year county product and the requested dates and filters.")))

    editions = {}
    for row in rows:
        year = _year((row.get("row_dimensions") or {}).get("geometry_source_year"))
        if year and row.get("loc_id"):
            editions.setdefault(row["loc_id"], set()).add(year)
    if "_tract" in source_id:
        from .tract_comparisons import TRACT, ct_tract_links
        ct_ids = {loc for loc in {row.get("loc_id") for row in rows}.union(requested_ids)
                  if isinstance(loc, str) and loc.startswith("USA-CT-") and TRACT.fullmatch(loc)}
        # A request using the wrong parent code can return no rows.
        def outside_vintage(loc):
            parent = int(loc.split("-")[2])
            if parent in range(1, 16, 2):
                return end is not None and end >= 2022
            return parent in range(110, 191, 10) and start is not None and start < 2022

        if ct_ids and (not start or not end or start < 2022 <= end
                       or any(outside_vintage(loc) for loc in ct_ids)
                       or any(y < 2022 for loc in ct_ids for y in editions.get(loc, ()))
                       and any(y >= 2022 for loc in ct_ids for y in editions.get(loc, ()))):
            links = ct_tract_links()
            matches = {links[loc]["from_loc_id"]: links[loc] for loc in sorted(ct_ids) if loc in links}
            warnings.append({"code": "connecticut_tract_recode", "vintage": 2022,
                             "message": "Use Connecticut county prefixes through 2021 and planning region prefixes from "
                                        "2022. Query both tract IDs across the change. Links verify identical 2021 and "
                                        "2022 footprints only. Values remain on native IDs.",
                             "linked_pairs": len(matches), "examples": list(matches.values())[:5],
                             "unverified_ids": len(ct_ids.difference(links))})
            for row in rows:
                loc = row.get("loc_id")
                if loc in links:
                    link = links[loc]
                    row["related_tract_id"] = link["to_loc_id"] if loc == link["from_loc_id"] else link["from_loc_id"]
        for vintage in (2010, 2020):
            if (start and end and start < vintage <= end) or any(
                    min(years) < vintage <= max(years) for years in editions.values()):
                from .tract_comparisons import TRACT, direct_links
                ids = sorted(loc for loc in {r.get("loc_id") for r in rows}.union(requested_ids)
                             if isinstance(loc, str) and TRACT.fullmatch(loc))
                evidence = direct_links(ids, vintage)
                if not evidence:
                    warnings.append({"code": "tract_redelineation_review", "vintage": vintage,
                                     "boundary_materially_changed": None,
                                     "message": f"The {vintage} Census redrew tract boundaries. Check the Census "
                                                "tract relationship files before assuming this tract stayed comparable."})
                    continue
                counts = defaultdict(int)
                for comparison in evidence.values():
                    counts[comparison["land_comparison"]] += 1
                if len(evidence) < len(ids):
                    counts["not_covered"] = len(ids) - len(evidence)
                for row in rows:
                    link = evidence.get(row.get("loc_id"))
                    if link:
                        row.setdefault("tract_land_comparison", {})[str(vintage)] = link["land_comparison"]
                warnings.append({
                    "code": "tract_land_comparison", "vintage": vintage, "tract_counts": dict(counts),
                    "source_url": next(iter(evidence.values()))["source_url"],
                    "message": "Census relationships compare reported land at consecutive decennial editions. "
                               "Negligible land change means at least 99% overlap in both directions. "
                               "Small changes may reflect mapping revisions. Inspect land shares via get_loc_id_info. "
                               "Land area does not establish where residents lived.",
                    "examples": [{"loc_id": loc, **{k: link[k] for k in (
                        "land_comparison", "same_code_share_before", "same_code_share_after",
                        "outgoing_land_links", "incoming_land_links")}}
                                 for loc, link in list(evidence.items())[:5]],
                })
        return warnings
    if "_county" not in source_id:
        return warnings
    return warnings + county_warnings(source_id, rows, time, requested_ids, editions=editions)


def county_warnings(source_id, rows, time, requested_ids=(), *, editions=None):
    """Use the same dated transfer graph for all US county series."""
    warnings = []
    start = _year(time.get("start", time.get("value")))
    end = _year(time.get("end", time.get("value")))
    if editions is None:
        editions = {}
        for row in rows:
            loc = row.get("loc_id") or ""
            if not re.fullmatch(r"USA-[A-Z]{2}-\d{3}", loc):
                continue
            year = _year((row.get("row_dimensions") or {}).get("geometry_source_year"))
            # Membership is enough for retirement checks. Never invent a boundary year.
            editions.setdefault(loc, set())
            if year:
                editions[loc].add(year)
    exact = {loc for loc in requested_ids if isinstance(loc, str) and re.fullmatch(r"USA-[A-Z]{2}-\d{3}", loc)}
    if not editions and not exact:
        return warnings
    if source_id not in SF2000 and start and start == end and not (exact - editions.keys()):
        return warnings
    try:
        events = administrative_events("USA")
    except Exception as exc:
        from ..mcp_execution import MCPExecutionCapacityError, MCPExecutionTimeoutError
        if isinstance(exc, (MCPExecutionCapacityError, MCPExecutionTimeoutError)):
            raise
        logging.getLogger(__name__).warning("Census transfer lookup failed", exc_info=True)
        return warnings + [{"code": "boundary_history_unavailable",
                            "message": "Could not verify county transfers for this comparison."}]
    warnings.extend(_ended_areas([e for e in events if e.get("relationship_type") in
                                  {"statistical_crosswalk", "superseded_by"}], exact | editions.keys(), end))
    for event in events:
        if event.get("relationship_type") != "contributed_to":
            continue
        year = _year(event["valid_from"])
        if not year:
            continue
        for loc in (event["source_loc_id"], event["target_loc_id"]):
            years = editions.get(loc)
            if not years:
                continue
            # A year is an edition, not an exact effective date. Treat the event year cautiously.
            crosses = min(years) < year < max(years)
            requested = start and end and start < year <= end
            # The 2000 count and later ACS estimates necessarily come from separate queries.
            baseline = source_id in SF2000 and year > max(years)
            if not (crosses or requested or baseline):
                continue
            date_label = "Effective" if event["date_kind"] == "legal" else "Recorded"
            warnings.append({
                "code": "boundary_change" if crosses else "boundary_comparison_context",
                "boundary_materially_changed": True, "loc_id": loc, "event_id": event["event_id"], "effective_date": event["valid_from"],
                "date_kind": event["date_kind"], "source_url": event["source_release"],
                "from_loc_id": event["source_loc_id"], "to_loc_id": event["target_loc_id"],
                "boundary_years_on_page": sorted(years),
                "message": f"{date_label} {event['valid_from']}, part of {event['source_name']} "
                           f"became part of {event['target_name']}. Comparing counts across this change "
                           "can mix changes in the measure with a change in area. Use common boundaries for trends.",
            })
    return warnings


def summary_annotations(row, metrics):
    metric = row.get("metric")
    if metric == "total_population":
        metric = "population"
    if metric not in SUMMARY_METRICS:
        return {}
    result = {}
    for field, column in ((metric, "estimate_sentinel_code"), (metric + "_moe", "moe_sentinel_code")):
        code = str(row.get(column))
        if field in metrics and code.startswith("-") and row.get(field) is None:
            result[field] = code
    return result


ANNOTATIONS = {
    "-666666666": ("estimate_not_computable", "The Bureau could not publish a usable estimate. Missing is not zero."),
    "-222222222": ("insufficient_sample_for_margin", "The sample was insufficient to compute the margin of error."),
    "-555555555": ("controlled_estimate", "The estimate is controlled to an independent total. The Bureau treats its sampling margin as effectively zero. The source code is preserved separately from numeric zeros."),
    "-333333333": ("open_interval_margin", "The median falls in an open-ended interval. A numeric margin is unavailable."),
}


def missing_estimates(run, rows):
    """Summarize the same bounded page as the query, including parent-area queries."""
    reasons = defaultdict(list)
    requested = set(run.metrics) | {key + "_moe" for key in run.metrics if not key.endswith("_moe")}
    for row in rows[:run.limit]:
        for field, code in summary_annotations(row, requested).items():
            reasons[field, code].append({"loc_id": row.get("loc_id"), "year": _year(row.get("year") or row.get("timestamp"))})
    notes = []
    for (field, code), items in reasons.items():
        reason, message = ANNOTATIONS.get(code, ("acs_publisher_annotation", "See the Census Bureau annotation code."))
        notes.append(dict(code=reason, metric=field, publisher_code=code, rows_on_page=len(items),
                          years=sorted({item["year"] for item in items if item["year"]}), examples=items[:5], message=message, source_url="https://www.census.gov/data/developers/"
                          "data-sets/acs-1year/notes-on-acs-estimate-and-annotation-values.html"))
    return notes


def summary_route(metrics, filters, directory):
    """Return compatible ACS summaries. Never substitute an unrelated product."""
    period = filters.get("time") or {}
    if not isinstance(period, dict):
        return []
    start = _year(period.get("start", period.get("value")))
    end = _year(period.get("end", period.get("value")))
    depths = region_depths(filters)
    if depths is None or any(depth > 3 for depth in depths):
        return []
    if 3 in depths and depths != {3}:
        return []
    level = "_tract_" if depths == {3} else "_county_"
    choices = []
    for source in directory:
        sid = source.get("source_id")
        if sid not in ACS_SUMMARIES or level not in sid:
            continue
        if not supports_metrics(source, metrics):
            continue
        if not covers_request(source, metrics, filters):
            continue
        if "_acs1_" in sid and start == end == 2020:
            continue
        choices.append(sid)
    return sorted(choices, key=lambda sid: "_acs5_" not in sid)


def count_route(filters, directory):
    """Only a dated, unambiguous official count may use the generic value field."""
    period = filters.get("time")
    if not isinstance(period, dict):
        return None
    year = _year(period.get("value", period.get("start")))
    if not year or _year(period.get("value", period.get("end"))) != year:
        return None
    depths = region_depths(filters)
    if depths is None or any(depth > 3 for depth in depths) or (3 in depths and depths != {3}):
        return None
    level = "tract" if depths == {3} else "county"
    selected = (f"usa_census_2000_sf1_{level}" if year == 2000
                else f"usa_census_decennial_pl_{level}_{year}")
    return next((s["source_id"] for s in directory if s.get("source_id") == selected
                 and supports_metrics(s, ["value"]) and covers_request(s, ["value"], filters)), None)
