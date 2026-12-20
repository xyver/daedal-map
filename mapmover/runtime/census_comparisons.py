"""Census comparison context from documented transfers, independent of shape revisions."""

import logging

from contracts.census_discovery import ACS_GAP, SF2000
from .reference_graph import administrative_transfers


def _year(value):
    text = str(value or "")[:4]
    return int(text) if text.isdigit() else None


def comparison_warnings(source_id, rows, time):
    warnings = []
    start = _year(time.get("start", time.get("value")))
    end = _year(time.get("end", time.get("value")))
    if source_id.startswith("usa_census_acs1_") and start and end and start <= 2020 <= end:
        warnings.append({"code": "acs1_standard_release_missing", "year": 2020, "message": ACS_GAP})
    if "_county" not in source_id or not rows:
        return warnings
    editions = {}
    for row in rows:
        year = _year((row.get("row_dimensions") or {}).get("geometry_source_year"))
        if year and row.get("loc_id"):
            editions.setdefault(row["loc_id"], set()).add(year)
    if source_id not in SF2000 and start and start == end:
        return warnings
    if not editions:
        return warnings
    try:
        transfers = administrative_transfers("USA")
    except Exception:
        logging.getLogger(__name__).warning("Census transfer lookup failed", exc_info=True)
        return warnings + [{"code": "boundary_history_unavailable",
                            "message": "Could not verify county transfers for this comparison."}]
    for event in transfers:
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
                "loc_id": loc, "event_id": event["event_id"], "effective_date": event["valid_from"],
                "date_kind": event["date_kind"], "source_url": event["source_release"],
                "from_loc_id": event["source_loc_id"], "to_loc_id": event["target_loc_id"],
                "boundary_years_on_page": sorted(years),
                "message": f"{date_label} {event['valid_from']}, part of {event['source_name']} "
                           f"became part of {event['target_name']}. Comparing counts across this change "
                           "can mix population change with a change in area. Use common boundaries for trends.",
            })
    return warnings
