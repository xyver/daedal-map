"""Display labels for event rows without changing source geographic identities."""

import logging

import duckdb

from mapmover.queries.disaster_columns import EVENT_DETAIL_LIMIT


def annotate_place_rows(rows: list[dict], *, affected: bool = False) -> None:
    """Look up one bounded page of exact IDs in the selected reference graphs."""
    key, label = ("affected_loc_id", "affected_name") if affected else ("loc_id", "loc_name")
    ids = list(dict.fromkeys(row[key] for row in rows if row.get(key)))[:EVENT_DETAIL_LIMIT]
    if not ids:
        return
    from mapmover.mcp_execution import MCPExecutionCapacityError, MCPExecutionTimeoutError
    from .reference_graph import identities
    from .external_reference_adapters import display_country_ids

    aliases = display_country_ids(ids)
    for row in rows:
        if row.get(key) in aliases:
            row["affected_country_loc_id" if affected else "country_loc_id"] = aliases[row[key]]

    try:
        matches = identities(ids)
    except (MCPExecutionCapacityError, MCPExecutionTimeoutError):
        raise
    except (OSError, ValueError, RuntimeError, duckdb.Error):
        # A missing optional geometry installation must not hide source observations.
        logging.getLogger(__name__).debug("Place labels unavailable", exc_info=True)
        return
    names = {item["loc_id"]: item["name"] for item in matches if item.get("name")}
    for row in rows:
        if row.get(key) in names:
            row.setdefault(label, names[row[key]])


annotate_disaster_rows = annotate_place_rows


def annotate_hurricane_matches(payload: dict) -> None:
    """Explain the query's legacy origin code using the source anchor method."""
    rows = payload.get("rows") or ([payload["event"]] if payload.get("event") else [])
    if not rows:
        return
    notes = ["loc_id is the storm's event anchor. It does not establish where the storm formed."]
    if any(row.get("matched_via") == "origin" for row in rows):
        notes.append("An origin match means the event anchor matched the region.")
        for row in rows:
            if row.get("matched_via") == "origin":
                row["matched_via_label"] = (
                    "First recorded track position on land. The event start date is separate."
                    if row.get("event_anchor_method") == "first_exact_land_track_position"
                    else "Storm reference location, not necessarily where it formed."
                )
    if any(row.get("matched_via") == "affected_area" for row in rows):
        notes.append("An affected_area match uses the storm's affected places, which can differ from its anchor.")
    if any(row.get("event_anchor_method") == "first_exact_land_track_position" for row in rows):
        notes.append("first_exact_land_track_position means the first track position matched exactly to land.")
    payload["location_basis"] = " ".join(notes)
