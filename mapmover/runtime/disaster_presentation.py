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


def annotate_edition_names(rows, *, source_id):
    """Resolve one page by exact edition and route, without falling back to current names."""
    from .detail_temporal_mcp import selected
    from .detail_temporal_routes import members, route_for
    from ..data_loading import load_source_metadata
    from ..queries.tables import select_rows
    from ..duckdb_helpers import is_cloud_mode
    import pyarrow.parquet as pq

    level = str((load_source_metadata(source_id) or {}).get("geographic_level", ""))
    if not level.startswith("admin_") or not level[6:].isdigit():
        return
    level = int(level[6:])
    countries, groups = {}, {}
    for row in rows:
        loc = row.get("loc_id")
        year = (row.get("row_dimensions") or {}).get("geometry_source_year")
        if not loc or not year:
            continue
        country = loc.split("-")[0]
        try:
            if country not in countries:
                countries[country] = selected(country)
            result = countries[country]
            if result and result[0].get("route_based"):
                route = route_for(result[0], level, int(year), loc)
                group = groups.setdefault((country, year, route["identity"]), (route, {}))
                group[1].setdefault(loc, []).append(row)
        except (OSError, KeyError, ValueError, RuntimeError, duckdb.Error):
            logging.getLogger(__name__).debug("Edition route unavailable", exc_info=True)
    for (country, _, _), (route, by_id) in groups.items():
        try:
            path, _, _ = members(countries[country][0], route)
            fields = ["loc_id", "name"]
            if is_cloud_mode():
                matches = select_rows(path, columns=fields, in_filters={"loc_id": list(by_id)}).to_dict("records")
            else:
                matches = pq.read_table(path, columns=fields, filters=[("loc_id", "in", list(by_id))]).to_pylist()
            for item in matches:
                if isinstance(item["name"], str) and item["name"].strip():
                    for row in by_id[item["loc_id"]]:
                        row.setdefault("loc_name", item["name"])
        except (OSError, KeyError, ValueError, RuntimeError, duckdb.Error):
            logging.getLogger(__name__).debug("Edition labels unavailable", exc_info=True)


annotate_disaster_rows = annotate_place_rows


def annotate_hurricane_matches(payload: dict) -> None:
    """Explain the query's legacy origin code using the source anchor method."""
    rows = payload.get("rows") or ([payload["event"]] if payload.get("event") else [])
    if not rows:
        return
    notes = ["loc_id is the storm's event anchor. It does not establish where the storm formed."]
    if payload.get("event") and payload.get("schema_class") == "event_track":
        notes.append("Latitude and longitude describe the track start. The anchor can be a later position on land.")
    if any(row.get("matched_via") == "origin" for row in rows):
        notes.append("An origin match means the event anchor matched the region.")
        for row in rows:
            if row.get("matched_via") == "origin":
                row["matched_via_label"] = (
                    "First recorded track position on land. This does not establish the landfall location. The event start date is separate."
                    if row.get("event_anchor_method") == "first_exact_land_track_position"
                    else "Storm reference location, not necessarily where it formed."
                )
    if any(row.get("matched_via") == "affected_area" for row in rows):
        notes.append("An affected_area match uses the storm's affected places, which can differ from its anchor.")
    if any(row.get("event_anchor_method") == "first_exact_land_track_position" for row in rows):
        notes.append("first_exact_land_track_position means the first track position matched exactly to land. It does not identify where the storm crossed the coast at landfall.")
    payload["location_basis"] = " ".join(notes)
